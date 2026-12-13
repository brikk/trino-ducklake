/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dev.brikk.ducklake.trino.plugin

import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.catalog.DucklakeView
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.catalog.LogicalConflictException
import dev.brikk.ducklake.catalog.ViewMetadataPrecondition
import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.READ_SNAPSHOT_ID
import io.airlift.json.JsonCodec
import io.trino.Session
import io.trino.spi.StandardErrorCode.ALREADY_EXISTS
import io.trino.spi.StandardErrorCode.INVALID_VIEW
import io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.ConnectorViewDefinition
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.connector.ViewNotFoundException
import io.trino.spi.type.BigintType.BIGINT
import io.trino.testing.TestingConnectorSession
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.sql.Connection
import java.util.Optional
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * Cross-engine view ownership regressions (A-02):
 *
 * - Non-Trino views (e.g. DuckDB `dialect = 'duckdb'`) are hidden from Trino discovery and must
 *   not be silently overwritten by `CREATE OR REPLACE VIEW` or dropped through the direct
 *   connector `dropView` path.
 * - Legitimate Trino views (`dialect = 'trino'`) and Trino-family views that cannot be decoded
 *   (`dialect = 'trino'` without connector tags, or `dialect = 'trino/<variant>'`) remain
 *   replaceable and droppable so operators can recover or remove them.
 *
 * SAME_THREAD: writes to one shared isolated catalog.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeViewOwnershipCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "view-ownership-cross-engine"

    @Test
    fun createOrReplaceAndDropSqlLeaveHiddenDuckdbViewIntact() {
        val viewName = "duckdb_owned_view"
        val trinoName = "test_schema.$viewName"
        val duckdbName = "ducklake_db.test_schema.$viewName"

        try {
            createDuckdbConnection().use { duck ->
                duck.createStatement().use { stmt ->
                    stmt.execute("CREATE VIEW $duckdbName AS SELECT 42 AS answer")
                    stmt.execute("COMMENT ON VIEW $duckdbName IS 'owned by duckdb'")
                }
                assertThat(queryLong(duck, "SELECT answer FROM $duckdbName")).isEqualTo(42L)
            }

            // Trino hides non-Trino views from discovery.
            assertThat(computeActual(
                "SELECT table_name FROM information_schema.views " +
                    "WHERE table_schema = 'test_schema' AND table_name = '$viewName'",
            ).rowCount).isEqualTo(0)

            val (beforeSnapshot, original) = withCatalog { catalog ->
                val snap = catalog.currentSnapshotId
                snap to requireNotNull(catalog.getView("test_schema", viewName, snap))
            }
            assertThat(original.dialect).isEqualTo("duckdb")
            assertThat(original.comment).isEqualTo("owned by duckdb")

            // Real Trino CREATE VIEW and CREATE OR REPLACE VIEW must both refuse rather than
            // overwrite the DuckDB view.
            assertThatThrownBy {
                computeActual("CREATE VIEW $trinoName AS SELECT 998 AS hijacked")
            }
                .hasMessageContaining(viewName)
            assertThatThrownBy {
                computeActual("CREATE OR REPLACE VIEW $trinoName AS SELECT 999 AS hijacked")
            }
                .hasMessageContaining("non-Trino dialect 'duckdb'")

            // Real Trino DROP VIEW must refuse; DROP VIEW IF EXISTS must be a no-op.
            assertThatThrownBy { computeActual("DROP VIEW $trinoName") }
                .hasMessageContaining(viewName)
            computeActual("DROP VIEW IF EXISTS $trinoName")

            // Catalog row and DuckDB execution must be completely unchanged.
            withCatalog { catalog ->
                val afterSnapshot = catalog.currentSnapshotId
                val after = requireNotNull(catalog.getView("test_schema", viewName, afterSnapshot))
                assertThat(afterSnapshot).isEqualTo(beforeSnapshot)
                assertThat(after.viewId).isEqualTo(original.viewId)
                assertThat(after.dialect).isEqualTo("duckdb")
                assertThat(after.sql).isEqualTo(original.sql)
                assertThat(after.columnAliases).isEqualTo(original.columnAliases)
                assertThat(after.tags).isEqualTo(original.tags)
            }

            createDuckdbConnection().use { duck ->
                assertThat(queryLong(duck, "SELECT answer FROM $duckdbName")).isEqualTo(42L)
                assertThat(queryString(
                    duck,
                    "SELECT comment FROM duckdb_views() " +
                        "WHERE database_name = 'ducklake_db' AND schema_name = 'test_schema' AND view_name = '$viewName'",
                )).isEqualTo("owned by duckdb")
            }
        }
        finally {
            tryDropDuckdbView(duckdbName)
        }
    }

    @Test
    fun directConnectorDropAndReplaceRefuseHiddenDuckdbView() {
        val viewName = "duckdb_direct_guard_view"
        val schemaTableName = SchemaTableName("test_schema", viewName)
        val duckdbName = "ducklake_db.test_schema.$viewName"

        try {
            createDuckdbConnection().use { duck ->
                duck.createStatement().use { stmt ->
                    stmt.execute("CREATE VIEW $duckdbName AS SELECT 77 AS answer")
                    stmt.execute("COMMENT ON VIEW $duckdbName IS 'direct path guard'")
                }
            }

            withMetadata { catalog, metadata, connectorSession ->
                val beforeSnapshot = catalog.currentSnapshotId
                val original = requireNotNull(catalog.getView("test_schema", viewName, beforeSnapshot))
                assertThat(original.dialect).isEqualTo("duckdb")
                assertThat(metadata.isView(connectorSession, schemaTableName)).isFalse()

                assertThatThrownBy { metadata.dropView(connectorSession, schemaTableName) }
                    .isInstanceOf(ViewNotFoundException::class.java)

                assertThatThrownBy {
                    metadata.createView(
                        connectorSession,
                        schemaTableName,
                        viewDefinition("SELECT 1 AS id"),
                        emptyMap(),
                        true,
                    )
                }
                    .isInstanceOf(TrinoException::class.java)
                    .hasMessageContaining("non-Trino dialect 'duckdb'")
                    .extracting { (it as TrinoException).errorCode }
                    .isEqualTo(ALREADY_EXISTS.toErrorCode())

                val afterSnapshot = catalog.currentSnapshotId
                val after = requireNotNull(catalog.getView("test_schema", viewName, afterSnapshot))
                assertThat(afterSnapshot).isEqualTo(beforeSnapshot)
                assertThat(after.viewId).isEqualTo(original.viewId)
                assertThat(after.dialect).isEqualTo("duckdb")
                assertThat(after.sql).isEqualTo(original.sql)
                assertThat(after.tags).isEqualTo(original.tags)
            }

            createDuckdbConnection().use { duck ->
                assertThat(queryLong(duck, "SELECT answer FROM $duckdbName")).isEqualTo(77L)
            }
        }
        finally {
            tryDropDuckdbView(duckdbName)
        }
    }

    @Test
    fun pinnedSnapshotSqlDropLeavesCurrentDuckdbViewIntact() {
        val viewName = "pinned_sql_drop_view"
        val trinoName = "test_schema.$viewName"
        val duckdbName = "ducklake_db.test_schema.$viewName"
        val comment = "duckdb after trino drop"

        try {
            val seeded = seedDuckdbViewOverHistoricalTrinoView(viewName, 101L, comment)
            val pinnedSession = pinnedSqlSession(seeded.trinoSnapshot)
            assertHistoricalViewVisible(pinnedSession, viewName)

            assertThatThrownBy { computeActual(pinnedSession, "DROP VIEW $trinoName") }
                .hasMessageContaining("mutations are disabled while read snapshot is pinned")

            assertDuckdbViewUnchanged(viewName, seeded, 101L, comment)
        }
        finally {
            tryDropTrinoView(trinoName)
            tryDropDuckdbView(duckdbName)
        }
    }

    @Test
    fun pinnedSnapshotDirectDropLeavesCurrentDuckdbViewIntact() {
        val viewName = "pinned_direct_drop_view"
        val schemaTableName = SchemaTableName("test_schema", viewName)
        val trinoName = "test_schema.$viewName"
        val duckdbName = "ducklake_db.test_schema.$viewName"
        val comment = "duckdb direct pinned guard"

        try {
            val seeded = seedDuckdbViewOverHistoricalTrinoView(viewName, 202L, comment)
            val pinnedSession = pinnedConnectorSession(seeded.trinoSnapshot)

            withMetadata { _, metadata, _ ->
                assertThat(metadata.isView(pinnedSession, schemaTableName)).isTrue()
                assertThatThrownBy { metadata.dropView(pinnedSession, schemaTableName) }
                    .isInstanceOf(TrinoException::class.java)
                    .hasMessageContaining("mutations are disabled while read snapshot is pinned")
            }

            assertDuckdbViewUnchanged(viewName, seeded, 202L, comment)
        }
        finally {
            tryDropTrinoView(trinoName)
            tryDropDuckdbView(duckdbName)
        }
    }

    @Test
    fun pinnedSnapshotSqlRenameLeavesCurrentDuckdbViewIntact() {
        val viewName = "pinned_sql_rename_view"
        val targetName = "pinned_sql_rename_target"
        val trinoName = "test_schema.$viewName"
        val duckdbName = "ducklake_db.test_schema.$viewName"
        val comment = "duckdb rename sql guard"

        try {
            val seeded = seedDuckdbViewOverHistoricalTrinoView(viewName, 301L, comment)
            val pinnedSession = pinnedSqlSession(seeded.trinoSnapshot)
            assertHistoricalViewVisible(pinnedSession, viewName)

            assertThatThrownBy {
                computeActual(pinnedSession, "ALTER VIEW $trinoName RENAME TO test_schema.$targetName")
            }
                .hasMessageContaining("mutations are disabled while read snapshot is pinned")

            assertDuckdbViewUnchanged(viewName, seeded, 301L, comment)
            assertViewAbsentEverywhere(targetName)
        }
        finally {
            tryDropTrinoView(trinoName)
            tryDropTrinoView("test_schema.$targetName")
            tryDropDuckdbView(duckdbName)
            tryDropDuckdbView("ducklake_db.test_schema.$targetName")
        }
    }

    @Test
    fun pinnedSnapshotDirectRenameLeavesCurrentDuckdbViewIntact() {
        val viewName = "pinned_direct_rename_view"
        val targetName = "pinned_direct_rename_target"
        val source = SchemaTableName("test_schema", viewName)
        val target = SchemaTableName("test_schema", targetName)
        val comment = "duckdb rename direct guard"

        try {
            val seeded = seedDuckdbViewOverHistoricalTrinoView(viewName, 302L, comment)
            val pinnedSession = pinnedConnectorSession(seeded.trinoSnapshot)

            withMetadata { _, metadata, _ ->
                assertThat(metadata.isView(pinnedSession, source)).isTrue()
                assertThatThrownBy { metadata.renameView(pinnedSession, source, target) }
                    .isInstanceOf(TrinoException::class.java)
                    .hasMessageContaining("mutations are disabled while read snapshot is pinned")
            }

            assertDuckdbViewUnchanged(viewName, seeded, 302L, comment)
            assertViewAbsentEverywhere(targetName)
        }
        finally {
            tryDropTrinoView("test_schema.$viewName")
            tryDropTrinoView("test_schema.$targetName")
            tryDropDuckdbView("ducklake_db.test_schema.$viewName")
            tryDropDuckdbView("ducklake_db.test_schema.$targetName")
        }
    }

    @Test
    fun pinnedSnapshotSqlCommentsLeaveCurrentDuckdbViewIntact() {
        val viewName = "pinned_sql_comment_view"
        val trinoName = "test_schema.$viewName"
        val duckdbName = "ducklake_db.test_schema.$viewName"
        val comment = "duckdb comment sql guard"

        try {
            val seeded = seedDuckdbViewOverHistoricalTrinoView(viewName, 401L, comment)
            val pinnedSession = pinnedSqlSession(seeded.trinoSnapshot)
            assertHistoricalViewVisible(pinnedSession, viewName)

            assertThatThrownBy {
                computeActual(pinnedSession, "COMMENT ON VIEW $trinoName IS 'hijacked view comment'")
            }
                .hasMessageContaining("mutations are disabled while read snapshot is pinned")
            assertThatThrownBy {
                computeActual(pinnedSession, "COMMENT ON COLUMN $trinoName.answer IS 'hijacked col comment'")
            }
                .hasMessageContaining("mutations are disabled while read snapshot is pinned")

            assertDuckdbViewUnchanged(viewName, seeded, 401L, comment)
        }
        finally {
            tryDropTrinoView(trinoName)
            tryDropDuckdbView(duckdbName)
        }
    }

    @Test
    fun pinnedSnapshotDirectCommentsLeaveCurrentDuckdbViewIntact() {
        val viewName = "pinned_direct_comment_view"
        val schemaTableName = SchemaTableName("test_schema", viewName)
        val comment = "duckdb comment direct guard"

        try {
            val seeded = seedDuckdbViewOverHistoricalTrinoView(viewName, 402L, comment)
            val pinnedSession = pinnedConnectorSession(seeded.trinoSnapshot)

            withMetadata { _, metadata, _ ->
                assertThat(metadata.getView(pinnedSession, schemaTableName)).isPresent()
                assertThatThrownBy {
                    metadata.setViewComment(pinnedSession, schemaTableName, Optional.of("hijacked view comment"))
                }
                    .isInstanceOf(TrinoException::class.java)
                    .hasMessageContaining("mutations are disabled while read snapshot is pinned")
                assertThatThrownBy {
                    metadata.setViewColumnComment(
                        pinnedSession,
                        schemaTableName,
                        "answer",
                        Optional.of("hijacked col comment"),
                    )
                }
                    .isInstanceOf(TrinoException::class.java)
                    .hasMessageContaining("mutations are disabled while read snapshot is pinned")
            }

            assertDuckdbViewUnchanged(viewName, seeded, 402L, comment)
        }
        finally {
            tryDropTrinoView("test_schema.$viewName")
            tryDropDuckdbView("ducklake_db.test_schema.$viewName")
        }
    }

    @Test
    fun trinoOwnedAndTrinoFamilyVariantViewsRemainReplaceableAndDroppable() {
        val owned = "trino_owned_lifecycle"
        val unreadableReplace = "trino_unreadable_replace"
        val unreadableDrop = "trino_unreadable_drop"
        val variantReplace = "trino_variant_replace"
        val variantDrop = "trino_variant_drop"
        val variantDirectDrop = "trino_variant_direct_drop"

        try {
            // Standard Trino view: CREATE OR REPLACE (fresh) -> CREATE OR REPLACE (existing) -> DROP.
            computeActual("CREATE OR REPLACE VIEW test_schema.$owned AS SELECT 1 AS v")
            assertThat(computeScalar("SELECT v FROM test_schema.$owned")).isEqualTo(1)
            computeActual("CREATE OR REPLACE VIEW test_schema.$owned AS SELECT 2 AS v")
            assertThat(computeScalar("SELECT v FROM test_schema.$owned")).isEqualTo(2)
            computeActual("DROP VIEW test_schema.$owned")

            // Seed unreadable Trino-family views (missing tags, or trino/<variant> dialect).
            withCatalog { catalog ->
                catalog.createView("test_schema", unreadableReplace, "SELECT 1 AS a", "trino", listOf("a"), emptyMap())
                catalog.createView("test_schema", unreadableDrop, "SELECT 1 AS a", "trino", listOf("a"), emptyMap())
                catalog.createView("test_schema", variantReplace, "SELECT 1 AS a", "trino/other", listOf("a"), emptyMap())
                catalog.createView("test_schema", variantDrop, "SELECT 1 AS a", "trino/other", listOf("a"), emptyMap())
                catalog.createView("test_schema", variantDirectDrop, "SELECT 1 AS a", "trino/other", listOf("a"), emptyMap())
            }

            // Executing an unreadable Trino-family view still fails loudly with INVALID_VIEW.
            assertThatThrownBy { computeActual("SELECT * FROM test_schema.$unreadableReplace") }
                .hasMessageContaining("CREATE OR REPLACE VIEW")
            withMetadata { _, metadata, connectorSession ->
                assertThatThrownBy { metadata.getView(connectorSession, SchemaTableName("test_schema", variantReplace)) }
                    .isInstanceOf(TrinoException::class.java)
                    .extracting { (it as TrinoException).errorCode }
                    .isEqualTo(INVALID_VIEW.toErrorCode())
            }

            // CREATE OR REPLACE VIEW recovers both unreadable plain-trino and trino/<variant> views.
            computeActual("CREATE OR REPLACE VIEW test_schema.$unreadableReplace AS SELECT 7 AS a")
            assertThat(computeScalar("SELECT a FROM test_schema.$unreadableReplace")).isEqualTo(7)

            computeActual("CREATE OR REPLACE VIEW test_schema.$variantReplace AS SELECT 8 AS a")
            assertThat(computeScalar("SELECT a FROM test_schema.$variantReplace")).isEqualTo(8)
            withCatalog { catalog ->
                val replaced = requireNotNull(catalog.getView("test_schema", variantReplace, catalog.currentSnapshotId))
                assertThat(replaced.dialect).isEqualTo(DucklakeTrinoViewCodec.DIALECT)
            }

            // DROP VIEW (SQL and direct connector path) removes both unreadable and variant views.
            computeActual("DROP VIEW test_schema.$unreadableDrop")
            computeActual("DROP VIEW test_schema.$variantDrop")
            withMetadata { catalog, metadata, connectorSession ->
                metadata.dropView(connectorSession, SchemaTableName("test_schema", variantDirectDrop))
                val snap = catalog.currentSnapshotId
                assertThat(catalog.getView("test_schema", unreadableDrop, snap)).isNull()
                assertThat(catalog.getView("test_schema", variantDrop, snap)).isNull()
                assertThat(catalog.getView("test_schema", variantDirectDrop, snap)).isNull()
            }
        }
        finally {
            for (name in listOf(owned, unreadableReplace, unreadableDrop, variantReplace, variantDrop, variantDirectDrop)) {
                tryDropTrinoView("test_schema.$name")
            }
        }
    }

    @Test
    fun parkedViewColumnCommentConflictsAgainstRealTrinoSqlReplaceOnPostgres() {
        val viewName = "cas_pg_lead_race"
        val trinoName = "test_schema.$viewName"
        val schemaTableName = SchemaTableName("test_schema", viewName)

        try {
            computeActual("CREATE VIEW $trinoName AS SELECT 1 AS old_col")

            val parked = CountDownLatch(1)
            val resume = CountDownLatch(1)
            val config = isolatedConfig()
            val connectorSession = TestingConnectorSession.builder()
                .setPropertyMetadata(DucklakeSessionProperties().getSessionProperties())
                .build()

            JdbcDucklakeCatalog(config.toCatalogConfig()).use { rawCatalog ->
                val parkedCatalog = object : DucklakeCatalog by rawCatalog {
                    override fun setViewTag(
                        schemaName: String,
                        viewName: String,
                        tagKey: String,
                        tagValue: String?,
                        precondition: ViewMetadataPrecondition,
                    ) {
                        parked.countDown()
                        assertThat(resume.await(10, TimeUnit.SECONDS)).isTrue()
                        rawCatalog.setViewTag(schemaName, viewName, tagKey, tagValue, precondition)
                    }
                }
                val metadata = DucklakeMetadataFactory(
                    parkedCatalog,
                    DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                    DucklakeSnapshotResolver(parkedCatalog, config),
                    JsonCodec.jsonCodec(DucklakeWriteFragment::class.java),
                    JsonCodec.jsonCodec(DucklakeDeleteFragment::class.java),
                    DucklakePathResolver(parkedCatalog, config),
                    config,
                ).create()

                val executor = Executors.newSingleThreadExecutor()
                try {
                    val failureFuture = executor.submit<Throwable?> {
                        try {
                            metadata.setViewColumnComment(
                                connectorSession,
                                schemaTableName,
                                "old_col",
                                Optional.of("stale v1 col comment"),
                            )
                            null
                        }
                        catch (t: Throwable) {
                            t
                        }
                    }
                    assertThat(parked.await(10, TimeUnit.SECONDS)).isTrue()
                    try {
                        computeActual("CREATE OR REPLACE VIEW $trinoName AS SELECT 2 AS new_col")
                        computeActual("COMMENT ON VIEW $trinoName IS 'v2 comment'")
                    }
                    finally {
                        resume.countDown()
                    }
                    val failure = failureFuture.get(10, TimeUnit.SECONDS)
                    assertThat(failure)
                        .isInstanceOf(TrinoException::class.java)
                        .hasCauseInstanceOf(LogicalConflictException::class.java)
                    assertThat((failure as TrinoException).errorCode).isEqualTo(TRANSACTION_CONFLICT.toErrorCode())
                }
                finally {
                    resume.countDown()
                    executor.shutdownNow()
                }
            }

            assertThat(computeScalar("SELECT new_col FROM $trinoName")).isEqualTo(2)
            assertThat(computeActual("SHOW CREATE VIEW $trinoName").onlyValue as String)
                .contains("COMMENT 'v2 comment'")
            withCatalog { catalog ->
                val active = requireNotNull(catalog.getView("test_schema", viewName, catalog.currentSnapshotId))
                assertThat(active.columnAliases).containsExactly("new_col")
                assertThat(active.comment).isEqualTo("v2 comment")
                assertThat(active.tags).doesNotContainKey(DucklakeTrinoViewCodec.TAG_COLUMN_COMMENTS)
            }
            createDuckdbConnection().use { duck ->
                assertThat(queryLong(duck, "SELECT count(*) FROM ducklake_snapshots('ducklake_db')"))
                    .isGreaterThan(0L)
            }
        }
        finally {
            tryDropTrinoView(trinoName)
        }
    }

    private data class SeededDuckdbView(
        val trinoSnapshot: Long,
        val beforeSnapshot: Long,
        val original: DucklakeView,
    )

    private fun seedDuckdbViewOverHistoricalTrinoView(
        viewName: String,
        duckdbAnswer: Long,
        comment: String,
    ): SeededDuckdbView {
        val trinoName = "test_schema.$viewName"
        val duckdbName = "ducklake_db.test_schema.$viewName"
        computeActual("CREATE VIEW $trinoName AS SELECT 1 AS answer")
        val trinoSnapshot = withCatalog { it.currentSnapshotId }
        computeActual("DROP VIEW $trinoName")

        createDuckdbConnection().use { duck ->
            duck.createStatement().use { stmt ->
                stmt.execute("CREATE VIEW $duckdbName AS SELECT $duckdbAnswer AS answer")
                stmt.execute("COMMENT ON VIEW $duckdbName IS '$comment'")
            }
        }

        val (beforeSnapshot, original) = withCatalog { catalog ->
            val snap = catalog.currentSnapshotId
            snap to requireNotNull(catalog.getView("test_schema", viewName, snap))
        }
        assertThat(original.dialect).isEqualTo("duckdb")
        assertThat(original.comment).isEqualTo(comment)
        return SeededDuckdbView(trinoSnapshot, beforeSnapshot, original)
    }

    private fun assertDuckdbViewUnchanged(
        viewName: String,
        seeded: SeededDuckdbView,
        expectedAnswer: Long,
        expectedComment: String,
    ) {
        withCatalog { catalog ->
            val afterSnapshot = catalog.currentSnapshotId
            val after = requireNotNull(catalog.getView("test_schema", viewName, afterSnapshot))
            assertThat(afterSnapshot).isEqualTo(seeded.beforeSnapshot)
            assertThat(after.viewId).isEqualTo(seeded.original.viewId)
            assertThat(after.dialect).isEqualTo("duckdb")
            assertThat(after.sql).isEqualTo(seeded.original.sql)
            assertThat(after.columnAliases).isEqualTo(seeded.original.columnAliases)
            assertThat(after.tags).isEqualTo(seeded.original.tags)
        }
        createDuckdbConnection().use { duck ->
            assertThat(queryLong(duck, "SELECT answer FROM ducklake_db.test_schema.$viewName"))
                .isEqualTo(expectedAnswer)
            assertThat(queryString(
                duck,
                "SELECT comment FROM duckdb_views() " +
                    "WHERE database_name = 'ducklake_db' AND schema_name = 'test_schema' AND view_name = '$viewName'",
            )).isEqualTo(expectedComment)
        }
    }

    private fun assertViewAbsentEverywhere(viewName: String) {
        withCatalog { catalog ->
            assertThat(catalog.getView("test_schema", viewName, catalog.currentSnapshotId)).isNull()
        }
        createDuckdbConnection().use { duck ->
            assertThat(queryLong(
                duck,
                "SELECT count(*) FROM duckdb_views() " +
                    "WHERE database_name = 'ducklake_db' AND schema_name = 'test_schema' AND view_name = '$viewName'",
            )).isEqualTo(0L)
        }
    }

    private fun assertHistoricalViewVisible(pinnedSession: Session, viewName: String) {
        assertThat(computeActual(
            pinnedSession,
            "SELECT table_name FROM information_schema.views " +
                "WHERE table_schema = 'test_schema' AND table_name = '$viewName'",
        ).rowCount).isEqualTo(1)
    }

    private fun pinnedSqlSession(snapshotId: Long): Session = Session.builder(session)
        .setCatalogSessionProperty("ducklake", READ_SNAPSHOT_ID, snapshotId.toString())
        .build()

    private fun pinnedConnectorSession(snapshotId: Long): ConnectorSession = TestingConnectorSession.builder()
        .setPropertyMetadata(DucklakeSessionProperties().getSessionProperties())
        .setPropertyValues(mapOf(READ_SNAPSHOT_ID to snapshotId))
        .build()

    private fun isolatedConfig(): DucklakeConfig {
        val isolated = getIsolatedCatalog()
        return DucklakeConfig()
            .setCatalogDatabaseUrl(isolated.jdbcUrl)
            .setCatalogDatabaseUser(isolated.user)
            .setCatalogDatabasePassword(isolated.password)
            .setDataPath(isolated.dataDir.toAbsolutePath().toString())
    }

    private fun <T> withCatalog(action: (DucklakeCatalog) -> T): T =
        JdbcDucklakeCatalog(isolatedConfig().toCatalogConfig()).use(action)

    private fun withMetadata(action: (DucklakeCatalog, DucklakeMetadata, ConnectorSession) -> Unit) {
        val config = isolatedConfig()
        val connectorSession = TestingConnectorSession.builder()
            .setPropertyMetadata(DucklakeSessionProperties().getSessionProperties())
            .build()
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog ->
            val metadata = DucklakeMetadataFactory(
                catalog,
                DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                DucklakeSnapshotResolver(catalog, config),
                JsonCodec.jsonCodec(DucklakeWriteFragment::class.java),
                JsonCodec.jsonCodec(DucklakeDeleteFragment::class.java),
                DucklakePathResolver(catalog, config),
                config,
            ).create()
            action(catalog, metadata, connectorSession)
        }
    }

    private fun viewDefinition(sql: String): ConnectorViewDefinition = ConnectorViewDefinition(
        sql,
        Optional.of("ducklake"),
        Optional.of("test_schema"),
        listOf(ConnectorViewDefinition.ViewColumn("id", BIGINT.typeId, Optional.empty())),
        Optional.empty(),
        Optional.empty(),
        true,
        emptyList(),
    )

    private fun tryDropTrinoView(viewName: String) {
        try {
            computeActual("DROP VIEW IF EXISTS $viewName")
        }
        catch (_: Exception) {
        }
    }

    private fun tryDropDuckdbView(viewName: String) {
        try {
            createDuckdbConnection().use { duck ->
                duck.createStatement().use { it.execute("DROP VIEW IF EXISTS $viewName") }
            }
        }
        catch (_: Exception) {
        }
    }

    private fun queryLong(conn: Connection, sql: String): Long {
        conn.createStatement().use { stmt ->
            stmt.executeQuery(sql).use { rs ->
                assertThat(rs.next()).`as`("expected one row from: %s", sql).isTrue()
                return rs.getLong(1)
            }
        }
    }

    private fun queryString(conn: Connection, sql: String): String? {
        conn.createStatement().use { stmt ->
            stmt.executeQuery(sql).use { rs ->
                assertThat(rs.next()).`as`("expected one row from: %s", sql).isTrue()
                return rs.getString(1)
            }
        }
    }
}
