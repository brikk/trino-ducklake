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
import dev.brikk.ducklake.catalog.DucklakeView
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.catalog.LogicalConflictException
import dev.brikk.ducklake.catalog.TableColumnSpec
import dev.brikk.ducklake.catalog.ViewMetadataPrecondition
import io.trino.spi.StandardErrorCode.ALREADY_EXISTS
import io.trino.spi.StandardErrorCode.INVALID_VIEW
import io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorViewDefinition
import io.trino.spi.connector.ConnectorViewDefinition.ViewColumn
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.connector.ViewNotFoundException
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.Optional
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

/**
 * Optimistic CAS regressions for Trino view comments and view replacement (lead A-01):
 *
 * - `COMMENT ON VIEW` and `COMMENT ON COLUMN` use catalog `setViewTag` with
 *   [ViewMetadataPrecondition.fromRead], preserving original SQL, aliases, `begin_snapshot`, and
 *   unrelated tags while failing with `TRANSACTION_CONFLICT` when an intervening commit modifies
 *   the target view or swaps its identity/dialect.
 * - `CREATE OR REPLACE VIEW` against an existing Trino-family view uses versioned
 *   `replaceViewMetadata` with [ViewMetadataPrecondition.fromRead], failing with
 *   `TRANSACTION_CONFLICT` on concurrent replacement or Trino-to-non-Trino swap while succeeding
 *   across unrelated commits and keeping Trino-family variant recovery intact.
 */
class TestDucklakeViewCas {
    @TempDir
    lateinit var root: Path

    private lateinit var rawCatalog: JdbcDucklakeCatalog
    private lateinit var metadataB: DucklakeMetadata
    private val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
    private val session = testingDucklakeSession()

    @BeforeEach
    fun setUp() {
        val warehouse = Files.createDirectories(root.resolve("warehouse"))
        val config = DucklakeTestCatalogEnvironment.createLocalCatalog(root.resolve("catalog.db"), warehouse)
        rawCatalog = JdbcDucklakeCatalog(config.toCatalogConfig())
        rawCatalog.createSchema("test_schema")
        metadataB = testingDucklakeMetadata(rawCatalog, typeConverter)
    }

    @AfterEach
    fun tearDown() {
        if (::rawCatalog.isInitialized) {
            rawCatalog.close()
        }
    }

    @Test
    fun setViewCommentConflictsWhenConcurrentReplaceCommitsV2() {
        val viewName = SchemaTableName("test_schema", "comment_vs_replace")
        createViewWithCustomTag(
            viewName,
            viewDefinition("SELECT 1 AS a", listOf(col("a", BIGINT))),
            mapOf("custom.lineage" to "v1"),
        )

        val v2 = viewDefinition(
            sql = "SELECT 2 AS b",
            columns = listOf(col("b", VARCHAR, comment = "v2 col comment")),
            comment = "v2 view comment",
        )
        val result = runWithParkedWrite(
            parkedOperation = { metadataA ->
                metadataA.setViewComment(session, viewName, Optional.of("stale v1 comment"))
            },
            concurrentCommit = {
                metadataB.createView(session, viewName, v2, emptyMap(), true)
            },
        )

        assertConflict(result.failure)
        assertThat(result.calls).containsExactly("setViewTag")

        val active = requireView(viewName)
        assertThat(active.sql).isEqualTo("SELECT 2 AS b")
        assertThat(active.columnAliases).containsExactly("b")
        assertThat(active.comment).isEqualTo("v2 view comment")
        val decoded = DucklakeTrinoViewCodec.decode(active, viewName)
        assertColumns(decoded, col("b", VARCHAR, comment = "v2 col comment"))
    }

    @Test
    fun setViewColumnCommentConflictsWhenConcurrentReplaceRemovesColumn() {
        val viewName = SchemaTableName("test_schema", "col_comment_vs_replace")
        metadataB.createView(
            session,
            viewName,
            viewDefinition("SELECT 1 AS a, 'x' AS old_col", listOf(col("a", BIGINT), col("old_col", VARCHAR))),
            emptyMap(),
            false,
        )

        val v2 = viewDefinition(
            sql = "SELECT 2 AS a, 3 AS new_col",
            columns = listOf(col("a", BIGINT), col("new_col", BIGINT)),
            comment = "v2 schema",
        )
        val result = runWithParkedWrite(
            parkedOperation = { metadataA ->
                metadataA.setViewColumnComment(session, viewName, "old_col", Optional.of("stale old_col comment"))
            },
            concurrentCommit = {
                metadataB.createView(session, viewName, v2, emptyMap(), true)
            },
        )

        assertConflict(result.failure)
        assertThat(result.calls).containsExactly("setViewTag")

        val active = requireView(viewName)
        assertThat(active.sql).isEqualTo("SELECT 2 AS a, 3 AS new_col")
        assertThat(active.columnAliases).containsExactly("a", "new_col")
        assertThat(active.comment).isEqualTo("v2 schema")
        assertThat(active.tags).doesNotContainKey(DucklakeTrinoViewCodec.TAG_COLUMN_COMMENTS)
    }

    @Test
    fun setViewColumnCommentConflictsWhenConcurrentColumnCommentCommits() {
        val viewName = SchemaTableName("test_schema", "col_comment_vs_col_comment")
        metadataB.createView(
            session,
            viewName,
            viewDefinition("SELECT 1 AS a, 'x' AS b", listOf(col("a", BIGINT), col("b", VARCHAR))),
            emptyMap(),
            false,
        )
        val initialBeginSnapshot = requireView(viewName).beginSnapshot

        val result = runWithParkedWrite(
            parkedOperation = { metadataA ->
                metadataA.setViewColumnComment(session, viewName, "a", Optional.of("comment a"))
            },
            concurrentCommit = {
                metadataB.setViewColumnComment(session, viewName, "b", Optional.of("comment b"))
            },
        )

        assertConflict(result.failure)
        assertThat(result.calls).containsExactly("setViewTag")

        val active = requireView(viewName)
        assertThat(active.beginSnapshot).isEqualTo(initialBeginSnapshot)
        val decoded = DucklakeTrinoViewCodec.decode(active, viewName)
        assertColumns(
            decoded,
            col("a", BIGINT),
            col("b", VARCHAR, comment = "comment b"),
        )
    }

    @Test
    fun commentsUseSetViewTagPreserveViewMetadataAndSucceedAcrossUnrelatedCommits() {
        val viewName = SchemaTableName("test_schema", "unrelated_commit_comments")
        val initialDef = viewDefinition(
            sql = "SELECT 1 AS a, 'x' AS b",
            columns = listOf(col("a", BIGINT), col("b", VARCHAR)),
            owner = "alice",
        )
        createViewWithCustomTag(
            viewName,
            initialDef,
            mapOf("custom.team" to "analytics", "custom.tier" to "gold"),
        )
        val initial = requireView(viewName)

        val viewCommentResult = runWithParkedWrite(
            parkedOperation = { metadataA ->
                metadataA.setViewComment(session, viewName, Optional.of("view comment"))
            },
            concurrentCommit = {
                rawCatalog.createTable(
                    "test_schema",
                    "unrelated_table_1",
                    listOf(TableColumnSpec.leaf("id", "int64", true)),
                    null,
                    null,
                )
            },
        )
        assertThat(viewCommentResult.failure).isNull()
        assertThat(viewCommentResult.calls).containsExactly("setViewTag")

        val afterViewComment = requireView(viewName)
        assertThat(afterViewComment.viewId).isEqualTo(initial.viewId)
        assertThat(afterViewComment.beginSnapshot).isEqualTo(initial.beginSnapshot)
        assertThat(afterViewComment.sql).isEqualTo(initial.sql)
        assertThat(afterViewComment.dialect).isEqualTo(initial.dialect)
        assertThat(afterViewComment.columnAliases).isEqualTo(initial.columnAliases)
        assertThat(afterViewComment.comment).isEqualTo("view comment")
        assertThat(afterViewComment.tags)
            .containsEntry("custom.team", "analytics")
            .containsEntry("custom.tier", "gold")
            .containsEntry(DucklakeTrinoViewCodec.TAG_OWNER, "alice")

        val colCommentResult = runWithParkedWrite(
            parkedOperation = { metadataA ->
                metadataA.setViewColumnComment(session, viewName, "a", Optional.of("column a note"))
            },
            concurrentCommit = {
                metadataB.createView(
                    session,
                    SchemaTableName("test_schema", "unrelated_view_1"),
                    viewDefinition("SELECT 9 AS z", listOf(col("z", BIGINT))),
                    emptyMap(),
                    false,
                )
            },
        )
        assertThat(colCommentResult.failure).isNull()
        assertThat(colCommentResult.calls).containsExactly("setViewTag")

        val afterColComment = requireView(viewName)
        assertThat(afterColComment.beginSnapshot).isEqualTo(initial.beginSnapshot)
        assertThat(afterColComment.sql).isEqualTo(initial.sql)
        assertThat(afterColComment.columnAliases).isEqualTo(initial.columnAliases)
        assertThat(afterColComment.comment).isEqualTo("view comment")
        assertThat(afterColComment.tags)
            .containsEntry("custom.team", "analytics")
            .containsEntry("custom.tier", "gold")
            .containsEntry(DucklakeTrinoViewCodec.TAG_OWNER, "alice")
        assertColumns(
            DucklakeTrinoViewCodec.decode(afterColComment, viewName),
            col("a", BIGINT, comment = "column a note"),
            col("b", VARCHAR),
        )

        // Clearing both comments also uses setViewTag and keeps original view row + custom tags intact.
        metadataB.setViewComment(session, viewName, Optional.empty())
        metadataB.setViewColumnComment(session, viewName, "a", Optional.empty())
        val afterClear = requireView(viewName)
        assertThat(afterClear.beginSnapshot).isEqualTo(initial.beginSnapshot)
        assertThat(afterClear.comment).isNull()
        assertThat(afterClear.tags)
            .doesNotContainKey(DucklakeView.COMMENT_TAG_KEY)
            .doesNotContainKey(DucklakeTrinoViewCodec.TAG_COLUMN_COMMENTS)
            .containsEntry("custom.team", "analytics")
            .containsEntry("custom.tier", "gold")
    }

    @Test
    fun setViewCommentConflictsWhenConcurrentWriterSwapsToNonTrinoView() {
        val viewName = SchemaTableName("test_schema", "comment_vs_duckdb_swap")
        metadataB.createView(
            session,
            viewName,
            viewDefinition("SELECT 1 AS a", listOf(col("a", BIGINT))),
            emptyMap(),
            false,
        )

        var duckdbViewId = -1L
        val result = runWithParkedWrite(
            parkedOperation = { metadataA ->
                metadataA.setViewComment(session, viewName, Optional.of("hijacked comment"))
            },
            concurrentCommit = {
                rawCatalog.dropView("test_schema", viewName.tableName)
                rawCatalog.createView(
                    "test_schema",
                    viewName.tableName,
                    "SELECT 42 AS answer",
                    "duckdb",
                    listOf("answer"),
                    mapOf(DucklakeView.COMMENT_TAG_KEY to "owned by duckdb"),
                )
                duckdbViewId = requireView(viewName).viewId
            },
        )

        assertConflict(result.failure)
        assertThat(result.calls).containsExactly("setViewTag")

        val active = requireView(viewName)
        assertThat(active.viewId).isEqualTo(duckdbViewId)
        assertThat(active.dialect).isEqualTo("duckdb")
        assertThat(active.sql).isEqualTo("SELECT 42 AS answer")
        assertThat(active.comment).isEqualTo("owned by duckdb")
    }

    @Test
    fun createOrReplaceViewUsesVersionedReplaceAndConflictsOnConcurrentReplace() {
        val viewName = SchemaTableName("test_schema", "replace_vs_replace")
        metadataB.createView(
            session,
            viewName,
            viewDefinition("SELECT 1 AS a", listOf(col("a", BIGINT))),
            emptyMap(),
            false,
        )

        val result = runWithParkedWrite(
            parkedOperation = { metadataA ->
                metadataA.createView(
                    session,
                    viewName,
                    viewDefinition("SELECT 100 AS from_a", listOf(col("from_a", BIGINT))),
                    emptyMap(),
                    true,
                )
            },
            concurrentCommit = {
                metadataB.createView(
                    session,
                    viewName,
                    viewDefinition("SELECT 200 AS from_b", listOf(col("from_b", BIGINT))),
                    emptyMap(),
                    true,
                )
            },
        )

        assertConflict(result.failure)
        assertThat(result.calls).containsExactly("replaceViewMetadata(precondition)")

        val active = requireView(viewName)
        assertThat(active.sql).isEqualTo("SELECT 200 AS from_b")
        assertThat(active.columnAliases).containsExactly("from_b")
    }

    @Test
    fun createOrReplaceViewConflictsWhenConcurrentWriterSwapsToNonTrinoView() {
        val viewName = SchemaTableName("test_schema", "replace_vs_duckdb_swap")
        metadataB.createView(
            session,
            viewName,
            viewDefinition("SELECT 1 AS a", listOf(col("a", BIGINT))),
            emptyMap(),
            false,
        )

        var duckdbViewId = -1L
        val result = runWithParkedWrite(
            parkedOperation = { metadataA ->
                metadataA.createView(
                    session,
                    viewName,
                    viewDefinition("SELECT 999 AS hijacked", listOf(col("hijacked", BIGINT))),
                    emptyMap(),
                    true,
                )
            },
            concurrentCommit = {
                rawCatalog.dropView("test_schema", viewName.tableName)
                rawCatalog.createView(
                    "test_schema",
                    viewName.tableName,
                    "SELECT 77 AS answer",
                    "duckdb",
                    listOf("answer"),
                    mapOf(DucklakeView.COMMENT_TAG_KEY to "duckdb original"),
                )
                duckdbViewId = requireView(viewName).viewId
            },
        )

        assertConflict(result.failure)
        assertThat(result.calls).containsExactly("replaceViewMetadata(precondition)")

        val active = requireView(viewName)
        assertThat(active.viewId).isEqualTo(duckdbViewId)
        assertThat(active.dialect).isEqualTo("duckdb")
        assertThat(active.sql).isEqualTo("SELECT 77 AS answer")
        assertThat(active.comment).isEqualTo("duckdb original")
    }

    @Test
    fun createOrReplaceSucceedsAcrossUnrelatedCommitAndKeepsOwnershipAndVariantRules() {
        val owned = SchemaTableName("test_schema", "replace_unrelated_commit")
        metadataB.createView(
            session,
            owned,
            viewDefinition("SELECT 1 AS a", listOf(col("a", BIGINT))),
            emptyMap(),
            false,
        )
        val originalViewId = requireView(owned).viewId

        val replaceResult = runWithParkedWrite(
            parkedOperation = { metadataA ->
                metadataA.createView(
                    session,
                    owned,
                    viewDefinition("SELECT 2 AS b", listOf(col("b", VARCHAR))),
                    emptyMap(),
                    true,
                )
            },
            concurrentCommit = {
                rawCatalog.createTable(
                    "test_schema",
                    "unrelated_table_2",
                    listOf(TableColumnSpec.leaf("id", "int64", true)),
                    null,
                    null,
                )
            },
        )
        assertThat(replaceResult.failure).isNull()
        assertThat(replaceResult.calls).containsExactly("replaceViewMetadata(precondition)")
        val replaced = requireView(owned)
        assertThat(replaced.viewId).isEqualTo(originalViewId)
        assertThat(replaced.sql).isEqualTo("SELECT 2 AS b")
        assertThat(replaced.columnAliases).containsExactly("b")

        // Trino-family variant and unreadable plain-trino views remain replaceable via versioned CAS,
        // while comments on them still fail loudly with INVALID_VIEW without mutating the catalog.
        val variant = SchemaTableName("test_schema", "variant_view")
        val unreadable = SchemaTableName("test_schema", "unreadable_trino_view")
        rawCatalog.createView("test_schema", variant.tableName, "SELECT 1 AS a", "trino/other", listOf("a"), emptyMap())
        rawCatalog.createView("test_schema", unreadable.tableName, "SELECT 1 AS a", "trino", listOf("a"), emptyMap())
        val variantViewId = requireView(variant).viewId
        val unreadableViewId = requireView(unreadable).viewId
        val snapBeforeInvalidComments = rawCatalog.currentSnapshotId

        for (target in listOf(variant, unreadable)) {
            assertThatThrownBy { metadataB.setViewComment(session, target, Optional.of("nope")) }
                .isInstanceOf(TrinoException::class.java)
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(INVALID_VIEW.toErrorCode())
            assertThatThrownBy { metadataB.setViewColumnComment(session, target, "a", Optional.of("nope")) }
                .isInstanceOf(TrinoException::class.java)
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(INVALID_VIEW.toErrorCode())
        }
        assertThat(rawCatalog.currentSnapshotId).isEqualTo(snapBeforeInvalidComments)

        metadataB.createView(session, variant, viewDefinition("SELECT 7 AS a", listOf(col("a", BIGINT))), emptyMap(), true)
        metadataB.createView(session, unreadable, viewDefinition("SELECT 8 AS a", listOf(col("a", BIGINT))), emptyMap(), true)
        assertThat(requireView(variant).viewId).isEqualTo(variantViewId)
        assertThat(requireView(variant).dialect).isEqualTo(DucklakeTrinoViewCodec.DIALECT)
        assertThat(requireView(variant).sql).isEqualTo("SELECT 7 AS a")
        assertThat(requireView(unreadable).viewId).isEqualTo(unreadableViewId)
        assertThat(requireView(unreadable).sql).isEqualTo("SELECT 8 AS a")

        // Hidden non-Trino view stays deterministically refused for replace and comments.
        val duckdbView = SchemaTableName("test_schema", "duckdb_view")
        rawCatalog.createView("test_schema", duckdbView.tableName, "SELECT 1 AS a", "duckdb", listOf("a"), emptyMap())
        val snapBeforeDuckdbRefusals = rawCatalog.currentSnapshotId

        assertThatThrownBy {
            metadataB.createView(session, duckdbView, viewDefinition("SELECT 9 AS a", listOf(col("a", BIGINT))), emptyMap(), true)
        }
            .isInstanceOf(TrinoException::class.java)
            .hasMessageContaining("non-Trino dialect 'duckdb'")
            .extracting { (it as TrinoException).errorCode }
            .isEqualTo(ALREADY_EXISTS.toErrorCode())
        assertThatThrownBy { metadataB.setViewComment(session, duckdbView, Optional.of("nope")) }
            .isInstanceOf(ViewNotFoundException::class.java)
        assertThatThrownBy { metadataB.setViewColumnComment(session, duckdbView, "a", Optional.of("nope")) }
            .isInstanceOf(ViewNotFoundException::class.java)
        assertThat(rawCatalog.currentSnapshotId).isEqualTo(snapBeforeDuckdbRefusals)
    }

    private data class ParkedRunResult(
        val failure: Throwable?,
        val calls: List<String>,
    )

    private fun runWithParkedWrite(
        parkedOperation: (DucklakeMetadata) -> Unit,
        concurrentCommit: () -> Unit,
    ): ParkedRunResult {
        val parked = CountDownLatch(1)
        val resume = CountDownLatch(1)
        val calls = mutableListOf<String>()
        val hookFailure = AtomicReference<Throwable?>()

        fun parkOnce() {
            parked.countDown()
            if (!resume.await(10, TimeUnit.SECONDS)) {
                val timeout = AssertionError("Timed out waiting to resume parked writer")
                hookFailure.compareAndSet(null, timeout)
                throw timeout
            }
        }

        val parkedCatalog = object : DucklakeCatalog by rawCatalog {
            override fun setViewTag(
                schemaName: String,
                viewName: String,
                tagKey: String,
                tagValue: String?,
                precondition: ViewMetadataPrecondition,
            ) {
                calls += "setViewTag"
                parkOnce()
                rawCatalog.setViewTag(schemaName, viewName, tagKey, tagValue, precondition)
            }

            override fun replaceViewMetadata(
                schemaName: String,
                viewName: String,
                sql: String,
                dialect: String,
                columnAliases: List<String>,
                tags: Map<String, String?>,
            ) {
                calls += "replaceViewMetadata(unversioned)"
                parkOnce()
                rawCatalog.replaceViewMetadata(schemaName, viewName, sql, dialect, columnAliases, tags)
            }

            override fun replaceViewMetadata(
                schemaName: String,
                viewName: String,
                sql: String,
                dialect: String,
                columnAliases: List<String>,
                tags: Map<String, String?>,
                precondition: ViewMetadataPrecondition,
            ) {
                calls += "replaceViewMetadata(precondition)"
                parkOnce()
                rawCatalog.replaceViewMetadata(schemaName, viewName, sql, dialect, columnAliases, tags, precondition)
            }
        }
        val metadataA = testingDucklakeMetadata(parkedCatalog, typeConverter)

        val executor = Executors.newSingleThreadExecutor()
        try {
            val future = executor.submit<Throwable?> {
                try {
                    parkedOperation(metadataA)
                    null
                }
                catch (t: Throwable) {
                    t
                }
            }
            assertThat(parked.await(10, TimeUnit.SECONDS))
                .`as`("Session A should reach the catalog write seam after reading the view")
                .isTrue()
            try {
                concurrentCommit()
            }
            finally {
                resume.countDown()
            }
            val failure = future.get(10, TimeUnit.SECONDS)
            hookFailure.get()?.let { throw it }
            return ParkedRunResult(failure, calls.toList())
        }
        finally {
            resume.countDown()
            executor.shutdownNow()
        }
    }

    private fun assertConflict(failure: Throwable?) {
        assertThat(failure)
            .isInstanceOf(TrinoException::class.java)
            .hasCauseInstanceOf(LogicalConflictException::class.java)
        val trino = failure as TrinoException
        assertThat(trino.errorCode).isEqualTo(TRANSACTION_CONFLICT.toErrorCode())
    }

    private fun createViewWithCustomTag(
        viewName: SchemaTableName,
        definition: ConnectorViewDefinition,
        extraTags: Map<String, String>,
    ) {
        val encoded = DucklakeTrinoViewCodec.encode(definition)
        val allTags = LinkedHashMap<String, String?>(encoded.tags)
        allTags.putAll(extraTags)
        rawCatalog.createView(
            viewName.schemaName,
            viewName.tableName,
            definition.originalSql,
            DucklakeTrinoViewCodec.DIALECT,
            encoded.columnAliases,
            allTags,
        )
    }

    private fun requireView(viewName: SchemaTableName): DucklakeView =
        requireNotNull(rawCatalog.getView(viewName.schemaName, viewName.tableName, rawCatalog.currentSnapshotId)) {
            "Expected active view $viewName"
        }

    private fun assertColumns(decoded: ConnectorViewDefinition, vararg expected: ViewColumn) {
        assertThat(decoded.columns.map { Triple(it.name, it.type.id, it.comment) })
            .containsExactly(*expected.map { Triple(it.name, it.type.id, it.comment) }.toTypedArray())
    }

    private fun col(name: String, type: io.trino.spi.type.Type, comment: String? = null): ViewColumn =
        ViewColumn(name, type.typeId, Optional.ofNullable(comment))

    private fun viewDefinition(
        sql: String,
        columns: List<ViewColumn>,
        comment: String? = null,
        owner: String? = null,
    ): ConnectorViewDefinition = ConnectorViewDefinition(
        sql,
        Optional.of("ducklake"),
        Optional.of("test_schema"),
        columns,
        Optional.ofNullable(comment),
        Optional.ofNullable(owner),
        owner == null,
        emptyList(),
    )
}
