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

import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.READ_SNAPSHOT_ID
import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.READ_SNAPSHOT_TIMESTAMP
import io.trino.Session
import io.trino.metadata.QualifiedObjectName
import io.trino.plugin.base.security.AllowAllSystemAccessControl
import io.trino.spi.connector.CatalogSchemaTableName
import io.trino.spi.connector.ColumnSchema
import io.trino.spi.security.Identity
import io.trino.spi.security.SystemSecurityContext
import io.trino.spi.security.ViewExpression
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.RowType
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.testing.MaterializedRow
import io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.SELECT_COLUMN
import io.trino.testing.TestingAccessControlManager.privilege
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.time.Instant

/**
 * Regression suite for complete change-feed history access-control semantics and snapshot-pin
 * coverage:
 *
 * - Intermediate table aliases (`a -> b(events) -> c`) where policies exist on `b`.
 * - Dropped renamed aliases (`a(events) -> b -> DROP TABLE b`) where policies exist on `b`.
 * - Nested `STRUCT` type evolution with type-sensitive column masks (both intermediate
 *   add/drop inside the feed window and raw parent `"struct"` type strings).
 * - Distinct pinned aliases under session (`read_snapshot_id` / `read_snapshot_timestamp`) and
 *   catalog (`ducklake.default-snapshot-id` / `ducklake.default-snapshot-timestamp`) pins.
 *
 * SAME_THREAD: mutates the shared [io.trino.testing.TestingAccessControlManager] and catalog state.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeChangeFeedAccessControlHistory : AbstractDucklakeIntegrationTest() {
    override fun isolatedCatalogName(): String = "change-feed-access-history"

    private fun userSession(user: String): Session = Session.builder(session)
            .setIdentity(Identity.ofUser(user))
            .build()

    private fun latestSnapshot(bareTable: String): Long =
            computeScalar("SELECT max(snapshot_id) FROM test_schema.\"$bareTable\$snapshots\"") as Long

    private fun rows(session: Session, sql: String): List<MaterializedRow> =
            computeActual(session, sql).materializedRows

    private fun snapshotTimestamp(snapshotId: Long): Instant {
        openCatalogConnection().use { conn ->
            conn.prepareStatement("SELECT snapshot_time FROM ducklake_snapshot WHERE snapshot_id = ?").use { stmt ->
                stmt.setLong(1, snapshotId)
                stmt.executeQuery().use { rs ->
                    assertThat(rs.next()).isTrue()
                    return rs.getTimestamp(1).toInstant()
                }
            }
        }
    }

    private fun catalogDataPath(): String {
        openCatalogConnection().use { conn ->
            conn.prepareStatement("SELECT value FROM ducklake_metadata WHERE key = 'data_path'").use { stmt ->
                stmt.executeQuery().use { rs ->
                    assertThat(rs.next()).isTrue()
                    return rs.getString(1)
                }
            }
        }
    }

    private fun isolatedCatalogConfig(): DucklakeConfig {
        val server = DucklakeTestCatalogEnvironment.getServer()
        val databaseName = "ducklake_" + isolatedCatalogName().replace('-', '_')
        return DucklakeConfig()
                .setCatalogDatabaseUrl(server.getJdbcUrl(databaseName))
                .setCatalogDatabaseUser(server.getUser())
                .setCatalogDatabasePassword(server.getPassword())
                .setDataPath(catalogDataPath())
    }

    @Test
    fun intermediateTableAliasInWindowBlocksChangeFeeds() {
        val bareA = "cf_mid_a"
        val bareB = "cf_mid_b"
        val bareC = "cf_mid_c"
        val rowFiltered = userSession("restricted_mid_row")
        val colMasked = userSession("restricted_mid_col")
        val deniedUser = userSession("restricted_mid_deny")
        val authorized = userSession("authorized_mid_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE test_schema.$bareA (id INTEGER, secret VARCHAR)")
            computeActual("ALTER TABLE test_schema.$bareA RENAME TO $bareB")
            computeActual("INSERT INTO test_schema.$bareB VALUES (1, 'public'), (2, 'classified')")
            val sInsert = latestSnapshot(bareB)
            computeActual("DELETE FROM test_schema.$bareB WHERE id = 2")
            computeActual("ALTER TABLE test_schema.$bareB RENAME TO $bareC")
            val sEnd = latestSnapshot(bareC)

            // Policies exist on the intermediate alias B active when the events were written.
            val midQon = QualifiedObjectName("ducklake", "test_schema", bareB)
            accessControl.rowFilter(
                    midQon,
                    "restricted_mid_row",
                    ViewExpression.builder().identity("restricted_mid_row").expression("id = 1").build())
            accessControl.columnMask(
                    midQon,
                    "secret",
                    "restricted_mid_col",
                    ViewExpression.builder().identity("restricted_mid_col").expression("'REDACTED'").build())
            accessControl.deny(privilege("restricted_mid_deny", bareB, SELECT_COLUMN))

            for (feed in ALL_FEEDS) {
                val sql = "SELECT * FROM TABLE(ducklake.system.$feed('test_schema', '$bareC', $sInsert, $sEnd))"
                assertQueryFails(rowFiltered, sql, "Row filtering not supported")
                assertQueryFails(colMasked, sql, "Column masking not supported")
                assertQueryFails(deniedUser, sql, "Access Denied:.*")
            }

            assertThat(rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_insertions('test_schema', '$bareC', $sInsert, $sEnd)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(1, "public"), listOf(2, "classified"))
            assertThat(rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_deletions('test_schema', '$bareC', $sInsert, $sEnd)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(2, "classified"))
            assertThat(rows(
                    authorized,
                    "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('test_schema', '$bareC', $sInsert, $sEnd)) " +
                            "ORDER BY change_type, id")
                    .map { it.fields })
                    .containsExactly(
                            listOf("delete", 2, "classified"),
                            listOf("insert", 1, "public"),
                            listOf("insert", 2, "classified"))
        }
        finally {
            accessControl.reset()
            tryDropTable("test_schema.$bareC")
            tryDropTable("test_schema.$bareB")
            tryDropTable("test_schema.$bareA")
        }
    }

    @Test
    fun droppedRenamedTableAliasAfterEndSnapshotBlocksChangeFeeds() {
        val bareA = "cf_drop_a"
        val bareB = "cf_drop_b"
        val rowFiltered = userSession("restricted_drop_row")
        val colMasked = userSession("restricted_drop_col")
        val deniedUser = userSession("restricted_drop_deny")
        val authorized = userSession("authorized_drop_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE test_schema.$bareA (id INTEGER, secret VARCHAR)")
            computeActual("INSERT INTO test_schema.$bareA VALUES (1, 'public'), (2, 'classified')")
            val sInsert = latestSnapshot(bareA)
            computeActual("DELETE FROM test_schema.$bareA WHERE id = 2")
            val sEnd = latestSnapshot(bareA)
            computeActual("ALTER TABLE test_schema.$bareA RENAME TO $bareB")
            computeActual("DROP TABLE test_schema.$bareB")

            // Policies exist on the renamed alias B that was subsequently dropped.
            val droppedQon = QualifiedObjectName("ducklake", "test_schema", bareB)
            accessControl.rowFilter(
                    droppedQon,
                    "restricted_drop_row",
                    ViewExpression.builder().identity("restricted_drop_row").expression("id = 1").build())
            accessControl.columnMask(
                    droppedQon,
                    "secret",
                    "restricted_drop_col",
                    ViewExpression.builder().identity("restricted_drop_col").expression("'REDACTED'").build())
            accessControl.deny(privilege("restricted_drop_deny", bareB, SELECT_COLUMN))

            for (feed in ALL_FEEDS) {
                val sql = "SELECT * FROM TABLE(ducklake.system.$feed('test_schema', '$bareA', $sInsert, $sEnd))"
                assertQueryFails(rowFiltered, sql, "Row filtering not supported")
                assertQueryFails(colMasked, sql, "Column masking not supported")
                assertQueryFails(deniedUser, sql, "Access Denied:.*")
            }

            assertThat(rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_insertions('test_schema', '$bareA', $sInsert, $sEnd)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(1, "public"), listOf(2, "classified"))
            assertThat(rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_deletions('test_schema', '$bareA', $sInsert, $sEnd)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(2, "classified"))
            assertThat(rows(
                    authorized,
                    "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('test_schema', '$bareA', $sInsert, $sEnd)) " +
                            "ORDER BY change_type, id")
                    .map { it.fields })
                    .containsExactly(
                            listOf("delete", 2, "classified"),
                            listOf("insert", 1, "public"),
                            listOf("insert", 2, "classified"))
        }
        finally {
            accessControl.reset()
            tryDropTable("test_schema.$bareB")
            tryDropTable("test_schema.$bareA")
        }
    }

    @Test
    fun intermediateNestedStructTypeChangeBlocksTypeSensitiveColumnMask() {
        val bare = "cf_nested_mid"
        val table = "test_schema.$bare"
        val maskedRowType = RowType.from(listOf(RowType.field("a", INTEGER), RowType.field("b", VARCHAR)))
        try {
            computeActual("CREATE TABLE $table (id INTEGER, payload ROW(a INTEGER))")
            computeActual("ALTER TABLE $table ADD COLUMN payload.b VARCHAR")
            computeActual("INSERT INTO $table VALUES (1, CAST(ROW(10, 'secret-1') AS ROW(a INTEGER, b VARCHAR))), " +
                    "(2, CAST(ROW(20, 'secret-2') AS ROW(a INTEGER, b VARCHAR)))")
            val sInsert = latestSnapshot(bare)
            computeActual("DELETE FROM $table WHERE id = 2")
            computeActual("ALTER TABLE $table DROP COLUMN payload.b")
            val sEnd = latestSnapshot(bare)

            val systemAccessControl = typeSensitiveMaskSystemAccessControl(
                    user = "restricted_nested_user",
                    target = CatalogSchemaTableName("ducklake", "test_schema", bare),
                    columnName = "payload",
                    requiredType = maskedRowType,
                    expression = "CAST(ROW(0, 'REDACTED') AS ROW(a INTEGER, b VARCHAR))")

            DucklakeQueryRunner.builder()
                    .useCatalog(isolatedCatalogConfig())
                    .setSystemAccessControl(systemAccessControl)
                    .build()
                    .use { maskedRunner ->
                        val restricted = Session.builder(maskedRunner.defaultSession)
                                .setIdentity(Identity.ofUser("restricted_nested_user"))
                                .build()
                        val authorized = Session.builder(maskedRunner.defaultSession)
                                .setIdentity(Identity.ofUser("authorized_nested_user"))
                                .build()

                        // Base table time travel at sInsert verifies the type-sensitive mask fires on ROW(a INT, b VARCHAR).
                        val maskedBase = maskedRunner.execute(
                                restricted,
                                "SELECT id, payload.a, payload.b FROM $table FOR VERSION AS OF $sInsert ORDER BY id")
                                .materializedRows
                        assertThat(maskedBase.map { it.fields }).containsExactly(
                                listOf(1, 0, "REDACTED"),
                                listOf(2, 0, "REDACTED"))

                        for (feed in ALL_FEEDS) {
                            assertThatThrownBy {
                                maskedRunner.execute(
                                        restricted,
                                        "SELECT * FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sEnd))")
                            }.hasMessageContaining("Column masking not supported")
                        }

                        assertThat(maskedRunner.execute(
                                authorized,
                                "SELECT id, payload.a FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', $sInsert, $sEnd)) ORDER BY id")
                                .materializedRows.map { it.fields })
                                .containsExactly(listOf(1, 10), listOf(2, 20))
                        assertThat(maskedRunner.execute(
                                authorized,
                                "SELECT id, payload.a FROM TABLE(ducklake.system.table_deletions('test_schema', '$bare', $sInsert, $sEnd)) ORDER BY id")
                                .materializedRows.map { it.fields })
                                .containsExactly(listOf(2, 20))
                        assertThat(maskedRunner.execute(
                                authorized,
                                "SELECT change_type, id, payload.a FROM TABLE(ducklake.system.table_changes('test_schema', '$bare', $sInsert, $sEnd)) " +
                                        "ORDER BY change_type, id")
                                .materializedRows.map { it.fields })
                                .containsExactly(
                                        listOf("delete", 2, 20),
                                        listOf("insert", 1, 10),
                                        listOf("insert", 2, 20))
                    }
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun narrowedDeleteWindowStillEnforcesPreStartSourceAliasPolicies() {
        val bareSrc = "cf_prestart_src"
        val bareDst = "cf_prestart_dst"
        val rowFiltered = userSession("restricted_prestart_row")
        val colMasked = userSession("restricted_prestart_col")
        val deniedUser = userSession("restricted_prestart_deny")
        val authorized = userSession("authorized_prestart_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE test_schema.$bareSrc (id INTEGER, secret VARCHAR)")
            computeActual("INSERT INTO test_schema.$bareSrc VALUES (1, 'public'), (2, 'classified')")
            computeActual("ALTER TABLE test_schema.$bareSrc RENAME TO $bareDst")
            computeActual("DELETE FROM test_schema.$bareDst WHERE id = 2")
            val sDelete = latestSnapshot(bareDst)
            computeActual("INSERT INTO test_schema.$bareDst VALUES (3, 'after-rename')")
            val sAfter = latestSnapshot(bareDst)

            // Policies exist ONLY on the pre-START source alias that wrote the deleted row's preimage.
            val srcQon = QualifiedObjectName("ducklake", "test_schema", bareSrc)
            accessControl.rowFilter(
                    srcQon,
                    "restricted_prestart_row",
                    ViewExpression.builder().identity("restricted_prestart_row").expression("id = 1").build())
            accessControl.columnMask(
                    srcQon,
                    "secret",
                    "restricted_prestart_col",
                    ViewExpression.builder().identity("restricted_prestart_col").expression("'REDACTED'").build())
            accessControl.deny(privilege("restricted_prestart_deny", bareSrc, SELECT_COLUMN))

            // Deletion-capable feeds starting AT sDelete (after the rename) must still enforce
            // pre-START source alias policies because delete preimages are read from earlier files.
            for (feed in listOf("table_deletions", "table_changes")) {
                for (endSnap in listOf(sDelete, sAfter)) {
                    val sql = "SELECT * FROM TABLE(ducklake.system.$feed('test_schema', '$bareDst', $sDelete, $endSnap))"
                    assertQueryFails(rowFiltered, sql, "Row filtering not supported")
                    assertQueryFails(colMasked, sql, "Column masking not supported")
                    assertQueryFails(deniedUser, sql, "Access Denied:.*")
                }
            }

            // Insertions-only feed starting AT sDelete never reads pre-START preimages and can keep START.
            val insertSql = "SELECT id, secret FROM TABLE(ducklake.system.table_insertions('test_schema', '$bareDst', $sDelete, $sAfter)) ORDER BY id"
            for (user in listOf(rowFiltered, colMasked, deniedUser, authorized)) {
                assertThat(rows(user, insertSql).map { it.fields })
                        .containsExactly(listOf(3, "after-rename"))
            }

            assertThat(rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_deletions('test_schema', '$bareDst', $sDelete, $sAfter)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(2, "classified"))
            assertThat(rows(
                    authorized,
                    "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('test_schema', '$bareDst', $sDelete, $sAfter)) " +
                            "ORDER BY change_type, id")
                    .map { it.fields })
                    .containsExactly(
                            listOf("delete", 2, "classified"),
                            listOf("insert", 3, "after-rename"))
        }
        finally {
            accessControl.reset()
            tryDropTable("test_schema.$bareDst")
            tryDropTable("test_schema.$bareSrc")
        }
    }

    @Test
    fun distinctPinnedAliasEnforcedUnderSessionIdAndTimestampPins() {
        val bareA = "cf_spin_a"
        val bareB = "cf_spin_b"
        val bareC = "cf_spin_c"
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE test_schema.$bareA (id INTEGER, secret VARCHAR)")
            computeActual("INSERT INTO test_schema.$bareA VALUES (1, 'public'), (2, 'classified')")
            val sInsert = latestSnapshot(bareA)
            computeActual("DELETE FROM test_schema.$bareA WHERE id = 2")
            val sEnd = latestSnapshot(bareA)
            computeActual("ALTER TABLE test_schema.$bareA RENAME TO $bareB")
            val sPinned = latestSnapshot(bareB)
            val pinnedTimestamp = snapshotTimestamp(sPinned)
            Thread.sleep(5)
            computeActual("ALTER TABLE test_schema.$bareB RENAME TO $bareC")
            val sCurrent = latestSnapshot(bareC)
            assertThat(snapshotTimestamp(sCurrent)).isAfter(pinnedTimestamp)

            val pinnedQon = QualifiedObjectName("ducklake", "test_schema", bareB)
            accessControl.rowFilter(
                    pinnedQon,
                    "restricted_spin_row",
                    ViewExpression.builder().identity("restricted_spin_row").expression("id = 1").build())
            accessControl.columnMask(
                    pinnedQon,
                    "secret",
                    "restricted_spin_col",
                    ViewExpression.builder().identity("restricted_spin_col").expression("'REDACTED'").build())

            val pinConfigs = listOf(
                    READ_SNAPSHOT_ID to sPinned.toString(),
                    READ_SNAPSHOT_TIMESTAMP to pinnedTimestamp.toString())
            for ((property, value) in pinConfigs) {
                val restrictedRow = Session.builder(userSession("restricted_spin_row"))
                        .setCatalogSessionProperty("ducklake", property, value)
                        .build()
                val restrictedCol = Session.builder(userSession("restricted_spin_col"))
                        .setCatalogSessionProperty("ducklake", property, value)
                        .build()
                val authorized = Session.builder(userSession("authorized_spin_user"))
                        .setCatalogSessionProperty("ducklake", property, value)
                        .build()

                assertThat(rows(restrictedRow, "SELECT id, secret FROM test_schema.$bareB").map { it.fields })
                        .containsExactly(listOf(1, "public"))
                assertThat(rows(restrictedCol, "SELECT id, secret FROM test_schema.$bareB").map { it.fields })
                        .containsExactly(listOf(1, "REDACTED"))

                for (feed in ALL_FEEDS) {
                    val sql = "SELECT * FROM TABLE(ducklake.system.$feed('test_schema', '$bareA', $sInsert, $sEnd))"
                    assertQueryFails(restrictedRow, sql, "Row filtering not supported")
                    assertQueryFails(restrictedCol, sql, "Column masking not supported")
                }

                assertThat(rows(authorized, "SELECT id, secret FROM test_schema.$bareB").map { it.fields })
                        .containsExactly(listOf(1, "public"))
                assertThat(rows(
                        authorized,
                        "SELECT id, secret FROM TABLE(ducklake.system.table_insertions('test_schema', '$bareA', $sInsert, $sEnd)) ORDER BY id")
                        .map { it.fields })
                        .containsExactly(listOf(1, "public"), listOf(2, "classified"))
                assertThat(rows(
                        authorized,
                        "SELECT id, secret FROM TABLE(ducklake.system.table_deletions('test_schema', '$bareA', $sInsert, $sEnd)) ORDER BY id")
                        .map { it.fields })
                        .containsExactly(listOf(2, "classified"))
                assertThat(rows(
                        authorized,
                        "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('test_schema', '$bareA', $sInsert, $sEnd)) " +
                                "ORDER BY change_type, id")
                        .map { it.fields })
                        .containsExactly(
                                listOf("delete", 2, "classified"),
                                listOf("insert", 1, "public"),
                                listOf("insert", 2, "classified"))
            }
        }
        finally {
            accessControl.reset()
            tryDropTable("test_schema.$bareC")
            tryDropTable("test_schema.$bareB")
            tryDropTable("test_schema.$bareA")
        }
    }

    @Test
    fun distinctPinnedAliasEnforcedUnderCatalogIdAndTimestampPins() {
        val bareA = "cf_cpin_a"
        val bareB = "cf_cpin_b"
        val bareC = "cf_cpin_c"
        try {
            computeActual("CREATE TABLE test_schema.$bareA (id INTEGER, secret VARCHAR)")
            computeActual("INSERT INTO test_schema.$bareA VALUES (1, 'public'), (2, 'classified')")
            val sInsert = latestSnapshot(bareA)
            computeActual("DELETE FROM test_schema.$bareA WHERE id = 2")
            val sEnd = latestSnapshot(bareA)
            computeActual("ALTER TABLE test_schema.$bareA RENAME TO $bareB")
            val sPinned = latestSnapshot(bareB)
            val pinnedTimestamp = snapshotTimestamp(sPinned)
            Thread.sleep(5)
            computeActual("ALTER TABLE test_schema.$bareB RENAME TO $bareC")
            val sCurrent = latestSnapshot(bareC)
            assertThat(snapshotTimestamp(sCurrent)).isAfter(pinnedTimestamp)

            val pinProps = listOf(
                    "ducklake.default-snapshot-id" to sPinned.toString(),
                    "ducklake.default-snapshot-timestamp" to pinnedTimestamp.toString())
            for ((propName, propValue) in pinProps) {
                DucklakeQueryRunner.builder()
                        .useCatalog(isolatedCatalogConfig())
                        .addConnectorProperty(propName, propValue)
                        .build()
                        .use { pinnedRunner ->
                            val ac = pinnedRunner.accessControl
                            ac.rowFilter(
                                    QualifiedObjectName("ducklake", "test_schema", bareB),
                                    "restricted_cpin_row",
                                    ViewExpression.builder().identity("restricted_cpin_row").expression("id = 1").build())
                            ac.columnMask(
                                    QualifiedObjectName("ducklake", "test_schema", bareB),
                                    "secret",
                                    "restricted_cpin_col",
                                    ViewExpression.builder().identity("restricted_cpin_col").expression("'REDACTED'").build())
                            ac.rowFilter(
                                    QualifiedObjectName("ducklake", "test_schema", bareC),
                                    "restricted_cpin_live_row",
                                    ViewExpression.builder().identity("restricted_cpin_live_row").expression("id = 1").build())

                            val restrictedPinRow = Session.builder(pinnedRunner.defaultSession)
                                    .setIdentity(Identity.ofUser("restricted_cpin_row"))
                                    .build()
                            val restrictedPinCol = Session.builder(pinnedRunner.defaultSession)
                                    .setIdentity(Identity.ofUser("restricted_cpin_col"))
                                    .build()
                            val restrictedLiveRow = Session.builder(pinnedRunner.defaultSession)
                                    .setIdentity(Identity.ofUser("restricted_cpin_live_row"))
                                    .build()
                            val authorized = Session.builder(pinnedRunner.defaultSession)
                                    .setIdentity(Identity.ofUser("authorized_cpin_user"))
                                    .build()

                            // Catalog pin resolves base table B and enforces its policies.
                            assertThat(pinnedRunner.execute(restrictedPinRow, "SELECT id, secret FROM test_schema.$bareB")
                                    .materializedRows.map { it.fields })
                                    .containsExactly(listOf(1, "public"))
                            assertThat(pinnedRunner.execute(restrictedPinCol, "SELECT id, secret FROM test_schema.$bareB")
                                    .materializedRows.map { it.fields })
                                    .containsExactly(listOf(1, "REDACTED"))

                            for (feed in ALL_FEEDS) {
                                val sql = "SELECT * FROM TABLE(ducklake.system.$feed('test_schema', '$bareA', $sInsert, $sEnd))"
                                assertThatThrownBy { pinnedRunner.execute(restrictedPinRow, sql) }
                                        .hasMessageContaining("Row filtering not supported")
                                assertThatThrownBy { pinnedRunner.execute(restrictedPinCol, sql) }
                                        .hasMessageContaining("Column masking not supported")
                                assertThatThrownBy { pinnedRunner.execute(restrictedLiveRow, sql) }
                                        .hasMessageContaining("Row filtering not supported")
                            }

                            assertThat(pinnedRunner.execute(authorized, "SELECT id, secret FROM test_schema.$bareB")
                                    .materializedRows.map { it.fields })
                                    .containsExactly(listOf(1, "public"))
                            assertThat(pinnedRunner.execute(
                                    authorized,
                                    "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('test_schema', '$bareA', $sInsert, $sEnd)) " +
                                            "ORDER BY change_type, id")
                                    .materializedRows.map { it.fields })
                                    .containsExactly(
                                            listOf("delete", 2, "classified"),
                                            listOf("insert", 1, "public"),
                                            listOf("insert", 2, "classified"))
                        }
            }
        }
        finally {
            tryDropTable("test_schema.$bareC")
            tryDropTable("test_schema.$bareB")
            tryDropTable("test_schema.$bareA")
        }
    }

    @Test
    fun mixedCaseStoredColumnEnforcesCanonicalAndRawSelectDenialsAcrossAllFeedsWithAllowedControl() {
        val bare = "cf_mixed_case_deny"
        val table = "test_schema.$bare"
        val rawSecret = "S\u00CBCRET"
        val canonicalSecret = "s\u00EBcret"
        val rawPublic = "PublicCol"
        val canonicalDenied = userSession("mixed_canonical_denied_user")
        val rawDenied = userSession("mixed_raw_denied_user")
        val allowed = userSession("mixed_allowed_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE $table (id INTEGER, secret_tmp VARCHAR, public_tmp VARCHAR)")
            openCatalogConnection().use { conn ->
                conn.prepareStatement(
                        "UPDATE ducklake_column SET column_name = ? " +
                                "WHERE table_id = (SELECT table_id FROM ducklake_table WHERE table_name = ? AND end_snapshot IS NULL) " +
                                "AND column_name = ?").use { stmt ->
                    stmt.setString(1, rawSecret)
                    stmt.setString(2, bare)
                    stmt.setString(3, "secret_tmp")
                    assertThat(stmt.executeUpdate()).isEqualTo(1)
                    stmt.setString(1, rawPublic)
                    stmt.setString(2, bare)
                    stmt.setString(3, "public_tmp")
                    assertThat(stmt.executeUpdate()).isEqualTo(1)
                }
            }
            computeActual("INSERT INTO $table VALUES (1, 'classified-1', 'ok-1'), (2, 'classified-2', 'ok-2')")
            val sInsert = latestSnapshot(bare)
            computeActual("DELETE FROM $table WHERE id = 2")
            val sEnd = latestSnapshot(bare)

            accessControl.deny(privilege("mixed_canonical_denied_user", "$bare.$canonicalSecret", SELECT_COLUMN))
            accessControl.deny(privilege("mixed_raw_denied_user", "$bare.$rawSecret", SELECT_COLUMN))

            // Ordinary SQL lowercases identifiers (Locale.ENGLISH), so canonical denial blocks base table SELECT.
            assertQueryFails(canonicalDenied, "SELECT id, \"$canonicalSecret\" FROM $table", "Access Denied:.*")
            assertThat(rows(allowed, "SELECT id, \"$canonicalSecret\", publiccol FROM $table ORDER BY id").map { it.fields })
                    .containsExactly(listOf(1, "classified-1", "ok-1"))

            // All 3 change feeds enforce BOTH canonical ("sëcret") and exact-case raw ("SËCRET") denials.
            for (feed in ALL_FEEDS) {
                val sql = "SELECT * FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sEnd))"
                assertQueryFails(canonicalDenied, sql, "Access Denied:.*")
                assertQueryFails(rawDenied, sql, "Access Denied:.*")
            }

            // Allowed control succeeds across all 3 change feeds.
            assertThat(rows(
                    allowed,
                    "SELECT id, \"$canonicalSecret\", publiccol FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', $sInsert, $sEnd)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(
                            listOf(1, "classified-1", "ok-1"),
                            listOf(2, "classified-2", "ok-2"))
            assertThat(rows(
                    allowed,
                    "SELECT id, \"$canonicalSecret\", publiccol FROM TABLE(ducklake.system.table_deletions('test_schema', '$bare', $sInsert, $sEnd)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(2, "classified-2", "ok-2"))
            assertThat(rows(
                    allowed,
                    "SELECT change_type, id, \"$canonicalSecret\", publiccol FROM TABLE(ducklake.system.table_changes('test_schema', '$bare', $sInsert, $sEnd)) ORDER BY change_type, id")
                    .map { it.fields })
                    .containsExactly(
                            listOf("delete", 2, "classified-2", "ok-2"),
                            listOf("insert", 1, "classified-1", "ok-1"),
                            listOf("insert", 2, "classified-2", "ok-2"))
        }
        finally {
            accessControl.reset()
            tryDropTable(table)
        }
    }

    companion object {
        private val ALL_FEEDS: List<String> = listOf("table_insertions", "table_deletions", "table_changes")

        private fun typeSensitiveMaskSystemAccessControl(
                user: String,
                target: CatalogSchemaTableName,
                columnName: String,
                requiredType: RowType,
                expression: String): AllowAllSystemAccessControl = object : AllowAllSystemAccessControl() {
            override fun getColumnMasks(
                    context: SystemSecurityContext,
                    tableName: CatalogSchemaTableName,
                    columns: List<ColumnSchema>): Map<ColumnSchema, ViewExpression> {
                if (context.identity.user != user || tableName != target) {
                    return emptyMap()
                }
                val match = columns.firstOrNull { it.name == columnName && it.type == requiredType }
                        ?: return emptyMap()
                return mapOf(match to ViewExpression.builder().identity(user).expression(expression).build())
            }
        }
    }
}
