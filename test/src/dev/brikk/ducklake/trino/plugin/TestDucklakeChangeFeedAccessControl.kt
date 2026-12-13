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
import io.trino.Session
import io.trino.metadata.QualifiedObjectName
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ColumnSchema
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorSecurityContext
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.security.Identity
import io.trino.spi.security.ViewExpression
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.testing.MaterializedRow
import io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.SELECT_COLUMN
import io.trino.testing.TestingAccessControlManager.privilege
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.util.Locale
import java.util.Optional

/**
 * Verifies that DuckLake change-feed table functions (`table_insertions`, `table_deletions`,
 * `table_changes`) enforce base-table access controls for restricted Trino identities:
 * row filters and column masks must not be bypassed to disclose hidden rows or unmasked column
 * values, while authorized unmasked users continue to read the full change feed.
 *
 * SAME_THREAD: mutates the shared [io.trino.testing.TestingAccessControlManager] and catalog state.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeChangeFeedAccessControl : AbstractDucklakeIntegrationTest() {
    override fun isolatedCatalogName(): String = "change-feed-access-control"

    private fun userSession(user: String): Session = Session.builder(session)
            .setIdentity(Identity.ofUser(user))
            .build()

    private fun latestSnapshot(bareTable: String): Long =
            latestSnapshot("test_schema", bareTable)

    private fun latestSnapshot(schema: String, bareTable: String): Long =
            computeScalar("SELECT max(snapshot_id) FROM $schema.\"$bareTable\$snapshots\"") as Long

    private fun rows(session: Session, sql: String): List<MaterializedRow> =
            computeActual(session, sql).materializedRows

    @Test
    fun rowFilterBlocksChangeFeedsForRestrictedIdentityWhileAuthorizedUserReadsAll() {
        val bare = "cf_row_filter"
        val table = "test_schema.$bare"
        val restricted = userSession("restricted_row_user")
        val authorized = userSession("authorized_row_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE $table (id INTEGER, secret VARCHAR)")
            computeActual("INSERT INTO $table VALUES (1, 'public-1'), (2, 'classified-2')")
            val sInsert = latestSnapshot(bare)
            computeActual("UPDATE $table SET secret = 'classified-2-updated' WHERE id = 2")
            computeActual("DELETE FROM $table WHERE id = 2")
            val sEnd = latestSnapshot(bare)

            accessControl.rowFilter(
                    QualifiedObjectName("ducklake", "test_schema", bare),
                    "restricted_row_user",
                    ViewExpression.builder()
                            .identity("restricted_row_user")
                            .expression("id = 1")
                            .build())

            // Base table row filter hides id = 2 from the restricted identity.
            val baseRows = rows(restricted, "SELECT id, secret FROM $table ORDER BY id")
            assertThat(baseRows).hasSize(1)
            assertThat(baseRows[0].fields).containsExactly(1, "public-1")

            for (feed in ALL_FEEDS) {
                assertQueryFails(
                        restricted,
                        "SELECT * FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sEnd))",
                        "Row filtering not supported")
                assertQueryFails(
                        restricted,
                        "SELECT id FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sEnd))",
                        "Row filtering not supported")
                assertQueryFails(
                        restricted,
                        "SELECT count(*) FROM TABLE(ducklake.system.$feed('TEST_SCHEMA', '${bare.uppercase(Locale.ROOT)}', $sInsert, $sEnd))",
                        "Row filtering not supported")
            }

            // Authorized user without row filters still receives complete change-feed results.
            val insertions = rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', $sInsert, $sEnd)) " +
                            "ORDER BY id, secret")
            assertThat(insertions.map { it.fields }).containsExactly(
                    listOf(1, "public-1"),
                    listOf(2, "classified-2"),
                    listOf(2, "classified-2-updated"))

            val deletions = rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_deletions('test_schema', '$bare', $sInsert, $sEnd)) " +
                            "ORDER BY id, secret")
            assertThat(deletions.map { it.fields }).containsExactly(
                    listOf(2, "classified-2"),
                    listOf(2, "classified-2-updated"))

            val changes = rows(
                    authorized,
                    "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('test_schema', '$bare', $sInsert, $sEnd)) " +
                            "ORDER BY change_type, id, secret")
            assertThat(changes.map { it.fields }).containsExactly(
                    listOf("delete", 2, "classified-2-updated"),
                    listOf("insert", 1, "public-1"),
                    listOf("insert", 2, "classified-2"),
                    listOf("update_postimage", 2, "classified-2-updated"),
                    listOf("update_preimage", 2, "classified-2"))
        }
        finally {
            accessControl.reset()
            tryDropTable(table)
        }
    }

    @Test
    fun columnMaskBlocksChangeFeedsForRestrictedIdentityWhileAuthorizedUserReadsUnmasked() {
        val bare = "cf_col_mask"
        val table = "test_schema.$bare"
        val restricted = userSession("restricted_col_user")
        val authorized = userSession("authorized_col_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE $table (id INTEGER, secret VARCHAR)")
            computeActual("INSERT INTO $table VALUES (1, 'secret-1'), (2, 'secret-2')")
            val sInsert = latestSnapshot(bare)
            computeActual("UPDATE $table SET secret = 'secret-1-updated' WHERE id = 1")
            computeActual("DELETE FROM $table WHERE id = 2")
            val sEnd = latestSnapshot(bare)

            accessControl.columnMask(
                    QualifiedObjectName("ducklake", "test_schema", bare),
                    "secret",
                    "restricted_col_user",
                    ViewExpression.builder()
                            .identity("restricted_col_user")
                            .expression("'REDACTED'")
                            .build())

            // Base table column mask hides secret values from the restricted identity.
            val baseRows = rows(restricted, "SELECT id, secret FROM $table ORDER BY id")
            assertThat(baseRows).hasSize(1)
            assertThat(baseRows[0].fields).containsExactly(1, "REDACTED")

            for (feed in ALL_FEEDS) {
                assertQueryFails(
                        restricted,
                        "SELECT id, secret FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sEnd))",
                        "Column masking not supported")
                // Even projecting only unmasked columns or count(*) must still reject at analyze time.
                assertQueryFails(
                        restricted,
                        "SELECT id FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sEnd))",
                        "Column masking not supported")
                assertQueryFails(
                        restricted,
                        "SELECT count(*) FROM TABLE(ducklake.system.$feed('TEST_SCHEMA', '${bare.uppercase(Locale.ROOT)}', $sInsert, $sEnd))",
                        "Column masking not supported")
            }

            // Authorized unmasked user still receives complete, unmasked change-feed results.
            val insertions = rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', $sInsert, $sEnd)) " +
                            "ORDER BY id, secret")
            assertThat(insertions.map { it.fields }).containsExactly(
                    listOf(1, "secret-1"),
                    listOf(1, "secret-1-updated"),
                    listOf(2, "secret-2"))

            val deletions = rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_deletions('test_schema', '$bare', $sInsert, $sEnd)) " +
                            "ORDER BY id, secret")
            assertThat(deletions.map { it.fields }).containsExactly(
                    listOf(1, "secret-1"),
                    listOf(2, "secret-2"))

            val changes = rows(
                    authorized,
                    "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('test_schema', '$bare', $sInsert, $sEnd)) " +
                            "ORDER BY change_type, id, secret")
            assertThat(changes.map { it.fields }).containsExactly(
                    listOf("delete", 2, "secret-2"),
                    listOf("insert", 1, "secret-1"),
                    listOf("insert", 2, "secret-2"),
                    listOf("update_postimage", 1, "secret-1-updated"),
                    listOf("update_preimage", 1, "secret-1"))
        }
        finally {
            accessControl.reset()
            tryDropTable(table)
        }
    }

    @Test
    fun selectColumnDenialBlocksChangeFeedsForDeniedIdentityWhileAuthorizedUserSucceeds() {
        val bare = "cf_select_deny"
        val table = "test_schema.$bare"
        val denied = userSession("denied_col_user")
        val authorized = userSession("authorized_select_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE $table (id INTEGER, secret VARCHAR)")
            computeActual("INSERT INTO $table VALUES (1, 'a'), (2, 'b')")
            val sInsert = latestSnapshot(bare)
            computeActual("DELETE FROM $table WHERE id = 2")
            val sEnd = latestSnapshot(bare)

            accessControl.deny(privilege("denied_col_user", "$bare.secret", SELECT_COLUMN))

            assertQueryFails(denied, "SELECT secret FROM $table", "Access Denied:.*")
            for (feed in ALL_FEEDS) {
                assertQueryFails(
                        denied,
                        "SELECT id FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sEnd))",
                        "Access Denied:.*")
            }

            val changes = rows(
                    authorized,
                    "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('test_schema', '$bare', $sInsert, $sEnd)) " +
                            "ORDER BY change_type, id")
            assertThat(changes.map { it.fields }).containsExactly(
                    listOf("delete", 2, "b"),
                    listOf("insert", 1, "a"),
                    listOf("insert", 2, "b"))
        }
        finally {
            accessControl.reset()
            tryDropTable(table)
        }
    }

    @Test
    fun rowIdColumnMaskAndSelectDenialBlockAllChangeFeeds() {
        val bare = "cf_rowid_policy"
        val table = "test_schema.$bare"
        val maskedUser = userSession("restricted_rowid_mask_user")
        val deniedUser = userSession("restricted_rowid_deny_user")
        val authorized = userSession("authorized_rowid_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE $table (id INTEGER, val VARCHAR)")
            computeActual("INSERT INTO $table VALUES (1, 'a'), (2, 'b')")
            val sInsert = latestSnapshot(bare)
            computeActual("DELETE FROM $table WHERE id = 2")
            val sEnd = latestSnapshot(bare)

            accessControl.columnMask(
                    QualifiedObjectName("ducklake", "test_schema", bare),
                    "\$row_id",
                    "restricted_rowid_mask_user",
                    ViewExpression.builder()
                            .identity("restricted_rowid_mask_user")
                            .expression("-1")
                            .build())
            accessControl.deny(privilege("restricted_rowid_deny_user", "$bare.\$row_id", SELECT_COLUMN))

            // Base table verifies $row_id mask and $row_id select denial actually apply.
            val maskedBase = rows(maskedUser, "SELECT id, \"\$row_id\" FROM $table ORDER BY id")
            assertThat(maskedBase.map { it.fields }).containsExactly(listOf<Any>(1, -1L))
            assertQueryFails(deniedUser, "SELECT \"\$row_id\" FROM $table", "Access Denied:.*")

            for (feed in ALL_FEEDS) {
                assertQueryFails(
                        maskedUser,
                        "SELECT rowid, id FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sEnd))",
                        "Column masking not supported")
                assertQueryFails(
                        maskedUser,
                        "SELECT id FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sEnd))",
                        "Column masking not supported")
                assertQueryFails(
                        deniedUser,
                        "SELECT rowid, id FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sEnd))",
                        "Access Denied:.*")
                assertQueryFails(
                        deniedUser,
                        "SELECT id FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sEnd))",
                        "Access Denied:.*")
            }

            // Authorized unmasked user still reads rowid across all three feeds.
            assertThat(rows(
                    authorized,
                    "SELECT rowid, id, val FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', $sInsert, $sEnd)) ORDER BY rowid")
                    .map { it.fields })
                    .containsExactly(listOf(0L, 1, "a"), listOf(1L, 2, "b"))
            assertThat(rows(
                    authorized,
                    "SELECT rowid, id, val FROM TABLE(ducklake.system.table_deletions('test_schema', '$bare', $sInsert, $sEnd)) ORDER BY rowid")
                    .map { it.fields })
                    .containsExactly(listOf(1L, 2, "b"))
            assertThat(rows(
                    authorized,
                    "SELECT change_type, rowid, id, val FROM TABLE(ducklake.system.table_changes('test_schema', '$bare', $sInsert, $sEnd)) " +
                            "ORDER BY change_type, rowid")
                    .map { it.fields })
                    .containsExactly(
                            listOf("delete", 1L, 2, "b"),
                            listOf("insert", 0L, 1, "a"),
                            listOf("insert", 1L, 2, "b"))
        }
        finally {
            accessControl.reset()
            tryDropTable(table)
        }
    }

    @Test
    fun tableRenameAfterEndSnapshotDoesNotBypassCurrentRowFilterOrColumnMask() {
        val oldBare = "cf_rename_old"
        val newBare = "cf_rename_new"
        val oldTable = "test_schema.$oldBare"
        val newTable = "test_schema.$newBare"
        val rowFiltered = userSession("restricted_tbl_rename_row")
        val colMasked = userSession("restricted_tbl_rename_col")
        val rowIdMasked = userSession("restricted_tbl_rename_rowid")
        val deniedUser = userSession("restricted_tbl_rename_deny")
        val authorized = userSession("authorized_tbl_rename_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE $oldTable (id INTEGER, secret VARCHAR)")
            computeActual("INSERT INTO $oldTable VALUES (1, 'public'), (2, 'classified')")
            val sInsert = latestSnapshot(oldBare)
            computeActual("DELETE FROM $oldTable WHERE id = 2")
            val sBeforeRename = latestSnapshot(oldBare)
            computeActual("ALTER TABLE $oldTable RENAME TO $newBare")
            val sAfterRename = latestSnapshot(newBare)

            val currentQon = QualifiedObjectName("ducklake", "test_schema", newBare)
            accessControl.rowFilter(
                    currentQon,
                    "restricted_tbl_rename_row",
                    ViewExpression.builder().identity("restricted_tbl_rename_row").expression("id = 1").build())
            accessControl.columnMask(
                    currentQon,
                    "secret",
                    "restricted_tbl_rename_col",
                    ViewExpression.builder().identity("restricted_tbl_rename_col").expression("'REDACTED'").build())
            accessControl.columnMask(
                    currentQon,
                    "\$row_id",
                    "restricted_tbl_rename_rowid",
                    ViewExpression.builder().identity("restricted_tbl_rename_rowid").expression("-1").build())
            accessControl.deny(privilege("restricted_tbl_rename_deny", newBare, SELECT_COLUMN))

            // Policies apply to the renamed current table.
            assertThat(rows(rowFiltered, "SELECT id, secret FROM $newTable").map { it.fields })
                    .containsExactly(listOf(1, "public"))
            assertThat(rows(colMasked, "SELECT id, secret FROM $newTable").map { it.fields })
                    .containsExactly(listOf(1, "REDACTED"))
            assertThat(rows(rowIdMasked, "SELECT id, \"\$row_id\" FROM $newTable").map { it.fields })
                    .containsExactly(listOf<Any>(1, -1L))
            assertQueryFails(deniedUser, "SELECT id FROM $newTable", "Access Denied:.*")

            // Historical end_snapshot using the pre-rename table name must still enforce current policies.
            for (feed in ALL_FEEDS) {
                val oldFeedSql = "SELECT * FROM TABLE(ducklake.system.$feed('test_schema', '$oldBare', $sInsert, $sBeforeRename))"
                assertQueryFails(rowFiltered, oldFeedSql, "Row filtering not supported")
                assertQueryFails(colMasked, oldFeedSql, "Column masking not supported")
                assertQueryFails(rowIdMasked, oldFeedSql, "Column masking not supported")
                assertQueryFails(deniedUser, oldFeedSql, "Access Denied:.*")
            }

            // Valid unmasked user reads both pre-rename and post-rename windows across all 3 feeds.
            assertThat(rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_insertions('test_schema', '$oldBare', $sInsert, $sBeforeRename)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(1, "public"), listOf(2, "classified"))
            assertThat(rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_deletions('test_schema', '$oldBare', $sInsert, $sBeforeRename)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(2, "classified"))
            assertThat(rows(
                    authorized,
                    "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('test_schema', '$newBare', $sInsert, $sAfterRename)) " +
                            "ORDER BY change_type, id")
                    .map { it.fields })
                    .containsExactly(
                            listOf("delete", 2, "classified"),
                            listOf("insert", 1, "public"),
                            listOf("insert", 2, "classified"))
        }
        finally {
            accessControl.reset()
            tryDropTable(newTable)
            tryDropTable(oldTable)
        }
    }

    @Test
    fun schemaRenameAfterEndSnapshotDoesNotBypassCurrentRowFilterOrColumnMask() {
        val oldSchema = "cf_schema_old"
        val newSchema = "cf_schema_new"
        val bare = "events"
        val rowFiltered = userSession("restricted_schema_rename_row")
        val colMasked = userSession("restricted_schema_rename_col")
        val authorized = userSession("authorized_schema_rename_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE SCHEMA $oldSchema")
            computeActual("CREATE TABLE $oldSchema.$bare (id INTEGER, secret VARCHAR)")
            computeActual("INSERT INTO $oldSchema.$bare VALUES (1, 'public'), (2, 'classified')")
            val sInsert = latestSnapshot(oldSchema, bare)
            computeActual("DELETE FROM $oldSchema.$bare WHERE id = 2")
            val sBeforeRename = latestSnapshot(oldSchema, bare)
            computeActual("ALTER SCHEMA $oldSchema RENAME TO $newSchema")
            val sAfterRename = latestSnapshot(newSchema, bare)

            val currentQon = QualifiedObjectName("ducklake", newSchema, bare)
            accessControl.rowFilter(
                    currentQon,
                    "restricted_schema_rename_row",
                    ViewExpression.builder().identity("restricted_schema_rename_row").expression("id = 1").build())
            accessControl.columnMask(
                    currentQon,
                    "secret",
                    "restricted_schema_rename_col",
                    ViewExpression.builder().identity("restricted_schema_rename_col").expression("'REDACTED'").build())

            assertThat(rows(rowFiltered, "SELECT id, secret FROM $newSchema.$bare").map { it.fields })
                    .containsExactly(listOf(1, "public"))
            assertThat(rows(colMasked, "SELECT id, secret FROM $newSchema.$bare").map { it.fields })
                    .containsExactly(listOf(1, "REDACTED"))

            for (feed in ALL_FEEDS) {
                val oldFeedSql = "SELECT * FROM TABLE(ducklake.system.$feed('$oldSchema', '$bare', $sInsert, $sBeforeRename))"
                assertQueryFails(rowFiltered, oldFeedSql, "Row filtering not supported")
                assertQueryFails(colMasked, oldFeedSql, "Column masking not supported")
            }

            // Valid unmasked user reads both pre-rename and post-rename windows across all 3 feeds.
            assertThat(rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_insertions('$oldSchema', '$bare', $sInsert, $sBeforeRename)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(1, "public"), listOf(2, "classified"))
            assertThat(rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_deletions('$oldSchema', '$bare', $sInsert, $sBeforeRename)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(2, "classified"))
            assertThat(rows(
                    authorized,
                    "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('$newSchema', '$bare', $sInsert, $sAfterRename)) " +
                            "ORDER BY change_type, id")
                    .map { it.fields })
                    .containsExactly(
                            listOf("delete", 2, "classified"),
                            listOf("insert", 1, "public"),
                            listOf("insert", 2, "classified"))
        }
        finally {
            accessControl.reset()
            tryDropTable("$newSchema.$bare")
            tryDropTable("$oldSchema.$bare")
            tryDropSchema(newSchema)
            tryDropSchema(oldSchema)
        }
    }

    @Test
    fun columnRenameAfterEndSnapshotDoesNotBypassCurrentColumnMaskOrSelectDenial() {
        val bare = "cf_col_rename"
        val table = "test_schema.$bare"
        val maskedUser = userSession("restricted_col_rename_mask")
        val deniedUser = userSession("restricted_col_rename_deny")
        val authorized = userSession("authorized_col_rename_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE $table (id INTEGER, secret VARCHAR)")
            computeActual("INSERT INTO $table VALUES (1, 'secret-1'), (2, 'secret-2')")
            val sInsert = latestSnapshot(bare)
            computeActual("DELETE FROM $table WHERE id = 2")
            val sBeforeRename = latestSnapshot(bare)
            computeActual("ALTER TABLE $table RENAME COLUMN secret TO pii")
            val sAfterRename = latestSnapshot(bare)

            accessControl.columnMask(
                    QualifiedObjectName("ducklake", "test_schema", bare),
                    "pii",
                    "restricted_col_rename_mask",
                    ViewExpression.builder().identity("restricted_col_rename_mask").expression("'REDACTED'").build())
            accessControl.deny(privilege("restricted_col_rename_deny", "$bare.pii", SELECT_COLUMN))

            assertThat(rows(maskedUser, "SELECT id, pii FROM $table").map { it.fields })
                    .containsExactly(listOf(1, "REDACTED"))
            assertQueryFails(deniedUser, "SELECT pii FROM $table", "Access Denied:.*")

            // Querying end_snapshot before the column rename must still enforce the current mask/denial on pii.
            for (feed in ALL_FEEDS) {
                val oldFeedSql = "SELECT id, secret FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sBeforeRename))"
                assertQueryFails(maskedUser, oldFeedSql, "Column masking not supported")
                assertQueryFails(deniedUser, oldFeedSql, "Access Denied:.*")
            }

            // Valid unmasked user reads both pre-rename (secret) and post-rename (pii) across all 3 feeds.
            assertThat(rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', $sInsert, $sBeforeRename)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(1, "secret-1"), listOf(2, "secret-2"))
            assertThat(rows(
                    authorized,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_deletions('test_schema', '$bare', $sInsert, $sBeforeRename)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(2, "secret-2"))
            assertThat(rows(
                    authorized,
                    "SELECT change_type, id, pii FROM TABLE(ducklake.system.table_changes('test_schema', '$bare', $sInsert, $sAfterRename)) " +
                            "ORDER BY change_type, id")
                    .map { it.fields })
                    .containsExactly(
                            listOf("delete", 2, "secret-2"),
                            listOf("insert", 1, "secret-1"),
                            listOf("insert", 2, "secret-2"))
        }
        finally {
            accessControl.reset()
            tryDropTable(table)
        }
    }

    @Test
    fun deniedSelectAndRowFilterFailBeforeUnsupportedTypeConversion() {
        val bare = "cf_unsupported_type"
        val table = "test_schema.$bare"
        val deniedUser = userSession("denied_unsupported_user")
        val rowFiltered = userSession("row_filtered_unsupported_user")
        val authorized = userSession("authorized_unsupported_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE $table (id INTEGER, raw_col VARCHAR)")
            computeActual("INSERT INTO $table VALUES (1, 'x')")
            val sInsert = latestSnapshot(bare)
            computeActual("DELETE FROM $table WHERE id = 1")
            val sEnd = latestSnapshot(bare)

            openCatalogConnection().use { conn ->
                conn.prepareStatement(
                        "UPDATE ducklake_column SET column_type = 'unsupported_future_type' " +
                                "WHERE column_name = 'raw_col' AND table_id = (" +
                                "SELECT table_id FROM ducklake_table WHERE table_name = ? AND end_snapshot IS NULL)")
                        .use { stmt ->
                            stmt.setString(1, bare)
                            assertThat(stmt.executeUpdate()).isEqualTo(1)
                        }
            }

            accessControl.deny(privilege("denied_unsupported_user", bare, SELECT_COLUMN))
            accessControl.rowFilter(
                    QualifiedObjectName("ducklake", "test_schema", bare),
                    "row_filtered_unsupported_user",
                    ViewExpression.builder().identity("row_filtered_unsupported_user").expression("id = 1").build())

            for (feed in ALL_FEEDS) {
                val sql = "SELECT * FROM TABLE(ducklake.system.$feed('test_schema', '$bare', $sInsert, $sEnd))"
                assertQueryFails(authorized, sql, "Unsupported Ducklake type: unsupported_future_type")
                assertQueryFails(deniedUser, sql, "Access Denied:.*")
                assertQueryFails(rowFiltered, sql, "Row filtering not supported")
            }
        }
        finally {
            accessControl.reset()
            tryDropTable(table)
        }
    }

    @Test
    fun sessionReadPinPreservesUnmaskedReadsAndCannotBypassCurrentRenamePolicy() {
        val oldBare = "cf_pin_old"
        val newBare = "cf_pin_new"
        val oldTable = "test_schema.$oldBare"
        val newTable = "test_schema.$newBare"
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE $oldTable (id INTEGER, secret VARCHAR)")
            computeActual("INSERT INTO $oldTable VALUES (1, 'public'), (2, 'classified')")
            val sInsert = latestSnapshot(oldBare)
            computeActual("DELETE FROM $oldTable WHERE id = 2")
            val sDelete = latestSnapshot(oldBare)
            computeActual("ALTER TABLE $oldTable RENAME TO $newBare")

            accessControl.rowFilter(
                    QualifiedObjectName("ducklake", "test_schema", newBare),
                    "restricted_pin_user",
                    ViewExpression.builder().identity("restricted_pin_user").expression("id = 1").build())

            val restrictedPinned = Session.builder(userSession("restricted_pin_user"))
                    .setCatalogSessionProperty("ducklake", READ_SNAPSHOT_ID, sInsert.toString())
                    .build()
            val authorizedPinned = Session.builder(userSession("authorized_pin_user"))
                    .setCatalogSessionProperty("ducklake", READ_SNAPSHOT_ID, sInsert.toString())
                    .build()

            for (feed in ALL_FEEDS) {
                assertQueryFails(
                        restrictedPinned,
                        "SELECT * FROM TABLE(ducklake.system.$feed('test_schema', '$oldBare', $sInsert, $sDelete))",
                        "Row filtering not supported")
            }

            // Authorized pinned user retains the read_snapshot_id pin on base reads and succeeds on all 3 feeds.
            assertThat(rows(authorizedPinned, "SELECT id, secret FROM $oldTable ORDER BY id").map { it.fields })
                    .containsExactly(listOf(1, "public"), listOf(2, "classified"))
            assertThat(rows(
                    authorizedPinned,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_insertions('test_schema', '$oldBare', $sInsert, $sDelete)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(1, "public"), listOf(2, "classified"))
            assertThat(rows(
                    authorizedPinned,
                    "SELECT id, secret FROM TABLE(ducklake.system.table_deletions('test_schema', '$oldBare', $sInsert, $sDelete)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(listOf(2, "classified"))
            assertThat(rows(
                    authorizedPinned,
                    "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('test_schema', '$oldBare', $sInsert, $sDelete)) " +
                            "ORDER BY change_type, id")
                    .map { it.fields })
                    .containsExactly(
                            listOf("delete", 2, "classified"),
                            listOf("insert", 1, "public"),
                            listOf("insert", 2, "classified"))
        }
        finally {
            accessControl.reset()
            tryDropTable(newTable)
            tryDropTable(oldTable)
        }
    }

    @Test
    fun checkTableAccessPassesNullContextNormalizesColumnsAndFailsClosedOnReturnedPolicies() {
        val tableRef = SchemaTableName("test_schema", "mixed_case_table")
        val dataColumns = listOf(
                DucklakeColumnHandle(1L, "Id", INTEGER, false),
                DucklakeColumnHandle(2L, "SecretCol", VARCHAR, true))
        val columnSchemas = AbstractChangeFeedTableFunction.columnSchemasWithRowId(dataColumns)
        val filterExpr = ViewExpression.builder().identity("u").expression("id = 1").build()
        val maskExpr = ViewExpression.builder().identity("u").expression("'REDACTED'").build()

        var checkedSelectColumns: Set<String>? = null
        var checkedMaskColumns: List<ColumnSchema>? = null
        val allowingControl = object : ConnectorAccessControl {
            override fun checkCanSelectFromColumns(
                    context: ConnectorSecurityContext?,
                    tableName: SchemaTableName,
                    branch: Optional<String>,
                    columnNames: Set<String>) {
                assertThat(context).isNull()
                assertThat(tableName).isEqualTo(tableRef)
                assertThat(branch).isEmpty()
                checkedSelectColumns = columnNames
            }

            override fun getRowFilters(
                    context: ConnectorSecurityContext?,
                    tableName: SchemaTableName): List<ViewExpression> {
                assertThat(context).isNull()
                assertThat(tableName).isEqualTo(tableRef)
                return emptyList()
            }

            override fun getColumnMasks(
                    context: ConnectorSecurityContext?,
                    tableName: SchemaTableName,
                    columns: List<ColumnSchema>): Map<ColumnSchema, ViewExpression> {
                assertThat(context).isNull()
                assertThat(tableName).isEqualTo(tableRef)
                checkedMaskColumns = columns
                return emptyMap()
            }
        }

        AbstractChangeFeedTableFunction.checkSelectAndRowFilters(
                allowingControl, tableRef, dataColumns.map { it.columnName })
        AbstractChangeFeedTableFunction.checkColumnMasks(allowingControl, tableRef, columnSchemas)
        assertThat(checkedSelectColumns).containsExactlyInAnyOrder("id", "Id", "secretcol", "SecretCol", "\$row_id")
        assertThat(checkedMaskColumns).containsExactly(
                ColumnSchema.builder().setName("id").setType(INTEGER).build(),
                ColumnSchema.builder().setName("secretcol").setType(VARCHAR).build(),
                ColumnSchema.builder().setName("\$row_id").setType(BIGINT).setHidden(true).build())

        val rowFilterControl = object : ConnectorAccessControl {
            override fun checkCanSelectFromColumns(
                    context: ConnectorSecurityContext?,
                    tableName: SchemaTableName,
                    branch: Optional<String>,
                    columnNames: Set<String>) {
                assertThat(context).isNull()
            }

            override fun getRowFilters(
                    context: ConnectorSecurityContext?,
                    tableName: SchemaTableName): List<ViewExpression> {
                assertThat(context).isNull()
                return listOf(filterExpr)
            }
        }
        assertThatThrownBy {
            AbstractChangeFeedTableFunction.checkSelectAndRowFilters(
                    rowFilterControl, tableRef, dataColumns.map { it.columnName })
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("Row filtering not supported")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())

        val columnMaskControl = object : ConnectorAccessControl {
            override fun getColumnMasks(
                    context: ConnectorSecurityContext?,
                    tableName: SchemaTableName,
                    columns: List<ColumnSchema>): Map<ColumnSchema, ViewExpression> {
                assertThat(context).isNull()
                return mapOf(columns.last() to maskExpr)
            }
        }
        assertThatThrownBy {
            AbstractChangeFeedTableFunction.checkColumnMasks(columnMaskControl, tableRef, columnSchemas)
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("Column masking not supported")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())
    }

    companion object {
        private val ALL_FEEDS: List<String> = listOf("table_insertions", "table_deletions", "table_changes")
    }
}
