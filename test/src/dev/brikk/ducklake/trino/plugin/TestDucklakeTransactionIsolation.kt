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
import io.trino.spi.transaction.IsolationLevel
import io.trino.testing.QueryRunner
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode

/**
 * End-to-end real-Trino regression suite for RV-09a transaction isolation on the default 1.0 path:
 * - Concurrent commits after a transaction's first read do not leak into repeated reads, separate
 *   table resolutions, views, catalog listings, worker metadata-table scans, or change-feed
 *   default end bounds within the same transaction
 * - Explicit `FOR VERSION AS OF` overrides the pinned transaction snapshot without unpinning
 *   subsequent default reads in the same transaction
 * - Unpinned write controls (`INSERT`, `UPDATE`, `DELETE`, `CTAS`, DDL) continue to work normally
 *   while user session pins still enforce read-only semantics
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeTransactionIsolation : AbstractDucklakeIntegrationTest() {
    override fun isolatedCatalogName(): String = "transaction-isolation"

    override fun createQueryRunner(): QueryRunner =
        DucklakeQueryRunner.builder()
                .useIsolatedCatalog(isolatedCatalogName())
                .addConnectorProperty("ducklake.maintenance.admin-users", "user")
                .build()

    @Test
    fun serializableTransactionIsolatesRepeatedReadsSeparateTablesMetadataAndChangeFeedAcrossConcurrentCommits() {
        val t1 = "test_schema.iso_t1"
        val t2 = "test_schema.iso_t2"
        val t3 = "test_schema.iso_t3"
        val view = "test_schema.iso_v"
        try {
            computeActual("CREATE TABLE $t1 (id INTEGER, val VARCHAR)")
            val sBeforeInsert = getCurrentSnapshotIdFromCatalog()
            computeActual("INSERT INTO $t1 VALUES (1, 'v1')")
            computeActual("CREATE TABLE $t2 (id INTEGER, val VARCHAR)")
            computeActual("INSERT INTO $t2 VALUES (10, 't2_v1')")
            computeActual("CREATE VIEW $view AS SELECT id, val FROM $t1")
            val s1 = getCurrentSnapshotIdFromCatalog()

            inSerializableReadTransaction { txSession ->
                // First read pins the transaction at s1.
                assertThat(queryRunner.execute(txSession, "SELECT id, val FROM $t1 ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(1, "v1"))

                // Concurrent commits in separate autocommit transactions advance the catalog past s1.
                computeActual("INSERT INTO $t1 VALUES (2, 'v2')")
                computeActual("UPDATE $t2 SET val = 't2_mutated' WHERE id = 10")
                computeActual("INSERT INTO $t2 VALUES (20, 't2_v2')")
                computeActual("CREATE TABLE $t3 (id INTEGER)")
                computeActual("CREATE OR REPLACE VIEW $view AS SELECT id, 'replaced' AS val FROM $t1")
                val sLatest = getCurrentSnapshotIdFromCatalog()
                assertThat(sLatest).isGreaterThan(s1)

                // Repeated read of t1 sees the same snapshot state as the first read.
                assertThat(queryRunner.execute(txSession, "SELECT id, val FROM $t1 ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(1, "v1"))

                // Separate table resolution of t2 (never resolved before the concurrent commit) sees s1.
                assertThat(queryRunner.execute(txSession, "SELECT id, val FROM $t2 ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(10, "t2_v1"))

                // Cross-table join in the same transaction sees consistent s1 state across both tables.
                assertThat(queryRunner.execute(
                        txSession,
                        "SELECT a.id, a.val, b.val FROM $t1 a JOIN $t2 b ON a.id * 10 = b.id ORDER BY a.id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(1, "v1", "t2_v1"))

                // View lookup and expansion in the same transaction see the s1 view definition and data.
                assertThat(queryRunner.execute(txSession, "SELECT id, val FROM $view ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(1, "v1"))

                // Table listing does not expose tables committed after s1.
                val visibleTables = queryRunner.execute(txSession, "SHOW TABLES FROM test_schema")
                        .materializedRows.map { it.getField(0) as String }
                assertThat(visibleTables).contains("iso_t1", "iso_t2", "iso_v")
                assertThat(visibleTables).doesNotContain("iso_t3")

                // Worker-side metadata table scans stay scoped to s1.
                assertThat((queryRunner.execute(txSession, "SELECT snapshot_id FROM test_schema.\"iso_t1\$current_snapshot\"")
                        .onlyValue as Number).toLong()).isEqualTo(s1)
                assertThat((queryRunner.execute(txSession, "SELECT max(snapshot_id) FROM test_schema.\"iso_t1\$snapshots\"")
                        .onlyValue as Number).toLong()).isEqualTo(s1)
                assertThat((queryRunner.execute(txSession, "SELECT max(snapshot_id) FROM test_schema.\"iso_t1\$snapshot_changes\"")
                        .onlyValue as Number).toLong()).isEqualTo(s1)
                assertThat((queryRunner.execute(txSession, "SELECT count(*) FROM test_schema.\"iso_t1\$files\"")
                        .onlyValue as Number).toLong()).isEqualTo(1L)

                // Change-feed table function with omitted END bound resolves to the transaction's pinned s1.
                assertThat(queryRunner.execute(
                        txSession,
                        "SELECT id, val FROM TABLE(ducklake.system.table_insertions('test_schema', 'iso_t1', $sBeforeInsert)) ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(1, "v1"))

                // Explicit FOR VERSION AS OF overrides the pinned transaction snapshot.
                assertThat(queryRunner.execute(
                        txSession,
                        "SELECT id, val FROM $t1 FOR VERSION AS OF $sLatest ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(1, "v1"), listOf(2, "v2"))
                assertThat((queryRunner.execute(
                        txSession,
                        "SELECT max(snapshot_id) FROM test_schema.\"iso_t1\$snapshots\" FOR VERSION AS OF $sLatest")
                        .onlyValue as Number).toLong()).isEqualTo(sLatest)

                // Explicit change-feed END_SNAPSHOT also overrides the transaction pin.
                assertThat(queryRunner.execute(
                        txSession,
                        "SELECT id, val FROM TABLE(ducklake.system.table_insertions('test_schema', 'iso_t1', $sBeforeInsert, $sLatest)) ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(1, "v1"), listOf(2, "v2"))

                // Subsequent default read in the same transaction stays pinned at s1.
                assertThat(queryRunner.execute(txSession, "SELECT id, val FROM $t1 ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(1, "v1"))
            }

            // A new transaction after commit sees all concurrent commits.
            assertThat(computeActual("SELECT id, val FROM $t1 ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(listOf(1, "v1"), listOf(2, "v2"))
            assertThat(computeActual("SELECT id, val FROM $t2 ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(listOf(10, "t2_mutated"), listOf(20, "t2_v2"))
            assertThat(computeActual("SHOW TABLES FROM test_schema").materializedRows.map { it.getField(0) as String })
                    .contains("iso_t3")
        }
        finally {
            tryDropView(view)
            tryDropTable(t3)
            tryDropTable(t2)
            tryDropTable(t1)
        }
    }

    @Test
    fun unpinnedWriteControlsAndSessionPinOverridesRemainIntact() {
        val src = "test_schema.iso_write_ctrl"
        val ctas = "test_schema.iso_write_ctas"
        try {
            computeActual("CREATE TABLE $src (id INTEGER, label VARCHAR)")
            computeActual("INSERT INTO $src VALUES (1, 'a'), (2, 'b')")
            val sAfterFirstInsert = getCurrentSnapshotIdFromCatalog()

            // Unpinned DML / DDL / CTAS controls all remain allowed under per-transaction pinning.
            computeActual("UPDATE $src SET label = 'a2' WHERE id = 1")
            computeActual("DELETE FROM $src WHERE id = 2")
            computeActual("ALTER TABLE $src ADD COLUMN extra INTEGER")
            computeActual("INSERT INTO $src VALUES (3, 'c', 30)")
            computeActual("CREATE TABLE $ctas AS SELECT id, label FROM $src")

            assertThat(computeActual("SELECT id, label FROM $ctas ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(listOf(1, "a2"), listOf(3, "c"))

            val sLatest = getCurrentSnapshotIdFromCatalog()

            // User session pin beats default transaction pin, scopes $snapshots, and refuses writes;
            // explicit FOR VERSION AS OF still beats session pin.
            val pinnedSession = Session.builder(session)
                    .setCatalogSessionProperty("ducklake", READ_SNAPSHOT_ID, sAfterFirstInsert.toString())
                    .build()
            assertThat(queryRunner.execute(pinnedSession, "SELECT id, label FROM $src ORDER BY id")
                    .materializedRows.map { it.fields })
                    .containsExactly(listOf(1, "a"), listOf(2, "b"))
            assertThat((queryRunner.execute(pinnedSession, "SELECT max(snapshot_id) FROM test_schema.\"iso_write_ctrl\$snapshots\"")
                    .onlyValue as Number).toLong()).isEqualTo(sAfterFirstInsert)
            assertThat(queryRunner.execute(
                    pinnedSession,
                    "SELECT id, label FROM $src FOR VERSION AS OF $sLatest ORDER BY id")
                    .materializedRows.map { it.fields })
                    .containsExactly(listOf(1, "a2"), listOf(3, "c"))
            assertThatThrownBy { queryRunner.execute(pinnedSession, "INSERT INTO $src VALUES (4, 'blocked')") }
                    .hasMessageContaining(READ_SNAPSHOT_ID)
        }
        finally {
            tryDropTable(ctas)
            tryDropTable(src)
        }
    }

    @Test
    fun repeatReadAfterTruncateAndExpireFailsExplicitlyWhilePreservingValidTimeTravel() {
        val table = "test_schema.iso_expire"
        try {
            computeActual("CREATE TABLE $table (id INTEGER, val VARCHAR)")
            computeActual("INSERT INTO $table VALUES (1, 'keep')")
            val sKeep = getCurrentSnapshotIdFromCatalog()
            computeActual("INSERT INTO $table VALUES (2, 'pin')")
            val sPin = getCurrentSnapshotIdFromCatalog()
            assertThat(sPin).isGreaterThan(sKeep)

            val txManager = queryRunner.transactionManager
            val txId = txManager.beginTransaction(IsolationLevel.SERIALIZABLE, true, false)
            val txSession = Session.builder(session).setTransactionId(txId).build()
            try {
                // First read pins the transaction at sPin and observes both rows.
                assertThat(queryRunner.execute(txSession, "SELECT id, val FROM $table ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(1, "keep"), listOf(2, "pin"))

                // Concurrent session truncates the table and expires sPin (keeping sKeep and the post-truncate head).
                computeActual("TRUNCATE TABLE $table")
                val sAfterTruncate = getCurrentSnapshotIdFromCatalog()
                assertThat(sAfterTruncate).isGreaterThan(sPin)
                computeActual("CALL ducklake.system.expire_snapshots(snapshot_ids => ARRAY[$sPin], dry_run => false)")

                // Repeat read on the expired pinned snapshot must fail loudly rather than silently returning 0 rows.
                assertThatThrownBy { queryRunner.execute(txSession, "SELECT id, val FROM $table ORDER BY id") }
                        .hasMessageContaining("no longer exists")
            }
            finally {
                txManager.asyncAbort(txId).get()
            }

            // Same protection for metadata-table repeat reads after truncate + expire.
            computeActual("INSERT INTO $table VALUES (3, 'pin2')")
            val sPin2 = getCurrentSnapshotIdFromCatalog()
            val txId2 = txManager.beginTransaction(IsolationLevel.SERIALIZABLE, true, false)
            val txSession2 = Session.builder(session).setTransactionId(txId2).build()
            try {
                assertThat(queryRunner.execute(txSession2, "SELECT id, val FROM $table ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(3, "pin2"))

                computeActual("TRUNCATE TABLE $table")
                computeActual("CALL ducklake.system.expire_snapshots(snapshot_ids => ARRAY[$sPin2], dry_run => false)")

                assertThatThrownBy { queryRunner.execute(txSession2, "SELECT count(*) FROM test_schema.\"iso_expire\$files\"") }
                        .hasMessageContaining("no longer exists")
            }
            finally {
                txManager.asyncAbort(txId2).get()
            }

            // Valid time travel to surviving snapshots remains intact (both standalone and inside a valid transaction),
            // while explicit time travel to an expired snapshot fails explicitly.
            assertThat(computeActual("SELECT id, val FROM $table FOR VERSION AS OF $sKeep ORDER BY id")
                    .materializedRows.map { it.fields })
                    .containsExactly(listOf(1, "keep"))
            inSerializableReadTransaction { validTxSession ->
                assertThat(queryRunner.execute(validTxSession, "SELECT id, val FROM $table").materializedRows).isEmpty()
                assertThat(queryRunner.execute(
                        validTxSession,
                        "SELECT id, val FROM $table FOR VERSION AS OF $sKeep ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(1, "keep"))
            }
            assertThatThrownBy { computeActual("SELECT id, val FROM $table FOR VERSION AS OF $sPin") }
                    .hasMessageContaining("does not exist")
            assertThat(computeActual("SELECT id, val FROM $table").materializedRows).isEmpty()
        }
        finally {
            tryDropTable(table)
        }
    }

    private fun inSerializableReadTransaction(action: (Session) -> Unit) {
        val txManager = queryRunner.transactionManager
        val txId = txManager.beginTransaction(IsolationLevel.SERIALIZABLE, true, false)
        val txSession = Session.builder(session)
                .setTransactionId(txId)
                .build()
        var committed = false
        try {
            action(txSession)
            txManager.asyncCommit(txId).get()
            committed = true
        }
        finally {
            if (!committed) {
                txManager.asyncAbort(txId).get()
            }
        }
    }

    private fun tryDropView(viewName: String) {
        try {
            computeActual("DROP VIEW IF EXISTS $viewName")
        }
        catch (_: Exception) {
        }
    }
}
