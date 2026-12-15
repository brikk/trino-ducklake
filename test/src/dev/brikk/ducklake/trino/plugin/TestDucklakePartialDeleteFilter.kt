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

import io.trino.testing.AbstractTestQueryFramework
import io.trino.testing.QueryRunner
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

/**
 * Cross-engine correctness of the partial DELETE-file read filter. DuckLake consolidates deletions
 * recorded across several snapshots into ONE parquet delete file (`file_path, pos,
 * _ducklake_internal_snapshot_id`) with `begin_snapshot` = first deletion's snapshot and
 * `partial_max` may be either the last deletion's snapshot OR SQL NULL (upstream flush-written
 * files use the latter). A time-travel read at snapshot S must inspect the physical schema and
 * apply only deletions whose `_ducklake_internal_snapshot_id <= S`; catalog `partial_max` is not
 * the gate (the connector carries S via [DucklakeSplit.deleteFileSnapshotFilters]).
 *
 * Setup drives DuckDB directly to produce the consolidated delete file (probe-verified shape:
 * two deletes at adjacent snapshots, consolidated by `flush_inlined_data`), then Trino reads.
 *
 * SAME_THREAD: single shared local catalog.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakePartialDeleteFilter : AbstractTestQueryFramework() {

    private lateinit var rootDir: Path
    private var firstDeleteSnapshot: Long = -1
    private var partialMax: Long = -1

    @Throws(Exception::class)
    override fun createQueryRunner(): QueryRunner {
        rootDir = Files.createTempDirectory("ducklake-pdel-")
        val lakeDb = rootDir.resolve("lake.db").toAbsolutePath().toString()
        val dataDir = rootDir.resolve("data").toAbsolutePath().toString()

        DucklakeTestCatalogEnvironment.createDuckdbConnection("ducklake:$lakeDb", "$dataDir/").use { conn ->
            conn.createStatement().use { st ->
                st.execute("USE lake")
                st.execute("CREATE SCHEMA test_schema")
                st.execute("CREATE TABLE test_schema.t AS SELECT i::INTEGER AS id FROM range(10) t(i)")
                st.execute("CALL ducklake_flush_inlined_data('lake')")     // materialize to a parquet data file
                st.execute("DELETE FROM test_schema.t WHERE id = 1")        // deletion @ snapshot A
                st.execute("DELETE FROM test_schema.t WHERE id = 5")        // deletion @ snapshot B
                st.execute("CALL ducklake_flush_inlined_data('lake')")     // consolidate into one partial delete file
            }
        }
        DriverManager.getConnection("jdbc:duckdb:$lakeDb").use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT begin_snapshot, partial_max FROM ducklake_delete_file "
                        + "WHERE partial_max IS NOT NULL ORDER BY delete_file_id LIMIT 1").use { rs ->
                    check(rs.next()) { "delete consolidation did not produce a partial delete file" }
                    firstDeleteSnapshot = rs.getLong(1)
                    partialMax = rs.getLong(2)
                }
                // Upstream flush-written files use embedded snapshots even when partial_max is NULL.
                st.executeUpdate("UPDATE ducklake_delete_file SET partial_max = NULL WHERE partial_max IS NOT NULL")
            }
        }
        check(partialMax > firstDeleteSnapshot) { "expected partial_max ($partialMax) > begin ($firstDeleteSnapshot)" }

        return DucklakeQueryRunner.builder()
            .useCatalog(DucklakeConfig().setCatalogDatabaseUrl("jdbc:duckdb:$lakeDb").setDataPath("$dataDir/"))
            .build()
    }

    @AfterAll
    fun cleanup() {
        if (::rootDir.isInitialized && Files.exists(rootDir)) {
            Files.walk(rootDir).use { w -> w.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) } }
        }
    }

    @Test
    fun mergeSupersedesTaggedDeleteFileWithoutChangingItsHistoricalSnapshots() {
        // Both deletions are <= latest → id 1 and 5 gone, 8 rows remain.
        assertThat(computeScalar("SELECT count(*) FROM t")).isEqualTo(8L)
        assertThat(computeActual("SELECT id FROM t WHERE id IN (1, 5)").materializedRows).isEmpty()
        computeActual("MERGE INTO t USING (VALUES 7) AS s(id) ON t.id = s.id WHEN MATCHED THEN DELETE")
        val latest = computeActual("SELECT id FROM t ORDER BY id").materializedRows.map { it.getField(0) }
        assertThat(latest).containsExactly(0, 2, 3, 4, 6, 8, 9)
        val historical = computeActual("SELECT id FROM t FOR VERSION AS OF $firstDeleteSnapshot ORDER BY id")
            .materializedRows.map { it.getField(0) }
        assertThat(historical).containsExactly(0, 2, 3, 4, 5, 6, 7, 8, 9)
    }

    @Test
    fun timeTravelToFirstDeleteAppliesOnlyEarlierDeletion() {
        // AS OF the first deletion's snapshot: only id=1 is deleted; id=5's deletion (a later
        // snapshot) must NOT apply, so 9 rows remain and id=5 is still present.
        assertThat(computeScalar("SELECT count(*) FROM t FOR VERSION AS OF $firstDeleteSnapshot"))
                .`as`("only the first deletion applies at its snapshot")
                .isEqualTo(9L)
        assertThat(computeActual("SELECT id FROM t FOR VERSION AS OF $firstDeleteSnapshot WHERE id = 5")
                .materializedRows.map { it.getField(0) as Int })
                .`as`("id=5 not yet deleted at the first deletion's snapshot")
                .containsExactly(5)
        assertThat(computeActual("SELECT id FROM t FOR VERSION AS OF $firstDeleteSnapshot WHERE id = 1")
                .materializedRows)
                .`as`("id=1 already deleted at this snapshot")
                .isEmpty()
    }

    @Test
    fun timeTravelToPartialMaxAppliesAllDeletions() {
        assertThat(computeScalar("SELECT count(*) FROM t FOR VERSION AS OF $partialMax")).isEqualTo(8L)
    }
}
