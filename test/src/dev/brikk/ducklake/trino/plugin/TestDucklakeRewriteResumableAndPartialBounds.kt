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
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.catalog.PartialMergedFile
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.NodeVersion
import io.trino.spi.TrinoException
import io.trino.spi.security.ConnectorIdentity
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicInteger

/**
 * Cross-engine regressions for:
 * - resumable bounded era discovery across repeated `rewrite_data_files` calls (70 singleton eras
 *   followed by an eligible pair reaches and compacts the pair in two bounded calls with a
 *   bounded coordinator-local cursor);
 * - bounded partial-rewrite schema compatibility validation (constant-time fast path when
 *   `schema_version` is unchanged, budget-capped refusal before writers when `schema_version`
 *   changed across too many distinct snapshots, preserved dropped-column refusal, and valid small
 *   partial control).
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeRewriteResumableAndPartialBounds : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "rewrite-resume-bounds"

    @Test
    fun seventySingletonErasThenPairCompactsInTwoBoundedCallsWithBoundedCursor() {
        val tableName = "seventy_singletons_then_pair"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (c0 INT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (c0)")
                    for (i in 1..70) {
                        statement.execute("INSERT INTO ducklake_db.$table VALUES (10, $i)")
                        statement.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN c${i - 1} TO c$i")
                    }
                    // Era 71: eligible 2-file pair beyond the 64-query per-call discovery budget.
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (10, 1000)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (10, 2000)")
                    statement.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN c70 TO c71")
                }
            }
            assertFileCount(table, 72)

            withInstrumentedProcedure { harness ->
                // Call 1 (default max_compacted_files = 0): strictly bounded at <= 64 historical
                // column queries, writes nothing, advances coordinator-local resume cursor.
                val call1 = harness.invoke(tableName, partial = false, maxCompactedFiles = 0L)
                assertThat(call1.historicalColumnQueries)
                        .`as`("call 1 strictly bounded at per-call historical query budget")
                        .isEqualTo(64)
                assertThat(call1.historicalSpecQueries).isZero()
                assertThat(call1.commits).isZero()
                assertThat(call1.outputFilesCreated).isZero()
                assertFileCount(table, 72)

                // Call 2 (same coordinator singleton procedure): resumes after call 1's prefix,
                // probes the remaining 6 singletons + era 71 pair (7 queries <= 64), and compacts it.
                val call2 = harness.invoke(tableName, partial = false, maxCompactedFiles = 0L)
                assertThat(call2.historicalColumnQueries)
                        .`as`("call 2 resumes from cursor and reaches pair in bounded calls")
                        .isLessThanOrEqualTo(10)
                assertThat(call2.historicalSpecQueries).isZero()
                assertThat(call2.commits).isEqualTo(1)
                assertThat(call2.outputFilesCreated).isEqualTo(1)
                assertThat(harness.cursorCount())
                        .`as`("cursor cleared once scan finishes and compacts pair")
                        .isZero()
                assertFileCount(table, 71)
            }

            val expectedSum = (1..70).sum().toLong() + 3000L
            assertThat(computeScalar("SELECT sum(v) FROM $table WHERE c71 = 10")).isEqualTo(expectedSum)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE c71 = 10", expectedSum)

            // Verify coordinator-local cursor cache is strictly bounded and concurrent-safe.
            val cache = DucklakeRewriteDiscoveryCursors(maxEntries = 16)
            for (tableId in 1L..50L) {
                val snap = cache.get(tableId)
                cache.advanceIfUnchanged(
                        tableId, snap, DucklakeRewriteDiscoveryCursors.DiscoveryCursor(1L, mapOf(0 to "10"), tableId, "f$tableId"))
            }
            assertThat(cache.size()).`as`("LRU cursor cache bounded at maxEntries").isEqualTo(16)
            assertThat(cache.get(1L).cursor).isNull()
            assertThat(cache.get(50L).cursor).isNotNull()
            val staleSnapshot = cache.get(50L)
            cache.updateAfterCompaction(50L, null)
            assertThat(cache.get(50L).cursor).isNull()
            // Stale concurrent call observing pre-compaction epoch cannot restore evicted cursor.
            cache.advanceIfUnchanged(
                    50L, staleSnapshot, DucklakeRewriteDiscoveryCursors.DiscoveryCursor(1L, mapOf(0 to "10"), 99L, "stale"))
            assertThat(cache.get(50L).cursor).isNull()
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun probeBoundaryOnFirstFileOfPairGroupResumesWithoutSkippingOrCycling() {
        val tableName = "probe_boundary_pair_group"
        val table = "test_schema.$tableName"
        try {
            createProbeBoundaryFixture(tableName)
            assertFileCount(table, 17)

            withInstrumentedProcedure { harness ->
                // Call 1: probes 15 singletons in groups 1..5 + first file of group 6 (probe 16 cutoff).
                val call1 = harness.invoke(tableName, partial = false, maxCompactedFiles = 2L)
                assertThat(call1.historicalColumnQueries).isLessThanOrEqualTo(3)
                assertThat(call1.commits).isZero()
                assertThat(call1.outputFilesCreated).isZero()
                assertThat(harness.cursorCount()).isEqualTo(1)
                assertFileCount(table, 17)

                // Call 2: must resume BEFORE the unmatched first file of group 6 and compact the pair.
                val call2 = harness.invoke(tableName, partial = false, maxCompactedFiles = 2L)
                assertThat(call2.historicalColumnQueries).isLessThanOrEqualTo(1)
                assertThat(call2.commits).`as`("call 2 must compact group 6 pair without skipping first file").isEqualTo(1)
                assertThat(call2.outputFilesCreated).isEqualTo(1)
                assertThat(harness.cursorCount()).`as`("cursor cleared after completing pass").isZero()
                assertFileCount(table, 16)

                // Call 3: no remaining pairs and no stuck cursor cycle.
                val call3 = harness.invoke(tableName, partial = false, maxCompactedFiles = 2L)
                assertThat(call3.commits).isZero()
                assertThat(call3.outputFilesCreated).isZero()
                assertThat(harness.cursorCount()).isZero()
                assertFileCount(table, 16)
            }

            assertThat(computeScalar("SELECT sum(v) FROM $table WHERE c3 = 6")).isEqualTo(300L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE c3 = 6", 300L)
            val expectedTotal = (1..3).sumOf { era -> (1..5).sumOf { part -> (era * 10 + part).toLong() } } + 300L
            assertThat(computeScalar("SELECT sum(v) FROM $table")).isEqualTo(expectedTotal)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun nonContiguousEraKeysWithDistinctPartialMaxCompleteAcrossCutoffWithoutCycling() {
        val tableName = "non_contiguous_partial_max_eras"
        val table = "test_schema.$tableName"
        try {
            createNonContiguousPartialMaxFixture(tableName)
            assertFileCount(table, 17)

            withInstrumentedProcedure { harness ->
                // Coarse group c1 = 1 is ordered [A, B1..B15, A], where A is ByPartitionColumns(c0)
                // and B1..B15 have distinct ByFileSnapshot(begin_i, partial_max) era keys spanning
                // the rename c0 -> c1. With max_compacted_files=2 (probe budget 16):
                // Call 1 probes A + B1..B15 (16 probes, 1 historical query), stops before the
                // second A, and saves a bounded resume cursor carrying pending unmatched era A.
                val call1 = harness.invoke(tableName, partial = false, maxCompactedFiles = 2L)
                assertThat(call1.historicalColumnQueries).isLessThanOrEqualTo(2)
                assertThat(call1.commits).isZero()
                assertThat(call1.outputFilesCreated).isZero()
                assertThat(harness.cursorCount()).isEqualTo(1)
                assertThat(harness.pendingEraCount(tableName))
                        .`as`("dead ByFileSnapshot eras B1..B14 dropped; only pending A + B15 carried")
                        .isBetween(1, 2)
                assertFileCount(table, 17)

                // Call 2 resumes at the next unprocessed file (the second A), matches it against
                // the carried pending first A, compacts the pair [A, A], and clears the cursor.
                val call2 = harness.invoke(tableName, partial = false, maxCompactedFiles = 2L)
                assertThat(call2.historicalColumnQueries).isLessThanOrEqualTo(1)
                assertThat(call2.commits).`as`("call 2 must pair carried first A with second A").isEqualTo(1)
                assertThat(call2.outputFilesCreated).isEqualTo(1)
                assertThat(harness.cursorCount()).`as`("cursor cleared after completing pass").isZero()
                assertFileCount(table, 16)

                // Call 3 sees only the 15 remaining distinct B1..B15 singletons (<= 16 probes),
                // performs 0 commits, leaves 0 cursors, and does not cycle or fail.
                val call3 = harness.invoke(tableName, partial = false, maxCompactedFiles = 2L)
                assertThat(call3.commits).isZero()
                assertThat(call3.outputFilesCreated).isZero()
                assertThat(harness.cursorCount()).isZero()
                assertFileCount(table, 16)
            }

            val expectedSum = 100L + 200L + (1..15).sumOf { it.toLong() }
            assertThat(computeScalar("SELECT sum(v) FROM $table WHERE c1 = 1")).isEqualTo(expectedSum)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE c1 = 1", expectedSum)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun probeExhaustionDoesNotBlockPartialSchemaValidationAndAdvancesCursor() {
        val tableName = "probe_exhaustion_partial_validation"
        val table = "test_schema.$tableName"
        val unrelatedName = "unrelated_ddl_for_probe_exhaustion"
        val unrelatedTable = "test_schema.$unrelatedName"
        try {
            val validPairFirstSnapshot = createProbeExhaustionPartialFixture(tableName, unrelatedName)
            assertFileCount(table, 38)

            withInstrumentedProcedure { harness ->
                // max_compacted_files=4 gives 16 historical queries and 32 untrusted probes.
                // Call 1 selects the valid trusted pair (a2 = 0, 2 files), then exhausts all 32
                // probes on singleton eras (1..16) using only 2/16 historical queries and stops
                // at group 17. Partial schema validation must still use the remaining query budget
                // (2 validation queries), compact a2 = 0, and advance the discovery cursor to 17.
                val call1 = harness.invoke(tableName, partial = true, maxCompactedFiles = 4L)
                assertThat(call1.historicalColumnQueries).isLessThanOrEqualTo(2)
                assertThat(call1.validationAllColumnsQueries)
                        .`as`("partial validation must run with remaining query budget despite probe exhaustion")
                        .isEqualTo(2)
                assertThat(call1.commits).`as`("call 1 must compact the valid pair").isEqualTo(1)
                assertThat(call1.outputFilesCreated).isEqualTo(1)
                assertThat(harness.cursorCount()).`as`("cursor must advance to probe cutoff").isEqualTo(1)
                assertFileCount(table, 37)

                // Call 2 proves cursor progressed past groups 1..16: resuming at group 17 reaches
                // and compacts the untrusted pair in group 18 within a single bounded call.
                val call2 = harness.invoke(tableName, partial = false, maxCompactedFiles = 4L)
                assertThat(call2.historicalColumnQueries).isLessThanOrEqualTo(2)
                assertThat(call2.commits).`as`("call 2 must resume at group 17 and compact group 18 pair").isEqualTo(1)
                assertThat(call2.outputFilesCreated).isEqualTo(1)
                assertThat(harness.cursorCount()).`as`("cursor cleared after completing pass").isZero()
                assertFileCount(table, 36)
            }

            assertThat(computeScalar("SELECT sum(v) FROM $table WHERE a2 = 0")).isEqualTo(300L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE a2 = 0", 300L)
            assertThat(computeScalar("SELECT sum(v) FROM $table FOR VERSION AS OF $validPairFirstSnapshot WHERE a2 = 0"))
                    .isEqualTo(100L)
            assertThat(computeScalar("SELECT sum(v) FROM $table WHERE a2 = 18")).isEqualTo(700L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE a2 = 18", 700L)
        }
        finally {
            tryDropTable(table)
            tryDropTable(unrelatedTable)
        }
    }

    @Test
    fun historicalQueryExhaustionDuringDiscoveryDoesNotBlockPartialValidationOrDroppedColumnDetection() {
        val validTableName = "query_exhaustion_partial_validation"
        val validTable = "test_schema.$validTableName"
        val droppedTableName = "query_exhaustion_dropped_col"
        val droppedTable = "test_schema.$droppedTableName"
        val unrelatedName = "unrelated_ddl_for_query_exhaustion"
        val unrelatedTable = "test_schema.$unrelatedName"
        try {
            val validPairFirstSnapshot = createQueryExhaustionPartialFixture(validTableName, unrelatedName)
            assertFileCount(validTable, 21)

            withInstrumentedProcedure { harness ->
                // max_compacted_files=4 gives 16 discovery queries and 32 probes. Call 1 selects
                // the valid trusted pair (a18 = 0, 2 files), then consumes all 16/16 discovery
                // historical queries on singleton eras in group 1 before stopping at era 17.
                // Separate bounded partial validation must still validate a18 = 0, commit, and
                // advance the discovery cursor.
                val call1 = harness.invoke(validTableName, partial = true, maxCompactedFiles = 4L)
                assertThat(call1.historicalColumnQueries).isEqualTo(16)
                assertThat(call1.validationAllColumnsQueries)
                        .`as`("partial validation must run within its own bounded query allowance")
                        .isEqualTo(2)
                assertThat(call1.commits).`as`("call 1 must compact the valid pair").isEqualTo(1)
                assertThat(call1.outputFilesCreated).isEqualTo(1)
                assertThat(harness.cursorCount()).`as`("cursor must advance past scanned eras").isEqualTo(1)
                assertFileCount(validTable, 20)

                // Call 2 proves cursor progressed past eras 1..15: resumes near the tail and
                // compacts group 1's era-18 pair within <= 3 queries in a single bounded call.
                val call2 = harness.invoke(validTableName, partial = false, maxCompactedFiles = 4L)
                assertThat(call2.historicalColumnQueries).isLessThanOrEqualTo(3)
                assertThat(call2.commits).`as`("call 2 must reach and compact tail pair in group 1").isEqualTo(1)
                assertThat(call2.outputFilesCreated).isEqualTo(1)
                assertThat(harness.cursorCount()).`as`("cursor cleared after completing pass").isZero()
                assertFileCount(validTable, 19)
            }

            assertThat(computeScalar("SELECT sum(v) FROM $validTable WHERE a18 = 0")).isEqualTo(300L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$validTable WHERE a18 = 0", 300L)
            assertThat(computeScalar("SELECT sum(v) FROM $validTable FOR VERSION AS OF $validPairFirstSnapshot WHERE a18 = 0"))
                    .isEqualTo(100L)
            val expectedGroup1Sum = (1..17).sumOf { it.toLong() } + 700L
            assertThat(computeScalar("SELECT sum(v) FROM $validTable WHERE a18 = 1")).isEqualTo(expectedGroup1Sum)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$validTable WHERE a18 = 1", expectedGroup1Sum)

            // Counterpart: dropped column must still be detected by separate bounded validation
            // even after selection consumes all 16/16 discovery historical queries.
            val droppedFirstSnapshot = createQueryExhaustionDroppedColumnFixture(droppedTableName)
            assertFileCount(droppedTable, 19)
            withInstrumentedProcedure { harness ->
                assertThatThrownBy {
                    harness.invoke(droppedTableName, partial = true, maxCompactedFiles = 4L)
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("different schema")
                val stats = harness.snapshotStats()
                assertThat(stats.historicalColumnQueries).isEqualTo(16)
                assertThat(stats.validationAllColumnsQueries)
                        .`as`("separate bounded validation must inspect snapshot to detect dropped column")
                        .isEqualTo(1)
                assertThat(stats.outputFilesCreated).isZero()
                assertThat(stats.commits).isZero()
                assertFileCount(droppedTable, 19)
            }
            assertThat(computeScalar("SELECT legacy FROM $droppedTable FOR VERSION AS OF $droppedFirstSnapshot WHERE a17 = 0"))
                    .isEqualTo(901)
        }
        finally {
            tryDropTable(validTable)
            tryDropTable(droppedTable)
            tryDropTable(unrelatedTable)
        }
    }

    @Test
    fun partialRewriteSchemaValidationIsBoundedAndPreservesDroppedColumnDetection() {
        val unchangedName = "partial_unchanged_20"
        val unchangedTable = "test_schema.$unchangedName"
        val budgetExceededName = "partial_ddl_70_snaps"
        val budgetExceededTable = "test_schema.$budgetExceededName"
        val unrelatedName = "unrelated_ddl_table"
        val unrelatedTable = "test_schema.$unrelatedName"
        val droppedColName = "partial_dropped_col"
        val droppedColTable = "test_schema.$droppedColName"
        val smallControlName = "partial_small_control_after_ddl"
        val smallControlTable = "test_schema.$smallControlName"
        try {
            val unchangedS1 = createUnchangedSingleIntFiles(unchangedName, count = 20)
            assertFileCount(unchangedTable, 20)

            // Fast path: unchanged schema_version proves all 20 snapshots compatible with 0
            // validation-phase getAllColumnsWithParentage calls (before Parquet reads begin).
            withInstrumentedProcedure { harness ->
                val stats = harness.invoke(unchangedName, partial = true, maxCompactedFiles = 0L)
                assertThat(stats.validationAllColumnsQueries)
                        .`as`("unchanged schema_version avoids per-snapshot getAllColumnsWithParentage")
                        .isZero()
                assertThat(stats.commits).isEqualTo(1)
                assertFileCount(unchangedTable, 1)
                assertThat(computeScalar("SELECT count(*) FROM $unchangedTable FOR VERSION AS OF $unchangedS1"))
                        .isEqualTo(1L)
                assertThat(computeScalar("SELECT count(*) FROM $unchangedTable")).isEqualTo(20L)
            }

            createUnchangedSingleIntFiles(budgetExceededName, count = 70)
            val (droppedS1, smallS1) = createDroppedAndSmallPartialFixtures(droppedColName, smallControlName, unrelatedName)
            assertFileCount(budgetExceededTable, 70)
            assertFileCount(droppedColTable, 2)
            assertFileCount(smallControlTable, 3)

            withInstrumentedProcedure { harness ->
                // Subcase B: 70 distinct source snapshots exceed the 64-query budget; must refuse
                // clearly BEFORE opening any writer and without querying all 70 snapshots.
                assertThatThrownBy {
                    harness.invoke(budgetExceededName, partial = true, maxCompactedFiles = 0L)
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("budget")
                val bStats = harness.snapshotStats()
                assertThat(bStats.validationAllColumnsQueries)
                        .`as`("partial validation capped strictly at per-call budget (<= 64, not 70)")
                        .isLessThanOrEqualTo(64)
                assertThat(bStats.outputFilesCreated).isZero()
                assertThat(bStats.commits).isZero()
                assertFileCount(budgetExceededTable, 70)

                // Subcase C: dropped column is still refused before writing or retiring sources.
                assertThatThrownBy {
                    harness.invoke(droppedColName, partial = true, maxCompactedFiles = 0L)
                }.isInstanceOf(TrinoException::class.java)
                val cStats = harness.snapshotStats()
                assertThat(cStats.outputFilesCreated).isZero()
                assertThat(cStats.commits).isZero()
                assertFileCount(droppedColTable, 2)
                val historicalDropped = computeActual(
                        "SELECT id, legacy FROM $droppedColTable FOR VERSION AS OF $droppedS1").materializedRows
                assertThat(historicalDropped).hasSize(1)
                assertThat(historicalDropped.single().getField(0)).isEqualTo(1)
                assertThat(historicalDropped.single().getField(1)).isEqualTo(100)

                // Subcase D: valid small control (3 distinct snapshots) succeeds even after unrelated DDL.
                val dStats = harness.invoke(smallControlName, partial = true, maxCompactedFiles = 0L)
                assertThat(dStats.validationAllColumnsQueries).isLessThanOrEqualTo(3)
                assertThat(dStats.commits).isEqualTo(1)
                assertFileCount(smallControlTable, 1)
                assertThat(computeScalar("SELECT count(*) FROM $smallControlTable FOR VERSION AS OF $smallS1"))
                        .isEqualTo(1L)
                assertThat(computeScalar("SELECT count(*) FROM $smallControlTable")).isEqualTo(3L)
            }
        }
        finally {
            tryDropTable(unchangedTable)
            tryDropTable(budgetExceededTable)
            tryDropTable(unrelatedTable)
            tryDropTable(droppedColTable)
            tryDropTable(smallControlTable)
        }
    }

    private fun createProbeBoundaryFixture(tableName: String) {
        val table = "test_schema.$tableName"
        createDuckdbConnection().use { connection ->
            connection.createStatement().use { statement ->
                // Five earlier coarse groups (c = 1..5), each with 3 singleton eras (15 files),
                // followed by coarse group c = 6 with a 2-file pair in era 3 (17 files total).
                // Because only 3 distinct column eras exist, interval caching keeps historical
                // queries at 3 (<= 8), so max_compacted_files=2 hits its 16-probe budget on
                // the FIRST file of group c = 6.
                statement.execute("CREATE TABLE ducklake_db.$table (c0 INT, v INT)")
                statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                        "schema => 'test_schema', table_name => '$tableName')")
                statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (c0)")
                for (era in 1..3) {
                    for (part in 1..5) {
                        statement.execute("INSERT INTO ducklake_db.$table VALUES ($part, ${era * 10 + part})")
                    }
                    if (era < 3) {
                        statement.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN c${era - 1} TO c$era")
                    }
                }
                // Pair in group c = 6 written after c = 1..5 so its files sort last in coarse order.
                statement.execute("INSERT INTO ducklake_db.$table VALUES (6, 100)")
                statement.execute("INSERT INTO ducklake_db.$table VALUES (6, 200)")
                statement.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN c2 TO c3")
            }
        }
    }

    private fun createNonContiguousPartialMaxFixture(tableName: String) {
        val table = "test_schema.$tableName"
        val renameSnapshot: Long
        createDuckdbConnection().use { connection ->
            connection.createStatement().use { statement ->
                // Single coarse group (c = 1) with 17 files ordered [A, B1..B15, A]:
                // file 1 (v=100) and file 17 (v=200) have partial_max=NULL -> ByPartitionColumns(c0).
                // files 2..16 (v=1..15) get partial_max=renameSnapshot so their era keys become
                // distinct ByFileSnapshot(begin_i, renameSnapshot) values between the two A files.
                statement.execute("CREATE TABLE ducklake_db.$table (c0 INT, v INT)")
                statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                        "schema => 'test_schema', table_name => '$tableName')")
                statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (c0)")
                statement.execute("INSERT INTO ducklake_db.$table VALUES (1, 100)")
                for (i in 1..15) {
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (1, $i)")
                }
                statement.execute("INSERT INTO ducklake_db.$table VALUES (1, 200)")
                statement.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN c0 TO c1")
                renameSnapshot = currentSnapshotId()
            }
        }
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            val fileIds = activeFileIdsInOrder(conn, tableName)
            check(fileIds.size == 17) { "Expected 17 files for $tableName, found ${fileIds.size}" }
            conn.prepareStatement("UPDATE ducklake_data_file SET partial_max = ? WHERE data_file_id = ?").use { update ->
                for (middleFileId in fileIds.subList(1, 16)) {
                    update.setLong(1, renameSnapshot)
                    update.setLong(2, middleFileId)
                    update.executeUpdate()
                }
            }
        }
    }

    private fun activeFileIdsInOrder(conn: java.sql.Connection, tableName: String): List<Long> {
        val fileIds = mutableListOf<Long>()
        conn.prepareStatement(
                "SELECT df.data_file_id FROM ducklake_data_file df " +
                        "JOIN ducklake_table t ON df.table_id = t.table_id " +
                        "WHERE t.table_name = ? AND df.end_snapshot IS NULL " +
                        "ORDER BY df.begin_snapshot, df.path").use { select ->
            select.setString(1, tableName)
            select.executeQuery().use { rs ->
                while (rs.next()) {
                    fileIds.add(rs.getLong(1))
                }
            }
        }
        return fileIds
    }

    private fun createProbeExhaustionPartialFixture(tableName: String, unrelatedName: String): Long {
        val table = "test_schema.$tableName"
        var validPairFirstSnapshot = 0L
        createDuckdbConnection().use { connection ->
            connection.createStatement().use { statement ->
                // 17 untrusted coarse groups (1..17) with 2 singleton eras each (z0, z1 -> 34 files),
                // plus an untrusted pair in group 18 (z1 -> 2 files), plus a valid trusted pair in
                // a2 = 0 (2 files, written under current schema after final rename). Because paths
                // under a2=0/ sort before z0=/, a2 = 0 is selected first (2 of 4 files), then 32
                // probes are spent on groups 1..16 using only 2/16 historical queries, hitting probe
                // exhaustion at group 17. Unrelated DDL then bumps schema_version so partial mode
                // must query historical schemas for the selected valid pair.
                statement.execute("CREATE TABLE ducklake_db.$table (z0 INT, v INT)")
                statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                        "schema => 'test_schema', table_name => '$tableName')")
                statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (z0)")
                for (part in 1..17) {
                    statement.execute("INSERT INTO ducklake_db.$table VALUES ($part, ${10 + part})")
                }
                statement.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN z0 TO z1")
                for (part in 1..17) {
                    statement.execute("INSERT INTO ducklake_db.$table VALUES ($part, ${100 + part})")
                }
                statement.execute("INSERT INTO ducklake_db.$table VALUES (18, 300)")
                statement.execute("INSERT INTO ducklake_db.$table VALUES (18, 400)")
                statement.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN z1 TO a2")
                statement.execute("INSERT INTO ducklake_db.$table VALUES (0, 100)")
                validPairFirstSnapshot = currentSnapshotId()
                statement.execute("INSERT INTO ducklake_db.$table VALUES (0, 200)")
                statement.execute("CREATE TABLE ducklake_db.test_schema.$unrelatedName (x INT)")
            }
        }
        return validPairFirstSnapshot
    }

    private fun createQueryExhaustionPartialFixture(tableName: String, unrelatedName: String): Long {
        val table = "test_schema.$tableName"
        var validPairFirstSnapshot = 0L
        createDuckdbConnection().use { connection ->
            connection.createStatement().use { statement ->
                // Group 1 has 17 singleton eras (z0..z16) plus a 2-file pair in era 18 (z17) ->
                // 19 untrusted files across 18 distinct column eras. After renaming z17 -> a18,
                // a valid trusted pair in a18 = 0 sorts first (a18=0/ < z0=1/), followed by group 1
                // whose 17 singleton eras consume all 16/16 discovery queries for max_compacted_files=4.
                statement.execute("CREATE TABLE ducklake_db.$table (z0 INT, v INT)")
                statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                        "schema => 'test_schema', table_name => '$tableName')")
                statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (z0)")
                for (era in 1..17) {
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (1, $era)")
                    statement.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN z${era - 1} TO z$era")
                }
                statement.execute("INSERT INTO ducklake_db.$table VALUES (1, 300)")
                statement.execute("INSERT INTO ducklake_db.$table VALUES (1, 400)")
                statement.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN z17 TO a18")
                statement.execute("INSERT INTO ducklake_db.$table VALUES (0, 100)")
                validPairFirstSnapshot = currentSnapshotId()
                statement.execute("INSERT INTO ducklake_db.$table VALUES (0, 200)")
                statement.execute("CREATE TABLE ducklake_db.test_schema.$unrelatedName (x INT)")
            }
        }
        return validPairFirstSnapshot
    }

    private fun createQueryExhaustionDroppedColumnFixture(tableName: String): Long {
        val table = "test_schema.$tableName"
        var droppedFirstSnapshot = 0L
        createDuckdbConnection().use { connection ->
            connection.createStatement().use { statement ->
                statement.execute("CREATE TABLE ducklake_db.$table (z0 INT, v INT, legacy INT)")
                statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                        "schema => 'test_schema', table_name => '$tableName')")
                statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (z0)")
                for (era in 1..17) {
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (1, $era, ${800 + era})")
                    val nextName = if (era == 17) "a17" else "z$era"
                    statement.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN z${era - 1} TO $nextName")
                }
                statement.execute("INSERT INTO ducklake_db.$table VALUES (0, 100, 901)")
                droppedFirstSnapshot = currentSnapshotId()
                statement.execute("INSERT INTO ducklake_db.$table VALUES (0, 200, 902)")
                statement.execute("ALTER TABLE ducklake_db.$table DROP COLUMN legacy")
            }
        }
        return droppedFirstSnapshot
    }

    private fun createUnchangedSingleIntFiles(tableName: String, count: Int): Long {
        val table = "test_schema.$tableName"
        var firstSnapshot = 0L
        createDuckdbConnection().use { connection ->
            connection.createStatement().use { statement ->
                statement.execute("CREATE TABLE ducklake_db.$table (id INT)")
                statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                        "schema => 'test_schema', table_name => '$tableName')")
                for (i in 1..count) {
                    statement.execute("INSERT INTO ducklake_db.$table VALUES ($i)")
                    if (i == 1) {
                        firstSnapshot = currentSnapshotId()
                    }
                }
            }
        }
        return firstSnapshot
    }

    private fun createDroppedAndSmallPartialFixtures(
            droppedColName: String,
            smallControlName: String,
            unrelatedName: String): Pair<Long, Long> {
        var droppedS1 = 0L
        var smallS1 = 0L
        createDuckdbConnection().use { connection ->
            connection.createStatement().use { statement ->
                val droppedTable = "test_schema.$droppedColName"
                statement.execute("CREATE TABLE ducklake_db.$droppedTable (id INT, legacy INT)")
                statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                        "schema => 'test_schema', table_name => '$droppedColName')")
                statement.execute("INSERT INTO ducklake_db.$droppedTable VALUES (1, 100)")
                droppedS1 = currentSnapshotId()
                statement.execute("INSERT INTO ducklake_db.$droppedTable VALUES (2, 200)")
                statement.execute("ALTER TABLE ducklake_db.$droppedTable DROP COLUMN legacy")

                val smallTable = "test_schema.$smallControlName"
                statement.execute("CREATE TABLE ducklake_db.$smallTable (id INT)")
                statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                        "schema => 'test_schema', table_name => '$smallControlName')")
                statement.execute("INSERT INTO ducklake_db.$smallTable VALUES (1)")
                smallS1 = currentSnapshotId()
                statement.execute("INSERT INTO ducklake_db.$smallTable VALUES (2)")
                statement.execute("INSERT INTO ducklake_db.$smallTable VALUES (3)")

                // Unrelated DDL advances global schema_version after both tables' inserts.
                statement.execute("CREATE TABLE ducklake_db.test_schema.$unrelatedName (x INT)")
            }
        }
        return droppedS1 to smallS1
    }

    private data class CallStats(
            val historicalColumnQueries: Int,
            val validationAllColumnsQueries: Int,
            val historicalSpecQueries: Int,
            val commits: Int,
            val outputFilesCreated: Int)

    private class ProcedureHarness(
            private val procedure: DucklakeRewriteDataFilesProcedure,
            private val catalog: JdbcDucklakeCatalog,
            private val setReadSnapshot: (Long) -> Unit,
            private val historicalColumnQueries: AtomicInteger,
            private val validationAllColumnsQueries: AtomicInteger,
            private val historicalSpecQueries: AtomicInteger,
            private val commits: AtomicInteger,
            private val inputFilesOpened: AtomicInteger,
            private val outputFilesCreated: AtomicInteger) {
        fun invoke(tableName: String, partial: Boolean, maxCompactedFiles: Long): CallStats {
            resetCounters()
            setReadSnapshot(catalog.currentSnapshotId)
            procedure.rewriteDataFiles(SESSION, "test_schema", tableName, "100MB", "512MB", partial, maxCompactedFiles)
            return snapshotStats()
        }

        fun cursorCount(): Int = procedure.discoveryCursors.size()

        fun pendingEraCount(tableName: String): Int {
            val snap = catalog.currentSnapshotId
            val tableId = catalog.getTable("test_schema", tableName, snap)?.tableId ?: return 0
            return procedure.discoveryCursors.get(tableId).cursor?.pendingUnmatchedByEra?.size ?: 0
        }

        fun snapshotStats(): CallStats = CallStats(
                historicalColumnQueries.get(),
                validationAllColumnsQueries.get(),
                historicalSpecQueries.get(),
                commits.get(),
                outputFilesCreated.get())

        private fun resetCounters() {
            historicalColumnQueries.set(0)
            validationAllColumnsQueries.set(0)
            historicalSpecQueries.set(0)
            commits.set(0)
            inputFilesOpened.set(0)
            outputFilesCreated.set(0)
        }
    }

    private fun withInstrumentedProcedure(block: (ProcedureHarness) -> Unit) {
        val isolated = getIsolatedCatalog()
        val config = DucklakeConfig()
                .setCatalogDatabaseUrl(isolated.jdbcUrl)
                .setCatalogDatabaseUser(isolated.user)
                .setCatalogDatabasePassword(isolated.password)
                .setDataPath(isolated.dataDir.toAbsolutePath().toString())
        val historicalColumnQueries = AtomicInteger(0)
        val validationAllColumnsQueries = AtomicInteger(0)
        val historicalSpecQueries = AtomicInteger(0)
        val commits = AtomicInteger(0)
        val inputFilesOpened = AtomicInteger(0)
        val outputFilesCreated = AtomicInteger(0)
        var readSnapshot = 0L

        JdbcDucklakeCatalog(config.toCatalogConfig()).use { realCatalog ->
            val countingCatalog = object : DucklakeCatalog by realCatalog {
                override fun getTableColumns(tableId: Long, snapshotId: Long): List<DucklakeColumn> {
                    if (snapshotId < readSnapshot) {
                        historicalColumnQueries.incrementAndGet()
                    }
                    return realCatalog.getTableColumns(tableId, snapshotId)
                }

                override fun getAllColumnsWithParentage(tableId: Long, snapshotId: Long): List<DucklakeColumn> {
                    if (snapshotId < readSnapshot && inputFilesOpened.get() == 0) {
                        validationAllColumnsQueries.incrementAndGet()
                    }
                    return realCatalog.getAllColumnsWithParentage(tableId, snapshotId)
                }

                override fun getPartitionSpecs(tableId: Long, snapshotId: Long): List<DucklakePartitionSpec> {
                    if (snapshotId < readSnapshot) {
                        historicalSpecQueries.incrementAndGet()
                    }
                    return realCatalog.getPartitionSpecs(tableId, snapshotId)
                }

                override fun rewriteDataFiles(
                        tableId: Long,
                        sourceDataFileIds: Set<Long>,
                        fragments: List<DucklakeWriteFragment>,
                        readSnapshotId: Long) {
                    commits.incrementAndGet()
                    realCatalog.rewriteDataFiles(tableId, sourceDataFileIds, fragments, readSnapshotId)
                }

                override fun rewriteDataFilesPartial(
                        tableId: Long,
                        sourceDataFileIds: Set<Long>,
                        mergedFiles: List<PartialMergedFile>,
                        readSnapshotId: Long) {
                    commits.incrementAndGet()
                    realCatalog.rewriteDataFilesPartial(tableId, sourceDataFileIds, mergedFiles, readSnapshotId)
                }
            }
            val localFsFactory = LocalFileSystemFactory(Path.of("/"))
            val fsFactory = object : DucklakeFileSystemFactory {
                override fun create(identity: ConnectorIdentity): TrinoFileSystem {
                    val delegate = localFsFactory.create(identity)
                    return object : TrinoFileSystem by delegate {
                        override fun newInputFile(location: Location) =
                            delegate.newInputFile(normalize(location)).also { inputFilesOpened.incrementAndGet() }
                        override fun newInputFile(location: Location, length: Long) =
                            delegate.newInputFile(normalize(location), length).also { inputFilesOpened.incrementAndGet() }
                        override fun newOutputFile(location: Location) =
                            delegate.newOutputFile(normalize(location)).also { outputFilesCreated.incrementAndGet() }
                        override fun deleteFile(location: Location) = delegate.deleteFile(normalize(location))
                        private fun normalize(location: Location): Location =
                            if (location.scheme().isPresent) location else Location.of("file://$location")
                    }
                }
            }
            val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
            val pathResolver = DucklakePathResolver(countingCatalog, config)
            val splitManager = DucklakeSplitManager(
                    countingCatalog, config, pathResolver, NoopSplitAffinityProvider())
            val pageSourceProviderFactory = DucklakePageSourceProviderFactory(
                    fsFactory, FileFormatDataSourceStats(), ParquetReaderConfig(),
                    countingCatalog, config, typeConverter)
            val procedure = DucklakeRewriteDataFilesProcedure(
                    countingCatalog, fsFactory, typeConverter, pathResolver,
                    splitManager, pageSourceProviderFactory, NodeVersion.UNKNOWN)
            val harness = ProcedureHarness(
                    procedure, realCatalog, { readSnapshot = it },
                    historicalColumnQueries, validationAllColumnsQueries, historicalSpecQueries,
                    commits, inputFilesOpened, outputFilesCreated)
            block(harness)
        }
    }

    private fun currentSnapshotId(): Long {
        val isolated = getIsolatedCatalog()
        val config = DucklakeConfig()
                .setCatalogDatabaseUrl(isolated.jdbcUrl)
                .setCatalogDatabaseUser(isolated.user)
                .setCatalogDatabasePassword(isolated.password)
                .setDataPath(isolated.dataDir.toAbsolutePath().toString())
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog: DucklakeCatalog ->
            return catalog.currentSnapshotId
        }
    }

    private fun assertFileCount(table: String, expected: Long) {
        val (schema, name) = table.split('.')
        assertThat(computeScalar("SELECT count(*) FROM $schema.\"$name\$files\""))
                .`as`("data files of %s", table)
                .isEqualTo(expected)
    }

    private fun assertDuckdbScalar(sql: String, expected: Long) {
        createDuckdbConnection().use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery(sql).use { rs ->
                    assertThat(rs.next()).isTrue()
                    assertThat(rs.getLong(1)).`as`("DuckDB scalar of %s", sql).isEqualTo(expected)
                }
            }
        }
    }
}
