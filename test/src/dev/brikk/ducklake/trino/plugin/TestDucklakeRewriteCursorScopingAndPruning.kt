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
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode

/**
 * Regressions for:
 * - per-table optimistic concurrency on [DucklakeRewriteDiscoveryCursors] so unrelated table
 *   activity (no-ops or compactions) does not discard another table's cursor updates while still
 *   preserving same-table compaction and LRU eviction protection;
 * - pruning dead pending eras against the first UNPROCESSED split's `begin_snapshot` rather than
 *   the last processed split, so 2048 same-snapshot dead singleton eras followed by a later pair
 *   do not hit the 1024 pending-era cap and compact the pair cleanly.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeRewriteCursorScopingAndPruning : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "rewrite-cursor-scoping"

    @Test
    fun unrelatedTableActivityDoesNotStallPerTableCursorWhilePreservingEvictionProtection() {
        // Part A: Per-table version checks + compaction & LRU eviction protection.
        val cache = DucklakeRewriteDiscoveryCursors(maxEntries = 4)
        val cursor1A = DucklakeRewriteDiscoveryCursors.DiscoveryCursor(1L, mapOf(0 to "1"), 10L, "p1a")
        val cursor1B = DucklakeRewriteDiscoveryCursors.DiscoveryCursor(1L, mapOf(0 to "1"), 20L, "p1b")
        val cursor2 = DucklakeRewriteDiscoveryCursors.DiscoveryCursor(1L, mapOf(0 to "2"), 15L, "p2")
        val stale = DucklakeRewriteDiscoveryCursors.DiscoveryCursor(1L, mapOf(0 to "1"), 99L, "stale")

        // Absent table 1 must still accept its cursor after unrelated table 2/3 activity.
        val snap1Absent = cache.beginScan(1L)
        val snap2 = cache.beginScan(2L)
        cache.advanceIfUnchanged(2L, snap2, cursor2)
        cache.updateAfterCompaction(2L, null)
        val snap3Noop = cache.beginScan(3L)
        cache.advanceIfUnchanged(3L, snap3Noop, null)
        cache.advanceIfUnchanged(1L, snap1Absent, cursor1A)
        assertThat(cache.peek(1L))
                .`as`("unrelated table updates/no-ops must not discard absent table 1 cursor")
                .isEqualTo(cursor1A)

        // Present table 1 must still advance after unrelated table 2 activity.
        val snap1Present = cache.beginScan(1L)
        val snap2Again = cache.beginScan(2L)
        cache.advanceIfUnchanged(2L, snap2Again, cursor2)
        cache.updateAfterCompaction(2L, null)
        cache.advanceIfUnchanged(1L, snap1Present, cursor1B)
        assertThat(cache.peek(1L))
                .`as`("unrelated table activity must not discard present table 1 cursor update")
                .isEqualTo(cursor1B)

        // Same-table compaction clears cursor and blocks stale concurrent writer even after LRU eviction.
        val snap1BeforeCompact = cache.beginScan(1L)
        cache.updateAfterCompaction(1L, null)
        assertThat(cache.peek(1L)).isNull()
        for (otherTable in 10L..15L) {
            val s = cache.beginScan(otherTable)
            cache.advanceIfUnchanged(otherTable, s, cursor2)
        }
        cache.advanceIfUnchanged(1L, snap1BeforeCompact, stale)
        assertThat(cache.peek(1L))
                .`as`("stale pre-compaction snapshot must be rejected even after LRU eviction")
                .isNull()

        // Absent snapshot before same-table compaction + LRU tombstone eviction must also be rejected.
        val snap20Absent = cache.beginScan(20L)
        cache.updateAfterCompaction(20L, null)
        for (otherTable in 30L..35L) {
            val s = cache.beginScan(otherTable)
            cache.advanceIfUnchanged(otherTable, s, cursor2)
        }
        cache.advanceIfUnchanged(20L, snap20Absent, stale)
        assertThat(cache.peek(20L))
                .`as`("absent snapshot invalidated by compaction + tombstone eviction must be rejected")
                .isNull()

        // Full cache: uncached table 40 acquires a versioned entry at scan start; unrelated table
        // evictions of *other* entries must not discard table 40's first cursor update.
        val snap40FullCache = cache.beginScan(40L)
        cache.updateAfterCompaction(50L, cursor2)
        cache.advanceIfUnchanged(40L, snap40FullCache, cursor1A)
        assertThat(cache.peek(40L))
                .`as`("unrelated eviction on full cache must not discard uncached table 40 first cursor")
                .isEqualTo(cursor1A)

        // Part B: End-to-end procedure verification — concurrent unrelated table compaction & no-op
        // during table A's first bounded scan must not stall table A's resume cursor.
        val tableAName = "cursor_scoped_table_a"
        val tableA = "test_schema.$tableAName"
        val tableBName = "cursor_scoped_table_b"
        val tableB = "test_schema.$tableBName"
        try {
            createScopedCursorFixtures(tableAName, tableBName)
            assertFileCount(tableA, 17)
            assertFileCount(tableB, 2)

            val isolated = getIsolatedCatalog()
            RewriteProcedureTestSupport.withInstrumentedProcedure(
                    isolated.jdbcUrl, isolated.user, isolated.password,
                    isolated.dataDir.toAbsolutePath().toString(),
                    onFirstHistoricalQuery = { harness ->
                        // Mid-scan on table A: compact unrelated table B and then run a no-op on B.
                        harness.invokeUnrelated(tableBName, partial = false, maxCompactedFiles = 0L)
                        harness.invokeUnrelated(tableBName, partial = false, maxCompactedFiles = 0L)
                    }) { harness ->
                val call1 = harness.invoke(tableAName, partial = false, maxCompactedFiles = 2L)
                assertThat(call1.commits).`as`("table B compacted mid-scan; table A did not").isEqualTo(1)
                assertThat(harness.cursorCount())
                        .`as`("table A cursor must survive unrelated table B compaction & no-op")
                        .isEqualTo(1)
                assertFileCount(tableA, 17)
                assertFileCount(tableB, 1)

                val call2 = harness.invoke(tableAName, partial = false, maxCompactedFiles = 2L)
                assertThat(call2.historicalColumnQueries).isLessThanOrEqualTo(1)
                assertThat(call2.commits).`as`("table A call 2 must resume and compact pair").isEqualTo(1)
                assertThat(call2.outputFilesCreated).isEqualTo(1)
                assertThat(harness.cursorCount()).isZero()
                assertFileCount(tableA, 16)
            }
            assertThat(computeScalar("SELECT sum(v) FROM $tableA WHERE c3 = 6")).isEqualTo(300L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$tableA WHERE c3 = 6", 300L)
        }
        finally {
            tryDropTable(tableA)
            tryDropTable(tableB)
        }
    }

    @Test
    fun fullCacheUnrelatedCompactionsDoNotStallUncachedTargetFromReachingPair() {
        val tableAName = "full_cache_target_table_a"
        val tableA = "test_schema.$tableAName"
        val tableBName = "full_cache_unrelated_table_b"
        val tableB = "test_schema.$tableBName"
        try {
            createScopedCursorFixtures(tableAName, tableBName)
            assertFileCount(tableA, 17)
            assertFileCount(tableB, 2)

            val isolated = getIsolatedCatalog()
            RewriteProcedureTestSupport.withInstrumentedProcedure(
                    isolated.jdbcUrl, isolated.user, isolated.password,
                    isolated.dataDir.toAbsolutePath().toString(),
                    onFirstHistoricalQuery = { harness ->
                        // Cache is already at MAX_CURSOR_ENTRIES (128). Compaction on unrelated
                        // table B (plus another unrelated cursor update) forces LRU evictions of
                        // other tables while uncached table A is mid-scan.
                        harness.invokeUnrelated(tableBName, partial = false, maxCompactedFiles = 0L)
                        harness.fillCacheWithUnrelatedCursors(startTableId = 200_000L, count = 2)
                    }) { harness ->
                harness.fillCacheWithUnrelatedCursors()
                assertThat(harness.cursorCount()).isEqualTo(DucklakeRewriteDiscoveryCursors.MAX_CURSOR_ENTRIES)
                assertThat(harness.hasCursor(tableAName)).isFalse()

                val call1 = harness.invoke(tableAName, partial = false, maxCompactedFiles = 2L)
                assertThat(call1.commits).`as`("unrelated table B compacted mid-scan; table A did not").isEqualTo(1)
                assertThat(harness.hasCursor(tableAName))
                        .`as`("uncached table A must persist its first cursor despite full-cache unrelated evictions")
                        .isTrue()
                assertThat(harness.cursorCount()).isLessThanOrEqualTo(DucklakeRewriteDiscoveryCursors.MAX_CURSOR_ENTRIES)
                assertFileCount(tableA, 17)
                assertFileCount(tableB, 1)

                val call2 = harness.invoke(tableAName, partial = false, maxCompactedFiles = 2L)
                assertThat(call2.historicalColumnQueries).isLessThanOrEqualTo(1)
                assertThat(call2.commits).`as`("call 2 must resume table A and compact group 6 pair").isEqualTo(1)
                assertThat(call2.outputFilesCreated).isEqualTo(1)
                assertThat(harness.hasCursor(tableAName)).isFalse()
                assertFileCount(tableA, 16)
            }
            assertThat(computeScalar("SELECT sum(v) FROM $tableA WHERE c3 = 6")).isEqualTo(300L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$tableA WHERE c3 = 6", 300L)
        }
        finally {
            tryDropTable(tableA)
            tryDropTable(tableB)
        }
    }

    @Test
    fun deadSameSnapshotErasPrunedByFirstUnprocessedSnapshotIncluding2048SingletonsThenPair() {
        val tableName = "dead_2048_singletons_then_pair"
        val table = "test_schema.$tableName"
        try {
            create2048SameSnapshotSingletonsThenLaterPairFixture(tableName)
            assertFileCount(table, 2050)

            val isolated = getIsolatedCatalog()
            RewriteProcedureTestSupport.withInstrumentedProcedure(
                    isolated.jdbcUrl, isolated.user, isolated.password,
                    isolated.dataDir.toAbsolutePath().toString()) { harness ->
                // max_compacted_files=0 -> probe cap 1024, pending cap 1024.
                // Call 1 scans B1..B1024 at s1; first unprocessed is B1025 (still s1) -> 1024 live.
                val call1 = harness.invoke(tableName, partial = false, maxCompactedFiles = 0L)
                assertThat(call1.commits).isZero()
                assertThat(call1.outputFilesCreated).isZero()
                assertThat(harness.cursorCount()).isEqualTo(1)
                assertThat(harness.pendingEraCount(tableName)).isEqualTo(1024)
                assertFileCount(table, 2050)

                // Call 2 scans B1025..B2048 at s1; first unprocessed is A1 at s2 > s1.
                // Pruning against nextUnprocessed.beginSnapshot (s2) drops all 2048 dead s1 eras
                // instead of overflowing the 1024 pending cap.
                val call2 = harness.invoke(tableName, partial = false, maxCompactedFiles = 0L)
                assertThat(call2.commits).isZero()
                assertThat(call2.outputFilesCreated).isZero()
                assertThat(harness.cursorCount()).isEqualTo(1)
                assertThat(harness.pendingEraCount(tableName))
                        .`as`("all 2048 dead s1 eras pruned because next unprocessed split is at s2 > s1")
                        .isZero()
                assertFileCount(table, 2050)

                // Call 3 resumes directly at [A1, A2] (s2) and compacts the pair.
                val call3 = harness.invoke(tableName, partial = false, maxCompactedFiles = 0L)
                assertThat(call3.commits).`as`("call 3 must compact later pair [A1, A2]").isEqualTo(1)
                assertThat(call3.outputFilesCreated).isEqualTo(1)
                assertThat(harness.cursorCount()).isZero()
                assertFileCount(table, 2049)
            }
        }
        finally {
            tryDropTable(table)
        }
    }

    private fun createScopedCursorFixtures(tableAName: String, tableBName: String) {
        val tableA = "test_schema.$tableAName"
        val tableB = "test_schema.$tableBName"
        createDuckdbConnection().use { connection ->
            connection.createStatement().use { statement ->
                statement.execute("CREATE TABLE ducklake_db.$tableA (c0 INT, v INT)")
                statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                        "schema => 'test_schema', table_name => '$tableAName')")
                statement.execute("ALTER TABLE ducklake_db.$tableA SET PARTITIONED BY (c0)")
                for (era in 1..3) {
                    for (part in 1..5) {
                        statement.execute("INSERT INTO ducklake_db.$tableA VALUES ($part, ${era * 10 + part})")
                    }
                    if (era < 3) {
                        statement.execute("ALTER TABLE ducklake_db.$tableA RENAME COLUMN c${era - 1} TO c$era")
                    }
                }
                statement.execute("INSERT INTO ducklake_db.$tableA VALUES (6, 100)")
                statement.execute("INSERT INTO ducklake_db.$tableA VALUES (6, 200)")
                statement.execute("ALTER TABLE ducklake_db.$tableA RENAME COLUMN c2 TO c3")

                statement.execute("CREATE TABLE ducklake_db.$tableB (id INT)")
                statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                        "schema => 'test_schema', table_name => '$tableBName')")
                statement.execute("INSERT INTO ducklake_db.$tableB VALUES (1)")
                statement.execute("INSERT INTO ducklake_db.$tableB VALUES (2)")
            }
        }
    }

    private fun create2048SameSnapshotSingletonsThenLaterPairFixture(tableName: String) {
        val table = "test_schema.$tableName"
        val renameSnapshot: Long
        createDuckdbConnection().use { connection ->
            connection.createStatement().use { statement ->
                statement.execute("CREATE TABLE ducklake_db.$table (c0 INT, v INT)")
                statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                        "schema => 'test_schema', table_name => '$tableName')")
                statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (c0)")
                // s1: seed singleton file (will be cloned to 2048 distinct partial_max singletons at s1).
                statement.execute("INSERT INTO ducklake_db.$table VALUES (1, 1)")
                // s2 > s1: eligible pair [A1, A2] with partial_max = NULL.
                statement.execute("INSERT INTO ducklake_db.$table VALUES (1, 100)")
                statement.execute("INSERT INTO ducklake_db.$table VALUES (1, 200)")
                statement.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN c0 TO c1")
                renameSnapshot = currentSnapshotId()
            }
        }
        val isolated = getIsolatedCatalog()
        RewriteProcedureTestSupport.cloneFirstFileToSameSnapshotSingletons(
                isolated.jdbcUrl, isolated.user, isolated.password,
                isolated.dataDir.toAbsolutePath(), tableName,
                totalSingletonCount = 2048, firstPartialMax = renameSnapshot)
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
