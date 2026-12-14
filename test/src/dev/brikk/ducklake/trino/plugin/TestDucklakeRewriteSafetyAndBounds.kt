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
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.NodeVersion
import io.trino.spi.security.ConnectorIdentity
import io.trino.testing.QueryFailedException
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger

/**
 * Cross-engine regressions for `rewrite_data_files` partial backdating safety and bounded
 * `max_compacted_files` era selection:
 * - partial compaction refuses any source file whose embedded row origin snapshots predate its
 *   visibility `begin_snapshot` (e.g. an ordinary-rewritten file whose retired original sources
 *   remain visible at earlier snapshots, preventing duplicate historical rows);
 * - `max_compacted_files` bounds historical column/spec lookups to selected untrusted groups and
 *   column-version intervals rather than querying every unselected candidate file, while still
 *   compacting the exact cap within matching partition + column eras.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeRewriteSafetyAndBounds : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "rewrite-safety-bounds"

    @Test
    fun partialRewriteRefusesOrdinaryRewrittenSourcePreventingHistoricalDuplicates() {
        val dupTableName = "partial_after_ordinary_dup"
        val dupTable = "test_schema.$dupTableName"
        val laterTableName = "partial_after_ordinary_later"
        val laterTable = "test_schema.$laterTableName"
        try {
            var s3 = 0L
            var laterS2 = 0L
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    // Scenario A: retired pair ordinary rewrite + earlier uncompacted file -> partial
                    // backdating to s3 would expose rows 1 & 2 while their retired files are still visible.
                    statement.execute("CREATE TABLE ducklake_db.$dupTable (id BIGINT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$dupTableName')")
                    statement.execute("INSERT INTO ducklake_db.$dupTable VALUES (1)")
                    statement.execute("INSERT INTO ducklake_db.$dupTable VALUES (2)")
                    statement.execute("INSERT INTO ducklake_db.$dupTable VALUES (3)")
                    s3 = currentSnapshotId()

                    // Scenario B: retired pair ordinary rewrite + later row insert -> partial
                    statement.execute("CREATE TABLE ducklake_db.$laterTable (id BIGINT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$laterTableName')")
                    statement.execute("INSERT INTO ducklake_db.$laterTable VALUES (1)")
                    statement.execute("INSERT INTO ducklake_db.$laterTable VALUES (2)")
                    laterS2 = currentSnapshotId()
                }
            }
            // Ordinary rewrite retires {file1, file2} and leaves file3 (begin=s3) untouched.
            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', " +
                    "table_name => '$dupTableName', max_compacted_files => 2)")
            assertFileCount(dupTable, 2)

            // Ordinary rewrite retires {file1, file2}, then insert later row (3).
            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$laterTableName')")
            assertFileCount(laterTable, 1)
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { it.execute("INSERT INTO ducklake_db.$laterTable VALUES (3)") }
            }
            assertFileCount(laterTable, 2)

            // Both partial rewrites must refuse because the ordinary-rewritten source carries
            // row origin snapshots older than its visibility begin_snapshot.
            assertThatThrownBy {
                computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', " +
                        "table_name => '$dupTableName', reclaim_sources_immediately => true)")
            }.isInstanceOf(QueryFailedException::class.java)

            assertFileCount(dupTable, 2)
            assertThat(computeActual("SELECT id FROM $dupTable FOR VERSION AS OF $s3 ORDER BY id")
                    .materializedRows.map { it.getField(0) as Long })
                    .`as`("no duplicate historical rows at s3")
                    .containsExactly(1L, 2L, 3L)
            assertThat(computeActual("SELECT id FROM $dupTable ORDER BY id")
                    .materializedRows.map { it.getField(0) as Long })
                    .containsExactly(1L, 2L, 3L)

            assertThatThrownBy {
                computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', " +
                        "table_name => '$laterTableName', reclaim_sources_immediately => true)")
            }.isInstanceOf(QueryFailedException::class.java)

            assertFileCount(laterTable, 2)
            assertThat(computeActual("SELECT id FROM $laterTable FOR VERSION AS OF $laterS2 ORDER BY id")
                    .materializedRows.map { it.getField(0) as Long })
                    .containsExactly(1L, 2L)
            assertThat(computeActual("SELECT id FROM $laterTable ORDER BY id")
                    .materializedRows.map { it.getField(0) as Long })
                    .containsExactly(1L, 2L, 3L)
        }
        finally {
            tryDropTable(dupTable)
            tryDropTable(laterTable)
        }
    }

    @Test
    fun maxCompactedFilesBoundsHistoricalEraQueriesAndCompactsExactCap() {
        val multiPartName = "cap_bounds_multipart_era"
        val multiPartTable = "test_schema.$multiPartName"
        val exactCap3Name = "cap3_mixed_era_same_text"
        val exactCap3Table = "test_schema.$exactCap3Name"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    // 6 partitions x 2 FLOAT files = 12 distinct snapshots, plus 2 DOUBLE files in
                    // partition "0.1" after promotion, then rename so all 14 files are untrusted.
                    statement.execute("CREATE TABLE ducklake_db.$multiPartTable (c FLOAT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$multiPartName')")
                    statement.execute("ALTER TABLE ducklake_db.$multiPartTable SET PARTITIONED BY (c)")
                    for (p in listOf("0.1", "0.2", "0.3", "0.4", "0.5", "0.6")) {
                        statement.execute("INSERT INTO ducklake_db.$multiPartTable VALUES ($p, 1)")
                        statement.execute("INSERT INTO ducklake_db.$multiPartTable VALUES ($p, 2)")
                    }
                    statement.execute("ALTER TABLE ducklake_db.$multiPartTable ALTER c TYPE DOUBLE")
                    statement.execute("INSERT INTO ducklake_db.$multiPartTable VALUES (0.1, 4)")
                    statement.execute("INSERT INTO ducklake_db.$multiPartTable VALUES (0.1, 8)")
                    statement.execute("ALTER TABLE ducklake_db.$multiPartTable RENAME COLUMN c TO c2")

                    // Single coarse group with 3 FLOAT "0.1" files + 2 DOUBLE "0.1" files after rename.
                    statement.execute("CREATE TABLE ducklake_db.$exactCap3Table (c FLOAT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$exactCap3Name')")
                    statement.execute("ALTER TABLE ducklake_db.$exactCap3Table SET PARTITIONED BY (c)")
                    statement.execute("INSERT INTO ducklake_db.$exactCap3Table VALUES (0.1, 1)")
                    statement.execute("INSERT INTO ducklake_db.$exactCap3Table VALUES (0.1, 2)")
                    statement.execute("INSERT INTO ducklake_db.$exactCap3Table VALUES (0.1, 4)")
                    statement.execute("ALTER TABLE ducklake_db.$exactCap3Table ALTER c TYPE DOUBLE")
                    statement.execute("INSERT INTO ducklake_db.$exactCap3Table VALUES (0.1, 8)")
                    statement.execute("INSERT INTO ducklake_db.$exactCap3Table VALUES (0.1, 16)")
                    statement.execute("ALTER TABLE ducklake_db.$exactCap3Table RENAME COLUMN c TO c2")
                }
            }
            assertFileCount(multiPartTable, 14)
            assertFileCount(exactCap3Table, 5)

            // Cap = 2 on 14 untrusted files across 6 partitions must bound historical era lookups
            // to the selected group/versions rather than querying all 14 snapshots, and compact
            // exactly 2 files (14 -> 13).
            val stats1 = runRewriteCountingHistoricalQueries(multiPartName, maxCompactedFiles = 2L)
            assertFileCount(multiPartTable, 13)
            assertThat(stats1.historicalColumnQueries)
                    .`as`("historical getTableColumns calls bounded under max_compacted_files=2")
                    .isLessThanOrEqualTo(2)
            assertThat(stats1.historicalSpecQueries)
                    .`as`("no historical getPartitionSpecs calls needed for active spec")
                    .isZero()
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$multiPartTable WHERE c2 = CAST(0.1::FLOAT AS DOUBLE)", 3L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$multiPartTable WHERE c2 = 0.1::DOUBLE", 12L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$multiPartTable", 30L)

            // Cap = 3 on 3 FLOAT "0.1" + 2 DOUBLE "0.1" must compact exactly 3 files from the
            // FLOAT era (5 -> 3) while keeping both DOUBLE files separate and bounding era queries.
            val stats2 = runRewriteCountingHistoricalQueries(exactCap3Name, maxCompactedFiles = 3L)
            assertFileCount(exactCap3Table, 3)
            assertThat(stats2.historicalColumnQueries)
                    .`as`("historical getTableColumns calls bounded by touched column versions")
                    .isLessThanOrEqualTo(2)
            assertThat(stats2.historicalSpecQueries).isZero()
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$exactCap3Table WHERE c2 = CAST(0.1::FLOAT AS DOUBLE)", 7L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$exactCap3Table WHERE c2 = 0.1::DOUBLE", 24L)
        }
        finally {
            tryDropTable(multiPartTable)
            tryDropTable(exactCap3Table)
        }
    }

    @Test
    fun allSingletonErasMax2StopsWithinBudgetAndLaterPairWithinBudgetCompacts() {
        val singletonsName = "all_singleton_eras_max2"
        val singletonsTable = "test_schema.$singletonsName"
        val laterPairName = "later_pair_within_budget"
        val laterPairTable = "test_schema.$laterPairName"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    // 14 files in 1 coarse group (c = 10), each in a distinct column version (0 pairs).
                    statement.execute("CREATE TABLE ducklake_db.$singletonsTable (c0 INT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$singletonsName')")
                    statement.execute("ALTER TABLE ducklake_db.$singletonsTable SET PARTITIONED BY (c0)")
                    for (i in 1..14) {
                        statement.execute("INSERT INTO ducklake_db.$singletonsTable VALUES (10, $i)")
                        statement.execute("ALTER TABLE ducklake_db.$singletonsTable RENAME COLUMN c${i - 1} TO c$i")
                    }

                    // 3 singleton eras followed by a 2-file pair in era 4, then renamed so all 5 are untrusted.
                    statement.execute("CREATE TABLE ducklake_db.$laterPairTable (c0 INT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$laterPairName')")
                    statement.execute("ALTER TABLE ducklake_db.$laterPairTable SET PARTITIONED BY (c0)")
                    statement.execute("INSERT INTO ducklake_db.$laterPairTable VALUES (10, 1)")
                    statement.execute("ALTER TABLE ducklake_db.$laterPairTable RENAME COLUMN c0 TO c1")
                    statement.execute("INSERT INTO ducklake_db.$laterPairTable VALUES (10, 2)")
                    statement.execute("ALTER TABLE ducklake_db.$laterPairTable RENAME COLUMN c1 TO c2")
                    statement.execute("INSERT INTO ducklake_db.$laterPairTable VALUES (10, 4)")
                    statement.execute("ALTER TABLE ducklake_db.$laterPairTable RENAME COLUMN c2 TO c3")
                    statement.execute("INSERT INTO ducklake_db.$laterPairTable VALUES (10, 8)")
                    statement.execute("INSERT INTO ducklake_db.$laterPairTable VALUES (10, 16)")
                    statement.execute("ALTER TABLE ducklake_db.$laterPairTable RENAME COLUMN c3 TO c4")
                }
            }
            assertFileCount(singletonsTable, 14)
            assertFileCount(laterPairTable, 5)

            // All-singleton eras with max_compacted_files = 2 must stop at the strict per-call
            // discovery budget (<= 8 historical queries, never all 14) with zero outputs and zero commits.
            val singletonStats = runRewriteCountingHistoricalQueries(singletonsName, maxCompactedFiles = 2L)
            assertThat(singletonStats.historicalColumnQueries)
                    .`as`("singleton-era discovery capped well below total candidate count 14")
                    .isLessThanOrEqualTo(8)
            assertThat(singletonStats.historicalSpecQueries).isZero()
            assertThat(singletonStats.rewriteCommits).isZero()
            assertThat(singletonStats.outputFilesCreated).isZero()
            assertFileCount(singletonsTable, 14)
            assertThat(computeScalar("SELECT sum(v) FROM $singletonsTable WHERE c14 = 10")).isEqualTo(105L)

            // Valid later pair after 3 singleton eras still discovers and compacts the pair within budget.
            val laterPairStats = runRewriteCountingHistoricalQueries(laterPairName, maxCompactedFiles = 2L)
            assertThat(laterPairStats.historicalColumnQueries)
                    .`as`("later pair discovered within bounded historical query budget")
                    .isLessThanOrEqualTo(4)
            assertThat(laterPairStats.historicalSpecQueries).isZero()
            assertThat(laterPairStats.rewriteCommits).isEqualTo(1)
            assertThat(laterPairStats.outputFilesCreated).isEqualTo(1)
            assertFileCount(laterPairTable, 4)
            assertThat(computeScalar("SELECT sum(v) FROM $laterPairTable WHERE c4 = 10")).isEqualTo(31L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$laterPairTable WHERE c4 = 10", 31L)
        }
        finally {
            tryDropTable(singletonsTable)
            tryDropTable(laterPairTable)
        }
    }

    private data class RewriteCallStats(
            val historicalColumnQueries: Int,
            val historicalSpecQueries: Int,
            val rewriteCommits: Int,
            val outputFilesCreated: Int)

    private fun runRewriteCountingHistoricalQueries(tableName: String, maxCompactedFiles: Long): RewriteCallStats {
        val isolated = getIsolatedCatalog()
        val config = DucklakeConfig()
                .setCatalogDatabaseUrl(isolated.jdbcUrl)
                .setCatalogDatabaseUser(isolated.user)
                .setCatalogDatabasePassword(isolated.password)
                .setDataPath(isolated.dataDir.toAbsolutePath().toString())
        val historicalColumnQueries = AtomicInteger(0)
        val historicalSpecQueries = AtomicInteger(0)
        val rewriteCommits = AtomicInteger(0)
        val outputFilesCreated = AtomicInteger(0)
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { realCatalog ->
            val readSnapshot = realCatalog.currentSnapshotId
            val countingCatalog = object : DucklakeCatalog by realCatalog {
                override fun getTableColumns(tableId: Long, snapshotId: Long): List<DucklakeColumn> {
                    if (snapshotId < readSnapshot) {
                        historicalColumnQueries.incrementAndGet()
                    }
                    return realCatalog.getTableColumns(tableId, snapshotId)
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
                    rewriteCommits.incrementAndGet()
                    realCatalog.rewriteDataFiles(tableId, sourceDataFileIds, fragments, readSnapshotId)
                }
            }
            val localFsFactory = LocalFileSystemFactory(Path.of("/"))
            val fsFactory = object : DucklakeFileSystemFactory {
                override fun create(identity: ConnectorIdentity): TrinoFileSystem {
                    val delegate = localFsFactory.create(identity)
                    return object : TrinoFileSystem by delegate {
                        override fun newInputFile(location: Location) = delegate.newInputFile(normalize(location))
                        override fun newInputFile(location: Location, length: Long) =
                            delegate.newInputFile(normalize(location), length)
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
            procedure.rewriteDataFiles(SESSION, AllowAllAccessControl(), "test_schema", tableName, "100MB", "512MB", false, maxCompactedFiles)
        }
        return RewriteCallStats(
                historicalColumnQueries.get(),
                historicalSpecQueries.get(),
                rewriteCommits.get(),
                outputFilesCreated.get())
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
