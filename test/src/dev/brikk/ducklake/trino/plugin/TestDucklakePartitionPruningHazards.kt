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
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.connector.ColumnHandle
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.DynamicFilterSnapshot
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.testing.connector.TestingConnectorSession.SESSION
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.time.LocalDate

/**
 * Durable cross-engine regressions for conservative partition-pruning boundaries:
 * - bucket-first specs (`(bucket(8, c), c)` / `(bucket(8, c), year(c))` / `(bucket(8, c), month(c))`)
 *   are not admitted to partition pruning (first-field admission), avoiding newly exposed
 *   promoted-column and temporal-infinity hazards;
 * - NULL temporal partition values (`year`/`month`/`day`/`hour`) remain conservative because DuckDB
 *   maps non-NULL `DATE`/`TIMESTAMP` `infinity` and `-infinity` to NULL;
 * - overlapping catalog stats keep catalog-stats pruning from bypassing temporal pruning.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakePartitionPruningHazards : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "part-prune-hazards"

    @Test
    fun bucketFirstPromotedColumnIsNotAdmittedToPartitionPruning() {
        val tableName = "duck_prom_float_bucket_first"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (c FLOAT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (bucket(8, c), c)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (0.1, 1)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (5.5, 2)")
                    statement.execute("ALTER TABLE ducklake_db.$table ALTER c TYPE DOUBLE")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (10.5, 4)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (20.5, 8)")
                }
            }
            assertFileCount(table, 4)

            // Bucket-first is not admitted to enforcedPredicate; stats pruning keeps both FLOAT-era
            // files and prunes post-promotion non-matching DOUBLE files.
            assertThat(filteredSplitPaths(tableName, Domain.singleValue(DOUBLE, 0.1f.toDouble())))
                    .hasSize(2)
                    .allSatisfy { assertThat(it).isIn(filteredSplitPaths(tableName, Domain.singleValue(DOUBLE, 5.5))) }
            assertThat(filteredSplitPaths(tableName, Domain.singleValue(DOUBLE, 20.5)))
                    .hasSize(3)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun duckdbNullTemporalPartitionValueRetainsNonNullInfinityRows() {
        // Test both plain year(c) (where temporal pruning IS active) and reversed (bucket, year)
        // (no-pruning control), for DATE and TIMESTAMP.
        for ((suffix, spec) in listOf("year" to "year(c)", "bucket_year" to "bucket(8, c), year(c)")) {
            val dateName = "duck_date_inf_$suffix"
            val dateTable = "test_schema.$dateName"
            val tsName = "duck_ts_inf_$suffix"
            val tsTable = "test_schema.$tsName"
            val temporalKeyIndex = if (suffix == "year") 0 else 1
            try {
                createDuckdbConnection().use { connection ->
                    connection.createStatement().use { statement ->
                        statement.execute("CREATE TABLE ducklake_db.$dateTable (c DATE, v INT)")
                        statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                                "schema => 'test_schema', table_name => '$dateName')")
                        statement.execute("ALTER TABLE ducklake_db.$dateTable SET PARTITIONED BY ($spec)")
                        statement.execute("INSERT INTO ducklake_db.$dateTable VALUES " +
                                "(DATE 'infinity', 1), (DATE '-infinity', 2), " +
                                "(DATE '2020-01-01', 4), (DATE '2021-01-01', 8), (NULL, 16)")

                        statement.execute("CREATE TABLE ducklake_db.$tsTable (c TIMESTAMP, v INT)")
                        statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                                "schema => 'test_schema', table_name => '$tsName')")
                        statement.execute("ALTER TABLE ducklake_db.$tsTable SET PARTITIONED BY ($spec)")
                        statement.execute("INSERT INTO ducklake_db.$tsTable VALUES " +
                                "(TIMESTAMP 'infinity', 1), (TIMESTAMP '2020-01-01 00:00:00', 2), (NULL, 4)")
                    }
                }

                // Confirm DuckLake stored NULL at the temporal partition key for infinity rows.
                assertThat(partitionValuesByKeyIndex(dateName).any { it[temporalKeyIndex] == null }).isTrue()
                assertThat(partitionValuesByKeyIndex(tsName).any { it[temporalKeyIndex] == null }).isTrue()

                assertThat(computeScalar("SELECT sum(v) FROM $dateTable WHERE c IS NOT NULL")).isEqualTo(15L)
                assertThat(computeScalar("SELECT sum(v) FROM $dateTable WHERE c > DATE '2020-06-01'")).isEqualTo(9L)
                assertThat(computeScalar("SELECT sum(v) FROM $dateTable WHERE c < DATE '2020-06-01'")).isEqualTo(6L)
                assertThat(computeScalar("SELECT sum(v) FROM $dateTable WHERE c IS NULL")).isEqualTo(16L)

                assertThat(computeScalar("SELECT sum(v) FROM $tsTable WHERE c IS NOT NULL")).isEqualTo(3L)
                assertThat(computeScalar("SELECT sum(v) FROM $tsTable WHERE c IS NULL")).isEqualTo(4L)
            }
            finally {
                tryDropTable(dateTable)
                tryDropTable(tsTable)
            }
        }
    }

    @Test
    fun temporalPruningActsWhenCatalogStatsOverlapAndBucketFirstDoesNotPrune() {
        val monthOnlyName = "duck_month_overlap_stats"
        val monthOnlyTable = "test_schema.$monthOnlyName"
        val bucketMonthName = "duck_bucket_month_overlap_stats"
        val bucketMonthTable = "test_schema.$bucketMonthName"
        try {
            val bucketOfDate = { date: LocalDate ->
                val block = DATE.createBlockBuilder(null, 1).also { DATE.writeInt(it, date.toEpochDay().toInt()) }.build()
                DucklakePartitionComputer.computeBucket(DATE, block, 0, 8)
            }
            val jan2020 = LocalDate.of(2020, 1, 15)
            val jan2020Bucket = bucketOfDate(jan2020)
            val jan2021SameBucket = (1..31).map { LocalDate.of(2021, 1, it) }.first { bucketOfDate(it) == jan2020Bucket }

            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$monthOnlyTable (c DATE, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$monthOnlyName')")
                    statement.execute("ALTER TABLE ducklake_db.$monthOnlyTable SET PARTITIONED BY (month(c))")
                    statement.execute("INSERT INTO ducklake_db.$monthOnlyTable VALUES " +
                            "(DATE '2020-01-15', 1), (DATE '2021-01-15', 2), " +
                            "(DATE '2020-06-15', 4), " +
                            "(DATE 'infinity', 8), (DATE '-infinity', 16), (NULL, 32)")

                    statement.execute("CREATE TABLE ducklake_db.$bucketMonthTable (c DATE, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$bucketMonthName')")
                    statement.execute("ALTER TABLE ducklake_db.$bucketMonthTable SET PARTITIONED BY (bucket(8, c), month(c))")
                    statement.execute("INSERT INTO ducklake_db.$bucketMonthTable VALUES " +
                            "(DATE '$jan2020', 1), (DATE '$jan2021SameBucket', 2), " +
                            "(DATE '2020-06-15', 4), " +
                            "(DATE 'infinity', 8), (DATE '-infinity', 16), (NULL, 32)")
                }
            }

            assertFileCount(monthOnlyTable, 3)
            val june15 = Domain.singleValue(DATE, LocalDate.of(2020, 6, 15).toEpochDay())
            // Catalog stats alone cannot prune ANY of the 3 files (month=1 spans 2020-01..2021-01,
            // month=NULL spans -infinity..+infinity).
            assertThat(statsOnlySplitPaths(monthOnlyName, june15))
                    .`as`("catalog stats alone keep all 3 overlapping files")
                    .hasSize(3)
            // Plain month(c) prunes month=1 while conservatively keeping month=NULL (2 splits).
            assertScan("SELECT count(*) FROM $monthOnlyTable WHERE c = DATE '2020-06-15'", rows = 1, splits = 2)
            assertThat(computeScalar("SELECT sum(v) FROM $monthOnlyTable WHERE c = DATE '2020-06-15'")).isEqualTo(4L)
            assertThat(computeScalar("SELECT sum(v) FROM $monthOnlyTable WHERE c IS NOT NULL")).isEqualTo(31L)

            // Reversed (bucket(8, c), month(c)) is NOT admitted to partition pruning: split count
            // matches stats-only planning and exact rows are still returned.
            val statsOnlyBucketMonth = statsOnlySplitPaths(bucketMonthName, june15)
            val fullBucketMonth = filteredSplitPaths(bucketMonthName, june15)
            assertThat(fullBucketMonth)
                    .`as`("bucket-first (bucket, month) does not prune beyond catalog stats")
                    .containsExactlyInAnyOrderElementsOf(statsOnlyBucketMonth)
            assertScan("SELECT count(*) FROM $bucketMonthTable WHERE c = DATE '2020-06-15'",
                    rows = 1, splits = statsOnlyBucketMonth.size.toLong())
            assertThat(computeScalar("SELECT sum(v) FROM $bucketMonthTable WHERE c IS NOT NULL")).isEqualTo(31L)
        }
        finally {
            tryDropTable(monthOnlyTable)
            tryDropTable(bucketMonthTable)
        }
    }

    private fun partitionValuesByKeyIndex(tableName: String): List<Map<Int, String?>> {
        val isolated = getIsolatedCatalog()
        val config = DucklakeConfig()
                .setCatalogDatabaseUrl(isolated.jdbcUrl)
                .setCatalogDatabaseUser(isolated.user)
                .setCatalogDatabasePassword(isolated.password)
                .setDataPath(isolated.dataDir.toAbsolutePath().toString())
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog: DucklakeCatalog ->
            val snapshotId = catalog.currentSnapshotId
            val table = catalog.getTable("test_schema", tableName, snapshotId)!!
            return catalog.getFilePartitionValues(table.tableId, snapshotId).values.map { entries ->
                entries.associate { it.partitionKeyIndex to it.partitionValue }
            }
        }
    }

    /** Data-file paths emitted with stats pruning only (no enforced partition predicate). */
    private fun statsOnlySplitPaths(tableName: String, domain: Domain): List<String> =
        collectSplitPaths(tableName, domain, applyFilter = false)

    /** Data-file paths emitted after real applyFilter (stats + partition pruning). */
    private fun filteredSplitPaths(tableName: String, domain: Domain): List<String> =
        collectSplitPaths(tableName, domain, applyFilter = true)

    private fun collectSplitPaths(tableName: String, domain: Domain, applyFilter: Boolean): List<String> {
        val isolated = getIsolatedCatalog()
        val config = DucklakeConfig()
                .setCatalogDatabaseUrl(isolated.jdbcUrl)
                .setCatalogDatabaseUser(isolated.user)
                .setCatalogDatabasePassword(isolated.password)
                .setDataPath(isolated.dataDir.toAbsolutePath().toString())
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog: DucklakeCatalog ->
            val snapshotId = catalog.currentSnapshotId
            val table = catalog.getTable("test_schema", tableName, snapshotId)!!
            val column = catalog.getTableColumns(table.tableId, snapshotId).single { it.columnName == "c" }
            val handle = DucklakeColumnHandle(column.columnId, "c", domain.type, true)
            val tableHandle = if (applyFilter) {
                val original = DucklakeTableHandle("test_schema", tableName, table.tableId, snapshotId)
                DucklakeFilterPushdown(catalog)
                        .applyFilter(original, Constraint(TupleDomain.withColumnDomains(mapOf<ColumnHandle, Domain>(handle to domain))))
                        .orElseThrow()
                        .handle as DucklakeTableHandle
            }
            else {
                DucklakeTableHandle(
                        "test_schema", tableName, table.tableId, snapshotId,
                        TupleDomain.withColumnDomains(mapOf(handle to domain)), TupleDomain.all())
            }
            // Floating-point exclusions now require evidence from the actual file footer.
            val splitManager = DucklakeSplitManager(
                    catalog, config, DucklakePathResolver(catalog, config), NoopSplitAffinityProvider(),
                    DefaultDucklakeFileSystemFactory(LocalFileSystemFactory(java.nio.file.Path.of("/"))),
                    ParquetReaderConfig(), FileFormatDataSourceStats())
            splitManager.getSplits(null, SESSION, tableHandle, mutableSetOf(), Constraint.alwaysTrue()).use { source ->
                val paths = mutableListOf<String>()
                while (!source.isFinished) {
                    source.getNextBatch(1000, DynamicFilterSnapshot.EMPTY).get().forEach { paths += (it as DucklakeSplit).dataFilePath }
                }
                return paths
            }
        }
    }

    private fun assertFileCount(table: String, expected: Long) {
        val (schema, name) = table.split('.')
        assertThat(computeScalar("SELECT count(*) FROM $schema.\"$name\$files\""))
                .`as`("data files of %s", table)
                .isEqualTo(expected)
    }

    private fun assertScan(sql: String, rows: Long, splits: Long) {
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("rows of %s", sql).containsExactly(rows)
        val scans = runner.coordinator.queryManager.getFullQueryInfo(result.queryId())
                .queryStats
                .operatorSummaries
                .filter { it.operatorType == "ScanFilterAndProjectOperator" || it.operatorType == "TableScanOperator" }
        val drivers = scans.sumOf { it.totalDrivers }
        val bytesRead = scans.sumOf { it.physicalInputDataSize.toBytes() }
        val scanned = if (drivers == 1L && bytesRead == 0L) 0L else drivers
        assertThat(scanned).`as`("splits scanned by %s", sql).isEqualTo(splits)
    }
}
