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
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode

/**
 * Cross-engine regressions for `rewrite_data_files` partition metadata across column evolution:
 * - historical files written before a partition column's current catalog version (e.g. FLOAT ->
 *   DOUBLE, INT -> BIGINT, or column rename) must not copy stale source partition values onto
 *   newly written files whose `begin_snapshot` is newer than the column version;
 * - current (post-promotion) files and normal unpromoted tables must still compact per partition
 *   with intact `partition_id` and `ducklake_file_partition_value` metadata;
 * - historical and post-promotion files that happen to share identical partition text (such as
 *   FLOAT `"0.1"` and DOUBLE `"0.1"`) must never be merged together or mis-pruned.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeRewritePartitionMetadata : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "rewrite-part-meta"

    @Test
    fun promotedFloatPartitionRewriteRetainsWidenedEqualityRows() {
        val tableName = "prom_float_bucket_id"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (c FLOAT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (bucket(8, c), c)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (0.1, 1)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (0.1, 2)")
                    statement.execute("ALTER TABLE ducklake_db.$table ALTER c TYPE DOUBLE")
                }
            }
            assertFileCount(table, 2)

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tableName')")
            assertFileCount(table, 1)

            // Rewritten file carries widened DOUBLE value 0.10000000149011612; equality must not
            // be pruned by stale FLOAT partition text "0.1", and residual equality on DOUBLE 0.1
            // must still return 0 rows.
            assertScan(
                    "SELECT sum(v) FROM $table WHERE c = CAST(REAL '0.1' AS DOUBLE)",
                    expectedScalar = 3L,
                    expectedSplits = 1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE c = DOUBLE '0.1'")).isEqualTo(0L)

            val metadata = filePartitionMetadata(tableName)
            assertThat(metadata).hasSize(1)
            assertThat(metadata.single().partitionId).isNull()
            assertThat(metadata.single().partitionValues).isEmpty()

            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE c = CAST(0.1::FLOAT AS DOUBLE)", 3L)
            assertDuckdbScalar("SELECT count(*) FROM ducklake_db.$table WHERE c = 0.1::DOUBLE", 0L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun promotedFloatRewritePreservesCurrentPartitionMetadataAlongsideHistoricalRows() {
        val tableName = "prom_float_mixed_era"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (c FLOAT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (bucket(8, c), c)")
                    // Historical (FLOAT-era) files
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (0.1, 1)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (0.1, 2)")
                    // Promote FLOAT -> DOUBLE
                    statement.execute("ALTER TABLE ducklake_db.$table ALTER c TYPE DOUBLE")
                    // Current (DOUBLE-era) files across two partitions
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (20.5, 4)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (20.5, 8)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (30.5, 16)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (30.5, 32)")
                }
            }
            assertFileCount(table, 6)

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tableName')")
            assertFileCount(table, 3)

            assertScan(
                    "SELECT sum(v) FROM $table WHERE c = CAST(REAL '0.1' AS DOUBLE)",
                    expectedScalar = 3L,
                    expectedSplits = 1L)
            assertScan(
                    "SELECT sum(v) FROM $table WHERE c = DOUBLE '20.5'",
                    expectedScalar = 12L,
                    expectedSplits = 1L)
            assertScan(
                    "SELECT sum(v) FROM $table WHERE c = DOUBLE '30.5'",
                    expectedScalar = 48L,
                    expectedSplits = 1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE c = DOUBLE '0.1'")).isEqualTo(0L)

            val metadata = filePartitionMetadata(tableName)
            assertThat(metadata).hasSize(3)
            val unpartitioned = metadata.filter { it.partitionId == null }
            val partitioned = metadata.filter { it.partitionId != null }
            assertThat(unpartitioned).hasSize(1)
            assertThat(unpartitioned.single().partitionValues).isEmpty()
            assertThat(partitioned).hasSize(2)
            assertThat(partitioned.map { it.partitionValues[1] }).containsExactlyInAnyOrder("20.5", "30.5")

            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE c = CAST(0.1::FLOAT AS DOUBLE)", 3L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE c = 20.5::DOUBLE", 12L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE c = 30.5::DOUBLE", 48L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun promotedFloatAndCurrentDoubleWithIdenticalPartitionTextStaySeparated() {
        val tableName = "prom_float_same_text"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (c FLOAT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (c)")
                    // Pre-promotion: partition value string "0.1", physical value 0.1f -> 0.10000000149011612
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (0.1, 1)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (0.1, 2)")
                    statement.execute("ALTER TABLE ducklake_db.$table ALTER c TYPE DOUBLE")
                    // Post-promotion: partition value string "0.1", physical value 0.1d
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (0.1, 4)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (0.1, 8)")
                }
            }
            assertFileCount(table, 4)

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tableName')")
            assertFileCount(table, 2)

            assertScan(
                    "SELECT sum(v) FROM $table WHERE c = CAST(REAL '0.1' AS DOUBLE)",
                    expectedScalar = 3L,
                    expectedSplits = 1L)
            assertScan(
                    "SELECT sum(v) FROM $table WHERE c = DOUBLE '0.1'",
                    expectedScalar = 12L,
                    expectedSplits = 1L)

            val metadata = filePartitionMetadata(tableName)
            assertThat(metadata).hasSize(2)
            assertThat(metadata.count { it.partitionId == null && it.partitionValues.isEmpty() }).isEqualTo(1)
            assertThat(metadata.count { it.partitionId != null && it.partitionValues == mapOf(0 to "0.1") }).isEqualTo(1)

            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE c = CAST(0.1::FLOAT AS DOUBLE)", 3L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE c = 0.1::DOUBLE", 12L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun unpromotedPartitionedTableRewriteRetainsPartitionMetadataAndPruning() {
        val tableName = "unpromoted_bucket_id_control"
        val table = "test_schema.$tableName"
        val monthTableName = "unpromoted_month_overlap_control"
        val monthTable = "test_schema.$monthTableName"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (c DOUBLE, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (bucket(8, c), c)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (20.5, 1)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (20.5, 2)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (30.5, 4)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (30.5, 8)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (40.5, 16)")

                    statement.execute("CREATE TABLE ducklake_db.$monthTable (c DATE, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$monthTableName')")
                    statement.execute("ALTER TABLE ducklake_db.$monthTable SET PARTITIONED BY (month(c))")
                    // Two month=1 files whose compacted stats span 2020-01..2021-01, straddling 2020-06-15
                    // so only partition pruning (not catalog stats) can prune the compacted month=1 file.
                    statement.execute("INSERT INTO ducklake_db.$monthTable VALUES (DATE '2020-01-15', 1)")
                    statement.execute("INSERT INTO ducklake_db.$monthTable VALUES (DATE '2021-01-15', 2)")
                    statement.execute("INSERT INTO ducklake_db.$monthTable VALUES (DATE '2020-06-15', 4)")
                }
            }
            assertFileCount(table, 5)
            assertFileCount(monthTable, 3)

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tableName')")
            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$monthTableName')")
            assertFileCount(table, 3)
            assertFileCount(monthTable, 2)

            assertScan("SELECT sum(v) FROM $table WHERE c = DOUBLE '20.5'", expectedScalar = 3L, expectedSplits = 1L)
            assertScan("SELECT sum(v) FROM $table WHERE c = DOUBLE '30.5'", expectedScalar = 12L, expectedSplits = 1L)
            assertScan("SELECT sum(v) FROM $table WHERE c = DOUBLE '40.5'", expectedScalar = 16L, expectedSplits = 1L)
            assertScan("SELECT sum(v) FROM $monthTable WHERE c = DATE '2020-06-15'", expectedScalar = 4L, expectedSplits = 1L)

            val metadata = filePartitionMetadata(tableName)
            assertThat(metadata).hasSize(3)
            assertThat(metadata).allSatisfy { file ->
                assertThat(file.partitionId).isNotNull()
                assertThat(file.partitionValues).containsKeys(0, 1)
            }
            assertThat(metadata.map { it.partitionValues[1] }).containsExactlyInAnyOrder("20.5", "30.5", "40.5")

            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE c = 20.5::DOUBLE", 3L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$table WHERE c = 30.5::DOUBLE", 12L)
        }
        finally {
            tryDropTable(table)
            tryDropTable(monthTable)
        }
    }

    @Test
    fun promotedIntToBigintAndRenamedPartitionColumnRewriteCorrectly() {
        val intTableName = "prom_int_bigint_rewrite"
        val intTable = "test_schema.$intTableName"
        val renameTableName = "rename_part_col_rewrite"
        val renameTable = "test_schema.$renameTableName"
        val nonPartPromName = "prom_non_part_col_rewrite"
        val nonPartPromTable = "test_schema.$nonPartPromName"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$intTable (c INT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$intTableName')")
                    statement.execute("ALTER TABLE ducklake_db.$intTable SET PARTITIONED BY (bucket(8, c), c)")
                    statement.execute("INSERT INTO ducklake_db.$intTable VALUES (10, 1)")
                    statement.execute("INSERT INTO ducklake_db.$intTable VALUES (10, 2)")
                    statement.execute("ALTER TABLE ducklake_db.$intTable ALTER c TYPE BIGINT")
                    statement.execute("INSERT INTO ducklake_db.$intTable VALUES (20, 4)")
                    statement.execute("INSERT INTO ducklake_db.$intTable VALUES (20, 8)")

                    statement.execute("CREATE TABLE ducklake_db.$renameTable (c INT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$renameTableName')")
                    statement.execute("ALTER TABLE ducklake_db.$renameTable SET PARTITIONED BY (bucket(8, c), c)")
                    statement.execute("INSERT INTO ducklake_db.$renameTable VALUES (10, 1)")
                    statement.execute("INSERT INTO ducklake_db.$renameTable VALUES (10, 2)")
                    statement.execute("ALTER TABLE ducklake_db.$renameTable RENAME COLUMN c TO c_renamed")
                    statement.execute("INSERT INTO ducklake_db.$renameTable VALUES (20, 4)")
                    statement.execute("INSERT INTO ducklake_db.$renameTable VALUES (20, 8)")

                    statement.execute("CREATE TABLE ducklake_db.$nonPartPromTable (c INT, v FLOAT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$nonPartPromName')")
                    statement.execute("ALTER TABLE ducklake_db.$nonPartPromTable SET PARTITIONED BY (bucket(8, c), c)")
                    statement.execute("INSERT INTO ducklake_db.$nonPartPromTable VALUES (10, 0.1)")
                    statement.execute("INSERT INTO ducklake_db.$nonPartPromTable VALUES (10, 0.2)")
                    statement.execute("ALTER TABLE ducklake_db.$nonPartPromTable ALTER v TYPE DOUBLE")
                }
            }
            assertFileCount(intTable, 4)
            assertFileCount(renameTable, 4)
            assertFileCount(nonPartPromTable, 2)

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$intTableName')")
            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$renameTableName')")
            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$nonPartPromName')")
            assertFileCount(intTable, 2)
            assertFileCount(renameTable, 2)
            assertFileCount(nonPartPromTable, 1)

            assertScan("SELECT sum(v) FROM $intTable WHERE c = BIGINT '10'", expectedScalar = 3L, expectedSplits = 1L)
            assertScan("SELECT sum(v) FROM $intTable WHERE c = BIGINT '20'", expectedScalar = 12L, expectedSplits = 1L)
            val intMeta = filePartitionMetadata(intTableName)
            assertThat(intMeta.count { it.partitionId == null && it.partitionValues.isEmpty() }).isEqualTo(1)
            assertThat(intMeta.count { it.partitionId != null && it.partitionValues[1] == "20" }).isEqualTo(1)

            assertScan("SELECT sum(v) FROM $renameTable WHERE c_renamed = 10", expectedScalar = 3L, expectedSplits = 1L)
            assertScan("SELECT sum(v) FROM $renameTable WHERE c_renamed = 20", expectedScalar = 12L, expectedSplits = 1L)
            val renameMeta = filePartitionMetadata(renameTableName)
            assertThat(renameMeta.count { it.partitionId == null && it.partitionValues.isEmpty() }).isEqualTo(1)
            assertThat(renameMeta.count { it.partitionId != null && it.partitionValues[1] == "20" }).isEqualTo(1)

            // Promoting a non-partition column leaves partition column metadata valid and preserved.
            assertScan("SELECT count(*) FROM $nonPartPromTable WHERE c = 10", expectedScalar = 2L, expectedSplits = 1L)
            val nonPartMeta = filePartitionMetadata(nonPartPromName)
            assertThat(nonPartMeta).hasSize(1)
            assertThat(nonPartMeta.single().partitionId).isNotNull()
            assertThat(nonPartMeta.single().partitionValues[1]).isEqualTo("10")

            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$intTable WHERE c = 10", 3L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$renameTable WHERE c_renamed = 10", 3L)
        }
        finally {
            tryDropTable(intTable)
            tryDropTable(renameTable)
            tryDropTable(nonPartPromTable)
        }
    }

    private data class FilePartitionMeta(val partitionId: Long?, val partitionValues: Map<Int, String?>)

    private fun filePartitionMetadata(tableName: String): List<FilePartitionMeta> {
        val isolated = getIsolatedCatalog()
        val config = DucklakeConfig()
                .setCatalogDatabaseUrl(isolated.jdbcUrl)
                .setCatalogDatabaseUser(isolated.user)
                .setCatalogDatabasePassword(isolated.password)
                .setDataPath(isolated.dataDir.toAbsolutePath().toString())
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog: DucklakeCatalog ->
            val snapshotId = catalog.currentSnapshotId
            val table = catalog.getTable("test_schema", tableName, snapshotId)!!
            val files: List<DucklakeDataFile> = catalog.getDataFiles(table.tableId, snapshotId)
            val valuesByFile: Map<Long, List<DucklakeFilePartitionValue>> =
                    catalog.getFilePartitionValues(table.tableId, snapshotId)
            return files.map { file ->
                val values = valuesByFile[file.dataFileId]
                        ?.associate { it.partitionKeyIndex to it.partitionValue }
                        ?: emptyMap()
                FilePartitionMeta(file.partitionId, values)
            }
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

    private fun assertScan(sql: String, expectedScalar: Long, expectedSplits: Long) {
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("result of %s", sql).containsExactly(expectedScalar)
        val scans = runner.coordinator.queryManager.getFullQueryInfo(result.queryId())
                .queryStats
                .operatorSummaries
                .filter { it.operatorType == "ScanFilterAndProjectOperator" || it.operatorType == "TableScanOperator" }
        val drivers = scans.sumOf { it.totalDrivers }
        val bytesRead = scans.sumOf { it.physicalInputDataSize.toBytes() }
        val scanned = if (drivers == 1L && bytesRead == 0L) 0L else drivers
        assertThat(scanned).`as`("splits scanned by %s", sql).isEqualTo(expectedSplits)
    }
}
