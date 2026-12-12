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
import io.trino.testing.QueryFailedException
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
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

    @Test
    fun partialRewriteRefusesSourcesPredatingColumnPromotionAndPreservesHistoricalRead() {
        val promotedName = "partial_prom_refused"
        val promotedTable = "test_schema.$promotedName"
        val controlName = "partial_unpromoted_control"
        val controlTable = "test_schema.$controlName"
        val postOnlyName = "partial_post_prom_only"
        val postOnlyTable = "test_schema.$postOnlyName"
        try {
            var preSnapshot = 0L
            var controlSnap1 = 0L
            var postOnlyPreSnap = 0L
            var postOnlySnap1 = 0L
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$promotedTable (c FLOAT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$promotedName')")
                    statement.execute("ALTER TABLE ducklake_db.$promotedTable SET PARTITIONED BY (bucket(8, c), c)")
                    statement.execute("INSERT INTO ducklake_db.$promotedTable VALUES (0.1, 1)")
                    preSnapshot = currentSnapshotId()
                    statement.execute("INSERT INTO ducklake_db.$promotedTable VALUES (0.1, 2)")
                    statement.execute("ALTER TABLE ducklake_db.$promotedTable ALTER c TYPE DOUBLE")

                    // Valid partial control: unpromoted partitioned table
                    statement.execute("CREATE TABLE ducklake_db.$controlTable (c DOUBLE, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$controlName')")
                    statement.execute("ALTER TABLE ducklake_db.$controlTable SET PARTITIONED BY (bucket(8, c), c)")
                    statement.execute("INSERT INTO ducklake_db.$controlTable VALUES (20.5, 1)")
                    controlSnap1 = currentSnapshotId()
                    statement.execute("INSERT INTO ducklake_db.$controlTable VALUES (20.5, 2)")

                    // Valid partial control: lone pre-promotion file untouched, two post-promotion files compacted
                    statement.execute("CREATE TABLE ducklake_db.$postOnlyTable (c FLOAT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$postOnlyName')")
                    statement.execute("ALTER TABLE ducklake_db.$postOnlyTable SET PARTITIONED BY (bucket(8, c), c)")
                    statement.execute("INSERT INTO ducklake_db.$postOnlyTable VALUES (0.1, 1)")
                    postOnlyPreSnap = currentSnapshotId()
                    statement.execute("ALTER TABLE ducklake_db.$postOnlyTable ALTER c TYPE DOUBLE")
                    statement.execute("INSERT INTO ducklake_db.$postOnlyTable VALUES (20.5, 4)")
                    postOnlySnap1 = currentSnapshotId()
                    statement.execute("INSERT INTO ducklake_db.$postOnlyTable VALUES (20.5, 8)")
                }
            }
            assertFileCount(promotedTable, 2)
            assertFileCount(controlTable, 2)
            assertFileCount(postOnlyTable, 3)

            // Backdating a DOUBLE physical file over pre-promotion FLOAT snapshots would break
            // historical REAL reads; partial rewrite must refuse BEFORE retiring sources.
            assertThatThrownBy {
                computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', " +
                        "table_name => '$promotedName', reclaim_sources_immediately => true)")
            }
                    .isInstanceOf(QueryFailedException::class.java)
                    .hasMessageContaining("reclaim_sources_immediately")

            assertFileCount(promotedTable, 2)
            val historicalRows = computeActual("SELECT c, v FROM $promotedTable FOR VERSION AS OF $preSnapshot")
                    .materializedRows
            assertThat(historicalRows).hasSize(1)
            assertThat(historicalRows.single().getField(0)).isEqualTo(0.1f)
            assertThat(historicalRows.single().getField(1)).isEqualTo(1)
            val currentRows = computeActual("SELECT c, v FROM $promotedTable ORDER BY v").materializedRows
                    .map { it.getField(0) as Double to it.getField(1) as Int }
            assertThat(currentRows).containsExactly(0.1f.toDouble() to 1, 0.1f.toDouble() to 2)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$promotedTable WHERE c = CAST(0.1::FLOAT AS DOUBLE)", 3L)

            // Valid partial control on unpromoted table succeeds with partition metadata intact.
            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', " +
                    "table_name => '$controlName', reclaim_sources_immediately => true)")
            assertFileCount(controlTable, 1)
            assertScan("SELECT sum(v) FROM $controlTable WHERE c = DOUBLE '20.5'", expectedScalar = 3L, expectedSplits = 1L)
            assertThat(computeScalar("SELECT sum(v) FROM $controlTable FOR VERSION AS OF $controlSnap1"))
                    .isEqualTo(1L)
            val controlMeta = filePartitionMetadata(controlName)
            assertThat(controlMeta).hasSize(1)
            assertThat(controlMeta.single().partitionId).isNotNull()
            assertThat(controlMeta.single().partitionValues[1]).isEqualTo("20.5")

            // Valid partial control when only post-promotion files form a compactable group.
            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', " +
                    "table_name => '$postOnlyName', reclaim_sources_immediately => true)")
            assertFileCount(postOnlyTable, 2)
            val postOnlyHistorical = computeActual("SELECT c, v FROM $postOnlyTable FOR VERSION AS OF $postOnlyPreSnap")
                    .materializedRows
            assertThat(postOnlyHistorical).hasSize(1)
            assertThat(postOnlyHistorical.single().getField(0)).isEqualTo(0.1f)
            assertThat(computeScalar("SELECT sum(v) FROM $postOnlyTable FOR VERSION AS OF $postOnlySnap1"))
                    .isEqualTo(5L)
            assertThat(computeScalar("SELECT sum(v) FROM $postOnlyTable")).isEqualTo(13L)
        }
        finally {
            tryDropTable(promotedTable)
            tryDropTable(controlTable)
            tryDropTable(postOnlyTable)
        }
    }

    @Test
    fun untrustedGroupsFromDifferentColumnErasAfterPromotionAndRenameNeverMerge() {
        val singlePerEraName = "prom_rename_single_per_era"
        val singlePerEraTable = "test_schema.$singlePerEraName"
        val twoPerEraName = "prom_rename_two_per_era"
        val twoPerEraTable = "test_schema.$twoPerEraName"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    // Subcase A: 1 FLOAT "0.1" file + promote + 1 DOUBLE "0.1" file + rename
                    statement.execute("CREATE TABLE ducklake_db.$singlePerEraTable (c FLOAT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$singlePerEraName')")
                    statement.execute("ALTER TABLE ducklake_db.$singlePerEraTable SET PARTITIONED BY (c)")
                    statement.execute("INSERT INTO ducklake_db.$singlePerEraTable VALUES (0.1, 1)")
                    statement.execute("ALTER TABLE ducklake_db.$singlePerEraTable ALTER c TYPE DOUBLE")
                    statement.execute("INSERT INTO ducklake_db.$singlePerEraTable VALUES (0.1, 2)")
                    statement.execute("ALTER TABLE ducklake_db.$singlePerEraTable RENAME COLUMN c TO c2")

                    // Subcase B: 2 FLOAT "0.1" files + promote + 2 DOUBLE "0.1" files + rename
                    statement.execute("CREATE TABLE ducklake_db.$twoPerEraTable (c FLOAT, v INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$twoPerEraName')")
                    statement.execute("ALTER TABLE ducklake_db.$twoPerEraTable SET PARTITIONED BY (c)")
                    statement.execute("INSERT INTO ducklake_db.$twoPerEraTable VALUES (0.1, 1)")
                    statement.execute("INSERT INTO ducklake_db.$twoPerEraTable VALUES (0.1, 2)")
                    statement.execute("ALTER TABLE ducklake_db.$twoPerEraTable ALTER c TYPE DOUBLE")
                    statement.execute("INSERT INTO ducklake_db.$twoPerEraTable VALUES (0.1, 4)")
                    statement.execute("INSERT INTO ducklake_db.$twoPerEraTable VALUES (0.1, 8)")
                    statement.execute("ALTER TABLE ducklake_db.$twoPerEraTable RENAME COLUMN c TO c2")
                }
            }
            assertFileCount(singlePerEraTable, 2)
            assertFileCount(twoPerEraTable, 4)

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$singlePerEraName')")
            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$twoPerEraName')")

            // Distinct column eras sharing text "0.1" must never be merged even when both are untrusted.
            assertFileCount(singlePerEraTable, 2)
            val singleEraRows = computeActual("SELECT c2, v FROM $singlePerEraTable ORDER BY v").materializedRows
                    .map { it.getField(0) as Double to it.getField(1) as Int }
            assertThat(singleEraRows).containsExactly(0.1f.toDouble() to 1, 0.1 to 2)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$singlePerEraTable WHERE c2 = CAST(0.1::FLOAT AS DOUBLE)", 1L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$singlePerEraTable WHERE c2 = 0.1::DOUBLE", 2L)

            // Within each era, 2 files still compact to 1, yielding 2 separate files (never 1).
            assertFileCount(twoPerEraTable, 2)
            assertScan("SELECT sum(v) FROM $twoPerEraTable WHERE c2 = CAST(REAL '0.1' AS DOUBLE)",
                    expectedScalar = 3L, expectedSplits = 1L)
            assertScan("SELECT sum(v) FROM $twoPerEraTable WHERE c2 = DOUBLE '0.1'",
                    expectedScalar = 12L, expectedSplits = 1L)
            val twoEraMeta = filePartitionMetadata(twoPerEraName)
            assertThat(twoEraMeta).allSatisfy { file ->
                assertThat(file.partitionId).isNull()
                assertThat(file.partitionValues).isEmpty()
            }

            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$twoPerEraTable WHERE c2 = CAST(0.1::FLOAT AS DOUBLE)", 3L)
            assertDuckdbScalar("SELECT sum(v) FROM ducklake_db.$twoPerEraTable WHERE c2 = 0.1::DOUBLE", 12L)
        }
        finally {
            tryDropTable(singlePerEraTable)
            tryDropTable(twoPerEraTable)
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
