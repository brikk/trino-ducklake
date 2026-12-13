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
import dev.brikk.ducklake.catalog.DucklakePartitionField
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import dev.brikk.ducklake.catalog.DucklakeResolvedNameMap
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.Comparator
import java.util.function.Supplier

/**
 * Verifies cumulative row and UTF-8 text-byte budgets across selected partition-metadata batches
 * (never reset per batch, failing before unbounded retention).
 */
class TestDucklakeFileReadMetadataBudgets {

    @Test
    fun cumulativePartitionRowAndByteBudgetsStopEarlyWithoutPerBatchReset() {
        val identitySpec = DucklakePartitionSpec(
                1L, 10L, listOf(DucklakePartitionField(0, 2L, DucklakePartitionTransform.IDENTITY)))
        val files = (1L..40L).map { id ->
            DucklakeDataFile(
                    id, 10L, 1L, null, id, "memory:///b_$id.parquet", false, "parquet",
                    1L, 100L, 0L, id, 1L, null, null, null, null, null, null, null)
        }
        val payload200 = "x".repeat(200) // 600 UTF-8 upper-bound bytes/row, 2,400 per 4-file batch
        var batchesFetched = 0
        val countingCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "getPartitionSpecsByIds" -> listOf(identitySpec)
                "getFilePartitionValuesByFileIds" -> {
                    batchesFetched += 1
                    @Suppress("UNCHECKED_CAST")
                    val ids = args[1] as Collection<Long>
                    ids.associateWith { fid -> listOf(DucklakeFilePartitionValue(fid, 0, payload200)) }
                }
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        // Cumulative text-byte budget (6,000 bytes = 2.5 batches of 2,400 bytes) fails on batch 3
        // and never fetches batches 4..10.
        assertThatThrownBy {
            DucklakeFileReadMetadata.load(
                    countingCatalog,
                    10L,
                    files,
                    FileReadMetadataBudget(idBatchSize = 4, maxPartitionValueTextBytes = 6_000L))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("exceeded text budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())
        assertThat(batchesFetched).isEqualTo(3)

        // Cumulative row budget (10 rows = 2.5 batches of 4 rows) fails on batch 3 and stops early.
        batchesFetched = 0
        assertThatThrownBy {
            DucklakeFileReadMetadata.load(
                    countingCatalog,
                    10L,
                    files,
                    FileReadMetadataBudget(idBatchSize = 4, maxPartitionValues = 10))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("exceeded value budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())
        assertThat(batchesFetched).isEqualTo(3)
    }

    @Test
    fun realJdbc10SelectedPartitionBatchesEnforceCumulativeTextAndRowBudgets() {
        val root = Files.createTempDirectory(Path.of(System.getProperty("java.io.tmpdir", "/tmp/opencode")), "trino-part-budget-")
        val db = root.resolve("metadata.db")
        val data = Files.createDirectories(root.resolve("data"))
        try {
            val tableId = seedLongPartitionCatalog(db, data, fileCount = 600, valueLength = 12_000)
            val config = DucklakeConfig()
                    .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                    .setDataPath(data.toString())
                    .setMaxCatalogConnections(1)
            val limits = DucklakeReadWorkLimits(config)
            JdbcDucklakeCatalog(config.toCatalogConfig()).use { jdbc ->
                jdbc.readSession(Supplier {
                    val snap = jdbc.currentSnapshotId
                    val allFiles = jdbc.getDataFiles(tableId, snap)
                    assertThat(allFiles).hasSize(600)

                    // Single 256-file batch (~9.2 MB UTF-8 upper bound) fits inside the 16 MiB cumulative budget.
                    val singleBatchMeta = DucklakeFileReadMetadata.load(
                            jdbc, tableId, allFiles.take(256), FileReadMetadataBudget.forTableScan(limits))
                    assertThat(singleBatchMeta.partitionValuesByColumnId(allFiles.first(), allFiles.first().path).values)
                            .hasSize(1)

                    // All 600 files (~21.6 MB across 3 batches, each individual batch ~9.2 MB < 16 MiB)
                    // exceed the cumulative 16 MiB text budget for both ordinary and CDC scans.
                    for (budget in listOf(
                            FileReadMetadataBudget.forTableScan(limits),
                            FileReadMetadataBudget.forChangeFeed(limits))) {
                        assertThatThrownBy { DucklakeFileReadMetadata.load(jdbc, tableId, allFiles, budget) }
                                .isInstanceOf(TrinoException::class.java)
                                .hasMessageContaining("exceeded text budget")
                                .extracting { (it as TrinoException).errorCode }
                                .isEqualTo(NOT_SUPPORTED.toErrorCode())
                    }

                    // Cumulative row budget across multiple SQL pages on real JdbcDucklakeCatalog.
                    assertThatThrownBy {
                        DucklakeFileReadMetadata.load(
                                jdbc,
                                tableId,
                                allFiles,
                                FileReadMetadataBudget(
                                        idBatchSize = 128,
                                        pageSize = 64,
                                        maxPartitionValues = 150,
                                        maxPartitionValueTextBytes = 64L * 1024L * 1024L))
                    }
                            .isInstanceOf(TrinoException::class.java)
                            .hasMessageContaining("exceeded value budget")
                            .extracting { (it as TrinoException).errorCode }
                            .isEqualTo(NOT_SUPPORTED.toErrorCode())
                })
            }
        }
        finally {
            Files.walk(root).sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
        }
    }

    private fun seedLongPartitionCatalog(db: Path, data: Path, fileCount: Int, valueLength: Int): Long {
        DriverManager.getConnection("jdbc:duckdb:").use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("INSTALL ducklake; LOAD ducklake")
                stmt.execute("ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.0', AUTOMATIC_MIGRATION FALSE)")
                stmt.execute("CALL lake.set_option('data_inlining_row_limit', 0)")
                stmt.execute("CREATE TABLE lake.long_part (id INTEGER, p VARCHAR)")
                stmt.execute("ALTER TABLE lake.long_part SET PARTITIONED BY (p)")
                stmt.execute("INSERT INTO lake.long_part VALUES (1, repeat('a', $valueLength))")
                stmt.execute("DETACH lake")
            }
        }
        var tableId = 0L
        DriverManager.getConnection("jdbc:duckdb:$db").use { conn ->
            conn.createStatement().use { stmt ->
                tableId = queryLong(stmt, "SELECT table_id FROM ducklake_table WHERE table_name = 'long_part'")
                val beginSnap = queryLong(stmt, "SELECT min(begin_snapshot) FROM ducklake_data_file WHERE table_id = $tableId")
                val partId = queryLong(stmt, "SELECT min(partition_id) FROM ducklake_data_file WHERE table_id = $tableId")
                val baseId = queryLong(stmt, "SELECT max(data_file_id) FROM ducklake_data_file")
                stmt.execute(
                        "INSERT INTO ducklake_data_file(" +
                                "data_file_id, table_id, begin_snapshot, end_snapshot, file_order, path, " +
                                "path_is_relative, file_format, record_count, file_size_bytes, footer_size, " +
                                "row_id_start, partition_id" +
                                ") SELECT $baseId + (ord - 1), $tableId, $beginSnap, NULL, ord, " +
                                "printf('lp_%04d.parquet', ord), true, 'parquet', 1, 100, 0, ord, $partId " +
                                "FROM range(2, ${fileCount + 1}) t(ord)")
                stmt.execute(
                        "INSERT INTO ducklake_file_partition_value(data_file_id, table_id, partition_key_index, partition_value) " +
                                "SELECT $baseId + (ord - 1), $tableId, 0, repeat('a', $valueLength) " +
                                "FROM range(2, ${fileCount + 1}) t(ord)")
            }
        }
        return tableId
    }

    private fun queryLong(stmt: java.sql.Statement, sql: String): Long =
            stmt.executeQuery(sql).use { rs ->
                check(rs.next()) { "No rows for $sql" }
                rs.getLong(1)
            }

    @Test
    fun cumulativeNameMapRowAndByteBudgetsStopEarlyWithoutPerBatchReset() {
        val files = (1L..40L).map { id ->
            mappedDataFile(fileId = id, tableId = 10L, mappingId = id, path = "memory:///nm_$id.parquet")
        }
        val source200 = "s".repeat(200) // 600 UTF-8 upper-bound bytes + 33 header bytes per mapping
        var batchesFetched = 0
        val countingCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "getNameMapsByIds" -> {
                    batchesFetched += 1
                    @Suppress("UNCHECKED_CAST")
                    val ids = args[0] as Collection<Long>
                    ids.associateWith { mid ->
                        DucklakeResolvedNameMap(mid, 10L, "map_by_name", mapOf(1L to source200), emptyMap())
                    }
                }
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        // Cumulative text-byte budget (6,000 bytes; ~2,532 bytes per 4-ID batch) fails on batch 3
        // and never fetches batches 4..10.
        assertThatThrownBy {
            DucklakeFileReadMetadata.load(
                    countingCatalog,
                    10L,
                    files,
                    FileReadMetadataBudget(idBatchSize = 4, maxNameMapTextBytes = 6_000L))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("exceeded text budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())
        assertThat(batchesFetched).isEqualTo(3)

        // Cumulative row budget (20 rows = 2 rows/mapping -> 10 mappings = 2.5 batches of 4) fails on batch 3.
        batchesFetched = 0
        assertThatThrownBy {
            DucklakeFileReadMetadata.load(
                    countingCatalog,
                    10L,
                    files,
                    FileReadMetadataBudget(idBatchSize = 4, maxNameMapRows = 20))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("exceeded row budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())
        assertThat(batchesFetched).isEqualTo(3)
    }

    @Test
    fun realJdbc10BoundedExactIdNameMapPagesRejectSingleMapWithManyRowsAndLongMultiBatchText() {
        val root = Files.createTempDirectory(Path.of(System.getProperty("java.io.tmpdir", "/tmp/opencode")), "trino-namemap-budget-")
        val db = root.resolve("metadata.db")
        val data = Files.createDirectories(root.resolve("data"))
        try {
            val tableId = seedNameMapBudgetCatalog(db, data, bloatedRowCount = 16_400, longMapCount = 600, sourceLength = 12_000)
            val config = DucklakeConfig()
                    .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                    .setDataPath(data.toString())
                    .setMaxCatalogConnections(1)
            val limits = DucklakeReadWorkLimits(config)
            JdbcDucklakeCatalog(config.toCatalogConfig()).use { jdbc ->
                jdbc.readSession(Supplier {
                    val smallFile = mappedDataFile(fileId = 1L, tableId = tableId, mappingId = 2L, path = "memory:///p=east/small.parquet")
                    val smallMeta = DucklakeFileReadMetadata.load(
                            jdbc, tableId, listOf(smallFile), FileReadMetadataBudget.forChangeFeed(limits))
                    assertThat(smallMeta.nameMapping(smallFile).present).isTrue()
                    assertThat(smallMeta.nameMapping(smallFile).fieldIdToParquetSourceName)
                            .containsExactlyEntriesOf(mapOf(1L to "src_id"))
                    assertThat(smallMeta.partitionValuesByColumnId(smallFile, smallFile.path))
                            .containsExactlyEntriesOf(mapOf(2L to "east"))

                    // One name map with 16,400 rows (> 16,384 default cumulative row budget) fails loud
                    // via bounded exact-ID paging on both ordinary and CDC scans.
                    val bloatedFile = mappedDataFile(fileId = 2L, tableId = tableId, mappingId = 1L, path = "memory:///bloated.parquet")
                    for (budget in listOf(
                            FileReadMetadataBudget.forTableScan(limits),
                            FileReadMetadataBudget.forChangeFeed(limits))) {
                        assertThatThrownBy { DucklakeFileReadMetadata.load(jdbc, tableId, listOf(bloatedFile), budget) }
                                .isInstanceOf(TrinoException::class.java)
                                .hasMessageContaining("exceeded row budget")
                                .extracting { (it as TrinoException).errorCode }
                                .isEqualTo(NOT_SUPPORTED.toErrorCode())
                    }

                    // 600 distinct mappings across 3 batches (256 / 256 / 88) with 12,000-char source names:
                    // one 256-ID batch (~9.2 MB) succeeds, while all 600 (~21.6 MB) fail cumulative 16 MiB budget.
                    val longFiles = (100L until 700L).map { mid ->
                        mappedDataFile(fileId = mid, tableId = tableId, mappingId = mid, path = "memory:///lm_$mid.parquet")
                    }
                    val singleBatchMeta = DucklakeFileReadMetadata.load(
                            jdbc, tableId, longFiles.take(256), FileReadMetadataBudget.forTableScan(limits))
                    assertThat(singleBatchMeta.nameMapping(longFiles.first()).present).isTrue()

                    for (budget in listOf(
                            FileReadMetadataBudget.forTableScan(limits),
                            FileReadMetadataBudget.forChangeFeed(limits))) {
                        assertThatThrownBy { DucklakeFileReadMetadata.load(jdbc, tableId, longFiles, budget) }
                                .isInstanceOf(TrinoException::class.java)
                                .hasMessageContaining("exceeded text budget")
                                .extracting { (it as TrinoException).errorCode }
                                .isEqualTo(NOT_SUPPORTED.toErrorCode())
                    }
                })
            }
        }
        finally {
            Files.walk(root).sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
        }
    }

    private fun mappedDataFile(fileId: Long, tableId: Long, mappingId: Long, path: String): DucklakeDataFile =
            DucklakeDataFile(
                    fileId, tableId, 1L, null, fileId, path, false, "parquet",
                    1L, 100L, 0L, fileId, null, null, null, null, null, mappingId, null, null)

    private fun seedNameMapBudgetCatalog(
            db: Path,
            data: Path,
            bloatedRowCount: Int,
            longMapCount: Int,
            sourceLength: Int): Long {
        DriverManager.getConnection("jdbc:duckdb:").use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("INSTALL ducklake; LOAD ducklake")
                stmt.execute("ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.0', AUTOMATIC_MIGRATION FALSE)")
                stmt.execute("CREATE TABLE lake.nm_tbl (id INTEGER, p VARCHAR)")
                stmt.execute("DETACH lake")
            }
        }
        var tableId = 0L
        DriverManager.getConnection("jdbc:duckdb:$db").use { conn ->
            conn.createStatement().use { stmt ->
                tableId = queryLong(stmt, "SELECT table_id FROM ducklake_table WHERE table_name = 'nm_tbl'")
                // Mapping 1: single name map with bloatedRowCount rows (> 16,384).
                stmt.execute("INSERT INTO ducklake_column_mapping(mapping_id, table_id, type) VALUES (1, $tableId, 'map_by_name')")
                stmt.execute(
                        "INSERT INTO ducklake_name_mapping(mapping_id, column_id, source_name, target_field_id, parent_column, is_partition) " +
                                "SELECT 1, ord, printf('col_%05d', ord), ord, NULL, false " +
                                "FROM range(1, ${bloatedRowCount + 1}) t(ord)")
                // Mapping 2: valid small mapping with 1 body column + 1 Hive partition column.
                stmt.execute("INSERT INTO ducklake_column_mapping(mapping_id, table_id, type) VALUES (2, $tableId, 'map_by_name')")
                stmt.execute(
                        "INSERT INTO ducklake_name_mapping(mapping_id, column_id, source_name, target_field_id, parent_column, is_partition) " +
                                "VALUES (2, 1, 'src_id', 1, NULL, false), (2, 2, 'p', 2, NULL, true)")
                // Mappings 100..(100+longMapCount-1): 1 long source_name per mapping across multiple batches.
                stmt.execute(
                        "INSERT INTO ducklake_column_mapping(mapping_id, table_id, type) " +
                                "SELECT mid, $tableId, 'map_by_name' FROM range(100, ${100 + longMapCount}) t(mid)")
                stmt.execute(
                        "INSERT INTO ducklake_name_mapping(mapping_id, column_id, source_name, target_field_id, parent_column, is_partition) " +
                                "SELECT mid, 1, repeat('n', $sourceLength), 1, NULL, false " +
                                "FROM range(100, ${100 + longMapCount}) t(mid)")
            }
        }
        return tableId
    }
}
