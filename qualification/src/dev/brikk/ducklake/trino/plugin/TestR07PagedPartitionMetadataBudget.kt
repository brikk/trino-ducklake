/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dev.brikk.ducklake.trino.plugin

import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.Constraint
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.entry
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.Comparator
import java.util.function.Supplier

/**
 * Exercises the real final-1.1 [PagedDucklakeCatalog] adapter and [DucklakeSplitManager] against a
 * DuckLake 1.1 catalog with thousands of partitioned data files so planning node/file/CDC budgets
 * are verified end to end rather than bypassed via mocks.
 */
@Timeout(120)
class TestR07PagedPartitionMetadataBudget {
    @Test
    fun realPagedAdapterHandles8193And10000PartitionedFilesWhileEnforcingLowerLimitCdcCapAndNodeBudget() {
        val root = Files.createTempDirectory(Path.of(System.getProperty("java.io.tmpdir", "/tmp/opencode")), "trino-r07-part-")
        val db = root.resolve("metadata.db")
        val data = Files.createDirectories(root.resolve("data"))
        try {
            seedDuckLake11Catalog(db, data)
            val url = "jdbc:duckdb:$db"
            val (wideTableId, widePartColId, wideSnap) = tableMetadata(url, data, "wide_part", "p")
            val wideHandle = DucklakeTableHandle("main", "wide_part", wideTableId, wideSnap)

            // 1. 8,193 partitioned files through real PagedDucklakeCatalog + DucklakeSplitManager under default
            //    final-1.1 config (read.max-files = 10,000, read.page-size = 128).
            val defaultConfig = final11Config(url, data)
            openPagedCatalog(defaultConfig).use { catalog ->
                assertThat(catalog).isInstanceOf(PagedDucklakeCatalog::class.java)
                val splitManager = DucklakeSplitManager(
                        catalog, defaultConfig, DucklakePathResolver(catalog, defaultConfig), NoopSplitAffinityProvider())
                val splits = allConnectorSplits(splitManager, wideHandle, Constraint.alwaysTrue())
                assertThat(splits).hasSize(8193)
                val firstSplit = splits.map { it as DucklakeSplit }.minBy { it.dataFilePath }
                val lastSplit = splits.map { it as DucklakeSplit }.maxBy { it.dataFilePath }
                assertThat(firstSplit.partitionValuesByColumnId).containsExactly(entry(widePartColId, "p_00001"))
                assertThat(lastSplit.partitionValuesByColumnId).containsExactly(entry(widePartColId, "p_08193"))

                // 2. CDC keeps the strict 8,192-file shared budget even through the real paged adapter.
                val limits = DucklakeReadWorkLimits(defaultConfig)
                assertThatThrownBy {
                    catalog.readSession(Supplier {
                        val files = catalog.getDataFiles(wideTableId, wideSnap)
                        DucklakeFileReadMetadata.load(
                                catalog, wideTableId, files, FileReadMetadataBudget.forChangeFeed(limits))
                    })
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("exceeded file budget (8192)")
                        .extracting { (it as TrinoException).errorCode }
                        .isEqualTo(NOT_SUPPORTED.toErrorCode())
            }

            // 3. Configured lower read.max-files (8,000) still refuses the real paged ordinary scan.
            val lowerConfig = final11Config(url, data).setReadMaxFiles(8000)
            openPagedCatalog(lowerConfig).use { catalog ->
                assertThat(catalog).isInstanceOf(PagedDucklakeCatalog::class.java)
                val splitManager = DucklakeSplitManager(
                        catalog, lowerConfig, DucklakePathResolver(catalog, lowerConfig), NoopSplitAffinityProvider())
                assertThatThrownBy { allConnectorSplits(splitManager, wideHandle, Constraint.alwaysTrue()) }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("DuckLake read budget exceeded")
                        .extracting { (it as TrinoException).errorCode }
                        .isEqualTo(NOT_SUPPORTED.toErrorCode())
            }

            // 4. Grow wide_part to the full default read.max-files ceiling (10,000 files + 10,000 partition values):
            //    default planning budget remains consistent with read.max-files = 10,000.
            appendSyntheticFiles(db, wideTableId, startOrdinal = 8194, endOrdinal = 10_000, keyCount = 1)
            openPagedCatalog(defaultConfig).use { catalog ->
                val splitManager = DucklakeSplitManager(
                        catalog, defaultConfig, DucklakePathResolver(catalog, defaultConfig), NoopSplitAffinityProvider())
                val splits = allConnectorSplits(splitManager, wideHandle, Constraint.alwaysTrue())
                assertThat(splits).hasSize(10_000)
                val lastSplit = splits.map { it as DucklakeSplit }.maxBy { it.dataFilePath }
                assertThat(lastSplit.partitionValuesByColumnId).containsExactly(entry(widePartColId, "p_10000"))
            }

            // 5. Partition values remain charged to the shared PlanningBudget node limit (not bypassed):
            //    8,193 files x 4 partition values = 32,772 partition rows + 8,193 files = 40,965 nodes > 32,768.
            val (multiTableId, _, multiSnap) = tableMetadata(url, data, "multi_part", "p0")
            val multiHandle = DucklakeTableHandle("main", "multi_part", multiTableId, multiSnap)
            openPagedCatalog(defaultConfig).use { catalog ->
                val splitManager = DucklakeSplitManager(
                        catalog, defaultConfig, DucklakePathResolver(catalog, defaultConfig), NoopSplitAffinityProvider())
                assertThatThrownBy { allConnectorSplits(splitManager, multiHandle, Constraint.alwaysTrue()) }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("total planning node budget")
                        .extracting { (it as TrinoException).errorCode }
                        .isEqualTo(NOT_SUPPORTED.toErrorCode())
            }
        }
        finally {
            Files.walk(root).sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
        }
    }

    private fun final11Config(url: String, data: Path): DucklakeConfig =
            DucklakeConfig()
                    .setCatalogDatabaseUrl(url)
                    .setDataPath(data.toString())
                    .setMaxCatalogConnections(1)
                    .setCatalogFormatVersion("1.1")

    private fun openPagedCatalog(config: DucklakeConfig) =
            candidateReadAdapter(config) { JdbcDucklakeCatalog(config.toCatalogConfig()) }

    private fun tableMetadata(url: String, data: Path, tableName: String, partColName: String): Triple<Long, Long, Long> {
        val config = final11Config(url, data)
        openPagedCatalog(config).use { catalog ->
            return catalog.readSession(Supplier {
                val snap = catalog.currentSnapshotId
                val table = checkNotNull(catalog.getTable("main", tableName, snap))
                val col = catalog.getTableColumns(table.tableId, snap).single { it.columnName == partColName }
                Triple(table.tableId, col.columnId, snap)
            })
        }
    }

    private fun seedDuckLake11Catalog(db: Path, data: Path) {
        DriverManager.getConnection("jdbc:duckdb:").use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("INSTALL ducklake; LOAD ducklake")
                stmt.execute("ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.1', AUTOMATIC_MIGRATION FALSE)")
                stmt.execute("CALL lake.set_option('data_inlining_row_limit', 0)")
                stmt.execute("CREATE TABLE lake.wide_part (id INTEGER, p VARCHAR)")
                stmt.execute("ALTER TABLE lake.wide_part SET PARTITIONED BY (p)")
                stmt.execute("INSERT INTO lake.wide_part VALUES (1, 'p_00001')")
                stmt.execute("CREATE TABLE lake.multi_part (id INTEGER, p0 VARCHAR, p1 VARCHAR, p2 VARCHAR, p3 VARCHAR)")
                stmt.execute("ALTER TABLE lake.multi_part SET PARTITIONED BY (p0, p1, p2, p3)")
                stmt.execute("INSERT INTO lake.multi_part VALUES (1, 'p_00001', 'p_00001', 'p_00001', 'p_00001')")
                stmt.execute("DETACH lake")
            }
        }
        DriverManager.getConnection("jdbc:duckdb:$db").use { conn ->
            conn.createStatement().use { stmt ->
                val wideTableId = queryLong(stmt, "SELECT table_id FROM ducklake_table WHERE table_name = 'wide_part'")
                val multiTableId = queryLong(stmt, "SELECT table_id FROM ducklake_table WHERE table_name = 'multi_part'")
                // Normalize the seed file path so lexicographic ordering matches ordinal ordering.
                stmt.execute(
                        "UPDATE ducklake_data_file SET path = 'f_00001.parquet', path_is_relative = true " +
                                "WHERE table_id = $wideTableId")
                stmt.execute(
                        "UPDATE ducklake_data_file SET path = 'm_00001.parquet', path_is_relative = true " +
                                "WHERE table_id = $multiTableId")
            }
        }
        val wideTableId = DriverManager.getConnection("jdbc:duckdb:$db").use { conn ->
            conn.createStatement().use { queryLong(it, "SELECT table_id FROM ducklake_table WHERE table_name = 'wide_part'") }
        }
        val multiTableId = DriverManager.getConnection("jdbc:duckdb:$db").use { conn ->
            conn.createStatement().use { queryLong(it, "SELECT table_id FROM ducklake_table WHERE table_name = 'multi_part'") }
        }
        appendSyntheticFiles(db, wideTableId, startOrdinal = 2, endOrdinal = 8193, keyCount = 1)
        appendSyntheticFiles(db, multiTableId, startOrdinal = 2, endOrdinal = 8193, keyCount = 4)
    }

    private fun appendSyntheticFiles(db: Path, tableId: Long, startOrdinal: Int, endOrdinal: Int, keyCount: Int) {
        DriverManager.getConnection("jdbc:duckdb:$db").use { conn ->
            conn.createStatement().use { stmt ->
                val baseId = queryLong(stmt, "SELECT coalesce(max(data_file_id), 0) FROM ducklake_data_file")
                val beginSnapshot = queryLong(stmt, "SELECT min(begin_snapshot) FROM ducklake_data_file WHERE table_id = $tableId")
                val partitionId = queryLong(stmt, "SELECT min(partition_id) FROM ducklake_data_file WHERE table_id = $tableId")
                val prefix = if (keyCount == 1) "f" else "m"
                stmt.execute(
                        "INSERT INTO ducklake_data_file(" +
                                "data_file_id, table_id, begin_snapshot, end_snapshot, file_order, path, " +
                                "path_is_relative, file_format, record_count, file_size_bytes, footer_size, " +
                                "row_id_start, partition_id" +
                                ") SELECT " +
                                "$baseId + (ord - $startOrdinal + 1), $tableId, $beginSnapshot, NULL, ord, " +
                                "printf('${prefix}_%05d.parquet', ord), true, 'parquet', 1, 100, 0, ord, " +
                                "$partitionId " +
                                "FROM range($startOrdinal, ${endOrdinal + 1}) t(ord)")
                stmt.execute(
                        "INSERT INTO ducklake_file_partition_value(data_file_id, table_id, partition_key_index, partition_value) " +
                                "SELECT $baseId + (ord - $startOrdinal + 1), $tableId, k, printf('p_%05d', ord) " +
                                "FROM range($startOrdinal, ${endOrdinal + 1}) t(ord), range(0, $keyCount) ks(k)")
            }
        }
    }

    @Test
    fun realPagedAdapterNameMapsByIdsResolvesValidAndRefusesBloatedSingleMap() {
        val root = Files.createTempDirectory(Path.of(System.getProperty("java.io.tmpdir", "/tmp/opencode")), "trino-r07-nm-")
        val db = root.resolve("metadata.db")
        val data = Files.createDirectories(root.resolve("data"))
        try {
            DriverManager.getConnection("jdbc:duckdb:").use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("INSTALL ducklake; LOAD ducklake")
                    stmt.execute("ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.1', AUTOMATIC_MIGRATION FALSE)")
                    stmt.execute("CREATE TABLE lake.nm_tbl (id INTEGER, p VARCHAR)")
                    stmt.execute("DETACH lake")
                }
            }
            var tableId = 0L
            DriverManager.getConnection("jdbc:duckdb:$db").use { conn ->
                conn.createStatement().use { stmt ->
                    tableId = queryLong(stmt, "SELECT table_id FROM ducklake_table WHERE table_name = 'nm_tbl'")
                    stmt.execute("INSERT INTO ducklake_column_mapping(mapping_id, table_id, type) VALUES (1, $tableId, 'map_by_name'), (2, $tableId, 'map_by_name')")
                    stmt.execute(
                            "INSERT INTO ducklake_name_mapping(mapping_id, column_id, source_name, target_field_id, parent_column, is_partition) " +
                                    "SELECT 1, ord, printf('col_%05d', ord), ord, NULL, false FROM range(1, 16401) t(ord)")
                    stmt.execute(
                            "INSERT INTO ducklake_name_mapping(mapping_id, column_id, source_name, target_field_id, parent_column, is_partition) " +
                                    "VALUES (2, 1, 'src_id', 1, NULL, false), (2, 2, 'p', 2, NULL, true)")
                }
            }
            val config = final11Config("jdbc:duckdb:$db", data)
            val limits = DucklakeReadWorkLimits(config)
            openPagedCatalog(config).use { catalog ->
                assertThat(catalog).isInstanceOf(PagedDucklakeCatalog::class.java)
                val validFile = DucklakeDataFile(
                        1L, tableId, 1L, null, 1L, "memory:///p=west/valid.parquet", false, "parquet",
                        1L, 100L, 0L, 1L, null, null, null, null, null, 2L, null, null)
                val validMeta = catalog.readSession(Supplier {
                    DucklakeFileReadMetadata.load(
                            catalog, tableId, listOf(validFile), FileReadMetadataBudget.forChangeFeed(limits))
                })
                assertThat(validMeta.nameMapping(validFile).fieldIdToParquetSourceName)
                        .containsExactlyEntriesOf(mapOf(1L to "src_id"))
                assertThat(validMeta.partitionValuesByColumnId(validFile, validFile.path))
                        .containsExactlyEntriesOf(mapOf(2L to "west"))

                val bloatedFile = DucklakeDataFile(
                        2L, tableId, 1L, null, 2L, "memory:///bloated.parquet", false, "parquet",
                        1L, 100L, 0L, 2L, null, null, null, null, null, 1L, null, null)
                assertThatThrownBy {
                    catalog.readSession(Supplier {
                        DucklakeFileReadMetadata.load(
                                catalog, tableId, listOf(bloatedFile), FileReadMetadataBudget.forChangeFeed(limits))
                    })
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("exceeded row budget")
                        .extracting { (it as TrinoException).errorCode }
                        .isEqualTo(NOT_SUPPORTED.toErrorCode())
            }
        }
        finally {
            Files.walk(root).sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
        }
    }

    private fun queryLong(stmt: java.sql.Statement, sql: String): Long =
            stmt.executeQuery(sql).use { rs ->
                check(rs.next()) { "No rows for $sql" }
                rs.getLong(1)
            }
}
