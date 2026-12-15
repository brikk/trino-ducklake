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
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.DynamicFilterSnapshot
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.TupleDomain
import io.trino.testing.connector.TestingConnectorSession.SESSION
import org.assertj.core.api.Assertions.assertThat
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.sql.Types

/** Shared Parquet, catalog statistics, and scan assertions for the statistics cross-engine tests. */
internal abstract class AbstractDucklakeStatsCrossEngineTest : AbstractDucklakeCrossEngineTest() {
    protected fun seedColumnStatBounds(
            tableName: String,
            columnName: String,
            filePath: String,
            minValue: String,
            maxValue: String) =
        seedIsolatedColumnStatBounds(getIsolatedCatalog(), tableName, columnName, filePath, minValue, maxValue)

    protected fun outputDir(name: String): Path {
        val dir = getIsolatedCatalog().dataDir.parent.resolve("stats_correctness_$name")
        Files.createDirectories(dir)
        return dir
    }

    protected fun writeParquet(path: Path, query: String): Path {
        val absolute = path.toAbsolutePath()
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.execute("COPY ($query) TO '$absolute' (FORMAT PARQUET)")
            }
        }
        return absolute
    }

    protected fun writeMultiRowGroupParquet(path: Path, query: String, rowGroupSize: Int): Path {
        val absolute = path.toAbsolutePath()
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.execute("COPY ($query) TO '$absolute' (FORMAT PARQUET, ROW_GROUP_SIZE $rowGroupSize)")
            }
        }
        return absolute
    }

    protected fun addFiles(tableName: String, vararg paths: Path) {
        val arrayLiteral = paths.joinToString(", ") { "'${it.toAbsolutePath()}'" }
        computeActual(
                "CALL ducklake.system.add_files(" +
                        "schema_name => 'test_schema', " +
                        "table_name => '$tableName', " +
                        "files => ARRAY[$arrayLiteral])")
    }

    protected fun storedStats(tableName: String, columnName: String): Map<String, StoredColumnStats> =
        loadIsolatedStoredStats(getIsolatedCatalog(), tableName, columnName)

    protected fun splitPaths(
            tableName: String,
            columnName: String,
            domain: Domain,
            injectFileSystem: Boolean = true,
            maxDecimalFooterInspections: Int? = null,
            footerInspectionEnabled: Boolean = true): List<String> =
        collectIsolatedSplitPaths(
                getIsolatedCatalog(),
                tableName,
                columnName,
                domain,
                injectFileSystem,
                maxDecimalFooterInspections,
                footerInspectionEnabled)

    protected fun assertScan(sql: String, rows: Long, splits: Long) {
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("rows of %s", sql).containsExactly(rows)
        val scans = runner.coordinator.queryManager.getFullQueryInfo(result.queryId())
                .queryStats
                .operatorSummaries
                .filter { it.operatorType == "ScanFilterAndProjectOperator" || it.operatorType == "TableScanOperator" }
        val scanned = scans.sumOf { summary ->
            if (summary.totalDrivers == 1L && summary.physicalInputDataSize.toBytes() == 0L) 0L else summary.totalDrivers
        }
        assertThat(scanned).`as`("splits scanned by %s", sql).isEqualTo(splits)
    }

    protected fun assertDuckdbCount(sql: String, expected: Long) {
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.executeQuery(sql).use { rs ->
                    assertThat(rs.next()).isTrue()
                    assertThat(rs.getLong(1)).`as`(sql).isEqualTo(expected)
                }
            }
        }
    }

    protected fun seedIsolatedColumnStatBounds(
            isolated: DucklakeCatalogGenerator.IsolatedCatalog,
            tableName: String,
            columnName: String,
            filePath: String,
            minValue: String,
            maxValue: String,
            nullCount: Long? = null) {
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
            connection.prepareStatement(
                    "UPDATE ducklake_file_column_stats s " +
                            "SET min_value = ?, max_value = ?, null_count = COALESCE(?, s.null_count) " +
                            "FROM ducklake_data_file f, ducklake_column c, ducklake_table t " +
                            "WHERE s.data_file_id = f.data_file_id " +
                            "AND s.table_id = t.table_id AND s.column_id = c.column_id " +
                            "AND c.table_id = t.table_id " +
                            "AND t.table_name = ? AND c.column_name = ? AND f.path = ? " +
                            "AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL AND f.end_snapshot IS NULL")
                    .use { statement ->
                        statement.setString(1, minValue)
                        statement.setString(2, maxValue)
                        statement.setObject(3, nullCount, Types.BIGINT)
                        statement.setString(4, tableName)
                        statement.setString(5, columnName)
                        statement.setString(6, filePath)
                        assertThat(statement.executeUpdate()).isEqualTo(1)
                    }
        }
    }
}

private fun loadIsolatedStoredStats(
        isolated: DucklakeCatalogGenerator.IsolatedCatalog,
        tableName: String,
        columnName: String): Map<String, StoredColumnStats> {
    DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
        connection.prepareStatement(
                "SELECT f.path, s.column_size_bytes, s.value_count, s.null_count, " +
                        "s.min_value, s.max_value, s.contains_nan " +
                        "FROM ducklake_file_column_stats s " +
                        "JOIN ducklake_data_file f ON f.data_file_id = s.data_file_id " +
                        "JOIN ducklake_column c ON c.table_id = s.table_id AND c.column_id = s.column_id " +
                        "JOIN ducklake_table t ON t.table_id = s.table_id " +
                        "WHERE t.table_name = ? AND c.column_name = ? " +
                        "AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL AND f.end_snapshot IS NULL")
                .use { statement ->
                    statement.setString(1, tableName)
                    statement.setString(2, columnName)
                    statement.executeQuery().use { rs ->
                        val out = linkedMapOf<String, StoredColumnStats>()
                        while (rs.next()) {
                            val path = rs.getString(1)
                            val size = rs.getLong(2)
                            val valueCount = rs.getLong(3).takeUnless { rs.wasNull() }
                            val nullCount = rs.getLong(4).takeUnless { rs.wasNull() }
                            val minValue = rs.getString(5)
                            val maxValue = rs.getString(6)
                            val containsNan = rs.getBoolean(7).takeUnless { rs.wasNull() }
                            out[path] = StoredColumnStats(
                                    path, size, valueCount, nullCount, minValue, maxValue, containsNan)
                        }
                        return out
                    }
                }
    }
}

private fun collectIsolatedSplitPaths(
        isolated: DucklakeCatalogGenerator.IsolatedCatalog,
        tableName: String,
        columnName: String,
        domain: Domain,
        injectFileSystem: Boolean,
        maxDecimalFooterInspections: Int?,
        footerInspectionEnabled: Boolean): List<String> {
    val config = DucklakeConfig()
            .setCatalogDatabaseUrl(isolated.jdbcUrl)
            .setCatalogDatabaseUser(isolated.user)
            .setCatalogDatabasePassword(isolated.password)
            .setDataPath(isolated.dataDir.toAbsolutePath().toString())
    JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog: DucklakeCatalog ->
        val snapshotId = catalog.currentSnapshotId
        val table = catalog.getTable("test_schema", tableName, snapshotId)!!
        val column = catalog.getTableColumns(table.tableId, snapshotId).single { it.columnName == columnName }
        val handle = DucklakeColumnHandle(column.columnId, columnName, domain.type, true)
        val tableHandle = DucklakeTableHandle(
                "test_schema", tableName, table.tableId, snapshotId,
                TupleDomain.withColumnDomains(mapOf(handle to domain)), TupleDomain.all())
        val pathResolver = DucklakePathResolver(catalog, config)
        val splitManager = if (!injectFileSystem) {
            DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
        }
        else {
            DucklakeSplitManager(
                    catalog,
                    config,
                    pathResolver,
                    NoopSplitAffinityProvider(),
                    DefaultDucklakeFileSystemFactory(LocalFileSystemFactory(Path.of("/"))),
                    ParquetReaderConfig(),
                    FileFormatDataSourceStats(),
                    maxStatsGuardFooterInspections = maxDecimalFooterInspections
                            ?: DucklakeCatalogStatsGuard.DEFAULT_MAX_INSPECTED_FILES,
                    footerInspectionEnabled = footerInspectionEnabled)
        }
        splitManager.getSplits(null, SESSION, tableHandle, mutableSetOf(), Constraint.alwaysTrue()).use { source ->
            val paths = mutableListOf<String>()
            while (!source.isFinished) {
                source.getNextBatch(1000, DynamicFilterSnapshot.EMPTY).get()
                        .forEach { paths += (it as DucklakeSplit).dataFilePath }
            }
            return paths
        }
    }
}
