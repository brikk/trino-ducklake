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
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.DynamicFilterSnapshot
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import io.trino.testing.connector.TestingConnectorSession.SESSION
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.time.LocalDateTime
import java.time.ZoneOffset

/**
 * Catalog-stats file pruning through real SQL. Every case asserts the row count AND the number of
 * data-file splits the scan actually ran, so a pruning path that is silently never reached cannot
 * pass: each table holds one data file per INSERT, and a selective predicate must scan fewer splits
 * than files. Boundary predicates sit exactly on a file's stored min/max, where an inexact
 * normalization in the dropping direction would lose rows. Types the connector cannot write are
 * written by DuckDB, which also covers DuckDB's own stats spellings.
 *
 * Range bounds reach the catalog as inclusive, so `c < 11` keeps a file whose min is 11.
 */
@Execution(ExecutionMode.SAME_THREAD)
abstract class AbstractDucklakeStatsFilePruningTest : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "stats-file-pruning"

    protected fun partitionValuesByKeyIndex(tableName: String): List<Map<Int, String?>> {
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

    /** Data-file paths the split manager emits for the constrained column, as Trino would request them. */
    protected fun splitPaths(
            tableName: String,
            domain: Domain,
            columnName: String = "c",
            footerInspectionEnabled: Boolean = true,
            maxFooterInspections: Int = DucklakeCatalogStatsGuard.DEFAULT_MAX_INSPECTED_FILES): List<String> {
        val isolated = getIsolatedCatalog()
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
            val splitManager = DucklakeSplitManager(
                    catalog,
                    config,
                    DucklakePathResolver(catalog, config),
                    NoopSplitAffinityProvider(),
                    DefaultDucklakeFileSystemFactory(LocalFileSystemFactory(java.nio.file.Path.of("/"))),
                    ParquetReaderConfig(),
                    FileFormatDataSourceStats(),
                    maxStatsGuardFooterInspections = maxFooterInspections,
                    footerInspectionEnabled = footerInspectionEnabled)
            splitManager.getSplits(null, SESSION, tableHandle, mutableSetOf(), Constraint.alwaysTrue()).use { source ->
                val paths = mutableListOf<String>()
                while (!source.isFinished) {
                    source.getNextBatch(1000, DynamicFilterSnapshot.EMPTY).get().forEach { paths += (it as DucklakeSplit).dataFilePath }
                }
                return paths
            }
        }
    }

    protected fun withDuckdbFiles(name: String, columns: String, fileRows: List<String>, body: (String) -> Unit) {
        val table = "test_schema.$name"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table ($columns)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$name')")
                    for (row in fileRows) {
                        statement.execute("INSERT INTO ducklake_db.$table VALUES $row")
                    }
                }
            }
            assertFileCount(table, fileRows.size.toLong())
            assertScan("SELECT count(*) FROM $table", rows = fileRows.size.toLong(), splits = fileRows.size.toLong())
            body(table)
        }
        finally {
            tryDropTable(table)
        }
    }

    protected fun withFiles(name: String, type: String, vararg fileRows: String, body: (String) -> Unit) {
        val table = "test_schema.$name"
        try {
            computeActual("CREATE TABLE $table (c $type)")
            for (rows in fileRows) {
                computeActual("INSERT INTO $table VALUES " + rows.splitTopLevel().joinToString(", ") { "($it)" })
            }
            assertFileCount(table, fileRows.size.toLong())
            assertScan("SELECT count(*) FROM $table", rows = fileRows.sumOf { it.splitTopLevel().size }.toLong(), splits = fileRows.size.toLong())
            body(table)
        }
        finally {
            tryDropTable(table)
        }
    }

    protected fun assertFileCount(table: String, expected: Long) {
        val (schema, name) = table.split('.')
        assertThat(computeScalar("SELECT count(*) FROM $schema.\"$name\$files\""))
                .`as`("data files of %s", table)
                .isEqualTo(expected)
    }

    protected sealed interface Splits
    protected data class Exactly(val count: Long) : Splits
    protected data class AtLeast(val count: Long) : Splits

    protected fun assertScan(sql: String, rows: Long, splits: Long) = assertScan(sql, rows, Exactly(splits))

    protected fun assertScan(sql: String, rows: Long, splits: Splits) {
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("rows of %s", sql).containsExactly(rows)
        val scans = runner.coordinator.queryManager.getFullQueryInfo(result.queryId())
                .queryStats
                .operatorSummaries
                .filter { it.operatorType == "ScanFilterAndProjectOperator" || it.operatorType == "TableScanOperator" }
        val drivers = scans.sumOf { it.totalDrivers.toLong() }
        // With no data-file splits Trino still schedules one empty split, which reads no bytes (a
        // data-file split always reads at least the Parquet footer, even when no row group survives).
        val bytesRead = scans.sumOf { it.physicalInputDataSize.toBytes() }
        val scanned = if (drivers == 1L && bytesRead == 0L) 0L else drivers
        when (splits) {
            is Exactly -> assertThat(scanned).`as`("splits scanned by %s", sql).isEqualTo(splits.count)
            is AtLeast -> assertThat(scanned).`as`("splits scanned by %s", sql).isGreaterThanOrEqualTo(splits.count)
        }
    }

    /** Splits a VALUES row list on commas outside quotes and parentheses. */
    protected fun String.splitTopLevel(): List<String> {
        val parts = mutableListOf<String>()
        var depth = 0
        var quoted = false
        var start = 0
        forEachIndexed { i, ch ->
            when {
                ch == '\'' -> quoted = !quoted
                quoted -> Unit
                ch == '(' -> depth++
                ch == ')' -> depth--
                ch == ',' && depth == 0 -> {
                    parts += substring(start, i).trim()
                    start = i + 1
                }
            }
        }
        parts += substring(start).trim()
        return parts
    }
}
