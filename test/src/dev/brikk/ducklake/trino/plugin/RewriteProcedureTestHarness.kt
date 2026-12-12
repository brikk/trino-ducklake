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
import io.trino.spi.security.ConnectorIdentity
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicInteger

internal data class RewriteCallStats(
        val historicalColumnQueries: Int,
        val validationAllColumnsQueries: Int,
        val historicalSpecQueries: Int,
        val commits: Int,
        val outputFilesCreated: Int)

internal class RewriteProcedureHarness(
        private val procedure: DucklakeRewriteDataFilesProcedure,
        private val catalog: JdbcDucklakeCatalog,
        private val setReadSnapshot: (Long) -> Unit,
        private val historicalColumnQueries: AtomicInteger,
        private val validationAllColumnsQueries: AtomicInteger,
        private val historicalSpecQueries: AtomicInteger,
        private val commits: AtomicInteger,
        private val inputFilesOpened: AtomicInteger,
        private val outputFilesCreated: AtomicInteger) {
    fun invoke(tableName: String, partial: Boolean, maxCompactedFiles: Long): RewriteCallStats {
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

    fun snapshotStats(): RewriteCallStats = RewriteCallStats(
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

internal object RewriteProcedureTestSupport {
    fun withInstrumentedProcedure(
            jdbcUrl: String,
            user: String?,
            password: String?,
            dataPath: String,
            block: (RewriteProcedureHarness) -> Unit) {
        val config = DucklakeConfig()
                .setCatalogDatabaseUrl(jdbcUrl)
                .setCatalogDatabaseUser(user)
                .setCatalogDatabasePassword(password)
                .setDataPath(dataPath)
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
            val harness = RewriteProcedureHarness(
                    procedure, realCatalog, { readSnapshot = it },
                    historicalColumnQueries, validationAllColumnsQueries, historicalSpecQueries,
                    commits, inputFilesOpened, outputFilesCreated)
            block(harness)
        }
    }

    fun setMiddleFilesPartialMax(
            jdbcUrl: String,
            user: String?,
            password: String?,
            tableName: String,
            expectedCount: Int,
            partialMaxForIndex: (Int) -> Long) {
        DriverManager.getConnection(jdbcUrl, user, password).use { conn ->
            val fileIds = activeFileIdsInOrder(conn, tableName)
            check(fileIds.size == expectedCount) { "Expected $expectedCount files for $tableName, found ${fileIds.size}" }
            conn.prepareStatement("UPDATE ducklake_data_file SET partial_max = ? WHERE data_file_id = ?").use { update ->
                for ((idx, middleFileId) in fileIds.subList(1, expectedCount - 1).withIndex()) {
                    update.setLong(1, partialMaxForIndex(idx))
                    update.setLong(2, middleFileId)
                    update.executeUpdate()
                }
            }
        }
    }

    private fun activeFileIdsInOrder(conn: Connection, tableName: String): List<Long> {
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
}
