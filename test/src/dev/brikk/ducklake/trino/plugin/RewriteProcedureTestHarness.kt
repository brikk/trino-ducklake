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
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.spi.NodeVersion
import io.trino.spi.security.ConnectorIdentity
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import java.nio.file.Files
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
        procedure.rewriteDataFiles(SESSION, AllowAllAccessControl(), "test_schema", tableName, "100MB", "512MB", partial, maxCompactedFiles)
        return snapshotStats()
    }

    /**
     * Invokes `rewrite_data_files` on an unrelated table on a separate thread (simulating a
     * concurrent caller with its own catalog read session) without disturbing an outer call's
     * counters.
     */
    fun invokeUnrelated(tableName: String, partial: Boolean, maxCompactedFiles: Long) {
        try {
            java.util.concurrent.CompletableFuture.runAsync {
                procedure.rewriteDataFiles(SESSION, AllowAllAccessControl(), "test_schema", tableName, "100MB", "512MB", partial, maxCompactedFiles)
            }.get()
        }
        catch (e: java.util.concurrent.ExecutionException) {
            throw e.cause ?: e
        }
    }

    fun cursorCount(): Int = procedure.discoveryCursors.size()

    fun hasCursor(tableName: String): Boolean {
        val snap = catalog.currentSnapshotId
        val tableId = catalog.getTable("test_schema", tableName, snap)?.tableId ?: return false
        return procedure.discoveryCursors.peek(tableId) != null
    }

    fun fillCacheWithUnrelatedCursors(startTableId: Long = 100_000L, count: Int = DucklakeRewriteDiscoveryCursors.MAX_CURSOR_ENTRIES) {
        for (i in 0 until count) {
            val id = startTableId + i
            procedure.discoveryCursors.updateAfterCompaction(
                    id,
                    DucklakeRewriteDiscoveryCursors.DiscoveryCursor(1L, mapOf(0 to "$i"), i.toLong(), "unrelated-$i"))
        }
    }

    fun pendingEraCount(tableName: String): Int {
        val snap = catalog.currentSnapshotId
        val tableId = catalog.getTable("test_schema", tableName, snap)?.tableId ?: return 0
        return procedure.discoveryCursors.peek(tableId)?.pendingUnmatchedByEra?.size ?: 0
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
            onFirstHistoricalQuery: ((RewriteProcedureHarness) -> Unit)? = null,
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
        var hookFired = false
        lateinit var harnessRef: RewriteProcedureHarness

        JdbcDucklakeCatalog(config.toCatalogConfig()).use { realCatalog ->
            val countingCatalog = object : DucklakeCatalog by realCatalog {
                override fun getTableColumns(tableId: Long, snapshotId: Long): List<DucklakeColumn> {
                    if (snapshotId < readSnapshot) {
                        historicalColumnQueries.incrementAndGet()
                        if (!hookFired && onFirstHistoricalQuery != null) {
                            hookFired = true
                            onFirstHistoricalQuery(harnessRef)
                        }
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
            harnessRef = harness
            block(harness)
        }
    }

    fun cloneFirstFileToSameSnapshotSingletons(
            jdbcUrl: String,
            user: String?,
            password: String?,
            dataPath: Path,
            tableName: String,
            totalSingletonCount: Int,
            firstPartialMax: Long) {
        DriverManager.getConnection(jdbcUrl, user, password).use { conn ->
            conn.autoCommit = false
            val seed = loadFirstFileMetadata(conn, tableName)
            val sourcePath = resolveDataFilePath(dataPath, seed.schemaPath, seed.tablePath, seed.filePath, seed.pathIsRelative)
            conn.prepareStatement("UPDATE ducklake_data_file SET partial_max = ? WHERE data_file_id = ?").use { ps ->
                ps.setLong(1, firstPartialMax)
                ps.setLong(2, seed.dataFileId)
                ps.executeUpdate()
            }
            var nextFileId = nextDataFileId(conn)
            val insertFileSql =
                    "INSERT INTO ducklake_data_file (data_file_id, table_id, begin_snapshot, end_snapshot, " +
                            "file_order, path, path_is_relative, file_format, record_count, file_size_bytes, " +
                            "footer_size, row_id_start, partition_id, encryption_key, partial_max, mapping_id) " +
                            "VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, NULL)"
            val insertPartSql =
                    "INSERT INTO ducklake_file_partition_value (data_file_id, table_id, partition_key_index, partition_value) " +
                            "VALUES (?, ?, ?, ?)"
            conn.prepareStatement(insertFileSql).use { filePs ->
                conn.prepareStatement(insertPartSql).use { partPs ->
                    for (idx in 1 until totalSingletonCount) {
                        val cloneRelPath = cloneRelativePath(seed.filePath, idx)
                        val clonePath = resolveDataFilePath(
                                dataPath, seed.schemaPath, seed.tablePath, cloneRelPath, seed.pathIsRelative)
                        Files.createLink(clonePath, sourcePath)
                        val fileId = nextFileId++
                        filePs.setLong(1, fileId)
                        filePs.setLong(2, seed.tableId)
                        filePs.setLong(3, seed.beginSnapshot)
                        filePs.setLong(4, seed.fileOrder + idx)
                        filePs.setString(5, cloneRelPath)
                        filePs.setBoolean(6, seed.pathIsRelative)
                        filePs.setString(7, seed.fileFormat)
                        filePs.setLong(8, seed.recordCount)
                        filePs.setLong(9, seed.fileSizeBytes)
                        filePs.setLong(10, seed.footerSize)
                        filePs.setLong(11, seed.rowIdStart + idx)
                        filePs.setLong(12, seed.partitionId)
                        filePs.setLong(13, firstPartialMax + idx)
                        filePs.addBatch()

                        partPs.setLong(1, fileId)
                        partPs.setLong(2, seed.tableId)
                        partPs.setInt(3, seed.partitionKeyIndex)
                        partPs.setString(4, seed.partitionValue)
                        partPs.addBatch()
                    }
                    filePs.executeBatch()
                    partPs.executeBatch()
                }
            }
            conn.commit()
        }
    }

    private data class SeedFileMetadata(
            val dataFileId: Long,
            val tableId: Long,
            val schemaPath: String,
            val tablePath: String,
            val beginSnapshot: Long,
            val fileOrder: Long,
            val filePath: String,
            val pathIsRelative: Boolean,
            val fileFormat: String,
            val recordCount: Long,
            val fileSizeBytes: Long,
            val footerSize: Long,
            val rowIdStart: Long,
            val partitionId: Long,
            val partitionKeyIndex: Int,
            val partitionValue: String)

    private fun loadFirstFileMetadata(conn: Connection, tableName: String): SeedFileMetadata {
        val sql =
                "SELECT df.data_file_id, df.table_id, COALESCE(s.path, ''), COALESCE(t.path, ''), df.begin_snapshot, " +
                        "df.file_order, df.path, df.path_is_relative, df.file_format, df.record_count, " +
                        "df.file_size_bytes, df.footer_size, df.row_id_start, df.partition_id, " +
                        "pv.partition_key_index, pv.partition_value " +
                        "FROM ducklake_data_file df " +
                        "JOIN ducklake_table t ON df.table_id = t.table_id " +
                        "JOIN ducklake_schema s ON t.schema_id = s.schema_id " +
                        "JOIN ducklake_file_partition_value pv ON df.data_file_id = pv.data_file_id " +
                        "WHERE t.table_name = ? AND df.end_snapshot IS NULL " +
                        "ORDER BY df.begin_snapshot, df.path LIMIT 1"
        conn.prepareStatement(sql).use { ps ->
            ps.setString(1, tableName)
            ps.executeQuery().use { rs ->
                check(rs.next()) { "No seed file found for $tableName" }
                return SeedFileMetadata(
                        rs.getLong(1), rs.getLong(2), rs.getString(3), rs.getString(4), rs.getLong(5),
                        rs.getLong(6), rs.getString(7), rs.getBoolean(8), rs.getString(9), rs.getLong(10),
                        rs.getLong(11), rs.getLong(12), rs.getLong(13), rs.getLong(14), rs.getInt(15), rs.getString(16))
            }
        }
    }

    private fun nextDataFileId(conn: Connection): Long =
        conn.createStatement().use { st ->
            st.executeQuery("SELECT COALESCE(MAX(data_file_id), 0) + 100 FROM ducklake_data_file").use { rs ->
                rs.next()
                rs.getLong(1)
            }
        }

    private fun cloneRelativePath(originalPath: String, index: Int): String {
        val slash = originalPath.lastIndexOf('/')
        val prefix = if (slash >= 0) originalPath.substring(0, slash + 1) else ""
        return "${prefix}clone-%04d.parquet".format(index)
    }

    private fun resolveDataFilePath(
            dataPath: Path,
            schemaPath: String,
            tablePath: String,
            filePath: String,
            isRelative: Boolean): Path {
        if (!isRelative) {
            return Path.of(filePath)
        }
        var current = dataPath
        for (segment in listOf(schemaPath, tablePath, filePath)) {
            val cleaned = segment.trimStart('/')
            if (cleaned.isNotEmpty()) {
                current = current.resolve(cleaned)
            }
        }
        return current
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
