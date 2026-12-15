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
import dev.brikk.ducklake.catalog.DucklakeChangeFeedDeletion
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import dev.brikk.ducklake.catalog.DucklakeInlinedDataInfo
import dev.brikk.ducklake.catalog.DucklakeInlinedDataTableRegistration
import dev.brikk.ducklake.catalog.DucklakeInlinedFileDelete
import dev.brikk.ducklake.catalog.DucklakePartitionField
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.FlushedInlinedFile
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.NodeVersion
import io.trino.spi.Page
import io.trino.spi.TrinoException
import io.trino.spi.security.ConnectorIdentity
import io.trino.spi.type.BigintType.BIGINT
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.apache.parquet.format.CompressionCodec
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.util.Optional
import java.util.UUID
import java.util.function.Supplier

/**
 * Branch coverage for procedure read-session grouping:
 * - `rewrite_data_files` historical partition-spec and historical column-version lookups run inside
 *   the planning `queryReadSession` before Parquet I/O.
 * - `flush_inlined_data` existing-file delete metadata lookups run inside `queryReadSession` before
 *   writing any Parquet output, leaving zero orphan files when catalog lookups fail.
 */
class TestDucklakeProcedureReadSessionGrouping {
    private val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
    private val session = testingDucklakeSession()

    @Test
    fun rewriteDataFilesGroupsHistoricalPartitionAndColumnLookupsInsideReadSession() {
        val memoryFs = MemoryFileSystem()
        val file1 = "memory:///main/t/f1.parquet"
        val file2 = "memory:///main/t/f2.parquet"
        writeSingleIntFile(memoryFs, file1, value = 10L)
        writeSingleIntFile(memoryFs, file2, value = 20L)

        val retiredSpec = DucklakePartitionSpec(
                1L, 1L, listOf(DucklakePartitionField(0, 1L, DucklakePartitionTransform.IDENTITY)))
        val dataFiles = listOf(
                DucklakeDataFile(
                        101L, 1L, 2L, null, 0L, file1, false, "parquet", 1L,
                        memoryFs.newInputFile(Location.of(file1)).length(), 0L,
                        0L, 1L, null, null, null, null, null),
                DucklakeDataFile(
                        102L, 1L, 2L, null, 1L, file2, false, "parquet", 1L,
                        memoryFs.newInputFile(Location.of(file2)).length(), 0L,
                        0L, 1L, null, null, null, null, null))
        val partitionValues = mapOf(
                101L to listOf(DucklakeFilePartitionValue(101L, 0, "10")),
                102L to listOf(DucklakeFilePartitionValue(102L, 0, "10")))
        val currentCol = DucklakeColumn(1L, 4L, null, 1L, 0L, "id_renamed", "int64", true, null)
        val historicalCol = DucklakeColumn(1L, 1L, 4L, 1L, 0L, "id", "int64", true, null)

        val harness = ProcedureCatalogHarness(
                dataFiles = dataFiles,
                currentColumns = listOf(currentCol),
                historicalColumnsBySnapshot = mapOf(2L to listOf(historicalCol)),
                activeSpecs = emptyList(),
                historicalSpecsBySnapshot = mapOf(2L to listOf(retiredSpec)),
                filePartitionValues = partitionValues)

        val config = DucklakeConfig().setDataPath("memory:///")
        val fsFactory = sessionTrackingFsFactory(memoryFs, harness)
        val pathResolver = DucklakePathResolver(harness.catalog, config)
        val splitManager = DucklakeSplitManager(harness.catalog, config, pathResolver, NoopSplitAffinityProvider())
        val providerFactory = DucklakePageSourceProviderFactory(
                fsFactory, FileFormatDataSourceStats(), ParquetReaderConfig(), harness.catalog, config, typeConverter)
        val procedure = DucklakeRewriteDataFilesProcedure(
                harness.catalog,
                fsFactory,
                typeConverter,
                pathResolver,
                splitManager,
                providerFactory,
                NodeVersion("test"))

        procedure.rewriteDataFiles(session, AllowAllAccessControl(), "main", "t", "100MB", "512MB", false, 0L)

        assertThat(harness.historicalSpecCalls).isEqualTo(1)
        assertThat(harness.historicalTableColumnCalls).isEqualTo(1)
        assertThat(harness.planningTopLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()
        assertThat(harness.outputIoInsideSession).isEmpty()
        assertThat(harness.writeCallsInsideSession).isEmpty()
        assertThat(harness.committedRewriteFragments).hasSize(1)
        assertThat(harness.committedRewriteFragments.single().recordCount).isEqualTo(2L)
    }

    @Test
    fun flushInlinedDataGroupsExistingFileDeleteLookupsInsideReadSessionBeforeFileIo() {
        val memoryFs = MemoryFileSystem()
        val dataPath = "memory:///main/t/existing.parquet"
        writeSingleIntFile(memoryFs, dataPath, value = 1L)
        val deleteWriter = DucklakeFlushDeleteFileWriter(memoryFs, ParquetWriterOptions.builder().build(), "test")
        val priorDelete = deleteWriter.write(
                "memory:///main/t",
                dataPath,
                10L,
                listOf(DucklakeFlushDeleteFileWriter.DeletedPosition(0L, 3L)))
        val priorDeletePath = "memory:///main/t/${priorDelete.path}"

        val activeFile = DucklakeDataFile(
                10L, 1L, 1L, null, 0L, dataPath, false, "parquet", 5L,
                memoryFs.newInputFile(Location.of(dataPath)).length(), 0L,
                0L, null, priorDeletePath, false, 0L, "parquet", null)
        val deletionEvent = DucklakeChangeFeedDeletion(
                3L, 1L, dataPath, false, "parquet", 0L, activeFile.fileSizeBytes,
                0L, 5L, false, priorDeletePath, false, "parquet", 0L, null,
                null, null, null, null, null)

        val harness = ProcedureCatalogHarness(
                dataFiles = listOf(activeFile),
                currentColumns = listOf(DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "int64", true, null)),
                inlinedInfos = listOf(DucklakeInlinedDataInfo(1L, "ducklake_inlined_data_1_1", 1L, true)),
                inlinedChanges = listOf(DucklakeInlinedChangeRow(1L, 2L, null, listOf(99L))),
                inlinedFileDeletes = listOf(DucklakeInlinedFileDelete(10L, 2L, 4L)),
                deletionsBetween = listOf(deletionEvent))

        val config = DucklakeConfig().setDataPath("memory:///")
        val fsFactory = sessionTrackingFsFactory(memoryFs, harness)
        val procedure = DucklakeFlushInlinedDataProcedure(
                harness.catalog,
                fsFactory,
                typeConverter,
                DucklakePathResolver(harness.catalog, config),
                ParquetReaderConfig(),
                FileFormatDataSourceStats(),
                NodeVersion("test"),
                config)

        procedure.flushInlinedData(session, AllowAllAccessControl(), "main", "t")

        assertThat(harness.getDataFilesCalls).isEqualTo(1)
        assertThat(harness.getDeletionsBetweenCalls).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()
        assertThat(harness.anyFileIoInsideSession).isEmpty()
        assertThat(harness.writeCallsInsideSession).isEmpty()
        assertThat(harness.committedFlushedFiles).hasSize(1)
        assertThat(harness.committedExistingDeletes).hasSize(1)
    }

    @Test
    fun flushInlinedDataDoesNotWriteOrphanOutputWhenExistingFileDeleteLookupFails() {
        val memoryFs = MemoryFileSystem()
        val harnessMissingDataFile = ProcedureCatalogHarness(
                dataFiles = emptyList(),
                currentColumns = listOf(DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "int64", true, null)),
                inlinedInfos = listOf(DucklakeInlinedDataInfo(1L, "ducklake_inlined_data_1_1", 1L, true)),
                inlinedChanges = listOf(DucklakeInlinedChangeRow(1L, 2L, null, listOf(99L))),
                inlinedFileDeletes = listOf(DucklakeInlinedFileDelete(999L, 0L, 4L)))
        val config = DucklakeConfig().setDataPath("memory:///")
        val fsFactory1 = sessionTrackingFsFactory(memoryFs, harnessMissingDataFile)
        val procedure1 = DucklakeFlushInlinedDataProcedure(
                harnessMissingDataFile.catalog,
                fsFactory1,
                typeConverter,
                DucklakePathResolver(harnessMissingDataFile.catalog, config),
                ParquetReaderConfig(),
                FileFormatDataSourceStats(),
                NodeVersion("test"),
                config)

        assertThatThrownBy { procedure1.flushInlinedData(session, AllowAllAccessControl(), "main", "t") }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("inactive data_file_id 999")
        assertThat(harnessMissingDataFile.outputFilesOpened)
                .`as`("no output file may be created before catalog delete lookup succeeds")
                .isEmpty()
        assertThat(harnessMissingDataFile.readCallsOutsideSession).isEmpty()

        val harnessQueryFailure = ProcedureCatalogHarness(
                dataFiles = emptyList(),
                currentColumns = listOf(DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "int64", true, null)),
                inlinedInfos = listOf(DucklakeInlinedDataInfo(1L, "ducklake_inlined_data_1_1", 1L, true)),
                inlinedChanges = listOf(DucklakeInlinedChangeRow(1L, 2L, null, listOf(99L))),
                inlinedFileDeletes = listOf(DucklakeInlinedFileDelete(10L, 0L, 4L)),
                deletionsFailure = IllegalStateException("simulated catalog failure"))
        val fsFactory2 = sessionTrackingFsFactory(memoryFs, harnessQueryFailure)
        val procedure2 = DucklakeFlushInlinedDataProcedure(
                harnessQueryFailure.catalog,
                fsFactory2,
                typeConverter,
                DucklakePathResolver(harnessQueryFailure.catalog, config),
                ParquetReaderConfig(),
                FileFormatDataSourceStats(),
                NodeVersion("test"),
                config)

        assertThatThrownBy { procedure2.flushInlinedData(session, AllowAllAccessControl(), "main", "t") }
                .isInstanceOf(IllegalStateException::class.java)
                .hasMessageContaining("simulated catalog failure")
        assertThat(harnessQueryFailure.outputFilesOpened)
                .`as`("no orphan output file may be created when getDeletionsBetween fails")
                .isEmpty()
        assertThat(harnessQueryFailure.readCallsOutsideSession).isEmpty()
    }

    private fun sessionTrackingFsFactory(
            memoryFs: MemoryFileSystem,
            harness: ProcedureCatalogHarness): DucklakeFileSystemFactory =
            object : DucklakeFileSystemFactory {
                override fun create(identity: ConnectorIdentity): TrinoFileSystem {
                    harness.markFileIoPhaseStarted()
                    return object : TrinoFileSystem by memoryFs {
                        override fun newInputFile(location: Location) =
                                memoryFs.newInputFile(location).also { harness.recordInputIo(location.toString()) }

                        override fun newInputFile(location: Location, length: Long) =
                                memoryFs.newInputFile(location, length).also { harness.recordInputIo(location.toString()) }

                        override fun newOutputFile(location: Location) =
                                memoryFs.newOutputFile(location).also { harness.recordOutputIo(location.toString()) }
                    }
                }
            }

    private fun writeSingleIntFile(fs: MemoryFileSystem, filePath: String, value: Long) {
        val columns = listOf(DucklakeColumnHandle(1L, "id", BIGINT, true))
        val raw = listOf(DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "int64", true, null))
        val writeSchema = DucklakeParquetWriteSchema(listOf(BIGINT), listOf("id"))
        val messageType = DucklakeParquetSchemaBuilder.buildMessageType(columns, raw, writeSchema.messageType)
        val block = BIGINT.createBlockBuilder(null, 1).apply { BIGINT.writeLong(this, value) }.build()
        ParquetWriter(
                fs.newOutputFile(Location.of(filePath)).create(),
                messageType,
                writeSchema.primitiveTypes,
                ParquetWriterOptions.builder().build(),
                CompressionCodec.UNCOMPRESSED,
                "test",
                Optional.empty(),
                Optional.empty()).use { writer ->
            writer.write(Page(block))
        }
    }

    private class ProcedureCatalogHarness(
            private val dataFiles: List<DucklakeDataFile>,
            private val currentColumns: List<DucklakeColumn>,
            private val historicalColumnsBySnapshot: Map<Long, List<DucklakeColumn>> = emptyMap(),
            private val activeSpecs: List<DucklakePartitionSpec> = emptyList(),
            private val historicalSpecsBySnapshot: Map<Long, List<DucklakePartitionSpec>> = emptyMap(),
            private val filePartitionValues: Map<Long, List<DucklakeFilePartitionValue>> = emptyMap(),
            private val inlinedInfos: List<DucklakeInlinedDataInfo> = emptyList(),
            private val inlinedChanges: List<DucklakeInlinedChangeRow> = emptyList(),
            private val inlinedFileDeletes: List<DucklakeInlinedFileDelete> = emptyList(),
            private val deletionsBetween: List<DucklakeChangeFeedDeletion> = emptyList(),
            private val deletionsFailure: RuntimeException? = null) {
        private var sessionDepth = 0
        private var sawFileIo = false
        var planningTopLevelReadSessions = 0
            private set
        var historicalSpecCalls = 0
            private set
        var historicalTableColumnCalls = 0
            private set
        var getDataFilesCalls = 0
            private set
        var getDeletionsBetweenCalls = 0
            private set
        val readCallsOutsideSession = mutableListOf<String>()
        val writeCallsInsideSession = mutableListOf<String>()
        val anyFileIoInsideSession = mutableListOf<String>()
        val outputIoInsideSession = mutableListOf<String>()
        val outputFilesOpened = mutableListOf<String>()
        val committedRewriteFragments = mutableListOf<DucklakeWriteFragment>()
        val committedFlushedFiles = mutableListOf<FlushedInlinedFile>()
        val committedExistingDeletes = mutableListOf<DucklakeDeleteFragment>()

        private val schema = DucklakeSchema(1L, UUID(0, 1), 1L, null, "main", "main/", true)
        private val table = DucklakeTable(1L, UUID(0, 2), 1L, null, 1L, "t", "t/", true)

        fun markFileIoPhaseStarted() {
            sawFileIo = true
        }

        fun recordInputIo(path: String) {
            sawFileIo = true
            if (sessionDepth > 0) {
                anyFileIoInsideSession += "in:$path"
            }
        }

        fun recordOutputIo(path: String) {
            sawFileIo = true
            outputFilesOpened += path
            if (sessionDepth > 0) {
                anyFileIoInsideSession += "out:$path"
                outputIoInsideSession += path
            }
        }

        private fun recordRead(method: String) {
            if (sessionDepth == 0) {
                readCallsOutsideSession += method
            }
        }

        private fun recordWrite(method: String) {
            if (sessionDepth > 0) {
                writeCallsInsideSession += method
            }
        }

        val catalog: DucklakeCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java, DucklakeInlineRegistrationSource::class.java)) { _, method, args ->
            when (method.name) {
                "readSession" -> {
                    if (sessionDepth == 0 && !sawFileIo) {
                        planningTopLevelReadSessions++
                    }
                    sessionDepth++
                    try {
                        (args[0] as Supplier<*>).get()
                    }
                    finally {
                        sessionDepth--
                    }
                }
                "isEncrypted" -> {
                    recordRead(method.name)
                    false
                }
                "getCurrentSnapshotId" -> {
                    recordRead(method.name)
                    5L
                }
                "getSnapshot" -> {
                    recordRead(method.name)
                    dev.brikk.ducklake.catalog.DucklakeSnapshot(args[0] as Long, java.time.Instant.EPOCH, 1L, 10L, 10L)
                }
                "getDataPath" -> {
                    recordRead(method.name)
                    "memory:///"
                }
                "getSpecVersion" -> "1.0"
                "getSchema" -> {
                    recordRead(method.name)
                    schema
                }
                "getTable", "getTableById" -> {
                    recordRead(method.name)
                    table
                }
                "getAllColumnsWithParentage" -> {
                    recordRead(method.name)
                    val snap = args[1] as Long
                    historicalColumnsBySnapshot[snap] ?: currentColumns
                }
                "getTableColumns" -> {
                    recordRead(method.name)
                    val snap = args[1] as Long
                    if (snap < 5L) {
                        historicalTableColumnCalls++
                    }
                    historicalColumnsBySnapshot[snap] ?: currentColumns
                }
                "getPartitionSpecs" -> {
                    recordRead(method.name)
                    val snap = args[1] as Long
                    if (snap < 5L) {
                        historicalSpecCalls++
                    }
                    historicalSpecsBySnapshot[snap] ?: activeSpecs
                }
                "getFilePartitionValues" -> {
                    recordRead(method.name)
                    filePartitionValues
                }
                "getDataFiles" -> {
                    recordRead(method.name)
                    getDataFilesCalls++
                    dataFiles
                }
                "getDeletionsBetween" -> {
                    recordRead(method.name)
                    getDeletionsBetweenCalls++
                    deletionsFailure?.let { throw it }
                    deletionsBetween
                }
                "getNameMaps", "getPartitionNameMaps" -> {
                    recordRead(method.name)
                    emptyMap<Long, Map<Long, String>>()
                }
                "getInlinedDataInfos" -> {
                    recordRead(method.name)
                    inlinedInfos
                }
                "listInlinedDataTableRegistrationsPage" -> {
                    recordRead(method.name)
                    val after = args[2] as Long?
                    val limit = args[3] as Int
                    inlinedInfos
                            .map { DucklakeInlinedDataTableRegistration(it.tableId, it.tableName, it.schemaVersion) }
                            .filter { after == null || it.schemaVersion > after }
                            .take(limit)
                }
                "countInlinedRows" -> {
                    recordRead(method.name)
                    inlinedChanges.size.toLong()
                }
                "resolveSchemaVersionSnapshot" -> {
                    recordRead(method.name)
                    5L
                }
                "getInlinedChangesBetweenDecoded" -> {
                    recordRead(method.name)
                    inlinedChanges
                }
                "getInlinedFileDeletesBetween" -> {
                    recordRead(method.name)
                    inlinedFileDeletes
                }
                "getInlinedDeletes" -> {
                    recordRead(method.name)
                    emptyMap<Long, Set<Long>>()
                }
                "hasInlinedDeletes", "hasPartialDeleteFilesRequiringSnapshotFilter" -> {
                    recordRead(method.name)
                    false
                }
                "rewriteDataFiles" -> {
                    recordWrite(method.name)
                    @Suppress("UNCHECKED_CAST")
                    committedRewriteFragments.addAll(args[2] as List<DucklakeWriteFragment>)
                    null
                }
                "flushInlinedDataWithSnapshots" -> {
                    recordWrite(method.name)
                    @Suppress("UNCHECKED_CAST")
                    committedFlushedFiles.addAll(args[1] as List<FlushedInlinedFile>)
                    @Suppress("UNCHECKED_CAST")
                    committedExistingDeletes.addAll(args[2] as List<DucklakeDeleteFragment>)
                    null
                }
                "close" -> null
                else -> error("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog
    }
}
