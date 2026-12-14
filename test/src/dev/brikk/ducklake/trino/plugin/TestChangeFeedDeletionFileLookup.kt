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
import dev.brikk.ducklake.catalog.DucklakeDeletionCursor
import dev.brikk.ducklake.catalog.DucklakeDeletionPageEntry
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.DucklakeTable
import io.airlift.slice.Slices
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystemFactory
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.testing.connector.TestingConnectorSession
import io.trino.type.InternalTypeManager
import org.apache.parquet.format.CompressionCodec.UNCOMPRESSED
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32
import org.apache.parquet.schema.Type.Repetition.OPTIONAL
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Assertions.assertTimeoutPreemptively
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.time.Duration
import java.util.Optional
import java.util.UUID
import java.util.function.Supplier

/**
 * Unit tests for [ChangeFeedDeletionFiles]: exact `dataFileId` requirement and bounded batched
 * `getDataFilesByIds` resolution in both legacy 1.0 and final-1.1 paged lanes — with zero
 * catalog-wide retained-reference scans and zero same-snapshot scans — plus ambiguity, mismatch,
 * and budget enforcement.
 */
class TestChangeFeedDeletionFileLookup {
    @Test
    fun legacyDeletionLookupResolvesSmallTargetTableWithoutScanning70kUnrelatedCatalogFiles() {
        val targetFileId = 100_000L
        val targetFile = DucklakeDataFile(
                targetFileId, 10L, 1L, 500L, 0L, "memory:///target.parquet", false, "parquet",
                1L, 512L, 0L, 0L, null, null, null, null, null, 42L, null, null)
        val deletion = DucklakeChangeFeedDeletion(
                500L, 1L, targetFile.path, false, "parquet", 0L, targetFile.fileSizeBytes, 0L, 1L, true,
                null, null, null, null, null, null, null, null, null, null, targetFileId)
        val idHandle = DucklakeColumnHandle(1L, "id", INTEGER, false)
        val tableHandle = ChangeFeedTableHandle(
                ChangeFeedType.DELETIONS, "test_schema", "small_target", 10L, 500L, 500L, listOf(idHandle))
        val limits = DucklakeReadWorkLimits(DucklakeConfig().setDataPath("memory:///"))

        // Simulate a catalog containing 70,000 unrelated retained data files (> 65,536) in another table
        // ahead of targetFileId: legacy lookup MUST NOT touch listRetainedFileReferencePage or same-snapshot APIs.
        var retainedRefCalls = 0
        val idLookupCalls = mutableListOf<List<Long>>()
        val stubCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "getDeletionsBetween" -> listOf(deletion)
                "listRetainedFileReferencePage" -> {
                    retainedRefCalls++
                    throw AssertionError("Catalog-wide listRetainedFileReferencePage must never be called")
                }
                "getDataFilesByIds" -> {
                    val tableId = args[0] as Long
                    assertThat(tableId).isEqualTo(10L)
                    @Suppress("UNCHECKED_CAST")
                    val ids = (args[1] as Collection<Long>).toList()
                    idLookupCalls.add(ids)
                    if (targetFileId in ids) listOf(targetFile) else emptyList()
                }
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        val resolved = ChangeFeedDeletionFiles.load(stubCatalog, tableHandle, emptyList(), limits)
        assertThat(resolved).hasSize(1)
        assertThat(resolved.single().dataFile).isEqualTo(targetFile)
        assertThat(retainedRefCalls).isZero()
        assertThat(idLookupCalls).containsExactly(listOf(targetFileId))
    }

    @Test
    fun legacyAndPagedDeletionLookupUsesBoundedExactIdsAndEnforcesNullAmbiguityMismatchAndBudgets() {
        val fs = MemoryFileSystem()
        val fileCount = 600
        val templatePath = Location.of("memory:///batch_template.parquet")
        writeFieldIdLessParquet(fs, templatePath)
        val templateBytes = fs.newInputFile(templatePath).newStream().use { it.readAllBytes() }
        val fileLength = templateBytes.size.toLong()

        // 600 deleted files across 200 distinct origin snapshots.
        val deletedFiles = (0 until fileCount).map { i ->
            val path = "memory:///batch_$i.parquet"
            fs.newOutputFile(Location.of(path)).create().use { it.write(templateBytes) }
            DucklakeDataFile(
                    i.toLong() + 1L, 10L, (i % 200).toLong() + 1L, 500L, i.toLong(), path, false, "parquet",
                    1L, fileLength, 0L, i.toLong(), null, null, null, null, null, null, null, null)
        }
        val deletions = deletedFiles.map { df ->
            DucklakeChangeFeedDeletion(
                    500L, df.beginSnapshot, df.path, false, "parquet", 0L, fileLength, df.rowIdStart, 1L, true,
                    null, null, null, null, null, null, null, null, null, null, df.dataFileId)
        }
        val columns = listOf(DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, null))

        val idLookupBatchSizes = mutableListOf<Int>()
        val lookedUpIds = mutableSetOf<Long>()
        fun buildLegacyCatalog(files: List<DucklakeDataFile>, deletionList: List<DucklakeChangeFeedDeletion>): DucklakeCatalog {
            val byId = files.groupBy { it.dataFileId }
            return Proxy.newProxyInstance(
                    DucklakeCatalog::class.java.classLoader,
                    arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
                when (method.name) {
                    "readSession" -> (args[0] as Supplier<*>).get()
                    "isEncrypted" -> false
                    "getSnapshot" -> DucklakeSnapshot(args[0] as Long, java.time.Instant.EPOCH, 0L, 0L, 0L)
                    "getSpecVersion" -> "1.0"
                    "getDataPath" -> "memory:///"
                    "getSchema" -> DucklakeSchema(1L, UUID(0, 1), 1L, null, "test_schema", "memory:///", false)
                    "getTableById" -> DucklakeTable(10L, UUID(0, 2), 1L, null, 1L, "t", "memory:///", false)
                    "getAllColumnsWithParentage" -> columns
                    "getDeletionsBetween" -> deletionList
                    "getDataFilesByIds" -> {
                        val tableId = args[0] as Long
                        @Suppress("UNCHECKED_CAST")
                        val ids = args[1] as Collection<Long>
                        idLookupBatchSizes.add(ids.size)
                        lookedUpIds.addAll(ids)
                        ids.flatMap { id -> byId[id].orEmpty().filter { it.tableId == tableId } }
                    }
                    "getInlinedDataInfos", "getInlinedFileDeletesBetween" -> emptyList<Any>()
                    // listRetainedFileReferencePage and same-snapshot APIs (getDataFilesAddedBetween / getDataFiles) MUST NOT be called.
                    else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
                }
            } as DucklakeCatalog
        }

        fun buildPlanner(stubCatalog: DucklakeCatalog): DucklakeChangeFeedPlanner {
            val config = DucklakeConfig().setDataPath("memory:///")
            val treeCache = DucklakeColumnTreeCache(stubCatalog) {}
            val parquetFactory = DucklakeParquetPageSourceFactory(
                    stubCatalog,
                    DucklakeTypeConverter(InternalTypeManager.TESTING_TYPE_MANAGER),
                    treeCache,
                    DucklakeReadStrategy.of(config),
                    ParquetReaderOptions.defaultOptions(),
                    FileFormatDataSourceStats())
            return DucklakeChangeFeedPlanner(
                    stubCatalog,
                    DucklakePathResolver(stubCatalog, config),
                    TrinoFileSystemFactory { fs },
                    ParquetReaderOptions.defaultOptions(),
                    FileFormatDataSourceStats(),
                    DucklakeReadStrategy.of(config),
                    DucklakeInlinedRowCodec.Selector(stubCatalog, treeCache),
                    parquetFactory,
                    DucklakeReadWorkLimits(config))
        }

        val idHandle = DucklakeColumnHandle(1L, "id", INTEGER, false)
        val tableHandle = ChangeFeedTableHandle(
                ChangeFeedType.DELETIONS, "test_schema", "t", 10L, 500L, 500L, listOf(idHandle))
        val legacyCatalog = buildLegacyCatalog(deletedFiles, deletions)
        assertTimeoutPreemptively(Duration.ofSeconds(5)) {
            buildPlanner(legacyCatalog).create(TestingConnectorSession.SESSION, tableHandle, listOf(idHandle)).close()
        }
        // Bounded exact getDataFilesByIds batches: 600 IDs split into <= 256-ID chunks, zero catalog/snapshot scans.
        assertThat(idLookupBatchSizes).hasSize(3)
        assertThat(idLookupBatchSizes).allSatisfy { assertThat(it).isLessThanOrEqualTo(ChangeFeedDeletionFiles.ID_LOOKUP_BATCH_SIZE) }
        assertThat(lookedUpIds).containsExactlyInAnyOrderElementsOf(deletedFiles.map { it.dataFileId })

        val limits = DucklakeReadWorkLimits(DucklakeConfig().setDataPath("memory:///"))

        // Legacy lane requires non-null deletion.dataFileId (fails closed, never scans catalog).
        val nullIdDeletion = deletions[0].copy(dataFileId = null)
        assertThatThrownBy {
            ChangeFeedDeletionFiles.load(
                    buildLegacyCatalog(listOf(deletedFiles[0]), listOf(nullIdDeletion)),
                    tableHandle,
                    emptyList(),
                    limits)
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("missing required dataFileId")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())

        // Legacy lane ambiguity: duplicate data_file_id with conflicting metadata -> NOT_SUPPORTED.
        val ambiguousLegacy = buildLegacyCatalog(
                listOf(deletedFiles[0], deletedFiles[0].copy(mappingId = 77L)),
                listOf(deletions[0]))
        assertThatThrownBy {
            ChangeFeedDeletionFiles.load(ambiguousLegacy, tableHandle, emptyList(), limits)
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("Ambiguous CDC deletion data file metadata")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())

        // Legacy lane metadata mismatch -> GENERIC_INTERNAL_ERROR.
        val mismatchedLegacy = buildLegacyCatalog(
                listOf(deletedFiles[0].copy(path = "memory:///other.parquet")),
                listOf(deletions[0]))
        assertThatThrownBy {
            ChangeFeedDeletionFiles.load(mismatchedLegacy, tableHandle, emptyList(), limits)
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("CDC deletion metadata mismatch")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())

        // Legacy lane budget enforcement: lookup file budget fails closed with NOT_SUPPORTED before issuing lookups.
        assertThatThrownBy {
            ChangeFeedDeletionFiles.load(
                    legacyCatalog,
                    tableHandle,
                    emptyList(),
                    limits,
                    DeletionFileLookupBudget(maxLookupFiles = 100))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("data file lookup budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())

        // Paged lane (DucklakeControlledReads) bounded exact getDataFilesByIds + cursor/deletion ID + ambiguity + mismatch checks.
        val pagedBatches = mutableListOf<Int>()
        val pagedEntries = listOf(
                DucklakeDeletionPageEntry(DucklakeDeletionCursor(true, 500L, deletedFiles[0].dataFileId, null), deletions[0]))
        fun buildPagedCatalog(
                entries: List<DucklakeDeletionPageEntry>,
                returnedFiles: List<DucklakeDataFile>): DucklakeCatalog =
            Proxy.newProxyInstance(
                    DucklakeCatalog::class.java.classLoader,
                    arrayOf(DucklakeCatalog::class.java, DucklakeControlledReads::class.java)) { _, method, args ->
                when (method.name) {
                    "deletionEntriesBetween" -> entries
                    "getDataFilesByIds" -> {
                        @Suppress("UNCHECKED_CAST")
                        val ids = args[1] as Collection<Long>
                        pagedBatches.add(ids.size)
                        returnedFiles
                    }
                    else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
                }
            } as DucklakeCatalog

        val pagedResolved = ChangeFeedDeletionFiles.load(
                buildPagedCatalog(pagedEntries, listOf(deletedFiles[0])),
                tableHandle,
                emptyList(),
                limits)
        assertThat(pagedResolved).hasSize(1)
        assertThat(pagedResolved.single().dataFile.dataFileId).isEqualTo(deletedFiles[0].dataFileId)
        assertThat(pagedBatches).containsExactly(1)

        // Paged lane rejects cursor vs deletion data_file_id mismatch.
        val conflictingCursorEntries = listOf(
                DucklakeDeletionPageEntry(
                        DucklakeDeletionCursor(true, 500L, deletedFiles[0].dataFileId, null),
                        deletions[0].copy(dataFileId = deletedFiles[0].dataFileId + 999L)))
        assertThatThrownBy {
            ChangeFeedDeletionFiles.load(
                    buildPagedCatalog(conflictingCursorEntries, listOf(deletedFiles[0])),
                    tableHandle,
                    emptyList(),
                    limits)
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("data_file_id mismatch")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())

        // Paged lane rejects ambiguous duplicate data_file_id with conflicting metadata.
        val conflictingDuplicate = listOf(deletedFiles[0], deletedFiles[0].copy(mappingId = 88L))
        assertThatThrownBy {
            ChangeFeedDeletionFiles.load(buildPagedCatalog(pagedEntries, conflictingDuplicate), tableHandle, emptyList(), limits)
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("Ambiguous CDC deletion data file metadata")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())

        // Paged lane rejects metadata mismatch between deletion entry and returned data file.
        val mismatched = listOf(deletedFiles[0].copy(path = "memory:///other.parquet"))
        assertThatThrownBy {
            ChangeFeedDeletionFiles.load(buildPagedCatalog(pagedEntries, mismatched), tableHandle, emptyList(), limits)
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("CDC deletion metadata mismatch")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
    }

    private fun writeFieldIdLessParquet(fs: MemoryFileSystem, location: Location) {
        val message = MessageType(
                "root",
                Types.primitive(INT32, OPTIONAL).named("id"),
                PrimitiveType(OPTIONAL, BINARY, "val"))
        val converter = ParquetSchemaConverter(listOf(INTEGER, VARCHAR), listOf("id", "val"), false, false)
        ParquetWriter(
                fs.newOutputFile(location).create(),
                message,
                converter.primitiveTypes,
                ParquetWriterOptions.builder().build(),
                UNCOMPRESSED,
                "test",
                Optional.empty(),
                Optional.empty()).use { writer ->
            val idBuilder = INTEGER.createBlockBuilder(null, 1)
            INTEGER.writeInt(idBuilder, 1)
            val valBuilder = VARCHAR.createBlockBuilder(null, 1)
            VARCHAR.writeSlice(valBuilder, Slices.utf8Slice("ok"))
            writer.write(Page(idBuilder.build(), valBuilder.build()))
        }
    }
}
