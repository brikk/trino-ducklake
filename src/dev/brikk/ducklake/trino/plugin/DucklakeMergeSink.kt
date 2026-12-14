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

import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.trino.plugin.DucklakeMergeTableHandle.DataFileRange
import dev.brikk.ducklake.trino.plugin.DucklakeReadSupport.toLocation
import io.airlift.json.JsonCodec
import io.airlift.log.Logger
import io.airlift.slice.Slice
import io.airlift.slice.Slices
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.TrinoException
import io.trino.spi.block.Block
import io.trino.spi.connector.ConnectorMergeSink
import io.trino.spi.connector.ConnectorPageSink
import io.trino.spi.connector.MergePage
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.Type
import io.trino.spi.type.VarcharType.VARCHAR
import org.apache.parquet.format.CompressionCodec
import org.apache.parquet.schema.MessageType
import java.io.IOException
import java.io.OutputStream
import java.io.UncheckedIOException
import java.util.TreeSet
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletableFuture.completedFuture
import java.util.concurrent.ExecutionException

/**
 * Merge sink for DuckLake DELETE/UPDATE/MERGE operations.
 * Collects deleted row IDs grouped by data file, writes DuckLake-spec parquet delete files —
 * `(file_path, pos)` with FILE-LOCAL positions, the shape DuckDB's reader requires — and
 * delegates inserts to the standard DucklakePageSink.
 *
 * Partial RV-24 status (intentionally OPEN):
 * - Synchronous failures in [storeMergedRows] and [finish] internally abort BOTH [insertSink] and
 *   [lineageInsertSink] (idempotently) and abort any unfinished Parquet/Puffin delete stream via
 *   [AbortableOutputStream.abort] (`TrinoOutputStream.abort()` on Trino 484; stream close only on
 *   Trino 483).
 * - Upstream cancellation between [storeMergedRows] pages remains OPEN because Trino's
 *   `MergeWriterOperator.close()` does not invoke `ConnectorMergeSink.abort()`.
 * - Cleanup of already-closed/finished data, Parquet delete, and Puffin delete files remains OPEN
 *   (left for `remove_orphan_files`).
 */
open class DucklakeMergeSink(
        private val mergeHandle: DucklakeMergeTableHandle,
        private val fileSystem: TrinoFileSystem,
        private val deleteFragmentCodec: JsonCodec<DucklakeDeleteFragment>,
        private val writerOptions: ParquetWriterOptions,
        private val parquetReaderOptions: ParquetReaderOptions,
        private val fileFormatDataSourceStats: FileFormatDataSourceStats,
        private val trinoVersion: String,
        // When true, tombstones are written as DuckLake puffin deletion-vector (.puffin) files
        // instead of parquet (file_path, pos) delete files (session write_deletion_vectors).
        private val writeDeletionVectors: Boolean,
        /**
         * Lazily constructs the ordinary insert sink on the first actual inserted row so pure
         * DELETE and delete-only MERGE never construct an insert sink or touch Parquet write schema
         * / write-side validators (RV-18b).
         */
        private val insertSinkFactory: () -> ConnectorPageSink,
        /**
         * Lineage-preserving mode (session `write_row_lineage`, parquet-only):
         * lazily constructs a second insert sink on the first actual UPDATE-rewritten row,
         * embedding each row's ORIGINAL rowid as `_ducklake_internal_row_id` (field-id 2147483540).
         * MERGE-inserted (not-matched) rows keep going to [insertSink] — the lineage column must be
         * non-null for EVERY row of a carrying file (readers reject malformed lineage), so the two
         * row kinds cannot share a file. Null = lineage disabled by the legacy opt-out.
         */
        private val lineageInsertSinkFactory: (() -> ConnectorPageSink)? = null,
        private val reportMemory: (Long) -> Unit = {})
    : ConnectorMergeSink
{
    private var insertSink: ConnectorPageSink? = null
    private var lineageInsertSink: ConnectorPageSink? = null

    constructor(
            mergeHandle: DucklakeMergeTableHandle,
            fileSystem: TrinoFileSystem,
            deleteFragmentCodec: JsonCodec<DucklakeDeleteFragment>,
            writerOptions: ParquetWriterOptions,
            parquetReaderOptions: ParquetReaderOptions,
            fileFormatDataSourceStats: FileFormatDataSourceStats,
            trinoVersion: String,
            writeDeletionVectors: Boolean,
            insertSink: ConnectorPageSink,
            lineageInsertSink: ConnectorPageSink? = null,
            reportMemory: (Long) -> Unit = {}) : this(
            mergeHandle,
            fileSystem,
            deleteFragmentCodec,
            writerOptions,
            parquetReaderOptions,
            fileFormatDataSourceStats,
            trinoVersion,
            writeDeletionVectors,
            insertSinkFactory = { insertSink },
            lineageInsertSinkFactory = lineageInsertSink?.let { sink -> { sink } },
            reportMemory = reportMemory) {
        this.insertSink = insertSink
        this.lineageInsertSink = lineageInsertSink
    }

    private val dataColumnCount: Int = mergeHandle.insertHandle.columns.size

    private val deletesByDataFile: MutableMap<Long, MutableList<Long>> = mutableMapOf()
    private var childSinksAborted: Boolean = false
    internal var deleteParquetWriterFactory: (OutputStream, MessageType, Map<List<String>, Type>) -> ParquetWriter =
        { outputStream, messageType, primitiveTypes ->
            ParquetWriter(
                    outputStream,
                    messageType,
                    primitiveTypes,
                    writerOptions,
                    CompressionCodec.ZSTD,
                    trinoVersion,
                    java.util.Optional.empty(),
                    java.util.Optional.empty())
        }

    // Logical row IDs can be non-contiguous or overlap across versions. Mutation ownership is
    // physical and resolves directly by data_file_id, without synthesizing catalog row-ID ranges.
    private val filesById: Map<Long, DataFileRange> = mergeHandle.dataFileRanges.associateBy { it.dataFileId }

    private fun getOrCreateInsertSink(): ConnectorPageSink =
        insertSink ?: insertSinkFactory().also { insertSink = it }

    private fun getOrCreateLineageInsertSink(): ConnectorPageSink {
        val factory = checkNotNull(lineageInsertSinkFactory) { "Lineage insert sink factory not configured" }
        return lineageInsertSink ?: factory().also { lineageInsertSink = it }
    }

    private fun reportRetainedMemory() {
        // Reserve conservatively for boxed delete positions/list capacity and per-file map entries.
        val deletes = deletesByDataFile.values.sumOf { 128L + 40L * it.size }
        val lineage = lineageBySourceFile.values.sumOf { 128L + 8L * (it?.size ?: 0) }
        reportMemory(
            128L * filesById.size + deletes + lineage +
                (insertSink?.memoryUsage ?: 0L) + (lineageInsertSink?.memoryUsage ?: 0L),
        )
    }

    @Suppress("TooGenericExceptionCaught") // MergeWriterOperator.close() never calls abort(); must abort created child sinks before rethrowing any Throwable.
    override fun storeMergedRows(page: Page) {
        try {
            val mergePage: MergePage = MergePage.createDeleteAndInsertPages(page, dataColumnCount)

            mergePage.deletionsPage.ifPresent { p -> this.processDeletes(p) }
            if (lineageInsertSinkFactory == null) {
                mergePage.insertionsPage.ifPresent { insertPage ->
                    if (insertPage.positionCount > 0) {
                        getOrCreateInsertSink().appendPage(insertPage)
                    }
                }
                reportRetainedMemory()
                return
            }
            routeInsertsWithLineage(page)
            reportRetainedMemory()
        }
        catch (failure: Throwable) {
            abortAllOutputsOnFailure(failure)
            throw failure
        }
    }

    /**
     * Splits insert rows by kind on the RAW merge page (data channels…, TINYINT
     * operation, INT case number, rowId last): Trino's merge processor emits an
     * UPDATE as delete + insert rows. Trino 483 copies the source row ID onto BOTH rows
     * (`DeleteAndInsertMergeProcessor.addInsertRow`), precisely so connector sinks can preserve
     * lineage after an update-layout exchange reorders/splits pages. Read it from each
     * UPDATE_INSERT directly; never rely on adjacency. Plain not-matched inserts carry a null row
     * ID and go to the ordinary insert sink.
     */
    private fun routeInsertsWithLineage(page: Page) {
        val opBlock: Block = page.getBlock(dataColumnCount)
        val rowIdBlock: Block = page.getBlock(page.channelCount - 1)
        val plainPositions = mutableListOf<Int>()
        val updatePositions = mutableListOf<Int>()
        val lineage = mutableListOf<Long>()
        for (position in 0 until page.positionCount) {
            when (TINYINT.getByte(opBlock, position).toInt()) {
                ConnectorMergeSink.INSERT_OPERATION_NUMBER -> plainPositions.add(position)
                ConnectorMergeSink.UPDATE_INSERT_OPERATION_NUMBER -> {
                    check(!rowIdBlock.isNull(position)) { "update-insert row has no source row ID" }
                    // Construct/validate the lineage insert sink before reading source files for lineage.
                    getOrCreateLineageInsertSink()
                    val locator = DucklakeMergeRowId.read(rowIdBlock, position)
                    updatePositions.add(position)
                    // Resolve the logical identity separately so chained updates preserve it.
                    lineage.add(resolveTrueRowId(locator))
                }
                else -> Unit // DELETE / UPDATE_DELETE rows: tombstones only, handled via processDeletes
            }
        }
        if (plainPositions.isNotEmpty()) {
            getOrCreateInsertSink().appendPage(dataOnlyPage(page, plainPositions))
        }
        if (updatePositions.isNotEmpty()) {
            getOrCreateLineageInsertSink().appendPage(withLineageChannel(dataOnlyPage(page, updatePositions), lineage))
        }
    }

    /** Per-source-file embedded lineage (null = none), loaded lazily for chained-update resolution. */
    private val lineageBySourceFile = mutableMapOf<Long, LongArray?>()

    /**
     * Resolves the physical mutation locator to the row's logical DuckLake id:
     * when the source data file carries the embedded lineage column (written by a
     * prior lineage UPDATE or compaction), the value at that file position wins —
     * so chained updates keep the ORIGINAL id forever, matching DuckDB.
     */
    private fun resolveTrueRowId(locator: DucklakeMergeRowId.Locator): Long {
        val file = sourceFile(locator)
        // Cache absence too: nullable getOrPut would reopen a file with no lineage for every row.
        if (!lineageBySourceFile.containsKey(file.dataFileId)) {
            lineageBySourceFile[file.dataFileId] = try {
                DucklakeDeleteFileReader.readInternalRowIds(
                        fileSystem, file.dataFilePath, 0L, parquetReaderOptions, fileFormatDataSourceStats)
            }
            catch (e: IOException) {
                throw UncheckedIOException("Failed to read row lineage from ${file.dataFilePath}", e)
            }
            reportRetainedMemory()
        }
        return DucklakeRowIdentity.rowId(lineageBySourceFile[file.dataFileId], file.rowIdStart, locator.position)
    }

    private fun dataOnlyPage(page: Page, positions: List<Int>): Page {
        val positionArray = positions.toIntArray()
        val blocks = Array(dataColumnCount) { channel ->
            page.getBlock(channel).getPositions(positionArray, 0, positionArray.size)
        }
        return Page(positionArray.size, *blocks)
    }

    private fun withLineageChannel(dataPage: Page, lineage: List<Long>): Page {
        val builder = BIGINT.createBlockBuilder(null, lineage.size)
        lineage.forEach { BIGINT.writeLong(builder, it) }
        val lineageBlock = builder.build()
        val blocks = Array(dataPage.channelCount + 1) { channel ->
            if (channel < dataPage.channelCount) dataPage.getBlock(channel) else lineageBlock
        }
        return Page(dataPage.positionCount, *blocks)
    }

    private fun processDeletes(deletePage: Page) {
        // Delete page has data columns followed by row ID column (last column)
        val rowIdChannel = deletePage.channelCount - 1
        val rowIdBlock: Block = deletePage.getBlock(rowIdChannel)

        var position = 0
        while (position < deletePage.positionCount) {
            val locator = DucklakeMergeRowId.read(rowIdBlock, position)
            sourceFile(locator) // Reject unknown files or out-of-file positions before writing.
            deletesByDataFile.getOrPut(locator.dataFileId) { mutableListOf() }.add(locator.position)
            position++
        }
    }

    private fun sourceFile(locator: DucklakeMergeRowId.Locator): DataFileRange {
        val file = filesById[locator.dataFileId]
                ?: throw IllegalStateException("Unknown DuckLake mutation data file: ${locator.dataFileId}")
        if (locator.position >= file.recordCount) {
            throw IllegalStateException("DuckLake mutation position outside data file: $locator")
        }
        return file
    }

    @Suppress("TooGenericExceptionCaught") // MergeWriterOperator.close() never calls abort(); must abort child sinks and deletes before rethrowing any Throwable.
    override fun finish(): CompletableFuture<Collection<Slice>> {
        val fragments: MutableList<Slice> = mutableListOf()
        try {
            for (entry in deletesByDataFile.entries) {
                val dataFileId = entry.key
                val rowIds: List<Long> = entry.value

                if (rowIds.isEmpty()) {
                    continue
                }

                try {
                    val fragment = writeDeleteFile(dataFileId, rowIds)
                    fragments.add(DucklakeMergeFragment(
                        DucklakeMergeFragment.Kind.DELETE, deleteFragmentCodec.toJson(fragment)).toSlice())
                }
                catch (e: IOException) {
                    throw UncheckedIOException("Failed to write delete file for data file $dataFileId", e)
                }
            }

            for (sink in listOfNotNull(insertSink, lineageInsertSink)) {
                fragments.addAll(finishInsertSink(sink))
            }

            val asCollection: Collection<Slice> = fragments
            return completedFuture(asCollection)
        }
        catch (failure: Throwable) {
            abortAllOutputsOnFailure(failure)
            throw failure
        }
    }

    private fun finishInsertSink(sink: ConnectorPageSink): List<Slice> {
        val failure = try {
            return sink.finish().get().map {
                DucklakeMergeFragment(DucklakeMergeFragment.Kind.INSERT, it.toStringUtf8()).toSlice()
            }
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            e
        } catch (e: ExecutionException) {
            e.cause ?: e
        } catch (e: TrinoException) {
            e
        } catch (e: UncheckedIOException) {
            e
        } catch (e: IllegalArgumentException) {
            e
        } catch (e: IllegalStateException) {
            e
        }
        throw failure as? TrinoException
            ?: TrinoException(GENERIC_INTERNAL_ERROR, "Failed to finish insert sink", failure)
    }

    @Throws(IOException::class)
    private fun writeDeleteFile(dataFileId: Long, rowIds: List<Long>): DucklakeDeleteFragment {
        // The catalog replaces prior delete files atomically, so the new file must retain
        // their positions or rows resurrect. Only newly deleted positions reduce record_count.
        // Legacy global row IDs are rebased to the file-local positions required by DuckLake.
        val range: DataFileRange = checkNotNull(findDataFileRange(dataFileId)) {
            "No data file range for data file $dataFileId"
        }
        // Upstream's delete writer uses std::set, and its reader rejects positions that are not
        // strictly increasing. TreeSet also deduplicates pathological input while enforcing the wire
        // invariant for both Parquet and Puffin writers.
        val unionPositions: TreeSet<Long> = TreeSet()
        for (existingPath in range.existingDeleteFilePaths) {
            unionPositions.addAll(readPriorPositions(existingPath, range))
        }
        // rowIds are disjoint from prior positions by engine invariant: the SELECT phase of
        // DELETE/UPDATE/MERGE only sees rows that aren't already tombstoned, so the engine
        // never issues a delete for a position that's in any prior active delete file. We
        // still go through a set to defend against pathological input rather than relying on
        // engine semantics for correctness of the size math.
        val preNewSize: Long = unionPositions.size.toLong()
        unionPositions.addAll(rowIds)
        val totalPositions: Long = unionPositions.size.toLong()
        val newDeleteCount: Long = totalPositions - preNewSize

        return if (writeDeletionVectors) {
            writePuffinDeleteFile(dataFileId, unionPositions, totalPositions, newDeleteCount)
        }
        else {
            writeParquetDeleteFile(dataFileId, range, unionPositions, totalPositions, newDeleteCount)
        }
    }

    /** Read a prior active delete file's positions as FILE-LOCAL offsets (handles parquet + puffin). */
    @Throws(IOException::class)
    private fun readPriorPositions(existingPath: String, range: DataFileRange): Set<Long> {
        if (existingPath.endsWith(".puffin", ignoreCase = true)) {
            return DucklakePuffinDeleteReader.readDeletedPositions(fileSystem.newInputFile(toLocation(existingPath)))
        }
        val prior = DucklakeDeleteFileReader.readPositions(
                fileSystem, existingPath, 0L, parquetReaderOptions, fileFormatDataSourceStats)
        // Legacy `row_id` files carry GLOBAL ids → rebase to file-local; spec/puffin are already local.
        return if (prior.global) {
            val start = DucklakeRowIdentity.requireStart(range.rowIdStart)
            prior.values.mapTo(TreeSet()) { it - start }
        } else prior.values
    }

    /** Write the union positions as a DuckLake puffin deletion-vector (bare blob) delete file. */
    @Throws(IOException::class)
    private fun writePuffinDeleteFile(
            dataFileId: Long,
            unionPositions: Set<Long>,
            totalPositions: Long,
            newDeleteCount: Long): DucklakeDeleteFragment {
        val fileName = "ducklake-delete-" + UUID.randomUUID() + ".puffin"
        val filePath: Location = Location.of(mergeHandle.insertHandle.tableDataPath).appendPath(fileName)
        val blob: ByteArray = DucklakePuffinDeleteWriter.encodeBlob(unionPositions)
        var trackedStream: AbortableOutputStream? = null
        var completed = false
        try {
            val stream = AbortableOutputStream(fileSystem.newOutputFile(filePath).create())
            trackedStream = stream
            stream.write(blob)
            stream.close()
            completed = true
        }
        finally {
            if (!completed) {
                DucklakeOutputLifecycle.abortUnfinishedStreamOutput(trackedStream, filePath, log)
            }
        }
        log.debug("Wrote puffin delete file %s with %d positions (%d new) for data file %d",
                filePath, totalPositions, newDeleteCount, dataFileId)
        // footer_size = 0: a puffin file has no parquet footer (the reader reads the whole file);
        // the catalog maps 0 to SQL NULL.
        return DucklakeDeleteFragment(dataFileId, fileName, totalPositions, blob.size.toLong(), 0L, newDeleteCount, "puffin")
    }

    @Throws(IOException::class)
    private fun writeParquetDeleteFile(
            dataFileId: Long,
            range: DataFileRange,
            unionPositions: Set<Long>,
            totalPositions: Long,
            newDeleteCount: Long): DucklakeDeleteFragment {
        val fileName = "ducklake-delete-" + UUID.randomUUID() + ".parquet"
        val tableDataPath: String = mergeHandle.insertHandle.tableDataPath
        val filePath: Location = Location.of(tableDataPath).appendPath(fileName)

        val columnNames: List<String> = listOf(
                DucklakeDeleteFileReader.SPEC_FILE_PATH_COLUMN,
                DucklakeDeleteFileReader.SPEC_POSITION_COLUMN)
        val columnTypes: List<Type> = listOf(VARCHAR, BIGINT)

        val schemaConverter = ParquetSchemaConverter(
                columnTypes, columnNames, false, false)

        val outputFile = fileSystem.newOutputFile(filePath)
        var trackedStream: AbortableOutputStream? = null
        var parquetWriter: ParquetWriter? = null
        var completed = false
        try {
            val stream = AbortableOutputStream(outputFile.create())
            trackedStream = stream
            val writer = deleteParquetWriterFactory(
                    stream,
                    schemaConverter.messageType,
                    schemaConverter.primitiveTypes)
            parquetWriter = writer

            val dataFilePathSlice: Slice = Slices.utf8Slice(range.dataFilePath)
            val pathBuilder: io.trino.spi.block.BlockBuilder = VARCHAR.createBlockBuilder(null, totalPositions.toInt())
            val posBuilder: io.trino.spi.block.BlockBuilder = BIGINT.createBlockBuilder(null, totalPositions.toInt())
            for (position in unionPositions) {
                VARCHAR.writeSlice(pathBuilder, dataFilePathSlice)
                BIGINT.writeLong(posBuilder, position)
            }
            val pathBlock: Block = pathBuilder.build()
            val posBlock: Block = posBuilder.build()
            writer.write(Page(pathBlock.positionCount, pathBlock, posBlock))
            writer.close()

            val fileMetaData = writer.getFileMetaData()
            val fileSize = writer.estimatedWrittenBytes
            val fragment = DucklakeDeleteFragment(
                    dataFileId,
                    fileName,
                    totalPositions,
                    fileSize,
                    footerSizeOf(fileMetaData),
                    newDeleteCount,
                    "parquet")
            completed = true
            log.debug("Wrote parquet delete file %s with %d total positions (%d new this commit) for data file %d",
                    filePath, totalPositions, newDeleteCount, dataFileId)
            return fragment
        }
        finally {
            if (!completed) {
                abortUnfinishedParquetOutput(parquetWriter, trackedStream, filePath, log)
            }
        }
    }

    internal fun footerSizeOf(fileMetaData: org.apache.parquet.format.FileMetaData): Long =
        parquetFooterSize(fileMetaData, "delete file")

    private fun findDataFileRange(dataFileId: Long): DataFileRange? =
            filesById[dataFileId]

    override fun abort() {
        var firstFailure: Throwable? = null
        try {
            firstFailure = abortChildSinksIfNeeded(null)
        }
        finally {
            deletesByDataFile.clear()
            lineageBySourceFile.clear()
        }
        firstFailure?.let { throw it }
    }

    private fun abortAllOutputsOnFailure(primary: Throwable) {
        try {
            abortChildSinksIfNeeded(primary)
        }
        finally {
            deletesByDataFile.clear()
            lineageBySourceFile.clear()
        }
    }

    private fun abortChildSinksIfNeeded(primary: Throwable?): Throwable? {
        if (childSinksAborted) {
            return null
        }
        childSinksAborted = true
        var firstFailure: Throwable? = primary
        for (sink in listOfNotNull(lineageInsertSink, insertSink)) {
            runCatching { sink.abort() }.onFailure { failure ->
                val current = firstFailure
                if (current == null) {
                    firstFailure = failure
                }
                else if (current !== failure) {
                    current.addSuppressed(failure)
                }
            }
        }
        return if (primary == null) firstFailure else null
    }

    companion object {
        private val log: Logger = Logger.get(DucklakeMergeSink::class.java)
    }
}
