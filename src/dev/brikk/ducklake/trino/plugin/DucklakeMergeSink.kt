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
import io.trino.spi.block.RunLengthEncodedBlock
import io.trino.spi.connector.ConnectorMergeSink
import io.trino.spi.connector.ConnectorPageSink
import io.trino.spi.connector.MergePage
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.Type
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.spi.type.VarcharType.VARCHAR
import org.apache.parquet.format.CompressionCodec
import org.apache.parquet.schema.MessageType
import java.io.IOException
import java.io.OutputStream
import java.io.UncheckedIOException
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
 *   (left for operator reconciliation).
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

    private val deletesByDataFile = mutableMapOf<Long, DucklakeLongSet>()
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

    private fun retainedMemory(): Long =
        128L * filesById.size + deletesByDataFile.values.sumOf { it.getRetainedSizeInBytes() } +
            (insertSink?.memoryUsage ?: 0L) + (lineageInsertSink?.memoryUsage ?: 0L)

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
            }
            else if (mergePage.insertionsPage.isPresent) {
                routeInsertsWithLineage(page)
            }
            reportMemory(retainedMemory())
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
        val plainPositions = IntArray(page.positionCount)
        val updatePositions = IntArray(page.positionCount)
        var plainCount = 0
        var updateCount = 0
        val lineage = BIGINT.createBlockBuilder(null, page.positionCount)
        for (position in 0 until page.positionCount) {
            when (TINYINT.getByte(opBlock, position).toInt()) {
                ConnectorMergeSink.INSERT_OPERATION_NUMBER -> plainPositions[plainCount++] = position
                ConnectorMergeSink.UPDATE_INSERT_OPERATION_NUMBER -> {
                    check(!rowIdBlock.isNull(position)) { "update-insert row has no source row ID" }
                    getOrCreateLineageInsertSink()
                    val locator = DucklakeMergeRowId.read(rowIdBlock, position)
                    val file = sourceFile(locator)
                    updatePositions[updateCount++] = position
                    BIGINT.writeLong(lineage, locator.lineage
                            ?: DucklakeRowIdentity.rowId(null, file.rowIdStart, locator.position))
                }
                else -> Unit // DELETE / UPDATE_DELETE rows: tombstones only, handled via processDeletes
            }
        }
        if (plainCount > 0) {
            getOrCreateInsertSink().appendPage(dataOnlyPage(page, plainPositions, plainCount))
        }
        if (updateCount > 0) {
            val dataPage = dataOnlyPage(page, updatePositions, updateCount)
            getOrCreateLineageInsertSink().appendPage(dataPage.appendColumn(lineage.build()))
        }
    }

    private fun dataOnlyPage(page: Page, positions: IntArray, count: Int): Page {
        val blocks = Array(dataColumnCount) { channel ->
            page.getBlock(channel).getPositions(positions, 0, count)
        }
        return Page(count, *blocks)
    }

    private fun processDeletes(deletePage: Page) {
        // Delete page has data columns followed by row ID column (last column)
        val rowIdChannel = deletePage.channelCount - 1
        val rowIdBlock: Block = deletePage.getBlock(rowIdChannel)

        var position = 0
        while (position < deletePage.positionCount) {
            val locator = DucklakeMergeRowId.read(rowIdBlock, position)
            sourceFile(locator) // Reject unknown files or out-of-file positions before writing.
            deletesByDataFile.getOrPut(locator.dataFileId, ::DucklakeLongSet).addLong(locator.position)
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
            val deletes = deletesByDataFile.iterator()
            var retained = retainedMemory()
            while (deletes.hasNext()) {
                val (dataFileId, positions) = deletes.next()
                // Puffin can compact these containers in place when there are no prior deletes.
                val positionsBytes = positions.getRetainedSizeInBytes()
                try {
                    val fragment = writeDeleteFile(dataFileId, positions, retained)
                    fragments.add(DucklakeMergeFragment(
                        DucklakeMergeFragment.Kind.DELETE, deleteFragmentCodec.toJson(fragment)).toSlice())
                }
                catch (e: IOException) {
                    throw UncheckedIOException("Failed to write delete file for data file $dataFileId", e)
                }
                deletes.remove()
                retained -= positionsBytes
                reportMemory(retained)
            }

            for (sink in listOfNotNull(insertSink, lineageInsertSink)) {
                fragments.addAll(finishInsertSink(sink))
            }

            reportMemory(0)
            return completedFuture(fragments)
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
    private fun writeDeleteFile(dataFileId: Long, positions: DucklakeLongSet, retained: Long): DucklakeDeleteFragment {
        // The catalog replaces prior delete files atomically, so the new file must retain
        // their positions or rows resurrect. Only newly deleted positions reduce record_count.
        // Legacy global row IDs are rebased to the file-local positions required by DuckLake.
        val range = checkNotNull(filesById[dataFileId]) {
            "No data file range for data file $dataFileId"
        }
        val prior = if (range.existingDeleteFilePaths.isEmpty()) null else DucklakeLongSet().apply {
            for (path in range.existingDeleteFilePaths) addPriorPositions(path, range, this)
        }
        val priorCount = prior?.longCardinality ?: 0L
        val union = prior?.apply { addAll(positions) } ?: positions
        val totalPositions = union.longCardinality
        // A position in both inputs must not reduce the table cardinality twice.
        val newDeleteCount = totalPositions - priorCount
        val retainedWithUnion = retained + (prior?.getRetainedSizeInBytes() ?: 0L)
        reportMemory(retainedWithUnion)

        return if (writeDeletionVectors) {
            writePuffinDeleteFile(dataFileId, union, totalPositions, newDeleteCount, retainedWithUnion)
        }
        else {
            writeParquetDeleteFile(dataFileId, range, union, totalPositions, newDeleteCount, retainedWithUnion)
        }
    }

    /** Fold prior positions into the current snapshot's union; original files retain their historical snapshots. */
    @Throws(IOException::class)
    private fun addPriorPositions(existingPath: String, range: DataFileRange, union: DucklakeLongSet) {
        val prior = if (DucklakeReadSupport.isPuffinPath(existingPath)) {
            DucklakeDeleteFileReader.DeletePositions(
                    DucklakePuffinDeleteReader.readDeletedPositions(fileSystem.newInputFile(toLocation(existingPath))),
                    global = false)
        } else {
            DucklakeDeleteFileReader.readPositions(fileSystem, existingPath, 0L, parquetReaderOptions, fileFormatDataSourceStats)
        }
        // Legacy `row_id` files carry GLOBAL ids → rebase to file-local; spec/puffin are already local.
        val start = if (prior.global) DucklakeRowIdentity.requireStart(range.rowIdStart) else 0L
        if (prior.values.isEmpty()) return
        if (start == 0L && prior.values.lastLong() in 0 until range.recordCount) {
            union.addAll(prior.values)
        } else {
            prior.values.forEachLong { value ->
                val position = Math.subtractExact(value, start)
                if (position !in 0 until range.recordCount) {
                    throw TrinoException(GENERIC_INTERNAL_ERROR, "Prior delete position outside data file: $existingPath")
                }
                union.addLong(position)
            }
        }
    }

    /** Write the union positions as a DuckLake puffin deletion-vector (bare blob) delete file. */
    @Throws(IOException::class)
    private fun writePuffinDeleteFile(
            dataFileId: Long,
            unionPositions: DucklakeLongSet,
            totalPositions: Long,
            newDeleteCount: Long,
            retained: Long): DucklakeDeleteFragment {
        val fileName = "ducklake-delete-" + UUID.randomUUID() + ".puffin"
        val filePath: Location = Location.of(mergeHandle.insertHandle.tableDataPath).appendPath(fileName)
        reportMemory(retained + DucklakePuffinDeleteWriter.OUTPUT_BUFFER_BYTES)
        var trackedStream: AbortableOutputStream? = null
        var completed = false
        val fileSize: Long
        try {
            val stream = AbortableOutputStream(fileSystem.newOutputFile(filePath).create())
            trackedStream = stream
            fileSize = DucklakePuffinDeleteWriter.writeBlob(unionPositions, stream)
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
        return DucklakeDeleteFragment(dataFileId, fileName, totalPositions, fileSize, 0L, newDeleteCount, "puffin")
    }

    @Throws(IOException::class)
    private fun writeParquetDeleteFile(
            dataFileId: Long,
            range: DataFileRange,
            unionPositions: DucklakeLongSet,
            totalPositions: Long,
            newDeleteCount: Long,
            retained: Long): DucklakeDeleteFragment {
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

            writeDeletePages(writer, range.dataFilePath, unionPositions, retained)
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

    @Throws(IOException::class)
    private fun writeDeletePages(writer: ParquetWriter, dataFilePath: String, positions: DucklakeLongSet, retained: Long) {
        val path = writeNativeValue(VARCHAR, Slices.utf8Slice(dataFilePath))
        val iterator = positions.longIterator()
        var remaining = positions.longCardinality
        // Roaring iterates non-negative offsets in ascending order, the order DuckDB requires.
        while (remaining > 0) {
            val count = minOf(remaining, DELETE_PAGE_ROWS.toLong()).toInt()
            val builder = BIGINT.createFixedSizeBlockBuilder(count)
            repeat(count) { BIGINT.writeLong(builder, iterator.next()) }
            val page = Page(RunLengthEncodedBlock.create(path, count), builder.build())
            writer.write(page)
            reportMemory(retained + page.retainedSizeInBytes + writer.retainedBytes)
            remaining -= count
        }
    }

    override fun abort() {
        val firstFailure = try {
            abortChildSinksIfNeeded(null)
        }
        finally {
            deletesByDataFile.clear()
        }
        releaseMemory(firstFailure)
        firstFailure?.let { throw it }
    }

    private fun abortAllOutputsOnFailure(primary: Throwable) {
        try {
            abortChildSinksIfNeeded(primary)
        }
        finally {
            deletesByDataFile.clear()
            releaseMemory(primary)
        }
    }

    private fun releaseMemory(primary: Throwable?) {
        runCatching { reportMemory(0) }.onFailure { failure ->
            if (primary == null) throw failure
            if (primary !== failure) primary.addSuppressed(failure)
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
        private const val DELETE_PAGE_ROWS = 8192
        private val log: Logger = Logger.get(DucklakeMergeSink::class.java)
    }
}
