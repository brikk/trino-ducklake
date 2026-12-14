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

import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.FORMAT_PARQUET
import io.airlift.json.JsonCodec
import io.airlift.log.Logger
import io.airlift.slice.Slice
import io.airlift.slice.Slices
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.hive.parquet.ParquetWriterConfig
import io.trino.spi.Page
import io.trino.spi.PageIndexerFactory
import io.trino.spi.PageSorter
import io.trino.spi.StandardErrorCode
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorPageSink
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.Type
import org.apache.parquet.format.CompressionCodec
import org.apache.parquet.schema.MessageType
import java.io.IOException
import java.io.OutputStream
import java.io.UncheckedIOException
import java.util.Optional
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletableFuture.completedFuture

class DucklakePageSink(
        private val handle: DucklakeWritableTableHandle,
        private val fileSystem: TrinoFileSystem,
        private val fragmentCodec: JsonCodec<DucklakeWriteFragment>,
        parquetWriterConfig: ParquetWriterConfig,
        private val trinoVersion: String,
        pageIndexerFactory: PageIndexerFactory,
        /**
         * Trino's in-memory sorter, used ONLY when [DucklakeWritableTableHandle.sortColumns] is
         * non-empty (gated to parquet + unpartitioned + resolvable sort spec in
         * [DucklakeMetadata]).
         */
        private val pageSorter: PageSorter,
        /**
         * Lineage-preserving mode (UPDATE/MERGE rewrites): every page appended to
         * this sink carries ONE extra trailing BIGINT channel holding each row's
         * ORIGINAL DuckLake rowid, written as the embedded
         * `_ducklake_internal_row_id` column (parquet field-id 2147483540 —
         * DuckDB's MultiFileReader::ROW_ID_FIELD_ID). The column is annotated in
         * the parquet schema but is NOT a catalog column: it stays out of stats
         * (leaf targets come from the catalog tree) and out of the fragment's
         * columnStats, matching upstream. Parquet format only.
         */
        private val writeRowLineage: Boolean = false,
) : ConnectorPageSink {
    private val writerOptions: ParquetWriterOptions = ParquetWriterOptions.builder()
            .setMaxBlockSize(parquetWriterConfig.rowGroupSize)
            .setMaxPageSize(parquetWriterConfig.pageSize)
            .setMaxPageValueCount(parquetWriterConfig.pageValueCount)
            .setBatchSize(parquetWriterConfig.batchSize)
            .build()
    private val targetMaxFileSize: Long
    private val fileFormat: String = handle.fileFormat

    private val columnTypes: List<Type>
    private val columnNames: List<String>
    private val messageType: MessageType
    private val primitiveTypes: Map<List<String>, Type>
    private val unsignedRangeChecker: DucklakeUnsignedRangeChecker
    private val dateRangeChecker: DucklakeDateRangeChecker

    private val partitioner: DucklakePagePartitioner?

    // Writers: for unpartitioned tables, only index 0 is used.
    // For partitioned tables, one writer per unique partition combination.
    // Closed/finished rolled-over outputs are NOT deleted automatically on later failure (RV-24a
    // finished-output cleanup remains OPEN; left for remove_orphan_files).
    private val writers: MutableList<DucklakeFileWriter?> = mutableListOf()
    private val completedFragments: MutableList<DucklakeWriteFragment> = mutableListOf()
    internal var parquetWriterFactory: (OutputStream, MessageType, Map<List<String>, Type>) -> ParquetWriter =
        { outputStream, schema, primitives ->
            ParquetWriter(
                    outputStream,
                    schema,
                    primitives,
                    writerOptions,
                    CompressionCodec.ZSTD,
                    trinoVersion,
                    Optional.empty(),
                    Optional.empty())
        }

    // Sorted writes buffer the whole INSERT without a local bound; getMemoryUsage() reports it
    // to the engine. Only unpartitioned Parquet tables with a resolvable sort spec use this path.
    private val sortColumns: List<DucklakeSortColumn> = handle.sortColumns
    private val sortingActive: Boolean
    private val sortTypes: List<Type>
    private val bufferedPages: MutableList<Page> = mutableListOf()
    private var bufferedRetainedBytes: Long = 0

    init {

        // Parquet rollover threshold targets compressed on-disk row-group size.
        this.targetMaxFileSize = parquetWriterConfig.rowGroupSize.toBytes()

        this.columnTypes = handle.columns.map(DucklakeColumnHandle::columnType)
        this.columnNames = handle.columns.map(DucklakeColumnHandle::columnName)
        this.unsignedRangeChecker = DucklakeUnsignedRangeChecker.build(
                handle.columns, handle.allCatalogColumns)
        this.dateRangeChecker = DucklakeDateRangeChecker.build(handle.columns)

        require(!writeRowLineage || FORMAT_PARQUET.equals(fileFormat, ignoreCase = true)) {
            "writeRowLineage is parquet-only (fileFormat=$fileFormat)"
        }

        if (FORMAT_PARQUET.equals(fileFormat, ignoreCase = true)) {
            // Lineage mode appends the synthetic rowid column LAST so all
            // catalog-derived leaf stats indexes stay valid.
            val writeSchema = DucklakeParquetWriteSchema(
                    if (writeRowLineage) columnTypes + BIGINT else columnTypes,
                    if (writeRowLineage) columnNames + LINEAGE_COLUMN_NAME else columnNames)
            this.primitiveTypes = writeSchema.primitiveTypes
            this.messageType = DucklakeParquetSchemaBuilder.buildMessageType(
                    handle.columns,
                    handle.allCatalogColumns,
                    writeSchema.messageType,
                    if (writeRowLineage) {
                        mapOf(LINEAGE_COLUMN_NAME to DucklakeDeleteFileReader.ROW_ID_PARQUET_FIELD_ID.toLong())
                    } else {
                        emptyMap()
                    }
            )
        }
        else {
            throw TrinoException(StandardErrorCode.NOT_SUPPORTED, "Unsupported data file format: $fileFormat")
        }

        if (handle.partitionSpec.isPresent) {
            this.partitioner = DucklakePagePartitioner(
                    pageIndexerFactory,
                    handle.partitionSpec.get(),
                    handle.columns,
                    handle.temporalPartitionEncoding,
                    handle.allCatalogColumns.associate { it.columnId to it.columnType })
        }
        else {
            this.partitioner = null
        }

        this.sortingActive = sortColumns.isNotEmpty() &&
                partitioner == null &&
                FORMAT_PARQUET.equals(fileFormat, ignoreCase = true)
        // Channel types the PageSorter sees. Mirrors the parquet writer's channel layout: the
        // catalog columns, plus the trailing synthetic rowid channel in lineage mode. Sort
        // channels only ever index the leading catalog columns, so the extra channel simply
        // rides along with each sorted row.
        this.sortTypes = if (writeRowLineage) columnTypes + BIGINT else columnTypes
    }

    override fun getMemoryUsage(): Long {
        var total: Long = bufferedRetainedBytes
        for (writer in writers) {
            if (writer != null) {
                total += writer.getRetainedBytes()
            }
        }
        return total
    }

    override fun getCompletedBytes(): Long {
        var total: Long = 0
        for (fragment in completedFragments) {
            total += fragment.fileSizeBytes
        }
        for (writer in writers) {
            if (writer != null) {
                total += writer.getApproximateWrittenBytes()
            }
        }
        return total
    }

    override fun appendPage(page: Page): CompletableFuture<*> {
        if (page.positionCount == 0) {
            return ConnectorPageSink.NOT_BLOCKED
        }

        // Validate unsigned column ranges *before* any bytes hit the Parquet writer — once
        // the writer has consumed the page, the offending value is already encoded in a
        // row-group buffer and throwing here would leave a half-written file behind. The
        // checker is a no-op (zero per-page overhead) when the table has no unsigned
        // columns, which is the common case.
        unsignedRangeChecker.validate(page)
        dateRangeChecker.validate(page)

        if (sortingActive) {
            // Buffer for the finish()-time global sort. The engine hands the sink fully
            // materialized pages, so retaining the reference is safe; PageSorter copies the
            // rows into its own index when we sort.
            bufferedPages.add(page)
            bufferedRetainedBytes += page.retainedSizeInBytes
            return ConnectorPageSink.NOT_BLOCKED
        }

        try {
            if (partitioner == null) {
                appendUnpartitioned(page)
            }
            else {
                appendPartitioned(page, partitioner)
            }
        }
        catch (e: IOException) {
            throw UncheckedIOException("Failed to write page", e)
        }

        return ConnectorPageSink.NOT_BLOCKED
    }

    @Throws(IOException::class)
    private fun appendUnpartitioned(page: Page) {
        // Open the writer lazily — including the successor after a rollover, which leaves slot 0
        // null rather than eagerly opening a fresh writer. Eager re-open would emit a zero-row
        // data file (header+footer object + a recordCount=0 catalog row) whenever a rollover
        // lands on the final page and no further write arrives.
        var writer = writers.firstOrNull()
        if (writer == null) {
            writer = openNewWriter(mapOf())
            if (writers.isEmpty()) {
                writers.add(writer)
            }
            else {
                writers[0] = writer
            }
        }
        writer.write(page)

        if (writer.getApproximateWrittenBytes() >= targetMaxFileSize) {
            closeWriter(0)
        }
    }

    @Throws(IOException::class)
    private fun appendPartitioned(page: Page, partitioner: DucklakePagePartitioner) {
        val writerIndexes = partitioner.partitionPage(page)
        val maxIndex = partitioner.getMaxIndex()
        val positionCount = page.positionCount

        while (writers.size <= maxIndex) {
            writers.add(null)
        }

        // Primitive buckets avoid per-row boxing; filling in position order keeps each bucket ascending.
        val counts = IntArray(maxIndex + 1)
        for (position in 0 until positionCount) {
            counts[writerIndexes[position]]++
        }
        val positionsByWriter = arrayOfNulls<IntArray>(maxIndex + 1)
        for (writerIndex in 0..maxIndex) {
            if (counts[writerIndex] > 0) {
                positionsByWriter[writerIndex] = IntArray(counts[writerIndex])
            }
        }
        val fillOffsets = IntArray(maxIndex + 1)
        for (position in 0 until positionCount) {
            val writerIndex = writerIndexes[position]
            val positions = checkNotNull(positionsByWriter[writerIndex]) {
                "Missing position bucket for writer $writerIndex"
            }
            positions[fillOffsets[writerIndex]++] = position
        }

        for (writerIndex in 0..maxIndex) {
            val posArray = positionsByWriter[writerIndex] ?: continue

            var writer = writers[writerIndex]
            if (writer == null) {
                val partitionValues = partitioner.getPartitionValues(page, posArray[0])
                writer = openNewWriter(partitionValues)
                writers[writerIndex] = writer
            }

            val partitionPage = page.getPositions(posArray, 0, posArray.size)
            writer.write(partitionPage)

            // Rotate if over target size. Leave the slot null and re-open lazily on the next
            // page that routes to this partition — opening the successor eagerly here would
            // emit a zero-row data file if no further page lands on this writer, and would
            // recompute this partition's (page-invariant) values a second time.
            if (writer.getApproximateWrittenBytes() >= targetMaxFileSize) {
                closeWriter(writerIndex)
            }
        }
    }

    override fun finish(): CompletableFuture<Collection<Slice>> {
        var succeeded = false
        try {
            if (sortingActive && bufferedPages.isNotEmpty()) {
                writeSortedBuffer()
            }
            for (i in writers.indices) {
                if (writers[i] != null) {
                    closeWriter(i)
                }
            }
            val fragments: List<Slice> = completedFragments.map { fragment ->
                Slices.wrappedBuffer(*fragmentCodec.toJsonBytes(fragment))
            }
            succeeded = true
            return completedFuture(fragments)
        }
        catch (e: IOException) {
            throw UncheckedIOException("Failed to close writer", e)
        }
        finally {
            if (!succeeded) {
                runCatching { abort() }.onFailure { failure ->
                    log.warn(failure, "Failed to abort page sink after finish failure")
                }
            }
        }
    }

    /**
     * Sort the buffered pages globally by the resolved prefix and replay them through the normal
     * unpartitioned write path (which handles lazy writer open and size-based rollover). Writing
     * in sorted order means each emitted file is internally sorted AND files are emitted
     * smallest-first, so the whole INSERT is globally sorted even if it rolls over to several
     * files. Only reached when sorting is active (parquet, unpartitioned).
     */
    @Throws(IOException::class)
    private fun writeSortedBuffer() {
        val totalPositions: Long = bufferedPages.sumOf { it.positionCount.toLong() }
        val expectedPositions: Int = totalPositions.coerceAtMost(Int.MAX_VALUE.toLong()).toInt()
        val sortChannels: List<Int> = sortColumns.map { it.channel }
        val sortOrders: List<io.trino.spi.connector.SortOrder> = sortColumns.map { it.sortOrder }
        val sorted: Iterator<Page> = pageSorter.sort(
                sortTypes,
                bufferedPages,
                sortChannels,
                sortOrders,
                expectedPositions)
        // Release the input buffer's accounting up front; the sorter has taken ownership of the
        // rows and the sorted output is streamed page-by-page below.
        bufferedPages.clear()
        bufferedRetainedBytes = 0
        while (sorted.hasNext()) {
            appendUnpartitioned(sorted.next())
        }
    }

    override fun abort() {
        for (writer in writers) {
            if (writer != null) {
                abortWriter(writer)
            }
        }
        writers.clear()
        bufferedPages.clear()
        bufferedRetainedBytes = 0
    }

    private fun abortWriter(writer: DucklakeFileWriter) {
        try {
            writer.abort()
        }
        catch (e: RuntimeException) {
            // A failed writer must not prevent aborting the remaining open writers.
            log.warn(e, "Failed to abort writer")
        }
    }

    @Throws(IOException::class)
    private fun openNewWriter(partitionValues: Map<Int, String?>):DucklakeFileWriter {
        if (FORMAT_PARQUET.equals(fileFormat, ignoreCase = true)) {
            return openParquetWriter(partitionValues)
        }
        throw TrinoException(StandardErrorCode.NOT_SUPPORTED, "Unsupported data file format: $fileFormat")
    }

    @Throws(IOException::class)
    private fun openParquetWriter(partitionValues: Map<Int, String?>):ParquetFileWriter {
        val fileName = "ducklake-${UUID.randomUUID()}.parquet"
        val relativePath = buildRelativePath(partitionValues, fileName)

        val filePath = Location.of(handle.tableDataPath).appendPath(relativePath)
        var trackedStream: AbortableOutputStream? = null
        var parquetWriter: ParquetWriter? = null
        var fileWriter: ParquetFileWriter? = null
        try {
            val outputFile = fileSystem.newOutputFile(filePath)
            val stream = AbortableOutputStream(outputFile.create())
            trackedStream = stream

            val rawWriter = parquetWriterFactory(stream, messageType, primitiveTypes)
            parquetWriter = rawWriter

            val partitionId = partitioner?.getPartitionId()
            val writer = ParquetFileWriter(
                    rawWriter, stream, fileSystem, filePath, relativePath, partitionValues, partitionId,
                    handle.columns, handle.allCatalogColumns, messageType)
            fileWriter = writer
            return writer
        }
        finally {
            if (fileWriter == null) {
                abortUnfinishedParquetOutput(parquetWriter, trackedStream, filePath, log)
            }
        }
    }

    private fun buildRelativePath(partitionValues: Map<Int, String?>, fileName: String): String {
        if (partitionValues.isEmpty()) {
            return fileName
        }
        val pathBuilder = StringBuilder()
        val partitioner = checkNotNull(partitioner) { "Partition values require a partitioned table" }
        partitionValues.toSortedMap().forEach { (key, value) ->
            val colName = partitioner.getPartitionColumnName(key)
            // Mirrors DuckLake's HivePartitioning::Escape for both keys and values;
            // the NULL sentinel already consists entirely of unreserved characters.
            val encodedKey = DucklakeHivePartitionCodec.encode(colName)
            val encodedValue = value?.let(DucklakeHivePartitionCodec::encode)
                    ?: DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION
            pathBuilder.append(encodedKey).append("=").append(encodedValue).append("/")
        }
        pathBuilder.append(fileName)
        return pathBuilder.toString()
    }

    @Throws(IOException::class)
    private fun closeWriter(index: Int) {
        val writer = writers[index] ?: return
        completedFragments.add(writer.finishAndBuildFragment())
        writers[index] = null
    }

    companion object {
        private val log: Logger = Logger.get(DucklakePageSink::class.java)

        /** Embedded row-lineage column name (readers match by field-id; the name is convention). */
        const val LINEAGE_COLUMN_NAME: String = "_ducklake_internal_row_id"
    }
}
