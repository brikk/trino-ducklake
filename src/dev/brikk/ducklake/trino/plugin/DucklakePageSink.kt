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
        /**
         * Maximum number of simultaneously open partition writers retained by this sink
         * (1..[MAX_CONFIGURABLE_OPEN_PARTITION_WRITERS]). When the cap is reached, the
         * least-recently-used open partition writer is finalized and closed before opening
         * a new one; later pages for an evicted partition roll into a new data file.
         */
        private val maxOpenPartitionWriters: Int = DEFAULT_MAX_OPEN_PARTITION_WRITERS,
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

    // Active open writers: unpartitioned tables keep at most one writer in unpartitionedWriter;
    // partitioned tables keep at most maxOpenPartitionWriters open writers in LRU order.
    // Closed/finished rolled-over or evicted outputs are NOT deleted automatically on later
    // failure (RV-24a finished-output cleanup remains OPEN; left for remove_orphan_files).
    private var unpartitionedWriter: DucklakeFileWriter? = null
    private val activeWriters: LinkedHashMap<PartitionKey, DucklakeFileWriter> = LinkedHashMap(
            minOf(maxOpenPartitionWriters.coerceAtLeast(1), INITIAL_ACTIVE_WRITER_CAPACITY),
            ACTIVE_WRITER_LOAD_FACTOR,
            true)
    private val completedFragments: MutableList<DucklakeWriteFragment> = mutableListOf()
    private var completedFragmentBytes: Long = 0
    private var completedFragmentsRetainedBytes: Long = 0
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

    internal val activeWriterCount: Int
        get() = activeWriters.size + if (unpartitionedWriter != null) 1 else 0

    init {
        require(maxOpenPartitionWriters in 1..MAX_CONFIGURABLE_OPEN_PARTITION_WRITERS) {
            "maxOpenPartitionWriters must be between 1 and $MAX_CONFIGURABLE_OPEN_PARTITION_WRITERS: " +
                    maxOpenPartitionWriters
        }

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
        var total: Long = bufferedRetainedBytes + completedFragmentsRetainedBytes
        unpartitionedWriter?.let { total += it.getRetainedBytes() }
        for (writer in activeWriters.values) {
            total += writer.getRetainedBytes()
        }
        return total
    }

    override fun getCompletedBytes(): Long {
        var total: Long = completedFragmentBytes
        unpartitionedWriter?.let { total += it.getApproximateWrittenBytes() }
        for (writer in activeWriters.values) {
            total += writer.getApproximateWrittenBytes()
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
        // Open the writer lazily — including the successor after a rollover, which leaves
        // unpartitionedWriter null rather than eagerly opening a fresh writer. Eager re-open would
        // emit a zero-row data file (header+footer object + a recordCount=0 catalog row) whenever a
        // rollover lands on the final page and no further write arrives.
        val writer = unpartitionedWriter ?: openNewWriter(mapOf()).also { unpartitionedWriter = it }
        writer.write(page)

        if (writer.getApproximateWrittenBytes() >= targetMaxFileSize) {
            closeUnpartitionedWriter()
        }
    }

    @Throws(IOException::class)
    private fun appendPartitioned(page: Page, partitioner: DucklakePagePartitioner) {
        val writerIndexes = partitioner.partitionPage(page)
        val positionGroups = groupPositionsByBucket(writerIndexes, page.positionCount)
        val partitionBuckets = positionGroups.map { positions ->
            val representativePosition = positions?.get(0) ?: 0
            val partitionValues = partitioner.getPartitionValues(page, representativePosition)
            PartitionBucket(PartitionKey(partitionValues), partitionValues, positions)
        }

        if (partitionBuckets.size == 1) {
            writePartitionBucket(page, partitionBuckets[0])
            return
        }

        // Write partitions that already have an open writer first so they are promoted in LRU
        // order and are not evicted by newly arriving partitions from the same page.
        val written = BooleanArray(partitionBuckets.size)
        for (i in partitionBuckets.indices) {
            val bucket = partitionBuckets[i]
            if (activeWriters.containsKey(bucket.key)) {
                writePartitionBucket(page, bucket)
                written[i] = true
            }
        }
        for (i in partitionBuckets.indices) {
            if (!written[i]) {
                writePartitionBucket(page, partitionBuckets[i])
            }
        }
    }

    @Throws(IOException::class)
    private fun writePartitionBucket(page: Page, bucket: PartitionBucket) {
        var writer = activeWriters[bucket.key]
        if (writer == null) {
            ensureActiveWriterCapacity()
            writer = openNewWriter(bucket.partitionValues)
            activeWriters[bucket.key] = writer
        }

        val partitionPage = bucket.positions?.let { positions ->
            page.getPositions(positions, 0, positions.size)
        } ?: page
        writer.write(partitionPage)

        // Rotate if over target size. Remove from activeWriters and re-open lazily on the next
        // page that routes to this partition — opening the successor eagerly here would emit a
        // zero-row data file if no further page lands on this partition.
        if (writer.getApproximateWrittenBytes() >= targetMaxFileSize) {
            closeActiveWriter(bucket.key)
        }
    }

    @Throws(IOException::class)
    private fun ensureActiveWriterCapacity() {
        while (activeWriters.size >= maxOpenPartitionWriters) {
            val oldestKey = activeWriters.keys.iterator().next()
            closeActiveWriter(oldestKey)
        }
    }

    /**
     * Groups row positions `[0, positionCount)` by page-local bucket index using arrays strictly
     * bounded by [positionCount], never by historical partition cardinality. Returns a single-item
     * list containing `null` when all rows belong to one partition (avoiding `page.getPositions`).
     */
    private fun groupPositionsByBucket(writerIndexes: IntArray, positionCount: Int): List<IntArray?> {
        var minIndex = Int.MAX_VALUE
        var maxIndex = Int.MIN_VALUE
        for (position in 0 until positionCount) {
            val index = writerIndexes[position]
            if (index < minIndex) {
                minIndex = index
            }
            if (index > maxIndex) {
                maxIndex = index
            }
        }

        if (minIndex == maxIndex) {
            return listOf(null)
        }

        if (minIndex >= 0 && maxIndex < positionCount) {
            return groupDensePositions(writerIndexes, positionCount, maxIndex + 1)
        }

        // Defensive fallback for custom/sparse PageIndexer outputs: remap into [0, distinctCount)
        // with space bounded strictly by positionCount.
        val remapped = IntArray(positionCount)
        val denseByRaw = LinkedHashMap<Int, Int>()
        for (position in 0 until positionCount) {
            val raw = writerIndexes[position]
            val dense = denseByRaw.getOrPut(raw) { denseByRaw.size }
            remapped[position] = dense
        }
        return groupDensePositions(remapped, positionCount, denseByRaw.size)
    }

    private fun groupDensePositions(bucketIds: IntArray, positionCount: Int, bucketSpace: Int): List<IntArray?> {
        val counts = IntArray(bucketSpace)
        var distinctCount = 0
        for (position in 0 until positionCount) {
            val bucket = bucketIds[position]
            if (counts[bucket] == 0) {
                distinctCount++
            }
            counts[bucket]++
        }
        if (distinctCount == 1) {
            return listOf(null)
        }

        val orderedBuckets = IntArray(distinctCount)
        val positionsByBucket = arrayOfNulls<IntArray>(bucketSpace)
        var seen = 0
        for (position in 0 until positionCount) {
            val bucket = bucketIds[position]
            if (positionsByBucket[bucket] == null) {
                orderedBuckets[seen++] = bucket
                positionsByBucket[bucket] = IntArray(counts[bucket])
            }
        }
        val fillOffsets = IntArray(bucketSpace)
        for (position in 0 until positionCount) {
            val bucket = bucketIds[position]
            val positions = checkNotNull(positionsByBucket[bucket]) {
                "Missing position bucket for partition group $bucket"
            }
            positions[fillOffsets[bucket]++] = position
        }
        return List(distinctCount) { index ->
            checkNotNull(positionsByBucket[orderedBuckets[index]])
        }
    }

    override fun finish(): CompletableFuture<Collection<Slice>> {
        var succeeded = false
        try {
            if (sortingActive && bufferedPages.isNotEmpty()) {
                writeSortedBuffer()
            }
            closeUnpartitionedWriter()
            while (activeWriters.isNotEmpty()) {
                val oldestKey = activeWriters.keys.iterator().next()
                closeActiveWriter(oldestKey)
            }
            val fragments: List<Slice> = completedFragments.map { fragment ->
                Slices.wrappedBuffer(*fragmentCodec.toJsonBytes(fragment))
            }
            completedFragments.clear()
            completedFragmentsRetainedBytes = 0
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
        unpartitionedWriter?.let { writer ->
            unpartitionedWriter = null
            abortWriter(writer)
        }
        val iterator = activeWriters.values.iterator()
        while (iterator.hasNext()) {
            val writer = iterator.next()
            iterator.remove()
            abortWriter(writer)
        }
        completedFragments.clear()
        completedFragmentsRetainedBytes = 0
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
    private fun closeUnpartitionedWriter() {
        val writer = unpartitionedWriter ?: return
        unpartitionedWriter = null
        finalizeWriter(writer)
    }

    @Throws(IOException::class)
    private fun closeActiveWriter(key: PartitionKey) {
        val writer = activeWriters.remove(key) ?: return
        finalizeWriter(writer)
    }

    @Throws(IOException::class)
    private fun finalizeWriter(writer: DucklakeFileWriter) {
        var succeeded = false
        try {
            val fragment = writer.finishAndBuildFragment()
            completedFragments.add(fragment)
            completedFragmentBytes += fragment.fileSizeBytes
            completedFragmentsRetainedBytes += estimateFragmentRetainedBytes(fragment)
            succeeded = true
        }
        finally {
            if (!succeeded) {
                abortWriter(writer)
            }
        }
    }

    private fun estimateFragmentRetainedBytes(fragment: DucklakeWriteFragment): Long {
        var bytes = FRAGMENT_BASE_RETAINED_BYTES +
                2L * (fragment.path.length + fragment.fileFormat.length)
        for (stat in fragment.columnStats) {
            bytes += STAT_BASE_RETAINED_BYTES +
                    2L * ((stat.minValue?.length ?: 0) + (stat.maxValue?.length ?: 0))
        }
        for ((_, value) in fragment.partitionValues) {
            bytes += PARTITION_ENTRY_RETAINED_BYTES + 2L * (value?.length ?: 0)
        }
        return bytes
    }

    private data class PartitionKey(val values: Map<Int, String?>)

    private class PartitionBucket(
            val key: PartitionKey,
            val partitionValues: Map<Int, String?>,
            val positions: IntArray?,
    )

    companion object {
        private val log: Logger = Logger.get(DucklakePageSink::class.java)

        /** Default cap on simultaneously open partition writers per page sink. */
        const val DEFAULT_MAX_OPEN_PARTITION_WRITERS: Int = 64

        /** Upper bound on `ducklake.write.max-open-partition-writers`. */
        const val MAX_CONFIGURABLE_OPEN_PARTITION_WRITERS: Int = 1024

        private const val INITIAL_ACTIVE_WRITER_CAPACITY: Int = 16
        private const val ACTIVE_WRITER_LOAD_FACTOR: Float = 0.75f
        private const val FRAGMENT_BASE_RETAINED_BYTES: Long = 256L
        private const val STAT_BASE_RETAINED_BYTES: Long = 128L
        private const val PARTITION_ENTRY_RETAINED_BYTES: Long = 64L

        /** Embedded row-lineage column name (readers match by field-id; the name is convention). */
        const val LINEAGE_COLUMN_NAME: String = "_ducklake_internal_row_id"
    }
}
