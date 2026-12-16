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

import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeFileColumnStats
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.FORMAT_PARQUET
import io.airlift.log.Logger
import io.airlift.slice.DynamicSliceOutput
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.parquet.writer.ParquetWriter
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.TrinoException
import io.trino.spi.block.Block
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.RealType.REAL
import org.apache.parquet.format.FileMetaData
import org.apache.parquet.format.Util
import org.apache.parquet.schema.MessageType
import java.io.IOException
import java.io.OutputStream
import java.lang.Float.intBitsToFloat

/**
 * Thrift length of the Parquet footer (excluding the 8-byte trailer), which the catalog records
 * as `footer_size`. [ParquetWriter.close] computes this but keeps it private, so it is
 * re-serialized once per closed file.
 */
internal fun parquetFooterSize(fileMetaData: FileMetaData, what: String): Long =
    try {
        val footerOutput = DynamicSliceOutput(40)
        Util.writeFileMetaData(fileMetaData, footerOutput)
        footerOutput.size().toLong()
    }
    catch (e: IOException) {
        throw TrinoException(GENERIC_INTERNAL_ERROR, "Failed to serialize $what Parquet footer", e)
    }

/**
 * Best-effort abort for an unfinished Parquet output (stream-open, constructor, write, or abort
 * before finalization).
 *
 * Calls `outputStream.abort()` FIRST — BEFORE `parquetWriter.close()` — so that on Trino 484
 * `TrinoOutputStream.abort()` discards the upload / deletes the local file before `ParquetWriter`
 * can flush a footer and call `close()`. Because [AbortableOutputStream] marks itself `terminated`,
 * the subsequent `parquetWriter.close()` releases Parquet writer buffers cleanly without writing
 * to or closing the delegate stream.
 *
 * On Trino 483 (`TrinoOutputStream.abort()` unavailable), `outputStream.abort()` closes the stream
 * to release descriptors/memory and fails closed without deleting storage objects (left for
 * operator reconciliation).
 */
internal fun abortUnfinishedParquetOutput(
        parquetWriter: ParquetWriter?,
        outputStream: AbortableOutputStream?,
        location: Location,
        log: Logger) {
    if (outputStream != null) {
        runCatching { outputStream.abort() }.onFailure { failure ->
            log.warn(failure, "Failed to abort Parquet output stream for %s", location)
        }
    }
    parquetWriter?.let { raw ->
        runCatching { raw.close() }.onFailure { failure ->
            log.warn(failure, "Failed to release Parquet writer resources for %s", location)
        }
    }
}

/**
 * [DucklakeFileWriter] that delegates to Trino's [ParquetWriter], streaming
 * directly to the destination via [TrinoOutputFile] (no local staging).
 */
class ParquetFileWriter(
    private val parquetWriter: ParquetWriter,
    private val outputStream: OutputStream,
    @Suppress("UNUSED_PARAMETER") fileSystem: TrinoFileSystem,
    private val location: Location,
    private val relativePath: String,
    partitionValues: Map<Int, String?>,
    partitionId: Long?,
    columns: List<DucklakeColumnHandle>,
    allCatalogColumns: List<DucklakeColumn>,
    private val parquetSchema: MessageType)
        : DucklakeFileWriter {
    private val partitionValues: MutableMap<Int, String?> = partitionValues.toMutableMap()
    private var partitionId: Long? = partitionId

    /** Clears preserved partition metadata when row-level verification detects a mismatch. */
    internal fun clearPartitionMetadata() {
        partitionValues.clear()
        partitionId = null
    }
    private val columnTypes = columns.map { it.columnType }
    private val leafStatsTargets: List<LeafStatsTarget> =
        DucklakeStatsLeafProjector.projectFromCatalogTree(columns, allCatalogColumns)

    // Parquet footer stats carry min/max but NOT a NaN flag, and NaN is excluded from min/max —
    // so DuckLake would prune a NaN-bearing file. We observe values as they stream through to set
    // contains_nan for TOP-LEVEL REAL/DOUBLE columns (keyed by field_id == top-level columnId).
    // Nested float leaves (struct/array/map) are not scanned here — a documented follow-up.
    private val floatChannels: List<FloatChannel> = columns.withIndex()
        .filter { (_, c) -> c.columnType == REAL || c.columnType == DOUBLE }
        .map { (idx, c) -> FloatChannel(idx, c.columnId, c.columnType == REAL) }
    private val nanColumnIds: MutableSet<Long> = mutableSetOf()
    private var writerClosed: Boolean = false
    private var streamTerminated: Boolean = false
    private var aborted: Boolean = false

    private data class FloatChannel(val channel: Int, val columnId: Long, val isReal: Boolean)

    @Throws(IOException::class)
    override fun write(page: Page) {
        recordNaNs(page)
        parquetWriter.write(DucklakeJsonSupport.toParquetPage(page, columnTypes))
    }

    private fun recordNaNs(page: Page) {
        for (fc in floatChannels) {
            if (fc.columnId in nanColumnIds) {
                continue // already known to contain NaN — no need to keep scanning this column
            }
            if (blockContainsNaN(page.getBlock(fc.channel), fc.isReal)) {
                nanColumnIds.add(fc.columnId)
            }
        }
    }

    private fun blockContainsNaN(block: Block, isReal: Boolean): Boolean {
        for (position in 0 until block.positionCount) {
            if (block.isNull(position)) {
                continue
            }
            val isNan = if (isReal) {
                intBitsToFloat(REAL.getInt(block, position)).isNaN()
            }
            else {
                DOUBLE.getDouble(block, position).isNaN()
            }
            if (isNan) {
                return true
            }
        }
        return false
    }

    override fun getApproximateWrittenBytes(): Long {
        return parquetWriter.estimatedWrittenBytes
    }

    override fun getRetainedBytes(): Long {
        return parquetWriter.retainedBytes
    }

    @Throws(IOException::class)
    override fun finishAndBuildFragment(): DucklakeWriteFragment {
        try {
            parquetWriter.close()
        }
        finally {
            writerClosed = true
            streamTerminated = true
        }

        val fileMetaData: FileMetaData = parquetWriter.fileMetaData
        val recordCount = fileMetaData.num_rows
        val fileSize = parquetWriter.estimatedWrittenBytes

        val footerSize = parquetFooterSize(fileMetaData, "data file")

        val extracted: List<DucklakeFileColumnStats> =
                DucklakeStatsExtractor.extractStats(fileMetaData, leafStatsTargets, parquetSchema)
        // Footer min/max can't express NaN, so the extractor conservatively marks float leaves
        // with possible non-null values as contains_nan = true. We DID observe every value of
        // the top-level REAL/DOUBLE columns as they streamed through, so for those we can refine
        // to exact TRUE or FALSE. Nested float leaves keep the extractor's conservative flag —
        // never claim "no NaN" for values we did not look at (DuckDB prunes on that claim).
        val scannedFloatColumnIds: Set<Long> = floatChannels.map { it.columnId }.toSet()
        val columnStats: List<DucklakeFileColumnStats> = extracted.map { stat ->
            when {
                stat.columnId in nanColumnIds -> stat.copy(containsNan = true)
                stat.columnId in scannedFloatColumnIds -> stat.copy(containsNan = false)
                else -> stat
            }
        }

        return DucklakeWriteFragment(
                relativePath,
                FORMAT_PARQUET,
                fileSize,
                footerSize,
                recordCount,
                columnStats,
                partitionValues,
                partitionId)
    }

    override fun abort() {
        if (aborted) {
            return
        }
        aborted = true
        // Abort the underlying output stream BEFORE ParquetWriter.close() so Trino 484's
        // TrinoOutputStream.abort() discards unfinished uploads / deletes local partial files
        // before ParquetWriter can flush a footer and close/publish the object.
        if (!streamTerminated) {
            streamTerminated = true
            runCatching {
                if (outputStream is AbortableOutputStream) {
                    outputStream.abort()
                }
                else {
                    DucklakeTrinoApi.abortOutputStream(outputStream)
                }
            }.onFailure { failure ->
                log.warn(failure, "Failed to abort Parquet output stream for %s", location)
            }
        }
        if (!writerClosed) {
            writerClosed = true
            runCatching { parquetWriter.close() }.onFailure { failure ->
                log.warn(failure, "Failed to release Parquet writer resources for %s", location)
            }
        }
    }

    private companion object {
        private val log: Logger = Logger.get(ParquetFileWriter::class.java)
    }
}
