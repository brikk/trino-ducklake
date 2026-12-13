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

import com.google.common.collect.ListMultimap
import dev.brikk.ducklake.catalog.ColumnRangePredicate
import dev.brikk.ducklake.catalog.DucklakeDataFile
import io.airlift.log.Logger
import io.airlift.slice.Slice
import io.airlift.units.DataSize
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.TrinoInput
import io.trino.filesystem.cache.CacheFileSystem
import io.trino.filesystem.cache.CacheInputFile
import io.trino.memory.context.AggregatedMemoryContext
import io.trino.parquet.DiskRange
import io.trino.parquet.ParquetDataSource
import io.trino.parquet.ParquetDataSourceId
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.crypto.ParquetCryptoException
import io.trino.parquet.reader.ChunkedInputStream
import io.trino.parquet.reader.MetadataReader
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.security.AccessDeniedException
import io.trino.spi.type.DecimalType
import org.apache.parquet.ParquetRuntimeException
import org.apache.parquet.format.FileMetaData
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import java.io.EOFException
import java.io.IOException
import java.io.UncheckedIOException
import java.math.BigDecimal
import java.util.Locale
import java.util.Optional
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * Policy for coordinator decimal footer inspection. When filesystem caching (`fs.cache.enabled=true`)
 * is enabled, Alluxio may expand cold tail reads to cache pages and defeat actual-byte budgets, so
 * optional footer inspection is disabled and imported decimal exclusions are retained conservatively.
 */
internal data class DucklakeDecimalStatsGuardPolicy(val footerInspectionEnabled: Boolean) {
    companion object {
        fun fromCatalogConfig(catalogConfig: Map<String, String>): DucklakeDecimalStatsGuardPolicy {
            val fsCacheEnabled = catalogConfig["fs.cache.enabled"]?.trim().equals("true", ignoreCase = true)
            return DucklakeDecimalStatsGuardPolicy(footerInspectionEnabled = !fsCacheEnabled)
        }
    }
}

/**
 * Compatibility guard for coordinator catalog-stats pruning on `DECIMAL` columns of `add_files`
 * imported files (`mappingId != null`).
 *
 * Pre-RV-20b `add_files` decoded imported Parquet `DECIMAL` statistics with the target column's
 * scale instead of the physical Parquet `DecimalLogicalTypeAnnotation.scale`, which can persist
 * shifted bounds (e.g. `1.2345` for physical `DECIMAL(10, 2)` value `123.45` imported into
 * `DECIMAL(12, 4)`). Before trusting a catalog exclusion of an imported file on a `DECIMAL`
 * predicate, this guard performs a bounded, uncached, footer-only tail read:
 *  - skips footer inspection (zero I/O, conservative retain) whenever filesystem caching is enabled
 *    ([footerInspectionEnabled] is false, or [CacheFileSystem]/[CacheInputFile] is detected), because
 *    page-based caches can expand cold tail reads beyond byte caps;
 *  - uses a streaming [BoundedFooterParquetDataSource] over [TrinoInput] (never whole-file
 *    buffering) that enforces both per-file (4 MiB) and query-shared cumulative (16 MiB / 64 files)
 *    caps atomically BEFORE every actual read and retry, throwing [EOFException] on short/truncated
 *    tails before slicing;
 *  - validates row-group statistics through [DucklakeStatsExtractor.extractStats] using the
 *    physical decimal scale and required-leaf contradiction checks, so matching rows are never
 *    excluded while genuinely disjoint files still prune;
 *  - if the leaf is non-decimal/missing/contradictory/unreadable, the filesystem denies access or
 *    the footer is encrypted, no filesystem/session is available, or the inspection budget is
 *    exhausted, the file is retained conservatively so the worker surfaces any real read error.
 */
internal class DucklakeDecimalStatsGuard(
        private val fileSystemFactory: DucklakeFileSystemFactory?,
        private val pathResolver: DucklakePathResolver,
        private val parquetReaderOptions: ParquetReaderOptions,
        private val fileFormatDataSourceStats: FileFormatDataSourceStats,
        internal val maxInspectedFiles: Int = DEFAULT_MAX_INSPECTED_FILES,
        internal val maxInspectedFooterBytes: Long = DEFAULT_MAX_INSPECTED_FOOTER_BYTES,
        private val maxSingleFooterBytes: Long = MAX_SINGLE_FOOTER_BYTES,
        private val footerInspectionEnabled: Boolean = true) {

    fun newBudget(): SharedBudget = SharedBudget(maxInspectedFiles, maxInspectedFooterBytes)

    fun newSessionForTransaction(
            transactionManager: DucklakeTransactionManager?,
            transaction: io.trino.spi.connector.ConnectorTransactionHandle?,
            connectorSession: ConnectorSession?,
            tableDataPath: String,
            decimalColumns: List<DucklakeColumnHandle>,
            nameMapsByMappingId: Map<Long, Map<Long, String>>): Session {
        val sharedBudget = transactionManager?.decimalStatsGuardBudget(
                transaction,
                connectorSession?.queryId,
                maxInspectedFiles,
                maxInspectedFooterBytes)
                ?: newBudget()
        return newSession(connectorSession, tableDataPath, decimalColumns, nameMapsByMappingId, sharedBudget)
    }

    fun newSession(
            connectorSession: ConnectorSession?,
            tableDataPath: String,
            decimalColumns: List<DucklakeColumnHandle>,
            nameMapsByMappingId: Map<Long, Map<Long, String>>,
            sharedBudget: SharedBudget = newBudget()): Session =
        Session(connectorSession, tableDataPath, decimalColumns, nameMapsByMappingId, sharedBudget)

    /**
     * Thread-safe query/transaction-scoped footer inspection budget shared across all scans in the
     * same query. Owned by [DucklakeTransactionManager] for the lifetime of the transaction.
     */
    internal class SharedBudget(
            private val maxFiles: Int,
            private val maxBytes: Long) {
        private val filesReserved = AtomicInteger(0)
        private val bytesReserved = AtomicLong(0L)

        fun tryReserveFile(): Boolean {
            while (true) {
                val current = filesReserved.get()
                if (current >= maxFiles) {
                    return false
                }
                if (filesReserved.compareAndSet(current, current + 1)) {
                    return true
                }
            }
        }

        fun remainingBytes(): Long = (maxBytes - bytesReserved.get()).coerceAtLeast(0L)

        fun reserveBytes(bytes: Long) {
            if (bytes < 0L) {
                throw FooterBudgetExceededException("Invalid footer read size: $bytes")
            }
            while (true) {
                val current = bytesReserved.get()
                if (bytes > maxBytes - current) {
                    throw FooterBudgetExceededException(
                            "Cumulative footer read budget exceeded: $current + $bytes > $maxBytes")
                }
                if (bytesReserved.compareAndSet(current, current + bytes)) {
                    return
                }
            }
        }
    }

    internal inner class Session(
            private val connectorSession: ConnectorSession?,
            private val tableDataPath: String,
            private val decimalColumns: List<DucklakeColumnHandle>,
            private val nameMapsByMappingId: Map<Long, Map<Long, String>>,
            private val budget: SharedBudget) {
        private var fileSystem: TrinoFileSystem? = null
        private var fileSystemUnavailable = false
        private val verdictsByFileId: MutableMap<Long, Map<Long, Verdict>> = hashMapOf()

        fun canSafelyExclude(
                file: DucklakeDataFile,
                column: DucklakeColumnHandle,
                range: ColumnRangePredicate): Boolean {
            if (file.mappingId == null) {
                return true
            }
            val verdicts = verdictsByFileId[file.dataFileId] ?: inspectFile(file) ?: return false
            return when (val verdict = verdicts[column.columnId]) {
                is Verdict.VerifiedBounds -> rangesDisjoint(range, verdict.minValue, verdict.maxValue)
                Verdict.Unknown, null -> false
            }
        }

        private fun inspectFile(file: DucklakeDataFile): Map<Long, Verdict>? {
            if (!footerInspectionEnabled || fileSystemUnavailable) {
                return null
            }
            val fsFactory = fileSystemFactory ?: return null
            val session = connectorSession ?: return null
            if (!DucklakeSessionProperties.FORMAT_PARQUET.equals(file.fileFormat, ignoreCase = true)) {
                return null
            }
            if (Thread.currentThread().isInterrupted) {
                return null
            }
            val perFileMaxBytes = minOf(parquetReaderOptions.maxFooterReadSize.toBytes(), maxSingleFooterBytes)
            val maxAllowedForFile = minOf(perFileMaxBytes, budget.remainingBytes())
            if (maxAllowedForFile < POST_SCRIPT_SIZE) {
                return null
            }
            if (file.footerSize > 0L && file.footerSize + POST_SCRIPT_SIZE > maxAllowedForFile) {
                return null
            }
            val mappingId = file.mappingId ?: return null
            val nameMap = nameMapsByMappingId[mappingId] ?: return null
            if (!budget.tryReserveFile()) {
                return null
            }

            var dataSource: BoundedFooterParquetDataSource? = null
            var resolvedPath = file.path
            try {
                resolvedPath = pathResolver.resolveFilePath(file.path, file.pathIsRelative, tableDataPath)
                val fs = fileSystem ?: openFileSystem(fsFactory, session) ?: return null
                val inputFile = fs.newInputFile(DucklakeReadSupport.toLocation(resolvedPath))
                if (inputFile is CacheInputFile) {
                    verdictsByFileId[file.dataFileId] = emptyMap()
                    return null
                }
                val fileSize = if (file.fileSizeBytes > 0L) file.fileSizeBytes else inputFile.length()
                if (fileSize < MIN_PARQUET_FILE_SIZE) {
                    verdictsByFileId[file.dataFileId] = emptyMap()
                    return null
                }
                val initialReadBytes = initialFooterReadBytes(file.footerSize, fileSize, maxAllowedForFile)
                if (initialReadBytes < POST_SCRIPT_SIZE) {
                    return null
                }
                dataSource = BoundedFooterParquetDataSource(
                        ParquetDataSourceId(resolvedPath),
                        inputFile.newInput(),
                        fileSize,
                        perFileMaxBytes,
                        budget,
                        fileFormatDataSourceStats)
                val parquetMetadata = MetadataReader.readFooter(
                        dataSource,
                        DataSize.ofBytes(initialReadBytes),
                        Optional.of(DataSize.ofBytes(maxAllowedForFile)),
                        Optional.empty(),
                        Optional.empty())
                val verdicts = evaluateDecimalColumns(
                        parquetMetadata.parquetMetadata,
                        parquetMetadata.fileMetaData.schema,
                        nameMap)
                verdictsByFileId[file.dataFileId] = verdicts
                return verdicts
            }
            catch (e: FooterBudgetExceededException) {
                log.debug(e, "Retaining imported file %s after reaching decimal stats guard byte budget", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: AccessDeniedException) {
                log.debug(e, "Retaining imported file %s after access denied during decimal stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: ParquetCryptoException) {
                log.debug(e, "Retaining imported file %s after encrypted parquet footer during decimal stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: ParquetRuntimeException) {
                log.debug(e, "Retaining imported file %s after parquet footer error during decimal stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: IOException) {
                log.debug(e, "Retaining imported file %s after I/O error during decimal stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: UncheckedIOException) {
                log.debug(e, "Retaining imported file %s after unchecked I/O error during decimal stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: IllegalArgumentException) {
                log.debug(e, "Retaining imported file %s after invalid path or footer during decimal stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            finally {
                try {
                    dataSource?.close()
                }
                catch (ignored: IOException) {
                    log.debug(ignored, "Failed to close footer data source for %s", resolvedPath)
                }
            }
        }

        private fun openFileSystem(fsFactory: DucklakeFileSystemFactory, session: ConnectorSession): TrinoFileSystem? =
            try {
                val created = fsFactory.create(session.identity)
                if (created is CacheFileSystem) {
                    log.debug("Skipping optional decimal footer guard on CacheFileSystem to prevent cache page expansion")
                    fileSystemUnavailable = true
                    null
                }
                else {
                    created.also { fileSystem = it }
                }
            }
            catch (e: AccessDeniedException) {
                log.debug(e, "Retaining imported decimal files after file system access denied during stats guard")
                fileSystemUnavailable = true
                null
            }
            catch (e: IOException) {
                log.debug(e, "Retaining imported decimal files after file system I/O error during stats guard")
                fileSystemUnavailable = true
                null
            }
            catch (e: UncheckedIOException) {
                log.debug(e, "Retaining imported decimal files after file system unchecked I/O error during stats guard")
                fileSystemUnavailable = true
                null
            }
            catch (e: IllegalArgumentException) {
                log.debug(e, "Retaining imported decimal files after file system configuration error during stats guard")
                fileSystemUnavailable = true
                null
            }

        private fun initialFooterReadBytes(footerSizeHint: Long, fileSize: Long, maxAllowedForFile: Long): Long {
            val desired = if (footerSizeHint > 0L) {
                footerSizeHint + POST_SCRIPT_SIZE
            }
            else {
                parquetReaderOptions.footerReadSize.toBytes()
            }
            return minOf(desired, fileSize, maxAllowedForFile)
        }

        private fun evaluateDecimalColumns(
                thriftMetadata: FileMetaData,
                parquetSchema: MessageType,
                nameMap: Map<Long, String>): Map<Long, Verdict> {
            val leavesByName = topLevelPrimitiveLeavesByName(parquetSchema)
            val result = hashMapOf<Long, Verdict>()
            for (column in decimalColumns) {
                val targetType = column.columnType as? DecimalType ?: continue
                val sourceName = nameMap[column.columnId]
                val resolved = sourceName?.let { leavesByName[it.lowercase(Locale.ENGLISH)] }
                result[column.columnId] = if (resolved == null) {
                    Verdict.Unknown
                }
                else {
                    evaluateLeaf(thriftMetadata, parquetSchema, resolved.leaf, resolved.leafIndex, column.columnId, targetType)
                }
            }
            return result
        }
    }

    /**
     * Footer-only streaming [ParquetDataSource] over [TrinoInput]. Never buffers the whole file,
     * enforces both per-file and query-shared cumulative read budgets BEFORE every actual read or
     * retry, and throws [EOFException] on short/truncated reads before any caller slices the buffer.
     */
    internal class BoundedFooterParquetDataSource(
            private val id: ParquetDataSourceId,
            private val input: TrinoInput,
            private val fileSize: Long,
            private val perFileMaxBytes: Long,
            private val budget: SharedBudget,
            private val stats: FileFormatDataSourceStats) : ParquetDataSource {
        private var fileBytesRead = 0L
        private var readTimeNanos = 0L

        override fun getId(): ParquetDataSourceId = id
        override fun getReadBytes(): Long = fileBytesRead
        override fun getReadTimeNanos(): Long = readTimeNanos
        override fun getEstimatedSize(): Long = fileSize

        @Throws(IOException::class)
        override fun readTail(length: Int): Slice {
            if (length <= 0 || fileSize <= 0L) {
                throw FooterBudgetExceededException("Invalid tail read length $length for file size $fileSize")
            }
            val actualLength = minOf(length.toLong(), fileSize).toInt()
            reserveBytes(actualLength.toLong())
            val start = System.nanoTime()
            val slice = input.readTail(actualLength)
            val elapsed = System.nanoTime() - start
            readTimeNanos += elapsed
            stats.readDataBytesPerSecond(slice.length().toLong(), elapsed)
            if (slice.length() < actualLength) {
                throw EOFException(
                        "Truncated tail read for $id: expected $actualLength bytes, got ${slice.length()}")
            }
            return slice
        }

        @Throws(IOException::class)
        override fun readFully(position: Long, length: Int): Slice {
            if (position < 0L || length <= 0) {
                throw FooterBudgetExceededException("Invalid range read ($position, $length)")
            }
            reserveBytes(length.toLong())
            val start = System.nanoTime()
            val slice = input.readFully(position, length)
            val elapsed = System.nanoTime() - start
            readTimeNanos += elapsed
            stats.readDataBytesPerSecond(slice.length().toLong(), elapsed)
            if (slice.length() < length) {
                throw EOFException(
                        "Truncated read for $id at $position: expected $length bytes, got ${slice.length()}")
            }
            return slice
        }

        override fun <K> planRead(
                diskRanges: ListMultimap<K, DiskRange>,
                memoryContext: AggregatedMemoryContext): Map<K, ChunkedInputStream> =
            throw UnsupportedOperationException("Footer-only data source does not support planRead")

        @Throws(IOException::class)
        override fun close() {
            input.close()
        }

        private fun reserveBytes(bytes: Long) {
            if (bytes > perFileMaxBytes - fileBytesRead) {
                throw FooterBudgetExceededException(
                        "Per-file footer read budget exceeded: $fileBytesRead + $bytes > $perFileMaxBytes")
            }
            budget.reserveBytes(bytes)
            fileBytesRead += bytes
        }
    }

    private class FooterBudgetExceededException(message: String) : IOException(message)

    private sealed interface Verdict {
        data class VerifiedBounds(val minValue: BigDecimal, val maxValue: BigDecimal) : Verdict
        data object Unknown : Verdict
    }

    private data class ResolvedLeaf(val leaf: PrimitiveType, val leafIndex: Int)

    internal companion object {
        const val DEFAULT_MAX_INSPECTED_FILES: Int = 64
        const val DEFAULT_MAX_INSPECTED_FOOTER_BYTES: Long = 16L * 1024L * 1024L
        const val MAX_SINGLE_FOOTER_BYTES: Long = 4L * 1024L * 1024L
        private const val POST_SCRIPT_SIZE: Long = 8L
        private const val MIN_PARQUET_FILE_SIZE: Long = 12L
        private val log: Logger = Logger.get(DucklakeDecimalStatsGuard::class.java)

        fun missingExcludedNameMapIds(
                candidateFileIds: Set<Long>,
                matchingFileIds: Set<Long>,
                minBeginSnapshot: Long,
                primaryFileById: Map<Long, DucklakeDataFile>,
                cachedNameMaps: Map<Long, Map<Long, String>>): Set<Long> =
            candidateFileIds.asSequence()
                    .filter { it !in matchingFileIds }
                    .map { primaryFileById.getValue(it) }
                    .filter { it.beginSnapshot >= minBeginSnapshot }
                    .mapNotNull { it.mappingId }
                    .filterTo(linkedSetOf()) { it !in cachedNameMaps }

        private fun evaluateLeaf(
                thriftMetadata: FileMetaData,
                parquetSchema: MessageType,
                leaf: PrimitiveType,
                leafIndex: Int,
                columnId: Long,
                targetType: DecimalType): Verdict {
            if (leaf.logicalTypeAnnotation !is DecimalLogicalTypeAnnotation) {
                return Verdict.Unknown
            }
            val stat = DucklakeStatsExtractor.extractStats(
                    thriftMetadata,
                    listOf(LeafStatsTarget(columnId, targetType, leafIndex)),
                    parquetSchema).single()
            val minVal = stat.minValue?.let(::parseBigDecimalOrNull)
            val maxVal = stat.maxValue?.let(::parseBigDecimalOrNull)
            if (minVal == null || maxVal == null || minVal > maxVal) {
                return Verdict.Unknown
            }
            return Verdict.VerifiedBounds(minVal, maxVal)
        }

        private fun topLevelPrimitiveLeavesByName(schema: MessageType): Map<String, ResolvedLeaf> {
            val result = hashMapOf<String, ResolvedLeaf>()
            var leafIndex = 0
            for (field in schema.fields) {
                if (field.isPrimitive) {
                    result[field.name.lowercase(Locale.ENGLISH)] = ResolvedLeaf(field.asPrimitiveType(), leafIndex)
                    leafIndex++
                }
                else {
                    leafIndex += countPrimitiveLeaves(field)
                }
            }
            return result
        }

        private fun countPrimitiveLeaves(field: org.apache.parquet.schema.Type): Int =
            if (field.isPrimitive) 1
            else field.asGroupType().fields.sumOf(::countPrimitiveLeaves)

        private fun rangesDisjoint(range: ColumnRangePredicate, fileMin: BigDecimal, fileMax: BigDecimal): Boolean {
            val predMin = range.minValue?.let(::parseBigDecimalOrNull)
            val predMax = range.maxValue?.let(::parseBigDecimalOrNull)
            if (range.minValue != null && predMin == null) {
                return false
            }
            if (range.maxValue != null && predMax == null) {
                return false
            }
            return (predMin != null && predMin > fileMax) || (predMax != null && predMax < fileMin)
        }

        private fun parseBigDecimalOrNull(text: String): BigDecimal? =
            try {
                BigDecimal(text)
            }
            catch (_: NumberFormatException) {
                null
            }
    }
}
