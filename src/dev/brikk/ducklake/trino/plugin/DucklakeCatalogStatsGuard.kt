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
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeException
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
import io.trino.spi.connector.ConnectorTransactionHandle
import io.trino.spi.security.AccessDeniedException
import io.trino.spi.type.BigintType
import io.trino.spi.type.DateType
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType
import io.trino.spi.type.IntegerType
import io.trino.spi.type.RealType
import io.trino.spi.type.SmallintType
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.Type
import org.apache.parquet.ParquetRuntimeException
import org.apache.parquet.format.FileMetaData
import org.apache.parquet.schema.LogicalTypeAnnotation.DateLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import java.io.EOFException
import java.io.IOException
import java.io.UncheckedIOException
import java.math.BigDecimal
import java.time.Instant
import java.util.Locale
import java.util.Optional
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * Policy for coordinator catalog-stats footer verification. When filesystem caching
 * (`fs.cache.enabled=true`) is enabled, Alluxio may expand cold tail reads to cache pages and
 * defeat actual-byte budgets, so optional footer verification is disabled and affected exclusions
 * are retained conservatively.
 */
internal data class DucklakeCatalogStatsGuardPolicy(val footerInspectionEnabled: Boolean) {
    companion object {
        fun fromCatalogConfig(catalogConfig: Map<String, String>): DucklakeCatalogStatsGuardPolicy {
            val fsCacheEnabled = catalogConfig["fs.cache.enabled"]?.trim().equals("true", ignoreCase = true)
            return DucklakeCatalogStatsGuardPolicy(footerInspectionEnabled = !fsCacheEnabled)
        }
    }
}

/**
 * Compatibility guard for coordinator catalog-stats pruning on columns whose legacy persisted
 * statistics may be unsound:
 *  - `DECIMAL` on `add_files`-imported files (`mappingId != null`), where pre-RV-20b imports
 *    decoded bounds using target scale instead of physical `DecimalLogicalTypeAnnotation.scale`,
 *    or where legacy imports of unsigned integer leaves (`UINT64`/`UINT32`) persisted signed
 *    bounds (native `mappingId == null` decimal files written at the current schema version
 *    bypass this guard with zero I/O);
 *  - `SMALLINT`, `INTEGER`, and `BIGINT` on `add_files`-imported files (`mappingId != null`),
 *    where legacy imports of unsigned Parquet integer leaves (`UINT8`/`UINT16`/`UINT32`) could
 *    persist signed bounds that disagree with unsigned decoding (native `mappingId == null`
 *    integer files bypass this guard with zero I/O);
 *  - `REAL` and `DOUBLE` on BOTH native (`mappingId == null`) and imported (`mappingId != null`)
 *    files, where pre-RV-20a lexical bound merging could drop `-Infinity` across row groups and
 *    persist a finite lower bound (e.g. `-1.0`) that falsely prunes finite predicates like `v < -3`.
 *  - `DATE` and timestamps, where legacy lexical merging could persist an ordinary-year bound
 *    in place of a more extreme BCE or wide-year bound.
 *
 * Before trusting a catalog exclusion on a guarded column, this guard performs a bounded,
 * uncached, footer-only tail read:
 *  - skips inspection (zero I/O, conservative retain) whenever filesystem caching is enabled
 *    ([footerInspectionEnabled] is false, or [CacheFileSystem]/[CacheInputFile] is detected);
 *  - uses a streaming [BoundedFooterParquetDataSource] over [TrinoInput] (never whole-file
 *    buffering) enforcing per-file (4 MiB) and query-shared cumulative (16 MiB / 64 files) caps
 *    atomically BEFORE every read and retry, throwing [EOFException] on short/truncated tails;
 *  - resolves imported leaves via `name_mapping` and native leaves conservatively via authoritative
 *    Parquet field IDs or (for legacy ID-less files) era column names — any missing or ambiguous
 *    resolution returns [Verdict.Unknown] (retain);
 *  - re-extracts bounds via [DucklakeStatsExtractor.extractStats] (including required-leaf
 *    contradiction checks and Trino 483 raw `nan_count` decoding), treating non-finite or
 *    incomparable bounds as unknown while allowing safe finite disjoint pruning.
 */
internal class DucklakeCatalogStatsGuard(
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
            transaction: ConnectorTransactionHandle?,
            connectorSession: ConnectorSession?,
            tableDataPath: String,
            guardedColumns: List<DucklakeColumnHandle>,
            nameMapsByMappingId: Map<Long, Map<Long, String>>,
            eraColumnsProvider: (Long) -> List<DucklakeColumn> = { emptyList() }): Session {
        val sharedBudget = transactionManager?.catalogStatsGuardBudget(
                transaction,
                connectorSession?.queryId,
                maxInspectedFiles,
                maxInspectedFooterBytes)
                ?: newBudget()
        return newSession(
                connectorSession,
                tableDataPath,
                guardedColumns,
                nameMapsByMappingId,
                sharedBudget,
                eraColumnsProvider)
    }

    fun newSession(
            connectorSession: ConnectorSession?,
            tableDataPath: String,
            guardedColumns: List<DucklakeColumnHandle>,
            nameMapsByMappingId: Map<Long, Map<Long, String>>,
            sharedBudget: SharedBudget = newBudget(),
            eraColumnsProvider: (Long) -> List<DucklakeColumn> = { emptyList() }): Session =
        Session(
                connectorSession,
                tableDataPath,
                guardedColumns,
                nameMapsByMappingId,
                sharedBudget,
                eraColumnsProvider)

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
            private val guardedColumns: List<DucklakeColumnHandle>,
            private val nameMapsByMappingId: Map<Long, Map<Long, String>>,
            private val budget: SharedBudget,
            private val eraColumnsProvider: (Long) -> List<DucklakeColumn>) {
        private var fileSystem: TrinoFileSystem? = null
        private var fileSystemUnavailable = false
        private val verdictsByFileId: MutableMap<Long, Map<Long, Verdict>> = hashMapOf()
        private val eraColumnsBySnapshot: MutableMap<Long, List<DucklakeColumn>?> = hashMapOf()

        fun canSafelyExclude(
                file: DucklakeDataFile,
                column: DucklakeColumnHandle,
                range: ColumnRangePredicate,
                suspectTemporalBounds: Boolean = true): Boolean {
            if (isTemporal(column) && !suspectTemporalBounds) {
                return true
            }
            if (!requiresFooterCheck(file, column)) {
                return true
            }
            val verdicts = verdictsByFileId[file.dataFileId] ?: inspectFile(file) ?: return false
            return when (val verdict = verdicts[column.columnId]) {
                is Verdict.VerifiedDecimalBounds -> rangesDisjointDecimal(range, verdict.minValue, verdict.maxValue)
                is Verdict.VerifiedLongBounds -> rangesDisjointLong(range, verdict.minValue, verdict.maxValue)
                is Verdict.VerifiedDoubleBounds -> rangesDisjointDouble(range, verdict.minValue, verdict.maxValue)
                is Verdict.VerifiedRealBounds -> rangesDisjointReal(range, verdict.minValue, verdict.maxValue)
                is Verdict.VerifiedTemporalBounds -> rangesDisjointTemporal(column.columnType, range, verdict)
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
            val nameMap = file.mappingId?.let { mappingId -> nameMapsByMappingId[mappingId] ?: return null }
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
                val clampedOptions = ParquetReaderOptions.builder(parquetReaderOptions)
                        .withFooterReadSize(DataSize.ofBytes(initialReadBytes))
                        .withMaxFooterReadSize(DataSize.ofBytes(maxAllowedForFile))
                        .build()
                val footerSlice = MetadataReader.readFooterBytes(dataSource, clampedOptions)
                val parquetMetadata = MetadataReader.parseFooter(
                        dataSource.id,
                        dataSource.estimatedSize,
                        footerSlice,
                        Optional.empty(),
                        Optional.empty())
                val footerNanCounts = decodeFooterNanCounts(footerSlice)
                val verdicts = evaluateGuardedColumns(
                        file,
                        parquetMetadata.parquetMetadata,
                        parquetMetadata.fileMetaData.schema,
                        nameMap,
                        footerNanCounts)
                verdictsByFileId[file.dataFileId] = verdicts
                return verdicts
            }
            catch (e: FooterBudgetExceededException) {
                log.debug(e, "Retaining file %s after reaching stats guard byte budget", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: AccessDeniedException) {
                log.debug(e, "Retaining file %s after access denied during stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: ParquetCryptoException) {
                log.debug(e, "Retaining file %s after encrypted parquet footer during stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: ParquetRuntimeException) {
                log.debug(e, "Retaining file %s after parquet footer error during stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: IOException) {
                log.debug(e, "Retaining file %s after I/O error during stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: UncheckedIOException) {
                log.debug(e, "Retaining file %s after unchecked I/O error during stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: IllegalArgumentException) {
                log.debug(e, "Retaining file %s after invalid path or footer during stats guard", resolvedPath)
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
                    log.debug("Skipping optional catalog stats footer guard on CacheFileSystem to prevent page expansion")
                    fileSystemUnavailable = true
                    null
                }
                else {
                    created.also { fileSystem = it }
                }
            }
            catch (e: AccessDeniedException) {
                log.debug(e, "Retaining guarded files after file system access denied during stats guard")
                fileSystemUnavailable = true
                null
            }
            catch (e: IOException) {
                log.debug(e, "Retaining guarded files after file system I/O error during stats guard")
                fileSystemUnavailable = true
                null
            }
            catch (e: UncheckedIOException) {
                log.debug(e, "Retaining guarded files after file system unchecked I/O error during stats guard")
                fileSystemUnavailable = true
                null
            }
            catch (e: IllegalArgumentException) {
                log.debug(e, "Retaining guarded files after file system configuration error during stats guard")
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

        private fun evaluateGuardedColumns(
                file: DucklakeDataFile,
                thriftMetadata: FileMetaData,
                parquetSchema: MessageType,
                nameMap: Map<Long, String>?,
                footerNanCounts: List<List<Long?>>?): Map<Long, Verdict> {
            val topLevelFields = topLevelFields(parquetSchema)
            val result = hashMapOf<Long, Verdict>()
            for (column in guardedColumns) {
                if (!requiresFooterCheck(file, column)) {
                    continue
                }
                val resolved = resolveTopLevelLeaf(file, topLevelFields, column, nameMap)
                result[column.columnId] = if (resolved == null) {
                    Verdict.Unknown
                }
                else {
                    evaluateLeaf(
                            thriftMetadata,
                            parquetSchema,
                            resolved.leaf,
                            resolved.leafIndex,
                            column,
                            footerNanCounts)
                }
            }
            return result
        }

        private fun resolveTopLevelLeaf(
                file: DucklakeDataFile,
                topLevelFields: List<TopLevelField>,
                column: DucklakeColumnHandle,
                nameMap: Map<Long, String>?): ResolvedLeaf? {
            if (file.mappingId != null) {
                val sourceName = nameMap?.get(column.columnId) ?: return null
                return uniquePrimitiveByName(topLevelFields, sourceName)
            }
            if (topLevelFields.any { it.fieldId != null }) {
                if (column.columnId !in 0L..Int.MAX_VALUE.toLong()) {
                    return null
                }
                val matches = topLevelFields.filter { it.fieldId == column.columnId.toInt() }
                return matches.singleOrNull()?.asResolvedLeaf()
            }
            val eraColumns = if (file.beginSnapshot > 0L) {
                eraColumnsFor(file.beginSnapshot) ?: return null
            }
            else {
                emptyList()
            }
            val lookupName = if (eraColumns.isEmpty()) {
                column.columnName
            }
            else {
                eraColumns.singleOrNull { it.columnId == column.columnId }?.columnName ?: return null
            }
            return uniquePrimitiveByName(topLevelFields, lookupName)
        }

        private fun eraColumnsFor(beginSnapshot: Long): List<DucklakeColumn>? {
            if (beginSnapshot in eraColumnsBySnapshot) {
                return eraColumnsBySnapshot[beginSnapshot]
            }
            val loaded = try {
                eraColumnsProvider(beginSnapshot)
            }
            catch (e: DucklakeException) {
                log.debug(e, "Retaining legacy native file after era-column lookup failure at snapshot %d", beginSnapshot)
                null
            }
            eraColumnsBySnapshot[beginSnapshot] = loaded
            return loaded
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
        data class VerifiedDecimalBounds(val minValue: BigDecimal, val maxValue: BigDecimal) : Verdict
        data class VerifiedLongBounds(val minValue: Long, val maxValue: Long) : Verdict
        data class VerifiedDoubleBounds(val minValue: Double?, val maxValue: Double?) : Verdict
        data class VerifiedRealBounds(val minValue: Float?, val maxValue: Float?) : Verdict
        data class VerifiedTemporalBounds(val minValue: Instant, val maxValue: Instant) : Verdict
        data object Unknown : Verdict
    }

    private data class TopLevelField(
            val normalizedName: String,
            val fieldId: Int?,
            val primitiveLeaf: PrimitiveType?,
            val leafIndex: Int) {
        fun asResolvedLeaf(): ResolvedLeaf? = primitiveLeaf?.let { ResolvedLeaf(it, leafIndex) }
    }

    private data class ResolvedLeaf(val leaf: PrimitiveType, val leafIndex: Int)

    internal companion object {
        const val DEFAULT_MAX_INSPECTED_FILES: Int = 64
        const val DEFAULT_MAX_INSPECTED_FOOTER_BYTES: Long = 16L * 1024L * 1024L
        const val MAX_SINGLE_FOOTER_BYTES: Long = 4L * 1024L * 1024L
        private const val POST_SCRIPT_SIZE: Long = 8L
        private const val MIN_PARQUET_FILE_SIZE: Long = 12L
        private val log: Logger = Logger.get(DucklakeCatalogStatsGuard::class.java)

        fun requiresGuard(column: DucklakeColumnHandle): Boolean =
            when (column.columnType) {
                is DecimalType, is SmallintType, is IntegerType, is BigintType, is RealType, is DoubleType -> true
                is DateType, is TimestampType, is TimestampWithTimeZoneType -> true
                else -> false
            }

        fun isTemporal(column: DucklakeColumnHandle): Boolean =
            when (column.columnType) {
                is DateType, is TimestampType, is TimestampWithTimeZoneType -> true
                else -> false
            }

        fun requiresFooterCheck(file: DucklakeDataFile, column: DucklakeColumnHandle): Boolean =
            when (column.columnType) {
                is DecimalType, is SmallintType, is IntegerType, is BigintType -> file.mappingId != null
                else -> requiresGuard(column)
            }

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

        private fun decodeFooterNanCounts(footerSlice: Slice): List<List<Long?>>? {
            if (DucklakeTrinoApi.supportsParquetStatNanCount) {
                return null
            }
            val thriftLength = footerSlice.length() - POST_SCRIPT_SIZE.toInt()
            if (thriftLength <= 0) {
                return null
            }
            return DucklakeTrinoApi.readFooterNanCounts(footerSlice.getBytes(0, thriftLength))
        }

        private fun evaluateLeaf(
                thriftMetadata: FileMetaData,
                parquetSchema: MessageType,
                leaf: PrimitiveType,
                leafIndex: Int,
                column: DucklakeColumnHandle,
                footerNanCounts: List<List<Long?>>?): Verdict =
            when (val targetType = column.columnType) {
                is DecimalType -> evaluateDecimalLeaf(thriftMetadata, parquetSchema, leaf, leafIndex, column.columnId, targetType)
                is SmallintType, is IntegerType, is BigintType ->
                    evaluateSignedIntegerLeaf(thriftMetadata, parquetSchema, leaf, leafIndex, column.columnId, targetType)
                is DoubleType -> evaluateDoubleLeaf(thriftMetadata, parquetSchema, leafIndex, column.columnId, targetType, footerNanCounts)
                is RealType -> evaluateRealLeaf(thriftMetadata, parquetSchema, leafIndex, column.columnId, targetType, footerNanCounts)
                is DateType, is TimestampType, is TimestampWithTimeZoneType ->
                    evaluateTemporalLeaf(thriftMetadata, parquetSchema, leaf, leafIndex, column)
                else -> Verdict.Unknown
            }

        private fun evaluateTemporalLeaf(
                thriftMetadata: FileMetaData,
                parquetSchema: MessageType,
                leaf: PrimitiveType,
                leafIndex: Int,
                column: DucklakeColumnHandle): Verdict {
            val type = column.columnType
            if (!isCompatibleTemporalLeaf(leaf, type)) {
                return Verdict.Unknown
            }
            val stats = DucklakeStatsExtractor.extractStats(
                    thriftMetadata, listOf(LeafStatsTarget(column.columnId, type, leafIndex)), parquetSchema).single()
            val min = stats.minValue?.let { DucklakeDuckdbTemporalParser.statKey(type, it) } ?: return Verdict.Unknown
            val max = stats.maxValue?.let { DucklakeDuckdbTemporalParser.statKey(type, it) } ?: return Verdict.Unknown
            if (!temporalBoundsFitPrecision(type, min, max)) {
                return Verdict.Unknown
            }
            return Verdict.VerifiedTemporalBounds(min, max)
        }

        private fun isCompatibleTemporalLeaf(leaf: PrimitiveType, type: Type): Boolean {
            val annotation = leaf.logicalTypeAnnotation
            if (type is DateType) {
                return annotation is DateLogicalTypeAnnotation
            }
            if (annotation !is TimestampLogicalTypeAnnotation) {
                return false
            }
            return when (type) {
                is TimestampType -> !annotation.isAdjustedToUTC && when (type.precision) {
                    0 -> annotation.unit == TimeUnit.MILLIS || annotation.unit == TimeUnit.MICROS
                    3 -> annotation.unit == TimeUnit.MILLIS
                    6 -> annotation.unit == TimeUnit.MICROS
                    9 -> annotation.unit == TimeUnit.NANOS
                    else -> false
                }
                is TimestampWithTimeZoneType -> annotation.isAdjustedToUTC && when (type.precision) {
                    3 -> annotation.unit == TimeUnit.MILLIS || annotation.unit == TimeUnit.MICROS
                    6 -> annotation.unit == TimeUnit.MICROS
                    else -> false
                }
                else -> false
            }
        }

        private fun temporalBoundsFitPrecision(type: Type, min: Instant, max: Instant): Boolean {
            // Parquet has no seconds annotation, and Trino writes millisecond TIMESTAMPTZ
            // into micros. Only verify bounds whose endpoints survive decoding unchanged.
            val nanosPerTick = when {
                type is TimestampType && type.precision == 0 -> 1_000_000_000
                type is TimestampWithTimeZoneType && type.precision == 3 -> 1_000_000
                else -> return true
            }
            return min.nano % nanosPerTick == 0 && max.nano % nanosPerTick == 0
        }

        private fun rangesDisjointTemporal(
                type: Type,
                range: ColumnRangePredicate,
                bounds: Verdict.VerifiedTemporalBounds): Boolean {
            val low = range.minValue?.let { DucklakeDuckdbTemporalParser.statKey(type, it) }
            val high = range.maxValue?.let { DucklakeDuckdbTemporalParser.statKey(type, it) }
            return (low != null && low > bounds.maxValue) || (high != null && high < bounds.minValue)
        }

        private fun evaluateDecimalLeaf(
                thriftMetadata: FileMetaData,
                parquetSchema: MessageType,
                leaf: PrimitiveType,
                leafIndex: Int,
                columnId: Long,
                targetType: DecimalType): Verdict {
            val decimalAnnotation = leaf.logicalTypeAnnotation as? DecimalLogicalTypeAnnotation
                    ?: return Verdict.Unknown
            if (decimalAnnotation.scale !in 0..targetType.scale ||
                    (decimalAnnotation.precision - decimalAnnotation.scale) > (targetType.precision - targetType.scale)) {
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
            return Verdict.VerifiedDecimalBounds(minVal, maxVal)
        }

        private fun evaluateSignedIntegerLeaf(
                thriftMetadata: FileMetaData,
                parquetSchema: MessageType,
                leaf: PrimitiveType,
                leafIndex: Int,
                columnId: Long,
                targetType: Type): Verdict {
            if (!isSignedCompatibleIntegerLeaf(leaf, targetType)) {
                return Verdict.Unknown
            }
            val stat = DucklakeStatsExtractor.extractStats(
                    thriftMetadata,
                    listOf(LeafStatsTarget(columnId, targetType, leafIndex)),
                    parquetSchema).single()
            val minVal = stat.minValue?.toLongOrNull()
            val maxVal = stat.maxValue?.toLongOrNull()
            if (minVal == null || maxVal == null || minVal > maxVal) {
                return Verdict.Unknown
            }
            if (!isWithinSignedTargetRange(targetType, minVal, maxVal)) {
                return Verdict.Unknown
            }
            return Verdict.VerifiedLongBounds(minVal, maxVal)
        }

        private fun isSignedCompatibleIntegerLeaf(leaf: PrimitiveType, targetType: Type): Boolean {
            val annotation = leaf.logicalTypeAnnotation
            val intAnnotation = when (annotation) {
                null -> null
                is IntLogicalTypeAnnotation -> if (annotation.isSigned) annotation else return false
                else -> return false
            }
            return when (leaf.primitiveTypeName) {
                PrimitiveType.PrimitiveTypeName.INT32 -> when (targetType) {
                    is SmallintType -> intAnnotation != null && intAnnotation.bitWidth in setOf(8, 16)
                    is IntegerType, is BigintType ->
                        intAnnotation == null || intAnnotation.bitWidth in setOf(8, 16, 32)
                    else -> false
                }
                PrimitiveType.PrimitiveTypeName.INT64 ->
                    targetType is BigintType && (intAnnotation == null || intAnnotation.bitWidth == 64)
                else -> false
            }
        }

        private fun isWithinSignedTargetRange(targetType: Type, minVal: Long, maxVal: Long): Boolean =
            when (targetType) {
                is SmallintType -> minVal >= Short.MIN_VALUE && maxVal <= Short.MAX_VALUE
                is IntegerType -> minVal >= Int.MIN_VALUE && maxVal <= Int.MAX_VALUE
                is BigintType -> true
                else -> false
            }

        private fun evaluateDoubleLeaf(
                thriftMetadata: FileMetaData,
                parquetSchema: MessageType,
                leafIndex: Int,
                columnId: Long,
                targetType: DoubleType,
                footerNanCounts: List<List<Long?>>?): Verdict {
            if (hasExplicitPositiveNanCount(thriftMetadata, leafIndex, footerNanCounts)) {
                return Verdict.Unknown
            }
            val stat = DucklakeStatsExtractor.extractStats(
                    thriftMetadata,
                    listOf(LeafStatsTarget(columnId, targetType, leafIndex)),
                    parquetSchema,
                    footerNanCounts).single()
            val rawMin = stat.minValue?.toDoubleOrNull() ?: return Verdict.Unknown
            val rawMax = stat.maxValue?.toDoubleOrNull() ?: return Verdict.Unknown
            if (rawMin.isNaN() || rawMax.isNaN() || rawMin > rawMax) {
                return Verdict.Unknown
            }
            val finiteMin = rawMin.takeIf { it.isFinite() }
            val finiteMax = rawMax.takeIf { it.isFinite() }
            return if (finiteMin == null && finiteMax == null) {
                Verdict.Unknown
            }
            else {
                Verdict.VerifiedDoubleBounds(finiteMin, finiteMax)
            }
        }

        private fun evaluateRealLeaf(
                thriftMetadata: FileMetaData,
                parquetSchema: MessageType,
                leafIndex: Int,
                columnId: Long,
                targetType: RealType,
                footerNanCounts: List<List<Long?>>?): Verdict {
            if (hasExplicitPositiveNanCount(thriftMetadata, leafIndex, footerNanCounts)) {
                return Verdict.Unknown
            }
            val stat = DucklakeStatsExtractor.extractStats(
                    thriftMetadata,
                    listOf(LeafStatsTarget(columnId, targetType, leafIndex)),
                    parquetSchema,
                    footerNanCounts).single()
            val rawMin = stat.minValue?.toFloatOrNull() ?: return Verdict.Unknown
            val rawMax = stat.maxValue?.toFloatOrNull() ?: return Verdict.Unknown
            if (rawMin.isNaN() || rawMax.isNaN() || rawMin > rawMax) {
                return Verdict.Unknown
            }
            val finiteMin = rawMin.takeIf { it.isFinite() }
            val finiteMax = rawMax.takeIf { it.isFinite() }
            return if (finiteMin == null && finiteMax == null) {
                Verdict.Unknown
            }
            else {
                Verdict.VerifiedRealBounds(finiteMin, finiteMax)
            }
        }

        private fun hasExplicitPositiveNanCount(
                thriftMetadata: FileMetaData,
                leafIndex: Int,
                footerNanCounts: List<List<Long?>>?): Boolean =
            thriftMetadata.getRow_groups().orEmpty().withIndex().any { (rgIndex, rowGroup) ->
                val stats = rowGroup.columns?.getOrNull(leafIndex)?.meta_data?.statistics
                val nanCount = stats?.let { DucklakeTrinoApi.parquetStatNanCount(it) }
                        ?: footerNanCounts?.getOrNull(rgIndex)?.getOrNull(leafIndex)
                nanCount != null && nanCount > 0L
            }

        private fun topLevelFields(schema: MessageType): List<TopLevelField> {
            val result = mutableListOf<TopLevelField>()
            var leafIndex = 0
            for (field in schema.fields) {
                val fieldId = field.id?.intValue()
                val normalizedName = field.name.lowercase(Locale.ENGLISH)
                if (field.isPrimitive) {
                    result += TopLevelField(normalizedName, fieldId, field.asPrimitiveType(), leafIndex)
                    leafIndex++
                }
                else {
                    result += TopLevelField(normalizedName, fieldId, null, leafIndex)
                    leafIndex += countPrimitiveLeaves(field)
                }
            }
            return result
        }

        private fun uniquePrimitiveByName(fields: List<TopLevelField>, name: String): ResolvedLeaf? {
            val normalized = name.lowercase(Locale.ENGLISH)
            val matches = fields.filter { it.normalizedName == normalized }
            return matches.singleOrNull()?.asResolvedLeaf()
        }

        private fun countPrimitiveLeaves(field: org.apache.parquet.schema.Type): Int =
            if (field.isPrimitive) 1
            else field.asGroupType().fields.sumOf(::countPrimitiveLeaves)

        private fun rangesDisjointDecimal(range: ColumnRangePredicate, fileMin: BigDecimal, fileMax: BigDecimal): Boolean {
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

        private fun rangesDisjointLong(range: ColumnRangePredicate, fileMin: Long, fileMax: Long): Boolean {
            val predMin = range.minValue?.toLongOrNull()
            val predMax = range.maxValue?.toLongOrNull()
            if (range.minValue != null && predMin == null) {
                return false
            }
            if (range.maxValue != null && predMax == null) {
                return false
            }
            return (predMin != null && predMin > fileMax) || (predMax != null && predMax < fileMin)
        }

        private fun rangesDisjointDouble(range: ColumnRangePredicate, fileMin: Double?, fileMax: Double?): Boolean {
            val predMin = range.minValue?.toDoubleOrNull()
            val predMax = range.maxValue?.toDoubleOrNull()
            if (range.minValue != null && (predMin == null || !predMin.isFinite())) {
                return false
            }
            if (range.maxValue != null && (predMax == null || !predMax.isFinite())) {
                return false
            }
            val aboveMax = predMin != null && fileMax != null && predMin > fileMax
            val belowMin = predMax != null && fileMin != null && predMax < fileMin
            return aboveMax || belowMin
        }

        private fun rangesDisjointReal(range: ColumnRangePredicate, fileMin: Float?, fileMax: Float?): Boolean {
            val predMin = range.minValue?.toFloatOrNull()
            val predMax = range.maxValue?.toFloatOrNull()
            if (range.minValue != null && (predMin == null || !predMin.isFinite())) {
                return false
            }
            if (range.maxValue != null && (predMax == null || !predMax.isFinite())) {
                return false
            }
            val aboveMax = predMin != null && fileMax != null && predMin > fileMax
            val belowMin = predMax != null && fileMin != null && predMax < fileMin
            return aboveMax || belowMin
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
