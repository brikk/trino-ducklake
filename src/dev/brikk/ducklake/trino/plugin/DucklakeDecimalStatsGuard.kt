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

import dev.brikk.ducklake.catalog.ColumnRangePredicate
import dev.brikk.ducklake.catalog.DucklakeDataFile
import io.airlift.log.Logger
import io.trino.filesystem.TrinoFileSystem
import io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext
import io.trino.parquet.ParquetDataSource
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.reader.MetadataReader
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetPageSourceFactory.createDataSource
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.type.DecimalType
import org.apache.parquet.ParquetRuntimeException
import org.apache.parquet.format.FileMetaData
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import java.io.IOException
import java.math.BigDecimal
import java.util.Locale
import java.util.Optional
import java.util.OptionalLong

/**
 * Compatibility guard for coordinator catalog-stats pruning on `DECIMAL` columns of `add_files`
 * imported files (`mappingId != null`).
 *
 * Pre-RV-20b `add_files` decoded imported Parquet `DECIMAL` statistics with the target column's
 * scale instead of the physical Parquet `DecimalLogicalTypeAnnotation.scale`, which can persist
 * shifted bounds (e.g. `1.2345` for physical `DECIMAL(10, 2)` value `123.45` imported into
 * `DECIMAL(12, 4)`). Before trusting a catalog exclusion of an imported file on a `DECIMAL`
 * predicate, this guard performs a bounded footer check:
 *  - if the physical leaf has the target scale and fits target precision, the catalog exclusion is
 *    compatible and trusted;
 *  - if the physical leaf has a different scale (or wider precision), bounds are re-extracted from
 *    the footer using the physical scale so matching rows are never excluded while genuinely
 *    disjoint files still prune;
 *  - if the leaf is non-decimal/missing/unreadable, no filesystem/session is available, or the
 *    per-query inspection budget is exhausted, the file is retained conservatively.
 */
internal class DucklakeDecimalStatsGuard(
        private val fileSystemFactory: DucklakeFileSystemFactory?,
        private val pathResolver: DucklakePathResolver,
        private val parquetReaderOptions: ParquetReaderOptions,
        private val fileFormatDataSourceStats: FileFormatDataSourceStats,
        private val maxInspectedFiles: Int = DEFAULT_MAX_INSPECTED_FILES,
        private val maxInspectedFooterBytes: Long = DEFAULT_MAX_INSPECTED_FOOTER_BYTES) {

    fun newSession(
            connectorSession: ConnectorSession?,
            tableDataPath: String,
            decimalColumns: List<DucklakeColumnHandle>,
            nameMapsByMappingId: Map<Long, Map<Long, String>>): Session =
        Session(connectorSession, tableDataPath, decimalColumns, nameMapsByMappingId)

    internal inner class Session(
            private val connectorSession: ConnectorSession?,
            private val tableDataPath: String,
            private val decimalColumns: List<DucklakeColumnHandle>,
            private val nameMapsByMappingId: Map<Long, Map<Long, String>>) {
        private var fileSystem: TrinoFileSystem? = null
        private var inspectedFiles = 0
        private var inspectedFooterBytes = 0L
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
                Verdict.CompatibleScale -> true
                is Verdict.VerifiedBounds -> rangesDisjoint(range, verdict.minValue, verdict.maxValue)
                Verdict.Unknown, null -> false
            }
        }

        private fun inspectFile(file: DucklakeDataFile): Map<Long, Verdict>? {
            val fsFactory = fileSystemFactory ?: return null
            val session = connectorSession ?: return null
            if (!DucklakeSessionProperties.FORMAT_PARQUET.equals(file.fileFormat, ignoreCase = true)) {
                return null
            }
            if (Thread.currentThread().isInterrupted || inspectedFiles >= maxInspectedFiles) {
                return null
            }
            val maxSingleFooter = minOf(parquetReaderOptions.maxFooterReadSize.toBytes(), MAX_SINGLE_FOOTER_BYTES)
            val estimatedBytes = if (file.footerSize > 0L) {
                file.footerSize + POST_SCRIPT_SIZE
            }
            else {
                parquetReaderOptions.footerReadSize.toBytes()
            }
            if (file.footerSize > maxSingleFooter || inspectedFooterBytes + estimatedBytes > maxInspectedFooterBytes) {
                return null
            }
            val mappingId = file.mappingId ?: return null
            val nameMap = nameMapsByMappingId[mappingId] ?: return null

            inspectedFiles++
            val resolvedPath = pathResolver.resolveFilePath(file.path, file.pathIsRelative, tableDataPath)
            val fs = fileSystem ?: fsFactory.create(session.identity).also { fileSystem = it }
            val memoryContext = newSimpleAggregatedMemoryContext()
            var dataSource: ParquetDataSource? = null
            try {
                val inputFile = fs.newInputFile(DucklakeReadSupport.toLocation(resolvedPath))
                val fileSizeHint = if (file.fileSizeBytes > 0L) OptionalLong.of(file.fileSizeBytes) else OptionalLong.empty()
                dataSource = createDataSource(
                        inputFile,
                        fileSizeHint,
                        parquetReaderOptions,
                        memoryContext,
                        fileFormatDataSourceStats)
                val footerSource = FooterPrefetchingParquetDataSource.wrapIfHintUsable(
                        dataSource, file.footerSize, maxSingleFooter)
                val parquetMetadata = MetadataReader.readFooter(
                        footerSource,
                        parquetReaderOptions,
                        Optional.empty(),
                        Optional.empty())
                val verdicts = evaluateDecimalColumns(
                        parquetMetadata.parquetMetadata,
                        parquetMetadata.fileMetaData.schema,
                        nameMap)
                verdictsByFileId[file.dataFileId] = verdicts
                return verdicts
            }
            catch (e: IOException) {
                log.debug(e, "Retaining imported file %s after footer read error during decimal stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: ParquetRuntimeException) {
                log.debug(e, "Retaining imported file %s after parquet footer error during decimal stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            catch (e: IllegalArgumentException) {
                log.debug(e, "Retaining imported file %s after invalid footer during decimal stats guard", resolvedPath)
                verdictsByFileId[file.dataFileId] = emptyMap()
                return null
            }
            finally {
                if (dataSource != null) {
                    inspectedFooterBytes += dataSource.readBytes
                    try {
                        dataSource.close()
                    }
                    catch (ignored: IOException) {
                        log.debug(ignored, "Failed to close parquet data source for %s", resolvedPath)
                    }
                }
                memoryContext.close()
            }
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

    private sealed interface Verdict {
        data object CompatibleScale : Verdict
        data class VerifiedBounds(val minValue: BigDecimal, val maxValue: BigDecimal) : Verdict
        data object Unknown : Verdict
    }

    private data class ResolvedLeaf(val leaf: PrimitiveType, val leafIndex: Int)

    internal companion object {
        const val DEFAULT_MAX_INSPECTED_FILES: Int = 64
        const val DEFAULT_MAX_INSPECTED_FOOTER_BYTES: Long = 16L * 1024L * 1024L
        private const val MAX_SINGLE_FOOTER_BYTES: Long = 4L * 1024L * 1024L
        private const val POST_SCRIPT_SIZE: Long = 8L
        private val log: Logger = Logger.get(DucklakeDecimalStatsGuard::class.java)

        private fun evaluateLeaf(
                thriftMetadata: FileMetaData,
                parquetSchema: MessageType,
                leaf: PrimitiveType,
                leafIndex: Int,
                columnId: Long,
                targetType: DecimalType): Verdict {
            val annotation = leaf.logicalTypeAnnotation as? DecimalLogicalTypeAnnotation ?: return Verdict.Unknown
            if (annotation.scale == targetType.scale && annotation.precision <= targetType.precision) {
                return Verdict.CompatibleScale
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
