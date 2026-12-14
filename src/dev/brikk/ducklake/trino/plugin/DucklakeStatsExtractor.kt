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

import dev.brikk.ducklake.catalog.DucklakeFileColumnStats
import dev.brikk.ducklake.catalog.DucklakeStatTypes
import dev.brikk.ducklake.trino.plugin.DucklakeTimestampValues.formatDuckdbDate
import dev.brikk.ducklake.trino.plugin.DucklakeTimestampValues.formatDuckdbTimestamp
import io.trino.spi.type.BigintType
import io.trino.spi.type.BooleanType
import io.trino.spi.type.DateType
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType
import io.trino.spi.type.IntegerType
import io.trino.spi.type.RealType
import io.trino.spi.type.SmallintType
import io.trino.spi.type.TimeType
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.TinyintType
import io.trino.spi.type.Type
import io.trino.spi.type.UuidType
import io.trino.spi.type.VarbinaryType
import io.trino.spi.type.VarcharType
import org.apache.parquet.format.FileMetaData
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import java.math.BigDecimal
import java.math.BigInteger
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.ZoneOffset
import java.util.Locale
import java.util.UUID

/**
 * Aggregates per-row-group parquet statistics into one [DucklakeFileColumnStats]
 * row per parquet leaf, keyed by the DuckLake catalog field_id at that leaf
 * (top-level column_id for flat columns; child column_id for nested struct /
 * array / map leaves).
 *
 * Caller is responsible for projecting the leaf list — see
 * [DucklakeStatsLeafProjector] (write path) and
 * [DucklakeAddFilesNameMapper] (add_files path). Both produce a
 * [LeafStatsTarget] list in the same order parquet writes leaves into
 * `RowGroup.columns`.
 */
object DucklakeStatsExtractor {
    fun extractStats(
            fileMetaData: FileMetaData,
            leafTargets: List<LeafStatsTarget>,
            parquetSchema: MessageType? = null,
            footerNanCounts: List<List<Long?>>? = null): List<DucklakeFileColumnStats> {
        val columnDescriptors = parquetSchema?.columns.orEmpty()
        val nanCountsDecoded = DucklakeTrinoApi.supportsParquetStatNanCount || footerNanCounts != null
        return leafTargets.map { target ->
            val descriptor = columnDescriptors.getOrNull(target.parquetColumnIndex)
            val accumulator = StatsAccumulator(
                    target,
                    descriptor?.primitiveType,
                    fullyRequired = descriptor?.maxDefinitionLevel == 0,
                    nanCountsDecoded)
            fileMetaData.getRow_groups().orEmpty().forEachIndexed { rgIndex, rowGroup ->
                val decodedNanCount = footerNanCounts?.getOrNull(rgIndex)?.getOrNull(target.parquetColumnIndex)
                accumulator.add(rowGroup, decodedNanCount)
            }
            accumulator.result()
        }
    }

    private class StatsAccumulator(
            private val target: LeafStatsTarget,
            private val physicalLeaf: PrimitiveType?,
            private val fullyRequired: Boolean,
            private val nanCountsDecoded: Boolean) {
        private var totalCompressedSize = 0L
        private var totalValueCount = 0L
        private var totalNullCount = 0L
        private var countsKnown = true
        private var minValue: String? = null
        private var maxValue: String? = null
        private var hasBounds = false
        private var boundsKnown = true
        private var anyNanSeen = false
        private var nanCountKnown = true

        private fun invalidateAll() {
            countsKnown = false
            boundsKnown = false
            nanCountKnown = false
        }

        fun add(rowGroup: org.apache.parquet.format.RowGroup, decodedNanCount: Long? = null) {
            val columnMeta = rowGroup.columns?.getOrNull(target.parquetColumnIndex)?.meta_data
            if (columnMeta == null) {
                invalidateAll()
                return
            }
            totalCompressedSize += columnMeta.total_compressed_size
            val statistics = columnMeta.statistics
            val nullCount = if (columnMeta.isSetStatistics && statistics.isSetNull_count)
                statistics.null_count
            else
                null
            if (nullCount == null || nullCount !in 0..columnMeta.num_values) {
                invalidateAll()
                return
            }
            if (fullyRequired && nullCount > 0) {
                invalidateAll()
                return
            }
            val valueCount = columnMeta.num_values - nullCount
            val nanCount = DucklakeTrinoApi.parquetStatNanCount(statistics) ?: decodedNanCount
            if (nanCount != null && (nanCount < 0 || nanCount > valueCount)) {
                countsKnown = false
                boundsKnown = false
                nanCountKnown = false
                return
            }
            if (valueCount == 0L && hasAnyStatBounds(statistics)) {
                countsKnown = false
                boundsKnown = false
                nanCountKnown = false
                return
            }
            if (!nanCountsDecoded && isAllNullNonEmptyFloatChunk(columnMeta, statistics, target.leafType)) {
                // Parquet format 1.17.1 (Trino 483) drops Statistics.nan_count on deserialize when
                // raw footer bytes were not scanned. Leave both counts unknown as well as
                // contains_nan = true so neither Trino nor DuckDB prunes IS NOT NULL on a
                // potentially contradictory zero value_count.
                countsKnown = false
                boundsKnown = false
                nanCountKnown = false
                return
            }
            totalNullCount += nullCount
            totalValueCount += valueCount
            if (isFloatTrinoType(target.leafType) && valueCount > 0) {
                recordNanCount(nanCount, valueCount)
            }
            if (valueCount == 0L) {
                return
            }
            if (target.omitBounds) {
                boundsKnown = false
                return
            }
            if (!hasMinMax(columnMeta)) {
                boundsKnown = false
                return
            }
            if (hasInexactBounds(statistics)) {
                boundsKnown = false
                return
            }
            mergeBounds(columnMeta, statistics.getMin_value(), statistics.getMax_value())
        }

        private fun recordNanCount(nanCount: Long?, valueCount: Long) {
            if (nanCount == null || nanCount < 0 || nanCount > valueCount) {
                nanCountKnown = false
                return
            }
            if (nanCount > 0) {
                anyNanSeen = true
            }
        }

        private fun mergeBounds(
                columnMeta: org.apache.parquet.format.ColumnMetaData,
                minBytes: ByteArray,
                maxBytes: ByteArray) {
            val leafType = physicalType(physicalLeaf)
            val chunkType = if (columnMeta.isSetType) columnMeta.getType() else null
            if (leafType != null && chunkType != null && leafType != chunkType) {
                boundsKnown = false
                return
            }
            val physicalType = leafType ?: chunkType
            val timeUnit = temporalUnit(physicalLeaf, target.leafType)
            val decimalScale = physicalDecimalScale(physicalLeaf, target.leafType)
            val unsignedInt = isUnsignedIntLeaf(physicalLeaf)
            if (unsignedInt || DucklakeParquetPromotedCoercion.isIntervalLeaf(physicalLeaf)) {
                boundsKnown = false
                return
            }
            val groupMin = convertStatValue(minBytes, target.leafType, physicalType, timeUnit, unsignedInt, decimalScale)
            val groupMax = convertStatValue(maxBytes, target.leafType, physicalType, timeUnit, unsignedInt, decimalScale)
            if (groupMin == null || groupMax == null) {
                boundsKnown = false
                return
            }
            val order = compareBounds(target.leafType, groupMin, groupMax)
            if (order == null || order > 0) {
                boundsKnown = false
                return
            }
            val currentMin = minValue
            val currentMax = maxValue
            val mergedMin = if (currentMin == null) groupMin else mergeBound(target.leafType, currentMin, groupMin, takeMin = true)
            val mergedMax = if (currentMax == null) groupMax else mergeBound(target.leafType, currentMax, groupMax, takeMin = false)
            if (mergedMin == null || mergedMax == null) {
                boundsKnown = false
                return
            }
            minValue = mergedMin
            maxValue = mergedMax
            hasBounds = true
        }

        fun result(): DucklakeFileColumnStats = DucklakeFileColumnStats(
                target.fieldId,
                totalCompressedSize,
                if (countsKnown) totalValueCount else null,
                if (countsKnown) totalNullCount else null,
                if (boundsKnown && hasBounds) minValue else null,
                if (boundsKnown && hasBounds) maxValue else null,
                containsNan())

        /**
         * DuckDB treats SQL-NULL `contains_nan` on float/double columns as "no NaN" and can prune
         * `<>` / `>` against finite bounds even when NaN is present. Without scanning data pages,
         * `false` is emitted only when every non-empty row group explicitly reports `nan_count = 0`
         * or when zero non-null values exist; otherwise `true` is persisted conservatively.
         * Non-float columns must keep `null` (DuckDB rejects boolean `contains_nan` on non-floats).
         */
        private fun containsNan(): Boolean? {
            if (!isFloatTrinoType(target.leafType)) {
                return null
            }
            if (anyNanSeen) {
                return true
            }
            if (countsKnown && totalValueCount == 0L) {
                return false
            }
            return !nanCountKnown
        }
    }

    /**
     * Whether Trino's `TupleDomainParquetPredicate` can safely evaluate [targetType] predicates
     * against the Parquet row-group statistics of [descriptor] at [leafIndex].
     */
    internal fun hasSafeRowGroupBounds(
            fileMetaData: FileMetaData,
            descriptor: org.apache.parquet.column.ColumnDescriptor,
            leafIndex: Int,
            targetType: Type): Boolean =
        hasSafeRowGroupBounds(
                fileMetaData,
                descriptor.primitiveType,
                leafIndex,
                targetType,
                fullyRequired = descriptor.maxDefinitionLevel == 0)

    /**
     * Whether Trino's `TupleDomainParquetPredicate` can safely evaluate [targetType] predicates
     * against the Parquet row-group statistics of [leaf] at [leafIndex]. Returns `false` for:
     *  - unsafe physical-to-target widenings (`FLOAT`/`INT32`/`INT64` -> `DOUBLE`, `INT32`/`INT64`
     *    -> `REAL`, `INT32 (DATE)` -> `TIMESTAMP`/`TIMESTAMPTZ`, and unsigned integer leaves under
     *    signed domains), where `TupleDomainParquetPredicate` casts row-group or dictionary values
     *    directly to the target Java type or cannot compare physical values safely,
     *  - physical-width mismatches on chunks carrying a Parquet Bloom filter (e.g. `INT32 -> BIGINT`,
     *    where `checkInBloomFilter` hashes 8-byte `BIGINT` values against a 4-byte `INT32` filter),
     *  - contradictory positive `null_count` on a fully required leaf (`maxDefinitionLevel == 0`),
     *  - any row group with missing chunk metadata, invalid `null_count`, explicitly inexact bounds
     *    (`is_*_value_exact = false`), undecodable/`NaN` bounds, or inverted `min > max`.
     *
     * Callers omit only that column from the worker Parquet predicate so Trino's residual filter
     * evaluates the predicate on decoded rows without swallowing I/O or corrupt-page errors.
     */
    internal fun hasSafeRowGroupBounds(
            fileMetaData: FileMetaData,
            leaf: PrimitiveType,
            leafIndex: Int,
            targetType: Type,
            fullyRequired: Boolean = false): Boolean {
        if (hasUnsafePhysicalPromotion(leaf, targetType) || isUnsignedIntLeaf(leaf)) {
            return false
        }
        val bloomWidthMismatch = hasBloomFilterPhysicalMismatch(leaf, targetType)
        val leafType = physicalType(leaf)
        val timeUnit = temporalUnit(leaf, targetType)
        val decimalScale = physicalDecimalScale(leaf, targetType)
        for (rowGroup in fileMetaData.getRow_groups().orEmpty()) {
            val columnMeta = rowGroup.columns?.getOrNull(leafIndex)?.meta_data ?: return false
            if (bloomWidthMismatch && columnMeta.isSetBloom_filter_offset()) {
                return false
            }
            if (fullyRequired && hasPositiveNullCount(columnMeta)) {
                return false
            }
            if (!isRowGroupChunkStatsSafe(columnMeta, leafType, timeUnit, decimalScale, targetType)) {
                return false
            }
        }
        return true
    }

    private fun hasUnsafePhysicalPromotion(leaf: PrimitiveType, targetType: Type): Boolean = when (targetType) {
        is DoubleType -> leaf.primitiveTypeName != PrimitiveType.PrimitiveTypeName.DOUBLE
        is RealType -> leaf.primitiveTypeName != PrimitiveType.PrimitiveTypeName.FLOAT
        is TimestampType -> isNonTimestampPhysicalLeaf(leaf) ||
                DucklakeParquetPromotedCoercion.primitiveCoercion(targetType, leaf) != null
        is TimestampWithTimeZoneType -> isUnsafeTimestampTzPromotion(leaf, targetType)
        is DecimalType -> {
            val annotation = leaf.logicalTypeAnnotation as? DecimalLogicalTypeAnnotation
            annotation == null ||
                    annotation.scale > targetType.scale ||
                    (annotation.precision - annotation.scale) > (targetType.precision - targetType.scale)
        }
        is VarcharType -> leaf.primitiveTypeName != PrimitiveType.PrimitiveTypeName.BINARY ||
                DucklakeParquetPromotedCoercion.isIntervalLeaf(leaf)
        else -> DucklakeParquetPromotedCoercion.isIntervalLeaf(leaf)
    }

    private fun isNonTimestampPhysicalLeaf(leaf: PrimitiveType): Boolean =
        leaf.primitiveTypeName != PrimitiveType.PrimitiveTypeName.INT64 &&
                leaf.primitiveTypeName != PrimitiveType.PrimitiveTypeName.INT96

    private fun isUnsafeTimestampTzPromotion(leaf: PrimitiveType, targetType: TimestampWithTimeZoneType): Boolean {
        if (isNonTimestampPhysicalLeaf(leaf)) {
            return true
        }
        val unit = (leaf.logicalTypeAnnotation as? TimestampLogicalTypeAnnotation)?.unit
        return !targetType.isShort && unit == TimeUnit.MILLIS
    }

    private fun hasPositiveNullCount(columnMeta: org.apache.parquet.format.ColumnMetaData): Boolean =
        columnMeta.isSetStatistics && columnMeta.statistics.isSetNull_count && columnMeta.statistics.null_count > 0

    internal fun hasAnyStatBounds(statistics: org.apache.parquet.format.Statistics): Boolean {
        if (statistics.isSetMin_value || statistics.isSetMax_value) {
            return true
        }
        return statistics.isSetMin || statistics.isSetMax
    }

    private fun isAllNullNonEmptyFloatChunk(
            columnMeta: org.apache.parquet.format.ColumnMetaData,
            statistics: org.apache.parquet.format.Statistics,
            targetType: Type): Boolean =
        isFloatTrinoType(targetType) &&
                columnMeta.num_values > 0 &&
                statistics.isSetNull_count &&
                statistics.null_count == columnMeta.num_values

    private fun hasBloomFilterPhysicalMismatch(leaf: PrimitiveType, targetType: Type): Boolean = when (targetType) {
        is BigintType -> leaf.primitiveTypeName != PrimitiveType.PrimitiveTypeName.INT64
        is DoubleType -> leaf.primitiveTypeName != PrimitiveType.PrimitiveTypeName.DOUBLE
        is TinyintType, is SmallintType, is IntegerType ->
            leaf.primitiveTypeName != PrimitiveType.PrimitiveTypeName.INT32
        is RealType -> leaf.primitiveTypeName != PrimitiveType.PrimitiveTypeName.FLOAT
        else -> false
    }

    private fun isRowGroupChunkStatsSafe(
            columnMeta: org.apache.parquet.format.ColumnMetaData,
            leafType: org.apache.parquet.format.Type?,
            timeUnit: TimeUnit?,
            decimalScale: Int?,
            targetType: Type): Boolean {
        if (!columnMeta.isSetStatistics) {
            return true
        }
        val statistics = columnMeta.statistics
        if (statistics.isSetNull_count && (statistics.null_count < 0 || statistics.null_count > columnMeta.num_values)) {
            return false
        }
        val nanCount = DucklakeTrinoApi.parquetStatNanCount(statistics)
        val maxNanCount = if (statistics.isSetNull_count) columnMeta.num_values - statistics.null_count else columnMeta.num_values
        if (nanCount != null && (nanCount < 0 || nanCount > maxNanCount)) {
            return false
        }
        if (!DucklakeTrinoApi.supportsParquetStatNanCount &&
                isAllNullNonEmptyFloatChunk(columnMeta, statistics, targetType)) {
            return false
        }
        if (statistics.isSetNull_count && statistics.null_count == columnMeta.num_values && hasAnyStatBounds(statistics)) {
            return false
        }
        val chunkType = if (columnMeta.isSetType) columnMeta.getType() else null
        if (leafType != null && chunkType != null && leafType != chunkType) {
            return false
        }
        val bounds = when {
            hasMinMax(columnMeta) -> {
                if (hasInexactBounds(statistics)) {
                    return false
                }
                statistics.getMin_value() to statistics.getMax_value()
            }
            statistics.isSetMin && statistics.isSetMax -> statistics.getMin() to statistics.getMax()
            else -> return true
        }
        if (targetType is VarbinaryType) {
            return java.util.Arrays.compareUnsigned(bounds.first, bounds.second) <= 0
        }
        val physicalType = leafType ?: chunkType
        val groupMin = convertStatValue(bounds.first, targetType, physicalType, timeUnit, decimalScale = decimalScale) ?: return false
        val groupMax = convertStatValue(bounds.second, targetType, physicalType, timeUnit, decimalScale = decimalScale) ?: return false
        val order = compareBounds(targetType, groupMin, groupMax)
        return order != null && order <= 0
    }

    internal fun convertStatValue(value: ByteArray?, type: Type): String? {
        return convertStatValue(value, type, null, null)
    }

    internal fun convertStatValue(value: ByteArray?, type: Type, physicalType: org.apache.parquet.format.Type?): String? {
        return convertStatValue(value, type, physicalType, null)
    }

    private fun convertStatValue(
            value: ByteArray?,
            type: Type,
            physicalType: org.apache.parquet.format.Type?,
            temporalUnit: TimeUnit?,
            unsignedInt: Boolean = false,
            decimalScale: Int? = (type as? DecimalType)?.scale): String? {
        if (value == null || value.isEmpty()) {
            return null
        }
        return try {
            when (type) {
                is DateType -> convertDate(value, physicalType)
                is TimestampType -> convertTimestamp(value, type, physicalType, temporalUnit)
                is TimestampWithTimeZoneType -> convertTimestampTz(value, physicalType, temporalUnit)
                is TimeType -> temporalUnit?.let { convertTime(value, physicalType, it) }
                is DecimalType -> convertDecimal(value, type, physicalType, decimalScale, unsignedInt)
                else -> convertBasic(value, type, physicalType, unsignedInt)
            }
        }
        catch (e: RuntimeException) {
            null
        }
    }

    private fun convertDecimal(
            value: ByteArray,
            type: DecimalType,
            physicalType: org.apache.parquet.format.Type?,
            sourceScale: Int?,
            unsignedInt: Boolean): String? {
        if (unsignedInt || sourceScale == null || sourceScale !in 0..type.scale) {
            return null
        }
        val unscaled = decodeDecimalUnscaled(value, physicalType) ?: return null
        val scaled = BigDecimal(unscaled, sourceScale).setScale(type.scale)
        if (scaled.precision() > type.precision) {
            return null
        }
        return scaled.toPlainString()
    }

    private fun convertBasic(
            value: ByteArray,
            type: Type,
            physicalType: org.apache.parquet.format.Type?,
            unsignedInt: Boolean): String? = when (type) {
        is BooleanType -> convertBoolean(value, physicalType)
        is TinyintType, is SmallintType, is IntegerType -> convertInt32(value, physicalType, unsignedInt)
        is BigintType -> convertBigint(value, physicalType, unsignedInt)
        is RealType -> convertReal(value, physicalType)
        is DoubleType -> convertDouble(value, physicalType)
        is VarcharType -> if (physicalType == null || physicalType == org.apache.parquet.format.Type.BYTE_ARRAY) {
            String(value, Charsets.UTF_8)
        }
        else {
            null
        }
        is UuidType -> if (value.size == UUID_BYTES) uuidText(value) else null
        is VarbinaryType -> null
        else -> null
    }

    private fun convertBoolean(value: ByteArray, physicalType: org.apache.parquet.format.Type?): String? {
        if (physicalType != null && physicalType != org.apache.parquet.format.Type.BOOLEAN) {
            return null
        }
        return if (value.size == 1) (if (value[0].toInt() != 0) "true" else "false") else null
    }

    private fun convertDate(value: ByteArray, physicalType: org.apache.parquet.format.Type?): String? {
        if (physicalType != null && physicalType != org.apache.parquet.format.Type.INT32) {
            return null
        }
        return littleEndianIntOrNull(value)
                ?.takeIf(DucklakeDuckdbTemporalParser::isFiniteDuckdbEpochDay)
                ?.let { formatDuckdbDate(LocalDate.ofEpochDay(it.toLong())) }
    }

    private fun convertInt32(
            value: ByteArray,
            physicalType: org.apache.parquet.format.Type?,
            unsignedInt: Boolean): String? {
        if (unsignedInt || (physicalType != null && physicalType != org.apache.parquet.format.Type.INT32)) {
            return null
        }
        return littleEndianIntOrNull(value)?.toString()
    }

    private fun convertBigint(
            value: ByteArray,
            physicalType: org.apache.parquet.format.Type?,
            unsignedInt: Boolean): String? {
        if (unsignedInt) {
            return null
        }
        return when (physicalType) {
            org.apache.parquet.format.Type.INT32 -> littleEndianIntOrNull(value)?.toLong()?.toString()
            org.apache.parquet.format.Type.INT64, null -> littleEndianLongOrNull(value)?.toString()
            else -> null
        }
    }

    private fun convertReal(value: ByteArray, physicalType: org.apache.parquet.format.Type?): String? {
        if (physicalType != null && physicalType != org.apache.parquet.format.Type.FLOAT) {
            return null
        }
        return littleEndianFloatOrNull(value)?.takeUnless { it.isNaN() }?.toString()
    }

    private fun convertDouble(value: ByteArray, physicalType: org.apache.parquet.format.Type?): String? =
        when (physicalType) {
            org.apache.parquet.format.Type.FLOAT ->
                littleEndianFloatOrNull(value)?.takeUnless { it.isNaN() }?.toDouble()?.toString()
            org.apache.parquet.format.Type.DOUBLE, null ->
                littleEndianDoubleOrNull(value)?.takeUnless { it.isNaN() }?.toString()
            else -> null
        }

    private fun convertTimestamp(
            value: ByteArray,
            type: TimestampType,
            physicalType: org.apache.parquet.format.Type?,
            unit: TimeUnit?): String? {
        if (physicalType == org.apache.parquet.format.Type.INT96) {
            return null
        }
        val raw = littleEndianLongOrNull(value)?.takeIf(DucklakeDuckdbTemporalParser::isFiniteLong) ?: return null
        val instant = timestampInstant(raw, unit ?: inferredTimestampUnit(type))
        return formatDuckdbTimestamp(LocalDateTime.ofInstant(instant, ZoneOffset.UTC))
    }

    private fun convertTimestampTz(
            value: ByteArray,
            physicalType: org.apache.parquet.format.Type?,
            unit: TimeUnit?): String? {
        if (physicalType == org.apache.parquet.format.Type.INT96) {
            return null
        }
        val raw = littleEndianLongOrNull(value)?.takeIf(DucklakeDuckdbTemporalParser::isFiniteLong) ?: return null
        val instant = timestampInstant(raw, unit ?: TimeUnit.MICROS)
        return formatDuckdbTimestamp(LocalDateTime.ofInstant(instant, ZoneOffset.UTC)) + "+00"
    }

    /** DuckDB `Time::ToString`: mandatory seconds, trimmed fraction. */
    private fun convertTime(value: ByteArray, physicalType: org.apache.parquet.format.Type?, unit: TimeUnit): String? {
        val units = when (physicalType) {
            org.apache.parquet.format.Type.INT32 -> littleEndianIntOrNull(value)?.toLong()
            org.apache.parquet.format.Type.INT64 -> littleEndianLongOrNull(value)
            else -> null
        } ?: return null
        val nanosPerUnit = when (unit) {
            TimeUnit.MILLIS -> 1_000_000L
            TimeUnit.MICROS -> 1_000L
            TimeUnit.NANOS -> 1L
        }
        val time = LocalTime.ofNanoOfDay(Math.multiplyExact(units, nanosPerUnit))
        val base = String.format(Locale.ROOT, "%02d:%02d:%02d", time.hour, time.minute, time.second)
        return if (time.nano == 0) base else "$base.${time.nano.toString().padStart(9, '0').trimEnd('0')}"
    }

    /** Parquet UUID is 16 big-endian bytes; DuckDB renders its stats lowercase and hyphenated. */
    private fun uuidText(value: ByteArray): String {
        val buffer = ByteBuffer.wrap(value)
        return UUID(buffer.getLong(), buffer.getLong()).toString()
    }

    private fun littleEndianIntOrNull(value: ByteArray): Int? =
        if (value.size == Int.SIZE_BYTES) ByteBuffer.wrap(value).order(ByteOrder.LITTLE_ENDIAN).getInt() else null

    private fun littleEndianLongOrNull(value: ByteArray): Long? =
        if (value.size == Long.SIZE_BYTES) ByteBuffer.wrap(value).order(ByteOrder.LITTLE_ENDIAN).getLong() else null

    private fun littleEndianFloatOrNull(value: ByteArray): Float? =
        if (value.size == Float.SIZE_BYTES) ByteBuffer.wrap(value).order(ByteOrder.LITTLE_ENDIAN).getFloat() else null

    private fun littleEndianDoubleOrNull(value: ByteArray): Double? =
        if (value.size == Double.SIZE_BYTES) ByteBuffer.wrap(value).order(ByteOrder.LITTLE_ENDIAN).getDouble() else null

    /**
     * Parquet stores DECIMAL statistics in different byte orders depending on the
     * physical type: INT32/INT64-backed decimals are little-endian two's-complement
     * (matching the primitive layout), while FIXED_LEN_BYTE_ARRAY / BINARY decimals
     * are big-endian two's-complement. Decoding the short INT32/INT64 forms as
     * big-endian (`new BigInteger(byte[])`) silently corrupts min/max for
     * low-precision decimals.
     */
    private fun decodeDecimalUnscaled(value: ByteArray, physicalType: org.apache.parquet.format.Type?): BigInteger? =
        when (physicalType) {
            org.apache.parquet.format.Type.INT32 ->
                littleEndianIntOrNull(value)?.let { BigInteger.valueOf(it.toLong()) }
            org.apache.parquet.format.Type.INT64 ->
                littleEndianLongOrNull(value)?.let { BigInteger.valueOf(it) }
            // FIXED_LEN_BYTE_ARRAY / BINARY (and the unknown/test path): big-endian two's complement.
            org.apache.parquet.format.Type.FIXED_LEN_BYTE_ARRAY,
            org.apache.parquet.format.Type.BYTE_ARRAY,
            null -> BigInteger(value)
            else -> null
        }

    private fun physicalDecimalScale(leaf: PrimitiveType?, targetType: Type): Int? {
        if (targetType !is DecimalType) {
            return null
        }
        if (leaf == null) {
            return targetType.scale
        }
        return (leaf.logicalTypeAnnotation as? DecimalLogicalTypeAnnotation)?.scale
    }

    internal fun primitiveLeaves(schema: MessageType): List<PrimitiveType> {
        val leaves = mutableListOf<PrimitiveType>()
        fun visit(type: org.apache.parquet.schema.Type) {
            if (type.isPrimitive) {
                leaves += type.asPrimitiveType()
            }
            else {
                type.asGroupType().fields.forEach(::visit)
            }
        }
        schema.fields.forEach(::visit)
        return leaves
    }

    internal fun physicalType(leaf: PrimitiveType?): org.apache.parquet.format.Type? {
        if (leaf == null) {
            return null
        }
        return when (leaf.primitiveTypeName) {
            PrimitiveType.PrimitiveTypeName.BINARY -> org.apache.parquet.format.Type.BYTE_ARRAY
            else -> runCatching { org.apache.parquet.format.Type.valueOf(leaf.primitiveTypeName.name) }.getOrNull()
        }
    }

    private fun isUnsignedIntLeaf(leaf: PrimitiveType?): Boolean =
        (leaf?.logicalTypeAnnotation as? IntLogicalTypeAnnotation)?.isSigned == false

    private fun hasMinMax(columnMeta: org.apache.parquet.format.ColumnMetaData): Boolean =
        columnMeta.isSetStatistics &&
                columnMeta.statistics.isSetMin_value &&
                columnMeta.statistics.isSetMax_value

    private fun hasInexactBounds(statistics: org.apache.parquet.format.Statistics): Boolean =
        (statistics.isSetIs_min_value_exact() && !statistics.isIs_min_value_exact()) ||
                (statistics.isSetIs_max_value_exact() && !statistics.isIs_max_value_exact())

    private fun temporalUnit(leaf: PrimitiveType?, type: Type): TimeUnit? =
        when (val annotation = leaf?.logicalTypeAnnotation) {
            is TimestampLogicalTypeAnnotation -> annotation.unit
            is TimeLogicalTypeAnnotation -> annotation.unit
            else -> if (type is TimestampType) inferredTimestampUnit(type) else null
        }

    private fun inferredTimestampUnit(type: TimestampType): TimeUnit = when {
        type.precision <= 3 -> TimeUnit.MILLIS
        type.precision <= 6 -> TimeUnit.MICROS
        else -> TimeUnit.NANOS
    }

    private fun timestampInstant(value: Long, unit: TimeUnit): Instant {
        val unitsPerSecond = when (unit) {
            TimeUnit.MILLIS -> 1_000L
            TimeUnit.MICROS -> 1_000_000L
            TimeUnit.NANOS -> 1_000_000_000L
        }
        val nanosPerUnit = 1_000_000_000L / unitsPerSecond
        return Instant.ofEpochSecond(
                Math.floorDiv(value, unitsPerSecond),
                Math.floorMod(value, unitsPerSecond) * nanosPerUnit)
    }

    /**
     * Non-string DuckLake catalog types degraded to Trino `VARCHAR` (`uint128`, `interval`,
     * `variant`) produce lexicographic UTF-8 Parquet min/max bounds whose ordering disagrees with
     * the DuckLake catalog type (e.g., `'001'..'1'` cast to `UHUGEINT` becomes `[1, 1]` and drops
     * `'019'`). Omit catalog min/max bounds for these leaves while preserving value/null/size counts.
     */
    internal fun hasUnsafeCatalogBounds(leafType: Type, ducklakeType: String?): Boolean {
        if (leafType !is VarcharType || ducklakeType == null) {
            return false
        }
        return ducklakeType.trim().lowercase(Locale.ROOT) in UNSAFE_VARCHAR_CATALOG_STATS_TYPES
    }

    private val UNSAFE_VARCHAR_CATALOG_STATS_TYPES = setOf("uint128", "interval", "variant")

    private const val UUID_BYTES = 16

    private fun compareBounds(type: Type, left: String, right: String): Int? = when (type) {
        is RealType, is DoubleType -> compareFloatBounds(left, right)
        is TinyintType, is SmallintType, is IntegerType, is BigintType, is DecimalType ->
            runCatching { BigDecimal(left).compareTo(BigDecimal(right)) }.getOrNull()
        is BooleanType -> compareBooleanBounds(left, right)
        is DateType, is TimestampType, is TimestampWithTimeZoneType -> compareTemporalBounds(type, left, right)
        is TimeType -> DucklakeStatTypes.compareOrNull(left, right, "time")
        is VarcharType -> DucklakeStatTypes.compareOrNull(left, right, "varchar")
        is UuidType -> DucklakeStatTypes.compareOrNull(left, right, "uuid")
        else -> null
    }

    private fun compareTemporalBounds(type: Type, left: String, right: String): Int? {
        val a = DucklakeDuckdbTemporalParser.statKey(type, left) ?: return null
        val b = DucklakeDuckdbTemporalParser.statKey(type, right) ?: return null
        return a.compareTo(b)
    }

    private fun compareBooleanBounds(left: String, right: String): Int? {
        val a = parseBooleanBound(left) ?: return null
        val b = parseBooleanBound(right) ?: return null
        return a.compareTo(b)
    }

    private fun parseBooleanBound(value: String): Boolean? = when (value) {
        "true" -> true
        "false" -> false
        else -> null
    }

    private fun compareFloatBounds(left: String, right: String): Int? {
        val a = left.toDoubleOrNull() ?: return null
        val b = right.toDoubleOrNull() ?: return null
        if (a.isNaN() || b.isNaN()) {
            return null
        }
        return if (a == b) 0 else a.compareTo(b)
    }

    /**
     * Merges row-group bounds using typed comparison only; returns `null` (unknown file bounds)
     * whenever either value cannot be compared under [type], never falling back to lexical order.
     */
    private fun mergeBound(type: Type, current: String, incoming: String, takeMin: Boolean): String? {
        val cmp = when (type) {
            is RealType, is DoubleType -> compareFloatOrder(current, incoming)
            else -> compareBounds(type, current, incoming)
        } ?: return null
        return if (takeMin) (if (cmp <= 0) current else incoming) else (if (cmp >= 0) current else incoming)
    }

    /**
     * Compares IEEE-754 float/double stat text numerically (including `-Infinity`/`Infinity` and
     * signed zero order) without lexical fallback (`"-Infinity"` sorts after `"-1.0"` lexically).
     */
    private fun compareFloatOrder(left: String, right: String): Int? {
        val a = left.toDoubleOrNull() ?: return null
        val b = right.toDoubleOrNull() ?: return null
        if (a.isNaN() || b.isNaN()) {
            return null
        }
        return a.compareTo(b)
    }

    private fun isFloatTrinoType(type: Type): Boolean =
        type is RealType || type is DoubleType
}
