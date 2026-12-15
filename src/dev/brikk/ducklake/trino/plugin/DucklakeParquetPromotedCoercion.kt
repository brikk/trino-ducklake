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

import io.airlift.slice.Slice
import io.airlift.slice.Slices
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.spi.TrinoException
import io.trino.spi.block.ArrayBlockBuilder
import io.trino.spi.block.Block
import io.trino.spi.block.BlockBuilder
import io.trino.spi.block.MapBlockBuilder
import io.trino.spi.block.RowBlockBuilder
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.Decimals
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.Int128
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.LongTimestampWithTimeZone
import io.trino.spi.type.MapType
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.RowType
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimeZoneKey.UTC_KEY
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.Type
import io.trino.spi.type.TypeUtils.readNativeValue
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.spi.type.VarbinaryType.VARBINARY
import io.trino.spi.type.VarcharType
import io.trino.spi.type.VarcharType.VARCHAR
import org.apache.parquet.schema.LogicalTypeAnnotation.DateLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.IntervalLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import java.math.BigDecimal
import java.math.BigInteger
import java.util.Locale

/**
 * Coerces a Parquet-decoded [Block] from a physical pre-promotion, unsigned, or interval [readType]
 * that `trino-parquet` decodes natively into the catalog's [targetType].
 *
 * Used for conversions that `trino-parquet`'s `ColumnReaderFactory` does not perform accurately:
 *  - unsigned `INT32` (`INTEGER(8/16/32, false)`) -> `BIGINT` (avoiding signed sign-extension)
 *  - unsigned `INT32` / `INT64` (`INTEGER(8/16/32/64, false)`) -> wide `DECIMAL(p, s)` (including
 *    `DECIMAL(20, 0)` for DuckLake `uint64`)
 *  - signed `INT32` / `INT64` -> `DECIMAL(p, s)` (including `DECIMAL(38, 0)` for DuckLake `int128`)
 *  - signed/unsigned `INT32` / `INT64` -> `REAL` / `DOUBLE`
 *  - UTF-8 wide-integer storage -> `REAL` / `DOUBLE`
 *  - `INT32 (DATE)` -> `TIMESTAMP(p)` (all short and long precisions)
 *  - `INT64 (TIMESTAMP(MILLIS/MICROS))` -> `TIMESTAMP(9)` with the DuckDB nanosecond range check
 *  - `INT64 (TIMESTAMP(MILLIS))` -> long `TIMESTAMP(p) WITH TIME ZONE` (e.g. DuckLake `timestamptz`)
 *  - `FIXED_LEN_BYTE_ARRAY(12) (INTERVAL)` -> `VARCHAR` (decoded into DuckDB interval text rather
 *    than leaking raw 12-byte binary payloads)
 *
 * Nested containers (`ROW`, `ARRAY`, `MAP`) wrap child coercions so coerced fields inside structs,
 * lists, and maps decode identically while preserving NULLs at every level.
 */
internal interface DucklakeBlockCoercion {
    val readType: Type
    val targetType: Type

    fun coerce(block: Block): Block {
        val builder = targetType.createBlockBuilder(null, block.positionCount)
        for (position in 0 until block.positionCount) {
            appendPosition(block, position, builder)
        }
        return builder.build()
    }

    fun appendPosition(source: Block, position: Int, builder: BlockBuilder)
}

internal object DucklakeParquetPromotedCoercion {
    private const val MICROS_PER_DAY = 86_400_000_000L
    private const val NANOS_PER_DAY = 86_400_000_000_000L
    private const val UNSIGNED_BYTE_MASK = 0xFF
    private const val UNSIGNED_SHORT_MASK = 0xFFFF
    private const val UINT8_MAX_DIGITS = 3
    private const val UINT16_MAX_DIGITS = 5
    private const val UINT32_MAX_DIGITS = 10
    private const val UINT64_MAX_DIGITS = 20
    private const val UINT128_BITS = 128
    private val WIDE_INTEGER_TEXT = Regex("0|-?[1-9][0-9]{0,38}")
    internal const val INTERVAL_BYTE_LENGTH = 12
    private const val MONTHS_PER_YEAR = 12
    private const val MICROS_PER_MILLI = 1_000L
    private const val MICROS_PER_SECOND = 1_000_000L
    private const val SECONDS_PER_HOUR = 3_600L
    private const val SECONDS_PER_MINUTE = 60L

    internal fun isIntervalLeaf(physicalType: PrimitiveType?): Boolean =
        physicalType?.logicalTypeAnnotation is IntervalLogicalTypeAnnotation

    /**
     * Returns the unsigned bit width (`8`, `16`, `32`, or `64`) when [physicalType] is a valid
     * unsigned Parquet integer leaf (`INT32` 8/16/32-bit or `INT64` 64-bit), or `null` otherwise.
     */
    internal fun unsignedIntBitWidth(physicalType: PrimitiveType): Int? {
        val intAnnotation = physicalType.logicalTypeAnnotation as? IntLogicalTypeAnnotation ?: return null
        if (intAnnotation.isSigned) {
            return null
        }
        return when (physicalType.primitiveTypeName) {
            PrimitiveTypeName.INT32 -> intAnnotation.bitWidth.takeIf { it == 8 || it == 16 || it == 32 }
            PrimitiveTypeName.INT64 -> intAnnotation.bitWidth.takeIf { it == 64 }
            else -> null
        }
    }

    /**
     * Minimum decimal integer digits (`precision - scale`) required to represent every value of an
     * unsigned Parquet integer leaf losslessly, or `null` when [physicalType] is not a supported
     * unsigned integer leaf (`INT32` 8/16/32-bit or `INT64` 64-bit).
     */
    internal fun unsignedDecimalMinIntegerDigits(physicalType: PrimitiveType): Int? =
        when (unsignedIntBitWidth(physicalType)) {
            8 -> UINT8_MAX_DIGITS
            16 -> UINT16_MAX_DIGITS
            32 -> UINT32_MAX_DIGITS
            64 -> UINT64_MAX_DIGITS
            else -> null
        }

    /**
     * Returns a [DucklakeBlockCoercion] when [physicalType] requires reader-side coercion to
     * materialize [targetType], or `null` when `trino-parquet` reads the pair natively (or when
     * the mismatch is not a supported conversion and should fail in `ColumnReaderFactory`).
     *
     * Throws `NOT_SUPPORTED` explicitly when a target cannot represent the full source integer
     * range, preventing silent fallback to `trino-parquet`'s signed or unscaled decimal decoders.
     */
    fun primitiveCoercion(targetType: Type, physicalType: PrimitiveType): DucklakeBlockCoercion? {
        val primitiveName = physicalType.primitiveTypeName
        val annotation = physicalType.logicalTypeAnnotation
        if (annotation is IntervalLogicalTypeAnnotation) {
            return intervalCoercion(targetType, physicalType)
        }
        return when (targetType) {
            TINYINT, SMALLINT, INTEGER, BIGINT -> integerTargetCoercion(targetType, physicalType)
            is DecimalType -> unsignedIntToDecimalCoercion(targetType, physicalType)
                    ?: signedIntToDecimalCoercion(targetType, physicalType)
            REAL -> numericToFloatingCoercion(REAL, primitiveName, annotation)
            DOUBLE -> numericToFloatingCoercion(DOUBLE, primitiveName, annotation)
            is TimestampType -> dateToTimestampCoercion(targetType, primitiveName, annotation)
                    ?: timestampToNanosCoercion(targetType, primitiveName, annotation)
            is TimestampWithTimeZoneType -> timestampMillisToLongTimestampTzCoercion(targetType, primitiveName, annotation)
            is VarcharType -> varcharTargetCoercion(targetType, physicalType)
            else -> null
        }
    }

    fun rowCoercion(
            readType: RowType,
            targetType: RowType,
            fieldCoercions: List<DucklakeBlockCoercion?>): DucklakeBlockCoercion =
        RowCoercion(readType, targetType, fieldCoercions)

    fun arrayCoercion(
            readType: ArrayType,
            targetType: ArrayType,
            elementCoercion: DucklakeBlockCoercion): DucklakeBlockCoercion =
        ArrayCoercion(readType, targetType, elementCoercion)

    fun mapCoercion(
            readType: MapType,
            targetType: MapType,
            keyCoercion: DucklakeBlockCoercion?,
            valueCoercion: DucklakeBlockCoercion?): DucklakeBlockCoercion =
        MapCoercion(readType, targetType, keyCoercion, valueCoercion)

    private fun integerTargetCoercion(targetType: Type, physicalType: PrimitiveType): DucklakeBlockCoercion? {
        val intAnnotation = physicalType.logicalTypeAnnotation as? IntLogicalTypeAnnotation ?: return null
        if (intAnnotation.isSigned) {
            return null
        }
        val bitWidth = unsignedIntBitWidth(physicalType)
            ?: throw unsupportedUnsignedTarget(physicalType, targetType, null)
        return when {
            targetType == BIGINT && bitWidth in setOf(8, 16, 32) -> UnsignedInt32ToBigint(bitWidth)
            targetType == INTEGER && bitWidth in setOf(8, 16) -> null
            targetType == SMALLINT && bitWidth == 8 -> null
            else -> throw unsupportedUnsignedTarget(physicalType, targetType, null)
        }
    }

    private fun unsignedIntToDecimalCoercion(
            targetType: DecimalType,
            physicalType: PrimitiveType): DucklakeBlockCoercion? {
        val intAnnotation = physicalType.logicalTypeAnnotation as? IntLogicalTypeAnnotation ?: return null
        if (intAnnotation.isSigned) {
            return null
        }
        val requiredDigits = unsignedDecimalMinIntegerDigits(physicalType)
        val integerDigits = targetType.precision - targetType.scale
        if (requiredDigits == null || integerDigits < requiredDigits) {
            throw unsupportedUnsignedTarget(physicalType, targetType, requiredDigits)
        }
        return when (physicalType.primitiveTypeName) {
            PrimitiveTypeName.INT32 -> UnsignedInt32ToDecimal(intAnnotation.bitWidth, targetType)
            else -> UnsignedInt64ToDecimal(targetType)
        }
    }

    private fun signedIntToDecimalCoercion(
            targetType: DecimalType,
            physicalType: PrimitiveType): DucklakeBlockCoercion? {
        val physicalWidth = when (physicalType.primitiveTypeName) {
            PrimitiveTypeName.INT32 -> 32
            PrimitiveTypeName.INT64 -> 64
            else -> return null
        }
        val bitWidth = when (val annotation = physicalType.logicalTypeAnnotation) {
            null -> physicalWidth
            is IntLogicalTypeAnnotation -> {
                if (!annotation.isSigned) return null
                annotation.bitWidth
            }
            else -> return null
        }
        val requiredDigits = when {
            physicalWidth == 32 && bitWidth == 8 -> 3
            physicalWidth == 32 && bitWidth == 16 -> 5
            physicalWidth == 32 && bitWidth == 32 -> 10
            physicalWidth == 64 && bitWidth == 64 -> 19
            else -> return null
        }
        val integerDigits = targetType.precision - targetType.scale
        if (integerDigits < requiredDigits) {
            throw TrinoException(
                    NOT_SUPPORTED,
                    "Cannot read signed Parquet column '${physicalType.name}' ($physicalType) as $targetType: " +
                            "target has $integerDigits integer digits, requires at least $requiredDigits")
        }
        val readType = if (physicalWidth == 32) INTEGER else BIGINT
        return SignedIntToDecimal(readType, targetType, bitWidth)
    }

    private fun unsupportedUnsignedTarget(
            physicalType: PrimitiveType,
            targetType: Type,
            requiredDigits: Int?): TrinoException {
        val detail = if (requiredDigits != null && targetType is DecimalType) {
            "target has ${targetType.precision - targetType.scale} integer digits, requires at least $requiredDigits"
        }
        else {
            "target type cannot represent full unsigned range"
        }
        return TrinoException(
                NOT_SUPPORTED,
                "Cannot read unsigned Parquet column '${physicalType.name}' ($physicalType) as $targetType: $detail")
    }

    private fun numericToFloatingCoercion(
            targetType: Type,
            primitiveName: PrimitiveTypeName,
            annotation: org.apache.parquet.schema.LogicalTypeAnnotation?): DucklakeBlockCoercion? {
        if (annotation is DecimalLogicalTypeAnnotation) {
            return decimalToFloatingCoercion(targetType, primitiveName, annotation)
        }
        if (primitiveName == PrimitiveTypeName.BINARY && annotation is StringLogicalTypeAnnotation) {
            return WideIntegerTextToFloating(targetType)
        }
        return integerToFloatingCoercion(targetType, primitiveName, annotation)
    }

    private fun decimalToFloatingCoercion(
            targetType: Type,
            primitiveName: PrimitiveTypeName,
            annotation: DecimalLogicalTypeAnnotation): DucklakeBlockCoercion? {
        if (primitiveName !in DECIMAL_PRIMITIVES) {
            return null
        }
        val precision = annotation.precision
        val scale = annotation.scale
        if (precision !in 1..Decimals.MAX_PRECISION || scale !in 0..precision) {
            return null
        }
        val readDecimalType = DecimalType.createDecimalType(precision, scale)
        return when (targetType) {
            REAL -> DecimalToReal(readDecimalType)
            DOUBLE -> DecimalToDouble(readDecimalType)
            else -> null
        }
    }

    private val DECIMAL_PRIMITIVES = setOf(
            PrimitiveTypeName.INT32,
            PrimitiveTypeName.INT64,
            PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
            PrimitiveTypeName.BINARY)

    private fun integerToFloatingCoercion(
            targetType: Type,
            primitiveName: PrimitiveTypeName,
            annotation: org.apache.parquet.schema.LogicalTypeAnnotation?): DucklakeBlockCoercion? {
        if (annotation != null && annotation !is IntLogicalTypeAnnotation) {
            return null
        }
        val unsigned = annotation is IntLogicalTypeAnnotation && !annotation.isSigned
        val bitWidth = annotation?.bitWidth
        return when (primitiveName) {
            PrimitiveTypeName.INT32 -> when {
                !unsigned && targetType == REAL -> SignedInt32ToReal
                !unsigned && targetType == DOUBLE -> SignedInt32ToDouble
                unsigned && targetType == REAL -> UnsignedInt32ToReal(bitWidth ?: 32)
                unsigned && targetType == DOUBLE -> UnsignedInt32ToDouble(bitWidth ?: 32)
                else -> null
            }
            PrimitiveTypeName.INT64 -> when {
                !unsigned && targetType == REAL -> SignedInt64ToReal
                !unsigned && targetType == DOUBLE -> SignedInt64ToDouble
                unsigned && targetType == REAL -> UnsignedInt64ToReal
                unsigned && targetType == DOUBLE -> UnsignedInt64ToDouble
                else -> null
            }
            else -> null
        }
    }

    private fun dateToTimestampCoercion(
            targetType: TimestampType,
            primitiveName: PrimitiveTypeName,
            annotation: org.apache.parquet.schema.LogicalTypeAnnotation?): DucklakeBlockCoercion? {
        if (primitiveName != PrimitiveTypeName.INT32 || annotation !is DateLogicalTypeAnnotation) {
            return null
        }
        return if (targetType.isShort) DateToShortTimestamp(targetType) else DateToLongTimestamp(targetType)
    }

    private fun timestampMillisToLongTimestampTzCoercion(
            targetType: TimestampWithTimeZoneType,
            primitiveName: PrimitiveTypeName,
            annotation: org.apache.parquet.schema.LogicalTypeAnnotation?): DucklakeBlockCoercion? {
        val isMillisTimestamp = primitiveName == PrimitiveTypeName.INT64 &&
                (annotation as? TimestampLogicalTypeAnnotation)?.unit == TimeUnit.MILLIS
        if (targetType.isShort || !isMillisTimestamp) {
            return null
        }
        return TimestampMillisToLongTimestampTz(targetType)
    }

    private fun timestampToNanosCoercion(
            targetType: TimestampType,
            primitiveName: PrimitiveTypeName,
            annotation: org.apache.parquet.schema.LogicalTypeAnnotation?): DucklakeBlockCoercion? {
        if (targetType.precision != 9 || primitiveName != PrimitiveTypeName.INT64) {
            return null
        }
        if (annotation !is TimestampLogicalTypeAnnotation || annotation.isAdjustedToUTC) {
            return null
        }
        return when (annotation.unit) {
            TimeUnit.MILLIS -> TimestampToNanos(targetType, MICROS_PER_MILLI)
            TimeUnit.MICROS -> TimestampToNanos(targetType, 1)
            else -> null
        }
    }

    private fun intervalCoercion(targetType: Type, physicalType: PrimitiveType): DucklakeBlockCoercion {
        if (physicalType.primitiveTypeName != PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY ||
                physicalType.typeLength != INTERVAL_BYTE_LENGTH) {
            throw TrinoException(
                    NOT_SUPPORTED,
                    "Cannot read Parquet INTERVAL column '${physicalType.name}' ($physicalType) as $targetType: " +
                            "expected FIXED_LEN_BYTE_ARRAY($INTERVAL_BYTE_LENGTH)")
        }
        if (targetType !is VarcharType || !targetType.isUnbounded) {
            throw TrinoException(
                    NOT_SUPPORTED,
                    "Cannot read Parquet INTERVAL column '${physicalType.name}' ($physicalType) as $targetType")
        }
        return ParquetIntervalToVarchar
    }

    private fun varcharTargetCoercion(targetType: VarcharType, physicalType: PrimitiveType): DucklakeBlockCoercion? {
        if (physicalType.primitiveTypeName == PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY) {
            throw TrinoException(
                    NOT_SUPPORTED,
                    "Cannot read Parquet FIXED_LEN_BYTE_ARRAY column '${physicalType.name}' ($physicalType) as $targetType")
        }
        return null
    }

    /**
     * Decodes a 12-byte little-endian Parquet `INTERVAL` (`FIXED_LEN_BYTE_ARRAY(12)`) payload into
     * DuckDB's `Interval::ToString` text representation.
     *
     * Matches DuckDB's `ParquetIntervalToInterval`: bytes 0..3 and 4..7 are loaded as 32-bit
     * little-endian signed months and days, while bytes 8..11 are loaded as an unsigned 32-bit
     * millisecond count widened to signed 64-bit microseconds (`uint32 * 1000`).
     */
    internal fun decodeParquetIntervalToText(slice: Slice): String {
        if (slice.length() != INTERVAL_BYTE_LENGTH) {
            throw TrinoException(
                    GENERIC_INTERNAL_ERROR,
                    "Corrupt Parquet INTERVAL payload: expected $INTERVAL_BYTE_LENGTH bytes, got ${slice.length()}")
        }
        val months = readLittleEndianInt(slice, 0)
        val days = readLittleEndianInt(slice, 4)
        val millis = Integer.toUnsignedLong(readLittleEndianInt(slice, 8))
        return formatDuckdbInterval(months, days, millis * MICROS_PER_MILLI)
    }

    /**
     * Formats `(months, days, micros)` using DuckDB's `Interval::ToString` grammar, handling mixed
     * signs, fractional-second trailing-zero trimming, and `Int.MIN_VALUE` / `Long.MIN_VALUE`
     * without signed-negation overflow.
     */
    internal fun formatDuckdbInterval(months: Int, days: Int, micros: Long): String =
        formatDuckdbInterval(months.toLong(), days.toLong(), micros)

    internal fun formatDuckdbInterval(months: Long, days: Long, micros: Long): String {
        val years = months / MONTHS_PER_YEAR
        val remMonths = months % MONTHS_PER_YEAR
        val parts = ArrayList<String>(4)
        if (years != 0L) {
            parts += if (years == 1L || years == -1L) "$years year" else "$years years"
        }
        if (remMonths != 0L) {
            parts += if (remMonths == 1L || remMonths == -1L) "$remMonths month" else "$remMonths months"
        }
        if (days != 0L) {
            parts += if (days == 1L || days == -1L) "$days day" else "$days days"
        }
        if (micros != 0L || parts.isEmpty()) {
            parts += formatIntervalMicros(micros)
        }
        return parts.joinToString(" ")
    }

    private fun formatIntervalMicros(micros: Long): String {
        val negative = micros < 0L
        // Unsigned 64-bit magnitude handles Long.MIN_VALUE (-2^63 -> unsigned 2^63) without overflow.
        val absMicros = if (negative) -micros else micros
        val totalSeconds = java.lang.Long.divideUnsigned(absMicros, MICROS_PER_SECOND)
        val fracMicros = java.lang.Long.remainderUnsigned(absMicros, MICROS_PER_SECOND)
        val hours = java.lang.Long.divideUnsigned(totalSeconds, SECONDS_PER_HOUR)
        val remSeconds = java.lang.Long.remainderUnsigned(totalSeconds, SECONDS_PER_HOUR)
        val minutes = remSeconds / SECONDS_PER_MINUTE
        val seconds = remSeconds % SECONDS_PER_MINUTE
        val base = String.format(Locale.ROOT, "%s%02d:%02d:%02d", if (negative) "-" else "", hours, minutes, seconds)
        if (fracMicros == 0L) {
            return base
        }
        return "$base.${fracMicros.toString().padStart(6, '0').trimEnd('0')}"
    }

    private fun readLittleEndianInt(slice: Slice, offset: Int): Int =
        (slice.getByte(offset).toInt() and UNSIGNED_BYTE_MASK) or
                ((slice.getByte(offset + 1).toInt() and UNSIGNED_BYTE_MASK) shl 8) or
                ((slice.getByte(offset + 2).toInt() and UNSIGNED_BYTE_MASK) shl 16) or
                ((slice.getByte(offset + 3).toInt() and UNSIGNED_BYTE_MASK) shl 24)

    internal fun unsignedIntToLong(raw: Int, bitWidth: Int): Long = when (bitWidth) {
        8 -> (raw and UNSIGNED_BYTE_MASK).toLong()
        16 -> (raw and UNSIGNED_SHORT_MASK).toLong()
        else -> Integer.toUnsignedLong(raw)
    }

    /** Exact unsigned 64-bit integer conversion to signed 128-bit Trino decimal unscaled value. */
    internal fun unsignedLongToInt128(raw: Long, scaleFactor: BigInteger? = null): Int128 {
        val unsigned = Int128.valueOf(0L, raw)
        return if (scaleFactor == null) unsigned else Int128.valueOf(unsigned.toBigInteger().multiply(scaleFactor))
    }

    /** Exact IEEE-754 round-to-nearest-even conversion of unsigned 64-bit integer to double. */
    internal fun unsignedLongToDouble(raw: Long): Double =
        if (raw >= 0L) raw.toDouble()
        else ((raw ushr 1) or (raw and 1L)).toDouble() * 2.0

    /** Exact IEEE-754 round-to-nearest-even conversion of unsigned 64-bit integer to float. */
    internal fun unsignedLongToFloat(raw: Long): Float =
        if (raw >= 0L) raw.toFloat()
        else ((raw ushr 1) or (raw and 1L)).toFloat() * 2.0f

    /**
     * Exact IEEE-754 round-to-nearest-even conversion of arbitrary-precision integer to `REAL`.
     *
     * Matches DuckDB's `UHUGEINT -> FLOAT` promotion semantics: unsigned 128-bit values
     * (`0 <= value < 2^128`) at or above `(2 - 2^-24) * 2^127` round to `+Infinity`, while
     * out-of-domain values (`< 0` or `>= 2^128`) that overflow `REAL` are rejected with
     * [NUMERIC_VALUE_OUT_OF_RANGE].
     */
    internal fun bigIntegerToFloat(value: BigInteger): Float {
        val result = if (value.signum() >= 0 && value.bitLength() <= 64) {
            unsignedLongToFloat(value.toLong())
        }
        else {
            value.toFloat()
        }
        val withinUint128 = value.signum() >= 0 && value.bitLength() <= UINT128_BITS
        if (!result.isFinite() && !withinUint128) {
            throw TrinoException(
                    NUMERIC_VALUE_OUT_OF_RANGE,
                    "Integer value $value overflows REAL without finite representation")
        }
        return result
    }

    /**
     * Exact IEEE-754 round-to-nearest-even conversion of arbitrary-precision integer to `DOUBLE`,
     * rejecting finite values that would overflow to `±Infinity`.
     */
    internal fun bigIntegerToDouble(value: BigInteger): Double {
        val result = if (value.signum() >= 0 && value.bitLength() <= 64) {
            unsignedLongToDouble(value.toLong())
        }
        else {
            value.toDouble()
        }
        if (!result.isFinite()) {
            throw TrinoException(
                    NUMERIC_VALUE_OUT_OF_RANGE,
                    "Integer value $value overflows DOUBLE without finite representation")
        }
        return result
    }

    /**
     * Exact IEEE-754 round-to-nearest-even conversion of `BigDecimal` to `REAL`, rejecting finite
     * values that would overflow to `±Infinity`.
     */
    internal fun bigDecimalToFloat(value: BigDecimal): Float {
        val result = value.toFloat()
        if (!result.isFinite()) {
            throw TrinoException(
                    NUMERIC_VALUE_OUT_OF_RANGE,
                    "Decimal value $value overflows REAL without finite representation")
        }
        return result
    }

    /**
     * Exact IEEE-754 round-to-nearest-even conversion of `BigDecimal` to `DOUBLE`, rejecting finite
     * values that would overflow to `±Infinity`.
     */
    internal fun bigDecimalToDouble(value: BigDecimal): Double {
        val result = value.toDouble()
        if (!result.isFinite()) {
            throw TrinoException(
                    NUMERIC_VALUE_OUT_OF_RANGE,
                    "Decimal value $value overflows DOUBLE without finite representation")
        }
        return result
    }

    internal fun dateDaysToEpochMicros(days: Int): Long = try {
        Math.multiplyExact(days.toLong(), MICROS_PER_DAY)
    }
    catch (e: ArithmeticException) {
        throw TrinoException(
                NUMERIC_VALUE_OUT_OF_RANGE,
                "DATE value ($days days since epoch) cannot be promoted to TIMESTAMP without overflow",
                e)
    }

    /**
     * Validates that a DATE epoch-day value fits in signed 64-bit Parquet/DuckDB `TIMESTAMP_NS`
     * nanoseconds (`1677-09-22`..`2262-04-11`) before materializing a Trino `LongTimestamp`.
     */
    internal fun dateDaysToNanoTimestampEpochMicros(days: Long): Long = try {
        Math.multiplyExact(days, NANOS_PER_DAY)
        days * MICROS_PER_DAY
    }
    catch (e: ArithmeticException) {
        throw TrinoException(
                NUMERIC_VALUE_OUT_OF_RANGE,
                "DATE value ($days days since epoch) cannot be promoted to TIMESTAMP(9) without nanosecond overflow",
                e)
    }

    private class UnsignedInt32ToBigint(private val bitWidth: Int) : DucklakeBlockCoercion {
        override val readType: Type = INTEGER
        override val targetType: Type = BIGINT

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else BIGINT.writeLong(builder, unsignedIntToLong(INTEGER.getInt(source, position), bitWidth))
        }
    }

    private class UnsignedInt32ToDecimal(
            private val bitWidth: Int,
            override val targetType: DecimalType) : DucklakeBlockCoercion {
        override val readType: Type = INTEGER
        private val scaleFactor: BigInteger? =
                if (targetType.scale == 0) null else BigInteger.TEN.pow(targetType.scale)
        private val shortScaleFactor: Long =
                if (targetType.isShort) scaleFactor?.longValueExact() ?: 1L else 1L

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) {
                builder.appendNull()
                return
            }
            val unsigned = unsignedIntToLong(INTEGER.getInt(source, position), bitWidth)
            if (targetType.isShort) {
                targetType.writeLong(builder, unsigned * shortScaleFactor)
            }
            else {
                val unscaled = if (scaleFactor == null) {
                    Int128.valueOf(0L, unsigned)
                }
                else {
                    Int128.valueOf(BigInteger.valueOf(unsigned).multiply(scaleFactor))
                }
                targetType.writeObject(builder, unscaled)
            }
        }
    }

    private class UnsignedInt64ToDecimal(override val targetType: DecimalType) : DucklakeBlockCoercion {
        override val readType: Type = BIGINT
        private val scaleFactor: BigInteger? =
                if (targetType.scale == 0) null else BigInteger.TEN.pow(targetType.scale)

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else targetType.writeObject(builder, unsignedLongToInt128(BIGINT.getLong(source, position), scaleFactor))
        }
    }

    private class SignedIntToDecimal(
            override val readType: Type,
            override val targetType: DecimalType,
            bitWidth: Int) : DucklakeBlockCoercion {
        private val signedMax = Long.MAX_VALUE shr (Long.SIZE_BITS - bitWidth)
        private val signedRange = (-signedMax - 1)..signedMax
        private val scaleFactor = BigInteger.TEN.pow(targetType.scale)
        private val shortScaleFactor = if (targetType.isShort) scaleFactor.longValueExact() else 1L

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) {
                builder.appendNull()
                return
            }
            val value = readType.getLong(source, position)
            if (value !in signedRange) {
                throw TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Parquet integer $value is outside its declared signed range")
            }
            // The full signed source range fits in precision - scale digits (checked at planning).
            if (targetType.isShort) {
                targetType.writeLong(builder, value * shortScaleFactor)
            }
            else {
                val unscaled = if (targetType.scale == 0) Int128.valueOf(value)
                else Int128.valueOf(BigInteger.valueOf(value).multiply(scaleFactor))
                targetType.writeObject(builder, unscaled)
            }
        }
    }

    private object SignedInt32ToReal : DucklakeBlockCoercion {
        override val readType: Type = INTEGER
        override val targetType: Type = REAL

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else REAL.writeFloat(builder, INTEGER.getInt(source, position).toFloat())
        }
    }

    private object SignedInt32ToDouble : DucklakeBlockCoercion {
        override val readType: Type = INTEGER
        override val targetType: Type = DOUBLE

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else DOUBLE.writeDouble(builder, INTEGER.getInt(source, position).toDouble())
        }
    }

    private object SignedInt64ToReal : DucklakeBlockCoercion {
        override val readType: Type = BIGINT
        override val targetType: Type = REAL

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else REAL.writeFloat(builder, BIGINT.getLong(source, position).toFloat())
        }
    }

    private object SignedInt64ToDouble : DucklakeBlockCoercion {
        override val readType: Type = BIGINT
        override val targetType: Type = DOUBLE

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else DOUBLE.writeDouble(builder, BIGINT.getLong(source, position).toDouble())
        }
    }

    private class UnsignedInt32ToReal(private val bitWidth: Int) : DucklakeBlockCoercion {
        override val readType: Type = INTEGER
        override val targetType: Type = REAL

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else REAL.writeFloat(builder, unsignedIntToLong(INTEGER.getInt(source, position), bitWidth).toFloat())
        }
    }

    private class UnsignedInt32ToDouble(private val bitWidth: Int) : DucklakeBlockCoercion {
        override val readType: Type = INTEGER
        override val targetType: Type = DOUBLE

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else DOUBLE.writeDouble(builder, unsignedIntToLong(INTEGER.getInt(source, position), bitWidth).toDouble())
        }
    }

    private object UnsignedInt64ToReal : DucklakeBlockCoercion {
        override val readType: Type = BIGINT
        override val targetType: Type = REAL

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else REAL.writeFloat(builder, unsignedLongToFloat(BIGINT.getLong(source, position)))
        }
    }

    private object UnsignedInt64ToDouble : DucklakeBlockCoercion {
        override val readType: Type = BIGINT
        override val targetType: Type = DOUBLE

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else DOUBLE.writeDouble(builder, unsignedLongToDouble(BIGINT.getLong(source, position)))
        }
    }

    private class DecimalToReal(override val readType: DecimalType) : DucklakeBlockCoercion {
        override val targetType: Type = REAL

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) {
                builder.appendNull()
            }
            else {
                REAL.writeFloat(builder, bigDecimalToFloat(readDecimal(readType, source, position)))
            }
        }
    }

    private class WideIntegerTextToFloating(override val targetType: Type) : DucklakeBlockCoercion {
        override val readType: Type = VARCHAR

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) {
                builder.appendNull()
                return
            }
            val text = VARCHAR.getSlice(source, position).toStringUtf8()
            val value = text.takeIf(WIDE_INTEGER_TEXT::matches)?.toBigInteger()
            val rangeBits = if (text.startsWith('-')) UINT128_BITS - 1 else UINT128_BITS
            if (value == null || value.bitLength() > rangeBits) {
                throw TrinoException(INVALID_CAST_ARGUMENT, "Invalid 128-bit integer text for Parquet promotion to $targetType")
            }
            if (targetType == REAL) {
                REAL.writeFloat(builder, bigIntegerToFloat(value))
            }
            else {
                DOUBLE.writeDouble(builder, bigIntegerToDouble(value))
            }
        }
    }

    private class DecimalToDouble(override val readType: DecimalType) : DucklakeBlockCoercion {
        override val targetType: Type = DOUBLE

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) {
                builder.appendNull()
            }
            else {
                DOUBLE.writeDouble(builder, bigDecimalToDouble(readDecimal(readType, source, position)))
            }
        }
    }

    private fun readDecimal(type: DecimalType, source: Block, position: Int): BigDecimal =
        if (type.isShort) {
            BigDecimal.valueOf(type.getLong(source, position), type.scale)
        }
        else {
            BigDecimal((type.getObject(source, position) as Int128).toBigInteger(), type.scale)
        }

    private class DateToShortTimestamp(override val targetType: TimestampType) : DucklakeBlockCoercion {
        override val readType: Type = DATE

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else targetType.writeLong(builder, dateDaysToEpochMicros(DATE.getInt(source, position)))
        }
    }

    private class DateToLongTimestamp(override val targetType: TimestampType) : DucklakeBlockCoercion {
        override val readType: Type = DATE

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else targetType.writeObject(
                    builder,
                    LongTimestamp(dateDaysToNanoTimestampEpochMicros(DATE.getLong(source, position)), 0))
        }
    }

    private class TimestampToNanos(
            override val targetType: TimestampType,
            private val microsPerUnit: Long) : DucklakeBlockCoercion {
        override val readType: Type = BIGINT

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) {
                builder.appendNull()
                return
            }
            val micros = try {
                Math.multiplyExact(BIGINT.getLong(source, position), microsPerUnit)
            }
            catch (e: ArithmeticException) {
                throw TrinoException(
                        NUMERIC_VALUE_OUT_OF_RANGE, "Timestamp value is out of INT64 nanosecond range for $targetType", e)
            }
            targetType.writeObject(builder, DucklakeTimestampValues.requireTimestampNsRange(LongTimestamp(micros, 0)))
        }
    }

    private class TimestampMillisToLongTimestampTz(
            override val targetType: TimestampWithTimeZoneType) : DucklakeBlockCoercion {
        override val readType: Type = BIGINT

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) builder.appendNull()
            else targetType.writeObject(
                    builder,
                    LongTimestampWithTimeZone.fromEpochMillisAndFraction(BIGINT.getLong(source, position), 0, UTC_KEY))
        }
    }

    private object ParquetIntervalToVarchar : DucklakeBlockCoercion {
        override val readType: Type = VARBINARY
        override val targetType: Type = VARCHAR

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            if (source.isNull(position)) {
                builder.appendNull()
            }
            else {
                VARCHAR.writeSlice(builder, Slices.utf8Slice(decodeParquetIntervalToText(VARBINARY.getSlice(source, position))))
            }
        }
    }

    private class RowCoercion(
            override val readType: RowType,
            override val targetType: RowType,
            private val fieldCoercions: List<DucklakeBlockCoercion?>) : DucklakeBlockCoercion {
        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            val rowBuilder = builder as RowBlockBuilder
            if (source.isNull(position)) {
                rowBuilder.appendNull()
                return
            }
            val row = readType.getObject(source, position)
            rowBuilder.buildEntry<RuntimeException> { fieldBuilders ->
                targetType.fields.forEachIndexed { index, field ->
                    val fieldBlock = row.getRawFieldBlock(index)
                    val childCoercion = fieldCoercions[index]
                    if (childCoercion != null) {
                        childCoercion.appendPosition(fieldBlock, row.rawIndex, fieldBuilders[index])
                    }
                    else {
                        writeNativeValue(field.type, fieldBuilders[index], readNativeValue(field.type, fieldBlock, row.rawIndex))
                    }
                }
            }
        }
    }

    private class ArrayCoercion(
            override val readType: ArrayType,
            override val targetType: ArrayType,
            private val elementCoercion: DucklakeBlockCoercion) : DucklakeBlockCoercion {
        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            val arrayBuilder = builder as ArrayBlockBuilder
            if (source.isNull(position)) {
                arrayBuilder.appendNull()
                return
            }
            val elements = readType.getObject(source, position)
            arrayBuilder.buildEntry<RuntimeException> { elementBuilder ->
                for (index in 0 until elements.positionCount) {
                    elementCoercion.appendPosition(elements, index, elementBuilder)
                }
            }
        }
    }

    private class MapCoercion(
            override val readType: MapType,
            override val targetType: MapType,
            private val keyCoercion: DucklakeBlockCoercion?,
            private val valueCoercion: DucklakeBlockCoercion?) : DucklakeBlockCoercion {
        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            // Validate coerced map key uniqueness eagerly during block build (before page return)
            // using IS NOT DISTINCT FROM semantics matching DuckDB (rejects lossy key collisions,
            // -0.0/+0.0, duplicate NaN, and duplicate composite keys containing NULL fields).
            val mapBuilder = (builder as MapBlockBuilder).strictNotDistinctFrom()
            if (source.isNull(position)) {
                mapBuilder.appendNull()
                return
            }
            val map = readType.getObject(source, position)
            mapBuilder.buildEntry<RuntimeException> { keyBuilder, valueBuilder ->
                for (index in 0 until map.size) {
                    val rawIndex = map.rawOffset + index
                    if (keyCoercion != null) {
                        keyCoercion.appendPosition(map.rawKeyBlock, rawIndex, keyBuilder)
                    }
                    else {
                        writeNativeValue(targetType.keyType, keyBuilder, readNativeValue(targetType.keyType, map.rawKeyBlock, rawIndex))
                    }
                    if (valueCoercion != null) {
                        valueCoercion.appendPosition(map.rawValueBlock, rawIndex, valueBuilder)
                    }
                    else {
                        writeNativeValue(targetType.valueType, valueBuilder, readNativeValue(targetType.valueType, map.rawValueBlock, rawIndex))
                    }
                }
            }
        }
    }
}
