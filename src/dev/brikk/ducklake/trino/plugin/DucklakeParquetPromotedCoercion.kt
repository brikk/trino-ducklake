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
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.LongTimestampWithTimeZone
import io.trino.spi.type.MapType
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.RowType
import io.trino.spi.type.TimeZoneKey.UTC_KEY
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.Type
import io.trino.spi.type.TypeUtils.readNativeValue
import io.trino.spi.type.TypeUtils.writeNativeValue
import org.apache.parquet.schema.LogicalTypeAnnotation.DateLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

/**
 * Coerces a Parquet-decoded [Block] from a physical pre-promotion [readType] that `trino-parquet`
 * decodes natively into the catalog's promoted [targetType].
 *
 * Used for widening promotions that `trino-parquet`'s `ColumnReaderFactory` does not perform
 * directly:
 *  - signed/unsigned `INT32` / `INT64` -> `REAL` / `DOUBLE`
 *  - `INT32 (DATE)` -> `TIMESTAMP(p)` (all short and long precisions)
 *  - `INT64 (TIMESTAMP(MILLIS))` -> long `TIMESTAMP(p) WITH TIME ZONE` (e.g. DuckLake `timestamptz`)
 *
 * Nested containers (`ROW`, `ARRAY`, `MAP`) wrap child coercions so promoted fields inside structs,
 * lists, and maps coerce identically while preserving NULLs at every level.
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

    /**
     * Returns a [DucklakeBlockCoercion] when [physicalType] requires reader-side coercion to
     * materialize [targetType], or `null` when `trino-parquet` reads the pair natively (or when
     * the mismatch is not a supported promotion and should fail in `ColumnReaderFactory`).
     */
    fun primitiveCoercion(targetType: Type, physicalType: PrimitiveType): DucklakeBlockCoercion? {
        val primitiveName = physicalType.primitiveTypeName
        val annotation = physicalType.logicalTypeAnnotation
        return when (targetType) {
            REAL -> integerToFloatingCoercion(REAL, primitiveName, annotation)
            DOUBLE -> integerToFloatingCoercion(DOUBLE, primitiveName, annotation)
            is TimestampType -> dateToTimestampCoercion(targetType, primitiveName, annotation)
            is TimestampWithTimeZoneType -> timestampMillisToLongTimestampTzCoercion(targetType, primitiveName, annotation)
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

    internal fun unsignedIntToLong(raw: Int, bitWidth: Int): Long = when (bitWidth) {
        8 -> (raw and UNSIGNED_BYTE_MASK).toLong()
        16 -> (raw and UNSIGNED_SHORT_MASK).toLong()
        else -> Integer.toUnsignedLong(raw)
    }

    /** Exact IEEE-754 round-to-nearest-even conversion of unsigned 64-bit integer to double. */
    internal fun unsignedLongToDouble(raw: Long): Double =
        if (raw >= 0L) raw.toDouble()
        else ((raw ushr 1) or (raw and 1L)).toDouble() * 2.0

    /** Exact IEEE-754 round-to-nearest-even conversion of unsigned 64-bit integer to float. */
    internal fun unsignedLongToFloat(raw: Long): Float =
        if (raw >= 0L) raw.toFloat()
        else ((raw ushr 1) or (raw and 1L)).toFloat() * 2.0f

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
    internal fun dateDaysToNanoTimestampEpochMicros(days: Int): Long = try {
        Math.multiplyExact(days.toLong(), NANOS_PER_DAY)
        days.toLong() * MICROS_PER_DAY
    }
    catch (e: ArithmeticException) {
        throw TrinoException(
                NUMERIC_VALUE_OUT_OF_RANGE,
                "DATE value ($days days since epoch) cannot be promoted to TIMESTAMP(9) without nanosecond overflow",
                e)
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
                    LongTimestamp(dateDaysToNanoTimestampEpochMicros(DATE.getInt(source, position)), 0))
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
            val mapBuilder = builder as MapBlockBuilder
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
