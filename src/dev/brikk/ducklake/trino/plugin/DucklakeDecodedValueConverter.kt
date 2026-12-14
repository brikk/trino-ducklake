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

import dev.brikk.ducklake.catalog.DucklakeInterval
import io.airlift.slice.Slice
import io.airlift.slice.Slices
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.spi.TrinoException
import io.trino.spi.block.Block
import io.trino.spi.block.DuplicateMapKeyException
import io.trino.spi.block.MapBlockBuilder
import io.trino.spi.block.RowBlockBuilder
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DateTimeEncoding.packTimeWithTimeZone
import io.trino.spi.type.DateType
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.Int128
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.MapType
import io.trino.spi.type.RealType
import io.trino.spi.type.RowType
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimeType
import io.trino.spi.type.TimeWithTimeZoneType
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.Type
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.spi.type.UuidType
import io.trino.spi.type.VarbinaryType
import io.trino.spi.type.VarcharType
import java.math.BigDecimal
import java.math.BigInteger
import java.math.RoundingMode
import java.sql.Blob
import java.sql.SQLException
import java.sql.Timestamp
import java.time.LocalDate
import java.time.LocalTime
import java.time.OffsetTime
import java.util.UUID

/** Consumes the catalog's decoded values without raw JDBC or text reparsing. */
internal object DucklakeDecodedValueConverter {
    fun convert(value: Any?, type: Type, mapping: InlinedTextFieldMapping? = null): Any? = when {
        value == null -> null
        DucklakeJsonSupport.isJson(type) ->
            DucklakeJsonSupport.nativeValue(type, Slices.utf8Slice(requireText(value, type)))
        type == BOOLEAN ->
            value as? Boolean ?: throw IllegalArgumentException("Expected decoded BOOLEAN, got ${value.javaClass.name}")
        type == TINYINT -> exactLong(value, Byte.MIN_VALUE.toLong()..Byte.MAX_VALUE.toLong(), type)
        type == SMALLINT -> exactLong(value, Short.MIN_VALUE.toLong()..Short.MAX_VALUE.toLong(), type)
        type == INTEGER -> exactLong(value, Int.MIN_VALUE.toLong()..Int.MAX_VALUE.toLong(), type)
        type == BIGINT -> exactLong(value, Long.MIN_VALUE..Long.MAX_VALUE, type)
        type is RealType -> toFloat(value).toBits().toLong()
        type == DOUBLE -> toDouble(value)
        type is DateType -> toEpochDays(value)
        type is TimeType -> {
            val time = value as? LocalTime
                ?: throw IllegalArgumentException("Expected decoded TIME, got ${value.javaClass.name}")
            DucklakeReadSupport.timeToPicos(type, time)
        }
        type is TimeWithTimeZoneType -> {
            val time = value as? OffsetTime
                ?: throw IllegalArgumentException("Expected decoded TIMETZ, got ${value.javaClass.name}")
            offsetTime(time)
        }
        type is TimestampType -> toTimestamp(value, type)
        type is TimestampWithTimeZoneType -> DucklakeTimestampValues.timestampWithTimeZone(value, type)
        type is UuidType -> toUuidSlice(value)
        type is VarbinaryType -> toVarbinarySlice(value)
        type is DecimalType -> toDecimal(value, type)
        type is RowType -> {
            val fields = value as? Map<*, *>
                ?: throw IllegalArgumentException("Expected decoded STRUCT Map, got ${value.javaClass.name}")
            row(fields, type, mapping as? InlinedTextFieldMapping.Struct)
        }
        type is MapType -> {
            val entries = value as? Map<*, *>
                ?: throw IllegalArgumentException("Expected decoded MAP, got ${value.javaClass.name}")
            map(entries, type, mapping as? InlinedTextFieldMapping.Container)
        }
        type is ArrayType -> {
            val elements = value as? List<*>
                ?: throw IllegalArgumentException("Expected decoded LIST, got ${value.javaClass.name}")
            array(elements, type, mapping as? InlinedTextFieldMapping.Container)
        }
        value is DucklakeInterval ->
            Slices.utf8Slice(DucklakeParquetPromotedCoercion.formatDuckdbInterval(value.months, value.days, value.micros))
        type is VarcharType -> Slices.utf8Slice(toVarchar(value))
        else -> Slices.utf8Slice(toVarchar(value))
    }

    private fun row(value: Map<*, *>, type: RowType, mapping: InlinedTextFieldMapping.Struct?): Any {
        if (mapping != null) {
            return mappedRow(value, type, mapping)
        }
        val names = type.fields.map { it.name.orElseThrow { IllegalArgumentException("Unnamed decoded STRUCT field") } }
        require(value.keys == names.toSet()) { "Decoded STRUCT fields differ from the target schema" }
        val builder = type.createBlockBuilder(null, 1) as RowBlockBuilder
        builder.buildEntry<RuntimeException> { fields ->
            type.fields.forEachIndexed { index, field ->
                writeNativeValue(field.type, fields[index], convert(value[names[index]], field.type))
            }
        }
        return type.getObject(builder.build(), 0)
    }

    private fun mappedRow(source: Map<*, *>, type: RowType, mapping: InlinedTextFieldMapping.Struct): Any {
        val fields = type.fields
        val keys = source.keys.map {
            require(it is String) { "Decoded STRUCT field name is not text" }
            it.lowercase()
        }
        require(keys.toSet().size == keys.size) { "Ambiguous decoded STRUCT field names" }
        mapping.sourceNames?.let { expected ->
            require(keys.toSet() == expected.map { it.lowercase() }.toSet()) {
                "Decoded STRUCT fields differ from source metadata"
            }
        }
        val values = arrayOfNulls<Any?>(fields.size)
        source.entries.forEach { (name, item) ->
            mapping.indexByEraName[(name as String).lowercase()]?.let { index ->
                values[index] = convert(item, fields[index].type, mapping.children[index])
            }
        }
        for (i in fields.indices) {
            if (mapping.eraNames[i] == null) {
                values[i] = mapping.defaults[i]
            }
        }
        val builder = type.createBlockBuilder(null, 1) as RowBlockBuilder
        builder.buildEntry<RuntimeException> { targets ->
            fields.indices.forEach { writeNativeValue(fields[it].type, targets[it], values[it]) }
        }
        return type.getObject(builder.build(), 0)
    }

    private fun map(value: Map<*, *>, type: MapType, mapping: InlinedTextFieldMapping.Container?): Any {
        val builder = (type.createBlockBuilder(null, 1) as MapBlockBuilder).strictNotDistinctFrom()
        builder.buildEntry<RuntimeException> { keys, values ->
            value.forEach { (key, item) ->
                require(key != null) { "Decoded MAP key is NULL" }
                writeNativeValue(type.keyType, keys, convert(key, type.keyType))
                writeNativeValue(type.valueType, values, convert(item, type.valueType, mapping?.child))
            }
        }
        val block = try {
            builder.build()
        }
        catch (e: DuplicateMapKeyException) {
            throw e.withDetailedMessage(type.keyType, null)
        }
        return type.getObject(block, 0)
    }

    private fun array(values: List<*>, type: ArrayType, mapping: InlinedTextFieldMapping.Container?): Block {
        val builder = type.elementType.createBlockBuilder(null, values.size)
        values.forEach { writeNativeValue(type.elementType, builder, convert(it, type.elementType, mapping?.child)) }
        return builder.build()
    }

    private fun exactLong(value: Any, range: LongRange, type: Type): Long {
        val numeric = when (value) {
            is Byte, is Short, is Int, is Long -> (value as Number).toLong()
            is BigInteger -> try {
                value.longValueExact()
            }
            catch (e: ArithmeticException) {
                throw IllegalArgumentException("Decoded integer $value overflows $type", e)
            }
            else -> throw IllegalArgumentException("Expected decoded integer for $type, got ${value.javaClass.name}")
        }
        require(numeric in range) { "Decoded integer $numeric overflows $type" }
        return numeric
    }

    private fun toFloat(value: Any): Float = when (value) {
        is Float -> value
        is Byte, is Short, is Int, is Long -> (value as Number).toFloat()
        is BigInteger -> DucklakeParquetPromotedCoercion.bigIntegerToFloat(value)
        is BigDecimal -> DucklakeParquetPromotedCoercion.bigDecimalToFloat(value)
        else -> throw IllegalArgumentException("Expected decoded REAL, got ${value.javaClass.name}")
    }

    private fun toDouble(value: Any): Double = when (value) {
        is Double -> value
        is Float -> value.toDouble()
        is Byte, is Short, is Int, is Long -> (value as Number).toDouble()
        is BigInteger -> DucklakeParquetPromotedCoercion.bigIntegerToDouble(value)
        is BigDecimal -> DucklakeParquetPromotedCoercion.bigDecimalToDouble(value)
        else -> throw IllegalArgumentException("Expected decoded DOUBLE, got ${value.javaClass.name}")
    }

    private fun toEpochDays(value: Any): Long = when (value) {
        is LocalDate -> value.toEpochDay()
        is Byte, is Short, is Int, is Long -> (value as Number).toLong()
        else -> throw IllegalArgumentException("Expected decoded DATE, got ${value.javaClass.name}")
    }

    private fun toTimestamp(value: Any, type: TimestampType): Any {
        if (type.precision != 9) {
            return DucklakeTimestampValues.timestamp(if (value is LocalDate) value.atStartOfDay() else value, type)
        }
        if (value is LocalDate) {
            return LongTimestamp(DucklakeParquetPromotedCoercion.dateDaysToNanoTimestampEpochMicros(value.toEpochDay()), 0)
        }
        val timestamp = try {
            val source = when (value) {
                is Timestamp -> value.toLocalDateTime()
                is BigInteger -> value.longValueExact()
                is BigDecimal -> value.longValueExact()
                else -> value
            }
            DucklakeTimestampValues.timestamp(source, type) as LongTimestamp
        }
        catch (e: ArithmeticException) {
            throw TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Timestamp value is out of INT64 nanosecond range for $type", e)
        }
        return DucklakeTimestampValues.requireTimestampNsRange(timestamp)
    }

    private fun toUuidSlice(value: Any): Slice = when (value) {
        is UUID -> UuidType.javaUuidToTrinoUuid(value)
        else -> throw IllegalArgumentException("Expected decoded UUID, got ${value.javaClass.name}")
    }

    private fun toVarbinarySlice(value: Any): Slice = when (value) {
        is ByteArray -> Slices.wrappedBuffer(*value)
        is Blob -> Slices.wrappedBuffer(*readBlob(value))
        else -> throw IllegalArgumentException("Expected decoded BLOB bytes, got ${value.javaClass.name}")
    }

    private fun readBlob(blob: Blob): ByteArray = try {
        val length = Math.toIntExact(blob.length())
        if (length == 0) ByteArray(0) else blob.getBytes(1L, length)
    }
    catch (e: SQLException) {
        throw IllegalArgumentException("Failed to read decoded SQL Blob", e)
    }

    private fun toDecimal(value: Any, type: DecimalType): Any {
        val raw = when (value) {
            is BigDecimal -> value
            is BigInteger -> BigDecimal(value)
            is Byte, is Short, is Int, is Long -> BigDecimal.valueOf((value as Number).toLong())
            else -> throw IllegalArgumentException("Expected decoded DECIMAL for $type, got ${value.javaClass.name}")
        }
        val decimal = raw.setScale(type.scale, RoundingMode.UNNECESSARY)
        require(decimal.precision() <= type.precision) {
            "Decoded decimal exceeds Trino precision ${type.precision}; cannot narrow the value"
        }
        return if (type.isShort) decimal.unscaledValue().longValueExact() else Int128.valueOf(decimal.unscaledValue())
    }

    private fun requireText(value: Any, type: Type): String = when (value) {
        is String -> value
        else -> throw IllegalArgumentException("Expected decoded text for $type, got ${value.javaClass.name}")
    }

    private fun toVarchar(value: Any): String = when (value) {
        is String -> value
        is ByteArray -> String(value, Charsets.UTF_8)
        else -> value.toString()
    }

    private fun offsetTime(value: OffsetTime): Long {
        if (value.offset.totalSeconds % 60 != 0 || value.nano % 1_000 != 0) {
            throw TrinoException(
                NOT_SUPPORTED,
                "TIMETZ seconds offsets or sub-microsecond values cannot be represented losslessly",
            )
        }
        return packTimeWithTimeZone(value.toLocalTime().toNanoOfDay(), value.offset.totalSeconds / 60)
    }
}
