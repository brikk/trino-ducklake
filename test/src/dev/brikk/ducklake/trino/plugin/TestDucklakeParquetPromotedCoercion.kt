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

import io.trino.parquet.GroupField
import io.trino.parquet.PrimitiveField
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.spi.TrinoException
import io.trino.spi.block.ArrayBlockBuilder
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
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS
import io.trino.spi.type.TypeOperators
import io.trino.spi.type.VarcharType.VARCHAR
import org.apache.parquet.format.ColumnChunk
import org.apache.parquet.format.ColumnMetaData
import org.apache.parquet.format.CompressionCodec
import org.apache.parquet.format.Encoding
import org.apache.parquet.format.FileMetaData
import org.apache.parquet.format.RowGroup
import org.apache.parquet.format.SchemaElement
import org.apache.parquet.format.Statistics
import org.apache.parquet.io.ColumnIOFactory
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.MessageTypeParser
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.Optional

class TestDucklakeParquetPromotedCoercion {
    private val typeOperators = TypeOperators()

    @Test
    fun unsignedLongToFloatingMatchesExactIeee754Rounding() {
        val edgeUnsigned = listOf(
                0L,
                1L,
                Long.MAX_VALUE,
                Long.MIN_VALUE, // 2^63
                Long.MIN_VALUE + 1L,
                Long.MIN_VALUE + 0x400L, // exact midpoint with even LSB -> round down
                Long.MIN_VALUE + 0x401L, // just above midpoint -> round up
                Long.MIN_VALUE + 0xC00L, // exact midpoint with odd LSB -> round up
                Long.MIN_VALUE + (1L shl 39), // exact float midpoint with even LSB
                Long.MIN_VALUE + (1L shl 39) + 1L, // just above float midpoint
                Long.MIN_VALUE + (3L shl 39), // exact float midpoint with odd LSB
                -1L) // 2^64 - 1
        for (raw in edgeUnsigned) {
            val exact = BigDecimal(java.lang.Long.toUnsignedString(raw))
            assertThat(DucklakeParquetPromotedCoercion.unsignedLongToDouble(raw))
                    .`as`("unsigned double for 0x%016x", raw)
                    .isEqualTo(exact.toDouble())
            assertThat(DucklakeParquetPromotedCoercion.unsignedLongToFloat(raw))
                    .`as`("unsigned float for 0x%016x", raw)
                    .isEqualTo(exact.toFloat())
        }
    }

    @Test
    fun dateDaysToEpochMicrosHandlesEpochNegativeAndOverflow() {
        assertThat(DucklakeParquetPromotedCoercion.dateDaysToEpochMicros(0)).isEqualTo(0L)
        assertThat(DucklakeParquetPromotedCoercion.dateDaysToEpochMicros(-1)).isEqualTo(-86_400_000_000L)
        assertThat(DucklakeParquetPromotedCoercion.dateDaysToEpochMicros(18266)).isEqualTo(18266L * 86_400_000_000L)

        for (extreme in listOf(Int.MAX_VALUE, Int.MIN_VALUE, Int.MIN_VALUE + 1)) {
            assertThatThrownBy { DucklakeParquetPromotedCoercion.dateDaysToEpochMicros(extreme) }
                    .isInstanceOfSatisfying(TrinoException::class.java) {
                        assertThat(it.errorCode).isEqualTo(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())
                    }
        }

        // Parquet INT64 TIMESTAMP_NS boundaries: 1677-09-22 (-106751) .. 2262-04-11 (106751).
        assertThat(DucklakeParquetPromotedCoercion.dateDaysToNanoTimestampEpochMicros(106_751))
                .isEqualTo(106_751L * 86_400_000_000L)
        assertThat(DucklakeParquetPromotedCoercion.dateDaysToNanoTimestampEpochMicros(-106_751))
                .isEqualTo(-106_751L * 86_400_000_000L)
        for (outOfNanoRange in listOf(106_752, -106_752, 193_578, Int.MAX_VALUE, Int.MIN_VALUE)) {
            assertThatThrownBy { DucklakeParquetPromotedCoercion.dateDaysToNanoTimestampEpochMicros(outOfNanoRange) }
                    .isInstanceOfSatisfying(TrinoException::class.java) {
                        assertThat(it.errorCode).isEqualTo(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())
                    }
        }
    }

    @Test
    fun nestedArrayMapAndTwoLevelListPlanAndCoerceNullsAndValues() {
        val mapFactory: (io.trino.spi.type.Type, io.trino.spi.type.Type) -> MapType =
                { k, v -> MapType(k, v, typeOperators) }

        // 2-level repeated primitive LIST: INT32 -> DOUBLE
        val twoLevel = ColumnIOFactory().getColumnIO(
                MessageTypeParser.parseMessageType("message m { repeated int32 nums; }"))
        val twoLevelPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                ArrayType(DOUBLE), twoLevel.getChild(0), mapFactory).orElseThrow()
        assertThat((twoLevelPlan.field as GroupField).type).isEqualTo(ArrayType(INTEGER))
        val arrayCoercion = twoLevelPlan.coercion!!
        val readArrayBuilder = ArrayType(INTEGER).createBlockBuilder(null, 3) as ArrayBlockBuilder
        readArrayBuilder.buildEntry<RuntimeException> { elems ->
            INTEGER.writeInt(elems, -5)
            elems.appendNull()
            INTEGER.writeInt(elems, 42)
        }
        readArrayBuilder.appendNull()
        readArrayBuilder.buildEntry<RuntimeException> { }
        val coercedArray = arrayCoercion.coerce(readArrayBuilder.build())
        assertThat(coercedArray.isNull(0)).isFalse()
        assertThat(coercedArray.isNull(1)).isTrue()
        assertThat(coercedArray.isNull(2)).isFalse()
        val firstElems = ArrayType(DOUBLE).getObject(coercedArray, 0)
        assertThat(DOUBLE.getDouble(firstElems, 0)).isEqualTo(-5.0)
        assertThat(firstElems.isNull(1)).isTrue()
        assertThat(DOUBLE.getDouble(firstElems, 2)).isEqualTo(42.0)
        assertThat(ArrayType(DOUBLE).getObject(coercedArray, 2).positionCount).isZero()

        // MAP(INT32 -> DOUBLE, DATE -> TIMESTAMP(9))
        val mapSchema = Types.buildMessage()
                .addField(Types.optionalGroup()
                        .`as`(LogicalTypeAnnotation.mapType())
                        .addField(Types.repeatedGroup()
                                .addField(Types.required(PrimitiveTypeName.INT32).named("key"))
                                .addField(Types.optional(PrimitiveTypeName.INT32)
                                        .`as`(LogicalTypeAnnotation.dateType()).named("value"))
                                .named("key_value"))
                        .named("m"))
                .named("root")
        val targetMapType = MapType(DOUBLE, TimestampType.TIMESTAMP_NANOS, typeOperators)
        val mapPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetMapType, ColumnIOFactory().getColumnIO(mapSchema).getChild(0), mapFactory).orElseThrow()
        val readMapType = (mapPlan.field as GroupField).type as MapType
        assertThat(readMapType.keyType).isEqualTo(INTEGER)
        assertThat(readMapType.valueType).isEqualTo(DATE)

        val readMapBuilder = readMapType.createBlockBuilder(null, 2) as MapBlockBuilder
        readMapBuilder.buildEntry<RuntimeException> { keys, values ->
            INTEGER.writeInt(keys, 7)
            DATE.writeInt(values, 1)
            INTEGER.writeInt(keys, 8)
            values.appendNull()
        }
        readMapBuilder.appendNull()
        val coercedMap = mapPlan.coercion!!.coerce(readMapBuilder.build())
        assertThat(coercedMap.isNull(0)).isFalse()
        assertThat(coercedMap.isNull(1)).isTrue()
        val sqlMap = targetMapType.getObject(coercedMap, 0)
        assertThat(sqlMap.size).isEqualTo(2)
        assertThat(DOUBLE.getDouble(sqlMap.rawKeyBlock, sqlMap.rawOffset)).isEqualTo(7.0)
        assertThat(TimestampType.TIMESTAMP_NANOS.getObject(sqlMap.rawValueBlock, sqlMap.rawOffset))
                .isEqualTo(LongTimestamp(86_400_000_000L, 0))
        assertThat(DOUBLE.getDouble(sqlMap.rawKeyBlock, sqlMap.rawOffset + 1)).isEqualTo(8.0)
        assertThat(sqlMap.rawValueBlock.isNull(sqlMap.rawOffset + 1)).isTrue()

        // ROW with mixed coerced (BIGINT -> REAL) and uncoerced (VARCHAR) fields.
        val rowSchema = Types.buildMessage()
                .addField(Types.optionalGroup()
                        .addField(Types.optional(PrimitiveTypeName.INT64).named("b"))
                        .addField(Types.optional(PrimitiveTypeName.BINARY)
                                .`as`(LogicalTypeAnnotation.stringType()).named("s"))
                        .named("r"))
                .named("root")
        val targetRowType = RowType.from(listOf(
                RowType.Field(Optional.of("b"), REAL),
                RowType.Field(Optional.of("s"), VARCHAR)))
        val rowPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetRowType, ColumnIOFactory().getColumnIO(rowSchema).getChild(0), mapFactory).orElseThrow()
        val groupField = rowPlan.field as GroupField
        val readRowType = groupField.type as RowType
        assertThat(readRowType.fields[0].type).isEqualTo(BIGINT)
        assertThat(readRowType.fields[1].type).isEqualTo(VARCHAR)
        assertThat(groupField.children[0].get()).isInstanceOf(PrimitiveField::class.java)

        val readRowBuilder = readRowType.createBlockBuilder(null, 2) as RowBlockBuilder
        readRowBuilder.buildEntry<RuntimeException> { fields ->
            BIGINT.writeLong(fields[0], 1024L)
            VARCHAR.writeString(fields[1], "ok")
        }
        readRowBuilder.appendNull()
        val coercedRow = rowPlan.coercion!!.coerce(readRowBuilder.build())
        assertThat(coercedRow.isNull(0)).isFalse()
        assertThat(coercedRow.isNull(1)).isTrue()
        val sqlRow = targetRowType.getObject(coercedRow, 0)
        assertThat(REAL.getFloat(sqlRow.getRawFieldBlock(0), sqlRow.rawIndex)).isEqualTo(1024.0f)
        assertThat(VARCHAR.getSlice(sqlRow.getRawFieldBlock(1), sqlRow.rawIndex).toStringUtf8()).isEqualTo("ok")
    }

    @Test
    fun promotedPhysicalTypeMismatchMarksRowGroupPushdownUnsafeEvenWithoutStats() {
        val int32Leaf = Types.optional(PrimitiveTypeName.INT32).named("v")
        val int64Leaf = Types.optional(PrimitiveTypeName.INT64).named("v")
        val floatLeaf = Types.optional(PrimitiveTypeName.FLOAT).named("v")
        val doubleLeaf = Types.optional(PrimitiveTypeName.DOUBLE).named("v")
        val dateLeaf = Types.optional(PrimitiveTypeName.INT32)
                .`as`(LogicalTypeAnnotation.dateType()).named("v")
        val tsLeaf = Types.optional(PrimitiveTypeName.INT64)
                .`as`(LogicalTypeAnnotation.timestampType(false, LogicalTypeAnnotation.TimeUnit.MICROS)).named("v")
        val tsMillisLeaf = Types.optional(PrimitiveTypeName.INT64)
                .`as`(LogicalTypeAnnotation.timestampType(false, LogicalTypeAnnotation.TimeUnit.MILLIS)).named("v")

        val noStatsInt32 = singleChunkFile(org.apache.parquet.format.Type.INT32, null, null)
        val noStatsInt64 = singleChunkFile(org.apache.parquet.format.Type.INT64, null, null)
        val noStatsFloat = singleChunkFile(org.apache.parquet.format.Type.FLOAT, null, null)
        val withStatsDouble = singleChunkFile(
                org.apache.parquet.format.Type.DOUBLE, doubleBytes(1.0), doubleBytes(2.0))
        val withStatsFloat = singleChunkFile(
                org.apache.parquet.format.Type.FLOAT, floatBytes(1.0f), floatBytes(2.0f))
        val withStatsTs = singleChunkFile(
                org.apache.parquet.format.Type.INT64, longBytes(1_000_000L), longBytes(2_000_000L))

        // Unsafe promoted physical-to-target combinations must return false even when stats are absent
        // (preventing dictionary/column-index/bloom pushdown crashes in TupleDomainParquetPredicate).
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsFloat, floatLeaf, 0, DOUBLE)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt32, int32Leaf, 0, DOUBLE)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt64, int64Leaf, 0, DOUBLE)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt32, int32Leaf, 0, REAL)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt64, int64Leaf, 0, REAL)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt32, dateLeaf, 0, TimestampType.TIMESTAMP_MICROS)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt32, dateLeaf, 0, TIMESTAMP_TZ_MICROS)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt64, tsMillisLeaf, 0, TIMESTAMP_TZ_MICROS)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(withStatsTs, tsMillisLeaf, 0, TIMESTAMP_TZ_MICROS)).isFalse()

        // Same-physical-type post-promotion files and safe INT32 -> BIGINT (no bloom filter) stay prunable.
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(withStatsDouble, doubleLeaf, 0, DOUBLE)).isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(withStatsFloat, floatLeaf, 0, REAL)).isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(withStatsTs, tsLeaf, 0, TimestampType.TIMESTAMP_MICROS)).isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(withStatsTs, tsLeaf, 0, TIMESTAMP_TZ_MICROS)).isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt32, int32Leaf, 0, BIGINT)).isTrue()
    }

    @Test
    fun timestampMillisToLongTimestampTzPlansAndCoercesTopLevelAndNested() {
        val millisLeaf = Types.optional(PrimitiveTypeName.INT64)
                .`as`(LogicalTypeAnnotation.timestampType(false, LogicalTypeAnnotation.TimeUnit.MILLIS)).named("ts")
        val microsLeaf = Types.optional(PrimitiveTypeName.INT64)
                .`as`(LogicalTypeAnnotation.timestampType(false, LogicalTypeAnnotation.TimeUnit.MICROS)).named("ts")

        // INT64 TIMESTAMP(MICROS) -> TIMESTAMP(6) WITH TIME ZONE and MILLIS -> short TIMESTAMPTZ(3)
        // are decoded natively by trino-parquet (no coercion needed).
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(TIMESTAMP_TZ_MICROS, microsLeaf)).isNull()
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(TIMESTAMP_TZ_MILLIS, millisLeaf)).isNull()

        // INT64 TIMESTAMP(MILLIS) -> TIMESTAMP(6) WITH TIME ZONE reads raw epoch millis via BIGINT.
        val topSchema = Types.buildMessage().addField(millisLeaf).named("root")
        val topPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                TIMESTAMP_TZ_MICROS, ColumnIOFactory().getColumnIO(topSchema).getChild(0)).orElseThrow()
        assertThat((topPlan.field as PrimitiveField).type).isEqualTo(BIGINT)
        val topCoercion = topPlan.coercion!!

        val readBuilder = BIGINT.createBlockBuilder(null, 5)
        BIGINT.writeLong(readBuilder, -999L)
        BIGINT.writeLong(readBuilder, -1L)
        BIGINT.writeLong(readBuilder, 0L)
        BIGINT.writeLong(readBuilder, 1_709_210_096_789L)
        readBuilder.appendNull()
        val coerced = topCoercion.coerce(readBuilder.build())
        assertThat(TIMESTAMP_TZ_MICROS.getObject(coerced, 0))
                .isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(-999L, 0, UTC_KEY))
        assertThat(TIMESTAMP_TZ_MICROS.getObject(coerced, 1))
                .isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(-1L, 0, UTC_KEY))
        assertThat(TIMESTAMP_TZ_MICROS.getObject(coerced, 2))
                .isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(0L, 0, UTC_KEY))
        assertThat(TIMESTAMP_TZ_MICROS.getObject(coerced, 3))
                .isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(1_709_210_096_789L, 0, UTC_KEY))
        assertThat(coerced.isNull(4)).isTrue()

        // Nested ROW(ts TIMESTAMP(MILLIS)) -> ROW(ts TIMESTAMP(6) WITH TIME ZONE)
        val rowSchema = Types.buildMessage()
                .addField(Types.optionalGroup().addField(millisLeaf).named("r"))
                .named("root")
        val targetRow = RowType.from(listOf(RowType.Field(Optional.of("ts"), TIMESTAMP_TZ_MICROS)))
        val rowPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetRow, ColumnIOFactory().getColumnIO(rowSchema).getChild(0)).orElseThrow()
        val readRowType = (rowPlan.field as GroupField).type as RowType
        assertThat(readRowType.fields[0].type).isEqualTo(BIGINT)
        val readRowBuilder = readRowType.createBlockBuilder(null, 2) as RowBlockBuilder
        readRowBuilder.buildEntry<RuntimeException> { fields -> BIGINT.writeLong(fields[0], -1L) }
        readRowBuilder.appendNull()
        val coercedRow = rowPlan.coercion!!.coerce(readRowBuilder.build())
        assertThat(coercedRow.isNull(0)).isFalse()
        assertThat(coercedRow.isNull(1)).isTrue()
        val sqlRow = targetRow.getObject(coercedRow, 0)
        assertThat(TIMESTAMP_TZ_MICROS.getObject(sqlRow.getRawFieldBlock(0), sqlRow.rawIndex))
                .isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(-1L, 0, UTC_KEY))
    }

    private fun singleChunkFile(
            type: org.apache.parquet.format.Type,
            minValue: ByteArray?,
            maxValue: ByteArray?): FileMetaData {
        val meta = ColumnMetaData().apply {
            setType(type)
            setEncodings(listOf(Encoding.PLAIN))
            setPath_in_schema(listOf("v"))
            setCodec(CompressionCodec.UNCOMPRESSED)
            setNum_values(10L)
            setTotal_uncompressed_size(0L)
            setTotal_compressed_size(0L)
            setData_page_offset(0L)
            if (minValue != null && maxValue != null) {
                setStatistics(Statistics().apply {
                    setMin_value(minValue)
                    setMax_value(maxValue)
                    setNull_count(0L)
                })
            }
        }
        val chunk = ColumnChunk().apply {
            setFile_offset(0L)
            setMeta_data(meta)
        }
        val rg = RowGroup().apply {
            setColumns(listOf(chunk))
            setNum_rows(10L)
            setTotal_byte_size(0L)
        }
        return FileMetaData().apply {
            setVersion(1)
            setSchema(listOf(SchemaElement("root")))
            setNum_rows(10L)
            setRow_groups(listOf(rg))
        }
    }

    private fun longBytes(v: Long): ByteArray =
        ByteBuffer.allocate(Long.SIZE_BYTES).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array()

    private fun doubleBytes(v: Double): ByteArray =
        ByteBuffer.allocate(Double.SIZE_BYTES).order(ByteOrder.LITTLE_ENDIAN).putDouble(v).array()
}
