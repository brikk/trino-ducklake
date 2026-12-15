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
import io.trino.parquet.GroupField
import io.trino.parquet.PrimitiveField
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.spi.TrinoException
import io.trino.spi.block.ArrayBlockBuilder
import io.trino.spi.block.MapBlockBuilder
import io.trino.spi.block.RowBlockBuilder
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.Int128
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
import java.math.BigInteger
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.Optional

internal class TestDucklakeSignedDecimalPromotedCoercion {
    @Test
    fun signedIntegersToDecimalScaleExactlyAndRefuseNarrowTargets() {
        val int32 = Types.optional(PrimitiveTypeName.INT32).named("i")
        val int64 = Types.optional(PrimitiveTypeName.INT64)
                .`as`(LogicalTypeAnnotation.intType(64, true)).named("b")
        val short = DecimalType.createDecimalType(12, 2)
        val wide = DecimalType.createDecimalType(38, 19)
        val shortCoercion = DucklakeParquetPromotedCoercion.primitiveCoercion(short, int32)!!
        val wideCoercion = DucklakeParquetPromotedCoercion.primitiveCoercion(wide, int64)!!
        assertThat(shortCoercion.readType).isEqualTo(INTEGER)
        assertThat(wideCoercion.readType).isEqualTo(BIGINT)
        val ints = INTEGER.createBlockBuilder(null, 3)
        INTEGER.writeLong(ints, Int.MIN_VALUE.toLong())
        INTEGER.writeLong(ints, Int.MAX_VALUE.toLong())
        ints.appendNull()
        val longs = BIGINT.createBlockBuilder(null, 3)
        BIGINT.writeLong(longs, Long.MIN_VALUE)
        BIGINT.writeLong(longs, Long.MAX_VALUE)
        longs.appendNull()

        val shortBlock = shortCoercion.coerce(ints.build())
        val wideBlock = wideCoercion.coerce(longs.build())
        assertThat(short.getLong(shortBlock, 0)).isEqualTo(-214_748_364_800L)
        assertThat(short.getLong(shortBlock, 1)).isEqualTo(214_748_364_700L)
        assertThat(wide.getObject(wideBlock, 0)).isEqualTo(Int128.valueOf("-92233720368547758080000000000000000000"))
        assertThat(wide.getObject(wideBlock, 1)).isEqualTo(Int128.valueOf("92233720368547758070000000000000000000"))
        assertThat(shortBlock.isNull(2)).isTrue()
        assertThat(wideBlock.isNull(2)).isTrue()

        val narrowTargets = listOf(DecimalType.createDecimalType(11, 2) to int32, DecimalType.createDecimalType(38, 20) to int64)
        for ((target, physical) in narrowTargets) {
            assertThatThrownBy { DucklakeParquetPromotedCoercion.primitiveCoercion(target, physical) }
                    .isInstanceOfSatisfying(TrinoException::class.java) {
                        assertThat(it.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                    }
        }
    }
}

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
        for (outOfNanoRange in listOf(106_752L, -106_752L, 193_578L, Long.MAX_VALUE, Long.MIN_VALUE)) {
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

        // Integer leaves read as DECIMAL(20,0) must skip worker pushdown,
        // while genuine Parquet DECIMAL(20,0) leaves remain prunable.
        val uint32Leaf = Types.optional(PrimitiveTypeName.INT32)
                .`as`(LogicalTypeAnnotation.intType(32, false)).named("v")
        val uint64Leaf = Types.optional(PrimitiveTypeName.INT64)
                .`as`(LogicalTypeAnnotation.intType(64, false)).named("v")
        val dec20 = DecimalType.createDecimalType(20, 0)
        val dec20Leaf = Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(9)
                .`as`(LogicalTypeAnnotation.decimalType(0, 20)).named("v")
        val withStatsDec20 = singleChunkFile(
                org.apache.parquet.format.Type.FIXED_LEN_BYTE_ARRAY,
                BigInteger.valueOf(10L).toByteArray(),
                BigInteger.valueOf(20L).toByteArray())
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt32, uint32Leaf, 0, BIGINT)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt64, uint64Leaf, 0, dec20)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt32, uint32Leaf, 0, dec20)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt32, int32Leaf, 0, dec20)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsInt64, int64Leaf, 0, dec20)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(withStatsDec20, dec20Leaf, 0, dec20)).isTrue()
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

    @Test
    fun unsignedInt32ToBigintAndUnsignedInt64ToDecimalCoerceBoundariesAndContainers() {
        val dec20 = DecimalType.createDecimalType(20, 0)
        val dec38 = DecimalType.createDecimalType(38, 0)
        val dec22Scale2 = DecimalType.createDecimalType(22, 2)
        val dec20Scale2 = DecimalType.createDecimalType(20, 2)
        val mapFactory: (io.trino.spi.type.Type, io.trino.spi.type.Type) -> MapType =
                { k, v -> MapType(k, v, typeOperators) }

        val uint32Leaf = Types.optional(PrimitiveTypeName.INT32)
                .`as`(LogicalTypeAnnotation.intType(32, false)).named("u32")
        val uint64Leaf = Types.optional(PrimitiveTypeName.INT64)
                .`as`(LogicalTypeAnnotation.intType(64, false)).named("u64")
        val signedInt32Leaf = Types.optional(PrimitiveTypeName.INT32)
                .`as`(LogicalTypeAnnotation.intType(32, true)).named("i32")

        // Signed INT32 -> BIGINT needs no coercion (trino-parquet widens natively).
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(BIGINT, signedInt32Leaf)).isNull()
        // Too-narrow decimal targets must fail explicitly with NOT_SUPPORTED rather than return null.
        for (narrow in listOf(dec20Scale2, DecimalType.createDecimalType(18, 0))) {
            assertThatThrownBy { DucklakeParquetPromotedCoercion.primitiveCoercion(narrow, uint64Leaf) }
                    .isInstanceOfSatisfying(TrinoException::class.java) {
                        assertThat(it.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                    }
        }

        // UINT32 -> BIGINT across signed boundary and NULLs.
        val u32ToBigint = DucklakeParquetPromotedCoercion.primitiveCoercion(BIGINT, uint32Leaf)!!
        assertThat(u32ToBigint.readType).isEqualTo(INTEGER)
        val u32Builder = INTEGER.createBlockBuilder(null, 7)
        INTEGER.writeInt(u32Builder, 0)
        INTEGER.writeInt(u32Builder, 1)
        INTEGER.writeInt(u32Builder, Int.MAX_VALUE)
        INTEGER.writeInt(u32Builder, Int.MIN_VALUE) // 2147483648u
        INTEGER.writeInt(u32Builder, 3_000_000_000L.toInt())
        INTEGER.writeInt(u32Builder, -1) // 4294967295u
        u32Builder.appendNull()
        val coercedU32 = u32ToBigint.coerce(u32Builder.build())
        assertThat(List(coercedU32.positionCount) { i ->
            if (coercedU32.isNull(i)) null else BIGINT.getLong(coercedU32, i)
        }).containsExactly(0L, 1L, 2_147_483_647L, 2_147_483_648L, 3_000_000_000L, 4_294_967_295L, null)

        // UINT64 -> DECIMAL(20, 0) across signed 64-bit boundary and NULLs.
        val u64ToDec20 = DucklakeParquetPromotedCoercion.primitiveCoercion(dec20, uint64Leaf)!!
        assertThat(u64ToDec20.readType).isEqualTo(BIGINT)
        val tenQuintillionRaw = BigInteger("10000000000000000000").toLong()
        val u64Builder = BIGINT.createBlockBuilder(null, 8)
        BIGINT.writeLong(u64Builder, 0L)
        BIGINT.writeLong(u64Builder, 1L)
        BIGINT.writeLong(u64Builder, Long.MAX_VALUE)
        BIGINT.writeLong(u64Builder, Long.MIN_VALUE) // 9223372036854775808u
        BIGINT.writeLong(u64Builder, tenQuintillionRaw)
        BIGINT.writeLong(u64Builder, -2L) // 18446744073709551614u
        BIGINT.writeLong(u64Builder, -1L) // 18446744073709551615u
        u64Builder.appendNull()
        val coercedU64 = u64ToDec20.coerce(u64Builder.build())
        assertThat(List(coercedU64.positionCount) { i ->
            if (coercedU64.isNull(i)) null else (dec20.getObject(coercedU64, i) as Int128).toBigInteger().toString()
        }).containsExactly(
                "0",
                "1",
                "9223372036854775807",
                "9223372036854775808",
                "10000000000000000000",
                "18446744073709551614",
                "18446744073709551615",
                null)

        // Wider decimals: UINT64 -> DECIMAL(38, 0) and DECIMAL(22, 2); UINT32 -> DECIMAL(20, 0).
        val u64ToDec38 = DucklakeParquetPromotedCoercion.primitiveCoercion(dec38, uint64Leaf)!!
        val u64MaxBlock = BIGINT.createBlockBuilder(null, 1).also { BIGINT.writeLong(it, -1L) }.build()
        val coercedDec38 = u64ToDec38.coerce(u64MaxBlock)
        assertThat((dec38.getObject(coercedDec38, 0) as Int128).toBigInteger().toString())
                .isEqualTo("18446744073709551615")

        val u64ToDec22Scale2 = DucklakeParquetPromotedCoercion.primitiveCoercion(dec22Scale2, uint64Leaf)!!
        val coercedDec22 = u64ToDec22Scale2.coerce(u64MaxBlock)
        assertThat((dec22Scale2.getObject(coercedDec22, 0) as Int128).toBigInteger().toString())
                .isEqualTo("1844674407370955161500")

        val u32ToDec20 = DucklakeParquetPromotedCoercion.primitiveCoercion(dec20, uint32Leaf)!!
        val u32MaxBlock = INTEGER.createBlockBuilder(null, 2).also {
            INTEGER.writeInt(it, Int.MIN_VALUE)
            INTEGER.writeInt(it, -1)
        }.build()
        val coercedU32Dec = u32ToDec20.coerce(u32MaxBlock)
        assertThat(List(2) { i -> (dec20.getObject(coercedU32Dec, i) as Int128).toBigInteger().toString() })
                .containsExactly("2147483648", "4294967295")

        // Nested containers: ROW(u32, u64, label), ARRAY(u64), MAP(u32, u64) with values above signed limits.
        val nestedSchema = Types.buildMessage()
                .addField(Types.optionalGroup()
                        .addField(uint32Leaf)
                        .addField(uint64Leaf)
                        .addField(Types.optional(PrimitiveTypeName.BINARY)
                                .`as`(LogicalTypeAnnotation.stringType()).named("label"))
                        .named("r"))
                .addField(Types.optionalGroup()
                        .`as`(LogicalTypeAnnotation.mapType())
                        .addField(Types.repeatedGroup()
                                .addField(Types.required(PrimitiveTypeName.INT32)
                                        .`as`(LogicalTypeAnnotation.intType(32, false)).named("key"))
                                .addField(Types.optional(PrimitiveTypeName.INT64)
                                        .`as`(LogicalTypeAnnotation.intType(64, false)).named("value"))
                                .named("key_value"))
                        .named("m"))
                .named("root")
        val columnIO = ColumnIOFactory().getColumnIO(nestedSchema)

        val targetRowType = RowType.from(listOf(
                RowType.Field(Optional.of("u32"), BIGINT),
                RowType.Field(Optional.of("u64"), dec20),
                RowType.Field(Optional.of("label"), VARCHAR)))
        val rowPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetRowType, columnIO.getChild(0), mapFactory).orElseThrow()
        val readRowType = (rowPlan.field as GroupField).type as RowType
        assertThat(readRowType.fields.map { it.type }).containsExactly(INTEGER, BIGINT, VARCHAR)
        val rowBuilder = readRowType.createBlockBuilder(null, 2) as RowBlockBuilder
        rowBuilder.buildEntry<RuntimeException> { fields ->
            INTEGER.writeInt(fields[0], -1)
            BIGINT.writeLong(fields[1], -1L)
            VARCHAR.writeString(fields[2], "max")
        }
        rowBuilder.appendNull()
        val coercedRow = rowPlan.coercion!!.coerce(rowBuilder.build())
        val sqlRow = targetRowType.getObject(coercedRow, 0)
        assertThat(BIGINT.getLong(sqlRow.getRawFieldBlock(0), sqlRow.rawIndex)).isEqualTo(4_294_967_295L)
        assertThat((dec20.getObject(sqlRow.getRawFieldBlock(1), sqlRow.rawIndex) as Int128).toBigInteger().toString())
                .isEqualTo("18446744073709551615")
        assertThat(VARCHAR.getSlice(sqlRow.getRawFieldBlock(2), sqlRow.rawIndex).toStringUtf8()).isEqualTo("max")
        assertThat(coercedRow.isNull(1)).isTrue()

        val targetMapType = MapType(BIGINT, dec20, typeOperators)
        val mapPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetMapType, columnIO.getChild(1), mapFactory).orElseThrow()
        val readMapType = (mapPlan.field as GroupField).type as MapType
        assertThat(readMapType.keyType).isEqualTo(INTEGER)
        assertThat(readMapType.valueType).isEqualTo(BIGINT)
        val mapBuilder = readMapType.createBlockBuilder(null, 1) as MapBlockBuilder
        mapBuilder.buildEntry<RuntimeException> { keys, values ->
            INTEGER.writeInt(keys, 3_000_000_000L.toInt())
            BIGINT.writeLong(values, Long.MIN_VALUE)
        }
        val coercedMap = mapPlan.coercion!!.coerce(mapBuilder.build())
        val sqlMap = targetMapType.getObject(coercedMap, 0)
        assertThat(BIGINT.getLong(sqlMap.rawKeyBlock, sqlMap.rawOffset)).isEqualTo(3_000_000_000L)
        assertThat((dec20.getObject(sqlMap.rawValueBlock, sqlMap.rawOffset) as Int128).toBigInteger().toString())
                .isEqualTo("9223372036854775808")
    }

    @Test
    fun unsignedIntLeavesUnderDecimalKeepBoundsUnknownAndPreserveCounts() {
        val dec20 = DecimalType.createDecimalType(20, 0)
        val schema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.INT64)
                        .`as`(LogicalTypeAnnotation.intType(64, false)).named("u64_high"))
                .addField(Types.optional(PrimitiveTypeName.INT32)
                        .`as`(LogicalTypeAnnotation.intType(32, false)).named("u32_high"))
                .named("root")
        // Both unsigned bounds have the MSB set so naive signed decoding sees min <= max (both negative)
        // and would persist corrupt negative stats into ducklake_file_column_stats.
        val tenQuintillion = BigInteger("10000000000000000000").toLong()
        val u64Chunk = columnChunk(
                org.apache.parquet.format.Type.INT64, "u64_high", 4L, 1L, 110L, longBytes(tenQuintillion), longBytes(-1L))
        val u32Chunk = columnChunk(
                org.apache.parquet.format.Type.INT32, "u32_high", 4L, 2L, 70L, intBytes(3_000_000_000L.toInt()), intBytes(-1))
        val file = FileMetaData().apply {
            setVersion(1)
            setSchema(listOf(SchemaElement("root")))
            setNum_rows(4L)
            setRow_groups(listOf(RowGroup().apply {
                setColumns(listOf(u64Chunk, u32Chunk))
                setNum_rows(4L)
                setTotal_byte_size(0L)
            }))
        }

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(1L, dec20, 0),
                        LeafStatsTarget(2L, dec20, 1)),
                schema)

        assertThat(stats[0]).isEqualTo(DucklakeFileColumnStats(1L, 110L, 3L, 1L, null, null, null))
        assertThat(stats[1]).isEqualTo(DucklakeFileColumnStats(2L, 70L, 2L, 2L, null, null, null))
    }

    @Test
    fun mapCoercionRejectsWideIntegerTextKeysThatBothRoundToInfinity() {
        val sourceType = MapType(VARCHAR, VARCHAR, typeOperators)
        val targetType = MapType(REAL, VARCHAR, typeOperators)
        val physicalKey = Types.required(PrimitiveTypeName.BINARY)
                .`as`(LogicalTypeAnnotation.stringType()).named("key")
        val keyCoercion = DucklakeParquetPromotedCoercion.primitiveCoercion(REAL, physicalKey)!!
        val coercion = DucklakeParquetPromotedCoercion.mapCoercion(sourceType, targetType, keyCoercion, null)
        val builder = sourceType.createBlockBuilder(null, 1) as MapBlockBuilder
        builder.buildEntry<RuntimeException> { keys, values ->
            VARCHAR.writeString(keys, "340282356779733661637539395458142568448")
            VARCHAR.writeString(values, "rounds to infinity")
            VARCHAR.writeString(keys, "340282366920938463463374607431768211455")
            VARCHAR.writeString(values, "also rounds to infinity")
        }
        assertThatThrownBy { coercion.coerce(builder.build()) }
                .isInstanceOf(io.trino.spi.block.DuplicateMapKeyException::class.java)
                .hasMessageContaining("Duplicate map keys")
    }

    @Test
    fun mapCoercionRejectsDuplicateKeysAfterCoercionIncludingNestedMaps() {
        val dec18 = DecimalType.createDecimalType(18, 0)
        val readMapType = MapType(dec18, VARCHAR, typeOperators)
        val targetMapType = MapType(REAL, VARCHAR, typeOperators)
        val mapFactory: (io.trino.spi.type.Type, io.trino.spi.type.Type) -> MapType =
                { k, v -> MapType(k, v, typeOperators) }

        val decKeyLeaf = Types.required(PrimitiveTypeName.INT64)
                .`as`(LogicalTypeAnnotation.decimalType(0, 18)).named("key")
        val valLeaf = Types.optional(PrimitiveTypeName.BINARY)
                .`as`(LogicalTypeAnnotation.stringType()).named("value")
        val mapGroup = Types.optionalGroup()
                .`as`(LogicalTypeAnnotation.mapType())
                .addField(Types.repeatedGroup().addField(decKeyLeaf).addField(valLeaf).named("key_value"))
                .named("m")

        fun buildReadMapBlock(entries: List<Pair<Long, String>>): io.trino.spi.block.Block {
            val builder = readMapType.createBlockBuilder(null, 1) as MapBlockBuilder
            builder.buildEntry<RuntimeException> { k, v ->
                for ((key, value) in entries) {
                    dec18.writeLong(k, key)
                    VARCHAR.writeString(v, value)
                }
            }
            return builder.build()
        }

        val topSchema = Types.buildMessage().addField(mapGroup).named("root")
        val topPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetMapType, ColumnIOFactory().getColumnIO(topSchema).getChild(0), mapTypeFactory = mapFactory).orElseThrow()
        val topCoercion = topPlan.coercion!!
        // Distinct coerced keys succeed.
        val okCoerced = topCoercion.coerce(buildReadMapBlock(listOf(16_777_216L to "a", 16_777_218L to "b")))
        assertThat(targetMapType.getObject(okCoerced, 0).size).isEqualTo(2)
        // Colliding keys (16777216 and 16777217 both coerce to 16777216.0f) fail loudly before page return.
        assertThatThrownBy {
            topCoercion.coerce(buildReadMapBlock(listOf(16_777_216L to "a", 16_777_217L to "b")))
        }.isInstanceOf(io.trino.spi.block.DuplicateMapKeyException::class.java)
                .hasMessageContaining("Duplicate map keys")

        // Nested inside ROW: ROW(m MAP(DECIMAL(18, 0), VARCHAR)) -> ROW(m MAP(REAL, VARCHAR))
        val rowSchema = Types.buildMessage()
                .addField(Types.optionalGroup().addField(mapGroup).named("r"))
                .named("root")
        val targetRow = RowType.from(listOf(RowType.Field(Optional.of("m"), targetMapType)))
        val rowPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetRow, ColumnIOFactory().getColumnIO(rowSchema).getChild(0), mapTypeFactory = mapFactory).orElseThrow()
        val readRowType = (rowPlan.field as GroupField).type as RowType
        val rowBuilder = readRowType.createBlockBuilder(null, 1) as RowBlockBuilder
        rowBuilder.buildEntry<RuntimeException> { fields ->
            (fields[0] as MapBlockBuilder).buildEntry<RuntimeException> { k, v ->
                dec18.writeLong(k, 16_777_216L); VARCHAR.writeString(v, "a")
                dec18.writeLong(k, 16_777_217L); VARCHAR.writeString(v, "b")
            }
        }
        assertThatThrownBy { rowPlan.coercion!!.coerce(rowBuilder.build()) }
                .isInstanceOf(io.trino.spi.block.DuplicateMapKeyException::class.java)

        // Nested inside ARRAY: ARRAY(MAP(DECIMAL(18, 0), VARCHAR)) -> ARRAY(MAP(REAL, VARCHAR))
        val arrSchema = Types.buildMessage()
                .addField(Types.optionalGroup()
                        .`as`(LogicalTypeAnnotation.listType())
                        .addField(Types.repeatedGroup()
                                .addField(Types.optionalGroup()
                                        .`as`(LogicalTypeAnnotation.mapType())
                                        .addField(Types.repeatedGroup().addField(decKeyLeaf).addField(valLeaf).named("key_value"))
                                        .named("element"))
                                .named("list"))
                        .named("a"))
                .named("root")
        val targetArr = ArrayType(targetMapType)
        val arrPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetArr, ColumnIOFactory().getColumnIO(arrSchema).getChild(0), mapTypeFactory = mapFactory).orElseThrow()
        val readArrType = (arrPlan.field as GroupField).type as ArrayType
        val arrBuilder = readArrType.createBlockBuilder(null, 1) as ArrayBlockBuilder
        arrBuilder.buildEntry<RuntimeException> { elem ->
            (elem as MapBlockBuilder).buildEntry<RuntimeException> { k, v ->
                dec18.writeLong(k, 16_777_216L); VARCHAR.writeString(v, "a")
                dec18.writeLong(k, 16_777_217L); VARCHAR.writeString(v, "b")
            }
        }
        assertThatThrownBy { arrPlan.coercion!!.coerce(arrBuilder.build()) }
                .isInstanceOf(io.trino.spi.block.DuplicateMapKeyException::class.java)

        // Nested inside outer MAP value: MAP(VARCHAR, MAP(DECIMAL(18, 0), VARCHAR)) -> MAP(VARCHAR, MAP(REAL, VARCHAR))
        val mapOfMapSchema = Types.buildMessage()
                .addField(Types.optionalGroup()
                        .`as`(LogicalTypeAnnotation.mapType())
                        .addField(Types.repeatedGroup()
                                .addField(Types.required(PrimitiveTypeName.BINARY)
                                        .`as`(LogicalTypeAnnotation.stringType()).named("key"))
                                .addField(Types.optionalGroup()
                                        .`as`(LogicalTypeAnnotation.mapType())
                                        .addField(Types.repeatedGroup().addField(decKeyLeaf).addField(valLeaf).named("key_value"))
                                        .named("value"))
                                .named("key_value"))
                        .named("mm"))
                .named("root")
        val targetMapOfMap = MapType(VARCHAR, targetMapType, typeOperators)
        val mmPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetMapOfMap, ColumnIOFactory().getColumnIO(mapOfMapSchema).getChild(0), mapTypeFactory = mapFactory).orElseThrow()
        val readMmType = (mmPlan.field as GroupField).type as MapType
        val mmBuilder = readMmType.createBlockBuilder(null, 1) as MapBlockBuilder
        mmBuilder.buildEntry<RuntimeException> { outerK, outerV ->
            VARCHAR.writeString(outerK, "outer")
            (outerV as MapBlockBuilder).buildEntry<RuntimeException> { k, v ->
                dec18.writeLong(k, 16_777_216L); VARCHAR.writeString(v, "a")
                dec18.writeLong(k, 16_777_217L); VARCHAR.writeString(v, "b")
            }
        }
        assertThatThrownBy { mmPlan.coercion!!.coerce(mmBuilder.build()) }
                .isInstanceOf(io.trino.spi.block.DuplicateMapKeyException::class.java)
    }

    private fun columnChunk(
            type: org.apache.parquet.format.Type,
            name: String,
            numValues: Long,
            nullCount: Long,
            compressedSize: Long,
            minValue: ByteArray,
            maxValue: ByteArray): ColumnChunk =
        ColumnChunk().apply {
            setFile_offset(0L)
            setMeta_data(ColumnMetaData().apply {
                setType(type)
                setEncodings(listOf(Encoding.PLAIN))
                setPath_in_schema(listOf(name))
                setCodec(CompressionCodec.UNCOMPRESSED)
                setNum_values(numValues)
                setTotal_uncompressed_size(compressedSize)
                setTotal_compressed_size(compressedSize)
                setData_page_offset(0L)
                setStatistics(Statistics().apply {
                    setMin_value(minValue)
                    setMax_value(maxValue)
                    setNull_count(nullCount)
                })
            })
        }

    private fun intBytes(v: Int): ByteArray =
        ByteBuffer.allocate(Int.SIZE_BYTES).order(ByteOrder.LITTLE_ENDIAN).putInt(v).array()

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
