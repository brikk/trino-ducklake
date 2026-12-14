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
import io.airlift.slice.Slices
import io.trino.parquet.GroupField
import io.trino.parquet.PrimitiveField
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.block.ArrayBlockBuilder
import io.trino.spi.block.MapBlockBuilder
import io.trino.spi.block.RowBlockBuilder
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.MapType
import io.trino.spi.type.RowType
import io.trino.spi.type.TypeOperators
import io.trino.spi.type.VarbinaryType.VARBINARY
import io.trino.spi.type.VarcharType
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
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.Optional

class TestDucklakeIntervalCoercion {
    private val typeOperators = TypeOperators()
    private val mapFactory: (io.trino.spi.type.Type, io.trino.spi.type.Type) -> MapType =
            { k, v -> MapType(k, v, typeOperators) }

    @Test
    fun intervalFlba12DecodesCorpusMixedSignsFractionalSecondsOverflowAndNulls() {
        val intervalLeaf = Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(12)
                .`as`(LogicalTypeAnnotation.intervalType()).named("iv")
        val coercion = DucklakeParquetPromotedCoercion.primitiveCoercion(VARCHAR, intervalLeaf)
        assertThat(coercion).isNotNull()
        assertThat(coercion!!.readType).isEqualTo(VARBINARY)
        assertThat(coercion.targetType).isEqualTo(VARCHAR)

        val cases: List<Pair<ByteArray?, String?>> = listOf(
                packInterval(0, 0, 0) to "00:00:00",
                // Corpus cases (add_files_legacy_parquet_types.test)
                packInterval(0, 1, 0) to "1 day",
                packInterval(3, 0, 0) to "3 months",
                // Singular / plural years, months, days
                packInterval(1, 0, 0) to "1 month",
                packInterval(12, 0, 0) to "1 year",
                packInterval(13, 0, 0) to "1 year 1 month",
                packInterval(24, 0, 0) to "2 years",
                packInterval(25, 0, 0) to "2 years 1 month",
                packInterval(26, 0, 0) to "2 years 2 months",
                packInterval(0, 2, 0) to "2 days",
                // Fractional seconds & trailing-zero trimming
                packInterval(0, 0, 1) to "00:00:00.001",
                packInterval(0, 0, 10) to "00:00:00.01",
                packInterval(0, 0, 100) to "00:00:00.1",
                packInterval(0, 0, 123) to "00:00:00.123",
                packInterval(0, 0, 1_000) to "00:00:01",
                packInterval(0, 0, 3_723_450) to "01:02:03.45",
                packInterval(0, 0, 90_001_000) to "25:00:01",
                packInterval(14, 3, 14_706_789) to "1 year 2 months 3 days 04:05:06.789",
                // Negative and mixed signs (matching DuckDB ParquetIntervalToInterval int32 months/days)
                packInterval(-1, 0, 0) to "-1 month",
                packInterval(-3, 0, 0) to "-3 months",
                packInterval(-12, 0, 0) to "-1 year",
                packInterval(-13, 0, 0) to "-1 year -1 month",
                packInterval(-24, 0, 0) to "-2 years",
                packInterval(0, -1, 0) to "-1 day",
                packInterval(0, -2, 0) to "-2 days",
                packInterval(12, -1, 0) to "1 year -1 day",
                packInterval(-12, 1, 0) to "-1 year 1 day",
                packInterval(1, -1, 500) to "1 month -1 day 00:00:00.5",
                packInterval(-13, -1, 1_000) to "-1 year -1 month -1 day 00:00:01",
                packInterval(-1, 2, -1) to "-1 month 2 days 1193:02:47.295",
                // Overflow boundaries: Int.MAX_VALUE / Int.MIN_VALUE months & days, unsigned uint32 millis
                packInterval(Int.MAX_VALUE, 0, 0) to "178956970 years 7 months",
                packInterval(Int.MIN_VALUE, 0, 0) to "-178956970 years -8 months",
                packInterval(0, Int.MAX_VALUE, 0) to "2147483647 days",
                packInterval(0, Int.MIN_VALUE, 0) to "-2147483648 days",
                packInterval(0, 0, Int.MAX_VALUE) to "596:31:23.647",
                packInterval(0, 0, Int.MIN_VALUE) to "596:31:23.648",
                packInterval(0, 0, -1) to "1193:02:47.295",
                packInterval(Int.MIN_VALUE, Int.MIN_VALUE, -1) to
                        "-178956970 years -8 months -2147483648 days 1193:02:47.295",
                packInterval(Int.MAX_VALUE, Int.MAX_VALUE, -1) to
                        "178956970 years 7 months 2147483647 days 1193:02:47.295",
                null to null)

        val builder = VARBINARY.createBlockBuilder(null, cases.size)
        for ((bytes, _) in cases) {
            if (bytes == null) builder.appendNull()
            else VARBINARY.writeSlice(builder, Slices.wrappedBuffer(*bytes))
        }
        val coerced = coercion.coerce(builder.build())
        val actual = List(coerced.positionCount) { i ->
            if (coerced.isNull(i)) null else VARCHAR.getSlice(coerced, i).toStringUtf8()
        }
        assertThat(actual).containsExactlyElementsOf(cases.map { it.second })
    }

    @Test
    fun formatDuckdbIntervalHandlesNegativeMicrosAndLongMinValueWithoutOverflow() {
        assertThat(DucklakeParquetPromotedCoercion.formatDuckdbInterval(0, 0, -1L)).isEqualTo("-00:00:00.000001")
        assertThat(DucklakeParquetPromotedCoercion.formatDuckdbInterval(0, 0, -100_000L)).isEqualTo("-00:00:00.1")
        assertThat(DucklakeParquetPromotedCoercion.formatDuckdbInterval(0, 0, -3_661_000_000L)).isEqualTo("-01:01:01")
        assertThat(DucklakeParquetPromotedCoercion.formatDuckdbInterval(0, 1, -1_000L)).isEqualTo("1 day -00:00:00.001")
        assertThat(DucklakeParquetPromotedCoercion.formatDuckdbInterval(-3, 1, -500_000L))
                .isEqualTo("-3 months 1 day -00:00:00.5")
        assertThat(DucklakeParquetPromotedCoercion.formatDuckdbInterval(0, 0, Long.MIN_VALUE))
                .isEqualTo("-2562047788:00:54.775808")
        assertThat(DucklakeParquetPromotedCoercion.formatDuckdbInterval(0, 0, Long.MAX_VALUE))
                .isEqualTo("2562047788:00:54.775807")
    }

    @Test
    fun unsupportedIntervalShapesTargetsAndRawFlbaToVarcharRefuseLoudly() {
        val validInterval = Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(12)
                .`as`(LogicalTypeAnnotation.intervalType()).named("iv")
        val wrongLen8 = org.apache.parquet.schema.PrimitiveType(
                org.apache.parquet.schema.Type.Repetition.OPTIONAL,
                PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
                8,
                "iv8").withLogicalTypeAnnotation(LogicalTypeAnnotation.intervalType())
        val wrongLen16 = org.apache.parquet.schema.PrimitiveType(
                org.apache.parquet.schema.Type.Repetition.OPTIONAL,
                PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
                16,
                "iv16").withLogicalTypeAnnotation(LogicalTypeAnnotation.intervalType())
        val wrongPhysical = org.apache.parquet.schema.PrimitiveType(
                org.apache.parquet.schema.Type.Repetition.OPTIONAL,
                PrimitiveTypeName.BINARY,
                "iv_bin").withLogicalTypeAnnotation(LogicalTypeAnnotation.intervalType())
        val unannotatedFlba12 = Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(12).named("raw12")
        val uuidFlba16 = Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(16)
                .`as`(LogicalTypeAnnotation.uuidType()).named("u")

        val unsupportedPairs = listOf(
                VARCHAR to wrongLen8,
                VARCHAR to wrongLen16,
                VARCHAR to wrongPhysical,
                VarcharType.createVarcharType(16) to validInterval,
                VARBINARY to validInterval,
                BIGINT to validInterval,
                VARCHAR to unannotatedFlba12,
                VARCHAR to uuidFlba16)
        for ((target, physical) in unsupportedPairs) {
            assertThatThrownBy { DucklakeParquetPromotedCoercion.primitiveCoercion(target, physical) }
                    .`as`("expected NOT_SUPPORTED for %s <- %s", target, physical)
                    .isInstanceOfSatisfying(TrinoException::class.java) {
                        assertThat(it.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                    }
        }

        // Corrupt non-12-byte slice at decode time must fail loudly rather than return garbage or IOOBE.
        val coercion = DucklakeParquetPromotedCoercion.primitiveCoercion(VARCHAR, validInterval)!!
        val badBlock = VARBINARY.createBlockBuilder(null, 1)
                .also { VARBINARY.writeSlice(it, Slices.wrappedBuffer(1, 2, 3)) }
                .build()
        assertThatThrownBy { coercion.coerce(badBlock) }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                }

        // MAP containing INTERVAL without a MapType factory refuses NOT_SUPPORTED loudly.
        val mapSchema = Types.buildMessage()
                .addField(Types.optionalGroup()
                        .`as`(LogicalTypeAnnotation.mapType())
                        .addField(Types.repeatedGroup()
                                .addField(Types.required(PrimitiveTypeName.BINARY)
                                        .`as`(LogicalTypeAnnotation.stringType()).named("key"))
                                .addField(Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(12)
                                        .`as`(LogicalTypeAnnotation.intervalType()).named("value"))
                                .named("key_value"))
                        .named("m"))
                .named("root")
        val targetMap = MapType(VARCHAR, VARCHAR, typeOperators)
        assertThatThrownBy {
            DucklakeParquetTypeUtils.constructFieldPlan(
                    targetMap, ColumnIOFactory().getColumnIO(mapSchema).getChild(0), mapTypeFactory = null)
        }.isInstanceOfSatisfying(TrinoException::class.java) {
            assertThat(it.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
        }
    }

    @Test
    fun ordinaryVarcharAndVarbinaryRemainUncoercedAndPrunable() {
        val stringLeaf = Types.optional(PrimitiveTypeName.BINARY)
                .`as`(LogicalTypeAnnotation.stringType()).named("s")
        val bareBinaryLeaf = Types.optional(PrimitiveTypeName.BINARY).named("b")
        val rawFlbaLeaf = Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(12).named("raw")

        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(VARCHAR, stringLeaf)).isNull()
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(VARCHAR, bareBinaryLeaf)).isNull()
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(VARBINARY, bareBinaryLeaf)).isNull()
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(VARBINARY, rawFlbaLeaf)).isNull()

        val strFile = singleChunkFile(
                org.apache.parquet.format.Type.BYTE_ARRAY,
                "alpha".toByteArray(),
                "zeta".toByteArray())
        val rawFlbaFile = singleChunkFile(
                org.apache.parquet.format.Type.FIXED_LEN_BYTE_ARRAY,
                byteArrayOf(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1),
                byteArrayOf(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2))
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(strFile, stringLeaf, 0, VARCHAR)).isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(strFile, bareBinaryLeaf, 0, VARCHAR)).isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(strFile, bareBinaryLeaf, 0, VARBINARY)).isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(rawFlbaFile, rawFlbaLeaf, 0, VARBINARY)).isTrue()
    }

    @Test
    fun intervalNestedRowArrayTwoLevelListAndMapPlanAndCoerceNullsAndValues() {
        val intervalLeaf = Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(12)
                .`as`(LogicalTypeAnnotation.intervalType()).named("iv")
        val stringLeaf = Types.optional(PrimitiveTypeName.BINARY)
                .`as`(LogicalTypeAnnotation.stringType()).named("label")
        val binaryLeaf = Types.optional(PrimitiveTypeName.BINARY).named("bin")

        // 1) Legacy 2-level repeated primitive LIST of INTERVAL
        val twoLevel = ColumnIOFactory().getColumnIO(
                MessageTypeParser.parseMessageType("message m { repeated fixed_len_byte_array(12) ivs (INTERVAL); }"))
        val twoLevelPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                ArrayType(VARCHAR), twoLevel.getChild(0), mapFactory).orElseThrow()
        assertThat((twoLevelPlan.field as GroupField).type).isEqualTo(ArrayType(VARBINARY))
        val arrBuilder = ArrayType(VARBINARY).createBlockBuilder(null, 3) as ArrayBlockBuilder
        arrBuilder.buildEntry<RuntimeException> { elems ->
            VARBINARY.writeSlice(elems, Slices.wrappedBuffer(*packInterval(0, 1, 0)))
            elems.appendNull()
            VARBINARY.writeSlice(elems, Slices.wrappedBuffer(*packInterval(3, 0, 0)))
        }
        arrBuilder.appendNull()
        arrBuilder.buildEntry<RuntimeException> { }
        val coercedArr = twoLevelPlan.coercion!!.coerce(arrBuilder.build())
        assertThat(coercedArr.isNull(0)).isFalse()
        assertThat(coercedArr.isNull(1)).isTrue()
        assertThat(coercedArr.isNull(2)).isFalse()
        val elems0 = ArrayType(VARCHAR).getObject(coercedArr, 0)
        assertThat(VARCHAR.getSlice(elems0, 0).toStringUtf8()).isEqualTo("1 day")
        assertThat(elems0.isNull(1)).isTrue()
        assertThat(VARCHAR.getSlice(elems0, 2).toStringUtf8()).isEqualTo("3 months")
        assertThat(ArrayType(VARCHAR).getObject(coercedArr, 2).positionCount).isZero()

        // 2) ROW(iv INTERVAL, label VARCHAR, bin VARBINARY)
        val rowSchema = Types.buildMessage()
                .addField(Types.optionalGroup()
                        .addField(intervalLeaf)
                        .addField(stringLeaf)
                        .addField(binaryLeaf)
                        .named("r"))
                .named("root")
        val targetRow = RowType.from(listOf(
                RowType.Field(Optional.of("iv"), VARCHAR),
                RowType.Field(Optional.of("label"), VARCHAR),
                RowType.Field(Optional.of("bin"), VARBINARY)))
        val rowPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetRow, ColumnIOFactory().getColumnIO(rowSchema).getChild(0), mapFactory).orElseThrow()
        val rowGroupField = rowPlan.field as GroupField
        val readRow = rowGroupField.type as RowType
        assertThat(readRow.fields.map { it.type }).containsExactly(VARBINARY, VARCHAR, VARBINARY)
        assertThat(rowGroupField.children[0].get()).isInstanceOf(PrimitiveField::class.java)
        val rowBuilder = readRow.createBlockBuilder(null, 2) as RowBlockBuilder
        rowBuilder.buildEntry<RuntimeException> { fields ->
            VARBINARY.writeSlice(fields[0], Slices.wrappedBuffer(*packInterval(1, -1, 500)))
            VARCHAR.writeString(fields[1], "mixed")
            VARBINARY.writeSlice(fields[2], Slices.wrappedBuffer(0x01, 0x02, 0x03))
        }
        rowBuilder.appendNull()
        val coercedRow = rowPlan.coercion!!.coerce(rowBuilder.build())
        assertThat(coercedRow.isNull(0)).isFalse()
        assertThat(coercedRow.isNull(1)).isTrue()
        val sqlRow = targetRow.getObject(coercedRow, 0)
        assertThat(VARCHAR.getSlice(sqlRow.getRawFieldBlock(0), sqlRow.rawIndex).toStringUtf8())
                .isEqualTo("1 month -1 day 00:00:00.5")
        assertThat(VARCHAR.getSlice(sqlRow.getRawFieldBlock(1), sqlRow.rawIndex).toStringUtf8()).isEqualTo("mixed")
        assertThat(VARBINARY.getSlice(sqlRow.getRawFieldBlock(2), sqlRow.rawIndex).bytes)
                .containsExactly(0x01, 0x02, 0x03)

        // 3) MAP(INTERVAL, INTERVAL)
        val mapSchema = Types.buildMessage()
                .addField(Types.optionalGroup()
                        .`as`(LogicalTypeAnnotation.mapType())
                        .addField(Types.repeatedGroup()
                                .addField(Types.required(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(12)
                                        .`as`(LogicalTypeAnnotation.intervalType()).named("key"))
                                .addField(Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(12)
                                        .`as`(LogicalTypeAnnotation.intervalType()).named("value"))
                                .named("key_value"))
                        .named("m"))
                .named("root")
        val targetMap = MapType(VARCHAR, VARCHAR, typeOperators)
        val mapPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetMap, ColumnIOFactory().getColumnIO(mapSchema).getChild(0), mapFactory).orElseThrow()
        val readMap = (mapPlan.field as GroupField).type as MapType
        assertThat(readMap.keyType).isEqualTo(VARBINARY)
        assertThat(readMap.valueType).isEqualTo(VARBINARY)
        val mapBuilder = readMap.createBlockBuilder(null, 2) as MapBlockBuilder
        mapBuilder.buildEntry<RuntimeException> { keys, values ->
            VARBINARY.writeSlice(keys, Slices.wrappedBuffer(*packInterval(0, 1, 0)))
            VARBINARY.writeSlice(values, Slices.wrappedBuffer(*packInterval(3, 0, 0)))
            VARBINARY.writeSlice(keys, Slices.wrappedBuffer(*packInterval(0, 0, -1)))
            values.appendNull()
        }
        mapBuilder.appendNull()
        val coercedMap = mapPlan.coercion!!.coerce(mapBuilder.build())
        assertThat(coercedMap.isNull(0)).isFalse()
        assertThat(coercedMap.isNull(1)).isTrue()
        val sqlMap = targetMap.getObject(coercedMap, 0)
        assertThat(sqlMap.size).isEqualTo(2)
        assertThat(VARCHAR.getSlice(sqlMap.rawKeyBlock, sqlMap.rawOffset).toStringUtf8()).isEqualTo("1 day")
        assertThat(VARCHAR.getSlice(sqlMap.rawValueBlock, sqlMap.rawOffset).toStringUtf8()).isEqualTo("3 months")
        assertThat(VARCHAR.getSlice(sqlMap.rawKeyBlock, sqlMap.rawOffset + 1).toStringUtf8()).isEqualTo("1193:02:47.295")
        assertThat(sqlMap.rawValueBlock.isNull(sqlMap.rawOffset + 1)).isTrue()
    }

    @Test
    fun intervalLeafSkipsRowGroupPushdownAndOmitsCatalogBoundsWhilePreservingCounts() {
        val intervalLeaf = Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(12)
                .`as`(LogicalTypeAnnotation.intervalType()).named("iv")
        val rawFlbaLeaf = Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(12).named("raw12")
        val noStatsFlba = singleChunkFile(org.apache.parquet.format.Type.FIXED_LEN_BYTE_ARRAY, null, null)
        val withStatsFlba = singleChunkFile(
                org.apache.parquet.format.Type.FIXED_LEN_BYTE_ARRAY,
                packInterval(0, 1, 0),
                packInterval(3, 0, 0))

        // Coerced INTERVAL leaves and non-BINARY FLBA under VARCHAR must never push down to Parquet.
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsFlba, intervalLeaf, 0, VARCHAR)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(withStatsFlba, intervalLeaf, 0, VARCHAR)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(noStatsFlba, intervalLeaf, 0, VARBINARY)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(withStatsFlba, rawFlbaLeaf, 0, VARCHAR)).isFalse()

        // extractStats must omit raw-byte min/max bounds even when omitBounds=false, while preserving counts.
        val schema = Types.buildMessage().addField(intervalLeaf).named("root")
        val chunk = ColumnChunk().apply {
            setFile_offset(0L)
            setMeta_data(ColumnMetaData().apply {
                setType(org.apache.parquet.format.Type.FIXED_LEN_BYTE_ARRAY)
                setEncodings(listOf(Encoding.PLAIN))
                setPath_in_schema(listOf("iv"))
                setCodec(CompressionCodec.UNCOMPRESSED)
                setNum_values(5L)
                setTotal_uncompressed_size(96L)
                setTotal_compressed_size(80L)
                setData_page_offset(0L)
                setStatistics(Statistics().apply {
                    setMin_value(packInterval(0, 1, 0))
                    setMax_value(packInterval(3, 0, 0))
                    setNull_count(2L)
                })
            })
        }
        val file = FileMetaData().apply {
            setVersion(1)
            setSchema(listOf(SchemaElement("root")))
            setNum_rows(5L)
            setRow_groups(listOf(RowGroup().apply {
                setColumns(listOf(chunk))
                setNum_rows(5L)
                setTotal_byte_size(0L)
            }))
        }
        val stats = DucklakeStatsExtractor.extractStats(
                file, listOf(LeafStatsTarget(1L, VARCHAR, 0, omitBounds = false)), schema)
        assertThat(stats).containsExactly(DucklakeFileColumnStats(1L, 80L, 3L, 2L, null, null, null))
    }

    private fun packInterval(months: Int, days: Int, millis: Int): ByteArray =
            ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN)
                    .putInt(months)
                    .putInt(days)
                    .putInt(millis)
                    .array()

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
}
