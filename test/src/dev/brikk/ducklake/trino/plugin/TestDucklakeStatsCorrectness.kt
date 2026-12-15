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
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.RealType.REAL
import org.apache.parquet.format.ColumnChunk
import org.apache.parquet.format.ColumnMetaData
import org.apache.parquet.format.CompressionCodec
import org.apache.parquet.format.Encoding
import org.apache.parquet.format.FileMetaData
import org.apache.parquet.format.RowGroup
import org.apache.parquet.format.SchemaElement
import org.apache.parquet.format.Statistics
import org.apache.parquet.format.Type
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.math.BigInteger
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.time.LocalDate

internal class TestDucklakeStatsCorrectness {
    @Test
    fun importedDecimalStatsDecodePhysicalScaleNotTargetScale() {
        val schema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.INT64)
                        .`as`(LogicalTypeAnnotation.decimalType(2, 10)).named("dec10_2"))
                .addField(Types.optional(PrimitiveTypeName.INT32)
                        .`as`(LogicalTypeAnnotation.decimalType(2, 5)).named("dec5_2"))
                .addField(Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(9)
                        .`as`(LogicalTypeAnnotation.decimalType(2, 19)).named("dec19_2"))
                .addField(Types.optional(PrimitiveTypeName.INT64)
                        .`as`(LogicalTypeAnnotation.decimalType(0, 10)).named("dec10_0"))
                .addField(Types.optional(PrimitiveTypeName.BINARY)
                        .`as`(LogicalTypeAnnotation.decimalType(2, 10)).named("dec_bin"))
                .addField(Types.optionalGroup()
                        .addField(Types.optional(PrimitiveTypeName.INT64)
                                .`as`(LogicalTypeAnnotation.decimalType(2, 10)).named("d"))
                        .named("nested"))
                .named("root")
        val target12Scale4 = DecimalType.createDecimalType(12, 4)
        val target24Scale5 = DecimalType.createDecimalType(24, 5)
        val target12Scale2 = DecimalType.createDecimalType(12, 2)
        val flbaMin = BigInteger("-1234567890123456789").toByteArray()
        val flbaMax = BigInteger("1234567890123456789").toByteArray()
        val file = fileMetaData(
                rowGroup(4L,
                        column(Type.INT64, longBytes(12345L), longBytes(99999L), 1L, compressedSize = 10L),
                        column(Type.INT32, intBytes(-12345), intBytes(45678), 0L, compressedSize = 20L),
                        column(Type.FIXED_LEN_BYTE_ARRAY, flbaMin, flbaMax, 1L, compressedSize = 30L),
                        column(Type.INT64, longBytes(-50L), longBytes(12345L), 0L, compressedSize = 40L),
                        column(
                                Type.BYTE_ARRAY,
                                BigInteger.valueOf(12345L).toByteArray(),
                                BigInteger.valueOf(12345L).toByteArray(),
                                0L,
                                compressedSize = 50L),
                        column(Type.INT64, longBytes(12345L), longBytes(12345L), 1L, compressedSize = 60L)),
                rowGroup(3L,
                        column(Type.INT64, longBytes(-50025L), longBytes(1_000_000L), 0L, compressedSize = 15L),
                        column(Type.INT32, intBytes(0), intBytes(100), 1L, compressedSize = 25L),
                        column(Type.FIXED_LEN_BYTE_ARRAY, BigInteger.ZERO.toByteArray(), flbaMax, 0L, compressedSize = 35L),
                        column(Type.INT64, longBytes(100L), longBytes(200L), 1L, compressedSize = 45L),
                        column(
                                Type.BYTE_ARRAY,
                                BigInteger.valueOf(-100L).toByteArray(),
                                BigInteger.valueOf(12345L).toByteArray(),
                                0L,
                                compressedSize = 55L),
                        column(Type.INT64, longBytes(23456L), longBytes(34567L), 0L, compressedSize = 65L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(1L, target12Scale4, 0),
                        LeafStatsTarget(2L, target12Scale4, 1),
                        LeafStatsTarget(3L, target24Scale5, 2),
                        LeafStatsTarget(4L, target12Scale2, 3),
                        LeafStatsTarget(5L, target12Scale4, 4),
                        LeafStatsTarget(6L, target12Scale4, 5)),
                schema)

        assertThat(stats[0]).isEqualTo(
                DucklakeFileColumnStats(1L, 25L, 6L, 1L, "-500.2500", "10000.0000", null))
        assertThat(stats[1]).isEqualTo(
                DucklakeFileColumnStats(2L, 45L, 6L, 1L, "-123.4500", "456.7800", null))
        assertThat(stats[2]).isEqualTo(
                DucklakeFileColumnStats(3L, 65L, 6L, 1L, "-12345678901234567.89000", "12345678901234567.89000", null))
        assertThat(stats[3]).isEqualTo(
                DucklakeFileColumnStats(4L, 85L, 6L, 1L, "-50.00", "12345.00", null))
        assertThat(stats[4]).isEqualTo(
                DucklakeFileColumnStats(5L, 105L, 7L, 0L, "-1.0000", "123.4500", null))
        assertThat(stats[5]).isEqualTo(
                DucklakeFileColumnStats(6L, 125L, 6L, 1L, "123.4500", "345.6700", null))
    }

    @Test
    fun decimalIncompatibleScaleOverflowAndUnsignedLeavesYieldUnknownBounds() {
        val schema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.INT64)
                        .`as`(LogicalTypeAnnotation.decimalType(2, 10)).named("overflow_int_digits"))
                .addField(Types.optional(PrimitiveTypeName.INT64)
                        .`as`(LogicalTypeAnnotation.decimalType(4, 10)).named("narrower_target_scale"))
                .addField(Types.optional(PrimitiveTypeName.INT64)
                        .`as`(LogicalTypeAnnotation.intType(64, false)).named("uint64_leaf"))
                .addField(Types.optional(PrimitiveTypeName.INT64).named("unannotated_int64"))
                .addField(Types.optional(PrimitiveTypeName.INT64)
                        .`as`(LogicalTypeAnnotation.decimalType(2, 10)).named("inverted_decimal"))
                .named("root")
        val file = fileMetaData(
                rowGroup(4L,
                        column(Type.INT64, longBytes(12345L), longBytes(9_999_999_999L), 1L, compressedSize = 10L),
                        column(Type.INT64, longBytes(12345L), longBytes(67890L), 0L, compressedSize = 20L),
                        column(Type.INT64, longBytes(1L), longBytes(-1L), 1L, compressedSize = 30L),
                        column(Type.INT64, longBytes(1L), longBytes(10L), 0L, compressedSize = 40L),
                        column(Type.INT64, longBytes(50000L), longBytes(10000L), 0L, compressedSize = 50L)))

        val target11Scale4 = DecimalType.createDecimalType(11, 4)
        val target12Scale2 = DecimalType.createDecimalType(12, 2)
        val target20Scale0 = DecimalType.createDecimalType(20, 0)
        val target38Scale0 = DecimalType.createDecimalType(38, 0)
        val target12Scale4 = DecimalType.createDecimalType(12, 4)

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(1L, target11Scale4, 0),
                        LeafStatsTarget(2L, target12Scale2, 1),
                        LeafStatsTarget(3L, target20Scale0, 2),
                        LeafStatsTarget(4L, target38Scale0, 3),
                        LeafStatsTarget(5L, target12Scale4, 4)),
                schema)

        assertThat(stats[0]).isEqualTo(DucklakeFileColumnStats(1L, 10L, 3L, 1L, null, null, null))
        assertThat(stats[1]).isEqualTo(DucklakeFileColumnStats(2L, 20L, 4L, 0L, null, null, null))
        assertThat(stats[2]).isEqualTo(DucklakeFileColumnStats(3L, 30L, 3L, 1L, null, null, null))
        assertThat(stats[3]).isEqualTo(DucklakeFileColumnStats(4L, 40L, 4L, 0L, null, null, null))
        assertThat(stats[4]).isEqualTo(DucklakeFileColumnStats(5L, 50L, 4L, 0L, null, null, null))

        val dec10Scale2Leaf = schema.getType(0).asPrimitiveType()
        val dec10Scale4Leaf = schema.getType(1).asPrimitiveType()
        val uint64Leaf = schema.getType(2).asPrimitiveType()
        val int64Leaf = schema.getType(3).asPrimitiveType()
        val safeDecFile = fileMetaData(rowGroup(4L, column(Type.INT64, longBytes(12345L), longBytes(99999L), 0L)))
        val invertedDecFile = fileMetaData(rowGroup(4L, column(Type.INT64, longBytes(50000L), longBytes(10000L), 0L)))

        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(safeDecFile, dec10Scale2Leaf, 0, target12Scale4)).isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                safeDecFile, dec10Scale2Leaf, 0, DecimalType.createDecimalType(22, 4))).isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(safeDecFile, dec10Scale2Leaf, 0, target11Scale4)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(safeDecFile, dec10Scale4Leaf, 0, target12Scale2)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(safeDecFile, uint64Leaf, 0, target20Scale0)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(safeDecFile, int64Leaf, 0, target38Scale0)).isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(invertedDecFile, dec10Scale2Leaf, 0, target12Scale4)).isFalse()
    }

    @Test
    fun multiRowGroupNonFiniteFloatsAndBceDatesStayTypedOrUnknown() {
        val schema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.DOUBLE).named("inf_both_orders"))
                .addField(Types.optional(PrimitiveTypeName.DOUBLE).named("inverted_inf"))
                .addField(Types.optional(PrimitiveTypeName.DOUBLE).named("signed_zeros"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("real_inf_and_nan"))
                .addField(Types.optional(PrimitiveTypeName.INT32)
                        .`as`(LogicalTypeAnnotation.dateType()).named("bce_and_ce_date"))
                .named("root")
        val bceDay = LocalDate.of(-50, 1, 1).toEpochDay().toInt()
        val ceDay = LocalDate.of(2024, 1, 1).toEpochDay().toInt()
        val file = fileMetaData(
                rowGroup(2L,
                        column(Type.DOUBLE, doubleBytes(Double.POSITIVE_INFINITY), doubleBytes(Double.POSITIVE_INFINITY), 0L, compressedSize = 10L),
                        column(Type.DOUBLE, doubleBytes(Double.POSITIVE_INFINITY), doubleBytes(Double.NEGATIVE_INFINITY), 0L, compressedSize = 20L),
                        column(Type.DOUBLE, doubleBytes(-0.0), doubleBytes(-0.0), 0L, compressedSize = 30L),
                        column(Type.FLOAT, floatBytes(Float.NEGATIVE_INFINITY), floatBytes(-2.0f), 0L, compressedSize = 40L),
                        column(Type.INT32, intBytes(bceDay), intBytes(bceDay), 0L, compressedSize = 50L)),
                rowGroup(2L,
                        column(Type.DOUBLE, doubleBytes(Double.NEGATIVE_INFINITY), doubleBytes(Double.NEGATIVE_INFINITY), 0L, compressedSize = 15L),
                        column(Type.DOUBLE, doubleBytes(1.0), doubleBytes(2.0), 0L, compressedSize = 25L),
                        column(Type.DOUBLE, doubleBytes(0.0), doubleBytes(0.0), 0L, compressedSize = 35L),
                        column(Type.FLOAT, floatBytes(Float.NaN), floatBytes(Float.NaN), 0L, compressedSize = 45L),
                        column(Type.INT32, intBytes(ceDay), intBytes(ceDay), 0L, compressedSize = 55L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(1L, DOUBLE, 0),
                        LeafStatsTarget(2L, DOUBLE, 1),
                        LeafStatsTarget(3L, DOUBLE, 2),
                        LeafStatsTarget(4L, REAL, 3),
                        LeafStatsTarget(5L, DATE, 4)),
                schema)

        assertThat(stats[0]).isEqualTo(DucklakeFileColumnStats(1L, 25L, 4L, 0L, "-Infinity", "Infinity", true))
        assertThat(stats[1]).isEqualTo(DucklakeFileColumnStats(2L, 45L, 4L, 0L, null, null, true))
        assertThat(stats[2]).isEqualTo(DucklakeFileColumnStats(3L, 65L, 4L, 0L, "-0.0", "0.0", true))
        assertThat(stats[3]).isEqualTo(DucklakeFileColumnStats(4L, 85L, 4L, 0L, null, null, true))
        assertThat(stats[4]).isEqualTo(DucklakeFileColumnStats(5L, 105L, 4L, 0L, "0051-01-01 (BC)", "2024-01-01", null))
    }

    @Test
    fun requiredLeafWithContradictoryAllNullChunkAndAbsentBoundsInvalidatesMixedRowGroupStats() {
        val schema = Types.buildMessage()
                .addField(Types.required(PrimitiveTypeName.INT64)
                        .`as`(LogicalTypeAnnotation.decimalType(2, 10)).named("req_dec"))
                .addField(Types.optionalGroup()
                        .addField(Types.required(PrimitiveTypeName.INT64)
                                .`as`(LogicalTypeAnnotation.decimalType(2, 10)).named("nested_req_dec"))
                        .named("opt_struct"))
                .named("root")
        // RG1 has null_count == num_values with NO min/max bounds (contradictory on top-level
        // required leaf, legal on required leaf inside optional struct); RG2 has [500.00, 600.00].
        val file = fileMetaData(
                rowGroup(5L,
                        columnWithoutBounds(Type.INT64, nullCount = 5L, compressedSize = 10L),
                        columnWithoutBounds(Type.INT64, nullCount = 5L, compressedSize = 20L)),
                rowGroup(5L,
                        column(Type.INT64, longBytes(50000L), longBytes(60000L), 0L, compressedSize = 15L),
                        column(Type.INT64, longBytes(50000L), longBytes(60000L), 0L, compressedSize = 25L)))

        val target12Scale4 = DecimalType.createDecimalType(12, 4)
        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(1L, target12Scale4, 0),
                        LeafStatsTarget(2L, target12Scale4, 1)),
                schema)

        assertThat(stats[0]).isEqualTo(DucklakeFileColumnStats(1L, 25L, null, null, null, null, null))
        assertThat(stats[1]).isEqualTo(DucklakeFileColumnStats(2L, 45L, 5L, 5L, "500.0000", "600.0000", null))
    }

    private companion object {
        fun fileMetaData(vararg rowGroups: RowGroup): FileMetaData =
            FileMetaData().apply {
                setVersion(1)
                setSchema(listOf(SchemaElement("root")))
                setNum_rows(0L)
                setRow_groups(listOf(*rowGroups))
            }

        fun rowGroup(valueCountPerColumn: Long, vararg columns: ColumnChunk): RowGroup =
            RowGroup().apply {
                setColumns(listOf(*columns))
                setNum_rows(valueCountPerColumn)
                setTotal_byte_size(0L)
                for (chunk in columns) {
                    chunk.getMeta_data().setNum_values(valueCountPerColumn)
                }
            }

        fun column(
                type: Type,
                minValue: ByteArray,
                maxValue: ByteArray,
                nullCount: Long,
                compressedSize: Long = 0L): ColumnChunk {
            val meta = ColumnMetaData().apply {
                setType(type)
                setEncodings(listOf(Encoding.PLAIN))
                setPath_in_schema(listOf("leaf"))
                setCodec(CompressionCodec.UNCOMPRESSED)
                setNum_values(0L)
                setTotal_uncompressed_size(0L)
                setTotal_compressed_size(compressedSize)
                setData_page_offset(0L)
                setStatistics(Statistics().apply {
                    setMin_value(minValue)
                    setMax_value(maxValue)
                    setNull_count(nullCount)
                })
            }
            return ColumnChunk().apply {
                setFile_offset(0L)
                setMeta_data(meta)
            }
        }

        fun columnWithoutBounds(
                type: Type,
                nullCount: Long,
                compressedSize: Long = 0L): ColumnChunk {
            val meta = ColumnMetaData().apply {
                setType(type)
                setEncodings(listOf(Encoding.PLAIN))
                setPath_in_schema(listOf("leaf"))
                setCodec(CompressionCodec.UNCOMPRESSED)
                setNum_values(0L)
                setTotal_uncompressed_size(0L)
                setTotal_compressed_size(compressedSize)
                setData_page_offset(0L)
                setStatistics(Statistics().apply {
                    setNull_count(nullCount)
                })
            }
            return ColumnChunk().apply {
                setFile_offset(0L)
                setMeta_data(meta)
            }
        }

        fun intBytes(v: Int): ByteArray =
            ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(v).array()

        fun longBytes(v: Long): ByteArray =
            ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array()

        fun floatBytes(v: Float): ByteArray =
            ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putFloat(v).array()

        fun doubleBytes(v: Double): ByteArray =
            ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(v).array()
    }
}
