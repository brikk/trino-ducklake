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
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimeType.TIME_MICROS
import io.trino.spi.type.TimeType.TIME_MILLIS
import io.trino.spi.type.TimeType.TIME_NANOS
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.UuidType.UUID
import io.trino.spi.type.VarcharType.VARCHAR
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
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.math.BigInteger
import java.nio.ByteBuffer
import java.nio.ByteOrder

internal class TestDucklakeStatsExtractor {
    @Test
    fun testConvertIntegerStats() {
        val bytes = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(42).array()
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, INTEGER)).isEqualTo("42")
    }

    @Test
    fun timestampStatsUsePhysicalUnitsAndDuckdbText() {
        assertThat(DucklakeStatsExtractor.convertStatValue(
                longBytes(0L), TimestampType.createTimestampType(0), Type.INT64))
                .isEqualTo("1970-01-01 00:00:00")
        assertThat(DucklakeStatsExtractor.convertStatValue(
                longBytes(123L), TimestampType.createTimestampType(3), Type.INT64))
                .isEqualTo("1970-01-01 00:00:00.123")
        assertThat(DucklakeStatsExtractor.convertStatValue(
                longBytes(123_456L), TimestampType.createTimestampType(6), Type.INT64))
                .isEqualTo("1970-01-01 00:00:00.123456")
        assertThat(DucklakeStatsExtractor.convertStatValue(
                longBytes(123_456_789L), TimestampType.createTimestampType(9), Type.INT64))
                .isEqualTo("1970-01-01 00:00:00.123456789")
        assertThat(DucklakeStatsExtractor.convertStatValue(
                longBytes(123_456L), TIMESTAMP_TZ_MICROS, Type.INT64))
                .isEqualTo("1970-01-01 00:00:00.123456+00")
    }

    @Test
    fun timeStatsUseThePhysicalUnitAndDuckdbText() {
        val schema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.INT64).`as`(LogicalTypeAnnotation.timeType(false, TimeUnit.MICROS)).named("micros"))
                .addField(Types.optional(PrimitiveTypeName.INT32).`as`(LogicalTypeAnnotation.timeType(false, TimeUnit.MILLIS)).named("millis"))
                .addField(Types.optional(PrimitiveTypeName.INT64).`as`(LogicalTypeAnnotation.timeType(false, TimeUnit.NANOS)).named("nanos"))
                .named("root")
        val file = fileMetaData(rowGroup(2,
                column(Type.INT64, longBytes(45_296_000_000L), longBytes(86_399_999_999L), 0),
                column(Type.INT32, intBytes(0), intBytes(45_296_500), 0),
                column(Type.INT64, longBytes(1L), longBytes(45_296_123_456_789L), 0)))

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(LeafStatsTarget(1L, TIME_MICROS, 0), LeafStatsTarget(2L, TIME_MILLIS, 1), LeafStatsTarget(3L, TIME_NANOS, 2)),
                schema)

        assertThat(stats.map { it.minValue to it.maxValue }).containsExactly(
                "12:34:56" to "23:59:59.999999",
                "00:00:00" to "12:34:56.5",
                "00:00:00.000000001" to "12:34:56.123456789")
        assertThat(DucklakeStatsExtractor.convertStatValue(longBytes(0L), TIME_MICROS, Type.INT64))
                .`as`("a TIME leaf without its annotation has no known unit")
                .isNull()
    }

    @Test
    fun uuidStatsAreDuckdbsLowercaseText() {
        for (text in listOf("550e8400-e29b-41d4-a716-446655440000", "ffffffff-0000-0000-8000-00000000000a")) {
            val uuid = java.util.UUID.fromString(text)
            val bytes = ByteBuffer.allocate(16).putLong(uuid.mostSignificantBits).putLong(uuid.leastSignificantBits).array()
            assertThat(DucklakeStatsExtractor.convertStatValue(bytes, UUID, Type.FIXED_LEN_BYTE_ARRAY)).isEqualTo(text)
        }
        assertThat(DucklakeStatsExtractor.convertStatValue(ByteArray(15), UUID, Type.FIXED_LEN_BYTE_ARRAY)).isNull()
    }

    @Test
    fun testConvertNegativeInteger() {
        val bytes = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(-17).array()
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, INTEGER)).isEqualTo("-17")
    }

    @Test
    fun testConvertBigintStats() {
        val bytes = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(9_000_000_000L).array()
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, BIGINT)).isEqualTo("9000000000")
    }

    @Test
    fun testConvertDoubleStats() {
        val bytes = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(3.14).array()
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, DOUBLE)).isEqualTo("3.14")
    }

    @Test
    fun testConvertDoubleNan() {
        val bytes = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(Double.NaN).array()
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, DOUBLE)).isNull()
    }

    @Test
    fun testConvertRealStats() {
        val bytes = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putFloat(2.5f).array()
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, REAL)).isEqualTo("2.5")
    }

    @Test
    fun testConvertVarcharStats() {
        val bytes = "hello world".toByteArray(java.nio.charset.StandardCharsets.UTF_8)
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, VARCHAR)).isEqualTo("hello world")
    }

    @Test
    fun testConvertBooleanTrue() {
        val bytes = byteArrayOf(1)
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, BOOLEAN)).isEqualTo("true")
    }

    @Test
    fun testConvertBooleanFalse() {
        val bytes = byteArrayOf(0)
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, BOOLEAN)).isEqualTo("false")
    }

    @Test
    fun testConvertDateStats() {
        val epochDay = java.time.LocalDate.of(2024, 1, 15).toEpochDay().toInt()
        val bytes = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(epochDay).array()
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, DATE)).isEqualTo("2024-01-15")
    }

    @Test
    fun testConvertShortDecimalInt32IsLittleEndian() {
        // decimal(5,2) value 123.45 -> unscaled 12345, stored by parquet as a
        // little-endian INT32. Decoding it big-endian yields garbage.
        val type = DecimalType.createDecimalType(5, 2)
        val bytes = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(12345).array()
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, type, org.apache.parquet.format.Type.INT32))
                .isEqualTo("123.45")
    }

    @Test
    fun testShortDecimalInt32NegativeIsLittleEndian() {
        val type = DecimalType.createDecimalType(5, 2)
        val bytes = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(-12345).array()
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, type, org.apache.parquet.format.Type.INT32))
                .isEqualTo("-123.45")
    }

    @Test
    fun testShortDecimalInt64IsLittleEndian() {
        // decimal(18,4) value 12345.6789 -> unscaled 123456789, stored as little-endian INT64.
        val type = DecimalType.createDecimalType(18, 4)
        val bytes = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(123_456_789L).array()
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, type, org.apache.parquet.format.Type.INT64))
                .isEqualTo("12345.6789")
    }

    @Test
    fun testLongDecimalFixedLenByteArrayIsBigEndian() {
        // High-precision decimals are FIXED_LEN_BYTE_ARRAY / BINARY: big-endian two's complement.
        val type = DecimalType.createDecimalType(38, 0)
        val bytes = BigInteger.valueOf(1_000_000L).toByteArray()
        assertThat(DucklakeStatsExtractor.convertStatValue(bytes, type, org.apache.parquet.format.Type.FIXED_LEN_BYTE_ARRAY))
                .isEqualTo("1000000")
    }

    @Test
    fun testConvertEmptyValue() {
        assertThat(DucklakeStatsExtractor.convertStatValue(ByteArray(0), INTEGER)).isNull()
    }

    @Test
    fun testConvertNullValue() {
        assertThat(DucklakeStatsExtractor.convertStatValue(null, INTEGER)).isNull()
    }

    @Test
    fun extractStatsKeysOutputByLeafFieldId() {
        val file = fileMetaData(
                rowGroup(100L,
                        column(INT_TYPE, intBytes(1), intBytes(5), 0L),
                        column(BYTE_ARRAY_TYPE, utf8Bytes("alpha"), utf8Bytes("delta"), 1L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(42L, INTEGER, 0),
                        LeafStatsTarget(43L, VARCHAR, 1)))

        assertThat(stats).hasSize(2)
        assertThat(stats[0].columnId).isEqualTo(42L)
        assertThat(stats[0].minValue).contains("1")
        assertThat(stats[0].maxValue).contains("5")
        assertThat(stats[0].nullCount).isEqualTo(0L)
        assertThat(stats[1].columnId).isEqualTo(43L)
        assertThat(stats[1].minValue).contains("alpha")
        assertThat(stats[1].maxValue).contains("delta")
        assertThat(stats[1].nullCount).isEqualTo(1L)
    }

    @Test
    fun extractStatsForStructLeavesUsesChildFieldIds() {
        // A table-shaped (id INTEGER, data ROW(a INTEGER, b VARCHAR)). Three parquet
        // leaves: id at index 0, data.a at index 1, data.b at index 2. Targets carry
        // the leaf-level field_ids (catalog children of the ROW).
        val file = fileMetaData(
                rowGroup(50L,
                        column(INT_TYPE, intBytes(1), intBytes(3), 0L),
                        column(INT_TYPE, intBytes(7), intBytes(9), 2L),
                        column(BYTE_ARRAY_TYPE, utf8Bytes("aa"), utf8Bytes("zz"), 5L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(10L, INTEGER, 0),
                        LeafStatsTarget(21L, INTEGER, 1),
                        LeafStatsTarget(22L, VARCHAR, 2)))

        assertThat(stats).extracting(java.util.function.Function<DucklakeFileColumnStats, Long> { it.columnId }).containsExactly(10L, 21L, 22L)
        assertThat(stats[1].minValue).contains("7")
        assertThat(stats[1].maxValue).contains("9")
        assertThat(stats[1].nullCount).isEqualTo(2L)
        assertThat(stats[2].minValue).contains("aa")
        assertThat(stats[2].maxValue).contains("zz")
        assertThat(stats[2].nullCount).isEqualTo(5L)
    }

    @Test
    fun extractStatsRespectsNonContiguousParquetColumnIndices() {
        // Simulates an add_files case where a parquet column at index 1 has been
        // skipped (ignore_extra_columns) so the mapped leaves are at indices 0 and 2.
        // The extractor must look up the correct column chunk by the explicit index.
        val file = fileMetaData(
                rowGroup(20L,
                        column(INT_TYPE, intBytes(1), intBytes(1), 0L),
                        column(INT_TYPE, intBytes(99), intBytes(99), 0L), // skipped
                        column(BYTE_ARRAY_TYPE, utf8Bytes("x"), utf8Bytes("y"), 0L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(100L, INTEGER, 0),
                        LeafStatsTarget(101L, VARCHAR, 2)))

        assertThat(stats).extracting(java.util.function.Function<DucklakeFileColumnStats, Long> { it.columnId }).containsExactly(100L, 101L)
        assertThat(stats[0].maxValue).contains("1")
        // If parquetColumnIndex were positional in the leaf list, the second target
        // would have picked up the skipped column's INT bytes and decoded "99" instead
        // of the VARCHAR-decoded "x"/"y" — pin against that regression.
        assertThat(stats[1].minValue!!).doesNotContain("99")
        assertThat(stats[1].minValue).contains("x")
        assertThat(stats[1].maxValue).contains("y")
    }

    @Test
    fun extractStatsMergesStatisticsAcrossRowGroups() {
        val file = fileMetaData(
                rowGroup(10L, column(INT_TYPE, intBytes(3), intBytes(8), 1L)),
                rowGroup(10L, column(INT_TYPE, intBytes(1), intBytes(12), 2L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file, listOf(LeafStatsTarget(7L, INTEGER, 0)))

        assertThat(stats).hasSize(1)
        // value_count is the NON-NULL count: each row group has num_values=10, with 1 and 2 nulls
        // respectively, so (10-1) + (10-2) = 17. null counts accumulate to 3.
        assertThat(stats[0].valueCount).isEqualTo(17L)
        assertThat(stats[0].nullCount).isEqualTo(3L)
        // Stats stored as text must merge numerically: lexically "8" > "12".
        assertThat(stats[0].minValue).contains("1")
        assertThat(stats[0].maxValue).contains("12")
    }

    @Test
    fun extractStatsValueCountExcludesNulls() {
        // A single row group of 100 values with 30 nulls must report value_count=70, not 100. The invariant the
        // DucklakeMetadata consumer relies on is value_count + null_count == row count, matching
        // the DuckDB writer path (COUNT(col) for value_count) and the DuckLake spec
        // (value_count = num_values - null_count). Emitting num_values (100) would inflate the
        // consumer's totalCount past the file row count and suppress the column's stats.
        val file = fileMetaData(
                rowGroup(100L, column(INT_TYPE, intBytes(1), intBytes(99), 30L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file, listOf(LeafStatsTarget(7L, INTEGER, 0)))

        assertThat(stats).hasSize(1)
        assertThat(stats[0].valueCount).isEqualTo(70L)
        assertThat(stats[0].nullCount).isEqualTo(30L)
        assertThat(stats[0].valueCount!! + stats[0].nullCount!!).isEqualTo(100L)
    }

    @Test
    fun missingBoundsInOneNonNullRowGroupMakesFileBoundsUnknown() {
        val file = fileMetaData(
                rowGroup(10L, column(INT_TYPE, intBytes(1), intBytes(10), 0L)),
                rowGroup(10L, columnWithoutBounds(INT_TYPE, 0L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file, listOf(LeafStatsTarget(7L, INTEGER, 0))).single()

        assertThat(stats.valueCount).isEqualTo(20L)
        assertThat(stats.nullCount).isZero()
        assertThat(stats.minValue).isNull()
        assertThat(stats.maxValue).isNull()
    }

    @Test
    fun missingNullCountMakesFileCountsAndBoundsUnknown() {
        val file = fileMetaData(rowGroup(10L, columnWithoutBounds(INT_TYPE, null)))
        val stats = DucklakeStatsExtractor.extractStats(
                file, listOf(LeafStatsTarget(7L, INTEGER, 0))).single()

        assertThat(stats.valueCount).isNull()
        assertThat(stats.nullCount).isNull()
        assertThat(stats.minValue).isNull()
        assertThat(stats.maxValue).isNull()
    }

    @Test
    fun widenedInt32ToBigintDecodesBoundsAndPreservesCounts() {
        val schema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.INT32).named("i32"))
                .addField(Types.optional(PrimitiveTypeName.INT32)
                        .`as`(LogicalTypeAnnotation.intType(16, true)).named("i16"))
                .addField(Types.optional(PrimitiveTypeName.INT32)
                        .`as`(LogicalTypeAnnotation.intType(8, true)).named("i8"))
                .addField(Types.optional(PrimitiveTypeName.INT32)
                        .`as`(LogicalTypeAnnotation.intType(32, false)).named("u32"))
                .addField(Types.optional(PrimitiveTypeName.INT64).named("i64"))
                .named("root")
        val file = fileMetaData(
                rowGroup(5L,
                        column(Type.INT32, intBytes(Int.MIN_VALUE), intBytes(-10), 1L, compressedSize = 111L),
                        column(Type.INT32, intBytes(-32_768), intBytes(-1), 0L, compressedSize = 120L),
                        column(Type.INT32, intBytes(-128), intBytes(127), 2L, compressedSize = 130L),
                        column(Type.INT32, intBytes(1), intBytes(3_000_000_000L.toInt()), 0L, compressedSize = 140L),
                        column(Type.INT64, longBytes(Long.MIN_VALUE), longBytes(-5L), 1L, compressedSize = 150L)),
                rowGroup(4L,
                        column(Type.INT32, intBytes(-5), intBytes(Int.MAX_VALUE), 2L, compressedSize = 222L),
                        column(Type.INT32, intBytes(0), intBytes(32_767), 1L, compressedSize = 220L),
                        column(Type.INT32, intBytes(-10), intBytes(50), 0L, compressedSize = 230L),
                        column(Type.INT32, intBytes(42), intBytes(4_294_967_295L.toInt()), 1L, compressedSize = 240L),
                        column(Type.INT64, longBytes(10L), longBytes(Long.MAX_VALUE), 0L, compressedSize = 250L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(1L, BIGINT, 0),
                        LeafStatsTarget(2L, BIGINT, 1),
                        LeafStatsTarget(3L, BIGINT, 2),
                        LeafStatsTarget(4L, BIGINT, 3),
                        LeafStatsTarget(5L, BIGINT, 4)),
                schema)

        assertThat(stats[0]).isEqualTo(
                DucklakeFileColumnStats(1L, 333L, 6L, 3L, Int.MIN_VALUE.toString(), Int.MAX_VALUE.toString(), null))
        assertThat(stats[1]).isEqualTo(
                DucklakeFileColumnStats(2L, 340L, 8L, 1L, "-32768", "32767", null))
        assertThat(stats[2]).isEqualTo(
                DucklakeFileColumnStats(3L, 360L, 7L, 2L, "-128", "127", null))
        // Unsigned INT32 bounds must stay unknown (null) until readers honor unsigned annotations;
        // zero-extending > Int.MAX_VALUE disagrees with sign-extending readers and could mis-prune.
        assertThat(stats[3]).isEqualTo(
                DucklakeFileColumnStats(4L, 380L, 8L, 1L, null, null, null))
        assertThat(stats[4]).isEqualTo(
                DucklakeFileColumnStats(5L, 400L, 8L, 1L, Long.MIN_VALUE.toString(), Long.MAX_VALUE.toString(), null))

        // Without parquetSchema, chunk metadata physical type still decodes widened INT32 -> BIGINT.
        val withoutSchema = DucklakeStatsExtractor.extractStats(
                fileMetaData(rowGroup(3L, column(Type.INT32, intBytes(-7), intBytes(9), 1L, compressedSize = 44L))),
                listOf(LeafStatsTarget(9L, BIGINT, 0)))
                .single()
        assertThat(withoutSchema).isEqualTo(DucklakeFileColumnStats(9L, 44L, 2L, 1L, "-7", "9", null))
    }

    @Test
    fun widenedFloatToDoubleDecodesExactDoubleBoundsAndSpecialValues() {
        val schema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("inexact"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("extremes"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("infinities"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("nan_bound"))
                .addField(Types.optional(PrimitiveTypeName.DOUBLE).named("same_width"))
                .named("root")
        val file = fileMetaData(
                rowGroup(4L,
                        column(Type.FLOAT, floatBytes(-0.1f), floatBytes(0.1f), 1L, compressedSize = 50L),
                        column(Type.FLOAT, floatBytes(-Float.MAX_VALUE), floatBytes(Float.MAX_VALUE), 0L, compressedSize = 60L),
                        column(Type.FLOAT, floatBytes(Float.NEGATIVE_INFINITY), floatBytes(Float.POSITIVE_INFINITY), 0L, compressedSize = 70L),
                        column(Type.FLOAT, floatBytes(Float.NaN), floatBytes(Float.NaN), 1L, compressedSize = 80L),
                        column(Type.DOUBLE, doubleBytes(-3.25), doubleBytes(9.5), 1L, compressedSize = 90L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(1L, DOUBLE, 0),
                        LeafStatsTarget(2L, DOUBLE, 1),
                        LeafStatsTarget(3L, DOUBLE, 2),
                        LeafStatsTarget(4L, DOUBLE, 3),
                        LeafStatsTarget(5L, DOUBLE, 4)),
                schema)

        // Widening 0.1f to double yields 0.10000000149011612 (not "0.1"), which matches
        // DucklakeStatTypes.parseStat("float64", ...) and predicate normalization exactly.
        assertThat(stats[0]).isEqualTo(DucklakeFileColumnStats(
                1L, 50L, 3L, 1L, (-0.1f).toDouble().toString(), 0.1f.toDouble().toString(), true))
        assertThat(DucklakeStatTypes.parseStat("float64", stats[0].maxValue))
                .isEqualTo(DucklakeStatTypes.parseStat("float64",
                        DucklakeStatsPredicateNormalizer.toStatText(DOUBLE, 0.1f.toDouble())))
        assertThat(stats[1]).isEqualTo(DucklakeFileColumnStats(
                2L, 60L, 4L, 0L, (-Float.MAX_VALUE).toDouble().toString(), Float.MAX_VALUE.toDouble().toString(), true))
        assertThat(stats[2]).isEqualTo(DucklakeFileColumnStats(
                3L, 70L, 4L, 0L, "-Infinity", "Infinity", true))
        assertThat(stats[3]).isEqualTo(DucklakeFileColumnStats(
                4L, 80L, 3L, 1L, null, null, true))
        assertThat(stats[4]).isEqualTo(DucklakeFileColumnStats(
                5L, 90L, 3L, 1L, "-3.25", "9.5", true))
    }

    @Test
    fun malformedBoundsFallBackToUnknownWhilePreservingCounts() {
        // Truncated bytes, oversized bytes, mismatched physical types, unknown physical type with
        // wrong width, and schema/chunk physical type disagreement must never corrupt bounds or
        // drop compressed size / value count / null count.
        assertThat(DucklakeStatsExtractor.convertStatValue(ByteArray(3), BIGINT, Type.INT32)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(longBytes(42L), BIGINT, Type.INT32)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(intBytes(42), BIGINT, Type.INT64)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(ByteArray(12), BIGINT, Type.INT64)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(intBytes(42), BIGINT)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(floatBytes(1.5f), BIGINT, Type.FLOAT)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(longBytes(42L), INTEGER, Type.INT64)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(longBytes(42L), SMALLINT, Type.INT64)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(longBytes(42L), TINYINT, Type.INT64)).isNull()

        assertThat(DucklakeStatsExtractor.convertStatValue(ByteArray(3), DOUBLE, Type.FLOAT)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(doubleBytes(1.5), DOUBLE, Type.FLOAT)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(floatBytes(1.5f), DOUBLE, Type.DOUBLE)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(ByteArray(12), DOUBLE, Type.DOUBLE)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(floatBytes(1.5f), DOUBLE)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(intBytes(7), DOUBLE, Type.INT32)).isNull()
        assertThat(DucklakeStatsExtractor.convertStatValue(doubleBytes(1.5), REAL, Type.DOUBLE)).isNull()

        val schema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.INT32).named("bad_width"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("one_bad_rg"))
                .addField(Types.optional(PrimitiveTypeName.INT32).named("schema_mismatch"))
                .addField(Types.optional(PrimitiveTypeName.INT64)
                        .`as`(LogicalTypeAnnotation.intType(64, false)).named("unsigned_i64"))
                .named("root")
        val file = fileMetaData(
                rowGroup(10L,
                        column(Type.INT32, ByteArray(2), ByteArray(2), 3L, compressedSize = 100L),
                        column(Type.FLOAT, floatBytes(1.0f), floatBytes(2.0f), 1L, compressedSize = 200L),
                        column(Type.INT64, longBytes(1L), longBytes(2L), 2L, compressedSize = 300L),
                        column(Type.INT64, longBytes(1L), longBytes(-1L), 0L, compressedSize = 400L)),
                rowGroup(5L,
                        column(Type.INT32, intBytes(1), intBytes(2), 1L, compressedSize = 50L),
                        column(Type.FLOAT, ByteArray(2), ByteArray(2), 2L, compressedSize = 60L),
                        column(Type.INT32, intBytes(3), intBytes(4), 0L, compressedSize = 70L),
                        column(Type.INT64, longBytes(5L), longBytes(6L), 1L, compressedSize = 80L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(1L, BIGINT, 0),
                        LeafStatsTarget(2L, DOUBLE, 1),
                        LeafStatsTarget(3L, BIGINT, 2),
                        LeafStatsTarget(4L, BIGINT, 3)),
                schema)

        assertThat(stats[0]).isEqualTo(DucklakeFileColumnStats(1L, 150L, 11L, 4L, null, null, null))
        assertThat(stats[1]).isEqualTo(DucklakeFileColumnStats(2L, 260L, 12L, 3L, null, null, true))
        assertThat(stats[2]).isEqualTo(DucklakeFileColumnStats(3L, 370L, 13L, 2L, null, null, null))
        assertThat(stats[3]).isEqualTo(DucklakeFileColumnStats(4L, 480L, 14L, 1L, null, null, null))
    }

    @Test
    fun nonFiniteFloatBoundsMergeWithoutLexicalFallback() {
        val schema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("widened_neg_inf_first"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("widened_neg_inf_second"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("widened_only_neg_inf_rg"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("widened_pos_inf"))
                .addField(Types.optional(PrimitiveTypeName.DOUBLE).named("same_width_double"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("same_width_real"))
                .named("root")
        val file = fileMetaData(
                rowGroup(4L,
                        column(Type.FLOAT, floatBytes(Float.NEGATIVE_INFINITY), floatBytes(-2.0f), 1L, compressedSize = 10L),
                        column(Type.FLOAT, floatBytes(-1.0f), floatBytes(-0.5f), 0L, compressedSize = 20L),
                        column(Type.FLOAT, floatBytes(Float.NEGATIVE_INFINITY), floatBytes(Float.NEGATIVE_INFINITY), 0L, compressedSize = 30L),
                        column(Type.FLOAT, floatBytes(1.0f), floatBytes(2.0f), 1L, compressedSize = 40L),
                        column(Type.DOUBLE, doubleBytes(Double.NEGATIVE_INFINITY), doubleBytes(-2.0), 1L, compressedSize = 50L),
                        column(Type.FLOAT, floatBytes(Float.NEGATIVE_INFINITY), floatBytes(-2.0f), 0L, compressedSize = 60L)),
                rowGroup(4L,
                        column(Type.FLOAT, floatBytes(-1.0f), floatBytes(-0.5f), 0L, compressedSize = 15L),
                        column(Type.FLOAT, floatBytes(Float.NEGATIVE_INFINITY), floatBytes(-2.0f), 1L, compressedSize = 25L),
                        column(Type.FLOAT, floatBytes(-1.0f), floatBytes(-0.5f), 0L, compressedSize = 35L),
                        column(Type.FLOAT, floatBytes(3.0f), floatBytes(Float.POSITIVE_INFINITY), 0L, compressedSize = 45L),
                        column(Type.DOUBLE, doubleBytes(-1.0), doubleBytes(-0.5), 0L, compressedSize = 55L),
                        column(Type.FLOAT, floatBytes(-1.0f), floatBytes(-0.5f), 1L, compressedSize = 65L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(1L, DOUBLE, 0),
                        LeafStatsTarget(2L, DOUBLE, 1),
                        LeafStatsTarget(3L, DOUBLE, 2),
                        LeafStatsTarget(4L, DOUBLE, 3),
                        LeafStatsTarget(5L, DOUBLE, 4),
                        LeafStatsTarget(6L, REAL, 5)),
                schema)

        assertThat(stats[0]).isEqualTo(DucklakeFileColumnStats(1L, 25L, 7L, 1L, "-Infinity", "-0.5", true))
        assertThat(stats[1]).isEqualTo(DucklakeFileColumnStats(2L, 45L, 7L, 1L, "-Infinity", "-0.5", true))
        assertThat(stats[2]).isEqualTo(DucklakeFileColumnStats(3L, 65L, 8L, 0L, "-Infinity", "-0.5", true))
        assertThat(stats[3]).isEqualTo(DucklakeFileColumnStats(4L, 85L, 7L, 1L, "1.0", "Infinity", true))
        assertThat(stats[4]).isEqualTo(DucklakeFileColumnStats(5L, 105L, 7L, 1L, "-Infinity", "-0.5", true))
        assertThat(stats[5]).isEqualTo(DucklakeFileColumnStats(6L, 125L, 7L, 1L, "-Infinity", "-0.5", true))
    }

    @Test
    fun invertedRowGroupBoundsAndInexactFlagsYieldUnknownBoundsAndPreserveCounts() {
        val schema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.INT32).named("inverted_int"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("inverted_float"))
                .addField(Types.optional(PrimitiveTypeName.INT32).named("inexact_min"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("inexact_max"))
                .addField(Types.optional(PrimitiveTypeName.INT32).named("explicit_exact"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("all_null_float"))
                .named("root")
        // RG1 has inverted / inexact bounds; RG2 has plausible valid bounds that must NOT mask RG1.
        val file = fileMetaData(
                rowGroup(4L,
                        column(Type.INT32, intBytes(20), intBytes(10), 1L, compressedSize = 11L),
                        column(Type.FLOAT, floatBytes(2.5f), floatBytes(1.5f), 1L, compressedSize = 12L),
                        column(Type.INT32, intBytes(1), intBytes(10), 0L, compressedSize = 13L, minExact = false),
                        column(Type.FLOAT, floatBytes(1.0f), floatBytes(5.0f), 1L, compressedSize = 14L, maxExact = false),
                        column(Type.INT32, intBytes(1), intBytes(5), 0L, compressedSize = 15L, minExact = true, maxExact = true),
                        columnWithoutBounds(Type.FLOAT, 4L, compressedSize = 16L)),
                rowGroup(3L,
                        column(Type.INT32, intBytes(5), intBytes(25), 0L, compressedSize = 21L),
                        column(Type.FLOAT, floatBytes(0.5f), floatBytes(5.0f), 0L, compressedSize = 22L),
                        column(Type.INT32, intBytes(2), intBytes(8), 1L, compressedSize = 23L, minExact = true, maxExact = true),
                        column(Type.FLOAT, floatBytes(2.0f), floatBytes(4.0f), 0L, compressedSize = 24L, minExact = true, maxExact = true),
                        column(Type.INT32, intBytes(-3), intBytes(9), 1L, compressedSize = 25L, minExact = true, maxExact = true),
                        columnWithoutBounds(Type.FLOAT, 3L, compressedSize = 26L)))

        val stats = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(1L, BIGINT, 0),
                        LeafStatsTarget(2L, DOUBLE, 1),
                        LeafStatsTarget(3L, BIGINT, 2),
                        LeafStatsTarget(4L, DOUBLE, 3),
                        LeafStatsTarget(5L, BIGINT, 4),
                        LeafStatsTarget(6L, DOUBLE, 5)),
                schema)

        assertThat(stats[0]).isEqualTo(DucklakeFileColumnStats(1L, 32L, 6L, 1L, null, null, null))
        assertThat(stats[1]).isEqualTo(DucklakeFileColumnStats(2L, 34L, 6L, 1L, null, null, true))
        assertThat(stats[2]).isEqualTo(DucklakeFileColumnStats(3L, 36L, 6L, 1L, null, null, null))
        assertThat(stats[3]).isEqualTo(DucklakeFileColumnStats(4L, 38L, 6L, 1L, null, null, true))
        assertThat(stats[4]).isEqualTo(DucklakeFileColumnStats(5L, 40L, 6L, 1L, "-3", "9", null))
        val expectedAllNullFloat = if (DucklakeTrinoApi.supportsParquetStatNanCount) {
            DucklakeFileColumnStats(6L, 42L, 0L, 7L, null, null, false)
        }
        else {
            DucklakeFileColumnStats(6L, 42L, null, null, null, null, true)
        }
        assertThat(stats[5]).isEqualTo(expectedAllNullFloat)

        // Explicit nan_count = 0 on every non-empty float RG yields containsNan = false;
        // any nan_count > 0 or missing nan_count conservatively yields containsNan = true.
        val nanSchema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("zero_nan"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("positive_nan"))
                .addField(Types.optional(PrimitiveTypeName.FLOAT).named("missing_nan_in_one_rg"))
                .named("root")
        val nanFile = fileMetaData(
                rowGroup(2L,
                        column(Type.FLOAT, floatBytes(1.0f), floatBytes(2.0f), 0L, nanCount = 0L),
                        column(Type.FLOAT, floatBytes(1.0f), floatBytes(2.0f), 0L, nanCount = 1L),
                        column(Type.FLOAT, floatBytes(1.0f), floatBytes(2.0f), 0L, nanCount = 0L)),
                rowGroup(2L,
                        column(Type.FLOAT, floatBytes(3.0f), floatBytes(4.0f), 0L, nanCount = 0L),
                        column(Type.FLOAT, floatBytes(3.0f), floatBytes(4.0f), 0L, nanCount = 0L),
                        column(Type.FLOAT, floatBytes(3.0f), floatBytes(4.0f), 0L, nanCount = null)))
        val nanStats = DucklakeStatsExtractor.extractStats(
                nanFile,
                listOf(LeafStatsTarget(1L, DOUBLE, 0), LeafStatsTarget(2L, DOUBLE, 1), LeafStatsTarget(3L, DOUBLE, 2)),
                nanSchema)
        val expectedZeroNan = !DucklakeTrinoApi.supportsParquetStatNanCount
        assertThat(nanStats.map { it.containsNan }).containsExactly(expectedZeroNan, true, true)
    }

    @Test
    fun bloomFilterOnWidenedInt32MarksRowGroupPushdownUnsafe() {
        val int32Leaf = Types.optional(PrimitiveTypeName.INT32).named("v")
        val int64Leaf = Types.optional(PrimitiveTypeName.INT64).named("v")

        val int32WithBloom = column(Type.INT32, intBytes(1), intBytes(50), 0L).apply {
            meta_data.setBloom_filter_offset(128L)
        }
        val int32WithBloomNoStats = columnWithoutBounds(Type.INT32, null).apply {
            meta_data.setBloom_filter_offset(128L)
        }
        val int32WithoutBloom = column(Type.INT32, intBytes(1), intBytes(50), 0L)
        val int64WithBloom = column(Type.INT64, longBytes(1L), longBytes(50L), 0L).apply {
            meta_data.setBloom_filter_offset(128L)
        }

        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                fileMetaData(rowGroup(10L, int32WithBloom)), int32Leaf, 0, BIGINT))
                .isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                fileMetaData(rowGroup(10L, int32WithBloomNoStats)), int32Leaf, 0, BIGINT))
                .isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                fileMetaData(rowGroup(10L, int32WithoutBloom)), int32Leaf, 0, BIGINT))
                .isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                fileMetaData(rowGroup(10L, int32WithBloom)), int32Leaf, 0, INTEGER))
                .isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                fileMetaData(rowGroup(10L, int64WithBloom)), int64Leaf, 0, BIGINT))
                .isTrue()
    }

    @Test
    fun positiveNullCountOnRequiredLeafMarksRowGroupPushdownUnsafe() {
        val requiredSchema = Types.buildMessage()
                .addField(Types.required(PrimitiveTypeName.INT32).named("v"))
                .named("root")
        val optionalStructSchema = Types.buildMessage()
                .addField(Types.optionalGroup()
                        .addField(Types.required(PrimitiveTypeName.INT32).named("v"))
                        .named("s"))
                .named("root")
        val requiredDescriptor = requiredSchema.columns.single()
        val nestedRequiredInOptionalDescriptor = optionalStructSchema.columns.single()
        assertThat(requiredDescriptor.maxDefinitionLevel).isEqualTo(0)
        assertThat(nestedRequiredInOptionalDescriptor.maxDefinitionLevel).isEqualTo(1)

        val allNullWithBounds = column(Type.INT32, intBytes(0), intBytes(0), 10L)
        val allNullWithoutBounds = columnWithoutBounds(Type.INT32, 10L)
        val oneNullChunk = column(Type.INT32, intBytes(1), intBytes(50), 1L)
        val zeroNullChunk = column(Type.INT32, intBytes(1), intBytes(50), 0L)

        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                fileMetaData(rowGroup(10L, allNullWithoutBounds)), requiredDescriptor, 0, BIGINT))
                .isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                fileMetaData(rowGroup(10L, allNullWithBounds)), requiredDescriptor, 0, BIGINT))
                .isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                fileMetaData(rowGroup(10L, oneNullChunk)), requiredDescriptor, 0, BIGINT))
                .isFalse()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                fileMetaData(rowGroup(10L, zeroNullChunk)), requiredDescriptor, 0, BIGINT))
                .isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                fileMetaData(rowGroup(10L, allNullWithoutBounds)), nestedRequiredInOptionalDescriptor, 0, BIGINT))
                .isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                fileMetaData(rowGroup(10L, oneNullChunk)), nestedRequiredInOptionalDescriptor, 0, BIGINT))
                .isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(
                fileMetaData(rowGroup(10L, allNullWithBounds)), nestedRequiredInOptionalDescriptor, 0, BIGINT))
                .isFalse()
    }

    @Test
    fun nullableAllNullChunkWithBoundsDiscardsCountsAndBoundsAndMarksPushdownUnsafe() {
        val optionalSchema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.INT64).named("v"))
                .named("root")
        val optionalDescriptor = optionalSchema.columns.single()

        val contradictory = column(Type.INT64, longBytes(0L), longBytes(0L), 2L)
        val contradictoryFile = fileMetaData(rowGroup(2L, contradictory))
        val extractedBad = DucklakeStatsExtractor.extractStats(
                contradictoryFile, listOf(LeafStatsTarget(1L, BIGINT, 0)), optionalSchema).single()
        assertThat(extractedBad.valueCount).isNull()
        assertThat(extractedBad.nullCount).isNull()
        assertThat(extractedBad.minValue).isNull()
        assertThat(extractedBad.maxValue).isNull()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(contradictoryFile, optionalDescriptor, 0, BIGINT))
                .isFalse()

        val validAllNull = columnWithoutBounds(Type.INT64, 2L)
        val validAllNullFile = fileMetaData(rowGroup(2L, validAllNull))
        val extractedValid = DucklakeStatsExtractor.extractStats(
                validAllNullFile, listOf(LeafStatsTarget(1L, BIGINT, 0)), optionalSchema).single()
        assertThat(extractedValid.valueCount).isEqualTo(0L)
        assertThat(extractedValid.nullCount).isEqualTo(2L)
        assertThat(extractedValid.minValue).isNull()
        assertThat(extractedValid.maxValue).isNull()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(validAllNullFile, optionalDescriptor, 0, BIGINT))
                .isTrue()
    }

    companion object {
        private val INT_TYPE: Type = Type.INT32
        private val BYTE_ARRAY_TYPE: Type = Type.BYTE_ARRAY

        private fun fileMetaData(vararg rowGroups: RowGroup): FileMetaData {
            val fm = FileMetaData()
            fm.setVersion(1)
            fm.setSchema(listOf(SchemaElement("root")))
            fm.setNum_rows(0L)
            fm.setRow_groups(listOf(*rowGroups))
            return fm
        }

        private fun rowGroup(valueCountPerColumn: Long, vararg columns: ColumnChunk): RowGroup {
            val rg = RowGroup()
            rg.setColumns(listOf(*columns))
            // num_rows must be set on a valid thrift RowGroup, but extractStats reads
            // num_values from each column chunk, not row count.
            rg.setNum_rows(valueCountPerColumn)
            rg.setTotal_byte_size(0L)
            for (chunk in columns) {
                chunk.getMeta_data().setNum_values(valueCountPerColumn)
            }
            return rg
        }

        private fun column(
                type: Type,
                minValue: ByteArray,
                maxValue: ByteArray,
                nullCount: Long,
                compressedSize: Long = 0L,
                minExact: Boolean? = null,
                maxExact: Boolean? = null,
                nanCount: Long? = null): ColumnChunk {
            val meta = ColumnMetaData()
            meta.setType(type)
            meta.setEncodings(listOf(Encoding.PLAIN))
            meta.setPath_in_schema(listOf("leaf"))
            meta.setCodec(CompressionCodec.UNCOMPRESSED)
            meta.setNum_values(0L) // overwritten per row group
            meta.setTotal_uncompressed_size(0L)
            meta.setTotal_compressed_size(compressedSize)
            meta.setData_page_offset(0L)

            val stats = Statistics()
            stats.setMin_value(minValue)
            stats.setMax_value(maxValue)
            stats.setNull_count(nullCount)
            minExact?.let { stats.setIs_min_value_exact(it) }
            maxExact?.let { stats.setIs_max_value_exact(it) }
            nanCount?.let { ParquetStatNanCountTestSupport.setNanCount(stats, it) }
            meta.setStatistics(stats)

            val chunk = ColumnChunk()
            chunk.setFile_offset(0L)
            chunk.setMeta_data(meta)
            return chunk
        }

        private fun columnWithoutBounds(type: Type, nullCount: Long?, compressedSize: Long = 0L): ColumnChunk {
            val meta = ColumnMetaData()
            meta.setType(type)
            meta.setEncodings(listOf(Encoding.PLAIN))
            meta.setPath_in_schema(listOf("leaf"))
            meta.setCodec(CompressionCodec.UNCOMPRESSED)
            meta.setNum_values(0L)
            meta.setTotal_uncompressed_size(0L)
            meta.setTotal_compressed_size(compressedSize)
            meta.setData_page_offset(0L)
            if (nullCount != null) {
                meta.setStatistics(Statistics().setNull_count(nullCount))
            }
            val chunk = ColumnChunk()
            chunk.setFile_offset(0L)
            chunk.setMeta_data(meta)
            return chunk
        }

        private fun intBytes(v: Int): ByteArray {
            return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(v).array()
        }

        private fun longBytes(v: Long): ByteArray =
            ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array()

        private fun floatBytes(v: Float): ByteArray =
            ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putFloat(v).array()

        private fun doubleBytes(v: Double): ByteArray =
            ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(v).array()

        private fun utf8Bytes(s: String): ByteArray {
            return s.toByteArray(java.nio.charset.StandardCharsets.UTF_8)
        }
    }
}
