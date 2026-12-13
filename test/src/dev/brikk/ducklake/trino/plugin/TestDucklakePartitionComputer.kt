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

import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import io.trino.spi.block.Block
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.Range
import io.trino.spi.predicate.ValueSet
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.Int128
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.LongTimestampWithTimeZone
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimeZoneKey.UTC_KEY
import io.trino.spi.type.TimeZoneKey.getTimeZoneKey
import io.trino.spi.type.TimestampType.TIMESTAMP_MICROS
import io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS
import io.trino.spi.type.TimestampType.TIMESTAMP_NANOS
import io.trino.spi.type.TimestampType.TIMESTAMP_SECONDS
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS
import io.trino.spi.type.VarcharType.VARCHAR
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.ZoneOffset

internal class TestDucklakePartitionComputer {
    @Test
    fun testIdentityVarchar() {
        val block = buildVarcharBlock("hello")
        val value = DucklakePartitionComputer.computePartitionValue(
                VARCHAR, block, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("hello")
    }

    @Test
    fun testIdentityInteger() {
        val builder = INTEGER.createBlockBuilder(null, 1)
        INTEGER.writeInt(builder, 42)
        val block = builder.build()

        val value = DucklakePartitionComputer.computePartitionValue(
                INTEGER, block, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("42")
    }

    @Test
    fun testIdentityDate() {
        val block = buildDateBlock(LocalDate.of(2023, 6, 15))
        val value = DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("2023-06-15")
    }

    @Test
    fun testIdentityTimestampShortRoundTrips() {
        val epochMicros = LocalDate.of(2024, 1, 3).atTime(10, 30, 15)
                .toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L
        val value = DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_MICROS, buildTimestampMicrosBlock(epochMicros), 0,
                DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("2024-01-03 10:30:15")
        assertThat(DucklakePartitionValueParser.parseIdentity(TIMESTAMP_MICROS, value!!)).isEqualTo(epochMicros)
    }

    @Test
    fun testIdentityTimestampWithSubsecondRoundTrips() {
        val epochMicros = LocalDate.of(2024, 1, 3).atTime(10, 30, 15)
                .toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L + 123_456L
        val value = DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_MICROS, buildTimestampMicrosBlock(epochMicros), 0,
                DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("2024-01-03 10:30:15.123456")
        assertThat(DucklakePartitionValueParser.parseIdentity(TIMESTAMP_MICROS, value!!)).isEqualTo(epochMicros)
    }

    @Test
    fun identityTimestampWithTimeZoneIsDuckdbsUtcTextWithMicros() {
        val micros = LongTimestampWithTimeZone.fromEpochMillisAndFraction(1_704_110_400_123L, 456_000_000, getTimeZoneKey("America/New_York"))
        val builder = TIMESTAMP_TZ_MICROS.createBlockBuilder(null, 1)
        TIMESTAMP_TZ_MICROS.writeObject(builder, micros)
        val value = DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_TZ_MICROS, builder.build(), 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("2024-01-01 12:00:00.123456+00")
        assertThat(DucklakePartitionValueParser.parseIdentity(TIMESTAMP_TZ_MICROS, value!!))
                .isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(1_704_110_400_123L, 456_000_000, UTC_KEY))

        val millisBuilder = TIMESTAMP_TZ_MILLIS.createBlockBuilder(null, 1)
        TIMESTAMP_TZ_MILLIS.writeLong(millisBuilder, packDateTimeWithZone(-1L, UTC_KEY))
        assertThat(DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_TZ_MILLIS, millisBuilder.build(), 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR))
                .isEqualTo("1969-12-31 23:59:59.999+00")
    }

    @Test
    fun identityTimestampPreservesBceEarlyCeAndFiveDigitYears() {
        val cases = listOf(
                LocalDateTime.of(-10000, 1, 1, 0, 0, 0) to "10001-01-01 (BC) 00:00:00",
                LocalDateTime.of(-43, 3, 15, 12, 34, 56, 500_000_000) to "0044-03-15 (BC) 12:34:56.5",
                LocalDateTime.of(-1, 12, 31, 23, 59, 59) to "0002-12-31 (BC) 23:59:59",
                LocalDateTime.of(0, 1, 1, 0, 0, 0) to "0001-01-01 (BC) 00:00:00",
                LocalDateTime.of(0, 2, 29, 12, 30, 45, 123_456_000) to "0001-02-29 (BC) 12:30:45.123456",
                LocalDateTime.of(1, 1, 1, 0, 0, 0) to "0001-01-01 00:00:00",
                LocalDateTime.of(44, 3, 15, 12, 34, 56, 123_456_000) to "0044-03-15 12:34:56.123456",
                LocalDateTime.of(10000, 1, 1, 0, 0, 0) to "10000-01-01 00:00:00",
        )
        for ((ldt, expected) in cases) {
            val epochMicros = ldt.toEpochSecond(ZoneOffset.UTC) * 1_000_000L + ldt.nano / 1_000L
            val encoded = DucklakePartitionComputer.computePartitionValue(
                    TIMESTAMP_MICROS, buildTimestampMicrosBlock(epochMicros), 0,
                    DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
            assertThat(encoded).`as`("TIMESTAMP(6) %s", ldt).isEqualTo(expected)
            assertThat(DucklakePartitionValueParser.parseIdentity(TIMESTAMP_MICROS, encoded!!))
                    .isEqualTo(epochMicros)
        }

        // TIMESTAMP(3) (short)
        val msMicros = LocalDateTime.of(0, 1, 1, 0, 0, 0, 123_000_000).toEpochSecond(ZoneOffset.UTC) * 1_000_000L + 123_000L
        val msBlock = TIMESTAMP_MILLIS.createBlockBuilder(null, 1).also { TIMESTAMP_MILLIS.writeLong(it, msMicros) }.build()
        val msEncoded = DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_MILLIS, msBlock, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(msEncoded).isEqualTo("0001-01-01 (BC) 00:00:00.123")
        assertThat(DucklakePartitionValueParser.parseIdentity(TIMESTAMP_MILLIS, msEncoded!!)).isEqualTo(msMicros)

        // TIMESTAMP(9): valid DuckDB INT64-nanos range (1677-09-21 00:12:43.145224192 .. 2262-04-11 23:47:16.854775806)
        // round-trips through both computePartitionValue and parseIdentity; BCE values outside INT64 nanos
        // still format consistently in memory while parseIdentity enforces DuckDB's TIMESTAMP_NS bounds.
        val validPreEpochNsSeconds = LocalDateTime.of(1969, 12, 31, 23, 59, 59).toEpochSecond(ZoneOffset.UTC)
        val validLongTs = LongTimestamp(validPreEpochNsSeconds * 1_000_000L + 999_999L, 123_000)
        val validNsBlock = TIMESTAMP_NANOS.createBlockBuilder(null, 1)
                .also { TIMESTAMP_NANOS.writeObject(it, validLongTs) }.build()
        val validNsEncoded = DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_NANOS, validNsBlock, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(validNsEncoded).isEqualTo("1969-12-31 23:59:59.999999123")
        assertThat(DucklakePartitionValueParser.parseIdentity(TIMESTAMP_NANOS, validNsEncoded!!)).isEqualTo(validLongTs)

        val bceNsSeconds = LocalDateTime.of(-1, 12, 31, 23, 59, 59).toEpochSecond(ZoneOffset.UTC)
        val bceLongTs = LongTimestamp(bceNsSeconds * 1_000_000L + 999_999L, 123_000)
        val bceNsBlock = TIMESTAMP_NANOS.createBlockBuilder(null, 1)
                .also { TIMESTAMP_NANOS.writeObject(it, bceLongTs) }.build()
        val bceNsEncoded = DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_NANOS, bceNsBlock, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(bceNsEncoded).isEqualTo("0002-12-31 (BC) 23:59:59.999999123")
        org.assertj.core.api.Assertions.assertThatThrownBy {
            DucklakePartitionValueParser.parseIdentity(TIMESTAMP_NANOS, bceNsEncoded!!)
        }.isInstanceOf(ArithmeticException::class.java)
    }

    @Test
    fun datePartitionComputerEnforcesDuckdbFiniteEpochDayBounds() {
        val validMinBlock = DATE.createBlockBuilder(null, 1)
                .also { DATE.writeLong(it, DucklakeDuckdbTemporalParser.DATE_MIN_EPOCH_DAY.toLong()) }.build()
        val validMaxBlock = DATE.createBlockBuilder(null, 1)
                .also { DATE.writeLong(it, DucklakeDuckdbTemporalParser.DATE_MAX_EPOCH_DAY.toLong()) }.build()
        assertThat(DucklakePartitionComputer.computePartitionValue(
                DATE, validMinBlock, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR))
                .isEqualTo("-5877641-06-25")
        assertThat(DucklakePartitionComputer.computePartitionValue(
                DATE, validMaxBlock, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR))
                .isEqualTo("5881580-07-10")

        for (sentinel in listOf(Int.MIN_VALUE, Int.MIN_VALUE + 1, Int.MAX_VALUE)) {
            val badBlock = DATE.createBlockBuilder(null, 1).also { DATE.writeLong(it, sentinel.toLong()) }.build()
            org.assertj.core.api.Assertions.assertThatThrownBy {
                DucklakePartitionComputer.computePartitionValue(
                        DATE, badBlock, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
            }.isInstanceOf(io.trino.spi.TrinoException::class.java)
        }
    }

    @Test
    fun identityTimestampWithTimeZonePreservesBceEarlyCeAndUtcNormalization() {
        // 0001-01-01 01:00:00+02:00 == 0000-12-31 23:00:00Z (crosses into 1 BC when normalized to UTC)
        val boundarySeconds = LocalDateTime.of(0, 12, 31, 23, 0, 0).toEpochSecond(ZoneOffset.UTC)
        val boundaryTz = LongTimestampWithTimeZone.fromEpochMillisAndFraction(
                boundarySeconds * 1_000L, 456_000_000, getTimeZoneKey("+02:00"))
        val boundaryBlock = TIMESTAMP_TZ_MICROS.createBlockBuilder(null, 1)
                .also { TIMESTAMP_TZ_MICROS.writeObject(it, boundaryTz) }.build()
        val boundaryEncoded = DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_TZ_MICROS, boundaryBlock, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(boundaryEncoded).isEqualTo("0001-12-31 (BC) 23:00:00.000456+00")
        assertThat(DucklakePartitionValueParser.parseIdentity(TIMESTAMP_TZ_MICROS, boundaryEncoded!!))
                .isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(boundarySeconds * 1_000L, 456_000_000, UTC_KEY))

        // Early CE 0001-01-01 UTC stays without (BC)
        val ce1Millis = LocalDateTime.of(1, 1, 1, 0, 0, 0).toEpochSecond(ZoneOffset.UTC) * 1_000L
        val ce1Block = TIMESTAMP_TZ_MICROS.createBlockBuilder(null, 1)
                .also { TIMESTAMP_TZ_MICROS.writeObject(it, LongTimestampWithTimeZone.fromEpochMillisAndFraction(ce1Millis, 0, UTC_KEY)) }
                .build()
        assertThat(DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_TZ_MICROS, ce1Block, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR))
                .isEqualTo("0001-01-01 00:00:00+00")

        // Short TIMESTAMP(3) WITH TIME ZONE in BCE year 0 (1 BC)
        val bc1Millis = LocalDateTime.of(0, 1, 1, 0, 0, 0).toEpochSecond(ZoneOffset.UTC) * 1_000L + 123L
        val shortTzBlock = TIMESTAMP_TZ_MILLIS.createBlockBuilder(null, 1)
                .also { TIMESTAMP_TZ_MILLIS.writeLong(it, packDateTimeWithZone(bc1Millis, getTimeZoneKey("America/New_York"))) }
                .build()
        val shortTzEncoded = DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_TZ_MILLIS, shortTzBlock, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(shortTzEncoded).isEqualTo("0001-01-01 (BC) 00:00:00.123+00")
        assertThat(DucklakePartitionValueParser.parseIdentity(TIMESTAMP_TZ_MILLIS, shortTzEncoded!!))
                .isEqualTo(packDateTimeWithZone(bc1Millis, UTC_KEY))
    }

    @Test
    fun testIdentityShortDecimalRoundTrips() {
        val type = io.trino.spi.type.DecimalType.createDecimalType(10, 2) // short (<=18 digits)
        val builder = type.createBlockBuilder(null, 1)
        type.writeLong(builder, 12345L) // unscaled 12345, scale 2 -> 123.45
        val value = DucklakePartitionComputer.computePartitionValue(
                type, builder.build(), 0,
                DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("123.45")
        assertThat(DucklakePartitionValueParser.parseIdentity(type, value!!)).isEqualTo(12345L)
    }

    @Test
    fun testIdentityLongDecimalRoundTrips() {
        val type = io.trino.spi.type.DecimalType.createDecimalType(38, 4) // long (>18 digits)
        val unscaled = java.math.BigInteger("123456789012345678901234")
        val builder = type.createBlockBuilder(null, 1)
        type.writeObject(builder, io.trino.spi.type.Int128.valueOf(unscaled))
        val value = DucklakePartitionComputer.computePartitionValue(
                type, builder.build(), 0,
                DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo(java.math.BigDecimal(unscaled, 4).toPlainString())
        assertThat(DucklakePartitionValueParser.parseIdentity(type, value!!))
                .isEqualTo(io.trino.spi.type.Int128.valueOf(unscaled))
    }

    @Test
    fun testIdentityRejectsUnencodableType() {
        // VARBINARY has no canonical identity-partition text the read side can parse; the writer
        // must fail loud (NOT_SUPPORTED) rather than emit invalid-UTF-8 bytes or crash in getSlice().
        val builder = io.trino.spi.type.VarbinaryType.VARBINARY.createBlockBuilder(null, 1)
        io.trino.spi.type.VarbinaryType.VARBINARY.writeSlice(builder, io.airlift.slice.Slices.wrappedBuffer(1, 2, 3))
        org.assertj.core.api.Assertions.assertThatThrownBy {
            DucklakePartitionComputer.computePartitionValue(
                    io.trino.spi.type.VarbinaryType.VARBINARY, builder.build(), 0,
                    DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        }
                .isInstanceOf(io.trino.spi.TrinoException::class.java)
                .hasMessageContaining("Identity partitioning is not supported")
    }

    @Test
    fun testIdentityNull() {
        val builder = VARCHAR.createBlockBuilder(null, 1)
        builder.appendNull()
        val block = builder.build()

        val value = DucklakePartitionComputer.computePartitionValue(
                VARCHAR, block, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isNull()
    }

    @Test
    fun testCalendarYearFromDate() {
        val block = buildDateBlock(LocalDate.of(2023, 6, 15))
        val value = DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.YEAR, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("2023")
    }

    @Test
    fun testCalendarMonthFromDate() {
        val block = buildDateBlock(LocalDate.of(2023, 6, 15))
        val value = DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.MONTH, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("6")
    }

    @Test
    fun testCalendarDayFromDate() {
        val block = buildDateBlock(LocalDate.of(2023, 6, 15))
        val value = DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.DAY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("15")
    }

    @Test
    fun testCalendarYearFromTimestamp() {
        val epochMicros = LocalDate.of(2023, 6, 15).atTime(14, 30).toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L
        val block = buildTimestampMicrosBlock(epochMicros)
        val value = DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_MICROS, block, 0, DucklakePartitionTransform.YEAR, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("2023")
    }

    @Test
    fun testCalendarHourFromTimestamp() {
        val epochMicros = LocalDate.of(2023, 6, 15).atTime(14, 30).toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L
        val block = buildTimestampMicrosBlock(epochMicros)
        val value = DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_MICROS, block, 0, DucklakePartitionTransform.HOUR, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("14")
    }

    @Test
    fun testEpochYearFromDate() {
        val block = buildDateBlock(LocalDate.of(2023, 6, 15))
        val value = DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.YEAR, DucklakeTemporalPartitionEncoding.EPOCH)
        assertThat(value).isEqualTo("53") // 2023 - 1970
    }

    @Test
    fun testEpochMonthFromDate() {
        val block = buildDateBlock(LocalDate.of(2023, 6, 15))
        val value = DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.MONTH, DucklakeTemporalPartitionEncoding.EPOCH)
        assertThat(value).isEqualTo("641") // (2023-1970)*12 + (6-1) = 53*12 + 5 = 641
    }

    @Test
    fun testEpochDayFromDate() {
        val block = buildDateBlock(LocalDate.of(2023, 6, 15))
        val value = DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.DAY, DucklakeTemporalPartitionEncoding.EPOCH)
        assertThat(value).isEqualTo(LocalDate.of(2023, 6, 15).toEpochDay().toString())
    }

    @Test
    fun testEpochHourFromTimestamp() {
        val epochMicros = LocalDate.of(2023, 6, 15).atTime(14, 30).toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L
        val block = buildTimestampMicrosBlock(epochMicros)
        val value = DucklakePartitionComputer.computePartitionValue(
                TIMESTAMP_MICROS, block, 0, DucklakePartitionTransform.HOUR, DucklakeTemporalPartitionEncoding.EPOCH)
        val expectedHours = LocalDate.of(2023, 6, 15).toEpochDay() * 24 + 14
        assertThat(value).isEqualTo(expectedHours.toString())
    }

    @Test
    fun testEpochBoundaryDate() {
        val block = buildDateBlock(LocalDate.of(1970, 1, 1))
        assertThat(DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.YEAR, DucklakeTemporalPartitionEncoding.EPOCH))
                .isEqualTo("0")
        assertThat(DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.MONTH, DucklakeTemporalPartitionEncoding.EPOCH))
                .isEqualTo("0")
        assertThat(DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.DAY, DucklakeTemporalPartitionEncoding.EPOCH))
                .isEqualTo("0")
    }

    @Test
    fun testCalendarDecemberDate() {
        val block = buildDateBlock(LocalDate.of(2023, 12, 31))
        assertThat(DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.MONTH, DucklakeTemporalPartitionEncoding.CALENDAR))
                .isEqualTo("12")
        assertThat(DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.DAY, DucklakeTemporalPartitionEncoding.CALENDAR))
                .isEqualTo("31")
    }

    @Test
    fun testPreEpochDate() {
        val block = buildDateBlock(LocalDate.of(1969, 12, 31))
        assertThat(DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.YEAR, DucklakeTemporalPartitionEncoding.EPOCH))
                .isEqualTo("-1")
        assertThat(DucklakePartitionComputer.computePartitionValue(
                DATE, block, 0, DucklakePartitionTransform.YEAR, DucklakeTemporalPartitionEncoding.CALENDAR))
                .isEqualTo("1969")
    }

    @Test
    fun testIdentityBigint() {
        val builder = BIGINT.createBlockBuilder(null, 1)
        BIGINT.writeLong(builder, 9999999999L)
        val block = builder.build()

        val value = DucklakePartitionComputer.computePartitionValue(
                BIGINT, block, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("9999999999")
    }

    @Test
    fun testIdentityDouble() {
        val builder = DOUBLE.createBlockBuilder(null, 1)
        DOUBLE.writeDouble(builder, 3.14)
        val block = builder.build()

        val value = DucklakePartitionComputer.computePartitionValue(
                DOUBLE, block, 0, DucklakePartitionTransform.IDENTITY, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("3.14")
    }

    private fun buildDateBlock(date: LocalDate): Block {
        val builder = DATE.createBlockBuilder(null, 1)
        DATE.writeInt(builder, date.toEpochDay().toInt())
        return builder.build()
    }

    private fun buildTimestampMicrosBlock(epochMicros: Long): Block {
        val builder = TIMESTAMP_MICROS.createBlockBuilder(null, 1)
        TIMESTAMP_MICROS.writeLong(builder, epochMicros)
        return builder.build()
    }

    private fun buildVarcharBlock(value: String): Block {
        val builder = VARCHAR.createBlockBuilder(null, 1)
        VARCHAR.writeSlice(builder, io.airlift.slice.Slices.utf8Slice(value))
        return builder.build()
    }

    // Reference values from Iceberg's spec Appendix B "Bucketing":
    //   bucket[100] over int 34 → bucket 79
    //   bucket[100] over long 34 → bucket 79 (int widened to long before hashing)
    //   bucket[100] over CharSequence "iceberg" → bucket 89
    //   bucket[100] over date 2017-11-16 → bucket 26

    @Test
    fun testBucketInteger34MatchesIceberg() {
        val builder = INTEGER.createBlockBuilder(null, 1)
        INTEGER.writeInt(builder, 34)
        val block = builder.build()
        assertThat(DucklakePartitionComputer.computeBucket(INTEGER, block, 0, 100)).isEqualTo(79)
    }

    @Test
    fun testBucketBigint34MatchesIcebergIntCompat() {
        // long 34 hashes identically to int 34 because Iceberg widens int to long before hashing.
        val builder = BIGINT.createBlockBuilder(null, 1)
        BIGINT.writeLong(builder, 34L)
        val block = builder.build()
        assertThat(DucklakePartitionComputer.computeBucket(BIGINT, block, 0, 100)).isEqualTo(79)
    }

    @Test
    fun testBucketStringMatchesIceberg() {
        val block = buildVarcharBlock("iceberg")
        assertThat(DucklakePartitionComputer.computeBucket(VARCHAR, block, 0, 100)).isEqualTo(89)
    }

    @Test
    fun testBucketDateMatchesIceberg() {
        val block = buildDateBlock(LocalDate.of(2017, 11, 16))
        assertThat(DucklakePartitionComputer.computeBucket(DATE, block, 0, 100)).isEqualTo(26)
    }

    @Test
    fun testBucketValueIsNonNegative() {
        // (hash & INT_MAX) ensures positive bucket value even for negative hash outputs.
        for (v in longArrayOf(-1L, Long.MIN_VALUE, Long.MAX_VALUE, 0L, 999_999L)) {
            val builder = BIGINT.createBlockBuilder(null, 1)
            BIGINT.writeLong(builder, v)
            val block = builder.build()
            val bucket = DucklakePartitionComputer.computeBucket(BIGINT, block, 0, 16)
            assertThat(bucket).isBetween(0, 15)
        }
    }

    @Test
    fun testBucketIsStableAcrossInvocations() {
        val block = buildVarcharBlock("alice")
        val first = DucklakePartitionComputer.computeBucket(VARCHAR, block, 0, 16)
        val second = DucklakePartitionComputer.computeBucket(VARCHAR, block, 0, 16)
        assertThat(first).isEqualTo(second)
    }

    @Test
    fun testBucketRejectsUnsupportedTypes() {
        val builder = DOUBLE.createBlockBuilder(null, 1)
        DOUBLE.writeDouble(builder, 3.14)
        val block = builder.build()
        org.assertj.core.api.Assertions.assertThatThrownBy {
            DucklakePartitionComputer.computeBucket(DOUBLE, block, 0, 16)
        }
                .isInstanceOf(IllegalArgumentException::class.java)
                .hasMessageContaining("not defined for type")
    }

    @Test
    fun testBucketPartitionValueIsBucketIndex() {
        val builder = INTEGER.createBlockBuilder(null, 1)
        INTEGER.writeInt(builder, 34)
        val block = builder.build()
        val value = DucklakePartitionComputer.computePartitionValue(
                INTEGER, block, 0, DucklakePartitionTransform.BUCKET,
                100, DucklakeTemporalPartitionEncoding.CALENDAR)
        assertThat(value).isEqualTo("79")
    }

    @Test
    fun testBucketWithoutArityThrows() {
        val builder = INTEGER.createBlockBuilder(null, 1)
        INTEGER.writeInt(builder, 1)
        val block = builder.build()
        org.assertj.core.api.Assertions.assertThatThrownBy {
            DucklakePartitionComputer.computePartitionValue(
                    INTEGER, block, 0, DucklakePartitionTransform.BUCKET,
                    null, DucklakeTemporalPartitionEncoding.CALENDAR)
        }
                .isInstanceOf(IllegalArgumentException::class.java)
                .hasMessageContaining("BUCKET")
    }

    @Test
    fun testBucketTimestampPrecisionsHashStoredUnits() {
        val murmur = com.google.common.hash.Hashing.murmur3_32_fixed()
        val bucketOfLong = { v: Long -> (murmur.hashLong(v).asInt() and Int.MAX_VALUE) % 1024 }

        // timestamp_s: pre-epoch -1s (-1_000_000 micros) and positive 1_705_314_601s
        for (epochSeconds in longArrayOf(-1L, 0L, 1_705_314_601L)) {
            val block = TIMESTAMP_SECONDS.createBlockBuilder(null, 1)
                    .also { TIMESTAMP_SECONDS.writeLong(it, epochSeconds * 1_000_000L) }.build()
            assertThat(DucklakePartitionComputer.computeBucket(TIMESTAMP_SECONDS, block, 0, 1024))
                    .isEqualTo(bucketOfLong(epochSeconds))
            assertThat(DucklakePartitionComputer.computeBucket(TIMESTAMP_SECONDS, block, 0, 1024, "timestamp_s"))
                    .isEqualTo(bucketOfLong(epochSeconds))
        }

        // timestamp_ms: pre-epoch -1ms (-1_000 micros) and positive 1_704_067_200_001ms
        for (epochMillis in longArrayOf(-1L, -999L, 0L, 1_704_067_200_001L)) {
            val block = TIMESTAMP_MILLIS.createBlockBuilder(null, 1)
                    .also { TIMESTAMP_MILLIS.writeLong(it, epochMillis * 1_000L) }.build()
            assertThat(DucklakePartitionComputer.computeBucket(TIMESTAMP_MILLIS, block, 0, 1024))
                    .isEqualTo(bucketOfLong(epochMillis))
            assertThat(DucklakePartitionComputer.computeBucket(TIMESTAMP_MILLIS, block, 0, 1024, "timestamp_ms"))
                    .isEqualTo(bucketOfLong(epochMillis))
        }

        // timestamp_ns: Long.MIN_VALUE, -1ns, +1ns, Long.MAX_VALUE
        val nanoCases = listOf(
                LongTimestamp(-9_223_372_036_854_776L, 192_000) to Long.MIN_VALUE,
                LongTimestamp(-1L, 999_000) to -1L,
                LongTimestamp(0L, 1_000) to 1L,
                LongTimestamp(9_223_372_036_854_775L, 807_000) to Long.MAX_VALUE,
        )
        for ((ts, expectedNanos) in nanoCases) {
            val block = TIMESTAMP_NANOS.createBlockBuilder(null, 1).also { TIMESTAMP_NANOS.writeObject(it, ts) }.build()
            assertThat(DucklakePartitionComputer.computeBucket(TIMESTAMP_NANOS, block, 0, 1024))
                    .isEqualTo(bucketOfLong(expectedNanos))
            assertThat(DucklakePartitionComputer.computeBucket(TIMESTAMP_NANOS, block, 0, 1024, "timestamp_ns"))
                    .isEqualTo(bucketOfLong(expectedNanos))
        }

        // Out-of-int64-nanosecond range fails loudly instead of silently wrapping.
        for (overflowTs in listOf(
                LongTimestamp(-9_223_372_036_854_776L, 191_000),
                LongTimestamp(9_223_372_036_854_775L, 808_000))) {
            val block = TIMESTAMP_NANOS.createBlockBuilder(null, 1).also { TIMESTAMP_NANOS.writeObject(it, overflowTs) }.build()
            org.assertj.core.api.Assertions.assertThatThrownBy {
                DucklakePartitionComputer.computeBucket(TIMESTAMP_NANOS, block, 0, 1024)
            }.isInstanceOf(io.trino.spi.TrinoException::class.java)
                    .hasMessageContaining("out of INT64 nanosecond range")
        }
    }

    @Test
    fun testBucketUnsignedTypesHashDecimalTextAndValidateRange() {
        val murmur = com.google.common.hash.Hashing.murmur3_32_fixed()
        val bucketOfText = { s: String ->
            (murmur.hashString(s, java.nio.charset.StandardCharsets.UTF_8).asInt() and Int.MAX_VALUE) % 1024
        }

        val u8Block = SMALLINT.createBlockBuilder(null, 1).also { SMALLINT.writeLong(it, 255L) }.build()
        assertThat(DucklakePartitionComputer.computeBucket(SMALLINT, u8Block, 0, 1024, "uint8"))
                .isEqualTo(bucketOfText("255"))

        val u16Block = INTEGER.createBlockBuilder(null, 1).also { INTEGER.writeInt(it, 65535) }.build()
        assertThat(DucklakePartitionComputer.computeBucket(INTEGER, u16Block, 0, 1024, "uint16"))
                .isEqualTo(bucketOfText("65535"))

        val u32Block = BIGINT.createBlockBuilder(null, 1).also { BIGINT.writeLong(it, 4_294_967_295L) }.build()
        assertThat(DucklakePartitionComputer.computeBucket(BIGINT, u32Block, 0, 1024, "uint32"))
                .isEqualTo(bucketOfText("4294967295"))

        val dec20 = DecimalType.createDecimalType(20, 0)
        val u64Max = java.math.BigInteger("18446744073709551615")
        val u64Block = dec20.createBlockBuilder(null, 1).also { dec20.writeObject(it, Int128.valueOf(u64Max)) }.build()
        assertThat(DucklakePartitionComputer.computeBucket(dec20, u64Block, 0, 1024, "uint64"))
                .isEqualTo(bucketOfText("18446744073709551615"))

        // Out-of-range values fail loudly.
        val negU8 = SMALLINT.createBlockBuilder(null, 1).also { SMALLINT.writeLong(it, -1L) }.build()
        org.assertj.core.api.Assertions.assertThatThrownBy {
            DucklakePartitionComputer.computeBucket(SMALLINT, negU8, 0, 8, "uint8")
        }.isInstanceOf(io.trino.spi.TrinoException::class.java)
                .hasMessageContaining("out of range for DuckLake uint8")

        val overU64 = dec20.createBlockBuilder(null, 1)
                .also { dec20.writeObject(it, Int128.valueOf(java.math.BigInteger("18446744073709551616"))) }.build()
        org.assertj.core.api.Assertions.assertThatThrownBy {
            DucklakePartitionComputer.computeBucket(dec20, overU64, 0, 8, "uint64")
        }.isInstanceOf(io.trino.spi.TrinoException::class.java)
                .hasMessageContaining("out of range for DuckLake uint64")

        // uint128 canonicalizes leading zeros and rejects invalid/out-of-range strings.
        val leadingZeroOne = buildVarcharBlock("001")
        assertThat(DucklakePartitionComputer.computeBucket(VARCHAR, leadingZeroOne, 0, 8)).isEqualTo(0)
        assertThat(DucklakePartitionComputer.computeBucket(VARCHAR, leadingZeroOne, 0, 8, "uint128")).isEqualTo(3)
        assertThat(DucklakePartitionComputer.computeBucket(VARCHAR, buildVarcharBlock("000"), 0, 1024, "uint128"))
                .isEqualTo(bucketOfText("0"))
        assertThat(DucklakePartitionComputer.computeBucket(
                VARCHAR, buildVarcharBlock("00340282366920938463463374607431768211455"), 0, 1024, "uint128"))
                .isEqualTo(bucketOfText("340282366920938463463374607431768211455"))
        for (bad in listOf("", "-1", "-0", "+1", " 001 ", "abc", "1.5", "340282366920938463463374607431768211456")) {
            org.assertj.core.api.Assertions.assertThatThrownBy {
                DucklakePartitionComputer.computeBucket(VARCHAR, buildVarcharBlock(bad), 0, 8, "uint128")
            }.`as`("uint128 rejects %s", bad)
                    .isInstanceOf(io.trino.spi.TrinoException::class.java)
                    .hasMessageContaining("out of range for DuckLake uint128")
        }
    }

    @Test
    fun testBucketPartitionMatcherUsesDucklakePhysicalType() {
        val domain1 = Domain.singleValue(SMALLINT, 1L)
        // Signed int16(1) hashes to bucket 4 mod 8; unsigned uint8(1) hashes "1" -> bucket 3 mod 8.
        assertThat(DucklakeBucketPartitionMatcher.partitionValueMatchesDomain(SMALLINT, "4", domain1, 8, "int16")).isTrue()
        assertThat(DucklakeBucketPartitionMatcher.partitionValueMatchesDomain(SMALLINT, "3", domain1, 8, "int16")).isFalse()
        assertThat(DucklakeBucketPartitionMatcher.partitionValueMatchesDomain(SMALLINT, "3", domain1, 8, "uint8")).isTrue()
        assertThat(DucklakeBucketPartitionMatcher.partitionValueMatchesDomain(SMALLINT, "4", domain1, 8, "uint8")).isFalse()

        // uint128 canonicalizes leading zeros in matcher and stays conservative on invalid text.
        val domain001 = Domain.singleValue(VARCHAR, io.airlift.slice.Slices.utf8Slice("001"))
        assertThat(DucklakeBucketPartitionMatcher.partitionValueMatchesDomain(VARCHAR, "3", domain001, 8, "uint128")).isTrue()
        assertThat(DucklakeBucketPartitionMatcher.partitionValueMatchesDomain(VARCHAR, "0", domain001, 8, "uint128")).isFalse()
        val domainBad = Domain.singleValue(VARCHAR, io.airlift.slice.Slices.utf8Slice("not-a-uint128"))
        assertThat(DucklakeBucketPartitionMatcher.partitionValueMatchesDomain(VARCHAR, "0", domainBad, 8, "uint128")).isTrue()

        // Range predicates never prune.
        val rangeDomain = Domain.create(ValueSet.ofRanges(Range.greaterThan(SMALLINT, 0L)), false)
        assertThat(DucklakeBucketPartitionMatcher.partitionValueMatchesDomain(SMALLINT, "3", rangeDomain, 8, "uint8")).isTrue()
        assertThat(DucklakeBucketPartitionMatcher.partitionValueMatchesDomain(SMALLINT, "4", rangeDomain, 8, "uint8")).isTrue()
    }
}
