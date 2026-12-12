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

import io.trino.spi.type.DateTimeEncoding.unpackMillisUtc
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.LongTimestampWithTimeZone
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.sql.DriverManager
import java.time.LocalDateTime
import java.time.OffsetDateTime

class TestDucklakeTimestampValues {
    @Test
    fun catalogTextMatchesNativeDuckDbAndLegacyJdbcPolicyRemainsExplicit() {
        val localType = TimestampType.createTimestampType(6)
        val zonedType = TimestampWithTimeZoneType.createTimestampWithTimeZoneType(6)
        DriverManager.getConnection("jdbc:duckdb:").use { connection ->
            connection.createStatement().use { statement ->
                for (offset in listOf("+02", "+0200", "+02:00", "-02", "Z", "")) {
                    val text = "1969-12-31 23:59:59.123456$offset"
                    statement.executeQuery("SELECT epoch_us(TIMESTAMP '$text'), epoch_us(TIMESTAMPTZ '$text')").use { result ->
                        check(result.next())
                        val local = DucklakePartitionValueParser.parseIdentity(localType, text)
                        assertThat(local).isEqualTo(result.getLong(1))
                        assertThat(DucklakeDecodedValueConverter.convert(text, localType)).isEqualTo(local)
                        val zoned = DucklakePartitionValueParser.parseIdentity(zonedType, text) as LongTimestampWithTimeZone
                        assertThat(zoned.epochMillis * 1000 + zoned.picosOfMilli / 1_000_000).isEqualTo(result.getLong(2))
                        assertThat(DucklakeInlinedValueConverter.convertJdbcValue(text, zonedType)).isEqualTo(zoned)
                        assertThat(DucklakeDecodedValueConverter.convert(text, zonedType)).isEqualTo(zoned)
                        assertThat(DucklakeInlinedValueConverter.convertJdbcValue(text, localType)).isEqualTo(result.getLong(2))
                    }
                }
            }
        }
    }

    @Test
    fun nanosecondsNegativeEpochsTypedValuesAndNumericMicrosUseOneEncoding() {
        val type = TimestampType.createTimestampType(9)
        val zonedType = TimestampWithTimeZoneType.createTimestampWithTimeZoneType(9)
        val local = LocalDateTime.parse("1969-12-31T23:59:59.999999123")
        val zoned = OffsetDateTime.parse("1969-12-31T23:59:59.999999123Z")
        assertThat(DucklakeTimestampValues.timestamp(local, type)).isEqualTo(LongTimestamp(-1, 123_000))
        assertThat(DucklakeDecodedValueConverter.convert(local, type)).isEqualTo(LongTimestamp(-1, 123_000))
        val expected = LongTimestampWithTimeZone.fromEpochMillisAndFraction(-1, 999_123_000, io.trino.spi.type.TimeZoneKey.UTC_KEY)
        assertThat(DucklakeTimestampValues.timestampWithTimeZone(zoned, zonedType)).isEqualTo(expected)
        assertThat(DucklakeTimestampValues.timestampWithTimeZone(-1L, zonedType))
                .isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(-1, 999_000_000, io.trino.spi.type.TimeZoneKey.UTC_KEY))
        val shortType = TimestampWithTimeZoneType.createTimestampWithTimeZoneType(3)
        assertThat(unpackMillisUtc(DucklakeTimestampValues.timestampWithTimeZone(-1L, shortType) as Long)).isEqualTo(-1L)
        assertThatThrownBy { DucklakeTimestampValues.timestamp("bad", type) }.isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun bcAndExtendedYearSpellingsMatchNativeDuckDb() {
        val localType = TimestampType.createTimestampType(6)
        val zonedType = TimestampWithTimeZoneType.createTimestampWithTimeZoneType(6)
        val bases = listOf(
                "0001-01-01 (BC) 00:00:00",
                "0001-02-29 (BC) 12:30:45.123456",
                "0002-12-31 (BC) 23:59:59",
                "0044-03-15 (BC) 12:34:56.5",
                "10001-01-01 (BC) 00:00:00",
                "0001-01-01 00:00:00",
                "10000-01-01 00:00:00",
        )
        val offsets = listOf("", "+00", "+02", "+0200", "+02:00", "-02", "Z")
        val samples = bases.flatMap { base -> offsets.map { offset -> "$base$offset" } }
        DriverManager.getConnection("jdbc:duckdb:").use { connection ->
            connection.createStatement().use { statement ->
                statement.execute("SET TimeZone = 'UTC'")
                samples.forEach { text -> assertMatchesDuckDbEpochUs(statement, text, localType, zonedType) }
            }
        }

        // Case-insensitive (bc) and T separator match DuckDB parsing
        assertThat(DucklakeTimestampValues.timestamp("0001-01-01 (bc)T00:00:00", localType))
                .isEqualTo(DucklakeTimestampValues.timestamp("0001-01-01 (BC) 00:00:00", localType))

        // Invalid BC years and non-leap BC Feb 29 are rejected
        for (invalid in listOf(
                "0000-01-01 (BC) 00:00:00",
                "-0001-01-01 (BC) 00:00:00",
                "0004-02-29 (BC) 00:00:00")) {
            assertThatThrownBy { DucklakeTimestampValues.timestamp(invalid, localType) }
                    .`as`("invalid TIMESTAMP '%s'", invalid)
                    .isInstanceOf(IllegalArgumentException::class.java)
            assertThatThrownBy { DucklakeTimestampValues.timestampWithTimeZone(invalid, zonedType) }
                    .`as`("invalid TIMESTAMPTZ '%s'", invalid)
                    .isInstanceOf(IllegalArgumentException::class.java)
        }
    }

    private fun assertMatchesDuckDbEpochUs(
            statement: java.sql.Statement,
            text: String,
            localType: TimestampType,
            zonedType: TimestampWithTimeZoneType) {
        statement.executeQuery("SELECT epoch_us(TIMESTAMP '$text'), epoch_us(TIMESTAMPTZ '$text')").use { result ->
            check(result.next())
            val local = DucklakePartitionValueParser.parseIdentity(localType, text)
            assertThat(local).`as`("TIMESTAMP '%s'", text).isEqualTo(result.getLong(1))
            val zoned = DucklakePartitionValueParser.parseIdentity(zonedType, text) as LongTimestampWithTimeZone
            assertThat(zoned.epochMillis * 1000 + zoned.picosOfMilli / 1_000_000)
                    .`as`("TIMESTAMPTZ '%s'", text)
                    .isEqualTo(result.getLong(2))
        }
    }

    @Test
    fun legacyBceCounterpartIdentifiesOnlyAmbiguousLegacyStrings() {
        assertThat(DucklakeTimestampValues.legacyBceCounterpart("0001-01-01 00:00:00", withTimeZone = false))
                .isEqualTo("0001-01-01 (BC) 00:00:00")
        assertThat(DucklakeTimestampValues.legacyBceCounterpart("0044-03-15 12:34:56.5", withTimeZone = false))
                .isEqualTo("0044-03-15 (BC) 12:34:56.5")
        assertThat(DucklakeTimestampValues.legacyBceCounterpart("0001-01-01 00:00:00+00", withTimeZone = false))
                .isNull()
        assertThat(DucklakeTimestampValues.legacyBceCounterpart("0001-01-01 00:00:00+00", withTimeZone = true))
                .isEqualTo("0001-01-01 (BC) 00:00:00+00")
        assertThat(DucklakeTimestampValues.legacyBceCounterpart("0001-01-01 00:00:00", withTimeZone = true))
                .isEqualTo("0001-01-01 (BC) 00:00:00")
        // Legacy Java yyyy (SignStyle.EXCEEDS_PAD) prefixed 5+ digit BCE years with '+':
        // proleptic -9999 -> "+10000-...", proleptic -10000 -> "+10001-...".
        assertThat(DucklakeTimestampValues.legacyBceCounterpart("+10000-01-01 00:00:00", withTimeZone = false))
                .isEqualTo("10000-01-01 (BC) 00:00:00")
        assertThat(DucklakeTimestampValues.legacyBceCounterpart("+10000-01-01 00:00:00+00", withTimeZone = false))
                .isNull()
        assertThat(DucklakeTimestampValues.legacyBceCounterpart("+10000-01-01 00:00:00+00", withTimeZone = true))
                .isEqualTo("10000-01-01 (BC) 00:00:00+00")
        assertThat(DucklakeTimestampValues.legacyBceCounterpart("+10000-01-01 00:00:00", withTimeZone = true))
                .isEqualTo("10000-01-01 (BC) 00:00:00")
        assertThat(DucklakeTimestampValues.legacyBceCounterpart("+10001-02-29 12:30:45.123456", withTimeZone = false))
                .isEqualTo("10001-02-29 (BC) 12:30:45.123456")
        assertThat(DucklakeTimestampValues.legacyBceCounterpart("+10001-02-29 12:30:45.123456+00", withTimeZone = true))
                .isEqualTo("10001-02-29 (BC) 12:30:45.123456+00")

        // Unambiguous BCE/ISO/non-UTC/malformed strings have no legacy counterpart
        for (unambiguous in listOf(
                "0001-01-01 (BC) 00:00:00",
                "0001-01-01 (BC) 00:00:00+00",
                "10000-01-01 (BC) 00:00:00",
                "0000-01-01 00:00:00",
                "-0043-03-15 12:34:56",
                "-9999-01-01 00:00:00",
                "+0001-01-01 00:00:00",
                "+10000-01-01 00:00:00+02",
                "0001-01-01 00:00:00+02",
                "0001-01-01 00:00:00Z")) {
            assertThat(DucklakeTimestampValues.legacyBceCounterpart(unambiguous, withTimeZone = false)).isNull()
            assertThat(DucklakeTimestampValues.legacyBceCounterpart(unambiguous, withTimeZone = true)).isNull()
        }
    }

    @Test
    fun extremeNegativeEpochArithmeticDoesNotOverflowPrematurelyAndClassifiesUnevaluable() {
        val ts6 = TimestampType.createTimestampType(6)
        val tz6 = TimestampWithTimeZoneType.createTimestampWithTimeZoneType(6)
        val tz3 = TimestampWithTimeZoneType.createTimestampWithTimeZoneType(3)

        // Sol arithmetic edge: Long.MIN_VALUE + 1000 micros has floorDiv(v, 1_000_000) == -9_223_372_036_855,
        // whose intermediate seconds * 1_000_000 underflows Long.MIN_VALUE even though the final value fits.
        for (targetMicros in listOf(Long.MIN_VALUE, Long.MIN_VALUE + 1_000L, Long.MAX_VALUE)) {
            val block = ts6.createBlockBuilder(null, 1).also { ts6.writeLong(it, targetMicros) }.build()
            val encoded = DucklakePartitionComputer.computePartitionValue(
                    ts6, block, 0, dev.brikk.ducklake.catalog.DucklakePartitionTransform.IDENTITY,
                    DucklakeTemporalPartitionEncoding.CALENDAR)!!
            assertThat(DucklakeTimestampValues.timestamp(encoded, ts6))
                    .`as`("TIMESTAMP(6) round-trip for %d (%s)", targetMicros, encoded)
                    .isEqualTo(targetMicros)
            assertThat(DucklakeTimestampValues.parseForPruning(ts6, encoded))
                    .isEqualTo(ParsedIdentityTimestamp.Value(targetMicros))
        }

        // TIMESTAMPTZ(6) exact round-trip at the 52-bit packed millis UTC boundary (Trino 483 + 484).
        val minPackedMillis = Long.MIN_VALUE shr 12
        val maxPackedMillis = Long.MAX_VALUE shr 12
        for ((millis, picos) in listOf(
                minPackedMillis to 0,
                minPackedMillis to 123_000_000,
                maxPackedMillis to 999_000_000)) {
            val expectedTz = LongTimestampWithTimeZone.fromEpochMillisAndFraction(
                    millis, picos, io.trino.spi.type.TimeZoneKey.UTC_KEY)
            val tzBlock = tz6.createBlockBuilder(null, 1).also { tz6.writeObject(it, expectedTz) }.build()
            val tzEncoded = DucklakePartitionComputer.computePartitionValue(
                    tz6, tzBlock, 0, dev.brikk.ducklake.catalog.DucklakePartitionTransform.IDENTITY,
                    DucklakeTemporalPartitionEncoding.CALENDAR)!!
            assertThat(DucklakeTimestampValues.timestampWithTimeZone(tzEncoded, tz6))
                    .`as`("TIMESTAMPTZ(6) round-trip for %d/%d (%s)", millis, picos, tzEncoded)
                    .isEqualTo(expectedTz)
            assertThat(DucklakeTimestampValues.parseForPruning(tz6, tzEncoded))
                    .isEqualTo(ParsedIdentityTimestamp.Value(expectedTz))
        }

        // Legacy signed spelling of Long.MIN_VALUE + 1000 micros maps to the exact BCE counterpart.
        val nearMinLegacy = "+290309-12-21 19:59:05.225192"
        val nearMinBce = DucklakeTimestampValues.legacyBceCounterpart(nearMinLegacy, withTimeZone = false)
        assertThat(nearMinBce).isEqualTo("290309-12-21 (BC) 19:59:05.225192")
        assertThat(DucklakeTimestampValues.parseForPruning(ts6, nearMinBce!!))
                .isEqualTo(ParsedIdentityTimestamp.Value(Long.MIN_VALUE + 1_000L))

        // Valid BCE calendar dates that genuinely overflow target representation classify as Unevaluable
        // (must be retained conservatively), whereas impossible calendar dates classify as InvalidCalendarDate.
        assertThat(DucklakeTimestampValues.parseForPruning(ts6, "294247-01-01 (BC) 00:00:00"))
                .isEqualTo(ParsedIdentityTimestamp.Unevaluable)
        assertThat(DucklakeTimestampValues.parseForPruning(tz3, "71000-01-01 (BC) 00:00:00+00"))
                .isEqualTo(ParsedIdentityTimestamp.Unevaluable)
        assertThat(DucklakeTimestampValues.parseForPruning(ts6, "0004-02-29 (BC) 00:00:00"))
                .isEqualTo(ParsedIdentityTimestamp.InvalidCalendarDate)
        assertThat(DucklakeTimestampValues.parseForPruning(ts6, "10000-02-29 (BC) 00:00:00"))
                .isEqualTo(ParsedIdentityTimestamp.InvalidCalendarDate)
    }
}
