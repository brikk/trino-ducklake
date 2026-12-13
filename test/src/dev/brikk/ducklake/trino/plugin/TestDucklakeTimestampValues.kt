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

    @Test
    fun differentialCheckAgainstLiveDuckdbCastMatchesOnDateAndTimestampEdgeCases() {
        val dateInputs = listOf(
            "2024-01-15", "2024-1-5", "2024/01/15", "2024 01 15", " 2024-01-15 ",
            "0001-01-01", "0000-01-01", "-0001-01-01", "0001-01-01 (BC)", "0044-03-15 (BC)",
            "0000-01-01 (BC)", "-0001-01-01 (BC)", "1-1-1", "10000-01-01", "+10000-01-01",
            "+2024-01-15", "-10000-01-01", "10000-01-01 (BC)",
            "5881580-07-10", "5881580-07-11", "+5881580-07-10",
            "-5877641-06-25", "-5877641-06-24", "-5877641-06-23",
            "5877642-06-25 (BC)", "5877642-06-24 (BC)", "epoch",
            "2024-01-15 10:30:00", "2024-01-15T10:30:00Z", "2024-01-15 24:00:00", "2024-01-15 24:00:01",
            "2024-01-15 extra", "2024-02-29", "2023-02-29", "2024-13-01", "2024-01-32",
            "２０２４-01-15", "2024-01-15T", "",
        )
        val unsupportedRegionTzInputs = setOf(
            "2024-01-15 10:30:00 America/New_York",
            "2024-01-15 12:00:00 america/new_york",
            "2024-01-15 12:00:00 AMERICA/NEW_YORK",
            "2027-03-15 12:00:00 Africa/Casablanca",
            "2027-01-15 12:00:00 America/Vancouver",
            "2024-01-15 12:00:00 pst",
            "2024-01-15 10:30:00 PST",
            "2024-07-15 10:30:00 PST",
            "2024-07-15 10:30:00 EST",
            "2024-07-15 10:30:00 PDT",
            "2024-03-10 02:30:00 America/New_York",
            "2024-11-03 01:30:00 America/New_York",
            "2024-03-31 02:30:00 Europe/Berlin",
            "2024-10-27 02:30:00 Europe/Berlin",
            "2024-01-15 10:30:00 Not/A_Zone",
        )
        val tsInputs = listOf(
            "2024-01-15 10:30:00", "2024-01-15T10:30:00", "2024-01-15", "2024-01-15 10:30",
            "2024-1-5 9:5:3", "2024-01-15  10:30:00", "2024-01-15 10:30:00.", "2024-01-15 10:30:",
            "2024-01-15 10:30:00.4", "2024-01-15 10:30:00.5", "1969-12-31 23:59:59.5", "1969-12-31 23:59:59.4",
            "2024-01-15 10:30:00.1234", "2024-01-15 10:30:00.1235",
            "2024-01-15 10:30:00.1234565", "2024-01-15 10:30:00.1234569", "2024-01-15 10:30:00.1234567899",
            "2024-01-15 10:30:00+00", "2024-01-15 10:30:00+02", "2024-01-15 10:30:00+2",
            "2024-01-15 10:30:00+0230", "2024-01-15 10:30:00+02:30", "2024-01-15 10:30:00-05:30:15",
            "2024-01-15 10:30:00+25:00", "2024-01-15 10:30:00-25:00", "2024-01-15 10:30:00+23:60",
            "2024-01-15 10:30:00+023015", "2024-01-15 10:30:00+02:3015",
            "2024-01-15 10:30:00Z", "2024-01-15 10:30:00z", "2024-01-15 10:30:00 ", "2024-01-15 10:30:00+02 ",
            "2024-01-15 10:30:00Z ", "2024-01-15 10:30:00 +02", "2024-01-15 10:30:00 Z",
            "2024-01-15 10:30:00   UTC", "2024-01-15 10:30:00\tUTC", "2024-01-15\t10:30:00",
            "2024-01-15 10:30:00 UTC", "2024-01-15 10:30:00 utc", "2024-01-15 10:30:00 GMT", "2024-01-15 10:30:00 gmt",
            "2024-01-15 10:30:00 Etc/UTC", "2024-01-15 10:30:00 etc/utc", "2024-01-15 10:30:00 Etc/GMT",
            "2024-01-15 12:00:00 UTC+05:30", "2024-01-15 12:00:00 UTC-05:30", "2024-01-15 12:00:00 UTC+00:30",
            "2024-01-15 12:00:00 UTC+14", "2024-01-15 12:00:00 UTC+15", "2024-01-15 12:00:00 UTC-12",
            "2024-01-15 12:00:00 UTC-13", "2024-01-15 12:00:00 utc+05:30",
            "2024-01-15 12:00:00 GMT+05:30", "2024-01-15 12:00:00 gmt-05:30", "2024-01-15 12:00:00 GMT+23:59",
            "2024-01-15 12:00:00 GMT+24", "2024-01-15 12:00:00 GMT+130", "2024-01-15 12:00:00 GMT+123456",
            "2024-01-15 12:00:00 GMT+05:60", "2024-01-15 12:00:00 etc/gmt+5", "2024-01-15 12:00:00 Etc/GMT+13",
            "2024-01-15 12:00:00 Etc/GMT-14", "2024-01-15 12:00:00 Etc/GMT-15", "2024-01-15 12:00:00 Etc/GMT+05",
            "2024-01-15 10:30:00 Etc/GMT+5",
            "2024-01-15t10:30:00",
            "2024-01-15 24:00:00", "2024-01-15 24:00:00.000000001", "2024-01-15 24:00:01",
            "2024-01-15 23:59:60", "2024-01-15 24:00:00+02",
            "1969-12-31 23:59:59.123456789", "1969-12-31 23:59:59.500000", "1969-12-31 23:59:59.499999",
            "1969-12-31 23:59:59.999500", "2024-01-15 10:30:00.9999999",
            "10000-01-01 00:00:00", "+10000-01-01 00:00:00", "+10000-01-01 00:00:00+00", "+2024-01-15 00:00:00",
            "10000-01-01 00:00:00+02", "0001-01-01 (BC) 00:00:00", "0001-01-01 (BC) 00:00:00+02",
            "0001-01-01 (BC)T00:00:00", "0000-01-01 00:00:00", "0000-01-01 (BC) 00:00:00", "-0001-01-01 00:00:00",
            "294247-01-10 04:00:54.499999", "294247-01-10 04:00:54.500000",
            "294247-01-10 04:00:54.775499", "294247-01-10 04:00:54.775500",
            "294247-01-10 04:00:54.775806", "294247-01-10 04:00:54.775807",
            "73326-09-11 20:14:45.247999+00", "73326-09-11 20:14:45.248000+00",
            "69388-04-22 (BC) 03:45:14.752000+00", "69388-04-22 (BC) 03:45:14.751999+00",
            "290309-12-21 (BC) 19:59:06", "290309-12-21 (BC) 19:59:05.500001", "290309-12-21 (BC) 19:59:05.500000",
            "290309-12-21 (BC) 19:59:05.224501", "290309-12-21 (BC) 19:59:05.224500",
            "290309-12-21 (BC) 19:59:05.224192", "290309-12-21 (BC) 19:59:05.224193", "290309-12-21 (BC) 19:59:05.224194",
            "2262-04-11 23:47:16.854775806", "2262-04-11 23:47:16.854775807",
            "1677-09-21 00:12:43.145224192", "1677-09-21 00:12:43.145224193", "1677-09-21 00:12:43.145224194",
            "epoch", "",
        ) + unsupportedRegionTzInputs
        java.sql.DriverManager.getConnection("jdbc:duckdb:").use { conn ->
            conn.createStatement().use { it.execute("SET TimeZone = 'UTC'") }
            verifyDifferentialTemporalType(
                conn,
                io.trino.spi.type.DateType.DATE,
                "DATE",
                "datediff('day', DATE '1970-01-01', TRY_CAST(? AS DATE))",
                dateInputs,
                emptySet(),
            )
            val tsSpecs = listOf(
                Triple(
                    TimestampType.createTimestampType(0),
                    "TIMESTAMP_S",
                    "epoch_us(CAST(TRY_CAST(? AS TIMESTAMP_S) AS TIMESTAMP))",
                ),
                Triple(
                    TimestampType.createTimestampType(3),
                    "TIMESTAMP_MS",
                    "epoch_us(CAST(TRY_CAST(? AS TIMESTAMP_MS) AS TIMESTAMP))",
                ),
                Triple(TimestampType.createTimestampType(6), "TIMESTAMP", "epoch_us(TRY_CAST(? AS TIMESTAMP))"),
                Triple(TimestampType.createTimestampType(9), "TIMESTAMP_NS", "epoch_ns(TRY_CAST(? AS TIMESTAMP_NS))"),
                Triple(
                    TimestampWithTimeZoneType.createTimestampWithTimeZoneType(6),
                    "TIMESTAMPTZ",
                    "epoch_us(TRY_CAST(? AS TIMESTAMPTZ))",
                ),
            )
            for ((trinoType, label, expr) in tsSpecs) {
                val unsupported = if (trinoType is TimestampWithTimeZoneType) unsupportedRegionTzInputs else emptySet()
                verifyDifferentialTemporalType(conn, trinoType, label, expr, tsInputs, unsupported)
            }
        }
    }

    private fun verifyDifferentialTemporalType(
        conn: java.sql.Connection,
        trinoType: io.trino.spi.type.Type,
        label: String,
        duckExpr: String,
        inputs: List<String>,
        unsupportedForType: Set<String>,
    ) {
        conn.prepareStatement("SELECT $duckExpr").use { ps ->
            for (raw in inputs) {
                if (raw in unsupportedForType) {
                    assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(trinoType, raw) }
                        .`as`("Named/region %s zone must be refused as unsupported for '%s'", label, raw)
                        .isInstanceOf(UnsupportedOperationException::class.java)
                    continue
                }
                val duckUnits = queryDuckdbLong(ps, raw)
                val expectedUnits = if (trinoType is TimestampWithTimeZoneType && duckUnits != null) {
                    // Trino packs TIMESTAMP WITH TIME ZONE epochMillis in 52 signed bits across both
                    // Trino 483 and 484; values outside that range must fail loudly rather than wrap.
                    val ms = Math.floorDiv(duckUnits, 1_000L)
                    if (((ms shl 12) shr 12) == ms) duckUnits else null
                } else {
                    duckUnits
                }
                val trinoUnits = evalTrinoTemporalUnits(trinoType, raw)
                assertThat(trinoUnits)
                    .`as`("DuckDB vs Trino %s mismatch on '%s'", label, raw)
                    .isEqualTo(expectedUnits)
            }
        }
    }

    private fun queryDuckdbLong(ps: java.sql.PreparedStatement, raw: String): Long? {
        ps.setString(1, raw)
        return ps.executeQuery().use { rs ->
            rs.next()
            val v = rs.getObject(1)
            if (v == null) null else (v as Number).toLong()
        }
    }

    private fun evalTrinoTemporalUnits(type: io.trino.spi.type.Type, raw: String): Long? = try {
        val parsed = DucklakePartitionValueParser.parseIdentity(type, raw)
        when {
            type is TimestampType && type.precision == 9 -> {
                val lt = parsed as io.trino.spi.type.LongTimestamp
                val nanos = lt.picosOfMicro / 1_000L
                if (lt.epochMicros < 0L && nanos > 0L) (lt.epochMicros + 1L) * 1_000L - (1_000L - nanos)
                else lt.epochMicros * 1_000L + nanos
            }
            type is TimestampWithTimeZoneType -> {
                val tz = parsed as LongTimestampWithTimeZone
                tz.epochMillis * 1_000L + tz.picosOfMilli / 1_000_000L
            }
            else -> parsed as Long
        }
    } catch (_: RuntimeException) {
        null
    }
}
