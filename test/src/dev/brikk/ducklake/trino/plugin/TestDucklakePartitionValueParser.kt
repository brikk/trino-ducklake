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

import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.Int128
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.LongTimestampWithTimeZone
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimeZoneKey.UTC_KEY
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.TinyintType.TINYINT
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.sql.DriverManager
import java.time.LocalDateTime
import java.time.ZoneOffset

/**
 * Identity partition-value parsing. Boolean parsing must accept the "1"/"0" encoding an
 * externally-written (C++ DuckLake) catalog may store — {@code Boolean.parseBoolean} maps
 * "1" to false, which would silently prune the wrong files and project the wrong constant.
 * Anything unrecognized must throw: pruning retains candidates, while value projection fails.
 */
class TestDucklakePartitionValueParser {

    @Test
    fun booleanAcceptsOneAndZeroEncoding() {
        assertThat(DucklakePartitionValueParser.parseIdentity(BOOLEAN, "1")).isEqualTo(true)
        assertThat(DucklakePartitionValueParser.parseIdentity(BOOLEAN, "0")).isEqualTo(false)
    }

    @Test
    fun booleanAcceptsAllDuckdbAsciiSpellingsAndCases() {
        for (raw in listOf("1", "t", "T", "y", "Y", "yes", "YES", "Yes", "yEs", "true", "TRUE", "True", "tRuE")) {
            assertThat(DucklakePartitionValueParser.parseIdentity(BOOLEAN, raw))
                .`as`("TRUE spelling '%s'", raw)
                .isEqualTo(true)
        }
        for (raw in listOf("0", "f", "F", "n", "N", "no", "NO", "No", "nO", "false", "FALSE", "False", "fAlSe")) {
            assertThat(DucklakePartitionValueParser.parseIdentity(BOOLEAN, raw))
                .`as`("FALSE spelling '%s'", raw)
                .isEqualTo(false)
        }
    }

    @Test
    fun booleanRejectsUnicodeLookalikesUnsupportedWordsAndWhitespace() {
        val rejected = listOf(
            // Unicode case-folding lookalikes (Latin small letter long s U+017F, fullwidth, umlaut)
            "fal\u017Fe",
            "FAL\u017FE",
            "ye\u017F",
            "YE\u017F",
            "\uFF54\uFF52\uFF55\uFF45",
            "\uFF46\uFF41\uFF4C\uFF53\uFF45",
            "\uFF11",
            "\uFF10",
            "tr\u00FCe",
            // Unsupported ASCII words, prefixes, multi-digit numerics
            "on",
            "ON",
            "off",
            "OFF",
            "tr",
            "tru",
            "fa",
            "fal",
            "fals",
            "ye",
            "01",
            "00",
            "+1",
            "-0",
            "maybe",
            "",
            // Leading / trailing ASCII and Unicode whitespace
            " true",
            "true ",
            " true ",
            "\ttrue",
            "true\n",
            "\rtrue",
            "\u000Btrue",
            "\u000Ctrue",
            " 1",
            "0 ",
            " yes ",
            "\u00A0true",
        )
        for (bad in rejected) {
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(BOOLEAN, bad) }
                .`as`("Rejected BOOLEAN value '%s'", bad)
                .isInstanceOf(IllegalArgumentException::class.java)
        }
    }

    @Test
    fun shortDecimalParsesToUnscaledLong() {
        assertThat(DucklakePartitionValueParser.parseIdentity(DecimalType.createDecimalType(10, 2), "99.99"))
            .isEqualTo(9999L)
    }

    @Test
    fun longDecimalParsesToInt128() {
        val value = DucklakePartitionValueParser.parseIdentity(DecimalType.createDecimalType(38, 2), "123.45")
        assertThat(value).isEqualTo(Int128.valueOf(12345L))
    }

    @Test
    fun decimalRoundsHalfAwayFromZeroAndRejectsOverflowMatchingDuckdb() {
        val dec10 = DecimalType.createDecimalType(10, 2)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec10, "1.234")).isEqualTo(123L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec10, "1.235")).isEqualTo(124L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec10, "1.225")).isEqualTo(123L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec10, "-1.234")).isEqualTo(-123L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec10, "-1.235")).isEqualTo(-124L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec10, "-1.225")).isEqualTo(-123L)
        assertThatThrownBy {
            DucklakePartitionValueParser.parseIdentity(dec10, "99999999.995")
        }.isInstanceOf(ArithmeticException::class.java)
        assertThatThrownBy {
            DucklakePartitionValueParser.parseIdentity(dec10, "-99999999.995")
        }.isInstanceOf(ArithmeticException::class.java)
    }

    @Test
    fun shortTimestampParsesToEpochMicros() {
        val expectedMicros = java.time.LocalDateTime.parse("2024-01-15T10:30:00")
            .toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000
        assertThat(DucklakePartitionValueParser.parseIdentity(TimestampType.createTimestampType(6), "2024-01-15 10:30:00"))
            .isEqualTo(expectedMicros)
    }

    @Test
    fun longTimestampParsesToLongTimestamp() {
        val value = DucklakePartitionValueParser.parseIdentity(
            TimestampType.createTimestampType(9), "2024-01-15 10:30:00.000000123")
        assertThat(value).isInstanceOf(LongTimestamp::class.java)
        val ts = value as LongTimestamp
        val expectedMicros = java.time.LocalDateTime.parse("2024-01-15T10:30:00.000000123")
            .toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000
        assertThat(ts.epochMicros).isEqualTo(expectedMicros)
        assertThat(ts.picosOfMicro).isEqualTo(123_000)
    }

    @Test
    fun bcTimestampAndTimestamptzParseToNegativeProlepticEpochs() {
        val tsType = TimestampType.createTimestampType(6)
        val tzType = TimestampWithTimeZoneType.createTimestampWithTimeZoneType(6)

        val expected1BcMicros = LocalDateTime.of(0, 1, 1, 0, 0, 0).toEpochSecond(ZoneOffset.UTC) * 1_000_000L
        assertThat(DucklakePartitionValueParser.parseIdentity(tsType, "0001-01-01 (BC) 00:00:00"))
                .isEqualTo(expected1BcMicros)

        val expected44BcSeconds = LocalDateTime.of(-43, 3, 15, 12, 34, 56).toEpochSecond(ZoneOffset.UTC)
        assertThat(DucklakePartitionValueParser.parseIdentity(tzType, "0044-03-15 (BC) 12:34:56.123456+00"))
                .isEqualTo(LongTimestampWithTimeZone.fromEpochMillisAndFraction(
                        expected44BcSeconds * 1_000L + 123L, 456_000_000, UTC_KEY))

        assertThatThrownBy {
            DucklakePartitionValueParser.parseIdentity(tsType, "0000-01-01 (BC) 00:00:00")
        }.isInstanceOf(java.time.DateTimeException::class.java)
    }

    @Test
    fun realAndDoubleRejectJavaOnlyLiteralsAndAcceptDuckdbCompatibleForms() {
        val javaOnlyAndMalformed = listOf(
            "1d", "1D", "1f", "1F", "1.5d", "1.5f",
            "0x1.0p0", "0X1.0P0", "-0x1.fp2", "0x1p1",
            "", "   ", ".", "+.", "-.", "e5", "1e", "1e+", "1e-", "1.2.3", "abc", "\u00011.5",
        )
        for (bad in javaOnlyAndMalformed) {
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(DOUBLE, bad) }
                .`as`("DOUBLE must reject %s", bad)
                .isInstanceOf(NumberFormatException::class.java)
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(REAL, bad) }
                .`as`("REAL must reject %s", bad)
                .isInstanceOf(NumberFormatException::class.java)
        }

        val validDecimals = listOf(
            "0" to 0.0,
            "-0" to -0.0,
            "+0" to 0.0,
            "1" to 1.0,
            "-1.5" to -1.5,
            "+2.25" to 2.25,
            ".5" to 0.5,
            "-.5" to -0.5,
            "5." to 5.0,
            "1e3" to 1000.0,
            "1E-3" to 0.001,
            "1e+3" to 1000.0,
            ".5e2" to 50.0,
            "5.e2" to 500.0,
            " 1.5 " to 1.5,
        )
        for ((text, expected) in validDecimals) {
            assertThat(DucklakePartitionValueParser.parseIdentity(DOUBLE, text)).isEqualTo(expected)
            val realBits = DucklakePartitionValueParser.parseIdentity(REAL, text) as Long
            assertThat(java.lang.Float.intBitsToFloat(realBits.toInt())).isEqualTo(expected.toFloat())
        }

        for (posInf in listOf("inf", "+inf", "INF", "Infinity", "+Infinity", "INFINITY")) {
            assertThat(DucklakePartitionValueParser.parseIdentity(DOUBLE, posInf)).isEqualTo(Double.POSITIVE_INFINITY)
            val bits = DucklakePartitionValueParser.parseIdentity(REAL, posInf) as Long
            assertThat(java.lang.Float.intBitsToFloat(bits.toInt())).isEqualTo(Float.POSITIVE_INFINITY)
        }
        for (negInf in listOf("-inf", "-INF", "-Infinity", "-INFINITY")) {
            assertThat(DucklakePartitionValueParser.parseIdentity(DOUBLE, negInf)).isEqualTo(Double.NEGATIVE_INFINITY)
            val bits = DucklakePartitionValueParser.parseIdentity(REAL, negInf) as Long
            assertThat(java.lang.Float.intBitsToFloat(bits.toInt())).isEqualTo(Float.NEGATIVE_INFINITY)
        }
        for (nan in listOf("nan", "+nan", "-nan", "NaN", "NAN")) {
            assertThat(DucklakePartitionValueParser.parseIdentity(DOUBLE, nan) as Double).isNaN()
            val bits = DucklakePartitionValueParser.parseIdentity(REAL, nan) as Long
            assertThat(java.lang.Float.intBitsToFloat(bits.toInt())).isNaN()
        }
    }

    @Test
    fun realAndDoubleMatchDuckdbUnderscoreAndNanPayloadGrammar() {
        val validUnderscoreDecimals = listOf(
            "1_000" to 1000.0,
            "1_000.0" to 1000.0,
            "1_000.0_1" to 1000.01,
            "1_000_000" to 1_000_000.0,
            "+1_0" to 10.0,
            "-1_0" to -10.0,
            ".5_0" to 0.5,
            "5_0." to 50.0,
            "1e1_2" to 1.0e12,
            "1e+1_2" to 1.0e12,
            "1e-1_2" to 1.0e-12,
            "1.e1_2" to 1.0e12,
            "1_2.3_4e-2" to 0.1234,
            "0_0.0_0e+0_0" to 0.0,
            " 1_000.0 " to 1000.0,
        )
        for ((text, expected) in validUnderscoreDecimals) {
            assertThat(DucklakePartitionValueParser.parseIdentity(DOUBLE, text))
                .`as`("DOUBLE must accept %s", text)
                .isEqualTo(expected)
            val realBits = DucklakePartitionValueParser.parseIdentity(REAL, text) as Long
            assertThat(java.lang.Float.intBitsToFloat(realBits.toInt()))
                .`as`("REAL must accept %s", text)
                .isEqualTo(expected.toFloat())
        }

        val validNanPayloads = listOf(
            "nan()", "+nan()", "-nan()",
            "nan(foo)", "+nan(foo)", "-nan(foo)", "NAN(FOO)",
            "nan(123)", "nan(foo_bar_09)", "nan(_)", "nan(__)",
            " nan(foo) ",
            "nan(" + "a".repeat(256) + ")",
        )
        for (nan in validNanPayloads) {
            assertThat(DucklakePartitionValueParser.parseIdentity(DOUBLE, nan) as Double)
                .`as`("DOUBLE must accept %s", nan)
                .isNaN()
            val bits = DucklakePartitionValueParser.parseIdentity(REAL, nan) as Long
            assertThat(java.lang.Float.intBitsToFloat(bits.toInt()))
                .`as`("REAL must accept %s", nan)
                .isNaN()
        }

        val invalidUnderscoreAndPayloads = listOf(
            "1__000", "_1", "1_", "+_1", "-_1",
            "1_.0", "1._0", "._5", "5._", "1.5_", "1.5__0",
            "1e_2", "1e2_", "1e+_2", "1e-_2", "1_e2", "1.0_e2", "1e1__2",
            "in_f", "inf_", "_inf",
            "nan(a-b)", "nan(a+b)", "nan(a.b)", "nan(a b)", "nan(a)b",
            "nan(", "nan)", "nan(())", "nan(/)", "nan(é)", "nan (foo)",
            "inf(foo)", "infinity(foo)", "inf()", "infinity()",
        )
        for (bad in invalidUnderscoreAndPayloads) {
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(DOUBLE, bad) }
                .`as`("DOUBLE must reject %s", bad)
                .isInstanceOf(NumberFormatException::class.java)
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(REAL, bad) }
                .`as`("REAL must reject %s", bad)
                .isInstanceOf(NumberFormatException::class.java)
        }
    }

    @Test
    fun nonStandardIntegerAndDecimalFormsAreRefused() {
        val decimal = DecimalType.createDecimalType(38, 0)
        for (raw in listOf("0x10", "0b11", "1_000", "1e2", "1.25e-1", "４２", "٤٢", ".", "1 2", "", "-")) {
            for (type in listOf(INTEGER, DecimalType.createDecimalType(10, 2), decimal)) {
                assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(type, raw) }
                    .isInstanceOf(NumberFormatException::class.java)
            }
        }
        for (raw in listOf("1.0", "-.5", "12.", "1_000", "0x10", "0b10", "1e2")) {
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(INTEGER, raw) }
                .isInstanceOf(NumberFormatException::class.java)
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(decimal, raw, "int128") }
                .isInstanceOf(NumberFormatException::class.java)
            assertThat(DucklakePartitionComputer.tryCanonicalizeUnsigned("uint64", raw)).isNull()
        }
    }

    @Test
    fun standardIntegerAndFixedPointValuesAgreeWithDuckdb() {
        val inputs = listOf(
            "0", "-0", "+0", "42", "+42", "-42", "0042", " 42 ", "\t42\n", "-1", "-0 ",
            "127", "128", "-128", "-129", "255", "256", "32767", "32768", "65535", "65536",
            "2147483647", "2147483648", "4294967295", "4294967296", "9223372036854775807",
            "-9223372036854775808", "9223372036854775808", "18446744073709551615", "18446744073709551616",
            "9".repeat(38), "1" + "0".repeat(38), "170141183460469231731687303715884105727",
            "-170141183460469231731687303715884105728", "170141183460469231731687303715884105728",
        )
        val decimals = inputs + listOf(".5", "5.", "-1.225", "1.235", "0.995", "-0.995", "99.995",
            "99999999.994", "99999999.995", "-99999999.995", "9".repeat(38) + ".5")
        val types = listOf(
            TINYINT to "TINYINT",
            SMALLINT to "SMALLINT",
            INTEGER to "INTEGER",
            BIGINT to "BIGINT",
            DecimalType.createDecimalType(2, 2) to "DECIMAL(2, 2)",
            DecimalType.createDecimalType(4, 2) to "DECIMAL(4, 2)",
            DecimalType.createDecimalType(9, 2) to "DECIMAL(9, 2)",
            DecimalType.createDecimalType(10, 0) to "DECIMAL(10, 0)",
            DecimalType.createDecimalType(10, 2) to "DECIMAL(10, 2)",
            DecimalType.createDecimalType(10, 10) to "DECIMAL(10, 10)",
            DecimalType.createDecimalType(18, 2) to "DECIMAL(18, 2)",
            DecimalType.createDecimalType(19, 2) to "DECIMAL(19, 2)",
            DecimalType.createDecimalType(30, 2) to "DECIMAL(30, 2)",
            DecimalType.createDecimalType(38, 0) to "DECIMAL(38, 0)",
            DecimalType.createDecimalType(38, 38) to "DECIMAL(38, 38)",
        )
        DriverManager.getConnection("jdbc:duckdb:").use { conn ->
            for ((trinoType, duckType) in types) {
                verifyDifferentialType(conn, trinoType, duckType, if (trinoType is DecimalType) decimals else inputs)
            }
            verifyDifferentialHugeint(conn, inputs)
            verifyDifferentialUnsigned(conn, inputs)
        }
    }

    private fun verifyDifferentialUnsigned(conn: java.sql.Connection, inputs: List<String>) {
        val unsignedSpecs = listOf(
            Triple(SMALLINT, "uint8", "UTINYINT"),
            Triple(INTEGER, "uint16", "USMALLINT"),
            Triple(BIGINT, "uint32", "UINTEGER"),
            Triple(DecimalType.createDecimalType(20, 0), "uint64", "UBIGINT"),
        )
        for ((trinoType, catalogType, duckType) in unsignedSpecs) {
            conn.prepareStatement("SELECT TRY_CAST(? AS $duckType)").use { ps ->
                for (raw in inputs) {
                    ps.setString(1, raw)
                    val duckResult = ps.executeQuery().use { rs ->
                        rs.next()
                        rs.getString(1)
                    }
                    val canonical = DucklakePartitionComputer.tryCanonicalizeUnsigned(catalogType, raw)
                    assertThat(canonical)
                        .`as`("DuckDB vs Trino canonical %s mismatch on '%s'", duckType, raw)
                        .isEqualTo(duckResult)
                    val parsed = try {
                        formatTrinoParsed(trinoType, DucklakePartitionValueParser.parseIdentity(trinoType, raw, catalogType))
                    } catch (_: RuntimeException) {
                        null
                    }
                    assertThat(parsed)
                        .`as`("DuckDB vs Trino parseIdentity %s mismatch on '%s'", duckType, raw)
                        .isEqualTo(duckResult)
                }
            }
        }
    }

    @Test
    fun int128CatalogTypeDisambiguatesFromDecimal38AndChecksDecimal38Range() {
        val dec38 = DecimalType.createDecimalType(38, 0)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec38, "1.5")).isEqualTo(Int128.valueOf(2L))
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(dec38, "1.5", "int128") }
            .isInstanceOf(NumberFormatException::class.java)

        // Values valid in DuckDB HUGEINT (|x| >= 10^38) must fail loudly on Trino DECIMAL(38, 0) conversion.
        for (tooWideForDec38 in listOf("1${"0".repeat(38)}", "-1${"0".repeat(38)}", "170141183460469231731687303715884105727", "-170141183460469231731687303715884105728")) {
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(dec38, tooWideForDec38, "int128") }
                .isInstanceOf(ArithmeticException::class.java)
        }
    }

    private fun verifyDifferentialHugeint(conn: java.sql.Connection, inputs: List<String>) {
        val dec38 = DecimalType.createDecimalType(38, 0)
        val dec38Limit = java.math.BigInteger.TEN.pow(38)
        conn.prepareStatement("SELECT TRY_CAST(? AS HUGEINT)").use { ps ->
            for (raw in inputs) {
                ps.setString(1, raw)
                val duckResult = ps.executeQuery().use { rs ->
                    rs.next()
                    rs.getString(1)
                }
                val trinoHugeint = try {
                    DucklakeNumericParser.parseInt128(raw).toString()
                } catch (_: RuntimeException) {
                    null
                }
                assertThat(trinoHugeint)
                    .`as`("DuckDB vs Trino HUGEINT mismatch on '%s'", raw)
                    .isEqualTo(duckResult)

                val expectedDec38 = duckResult?.let { java.math.BigInteger(it) }
                    ?.takeIf { it.abs() < dec38Limit }
                    ?.toString()
                val actualDec38 = try {
                    formatTrinoParsed(dec38, DucklakePartitionValueParser.parseIdentity(dec38, raw, "int128"))
                } catch (_: RuntimeException) {
                    null
                }
                assertThat(actualDec38)
                    .`as`("DuckDB vs Trino int128->DECIMAL(38,0) mismatch on '%s'", raw)
                    .isEqualTo(expectedDec38)
            }
        }
    }

    private fun verifyDifferentialType(
        conn: java.sql.Connection,
        trinoType: io.trino.spi.type.Type,
        duckType: String,
        inputs: List<String>,
    ) {
        conn.prepareStatement("SELECT TRY_CAST(? AS $duckType)").use { ps ->
            for (raw in inputs) {
                ps.setString(1, raw)
                val duckResult = ps.executeQuery().use { rs ->
                    rs.next()
                    if (trinoType is DecimalType) rs.getBigDecimal(1)?.toPlainString() else rs.getString(1)
                }
                val trinoResult = evalTrinoParse(trinoType, raw)
                assertThat(trinoResult)
                    .`as`("DuckDB vs Trino mismatch for %s on '%s'", duckType, raw)
                    .isEqualTo(duckResult)
            }
        }
    }

    private fun evalTrinoParse(type: io.trino.spi.type.Type, raw: String): String? = try {
        formatTrinoParsed(type, DucklakePartitionValueParser.parseIdentity(type, raw))
    } catch (_: RuntimeException) {
        null
    }

    private fun formatTrinoParsed(type: io.trino.spi.type.Type, parsed: Any): String = when (type) {
        is DecimalType -> {
            val bd = if (type.isShort) {
                BigDecimal.valueOf(parsed as Long, type.scale)
            } else {
                BigDecimal((parsed as Int128).toBigInteger(), type.scale)
            }
            bd.toPlainString()
        }
        else -> (parsed as Long).toString()
    }
}
