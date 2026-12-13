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
    fun signedIntegersEnforceAsciiGrammarAndDuckdbSemantics() {
        val unicodeAndMalformed = listOf(
            "４２", "٤٢", "१२", "+４２", "-٤٢",
            "1__000", "_1", "1_", "+_1", "-_1", "1_.0", "1._0",
            "++1", "--1", "+-1", "-+1", "+", "-", "+ ", "- ", "", " ",
            ".", "+.", "-.", "e2", ".e2", "1e", "1e+", "1e-", "1 e2", "1e 2", "1. 2",
            "0x", "0b", "0x_1", "0x1_", "0b_1", "0b1_", "0x10 ", "0b10 ", "-0x10", "+0x10",
            "\u000142", "\u00A042", "12a", "0e32768", "1e-32769",
        )
        for (type in listOf(TINYINT, SMALLINT, INTEGER, BIGINT)) {
            for (bad in unicodeAndMalformed) {
                assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(type, bad) }
                    .`as`("%s must reject %s", type, bad)
                    .isInstanceOf(NumberFormatException::class.java)
            }
            for ((raw, expected) in listOf(
                "0" to 0L, "-0" to 0L, "+0" to 0L, "42" to 42L, "+42" to 42L, "-42" to -42L,
                "0042" to 42L, "+0042" to 42L, "-0042" to -42L, "1_2_3" to 123L,
                " 42 " to 42L, "\t42\n" to 42L,
                "1e2" to 100L, "1E2" to 100L, "1e+2" to 100L, "1e0_2" to 100L,
                "12.4" to 12L, "12.5" to 13L, "-12.4" to -12L, "-12.5" to -13L,
                ".5" to 1L, "-.5" to -1L, ".4" to 0L, "-.4" to 0L, "12." to 12L,
                "1.25e1" to 13L, "-1.25e1" to -13L, "15e-1" to 2L, "-15e-1" to -2L,
                "15.9e-1" to 2L, "14.9e-1" to 1L, "1.10" to 1L, "1.05" to 1L, "1.50" to 2L,
                "0e32767" to 0L, "1e-32768" to 0L,
                "0x10" to 16L, "0x1_0" to 16L, " 0x10" to 16L, "0b10_10" to 10L, " 0b1010" to 10L,
            )) {
                assertThat(DucklakePartitionValueParser.parseIdentity(type, raw))
                    .`as`("%s %s", type, raw)
                    .isEqualTo(expected)
            }
        }

        // Exact width bounds and rounding overflow on all signed widths.
        assertThat(DucklakePartitionValueParser.parseIdentity(TINYINT, "-128.4")).isEqualTo(-128L)
        assertThat(DucklakePartitionValueParser.parseIdentity(TINYINT, "127.4")).isEqualTo(127L)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(TINYINT, "127.5") }
            .isInstanceOf(NumberFormatException::class.java)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(TINYINT, "-128.5") }
            .isInstanceOf(NumberFormatException::class.java)
        assertThat(DucklakePartitionValueParser.parseIdentity(SMALLINT, "-1_000")).isEqualTo(-1000L)
        assertThat(DucklakePartitionValueParser.parseIdentity(SMALLINT, "32767.4")).isEqualTo(32767L)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(SMALLINT, "32767.5") }
            .isInstanceOf(NumberFormatException::class.java)
        assertThat(DucklakePartitionValueParser.parseIdentity(INTEGER, "+1_000")).isEqualTo(1000L)
        assertThat(DucklakePartitionValueParser.parseIdentity(INTEGER, "-2147483648.4")).isEqualTo(-2147483648L)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(INTEGER, "2147483647.5") }
            .isInstanceOf(NumberFormatException::class.java)
        assertThat(DucklakePartitionValueParser.parseIdentity(BIGINT, "9_223_372_036_854_775_807"))
            .isEqualTo(Long.MAX_VALUE)
        assertThat(DucklakePartitionValueParser.parseIdentity(BIGINT, "-9.223372036854775808e18"))
            .isEqualTo(Long.MIN_VALUE)
        assertThat(DucklakePartitionValueParser.parseIdentity(BIGINT, "0.0000000000000000001e19"))
            .isEqualTo(1L)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(BIGINT, "9223372036854775807.5") }
            .isInstanceOf(NumberFormatException::class.java)
    }

    @Test
    fun decimalsEnforceAsciiGrammarAndDuckdbStoreWidthExponentSemantics() {
        val dec4 = DecimalType.createDecimalType(4, 2)
        val dec9 = DecimalType.createDecimalType(9, 2)
        val shortDec = DecimalType.createDecimalType(10, 2)
        val longDec = DecimalType.createDecimalType(30, 2)

        val unicodeAndMalformed = listOf(
            "٤٢.٥", "４２.５", "４２", "٤٢", "१२.५",
            "1__000.00", "_1.00", "1_.00", "1._0", "1.0_", "1e_2", "1e2_", "1_e2",
            "++1.0", "--1.0", "+-1.0", "-+1.0", ".", "+.", "-.", "e1", "1e", "1e+", "", " ",
            "\u000112.50", "\u00A012.50", "1d", "1f", "0x1.0p0", "0x10", "0b10", "inf", "nan",
            "0e32768", "1e-32769",
        )
        for (type in listOf(dec4, dec9, shortDec, longDec)) {
            for (bad in unicodeAndMalformed) {
                assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(type, bad) }
                    .`as`("%s must reject %s", type, bad)
                    .isInstanceOf(NumberFormatException::class.java)
            }
        }

        // DuckDB physical decimal store-width cutoffs & rounding semantics.
        assertThat(DucklakePartitionValueParser.parseIdentity(dec4, "0.0001e4")).isEqualTo(100L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec4, "0.00001e5")).isEqualTo(0L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec4, "1.2345e1")).isEqualTo(1234L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec9, "0.000000001e9")).isEqualTo(100L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec9, "0.0000000001e10")).isEqualTo(0L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec9, "1.2345e1")).isEqualTo(1235L)

        // Sol's (a) and (b) on DECIMAL(10, 2).
        assertThat(DucklakePartitionValueParser.parseIdentity(shortDec, "0.0000000000000000001e1_9")).isEqualTo(0L)
        assertThat(DucklakePartitionValueParser.parseIdentity(shortDec, "0.000000000000000001e1_8")).isEqualTo(100L)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(shortDec, "9_999_999_999e-2") }
            .isInstanceOf(ArithmeticException::class.java)
        assertThat(DucklakePartitionValueParser.parseIdentity(shortDec, "9.999999999e7")).isEqualTo(9999999999L)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(shortDec, "9.9999999999e7") }
            .isInstanceOf(ArithmeticException::class.java)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(shortDec, "0.123456789e9") }
            .isInstanceOf(ArithmeticException::class.java)
        assertThat(DucklakePartitionValueParser.parseIdentity(shortDec, "0.0123456789e9")).isEqualTo(1234567890L)
        assertThat(DucklakePartitionValueParser.parseIdentity(shortDec, "0e32767")).isEqualTo(0L)
        assertThat(DucklakePartitionValueParser.parseIdentity(shortDec, "1e-32768")).isEqualTo(0L)

        // DECIMAL(2, 2): width == scale edge case.
        val dec2 = DecimalType.createDecimalType(2, 2)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec2, "0.050e1")).isEqualTo(50L)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(dec2, "0.05e1") }
            .isInstanceOf(ArithmeticException::class.java)

        // Long DECIMAL(30, 2): 38-digit store cap and wide values.
        assertThat(DucklakePartitionValueParser.parseIdentity(longDec, "0.0000000000000000001e19"))
            .isEqualTo(Int128.valueOf(100L))
        assertThat(DucklakePartitionValueParser.parseIdentity(longDec, "0.${"0".repeat(38)}1e39"))
            .isEqualTo(Int128.valueOf(0L))
        assertThat(DucklakePartitionValueParser.parseIdentity(longDec, "9_999_999_999e-2"))
            .isEqualTo(Int128.valueOf(9999999999L))
        assertThat(DucklakePartitionValueParser.parseIdentity(longDec, "1e1_2"))
            .isEqualTo(Int128.valueOf(100_000_000_000_000L))
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(shortDec, "100000000.00") }
            .isInstanceOf(ArithmeticException::class.java)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(shortDec, "1e100000000") }
            .isInstanceOf(NumberFormatException::class.java)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(longDec, "1e100000000") }
            .isInstanceOf(NumberFormatException::class.java)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(longDec, "1e-100000000") }
            .isInstanceOf(NumberFormatException::class.java)
    }

    @Test
    fun differentialCheckAgainstLiveDuckdbCastMatchesOnAllIntegerAndDecimalEdgeCases() {
        val inputs = listOf(
            "0", "-0", "+0", "42", "+42", "-42", "0042", "1_000", "-1_000", " 42 ", "\t42\n",
            "1e2", "1E2", "1e+2", "1e0", "1e-0", "1e-1", "1e0_2", "1e+0_2", "1000e-0_2",
            "5e-1", "15e-1", "-15e-1", "25e-1", "-25e-1", "15.9e-1", "14.9e-1", "1.5e-1", "0.5e-1",
            "12.4", "12.5", "12.6", "-12.4", "-12.5", "-12.6", "12.", ".5", "-.5", ".4", "-.4",
            "1.10", "1.05", "1.50", "1.25e2", "1.25e1", "-1.25e1", "1.235e2", "-1.235e2",
            "1.5_0", "1_2.5", "1.e2", ".5e2", "-.5e2", "+.5e2",
            "0.0001e4", "0.00001e5", "0.000000001e9", "0.0000000001e10",
            "0.000000000000000001e1_8", "0.0000000000000000001e1_9",
            "0.0000000000000000005e18", "0.000000000000000005e15", "0.000000000000000005e14",
            "0.${"0".repeat(37)}1e38", "0.${"0".repeat(38)}1e39",
            "1.234", "1.235", "1.225", "-1.234", "-1.235", "-1.225",
            "1.2345e0", "1.235e0", "1.2345e1", "1.2355e1",
            "1.25e-1", "1.255e-1", "1.249e-1", "-1.25e-1", "0.05e-1", "0.05e-2", "-0.05e-1", "-0.05e-2",
            "0.05e1", "0.050e1", "0.005e2", "0.994", "0.995", "-0.995",
            "99.994", "99.995", "-99.995", "12345e-3", "9_999_999_999e-2",
            "99999999.994", "99999999.995", "-99999999.995",
            "9.999999999e7", "9.9999999999e7", "0.123456789e9", "0.0123456789e9",
            "12.345e6", "12.345e7", "9".repeat(38), "-" + "9".repeat(38),
            "9".repeat(38) + ".4", "9".repeat(38) + ".5", "-" + "9".repeat(38) + ".5",
            "127.4", "127.5", "-128.4", "-128.5",
            "2147483647.4", "2147483647.5", "-2147483648.4", "-2147483648.5",
            "9.223372036854775807e18", "-9.223372036854775808e18",
            "9223372036854775807.4", "9223372036854775807.5", "-9223372036854775808.5",
            "922337203685477580e1", "922337203685477581e1", "-922337203685477580e1", "-922337203685477581e1",
            "9.2233720368547758074e18", "9.2233720368547758075e18", "-9.2233720368547758084e18", "-9.2233720368547758085e18",
            "12345678901234567890e-2",
            "00000000000000000000000123.45", "-00000000000000000000000123.45",
            "-0.0000000000000000001e1_9", "-0e32767", "-0.0", "-0.004", "-0.005",
            "1.49999999999999999999999999", "1.50000000000000000000000000",
            "-1.2345e1", "1.2344e1", "-1.2344e1", "0.9999e1", "-0.9999e1", "9.9999e0", "-9.9999e0",
            "-125e-2", "-5e-3", "-4e-3", "-50e-4", "-55e-4", "-1.255e-1", "-1.249e-1",
            "9999999999999999.99", "9999999999999999.994", "9999999999999999.995", "-9999999999999999.995",
            "99999999999999999.99", "99999999999999999.994", "99999999999999999.995", "-99999999999999999.995",
            "0.99999999994", "0.99999999995", "-0.99999999995",
            "0.00000000000000000005e19", "15.5e-1", "-15.5e-1", "14.5e-1", "-14.5e-1",
            "0.${"0".repeat(38)}5e38", "0.${"0".repeat(38)}4e38", "-0.${"0".repeat(38)}5e38",
            "0.${"0".repeat(38)}1e39", "1${"0".repeat(38)}e-1", "-1${"0".repeat(38)}e-1",
            "170141183460469231731687303715884105727", "170141183460469231731687303715884105728",
            "170141183460469231731687303715884105727.4", "170141183460469231731687303715884105727.5",
            "-170141183460469231731687303715884105728", "-170141183460469231731687303715884105729",
            "-170141183460469231731687303715884105728.4", "-170141183460469231731687303715884105728.5",
            "170141183460469231731687303715884105727e-1", "-170141183460469231731687303715884105728e-1",
            "170141183460469231731687303715884105727e-38", "170141183460469231731687303715884105727e-39",
            "0.1${"0".repeat(38)}", "0.2${"0".repeat(38)}", "0.${"9".repeat(39)}",
            "1e37", "1e38", "2e38", "1e39", "1e-38", "1e-39",
            "0x7fffffffffffffffffffffffffffffff", "0x80000000000000000000000000000000",
            "-000", " -0", "-0 ", "-0.0", "-0.4", "-0.5", "-0e0", "-0_0",
            "255", "255.4", "255.5", "256", "0xff", "0x100",
            "65535", "65535.4", "65535.5", "65536", "0xffff", "0x10000",
            "4294967295", "4294967295.4", "4294967295.5", "4294967296", "0xffffffff", "0x100000000",
            "9223372036854775808", "1e19", "2e19",
            "18446744073709551615", "18446744073709551615.4", "18446744073709551615.5", "18446744073709551616",
            "1.8446744073709551615e19", "1.8446744073709551616e19",
            "1.84467440737095516154e19", "1.84467440737095516155e19",
            "0.00000000000000000001e20", "0xffffffffffffffff", "0x10000000000000000",
            "0e32767", "0e32768", "1e-32768", "-1e-32768", "1e-32769", "1e32767",
            "0x10", "0x1_0", " 0x10", "0x10 ", "0b1010", "0b10_10", " 0b1010", "0b1010 ", "-0x10", "+0x10",
            "４２", "٤٢", "٤٢.٥", "４２.٥", "1__0", "_1", "1_", "1_.0", "1._0", "1e_2", "1e2_",
            "+ 1", "- 1", "1 e2", "1e 2", ".", "+.", "-.", ".e2", "1e", "1e+", "", " ",
        )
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
                verifyDifferentialType(conn, trinoType, duckType, inputs)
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
        val sol = "0.${"0".repeat(38)}5e38"
        assertThat(DucklakePartitionValueParser.parseIdentity(dec38, sol, "int128")).isEqualTo(Int128.valueOf(1L))
        assertThat(DucklakePartitionValueParser.parseIdentity(dec38, sol, "decimal(38,0)")).isEqualTo(Int128.valueOf(0L))
        assertThat(DucklakePartitionValueParser.parseIdentity(dec38, sol)).isEqualTo(Int128.valueOf(0L))

        assertThat(DucklakePartitionValueParser.parseIdentity(dec38, "0x1_0", "int128")).isEqualTo(Int128.valueOf(16L))
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(dec38, "0x1_0", "decimal(38,0)") }
            .isInstanceOf(NumberFormatException::class.java)

        val tenTo38Shift = "1${"0".repeat(38)}e-1"
        assertThat(DucklakePartitionValueParser.parseIdentity(dec38, tenTo38Shift, "int128"))
            .isEqualTo(Int128.valueOf(java.math.BigInteger.TEN.pow(37)))
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(dec38, tenTo38Shift, "decimal(38,0)") }
            .isInstanceOf(ArithmeticException::class.java)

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
                    DucklakeDuckdbNumericParser.parseInt128(raw).toString()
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
