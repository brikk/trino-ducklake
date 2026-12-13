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
    fun booleanAcceptsTrueFalseCaseInsensitive() {
        assertThat(DucklakePartitionValueParser.parseIdentity(BOOLEAN, "true")).isEqualTo(true)
        assertThat(DucklakePartitionValueParser.parseIdentity(BOOLEAN, "TRUE")).isEqualTo(true)
        assertThat(DucklakePartitionValueParser.parseIdentity(BOOLEAN, "False")).isEqualTo(false)
    }

    @Test
    fun booleanRejectsUnrecognizedEncoding() {
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(BOOLEAN, "yes") }
            .isInstanceOf(IllegalArgumentException::class.java)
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
    fun decimalScaleMismatchThrows() {
        assertThatThrownBy {
            DucklakePartitionValueParser.parseIdentity(DecimalType.createDecimalType(10, 2), "1.234")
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
        }.isInstanceOf(IllegalArgumentException::class.java)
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
    fun signedIntegersEnforceAsciiGrammarAndUnderscorePlacement() {
        val unicodeAndMalformed = listOf(
            "４２", "٤٢", "१२", "+４２", "-٤٢",
            "1__000", "_1", "1_", "+_1", "-_1",
            "++1", "--1", "+-1", "-+1", "+", "-", "", " ",
            "\u000142", "\u00A042", "12.5", "1e2", "12a",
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
            )) {
                assertThat(DucklakePartitionValueParser.parseIdentity(type, raw))
                    .`as`("%s %s", type, raw)
                    .isEqualTo(expected)
            }
        }

        // Exact width bounds and underscore thousands on wider signed widths.
        assertThat(DucklakePartitionValueParser.parseIdentity(TINYINT, "-128")).isEqualTo(-128L)
        assertThat(DucklakePartitionValueParser.parseIdentity(TINYINT, "127")).isEqualTo(127L)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(TINYINT, "128") }
            .isInstanceOf(NumberFormatException::class.java)
        assertThat(DucklakePartitionValueParser.parseIdentity(SMALLINT, "-1_000")).isEqualTo(-1000L)
        assertThat(DucklakePartitionValueParser.parseIdentity(SMALLINT, "32767")).isEqualTo(32767L)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(SMALLINT, "32768") }
            .isInstanceOf(NumberFormatException::class.java)
        assertThat(DucklakePartitionValueParser.parseIdentity(INTEGER, "+1_000")).isEqualTo(1000L)
        assertThat(DucklakePartitionValueParser.parseIdentity(INTEGER, "-2147483648")).isEqualTo(-2147483648L)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(INTEGER, "2147483648") }
            .isInstanceOf(NumberFormatException::class.java)
        assertThat(DucklakePartitionValueParser.parseIdentity(BIGINT, "9_223_372_036_854_775_807"))
            .isEqualTo(Long.MAX_VALUE)
        assertThat(DucklakePartitionValueParser.parseIdentity(BIGINT, "-9223372036854775808"))
            .isEqualTo(Long.MIN_VALUE)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(BIGINT, "9223372036854775808") }
            .isInstanceOf(NumberFormatException::class.java)
    }

    @Test
    fun decimalsEnforceAsciiGrammarUnderscoresExponentsAndBounds() {
        val shortDec = DecimalType.createDecimalType(10, 2)
        val longDec = DecimalType.createDecimalType(30, 2)

        val unicodeAndMalformed = listOf(
            "٤٢.٥", "４２.５", "４２", "٤٢", "१२.५",
            "1__000.00", "_1.00", "1_.00", "1._0", "1.0_", "1e_2", "1e2_", "1_e2",
            "++1.0", "--1.0", "+-1.0", "-+1.0", ".", "+.", "-.", "e1", "1e", "1e+", "", " ",
            "\u000112.50", "\u00A012.50", "1d", "1f", "0x1.0p0", "inf", "nan",
        )
        for (type in listOf(shortDec, longDec)) {
            for (bad in unicodeAndMalformed) {
                assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(type, bad) }
                    .`as`("%s must reject %s", type, bad)
                    .isInstanceOf(NumberFormatException::class.java)
            }
        }

        val validShort = listOf(
            "0" to 0L, "-0" to 0L, "+0" to 0L, "0.00" to 0L, "-0.00" to 0L,
            "12" to 1200L, "12.5" to 1250L, "12.50" to 1250L, "12.500" to 1250L,
            "+12.50" to 1250L, "-12.50" to -1250L, ".5" to 50L, "5." to 500L,
            "1_000.50" to 100050L, "1_000.0_5" to 100005L, ".5_0" to 50L, "5_0." to 5000L,
            "1e2" to 10000L, "1.25e2" to 12500L, "125e-2" to 125L, "1.25E+2" to 12500L,
            "125_0e-2" to 1250L, " 12.50 " to 1250L, "\t12.50\n" to 1250L,
            "0e100000000" to 0L, "99999999.99" to 9999999999L, "-99999999.99" to -9999999999L,
        )
        for ((raw, expected) in validShort) {
            assertThat(DucklakePartitionValueParser.parseIdentity(shortDec, raw))
                .`as`("DECIMAL(10,2) %s", raw)
                .isEqualTo(expected)
            assertThat(DucklakePartitionValueParser.parseIdentity(longDec, raw))
                .`as`("DECIMAL(30,2) %s", raw)
                .isEqualTo(Int128.valueOf(expected))
        }

        // Long decimal exponent & 30-digit precision, plus overflow/huge-exponent rejection without OOM.
        assertThat(DucklakePartitionValueParser.parseIdentity(longDec, "1e1_2"))
            .isEqualTo(Int128.valueOf(100_000_000_000_000L))
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(shortDec, "100000000.00") }
            .isInstanceOf(ArithmeticException::class.java)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(shortDec, "1e100000000") }
            .isInstanceOf(ArithmeticException::class.java)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(longDec, "1e100000000") }
            .isInstanceOf(ArithmeticException::class.java)
        assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(longDec, "1e-100000000") }
            .isInstanceOf(ArithmeticException::class.java)
    }
}
