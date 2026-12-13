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

import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.Int128
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.LongTimestampWithTimeZone
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.TimeZoneKey.UTC_KEY
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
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
}
