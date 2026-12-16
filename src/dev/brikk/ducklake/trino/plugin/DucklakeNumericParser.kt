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

import io.trino.spi.type.DecimalType
import io.trino.spi.type.Decimals
import io.trino.spi.type.Int128
import java.math.BigDecimal
import java.math.BigInteger
import java.math.RoundingMode
import java.util.Locale

/** Shared base-10 literal grammar for partition values and column defaults. */
internal object DucklakeNumericParser {
    private val integer = Regex("[+-]?[0-9]+")
    private val decimal = Regex("""[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)""")

    fun isAsciiSpace(c: Char): Boolean = c == ' ' || c in '\t'..'\r'

    fun isAsciiDigit(c: Char): Boolean = c in '0'..'9'

    fun parseSignedInteger(value: String, minValue: Long, maxValue: Long, typeName: String): Long =
        value.trim(::isAsciiSpace).takeIf(integer::matches)?.toLongOrNull()?.takeIf { it in minValue..maxValue }
            ?: throw NumberFormatException("Invalid $typeName partition value: $value")

    fun tryParseUnsignedCanonical(catalogColumnType: String?, value: String): String? {
        val max = when (catalogColumnType?.trim()?.lowercase(Locale.ROOT)) {
            "uint8" -> UByte.MAX_VALUE.toULong()
            "uint16" -> UShort.MAX_VALUE.toULong()
            "uint32" -> UInt.MAX_VALUE.toULong()
            "uint64" -> ULong.MAX_VALUE
            else -> return null
        }
        val text = value.trimStart(::isAsciiSpace)
        // DuckDB accepts a minus only when followed exclusively by zeros, without trailing spaces.
        if (text.startsWith('-')) {
            return if (text.length > 1 && text.drop(1).all { it == '0' }) "0" else null
        }
        return text.trimEnd(::isAsciiSpace).takeIf(integer::matches)?.toULongOrNull()?.takeIf { it <= max }?.toString()
    }

    fun parseUnsignedAsTrinoValue(catalogColumnType: String, value: String): Any {
        val normalized = catalogColumnType.trim().lowercase(Locale.ROOT)
        val parsed = tryParseUnsignedCanonical(normalized, value)
            ?: throw NumberFormatException("Invalid $normalized partition value: $value")
        return if (normalized == "uint64") Int128.valueOf(parsed) else parsed.toLong()
    }

    fun parseInt128(value: String): BigInteger {
        val text = value.trim(::isAsciiSpace)
        if (!integer.matches(text)) {
            throw NumberFormatException("Invalid int128 partition value: $value")
        }
        val parsed = BigInteger(text)
        if (parsed.bitLength() > 127) {
            throw ArithmeticException("int128 partition value '$value' overflows HUGEINT")
        }
        return parsed
    }

    fun parseInt128AsDecimal38(value: String): Int128 {
        val parsed = parseInt128(value)
        if (Decimals.overflows(parsed, 38)) {
            throw ArithmeticException("int128 partition value '$value' overflows Trino DECIMAL(38, 0)")
        }
        return Int128.valueOf(parsed)
    }

    fun parseDecimal(type: DecimalType, value: String): Any {
        val text = value.trim(::isAsciiSpace)
        if (!decimal.matches(text)) {
            throw NumberFormatException("Invalid ${type.displayName} partition value: $value")
        }
        val rounded = BigDecimal(text).setScale(type.scale, RoundingMode.HALF_UP)
        if (rounded.precision() > type.precision) {
            throw ArithmeticException("Decimal partition value '$value' overflows $type")
        }
        val unscaled = rounded.unscaledValue()
        return if (type.isShort) unscaled.longValueExact() else Int128.valueOf(unscaled)
    }
}
