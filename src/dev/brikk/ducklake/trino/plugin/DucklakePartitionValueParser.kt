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

import io.airlift.slice.Slices
import io.trino.spi.type.Type
import io.trino.spi.type.VarcharType

import java.util.Locale

import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.VarcharType.VARCHAR

/**
 * Parses the string-encoded partition values stored in
 * `ducklake_file_partition_value.partition_value` into Trino native values.
 * Shared by the split manager's partition-pruning path (compares the parsed value
 * against the query's pushdown domain) and the page source provider's
 * partition-column projection (constants the parsed value across the file).
 *
 * Encoding contract is the DuckLake 1.0 calendar form for temporals
 * (handled by `DucklakeTemporalPartitionMatcher`); this helper covers
 * identity-transform value parsing only.
 */
object DucklakePartitionValueParser
{
    fun parseIdentity(
        type: Type,
        value: String,
        catalogColumnType: String? = null,
        requireExplicitTimeZone: Boolean = false,
    ): Any
    {
        if (catalogColumnType != null && isNarrowUnsignedCatalogType(catalogColumnType)) {
            return DucklakeDuckdbNumericParser.parseUnsignedAsTrinoValue(catalogColumnType, value)
        }
        return when {
            type == VARCHAR || type is VarcharType -> Slices.utf8Slice(value)
            type == BIGINT -> DucklakeDuckdbNumericParser.parseSignedInteger(
                value, Long.MIN_VALUE, Long.MAX_VALUE, "BIGINT")
            type == INTEGER -> DucklakeDuckdbNumericParser.parseSignedInteger(
                value, Int.MIN_VALUE.toLong(), Int.MAX_VALUE.toLong(), "INTEGER")
            type == SMALLINT -> DucklakeDuckdbNumericParser.parseSignedInteger(
                value, Short.MIN_VALUE.toLong(), Short.MAX_VALUE.toLong(), "SMALLINT")
            type == TINYINT -> DucklakeDuckdbNumericParser.parseSignedInteger(
                value, Byte.MIN_VALUE.toLong(), Byte.MAX_VALUE.toLong(), "TINYINT")
            type == DOUBLE -> parseDouble(value)
            type == REAL -> parseReal(value)
            type == DATE -> parseDate(value)
            type == BOOLEAN -> parseBoolean(value)
            else -> parseWideType(type, value, catalogColumnType, requireExplicitTimeZone)
        }
    }

    private fun isNarrowUnsignedCatalogType(catalogColumnType: String): Boolean =
        when (catalogColumnType.trim().lowercase(Locale.ROOT)) {
            "uint8", "uint16", "uint32", "uint64" -> true
            else -> false
        }

    private fun parseWideType(
        type: Type,
        value: String,
        catalogColumnType: String?,
        requireExplicitTimeZone: Boolean,
    ): Any =
        when (type) {
            is DecimalType -> if (DucklakeHivePartitionCodec.isCatalogInt128Type(catalogColumnType)) {
                DucklakeDuckdbNumericParser.parseInt128AsDecimal38(value)
            } else {
                parseDecimal(type, value)
            }
            is TimestampType -> DucklakeDuckdbTemporalParser.parseTimestamp(type, value)
            is TimestampWithTimeZoneType ->
                DucklakeDuckdbTemporalParser.parseTimestampWithTimeZone(type, value, requireExplicitTimeZone)
            else -> throw IllegalArgumentException("Unsupported partition value type: $type")
        }

    // Stack-safe O(N) iterative validator for DuckDB's decimal/exponent floating literal grammar
    // (used by REAL and DOUBLE): supports single underscores strictly between ASCII digits in
    // integer, fractional, and exponent parts (e.g. 1_000.0, 1e1_2), while rejecting Unicode
    // digits, Java-only trailing 'd'/'f' suffixes, hex '0x...p...' floats, and invalid underscore
    // placements without recursing in java.util.regex.Pattern on long inputs.
    private fun isValidDecimalFloatLiteral(trimmed: String): Boolean {
        val len = trimmed.length
        if (len == 0) {
            return false
        }
        var idx = if (trimmed[0] == '+' || trimmed[0] == '-') 1 else 0
        var hasIntDigits = false
        if (idx < len && trimmed[idx] in '0'..'9') {
            hasIntDigits = true
            idx = scanDigitsWithSingleUnderscores(trimmed, idx)
            if (idx < 0) {
                return false
            }
        }
        var hasFracDigits = false
        if (idx < len && trimmed[idx] == '.') {
            idx++
            if (idx < len && trimmed[idx] in '0'..'9') {
                hasFracDigits = true
                idx = scanDigitsWithSingleUnderscores(trimmed, idx)
                if (idx < 0) {
                    return false
                }
            }
            else if (idx < len && trimmed[idx] == '_') {
                return false
            }
        }
        if (!hasIntDigits && !hasFracDigits) {
            return false
        }
        if (idx < len && (trimmed[idx] == 'e' || trimmed[idx] == 'E')) {
            idx++
            if (idx < len && (trimmed[idx] == '+' || trimmed[idx] == '-')) {
                idx++
            }
            idx = scanDigitsWithSingleUnderscores(trimmed, idx)
            if (idx < 0) {
                return false
            }
        }
        return idx == len
    }

    private fun scanDigitsWithSingleUnderscores(text: String, start: Int): Int {
        val len = text.length
        if (start >= len || text[start] !in '0'..'9') {
            return -1
        }
        var idx = start + 1
        while (idx < len) {
            val c = text[idx]
            if (c in '0'..'9') {
                idx++
            }
            else if (c == '_') {
                if (idx + 1 >= len || text[idx + 1] !in '0'..'9') {
                    return -1
                }
                idx += 2
            }
            else {
                break
            }
        }
        return idx
    }

    // Stack-safe iterative matcher for DuckDB / C99 NaN literal grammar including optional
    // `[0-9A-Za-z_]*` payload (e.g. `nan(foo)`, `nan()`).
    private fun isValidNanLiteral(trimmed: String): Boolean {
        val len = trimmed.length
        var idx = if (len > 0 && (trimmed[0] == '+' || trimmed[0] == '-')) 1 else 0
        if (idx + 3 > len || !trimmed.regionMatches(idx, "nan", 0, 3, ignoreCase = true)) {
            return false
        }
        idx += 3
        if (idx == len) {
            return true
        }
        if (trimmed[idx] != '(' || trimmed[len - 1] != ')') {
            return false
        }
        for (i in (idx + 1) until (len - 1)) {
            val c = trimmed[i]
            val validPayloadChar = c in '0'..'9' || c in 'A'..'Z' || c in 'a'..'z' || c == '_'
            if (!validPayloadChar) {
                return false
            }
        }
        return true
    }

    private fun normalizeTrimmedFloatNumber(trimmed: String, rawValue: String, typeName: String): String {
        if (!isValidDecimalFloatLiteral(trimmed)) {
            throw NumberFormatException("Invalid $typeName partition value: $rawValue")
        }
        return stripDigitUnderscores(trimmed)
    }

    private fun parseDouble(value: String): Double {
        val trimmed = trimAsciiSpace(value)
        parseNonFiniteDouble(trimmed)?.let { return it }
        return java.lang.Double.parseDouble(normalizeTrimmedFloatNumber(trimmed, value, "DOUBLE"))
    }

    private fun parseReal(value: String): Long {
        val trimmed = trimAsciiSpace(value)
        val parsed = parseNonFiniteDouble(trimmed)?.toFloat()
            ?: java.lang.Float.parseFloat(normalizeTrimmedFloatNumber(trimmed, value, "REAL"))
        return java.lang.Float.floatToIntBits(parsed).toLong()
    }

    private fun stripDigitUnderscores(trimmed: String): String =
        if ('_' in trimmed) trimmed.replace("_", "") else trimmed

    private fun parseNonFiniteDouble(trimmed: String): Double? {
        if (isValidNanLiteral(trimmed)) {
            return Double.NaN
        }
        return when (trimmed.lowercase(Locale.ROOT)) {
            "inf", "+inf", "infinity", "+infinity" -> Double.POSITIVE_INFINITY
            "-inf", "-infinity" -> Double.NEGATIVE_INFINITY
            else -> null
        }
    }

    private fun trimAsciiSpace(value: String): String =
        value.trim { DucklakeDuckdbNumericParser.isAsciiSpace(it) }

    private fun parseDate(value: String): Long =
        DucklakeDuckdbTemporalParser.parseDate(value)

    private fun parseDecimal(type: DecimalType, value: String): Any =
        DucklakeDuckdbNumericParser.parseDecimal(type, value)

    /**
     * DuckDB 2.0.1-compatible ASCII-only `BOOLEAN` parser mirroring `TryCastToBoolean::Operation`
     * (`src/common/operator/cast_operators.cpp`):
     *  - Accepts ONLY exact unpadded ASCII tokens (no leading/trailing whitespace, no Unicode case
     *    folding or lookalikes such as Latin small letter long s `ſ` in `falſe` / `yeſ`):
     *    - `true`: `"1"`, `"t"`, `"y"`, `"yes"`, `"true"` (ASCII case-insensitive)
     *    - `false`: `"0"`, `"f"`, `"n"`, `"no"`, `"false"` (ASCII case-insensitive)
     *  - Rejects `"on"`/`"off"`, prefix forms (`"tr"`, `"tru"`, `"fa"`, `"fal"`, `"fals"`, `"ye"`),
     *    multi-digit numerics (`"01"`, `"00"`, `"+1"`, `"-0"`), padded strings (`" true "`,
     *    `"\ttrue"`), and any non-ASCII characters.
     */
    private fun parseBoolean(value: String): Boolean {
        val parsed: Boolean? = when (value.length) {
            1 -> when (value[0]) {
                '1', 't', 'T', 'y', 'Y' -> true
                '0', 'f', 'F', 'n', 'N' -> false
                else -> null
            }
            2 -> if (equalsAsciiIgnoreCase(value, "no")) false else null
            3 -> if (equalsAsciiIgnoreCase(value, "yes")) true else null
            4 -> if (equalsAsciiIgnoreCase(value, "true")) true else null
            5 -> if (equalsAsciiIgnoreCase(value, "false")) false else null
            else -> null
        }
        return parsed ?: throw IllegalArgumentException("Invalid boolean partition value: $value")
    }

    internal fun equalsAsciiIgnoreCase(value: String, lowerAsciiTarget: String): Boolean {
        if (value.length != lowerAsciiTarget.length) {
            return false
        }
        for (i in value.indices) {
            val c = value[i]
            val lower = if (c in 'A'..'Z') (c.code + 32).toChar() else c
            if (lower != lowerAsciiTarget[i]) {
                return false
            }
        }
        return true
    }
}
