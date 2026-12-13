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

    // DuckDB-compatible decimal/exponent floating literal grammar (used by REAL and DOUBLE):
    // supports single underscores strictly between ASCII digits in integer, fractional, and
    // exponent parts (e.g. 1_000.0, 1e1_2), while rejecting Unicode digits, Java-only trailing
    // 'd'/'f' suffixes, hex '0x...p...' floats, and invalid underscore placements.
    private val DECIMAL_FLOAT_PATTERN = Regex(
        "^[+-]?(?:[0-9](?:_?[0-9])*(?:\\.(?:[0-9](?:_?[0-9])*)?)?|\\.[0-9](?:_?[0-9])*)(?:[eE][+-]?[0-9](?:_?[0-9])*)?$",
    )

    // DuckDB / C99 NaN literal grammar including optional `[0-9A-Za-z_]*` payload (e.g. `nan(foo)`,
    // `nan()`). Infinity does not accept a parenthesized payload.
    private val NAN_LITERAL_PATTERN = Regex("^[+-]?[nN][aA][nN](?:\\([0-9A-Za-z_]*\\))?$")

    private fun normalizeTrimmedFloatNumber(trimmed: String, rawValue: String, typeName: String): String {
        if (!DECIMAL_FLOAT_PATTERN.matches(trimmed)) {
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
        if (NAN_LITERAL_PATTERN.matches(trimmed)) {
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

    // Boolean.parseBoolean maps unrecognized text to false. Match the catalog's true/false
    // and 1/0 encodings; other values must retain pruning candidates or fail projection.
    private fun parseBoolean(value: String): Boolean {
        return when {
            value.equals("true", ignoreCase = true) || value == "1" -> true
            value.equals("false", ignoreCase = true) || value == "0" -> false
            else -> throw IllegalArgumentException("Invalid boolean partition value: $value")
        }
    }
}
