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

import java.math.BigDecimal
import java.math.RoundingMode
import java.time.LocalDate
import java.util.Locale

import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.Decimals
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.Int128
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
    fun parseIdentity(type: Type, value: String): Any
    {
        return when {
            type == VARCHAR || type is VarcharType -> Slices.utf8Slice(value)
            type == BIGINT -> java.lang.Long.parseLong(normalizeSignedInteger(value, "BIGINT"))
            type == INTEGER -> Integer.parseInt(normalizeSignedInteger(value, "INTEGER")).toLong()
            type == SMALLINT -> java.lang.Short.parseShort(normalizeSignedInteger(value, "SMALLINT")).toLong()
            type == TINYINT -> java.lang.Byte.parseByte(normalizeSignedInteger(value, "TINYINT")).toLong()
            type == DOUBLE -> parseDouble(value)
            type == REAL -> parseReal(value)
            type == DATE -> parseDate(value)
            type == BOOLEAN -> parseBoolean(value)
            else -> parseWideType(type, value)
        }
    }

    private fun parseWideType(type: Type, value: String): Any =
        when (type) {
            is DecimalType -> parseDecimal(type, value)
            is TimestampType -> DucklakeTimestampValues.timestamp(value, type)
            is TimestampWithTimeZoneType -> DucklakeTimestampValues.timestampWithTimeZone(value, type)
            else -> throw IllegalArgumentException("Unsupported partition value type: $type")
        }

    // Shared DuckDB-compatible ASCII signed integer literal grammar: optional +/- and single
    // underscores strictly between ASCII digits (rejects Unicode digits like fullwidth '４２'
    // or Arabic-Indic '٤٢', which Java's Integer/Long.parse* accept but DuckDB rejects).
    private val SIGNED_INTEGER_PATTERN = Regex("^[+-]?[0-9](?:_?[0-9])*$")

    // Shared DuckDB-compatible ASCII decimal/exponent numeric grammar (used by REAL, DOUBLE, and
    // DECIMAL): supports single underscores strictly between ASCII digits in integer, fractional,
    // and exponent parts (e.g. 1_000.50, 1e1_2), while rejecting Unicode digits (e.g. '٤٢.٥'),
    // Java-only 'd'/'f' suffixes, hex '0x...p...' floats, and invalid underscore placements.
    private val DECIMAL_NUMBER_PATTERN = Regex(
        "^[+-]?(?:[0-9](?:_?[0-9])*(?:\\.(?:[0-9](?:_?[0-9])*)?)?|\\.[0-9](?:_?[0-9])*)(?:[eE][+-]?[0-9](?:_?[0-9])*)?$",
    )

    // DuckDB / C99 NaN literal grammar including optional `[0-9A-Za-z_]*` payload (e.g. `nan(foo)`,
    // `nan()`). Infinity does not accept a parenthesized payload.
    private val NAN_LITERAL_PATTERN = Regex("^[+-]?[nN][aA][nN](?:\\([0-9A-Za-z_]*\\))?$")

    private fun normalizeSignedInteger(value: String, typeName: String): String {
        val trimmed = trimAsciiSpace(value)
        if (!SIGNED_INTEGER_PATTERN.matches(trimmed)) {
            throw NumberFormatException("Invalid $typeName partition value: $value")
        }
        return stripDigitUnderscores(trimmed)
    }

    private fun normalizeTrimmedDecimalNumber(trimmed: String, rawValue: String, typeName: String): String {
        if (!DECIMAL_NUMBER_PATTERN.matches(trimmed)) {
            throw NumberFormatException("Invalid $typeName partition value: $rawValue")
        }
        return stripDigitUnderscores(trimmed)
    }

    private fun parseDouble(value: String): Double {
        val trimmed = trimAsciiSpace(value)
        parseNonFiniteDouble(trimmed)?.let { return it }
        return java.lang.Double.parseDouble(normalizeTrimmedDecimalNumber(trimmed, value, "DOUBLE"))
    }

    private fun parseReal(value: String): Long {
        val trimmed = trimAsciiSpace(value)
        val parsed = parseNonFiniteDouble(trimmed)?.toFloat()
            ?: java.lang.Float.parseFloat(normalizeTrimmedDecimalNumber(trimmed, value, "REAL"))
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
        value.trim { it == ' ' || it == '\t' || it == '\n' || it == '\r' || it == '\u000B' || it == '\u000C' }

    // Trino DATE stores epoch days in a signed 32-bit Int (DateType.writeLong uses toIntExact).
    private fun parseDate(value: String): Long =
        Math.toIntExact(LocalDate.parse(value).toEpochDay()).toLong()

    // Enforce DuckDB-compatible ASCII decimal grammar first, then check scale/precision before
    // expanding exponents (preventing OOM on huge exponents) and never round/truncate values.
    private fun parseDecimal(type: DecimalType, value: String): Any {
        val normalized = normalizeTrimmedDecimalNumber(trimAsciiSpace(value), value, type.displayName)
        val stripped = BigDecimal(normalized).stripTrailingZeros()
        if (stripped.signum() != 0) {
            val requiredDigits = stripped.precision().toLong() - stripped.scale().toLong() + type.scale.toLong()
            if (stripped.scale() > type.scale || requiredDigits > type.precision.toLong()) {
                throw ArithmeticException("Decimal partition value '$value' does not fit $type")
            }
        }
        val decimal: BigDecimal = stripped.setScale(type.scale, RoundingMode.UNNECESSARY)
        val unscaled = decimal.unscaledValue()
        if (Decimals.overflows(unscaled, type.precision)) {
            throw ArithmeticException("Decimal partition value '$value' overflows $type")
        }
        return if (type.isShort) {
            unscaled.longValueExact()
        } else {
            Int128.valueOf(unscaled)
        }
    }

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
