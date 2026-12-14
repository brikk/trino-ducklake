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

import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.databind.json.JsonMapper
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeColumnDefault
import dev.brikk.ducklake.catalog.DucklakeColumnDefaultKind
import io.airlift.slice.Slices
import io.trino.plugin.base.util.JsonTypeUtil
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DateTimeEncoding.unpackMillisUtc
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.Decimals
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.Int128
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.LongTimestampWithTimeZone
import io.trino.spi.type.MapType
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.RowType
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimeType
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.Type
import io.trino.spi.type.UuidType.UUID
import io.trino.spi.type.VarbinaryType.VARBINARY
import io.trino.spi.type.VarcharType
import java.math.BigDecimal
import java.math.BigInteger
import java.nio.charset.StandardCharsets
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.ZoneOffset
import java.util.HexFormat
import java.util.Locale

/**
 * Translates a column's current INSERT default metadata (`ducklake_column.default_value`,
 * `default_value_type`, `default_value_dialect`, exposed via [DucklakeColumn.currentDefault]) into
 * a Trino `ColumnMetadata.defaultValue` SQL literal string.
 *
 * Distinct from [DucklakeColumn.initialDefault] (historical pre-ADD projection).
 *
 * For unsupported expressions, unknown default kinds/dialects, degraded types, or values that
 * cannot be represented safely as a Trino literal, this returns a syntactically valid non-literal
 * Trino expression ([UNSUPPORTED_DEFAULT_FUNCTION]`('...')`) rather than `null`. That lets `SELECT`,
 * `DESCRIBE`, `SHOW COLUMNS`, `SHOW CREATE TABLE`, and `information_schema.columns` succeed while
 * guaranteeing Trino's `StatementAnalyzer.analyzeDefaultColumnValues` rejects `INSERT` and `MERGE`
 * loudly with `NOT_SUPPORTED` instead of silently inserting `NULL` or evaluating arbitrary SQL.
 */
internal object DucklakeCurrentDefaultTranslator {
    internal const val UNSUPPORTED_DEFAULT_FUNCTION: String = "ducklake_unsupported_default"

    private const val MAX_REASON_LENGTH = 96
    private const val MAX_EXACT_JSON_DECIMAL_PRECISION = 38
    private const val MIN_TRINO_LITERAL_YEAR = 1
    private const val MAX_TRINO_LITERAL_YEAR = 9999
    private const val MICROS_PER_SECOND = 1_000_000L
    private const val MILLIS_PER_SECOND = 1_000L
    private const val NANOS_PER_MICRO = 1_000
    private const val NANOS_PER_MILLI = 1_000_000
    private const val PICOS_PER_NANO = 1_000L
    private const val HEX_UPPER = true

    private val CANONICAL_UUID =
        Regex("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
    private val TIMESTAMPTZ_CAST_TARGETS = setOf(
        "TIMESTAMPTZ",
        "\"TIMESTAMPTZ\"",
        "TIMESTAMP WITH TIME ZONE",
        "TIMESTAMPTZ(6)",
    )
    private val JSON_CAST_TARGETS = setOf("JSON", "\"JSON\"")
    private val UPPER_HEX: HexFormat = if (HEX_UPPER) HexFormat.of().withUpperCase() else HexFormat.of()
    // Matches Trino 483's JsonTypeUtil.SORTED_MAPPER (sorted keys + BigDecimal floats + compact
    // Jackson serialization) with strict duplicate-key and trailing-token rejection so only JSON
    // text preserved byte-for-byte identically across DuckDB, Trino 483, and Trino 484 is emitted.
    private val JSON_CANONICAL_MAPPER: JsonMapper = JsonMapper.builder()
        .configure(JsonParser.Feature.STRICT_DUPLICATE_DETECTION, true)
        .configure(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, true)
        .configure(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS, true)
        .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true)
        .build()

    fun toTrinoDefault(column: DucklakeColumn, trinoType: Type): String? {
        val current = column.currentDefault()
        if (current.kind == DucklakeColumnDefaultKind.NONE) {
            return null
        }
        if (trinoType is RowType || trinoType is ArrayType || trinoType is MapType) {
            return unsupportedDefault("composite default for ${column.columnType}")
        }
        val catalogType = column.columnType.trim().lowercase(Locale.ROOT)
        return when (current.kind) {
            DucklakeColumnDefaultKind.NONE -> null
            DucklakeColumnDefaultKind.UNKNOWN ->
                unsupportedDefault("unknown default metadata type=${current.rawType ?: "null"}")
            DucklakeColumnDefaultKind.LITERAL -> translateLiteral(current, catalogType, trinoType)
            DucklakeColumnDefaultKind.EXPRESSION -> translateExpression(current, catalogType, trinoType)
        }
    }

    private fun translateLiteral(
        current: DucklakeColumnDefault,
        catalogType: String,
        trinoType: Type,
    ): String {
        if (!isSupportedDialect(current.dialect)) {
            return unsupportedDefault("unsupported default dialect ${current.dialect}")
        }
        val raw = current.literalValue() ?: return unsupportedDefault("missing literal default")
        return tryTranslateLiteral(raw, catalogType, trinoType)
            ?: unsupportedDefault("unsupported literal default for $catalogType")
    }

    private fun translateExpression(
        current: DucklakeColumnDefault,
        catalogType: String,
        trinoType: Type,
    ): String {
        val expression = current.expression() ?: return unsupportedDefault("missing expression default")
        if (!isSupportedDialect(current.dialect)) {
            return unsupportedDefault("unsupported expression dialect ${current.dialect}")
        }
        // 1. DuckDB encodes VARCHAR DEFAULT 'NULL' as default_value="'NULL'", default_value_type="expression"
        //    to distinguish it from the literal "NULL" no-default sentinel.
        if (catalogType == "varchar" && trinoType is VarcharType && expression.trim() == "'NULL'") {
            return "'NULL'"
        }
        // 2. DuckDB encodes TIMESTAMPTZ literal defaults as CAST('<ts>' AS TIMESTAMPTZ).
        //    Only accept forms with an explicit fixed UTC offset / UTC zone (never session-TZ-dependent).
        if (catalogType == "timestamptz" && trinoType is TimestampWithTimeZoneType) {
            val inner = extractCastStringLiteral(expression, TIMESTAMPTZ_CAST_TARGETS)
            if (inner != null) {
                formatTimestampWithTimeZone(trinoType, inner)?.let { return it }
            }
        }
        // 3. DuckDB encodes JSON literal defaults as CAST('<json>' AS "JSON").
        if (catalogType == "json" && DucklakeJsonSupport.isJson(trinoType)) {
            val inner = extractCastStringLiteral(expression, JSON_CAST_TARGETS)
            if (inner != null) {
                formatJson(inner)?.let { return it }
            }
        }
        return unsupportedDefault("expression: $expression")
    }

    @Suppress("TooGenericExceptionCaught")
    private fun tryTranslateLiteral(raw: String, catalogType: String, trinoType: Type): String? =
        try {
            when {
                catalogType == "boolean" && trinoType == BOOLEAN ->
                    if (DucklakePartitionValueParser.parseIdentity(BOOLEAN, raw) as Boolean) "true" else "false"
                catalogType == "int8" && trinoType == TINYINT ->
                    "TINYINT '${DucklakeDuckdbNumericParser.parseSignedInteger(raw, Byte.MIN_VALUE.toLong(), Byte.MAX_VALUE.toLong(), "TINYINT")}'"
                catalogType == "int16" && trinoType == SMALLINT ->
                    "SMALLINT '${DucklakeDuckdbNumericParser.parseSignedInteger(raw, Short.MIN_VALUE.toLong(), Short.MAX_VALUE.toLong(), "SMALLINT")}'"
                catalogType == "int32" && trinoType == INTEGER ->
                    "INTEGER '${DucklakeDuckdbNumericParser.parseSignedInteger(raw, Int.MIN_VALUE.toLong(), Int.MAX_VALUE.toLong(), "INTEGER")}'"
                catalogType == "int64" && trinoType == BIGINT ->
                    "BIGINT '${DucklakeDuckdbNumericParser.parseSignedInteger(raw, Long.MIN_VALUE, Long.MAX_VALUE, "BIGINT")}'"
                catalogType == "uint8" && trinoType == SMALLINT ->
                    DucklakeDuckdbNumericParser.tryParseUnsignedCanonical("uint8", raw)?.let { "SMALLINT '$it'" }
                catalogType == "uint16" && trinoType == INTEGER ->
                    DucklakeDuckdbNumericParser.tryParseUnsignedCanonical("uint16", raw)?.let { "INTEGER '$it'" }
                catalogType == "uint32" && trinoType == BIGINT ->
                    DucklakeDuckdbNumericParser.tryParseUnsignedCanonical("uint32", raw)?.let { "BIGINT '$it'" }
                catalogType == "uint64" && trinoType is DecimalType ->
                    DucklakeDuckdbNumericParser.tryParseUnsignedCanonical("uint64", raw)?.let { "DECIMAL '$it'" }
                catalogType == "int128" && trinoType is DecimalType ->
                    "DECIMAL '${Decimals.toString(DucklakeDuckdbNumericParser.parseInt128AsDecimal38(raw), 0)}'"
                catalogType.startsWith("decimal(") && trinoType is DecimalType ->
                    formatDecimal(trinoType, raw)
                catalogType == "float32" && trinoType == REAL -> {
                    val bits = (DucklakePartitionValueParser.parseIdentity(REAL, raw) as Long).toInt()
                    val value = Float.fromBits(bits)
                    if (value.isFinite()) "REAL '$value'" else null
                }
                catalogType == "float64" && trinoType == DOUBLE -> {
                    val value = DucklakePartitionValueParser.parseIdentity(DOUBLE, raw) as Double
                    if (value.isFinite()) "DOUBLE '$value'" else null
                }
                catalogType == "varchar" && trinoType is VarcharType ->
                    sqlStringLiteral(raw)
                catalogType == "date" && trinoType == DATE ->
                    formatDate(raw)
                catalogType == "time" && trinoType is TimeType ->
                    formatTime(trinoType, raw)
                catalogType in TIMESTAMP_CATALOG_TYPES && trinoType is TimestampType ->
                    formatTimestamp(trinoType, raw)
                catalogType == "timestamptz" && trinoType is TimestampWithTimeZoneType ->
                    formatTimestampWithTimeZone(trinoType, raw)
                catalogType == "uuid" && trinoType == UUID ->
                    formatUuid(raw)
                catalogType == "blob" && trinoType == VARBINARY ->
                    "X'${UPPER_HEX.formatHex(DucklakeInlinedValueConverter.decodeBlobText(raw))}'"
                catalogType == "json" && DucklakeJsonSupport.isJson(trinoType) ->
                    formatJson(raw)
                else -> null
            }
        }
        catch (_: RuntimeException) {
            null
        }

    private fun formatDecimal(type: DecimalType, raw: String): String {
        val parsed = DucklakePartitionValueParser.parseIdentity(type, raw)
        val formatted = if (type.isShort) {
            Decimals.toString(parsed as Long, type.scale)
        }
        else {
            Decimals.toString(parsed as Int128, type.scale)
        }
        return "DECIMAL '$formatted'"
    }

    private fun formatDate(raw: String): String? {
        val epochDay = DucklakeDuckdbTemporalParser.parseDate(raw)
        val date = LocalDate.ofEpochDay(epochDay)
        if (date.year !in MIN_TRINO_LITERAL_YEAR..MAX_TRINO_LITERAL_YEAR) {
            return null
        }
        return String.format(Locale.ROOT, "DATE '%04d-%02d-%02d'", date.year, date.monthValue, date.dayOfMonth)
    }

    private fun formatTime(type: TimeType, raw: String): String? {
        if (type.precision != 6) {
            return null
        }
        val picos = DucklakeReadSupport.parseTimeInitialDefault(type, raw)
        val time = LocalTime.ofNanoOfDay(picos / PICOS_PER_NANO)
        val micros = time.nano / NANOS_PER_MICRO
        return String.format(
            Locale.ROOT,
            "TIME '%02d:%02d:%02d.%06d'",
            time.hour,
            time.minute,
            time.second,
            micros,
        )
    }

    private fun formatTimestamp(type: TimestampType, raw: String): String? {
        val parsed = DucklakeDuckdbTemporalParser.parseTimestamp(type, raw)
        val micros: Long
        val nanoOfMicro: Int
        if (parsed is LongTimestamp) {
            micros = parsed.epochMicros
            nanoOfMicro = parsed.picosOfMicro / PICOS_PER_NANO.toInt()
        }
        else {
            micros = parsed as Long
            nanoOfMicro = 0
        }
        val epochSeconds = Math.floorDiv(micros, MICROS_PER_SECOND)
        val microOfSecond = Math.floorMod(micros, MICROS_PER_SECOND).toInt()
        val nanoOfSecond = microOfSecond * NANOS_PER_MICRO + nanoOfMicro
        val dt = LocalDateTime.ofEpochSecond(epochSeconds, nanoOfSecond, ZoneOffset.UTC)
        if (dt.year !in MIN_TRINO_LITERAL_YEAR..MAX_TRINO_LITERAL_YEAR) {
            return null
        }
        val base = String.format(
            Locale.ROOT,
            "%04d-%02d-%02d %02d:%02d:%02d",
            dt.year,
            dt.monthValue,
            dt.dayOfMonth,
            dt.hour,
            dt.minute,
            dt.second,
        )
        return when (type.precision) {
            0 -> "TIMESTAMP '$base'"
            3 -> String.format(Locale.ROOT, "TIMESTAMP '%s.%03d'", base, nanoOfSecond / NANOS_PER_MILLI)
            6 -> String.format(Locale.ROOT, "TIMESTAMP '%s.%06d'", base, microOfSecond)
            9 -> String.format(Locale.ROOT, "TIMESTAMP '%s.%09d'", base, nanoOfSecond)
            else -> null
        }
    }

    @Suppress("TooGenericExceptionCaught")
    private fun formatTimestampWithTimeZone(type: TimestampWithTimeZoneType, raw: String): String? {
        if (type.precision != 6) {
            return null
        }
        val parsed = try {
            DucklakeDuckdbTemporalParser.parseTimestampWithTimeZone(type, raw, requireExplicitTimeZone = true)
        }
        catch (_: RuntimeException) {
            return null
        }
        val epochMillis: Long
        val picosOfMilli: Int
        if (parsed is LongTimestampWithTimeZone) {
            epochMillis = parsed.epochMillis
            picosOfMilli = parsed.picosOfMilli
        }
        else {
            epochMillis = unpackMillisUtc(parsed as Long)
            picosOfMilli = 0
        }
        val epochSeconds = Math.floorDiv(epochMillis, MILLIS_PER_SECOND)
        val millisOfSecond = Math.floorMod(epochMillis, MILLIS_PER_SECOND).toInt()
        val microsOfSecond = millisOfSecond * 1_000 + picosOfMilli / 1_000_000
        val dt = LocalDateTime.ofEpochSecond(epochSeconds, microsOfSecond * NANOS_PER_MICRO, ZoneOffset.UTC)
        if (dt.year !in MIN_TRINO_LITERAL_YEAR..MAX_TRINO_LITERAL_YEAR) {
            return null
        }
        return String.format(
            Locale.ROOT,
            "TIMESTAMP '%04d-%02d-%02d %02d:%02d:%02d.%06d UTC'",
            dt.year,
            dt.monthValue,
            dt.dayOfMonth,
            dt.hour,
            dt.minute,
            dt.second,
            microsOfSecond,
        )
    }

    private fun formatUuid(raw: String): String? {
        val trimmed = raw.trim()
        if (!CANONICAL_UUID.matches(trimmed)) {
            return null
        }
        return "UUID '${java.util.UUID.fromString(trimmed)}'"
    }

    @Suppress("TooGenericExceptionCaught")
    private fun formatJson(raw: String): String? {
        if (raw.isBlank()) {
            return null
        }
        val preserved = try {
            val parsed: Any? = JSON_CANONICAL_MAPPER.readValue(raw, Any::class.java)
            if (!hasExactTrinoJsonNumbers(parsed)) {
                return null
            }
            val rawBytes = raw.toByteArray(StandardCharsets.UTF_8)
            val rawSlice = Slices.utf8Slice(raw)
            // Require verbatim preservation under BOTH character serialization (Trino 484
            // JsonItems.toText / WriterBasedJsonGenerator) AND UTF-8 byte serialization (Trino 483
            // JsonTypeUtil.jsonParse / UTF8JsonGenerator), rejecting supplementary Unicode
            // (raw or surrogate-escaped), unsorted keys, whitespace, and non-canonical escapes.
            JSON_CANONICAL_MAPPER.writeValueAsString(parsed) == raw &&
                JSON_CANONICAL_MAPPER.writeValueAsBytes(parsed).contentEquals(rawBytes) &&
                JsonTypeUtil.jsonParse(rawSlice) == rawSlice
        }
        catch (_: Exception) {
            return null
        }
        if (!preserved) {
            return null
        }
        return "JSON ${sqlStringLiteral(raw)}"
    }

    private fun hasExactTrinoJsonNumbers(value: Any?): Boolean = when (value) {
        null, is Boolean, is String, is Int, is Long -> true
        is BigInteger -> value.abs().toString().length <= MAX_EXACT_JSON_DECIMAL_PRECISION
        is BigDecimal -> {
            val rendered = value.toString()
            value.precision() <= MAX_EXACT_JSON_DECIMAL_PRECISION && 'E' !in rendered && 'e' !in rendered
        }
        is Map<*, *> -> value.values.all { hasExactTrinoJsonNumbers(it) }
        is List<*> -> value.all { hasExactTrinoJsonNumbers(it) }
        else -> false
    }

    private fun isSupportedDialect(dialect: String?): Boolean {
        val normalized = dialect?.trim()?.lowercase(Locale.ROOT)
        return normalized.isNullOrEmpty() || normalized == "duckdb"
    }

    /**
     * Strictly matches `CAST('<sql-single-quoted-string>' AS <target>)` with no surrounding tokens,
     * operators, comments, or nested expressions.
     */
    internal fun extractCastStringLiteral(expression: String, allowedTargets: Set<String>): String? {
        val trimmed = expression.trim { DucklakeDuckdbNumericParser.isAsciiSpace(it) }
        if (trimmed.length < 10 || !trimmed.startsWith("CAST(", ignoreCase = true) || !trimmed.endsWith(")")) {
            return null
        }
        val body = trimmed.substring(5, trimmed.length - 1)
            .trim { DucklakeDuckdbNumericParser.isAsciiSpace(it) }
        if (body.isEmpty() || body[0] != '\'') {
            return null
        }
        val unquoted = StringBuilder()
        var idx = 1
        var closed = false
        while (idx < body.length) {
            val c = body[idx]
            if (c == '\'') {
                if (idx + 1 < body.length && body[idx + 1] == '\'') {
                    unquoted.append('\'')
                    idx += 2
                }
                else {
                    idx++
                    closed = true
                    break
                }
            }
            else {
                unquoted.append(c)
                idx++
            }
        }
        if (!closed || idx >= body.length || !DucklakeDuckdbNumericParser.isAsciiSpace(body[idx])) {
            return null
        }
        while (idx < body.length && DucklakeDuckdbNumericParser.isAsciiSpace(body[idx])) {
            idx++
        }
        if (!body.regionMatches(idx, "AS", 0, 2, ignoreCase = true)) {
            return null
        }
        idx += 2
        if (idx >= body.length || !DucklakeDuckdbNumericParser.isAsciiSpace(body[idx])) {
            return null
        }
        val target = collapseAsciiSpaces(body.substring(idx)).uppercase(Locale.ROOT)
        return if (target in allowedTargets) unquoted.toString() else null
    }

    private fun collapseAsciiSpaces(text: String): String {
        val out = StringBuilder(text.length)
        var inSpace = true
        for (c in text) {
            if (DucklakeDuckdbNumericParser.isAsciiSpace(c)) {
                if (!inSpace) {
                    out.append(' ')
                    inSpace = true
                }
            }
            else {
                out.append(c)
                inSpace = false
            }
        }
        if (out.isNotEmpty() && out.last() == ' ') {
            out.setLength(out.length - 1)
        }
        return out.toString()
    }

    private fun sqlStringLiteral(value: String): String = "'${value.replace("'", "''")}'"

    private fun unsupportedDefault(reason: String): String {
        val sanitized = buildString(minOf(reason.length, MAX_REASON_LENGTH)) {
            for (c in reason) {
                if (length >= MAX_REASON_LENGTH) {
                    break
                }
                append(if (c.code < 0x20 || c.code == 0x7F) ' ' else c)
            }
        }.trim()
        val bounded = if (reason.length > MAX_REASON_LENGTH) "$sanitized..." else sanitized
        return "$UNSUPPORTED_DEFAULT_FUNCTION(${sqlStringLiteral(bounded)})"
    }

    private val TIMESTAMP_CATALOG_TYPES = setOf("timestamp", "timestamp_s", "timestamp_ms", "timestamp_ns")
}
