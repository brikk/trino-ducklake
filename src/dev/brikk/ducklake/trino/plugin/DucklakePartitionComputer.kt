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

import com.google.common.hash.Hashing.murmur3_32_fixed
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import io.airlift.slice.Slice
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.spi.TrinoException
import io.trino.spi.block.Block
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DateTimeEncoding.unpackMillisUtc
import io.trino.spi.type.DateType
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.Int128
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.LongTimestampWithTimeZone
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimeType.TIME_MICROS
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.Type
import io.trino.spi.type.UuidType
import io.trino.spi.type.VarbinaryType
import io.trino.spi.type.VarcharType
import java.lang.Math.floorDiv
import java.lang.Math.floorMod
import java.math.BigDecimal
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.util.Locale

/**
 * Computes partition values from Trino block data for DuckLake partitioned writes.
 * Supports CALENDAR / EPOCH encoding for temporal transforms and Iceberg-compatible
 * Murmur3 hashing for `bucket(N)` transforms.
 */
object DucklakePartitionComputer {
    /**
     * Convenience overload for IDENTITY / temporal transforms (no arity needed).
     */
    fun computePartitionValue(
            columnType: Type,
            block: Block,
            position: Int,
            transform: DucklakePartitionTransform,
            encoding: DucklakeTemporalPartitionEncoding): String? =
            computePartitionValue(columnType, block, position, transform, null, encoding, null)

    fun computePartitionValue(
            columnType: Type,
            block: Block,
            position: Int,
            transform: DucklakePartitionTransform,
            arity: Int?,
            encoding: DucklakeTemporalPartitionEncoding,
            ducklakeType: String? = null): String? {
        if (block.isNull(position)) {
            return null
        }

        if (transform.isIdentity()) {
            return computeIdentityValue(columnType, block, position)
        }

        if (transform.isBucket()) {
            val n = arity ?: throw IllegalArgumentException("BUCKET transform requires an arity")
            return computeBucket(columnType, block, position, n, ducklakeType).toString()
        }

        return computeTemporalValue(columnType, block, position, transform, encoding)
    }

    /**
     * True iff an IDENTITY partition over [type] can be canonically encoded to (and parsed back
     * from) a DuckLake partition-value string — i.e. exactly the set [computeIdentityValue] handles
     * and [DucklakePartitionValueParser] round-trips. Callers reject the rest at CREATE TABLE time
     * (the runtime encoder's `else` throw is the belt-and-braces guard). NOT partitionable:
     * VARBINARY, UUID, CHAR, TIME, and the complex types.
     */
    fun isIdentityPartitionable(type: Type): Boolean = when (type) {
        BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, REAL, DOUBLE -> true
        is DateType, is DecimalType, is TimestampType, is TimestampWithTimeZoneType, is VarcharType -> true
        else -> false
    }

    /**
     * Formats a UTC-normalized [LocalDateTime] using DuckDB/DuckLake's native `Timestamp::ToString`
     * spelling: `YYYY-MM-DD[ (BC)] HH:MM:SS[.fraction]` (trimmed fractional digits, dot only when
     * non-zero; year padded to at least 4 digits with no leading `+`). Proleptic years `<= 0` map
     * to BC year `1 - year` (`0 -> 0001 (BC)`, `-43 -> 0044 (BC)`), matching native DuckLake
     * partition values and Hive directory paths.
     */
    private fun formatIdentityTimestamp(value: LocalDateTime): String {
        val year = value.year
        val displayYear = if (year <= 0) 1L - year.toLong() else year.toLong()
        val eraSuffix = if (year <= 0) " (BC)" else ""
        val base = String.format(
                Locale.ROOT,
                "%04d-%02d-%02d%s %02d:%02d:%02d",
                displayYear,
                value.monthValue,
                value.dayOfMonth,
                eraSuffix,
                value.hour,
                value.minute,
                value.second)
        if (value.nano == 0) {
            return base
        }
        return "$base.${value.nano.toString().padStart(9, '0').trimEnd('0')}"
    }

    /**
     * Formats a parsed Trino `TimestampWithTimeZoneType` native value (`Long` packed short millis or
     * [LongTimestampWithTimeZone]) into DuckDB's canonical UTC `+00` partition value text
     * (`YYYY-MM-DD[ (BC)] HH:MM:SS[.fraction]+00`).
     */
    internal fun formatCanonicalUtcTimestamptz(parsed: Any): String {
        val ldt = when (parsed) {
            is Long -> {
                val epochMillis = unpackMillisUtc(parsed)
                LocalDateTime.ofEpochSecond(
                        floorDiv(epochMillis, 1_000L),
                        Math.floorMod(epochMillis, 1_000L).toInt() * 1_000_000,
                        ZoneOffset.UTC)
            }
            is LongTimestampWithTimeZone -> {
                val epochMillis = parsed.epochMillis
                val nanos = Math.floorMod(epochMillis, 1_000L).toInt() * 1_000_000 +
                        (parsed.picosOfMilli / 1_000)
                LocalDateTime.ofEpochSecond(floorDiv(epochMillis, 1_000L), nanos, ZoneOffset.UTC)
            }
            else -> throw IllegalArgumentException("Unexpected TIMESTAMPTZ native value: $parsed")
        }
        return formatIdentityTimestamp(ldt) + "+00"
    }

    private fun readFiniteDuckdbDateDays(block: Block, position: Int): Int {
        val days = DATE.getInt(block, position)
        DucklakeDateRangeChecker.checkFiniteEpochDay(columnName = null, epochDay = days)
        return days
    }

    private fun computeIdentityValue(type: Type, block: Block, position: Int): String {
        when (type) {
            is DateType -> {
                val days = readFiniteDuckdbDateDays(block, position)
                return LocalDate.ofEpochDay(days.toLong()).toString().removePrefix("+")
            }
            BOOLEAN -> return BOOLEAN.getBoolean(block, position).toString()
            TINYINT -> return TINYINT.getLong(block, position).toString()
            SMALLINT -> return SMALLINT.getLong(block, position).toString()
            INTEGER -> return INTEGER.getInt(block, position).toString()
            BIGINT -> return BIGINT.getLong(block, position).toString()
            REAL -> return REAL.getFloat(block, position).toString()
            DOUBLE -> return DOUBLE.getDouble(block, position).toString()
        }
        return when (type) {
            is DecimalType -> encodeDecimal(type, block, position)
            // extractLocalDateTime normalizes all four short/long timestamp[tz] forms to a UTC
            // LocalDateTime. DuckDB's `Value::ToString` renders a timestamptz in UTC with a `+00`
            // suffix; without it DuckDB would read the value in its session time zone.
            is TimestampType -> formatIdentityTimestamp(extractLocalDateTime(type, block, position))
            is TimestampWithTimeZoneType -> formatIdentityTimestamp(extractLocalDateTime(type, block, position)) + "+00"
            is VarcharType -> type.getSlice(block, position).toStringUtf8()
            // Everything else (VARBINARY, UUID, CHAR, TIME, …) has no canonical identity-partition
            // text the read side can parse back — fail loud rather than write a value that reads
            // wrong (raw bytes as invalid UTF-8) or crash opaquely in getSlice().
            else -> throw TrinoException(
                    NOT_SUPPORTED, "Identity partitioning is not supported for column type $type")
        }
    }

    private fun encodeDecimal(type: DecimalType, block: Block, position: Int): String {
        val decimal: BigDecimal = if (type.isShort) {
            BigDecimal.valueOf(type.getLong(block, position), type.scale)
        }
        else {
            BigDecimal((type.getObject(block, position) as Int128).toBigInteger(), type.scale)
        }
        // Plain (non-scientific) so the parser's BigDecimal(value).setScale(scale) round-trips.
        return decimal.toPlainString()
    }

    private fun computeTemporalValue(
            columnType: Type,
            block: Block,
            position: Int,
            transform: DucklakePartitionTransform,
            encoding: DucklakeTemporalPartitionEncoding): String {
        val dateTime = extractLocalDateTime(columnType, block, position)

        return when (encoding) {
            DucklakeTemporalPartitionEncoding.CALENDAR -> computeCalendarValue(dateTime, transform)
            DucklakeTemporalPartitionEncoding.EPOCH -> computeEpochValue(columnType, block, position, dateTime, transform)
        }
    }

    private fun extractLocalDateTime(columnType: Type, block: Block, position: Int): LocalDateTime {
        if (columnType is DateType) {
            val days = readFiniteDuckdbDateDays(block, position)
            return LocalDate.ofEpochDay(days.toLong()).atStartOfDay()
        }
        if (columnType is TimestampType) {
            if (columnType.isShort) {
                val epochMicros = columnType.getLong(block, position)
                val epochSeconds = floorDiv(epochMicros, MICROSECONDS_PER_SECOND)
                val nanoAdjustment = (floorMod(epochMicros, MICROSECONDS_PER_SECOND).toInt()) * 1000
                return LocalDateTime.ofEpochSecond(epochSeconds, nanoAdjustment, ZoneOffset.UTC)
            }
            val longTs: LongTimestamp = columnType.getObject(block, position) as LongTimestamp
            val epochMicros = longTs.epochMicros
            val epochSeconds = floorDiv(epochMicros, MICROSECONDS_PER_SECOND)
            val nanoAdjustment = (floorMod(epochMicros, MICROSECONDS_PER_SECOND) * 1000 + longTs.picosOfMicro / 1000).toInt()
            return LocalDateTime.ofEpochSecond(epochSeconds, nanoAdjustment, ZoneOffset.UTC)
        }
        if (columnType is TimestampWithTimeZoneType) {
            if (columnType.isShort) {
                val packedValue = columnType.getLong(block, position)
                val epochMillis = unpackMillisUtc(packedValue)
                return Instant.ofEpochMilli(epochMillis).atOffset(ZoneOffset.UTC).toLocalDateTime()
            }
            val longTz: LongTimestampWithTimeZone =
                    columnType.getObject(block, position) as LongTimestampWithTimeZone
            return Instant.ofEpochMilli(longTz.epochMillis)
                    .plusNanos(longTz.picosOfMilli / PICOS_PER_NANO)
                    .atOffset(ZoneOffset.UTC)
                    .toLocalDateTime()
        }
        throw IllegalArgumentException("Temporal partition not supported for type: $columnType")
    }

    /**
     * Calendar encoding: literal human-readable values matching DuckDB's behavior.
     */
    private fun computeCalendarValue(dateTime: LocalDateTime, transform: DucklakePartitionTransform): String {
        return when (transform) {
            DucklakePartitionTransform.YEAR -> dateTime.year.toString()
            DucklakePartitionTransform.MONTH -> dateTime.monthValue.toString()
            DucklakePartitionTransform.DAY -> dateTime.dayOfMonth.toString()
            DucklakePartitionTransform.HOUR -> dateTime.hour.toString()
            DucklakePartitionTransform.IDENTITY, DucklakePartitionTransform.BUCKET -> throw IllegalArgumentException("$transform is not a temporal transform")
        }
    }

    /**
     * Epoch encoding: values relative to 1970-01-01 epoch (Iceberg-style).
     */
    private fun computeEpochValue(
            columnType: Type,
            block: Block,
            position: Int,
            dateTime: LocalDateTime,
            transform: DucklakePartitionTransform): String {
        return when (transform) {
            DucklakePartitionTransform.YEAR -> (dateTime.year - 1970).toString()
            DucklakePartitionTransform.MONTH -> ((dateTime.year - 1970) * 12 + (dateTime.monthValue - 1)).toString()
            DucklakePartitionTransform.DAY -> {
                if (columnType is DateType) {
                    readFiniteDuckdbDateDays(block, position).toString()
                }
                else {
                    dateTime.toLocalDate().toEpochDay().toString()
                }
            }
            DucklakePartitionTransform.HOUR -> {
                val epochDay = dateTime.toLocalDate().toEpochDay()
                (epochDay * 24 + dateTime.hour).toString()
            }
            DucklakePartitionTransform.IDENTITY, DucklakePartitionTransform.BUCKET -> throw IllegalArgumentException("$transform is not a temporal transform")
        }
    }

    /**
     * DuckLake-compatible bucket hash: `(murmur3_32(v) & INT_MAX) % N`, matching upstream
     * `ducklake_murmur3.cpp`:
     * - Signed integers (`int8`..`int64`), `date` (epoch days), `time` (micros), `timestamp_s`
     *   (epoch seconds), `timestamp_ms` (epoch millis), `timestamp` / `timestamptz` (epoch micros),
     *   `timestamp_ns` (epoch nanos), and short `decimal(p, s)` (`p <= 18`, unscaled integer) hash
     *   their stored signed 64-bit integer representation.
     * - Unsigned integers (`uint8`, `uint16`, `uint32`, `uint64`, `uint128`), `int128`, long
     *   `decimal(p, s)` (`p > 18`), and `uuid` have non-INT8..64 physical types in DuckDB and fall
     *   through to `DefaultCast(..., VARCHAR)` before hashing UTF-8 bytes; [ducklakeType]
     *   distinguishes widened unsigned columns (`uint8 -> SMALLINT`, `uint16 -> INTEGER`,
     *   `uint32 -> BIGINT`, `uint64 -> DECIMAL(20,0)`, `uint128 -> VARCHAR`) from signed/text
     *   columns and canonicalizes/range-checks `uint128` text before hashing.
     * - `varchar` / `json` hash UTF-8 bytes; `blob` hashes raw bytes.
     *
     * FLOAT / DOUBLE / BOOLEAN are intentionally unsupported, matching Iceberg's spec.
     * Caller should reject these at table-property validation time; this is a defensive
     * runtime guard.
     */
    fun computeBucket(
            type: Type,
            block: Block,
            position: Int,
            arity: Int,
            ducklakeType: String? = null): Int {
        val hash = murmur3Hash(type, block, position, ducklakeType)
        return (hash and Integer.MAX_VALUE) % arity
    }

    private fun murmur3Hash(type: Type, block: Block, position: Int, ducklakeType: String?): Int {
        val normalizedDucklakeType = ducklakeType?.trim()?.lowercase(Locale.ROOT)
        ducklakeTextFallbackHash(type, block, position, normalizedDucklakeType)?.let { return it }
        hashedLong(type, block, position, normalizedDucklakeType)?.let { return murmur3_32_fixed().hashLong(it).asInt() }
        if (type is VarcharType || DucklakeJsonSupport.isJson(type)) {
            val slice: Slice = type.getSlice(block, position)
            return hashUtf8(slice.toStringUtf8())
        }
        if (type is VarbinaryType) {
            val slice: Slice = type.getSlice(block, position)
            return murmur3_32_fixed().hashBytes(slice.byteArray(), slice.byteArrayOffset(), slice.length()).asInt()
        }
        if (type is UuidType) {
            val text = UuidType.trinoUuidToJavaUuid(UuidType.UUID.getSlice(block, position)).toString()
            return hashUtf8(text)
        }
        if (type is DecimalType && !type.isShort) {
            return hashUtf8(encodeDecimal(type, block, position))
        }
        if (type == REAL || type == DOUBLE || type == BOOLEAN) {
            throw IllegalArgumentException("bucket(N) is not defined for type $type (Iceberg spec)")
        }
        throw IllegalArgumentException("bucket(N) does not yet support type: $type")
    }

    /**
     * DuckDB physical types outside INT8..64/VARCHAR (unsigned integers `UINT8..64` and `INT128`)
     * hit the `default:` branch in `ducklake_murmur3.cpp` and hash their `VARCHAR` cast.
     */
    private fun ducklakeTextFallbackHash(
            type: Type,
            block: Block,
            position: Int,
            normalizedDucklakeType: String?): Int? = when (normalizedDucklakeType) {
        "uint8" -> {
            require(type == SMALLINT) { "Expected SMALLINT for DuckLake uint8 column, got $type" }
            val value = SMALLINT.getLong(block, position)
            if (value !in 0L..UINT8_MAX) {
                throw unsignedOutOfRange(value, "uint8", UINT8_MAX.toString())
            }
            hashUtf8(value.toString())
        }
        "uint16" -> {
            require(type == INTEGER) { "Expected INTEGER for DuckLake uint16 column, got $type" }
            val value = INTEGER.getInt(block, position).toLong()
            if (value !in 0L..UINT16_MAX) {
                throw unsignedOutOfRange(value, "uint16", UINT16_MAX.toString())
            }
            hashUtf8(value.toString())
        }
        "uint32" -> {
            require(type == BIGINT) { "Expected BIGINT for DuckLake uint32 column, got $type" }
            val value = BIGINT.getLong(block, position)
            if (value !in 0L..UINT32_MAX) {
                throw unsignedOutOfRange(value, "uint32", UINT32_MAX.toString())
            }
            hashUtf8(value.toString())
        }
        "uint64" -> {
            require(type is DecimalType && !type.isShort && type.scale == 0) {
                "Expected long DECIMAL(p,0) for DuckLake uint64 column, got $type"
            }
            val value = type.getObject(block, position) as Int128
            if (value.high != 0L) {
                throw unsignedOutOfRange(value.toBigInteger(), "uint64", UINT64_MAX_LITERAL)
            }
            hashUtf8(java.lang.Long.toUnsignedString(value.low))
        }
        "int128" -> {
            require(type is DecimalType && !type.isShort && type.scale == 0) {
                "Expected long DECIMAL(p,0) for DuckLake int128 column, got $type"
            }
            val value = type.getObject(block, position) as Int128
            hashUtf8(value.toBigInteger().toString())
        }
        "uint128" -> {
            require(type is VarcharType) { "Expected VARCHAR for DuckLake uint128 column, got $type" }
            hashUtf8(canonicalizeUint128(type.getSlice(block, position).toStringUtf8()))
        }
        else -> null
    }

    private fun canonicalizeUint128(raw: String): String =
        tryCanonicalizeUint128(raw) ?: throw unsignedOutOfRange(raw, "uint128", UINT128_MAX_LITERAL)

    internal fun tryCanonicalizeUint128(raw: String): String? =
        tryCanonicalizeUnsignedDecimal(raw, UINT128_MAX_LITERAL)

    /** Bit width (`8`, `16`, `32`, `64`, or `128`) for a DuckLake unsigned integer catalog type, or `null`. */
    internal fun unsignedCatalogBitWidth(catalogColumnType: String?): Int? =
        when (catalogColumnType?.trim()?.lowercase(Locale.ROOT)) {
            "uint8" -> 8
            "uint16" -> 16
            "uint32" -> 32
            "uint64" -> 64
            "uint128" -> 128
            else -> null
        }

    /** Maximum decimal literal for a DuckLake unsigned integer catalog type, or `null` for signed/other types. */
    internal fun unsignedMaxLiteral(catalogColumnType: String?): String? =
        when (unsignedCatalogBitWidth(catalogColumnType)) {
            8 -> UINT8_MAX_LITERAL
            16 -> UINT16_MAX_LITERAL
            32 -> UINT32_MAX_LITERAL
            64 -> UINT64_MAX_LITERAL
            128 -> UINT128_MAX_LITERAL
            else -> null
        }

    /** True when [catalogColumnType] is one of DuckLake's unsigned integer catalog types (`uint8`..`uint128`). */
    internal fun isUnsignedCatalogType(catalogColumnType: String?): Boolean =
        unsignedMaxLiteral(catalogColumnType) != null

    /**
     * Shared DuckLake unsigned integer catalog validation & canonicalization:
     *  - `uint8`/`uint16`/`uint32`/`uint64`: DuckDB 2.0.1 `TrySimpleIntegerCast<uintN_t, false>`
     *    semantics via [DucklakeDuckdbNumericParser.tryParseUnsignedCanonical] (decimal/exponent
     *    rounding, underscores, `+`/`-0`, `0x`/`0b`, full unsigned range, returning canonical
     *    base-10 text).
     *  - `uint128`: strict ASCII digits only in `0..2^128-1` (no leading sign), preserving the
     *    connector's strict `uint128` bucket/registration contract.
     */
    internal fun tryCanonicalizeUnsigned(catalogColumnType: String?, raw: String): String? {
        val normalized = catalogColumnType?.trim()?.lowercase(Locale.ROOT) ?: return null
        return when (normalized) {
            "uint8", "uint16", "uint32", "uint64" ->
                DucklakeDuckdbNumericParser.tryParseUnsignedCanonical(normalized, raw)
            "uint128" -> tryCanonicalizeUint128(raw)
            else -> null
        }
    }

    /**
     * Strict unsigned ASCII digit validation and leading-zero canonicalization (`0..maxLiteral`).
     */
    internal fun tryCanonicalizeUnsignedDecimal(raw: String, maxLiteral: String): String? {
        if (raw.isEmpty() || !raw.all { it in '0'..'9' }) {
            return null
        }
        val firstNonZero = raw.indexOfFirst { it != '0' }
        val canonical = if (firstNonZero < 0) "0" else raw.substring(firstNonZero)
        if (canonical.length > maxLiteral.length
                || (canonical.length == maxLiteral.length && canonical > maxLiteral)) {
            return null
        }
        return canonical
    }

    private fun unsignedOutOfRange(value: Any, ducklakeType: String, maxLiteral: String): TrinoException =
        TrinoException(
                NUMERIC_VALUE_OUT_OF_RANGE,
                "Value $value is out of range for DuckLake $ducklakeType bucket hash (allowed: 0..$maxLiteral)")

    private fun hashUtf8(text: String): Int =
        murmur3_32_fixed().hashString(text, StandardCharsets.UTF_8).asInt()

    /** The long a bucket hashes for an integral, short decimal, date, time or timestamp value; null for other types. */
    private fun hashedLong(
            type: Type,
            block: Block,
            position: Int,
            normalizedDucklakeType: String?): Long? = when {
        type == TINYINT || type == SMALLINT || type == BIGINT -> type.getLong(block, position)
        type == INTEGER -> INTEGER.getInt(block, position).toLong()
        type is DecimalType && type.isShort -> type.getLong(block, position)
        type == DATE -> readFiniteDuckdbDateDays(block, position).toLong()
        type == TIME_MICROS -> TIME_MICROS.getLong(block, position) / PICOS_PER_MICRO
        type is TimestampType -> timestampBucketUnits(type, block, position, normalizedDucklakeType)
        type is TimestampWithTimeZoneType -> timestampTzBucketUnits(type, block, position, normalizedDucklakeType)
        else -> null
    }

    private fun timestampBucketUnits(
            type: TimestampType,
            block: Block,
            position: Int,
            normalizedDucklakeType: String?): Long = when (normalizedDucklakeType) {
        "timestamp_s" -> timestampEpochSeconds(type, block, position)
        "timestamp_ms" -> timestampEpochMillis(type, block, position)
        "timestamp", "timestamp_us" -> timestampEpochMicros(type, block, position)
        "timestamp_ns" -> timestampEpochNanos(type, block, position)
        null -> when (type.precision) {
            0 -> timestampEpochSeconds(type, block, position)
            3 -> timestampEpochMillis(type, block, position)
            6 -> timestampEpochMicros(type, block, position)
            9 -> timestampEpochNanos(type, block, position)
            else -> throw IllegalArgumentException(
                    "bucket(N) does not support timestamp precision ${type.precision} (DuckLake supports 0, 3, 6, 9)")
        }
        else -> throw IllegalArgumentException(
                "bucket(N) does not support DuckLake type '$normalizedDucklakeType' for Trino $type")
    }

    private fun timestampTzBucketUnits(
            type: TimestampWithTimeZoneType,
            block: Block,
            position: Int,
            normalizedDucklakeType: String?): Long {
        if (normalizedDucklakeType != null && normalizedDucklakeType != "timestamptz") {
            throw IllegalArgumentException(
                    "bucket(N) does not support DuckLake type '$normalizedDucklakeType' for Trino $type")
        }
        return timestampTzEpochMicros(type, block, position)
    }

    private fun timestampEpochSeconds(type: TimestampType, block: Block, position: Int): Long =
        floorDiv(timestampEpochMicros(type, block, position), MICROSECONDS_PER_SECOND)

    private fun timestampEpochMillis(type: TimestampType, block: Block, position: Int): Long =
        floorDiv(timestampEpochMicros(type, block, position), MICROSECONDS_PER_MILLISECOND)

    private fun timestampEpochMicros(type: TimestampType, block: Block, position: Int): Long =
        if (type.isShort) type.getLong(block, position)
        else (type.getObject(block, position) as LongTimestamp).epochMicros

    private fun timestampEpochNanos(type: TimestampType, block: Block, position: Int): Long {
        val epochMicros: Long
        val nanosOfMicro: Long
        if (type.isShort) {
            epochMicros = type.getLong(block, position)
            nanosOfMicro = 0L
        }
        else {
            val longTs = type.getObject(block, position) as LongTimestamp
            epochMicros = longTs.epochMicros
            nanosOfMicro = longTs.picosOfMicro / PICOS_PER_NANO
        }
        return try {
            if (epochMicros < 0L && nanosOfMicro > 0L) {
                Math.addExact(Math.multiplyExact(epochMicros + 1L, NANOS_PER_MICRO), nanosOfMicro - NANOS_PER_MICRO)
            }
            else {
                Math.addExact(Math.multiplyExact(epochMicros, NANOS_PER_MICRO), nanosOfMicro)
            }
        }
        catch (e: ArithmeticException) {
            throw TrinoException(
                    NUMERIC_VALUE_OUT_OF_RANGE,
                    "Timestamp value is out of INT64 nanosecond range for DuckLake timestamp_ns bucket hash",
                    e)
        }
    }

    private fun timestampTzEpochMicros(type: TimestampWithTimeZoneType, block: Block, position: Int): Long {
        if (type.isShort) {
            return unpackMillisUtc(type.getLong(block, position)) * 1_000L
        }
        val tz: LongTimestampWithTimeZone = type.getObject(block, position) as LongTimestampWithTimeZone
        return tz.epochMillis * 1_000L + tz.picosOfMilli / 1_000_000L
    }

    private const val PICOS_PER_NANO = 1_000L
    private const val PICOS_PER_MICRO = 1_000_000L
    private const val MICROSECONDS_PER_MILLISECOND = 1_000L
    private const val NANOS_PER_MICRO = 1_000L
    private const val UINT8_MAX = (1L shl 8) - 1
    private const val UINT16_MAX = (1L shl 16) - 1
    private const val UINT32_MAX = (1L shl 32) - 1
    internal const val UINT8_MAX_LITERAL = "255"
    internal const val UINT16_MAX_LITERAL = "65535"
    internal const val UINT32_MAX_LITERAL = "4294967295"
    internal const val UINT64_MAX_LITERAL = "18446744073709551615"
    internal const val UINT128_MAX_LITERAL = "340282366920938463463374607431768211455"
}
