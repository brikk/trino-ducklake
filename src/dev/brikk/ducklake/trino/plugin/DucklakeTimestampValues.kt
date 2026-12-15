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

import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.spi.TrinoException
import io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.LongTimestampWithTimeZone
import io.trino.spi.type.TimeZoneKey.UTC_KEY
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import java.time.DateTimeException
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.Month
import java.time.OffsetDateTime
import java.time.Year
import java.time.ZoneOffset
import java.time.chrono.IsoChronology
import java.time.format.DateTimeParseException
import java.util.Locale

internal sealed interface ParsedIdentityTimestamp {
    data class Value(val nativeValue: Any) : ParsedIdentityTimestamp
    /** Provably impossible calendar date (e.g. Feb 29 in a non-leap year). */
    data object InvalidCalendarDate : ParsedIdentityTimestamp
    /** Valid or unrecognized text that cannot be represented/evaluated in the target Trino type. */
    data object Unevaluable : ParsedIdentityTimestamp
}

internal object DucklakeTimestampValues {
    private const val NANOS_PER_MICRO = 1_000L
    private val MIN_NANO_EPOCH_MICROS = Math.floorDiv(Long.MIN_VALUE, NANOS_PER_MICRO)
    private val MAX_NANO_EPOCH_MICROS = Math.floorDiv(Long.MAX_VALUE, NANOS_PER_MICRO)
    private val MIN_NANOS_OF_MICRO = Math.floorMod(Long.MIN_VALUE, NANOS_PER_MICRO)
    private val MAX_NANOS_OF_MICRO = Math.floorMod(Long.MAX_VALUE, NANOS_PER_MICRO)
    private val BC_TIMESTAMP = Regex("^([0-9]{4,})(-[0-9]{2}-[0-9]{2})\\s+\\(BC\\)[ T](.+)$", RegexOption.IGNORE_CASE)
    private val LONG_CE_TIMESTAMP = Regex("^([0-9]{5,})(-[0-9]{2}-[0-9]{2})[ T](.+)$")
    private val ISO_DATE_PREFIX = Regex("^([+-]?[0-9]{4,})-([0-9]{2})-([0-9]{2})T.*")
    private val LEGACY_AMBIGUOUS_TIMESTAMP =
            Regex("^(?:\\+([0-9]{5,})|([0-9]{4,}))(-[0-9]{2}-[0-9]{2}) ([0-9]{2}:[0-9]{2}:[0-9]{2}(?:\\.[0-9]{1,9})?)$")
    private val LEGACY_AMBIGUOUS_TIMESTAMPTZ =
            Regex("^(?:\\+([0-9]{5,})|([0-9]{4,}))(-[0-9]{2}-[0-9]{2}) ([0-9]{2}:[0-9]{2}:[0-9]{2}(?:\\.[0-9]{1,9})?(?:\\+00)?)$")
    private val HOUR_OFFSET = Regex(".*[+-][0-9]{2}$")
    private val COMPACT_OFFSET = Regex(".*[+-][0-9]{4}$")

    /** DuckDB `Date::ToString`: unsigned era year and an explicit marker for BCE. */
    fun formatDuckdbDate(value: LocalDate): String {
        val year = value.year
        val displayYear = if (year <= 0) 1L - year else year.toLong()
        val date = String.format(Locale.ROOT, "%04d-%02d-%02d", displayYear, value.monthValue, value.dayOfMonth)
        return if (year <= 0) "$date (BC)" else date
    }

    /** DuckDB `Timestamp::ToString`: space separator, mandatory seconds, trimmed fraction. */
    fun formatDuckdbTimestamp(value: LocalDateTime): String {
        val date = formatDuckdbDate(value.toLocalDate())
        val time = String.format(Locale.ROOT, "%02d:%02d:%02d", value.hour, value.minute, value.second)
        val fraction = if (value.nano == 0) "" else ".${value.nano.toString().padStart(9, '0').trimEnd('0')}"
        return "$date $time$fraction"
    }

    fun timestamp(value: Any, type: TimestampType, jdbcOffsetAsInstant: Boolean = false): Any {
        val local = if (value is Number) null else local(value, jdbcOffsetAsInstant)
        val micros = if (local == null) (value as Number).toLong() else epochMicros(local.toEpochSecond(ZoneOffset.UTC), local.nano)
        return if (type.isShort) micros else LongTimestamp(micros, (local?.nano ?: 0) % 1_000 * 1_000)
    }

    fun requireTimestampNsRange(timestamp: LongTimestamp): LongTimestamp {
        val micros = timestamp.epochMicros
        val nanos = timestamp.picosOfMicro / 1_000
        // Compare both parts so the fractional nanoseconds at the negative boundary can bring
        // the full value back into range even when the floored microsecond alone cannot fit.
        val belowMinimum = micros < MIN_NANO_EPOCH_MICROS ||
                (micros == MIN_NANO_EPOCH_MICROS && nanos < MIN_NANOS_OF_MICRO)
        val aboveMaximum = micros > MAX_NANO_EPOCH_MICROS ||
                (micros == MAX_NANO_EPOCH_MICROS && nanos > MAX_NANOS_OF_MICRO)
        if (belowMinimum || aboveMaximum) {
            throw TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Timestamp value is out of INT64 nanosecond range for TIMESTAMP(9)")
        }
        return timestamp
    }

    fun timestampWithTimeZone(value: Any, type: TimestampWithTimeZoneType): Any {
        if (value is Number) {
            val micros = value.toLong()
            val millis = Math.floorDiv(micros, 1_000)
            val picos = Math.floorMod(micros, 1_000) * 1_000_000
            return packTimestampWithTimeZone(type, millis, picos)
        }
        val offset = offset(value)
        val millis = epochMillis(offset.toEpochSecond(), offset.nano)
        val picos = (offset.nano % 1_000_000) * 1_000
        return packTimestampWithTimeZone(type, millis, picos)
    }

    /**
     * Parses [value] for identity partition pruning, distinguishing a provably impossible
     * calendar date (e.g. Feb 29 in a non-leap year, safe to treat as non-matching for a legacy
     * BCE counterpart) from any value that cannot be evaluated into [type]'s native representation
     * (e.g. `Long` epoch overflow, 52-bit packed millis overflow, or `infinity`), which the caller
     * must conservatively retain.
     */
    fun parseForPruning(type: io.trino.spi.type.Type, value: String): ParsedIdentityTimestamp {
        val normalized = try {
            normalize(value)
        }
        catch (_: IllegalArgumentException) {
            return ParsedIdentityTimestamp.Unevaluable
        }
        if (isInvalidCalendarDate(normalized)) {
            return ParsedIdentityTimestamp.InvalidCalendarDate
        }
        return try {
            val nativeValue = when (type) {
                is TimestampType -> timestamp(value, type)
                is TimestampWithTimeZoneType -> timestampWithTimeZone(value, type)
                else -> throw IllegalArgumentException("Unsupported timestamp type: $type")
            }
            ParsedIdentityTimestamp.Value(nativeValue)
        }
        catch (_: IllegalArgumentException) {
            ParsedIdentityTimestamp.Unevaluable
        }
        catch (_: DateTimeException) {
            ParsedIdentityTimestamp.Unevaluable
        }
        catch (_: ArithmeticException) {
            ParsedIdentityTimestamp.Unevaluable
        }
    }

    private fun packTimestampWithTimeZone(type: TimestampWithTimeZoneType, millis: Long, picos: Int): Any =
        if (type.isShort) packDateTimeWithZone(millis, UTC_KEY)
        else LongTimestampWithTimeZone.fromEpochMillisAndFraction(millis, picos, UTC_KEY)

    private fun epochMicros(seconds: Long, nanos: Int): Long {
        val microsOfSecond = (nanos / 1_000).toLong()
        return if (seconds < 0L) {
            // Avoid premature Long.MIN_VALUE underflow on seconds * 1_000_000 when seconds ==
            // floorDiv(Long.MIN_VALUE, 1_000_000) and the final sum with microsOfSecond fits.
            Math.subtractExact(Math.multiplyExact(seconds + 1L, 1_000_000L), 1_000_000L - microsOfSecond)
        }
        else {
            Math.addExact(Math.multiplyExact(seconds, 1_000_000L), microsOfSecond)
        }
    }

    private fun epochMillis(seconds: Long, nanos: Int): Long {
        val millisOfSecond = (nanos / 1_000_000).toLong()
        return if (seconds < 0L) {
            Math.subtractExact(Math.multiplyExact(seconds + 1L, 1_000L), 1_000L - millisOfSecond)
        }
        else {
            Math.addExact(Math.multiplyExact(seconds, 1_000L), millisOfSecond)
        }
    }

    private fun isInvalidCalendarDate(normalized: String): Boolean {
        val match = ISO_DATE_PREFIX.matchEntire(normalized) ?: return false
        val isoYear = match.groupValues[1].toLongOrNull() ?: return false
        if (isoYear !in Year.MIN_VALUE.toLong()..Year.MAX_VALUE.toLong()) {
            return false
        }
        val month = match.groupValues[2].toInt()
        val day = match.groupValues[3].toInt()
        if (month !in 1..12) {
            return true
        }
        val maxDay = Month.of(month).length(IsoChronology.INSTANCE.isLeapYear(isoYear))
        return day !in 1..maxDay
    }

    private fun local(value: Any, jdbcOffsetAsInstant: Boolean): LocalDateTime {
        if (value is LocalDateTime) return value
        val text = normalize(DucklakeInlinedValueConverter.toStringValue(value))
        return try { LocalDateTime.parse(text) }
        catch (_: DateTimeParseException) {
            val offset = parseOffset(text, value)
            // Catalog/DuckDB TIMESTAMP ignores offsets; legacy JDBC text treats them as instants.
            if (jdbcOffsetAsInstant) offset.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime() else offset.toLocalDateTime()
        }
    }

    private fun offset(value: Any): OffsetDateTime {
        if (value is OffsetDateTime) return value
        if (value is LocalDateTime) return value.atOffset(ZoneOffset.UTC)
        val text = normalize(DucklakeInlinedValueConverter.toStringValue(value))
        return try { OffsetDateTime.parse(text) }
        catch (e: DateTimeParseException) {
            try { LocalDateTime.parse(text).atOffset(ZoneOffset.UTC) }
            catch (_: DateTimeParseException) { throw IllegalArgumentException("Invalid timestamp with time zone value: $value", e) }
        }
    }

    private fun parseOffset(text: String, value: Any): OffsetDateTime = try { OffsetDateTime.parse(text) }
        catch (e: DateTimeParseException) { throw IllegalArgumentException("Invalid timestamp value: $value", e) }

    /**
     * Returns the `(BC)` counterpart of a legacy Trino-written `yyyy-MM-dd HH:mm:ss[.fraction][+00]`
     * partition value (including Java's `SignStyle.EXCEEDS_PAD` `+` prefix for 5+ digit BCE years,
     * e.g. `+10000-...` for proleptic `-9999`), or null when [value] already carries an era/minus
     * sign or cannot have been emitted by the legacy `yyyy` formatter for a BCE timestamp.
     */
    fun legacyBceCounterpart(value: String, withTimeZone: Boolean): String? {
        val pattern = if (withTimeZone) LEGACY_AMBIGUOUS_TIMESTAMPTZ else LEGACY_AMBIGUOUS_TIMESTAMP
        val match = pattern.matchEntire(value.trim()) ?: return null
        val yearDigits = match.groupValues[1].ifEmpty { match.groupValues[2] }
        val year = yearDigits.toLongOrNull() ?: return null
        if (year <= 0L) {
            return null
        }
        return "$yearDigits${match.groupValues[3]} (BC) ${match.groupValues[4]}"
    }

    private fun normalize(value: String): String {
        val trimmed = value.trim()
        val text = BC_TIMESTAMP.matchEntire(trimmed)?.let { match ->
            val bcYear = match.groupValues[1].toLongOrNull()
            if (bcYear == null || bcYear !in 1L..Year.MAX_VALUE.toLong()) {
                throw IllegalArgumentException("Invalid BC timestamp value: $value")
            }
            "${formatIsoYear(1L - bcYear)}${match.groupValues[2]}T${match.groupValues[3]}"
        } ?: LONG_CE_TIMESTAMP.matchEntire(trimmed)?.let { match ->
            "+${match.groupValues[1]}${match.groupValues[2]}T${match.groupValues[3]}"
        } ?: trimmed.replace(' ', 'T')
        return when {
            text.matches(HOUR_OFFSET) -> "$text:00"
            text.matches(COMPACT_OFFSET) -> text.dropLast(2) + ":" + text.takeLast(2)
            else -> text
        }
    }

    private fun formatIsoYear(isoYear: Long): String = when {
        isoYear < 0L -> "-${String.format(Locale.ROOT, "%04d", -isoYear)}"
        isoYear > 9999L -> "+$isoYear"
        else -> String.format(Locale.ROOT, "%04d", isoYear)
    }
}
