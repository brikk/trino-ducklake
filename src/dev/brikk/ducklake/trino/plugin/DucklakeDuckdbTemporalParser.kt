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

import io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone
import io.trino.spi.type.DateType
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.LongTimestampWithTimeZone
import io.trino.spi.type.TimeZoneKey.UTC_KEY
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.Type
import java.time.DateTimeException
import java.time.Instant
import java.time.LocalDate

/**
 * DuckDB 2.0.1-compatible ASCII temporal parsers for `DATE`, `TIMESTAMP(0/3/6/9)`, and
 * `TIMESTAMPTZ`, mirroring upstream `date.cpp`, `time.cpp`, `timestamp.cpp`,
 * `cast_operators.cpp` (`TryConvertDateCast`, `TryConvertTimestampTZ`, `TryCastTimestampBase`),
 * and `extension/icu` (`icu-datefunc.cpp` `GetTimeZoneInternal` / `GetNormalizedTimeZone`,
 * `datetime/timezone.cpp` `TryParseCustomOffset`).
 *
 * Key differences from Java's `LocalDate.parse` / `LocalDateTime.parse`:
 *  - Leading `'+'` on years (`+10000-01-01`, `+2024-01-15`) is rejected (DuckDB accepts unsigned
 *    extended years like `10000-01-01` and `5881580-07-10`, negative years, and ` (BC)` suffix).
 *  - Finite `DATE` range is `-5877641-06-25` (`-2^31 + 2`) .. `5881580-07-10` (`2^31 - 2`),
 *    excluding DuckDB's `±infinity` sentinels (`Int.MIN_VALUE + 1`, `Int.MAX_VALUE`) and
 *    `Int.MIN_VALUE`.
 *  - Finite `TIMESTAMP` / `TIMESTAMPTZ` / `TIMESTAMP_NS` ranges exclude DuckDB's `Long.MAX_VALUE`
 *    and `-Long.MAX_VALUE` infinity sentinels, round away from epoch for `TIMESTAMP(0)` /
 *    `TIMESTAMP(3)`, truncate beyond precision for `TIMESTAMP(6)` / `TIMESTAMP(9)`, ignore
 *    offsets/zones on `TIMESTAMP`, and apply UTC offsets / DuckDB ICU zones on `TIMESTAMPTZ`.
 */
internal object DucklakeDuckdbTemporalParser {

    // Exact DuckDB 2.0.1 date.hpp finite calendar & epoch-day bounds.
    const val DATE_MIN_YEAR: Int = -5877641
    const val DATE_MIN_MONTH: Int = 6
    const val DATE_MIN_DAY: Int = 25
    const val DATE_MAX_YEAR: Int = 5881580
    const val DATE_MAX_MONTH: Int = 7
    const val DATE_MAX_DAY: Int = 10
    const val DATE_MIN_EPOCH_DAY: Int = Int.MIN_VALUE + 2 // -2147483646 (-5877641-06-25)
    const val DATE_MAX_EPOCH_DAY: Int = Int.MAX_VALUE - 1 // +2147483646 ( 5881580-07-10)

    private const val MICROS_PER_SEC = 1_000_000L
    private const val MICROS_PER_MINUTE = 60L * MICROS_PER_SEC
    private const val MICROS_PER_HOUR = 3600L * MICROS_PER_SEC
    private const val MICROS_PER_DAY = 86_400L * MICROS_PER_SEC
    private const val NANOS_PER_MICRO = 1_000L
    private const val NEG_INFINITY_SENTINEL = -Long.MAX_VALUE // -9223372036854775807L

    private val NORMAL_DAYS = intArrayOf(0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)
    private val LEAP_DAYS = intArrayOf(0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)

    fun isFiniteDuckdbEpochDay(epochDay: Int): Boolean =
        epochDay in DATE_MIN_EPOCH_DAY..DATE_MAX_EPOCH_DAY

    /**
     * Exact chronological key for a stats bound. Compare physical fractions before any precision
     * coercion so rounding cannot make inverted row-group bounds look valid. Older Trino stats
     * also use ISO expanded years with a leading `+`; DuckDB itself emits no such prefix.
     */
    fun statKey(type: Type, value: String): Instant? {
        val trimmed = value.trim()
        val text = if (trimmed.startsWith('+') && trimmed.getOrElse(1) { ' ' } in '0'..'9') trimmed.drop(1) else trimmed
        if (type is DateType) {
            return try {
                Instant.ofEpochSecond(parseDate(text) * 86_400L)
            }
            catch (_: DateTimeException) {
                null
            }
            catch (_: ArithmeticException) {
                null
            }
        }
        val parsed = tryConvertTimestamp(text, useOffset = type is TimestampWithTimeZoneType, captureNanos = true)
        if (parsed.status != ParseStatus.SUCCESS) {
            return null
        }
        if (type is TimestampWithTimeZoneType && !fitsTrinoZonedMillis(Math.floorDiv(parsed.micros, 1_000L))) {
            return null
        }
        if (type is TimestampType && type.precision == 9) {
            try {
                validateNanosRange(parsed.micros, parsed.nanos, text)
            }
            catch (_: ArithmeticException) {
                return null
            }
        }
        val seconds = Math.floorDiv(parsed.micros, MICROS_PER_SEC)
        val nanos = Math.floorMod(parsed.micros, MICROS_PER_SEC) * NANOS_PER_MICRO + parsed.nanos
        return Instant.ofEpochSecond(seconds, nanos)
    }

    fun parseDate(value: String): Long {
        val dateRes = tryConvertDate(value)
        if (dateRes.status != ParseStatus.SUCCESS) {
            throwTemporalStatus(dateRes.status, value, "DATE")
        }
        val afterSpaces = skipAsciiSpaces(value, dateRes.endPos)
        if (afterSpaces == value.length) {
            return dateRes.epochDay
        }
        // Mirror cast_operators.cpp TryConvertDateCast(strict = false): accept valid timestamp suffixes
        // and return the parsed date part (without day rollover for 24:00:00).
        val tsCheck = tryConvertTimestamp(value, useOffset = false, captureNanos = false)
        if (tsCheck.status == ParseStatus.SUCCESS) {
            return dateRes.epochDay
        }
        if (tsCheck.status == ParseStatus.ERROR_RANGE) {
            val placeholder = "2000-01-01" + value.substring(dateRes.endPos)
            val suffixCheck = tryConvertTimestamp(placeholder, useOffset = false, captureNanos = false)
            if (suffixCheck.status == ParseStatus.SUCCESS) {
                return dateRes.epochDay
            }
            throwTemporalStatus(suffixCheck.status, value, "DATE")
        }
        throwTemporalStatus(ParseStatus.ERROR_FORMAT, value, "DATE")
    }

    fun parseTimestamp(type: TimestampType, value: String): Any {
        val captureNanos = type.precision > 6
        val parsed = tryConvertTimestamp(value, useOffset = false, captureNanos = captureNanos)
        checkTimestampSuccess(parsed, value, type.displayName)
        return when (type.precision) {
            0 -> roundAwayFromEpoch(parsed.micros, 1_000_000L, value, type.displayName)
            3 -> roundAwayFromEpoch(parsed.micros, 1_000L, value, type.displayName)
            6 -> parsed.micros
            9 -> {
                validateNanosRange(parsed.micros, parsed.nanos, value)
                LongTimestamp(parsed.micros, parsed.nanos * 1_000)
            }
            else -> if (type.isShort) parsed.micros else LongTimestamp(parsed.micros, parsed.nanos * 1_000)
        }
    }

    fun parseTimestampWithTimeZone(
        type: TimestampWithTimeZoneType,
        value: String,
        requireExplicitTimeZone: Boolean = false,
    ): Any {
        val parsed = tryConvertTimestamp(value, useOffset = true, captureNanos = false)
        checkTimestampSuccess(parsed, value, type.displayName)
        if (requireExplicitTimeZone && !parsed.hasExplicitZone) {
            throw UnsupportedOperationException(
                "Zone-less ${type.displayName} Hive partition value is unsupported " +
                    "(requires an explicit timezone offset or zone name): $value",
            )
        }
        val micros = parsed.micros
        val millis = Math.floorDiv(micros, 1_000L)
        // Trino packs epochMillis into 52 signed bits alongside the 12-bit TimeZoneKey in both
        // short (LongBlock) and long (Fixed12Block) TIMESTAMP WITH TIME ZONE encodings; Trino 484
        // enforces this in LongTimestampWithTimeZone.<init>, while Trino 483 silently truncates in
        // writeObject. Fail loud identically on both runtimes instead of wrapping years.
        if (!fitsTrinoZonedMillis(millis)) {
            throw ArithmeticException("${type.displayName} partition value exceeds Trino 52-bit millis range: $value")
        }
        val picos = Math.floorMod(micros, 1_000L).toInt() * 1_000_000
        return if (type.isShort) {
            packDateTimeWithZone(millis, UTC_KEY)
        } else {
            LongTimestampWithTimeZone.fromEpochMillisAndFraction(millis, picos, UTC_KEY)
        }
    }

    private fun fitsTrinoZonedMillis(millis: Long): Boolean =
        ((millis shl 12) shr 12) == millis

    private fun checkTimestampSuccess(parsed: TimestampParseResult, value: String, typeName: String) {
        if (parsed.status == ParseStatus.UNSUPPORTED_ZONE) {
            throw UnsupportedOperationException(
                "Named/region $typeName timezone '${parsed.unsupportedZoneName}' is not supported " +
                    "(rules depend on ICU tzdata); use an explicit numeric UTC offset (+HH:MM, Z) " +
                    "or fixed UTC/GMT/Etc/GMT offset: $value",
            )
        }
        if (parsed.status != ParseStatus.SUCCESS) {
            throwTemporalStatus(parsed.status, value, typeName)
        }
    }

    private fun throwTemporalStatus(status: ParseStatus, value: String, typeName: String): Nothing {
        if (status == ParseStatus.ERROR_RANGE) {
            throw ArithmeticException("$typeName partition value out of DuckDB range: $value")
        }
        val detail = if (status == ParseStatus.INFINITE) {
            "Infinite $typeName value is not representable in Trino: $value"
        } else {
            "Invalid $typeName partition value: $value"
        }
        throw DateTimeException(detail)
    }

    private fun roundAwayFromEpoch(micros: Long, powerOfTen: Long, value: String, typeName: String): Long {
        val scaling = powerOfTen / 2L
        var q = micros / scaling
        q = if (q < 0L) q - 1L else q + 1L
        val roundedUnits = q / 2L
        val roundedMicros = try {
            Math.multiplyExact(roundedUnits, powerOfTen)
        } catch (e: ArithmeticException) {
            throw ArithmeticException("$typeName partition value overflows on rounding: $value").apply { initCause(e) }
        }
        if (!isFiniteLong(roundedMicros)) {
            throw ArithmeticException("$typeName partition value overflows DuckDB finite range: $value")
        }
        return roundedMicros
    }

    private fun validateNanosRange(micros: Long, nanos: Int, value: String) {
        val totalNanos = try {
            if (micros < 0L && nanos > 0) {
                Math.subtractExact(Math.multiplyExact(micros + 1L, NANOS_PER_MICRO), NANOS_PER_MICRO - nanos)
            } else {
                Math.addExact(Math.multiplyExact(micros, NANOS_PER_MICRO), nanos.toLong())
            }
        } catch (e: ArithmeticException) {
            throw ArithmeticException("TIMESTAMP(9) partition value overflows INT64 nanoseconds: $value").apply { initCause(e) }
        }
        if (!isFiniteLong(totalNanos)) {
            throw ArithmeticException("TIMESTAMP(9) partition value hits DuckDB infinity sentinel: $value")
        }
    }

    private enum class ParseStatus { SUCCESS, ERROR_FORMAT, ERROR_RANGE, INFINITE, UNSUPPORTED_ZONE }

    private data class DateParseResult(
        val status: ParseStatus,
        val epochDay: Long = 0L,
        val endPos: Int = 0,
        val isSpecial: Boolean = false,
    )

    private data class TimestampParseResult(
        val status: ParseStatus,
        val micros: Long = 0L,
        val nanos: Int = 0,
        val hasExplicitZone: Boolean = false,
        val unsupportedZoneName: String? = null,
    )

    private data class TimeParseResult(
        val ok: Boolean,
        val micros: Long = 0L,
        val nanos: Int = 0,
        val endPos: Int = 0,
    )

    private data class OffsetParseResult(
        val ok: Boolean,
        val hh: Int = 0,
        val mm: Int = 0,
        val ss: Int = 0,
        val endPos: Int = 0,
    )

    /** Exact port of DuckDB 2.0.1 `Date::TryConvertDate(strict = false)`. */
    private fun tryConvertDate(str: String): DateParseResult {
        val len = str.length
        var pos = skipAsciiSpaces(str, 0)
        if (pos >= len) {
            return DateParseResult(ParseStatus.ERROR_FORMAT)
        }
        var yearNeg = false
        if (str[pos] == '-') {
            yearNeg = true
            pos++
            if (pos >= len) {
                return DateParseResult(ParseStatus.ERROR_FORMAT)
            }
        }
        if (!DucklakeDuckdbNumericParser.isAsciiDigit(str[pos])) {
            return parseSpecialDate(str, pos, len)
        }
        var year = 0
        while (pos < len && DucklakeDuckdbNumericParser.isAsciiDigit(str[pos])) {
            if (year >= 100_000_000) {
                return DateParseResult(ParseStatus.ERROR_RANGE)
            }
            year = year * 10 + (str[pos++] - '0')
        }
        if (yearNeg) {
            year = -year
        }
        if (pos >= len) {
            return DateParseResult(ParseStatus.ERROR_FORMAT)
        }
        val sep = str[pos++]
        if (!isDateSeparator(sep)) {
            return DateParseResult(ParseStatus.ERROR_FORMAT)
        }
        val monthPair = parseDoubleDigit(str, pos, len) ?: return DateParseResult(ParseStatus.ERROR_FORMAT)
        val month = monthPair.first
        pos = monthPair.second
        if (pos >= len || str[pos++] != sep || pos >= len) {
            return DateParseResult(ParseStatus.ERROR_FORMAT)
        }
        val dayPair = parseDoubleDigit(str, pos, len) ?: return DateParseResult(ParseStatus.ERROR_FORMAT)
        val day = dayPair.first
        pos = dayPair.second

        if (hasBcSuffix(str, pos, len)) {
            if (yearNeg || year == 0) {
                return DateParseResult(ParseStatus.ERROR_FORMAT)
            }
            year = -year + 1
            pos += 5
        }
        if (pos < len && DucklakeDuckdbNumericParser.isAsciiDigit(str[pos])) {
            return DateParseResult(ParseStatus.ERROR_FORMAT)
        }
        if (!isValidDuckdbDate(year, month, day)) {
            return DateParseResult(ParseStatus.ERROR_RANGE)
        }
        val epochDay = LocalDate.of(year, month, day).toEpochDay()
        return DateParseResult(ParseStatus.SUCCESS, epochDay = epochDay, endPos = pos)
    }

    private fun parseSpecialDate(str: String, start: Int, len: Int): DateParseResult {
        val afterInf = matchSpecialKeyword(str, start, len, "infinity", 3)
        if (afterInf >= 0) {
            val end = skipAsciiSpaces(str, afterInf)
            return if (end == len) DateParseResult(ParseStatus.INFINITE, endPos = end, isSpecial = true)
            else DateParseResult(ParseStatus.ERROR_FORMAT)
        }
        val afterEpoch = matchSpecialKeyword(str, start, len, "epoch", 5)
        if (afterEpoch >= 0) {
            val end = skipAsciiSpaces(str, afterEpoch)
            return if (end == len) DateParseResult(ParseStatus.SUCCESS, epochDay = 0L, endPos = end, isSpecial = true)
            else DateParseResult(ParseStatus.ERROR_FORMAT)
        }
        return DateParseResult(ParseStatus.ERROR_FORMAT)
    }

    private fun matchSpecialKeyword(str: String, start: Int, len: Int, keyword: String, abbrLen: Int): Int {
        var p = start
        var k = 0
        while (p < len && k < keyword.length) {
            if (asciiLower(str[p]) != keyword[k]) {
                return -1
            }
            p++
            k++
        }
        return if (k == keyword.length || k == abbrLen) p else -1
    }

    /** Exact port of DuckDB 2.0.1 `Timestamp::TryConvertTimestampTZ`. */
    private fun tryConvertTimestamp(str: String, useOffset: Boolean, captureNanos: Boolean): TimestampParseResult {
        val len = str.length
        val dateRes = tryConvertDate(str)
        if (dateRes.status != ParseStatus.SUCCESS) {
            return TimestampParseResult(dateRes.status)
        }
        var pos = dateRes.endPos
        if (pos == len) {
            val micros = tryCombineUnits(dateRes.epochDay, 0L, MICROS_PER_DAY)
                ?: return TimestampParseResult(ParseStatus.ERROR_RANGE)
            return if (isFiniteLong(micros)) {
                TimestampParseResult(ParseStatus.SUCCESS, micros, 0, hasExplicitZone = dateRes.isSpecial)
            } else {
                TimestampParseResult(ParseStatus.ERROR_RANGE)
            }
        }
        if (str[pos] == ' ' || str[pos] == 'T') {
            pos++
        }
        val timeEnd = timestampTimeEnd(str, pos, len)
        val timeRes = parseTimeInterval(str, pos, timeEnd, captureNanos)
        if (!timeRes.ok || timeRes.endPos != timeEnd) {
            return TimestampParseResult(ParseStatus.ERROR_FORMAT)
        }
        if (timeRes.micros > MICROS_PER_DAY) {
            return TimestampParseResult(ParseStatus.ERROR_RANGE)
        }
        pos = timeEnd
        var micros = tryCombineUnits(dateRes.epochDay, timeRes.micros, MICROS_PER_DAY)
            ?: return TimestampParseResult(ParseStatus.ERROR_RANGE)
        if (!isFiniteLong(micros)) {
            return TimestampParseResult(ParseStatus.ERROR_RANGE)
        }
        var hasExplicitZone = false
        if (pos < len) {
            val suffix = applyTimestampSuffix(str, pos, len, micros, useOffset)
            if (suffix.status != ParseStatus.SUCCESS) {
                return suffix
            }
            micros = suffix.micros
            hasExplicitZone = suffix.hasExplicitZone
        }
        return TimestampParseResult(ParseStatus.SUCCESS, micros, timeRes.nanos, hasExplicitZone)
    }

    private fun applyTimestampSuffix(
        str: String,
        start: Int,
        len: Int,
        baseMicros: Long,
        useOffset: Boolean,
    ): TimestampParseResult {
        var pos = start
        var micros = baseMicros
        var hasExplicitZone = false
        if (str[pos] == 'Z') {
            pos++
            hasExplicitZone = true
        } else {
            val offsetRes = tryParseUtcOffset(str, pos, len)
            if (offsetRes.ok) {
                pos = offsetRes.endPos
                hasExplicitZone = true
                if (useOffset) {
                    val delta = offsetRes.hh.toLong() * MICROS_PER_HOUR +
                        offsetRes.mm.toLong() * MICROS_PER_MINUTE +
                        offsetRes.ss.toLong() * MICROS_PER_SEC
                    micros = checkedSubtractFinite(micros, delta)
                        ?: return TimestampParseResult(ParseStatus.ERROR_RANGE)
                }
            } else {
                if (str[pos++] != ' ') {
                    return TimestampParseResult(ParseStatus.ERROR_FORMAT)
                }
                val tzStart = pos
                while (pos < len && isTimeZoneChar(str[pos])) {
                    pos++
                }
                val tzName = str.substring(tzStart, pos)
                pos = skipAsciiSpaces(str, pos)
                if (pos < len) {
                    return TimestampParseResult(ParseStatus.ERROR_FORMAT)
                }
                if (tzName.isEmpty()) {
                    return TimestampParseResult(ParseStatus.SUCCESS, micros, hasExplicitZone = false)
                }
                if (!useOffset) {
                    return TimestampParseResult(ParseStatus.SUCCESS, micros, hasExplicitZone = true)
                }
                return mapZoneResolveResult(
                    DucklakeDuckdbTimeZoneResolver.resolveNamedZoneToUtcMicros(micros, tzName),
                )
            }
        }
        pos = skipAsciiSpaces(str, pos)
        if (pos < len) {
            return TimestampParseResult(ParseStatus.ERROR_FORMAT)
        }
        return TimestampParseResult(ParseStatus.SUCCESS, micros, hasExplicitZone = hasExplicitZone)
    }

    private fun mapZoneResolveResult(res: DucklakeDuckdbTimeZoneResolver.ZoneResolveResult): TimestampParseResult =
        when (res) {
            is DucklakeDuckdbTimeZoneResolver.ZoneResolveResult.Resolved ->
                TimestampParseResult(ParseStatus.SUCCESS, res.utcMicros, hasExplicitZone = true)
            DucklakeDuckdbTimeZoneResolver.ZoneResolveResult.OutOfRange ->
                TimestampParseResult(ParseStatus.ERROR_RANGE)
            DucklakeDuckdbTimeZoneResolver.ZoneResolveResult.InvalidFormat ->
                TimestampParseResult(ParseStatus.ERROR_FORMAT)
            is DucklakeDuckdbTimeZoneResolver.ZoneResolveResult.UnsupportedNamedZone ->
                TimestampParseResult(
                    ParseStatus.UNSUPPORTED_ZONE,
                    hasExplicitZone = true,
                    unsupportedZoneName = res.tzName,
                )
        }

    private fun timestampTimeEnd(str: String, start: Int, len: Int): Int {
        var pos = skipAsciiSpaces(str, start)
        while (pos < len && !canStartTimestampSuffix(str[pos])) {
            pos++
        }
        return pos
    }

    private fun canStartTimestampSuffix(c: Char): Boolean =
        c == 'Z' || c == '+' || c == '-' || DucklakeDuckdbNumericParser.isAsciiSpace(c)

    /** Exact port of DuckDB 2.0.1 `Time::TryConvertInternal(strict = false)`. */
    private fun parseTimeInterval(str: String, start: Int, end: Int, captureNanos: Boolean): TimeParseResult {
        var pos = skipAsciiSpaces(str, start, end)
        if (pos >= end || !DucklakeDuckdbNumericParser.isAsciiDigit(str[pos])) {
            return TimeParseResult(false)
        }
        var hour = 0L
        var hourDigits = 0
        while (pos < end && DucklakeDuckdbNumericParser.isAsciiDigit(str[pos])) {
            if (hourDigits >= 10) {
                return TimeParseResult(false)
            }
            hour = hour * 10L + (str[pos++] - '0')
            hourDigits++
        }
        if (pos >= end || str[pos++] != ':') {
            return TimeParseResult(false)
        }
        var min = 0
        if (pos < end) {
            val m = parseDoubleDigit(str, pos, end) ?: return TimeParseResult(false)
            min = m.first
            pos = m.second
            if (min !in 0..59) {
                return TimeParseResult(false)
            }
        }
        var sec = 0
        if (pos < end) {
            if (str[pos++] != ':') {
                return TimeParseResult(false)
            }
            if (pos < end) {
                val s = parseDoubleDigit(str, pos, end) ?: return TimeParseResult(false)
                sec = s.first
                pos = s.second
                if (sec !in 0..59) {
                    return TimeParseResult(false)
                }
            }
        }
        var subMicros = 0
        var subNanos = 0
        if (pos < end && str[pos] == '.') {
            pos++
            var mult = if (captureNanos) 100_000_000 else 100_000
            var acc = 0
            while (pos < end && DucklakeDuckdbNumericParser.isAsciiDigit(str[pos])) {
                if (mult > 0) {
                    acc += (str[pos] - '0') * mult
                    mult /= 10
                }
                pos++
            }
            if (captureNanos) {
                subNanos = acc % 1_000
                subMicros = acc / 1_000
            } else {
                subMicros = acc
            }
        }
        val totalMicros = try {
            val subHour = min.toLong() * MICROS_PER_MINUTE + sec.toLong() * MICROS_PER_SEC + subMicros.toLong()
            Math.addExact(Math.multiplyExact(hour, MICROS_PER_HOUR), subHour)
        } catch (_: ArithmeticException) {
            return TimeParseResult(false)
        }
        return TimeParseResult(true, totalMicros, subNanos, pos)
    }

    /** Exact port of DuckDB 2.0.1 `Timestamp::TryParseUTCOffset(strict = true)`. */
    private fun tryParseUtcOffset(str: String, start: Int, len: Int): OffsetParseResult {
        if (start + 3 > len) {
            return OffsetParseResult(false)
        }
        val signChar = str[start]
        if (signChar != '+' && signChar != '-') {
            return OffsetParseResult(false)
        }
        val sign = if (signChar == '-') -1 else 1
        var pos = start + 1
        val hh = parseTwoStrictDigits(str, pos, len) ?: return OffsetParseResult(false)
        pos += 2
        if (pos >= len) {
            return OffsetParseResult(true, hh = sign * hh, endPos = pos)
        }
        val colonsUsed = str[pos] == ':'
        if (colonsUsed) {
            pos++
        }
        val mm = parseTwoStrictDigits(str, pos, len)
        if (mm == null) {
            return if (colonsUsed) OffsetParseResult(false) else OffsetParseResult(true, hh = sign * hh, endPos = pos)
        }
        pos += 2
        if (pos >= len || !colonsUsed || str[pos] != ':') {
            return OffsetParseResult(true, hh = sign * hh, mm = sign * mm, endPos = pos)
        }
        pos++
        val ss = parseTwoStrictDigits(str, pos, len) ?: return OffsetParseResult(false)
        pos += 2
        return OffsetParseResult(true, hh = sign * hh, mm = sign * mm, ss = sign * ss, endPos = pos)
    }

    private fun parseTwoStrictDigits(str: String, pos: Int, len: Int): Int? {
        if (pos + 2 > len ||
            !DucklakeDuckdbNumericParser.isAsciiDigit(str[pos]) ||
            !DucklakeDuckdbNumericParser.isAsciiDigit(str[pos + 1])
        ) {
            return null
        }
        return (str[pos] - '0') * 10 + (str[pos + 1] - '0')
    }

    private fun parseDoubleDigit(str: String, start: Int, end: Int): Pair<Int, Int>? {
        if (start >= end || !DucklakeDuckdbNumericParser.isAsciiDigit(str[start])) {
            return null
        }
        var value = str[start] - '0'
        var pos = start + 1
        if (pos < end && DucklakeDuckdbNumericParser.isAsciiDigit(str[pos])) {
            value = value * 10 + (str[pos++] - '0')
        }
        return value to pos
    }

    private fun hasBcSuffix(str: String, pos: Int, len: Int): Boolean =
        len - pos >= 5 &&
            DucklakeDuckdbNumericParser.isAsciiSpace(str[pos]) &&
            str[pos + 1] == '(' &&
            asciiLower(str[pos + 2]) == 'b' &&
            asciiLower(str[pos + 3]) == 'c' &&
            str[pos + 4] == ')'

    private fun isDateSeparator(c: Char): Boolean = c == ' ' || c == '-' || c == '/' || c == '\\'

    private fun isValidDuckdbDate(year: Int, month: Int, day: Int): Boolean {
        if (month !in 1..12 || day < 1) {
            return false
        }
        if (compareYmd(year, month, day, DATE_MIN_YEAR, DATE_MIN_MONTH, DATE_MIN_DAY) < 0) {
            return false
        }
        if (compareYmd(year, month, day, DATE_MAX_YEAR, DATE_MAX_MONTH, DATE_MAX_DAY) > 0) {
            return false
        }
        val maxDay = if (isLeapYear(year)) LEAP_DAYS[month] else NORMAL_DAYS[month]
        return day <= maxDay
    }

    private fun compareYmd(y1: Int, m1: Int, d1: Int, y2: Int, m2: Int, d2: Int): Int {
        if (y1 != y2) return y1.compareTo(y2)
        if (m1 != m2) return m1.compareTo(m2)
        return d1.compareTo(d2)
    }

    private fun isLeapYear(year: Int): Boolean = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)

    internal fun tryCombineUnits(whole: Long, part: Long, unit: Long): Long? = try {
        Math.addExact(Math.multiplyExact(whole, unit), part)
    } catch (_: ArithmeticException) {
        if (whole >= 0L) {
            null
        } else {
            try {
                Math.addExact(Math.multiplyExact(whole + 1L, unit), part - unit)
            } catch (_: ArithmeticException) {
                null
            }
        }
    }

    internal fun checkedSubtractFinite(lhs: Long, rhs: Long): Long? = try {
        val diff = Math.subtractExact(lhs, rhs)
        if (isFiniteLong(diff)) diff else null
    } catch (_: ArithmeticException) {
        null
    }

    internal fun isFiniteLong(value: Long): Boolean = value != Long.MAX_VALUE && value != NEG_INFINITY_SENTINEL

    private fun skipAsciiSpaces(str: String, start: Int, end: Int = str.length): Int {
        var pos = start
        while (pos < end && DucklakeDuckdbNumericParser.isAsciiSpace(str[pos])) {
            pos++
        }
        return pos
    }

    private fun isTimeZoneChar(c: Char): Boolean =
        (c in 'A'..'Z') || (c in 'a'..'z') || (c in '0'..'9') || c == '_' || c == '/' || c == '+' || c == '-' || c == ':'

    private fun asciiLower(c: Char): Char = if (c in 'A'..'Z') (c.code + 32).toChar() else c
}
