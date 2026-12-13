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

import java.time.DateTimeException
import java.time.LocalDateTime
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.Locale

/**
 * Exact port of DuckDB 2.0.1's ICU timezone name resolution (`extension/icu/icu-datefunc.cpp`
 * `GetTimeZoneInternal` / `GetNormalizedTimeZone` and `extension/icu/datetime/timezone.cpp`
 * `TimeZone::TryCreate` / `TryParseCustomOffset`):
 *  1. Exact lookup in IANA + ICU short-ID zone table (`ZoneId.getAvailableZoneIds()` +
 *     `ZoneId.SHORT_IDS`).
 *  2. Custom `GMT[+-]hh[:mm[:ss]]` or `GMT[+-]H..HHmmss` fixed offsets (case-insensitive `GMT`,
 *     up to `±23:59:59`).
 *  3. Case-sensitive `UTC±...` normalization mapped to `Etc/GMT∓H` (extracting the whole-hour
 *     prefix and dropping sub-hour minutes, e.g., `UTC+05:30` -> `Etc/GMT-5` = `+05:00`,
 *     matching DuckDB ICU).
 *  4. Case-insensitive lookup across all IANA + ICU short-ID zone names (e.g., `america/new_york`,
 *     `etc/gmt+5`, `pst`).
 *
 * Ambiguous DST fall-back wall times resolve to the later (standard) offset via
 * `withLaterOffsetAtOverlap()`, matching ICU's `UCAL_WALLTIME_LAST`.
 */
internal object DucklakeDuckdbTimeZoneResolver {

    private const val MICROS_PER_SEC = 1_000_000L

    private val EXACT_ZONE_IDS: Map<String, ZoneId>
    private val LOWERCASE_ZONE_IDS: Map<String, ZoneId>

    init {
        val exact = HashMap<String, ZoneId>(700)
        for (id in ZoneId.getAvailableZoneIds()) {
            exact[id] = ZoneId.of(id)
        }
        for ((shortId, target) in ZoneId.SHORT_IDS) {
            exact.putIfAbsent(shortId, ZoneId.of(target))
        }
        val lower = HashMap<String, ZoneId>(exact.size)
        for ((id, zone) in exact) {
            lower.putIfAbsent(id.lowercase(Locale.ROOT), zone)
        }
        EXACT_ZONE_IDS = exact
        LOWERCASE_ZONE_IDS = lower
    }

    fun resolveNamedZoneToUtcMicros(localMicros: Long, tzName: String): Long? {
        EXACT_ZONE_IDS[tzName]?.let { return applyZoneIdToUtcMicros(localMicros, it) }
        tryParseCustomGmtOffsetSeconds(tzName)?.let { offsetSeconds ->
            return DucklakeDuckdbTemporalParser.checkedSubtractFinite(localMicros, offsetSeconds * MICROS_PER_SEC)
        }
        tryNormalizeUtcOffsetZone(tzName)?.let { return applyZoneIdToUtcMicros(localMicros, it) }
        LOWERCASE_ZONE_IDS[tzName.lowercase(Locale.ROOT)]?.let { return applyZoneIdToUtcMicros(localMicros, it) }
        return null
    }

    private fun applyZoneIdToUtcMicros(localMicros: Long, zoneId: ZoneId): Long? {
        val seconds = Math.floorDiv(localMicros, MICROS_PER_SEC)
        val microsOfSec = Math.floorMod(localMicros, MICROS_PER_SEC).toInt()
        val instant = try {
            LocalDateTime.ofEpochSecond(seconds, microsOfSec * 1_000, ZoneOffset.UTC)
                .atZone(zoneId)
                .withLaterOffsetAtOverlap()
                .toInstant()
        } catch (_: DateTimeException) {
            return null
        }
        val utcMicros = DucklakeDuckdbTemporalParser.tryCombineUnits(
            instant.epochSecond,
            (instant.nano / 1_000).toLong(),
            MICROS_PER_SEC,
        ) ?: return null
        return if (DucklakeDuckdbTemporalParser.isFiniteLong(utcMicros)) utcMicros else null
    }

    /** Exact port of DuckDB 2.0.1 `icu-datefunc.cpp` `GetNormalizedTimeZone` for `UTC±...`. */
    private fun tryNormalizeUtcOffsetZone(tzName: String): ZoneId? {
        if (tzName.length <= 4 || !tzName.startsWith("UTC")) {
            return null
        }
        val invertedSign = when (tzName[3]) {
            '+' -> '-'
            '-' -> '+'
            else -> return null
        }
        for (i in 4 until tzName.length) {
            val ch = tzName[i]
            if (ch != ':' && !DucklakeDuckdbNumericParser.isAsciiDigit(ch)) {
                return null
            }
        }
        var start = 4
        while (start < tzName.length && tzName[start] == '0') {
            start++
        }
        val remainder = tzName.substring(start)
        val colonIdx = remainder.indexOf(':')
        val hoursStr = when {
            colonIdx >= 0 -> remainder.substring(0, colonIdx)
            remainder.length <= 2 -> remainder
            else -> remainder.substring(0, remainder.length - 2)
        }
        val mapped = if (hoursStr.isEmpty()) "Etc/GMT+0" else "Etc/GMT$invertedSign$hoursStr"
        return EXACT_ZONE_IDS[mapped]
    }

    /** Exact port of DuckDB 2.0.1 `datetime/timezone.cpp` `TryParseCustomOffset` for `GMT[+-]...`. */
    private fun tryParseCustomGmtOffsetSeconds(id: String): Long? {
        if (id.length < 5 || !id.regionMatches(0, "GMT", 0, 3, ignoreCase = true)) {
            return null
        }
        val sign = when (id[3]) {
            '+' -> 1L
            '-' -> -1L
            else -> return null
        }
        var pos = 4
        val firstRun = readMax6Digits(id, pos) ?: return null
        var hour = firstRun.first
        val digits = firstRun.second
        pos += digits
        var minute = 0
        var second = 0
        if (pos == id.length) {
            when (digits) {
                1, 2 -> {}
                3, 4 -> {
                    minute = hour % 100
                    hour /= 100
                }
                5, 6 -> {
                    second = hour % 100
                    minute = (hour / 100) % 100
                    hour /= 10_000
                }
                else -> return null
            }
        } else {
            if (digits !in 1..2 || id[pos++] != ':') {
                return null
            }
            val minRun = readMax6Digits(id, pos) ?: return null
            if (minRun.second != 2) {
                return null
            }
            minute = minRun.first
            pos += 2
            if (pos < id.length) {
                if (id[pos++] != ':') {
                    return null
                }
                val secRun = readMax6Digits(id, pos) ?: return null
                if (secRun.second != 2 || pos + 2 != id.length) {
                    return null
                }
                second = secRun.first
            }
        }
        if (hour > 23 || minute > 59 || second > 59) {
            return null
        }
        return sign * ((hour * 60L + minute) * 60L + second)
    }

    private fun readMax6Digits(str: String, start: Int): Pair<Int, Int>? {
        var pos = start
        var acc = 0
        while (pos < str.length && DucklakeDuckdbNumericParser.isAsciiDigit(str[pos])) {
            acc = acc * 10 + (str[pos++] - '0')
            if (pos - start > 6) {
                return null
            }
        }
        val count = pos - start
        return if (count > 0) acc to count else null
    }
}
