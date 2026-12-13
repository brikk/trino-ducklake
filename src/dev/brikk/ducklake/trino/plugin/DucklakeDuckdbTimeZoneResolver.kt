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

import java.util.Locale

/**
 * Rule-independent, JDK-tzdb-free timezone resolver for DuckDB 2.0.1 `TIMESTAMPTZ` literals.
 *
 * Accepts ONLY mathematically fixed, tzdata-independent zones whose semantics are guaranteed
 * identical to DuckDB 2.0.1's pinned ICU rules across every JDK version:
 *  1. Fixed zero-offset UTC/GMT aliases (case-insensitive, matching DuckDB `pg_timezone_names()`):
 *     `UTC`, `GMT`, `GMT0`, `Etc/UTC`, `Etc/GMT`, `Etc/GMT0`, `Etc/Universal`, `Etc/Zulu`,
 *     `Etc/UCT`, `Etc/Greenwich`, `Universal`, `Zulu`, `UCT`, `Greenwich`.
 *  2. Fixed `Etc/GMT[+-]H` integer-hour offsets (case-insensitive, POSIX inverted sign:
 *     `Etc/GMT+0`/`Etc/GMT-0` = 0, `Etc/GMT+1..+12` = `-1h..-12h`, `Etc/GMT-1..-14` = `+1h..+14h`).
 *  3. DuckDB ICU custom `GMT[+-]hh[:mm[:ss]]` / `GMT[+-]H..HHmmss` fixed offsets
 *     (case-insensitive `GMT`, `0..23:0..59:0..59`; `datetime/timezone.cpp` `TryParseCustomOffset`).
 *  4. DuckDB ICU case-sensitive `UTC[+-]...` normalization mapped to `Etc/GMT∓H` (whole-hour
 *     prefix only, dropping sub-hour minutes, e.g., `UTC+05:30` -> `Etc/GMT-5` = `+05:00`;
 *     `icu-datefunc.cpp` `GetNormalizedTimeZone`).
 *
 * All region/named/abbreviated zones (e.g., `Africa/Casablanca`, `America/Vancouver`,
 * `America/New_York`, `Europe/Berlin`, `PST`) depend on ICU tzdata rules that can diverge from
 * runtime JDK tzdb across JDK releases, and are therefore refused explicitly as unsupported rather
 * than evaluated with runtime JDK rules.
 */
internal object DucklakeDuckdbTimeZoneResolver {

    private const val MICROS_PER_SEC = 1_000_000L
    private const val SECONDS_PER_HOUR = 3_600L

    private val ZERO_OFFSET_ALIASES: Set<String> = setOf(
        "utc",
        "gmt",
        "gmt0",
        "etc/utc",
        "etc/gmt",
        "etc/gmt0",
        "etc/universal",
        "etc/zulu",
        "etc/uct",
        "etc/greenwich",
        "universal",
        "zulu",
        "uct",
        "greenwich",
    )

    internal sealed class ZoneResolveResult {
        data class Resolved(val utcMicros: Long) : ZoneResolveResult()
        data object OutOfRange : ZoneResolveResult()
        data object InvalidFormat : ZoneResolveResult()
        data class UnsupportedNamedZone(val tzName: String) : ZoneResolveResult()
    }

    fun resolveNamedZoneToUtcMicros(localMicros: Long, tzName: String): ZoneResolveResult {
        val lower = tzName.lowercase(Locale.ROOT)
        if (lower in ZERO_OFFSET_ALIASES) {
            return ZoneResolveResult.Resolved(localMicros)
        }
        if (lower.startsWith("etc/gmt")) {
            val offsetSeconds = tryParseEtcGmtOffsetSeconds(tzName) ?: return ZoneResolveResult.InvalidFormat
            return subtractOffset(localMicros, offsetSeconds)
        }
        if (hasSignedPrefix(lower, "gmt")) {
            val offsetSeconds = tryParseCustomGmtOffsetSeconds(tzName) ?: return ZoneResolveResult.InvalidFormat
            return subtractOffset(localMicros, offsetSeconds)
        }
        if (hasSignedPrefix(lower, "utc")) {
            val offsetSeconds = tryNormalizeUtcOffsetSeconds(tzName) ?: return ZoneResolveResult.InvalidFormat
            return subtractOffset(localMicros, offsetSeconds)
        }
        if (isDisallowedSpaceZoneSyntax(tzName)) {
            return ZoneResolveResult.InvalidFormat
        }
        return ZoneResolveResult.UnsupportedNamedZone(tzName)
    }

    private fun hasSignedPrefix(lower: String, prefix: String): Boolean {
        if (lower.length <= prefix.length || !lower.startsWith(prefix)) {
            return false
        }
        val sign = lower[prefix.length]
        return sign == '+' || sign == '-'
    }

    private fun subtractOffset(localMicros: Long, offsetSeconds: Long): ZoneResolveResult {
        val shifted = DucklakeDuckdbTemporalParser.checkedSubtractFinite(localMicros, offsetSeconds * MICROS_PER_SEC)
            ?: return ZoneResolveResult.OutOfRange
        return ZoneResolveResult.Resolved(shifted)
    }

    private fun isDisallowedSpaceZoneSyntax(tzName: String): Boolean {
        val first = tzName[0]
        if (first == '+' || first == '-') {
            return true
        }
        return tzName == "Z" || tzName == "UT" || tzName.startsWith("UT+") || tzName.startsWith("UT-")
    }

    /** Fixed `Etc/GMT[+-]H` integer-hour offset (POSIX inverted sign; no leading zeros on non-zero hours). */
    private fun tryParseEtcGmtOffsetSeconds(id: String): Long? {
        if (!id.regionMatches(0, "Etc/GMT", 0, 7, ignoreCase = true) || id.length < 9) {
            return null
        }
        val signChar = id[7]
        val hoursPart = id.substring(8)
        if (hoursPart == "0" && (signChar == '+' || signChar == '-')) {
            return 0L
        }
        if (hoursPart[0] == '0' || hoursPart.any { !DucklakeDuckdbNumericParser.isAsciiDigit(it) }) {
            return null
        }
        val hours = hoursPart.toIntOrNull() ?: return null
        return when (signChar) {
            '+' -> if (hours in 1..12) -hours * SECONDS_PER_HOUR else null
            '-' -> if (hours in 1..14) hours * SECONDS_PER_HOUR else null
            else -> null
        }
    }

    /** Exact port of DuckDB 2.0.1 `icu-datefunc.cpp` `GetNormalizedTimeZone` for `UTC±...`. */
    private fun tryNormalizeUtcOffsetSeconds(tzName: String): Long? {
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
        if (hoursStr.isEmpty()) {
            return 0L
        }
        return tryParseEtcGmtOffsetSeconds("Etc/GMT$invertedSign$hoursStr")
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
