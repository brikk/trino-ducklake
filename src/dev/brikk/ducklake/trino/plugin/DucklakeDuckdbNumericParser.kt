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
import java.math.BigInteger
import java.util.Locale

/**
 * DuckDB 2.0.1-compatible ASCII string-to-integer and string-to-decimal conversions shared across
 * Hive `add_files` registration, partition pruning, catalog-vs-Hive agreement, and projection.
 *
 * Mirrors DuckDB's `TrySimpleIntegerCast<T, true>(strict = false)` (`integer_cast_operator.hpp`)
 * and `TryDecimalStringCast<StoreType>(width, scale)` (`decimal_cast_operators.hpp`) so Trino
 * accepts/rejects the exact same ASCII lexical forms and computes the exact same values (including
 * physical decimal store-width cutoffs, exponent handling, half-away-from-zero rounding, hex/binary
 * integer literals, and signed integer fractional/exponent rounding).
 */
internal object DucklakeDuckdbNumericParser {

    private const val MAX_INT_DECIMAL_DIGITS = 32768L // -NumericLimits<int16_t>::Minimum()
    private const val INT64_DIGITS = 19L // NumericLimits<int64_t>::Digits()
    private const val UINT64_DIGITS = 20L // NumericLimits<uint64_t>::Digits()
    private const val UINT8_MAX = 255L
    private const val UINT16_MAX = 65_535L
    private const val UINT32_MAX = 4_294_967_295L

    private val POWERS_OF_TEN_LONG: LongArray = LongArray(19).apply {
        this[0] = 1L
        for (i in 1..18) {
            this[i] = this[i - 1] * 10L
        }
    }

    private val POWERS_OF_TEN_BIG: Array<BigInteger> = Array(39) { BigInteger.TEN.pow(it) }
    private val HUGEINT_MAX: BigInteger = BigInteger.ONE.shiftLeft(127).subtract(BigInteger.ONE)
    private val HUGEINT_MIN: BigInteger = BigInteger.ONE.shiftLeft(127).negate()
    private val HUGEINT_MAX_DIV_10: BigInteger = HUGEINT_MAX.divide(BigInteger.TEN)
    private val HUGEINT_MIN_DIV_10: BigInteger = HUGEINT_MIN.divide(BigInteger.TEN)
    private val FIVE_BIG: BigInteger = BigInteger.valueOf(5L)

    fun isAsciiSpace(c: Char): Boolean =
        c == ' ' || c == '\t' || c == '\n' || c == '\u000B' || c == '\u000C' || c == '\r'

    fun isAsciiDigit(c: Char): Boolean = c in '0'..'9'

    fun parseSignedInteger(value: String, minValue: Long, maxValue: Long, typeName: String): Long {
        val simple = SimpleIntegerOps(minValue, maxValue)
        if (tryIntegerCast(value, isSigned = true, allowExponent = false, ops = simple)) {
            return simple.result
        }
        val decimal = IntegerDecimalOps(minValue, maxValue)
        if (tryIntegerCast(value, isSigned = true, allowExponent = true, ops = decimal)) {
            return decimal.result
        }
        throw NumberFormatException("Invalid $typeName partition value: $value")
    }

    /**
     * Parses a DuckDB unsigned integer (`uint8`/`uint16`/`uint32`/`uint64`) using DuckDB 2.0.1's
     * `TrySimpleIntegerCast<uintN_t, false>(strict = false)` and returns canonical base-10 text,
     * or `null` if invalid or out of range. Does NOT handle `uint128` (kept strictly digits-only
     * in [DucklakePartitionComputer.tryCanonicalizeUint128]).
     */
    fun tryParseUnsignedCanonical(catalogColumnType: String?, value: String): String? =
        when (catalogColumnType?.trim()?.lowercase(Locale.ROOT)) {
            "uint8" -> tryParseUnsignedNarrow(value, UINT8_MAX)?.toString()
            "uint16" -> tryParseUnsignedNarrow(value, UINT16_MAX)?.toString()
            "uint32" -> tryParseUnsignedNarrow(value, UINT32_MAX)?.toString()
            "uint64" -> tryParseUInt64(value)?.toString()
            else -> null
        }

    /**
     * Parses a DuckLake unsigned integer (`uint8`/`uint16`/`uint32`/`uint64`) using DuckDB 2.0.1's
     * `TrySimpleIntegerCast<uintN_t, false>` and returns Trino's native representation (`Long` for
     * `SMALLINT`/`INTEGER`/`BIGINT`, `Int128` for `DECIMAL(20, 0)`).
     */
    fun parseUnsignedAsTrinoValue(catalogColumnType: String, value: String): Any {
        val normalized = catalogColumnType.trim().lowercase(Locale.ROOT)
        val parsed: Any? = when (normalized) {
            "uint8" -> tryParseUnsignedNarrow(value, UINT8_MAX)
            "uint16" -> tryParseUnsignedNarrow(value, UINT16_MAX)
            "uint32" -> tryParseUnsignedNarrow(value, UINT32_MAX)
            "uint64" -> tryParseUInt64(value)?.let { Int128.valueOf(0L, it.toLong()) }
            else -> null
        }
        return parsed ?: throw NumberFormatException("Invalid $normalized partition value: $value")
    }

    private fun tryParseUnsignedNarrow(value: String, maxUnsigned: Long): Long? {
        val simple = SimpleIntegerOps(0L, maxUnsigned)
        if (tryIntegerCast(value, isSigned = false, allowExponent = false, ops = simple)) {
            return simple.result
        }
        val decimal = IntegerDecimalOps(0L, maxUnsigned)
        if (tryIntegerCast(value, isSigned = false, allowExponent = true, ops = decimal)) {
            return decimal.result
        }
        return null
    }

    private fun tryParseUInt64(value: String): ULong? {
        val simple = SimpleUnsignedLongOps()
        if (tryIntegerCast(value, isSigned = false, allowExponent = false, ops = simple)) {
            return simple.result
        }
        val decimal = UnsignedLongDecimalOps()
        if (tryIntegerCast(value, isSigned = false, allowExponent = true, ops = decimal)) {
            return decimal.result
        }
        return null
    }

    /**
     * Parses a DuckDB `HUGEINT` (`int128`) string using DuckDB 2.0.1's `HugeIntegerCastOperation`
     * (`-2^127 .. 2^127 - 1`), including fractional rounding, exponents, underscores, and `0x`/`0b`.
     */
    fun parseInt128(value: String): BigInteger {
        val ops = HugeIntegerOps()
        if (tryIntegerCast(value, allowExponent = true, ops = ops)) {
            return ops.result
        }
        if (ops.overflowed) {
            throw ArithmeticException("int128 partition value '$value' overflows HUGEINT")
        }
        throw NumberFormatException("Invalid int128 partition value: $value")
    }

    /**
     * Parses a DuckLake `int128` value using DuckDB's `HUGEINT` rules and converts it to Trino's
     * `DECIMAL(38, 0)` representation (`Int128`), failing loudly when the resulting 128-bit integer
     * falls outside Trino `DECIMAL(38, 0)` (`|x| >= 10^38`).
     */
    fun parseInt128AsDecimal38(value: String): Int128 {
        val parsed = parseInt128(value)
        if (Decimals.overflows(parsed, 38)) {
            throw ArithmeticException("int128 partition value '$value' ($parsed) overflows Trino DECIMAL(38, 0)")
        }
        return Int128.valueOf(parsed)
    }

    fun parseDecimal(type: DecimalType, value: String): Any {
        val width = type.precision
        val scale = type.scale
        if (type.isShort) {
            val ops = ShortDecimalOps(width, scale)
            if (tryIntegerCast(value, allowExponent = true, ops = ops)) {
                return ops.result
            }
            throwDecimalFailure(type, value, ops.overflowed)
        }
        val ops = LongDecimalOps(width, scale)
        if (tryIntegerCast(value, allowExponent = true, ops = ops)) {
            return Int128.valueOf(ops.result)
        }
        throwDecimalFailure(type, value, ops.overflowed)
    }

    private fun throwDecimalFailure(type: DecimalType, value: String, overflowed: Boolean): Nothing {
        if (overflowed) {
            throw ArithmeticException("Decimal partition value '$value' overflows $type")
        }
        throw NumberFormatException("Invalid ${type.displayName} partition value: $value")
    }

    private fun hexDigitValue(c: Char): Int = when (c) {
        in '0'..'9' -> c - '0'
        in 'a'..'f' -> c - 'a' + 10
        in 'A'..'F' -> c - 'A' + 10
        else -> -1
    }

    private interface NumericCastOps {
        fun handleDigit(negative: Boolean, digit: Int): Boolean
        fun handleHexDigit(digit: Int): Boolean
        fun handleBinaryDigit(digit: Int): Boolean
        fun handleDecimal(negative: Boolean, digit: Int): Boolean
        fun handleExponent(negative: Boolean, exponent: Int): Boolean
        fun finalize(negative: Boolean): Boolean
    }

    private fun tryIntegerCast(
        input: String,
        isSigned: Boolean = true,
        allowExponent: Boolean,
        ops: NumericCastOps,
    ): Boolean {
        var start = 0
        val len = input.length
        while (start < len && isAsciiSpace(input[start])) {
            start++
        }
        if (start == len) {
            return false
        }
        if (input[start] == '-') {
            if (!isSigned && !allZeroChars(input, start + 1, len)) {
                return false
            }
            return integerCastLoop(input, start, len, negative = true, allowExponent = allowExponent, ops = ops)
        }
        if (len - start > 1 && input[start] == '0') {
            val second = input[start + 1]
            if (second == 'x' || second == 'X') {
                return integerHexCastLoop(input, start + 1, len, ops)
            }
            if (second == 'b' || second == 'B') {
                return integerBinaryCastLoop(input, start + 1, len, ops)
            }
        }
        return integerCastLoop(input, start, len, negative = false, allowExponent = allowExponent, ops = ops)
    }

    private fun allZeroChars(input: String, from: Int, len: Int): Boolean {
        var pos = from
        while (pos < len) {
            if (input[pos] != '0') {
                return false
            }
            pos++
        }
        return true
    }

    private fun integerCastLoop(
        input: String,
        base: Int,
        len: Int,
        negative: Boolean,
        allowExponent: Boolean,
        ops: NumericCastOps,
    ): Boolean {
        val startPos = when {
            negative -> base + 1
            input[base] == '+' -> base + 1
            else -> base
        }
        var pos = startPos
        while (pos < len && isAsciiDigit(input[pos])) {
            if (!ops.handleDigit(negative, input[pos] - '0')) {
                return false
            }
            pos++
            if (pos != len && input[pos] == '_') {
                pos++
                if (pos == len || !isAsciiDigit(input[pos])) {
                    return false
                }
            }
        }
        if (pos < len && input[pos] == '.') {
            pos = parseFractionalPart(input, pos, len, numberBeforePeriod = pos > startPos, negative = negative, ops = ops)
            if (pos < 0) {
                return false
            }
        }
        if (pos < len) {
            val ch = input[pos]
            if (isAsciiSpace(ch)) {
                if (pos == startPos || !allTrailingSpaces(input, pos + 1, len)) {
                    return false
                }
                pos = len
            } else if (allowExponent && (ch == 'e' || ch == 'E')) {
                return pos > startPos && parseExponentPart(input, pos + 1, len, negative, ops)
            } else {
                return false
            }
        }
        return pos > startPos && ops.finalize(negative)
    }

    private fun parseFractionalPart(
        input: String,
        dotPos: Int,
        len: Int,
        numberBeforePeriod: Boolean,
        negative: Boolean,
        ops: NumericCastOps,
    ): Int {
        var pos = dotPos + 1
        val startDigit = pos
        while (pos < len && isAsciiDigit(input[pos])) {
            if (!ops.handleDecimal(negative, input[pos] - '0')) {
                return -1
            }
            pos++
            if (pos != len && input[pos] == '_') {
                pos++
                if (pos == len || !isAsciiDigit(input[pos])) {
                    return -1
                }
            }
        }
        return if (numberBeforePeriod || pos > startDigit) pos else -1
    }

    private fun allTrailingSpaces(input: String, from: Int, len: Int): Boolean {
        var pos = from
        while (pos < len) {
            if (!isAsciiSpace(input[pos])) {
                return false
            }
            pos++
        }
        return true
    }

    private fun parseExponentPart(
        input: String,
        expStart: Int,
        len: Int,
        negative: Boolean,
        ops: NumericCastOps,
    ): Boolean {
        if (expStart >= len) {
            return false
        }
        val expOps = SimpleIntegerOps(Short.MIN_VALUE.toLong(), Short.MAX_VALUE.toLong())
        val expNegative = input[expStart] == '-'
        if (!integerCastLoop(input, expStart, len, expNegative, allowExponent = false, ops = expOps)) {
            return false
        }
        return ops.handleExponent(negative, expOps.result.toInt())
    }

    private fun integerHexCastLoop(input: String, base: Int, len: Int, ops: NumericCastOps): Boolean {
        val startPos = base + 1
        var pos = startPos
        while (pos < len) {
            val digit = hexDigitValue(input[pos])
            if (digit < 0) {
                return false
            }
            pos++
            if (pos != len && input[pos] == '_') {
                pos++
                if (pos == len || hexDigitValue(input[pos]) < 0) {
                    return false
                }
            }
            if (!ops.handleHexDigit(digit)) {
                return false
            }
        }
        if (!ops.finalize(negative = false)) {
            return false
        }
        return pos > startPos
    }

    private fun integerBinaryCastLoop(input: String, base: Int, len: Int, ops: NumericCastOps): Boolean {
        val startPos = base + 1
        var pos = startPos
        while (pos < len) {
            val digit = when (input[pos]) {
                '0' -> 0
                '1' -> 1
                else -> return false
            }
            pos++
            if (pos != len && input[pos] == '_') {
                pos++
                if (pos == len || (input[pos] != '0' && input[pos] != '1')) {
                    return false
                }
            }
            if (!ops.handleBinaryDigit(digit)) {
                return false
            }
        }
        if (!ops.finalize(negative = false)) {
            return false
        }
        return pos > startPos
    }

    private open class SimpleIntegerOps(
        private val storeMin: Long,
        private val storeMax: Long,
    ) : NumericCastOps {
        var result: Long = 0L

        override fun handleDigit(negative: Boolean, digit: Int): Boolean {
            if (negative) {
                if (result < (storeMin + digit) / 10L) {
                    return false
                }
                result = result * 10L - digit
            } else {
                if (result > (storeMax - digit) / 10L) {
                    return false
                }
                result = result * 10L + digit
            }
            return true
        }

        override fun handleHexDigit(digit: Int): Boolean {
            if (result > (storeMax - digit) / 16L) {
                return false
            }
            result = result * 16L + digit
            return true
        }

        override fun handleBinaryDigit(digit: Int): Boolean {
            if (result > (storeMax - digit) / 2L) {
                return false
            }
            result = result * 2L + digit
            return true
        }

        override fun handleDecimal(negative: Boolean, digit: Int): Boolean = false
        override fun handleExponent(negative: Boolean, exponent: Int): Boolean = false
        override fun finalize(negative: Boolean): Boolean = true
    }

    private class IntegerDecimalOps(
        private val targetMin: Long,
        private val targetMax: Long,
    ) : SimpleIntegerOps(Long.MIN_VALUE, Long.MAX_VALUE) {
        private var decimal: Long = 0L
        private var decimalDigits: Long = 0L

        override fun handleDecimal(negative: Boolean, digit: Int): Boolean {
            if (decimalDigits == MAX_INT_DECIMAL_DIGITS || decimal > (Long.MAX_VALUE - digit) / 10L) {
                return true
            }
            decimalDigits++
            decimal = decimal * 10L + digit
            return true
        }

        override fun handleExponent(negative: Boolean, exponent: Int): Boolean {
            var e = exponent
            if (e < 0) {
                while (e++ < 0) {
                    decimal = result % 10L
                    result /= 10L
                    if (result == 0L && decimal == 0L) {
                        break
                    }
                }
                if (decimal < 0L) {
                    decimal = -decimal
                }
                decimalDigits = 1L
                return finalize(negative)
            }

            while (result != 0L && e-- > 0) {
                if (result > Long.MAX_VALUE / 10L || result < Long.MIN_VALUE / 10L) {
                    return false
                }
                result *= 10L
            }

            if (decimal == 0L) {
                return finalize(negative)
            }

            var shift = exponent.toLong() - decimalDigits
            var remainder = 0L
            if (shift < 0L) {
                if (-shift < INT64_DIGITS) {
                    var power = 1L
                    while (shift++ < 0L) {
                        power *= 10L
                    }
                    remainder = decimal % power
                    decimal /= power
                } else {
                    remainder = decimal
                    decimal = 0L
                }
            } else {
                while (shift-- > 0L) {
                    if (decimal > Long.MAX_VALUE / 10L) {
                        return false
                    }
                    decimal *= 10L
                }
            }

            decimalDigits -= exponent.toLong()
            if (negative) {
                if (result < Long.MIN_VALUE + decimal) {
                    return false
                }
                result -= decimal
            } else {
                if (result > Long.MAX_VALUE - decimal) {
                    return false
                }
                result += decimal
            }
            decimal = remainder
            return finalize(negative)
        }

        override fun finalize(negative: Boolean): Boolean {
            if (result < targetMin || result > targetMax) {
                return false
            }
            var tmp = result
            while (decimal > 10L) {
                decimal /= 10L
                decimalDigits--
            }
            if (decimalDigits == 1L && decimal >= 5L) {
                if (negative) {
                    if (tmp == targetMin) {
                        return false
                    }
                    tmp -= 1L
                } else {
                    if (tmp == targetMax) {
                        return false
                    }
                    tmp += 1L
                }
            }
            result = tmp
            return true
        }
    }

    private enum class ExponentType { NONE, POSITIVE, NEGATIVE }

    private class ShortDecimalOps(
        private val width: Int,
        private val scale: Int,
    ) : NumericCastOps {
        private val storeMaxWidth: Int = when {
            width <= 4 -> 4
            width <= 9 -> 9
            else -> 18
        }
        private val storeMaxDiv10: Long = when {
            width <= 4 -> Short.MAX_VALUE / 10L
            width <= 9 -> Int.MAX_VALUE / 10L
            else -> Long.MAX_VALUE / 10L
        }
        private val storeMinDiv10: Long = when {
            width <= 4 -> Short.MIN_VALUE / 10L
            width <= 9 -> Int.MIN_VALUE / 10L
            else -> Long.MIN_VALUE / 10L
        }
        private val limit: Long = POWERS_OF_TEN_LONG[width]

        var result: Long = 0L
        var overflowed: Boolean = false
        private var digitCount: Int = 0
        private var decimalCount: Int = 0
        private var roundSet: Boolean = false
        private var shouldRound: Boolean = false
        private var excessiveDecimals: Int = 0
        private var exponentType: ExponentType = ExponentType.NONE

        override fun handleDigit(negative: Boolean, digit: Int): Boolean {
            if (result == 0L && digit == 0) {
                return true
            }
            if (digitCount == width - scale) {
                overflowed = true
                return false
            }
            digitCount++
            if (negative) {
                if (result < storeMinDiv10) {
                    overflowed = true
                    return false
                }
                result = result * 10L - digit
            } else {
                if (result > storeMaxDiv10) {
                    overflowed = true
                    return false
                }
                result = result * 10L + digit
            }
            return true
        }

        override fun handleHexDigit(digit: Int): Boolean = false
        override fun handleBinaryDigit(digit: Int): Boolean = false

        override fun handleDecimal(negative: Boolean, digit: Int): Boolean {
            if (decimalCount == scale && !roundSet) {
                roundSet = true
                shouldRound = digit >= 5
            }
            if (digitCount + decimalCount >= storeMaxWidth) {
                return true
            }
            decimalCount++
            result = if (negative) result * 10L - digit else result * 10L + digit
            return true
        }

        override fun handleExponent(negative: Boolean, exponent: Int): Boolean {
            val decimalExcess = if (decimalCount > scale) decimalCount - scale else 0
            var exp = exponent
            if (exp > 0) {
                exponentType = ExponentType.POSITIVE
                if (decimalExcess > exp) {
                    excessiveDecimals = decimalExcess - exp
                    exp = 0
                } else {
                    exp -= decimalExcess
                }
            } else if (exp < 0) {
                exponentType = ExponentType.NEGATIVE
            }
            if (!finalize(negative)) {
                return false
            }
            if (exp < 0) {
                var roundUp = false
                val steps = -exp
                for (i in 0 until steps) {
                    val mod = result % 10L
                    roundUp = if (negative) mod <= -5L else mod >= 5L
                    result /= 10L
                    if (result == 0L && mod == 0L) {
                        break
                    }
                }
                if (roundUp) {
                    roundUpResult(negative)
                }
                return true
            }
            if (result != 0L) {
                for (i in 0 until exp) {
                    if (!handleDigit(negative, 0)) {
                        return false
                    }
                }
            }
            return withinLimit(negative)
        }

        override fun finalize(negative: Boolean): Boolean {
            if (exponentType != ExponentType.POSITIVE && decimalCount > scale) {
                excessiveDecimals = decimalCount - scale
            }
            if (excessiveDecimals > 0) {
                truncateExcessiveDecimals(negative)
            }
            if (exponentType == ExponentType.NONE && roundSet && shouldRound) {
                roundUpResult(negative)
            }
            for (i in decimalCount until scale) {
                result *= 10L
            }
            return withinLimit(negative)
        }

        private fun truncateExcessiveDecimals(negative: Boolean) {
            var roundUp = false
            for (i in 0 until excessiveDecimals) {
                val mod = result % 10L
                roundUp = if (negative) mod <= -5L else mod >= 5L
                result /= 10L
            }
            if (exponentType == ExponentType.POSITIVE && roundUp) {
                roundUpResult(negative)
            }
            decimalCount = scale
        }

        private fun roundUpResult(negative: Boolean) {
            result = if (negative) result - 1L else result + 1L
        }

        private fun withinLimit(negative: Boolean): Boolean {
            val ok = if (negative) result > -limit else result < limit
            if (!ok) {
                overflowed = true
            }
            return ok
        }
    }

    private class LongDecimalOps(
        private val width: Int,
        private val scale: Int,
    ) : NumericCastOps {
        private val limit: BigInteger = POWERS_OF_TEN_BIG[width]
        private val negLimit: BigInteger = limit.negate()

        var result: BigInteger = BigInteger.ZERO
        var overflowed: Boolean = false
        private var digitCount: Int = 0
        private var decimalCount: Int = 0
        private var roundSet: Boolean = false
        private var shouldRound: Boolean = false
        private var excessiveDecimals: Int = 0
        private var exponentType: ExponentType = ExponentType.NONE

        override fun handleDigit(negative: Boolean, digit: Int): Boolean {
            if (result.signum() == 0 && digit == 0) {
                return true
            }
            if (digitCount == width - scale) {
                overflowed = true
                return false
            }
            digitCount++
            if (negative) {
                if (result < HUGEINT_MIN_DIV_10) {
                    overflowed = true
                    return false
                }
                result = result.multiply(BigInteger.TEN).subtract(BigInteger.valueOf(digit.toLong()))
            } else {
                if (result > HUGEINT_MAX_DIV_10) {
                    overflowed = true
                    return false
                }
                result = result.multiply(BigInteger.TEN).add(BigInteger.valueOf(digit.toLong()))
            }
            return true
        }

        override fun handleHexDigit(digit: Int): Boolean = false
        override fun handleBinaryDigit(digit: Int): Boolean = false

        override fun handleDecimal(negative: Boolean, digit: Int): Boolean {
            if (decimalCount == scale && !roundSet) {
                roundSet = true
                shouldRound = digit >= 5
            }
            if (digitCount + decimalCount >= 38) {
                return true
            }
            decimalCount++
            val digitBig = BigInteger.valueOf(digit.toLong())
            result = if (negative) {
                result.multiply(BigInteger.TEN).subtract(digitBig)
            } else {
                result.multiply(BigInteger.TEN).add(digitBig)
            }
            return true
        }

        override fun handleExponent(negative: Boolean, exponent: Int): Boolean {
            val decimalExcess = if (decimalCount > scale) decimalCount - scale else 0
            var exp = exponent
            if (exp > 0) {
                exponentType = ExponentType.POSITIVE
                if (decimalExcess > exp) {
                    excessiveDecimals = decimalExcess - exp
                    exp = 0
                } else {
                    exp -= decimalExcess
                }
            } else if (exp < 0) {
                exponentType = ExponentType.NEGATIVE
            }
            if (!finalize(negative)) {
                return false
            }
            if (exp < 0) {
                var roundUp = false
                val steps = -exp
                for (i in 0 until steps) {
                    val qr = result.divideAndRemainder(BigInteger.TEN)
                    val mod = qr[1].toInt()
                    roundUp = if (negative) mod <= -5 else mod >= 5
                    result = qr[0]
                    if (result.signum() == 0 && mod == 0) {
                        break
                    }
                }
                if (roundUp) {
                    roundUpResult(negative)
                }
                return true
            }
            if (result.signum() != 0) {
                for (i in 0 until exp) {
                    if (!handleDigit(negative, 0)) {
                        return false
                    }
                }
            }
            return withinLimit(negative)
        }

        override fun finalize(negative: Boolean): Boolean {
            if (exponentType != ExponentType.POSITIVE && decimalCount > scale) {
                excessiveDecimals = decimalCount - scale
            }
            if (excessiveDecimals > 0) {
                truncateExcessiveDecimals(negative)
            }
            if (exponentType == ExponentType.NONE && roundSet && shouldRound) {
                roundUpResult(negative)
            }
            if (decimalCount < scale) {
                result = result.multiply(POWERS_OF_TEN_BIG[scale - decimalCount])
            }
            return withinLimit(negative)
        }

        private fun truncateExcessiveDecimals(negative: Boolean) {
            var roundUp = false
            for (i in 0 until excessiveDecimals) {
                val qr = result.divideAndRemainder(BigInteger.TEN)
                val mod = qr[1].toInt()
                roundUp = if (negative) mod <= -5 else mod >= 5
                result = qr[0]
            }
            if (exponentType == ExponentType.POSITIVE && roundUp) {
                roundUpResult(negative)
            }
            decimalCount = scale
        }

        private fun roundUpResult(negative: Boolean) {
            result = if (negative) result.subtract(BigInteger.ONE) else result.add(BigInteger.ONE)
        }

        private fun withinLimit(negative: Boolean): Boolean {
            val ok = if (negative) result > negLimit else result < limit
            if (!ok) {
                overflowed = true
            }
            return ok
        }
    }

    /**
     * Exact port of DuckDB 2.0.1's `HugeIntCastData<hugeint_t, Hugeint, int64_t>` +
     * `HugeIntegerCastOperation` (`src/common/operator/cast_operators.cpp`).
     */
    private class HugeIntegerOps : NumericCastOps {
        var result: BigInteger = BigInteger.ZERO
        var overflowed: Boolean = false
        private var intermediate: Long = 0L
        private var digits: Long = 0L

        private var decimal: BigInteger = BigInteger.ZERO
        private var decimalTotalDigits: Long = 0L
        private var decimalIntermediate: Long = 0L
        private var decimalIntermediateDigits: Long = 0L

        override fun handleDigit(negative: Boolean, digit: Int): Boolean {
            if (negative) {
                if (intermediate < (Long.MIN_VALUE + digit) / 10L && !flush()) {
                    return false
                }
                intermediate = intermediate * 10L - digit
            } else {
                if (intermediate > (Long.MAX_VALUE - digit) / 10L && !flush()) {
                    return false
                }
                intermediate = intermediate * 10L + digit
            }
            digits++
            return true
        }

        override fun handleHexDigit(digit: Int): Boolean {
            val shifted = result.shiftLeft(4).or(BigInteger.valueOf(digit.toLong()))
            if (shifted > HUGEINT_MAX) {
                overflowed = true
                return false
            }
            result = shifted
            return true
        }

        override fun handleBinaryDigit(digit: Int): Boolean {
            val shifted = result.shiftLeft(1).or(BigInteger.valueOf(digit.toLong()))
            if (shifted > HUGEINT_MAX) {
                overflowed = true
                return false
            }
            result = shifted
            return true
        }

        override fun handleDecimal(negative: Boolean, digit: Int): Boolean {
            if (!flush()) {
                return false
            }
            if (decimalTotalDigits + decimalIntermediateDigits == MAX_INT_DECIMAL_DIGITS) {
                return true
            }
            if (decimalIntermediate > (Long.MAX_VALUE - digit) / 10L && !flushDecimal()) {
                return false
            }
            decimalIntermediate = decimalIntermediate * 10L + digit
            decimalIntermediateDigits++
            return true
        }

        override fun handleExponent(negative: Boolean, exponent: Int): Boolean {
            if (!flush()) {
                return false
            }
            if (exponent < -38) {
                result = BigInteger.ZERO
                return true
            }
            if (exponent < 0) {
                return handleNegativeExponent(negative, -exponent)
            }
            if (!scaleResultPositiveExponent(exponent) || !flushDecimal()) {
                return false
            }
            if (decimal.signum() == 0) {
                return finalize(negative)
            }
            val remainder = applyDecimalPositiveExponent(exponent) ?: return false
            val combined = if (negative) result.subtract(decimal) else result.add(decimal)
            if (!checkHugeintRange(combined)) {
                return false
            }
            result = combined
            decimal = remainder
            return finalize(negative)
        }

        override fun finalize(negative: Boolean): Boolean {
            if (!flush() || !flushDecimal()) {
                return false
            }
            if (decimal.signum() == 0 || decimalTotalDigits == 0L) {
                return true
            }
            while (decimalTotalDigits > 38L) {
                decimal = decimal.divide(POWERS_OF_TEN_BIG[38])
                decimalTotalDigits -= 38L
            }
            decimal = decimal.divide(POWERS_OF_TEN_BIG[(decimalTotalDigits - 1L).toInt()])
            if (decimal >= FIVE_BIG) {
                val rounded = if (negative) result.subtract(BigInteger.ONE) else result.add(BigInteger.ONE)
                if (!checkHugeintRange(rounded)) {
                    return false
                }
                result = rounded
            }
            return true
        }

        private fun handleNegativeExponent(negative: Boolean, negExp: Int): Boolean {
            val qr = result.divideAndRemainder(POWERS_OF_TEN_BIG[negExp])
            result = qr[0]
            decimal = qr[1].abs()
            decimalTotalDigits = negExp.toLong()
            decimalIntermediate = 0L
            decimalIntermediateDigits = 0L
            return finalize(negative)
        }

        private fun scaleResultPositiveExponent(exponent: Int): Boolean {
            if (result.signum() == 0) {
                return true
            }
            if (exponent > 38) {
                overflowed = true
                return false
            }
            val scaled = result.multiply(POWERS_OF_TEN_BIG[exponent])
            if (!checkHugeintRange(scaled)) {
                return false
            }
            result = scaled
            return true
        }

        private fun applyDecimalPositiveExponent(exponent: Int): BigInteger? {
            val shift = exponent.toLong() - decimalTotalDigits
            if (shift < 0L) {
                val remainder: BigInteger
                if (shift < -38L) {
                    remainder = decimal
                    decimal = BigInteger.ZERO
                } else {
                    val qr = decimal.divideAndRemainder(POWERS_OF_TEN_BIG[(-shift).toInt()])
                    decimal = qr[0]
                    remainder = qr[1]
                }
                decimalTotalDigits -= exponent.toLong()
                return remainder
            }
            if (shift > 38L) {
                overflowed = true
                return null
            }
            val scaled = decimal.multiply(POWERS_OF_TEN_BIG[shift.toInt()])
            if (!checkHugeintRange(scaled)) {
                return null
            }
            decimal = scaled
            return BigInteger.ZERO
        }

        private fun flush(): Boolean {
            if (digits == 0L && intermediate == 0L) {
                return true
            }
            if (result.signum() != 0) {
                if (digits > 38L) {
                    overflowed = true
                    return false
                }
                val scaled = result.multiply(POWERS_OF_TEN_BIG[digits.toInt()])
                if (!checkHugeintRange(scaled)) {
                    return false
                }
                result = scaled
            }
            val added = result.add(BigInteger.valueOf(intermediate))
            if (!checkHugeintRange(added)) {
                return false
            }
            result = added
            digits = 0L
            intermediate = 0L
            return true
        }

        private fun flushDecimal(): Boolean {
            if (decimalIntermediateDigits == 0L && decimalIntermediate == 0L) {
                return true
            }
            if (decimal.signum() != 0) {
                if (decimalIntermediateDigits > 38L) {
                    overflowed = true
                    return false
                }
                val scaled = decimal.multiply(POWERS_OF_TEN_BIG[decimalIntermediateDigits.toInt()])
                if (!checkHugeintRange(scaled)) {
                    return false
                }
                decimal = scaled
            }
            val added = decimal.add(BigInteger.valueOf(decimalIntermediate))
            if (!checkHugeintRange(added)) {
                return false
            }
            decimal = added
            decimalTotalDigits += decimalIntermediateDigits
            decimalIntermediateDigits = 0L
            decimalIntermediate = 0L
            return true
        }

        private fun checkHugeintRange(candidate: BigInteger): Boolean {
            if (candidate < HUGEINT_MIN || candidate > HUGEINT_MAX) {
                overflowed = true
                return false
            }
            return true
        }
    }

    private open class SimpleUnsignedLongOps : NumericCastOps {
        var result: ULong = 0UL

        override fun handleDigit(negative: Boolean, digit: Int): Boolean {
            if (negative) {
                return digit == 0 && result == 0UL
            }
            val d = digit.toULong()
            if (result > (ULong.MAX_VALUE - d) / 10UL) {
                return false
            }
            result = result * 10UL + d
            return true
        }

        override fun handleHexDigit(digit: Int): Boolean {
            val d = digit.toULong()
            if (result > (ULong.MAX_VALUE - d) / 16UL) {
                return false
            }
            result = result * 16UL + d
            return true
        }

        override fun handleBinaryDigit(digit: Int): Boolean {
            val d = digit.toULong()
            if (result > (ULong.MAX_VALUE - d) / 2UL) {
                return false
            }
            result = result * 2UL + d
            return true
        }

        override fun handleDecimal(negative: Boolean, digit: Int): Boolean = false
        override fun handleExponent(negative: Boolean, exponent: Int): Boolean = false
        override fun finalize(negative: Boolean): Boolean = true
    }

    /** Exact port of DuckDB 2.0.1's `IntegerDecimalCastData<uint64_t>` + `IntegerDecimalCastOperation`. */
    private class UnsignedLongDecimalOps : SimpleUnsignedLongOps() {
        private var decimal: ULong = 0UL
        private var decimalDigits: Long = 0L

        override fun handleDecimal(negative: Boolean, digit: Int): Boolean {
            val d = digit.toULong()
            if (decimalDigits == MAX_INT_DECIMAL_DIGITS || decimal > (ULong.MAX_VALUE - d) / 10UL) {
                return true
            }
            decimalDigits++
            decimal = decimal * 10UL + d
            return true
        }

        override fun handleExponent(negative: Boolean, exponent: Int): Boolean {
            var e = exponent
            if (e < 0) {
                while (e++ < 0) {
                    decimal = result % 10UL
                    result /= 10UL
                    if (result == 0UL && decimal == 0UL) {
                        break
                    }
                }
                decimalDigits = 1L
                return finalize(negative)
            }
            while (result != 0UL && e-- > 0) {
                if (result > ULong.MAX_VALUE / 10UL) {
                    return false
                }
                result *= 10UL
            }
            if (decimal == 0UL) {
                return finalize(negative)
            }
            val remainder = shiftDecimalByExponent(exponent) ?: return false
            decimalDigits -= exponent.toLong()
            if (result > ULong.MAX_VALUE - decimal) {
                return false
            }
            result += decimal
            decimal = remainder
            return finalize(negative)
        }

        override fun finalize(negative: Boolean): Boolean {
            while (decimal > 10UL) {
                decimal /= 10UL
                decimalDigits--
            }
            if (decimalDigits == 1L && decimal >= 5UL) {
                if (result == ULong.MAX_VALUE) {
                    return false
                }
                result += 1UL
            }
            return true
        }

        private fun shiftDecimalByExponent(exponent: Int): ULong? {
            var shift = exponent.toLong() - decimalDigits
            if (shift < 0L) {
                if (-shift < UINT64_DIGITS) {
                    var power = 1UL
                    while (shift++ < 0L) {
                        power *= 10UL
                    }
                    val rem = decimal % power
                    decimal /= power
                    return rem
                }
                val rem = decimal
                decimal = 0UL
                return rem
            }
            while (shift-- > 0L) {
                if (decimal > ULong.MAX_VALUE / 10UL) {
                    return null
                }
                decimal *= 10UL
            }
            return 0UL
        }
    }
}
