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

import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.Type
import java.util.Locale

/**
 * Widening-only type-promotion rules for `ALTER TABLE … ALTER COLUMN … SET DATA TYPE`, expressed in
 * Trino types. DuckLake permits only *widening* promotions so that data files written under the old
 * physical type still read correctly (by a lossless-or-widening cast) under the new type; a
 * narrowing change would corrupt existing rows. We mirror that contract on the Trino write side and
 * reject anything else at DDL time (a `NOT_SUPPORTED` in [DucklakeMetadata.setColumnType]).
 *
 * The rules are the Trino projection of DuckLake's promotion set (see
 * `ducklake/test/sql/alter/promote_type_all.test`): the signed-integer widening chain, integer → floating,
 * `REAL → DOUBLE`, `DATE → TIMESTAMP`, and lossless `TIMESTAMP(p) → TIMESTAMP(q) WITH TIME ZONE`
 * where `p <= q <= 6` (DuckLake stores `timestamptz` exclusively at microsecond precision 6, so
 * sub-microsecond sources such as `TIMESTAMP(9)` would truncate stored nanoseconds, narrowing
 * targets `q < p` violate widening semantics, and targets `q > 6` have no DuckLake representation).
 * Unsigned/HUGEINT rungs of DuckDB's chain have no distinct Trino type (they surface as the
 * next-larger signed / decimal), so they are not separately enumerated. When in doubt we are
 * conservative — declining a promotion is safe (the user can rewrite the data); allowing a
 * narrowing is not.
 */
object DucklakeTypePromotion {

    /** True when a column of [source] type may be promoted in place to [target] (widening or no-op). */
    fun isWidening(source: Type, target: Type): Boolean {
        if (source == target) {
            return true
        }
        val sourceRank: Int? = integerRank(source)
        val targetRank: Int? = integerRank(target)
        return when {
            sourceRank != null && targetRank != null -> targetRank >= sourceRank
            sourceRank != null && (target == REAL || target == DOUBLE) -> true
            source == REAL && target == DOUBLE -> true
            source == DATE && target is TimestampType -> true
            source is TimestampType && target is TimestampWithTimeZoneType ->
                source.precision <= target.precision && target.precision <= TIMESTAMP_TZ_MICROS.precision
            else -> false
        }
    }

    internal fun unsupportedMessage(
            source: Type,
            target: Type,
            targetKind: String,
            targetName: String): String {
        val base = String.format(
                Locale.ROOT,
                "ALTER COLUMN SET DATA TYPE supports only widening type promotions; %s -> %s is not allowed for %s \"%s\"",
                source.displayName, target.displayName, targetKind, targetName)
        if (exceedsMicrosecondTimestampTz(source, target)) {
            return "$base (DuckLake timestamptz stores microsecond precision 6)"
        }
        return base
    }

    private fun exceedsMicrosecondTimestampTz(source: Type, target: Type): Boolean {
        if (source !is TimestampType || target !is TimestampWithTimeZoneType) {
            return false
        }
        return source.precision > TIMESTAMP_TZ_MICROS.precision ||
                target.precision > TIMESTAMP_TZ_MICROS.precision
    }

    private fun integerRank(type: Type): Int? =
        when (type) {
            TINYINT -> 1
            SMALLINT -> 2
            INTEGER -> 3
            BIGINT -> 4
            else -> null
        }
}
