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

import dev.brikk.ducklake.trino.plugin.TestDucklakeStatsExtractor.Companion.column
import dev.brikk.ducklake.trino.plugin.TestDucklakeStatsExtractor.Companion.fileMetaData
import dev.brikk.ducklake.trino.plugin.TestDucklakeStatsExtractor.Companion.intBytes
import dev.brikk.ducklake.trino.plugin.TestDucklakeStatsExtractor.Companion.longBytes
import dev.brikk.ducklake.trino.plugin.TestDucklakeStatsExtractor.Companion.rowGroup
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS
import org.apache.parquet.format.Type
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.LocalDate

internal class TestDucklakeTemporalStatsExtractor {
    @Test
    fun temporalRowGroupsMergeInChronologicalOrder() {
        val groups = listOf(10000 to 12000, -43 to -1, 0 to 9999)
        val dateFile = fileMetaData(*groups.map { (min, max) ->
            rowGroup(2, column(Type.INT32, intBytes(epochDay(min)), intBytes(epochDay(max)), 0))
        }.toTypedArray())
        val dateStats = DucklakeStatsExtractor.extractStats(dateFile, listOf(LeafStatsTarget(1, DATE, 0))).single()
        assertThat(dateStats.minValue to dateStats.maxValue).isEqualTo("0044-01-01 (BC)" to "12000-01-01")

        for ((type, unitsPerDay) in listOf(
                TimestampType.createTimestampType(0) to 86_400_000L,
                TimestampType.TIMESTAMP_MILLIS to 86_400_000L,
                TimestampType.TIMESTAMP_MICROS to 86_400_000_000L,
                TIMESTAMP_TZ_MICROS to 86_400_000_000L)) {
            val file = fileMetaData(*groups.map { (min, max) ->
                val low = longBytes(epochDay(min) * unitsPerDay)
                val high = longBytes(epochDay(max) * unitsPerDay)
                rowGroup(2, column(Type.INT64, low, high, 0))
            }.toTypedArray())
            val stats = DucklakeStatsExtractor.extractStats(file, listOf(LeafStatsTarget(1, type, 0))).single()
            val zone = if (type == TIMESTAMP_TZ_MICROS) "+00" else ""
            assertThat(stats.minValue to stats.maxValue).`as`("$type")
                    .isEqualTo("0044-01-01 (BC) 00:00:00$zone" to "12000-01-01 00:00:00$zone")
        }
    }

    @Test
    fun temporalBoundKeysOrderLegacyAndDuckdbSpellings() {
        val orderedDates = listOf(
                "10000-01-01 (BC)", "-0043-01-01", "-001-01-01", "0000-01-01", "9999-12-31", "+10000-01-01", "12000-01-01")
        val dates = orderedDates.map { requireNotNull(DucklakeDuckdbTemporalParser.statKey(DATE, it)) }
        assertThat(dates).isSorted.doesNotHaveDuplicates()
        assertThat(DucklakeDuckdbTemporalParser.statKey(DATE, "0044-01-01 (bc)")).isEqualTo(dates[1])

        for (type in listOf(
                TimestampType.createTimestampType(0), TimestampType.TIMESTAMP_MILLIS,
                TimestampType.TIMESTAMP_MICROS, TIMESTAMP_TZ_MICROS)) {
            val zone = if (type == TIMESTAMP_TZ_MICROS) "+00" else ""
            val keys = orderedDates.map { requireNotNull(DucklakeDuckdbTemporalParser.statKey(type, "$it 00:00:00$zone")) }
            assertThat(keys).`as`("$type").isSorted.doesNotHaveDuplicates()
            assertThat(DucklakeDuckdbTemporalParser.statKey(type, "0002-01-01 (BC)T00:00:00$zone")).isEqualTo(keys[2])
            assertThat(DucklakeDuckdbTemporalParser.statKey(type, "0002-02-29 (BC) 00:00:00$zone")).isNull()
        }
        assertThat(DucklakeDuckdbTemporalParser.statKey(TIMESTAMP_TZ_MICROS, "10000-01-01 01:00:00+01"))
                .isEqualTo(DucklakeDuckdbTemporalParser.statKey(TIMESTAMP_TZ_MICROS, "10000-01-01 00:00:00Z"))
        val nanos = TimestampType.TIMESTAMP_NANOS
        assertThat(DucklakeDuckdbTemporalParser.statKey(nanos, "1969-12-31 23:59:59.999999998"))
                .isBefore(DucklakeDuckdbTemporalParser.statKey(nanos, "1969-12-31 23:59:59.999999999"))
        assertThat(DucklakeDuckdbTemporalParser.statKey(nanos, "10000-01-01 00:00:00")).isNull()
        assertThat(DucklakeDuckdbTemporalParser.statKey(nanos, "infinity")).isNull()
    }

    @Test
    fun invertedWideYearBoundsAndNonFiniteDatesAreUnknown() {
        val leaf = Types.optional(PrimitiveTypeName.INT32).`as`(LogicalTypeAnnotation.dateType()).named("c")
        for ((min, max) in listOf(epochDay(10000) to epochDay(9999), Int.MIN_VALUE + 1 to epochDay(0))) {
            val file = fileMetaData(rowGroup(2, column(Type.INT32, intBytes(min), intBytes(max), 0)))
            val stats = DucklakeStatsExtractor.extractStats(file, listOf(LeafStatsTarget(1, DATE, 0))).single()
            assertThat(stats.minValue to stats.maxValue).isEqualTo(null to null)
            assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(file, leaf, 0, DATE)).isFalse()
        }
    }

    private fun epochDay(year: Int): Int = LocalDate.of(year, 1, 1).toEpochDay().toInt()
}
