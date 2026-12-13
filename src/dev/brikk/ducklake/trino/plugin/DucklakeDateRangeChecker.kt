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

import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.spi.TrinoException
import io.trino.spi.block.Block
import io.trino.spi.type.ArrayType
import io.trino.spi.type.DateType
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.MapType
import io.trino.spi.type.RowType
import io.trino.spi.type.Type
import java.time.LocalDate

/**
 * Enforces DuckDB's finite `DATE` epoch-day range (`-2147483646..2147483646`, i.e.,
 * `-5877641-06-25..5881580-07-10`) on the write path before any Parquet file or catalog metadata is
 * written.
 *
 * DuckDB reserves `INT32` `DATE` values `Int.MAX_VALUE` (`5881580-07-11`) and `Int.MIN_VALUE + 1`
 * (`-5877641-06-24`) as `±infinity` sentinels and rejects `Int.MIN_VALUE` (`-5877641-06-23`).
 * Trino's `DATE` accepts the full signed 32-bit epoch-day range, so without this guard Trino writes
 * would silently emit DuckDB `±infinity` Parquet values or unparseable identity partition metadata.
 *
 * Short-circuits to a no-op when no column (top-level or nested) contains a `DATE` type.
 */
internal class DucklakeDateRangeChecker private constructor(private val checks: List<ChannelCheck>) {

    fun validate(page: Page) {
        if (checks.isEmpty()) {
            return
        }
        for (check in checks) {
            check.validateBlock(page.getBlock(check.channel), 0, page.positionCount)
        }
    }

    private class ChannelCheck(
        val channel: Int,
        private val columnName: String,
        private val type: Type,
    ) {
        fun validateBlock(block: Block, start: Int, end: Int) {
            validateRange(type, block, start, end)
        }

        private fun validateRange(currentType: Type, block: Block, start: Int, end: Int) {
            when (currentType) {
                is DateType -> validateDates(block, start, end)
                is RowType -> validateRows(currentType, block, start, end)
                is ArrayType -> validateArrays(currentType, block, start, end)
                is MapType -> validateMaps(currentType, block, start, end)
                else -> {}
            }
        }

        private fun validateDates(block: Block, start: Int, end: Int) {
            for (i in start until end) {
                if (block.isNull(i)) {
                    continue
                }
                val days = DATE.getInt(block, i)
                if (!DucklakeDuckdbTemporalParser.isFiniteDuckdbEpochDay(days)) {
                    throw outOfRange(columnName, days)
                }
            }
        }

        private fun validateRows(rowType: RowType, block: Block, start: Int, end: Int) {
            val fields = rowType.fields
            val dateFieldIndexes = fields.indices.filter { containsDate(fields[it].type) }
            for (i in start until end) {
                if (block.isNull(i)) {
                    continue
                }
                val row = rowType.getObject(block, i)
                val rawIndex = row.rawIndex
                for (fieldIdx in dateFieldIndexes) {
                    validateRange(fields[fieldIdx].type, row.getRawFieldBlock(fieldIdx), rawIndex, rawIndex + 1)
                }
            }
        }

        private fun validateArrays(arrayType: ArrayType, block: Block, start: Int, end: Int) {
            val elementType = arrayType.elementType
            for (i in start until end) {
                if (block.isNull(i)) {
                    continue
                }
                val elements = arrayType.getObject(block, i)
                validateRange(elementType, elements, 0, elements.positionCount)
            }
        }

        private fun validateMaps(mapType: MapType, block: Block, start: Int, end: Int) {
            val checkKey = containsDate(mapType.keyType)
            val checkValue = containsDate(mapType.valueType)
            for (i in start until end) {
                if (block.isNull(i)) {
                    continue
                }
                val sqlMap = mapType.getObject(block, i)
                val rawOffset = sqlMap.rawOffset
                val rawEnd = rawOffset + sqlMap.size
                if (checkKey) {
                    validateRange(mapType.keyType, sqlMap.rawKeyBlock, rawOffset, rawEnd)
                }
                if (checkValue) {
                    validateRange(mapType.valueType, sqlMap.rawValueBlock, rawOffset, rawEnd)
                }
            }
        }
    }

    companion object {
        private val NO_OP = DucklakeDateRangeChecker(emptyList())

        fun build(columns: List<DucklakeColumnHandle>): DucklakeDateRangeChecker {
            val checks = columns.mapIndexedNotNull { channel, column ->
                if (containsDate(column.columnType)) {
                    ChannelCheck(channel, column.columnName, column.columnType)
                } else {
                    null
                }
            }
            return if (checks.isEmpty()) NO_OP else DucklakeDateRangeChecker(checks)
        }

        fun checkFiniteEpochDay(columnName: String?, epochDay: Int) {
            if (!DucklakeDuckdbTemporalParser.isFiniteDuckdbEpochDay(epochDay)) {
                throw outOfRange(columnName, epochDay)
            }
        }

        private fun outOfRange(columnName: String?, epochDay: Int): TrinoException {
            val target = if (columnName != null) " for column \"$columnName\"" else ""
            val dateText = LocalDate.ofEpochDay(epochDay.toLong()).toString().removePrefix("+")
            return TrinoException(
                NUMERIC_VALUE_OUT_OF_RANGE,
                "DATE value $dateText (epochDay=$epochDay)$target is outside DuckDB finite DATE range " +
                    "(-5877641-06-25..5881580-07-10; epochDay ${DucklakeDuckdbTemporalParser.DATE_MIN_EPOCH_DAY}.." +
                    "${DucklakeDuckdbTemporalParser.DATE_MAX_EPOCH_DAY})",
            )
        }

        private fun containsDate(type: Type): Boolean = when (type) {
            is DateType -> true
            is RowType -> type.fields.any { containsDate(it.type) }
            is ArrayType -> containsDate(type.elementType)
            is MapType -> containsDate(type.keyType) || containsDate(type.valueType)
            else -> false
        }
    }
}
