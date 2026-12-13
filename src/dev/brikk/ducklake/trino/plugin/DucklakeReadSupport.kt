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

import io.airlift.slice.Slices
import io.trino.filesystem.Location
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.type.DateTimeEncoding.packTimeWithTimeZone
import io.trino.spi.type.TimeType
import io.trino.spi.type.TimeWithTimeZoneType
import io.trino.spi.type.Type
import io.trino.spi.type.UuidType
import io.trino.spi.type.VarbinaryType
import java.time.DateTimeException
import java.time.LocalTime
import java.time.OffsetTime
import java.util.UUID

/** File-location and projected-value helpers shared by the read-path page sources. */
internal object DucklakeReadSupport {
    fun isPuffinPath(path: String): Boolean =
        // DuckLake's delete-file path always ends with .puffin when format='puffin'
        // (see ducklake/src/storage/ducklake_delete.cpp — the writer hardcodes
        // "ducklake-<uuid>-delete.puffin"). Catalog format='puffin' has already been
        // permitted by DucklakeSplitManager.validateDeleteFileFormats by the time we get
        // here; dispatching on extension keeps the split schema stable and matches the
        // pattern Trino's Iceberg connector uses for puffin DV files.
        path.regionMatches(path.length - ".puffin".length, ".puffin", 0, ".puffin".length, ignoreCase = true)

    fun toLocation(path: String): Location
    {
        val location: Location = Location.of(path)
        if (location.scheme().isPresent) {
            return location
        }
        // Local path with no scheme. Prefix file:// on the RAW path — routing through
        // Path.toUri() percent-encodes, which DOUBLE-encodes a path that already contains
        // literal %XX escapes: DuckDB writes hive partition directories URL-encoded on disk
        // (e.g. `category=home%20appliances`, `created_at=…%3A30%3A00`), so Path.toUri turns
        // the literal `%` into `%25` and the reader looks for a non-existent `%2520` path.
        // Trino's Location does not percent-decode, so the literal on-disk path is what
        // newInputFile needs.
        return Location.of("file://" + path)
    }

    private val CANONICAL_UUID =
        Regex("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
    private val HOUR_OFFSET = Regex(".*[+-][0-9]{2}$")
    private val COMPACT_OFFSET = Regex(".*[+-][0-9]{4}$")
    private val TIME_STEP_NANOS = longArrayOf(
        1_000_000_000L, 100_000_000L, 10_000_000L, 1_000_000L, 100_000L, 10_000L, 1_000L, 100L, 10L, 1L)

    /** Parses a stored identity partition value for projection; never projects NULL on failure. */
    fun parseProjectedValue(
            column: DucklakeColumnHandle,
            value: String,
            origin: String,
            requireExplicitTimeZone: Boolean = false): Any =
        parseProjectedValue(
                column.columnId,
                column.columnName,
                column.columnType,
                value,
                origin,
                column.catalogColumnType,
                requireExplicitTimeZone)

    /** Parses a stored identity partition value; fails loudly. */
    fun parseProjectedValue(
            columnId: Long,
            columnName: String,
            columnType: Type,
            value: String,
            origin: String,
            catalogColumnType: String? = null,
            requireExplicitTimeZone: Boolean = false): Any =
        wrapProjectionParse(columnId, columnName, columnType, origin) {
            DucklakePartitionValueParser.parseIdentity(
                    columnType,
                    value,
                    catalogColumnType,
                    requireExplicitTimeZone = requireExplicitTimeZone)
        }

    /** Parses a stored `initial_default` for a top-level column; fails loudly on invalid/unsupported values. */
    fun parseInitialDefault(column: DucklakeColumnHandle, value: String, origin: String): Any =
        parseInitialDefault(
                column.columnId,
                column.columnName,
                column.columnType,
                value,
                origin,
                column.catalogColumnType)

    /** Parses a stored `initial_default` for a column or nested field; fails loudly on invalid/unsupported values. */
    fun parseInitialDefault(
            columnId: Long,
            columnName: String,
            columnType: Type,
            value: String,
            origin: String,
            catalogColumnType: String? = null): Any =
        wrapProjectionParse(columnId, columnName, columnType, origin) {
            decodeInitialDefault(columnType, value, catalogColumnType)
        }

    private fun decodeInitialDefault(type: Type, value: String, catalogColumnType: String?): Any = when {
        type is UuidType -> {
            val trimmed = value.trim()
            require(CANONICAL_UUID.matches(trimmed)) { "Invalid UUID initial default: $value" }
            UuidType.javaUuidToTrinoUuid(UUID.fromString(trimmed))
        }
        type is VarbinaryType -> Slices.wrappedBuffer(*DucklakeInlinedValueConverter.decodeBlobText(value))
        type is TimeType -> parseTimeInitialDefault(type, value)
        type is TimeWithTimeZoneType -> parseTimeWithTimeZoneInitialDefault(type, value)
        DucklakeJsonSupport.isJson(type) -> DucklakeJsonSupport.nativeValue(type, Slices.utf8Slice(value))
        else -> DucklakePartitionValueParser.parseIdentity(type, value, catalogColumnType)
    }

    internal fun parseTimeInitialDefault(type: TimeType, value: String): Long =
        timeToPicos(type, LocalTime.parse(value.trim()), value)

    internal fun timeToPicos(type: TimeType, time: LocalTime, raw: Any = time): Long {
        val precision = type.precision
        require(precision in 0..9) { "Unsupported TIME precision: $precision" }
        require(time.nano % TIME_STEP_NANOS[precision] == 0L) {
            "TIME value precision exceeds $type: $raw"
        }
        return time.toNanoOfDay() * 1_000L
    }

    internal fun parseTimeWithTimeZoneInitialDefault(type: TimeWithTimeZoneType, value: String): Long {
        require(type.isShort) { "Unsupported TIME WITH TIME ZONE precision: ${type.precision}" }
        val trimmed = value.trim()
        val normalized = when {
            HOUR_OFFSET.matches(trimmed) -> "$trimmed:00"
            COMPACT_OFFSET.matches(trimmed) -> "${trimmed.dropLast(2)}:${trimmed.takeLast(2)}"
            else -> trimmed
        }
        return offsetTimeToPacked(type, OffsetTime.parse(normalized), value)
    }

    internal fun offsetTimeToPacked(type: TimeWithTimeZoneType, offsetTime: OffsetTime, raw: Any = offsetTime): Long {
        require(type.isShort) { "Unsupported TIME WITH TIME ZONE precision: ${type.precision}" }
        require(offsetTime.offset.totalSeconds % 60 == 0 && offsetTime.nano % 1_000 == 0) {
            "TIMETZ value exceeds microsecond/minute precision: $raw"
        }
        return packTimeWithTimeZone(offsetTime.toLocalTime().toNanoOfDay(), offsetTime.offset.totalSeconds / 60)
    }

    private inline fun wrapProjectionParse(
            columnId: Long,
            columnName: String,
            columnType: Type,
            origin: String,
            parse: () -> Any): Any =
        try {
            parse()
        }
        catch (e: UnsupportedOperationException) {
            throw TrinoException(
                    NOT_SUPPORTED,
                    "Unsupported $origin for column $columnName ($columnId) " +
                            "of type $columnType: ${e.message}",
                    e)
        }
        catch (e: IllegalArgumentException) {
            throw invalidProjectedValue(columnId, columnName, columnType, origin, e)
        }
        catch (e: ArithmeticException) {
            throw invalidProjectedValue(columnId, columnName, columnType, origin, e)
        }
        catch (e: DateTimeException) {
            throw invalidProjectedValue(columnId, columnName, columnType, origin, e)
        }

    private fun invalidProjectedValue(
            columnId: Long,
            columnName: String,
            columnType: Type,
            origin: String,
            cause: RuntimeException): TrinoException =
        TrinoException(GENERIC_INTERNAL_ERROR,
            "Invalid $origin for column $columnName ($columnId) of type $columnType", cause)
}
