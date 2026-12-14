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

import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeException
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import io.trino.spi.type.Type

/**
 * Inlined-row value codec. Both format-1.1 and legacy format-1.0 catalogs consume catalog-decoded
 * values (`readInlinedDataDecoded` / `getInlinedChangesBetweenDecoded`): format-1.1 already
 * projects to the target stable-ID schema, while format-1.0 decodes present columns under their
 * source era (and leaves era-absent columns NULL on CDC), so legacy reads apply identity-based
 * nested field projection and era-absent initial-default fallback on top of decoded values.
 */
internal sealed class DucklakeInlinedRowCodec(protected val catalog: DucklakeCatalog) {
    fun readRows(split: DucklakeInlinedSplit, columns: List<DucklakeColumn>): List<List<Any?>> =
        translateCatalog {
            catalog.readInlinedDataDecoded(split.tableId, split.schemaVersion, split.snapshotId, columns)
        }

    fun changesBetween(
            tableId: Long,
            schemaVersion: Long,
            startSnapshot: Long,
            endSnapshot: Long,
            columnIds: List<Long>): List<DucklakeInlinedChangeRow> =
        translateCatalog {
            catalog.getInlinedChangesBetweenDecoded(tableId, schemaVersion, startSnapshot, endSnapshot, columnIds)
        }

    /** Converts catalog-decoded inlined rows of [split] to Trino-native values of [realColumns]. */
    abstract fun convertRows(
            split: DucklakeInlinedSplit,
            realColumns: List<DucklakeColumnHandle>,
            realTypes: List<Type>,
            rawRows: List<List<Any?>>): List<List<Any?>>

    private class TargetDecoded(catalog: DucklakeCatalog) : DucklakeInlinedRowCodec(catalog) {
        // The opt-in 1.1 catalog tier already validates and projects to the TARGET stable-ID
        // schema, including initial defaults and decoded nested/temporal values. Reapplying
        // the legacy source-era name/default adapter would project the same evolution twice.
        override fun convertRows(
                split: DucklakeInlinedSplit,
                realColumns: List<DucklakeColumnHandle>,
                realTypes: List<Type>,
                rawRows: List<List<Any?>>): List<List<Any?>> =
            rawRows.map { row ->
                row.mapIndexed { i, value -> DucklakeDecodedValueConverter.convert(value, realTypes[i]) }
            }
    }

    private class LegacyDecoded(
            catalog: DucklakeCatalog,
            private val columnTrees: DucklakeColumnTreeCache) : DucklakeInlinedRowCodec(catalog) {
        /**
         * Identity-mapped nested projection and era-default fallback over catalog-decoded values:
         * on format-1.0, present columns are decoded under their source era (so struct maps carry
         * source-era field names), and `getInlinedChangesBetweenDecoded` returns NULL for
         * era-absent columns. Reuse catalog-decoded defaults when already populated by
         * `readInlinedDataDecoded`, and project `initial_default` when era-absent values are NULL.
         */
        override fun convertRows(
                split: DucklakeInlinedSplit,
                realColumns: List<DucklakeColumnHandle>,
                realTypes: List<Type>,
                rawRows: List<List<Any?>>): List<List<Any?>>
        {
            val nestedMappings: Map<Long, InlinedTextFieldMapping> = resolveNestedMappings(split, realColumns)
            val eraDefaults: Map<Int, Any?> = resolveEraDefaults(split, realColumns, rawRows)
            return rawRows.map { row ->
                row.indices.map { i ->
                    val value = row[i]
                    if (value == null && eraDefaults.containsKey(i)) eraDefaults[i]
                    else DucklakeDecodedValueConverter.convert(value, realTypes[i], nestedMappings[realColumns[i].columnId])
                }
            }
        }

        /**
         * Identity-based nested-field mapping: decoded struct maps from format-1.0 carry era field
         * names. Map era names onto current fields by stable `column_id` (rename/reuse safety and
         * nested `initial_default`) — see [InlinedNestedFieldMapper].
         */
        private fun resolveNestedMappings(
                split: DucklakeInlinedSplit,
                realColumns: List<DucklakeColumnHandle>): Map<Long, InlinedTextFieldMapping>
        {
            if (realColumns.none { InlinedNestedFieldMapper.containsRow(it.columnType) }) {
                return emptyMap()
            }
            val eraSnapshot: Long = catalog.resolveSchemaVersionSnapshot(split.tableId, split.schemaVersion, split.snapshotId)
                    ?: return emptyMap()
            return InlinedNestedFieldMapper.build(
                    realColumns.map { it.columnId to it.columnType },
                    columnTrees.get(split.tableId, split.snapshotId),
                    columnTrees.get(split.tableId, eraSnapshot))
        }

        /**
         * For columns ABSENT at the split's schema-version era that declare an `initial_default`
         * and arrived NULL (e.g. format-1.0 CDC `getInlinedChangesBetweenDecoded`), compute the
         * parsed `initial_default` once per split. Columns present at the era, or already populated
         * with a catalog-decoded default by `readInlinedDataDecoded`, are omitted.
         */
        private fun resolveEraDefaults(
                split: DucklakeInlinedSplit,
                realColumns: List<DucklakeColumnHandle>,
                rawRows: List<List<Any?>>): Map<Int, Any?>
        {
            val candidateIndices = realColumns.indices.filter { i ->
                realColumns[i].initialDefault != null && rawRows.any { it[i] == null }
            }
            if (candidateIndices.isEmpty()) {
                return emptyMap()
            }
            val eraSnapshot: Long = catalog.resolveSchemaVersionSnapshot(split.tableId, split.schemaVersion, split.snapshotId)
                    ?: return emptyMap()
            val eraColumnIds: Set<Long> = columnTrees.get(split.tableId, eraSnapshot)
                    .filter { it.parentColumn == null }
                    .mapTo(mutableSetOf()) { it.columnId }
            val defaults = mutableMapOf<Int, Any?>()
            for (index in candidateIndices) {
                val handle = realColumns[index]
                val initialDefault = handle.initialDefault
                if (initialDefault != null && handle.columnId !in eraColumnIds) {
                    defaults[index] = DucklakeReadSupport.parseInitialDefault(handle, initialDefault, "inlined initial_default")
                }
            }
            return defaults
        }
    }

    /** Selects the codec from the catalog's metadata format at each read. */
    class Selector(private val catalog: DucklakeCatalog, columnTrees: DucklakeColumnTreeCache) {
        private val targetDecoded: DucklakeInlinedRowCodec = TargetDecoded(catalog)
        private val legacyDecoded: DucklakeInlinedRowCodec = LegacyDecoded(catalog, columnTrees)

        fun codec(): DucklakeInlinedRowCodec = if (catalog.getSpecVersion() == "1.1") targetDecoded else legacyDecoded

        /** The bounded, paged inline reader of a format-1.1 controlled catalog, if this is one. */
        fun controlledReads(): DucklakeControlledReads? =
            (catalog as? DucklakeControlledReads)?.takeIf { catalog.getSpecVersion() == "1.1" }
    }

    private companion object {
        inline fun <T> translateCatalog(action: () -> T): T = try {
            action()
        }
        catch (e: DucklakeException) {
            throw DucklakeCatalogExceptions.translateCatalogException(e)
        }
    }
}
