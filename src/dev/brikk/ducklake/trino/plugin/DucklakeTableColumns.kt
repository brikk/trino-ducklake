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
import dev.brikk.ducklake.catalog.DucklakeCatalogCorruptionException
import dev.brikk.ducklake.catalog.DucklakeColumn
import java.util.Locale

/**
 * Column metadata loaded for one `(tableId, snapshotId)` from a single
 * [DucklakeCatalog.getAllColumnsWithParentage] read:
 * - [topLevel] contains top-level columns (`parentColumn == null`) with composite types resolved
 *   to the catalog type grammar (`struct<...>`, `list<...>`, `map<...,...>`), matching
 *   [DucklakeCatalog.getTableColumns].
 * - [all] is the unmodified flat parent/child tree from [DucklakeCatalog.getAllColumnsWithParentage],
 *   preserving raw composite node types (`struct`/`list`/`map`) and parentage for tree-based type
 *   conversion, field-id mapping, and Parquet schema annotation.
 */
internal data class DucklakeTableColumns(
        val topLevel: List<DucklakeColumn>,
        val all: List<DucklakeColumn>) {
    companion object {
        private const val MAX_NESTING_DEPTH = 64
        private val COMPOSITE_BASE_TYPES = setOf("list", "map", "struct")

        fun load(catalog: DucklakeCatalog, tableId: Long, snapshotId: Long): DucklakeTableColumns =
                fromAllColumns(catalog.getAllColumnsWithParentage(tableId, snapshotId), catalog::chargePlanningText)

        fun fromAllColumns(
                allColumns: List<DucklakeColumn>,
                chargeRenderedText: (String) -> Unit = {}): DucklakeTableColumns =
                DucklakeTableColumns(resolveTopLevelColumns(allColumns, chargeRenderedText), allColumns)

        private fun corrupt(message: String): Nothing = throw DucklakeCatalogCorruptionException(message)

        fun resolveTopLevelColumns(
                allColumns: List<DucklakeColumn>,
                chargeRenderedText: (String) -> Unit = {}): List<DucklakeColumn> {
            val childrenByParent: Map<Long, List<DucklakeColumn>> = allColumns
                    .mapNotNull { column -> column.parentColumn?.let { parent -> parent to column } }
                    .groupBy({ it.first }, { it.second })
                    .mapValues { (_, children) ->
                        children.sortedWith(compareBy<DucklakeColumn> { it.columnOrder }.thenBy { it.columnId })
                    }
            val visiting = mutableSetOf<Long>()

            fun resolveType(column: DucklakeColumn, depth: Int): String {
                if (!visiting.add(column.columnId) || depth > MAX_NESTING_DEPTH) {
                    corrupt(
                            "Column hierarchy cycle or excessive nesting depth at column " +
                                    "${column.columnName} (${column.columnId})")
                }
                try {
                    val children = childrenByParent[column.columnId].orEmpty()
                    val normalizedType = column.columnType.trim().lowercase(Locale.ROOT)
                    val result = when (normalizedType) {
                        "list" -> {
                            if (children.size != 1) {
                                corrupt("List column must have exactly one child column: ${column.columnName}")
                            }
                            "list<${resolveType(children.single(), depth + 1)}>"
                        }
                        "struct" -> {
                            val fields = children.joinToString(",") { child ->
                                "${catalogTypeFieldName(child.columnName)}:${resolveType(child, depth + 1)}"
                            }
                            "struct<$fields>"
                        }
                        "map" -> {
                            if (children.size != 2) {
                                corrupt("Map column must have exactly two child columns: ${column.columnName}")
                            }
                            val key = children.singleOrNull { it.columnName.equals("key", ignoreCase = true) }
                            val value = children.singleOrNull { it.columnName.equals("value", ignoreCase = true) }
                            val (keyChild, valueChild) = if (key != null && value != null) {
                                key to value
                            }
                            else {
                                children[0] to children[1]
                            }
                            "map<${resolveType(keyChild, depth + 1)},${resolveType(valueChild, depth + 1)}>"
                        }
                        else -> {
                            val baseType = normalizedType.substringBefore('<')
                            if (baseType !in COMPOSITE_BASE_TYPES && children.isNotEmpty()) {
                                corrupt("Scalar column must not have child columns: ${column.columnName}")
                            }
                            column.columnType
                        }
                    }
                    chargeRenderedText(result)
                    return result
                }
                finally {
                    visiting.remove(column.columnId)
                }
            }

            return allColumns
                    .filter { it.parentColumn == null }
                    .map { column ->
                        val resolved = resolveType(column, depth = 0)
                        if (resolved == column.columnType) column else column.copy(columnType = resolved)
                    }
        }
    }
}
