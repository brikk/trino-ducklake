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

import com.google.common.base.Ascii
import com.google.common.collect.ImmutableList.toImmutableList
import com.google.common.collect.ImmutableMap
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeCatalogCorruptionException
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.trino.plugin.DucklakeMetadataTables.MetadataTableName
import dev.brikk.ducklake.trino.plugin.DucklakeMetadataTables.getMetadataColumns
import dev.brikk.ducklake.trino.plugin.DucklakeMetadataTables.parseMetadataTableName
import io.trino.spi.connector.ColumnMetadata
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.connector.SchemaTablePrefix
import java.util.Locale
import java.util.Optional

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
        private val COMPOSITE_BASE_TYPES = setOf("list", "map", "struct")

        fun load(catalog: DucklakeCatalog, tableId: Long, snapshotId: Long): DucklakeTableColumns =
                fromAllColumns(catalog.getAllColumnsWithParentage(tableId, snapshotId), catalog::chargePlanningText)

        fun listTableColumns(
                catalog: DucklakeCatalog,
                typeConverter: DucklakeTypeConverter,
                snapshotId: Long,
                prefix: SchemaTablePrefix): Map<SchemaTableName, List<ColumnMetadata>> {
            val columns: ImmutableMap.Builder<SchemaTableName, List<ColumnMetadata>> = ImmutableMap.builder()
            if (prefix.table.isPresent) {
                val tableName = prefix.toSchemaTableName()
                val metadataTable: MetadataTableName? = parseMetadataTableName(tableName)
                if (metadataTable != null) {
                    val baseTable = SchemaTableName(tableName.schemaName, metadataTable.baseTableName)
                    if (catalog.getTable(baseTable.schemaName, baseTable.tableName, snapshotId) != null) {
                        columns.put(tableName, getMetadataColumns(metadataTable.metadataTableType))
                    }
                }
                else {
                    catalog.getTable(tableName.schemaName, tableName.tableName, snapshotId)?.let { table ->
                        columns.put(tableName, columnMetadata(catalog, typeConverter, table.tableId, snapshotId))
                    }
                }
                return columns.buildOrThrow()
            }

            for (entry in resolvedSchemas(catalog, snapshotId, prefix)) {
                collectSchemaTableColumns(catalog, typeConverter, snapshotId, entry, columns)
            }
            return columns.buildOrThrow()
        }

        private data class SchemaListingTarget(
                val foldedSchemaName: String,
                val candidateSchema: DucklakeSchema,
                val targetSchema: DucklakeSchema)

        private fun collectSchemaTableColumns(
                catalog: DucklakeCatalog,
                typeConverter: DucklakeTypeConverter,
                snapshotId: Long,
                entry: SchemaListingTarget,
                columns: ImmutableMap.Builder<SchemaTableName, List<ColumnMetadata>>) {
            val candidateTables = catalog.listTables(entry.candidateSchema.schemaId, snapshotId)
            val targetTables = if (entry.targetSchema.schemaId == entry.candidateSchema.schemaId) {
                candidateTables
            }
            else {
                catalog.listTables(entry.targetSchema.schemaId, snapshotId)
            }
            val tablesByAsciiLower: Map<String, List<DucklakeTable>> =
                    targetTables.groupBy { Ascii.toLowerCase(it.tableName) }
            val seenNames = hashSetOf<SchemaTableName>()
            for (table in candidateTables) {
                val normalizedName = SchemaTableName(entry.foldedSchemaName, table.tableName)
                if (!seenNames.add(normalizedName)) {
                    continue
                }
                val metadataTable: MetadataTableName? = parseMetadataTableName(normalizedName)
                if (metadataTable != null) {
                    val base = uniqueAsciiMatch(
                            catalog,
                            tablesByAsciiLower[Ascii.toLowerCase(metadataTable.baseTableName)],
                            "table name",
                            metadataTable.baseTableName)
                    if (base != null) {
                        columns.put(normalizedName, getMetadataColumns(metadataTable.metadataTableType))
                    }
                }
                else {
                    val resolvedTable = uniqueAsciiMatch(
                            catalog,
                            tablesByAsciiLower[Ascii.toLowerCase(normalizedName.tableName)],
                            "table name",
                            normalizedName.tableName)
                    if (resolvedTable != null) {
                        columns.put(
                                normalizedName,
                                columnMetadata(catalog, typeConverter, resolvedTable.tableId, snapshotId))
                    }
                }
            }
        }

        private fun resolvedSchemas(
                catalog: DucklakeCatalog,
                snapshotId: Long,
                prefix: SchemaTablePrefix): List<SchemaListingTarget> {
            if (prefix.schema.isPresent) {
                // SchemaTablePrefix preserves raw casing while SchemaTableName folds via Locale.ENGLISH.
                // Verify the raw prefix schema exists, then resolve the folded schema name that Trino
                // point lookups will target so unreachable Unicode schemas are never published and
                // distinct Unicode-case schemas never cross-publish each other's columns.
                val rawRequested = prefix.schema.get()
                val rawSchema = catalog.getSchema(rawRequested, snapshotId) ?: return emptyList()
                val folded = rawRequested.lowercase(Locale.ENGLISH)
                val targetSchema = if (Ascii.equalsIgnoreCase(rawRequested, folded)) {
                    rawSchema
                }
                else {
                    catalog.getSchema(folded, snapshotId) ?: return emptyList()
                }
                return listOf(SchemaListingTarget(folded, rawSchema, targetSchema))
            }
            val listedSchemas = catalog.listSchemas(snapshotId)
            val schemasByAsciiLower: Map<String, List<DucklakeSchema>> =
                    listedSchemas.groupBy { Ascii.toLowerCase(it.schemaName) }
            val seenFolded = hashSetOf<String>()
            val resolved = mutableListOf<SchemaListingTarget>()
            for (schema in listedSchemas) {
                // SchemaTableName folds schema names with Locale.ENGLISH; only publish schemas
                // that remain reachable under DuckLake's ASCII case-insensitive lookup.
                val folded = schema.schemaName.lowercase(Locale.ENGLISH)
                if (seenFolded.add(folded)) {
                    uniqueAsciiMatch(
                            catalog,
                            schemasByAsciiLower[Ascii.toLowerCase(folded)],
                            "schema name",
                            folded)?.let { target ->
                        resolved += SchemaListingTarget(folded, target, target)
                    }
                }
            }
            return resolved
        }

        private fun <T> uniqueAsciiMatch(
                catalog: DucklakeCatalog,
                matches: List<T>?,
                identity: String,
                name: String): T? {
            if (matches == null) {
                return null
            }
            if (matches.size > 1) {
                catalog.refusePlanning("duplicate $identity")
                corrupt("Ambiguous duplicate $identity: $name")
            }
            return matches.singleOrNull()
        }

        private fun columnMetadata(
                catalog: DucklakeCatalog,
                typeConverter: DucklakeTypeConverter,
                tableId: Long,
                snapshotId: Long): List<ColumnMetadata> {
            val (tableColumns, allColumns) = load(catalog, tableId, snapshotId)
            return tableColumns.stream()
                    .map { column ->
                        val trinoType = typeConverter.toTrinoType(column, allColumns)
                        ColumnMetadata.builder()
                                .setName(column.columnName)
                                .setType(trinoType)
                                .setDefaultValue(Optional.ofNullable(
                                        DucklakeCurrentDefaultTranslator.toTrinoDefault(column, trinoType)))
                                .setNullable(column.nullsAllowed)
                                .build()
                    }
                    .collect(toImmutableList())
        }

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

            fun resolveType(column: DucklakeColumn): String {
                if (!visiting.add(column.columnId)) {
                    corrupt("Column hierarchy cycle at column ${column.columnName} (${column.columnId})")
                }
                try {
                    val children = childrenByParent[column.columnId].orEmpty()
                    val normalizedType = column.columnType.trim().lowercase(Locale.ROOT)
                    val result = when (normalizedType) {
                        "list" -> {
                            if (children.size != 1) {
                                corrupt("List column must have exactly one child column: ${column.columnName}")
                            }
                            "list<${resolveType(children.single())}>"
                        }
                        "struct" -> {
                            val fields = children.joinToString(",") { child ->
                                "${catalogTypeFieldName(child.columnName)}:${resolveType(child)}"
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
                            "map<${resolveType(keyChild)},${resolveType(valueChild)}>"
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
                        val resolved = resolveType(column)
                        if (resolved == column.columnType) column else column.copy(columnType = resolved)
                    }
        }
    }
}
