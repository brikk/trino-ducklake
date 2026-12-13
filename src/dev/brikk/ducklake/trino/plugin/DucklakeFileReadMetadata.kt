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
import dev.brikk.ducklake.catalog.DucklakeChangeFeedDeletion
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeColumnMapping
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeDeletionPageEntry
import dev.brikk.ducklake.catalog.DucklakeFilePartitionCursor
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.DucklakeInvalidOperationException
import dev.brikk.ducklake.catalog.DucklakeNameMappingCursor
import dev.brikk.ducklake.catalog.DucklakeNameMappingRow
import dev.brikk.ducklake.catalog.DucklakePartitionField
import dev.brikk.ducklake.catalog.DucklakePartitionFieldCursor
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import dev.brikk.ducklake.catalog.DucklakeResolvedNameMap
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import java.util.Optional

internal data class FileReadMetadataBudget(
        val idBatchSize: Int = DucklakeFileReadMetadata.ID_LOOKUP_BATCH_SIZE,
        val pageSize: Int = DucklakeFileReadMetadata.PARTITION_PAGE_SIZE,
        val maxPartitionSpecs: Int? = DucklakeFileReadMetadata.MAX_PARTITION_SPECS,
        val maxPartitionFields: Int = DucklakeFileReadMetadata.MAX_PARTITION_FIELDS,
        val maxLookupFiles: Int? = DucklakeFileReadMetadata.MAX_LOOKUP_FILES,
        val maxPartitionValues: Int = DucklakeFileReadMetadata.MAX_PARTITION_VALUES,
        val maxPartitionValueTextBytes: Long = DucklakeFileReadMetadata.MAX_PARTITION_VALUE_TEXT_BYTES,
        val maxNameMappings: Int? = DucklakeFileReadMetadata.MAX_NAME_MAPPINGS,
        val maxNameMapRows: Int = DucklakeFileReadMetadata.MAX_NAME_MAP_ROWS,
        val maxNameMapTextBytes: Long = DucklakeFileReadMetadata.MAX_NAME_MAP_TEXT_BYTES,
        val readWorkLimits: DucklakeReadWorkLimits? = null) {
    companion object {
        /**
         * Ordinary table scans: keep bounded SQL paging and enforce configured [readWorkLimits]
         * plus cumulative row/text-byte bounds across all selected partition and name-map batches.
         */
        fun forTableScan(readWorkLimits: DucklakeReadWorkLimits): FileReadMetadataBudget =
                FileReadMetadataBudget(
                        idBatchSize = DucklakeFileReadMetadata.ID_LOOKUP_BATCH_SIZE,
                        pageSize = DucklakeFileReadMetadata.PARTITION_PAGE_SIZE,
                        maxPartitionSpecs = null,
                        maxPartitionFields = DucklakeFileReadMetadata.MAX_PARTITION_FIELDS,
                        maxLookupFiles = null,
                        maxPartitionValues = maxOf(
                                DucklakeFileReadMetadata.MAX_PARTITION_VALUES,
                                readWorkLimits.maxFiles),
                        maxPartitionValueTextBytes = DucklakeFileReadMetadata.MAX_PARTITION_VALUE_TEXT_BYTES,
                        maxNameMappings = null,
                        maxNameMapRows = DucklakeFileReadMetadata.MAX_NAME_MAP_ROWS,
                        maxNameMapTextBytes = DucklakeFileReadMetadata.MAX_NAME_MAP_TEXT_BYTES,
                        readWorkLimits = readWorkLimits)

        /** CDC scans: enforce strict shared budgets in addition to configured [readWorkLimits]. */
        fun forChangeFeed(readWorkLimits: DucklakeReadWorkLimits): FileReadMetadataBudget =
                FileReadMetadataBudget(readWorkLimits = readWorkLimits)
    }
}

/**
 * Shared per-file scan metadata loader reused by both normal table scans ([DucklakeSplitManager])
 * and change-feed scans ([DucklakeChangeFeedPlanner]):
 *
 * - Authoritative `field_id -> parquet source column name` maps from `ducklake_column_mapping` +
 *   `ducklake_name_mapping` via bounded exact-ID pages (`getColumnMappingsByIdsPage` /
 *   `getNameMappingsByIdsPage` on legacy JDBC, `getNameMapsByIds` on controlled/test catalogs).
 * - Exact-ID partition specs and file partition values via bounded SQL pages
 *   (`getPartitionFieldsByIdsPage` / `getFilePartitionValuesByFileIdsPage` on legacy JDBC,
 *   `getPartitionSpecsByIds` / `getFilePartitionValuesByFileIds` on controlled/test catalogs) —
 *   including retired specs and retired/deleted files — plus hive-path partition values
 *   (`is_partition` name-map entries). Enforces cumulative row and UTF-8 text-byte budgets across
 *   all selected batches and pages without resetting per batch.
 */
internal class DucklakeFileReadMetadata(
        private val partitionSpecsById: Map<Long, DucklakePartitionSpec>,
        private val partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>>,
        private val nameMapsByMappingId: Map<Long, DucklakeResolvedNameMap>) {

    internal data class FileNameMapping(
            val present: Boolean,
            val fieldIdToParquetSourceName: Map<Long, String>)

    fun nameMapping(file: DucklakeDataFile): FileNameMapping {
        val mappingId: Long = file.mappingId ?: return FileNameMapping(present = false, emptyMap())
        val resolved: DucklakeResolvedNameMap = nameMapsByMappingId[mappingId]
                ?: throw TrinoException(
                        GENERIC_INTERNAL_ERROR,
                        "Missing registered name mapping $mappingId for data file ${file.dataFileId} (${file.path})")
        return FileNameMapping(present = true, fieldIdToParquetSourceName = resolved.columnNames)
    }

    fun hasHivePartitionMappings(): Boolean =
            nameMapsByMappingId.values.any { it.partitionNames.isNotEmpty() }

    fun hivePartitionColumnIds(
            file: DucklakeDataFile,
            storedColumns: Map<Long, DucklakeColumn>? = null): Set<Long> =
            file.mappingId
                    ?.let { mid -> nameMapsByMappingId[mid]?.partitionNames?.keys }
                    ?.let { ids ->
                        if (storedColumns == null) ids.toSet()
                        else ids.filterTo(LinkedHashSet()) { it in storedColumns }
                    }
                    ?: emptySet()

    fun partitionValuesByColumnId(
            file: DucklakeDataFile,
            resolvedDataFilePath: String,
            storedColumns: Map<Long, DucklakeColumn>? = null): Map<Long, String?> {
        val fileSpec: Optional<DucklakePartitionSpec> =
                file.partitionId?.let { Optional.ofNullable(partitionSpecsById[it]) } ?: Optional.empty()
        val mappingId: Long? = file.mappingId
        val partitionNameMapsByMappingId: Map<Long, Map<Long, String>> =
                if (mappingId != null) {
                    nameMapsByMappingId[mappingId]?.partitionNames
                            ?.takeIf { it.isNotEmpty() }
                            ?.let { mapOf(mappingId to it) }
                            ?: emptyMap()
                }
                else {
                    emptyMap()
                }
        return DucklakePartitionPruner.resolvePartitionValuesByColumnId(
                file,
                resolvedDataFilePath,
                fileSpec,
                partitionValuesByFile,
                partitionNameMapsByMappingId,
                storedColumns)
    }

    private class CumulativeMetadataBudgetState(
            var rows: Int = 0,
            var textBytes: Long = 0L)

    companion object {
        const val ID_LOOKUP_BATCH_SIZE: Int = 256
        const val PARTITION_PAGE_SIZE: Int = 256
        const val MAX_PARTITION_SPECS: Int = 1024
        const val MAX_PARTITION_FIELDS: Int = 16_384
        const val MAX_LOOKUP_FILES: Int = 8192
        const val MAX_PARTITION_VALUES: Int = 65_536
        const val MAX_PARTITION_VALUE_TEXT_BYTES: Long = 16L * 1024L * 1024L
        const val MAX_NAME_MAPPINGS: Int = 1024
        const val MAX_NAME_MAP_ROWS: Int = 16_384
        const val MAX_NAME_MAP_TEXT_BYTES: Long = 16L * 1024L * 1024L
        private const val MAX_NAME_MAP_DEPTH: Int = 64
        private const val MAP_BY_NAME: String = "map_by_name"

        val EMPTY: DucklakeFileReadMetadata =
                DucklakeFileReadMetadata(emptyMap(), emptyMap(), emptyMap())

        fun load(
                catalog: DucklakeCatalog,
                tableId: Long,
                dataFiles: Collection<DucklakeDataFile>,
                budget: FileReadMetadataBudget = FileReadMetadataBudget()): DucklakeFileReadMetadata {
            if (dataFiles.isEmpty()) {
                return EMPTY
            }
            val partitionIds: Set<Long> = dataFiles.mapNotNullTo(LinkedHashSet()) { it.partitionId }
            val partitionSpecsById: Map<Long, DucklakePartitionSpec> =
                    loadPartitionSpecsByIds(catalog, tableId, partitionIds, budget)
            val identitySpecIds: Set<Long> = partitionSpecsById.values
                    .filter { spec -> spec.fields.any { it.transform == DucklakePartitionTransform.IDENTITY } }
                    .mapTo(HashSet()) { it.partitionId }
            val identityPartitionedFileIds: Set<Long> = dataFiles
                    .filter { file -> file.partitionId != null && file.partitionId in identitySpecIds }
                    .mapTo(LinkedHashSet()) { it.dataFileId }
            val partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>> =
                    loadPartitionValuesByFileIds(catalog, tableId, identityPartitionedFileIds, budget)
            val mappingIds: Set<Long> = dataFiles.mapNotNullTo(LinkedHashSet()) { it.mappingId }
            val nameMapsByMappingId: Map<Long, DucklakeResolvedNameMap> =
                    loadNameMapsByIds(catalog, tableId, mappingIds, budget)
            return DucklakeFileReadMetadata(
                    partitionSpecsById,
                    partitionValuesByFile,
                    nameMapsByMappingId)
        }

        private fun loadPartitionSpecsByIds(
                catalog: DucklakeCatalog,
                tableId: Long,
                partitionIds: Set<Long>,
                budget: FileReadMetadataBudget): Map<Long, DucklakePartitionSpec> {
            if (partitionIds.isEmpty()) {
                return emptyMap()
            }
            budget.maxPartitionSpecs?.let { limit ->
                if (partitionIds.size > limit) {
                    refuse("Partition spec lookup exceeded budget ($limit)")
                }
            }
            budget.readWorkLimits?.descriptors(partitionIds.size.toLong())
            val specsById: Map<Long, DucklakePartitionSpec> = when (catalog) {
                is JdbcDucklakeCatalog -> drainJdbcPartitionSpecsByIds(catalog, tableId, partitionIds, budget)
                else -> loadCatalogPartitionSpecsByIds(catalog, tableId, partitionIds, budget)
            }
            for (partitionId in partitionIds) {
                if (partitionId !in specsById) {
                    failInternal("Missing required partition spec $partitionId for table $tableId")
                }
            }
            return specsById
        }

        private fun drainJdbcPartitionSpecsByIds(
                catalog: JdbcDucklakeCatalog,
                tableId: Long,
                partitionIds: Set<Long>,
                budget: FileReadMetadataBudget): Map<Long, DucklakePartitionSpec> {
            val fieldsByPartitionId = LinkedHashMap<Long, MutableMap<Int, DucklakePartitionField>>(partitionIds.size)
            var totalFields = 0
            for (batch in partitionIds.chunked(budget.idBatchSize)) {
                var cursor: DucklakePartitionFieldCursor? = null
                while (true) {
                    checkNotInterrupted()
                    val page = translateCatalogRefusal {
                        catalog.getPartitionFieldsByIdsPage(tableId, batch, cursor, budget.pageSize)
                    }
                    if (page.isEmpty()) {
                        break
                    }
                    for (entry in page) {
                        totalFields = mergePartitionSpecField(
                                tableId, entry.cursor, entry.tableId, entry.field, fieldsByPartitionId, totalFields, budget)
                    }
                    val nextCursor = page.last().cursor
                    if (nextCursor == cursor) {
                        refuse("Non-advancing partition spec page cursor at $nextCursor")
                    }
                    cursor = nextCursor
                }
            }
            return fieldsByPartitionId.mapValues { (partitionId, byKey) ->
                DucklakePartitionSpec(partitionId, tableId, byKey.values.toList())
            }
        }

        private fun mergePartitionSpecField(
                expectedTableId: Long,
                cursor: DucklakePartitionFieldCursor,
                entryTableId: Long,
                field: DucklakePartitionField,
                fieldsByPartitionId: MutableMap<Long, MutableMap<Int, DucklakePartitionField>>,
                currentTotal: Int,
                budget: FileReadMetadataBudget): Int {
            if (entryTableId != expectedTableId) {
                failInternal("Partition spec ${cursor.partitionId} belongs to table $entryTableId, expected $expectedTableId")
            }
            val byKeyIndex = fieldsByPartitionId.getOrPut(cursor.partitionId) { LinkedHashMap() }
            val existing = byKeyIndex[cursor.partitionKeyIndex]
            if (existing != null) {
                if (existing != field) {
                    refuse("Ambiguous partition spec metadata for partition_id ${cursor.partitionId}")
                }
                return currentTotal
            }
            if (currentTotal >= budget.maxPartitionFields) {
                refuse("Partition spec lookup exceeded field budget (${budget.maxPartitionFields})")
            }
            byKeyIndex[cursor.partitionKeyIndex] = field
            return currentTotal + 1
        }

        private fun loadCatalogPartitionSpecsByIds(
                catalog: DucklakeCatalog,
                tableId: Long,
                partitionIds: Set<Long>,
                budget: FileReadMetadataBudget): Map<Long, DucklakePartitionSpec> {
            val specsById = HashMap<Long, DucklakePartitionSpec>(partitionIds.size)
            var totalFields = 0
            for (batch in partitionIds.chunked(budget.idBatchSize)) {
                checkNotInterrupted()
                val fetched = catalog.getPartitionSpecsByIds(tableId, batch)
                for (spec in fetched) {
                    if (spec.tableId != tableId) {
                        failInternal("Partition spec ${spec.partitionId} belongs to table ${spec.tableId}, expected $tableId")
                    }
                    val existing = specsById[spec.partitionId]
                    if (existing != null) {
                        if (existing != spec) {
                            refuse("Ambiguous partition spec metadata for partition_id ${spec.partitionId}")
                        }
                        continue
                    }
                    if (spec.fields.size > budget.maxPartitionFields - totalFields) {
                        refuse("Partition spec lookup exceeded field budget (${budget.maxPartitionFields})")
                    }
                    totalFields += spec.fields.size
                    specsById[spec.partitionId] = spec
                }
            }
            return specsById
        }

        private fun loadPartitionValuesByFileIds(
                catalog: DucklakeCatalog,
                tableId: Long,
                dataFileIds: Set<Long>,
                budget: FileReadMetadataBudget): Map<Long, List<DucklakeFilePartitionValue>> {
            if (dataFileIds.isEmpty()) {
                return emptyMap()
            }
            budget.maxLookupFiles?.let { limit ->
                if (dataFileIds.size > limit) {
                    refuse("File partition value lookup exceeded file budget ($limit)")
                }
            }
            budget.readWorkLimits?.descriptors(dataFileIds.size.toLong())
            val valuesByFile = HashMap<Long, MutableMap<Int, DucklakeFilePartitionValue>>(dataFileIds.size)
            val state = CumulativeMetadataBudgetState()
            when (catalog) {
                is JdbcDucklakeCatalog -> drainJdbcPartitionValuesByFileIds(
                        catalog, tableId, dataFileIds, budget, valuesByFile, state)
                else -> loadCatalogPartitionValuesByFileIds(
                        catalog, tableId, dataFileIds, budget, valuesByFile, state)
            }
            return valuesByFile.mapValues { (_, byKey) -> byKey.values.toList() }
        }

        private fun drainJdbcPartitionValuesByFileIds(
                catalog: JdbcDucklakeCatalog,
                tableId: Long,
                dataFileIds: Set<Long>,
                budget: FileReadMetadataBudget,
                valuesByFile: MutableMap<Long, MutableMap<Int, DucklakeFilePartitionValue>>,
                state: CumulativeMetadataBudgetState) {
            for (batch in dataFileIds.chunked(budget.idBatchSize)) {
                var cursor: DucklakeFilePartitionCursor? = null
                while (true) {
                    checkNotInterrupted()
                    val page = translateCatalogRefusal {
                        catalog.getFilePartitionValuesByFileIdsPage(tableId, batch, cursor, budget.pageSize)
                    }
                    if (page.isEmpty()) {
                        break
                    }
                    for (entry in page) {
                        mergePartitionValue(entry.dataFileId, entry, valuesByFile, state, budget)
                    }
                    val last = page.last()
                    val nextCursor = DucklakeFilePartitionCursor(last.dataFileId, last.partitionKeyIndex)
                    if (nextCursor == cursor) {
                        refuse("Non-advancing file partition value page cursor at $nextCursor")
                    }
                    cursor = nextCursor
                }
            }
        }

        private fun loadCatalogPartitionValuesByFileIds(
                catalog: DucklakeCatalog,
                tableId: Long,
                dataFileIds: Set<Long>,
                budget: FileReadMetadataBudget,
                valuesByFile: MutableMap<Long, MutableMap<Int, DucklakeFilePartitionValue>>,
                state: CumulativeMetadataBudgetState) {
            for (batch in dataFileIds.chunked(budget.idBatchSize)) {
                checkNotInterrupted()
                val fetched = translateCatalogRefusal { catalog.getFilePartitionValuesByFileIds(tableId, batch) }
                for ((fileId, entries) in fetched) {
                    for (entry in entries) {
                        mergePartitionValue(fileId, entry, valuesByFile, state, budget)
                    }
                }
            }
        }

        private fun mergePartitionValue(
                fileId: Long,
                entry: DucklakeFilePartitionValue,
                valuesByFile: MutableMap<Long, MutableMap<Int, DucklakeFilePartitionValue>>,
                state: CumulativeMetadataBudgetState,
                budget: FileReadMetadataBudget) {
            if (entry.dataFileId != fileId) {
                failInternal("Partition value entry data_file_id ${entry.dataFileId} mismatches map key $fileId")
            }
            val byKeyIndex = valuesByFile.getOrPut(fileId) { LinkedHashMap() }
            val existing = byKeyIndex[entry.partitionKeyIndex]
            if (existing != null) {
                if (existing.partitionValue != entry.partitionValue) {
                    refuse("Conflicting partition values for data_file_id $fileId key index ${entry.partitionKeyIndex}")
                }
                return
            }
            if (state.rows >= budget.maxPartitionValues) {
                refuse("File partition value lookup exceeded value budget (${budget.maxPartitionValues})")
            }
            val textBytes = utf8UpperBoundBytes(entry.partitionValue)
            if (textBytes > budget.maxPartitionValueTextBytes - state.textBytes) {
                refuse("File partition value lookup exceeded text budget (${budget.maxPartitionValueTextBytes} bytes)")
            }
            state.rows += 1
            state.textBytes += textBytes
            byKeyIndex[entry.partitionKeyIndex] = entry
        }

        private fun loadNameMapsByIds(
                catalog: DucklakeCatalog,
                tableId: Long,
                mappingIds: Set<Long>,
                budget: FileReadMetadataBudget): Map<Long, DucklakeResolvedNameMap> {
            if (mappingIds.isEmpty()) {
                return emptyMap()
            }
            budget.maxNameMappings?.let { limit ->
                if (mappingIds.size > limit) {
                    refuse("Name-map lookup exceeded mapping count budget ($limit)")
                }
            }
            budget.readWorkLimits?.descriptors(mappingIds.size.toLong())
            val state = CumulativeMetadataBudgetState()
            return when (catalog) {
                is JdbcDucklakeCatalog -> drainJdbcNameMapsByIds(catalog, tableId, mappingIds, budget, state)
                else -> loadCatalogNameMapsByIds(catalog, tableId, mappingIds, budget, state)
            }
        }

        private fun drainJdbcNameMapsByIds(
                catalog: JdbcDucklakeCatalog,
                tableId: Long,
                mappingIds: Set<Long>,
                budget: FileReadMetadataBudget,
                state: CumulativeMetadataBudgetState): Map<Long, DucklakeResolvedNameMap> {
            val headers: Map<Long, DucklakeColumnMapping> =
                    drainJdbcColumnMappingHeaders(catalog, tableId, mappingIds, budget, state)
            if (headers.isEmpty()) {
                return emptyMap()
            }
            val rowsByMappingId: Map<Long, Map<Long, DucklakeNameMappingRow>> =
                    drainJdbcNameMappingEntries(catalog, headers.keys, budget, state)
            val resolved = LinkedHashMap<Long, DucklakeResolvedNameMap>(headers.size)
            for ((mappingId, header) in headers) {
                val rowsByColId = rowsByMappingId[mappingId].orEmpty()
                resolved[mappingId] = assembleValidatedNameMap(header, rowsByColId)
            }
            return resolved
        }

        private fun drainJdbcColumnMappingHeaders(
                catalog: JdbcDucklakeCatalog,
                tableId: Long,
                mappingIds: Set<Long>,
                budget: FileReadMetadataBudget,
                state: CumulativeMetadataBudgetState): Map<Long, DucklakeColumnMapping> {
            val headers = LinkedHashMap<Long, DucklakeColumnMapping>(mappingIds.size)
            for (batch in mappingIds.chunked(budget.idBatchSize)) {
                var cursor: Long? = null
                while (true) {
                    checkNotInterrupted()
                    val page = translateCatalogRefusal {
                        catalog.getColumnMappingsByIdsPage(batch, cursor, budget.pageSize)
                    }
                    if (page.isEmpty()) {
                        break
                    }
                    for (header in page) {
                        mergeColumnMappingHeader(tableId, header, headers, state, budget)
                    }
                    val nextCursor = page.last().mappingId
                    if (nextCursor == cursor) {
                        refuse("Non-advancing column-mapping page cursor at $nextCursor")
                    }
                    cursor = nextCursor
                }
            }
            return headers
        }

        private fun mergeColumnMappingHeader(
                expectedTableId: Long,
                header: DucklakeColumnMapping,
                headers: MutableMap<Long, DucklakeColumnMapping>,
                state: CumulativeMetadataBudgetState,
                budget: FileReadMetadataBudget) {
            if (header.tableId != expectedTableId) {
                failInternal("Column mapping ${header.mappingId} belongs to table ${header.tableId}, expected $expectedTableId")
            }
            if (header.type != MAP_BY_NAME) {
                refuse("Unsupported column mapping type '${header.type}' for mapping_id ${header.mappingId}")
            }
            val existing = headers[header.mappingId]
            if (existing != null) {
                if (existing != header) {
                    refuse("Ambiguous column mapping header for mapping_id ${header.mappingId}")
                }
                return
            }
            chargeNameMapRow(state, header.type, budget)
            headers[header.mappingId] = header
        }

        private fun drainJdbcNameMappingEntries(
                catalog: JdbcDucklakeCatalog,
                mappingIds: Set<Long>,
                budget: FileReadMetadataBudget,
                state: CumulativeMetadataBudgetState): Map<Long, Map<Long, DucklakeNameMappingRow>> {
            val rowsByMappingId = LinkedHashMap<Long, MutableMap<Long, DucklakeNameMappingRow>>(mappingIds.size)
            for (batch in mappingIds.chunked(budget.idBatchSize)) {
                var cursor: DucklakeNameMappingCursor? = null
                while (true) {
                    checkNotInterrupted()
                    val page = translateCatalogRefusal {
                        catalog.getNameMappingsByIdsPage(batch, cursor, budget.pageSize)
                    }
                    if (page.isEmpty()) {
                        break
                    }
                    for (entry in page) {
                        mergeNameMappingEntry(
                                entry.cursor.mappingId, entry.row, mappingIds, rowsByMappingId, state, budget)
                    }
                    val nextCursor = page.last().cursor
                    if (nextCursor == cursor) {
                        refuse("Non-advancing name-mapping page cursor at $nextCursor")
                    }
                    cursor = nextCursor
                }
            }
            return rowsByMappingId
        }

        private fun mergeNameMappingEntry(
                mappingId: Long,
                row: DucklakeNameMappingRow,
                allowedMappingIds: Set<Long>,
                rowsByMappingId: MutableMap<Long, MutableMap<Long, DucklakeNameMappingRow>>,
                state: CumulativeMetadataBudgetState,
                budget: FileReadMetadataBudget) {
            if (mappingId !in allowedMappingIds) {
                failInternal("Name-mapping entry for unexpected mapping_id $mappingId")
            }
            val byColId = rowsByMappingId.getOrPut(mappingId) { LinkedHashMap() }
            val existing = byColId[row.mappingColumnId]
            if (existing != null) {
                if (existing != row) {
                    refuse("Duplicate name-mapping column_id ${row.mappingColumnId} for mapping_id $mappingId")
                }
                return
            }
            if (row.isPartition == true && row.parentMappingColumnId != null) {
                refuse("Nested Hive partition mapping is not supported for mapping_id $mappingId")
            }
            chargeNameMapRow(state, row.sourceName, budget)
            byColId[row.mappingColumnId] = row
        }

        private fun assembleValidatedNameMap(
                header: DucklakeColumnMapping,
                rowsByColId: Map<Long, DucklakeNameMappingRow>): DucklakeResolvedNameMap {
            val columnNames = LinkedHashMap<Long, String>()
            val partitionNames = LinkedHashMap<Long, String>()
            for (row in rowsByColId.values) {
                validateNameMappingParentChain(header.mappingId, row, rowsByColId)
                val targetMap = if (row.isPartition == true) partitionNames else columnNames
                val previous = targetMap.put(row.targetFieldId, row.sourceName)
                if (previous != null) {
                    refuse("Ambiguous target_field_id ${row.targetFieldId} in mapping_id ${header.mappingId}")
                }
            }
            return DucklakeResolvedNameMap(
                    header.mappingId,
                    header.tableId,
                    header.type,
                    columnNames,
                    partitionNames)
        }

        private fun validateNameMappingParentChain(
                mappingId: Long,
                row: DucklakeNameMappingRow,
                rowsByColId: Map<Long, DucklakeNameMappingRow>) {
            var parentId: Long? = row.parentMappingColumnId
            if (parentId == null) {
                return
            }
            val seen = HashSet<Long>()
            seen.add(row.mappingColumnId)
            while (parentId != null) {
                if (!seen.add(parentId) || seen.size - 1 > MAX_NAME_MAP_DEPTH) {
                    refuse("Name-mapping cycle/depth budget exceeded for mapping_id $mappingId")
                }
                val parent = rowsByColId[parentId]
                        ?: refuse("Missing name-mapping parent $parentId for mapping_id $mappingId")
                parentId = parent.parentMappingColumnId
            }
        }

        private fun loadCatalogNameMapsByIds(
                catalog: DucklakeCatalog,
                tableId: Long,
                mappingIds: Set<Long>,
                budget: FileReadMetadataBudget,
                state: CumulativeMetadataBudgetState): Map<Long, DucklakeResolvedNameMap> {
            val resolvedById = LinkedHashMap<Long, DucklakeResolvedNameMap>(mappingIds.size)
            for (batch in mappingIds.chunked(budget.idBatchSize)) {
                checkNotInterrupted()
                val fetched = translateCatalogRefusal { catalog.getNameMapsByIds(batch) }
                for ((mappingId, resolved) in fetched) {
                    mergeResolvedNameMap(tableId, mappingId, resolved, resolvedById, state, budget)
                }
            }
            return resolvedById
        }

        private fun mergeResolvedNameMap(
                expectedTableId: Long,
                mappingId: Long,
                resolved: DucklakeResolvedNameMap,
                resolvedById: MutableMap<Long, DucklakeResolvedNameMap>,
                state: CumulativeMetadataBudgetState,
                budget: FileReadMetadataBudget) {
            if (resolved.mappingId != mappingId) {
                failInternal("Name-map entry mapping_id ${resolved.mappingId} mismatches map key $mappingId")
            }
            if (resolved.tableId != expectedTableId) {
                failInternal("Column mapping $mappingId belongs to table ${resolved.tableId}, expected $expectedTableId")
            }
            if (resolved.type != MAP_BY_NAME) {
                refuse("Unsupported column mapping type '${resolved.type}' for mapping_id $mappingId")
            }
            val existing = resolvedById[mappingId]
            if (existing != null) {
                if (existing != resolved) {
                    refuse("Ambiguous name-map metadata for mapping_id $mappingId")
                }
                return
            }
            chargeNameMapRow(state, resolved.type, budget)
            for (sourceName in resolved.columnNames.values) {
                chargeNameMapRow(state, sourceName, budget)
            }
            for (sourceName in resolved.partitionNames.values) {
                chargeNameMapRow(state, sourceName, budget)
            }
            resolvedById[mappingId] = resolved
        }

        private fun chargeNameMapRow(
                state: CumulativeMetadataBudgetState,
                text: String?,
                budget: FileReadMetadataBudget) {
            if (state.rows >= budget.maxNameMapRows) {
                refuse("Name-map lookup exceeded row budget (${budget.maxNameMapRows})")
            }
            val textBytes = utf8UpperBoundBytes(text)
            if (textBytes > budget.maxNameMapTextBytes - state.textBytes) {
                refuse("Name-map lookup exceeded text budget (${budget.maxNameMapTextBytes} bytes)")
            }
            state.rows += 1
            state.textBytes += textBytes
        }

        private fun utf8UpperBoundBytes(value: String?): Long =
                if (value == null) 0L else value.length.toLong() * 3L

        private inline fun <T> translateCatalogRefusal(action: () -> T): T = try {
            action()
        } catch (failure: DucklakeInvalidOperationException) {
            throw TrinoException(NOT_SUPPORTED, failure.message, failure)
        }

        private fun checkNotInterrupted() {
            if (Thread.currentThread().isInterrupted) {
                throw java.util.concurrent.CancellationException("DuckLake partition metadata lookup cancelled")
            }
        }

        private fun refuse(message: String): Nothing = throw TrinoException(NOT_SUPPORTED, message)

        private fun failInternal(message: String): Nothing = throw TrinoException(GENERIC_INTERNAL_ERROR, message)
    }
}

internal class DeletionWithDataFile(
        val deletion: DucklakeChangeFeedDeletion,
        val dataFile: DucklakeDataFile)

internal data class DeletionFileLookupBudget(
        val idBatchSize: Int = ChangeFeedDeletionFiles.ID_LOOKUP_BATCH_SIZE,
        val maxLookupFiles: Int = ChangeFeedDeletionFiles.MAX_LOOKUP_DATA_FILES)

/**
 * Resolves each change-feed deletion to its backing [DucklakeDataFile] (carrying `dataFileId`,
 * `mappingId`, and `partitionId`) using exact `dataFileId`s and bounded batched
 * [DucklakeCatalog.getDataFilesByIds] lookups with ambiguity and metadata consistency checks
 * in both lanes:
 *
 * - Final-1.1 paged lane: uses `entry.cursor.dataFileId` (cross-checked against `entry.deletion.dataFileId`).
 * - Legacy 1.0 lane: requires non-null `deletion.dataFileId` from [DucklakeCatalog.getDeletionsBetween].
 *
 * Neither lane ever scans catalog-wide retained file references or per-origin snapshots.
 */
internal object ChangeFeedDeletionFiles {
    const val ID_LOOKUP_BATCH_SIZE: Int = 256
    const val MAX_LOOKUP_DATA_FILES: Int = 8192

    private data class DeletionFileKey(
            val path: String,
            val pathIsRelative: Boolean,
            val beginSnapshot: Long,
            val fileSizeBytes: Long,
            val footerSize: Long,
            val recordCount: Long,
            val rowIdStart: Long?)

    fun load(
            catalog: DucklakeCatalog,
            table: ChangeFeedTableHandle,
            insertFiles: List<DucklakeDataFile>,
            readWorkLimits: DucklakeReadWorkLimits,
            budget: DeletionFileLookupBudget = DeletionFileLookupBudget()): List<DeletionWithDataFile> {
        val entries: List<DucklakeDeletionPageEntry>? =
                catalog.getDeletionEntriesBetween(table.tableId, table.startSnapshot, table.endSnapshot)
        if (entries != null) {
            if (entries.isEmpty()) {
                return emptyList()
            }
            val deletionsWithIds: List<Pair<DucklakeChangeFeedDeletion, Long>> = entries.map { entry ->
                val cursorId = entry.cursor.dataFileId
                val deletionId = entry.deletion.dataFileId
                if (deletionId != null && deletionId != cursorId) {
                    failInternal("CDC deletion data_file_id mismatch: cursor=$cursorId, deletion=$deletionId")
                }
                entry.deletion to cursorId
            }
            return resolveByIds(catalog, table, insertFiles, deletionsWithIds, readWorkLimits, budget)
        }
        val legacyDeletions: List<DucklakeChangeFeedDeletion> =
                catalog.getDeletionsBetween(table.tableId, table.startSnapshot, table.endSnapshot)
        if (legacyDeletions.isEmpty()) {
            return emptyList()
        }
        val deletionsWithIds: List<Pair<DucklakeChangeFeedDeletion, Long>> = legacyDeletions.map { deletion ->
            val dataFileId = deletion.dataFileId
                    ?: failInternal(
                            "Legacy CDC deletion for '${deletion.dataFilePath}' at begin_snapshot " +
                                    "${deletion.dataFileBeginSnapshot} is missing required dataFileId")
            deletion to dataFileId
        }
        return resolveByIds(catalog, table, insertFiles, deletionsWithIds, readWorkLimits, budget)
    }

    private fun resolveByIds(
            catalog: DucklakeCatalog,
            table: ChangeFeedTableHandle,
            insertFiles: List<DucklakeDataFile>,
            deletionsWithIds: List<Pair<DucklakeChangeFeedDeletion, Long>>,
            readWorkLimits: DucklakeReadWorkLimits,
            budget: DeletionFileLookupBudget): List<DeletionWithDataFile> {
        val dataFilesById: MutableMap<Long, DucklakeDataFile> = indexById(table.tableId, insertFiles)
        val missingIds: Set<Long> =
                deletionsWithIds.map { it.second }.filterTo(LinkedHashSet()) { it !in dataFilesById }
        fetchDataFilesByIds(catalog, table.tableId, missingIds, readWorkLimits, dataFilesById, budget)
        return deletionsWithIds.map { (deletion, dataFileId) ->
            val dataFile = dataFilesById[dataFileId]
                    ?: failInternal("Missing required retained CDC data file $dataFileId ('${deletion.dataFilePath}')")
            if (keyOf(dataFile) != keyOf(deletion)) {
                failInternal("CDC deletion metadata mismatch for data file $dataFileId ('${deletion.dataFilePath}')")
            }
            DeletionWithDataFile(deletion, dataFile)
        }
    }

    private fun fetchDataFilesByIds(
            catalog: DucklakeCatalog,
            tableId: Long,
            ids: Set<Long>,
            readWorkLimits: DucklakeReadWorkLimits,
            target: MutableMap<Long, DucklakeDataFile>,
            budget: DeletionFileLookupBudget) {
        if (ids.isEmpty()) {
            return
        }
        if (ids.size > budget.maxLookupFiles) {
            refuse("CDC deletion lookup exceeded data file lookup budget (${budget.maxLookupFiles})")
        }
        readWorkLimits.descriptors(ids.size.toLong())
        var cumulativeFiles = 0L
        var cumulativeRows = 0L
        for (batch in ids.chunked(budget.idBatchSize)) {
            checkNotInterrupted()
            val fetched = catalog.getDataFilesByIds(tableId, batch)
            cumulativeFiles = Math.addExact(cumulativeFiles, fetched.size.toLong())
            if (cumulativeFiles > budget.maxLookupFiles.toLong()) {
                refuse("CDC deletion lookup returned more data files than budget (${budget.maxLookupFiles})")
            }
            readWorkLimits.descriptors(cumulativeFiles)
            for (df in fetched) {
                if (df.tableId != tableId) {
                    failInternal("Data file ${df.dataFileId} belongs to table ${df.tableId}, expected $tableId")
                }
                val existing = target[df.dataFileId]
                if (existing != null) {
                    if (!sameFileIdentity(existing, df)) {
                        refuse("Ambiguous CDC deletion data file metadata for data_file_id ${df.dataFileId}")
                    }
                }
                else {
                    target[df.dataFileId] = df
                    cumulativeRows = Math.addExact(cumulativeRows, df.recordCount)
                    readWorkLimits.rows(cumulativeRows)
                }
            }
        }
    }

    private fun checkNotInterrupted() {
        if (Thread.currentThread().isInterrupted) {
            throw java.util.concurrent.CancellationException("DuckLake CDC deletion lookup cancelled")
        }
    }

    private fun refuse(message: String): Nothing = throw TrinoException(NOT_SUPPORTED, message)

    private fun failInternal(message: String): Nothing = throw TrinoException(GENERIC_INTERNAL_ERROR, message)

    private fun indexById(tableId: Long, files: List<DucklakeDataFile>): MutableMap<Long, DucklakeDataFile> {
        val byId = HashMap<Long, DucklakeDataFile>(files.size)
        for (file in files) {
            if (file.tableId != tableId) {
                failInternal("Data file ${file.dataFileId} belongs to table ${file.tableId}, expected $tableId")
            }
            val existing = byId[file.dataFileId]
            if (existing != null && !sameFileIdentity(existing, file)) {
                refuse("Ambiguous CDC data file metadata for data_file_id ${file.dataFileId}")
            }
            byId[file.dataFileId] = file
        }
        return byId
    }

    private fun sameFileIdentity(left: DucklakeDataFile, right: DucklakeDataFile): Boolean =
        left.dataFileId == right.dataFileId &&
                left.tableId == right.tableId &&
                left.mappingId == right.mappingId &&
                left.partitionId == right.partitionId &&
                keyOf(left) == keyOf(right)

    private fun keyOf(file: DucklakeDataFile): DeletionFileKey =
        DeletionFileKey(
                file.path,
                file.pathIsRelative,
                file.beginSnapshot,
                file.fileSizeBytes,
                file.footerSize,
                file.recordCount,
                file.rowIdStart)

    private fun keyOf(deletion: DucklakeChangeFeedDeletion): DeletionFileKey =
        DeletionFileKey(
                deletion.dataFilePath,
                deletion.dataFilePathIsRelative,
                deletion.dataFileBeginSnapshot,
                deletion.dataFileSizeBytes,
                deletion.dataFileFooterSize,
                deletion.recordCount,
                deletion.rowIdStart)
}
