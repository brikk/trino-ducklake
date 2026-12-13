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
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeTable
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ColumnSchema
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.type.ArrayType
import io.trino.spi.type.MapType
import io.trino.spi.type.RowType
import io.trino.spi.type.Type
import java.util.ArrayDeque
import java.util.Locale
import java.util.Optional

/**
 * Complete bounded access-control enforcement for change-feed table functions.
 *
 * Uses the catalog's targeted, keyset-paged version-history APIs (`listTableVersionsPage`,
 * `listSchemaVersionsPage`, `listColumnVersionsPage`) to enumerate every schema, table, column,
 * and nested-field version for the target `tableId` overlapping `[fromSnapshot, toSnapshot]`,
 * where `fromSnapshot = 0` for deletion-capable feeds (`table_deletions` / `table_changes`, whose
 * delete/update preimages can read data files or inlined rows written before `startSnapshot`) and
 * `min(startSnapshot, pinnedSnapshot)` for insertions-only feeds (`table_insertions`), and
 * `toSnapshot = max(endSnapshot, currentSnapshot, pinnedSnapshot)`.
 *
 * Policy enforcement streams over metadata transition boundaries with an explicit cumulative
 * [PolicyWorkBudget] charged *before* materializing column-name sets, converting types, or
 * invoking [ConnectorAccessControl], retaining only the active column epoch rather than a full
 * schema copy per boundary:
 * 1. Phase 1 (before any DuckLake-to-Trino type conversion): check SELECT privileges (including
 *    hidden `$row_id`) and row filters across `endSnapshot` first, then every distinct active
 *    `(tableRef, topLevelNamesEpoch)` across `[fromSnapshot, toSnapshot]`.
 * 2. Phase 2: convert disclosed columns using a single pre-indexed [DucklakeTypeConverter.ColumnTreeIndex]
 *    per distinct column-tree epoch (O(N) per epoch, never short-circuiting on raw `"struct"` parent
 *    strings) and check column masks (including `$row_id`) across every distinct `(tableRef, columnEpoch)`.
 *
 * Every [ConnectorAccessControl] call passes a `null` `ConnectorSecurityContext` as required by
 * Trino's `InjectedConnectorAccessControl`, and fails closed with `NOT_SUPPORTED` if any filter or
 * mask is returned directly.
 */
internal object ChangeFeedAccessControl {
    const val MAX_POLICY_BOUNDARIES: Int = 1024
    const val MAX_POLICY_WORK: Long = 131_072L
    private const val MAX_COLUMN_DEPTH: Int = 64

    private val COLUMN_ORDER: Comparator<DucklakeColumn> =
            compareBy<DucklakeColumn> { it.columnOrder }.thenBy { it.columnId }

    private val ROW_ID_COLUMN_SCHEMA: ColumnSchema = ColumnSchema.builder()
            .setName(VirtualKind.ROW_ID.columnName)
            .setType(VirtualKind.ROW_ID.columnType)
            .setHidden(true)
            .build()

    internal data class AccessWindow(
            val tableId: Long,
            val startSnapshot: Long,
            val endSnapshot: Long,
            val currentSnapshot: Long,
            val pinnedSnapshot: Long?,
            val includesDeletions: Boolean = true)

    internal class PolicyWorkBudget(private val maxWork: Long = MAX_POLICY_WORK) {
        private var used: Long = 0L

        fun charge(units: Int) = charge(units.toLong())

        fun charge(units: Long) {
            if (units <= 0L) {
                return
            }
            if (units > maxWork - used) {
                failBudget("Change-feed access-control policy evaluation exceeded work budget ($maxWork)")
            }
            used += units
        }
    }

    private class ColumnEvents(
            val entriesBySnapshot: Map<Long, List<DucklakeColumn>>,
            val exitsBySnapshot: Map<Long, List<DucklakeColumn>>)

    private class EpochMaskSchemas(
            val schemas: List<ColumnSchema>,
            val nodeCount: Long)

    private class PolicyHistory(
            val window: AccessWindow,
            val boundaries: List<Long>,
            val tableRefBySnapshot: Map<Long, SchemaTableName>,
            val endTableRef: SchemaTableName,
            val endTopLevel: List<DucklakeColumn>,
            val endActiveColumns: List<DucklakeColumn>,
            val endColumnIds: Set<Long>,
            val columnEvents: ColumnEvents,
            val workBudget: PolicyWorkBudget)

    fun authorizeAndResolveEndColumns(
            catalog: DucklakeCatalog,
            typeConverter: DucklakeTypeConverter,
            accessControl: ConnectorAccessControl,
            window: AccessWindow,
            maxPolicyWork: Long = MAX_POLICY_WORK): List<DucklakeColumnHandle> {
        val workBudget = PolicyWorkBudget(maxPolicyWork)
        val history: PolicyHistory = loadPolicyHistory(catalog, window, workBudget)

        // Phase 1: SELECT privileges (including $row_id) and row filters BEFORE any type conversion.
        enforceSelectAndRowFilters(accessControl, history)

        // Phase 2: convert end-snapshot columns (preserving authorized historical row types) and
        // enforce column masks across every distinct (tableRef, columnEpoch) state.
        val endDataColumns: List<DucklakeColumnHandle> =
                convertTopLevel(typeConverter, history.endTopLevel, history.endActiveColumns, workBudget)
        enforceColumnMasks(typeConverter, accessControl, history, endDataColumns)
        return endDataColumns
    }

    private fun loadPolicyHistory(
            catalog: DucklakeCatalog,
            window: AccessWindow,
            workBudget: PolicyWorkBudget): PolicyHistory {
        val baseFromSnapshot: Long = minOf(window.startSnapshot, window.pinnedSnapshot ?: window.startSnapshot)
        // Deletion-capable feeds (table_deletions, table_changes) emit preimages read from data files
        // and inlined rows written arbitrarily before startSnapshot, so cover full source history
        // from snapshot 0 (failing closed if bounded enumeration cannot cover it). Insertions-only
        // feeds only read rows written within [startSnapshot, endSnapshot].
        val fromSnapshot: Long = if (window.includesDeletions) minOf(0L, baseFromSnapshot) else baseFromSnapshot
        val toSnapshot: Long = maxOf(window.endSnapshot, window.currentSnapshot, window.pinnedSnapshot ?: window.endSnapshot)
        val textBudget = VersionHistoryTextBudget()

        val tableVersions: List<DucklakeTable> =
                catalog.listTableVersionsBounded(window.tableId, fromSnapshot, toSnapshot, textBudget)
                        .filter { overlaps(it.beginSnapshot, it.endSnapshot, fromSnapshot, toSnapshot) }
        workBudget.charge(tableVersions.size)
        if (tableVersions.isEmpty()) {
            failCorrupt("Missing table version history for table ${window.tableId} in [$fromSnapshot, $toSnapshot]")
        }
        val schemasBySchemaId: Map<Long, List<DucklakeSchema>> =
                loadSchemaVersions(catalog, tableVersions, fromSnapshot, toSnapshot, workBudget, textBudget)
        val allColumnVersions: List<DucklakeColumn> =
                catalog.listColumnVersionsBounded(window.tableId, fromSnapshot, toSnapshot, textBudget)
                        .filter { overlaps(it.beginSnapshot, it.endSnapshot, fromSnapshot, toSnapshot) }
        workBudget.charge(allColumnVersions.size)

        val endActiveColumns: List<DucklakeColumn> = activeColumnsAt(allColumnVersions, window.endSnapshot)
        val endTopLevel: List<DucklakeColumn> = endActiveColumns.filter { it.parentColumn == null }
        val endColumnIds: Set<Long> = endTopLevel.map { it.columnId }.toSet()
        val relevantColumns: List<DucklakeColumn> = filterDisclosedColumnClosure(allColumnVersions, endColumnIds, workBudget)

        val boundaries: List<Long> = collectBoundaries(
                window, fromSnapshot, toSnapshot, tableVersions, schemasBySchemaId.values.distinct(), relevantColumns)
        val tableRefBySnapshot: Map<Long, SchemaTableName> =
                resolveBoundaryTableRefs(boundaries, tableVersions, schemasBySchemaId, workBudget)
        val endTableRef: SchemaTableName = tableRefBySnapshot[window.endSnapshot]
                ?: failCorrupt("Table ${window.tableId} missing at end snapshot ${window.endSnapshot}")
        val columnEvents: ColumnEvents = buildColumnEvents(relevantColumns, fromSnapshot, toSnapshot, workBudget)

        return PolicyHistory(
                window,
                boundaries,
                tableRefBySnapshot,
                endTableRef,
                endTopLevel,
                endActiveColumns,
                endColumnIds,
                columnEvents,
                workBudget)
    }

    @Suppress("LongParameterList")
    private fun loadSchemaVersions(
            catalog: DucklakeCatalog,
            tableVersions: List<DucklakeTable>,
            fromSnapshot: Long,
            toSnapshot: Long,
            workBudget: PolicyWorkBudget,
            textBudget: VersionHistoryTextBudget): Map<Long, List<DucklakeSchema>> {
        val bySchemaId = mutableMapOf<Long, List<DucklakeSchema>>()
        for (schemaId in tableVersions.map { it.schemaId }.distinct()) {
            if (schemaId in bySchemaId) {
                continue
            }
            val versions: List<DucklakeSchema> =
                    catalog.listSchemaVersionsBounded(schemaId, fromSnapshot, toSnapshot, textBudget)
                            .filter { overlaps(it.beginSnapshot, it.endSnapshot, fromSnapshot, toSnapshot) }
            workBudget.charge(versions.size)
            bySchemaId[schemaId] = versions
            for (version in versions) {
                bySchemaId[version.schemaId] = versions
            }
        }
        return bySchemaId
    }

    /** Linear O(V) parent->child BFS collecting disclosed top-level columns and all nested descendants. */
    private fun filterDisclosedColumnClosure(
            allColumnVersions: List<DucklakeColumn>,
            endColumnIds: Set<Long>,
            workBudget: PolicyWorkBudget): List<DucklakeColumn> {
        val childrenByParent = HashMap<Long, MutableList<Long>>()
        for (column in allColumnVersions) {
            val parent = column.parentColumn ?: continue
            childrenByParent.getOrPut(parent) { mutableListOf() }.add(column.columnId)
        }
        val relevantIds = HashSet<Long>(endColumnIds.size * 2)
        val queue = ArrayDeque<Pair<Long, Int>>()
        for (id in endColumnIds) {
            if (relevantIds.add(id)) {
                queue.addLast(id to 0)
            }
        }
        while (queue.isNotEmpty()) {
            val (columnId, depth) = queue.removeFirst()
            val children = childrenByParent[columnId] ?: continue
            val nextDepth = depth + 1
            if (nextDepth > MAX_COLUMN_DEPTH) {
                failBudget("Nested column hierarchy depth exceeded budget ($MAX_COLUMN_DEPTH)")
            }
            workBudget.charge(children.size)
            for (childId in children) {
                if (relevantIds.add(childId)) {
                    queue.addLast(childId to nextDepth)
                }
            }
        }
        return allColumnVersions.filter { it.columnId in relevantIds }
    }

    @Suppress("LongParameterList")
    private fun collectBoundaries(
            window: AccessWindow,
            fromSnapshot: Long,
            toSnapshot: Long,
            tableVersions: List<DucklakeTable>,
            schemaVersionLists: List<List<DucklakeSchema>>,
            relevantColumns: List<DucklakeColumn>): List<Long> {
        val boundaries = sortedSetOf<Long>()
        boundaries.add(fromSnapshot)
        boundaries.add(window.endSnapshot)
        boundaries.add(toSnapshot)
        window.pinnedSnapshot?.let { boundaries.add(it) }

        fun addInterval(begin: Long, end: Long?) {
            if (end != null && end <= begin) {
                failCorrupt("Invalid version interval [$begin, $end)")
            }
            if (begin in fromSnapshot..toSnapshot) {
                boundaries.add(begin)
            }
            if (end != null && end in fromSnapshot..toSnapshot) {
                boundaries.add(end)
            }
        }

        for (table in tableVersions) {
            addInterval(table.beginSnapshot, table.endSnapshot)
        }
        for (versions in schemaVersionLists) {
            for (schema in versions) {
                addInterval(schema.beginSnapshot, schema.endSnapshot)
            }
        }
        for (column in relevantColumns) {
            addInterval(column.beginSnapshot, column.endSnapshot)
        }
        if (boundaries.size > MAX_POLICY_BOUNDARIES) {
            failBudget("Change-feed access-control version history exceeded boundary budget ($MAX_POLICY_BOUNDARIES)")
        }
        return boundaries.toList()
    }

    private fun resolveBoundaryTableRefs(
            boundaries: List<Long>,
            tableVersions: List<DucklakeTable>,
            schemasBySchemaId: Map<Long, List<DucklakeSchema>>,
            workBudget: PolicyWorkBudget): Map<Long, SchemaTableName> {
        val sortedTables = tableVersions.sortedBy { it.beginSnapshot }
        verifyNonOverlapping(sortedTables, { it.beginSnapshot }, { it.endSnapshot }, "table")
        val sortedSchemasById = HashMap<Long, List<DucklakeSchema>>(schemasBySchemaId.size)
        for ((schemaId, versions) in schemasBySchemaId) {
            val sorted = versions.sortedBy { it.beginSnapshot }
            verifyNonOverlapping(sorted, { it.beginSnapshot }, { it.endSnapshot }, "schema")
            sortedSchemasById[schemaId] = sorted
        }

        val refs = LinkedHashMap<Long, SchemaTableName>(boundaries.size)
        var tableIndex = 0
        val schemaCursors = HashMap<Long, Int>()
        workBudget.charge(boundaries.size)
        for (snapshotId in boundaries) {
            while (tableIndex < sortedTables.size &&
                    sortedTables[tableIndex].endSnapshot != null &&
                    sortedTables[tableIndex].endSnapshot!! <= snapshotId) {
                tableIndex++
            }
            if (tableIndex >= sortedTables.size || sortedTables[tableIndex].beginSnapshot > snapshotId) {
                continue
            }
            val activeTable = sortedTables[tableIndex]
            val activeSchema = resolveActiveSchemaAt(
                    activeTable.schemaId, snapshotId, sortedSchemasById[activeTable.schemaId].orEmpty(), schemaCursors)
            refs[snapshotId] = SchemaTableName(activeSchema.schemaName, activeTable.tableName)
        }
        return refs
    }

    private fun resolveActiveSchemaAt(
            schemaId: Long,
            snapshotId: Long,
            sortedSchemas: List<DucklakeSchema>,
            cursors: MutableMap<Long, Int>): DucklakeSchema {
        var idx = cursors[schemaId] ?: 0
        while (idx < sortedSchemas.size &&
                sortedSchemas[idx].endSnapshot != null &&
                sortedSchemas[idx].endSnapshot!! <= snapshotId) {
            idx++
        }
        cursors[schemaId] = idx
        if (idx >= sortedSchemas.size || sortedSchemas[idx].beginSnapshot > snapshotId) {
            failCorrupt("Missing schema version for schema $schemaId at snapshot $snapshotId")
        }
        return sortedSchemas[idx]
    }

    private fun <T> verifyNonOverlapping(
            sorted: List<T>,
            beginOf: (T) -> Long,
            endOf: (T) -> Long?,
            kind: String) {
        for (i in 0 until sorted.size - 1) {
            val prevEnd = endOf(sorted[i])
            val nextBegin = beginOf(sorted[i + 1])
            if (prevEnd == null || prevEnd > nextBegin) {
                failCorrupt("Overlapping $kind versions at snapshot $nextBegin")
            }
        }
    }

    private fun buildColumnEvents(
            relevantColumns: List<DucklakeColumn>,
            fromSnapshot: Long,
            toSnapshot: Long,
            workBudget: PolicyWorkBudget): ColumnEvents {
        workBudget.charge(relevantColumns.size)
        val entries = HashMap<Long, MutableList<DucklakeColumn>>()
        val exits = HashMap<Long, MutableList<DucklakeColumn>>()
        for (column in relevantColumns) {
            val end = column.endSnapshot
            if (end != null && end <= column.beginSnapshot) {
                failCorrupt("Invalid column version interval for column ${column.columnId}")
            }
            val enterAt = maxOf(column.beginSnapshot, fromSnapshot)
            if (enterAt <= toSnapshot) {
                entries.getOrPut(enterAt) { mutableListOf() }.add(column)
            }
            if (end != null && end in fromSnapshot..toSnapshot) {
                exits.getOrPut(end) { mutableListOf() }.add(column)
            }
        }
        return ColumnEvents(entries, exits)
    }

    private fun enforceSelectAndRowFilters(
            accessControl: ConnectorAccessControl,
            history: PolicyHistory) {
        val endNamesEpoch = countEpochsUpTo(history, topLevelOnly = true)
        val checkedSelects = HashSet<Pair<SchemaTableName, Int>>()
        val checkedRowFilters = HashSet<SchemaTableName>()

        // Check endSnapshot first so denied SELECT or active row filter on the queried table
        // fails immediately before sweeping additional historical aliases.
        history.workBudget.charge(history.endTopLevel.size * 2 + 2)
        val endNames: Set<String> = authorizedColumnNamesWithRowId(history.endTopLevel.map { it.columnName })
        checkedSelects.add(history.endTableRef to endNamesEpoch)
        accessControl.checkCanSelectFromColumns(null, history.endTableRef, Optional.empty(), endNames)
        checkedRowFilters.add(history.endTableRef)
        if (accessControl.getRowFilters(null, history.endTableRef).isNotEmpty()) {
            throw TrinoException(NOT_SUPPORTED, "Row filtering not supported")
        }

        val activeTopLevel = LinkedHashMap<Long, String>()
        var namesEpoch = 0
        var cachedNames: Set<String>? = null
        for (snapshotId in history.boundaries) {
            if (advanceTopLevelNames(activeTopLevel, history, snapshotId)) {
                namesEpoch++
                cachedNames = null
            }
            val tableRef = history.tableRefBySnapshot[snapshotId] ?: continue
            if (checkedSelects.add(tableRef to namesEpoch)) {
                history.workBudget.charge(activeTopLevel.size * 2 + 1)
                val names = cachedNames ?: (
                        if (namesEpoch == endNamesEpoch) endNames
                        else authorizedColumnNamesWithRowId(activeTopLevel.values)
                ).also { cachedNames = it }
                accessControl.checkCanSelectFromColumns(null, tableRef, Optional.empty(), names)
            }
            if (checkedRowFilters.add(tableRef)) {
                history.workBudget.charge(1)
                if (accessControl.getRowFilters(null, tableRef).isNotEmpty()) {
                    throw TrinoException(NOT_SUPPORTED, "Row filtering not supported")
                }
            }
        }
    }

    private fun advanceTopLevelNames(
            activeTopLevel: MutableMap<Long, String>,
            history: PolicyHistory,
            snapshotId: Long): Boolean {
        var changed = false
        for (column in history.columnEvents.exitsBySnapshot[snapshotId].orEmpty()) {
            if (column.parentColumn == null && column.columnId in history.endColumnIds) {
                activeTopLevel.remove(column.columnId)
                changed = true
            }
        }
        for (column in history.columnEvents.entriesBySnapshot[snapshotId].orEmpty()) {
            if (column.parentColumn == null && column.columnId in history.endColumnIds) {
                if (activeTopLevel.put(column.columnId, column.columnName) != null) {
                    failCorrupt("Overlapping column versions for column ${column.columnId} at snapshot $snapshotId")
                }
                changed = true
            }
        }
        return changed
    }

    private fun enforceColumnMasks(
            typeConverter: DucklakeTypeConverter,
            accessControl: ConnectorAccessControl,
            history: PolicyHistory,
            endDataColumns: List<DucklakeColumnHandle>) {
        val endColumnEpoch = countEpochsUpTo(history, topLevelOnly = false)
        val endEpochSchemas: EpochMaskSchemas = buildMaskSchemas(endDataColumns)
        history.workBudget.charge(endEpochSchemas.nodeCount)
        checkColumnMasks(accessControl, history.endTableRef, endEpochSchemas.schemas)

        val activeColumnsById = LinkedHashMap<Long, DucklakeColumn>()
        val checkedMaskEpochs = HashSet<Pair<SchemaTableName, Int>>()
        checkedMaskEpochs.add(history.endTableRef to endColumnEpoch)
        var columnEpoch = 0
        var cachedEpochSchemas: EpochMaskSchemas? = null
        for (snapshotId in history.boundaries) {
            if (advanceColumnTree(activeColumnsById, history.columnEvents, snapshotId)) {
                columnEpoch++
                cachedEpochSchemas = null
            }
            val tableRef = history.tableRefBySnapshot[snapshotId] ?: continue
            if (checkedMaskEpochs.add(tableRef to columnEpoch)) {
                val epochSchemas = cachedEpochSchemas ?: (
                        if (columnEpoch == endColumnEpoch) endEpochSchemas
                        else buildEpochColumnSchemas(
                                typeConverter, activeColumnsById, history.endColumnIds, history.workBudget)
                ).also { cachedEpochSchemas = it }
                history.workBudget.charge(epochSchemas.nodeCount)
                checkColumnMasks(accessControl, tableRef, epochSchemas.schemas)
            }
        }
    }

    private fun countEpochsUpTo(history: PolicyHistory, topLevelOnly: Boolean): Int {
        var epoch = 0
        for (snapshotId in history.boundaries) {
            if (snapshotId > history.window.endSnapshot) {
                break
            }
            val hasChange = hasColumnChangeAt(history, snapshotId, topLevelOnly)
            if (hasChange) {
                epoch++
            }
        }
        return epoch
    }

    private fun hasColumnChangeAt(history: PolicyHistory, snapshotId: Long, topLevelOnly: Boolean): Boolean {
        val exits = history.columnEvents.exitsBySnapshot[snapshotId].orEmpty()
        val entries = history.columnEvents.entriesBySnapshot[snapshotId].orEmpty()
        if (!topLevelOnly) {
            return exits.isNotEmpty() || entries.isNotEmpty()
        }
        return exits.any { it.parentColumn == null && it.columnId in history.endColumnIds } ||
                entries.any { it.parentColumn == null && it.columnId in history.endColumnIds }
    }

    private fun advanceColumnTree(
            activeColumnsById: MutableMap<Long, DucklakeColumn>,
            events: ColumnEvents,
            snapshotId: Long): Boolean {
        var changed = false
        for (column in events.exitsBySnapshot[snapshotId].orEmpty()) {
            activeColumnsById.remove(column.columnId)
            changed = true
        }
        for (column in events.entriesBySnapshot[snapshotId].orEmpty()) {
            if (activeColumnsById.put(column.columnId, column) != null) {
                failCorrupt("Overlapping column versions for column ${column.columnId} at snapshot $snapshotId")
            }
            changed = true
        }
        return changed
    }

    private fun buildEpochColumnSchemas(
            typeConverter: DucklakeTypeConverter,
            activeColumnsById: Map<Long, DucklakeColumn>,
            endColumnIds: Set<Long>,
            workBudget: PolicyWorkBudget): EpochMaskSchemas {
        val activeList = activeColumnsById.values.toList()
        val activeTopLevel = activeList
                .filter { it.parentColumn == null && it.columnId in endColumnIds }
                .sortedWith(COLUMN_ORDER)
        val handles = convertTopLevel(typeConverter, activeTopLevel, activeList, workBudget)
        return buildMaskSchemas(handles)
    }

    private fun buildMaskSchemas(handles: List<DucklakeColumnHandle>): EpochMaskSchemas {
        val schemas = columnSchemasWithRowId(handles)
        return EpochMaskSchemas(schemas, schemaNodeCount(schemas))
    }

    private fun schemaNodeCount(schemas: List<ColumnSchema>): Long {
        var total = 0L
        val stack = ArrayDeque<Type>(schemas.size)
        for (schema in schemas) {
            stack.addLast(schema.type)
        }
        while (stack.isNotEmpty()) {
            total++
            when (val type = stack.removeLast()) {
                is RowType -> {
                    for (field in type.fields) {
                        stack.addLast(field.type)
                    }
                }
                is ArrayType -> stack.addLast(type.elementType)
                is MapType -> {
                    stack.addLast(type.keyType)
                    stack.addLast(type.valueType)
                }
            }
        }
        return total
    }

    private fun convertTopLevel(
            typeConverter: DucklakeTypeConverter,
            topLevel: List<DucklakeColumn>,
            allActiveColumns: List<DucklakeColumn>,
            workBudget: PolicyWorkBudget): List<DucklakeColumnHandle> {
        validateTopLevelColumnNames(topLevel)
        workBudget.charge(allActiveColumns.size)
        val treeIndex = typeConverter.indexColumnTree(allActiveColumns)
        return topLevel.map { column ->
            DucklakeColumnHandle(
                    column.columnId,
                    column.columnName,
                    typeConverter.toTrinoType(column, treeIndex),
                    column.nullsAllowed,
                    column.initialDefault,
                    catalogColumnType = DucklakeColumnHandle.catalogTypeMetadata(column.columnType))
        }
    }

    private fun validateTopLevelColumnNames(topLevel: List<DucklakeColumn>) {
        val seenByNormalized = HashMap<String, String>(topLevel.size)
        for (column in topLevel) {
            val normalized = column.columnName.lowercase(Locale.ENGLISH)
            rejectRowIdCollision(column.columnName, normalized)
            val previous = seenByNormalized.putIfAbsent(normalized, column.columnName)
            if (previous != null) {
                throw TrinoException(
                        NOT_SUPPORTED,
                        "Change feed cannot enforce access control when physical columns '$previous' and " +
                                "'${column.columnName}' normalize to the same Trino column name '$normalized'")
            }
        }
    }

    private fun activeColumnsAt(columns: List<DucklakeColumn>, snapshotId: Long): List<DucklakeColumn> {
        val active = columns
                .filter { isActiveAt(it.beginSnapshot, it.endSnapshot, snapshotId) }
                .sortedWith(COLUMN_ORDER)
        val seenIds = HashSet<Long>(active.size)
        for (column in active) {
            if (!seenIds.add(column.columnId)) {
                failCorrupt("Overlapping column versions for column ${column.columnId} at snapshot $snapshotId")
            }
        }
        return active
    }

    private fun overlaps(beginSnapshot: Long, endSnapshot: Long?, fromSnapshot: Long, toSnapshot: Long): Boolean =
        beginSnapshot <= toSnapshot && (endSnapshot == null || endSnapshot > fromSnapshot)

    private fun isActiveAt(beginSnapshot: Long, endSnapshot: Long?, snapshotId: Long): Boolean =
        beginSnapshot <= snapshotId && (endSnapshot == null || snapshotId < endSnapshot)

    /**
     * Authorizes both the canonical Trino column name (`Locale.ENGLISH` lowercase, matching
     * ordinary SQL column checks) and the raw stored DuckLake column name (so exact-case denials
     * remain effective), plus `$row_id`.
     */
    private fun authorizedColumnNamesWithRowId(columnNames: Collection<String>): Set<String> =
        buildSet(columnNames.size * 2 + 1) {
            for (name in columnNames) {
                val canonical = name.lowercase(Locale.ENGLISH)
                add(canonical)
                if (name != canonical) {
                    add(name)
                }
            }
            add(VirtualKind.ROW_ID.columnName)
        }

    internal fun checkSelectAndRowFilters(
            accessControl: ConnectorAccessControl,
            tableName: SchemaTableName,
            columnNames: Collection<String>) {
        accessControl.checkCanSelectFromColumns(
                null, tableName, Optional.empty(), authorizedColumnNamesWithRowId(columnNames))
        if (accessControl.getRowFilters(null, tableName).isNotEmpty()) {
            throw TrinoException(NOT_SUPPORTED, "Row filtering not supported")
        }
    }

    internal fun checkColumnMasks(
            accessControl: ConnectorAccessControl,
            tableName: SchemaTableName,
            columnSchemas: List<ColumnSchema>) {
        if (accessControl.getColumnMasks(null, tableName, columnSchemas).isNotEmpty()) {
            throw TrinoException(NOT_SUPPORTED, "Column masking not supported")
        }
    }

    internal fun columnSchemasWithRowId(columns: List<DucklakeColumnHandle>): List<ColumnSchema> {
        val schemas = LinkedHashMap<String, ColumnSchema>(columns.size + 1)
        val rawNamesByNormalized = HashMap<String, String>(columns.size)
        for (column in columns) {
            val schema = ColumnSchema.builder()
                    .setName(column.columnName)
                    .setType(column.columnType)
                    .build()
            rejectRowIdCollision(column.columnName, schema.name)
            val previousName = rawNamesByNormalized.putIfAbsent(schema.name, column.columnName)
            if (previousName != null) {
                throw TrinoException(
                        NOT_SUPPORTED,
                        "Change feed cannot enforce access control when physical columns '$previousName' and " +
                                "'${column.columnName}' normalize to the same Trino column name '${schema.name}'")
            }
            schemas[schema.name] = schema
        }
        schemas[ROW_ID_COLUMN_SCHEMA.name] = ROW_ID_COLUMN_SCHEMA
        return schemas.values.toList()
    }

    private fun rejectRowIdCollision(columnName: String, normalizedName: String) {
        if (normalizedName == ROW_ID_COLUMN_SCHEMA.name) {
            throw TrinoException(
                    NOT_SUPPORTED,
                    "Change feed cannot enforce \$row_id access control when physical column '$columnName' " +
                            "collides with ${ROW_ID_COLUMN_SCHEMA.name}")
        }
    }

    private fun failBudget(message: String): Nothing = throw TrinoException(NOT_SUPPORTED, message)

    private fun failCorrupt(message: String): Nothing = throw TrinoException(GENERIC_INTERNAL_ERROR, message)
}
