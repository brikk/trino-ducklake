/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dev.brikk.ducklake.trino.plugin

import com.google.common.base.Ascii
import dev.brikk.ducklake.catalog.ColumnRangePredicate
import dev.brikk.ducklake.catalog.DucklakeAddedFileCursor
import dev.brikk.ducklake.catalog.DucklakeAddedFilePageEntry
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeChangeFeedDeletion
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeColumnBounds
import dev.brikk.ducklake.catalog.DucklakeColumnMapping
import dev.brikk.ducklake.catalog.DucklakeColumnStats
import dev.brikk.ducklake.catalog.DucklakeColumnVersionCursor
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeDataFileCursor
import dev.brikk.ducklake.catalog.DucklakeDataFilePageEntry
import dev.brikk.ducklake.catalog.DucklakeDeletionCursor
import dev.brikk.ducklake.catalog.DucklakeDeletionPageEntry
import dev.brikk.ducklake.catalog.DucklakeFilePartitionCursor
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.DucklakeInlineCursor
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import dev.brikk.ducklake.catalog.DucklakeInlinedDataInfo
import dev.brikk.ducklake.catalog.DucklakeInlinedFileDelete
import dev.brikk.ducklake.catalog.DucklakeInlinedFileDeleteCursor
import dev.brikk.ducklake.catalog.DucklakeNameMappingCursor
import dev.brikk.ducklake.catalog.DucklakeNameMappingPageEntry
import dev.brikk.ducklake.catalog.DucklakeNameMappingRow
import dev.brikk.ducklake.catalog.DucklakePartitionFieldCursor
import dev.brikk.ducklake.catalog.DucklakePartitionFieldPageEntry
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakeResolvedNameMap
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.DucklakeSnapshotChange
import dev.brikk.ducklake.catalog.DucklakeSortKey
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.DucklakeTableStats
import dev.brikk.ducklake.catalog.DucklakeView
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import java.time.Instant
import java.util.Locale
import java.util.function.Supplier

internal fun candidateReadAdapter(config: DucklakeConfig, openCatalog: () -> JdbcDucklakeCatalog): DucklakeCatalog {
    val catalog = openCatalog()
    return if (config.isEnableFinal11Reads()) PagedDucklakeCatalog(catalog, config) else catalog
}

/**
 * Typed public candidate APIs only; list shapes remain compatible with the released consumer.
 *
 * Delegates per-query budget sharing, deadlines, cancellation, and idle retention to
 * [DucklakeReadQueryRegistry].
 */
internal class PagedDucklakeCatalog internal constructor(
    override val jdbc: JdbcDucklakeCatalog,
    private val config: DucklakeConfig,
    maxRetainedQueries: Int = DucklakeReadQueryRegistry.DEFAULT_MAX_RETAINED_QUERIES,
    idleRetentionNanos: Long = DucklakeReadQueryRegistry.defaultIdleRetentionNanos(config),
    clock: () -> Long = System::nanoTime,
) : DucklakeCatalog by jdbc, DucklakeControlledReads {
    constructor(jdbc: JdbcDucklakeCatalog, config: DucklakeConfig) : this(
        jdbc = jdbc,
        config = config,
        maxRetainedQueries = DucklakeReadQueryRegistry.DEFAULT_MAX_RETAINED_QUERIES,
        idleRetentionNanos = DucklakeReadQueryRegistry.defaultIdleRetentionNanos(config),
        clock = System::nanoTime,
    )

    private val registry = DucklakeReadQueryRegistry(jdbc, config, maxRetainedQueries, idleRetentionNanos, clock)

    internal fun retainedQueryCount(): Int = registry.retainedQueryCount()

    internal fun retiredTombstoneCount(): Int = registry.retiredTombstoneCount()

    override fun beginQuery(queryId: String) = registry.beginQuery(queryId)

    override fun <T> readSession(action: Supplier<T>): T = queryRead(null, null, action)

    override fun <T> queryRead(queryId: String?, scope: Any?, action: Supplier<T>): T =
        registry.queryRead(queryId, scope, action)

    override fun cancelQuery(queryId: String) = registry.cancelQuery(queryId)

    override fun cleanupQuery(queryId: String) = registry.cleanupQuery(queryId)

    override fun cancelScope(scope: Any) = registry.cancelScope(scope)

    override fun close() = registry.close()

    private fun currentView(): DucklakeReadQueryRegistry.View =
        registry.currentView() ?: error("Paged planning requires an owned connector read view")

    private fun <T> attempt(action: () -> T): T = registry.attemptInView(currentView(), action)

    private fun paged(): Boolean {
        val view = currentView()
        registry.checkViewActive(view)
        return view.final11 ?: registry.attemptInView(view) { jdbc.getSpecVersion() == "1.1" }.also { view.final11 = it }
    }

    private fun budget(): PlanningBudget = currentView().budget

    private fun refuse(reason: String): Nothing = budget().abort(planningFailure(reason))

    private fun <T> chargePoint(fetch: () -> T): T {
        budget().work()
        return attempt(fetch)
    }

    /**
     * Accounts legacy/unpaged or catalog-internally-paged list reads into the shared per-query
     * budget so views, tags, comments, and list APIs accumulate against the same page, node,
     * work, and byte totals across callbacks.
     */
    private fun <R> chargeList(fetch: () -> List<R>, charge: (R) -> Unit): List<R> {
        val pageSize = config.getReadPageSize()
        budget().page()
        budget().work(pageSize + 1)
        val rows = attempt(fetch)
        rows.forEachIndexed { index, row ->
            if (index > 0 && index % pageSize == 0) {
                budget().page()
                budget().work(pageSize + 1)
            }
            budget().node()
            charge(row)
        }
        return rows
    }

    /** Empty terminal fetch is charged too. Never infer completion from a short/non-live page. */
    private fun <C, R> drain(fetch: (C?, Int) -> List<R>, cursor: (R) -> C, charge: (R) -> Unit): List<R> {
        val result = mutableListOf<R>()
        var after: C? = null
        while (true) {
            budget().page()
            budget().work(config.getReadPageSize() + 1) // SQL lookahead, including terminal calls
            val page = attempt { fetch(after, config.getReadPageSize()) }
            if (page.isEmpty()) return result
            page.forEach { row -> budget().node(); charge(row); result.add(row) }
            val next = cursor(page.last())
            if (next == after) refuse("non-advancing page cursor")
            after = next
        }
    }

    override fun getSpecVersion(): String? {
        val view = registry.currentView() ?: return jdbc.getSpecVersion()
        val version = registry.attemptInView(view) { jdbc.getSpecVersion() }
        if (view.final11 == null) view.final11 = version == "1.1"
        return version
    }

    override val currentSnapshotId: Long
        get() = if (!paged()) jdbc.currentSnapshotId else chargePoint { jdbc.currentSnapshotId }

    override fun getSnapshot(snapshotId: Long): DucklakeSnapshot? =
        if (!paged()) jdbc.getSnapshot(snapshotId) else chargePoint { jdbc.getSnapshot(snapshotId) }?.also { budget().node() }

    override fun getSnapshotAtOrBefore(timestamp: Instant): DucklakeSnapshot? =
        if (!paged()) jdbc.getSnapshotAtOrBefore(timestamp)
        else chargePoint { jdbc.getSnapshotAtOrBefore(timestamp) }?.also { budget().node() }

    override fun getDataPath(): String? =
        if (!paged()) jdbc.getDataPath() else chargePoint { jdbc.getDataPath() }?.also { budget().path(it) }

    override fun getTableDataFileFormat(tableId: Long): String? =
        if (!paged()) jdbc.getTableDataFileFormat(tableId)
        else chargePoint { jdbc.getTableDataFileFormat(tableId) }?.also { budget().text(it) }

    override fun getLatestDataFileFormat(tableId: Long, snapshotId: Long): String? =
        if (!paged()) jdbc.getLatestDataFileFormat(tableId, snapshotId)
        else chargePoint { jdbc.getLatestDataFileFormat(tableId, snapshotId) }?.also { budget().text(it) }

    override fun resolveSchemaVersionSnapshot(tableId: Long, schemaVersion: Long, snapshotId: Long): Long? =
        if (!paged()) jdbc.resolveSchemaVersionSnapshot(tableId, schemaVersion, snapshotId)
        else chargePoint { jdbc.resolveSchemaVersionSnapshot(tableId, schemaVersion, snapshotId) }

    override fun hasPartialDeleteFilesRequiringSnapshotFilter(tableId: Long, snapshotId: Long): Boolean =
        if (!paged()) jdbc.hasPartialDeleteFilesRequiringSnapshotFilter(tableId, snapshotId)
        else chargePoint { jdbc.hasPartialDeleteFilesRequiringSnapshotFilter(tableId, snapshotId) }

    override fun hasInlinedRows(tableId: Long, schemaVersion: Long, snapshotId: Long): Boolean =
        if (!paged()) jdbc.hasInlinedRows(tableId, schemaVersion, snapshotId)
        else chargePoint { jdbc.hasInlinedRows(tableId, schemaVersion, snapshotId) }

    override fun countInlinedRows(tableId: Long, schemaVersion: Long, snapshotId: Long): Long =
        if (!paged()) jdbc.countInlinedRows(tableId, schemaVersion, snapshotId)
        else chargePoint { jdbc.countInlinedRows(tableId, schemaVersion, snapshotId) }

    override fun hasInlinedDeletes(tableId: Long, snapshotId: Long): Boolean =
        if (!paged()) jdbc.hasInlinedDeletes(tableId, snapshotId)
        else chargePoint { jdbc.hasInlinedDeletes(tableId, snapshotId) }

    override fun isEncrypted(): Boolean =
        if (!paged()) jdbc.isEncrypted() else chargePoint { jdbc.isEncrypted() }

    override fun getTableStats(tableId: Long): DucklakeTableStats? =
        if (!paged()) jdbc.getTableStats(tableId) else chargePoint { jdbc.getTableStats(tableId) }?.also { budget().node() }

    override fun getLiveRowCount(tableId: Long, snapshotId: Long): Long =
        if (!paged()) jdbc.getLiveRowCount(tableId, snapshotId) else chargePoint { jdbc.getLiveRowCount(tableId, snapshotId) }

    override fun listSchemas(snapshotId: Long): List<DucklakeSchema> = if (!paged()) jdbc.listSchemas(snapshotId) else
        drain<Long, DucklakeSchema>({ after, limit -> jdbc.readPlanningMetadata().listSchemasPage(snapshotId, after, limit) },
            { it.schemaId }, { budget().text(it.schemaName); budget().path(it.path) })

    override fun listTables(schemaId: Long, snapshotId: Long): List<DucklakeTable> = if (!paged()) jdbc.listTables(schemaId, snapshotId) else
        drain<Long, DucklakeTable>({ after, limit -> jdbc.readPlanningMetadata().listTablesPage(schemaId, snapshotId, after, limit) },
            { it.tableId }, { budget().text(it.tableName); budget().path(it.path) })

    override fun getSchema(schemaName: String, snapshotId: Long): DucklakeSchema? = if (!paged()) jdbc.getSchema(schemaName, snapshotId)
        else listSchemas(snapshotId).filter { Ascii.equalsIgnoreCase(it.schemaName, schemaName) }.unique("schema name")

    override fun getTable(schemaName: String, tableName: String, snapshotId: Long): DucklakeTable? {
        if (!paged()) return jdbc.getTable(schemaName, tableName, snapshotId)
        val schema = getSchema(schemaName, snapshotId) ?: return null
        return listTables(schema.schemaId, snapshotId).filter { Ascii.equalsIgnoreCase(it.tableName, tableName) }.unique("table name")
    }

    override fun getTableById(tableId: Long, snapshotId: Long): DucklakeTable? {
        if (!paged()) return jdbc.getTableById(tableId, snapshotId)
        return listSchemas(snapshotId).flatMap { listTables(it.schemaId, snapshotId) }.filter { it.tableId == tableId }.unique("table ID")
    }

    override fun listViews(schemaId: Long, snapshotId: Long): List<DucklakeView> =
        if (!paged()) jdbc.listViews(schemaId, snapshotId)
        else chargeList({ jdbc.listViews(schemaId, snapshotId) }) { chargeView(it) }

    override fun getView(schemaName: String, viewName: String, snapshotId: Long): DucklakeView? {
        if (!paged()) return jdbc.getView(schemaName, viewName, snapshotId)
        budget().page()
        budget().work(config.getReadPageSize() + 1)
        return attempt { jdbc.getView(schemaName, viewName, snapshotId) }?.also { view ->
            budget().node()
            chargeView(view)
        }
    }

    private fun chargeView(view: DucklakeView) {
        budget().text(view.viewUuid, view.viewName, view.sql, view.dialect, view.malformedColumnAliases)
        for (alias in view.columnAliases) {
            budget().node()
            budget().text(alias)
        }
        for ((key, value) in view.tags) {
            budget().node()
            budget().text(key, value)
        }
    }

    override fun getTableComment(tableId: Long, snapshotId: Long): String? {
        if (!paged()) return jdbc.getTableComment(tableId, snapshotId)
        budget().page()
        budget().work(2)
        return attempt { jdbc.getTableComment(tableId, snapshotId) }?.also { comment ->
            budget().node()
            budget().text(comment)
        }
    }

    override fun getColumnComments(tableId: Long, snapshotId: Long): Map<Long, String> {
        if (!paged()) return jdbc.getColumnComments(tableId, snapshotId)
        val pageSize = config.getReadPageSize()
        budget().page()
        budget().work(pageSize + 1)
        val comments = attempt { jdbc.getColumnComments(tableId, snapshotId) }
        var seen = 0
        for ((_, comment) in comments) {
            if (seen > 0 && seen % pageSize == 0) {
                budget().page()
                budget().work(pageSize + 1)
            }
            budget().node()
            budget().text(comment)
            seen++
        }
        return comments
    }

    override fun getSortKeys(tableId: Long, snapshotId: Long): List<DucklakeSortKey> =
        if (!paged()) jdbc.getSortKeys(tableId, snapshotId)
        else chargeList({ jdbc.getSortKeys(tableId, snapshotId) }) { budget().text(it.expression, it.dialect) }

    override fun findDataFileIdsInRange(tableId: Long, snapshotId: Long, predicate: ColumnRangePredicate): List<Long> =
        if (!paged()) jdbc.findDataFileIdsInRange(tableId, snapshotId, predicate)
        else chargeList({ jdbc.findDataFileIdsInRange(tableId, snapshotId, predicate) }) { budget().file(config.getReadMaxFiles()) }

    override fun getColumnStats(tableId: Long, snapshotId: Long): List<DucklakeColumnStats> =
        if (!paged()) jdbc.getColumnStats(tableId, snapshotId)
        else chargeList({ jdbc.getColumnStats(tableId, snapshotId) }) { budget().text(it.minValue, it.maxValue) }

    override fun getCurrentColumnBounds(tableId: Long): List<DucklakeColumnBounds> =
        if (!paged()) jdbc.getCurrentColumnBounds(tableId)
        else chargeList({ jdbc.getCurrentColumnBounds(tableId) }) { budget().text(it.minValue, it.maxValue) }

    override fun readInlinedData(
        tableId: Long,
        schemaVersion: Long,
        snapshotId: Long,
        columns: List<DucklakeColumn>,
    ): List<List<Any?>> =
        if (!paged()) jdbc.readInlinedData(tableId, schemaVersion, snapshotId, columns)
        else chargeList({ jdbc.readInlinedData(tableId, schemaVersion, snapshotId, columns) }) { row ->
            budget().logicalRow(config.getReadMaxRows())
            budget().value(row)
        }

    override fun getInlinedChangesBetween(
        tableId: Long,
        schemaVersion: Long,
        startSnapshot: Long,
        endSnapshot: Long,
        columnIds: List<Long>,
    ): List<DucklakeInlinedChangeRow> =
        if (!paged()) jdbc.getInlinedChangesBetween(tableId, schemaVersion, startSnapshot, endSnapshot, columnIds)
        else chargeList({ jdbc.getInlinedChangesBetween(tableId, schemaVersion, startSnapshot, endSnapshot, columnIds) }) { row ->
            chargeInline(row, true)
        }

    override fun readInlinedBeginSnapshots(tableId: Long, schemaVersion: Long, snapshotId: Long): List<Long> =
        if (!paged()) jdbc.readInlinedBeginSnapshots(tableId, schemaVersion, snapshotId)
        else chargeList({ jdbc.readInlinedBeginSnapshots(tableId, schemaVersion, snapshotId) }) {
            budget().logicalRow(config.getReadMaxRows())
        }

    override fun readInlinedRowIds(tableId: Long, schemaVersion: Long, snapshotId: Long): List<Long> =
        if (!paged()) jdbc.readInlinedRowIds(tableId, schemaVersion, snapshotId)
        else chargeList({ jdbc.readInlinedRowIds(tableId, schemaVersion, snapshotId) }) {
            budget().logicalRow(config.getReadMaxRows())
        }

    private fun <T> List<T>.unique(identity: String): T? {
        if (size > 1) refuse("duplicate $identity")
        return singleOrNull()
    }

    override fun getAllColumnsWithParentage(tableId: Long, snapshotId: Long): List<DucklakeColumn> {
        if (!paged()) return jdbc.getAllColumnsWithParentage(tableId, snapshotId)
        val rows = drain<Long, DucklakeColumn>({ after, limit -> jdbc.readPlanningMetadata().getColumnsPage(tableId, snapshotId, after, limit) },
            { it.columnId },
            { budget().text(it.columnName, it.columnType, it.initialDefault, it.defaultValue, it.defaultValueType, it.defaultValueDialect) })
        validateColumns(rows, tableId)
        return rows.sortedWith(compareBy<DucklakeColumn> { it.columnOrder }.thenBy { it.columnId })
    }

    private fun validateColumns(rows: List<DucklakeColumn>, tableId: Long) {
        if (rows.size > 4096 || rows.any { it.tableId != tableId }) refuse("invalid/oversized column hierarchy")
        val byId = rows.associateBy { it.columnId }
        if (byId.size != rows.size) refuse("duplicate stable column ID")
        for (row in rows) {
            val seen = mutableSetOf<Long>()
            var parent: DucklakeColumn? = row
            while (parent != null) {
                budget().work()
                if (!seen.add(parent.columnId) || seen.size - 1 > 64) refuse("column cycle/depth budget")
                parent = parent.parentColumn?.let { byId[it] ?: refuse("missing column parent $it") }
            }
        }
        val byParent = rows.groupBy { it.parentColumn }
        byParent.values.forEach { siblings ->
            if (siblings.map { it.columnOrder }.toSet().size != siblings.size) refuse("duplicate sibling column order")
        }
        for (row in rows) {
            val nested = byParent[row.columnId].orEmpty()
            when (row.columnType.lowercase(Locale.ROOT)) {
                "list" -> if (nested.size != 1) refuse("LIST must have one child")
                "map" -> if (nested.size != 2) refuse("MAP must have two children")
                "struct" -> Unit
                else -> if (nested.isNotEmpty()) refuse("scalar column has children")
            }
        }
    }

    override fun getTableColumns(tableId: Long, snapshotId: Long): List<DucklakeColumn> {
        if (!paged()) return jdbc.getTableColumns(tableId, snapshotId)
        val rows = getAllColumnsWithParentage(tableId, snapshotId)
        val children = rows.filter { it.parentColumn != null }.groupBy { it.parentColumn }
        fun type(row: DucklakeColumn): String {
            val nested = children[row.columnId].orEmpty()
            val result = when (row.columnType.lowercase(Locale.ROOT)) {
                "list" -> {
                    if (nested.size != 1) refuse("LIST must have one child")
                    "list<${type(nested.single())}>"
                }
                "map" -> {
                    if (nested.size != 2) refuse("MAP must have two children")
                    "map<${type(nested[0])},${type(nested[1])}>"
                }
                "struct" -> "struct<${nested.joinToString(",") { "${catalogTypeFieldName(it.columnName)}:${type(it)}" }}>"
                else -> {
                    if (nested.isNotEmpty()) refuse("scalar column has children")
                    row.columnType
                }
            }
            budget().text(result)
            return result
        }
        return rows.filter { it.parentColumn == null }.map { it.copy(columnType = type(it)) }
    }

    override fun getDataFiles(tableId: Long, snapshotId: Long): List<DucklakeDataFile> =
        if (!paged()) jdbc.getDataFiles(tableId, snapshotId) else drain<DucklakeDataFileCursor, DucklakeDataFilePageEntry>(
            { after, limit -> jdbc.getDataFilesPage(tableId, snapshotId, after, limit) }, { it.cursor }, { chargeFile(it.dataFile) }
        ).map { it.dataFile }

    override fun getDataFilesAddedBetween(tableId: Long, startSnapshot: Long, endSnapshot: Long): List<DucklakeDataFile> =
        if (!paged()) jdbc.getDataFilesAddedBetween(tableId, startSnapshot, endSnapshot) else drain<DucklakeAddedFileCursor, DucklakeAddedFilePageEntry>(
            { after, limit -> jdbc.getDataFilesAddedBetweenPage(tableId, startSnapshot, endSnapshot, after, limit) },
            { it.cursor }, { chargeFile(it.dataFile); budget().events(it.dataFile.recordCount, config.getReadMaxCdcEvents()) }
        ).map { it.dataFile }

    private fun chargeFile(file: DucklakeDataFile) {
        budget().file(config.getReadMaxFiles())
        budget().rows(file, config.getReadMaxRows())
        budget().path(file.path, file.deleteFilePath)
        budget().text(file.fileFormat, file.deleteFileFormat)
    }

    override fun inlineRows(tableId: Long, version: Long, snapshot: Long, ids: List<Long>): List<DucklakeInlinedChangeRow> {
        check(paged()) { "Decoded identity pages require final 1.1" }
        return drain<DucklakeInlineCursor, DucklakeInlinedChangeRow>({ after, limit ->
            reserveProjection(ids.size)
            jdbc.readInlinedDataDecodedPage(tableId, version, snapshot, ids, after, limit)
        }, { DucklakeInlineCursor(it.rowId, it.beginSnapshot) }, { chargeInline(it, false) })
    }

    override fun readInlinedDataDecoded(tableId: Long, schemaVersion: Long, snapshotId: Long, columns: List<DucklakeColumn>): List<List<Any?>> =
        if (!paged()) jdbc.readInlinedDataDecoded(tableId, schemaVersion, snapshotId, columns)
        else inlineRows(tableId, schemaVersion, snapshotId, columns.map { it.columnId }).map { it.values }

    override fun getInlinedChangesBetweenDecoded(
        tableId: Long, schemaVersion: Long, startSnapshot: Long, endSnapshot: Long, columnIds: List<Long>,
    ): List<DucklakeInlinedChangeRow> = if (!paged())
        jdbc.getInlinedChangesBetweenDecoded(tableId, schemaVersion, startSnapshot, endSnapshot, columnIds)
    else drain<DucklakeInlineCursor, DucklakeInlinedChangeRow>({ after, limit ->
        reserveProjection(columnIds.size)
        jdbc.getInlinedChangesBetweenDecodedPage(tableId, schemaVersion, startSnapshot, endSnapshot, columnIds, after, limit)
    }, { DucklakeInlineCursor(it.rowId, it.beginSnapshot) }, { chargeInline(it, true) })

    private fun reserveProjection(width: Int) {
        // Two bounded 4096-node schemas plus physical/default-history probes. Reserve before
        // entering library code; even empty terminal pages perform these internal preflights.
        budget().work(8192 + width * 8)
    }

    private fun chargeInline(row: DucklakeInlinedChangeRow, cdc: Boolean) {
        budget().logicalRow(config.getReadMaxRows())
        if (cdc) budget().events(2, config.getReadMaxCdcEvents())
        budget().value(row.values)
    }

    override fun fileDefault(tableId: Long, columnId: Long, snapshot: Long): Any? {
        check(paged()) { "Decoded file defaults require final 1.1" }
        reserveProjection(1)
        return attempt { jdbc.getMissingFileColumnDefaultDecoded(tableId, columnId, snapshot) }.also { budget().value(it) }
    }

    override fun chargePlanningText(text: String) {
        if (paged()) {
            budget().text(text)
        }
    }

    override fun chargePhysicalRows(rows: Long) {
        if (paged()) {
            budget().executedPhysical(rows, config.getReadMaxRows())
        }
    }

    override fun chargeCdcEvents(events: Long) {
        if (paged()) {
            budget().events(events, config.getReadMaxCdcEvents())
        }
    }

    override fun refusePlanning(reason: String) {
        if (paged()) {
            refuse(reason)
        }
    }

    override fun deletionEntriesBetween(
            tableId: Long,
            startSnapshot: Long,
            endSnapshot: Long): List<DucklakeDeletionPageEntry>? =
        if (!paged()) null
        else drain<DucklakeDeletionCursor, DucklakeDeletionPageEntry>({ after, limit ->
            // Up to two main arms, a lookahead, and LIMIT2 predecessor per candidate.
            budget().work(2 + (limit + 1) * 3)
            jdbc.getDeletionsBetweenPage(tableId, startSnapshot, endSnapshot, after, limit)
        }, { it.cursor }, {
            val d = it.deletion
            budget().file(config.getReadMaxFiles())
            budget().plannedPhysical(d.recordCount, config.getReadMaxRows())
            budget().events(d.recordCount, config.getReadMaxCdcEvents())
            budget().path(d.dataFilePath, d.currentDeletePath, d.previousDeletePath)
            budget().text(d.dataFileFormat, d.currentDeleteFormat, d.previousDeleteFormat)
        })

    override fun getDeletionsBetween(tableId: Long, startSnapshot: Long, endSnapshot: Long): List<DucklakeChangeFeedDeletion> =
        if (!paged()) jdbc.getDeletionsBetween(tableId, startSnapshot, endSnapshot)
        else deletionEntriesBetween(tableId, startSnapshot, endSnapshot).orEmpty().map { it.deletion }

    override fun getInlinedFileDeletesBetween(tableId: Long, startSnapshot: Long, endSnapshot: Long): List<DucklakeInlinedFileDelete> =
        if (!paged()) jdbc.getInlinedFileDeletesBetween(tableId, startSnapshot, endSnapshot)
        else drain<DucklakeInlinedFileDeleteCursor, DucklakeInlinedFileDelete>({ after, limit ->
            jdbc.getInlinedFileDeletesBetweenPage(tableId, startSnapshot, endSnapshot, after, limit)
        }, { DucklakeInlinedFileDeleteCursor(it.dataFileId, it.position, it.snapshotId) }, {
            budget().events(1, config.getReadMaxCdcEvents())
        })

    override fun getInlinedDeletes(tableId: Long, snapshotId: Long): Map<Long, Set<Long>> =
        if (!paged()) jdbc.getInlinedDeletes(tableId, snapshotId)
        else getInlinedFileDeletesBetween(tableId, 0, snapshotId).groupBy { it.dataFileId }
            .mapValues { (_, rows) -> rows.mapTo(mutableSetOf()) { it.position } }

    override fun getDataFilesByIds(tableId: Long, dataFileIds: Collection<Long>): List<DucklakeDataFile> {
        if (!paged()) return jdbc.getDataFilesByIds(tableId, dataFileIds)
        if (dataFileIds.size > config.getReadMaxFiles()) refuse("file lookup input budget")
        return dataFileIds.toSet().chunked(config.getReadPageSize()).flatMap { ids ->
            budget().page()
            budget().work(ids.size + 1)
            attempt { jdbc.getDataFilesByIdsBatch(tableId, ids) }.onEach { budget().node(); chargeFile(it) }
        }
    }

    override fun listSnapshots(): List<DucklakeSnapshot> = if (!paged()) jdbc.listSnapshots() else
        drain<Long, DucklakeSnapshot>({ after, limit -> jdbc.listSnapshotsPage(after, limit) }, { it.snapshotId }, {}).asReversed()

    override fun listSnapshotChanges(): List<DucklakeSnapshotChange> = if (!paged()) jdbc.listSnapshotChanges() else
        drain<Long, DucklakeSnapshotChange>({ after, limit -> jdbc.listSnapshotChangesPage(after, limit) }, { it.snapshotId }, {
            budget().text(it.changesMade, it.author, it.commitMessage, it.commitExtraInfo)
        }).asReversed()

    override fun getPartitionSpecs(tableId: Long, snapshotId: Long): List<DucklakePartitionSpec> {
        if (!paged()) return jdbc.getPartitionSpecs(tableId, snapshotId)
        val fields = drain<DucklakePartitionFieldCursor, DucklakePartitionFieldPageEntry>(
            { after, limit -> jdbc.readPlanningMetadata().getPartitionFieldsPage(tableId, snapshotId, after, limit) },
            { it.cursor }, { budget().work() })
        return fields.groupBy { it.cursor.partitionId }.map { (id, entries) ->
            DucklakePartitionSpec(id, tableId, entries.map { it.field })
        }
    }

    override fun getPartitionSpecsByIds(tableId: Long, partitionIds: Collection<Long>): List<DucklakePartitionSpec> {
        if (!paged()) return jdbc.getPartitionSpecsByIds(tableId, partitionIds)
        if (partitionIds.isEmpty()) return emptyList()
        if (partitionIds.size > config.getReadMaxFiles()) refuse("partition spec lookup input budget")
        val fields = partitionIds.toSet().chunked(config.getReadPageSize()).flatMap { ids ->
            drain<DucklakePartitionFieldCursor, DucklakePartitionFieldPageEntry>(
                { after, limit -> jdbc.readPlanningMetadata().getPartitionFieldsByIdsPage(tableId, ids, after, limit) },
                { it.cursor },
                { budget().work() },
            )
        }
        return fields.groupBy { it.cursor.partitionId }.map { (id, entries) ->
            DucklakePartitionSpec(id, tableId, entries.map { it.field })
        }
    }

    override fun getFilePartitionValues(tableId: Long, snapshotId: Long): Map<Long, List<DucklakeFilePartitionValue>> =
        if (!paged()) jdbc.getFilePartitionValues(tableId, snapshotId) else drain<DucklakeFilePartitionCursor, DucklakeFilePartitionValue>(
            { after, limit -> jdbc.readPlanningMetadata().getFilePartitionValuesPage(tableId, snapshotId, after, limit) },
            { DucklakeFilePartitionCursor(it.dataFileId, it.partitionKeyIndex) }, { budget().text(it.partitionValue) }
        ).groupBy { it.dataFileId }

    override fun getFilePartitionValuesByFileIds(
        tableId: Long,
        dataFileIds: Collection<Long>,
    ): Map<Long, List<DucklakeFilePartitionValue>> {
        if (!paged()) return jdbc.getFilePartitionValuesByFileIds(tableId, dataFileIds)
        if (dataFileIds.isEmpty()) return emptyMap()
        if (dataFileIds.size > config.getReadMaxFiles()) refuse("file partition lookup input budget")
        return dataFileIds.toSet().chunked(config.getReadPageSize()).flatMap { ids ->
            drain<DucklakeFilePartitionCursor, DucklakeFilePartitionValue>(
                { after, limit -> jdbc.readPlanningMetadata().getFilePartitionValuesByFileIdsPage(tableId, ids, after, limit) },
                { DucklakeFilePartitionCursor(it.dataFileId, it.partitionKeyIndex) },
                { budget().text(it.partitionValue) },
            )
        }.groupBy { it.dataFileId }
    }

    override fun getInlinedDataInfos(tableId: Long, snapshotId: Long): List<DucklakeInlinedDataInfo> =
        if (!paged()) jdbc.getInlinedDataInfos(tableId, snapshotId) else drain<Long, DucklakeInlinedDataInfo>(
            { after, limit -> jdbc.readPlanningMetadata().getInlineVersionsPage(tableId, snapshotId, after, limit) },
            { it.schemaVersion }, { budget().text(it.tableName); repeat(8) { budget().work() } }
        )

    private fun validateNameMappingRows(rows: List<DucklakeNameMappingRow>) {
        val byId = rows.associateBy { it.mappingColumnId }
        if (byId.size != rows.size) refuse("duplicate mapping ID")
        rows.forEach { row ->
            var parent: DucklakeNameMappingRow? = row
            val seen = mutableSetOf<Long>()
            while (parent != null) {
                budget().work()
                if (!seen.add(parent.mappingColumnId) || seen.size - 1 > 64) refuse("name mapping cycle/depth budget")
                parent = parent.parentMappingColumnId?.let { byId[it] ?: refuse("missing mapping parent $it") }
            }
            if (row.isPartition == null) refuse("unknown name mapping partition flag")
        }
        if (rows.any { it.isPartition == true && it.parentMappingColumnId != null }) refuse("nested Hive partition mapping")
    }

    private fun extractTargetNames(rows: List<DucklakeNameMappingRow>, partition: Boolean): Map<Long, String> {
        val selected = rows.filter { it.isPartition == partition }
        if (selected.map { it.targetFieldId }.toSet().size != selected.size) refuse("ambiguous target name mapping")
        return selected.associate { it.targetFieldId to it.sourceName }
    }

    private fun names(mappingIds: Set<Long>, partition: Boolean): Map<Long, Map<Long, String>> = mappingIds.associateWith { id ->
        val rows = drain<Long, DucklakeNameMappingRow>({ after, limit -> jdbc.readPlanningMetadata().getNameMappingPage(id, after, limit) },
            { it.mappingColumnId }, { budget().text(it.sourceName) })
        validateNameMappingRows(rows)
        extractTargetNames(rows, partition)
    }

    override fun getNameMaps(mappingIds: Set<Long>): Map<Long, Map<Long, String>> =
        if (!paged()) jdbc.getNameMaps(mappingIds) else names(mappingIds, false)

    override fun getPartitionNameMaps(mappingIds: Set<Long>): Map<Long, Map<Long, String>> =
        if (!paged()) jdbc.getPartitionNameMaps(mappingIds) else names(mappingIds, true)

    override fun getNameMapsByIds(mappingIds: Collection<Long>): Map<Long, DucklakeResolvedNameMap> {
        if (!paged()) return jdbc.getNameMapsByIds(mappingIds)
        if (mappingIds.isEmpty()) return emptyMap()
        val uniqueIds = mappingIds.toCollection(LinkedHashSet())
        if (uniqueIds.size > config.getReadMaxFiles()) refuse("name map lookup input budget")
        val batchSize = minOf(config.getReadPageSize(), 1024)
        val headers = LinkedHashMap<Long, DucklakeColumnMapping>(uniqueIds.size)
        for (ids in uniqueIds.chunked(batchSize)) {
            val pageHeaders = drain<Long, DucklakeColumnMapping>(
                { after, limit -> jdbc.readPlanningMetadata().getColumnMappingsByIdsPage(ids, after, limit) },
                { it.mappingId }, { budget().text(it.type) })
            for (header in pageHeaders) {
                if (header.type != "map_by_name") refuse("unsupported column mapping type ${header.type}")
                if (headers.put(header.mappingId, header) != null) refuse("duplicate column mapping ID")
            }
        }
        if (headers.isEmpty()) return emptyMap()
        val rowsByMappingId = LinkedHashMap<Long, MutableList<DucklakeNameMappingRow>>(headers.size)
        for (ids in headers.keys.chunked(batchSize)) {
            val entries = drain<DucklakeNameMappingCursor, DucklakeNameMappingPageEntry>(
                { after, limit -> jdbc.readPlanningMetadata().getNameMappingsByIdsPage(ids, after, limit) },
                { it.cursor }, { budget().text(it.row.sourceName) })
            for (entry in entries) {
                rowsByMappingId.getOrPut(entry.cursor.mappingId) { mutableListOf() }.add(entry.row)
            }
        }
        val resolved = LinkedHashMap<Long, DucklakeResolvedNameMap>(headers.size)
        for ((mappingId, header) in headers) {
            val rows = rowsByMappingId[mappingId].orEmpty()
            validateNameMappingRows(rows)
            resolved[mappingId] = DucklakeResolvedNameMap(
                mappingId,
                header.tableId,
                header.type,
                extractTargetNames(rows, partition = false),
                extractTargetNames(rows, partition = true))
        }
        return resolved
    }

    override fun listTableVersions(
            tableId: Long,
            fromSnapshot: Long,
            toSnapshot: Long,
            textBudget: VersionHistoryTextBudget): List<DucklakeTable> =
        if (!paged()) BoundedVersionHistory.tableVersions(jdbc, tableId, fromSnapshot, toSnapshot, textBudget)
        else drain<Long, DucklakeTable>(
            { after, limit -> jdbc.readPlanningMetadata().listTableVersionsPage(tableId, fromSnapshot, toSnapshot, after, limit) },
            { it.beginSnapshot },
            { budget().text(it.tableName); budget().path(it.path) })

    override fun listSchemaVersions(
            schemaId: Long,
            fromSnapshot: Long,
            toSnapshot: Long,
            textBudget: VersionHistoryTextBudget): List<DucklakeSchema> =
        if (!paged()) BoundedVersionHistory.schemaVersions(jdbc, schemaId, fromSnapshot, toSnapshot, textBudget)
        else drain<Long, DucklakeSchema>(
            { after, limit -> jdbc.readPlanningMetadata().listSchemaVersionsPage(schemaId, fromSnapshot, toSnapshot, after, limit) },
            { it.beginSnapshot },
            { budget().text(it.schemaName); budget().path(it.path) })

    override fun listColumnVersions(
            tableId: Long,
            fromSnapshot: Long,
            toSnapshot: Long,
            textBudget: VersionHistoryTextBudget): List<DucklakeColumn> =
        if (!paged()) BoundedVersionHistory.columnVersions(jdbc, tableId, fromSnapshot, toSnapshot, textBudget)
        else drain<DucklakeColumnVersionCursor, DucklakeColumn>(
            { after, limit -> jdbc.readPlanningMetadata().listColumnVersionsPage(tableId, fromSnapshot, toSnapshot, after, limit) },
            { DucklakeColumnVersionCursor(it.beginSnapshot, it.columnId) },
            { budget().text(it.columnName, it.columnType, it.initialDefault, it.defaultValue, it.defaultValueType, it.defaultValueDialect) })
}
