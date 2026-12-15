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

import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeCatalogCorruptionException
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeColumnVersionCursor
import dev.brikk.ducklake.catalog.DucklakeDeletionPageEntry
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import dev.brikk.ducklake.catalog.DucklakeInlinedDataTableRegistration
import dev.brikk.ducklake.catalog.DucklakeInvalidOperationException
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeUnsupportedCatalogVersionException
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorPageSource
import java.util.function.Supplier

/** Bounded stable-ID version-history reader for change-feed access-control policy enumeration. */
internal interface DucklakeVersionHistoryReader {
    fun listTableVersions(
            tableId: Long,
            fromSnapshot: Long,
            toSnapshot: Long,
            textBudget: VersionHistoryTextBudget = VersionHistoryTextBudget()): List<DucklakeTable>

    fun listSchemaVersions(
            schemaId: Long,
            fromSnapshot: Long,
            toSnapshot: Long,
            textBudget: VersionHistoryTextBudget = VersionHistoryTextBudget()): List<DucklakeSchema>

    fun listColumnVersions(
            tableId: Long,
            fromSnapshot: Long,
            toSnapshot: Long,
            textBudget: VersionHistoryTextBudget = VersionHistoryTextBudget()): List<DucklakeColumn>
}

/** Public API adapter boundary. The released build has no candidate class references. */
internal interface DucklakeControlledReads : DucklakeVersionHistoryReader {
    val jdbc: JdbcDucklakeCatalog
    fun beginQuery(queryId: String)
    fun <T> queryRead(queryId: String?, action: Supplier<T>): T = queryRead(queryId, null, action)
    fun <T> queryRead(queryId: String?, scope: Any?, action: Supplier<T>): T
    fun cancelQuery(queryId: String)
    fun cleanupQuery(queryId: String)
    fun cancelScope(scope: Any)
    fun inlineRows(tableId: Long, version: Long, snapshot: Long, ids: List<Long>): List<DucklakeInlinedChangeRow>
    fun fileDefault(tableId: Long, columnId: Long, snapshot: Long): Any?
    fun chargePlanningText(text: String)
    fun chargePhysicalRows(rows: Long)
    fun chargeCdcEvents(events: Long)
    fun refusePlanning(reason: String)
    fun deletionEntriesBetween(tableId: Long, startSnapshot: Long, endSnapshot: Long): List<DucklakeDeletionPageEntry>?
}

internal fun DucklakeCatalog.getDeletionEntriesBetween(
        tableId: Long,
        startSnapshot: Long,
        endSnapshot: Long): List<DucklakeDeletionPageEntry>? = when (this) {
    is DucklakeControlledReads -> deletionEntriesBetween(tableId, startSnapshot, endSnapshot)
    else -> null
}

internal fun DucklakeCatalog.chargePlanningText(text: String) {
    if (this is DucklakeControlledReads) chargePlanningText(text)
}

internal fun DucklakeCatalog.chargePhysicalRows(rows: Long) {
    if (this is DucklakeControlledReads) chargePhysicalRows(rows)
}

internal fun DucklakeCatalog.chargeCdcEvents(events: Long) {
    if (this is DucklakeControlledReads) chargeCdcEvents(events)
}

internal fun DucklakeCatalog.refusePlanning(reason: String) {
    if (this is DucklakeControlledReads) refusePlanning(reason)
}

internal fun DucklakeCatalog.beginReadQuery(queryId: String) {
    if (this is DucklakeControlledReads) beginQuery(queryId)
}

internal fun <T> DucklakeCatalog.queryReadSession(queryId: String?, action: () -> T): T =
    queryReadSession(queryId, null, action)

internal fun <T> DucklakeCatalog.queryReadSession(queryId: String?, scope: Any?, action: () -> T): T = try {
    if (this is DucklakeControlledReads) queryRead(queryId, scope, Supplier(action)) else readSession(Supplier(action))
} catch (failure: DucklakeUnsupportedCatalogVersionException) {
    throw TrinoException(NOT_SUPPORTED, failure.message, failure)
}

@Suppress("TooGenericExceptionCaught")
internal fun closeUndeliveredPageSource(source: ConnectorPageSource, failure: Throwable) {
    try {
        source.close()
    } catch (closeFailure: Throwable) {
        if (failure !== closeFailure) failure.addSuppressed(closeFailure)
    }
}

/**
 * Runs a page-source factory inside a query read session and closes any newly created
 * [ConnectorPageSource] if post-action validation, cancellation/deadline checks, or JDBC
 * session teardown throw before the source can be delivered to the caller.
 */
@Suppress("TooGenericExceptionCaught")
internal fun DucklakeCatalog.queryPageSourceSession(
    queryId: String?,
    scope: Any? = null,
    action: () -> ConnectorPageSource,
): ConnectorPageSource {
    var created: ConnectorPageSource? = null
    var delivered = false
    try {
        return queryReadSession(queryId, scope) {
            action().also { created = it }
        }.also { delivered = true }
    } catch (failure: Throwable) {
        if (!delivered) {
            created?.let { closeUndeliveredPageSource(it, failure) }
        }
        throw failure
    }
}

internal fun DucklakeCatalog.cancelReadQuery(queryId: String) {
    if (this is DucklakeControlledReads) cancelQuery(queryId)
}

internal fun DucklakeCatalog.cleanupReadQuery(queryId: String) {
    if (this is DucklakeControlledReads) cleanupQuery(queryId)
}

internal fun DucklakeCatalog.cancelReadScope(scope: Any) {
    if (this is DucklakeControlledReads) cancelScope(scope)
}

/** Final-1.1 controlled reads must not load the legacy unbounded statistics aggregate. */
internal fun DucklakeCatalog.requiresBoundedStatistics(): Boolean =
    this is DucklakeControlledReads && getSpecVersion() == "1.1"

internal fun DucklakeCatalog.jdbcCatalog(): JdbcDucklakeCatalog = when (this) {
    is DucklakeControlledReads -> jdbc
    is JdbcDucklakeCatalog -> this
    else -> error("Decoded file defaults require JdbcDucklakeCatalog")
}

internal interface DucklakeInlineRegistrationSource {
    fun listInlinedDataTableRegistrationsPage(
            tableId: Long,
            snapshotId: Long,
            afterSchemaVersion: Long?,
            limit: Int,
    ): List<DucklakeInlinedDataTableRegistration>
}

internal fun DucklakeCatalog.listInlinedDataTableRegistrationsPage(
        tableId: Long,
        snapshotId: Long,
        afterSchemaVersion: Long?,
        limit: Int,
): List<DucklakeInlinedDataTableRegistration> = when (this) {
    is DucklakeInlineRegistrationSource ->
        listInlinedDataTableRegistrationsPage(tableId, snapshotId, afterSchemaVersion, limit)
    is DucklakeControlledReads ->
        jdbc.listInlinedDataTableRegistrationsPage(tableId, snapshotId, afterSchemaVersion, limit)
    is JdbcDucklakeCatalog ->
        listInlinedDataTableRegistrationsPage(tableId, snapshotId, afterSchemaVersion, limit)
    else -> throw TrinoException(
            NOT_SUPPORTED,
            "Bounded inline schema registration listing requires JdbcDucklakeCatalog")
}

internal fun DucklakeCatalog.listTableVersionsBounded(
        tableId: Long,
        fromSnapshot: Long,
        toSnapshot: Long,
        textBudget: VersionHistoryTextBudget = VersionHistoryTextBudget()): List<DucklakeTable> = when (this) {
    is DucklakeVersionHistoryReader -> listTableVersions(tableId, fromSnapshot, toSnapshot, textBudget)
    is JdbcDucklakeCatalog -> BoundedVersionHistory.tableVersions(this, tableId, fromSnapshot, toSnapshot, textBudget)
    else -> throw TrinoException(NOT_SUPPORTED, "Catalog implementation does not support bounded version history reads")
}

internal fun DucklakeCatalog.listSchemaVersionsBounded(
        schemaId: Long,
        fromSnapshot: Long,
        toSnapshot: Long,
        textBudget: VersionHistoryTextBudget = VersionHistoryTextBudget()): List<DucklakeSchema> = when (this) {
    is DucklakeVersionHistoryReader -> listSchemaVersions(schemaId, fromSnapshot, toSnapshot, textBudget)
    is JdbcDucklakeCatalog -> BoundedVersionHistory.schemaVersions(this, schemaId, fromSnapshot, toSnapshot, textBudget)
    else -> throw TrinoException(NOT_SUPPORTED, "Catalog implementation does not support bounded version history reads")
}

internal fun DucklakeCatalog.listColumnVersionsBounded(
        tableId: Long,
        fromSnapshot: Long,
        toSnapshot: Long,
        textBudget: VersionHistoryTextBudget = VersionHistoryTextBudget()): List<DucklakeColumn> = when (this) {
    is DucklakeVersionHistoryReader -> listColumnVersions(tableId, fromSnapshot, toSnapshot, textBudget)
    is JdbcDucklakeCatalog -> BoundedVersionHistory.columnVersions(this, tableId, fromSnapshot, toSnapshot, textBudget)
    else -> throw TrinoException(NOT_SUPPORTED, "Catalog implementation does not support bounded version history reads")
}

internal data class VersionHistoryBudget(
        val pageSize: Int = BoundedVersionHistory.PAGE_SIZE,
        val maxPages: Int = BoundedVersionHistory.MAX_PAGES,
        val maxRows: Int = BoundedVersionHistory.MAX_ROWS)

/**
 * Shared cumulative UTF-8 text budget across legacy table, schema, and column version-history
 * drains, checked before retaining each page in coordinator memory (matching candidate planning).
 */
internal class VersionHistoryTextBudget(
        val maxTextBytes: Long = BoundedVersionHistory.MAX_TEXT_BYTES) {
    private var usedBytes: Long = 0L

    fun charge(kind: String, vararg values: String?) {
        for (value in values) {
            if (value == null) {
                continue
            }
            // UTF-8 upper bound (3 bytes per UTF-16 code unit), checked before retaining pages.
            val bytes = value.length.toLong() * 3L
            if (bytes > maxTextBytes - usedBytes) {
                throw TrinoException(
                        NOT_SUPPORTED,
                        "Change-feed $kind version history exceeded text budget ($maxTextBytes bytes)")
            }
            usedBytes += bytes
        }
    }
}

/**
 * Bounded keyset-paging drain over [JdbcDucklakeCatalog]'s targeted version-history page APIs.
 * Enforces explicit page, row, and shared cumulative text budgets so malformed or oversized
 * metadata history fails loud with `NOT_SUPPORTED` instead of materializing unbounded catalog
 * state in coordinator memory.
 */
internal object BoundedVersionHistory {
    const val PAGE_SIZE: Int = 256
    const val MAX_PAGES: Int = 64
    const val MAX_ROWS: Int = 8192
    const val MAX_TEXT_BYTES: Long = 16L * 1024L * 1024L

    fun tableVersions(
            catalog: JdbcDucklakeCatalog,
            tableId: Long,
            fromSnapshot: Long,
            toSnapshot: Long,
            textBudget: VersionHistoryTextBudget = VersionHistoryTextBudget(),
            budget: VersionHistoryBudget = VersionHistoryBudget()): List<DucklakeTable> =
        drainTableVersions(
                fetch = { after, limit -> catalog.listTableVersionsPage(tableId, fromSnapshot, toSnapshot, after, limit) },
                textBudget = textBudget,
                budget = budget)

    fun schemaVersions(
            catalog: JdbcDucklakeCatalog,
            schemaId: Long,
            fromSnapshot: Long,
            toSnapshot: Long,
            textBudget: VersionHistoryTextBudget = VersionHistoryTextBudget(),
            budget: VersionHistoryBudget = VersionHistoryBudget()): List<DucklakeSchema> =
        drainSchemaVersions(
                fetch = { after, limit -> catalog.listSchemaVersionsPage(schemaId, fromSnapshot, toSnapshot, after, limit) },
                textBudget = textBudget,
                budget = budget)

    fun columnVersions(
            catalog: JdbcDucklakeCatalog,
            tableId: Long,
            fromSnapshot: Long,
            toSnapshot: Long,
            textBudget: VersionHistoryTextBudget = VersionHistoryTextBudget(),
            budget: VersionHistoryBudget = VersionHistoryBudget()): List<DucklakeColumn> =
        drainColumnVersions(
                fetch = { after, limit -> catalog.listColumnVersionsPage(tableId, fromSnapshot, toSnapshot, after, limit) },
                textBudget = textBudget,
                budget = budget)

    internal fun drainTableVersions(
            fetch: (Long?, Int) -> List<DucklakeTable>,
            textBudget: VersionHistoryTextBudget = VersionHistoryTextBudget(),
            budget: VersionHistoryBudget = VersionHistoryBudget()): List<DucklakeTable> =
        drain(
                kind = "table",
                fetch = fetch,
                cursor = { it.beginSnapshot },
                budget = budget,
                charge = { textBudget.charge("table", it.tableName, it.path) })

    internal fun drainSchemaVersions(
            fetch: (Long?, Int) -> List<DucklakeSchema>,
            textBudget: VersionHistoryTextBudget = VersionHistoryTextBudget(),
            budget: VersionHistoryBudget = VersionHistoryBudget()): List<DucklakeSchema> =
        drain(
                kind = "schema",
                fetch = fetch,
                cursor = { it.beginSnapshot },
                budget = budget,
                charge = { textBudget.charge("schema", it.schemaName, it.path) })

    internal fun drainColumnVersions(
            fetch: (DucklakeColumnVersionCursor?, Int) -> List<DucklakeColumn>,
            textBudget: VersionHistoryTextBudget = VersionHistoryTextBudget(),
            budget: VersionHistoryBudget = VersionHistoryBudget()): List<DucklakeColumn> =
        drain(
                kind = "column",
                fetch = fetch,
                cursor = { DucklakeColumnVersionCursor(it.beginSnapshot, it.columnId) },
                budget = budget,
                charge = {
                    textBudget.charge(
                            "column",
                            it.columnName,
                            it.columnType,
                            it.initialDefault,
                            it.defaultValue,
                            it.defaultValueType,
                            it.defaultValueDialect)
                })

    internal fun <C, R> drain(
            kind: String,
            fetch: (C?, Int) -> List<R>,
            cursor: (R) -> C,
            budget: VersionHistoryBudget = VersionHistoryBudget(),
            charge: (R) -> Unit = {}): List<R> {
        val result = mutableListOf<R>()
        var after: C? = null
        var pages = 0
        while (true) {
            if (++pages > budget.maxPages) {
                refuseBudget("Change-feed $kind version history exceeded page budget (${budget.maxPages})")
            }
            val page = fetchPage(fetch, after, budget.pageSize)
            if (page.isEmpty()) {
                return result
            }
            if (page.size > budget.maxRows - result.size) {
                refuseBudget("Change-feed $kind version history exceeded row budget (${budget.maxRows})")
            }
            for (row in page) {
                charge(row)
            }
            result.addAll(page)
            val next = cursor(page.last())
            if (next == after) {
                throw TrinoException(GENERIC_INTERNAL_ERROR, "Non-advancing $kind version history cursor")
            }
            after = next
        }
    }

    private fun refuseBudget(message: String): Nothing = throw TrinoException(NOT_SUPPORTED, message)

    private fun <C, R> fetchPage(fetch: (C?, Int) -> List<R>, after: C?, pageSize: Int): List<R> = try {
        fetch(after, pageSize)
    }
    catch (e: DucklakeInvalidOperationException) {
        throw TrinoException(NOT_SUPPORTED, e.message, e)
    }
    catch (e: DucklakeCatalogCorruptionException) {
        throw TrinoException(GENERIC_INTERNAL_ERROR, e.message, e)
    }
}
