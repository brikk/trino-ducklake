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
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeUnsupportedCatalogVersionException
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorPageSource
import java.util.function.Supplier

/** Public API adapter boundary. The released build has no candidate class references. */
internal interface DucklakeControlledReads {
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
