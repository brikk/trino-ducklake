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
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorMetadata
import io.trino.spi.connector.ConnectorSession
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy

/** One complete synchronous SPI metadata operation owns one read view, on its calling thread. */
internal object DucklakeReadOnlyMetadata {
    fun wrap(delegate: ConnectorMetadata, catalog: DucklakeCatalog, maxEntries: Int, queryId: String? = null): ConnectorMetadata = Proxy.newProxyInstance(
        ConnectorMetadata::class.java.classLoader, arrayOf(ConnectorMetadata::class.java)) { proxy, method, arguments ->
        when (method.name) {
            "toString" -> "ReadOnlyDucklakeMetadata"
            "hashCode" -> System.identityHashCode(proxy)
            "equals" -> proxy === arguments?.firstOrNull()
            else -> {
                if (!isReadOperation(method.name)) throw TrinoException(NOT_SUPPORTED, "Experimental final-1.1 consumer is read-only: ${method.name}")
                // DucklakeMetadata inherits these no-SQL defaults. Opening JDBC here can make
                // cancellation/metrics collection wait behind the operation being cancelled.
                if (method.name == "beginQuery") {
                    readQueryId(arguments, queryId)?.let { catalog.beginReadQuery(it) }
                    return@newProxyInstance invokeDelegate(delegate, method, arguments)
                }
                if (method.name == "cleanupQuery") {
                    return@newProxyInstance cleanupQuery(delegate, method, arguments, catalog, queryId)
                }
                if (method.name == "getMetrics") {
                    return@newProxyInstance invokeDelegate(delegate, method, arguments)
                }
                try {
                    catalog.queryReadSession(readQueryId(arguments, queryId)) {
                        // Force in-session admission/layout validation even for a metadata cache hit.
                        catalog.currentSnapshotId
                        materialize(invokeDelegate(delegate, method, arguments), catalog, maxEntries)
                    }
                } catch (e: java.sql.SQLException) {
                    // SPI methods do not declare checked exceptions; retain the actual transport
                    // cause instead of leaking Proxy's opaque UndeclaredThrowableException.
                    throw TrinoException(GENERIC_INTERNAL_ERROR, "DuckLake metadata connection failed: ${e.message}", e)
                }
            }
        }
    } as ConnectorMetadata

    private fun invokeDelegate(delegate: ConnectorMetadata, method: java.lang.reflect.Method, arguments: Array<out Any?>?): Any? =
        try { method.invoke(delegate, *(arguments ?: emptyArray())) }
        catch (e: InvocationTargetException) { throw e.targetException }

    @Suppress("TooGenericExceptionCaught")
    private fun cleanupQuery(
        delegate: ConnectorMetadata,
        method: java.lang.reflect.Method,
        arguments: Array<out Any?>?,
        catalog: DucklakeCatalog,
        fallbackQueryId: String?,
    ): Any? {
        var failure: Throwable? = null
        try {
            readQueryId(arguments, fallbackQueryId)?.let { catalog.cleanupReadQuery(it) }
        } catch (e: Throwable) {
            failure = e
        }
        val result = try {
            invokeDelegate(delegate, method, arguments)
        } catch (e: Throwable) {
            if (failure == null) failure = e
            else if (failure !== e) failure.addSuppressed(e)
            null
        }
        failure?.let { throw it }
        return result
    }

    private fun readQueryId(arguments: Array<out Any?>?, fallback: String?): String? =
        arguments?.filterIsInstance<ConnectorSession>()?.firstOrNull()?.queryId ?: fallback

    /** Never let a deferred catalog iterator escape its owning readSession. */
    private fun materialize(value: Any?, catalog: DucklakeCatalog, maxEntries: Int): Any? = when (value) {
        is java.util.stream.Stream<*> -> value.use { bounded(it.iterator(), catalog, maxEntries).stream() }
        is Iterator<*> -> {
            val closeable = value as? AutoCloseable
            val rows = if (closeable == null) bounded(value, catalog, maxEntries)
                else closeable.use { bounded(value, catalog, maxEntries) }
            rows.iterator()
        }
        else -> value
    }

    private fun bounded(values: Iterator<*>, catalog: DucklakeCatalog, maximum: Int): List<Any?> = buildList {
        while (values.hasNext()) {
            if (size >= maximum) {
                catalog.refusePlanning("metadata iteration budget")
                throw TrinoException(NOT_SUPPORTED, "DuckLake metadata iteration budget exceeded; incomplete plan")
            }
            add(values.next())
        }
    }

    private fun isReadOperation(name: String): Boolean =
        listOf("get", "list", "stream", "apply", "is", "supports").any { name.startsWith(it) } ||
            name in setOf("schemaExists", "tableExists", "validateScan", "beginQuery", "cleanupQuery", "redirectTable")
}
