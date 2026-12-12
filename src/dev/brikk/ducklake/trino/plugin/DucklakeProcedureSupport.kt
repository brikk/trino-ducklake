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
import dev.brikk.ducklake.catalog.DucklakeException
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeTable
import io.airlift.units.Duration
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.StandardErrorCode.SCHEMA_NOT_FOUND
import io.trino.spi.StandardErrorCode.TABLE_NOT_FOUND
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.procedure.Procedure
import java.lang.invoke.MethodHandle
import java.lang.invoke.MethodHandles
import java.lang.invoke.MethodType

/** Argument parsing, catalog lookups and registration shared by the `system.*` procedures. */
internal object DucklakeProcedureSupport {
    const val DEFAULT_RETENTION: String = "7d"

    private val REQUIRE_WRITABLE_SESSION: MethodHandle = MethodHandles.lookup().findStatic(
            DucklakeProcedureSupport::class.java,
            "requireWritableSession",
            MethodType.methodType(
                    ConnectorSession::class.java,
                    DucklakeSnapshotResolver::class.java,
                    ConnectorSession::class.java))

    private val TRANSLATE_CATALOG_EXCEPTION: MethodHandle = MethodHandles.lookup().findStatic(
            DucklakeProcedureSupport::class.java,
            "translateCatalogException",
            MethodType.methodType(Void.TYPE, DucklakeException::class.java))

    /** A `system.<name>` procedure bound to the public method [methodName] of [target]. */
    fun systemProcedure(
            name: String,
            arguments: List<Procedure.Argument>,
            target: Any,
            methodName: String,
            vararg parameterTypes: Class<*>,
    ): Procedure {
        val type = MethodType.methodType(Void.TYPE, ConnectorSession::class.java, *parameterTypes)
        val handle: MethodHandle = MethodHandles.publicLookup().findVirtual(target.javaClass, methodName, type)
        val translated: MethodHandle = MethodHandles.catchException(
                handle.bindTo(target),
                DucklakeException::class.java,
                TRANSLATE_CATALOG_EXCEPTION)
        return Procedure("system", name, arguments, translated, true)
    }

    /**
     * Wraps [procedure] so every invocation enforces [DucklakeSnapshotResolver.requireWritable] on
     * its leading [ConnectorSession] argument before entering the procedure body.
     */
    fun guardWritable(procedure: Procedure, snapshotResolver: DucklakeSnapshotResolver): Procedure {
        val handle = procedure.methodHandle
        require(handle.type().parameterCount() > 0 && handle.type().parameterType(0) == ConnectorSession::class.java) {
            "Expected leading ConnectorSession parameter on procedure ${procedure.schema}.${procedure.name}"
        }
        val guard = REQUIRE_WRITABLE_SESSION.bindTo(snapshotResolver)
        return Procedure(
                procedure.schema,
                procedure.name,
                procedure.arguments,
                MethodHandles.filterArguments(handle, 0, guard),
                procedure.requiresNamedArguments())
    }

    @JvmStatic
    @Suppress("unused") // bound via MethodHandle
    private fun requireWritableSession(
            snapshotResolver: DucklakeSnapshotResolver,
            session: ConnectorSession,
    ): ConnectorSession {
        snapshotResolver.requireWritable(session)
        return session
    }

    @JvmStatic
    @Suppress("unused") // bound via MethodHandle
    private fun translateCatalogException(exception: DucklakeException) {
        throw DucklakeCatalogExceptions.translateCatalogException(exception)
    }

    fun requireArg(value: String?, name: String): String {
        if (value.isNullOrEmpty()) {
            throw TrinoException(INVALID_PROCEDURE_ARGUMENT, "$name is required")
        }
        return value
    }

    fun requireSchemaForTable(schemaName: String?, tableName: String?) {
        if (!tableName.isNullOrEmpty() && schemaName.isNullOrEmpty()) {
            throw TrinoException(INVALID_PROCEDURE_ARGUMENT,
                    "table_name requires schema_name (a table can't be named without its schema)")
        }
    }

    /**
     * Parses `retention_threshold` (blank means [DEFAULT_RETENTION]) and rejects values below
     * [minimum], naming [floorProperty] and why the floor exists ([refusal]).
     */
    fun parseRetention(value: String?, minimum: Duration, floorProperty: String, refusal: String): Duration {
        val raw = if (value.isNullOrBlank()) DEFAULT_RETENTION else value
        val retention = try {
            Duration.valueOf(raw)
        }
        catch (e: IllegalArgumentException) {
            throw TrinoException(INVALID_PROCEDURE_ARGUMENT, "Invalid retention_threshold '$raw': ${e.message}", e)
        }
        if (retention < minimum) {
            throw TrinoException(INVALID_PROCEDURE_ARGUMENT,
                    "retention_threshold $retention is below the minimum $minimum (set by $floorProperty); $refusal")
        }
        return retention
    }

    fun resolveSchema(catalog: DucklakeCatalog, schemaName: String, snapshotId: Long): DucklakeSchema =
        translatingCatalogExceptions {
            catalog.getSchema(schemaName, snapshotId)
                    ?: throw TrinoException(SCHEMA_NOT_FOUND, "Schema not found: $schemaName")
        }

    fun resolveTable(
            catalog: DucklakeCatalog,
            schemaName: String,
            tableName: String,
            snapshotId: Long,
    ): Pair<DucklakeSchema, DucklakeTable> {
        val schema = resolveSchema(catalog, schemaName, snapshotId)
        val table = translatingCatalogExceptions {
            catalog.getTable(schemaName, tableName, snapshotId)
                    ?: throw TrinoException(TABLE_NOT_FOUND, "Table not found: $schemaName.$tableName")
        }
        return schema to table
    }

    inline fun <T> translatingCatalogExceptions(action: () -> T): T =
        try {
            action()
        }
        catch (e: DucklakeException) {
            throw DucklakeCatalogExceptions.translateCatalogException(e)
        }
}
