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
import dev.brikk.ducklake.catalog.DucklakeCleanupLimits.MAX_PATH_LENGTH
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeException
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.DucklakeTableFilePathRef
import io.airlift.units.Duration
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.SCHEMA_NOT_FOUND
import io.trino.spi.StandardErrorCode.TABLE_NOT_FOUND
import io.trino.spi.TrinoException
import io.trino.spi.connector.ColumnSchema
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.SchemaRoutineName
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.procedure.Procedure
import io.trino.spi.security.AccessDeniedException
import io.trino.spi.type.VarcharType.VARCHAR
import java.lang.invoke.MethodHandle
import java.lang.invoke.MethodHandles
import java.lang.invoke.MethodType
import java.util.Locale
import java.util.Optional

/** Argument parsing, table-scoped authorization, catalog lookups and registration shared by `system.*` procedures. */
internal object DucklakeProcedureSupport {
    const val DEFAULT_RETENTION: String = "7d"
    const val SYSTEM_SCHEMA: String = "system"

    fun resolveCleanupReference(ref: DucklakeTableFilePathRef, root: String?): String? {
        if (!ref.pathIsRelative) {
            return resolveCleanupFilePath(ref.path, false, null)
        }
        val schema = resolveCleanupScope(ref.schemaPath, ref.schemaPathIsRelative, root)
        val table = resolveCleanupScope(ref.tablePath, ref.tablePathIsRelative, schema)
        return resolveCleanupFilePath(ref.path, true, table)
    }

    fun resolveCleanupScope(path: String?, relative: Boolean?, parent: String?): String? {
        if (path.isNullOrBlank()) return parent
        if (relative == null) return null
        return resolveCleanupFilePath(path, relative, parent)
    }

    fun resolveCleanupFilePath(path: String, relative: Boolean, parent: String?): String? {
        if (path.isEmpty()) return null
        if (!relative) return path.takeIf { it.length <= MAX_PATH_LENGTH }
        if (parent.isNullOrBlank()) return null
        val separator = if (parent.endsWith('/')) "" else "/"
        if (parent.length.toLong() + separator.length + path.length > MAX_PATH_LENGTH) return null
        return "$parent$separator$path"
    }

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

    /**
     * A `system.<name>` procedure bound to the public method [methodName] of [target] taking
     * `(ConnectorSession, *parameterTypes)`. All shipped `system.*` procedures use
     * [authorizedSystemProcedure] so Trino injects the catalog-bound [ConnectorAccessControl].
     */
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
        return Procedure(SYSTEM_SCHEMA, name, arguments, translated, true)
    }

    /**
     * A `system.<name>` procedure bound to the public method [methodName] of [target] taking
     * `(ConnectorSession, ConnectorAccessControl, *parameterTypes)`.
     *
     * Trino's `CallTask` injects `ConnectorSession` and `InjectedConnectorAccessControl` (bound to
     * the procedure's catalog) by type regardless of parameter position, but checks primitive
     * nullability using the raw SQL argument index against `MethodType.parameterType(i)`. Placing
     * the injected parameters at the end of the exposed [MethodHandle] keeps `parameterType(i)`
     * aligned 1:1 with `arguments[i]`.
     */
    fun authorizedSystemProcedure(
            name: String,
            arguments: List<Procedure.Argument>,
            target: Any,
            methodName: String,
            vararg parameterTypes: Class<*>,
    ): Procedure {
        val targetType = MethodType.methodType(
                Void.TYPE,
                listOf(ConnectorSession::class.java, ConnectorAccessControl::class.java, *parameterTypes))
        val bound: MethodHandle = MethodHandles.publicLookup()
                .findVirtual(target.javaClass, methodName, targetType)
                .bindTo(target)
        val translated: MethodHandle = MethodHandles.catchException(
                bound,
                DucklakeException::class.java,
                TRANSLATE_CATALOG_EXCEPTION)
        val argCount = parameterTypes.size
        val exposedType = MethodType.methodType(
                Void.TYPE,
                listOf(*parameterTypes, ConnectorSession::class.java, ConnectorAccessControl::class.java))
        val reorder = IntArray(argCount + 2) { index ->
            when (index) {
                0 -> argCount
                1 -> argCount + 1
                else -> index - 2
            }
        }
        val handle = MethodHandles.permuteArguments(translated, exposedType, *reorder)
        return Procedure(SYSTEM_SCHEMA, name, arguments, handle, true)
    }

    /**
     * Wraps [procedure] so every invocation enforces [DucklakeSnapshotResolver.requireWritable] on
     * its [ConnectorSession] parameter before entering the procedure body.
     */
    fun guardWritable(procedure: Procedure, snapshotResolver: DucklakeSnapshotResolver): Procedure {
        val handle = procedure.methodHandle
        val sessionIndex = handle.type().parameterList().indexOf(ConnectorSession::class.java)
        require(sessionIndex >= 0) {
            "Expected ConnectorSession parameter on procedure ${procedure.schema}.${procedure.name}"
        }
        val guard = REQUIRE_WRITABLE_SESSION.bindTo(snapshotResolver)
        return Procedure(
                procedure.schema,
                procedure.name,
                procedure.arguments,
                MethodHandles.filterArguments(handle, sessionIndex, guard),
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

    /** Canonical Trino identifier casing (`Locale.ENGLISH` lowercase). */
    fun normalizeIdentifier(name: String): String = name.lowercase(Locale.ENGLISH)

    /** Canonical Trino [SchemaTableName] (`Locale.ENGLISH` lowercase schema and table names). */
    fun normalizeTableTarget(schemaName: String, tableName: String): SchemaTableName =
        SchemaTableName(schemaName, tableName)

    /**
     * Catalog-wide maintenance authorization enforced before any catalog metadata/data access or
     * filesystem work for `expire_snapshots`, `cleanup_old_files`, and `remove_orphan_files`.
     *
     * Requires BOTH:
     * 1. Trino [ConnectorAccessControl.checkCanExecuteProcedure] on `system.<procedureName>`, and
     * 2. Membership in this catalog's configured maintenance-admin allowlist
     *    (`ducklake.maintenance.admin-users` / `ducklake.maintenance.admin-groups`).
     *
     * Fails closed when the allowlist is empty (the default).
     */
    fun checkCatalogMaintenanceAuthorization(
            session: ConnectorSession,
            accessControl: ConnectorAccessControl,
            procedureName: String,
            config: DucklakeConfig,
    ) {
        accessControl.checkCanExecuteProcedure(null, SchemaRoutineName(SYSTEM_SCHEMA, procedureName))
        if (!config.isMaintenanceAdmin(session.identity)) {
            val reason = if (!config.hasMaintenanceAdminsConfigured()) {
                "no maintenance admins are configured for this catalog " +
                        "(set ducklake.maintenance.admin-users or ducklake.maintenance.admin-groups)"
            }
            else {
                "user '${session.user}' is not in the configured maintenance admin allowlist for this catalog"
            }
            AccessDeniedException.denyExecuteProcedure("$SYSTEM_SCHEMA.$procedureName", reason)
        }
    }

    /**
     * Target-table INSERT check via Trino's injected [ConnectorAccessControl] (bound to the
     * procedure's catalog and requiring a `null` `ConnectorSecurityContext`).
     */
    fun checkTableInsert(accessControl: ConnectorAccessControl, target: SchemaTableName) {
        accessControl.checkCanInsertIntoTable(null, target, Optional.empty())
    }

    /**
     * Target-table maintenance-write check (INSERT + table-level UPDATE) run before catalog
     * metadata, data reads, or filesystem work for table-scoped rewrite/flush procedures.
     */
    fun checkTableRewrite(accessControl: ConnectorAccessControl, target: SchemaTableName) {
        accessControl.checkCanInsertIntoTable(null, target, Optional.empty())
        accessControl.checkCanUpdateTableColumns(null, target, Optional.empty(), emptySet())
    }

    /**
     * Column-level UPDATE check once target table columns are resolved. Canonicalizes column
     * names with [Locale.ENGLISH] lowercase to match Trino's SQL UPDATE column targets.
     */
    fun checkTableUpdateColumns(
            accessControl: ConnectorAccessControl,
            target: SchemaTableName,
            columnNames: Set<String>,
    ) {
        val canonicalColumns = columnNames.mapTo(mutableSetOf()) { normalizeIdentifier(it) }
        accessControl.checkCanUpdateTableColumns(null, target, Optional.empty(), canonicalColumns)
    }

    fun canRewriteTable(accessControl: ConnectorAccessControl, target: SchemaTableName): Boolean =
        try {
            checkTableRewrite(accessControl, target)
            true
        }
        catch (_: AccessDeniedException) {
            false
        }

    fun canUpdateTableColumns(
            accessControl: ConnectorAccessControl,
            target: SchemaTableName,
            columnNames: Set<String>,
    ): Boolean =
        try {
            checkTableUpdateColumns(accessControl, target, columnNames)
            true
        }
        catch (_: AccessDeniedException) {
            false
        }

    /**
     * Fails closed if any active row filter applies to [target]. Trino's
     * `InjectedConnectorAccessControl` throws `NOT_SUPPORTED` directly when filters exist; the
     * non-empty check also fails closed for direct [ConnectorAccessControl] implementations.
     */
    fun checkNoRowFilters(accessControl: ConnectorAccessControl, target: SchemaTableName) {
        if (accessControl.getRowFilters(null, target).isNotEmpty()) {
            throw TrinoException(NOT_SUPPORTED, "Row filtering not supported")
        }
    }

    fun hasNoRowFilters(accessControl: ConnectorAccessControl, target: SchemaTableName): Boolean =
        try {
            checkNoRowFilters(accessControl, target)
            true
        }
        catch (_: AccessDeniedException) {
            false
        }
        catch (e: TrinoException) {
            if (e.errorCode == NOT_SUPPORTED.toErrorCode()) false else throw e
        }

    /**
     * Fails closed if any active column mask applies to [target] on [columnSchemas]. Trino's
     * `InjectedConnectorAccessControl` throws `NOT_SUPPORTED` directly when masks exist; the
     * non-empty check also fails closed for direct [ConnectorAccessControl] implementations.
     */
    fun checkNoColumnMasks(
            accessControl: ConnectorAccessControl,
            target: SchemaTableName,
            columnSchemas: List<ColumnSchema>,
    ) {
        if (columnSchemas.isEmpty()) {
            return
        }
        if (accessControl.getColumnMasks(null, target, columnSchemas).isNotEmpty()) {
            throw TrinoException(NOT_SUPPORTED, "Column masking not supported")
        }
    }

    fun hasNoColumnMasks(
            accessControl: ConnectorAccessControl,
            target: SchemaTableName,
            columnSchemas: List<ColumnSchema>,
    ): Boolean =
        try {
            checkNoColumnMasks(accessControl, target, columnSchemas)
            true
        }
        catch (_: AccessDeniedException) {
            false
        }
        catch (e: TrinoException) {
            if (e.errorCode == NOT_SUPPORTED.toErrorCode()) false else throw e
        }

    private val EXPOSED_VIRTUAL_COLUMN_SCHEMAS: List<ColumnSchema> = VirtualKind.entries.map { kind ->
        ColumnSchema.builder()
                .setName(kind.columnName)
                .setType(kind.columnType)
                .setHidden(true)
                .build()
    }

    private val EXPOSED_VIRTUAL_COLUMN_NAMES: Set<String> =
            VirtualKind.entries.mapTo(HashSet()) { normalizeIdentifier(it.columnName) }

    /**
     * Builds Trino [ColumnSchema] descriptors for `getColumnMasks` using O(N) indexed tree
     * conversion. When [includeExposedVirtualColumns] is true (current table schema checks),
     * appends all hidden virtual columns exposed by [DucklakeMetadata] (`$path`, `$snapshot_id`,
     * `$file_row_number`, `$row_id`, `$file_size_bytes`, `$insert_snapshot_id`) with their exact
     * Trino types so masks on hidden columns match ordinary Trino `UPDATE` denials. Callers must
     * reject normalized physical/virtual collisions via [requireDistinctNormalizedColumnNames]
     * beforehand; as defense-in-depth this never drops an exposed virtual descriptor. Falls back
     * to [VARCHAR] for an unconvertible historical DuckLake column type (e.g. `time_ns`) so
     * column-mask refusal still wins over premature type-conversion errors.
     */
    fun columnSchemasForMaskCheck(
            topLevelColumns: List<DucklakeColumn>,
            allColumns: List<DucklakeColumn>,
            typeConverter: DucklakeTypeConverter,
            includeExposedVirtualColumns: Boolean = true,
    ): List<ColumnSchema> {
        val treeIndex = typeConverter.indexColumnTree(allColumns)
        val schemas = ArrayList<ColumnSchema>(
                topLevelColumns.size + if (includeExposedVirtualColumns) EXPOSED_VIRTUAL_COLUMN_SCHEMAS.size else 0)
        for (column in topLevelColumns) {
            val type = try {
                typeConverter.toTrinoType(column, treeIndex)
            }
            catch (_: TrinoException) {
                VARCHAR
            }
            schemas.add(
                    ColumnSchema.builder()
                            .setName(column.columnName)
                            .setType(type)
                            .build())
        }
        if (includeExposedVirtualColumns) {
            schemas.addAll(EXPOSED_VIRTUAL_COLUMN_SCHEMAS)
        }
        return schemas
    }

    /**
     * Returns an error message when any top-level physical column collides (under Trino's
     * `Locale.ENGLISH` lowercasing) with an exposed DuckLake virtual column or with another
     * top-level physical column, or `null` when all normalized names are distinct and unambiguous.
     */
    fun findNormalizedColumnNameCollisionMessage(
            topLevelColumns: Collection<DucklakeColumn>,
            target: SchemaTableName,
    ): String? {
        val seenByNormalized = HashMap<String, String>(topLevelColumns.size)
        for (column in topLevelColumns) {
            val normalized = normalizeIdentifier(column.columnName)
            if (normalized in EXPOSED_VIRTUAL_COLUMN_NAMES) {
                return "Cannot safely authorize table '${target.schemaName}.${target.tableName}': " +
                        "physical column '${column.columnName}' collides with exposed virtual column '$normalized'"
            }
            val previous = seenByNormalized.putIfAbsent(normalized, column.columnName)
            if (previous != null) {
                return "Cannot safely authorize table '${target.schemaName}.${target.tableName}': " +
                        "physical columns '$previous' and '${column.columnName}' normalize to the same " +
                        "Trino column name '$normalized'"
            }
        }
        return null
    }

    fun requireDistinctNormalizedColumnNames(
            topLevelColumns: Collection<DucklakeColumn>,
            target: SchemaTableName,
    ) {
        val message = findNormalizedColumnNameCollisionMessage(topLevelColumns, target) ?: return
        throw TrinoException(NOT_SUPPORTED, message)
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

    /**
     * Verifies that Trino's `Locale.ENGLISH` normalized schema name resolves in [catalog] at
     * [snapshotId] to the exact same `schema_id` as [schema]. Guards against Unicode case-folding
     * collisions where DuckLake stores distinct schemas (e.g. `s_ä` and `s_Ä`) that fold to one
     * Trino authorization target.
     */
    fun matchesAuthorizedSchemaIdentity(
            catalog: DucklakeCatalog,
            schema: DucklakeSchema,
            snapshotId: Long,
    ): Boolean {
        val authorizedSchemaName = normalizeIdentifier(schema.schemaName)
        if (authorizedSchemaName == schema.schemaName) {
            return true
        }
        val authorizedSchema = catalog.getSchema(authorizedSchemaName, snapshotId) ?: return false
        return authorizedSchema.schemaId == schema.schemaId
    }

    fun requireAuthorizedSchemaIdentity(
            catalog: DucklakeCatalog,
            requestedSchemaName: String,
            schema: DucklakeSchema,
            snapshotId: Long,
    ) {
        val normalizedRequested = normalizeIdentifier(requestedSchemaName)
        val normalizedStored = normalizeIdentifier(schema.schemaName)
        if (normalizedRequested != normalizedStored || !matchesAuthorizedSchemaIdentity(catalog, schema, snapshotId)) {
            throw TrinoException(
                    NOT_SUPPORTED,
                    "Cannot safely authorize schema '${schema.schemaName}': Trino normalized name " +
                            "'$normalizedRequested' does not resolve to the same catalog schema")
        }
    }

    /**
     * Verifies that Trino's `Locale.ENGLISH` normalized [SchemaTableName] resolves in [catalog] at
     * [snapshotId] to the exact same `(schema_id, table_id)` as [schema] and [table]. Guards
     * against Unicode case-folding collisions where DuckLake stores distinct tables (e.g. `ä` and
     * `Ä`) that fold to one Trino authorization target.
     */
    fun matchesAuthorizedTableIdentity(
            catalog: DucklakeCatalog,
            schema: DucklakeSchema,
            table: DucklakeTable,
            snapshotId: Long,
    ): Boolean {
        val authorized = normalizeTableTarget(schema.schemaName, table.tableName)
        if (authorized.schemaName == schema.schemaName && authorized.tableName == table.tableName) {
            return true
        }
        val authorizedSchema = catalog.getSchema(authorized.schemaName, snapshotId) ?: return false
        if (authorizedSchema.schemaId != schema.schemaId) {
            return false
        }
        val authorizedTable = catalog.getTable(authorized.schemaName, authorized.tableName, snapshotId) ?: return false
        return authorizedTable.tableId == table.tableId
    }

    fun requireAuthorizedTableIdentity(
            catalog: DucklakeCatalog,
            requestedSchemaName: String,
            requestedTableName: String,
            schema: DucklakeSchema,
            table: DucklakeTable,
            snapshotId: Long,
    ) {
        val requested = normalizeTableTarget(requestedSchemaName, requestedTableName)
        val resolved = normalizeTableTarget(schema.schemaName, table.tableName)
        if (requested != resolved || !matchesAuthorizedTableIdentity(catalog, schema, table, snapshotId)) {
            throw TrinoException(
                    NOT_SUPPORTED,
                    "Cannot safely authorize table '${schema.schemaName}.${table.tableName}': " +
                            "Trino normalized name '${requested.schemaName}.${requested.tableName}' " +
                            "does not resolve to the same catalog table")
        }
    }

    fun resolveSchema(catalog: DucklakeCatalog, schemaName: String, snapshotId: Long): DucklakeSchema =
        translatingCatalogExceptions {
            val schema = catalog.getSchema(schemaName, snapshotId)
                    ?: throw TrinoException(SCHEMA_NOT_FOUND, "Schema not found: $schemaName")
            requireAuthorizedSchemaIdentity(catalog, schemaName, schema, snapshotId)
            schema
        }

    fun resolveTable(
            catalog: DucklakeCatalog,
            schemaName: String,
            tableName: String,
            snapshotId: Long,
    ): Pair<DucklakeSchema, DucklakeTable> {
        val schema = resolveSchema(catalog, schemaName, snapshotId)
        val table = translatingCatalogExceptions {
            val resolved = catalog.getTable(schemaName, tableName, snapshotId)
                    ?: throw TrinoException(TABLE_NOT_FOUND, "Table not found: $schemaName.$tableName")
            requireAuthorizedTableIdentity(catalog, schemaName, tableName, schema, resolved, snapshotId)
            resolved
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
