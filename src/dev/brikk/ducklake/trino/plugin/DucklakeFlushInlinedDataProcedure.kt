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

import dev.brikk.ducklake.trino.plugin.DucklakeReadSupport.toLocation

import com.google.inject.Inject
import com.google.inject.Provider
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeCleanupLimits
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import dev.brikk.ducklake.catalog.DucklakeInlinedDataTableRegistration
import dev.brikk.ducklake.catalog.DucklakeInlinedFileDelete
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.FlushedInlinedFile
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.authorizedSystemProcedure
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.canRewriteTable
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.canUpdateTableColumns
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkNoColumnMasks
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkNoRowFilters
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkTableRewrite
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkTableUpdateColumns
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.columnSchemasForMaskCheck
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.findNormalizedColumnNameCollisionMessage
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.hasNoColumnMasks
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.hasNoRowFilters
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.matchesAuthorizedSchemaIdentity
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.matchesAuthorizedTableIdentity
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.normalizeIdentifier
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.normalizeTableTarget
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.requireDistinctNormalizedColumnNames
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.requireSchemaForTable
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.resolveSchema
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.resolveTable
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.translatingCatalogExceptions
import io.airlift.log.Logger
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.NodeVersion
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ColumnSchema
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.procedure.Procedure
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.Type
import io.trino.spi.type.VarcharType.VARCHAR
import org.apache.parquet.format.CompressionCodec
import java.util.Optional
import java.util.TreeMap
import java.util.UUID

/**
 * Implements `CALL <catalog>.system.flush_inlined_data(schema_name, table_name)` — materializes
 * a table's INLINED rows (rows DuckLake stores directly in `ducklake_inlined_data_<tableId>_<sv>`
 * metadata tables, written cross-engine by DuckDB under `data_inlining_row_limit`) into a real
 * Parquet data file, then end-snapshots the inlined rows — atomically. Row count and values are
 * preserved; the rows just move from catalog-resident to file-resident.
 *
 * Why it matters: Trino's merge sink can only tombstone file-resident rows, so DELETE/UPDATE/MERGE
 * are gated while a table has inlined rows ([DucklakeMetadata.beginMerge]). Flushing first makes
 * those operations work. Mirrors upstream DuckLake's `flush_inlined_data`.
 *
 * Writes one Parquet file per inlined schema version using that version's historical schema.
 * Partitioned inlined data is unsupported because its rows carry no partition assignment.
 * The whole read-then-write is conflict-checked at commit
 * (`ConflictMatrix.checkFlushedInlinedData`), so a concurrent change to the table's inlined data
 * aborts rather than duplicating or dropping rows.
 */
class DucklakeFlushInlinedDataProcedure @Inject constructor(
        private val catalog: DucklakeCatalog,
        private val fileSystemFactory: DucklakeFileSystemFactory,
        private val typeConverter: DucklakeTypeConverter,
        private val pathResolver: DucklakePathResolver,
        parquetReaderConfig: ParquetReaderConfig,
        private val fileFormatDataSourceStats: FileFormatDataSourceStats,
        nodeVersion: NodeVersion,
        config: DucklakeConfig,
        private val storageRootHandle: DucklakeCatalogStorageRootHandle? = null,
) : Provider<Procedure> {
    private val maxLiveRows: Long = config.getReadMaxRows()
    private val registrationPageSize: Int = config.getCleanupBatchSize().coerceIn(1, DucklakeCleanupLimits.MAX_BATCH_SIZE)
    private val trinoVersion: String = nodeVersion.toString()
    private val writerOptions: ParquetWriterOptions = ParquetWriterOptions.builder().build()
    private val parquetReaderOptions: ParquetReaderOptions = parquetReaderConfig.toParquetReaderOptions()
    internal var parquetWriterFactory: (java.io.OutputStream, org.apache.parquet.schema.MessageType, Map<List<String>, Type>) -> ParquetWriter =
        { outputStream, messageType, primitiveTypes ->
            ParquetWriter(
                    outputStream,
                    messageType,
                    primitiveTypes,
                    writerOptions,
                    CompressionCodec.ZSTD,
                    trinoVersion,
                    Optional.empty(),
                    Optional.empty())
        }
    internal var deleteParquetWriterFactory: (java.io.OutputStream, org.apache.parquet.schema.MessageType, Map<List<String>, Type>) -> ParquetWriter =
        { outputStream, messageType, primitiveTypes ->
            ParquetWriter(
                    outputStream,
                    messageType,
                    primitiveTypes,
                    writerOptions,
                    CompressionCodec.ZSTD,
                    trinoVersion,
                    Optional.empty(),
                    Optional.empty())
        }

    override fun get(): Procedure =
        authorizedSystemProcedure(
                "flush_inlined_data",
                listOf(
                        // Optional: both → one table; schema only → the schema; neither → every
                        // table with inlined rows across the catalog.
                        Procedure.Argument("SCHEMA_NAME", VARCHAR, false, null),
                        Procedure.Argument("TABLE_NAME", VARCHAR, false, null)),
                this,
                "flushInlinedData",
                String::class.java,
                String::class.java)

    @Suppress("unused") // invoked via MethodHandle
    fun flushInlinedData(
            session: ConnectorSession,
            accessControl: ConnectorAccessControl,
            schemaName: String?,
            tableName: String?,
    ) {
        requireSchemaForTable(schemaName, tableName)
        val explicitSingle = !schemaName.isNullOrEmpty() && !tableName.isNullOrEmpty()
        when {
            explicitSingle -> {
                val targetRef = normalizeTableTarget(schemaName, tableName)
                checkTableRewrite(accessControl, targetRef)
                checkNoRowFilters(accessControl, targetRef)
            }
            !schemaName.isNullOrEmpty() -> accessControl.checkCanShowTables(null, normalizeIdentifier(schemaName))
            else -> accessControl.checkCanShowSchemas(null)
        }
        val (snapshotId, targets) = catalog.queryReadSession(session.queryId) {
            DucklakeEncryptedCatalogGuard.requireUnencrypted(catalog)
            val resolvedSnapshot = catalog.currentSnapshotId
            val resolvedTargets: List<Pair<DucklakeSchema, DucklakeTable>> = when {
                explicitSingle -> listOf(resolveTable(catalog, schemaName, tableName, resolvedSnapshot))
                !schemaName.isNullOrEmpty() -> {
                    val schema = resolveSchema(catalog, schemaName, resolvedSnapshot)
                    authorizedTablesInSchema(accessControl, schema, resolvedSnapshot)
                }
                else -> {
                    val allSchemas = catalog.listSchemas(resolvedSnapshot)
                    val visibleSchemas = accessControl.filterSchemas(
                            null,
                            allSchemas.mapTo(mutableSetOf()) { normalizeIdentifier(it.schemaName) })
                    allSchemas
                            .filter { normalizeIdentifier(it.schemaName) in visibleSchemas }
                            .filter { matchesAuthorizedSchemaIdentity(catalog, it, resolvedSnapshot) }
                            .flatMap { schema -> authorizedTablesInSchema(accessControl, schema, resolvedSnapshot) }
                }
            }
            resolvedSnapshot to resolvedTargets
        }

        var flushed = 0
        for ((schema, table) in targets) {
            if (flushOneTable(session, accessControl, schema, table, snapshotId, failOnPartitioned = explicitSingle)) {
                flushed++
            }
        }
        if (!explicitSingle) {
            log.info("flush_inlined_data: flushed %d table(s) with inlined rows", flushed)
        }
    }

    private fun authorizedTablesInSchema(
            accessControl: ConnectorAccessControl,
            schema: DucklakeSchema,
            snapshotId: Long,
    ): List<Pair<DucklakeSchema, DucklakeTable>> {
        val tables = catalog.listTables(schema.schemaId, snapshotId)
        val visible = accessControl.filterTables(
                null,
                tables.mapTo(mutableSetOf()) { normalizeTableTarget(schema.schemaName, it.tableName) })
        return tables
                .filter { normalizeTableTarget(schema.schemaName, it.tableName) in visible }
                .filter { matchesAuthorizedTableIdentity(catalog, schema, it, snapshotId) }
                .filter { table ->
                    val targetRef = normalizeTableTarget(schema.schemaName, table.tableName)
                    canRewriteTable(accessControl, targetRef) && hasNoRowFilters(accessControl, targetRef)
                }
                .map { schema to it }
    }

    private data class LoadedTableFlush(
            val tableDataPath: String,
            val versions: List<VersionRows>,
            val existingFileDeletes: List<ExistingFileDeletePlan>)

    private data class ExistingDeleteSource(
            val dataFile: dev.brikk.ducklake.catalog.DucklakeDataFile,
            val deleteFilePath: String,
            val beginSnapshot: Long)

    private data class ExistingFileDeletePlan(
            val dataFileId: Long,
            val primary: dev.brikk.ducklake.catalog.DucklakeDataFile,
            val existingDelete: ExistingDeleteSource?,
            val newDeletes: List<DucklakeInlinedFileDelete>)

    /**
     * Flushes one table's inlined rows to a Parquet file. Returns true if a file was written.
     * Partitioned tables are unsupported (their inlined rows have no partition assignment): when
     * [failOnPartitioned] (an explicit single-table call) throws a clear error; otherwise (a
     * schema-/catalog-wide sweep) logs and skips so one partitioned table can't abort the batch.
     */
    private fun flushOneTable(
            session: ConnectorSession,
            accessControl: ConnectorAccessControl,
            schema: DucklakeSchema,
            table: DucklakeTable,
            snapshotId: Long,
            failOnPartitioned: Boolean,
    ): Boolean {
        val tableId = table.tableId
        val targetRef = normalizeTableTarget(schema.schemaName, table.tableName)
        val loaded = catalog.queryReadSession(session.queryId) {
            // Authorize current and registered historical top-level column names purely from catalog
            // metadata (ducklake_column + bounded ducklake_inlined_data_tables registry pages) BEFORE
            // any physical ducklake_inlined_data_* SQL probe, Trino type conversion, or row count/load.
            val allColumnsBySnapshot = HashMap<Long, List<DucklakeColumn>>()
            val currentAllColumns = catalog.getAllColumnsWithParentage(tableId, snapshotId)
            allColumnsBySnapshot[snapshotId] = currentAllColumns
            val currentTopLevel = currentAllColumns.filter { it.parentColumn == null }
            if (!validateColumnNames(currentTopLevel, targetRef, failOnDenied = failOnPartitioned)) {
                return@queryReadSession null
            }
            val currentColumnNames = currentTopLevel.mapTo(mutableSetOf()) { normalizeIdentifier(it.columnName) }
            if (!authorizeColumnUpdate(accessControl, targetRef, currentColumnNames, failOnDenied = failOnPartitioned)) {
                return@queryReadSession null
            }
            val currentMaskSchemas = columnSchemasForMaskCheck(currentTopLevel, currentAllColumns, typeConverter)
            if (!authorizeNoColumnMasks(accessControl, targetRef, currentMaskSchemas, failOnDenied = failOnPartitioned)) {
                return@queryReadSession null
            }

            val versionMetadata = loadAuthorizedVersionMetadata(
                    accessControl,
                    schema,
                    table,
                    targetRef,
                    snapshotId,
                    currentColumnNames,
                    currentMaskSchemas,
                    allColumnsBySnapshot,
                    failOnDenied = failOnPartitioned)
                    ?: return@queryReadSession null

            checkLiveRowBudget(schema, table, versionMetadata, snapshotId)
            val versions = versionMetadata.mapNotNull { loadVersionRows(tableId, snapshotId, it, currentAllColumns) }
            val inlinedFileDeletes = catalog.getInlinedFileDeletesBetween(tableId, 0L, snapshotId)
            if (versions.isEmpty() && inlinedFileDeletes.isEmpty()) {
                return@queryReadSession null
            }

            // Inlined DATA rows carry no partition assignment to write into a hive-style file. File
            // deletion rows already target partitioned files and can be flushed independently.
            if (versions.isNotEmpty() && catalog.getPartitionSpecs(tableId, snapshotId).isNotEmpty()) {
                if (failOnPartitioned) {
                    throw TrinoException(NOT_SUPPORTED,
                            "flush_inlined_data does not support partitioned tables yet: ${schema.schemaName}.${table.tableName}")
                }
                log.info("flush_inlined_data: skipping partitioned table %s.%s (unsupported)",
                        schema.schemaName, table.tableName)
                return@queryReadSession null
            }
            val existingDeletePlans = planExistingFileDeletes(tableId, snapshotId, inlinedFileDeletes)
            val tableDataPath: String = pathResolver.resolveTableDataPath(schema, table)
            LoadedTableFlush(tableDataPath, versions, existingDeletePlans)
        } ?: return false

        withFileWrite(storageRootHandle) { activity ->
            val preparedVersions = loaded.versions.map { prepareVersion(it) }
            val fileSystem: TrinoFileSystem = fileSystemFactory.create(session)
            val deleteWriter = DucklakeFlushDeleteFileWriter(
                    fileSystem,
                    writerOptions,
                    trinoVersion,
                    deleteParquetWriterFactory)
            // Unfinished streams are aborted where supported. Finished unpublished outputs are
            // left for remove_orphan_files (RV-24a).
            val files = preparedVersions.map { version ->
                materializeVersion(fileSystem, deleteWriter, loaded.tableDataPath, version)
            }
            val existingFileDeletes = materializeExistingFileDeletes(
                    fileSystem, deleteWriter, loaded.tableDataPath, loaded.existingFileDeletes)

            translatingCatalogExceptions {
                activity.publishFiles { catalog.flushInlinedDataWithSnapshots(tableId, files, existingFileDeletes, snapshotId) }
            }
        }
        return true
    }

    /**
     * Pages through `ducklake_inlined_data_tables` registrations for [table] (keyed by invariant
     * `table_id`, covering pre-rename and expired schema versions) without probing physical inline
     * data tables or converting column types, authorizing every newly seen historical column name
     * before returning. Returns `null` when a bulk sweep skips an unauthorized or ambiguous table.
     */
    @Suppress("LongParameterList")
    private fun loadAuthorizedVersionMetadata(
            accessControl: ConnectorAccessControl,
            schema: DucklakeSchema,
            table: DucklakeTable,
            targetRef: SchemaTableName,
            snapshotId: Long,
            currentColumnNames: Set<String>,
            currentMaskSchemas: List<ColumnSchema>,
            allColumnsBySnapshot: MutableMap<Long, List<DucklakeColumn>>,
            failOnDenied: Boolean,
    ): List<VersionMetadata>? {
        val tableId = table.tableId
        val versionMetadata = mutableListOf<VersionMetadata>()
        val authorizedColumns = LinkedHashSet(currentColumnNames)
        val authorizedMaskKeys = currentMaskSchemas.mapTo(LinkedHashSet()) { it.name to it.type }
        var afterSchemaVersion: Long? = null
        while (true) {
            val remaining = MAX_INLINE_SCHEMA_VERSIONS - versionMetadata.size
            val limit = minOf(registrationPageSize, remaining + 1)
            val page = catalog.listInlinedDataTableRegistrationsPage(tableId, snapshotId, afterSchemaVersion, limit)
            if (page.size > remaining) {
                throw TrinoException(
                        GENERIC_USER_ERROR,
                        "flush_inlined_data: ${schema.schemaName}.${table.tableName} has more than " +
                                "$MAX_INLINE_SCHEMA_VERSIONS registered inline schema versions; nothing was written")
            }
            for (registration in page) {
                val metadata = loadVersionMetadata(tableId, snapshotId, registration, allColumnsBySnapshot)
                if (!validateColumnNames(metadata.rawTopLevelColumns, targetRef, failOnDenied)) {
                    return null
                }
                val newColumns = metadata.rawTopLevelColumns
                        .map { normalizeIdentifier(it.columnName) }
                        .filter { it !in authorizedColumns }
                if (newColumns.isNotEmpty()) {
                    val allColumns = authorizedColumns + newColumns
                    if (!authorizeColumnUpdate(accessControl, targetRef, allColumns, failOnDenied)) {
                        return null
                    }
                    authorizedColumns.addAll(newColumns)
                }
                val historicalMaskSchemas = columnSchemasForMaskCheck(
                        metadata.rawTopLevelColumns,
                        metadata.allColumns,
                        typeConverter,
                        includeExposedVirtualColumns = false)
                val uncheckedMasks = historicalMaskSchemas.filter { (it.name to it.type) !in authorizedMaskKeys }
                if (uncheckedMasks.isNotEmpty()) {
                    if (!authorizeNoColumnMasks(accessControl, targetRef, uncheckedMasks, failOnDenied)) {
                        return null
                    }
                    uncheckedMasks.forEach { authorizedMaskKeys.add(it.name to it.type) }
                }
                versionMetadata += metadata
            }
            if (page.size < limit) {
                return versionMetadata
            }
            afterSchemaVersion = page.last().schemaVersion
        }
    }

    private fun authorizeNoColumnMasks(
            accessControl: ConnectorAccessControl,
            targetRef: SchemaTableName,
            columnSchemas: List<ColumnSchema>,
            failOnDenied: Boolean,
    ): Boolean {
        if (columnSchemas.isEmpty()) {
            return true
        }
        if (failOnDenied) {
            checkNoColumnMasks(accessControl, targetRef, columnSchemas)
            return true
        }
        return hasNoColumnMasks(accessControl, targetRef, columnSchemas)
    }

    private fun validateColumnNames(
            topLevelColumns: List<DucklakeColumn>,
            targetRef: SchemaTableName,
            failOnDenied: Boolean,
    ): Boolean {
        if (failOnDenied) {
            requireDistinctNormalizedColumnNames(topLevelColumns, targetRef)
            return true
        }
        return findNormalizedColumnNameCollisionMessage(topLevelColumns, targetRef) == null
    }

    private fun authorizeColumnUpdate(
            accessControl: ConnectorAccessControl,
            targetRef: SchemaTableName,
            columnNames: Set<String>,
            failOnDenied: Boolean,
    ): Boolean {
        if (columnNames.isEmpty()) {
            return true
        }
        if (failOnDenied) {
            checkTableUpdateColumns(accessControl, targetRef, columnNames)
            return true
        }
        return canUpdateTableColumns(accessControl, targetRef, columnNames)
    }

    /**
     * The catalog returns a version's inlined rows as one list (it has no paged read), so refuse
     * before loading when the live rows exceed `ducklake.read.max-physical-rows`. Deleted rows that
     * were never flushed are loaded too but cannot be counted up front; see CRUTCHES-AND-SHORTCUTS.
     */
    private fun checkLiveRowBudget(
            schema: DucklakeSchema,
            table: DucklakeTable,
            versions: List<VersionMetadata>,
            snapshotId: Long) {
        val liveRows = versions.fold(0L) { total, version ->
            Math.addExact(total, catalog.countInlinedRows(table.tableId, version.registration.schemaVersion, snapshotId))
        }
        if (liveRows > maxLiveRows) {
            throw TrinoException(GENERIC_USER_ERROR,
                    "flush_inlined_data: ${schema.schemaName}.${table.tableName} has $liveRows live inlined rows, " +
                            "above ducklake.read.max-physical-rows=$maxLiveRows; nothing was written")
        }
    }

    private data class VersionMetadata(
            val registration: DucklakeInlinedDataTableRegistration,
            val allColumns: List<DucklakeColumn>,
            val rawTopLevelColumns: List<DucklakeColumn>)

    private data class VersionRows(
            val columns: List<DucklakeColumnHandle>,
            val allColumns: List<DucklakeColumn>,
            val changes: List<DucklakeInlinedChangeRow>)

    private data class PreparedVersion(
            val columns: List<DucklakeColumnHandle>,
            val allColumns: List<DucklakeColumn>,
            val types: List<Type>,
            val rows: List<List<Any?>>,
            val changes: List<DucklakeInlinedChangeRow>)

    /** Resolve one historical schema version's raw columns without type conversion or inline row probes. */
    private fun loadVersionMetadata(
            tableId: Long,
            readSnapshotId: Long,
            registration: DucklakeInlinedDataTableRegistration,
            allColumnsBySnapshot: MutableMap<Long, List<DucklakeColumn>>): VersionMetadata {
        val schemaSnapshot = catalog.resolveSchemaVersionSnapshot(tableId, registration.schemaVersion, readSnapshotId)
            ?: throw TrinoException(GENERIC_INTERNAL_ERROR,
                    "Cannot resolve schema version ${registration.schemaVersion} for inlined table $tableId")
        val allColumns = allColumnsBySnapshot.getOrPut(schemaSnapshot) {
            catalog.getAllColumnsWithParentage(tableId, schemaSnapshot)
        }
        val rawTopLevel = allColumns.filter { it.parentColumn == null }
        return VersionMetadata(registration, allColumns, rawTopLevel)
    }

    /** Convert types and load one physical inlined schema version's rows after column authorization and row-budget checks. */
    private fun loadVersionRows(
            tableId: Long,
            readSnapshotId: Long,
            metadata: VersionMetadata,
            currentAllColumns: List<DucklakeColumn>): VersionRows? {
        val changes = translatingCatalogExceptions {
            catalog.getInlinedChangesBetweenDecoded(
                    tableId,
                    metadata.registration.schemaVersion,
                    0L,
                    readSnapshotId,
                    metadata.rawTopLevelColumns.map { it.columnId })
        }
        if (changes.isEmpty()) {
            return null
        }
        val writeAllColumns = DucklakeFlushSchemaPlanner.planWriteColumns(
                metadata.rawTopLevelColumns,
                metadata.allColumns,
                currentAllColumns,
                changes,
                typeConverter)
        val (sourceColumns, allColumns) = DucklakeTableColumns.fromAllColumns(
                writeAllColumns, catalog::chargePlanningText)
        val handles = sourceColumns.map { column ->
            DucklakeColumnHandle(
                    column.columnId,
                    column.columnName,
                    typeConverter.toTrinoType(column, allColumns),
                    column.nullsAllowed,
                    catalogColumnType = DucklakeColumnHandle.catalogTypeMetadata(column.columnType))
        }
        return VersionRows(handles, allColumns, changes)
    }

    private fun prepareVersion(version: VersionRows): PreparedVersion {
        val types = version.columns.map { it.columnType }
        val rows = version.changes.map { change ->
            change.values.indices.map { index ->
                DucklakeDecodedValueConverter.convert(change.values[index], types[index])
            }
        }
        return PreparedVersion(version.columns, version.allColumns, types, rows, version.changes)
    }

    private fun materializeVersion(
            fileSystem: TrinoFileSystem,
            deleteWriter: DucklakeFlushDeleteFileWriter,
            tableDataPath: String,
            version: PreparedVersion): FlushedInlinedFile {
        val rowIds = version.changes.map { it.rowId }
        val beginSnapshots = version.changes.map { it.beginSnapshot }
        val fragment = writeParquetFile(
                fileSystem,
                tableDataPath,
                version.columns,
                version.allColumns,
                version.types,
                version.rows,
                rowIds,
                beginSnapshots)
        val deleted = version.changes.mapIndexedNotNull { position, change ->
            change.endSnapshot?.let { DucklakeFlushDeleteFileWriter.DeletedPosition(position.toLong(), it) }
        }
        val resolvedDataPath = pathResolver.resolveFilePath(fragment.path, fragment.pathIsRelative, tableDataPath)
        val deleteFragment = if (deleted.isEmpty()) null else
            deleteWriter.write(tableDataPath, resolvedDataPath, 0L, deleted)
        return FlushedInlinedFile(
                fragment,
                beginSnapshots.min(),
                beginSnapshots.max(),
                rowIds.min(),
                deleteFragment)
    }

    /**
     * Resolve and validate all catalog metadata for existing-file deletes inside the read session
     * BEFORE any Parquet output file is written, so catalog errors never leave orphan outputs.
     */
    private fun planExistingFileDeletes(
            tableId: Long,
            readSnapshotId: Long,
            inlinedDeletes: List<DucklakeInlinedFileDelete>): List<ExistingFileDeletePlan> {
        if (inlinedDeletes.isEmpty()) {
            return emptyList()
        }
        val filesById = catalog.getDataFiles(tableId, readSnapshotId).groupBy { it.dataFileId }
        val deleteBeginByPath = catalog.getDeletionsBetween(tableId, 0L, readSnapshotId)
                .mapNotNull { event -> event.currentDeletePath?.let { it to event.snapshotId } }
                .groupBy({ it.first }, { it.second })
                .mapValues { (_, snapshots) -> snapshots.min() }
        return inlinedDeletes.groupBy { it.dataFileId }.map { (dataFileId, newDeletes) ->
            val joinedRows = filesById[dataFileId]
                ?: throw TrinoException(GENERIC_INTERNAL_ERROR, "Inlined deletion references inactive data_file_id $dataFileId")
            val primary = joinedRows.first()
            val activeDeleteRows = joinedRows.mapNotNull { row -> row.deleteFilePath?.let { path -> row to path } }
                    .distinctBy { (_, path) -> path }
            check(activeDeleteRows.size <= 1) {
                "data_file_id $dataFileId has ${activeDeleteRows.size} active delete files"
            }
            val existingDelete = activeDeleteRows.singleOrNull()?.let { (dataFile, deleteFilePath) ->
                val beginSnapshot = deleteBeginByPath[deleteFilePath]
                    ?: throw TrinoException(GENERIC_INTERNAL_ERROR,
                            "Cannot resolve begin snapshot for delete file $deleteFilePath")
                ExistingDeleteSource(dataFile, deleteFilePath, beginSnapshot)
            }
            ExistingFileDeletePlan(dataFileId, primary, existingDelete, newDeletes)
        }
    }

    /**
     * Fold metadata-resident deletes of existing data files into snapshot-tagged replacements.
     * Existing cumulative delete positions retain their original snapshots; newly inlined
     * positions already carry the exact snapshot in [DucklakeInlinedFileDelete].
     */
    private fun materializeExistingFileDeletes(
            fileSystem: TrinoFileSystem,
            writer: DucklakeFlushDeleteFileWriter,
            tableDataPath: String,
            plans: List<ExistingFileDeletePlan>): List<DucklakeDeleteFragment> {
        if (plans.isEmpty()) {
            return emptyList()
        }
        return plans.map { plan ->
            val merged = TreeMap<Long, Long>()
            plan.existingDelete?.let { existing ->
                readExistingDeletePositions(
                        fileSystem, tableDataPath, existing.dataFile, existing.deleteFilePath, existing.beginSnapshot)
                        .forEach { (position, snapshot) -> merged.merge(position, snapshot, ::minOf) }
            }
            plan.newDeletes.forEach { deletion -> merged.merge(deletion.position, deletion.snapshotId, ::minOf) }
            val resolvedDataPath = pathResolver.resolveFilePath(
                    plan.primary.path, plan.primary.pathIsRelative, tableDataPath)
            writer.write(
                    tableDataPath,
                    resolvedDataPath,
                    plan.dataFileId,
                    merged.map { (position, snapshot) ->
                        DucklakeFlushDeleteFileWriter.DeletedPosition(position, snapshot)
                    })
        }
    }

    private fun readExistingDeletePositions(
            fileSystem: TrinoFileSystem,
            tableDataPath: String,
            file: dev.brikk.ducklake.catalog.DucklakeDataFile,
            deleteFilePath: String,
            beginSnapshot: Long): Map<Long, Long> {
        val deletePath = pathResolver.resolveFilePath(
                deleteFilePath,
                file.deleteFilePathIsRelative ?: false,
                tableDataPath)
        if (file.deleteFileFormat.equals("puffin", ignoreCase = true)) {
            return DucklakePuffinDeleteReader.readDeletedPositions(fileSystem.newInputFile(toLocation(deletePath)))
                    .associateWith { beginSnapshot }
        }
        val withSnapshots = DucklakeDeleteFileReader.readPositionsWithSnapshotsIfPresent(
                fileSystem,
                deletePath,
                file.deleteFileFooterSize ?: 0L,
                parquetReaderOptions,
                fileFormatDataSourceStats)
        if (withSnapshots != null) {
            return withSnapshots
        }
        val positions = DucklakeDeleteFileReader.readPositions(
                fileSystem,
                deletePath,
                file.deleteFileFooterSize ?: 0L,
                parquetReaderOptions,
                fileFormatDataSourceStats)
        return positions.values.associate { value ->
            (if (positions.global) value - DucklakeRowIdentity.requireStart(file.rowIdStart) else value) to beginSnapshot
        }
    }

    /**
     * Materialize [rows] into one Parquet data file and return its registration fragment. The
     * file carries trailing `_ducklake_internal_row_id` / `_ducklake_internal_snapshot_id` columns
     * holding each row's original [rowIds] / [beginSnapshots]. Both follow data columns, keeping
     * catalog-derived leaf-stat indices valid and excluding internal columns from stats.
     */
    @Suppress("LongParameterList")
    private fun writeParquetFile(
            fileSystem: TrinoFileSystem,
            tableDataPath: String,
            columnHandles: List<DucklakeColumnHandle>,
            allCatalogColumns: List<DucklakeColumn>,
            columnTypes: List<Type>,
            rows: List<List<Any?>>,
            rowIds: List<Long>,
            beginSnapshots: List<Long>): DucklakeWriteFragment {
        val columnNames: List<String> = columnHandles.map { it.columnName }
        // Physical write layout = catalog columns + trailing BIGINT lineage/snapshot columns.
        val writeNames: List<String> = columnNames + listOf(
                DucklakePageSink.LINEAGE_COLUMN_NAME,
                DucklakeDeleteFileReader.INTERNAL_SNAPSHOT_ID_COLUMN)
        val writeTypes: List<Type> = columnTypes + listOf(BIGINT, BIGINT)
        val writeSchema = DucklakeParquetWriteSchema(writeTypes, writeNames)
        val messageType = DucklakeParquetSchemaBuilder.buildMessageType(
                columnHandles, allCatalogColumns, writeSchema.messageType,
                mapOf(
                        DucklakePageSink.LINEAGE_COLUMN_NAME
                                to DucklakeDeleteFileReader.ROW_ID_PARQUET_FIELD_ID.toLong(),
                        DucklakeDeleteFileReader.INTERNAL_SNAPSHOT_ID_COLUMN
                                to DucklakeDeleteFileReader.SNAPSHOT_ID_PARQUET_FIELD_ID.toLong()))

        val rowsWithLineage: List<List<Any?>> = rows.mapIndexed { i, row ->
            row + rowIds[i] + beginSnapshots[i]
        }

        val unsignedRangeChecker = DucklakeUnsignedRangeChecker.build(columnHandles, allCatalogColumns)

        val fileName = "ducklake-${UUID.randomUUID()}.parquet"
        val filePath: Location = Location.of(tableDataPath).appendPath(fileName)
        var trackedStream: AbortableOutputStream? = null
        var parquetWriter: ParquetWriter? = null
        var fileWriter: ParquetFileWriter? = null
        var fragment: DucklakeWriteFragment? = null
        try {
            fun openWriter(): ParquetFileWriter {
                val stream = AbortableOutputStream(fileSystem.newOutputFile(filePath).create())
                trackedStream = stream
                val rawWriter = parquetWriterFactory(stream, messageType, writeSchema.primitiveTypes)
                parquetWriter = rawWriter
                return ParquetFileWriter(rawWriter, stream, fileSystem, filePath, fileName,
                        emptyMap(), null, columnHandles, allCatalogColumns, messageType).also {
                    fileWriter = it
                }
            }

            // Validate unsigned ranges before opening the output stream on the first page; any
            // failure on a later page aborts the unfinished stream in finally.
            DucklakePageSourceDrains.drain(DucklakeNativeRowsPageSource(writeTypes, rowsWithLineage)) { sourcePage ->
                unsignedRangeChecker.validate(sourcePage.page)
                val writer = fileWriter ?: openWriter()
                writer.write(sourcePage.page)
            }
            fragment = (fileWriter ?: openWriter()).finishAndBuildFragment()
        }
        finally {
            if (fragment == null) {
                abortUnfinishedParquetOutput(parquetWriter, trackedStream, filePath, log)
            }
        }
        return fragment
    }

    companion object {
        private val log: Logger = Logger.get(DucklakeFlushInlinedDataProcedure::class.java)
        internal const val MAX_INLINE_SCHEMA_VERSIONS: Int = 10_000
    }
}
