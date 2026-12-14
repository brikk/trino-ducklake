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

import com.google.inject.Inject
import com.google.inject.Provider
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeFileColumnStats
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.authorizedSystemProcedure
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkNoColumnMasks
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkNoRowFilters
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkTableInsert
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.columnSchemasForMaskCheck
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.normalizeTableTarget
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.requireArg
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.requireDistinctNormalizedColumnNames
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.resolveTable
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.translatingCatalogExceptions
import io.airlift.slice.Slices.utf8Slice
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.TrinoInputFile
import io.trino.memory.context.AggregatedMemoryContext
import io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext
import io.trino.parquet.ParquetDataSource
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.metadata.FileMetadata
import io.trino.parquet.metadata.ParquetMetadata
import io.trino.parquet.reader.MetadataReader
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetPageSourceFactory.createDataSource
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.procedure.Procedure
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.VarcharType.VARCHAR
import java.io.IOException
import java.util.Locale
import java.util.Optional
import java.util.OptionalLong

/**
 * Implements `CALL <catalog>.system.add_files(...)` — registers pre-existing parquet
 * data files as DuckLake data files of a table without rewriting. Mirrors upstream's
 * `ducklake_add_data_files` table function.
 *
 * Parquet is the only supported format.
 *
 * v1 contract:
 *
 *   - Each entry in `FILES` is a concrete file path (no glob expansion yet).
 *   - Parquet column names must match the table column names case-insensitively;
 *       reordering is permitted.
 *   - Hive partitioning supports the IDENTITY transform only (path segments of the
 *       form `key=value/`). Files for tables with transform-based partition
 *       specs (year / month / etc.) are out of scope for v1.
 *   - Partitioned tables use `hive_partitioning => true` to read each partition value
 *       from the `key=value/` path (the column may be omitted from the file body — it is
 *       constant-filled on read).
 *
 */
class DucklakeAddFilesProcedure @Inject constructor(
        private val catalog: DucklakeCatalog,
        private val fileSystemFactory: DucklakeFileSystemFactory,
        private val typeConverter: DucklakeTypeConverter,
        private val pathResolver: DucklakePathResolver,
        private val fileFormatDataSourceStats: FileFormatDataSourceStats,
        parquetReaderConfig: ParquetReaderConfig,
        private val storageRootRegistry: DucklakeStorageRootRegistry,
        private val storageRootHandle: DucklakeCatalogStorageRootHandle? = null,
) : Provider<Procedure> {
    private val parquetReaderOptions: ParquetReaderOptions = parquetReaderConfig.toParquetReaderOptions()
    internal var newMemoryContext: () -> AggregatedMemoryContext = ::newSimpleAggregatedMemoryContext

    override fun get(): Procedure =
        authorizedSystemProcedure(
                "add_files",
                listOf(
                        Procedure.Argument("SCHEMA_NAME", VARCHAR),
                        Procedure.Argument("TABLE_NAME", VARCHAR),
                        Procedure.Argument("FILES", ArrayType(VARCHAR)),
                        Procedure.Argument("ALLOW_MISSING", BOOLEAN, false, false),
                        Procedure.Argument("IGNORE_EXTRA_COLUMNS", BOOLEAN, false, false),
                        Procedure.Argument("HIVE_PARTITIONING", BOOLEAN, false, false),
                        Procedure.Argument("FILE_FORMAT", VARCHAR, false, utf8Slice("parquet"))),
                this,
                "addFiles",
                String::class.java,
                String::class.java,
                List::class.java,
                java.lang.Boolean.TYPE,
                java.lang.Boolean.TYPE,
                java.lang.Boolean.TYPE,
                String::class.java)

    @Suppress("unused") // invoked via MethodHandle
    fun addFiles(
            session: ConnectorSession,
            accessControl: ConnectorAccessControl,
            schemaName: String?,
            tableName: String?,
            fileList: List<*>?,
            allowMissing: Boolean,
            ignoreExtraColumns: Boolean,
            hivePartitioning: Boolean,
            fileFormat: String?,
    ) {
        val schemaArg = requireArg(schemaName, "schema_name")
        val tableArg = requireArg(tableName, "table_name")
        val targetRef = normalizeTableTarget(schemaArg, tableArg)
        checkTableInsert(accessControl, targetRef)
        checkNoRowFilters(accessControl, targetRef)
        val filePaths = extractStringArray(requireFiles(fileList, fileFormat))
        val target = catalog.queryReadSession(session.queryId) {
            DucklakeEncryptedCatalogGuard.requireUnencrypted(catalog)
            val snapshotId = catalog.currentSnapshotId
            val (schema, table) = resolveTable(catalog, schemaArg, tableArg, snapshotId)
            val tableId = table.tableId

            // Single column-tree read: fail closed on active column masks before partition lookups
            // or file I/O, then reuse the same tree for resolved signatures and nested name mapping.
            val rawAllColumns = catalog.getAllColumnsWithParentage(tableId, snapshotId)
            val rawTopLevel = rawAllColumns.filter { it.parentColumn == null }
            requireDistinctNormalizedColumnNames(rawTopLevel, targetRef)
            checkNoColumnMasks(
                    accessControl,
                    targetRef,
                    columnSchemasForMaskCheck(rawTopLevel, rawAllColumns, typeConverter))

            val columns = DucklakeTableColumns.fromAllColumns(rawAllColumns, catalog::chargePlanningText)

            val partitionSpecs: List<DucklakePartitionSpec> = catalog.getPartitionSpecs(tableId, snapshotId)
            val activePartitionSpec: Optional<DucklakePartitionSpec> = activePartitionSpecOf(partitionSpecs)

            activePartitionSpec.ifPresent { spec -> requireIdentityTransforms(spec, schema.schemaName, table.tableName) }
            AddFilesTarget(tableId, columns.all, columns.topLevel, activePartitionSpec)
        }

        // A sweep may have deleted the file while this import waited for the lock. Open and
        // validate it only after acquiring shared access, and publish before releasing it.
        storageRootRegistry.withSharedStorageAccess {
            val fileSystem: TrinoFileSystem = fileSystemFactory.create(session)
            val processed: MutableSet<String> = mutableSetOf()
            val fragments: MutableList<dev.brikk.ducklake.catalog.DucklakeWriteFragment> = mutableListOf()
            for (filePath in filePaths) {
                if (filePath.isEmpty()) {
                    throw TrinoException(INVALID_PROCEDURE_ARGUMENT, "files contains a null/empty path")
                }
                val normalized = filePath.replace('\\', '/')
                if (!processed.add(normalized)) {
                    continue
                }
                fragments.add(buildFragment(
                        fileSystem,
                        filePath,
                        schemaArg,
                        tableArg,
                        target.allColumns,
                        target.topLevelColumns,
                        target.activePartitionSpec,
                        allowMissing,
                        ignoreExtraColumns,
                        hivePartitioning))
            }
            translatingCatalogExceptions {
                if (storageRootHandle == null) catalog.commitAddFiles(target.tableId, fragments)
                else storageRootHandle.observeWriteOutcome { catalog.commitAddFiles(target.tableId, fragments) }
            }
        }
    }

    private data class AddFilesTarget(
            val tableId: Long,
            val allColumns: List<DucklakeColumn>,
            val topLevelColumns: List<DucklakeColumn>,
            val activePartitionSpec: Optional<DucklakePartitionSpec>)

    /** The non-empty file list, after checking the requested file format is one add_files registers. */
    private fun requireFiles(fileList: List<*>?, fileFormat: String?): List<*> {
        if (fileList.isNullOrEmpty()) {
            throw TrinoException(INVALID_PROCEDURE_ARGUMENT, "files must be a non-empty array")
        }
        val format: String = (fileFormat ?: FORMAT_PARQUET).lowercase()
        if (format !in DucklakeSessionProperties.SUPPORTED_DATA_FILE_FORMATS) {
            throw TrinoException(INVALID_PROCEDURE_ARGUMENT,
                    "add_files file_format must be 'parquet', got '$format'")
        }
        return fileList
    }

    private fun requireIdentityTransforms(spec: DucklakePartitionSpec, schemaName: String, tableName: String) {
        spec.fields.firstOrNull { it.transform != DucklakePartitionTransform.IDENTITY }?.let { field ->
            throw TrinoException(NOT_SUPPORTED, String.format(
                    "add_files on a partitioned table currently supports identity partition transforms only; "
                            + "table \"%s.%s\" has transform %s",
                    schemaName, tableName, field.transform))
        }
    }

    private fun buildFragment(
            fileSystem: TrinoFileSystem,
            filePath: String,
            schemaName: String,
            tableName: String,
            allColumns: List<DucklakeColumn>,
            topLevelColumns: List<DucklakeColumn>,
            activePartitionSpec: Optional<DucklakePartitionSpec>,
            allowMissing: Boolean,
            ignoreExtraColumns: Boolean,
            hivePartitioning: Boolean,
    ): dev.brikk.ducklake.catalog.DucklakeWriteFragment {
        val (inputFile: TrinoInputFile, fileSize: Long) = openExistingFile(fileSystem, filePath)

        val hivePartitionPath: DucklakeHivePartitionCodec.ParsedHivePath = if (hivePartitioning)
            DucklakeHivePartitionCodec.parsePath(filePath)
        else
            DucklakeHivePartitionCodec.ParsedHivePath.EMPTY

        val memoryContext: AggregatedMemoryContext = newMemoryContext()
        var dataSource: ParquetDataSource? = null
        try {
            dataSource = createDataSource(
                    inputFile,
                    OptionalLong.of(fileSize),
                    parquetReaderOptions,
                    memoryContext,
                    fileFormatDataSourceStats)
            val (parquetMetadata: ParquetMetadata, footerSize: Long, footerNanCounts: List<List<Long?>>?) = readFooter(dataSource)
            val fileMetadata: FileMetadata = parquetMetadata.fileMetaData

            val mapper = DucklakeAddFilesNameMapper(
                    typeConverter,
                    allowMissing,
                    ignoreExtraColumns,
                    hivePartitionPath,
                    filePath,
                    "$schemaName.$tableName")
            val result: DucklakeAddFilesNameMapper.Result = mapColumns(mapper, fileMetadata, allColumns, topLevelColumns)

            // Use the raw Thrift FileMetaData directly instead of ParquetMetadata.blocks:
            // getBlocks() eagerly decodes column statistics via ParquetMetadataConverter /
            // BytesUtils, which throws on truncated bounds (<4/8 bytes) and silently truncates
            // oversized bounds (>4/8 bytes). Validate fixed-width footer statistics atomically
            // before commit so unreadable/corrupt footers are refused cleanly.
            val thriftMetadata: org.apache.parquet.format.FileMetaData = parquetMetadata.parquetMetadata
            val dataEnd = fileSize - footerSize - POST_SCRIPT_SIZE
            validateFooterStatistics(thriftMetadata, fileMetadata.schema, dataEnd, filePath, footerNanCounts)

            val stats: List<DucklakeFileColumnStats> = DucklakeStatsExtractor.extractStats(
                    thriftMetadata, result.leafStatsTargets, fileMetadata.schema, footerNanCounts)

            val recordCount = aggregateRecordCount(thriftMetadata)

            validatePartitionCoverage(filePath, activePartitionSpec, result.partitionValues, topLevelColumns, hivePartitioning)

            return dev.brikk.ducklake.catalog.DucklakeWriteFragment(
                    filePath,
                    /* pathIsRelative */ false,
                    "parquet",
                    fileSize,
                    footerSize,
                    recordCount,
                    stats,
                    remapPartitionValuesToPartitionKeyIndex(result.partitionValues, activePartitionSpec),
                    activePartitionSpec.map { it.partitionId }.orElse(null),
                    result.nameMap)
        }
        catch (e: IOException) {
            throw TrinoException(INVALID_PROCEDURE_ARGUMENT, "Failed to read parquet footer: $filePath", e)
        }
        catch (e: org.apache.parquet.ParquetRuntimeException) {
            throw TrinoException(INVALID_PROCEDURE_ARGUMENT, "Failed to read parquet footer: $filePath", e)
        }
        finally {
            try {
                if (dataSource != null) {
                    try {
                        dataSource.close()
                    }
                    catch (ignored: IOException) {
                    }
                }
            }
            finally {
                memoryContext.close()
            }
        }
    }

    private fun openExistingFile(fileSystem: TrinoFileSystem, filePath: String): Pair<TrinoInputFile, Long> {
        try {
            val inputFile = fileSystem.newInputFile(Location.of(filePath))
            if (!inputFile.exists()) {
                throw TrinoException(INVALID_PROCEDURE_ARGUMENT, "File does not exist: $filePath")
            }
            return inputFile to inputFile.length()
        }
        catch (e: IOException) {
            throw TrinoException(INVALID_PROCEDURE_ARGUMENT, "Failed to open file: $filePath", e)
        }
    }

    /**
     * The footer and its `footer_size`. Read the tail once at the size MetadataReader.readFooter
     * would use, parse footer_size from its post-script, and hand the bytes to readFooter through
     * the single-shot prefetch wrapper (which falls through to the delegate if the footer is
     * larger than this read), saving an object-store round trip per file.
     */
    private data class FooterReadResult(
            val parquetMetadata: ParquetMetadata,
            val footerSize: Long,
            val nanCounts: List<List<Long?>>?)

    @Throws(IOException::class)
    private fun readFooter(dataSource: ParquetDataSource): FooterReadResult {
        val tailReadSize = minOf(dataSource.estimatedSize, parquetReaderOptions.footerReadSize.toBytes())
        var footerSize = 0L
        var prefetchedTail: io.airlift.slice.Slice? = null
        var footerSource: ParquetDataSource = dataSource
        if (tailReadSize >= POST_SCRIPT_SIZE) {
            val tail: io.airlift.slice.Slice = dataSource.readTail(tailReadSize.toInt())
            footerSize = footerLengthFromPostScript(tail)
            prefetchedTail = tail
            footerSource = FooterPrefetchingParquetDataSource.wrapWithPrefetchedTail(dataSource, tail)
        }

        val parquetMetadata: ParquetMetadata = MetadataReader.readFooter(
                footerSource,
                parquetReaderOptions,
                Optional.empty(),
                Optional.empty())
        val nanCounts = if (!DucklakeTrinoApi.supportsParquetStatNanCount && footerSize > 0) {
            val footerBytes = extractRawFooterBytes(dataSource, prefetchedTail, footerSize)
            DucklakeTrinoApi.readFooterNanCounts(footerBytes)
        }
        else {
            null
        }
        return FooterReadResult(parquetMetadata, footerSize, nanCounts)
    }

    @Throws(IOException::class)
    private fun extractRawFooterBytes(
            dataSource: ParquetDataSource,
            prefetchedTail: io.airlift.slice.Slice?,
            footerSize: Long): ByteArray {
        val totalTailNeeded = footerSize + POST_SCRIPT_SIZE
        val tail = if (prefetchedTail != null && prefetchedTail.length().toLong() >= totalTailNeeded) {
            prefetchedTail
        }
        else {
            dataSource.readTail(Math.toIntExact(totalTailNeeded))
        }
        val footerLength = Math.toIntExact(footerSize)
        return tail.getBytes(tail.length() - POST_SCRIPT_SIZE - footerLength, footerLength)
    }

    private fun mapColumns(
            mapper: DucklakeAddFilesNameMapper,
            fileMetadata: FileMetadata,
            allColumns: List<DucklakeColumn>,
            topLevelColumns: List<DucklakeColumn>): DucklakeAddFilesNameMapper.Result =
        try {
            mapper.map(fileMetadata.schema, allColumns, topLevelColumns)
        }
        catch (e: DucklakeAddFilesException) {
            throw TrinoException(INVALID_PROCEDURE_ARGUMENT, e.message, e)
        }

    private fun remapPartitionValuesToPartitionKeyIndex(
            byFieldId: Map<Int, String?>,
            activePartitionSpec: Optional<DucklakePartitionSpec>,
    ): Map<Int, String?> {
        if (byFieldId.isEmpty()) {
            return mapOf()
        }
        if (activePartitionSpec.isEmpty) {
            // Path looks partitioned but table isn't — upstream silently ignores;
            // mirror that to avoid breaking already-deployed warehouses where folks
            // happen to lay parquet under key=value/ without a partition spec.
            return mapOf()
        }
        val out: MutableMap<Int, String?> = linkedMapOf()
        for (field in activePartitionSpec.get().fields) {
            val fieldId = field.columnId.toInt()
            if (fieldId in byFieldId) {
                out[field.partitionKeyIndex] = byFieldId[fieldId]
            }
        }
        return out
    }

    /**
     * DuckLake requires one path-derived value for every field of the file's partition spec.
     * Registering a partition_id with missing values makes partition pruning undecidable and is a
     * catalog shape upstream rejects. Extra table-column hive keys are rejected too: silently
     * treating a non-partition path segment as an authoritative body-column replacement changes
     * data while recording no partition key for it.
     */
    private fun validatePartitionCoverage(
            filePath: String,
            activePartitionSpec: Optional<DucklakePartitionSpec>,
            valuesByFieldId: Map<Int, String?>,
            topLevelColumns: List<DucklakeColumn>,
            hivePartitioning: Boolean) {
        if (activePartitionSpec.isEmpty) {
            return
        }
        if (!hivePartitioning) {
            throw TrinoException(
                    INVALID_PROCEDURE_ARGUMENT,
                    "Cannot add file '$filePath' to a partitioned table without hive_partitioning => true; " +
                            "the path must provide every active identity partition value")
        }
        val spec = activePartitionSpec.get()
        val required = spec.fields.mapTo(linkedSetOf()) { it.columnId }
        val provided = valuesByFieldId.keys.mapTo(linkedSetOf()) { it.toLong() }
        if (provided == required) {
            return
        }
        val namesById = topLevelColumns.associate { it.columnId to it.columnName }
        val missing = (required - provided).map { namesById[it] ?: "field_id=$it" }
        val extra = (provided - required).map { namesById[it] ?: "field_id=$it" }
        throw TrinoException(
                INVALID_PROCEDURE_ARGUMENT,
                "Invalid hive partition values for file '$filePath': " +
                        "missing=${missing.ifEmpty { listOf("<none>") }}, " +
                        "extra=${extra.ifEmpty { listOf("<none>") }}; " +
                        "the path must provide exactly the active identity partition columns")
    }

    companion object {
        private const val FORMAT_PARQUET: String = "parquet"

        private fun aggregateRecordCount(thriftMetadata: org.apache.parquet.format.FileMetaData): Long =
            thriftMetadata.getNum_rows()

        // Leading 4-byte "PAR1" magic and trailing 8-byte post-script (4-byte LE FileMetaData length
        // + 4-byte magic). Mirrors Trino's MetadataReader.MAGIC / POST_SCRIPT_SIZE.
        private const val MAGIC_SIZE: Long = 4L
        private const val POST_SCRIPT_SIZE: Int = 8

        /**
         * Read the 4-byte little-endian Thrift FileMetaData length from the parquet
         * post-script at the end of an already-read file tail. The trailer layout per the
         * parquet spec:
         *
         * <pre>
         *   [ Thrift FileMetaData ][ 4 bytes LE footer length ][ 4 bytes "PAR1" magic ]
         * </pre>
         *
         * This value is what DuckLake stores in `ducklake_data_file.footer_size`
         * (matches the existing [FooterPrefetchingParquetDataSource] contract:
         * footer_size is the Thrift FileMetaData length only, excluding the 8-byte
         * post-script). The `tail` must be a genuine file-end slice — the post-script
         * is its last 8 bytes.
         *
         * Best-effort: any short slice, non-magic trailer, or parse error returns 0, in
         * which case the read path falls back to its default blind tail read. Correctness is
         * unaffected.
         */
        private fun footerLengthFromPostScript(tail: io.airlift.slice.Slice): Long {
            try {
                if (tail.length() < POST_SCRIPT_SIZE) {
                    return 0
                }
                val base = tail.length() - POST_SCRIPT_SIZE
                // Magic bytes at the last 4 bytes of the tail: encrypted parquet uses "PARE"
                // and the encrypted footer length sits in the same 4-byte LE slot, so we
                // accept either marker. Anything else means this isn't a valid trailer.
                val b4 = tail.getByte(base + 4)
                val b5 = tail.getByte(base + 5)
                val b6 = tail.getByte(base + 6)
                val b7 = tail.getByte(base + 7)
                val isParquetMagic = b4 == 'P'.code.toByte() && b5 == 'A'.code.toByte() && b6 == 'R'.code.toByte() &&
                        (b7 == '1'.code.toByte() || b7 == 'E'.code.toByte())
                if (!isParquetMagic) {
                    return 0
                }
                // Airlift Slice is little-endian by contract, so getInt is already LE.
                val footerLength = tail.getInt(base)
                return if (footerLength >= 0) footerLength.toLong() else 0
            }
            catch (_: RuntimeException) {
                return 0
            }
        }

        private fun extractStringArray(values: List<*>): List<String> {
            val out: MutableList<String> = ArrayList(values.size)
            for (value in values) {
                if (value == null) {
                    throw TrinoException(INVALID_PROCEDURE_ARGUMENT, "files must not contain NULL entries")
                }
                // Procedure runtime delivers VARCHAR array entries as Slice in some
                // Trino versions and String in others; tolerate both.
                if (value is io.airlift.slice.Slice) {
                    out.add(value.toStringUtf8())
                }
                else if (value is String) {
                    out.add(value)
                }
                else {
                    throw TrinoException(INVALID_PROCEDURE_ARGUMENT,
                            "files entry must be VARCHAR, got ${value.javaClass.name}")
                }
            }
            return out
        }

        private const val INT96_BYTES: Int = 12

        /**
         * Refuses Parquet files whose footer has malformed fixed-width statistics or mismatched
         * column chunk metadata before `add_files` commits any catalog state. Trino's Parquet
         * reader decodes row-group statistics eagerly via `BytesUtils`, which fails on short
         * bounds and silently truncates oversized bounds.
         */
        private fun validateFooterStatistics(
                thriftMetadata: org.apache.parquet.format.FileMetaData,
                parquetSchema: org.apache.parquet.schema.MessageType,
                dataEnd: Long,
                filePath: String,
                footerNanCounts: List<List<Long?>>?) {
            if (dataEnd < MAGIC_SIZE) {
                malformedFooter(
                        "Malformed parquet footer in '$filePath': invalid data region end=$dataEnd")
            }
            if (!thriftMetadata.isSetNum_rows() || thriftMetadata.getNum_rows() < 0) {
                malformedFooter(
                        "Malformed parquet footer in '$filePath': invalid file num_rows=${thriftMetadata.getNum_rows()}")
            }
            val descriptors = parquetSchema.columns
            var rowGroupRowsSum = 0L
            for ((rgIndex, rowGroup) in thriftMetadata.getRow_groups().orEmpty().withIndex()) {
                if (!rowGroup.isSetNum_rows() || rowGroup.getNum_rows() < 0) {
                    malformedFooter(
                            "Malformed parquet footer in '$filePath': row group $rgIndex has invalid " +
                                    "num_rows=${rowGroup.getNum_rows()}")
                }
                rowGroupRowsSum = try {
                    Math.addExact(rowGroupRowsSum, rowGroup.getNum_rows())
                }
                catch (_: ArithmeticException) {
                    malformedFooter("Malformed parquet footer in '$filePath': row-group num_rows sum overflows Long")
                }
                val columns = rowGroup.columns
                    ?: malformedFooter("Malformed parquet footer in '$filePath': row group $rgIndex is missing columns")
                if (columns.isEmpty()) {
                    malformedFooter("Malformed parquet footer in '$filePath': row group $rgIndex has no column chunks")
                }
                if (columns.size != descriptors.size) {
                    malformedFooter(
                            "Malformed parquet footer in '$filePath': row group $rgIndex has ${columns.size} " +
                                    "columns, expected ${descriptors.size}")
                }
                val rowGroupFilePath = columns.firstOrNull()?.getFile_path()
                for ((colIndex, chunk) in columns.withIndex()) {
                    val location = "in '$filePath' (row group $rgIndex column $colIndex)"
                    if (chunk.getFile_path() != rowGroupFilePath) {
                        malformedFooter(
                                "Malformed parquet footer $location: all column chunks of the same row group " +
                                        "must be in the same file (expected $rowGroupFilePath, got ${chunk.getFile_path()})")
                    }
                    if (chunk.isSetCrypto_metadata() || chunk.isSetEncrypted_column_metadata()) {
                        malformedFooter(
                                "Malformed parquet footer $location: encrypted column chunks are not supported " +
                                        "without a decryption context")
                    }
                    val meta = chunk.takeIf { it.isSetMeta_data() }?.meta_data
                        ?: malformedFooter("Malformed parquet footer $location: missing column chunk metadata")
                    validateColumnChunkOffsets(chunk, meta, rowGroup.getNum_rows(), dataEnd, location)
                    val decodedNanCount = footerNanCounts?.getOrNull(rgIndex)?.getOrNull(colIndex)
                    validateColumnChunkStats(descriptors[colIndex], meta, rowGroup.getNum_rows(), decodedNanCount, location)
                }
            }
            if (rowGroupRowsSum != thriftMetadata.getNum_rows()) {
                malformedFooter(
                        "Malformed parquet footer in '$filePath': num_rows=${thriftMetadata.getNum_rows()} " +
                                "does not match row-group sum $rowGroupRowsSum")
            }
        }

        private fun validateColumnChunkOffsets(
                chunk: org.apache.parquet.format.ColumnChunk,
                meta: org.apache.parquet.format.ColumnMetaData,
                rowGroupNumRows: Long,
                dataEnd: Long,
                location: String) {
            if (!meta.isSetNum_values() || meta.num_values < 0) {
                malformedFooter("Malformed parquet footer $location: invalid num_values=${meta.num_values}")
            }
            if (!meta.isSetTotal_uncompressed_size() || meta.total_uncompressed_size < 0) {
                malformedFooter(
                        "Malformed parquet footer $location: invalid total_uncompressed_size=${meta.total_uncompressed_size}")
            }
            if (!meta.isSetTotal_compressed_size() || meta.total_compressed_size < 0) {
                malformedFooter(
                        "Malformed parquet footer $location: invalid total_compressed_size=${meta.total_compressed_size}")
            }
            val compressedSize = meta.total_compressed_size
            if (rowGroupNumRows > 0 && compressedSize == 0L) {
                malformedFooter(
                        "Malformed parquet footer $location: non-empty row group ($rowGroupNumRows rows) has zero compressed size")
            }
            if (!meta.isSetData_page_offset() || meta.data_page_offset < 0) {
                malformedFooter("Malformed parquet footer $location: invalid data_page_offset=${meta.data_page_offset}")
            }
            val dataPageOffset = meta.data_page_offset
            val dictPageOffset = if (meta.isSetDictionary_page_offset()) meta.dictionary_page_offset else 0L
            if (dictPageOffset < 0) {
                malformedFooter("Malformed parquet footer $location: invalid dictionary_page_offset=$dictPageOffset")
            }
            if (dictPageOffset > 0 && dictPageOffset !in MAGIC_SIZE until dataEnd) {
                malformedFooter(
                        "Malformed parquet footer $location: dictionary_page_offset=$dictPageOffset out of range [$MAGIC_SIZE, $dataEnd)")
            }
            val isEmptyChunk = rowGroupNumRows == 0L && meta.num_values == 0L
            if (isEmptyChunk && dataPageOffset == 0L) {
                // PyArrow writes 0-row / 0-value dictionary-encoded chunks with data_page_offset = 0,
                // dictionary_page_offset >= 4, and total_compressed_size covering the dictionary page.
                if (dictPageOffset > 0L) {
                    validateBoundedRange(dictPageOffset, compressedSize, dataEnd, "dictionary_page", location)
                }
                else if (compressedSize > 0L) {
                    malformedFooter(
                            "Malformed parquet footer $location: empty chunk has $compressedSize bytes " +
                                    "with zero data_page_offset and dictionary_page_offset")
                }
            }
            else {
                val hasChunkBytes = !isEmptyChunk || compressedSize > 0L
                if (hasChunkBytes && dataPageOffset !in MAGIC_SIZE until dataEnd) {
                    malformedFooter(
                            "Malformed parquet footer $location: data_page_offset=$dataPageOffset out of range [$MAGIC_SIZE, $dataEnd)")
                }
                if (!hasChunkBytes && dataPageOffset > dataEnd) {
                    malformedFooter(
                            "Malformed parquet footer $location: data_page_offset=$dataPageOffset exceeds data region end=$dataEnd")
                }
                val startingPos = if (dictPageOffset > 0 && dictPageOffset < dataPageOffset) dictPageOffset else dataPageOffset
                val chunkEnd = try {
                    Math.addExact(startingPos, compressedSize)
                }
                catch (_: ArithmeticException) {
                    malformedFooter("Malformed parquet footer $location: chunk range overflows Long")
                }
                if (chunkEnd > dataEnd) {
                    malformedFooter(
                            "Malformed parquet footer $location: chunk range [$startingPos, $chunkEnd) exceeds data region end=$dataEnd")
                }
                if (hasChunkBytes && dataPageOffset >= chunkEnd) {
                    malformedFooter(
                            "Malformed parquet footer $location: data_page_offset=$dataPageOffset falls outside chunk range [$startingPos, $chunkEnd)")
                }
            }
            validateOptionalChunkRanges(chunk, meta, dataEnd, location)
        }

        private fun validateOptionalChunkRanges(
                chunk: org.apache.parquet.format.ColumnChunk,
                meta: org.apache.parquet.format.ColumnMetaData,
                dataEnd: Long,
                location: String) {
            if (meta.isSetIndex_page_offset()) {
                val offset = meta.index_page_offset
                if (offset < 0) {
                    malformedFooter("Malformed parquet footer $location: invalid index_page_offset=$offset")
                }
                if (offset > 0 && offset !in MAGIC_SIZE until dataEnd) {
                    malformedFooter(
                            "Malformed parquet footer $location: index_page_offset=$offset out of range [$MAGIC_SIZE, $dataEnd)")
                }
            }
            if (meta.isSetBloom_filter_length() && meta.bloom_filter_length < 0) {
                malformedFooter(
                        "Malformed parquet footer $location: invalid bloom_filter_length=${meta.bloom_filter_length}")
            }
            if (meta.isSetBloom_filter_offset()) {
                val offset = meta.bloom_filter_offset
                if (offset < 0) {
                    malformedFooter("Malformed parquet footer $location: invalid bloom_filter_offset=$offset")
                }
                if (offset > 0) {
                    val length = if (meta.isSetBloom_filter_length()) meta.bloom_filter_length.toLong() else 0L
                    validateBoundedRange(offset, length, dataEnd, "bloom_filter", location)
                }
            }
            if (chunk.isSetColumn_index_length() && chunk.column_index_length < 0) {
                malformedFooter(
                        "Malformed parquet footer $location: invalid column_index_length=${chunk.column_index_length}")
            }
            if (chunk.isSetColumn_index_offset()) {
                val length = if (chunk.isSetColumn_index_length()) chunk.column_index_length.toLong() else 0L
                validateBoundedRange(chunk.column_index_offset, length, dataEnd, "column_index", location)
            }
            if (chunk.isSetOffset_index_length() && chunk.offset_index_length < 0) {
                malformedFooter(
                        "Malformed parquet footer $location: invalid offset_index_length=${chunk.offset_index_length}")
            }
            if (chunk.isSetOffset_index_offset()) {
                val length = if (chunk.isSetOffset_index_length()) chunk.offset_index_length.toLong() else 0L
                validateBoundedRange(chunk.offset_index_offset, length, dataEnd, "offset_index", location)
            }
        }

        private fun validateBoundedRange(
                offset: Long,
                length: Long,
                dataEnd: Long,
                label: String,
                location: String) {
            if (offset < MAGIC_SIZE || offset >= dataEnd) {
                malformedFooter(
                        "Malformed parquet footer $location: ${label}_offset=$offset out of range [$MAGIC_SIZE, $dataEnd)")
            }
            val rangeEnd = try {
                Math.addExact(offset, length)
            }
            catch (_: ArithmeticException) {
                malformedFooter("Malformed parquet footer $location: $label range overflows Long")
            }
            if (rangeEnd > dataEnd) {
                malformedFooter(
                        "Malformed parquet footer $location: $label range [$offset, $rangeEnd) exceeds data region end=$dataEnd")
            }
        }

        private fun validateColumnChunkStats(
                descriptor: org.apache.parquet.column.ColumnDescriptor,
                meta: org.apache.parquet.format.ColumnMetaData,
                rowGroupNumRows: Long,
                decodedNanCount: Long?,
                location: String) {
            val leaf = descriptor.primitiveType
            val actualPath = if (meta.isSetPath_in_schema()) meta.path_in_schema else null
            if (!pathsMatch(descriptor.path, actualPath)) {
                malformedFooter(
                        "Malformed parquet footer $location: chunk path $actualPath, " +
                                "expected ${descriptor.path.toList()}")
            }
            if (descriptor.maxRepetitionLevel == 0 && meta.num_values != rowGroupNumRows) {
                malformedFooter(
                        "Malformed parquet footer $location: non-repeated column has num_values=${meta.num_values}, " +
                                "expected row group num_rows=$rowGroupNumRows")
            }
            val expectedPhysical = DucklakeStatsExtractor.physicalType(leaf)
            if (meta.isSetType() && expectedPhysical != null && meta.getType() != expectedPhysical) {
                malformedFooter("Malformed parquet footer $location: chunk type ${meta.getType()}, expected $expectedPhysical")
            }
            if (!meta.isSetStatistics()) {
                return
            }
            val stats = meta.statistics
            if (stats.isSetNull_count() && (stats.null_count < 0 || stats.null_count > meta.num_values)) {
                malformedFooter(
                        "Malformed parquet statistics $location: invalid null_count=${stats.null_count} " +
                                "for num_values=${meta.num_values}")
            }
            if (stats.isSetNull_count() && descriptor.maxDefinitionLevel == 0 && stats.null_count > 0) {
                malformedFooter(
                        "Malformed parquet statistics $location: required column has non-zero " +
                                "null_count=${stats.null_count}")
            }
            val nanCount = DucklakeTrinoApi.parquetStatNanCount(stats) ?: decodedNanCount
            val maxNanCount = if (stats.isSetNull_count()) meta.num_values - stats.null_count else meta.num_values
            if (nanCount != null && (nanCount < 0 || nanCount > maxNanCount)) {
                malformedFooter(
                        "Malformed parquet statistics $location: invalid nan_count=$nanCount " +
                                "for non-null values=$maxNanCount (num_values=${meta.num_values})")
            }
            if (stats.isSetNull_count() && stats.null_count == meta.num_values &&
                    DucklakeStatsExtractor.hasAnyStatBounds(stats)) {
                malformedFooter(
                        "Malformed parquet statistics $location: all-null chunk " +
                                "(null_count=${stats.null_count}, num_values=${meta.num_values}) " +
                                "must not carry min/max bounds")
            }
            val expectedWidth = expectedFixedStatWidth(leaf) ?: return
            if (stats.isSetMin_value()) {
                checkStatWidth(stats.getMin_value(), "min_value", expectedWidth, location)
            }
            if (stats.isSetMax_value()) {
                checkStatWidth(stats.getMax_value(), "max_value", expectedWidth, location)
            }
            if (stats.isSetMin()) {
                checkStatWidth(stats.getMin(), "min", expectedWidth, location)
            }
            if (stats.isSetMax()) {
                checkStatWidth(stats.getMax(), "max", expectedWidth, location)
            }
        }

        private fun pathsMatch(expectedPath: Array<String>, actualPath: List<String>?): Boolean {
            if (actualPath == null || actualPath.size != expectedPath.size) {
                return false
            }
            // Match Trino ParquetMetadata.getPath / readParquetSchema normalization (Locale.ENGLISH lowercase).
            return actualPath.indices.all { actualPath[it].lowercase(Locale.ENGLISH) == expectedPath[it] }
        }

        private fun checkStatWidth(bytes: ByteArray?, fieldName: String, expectedWidth: Int, location: String) {
            val actualWidth = bytes?.size ?: 0
            if (actualWidth != expectedWidth) {
                malformedFooter(
                        "Malformed parquet statistics $location: $fieldName has $actualWidth bytes, " +
                                "expected $expectedWidth")
            }
        }

        private fun expectedFixedStatWidth(leaf: org.apache.parquet.schema.PrimitiveType): Int? =
            when (leaf.primitiveTypeName) {
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BOOLEAN -> 1
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32 -> Int.SIZE_BYTES
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64 -> Long.SIZE_BYTES
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT96 -> INT96_BYTES
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT -> Float.SIZE_BYTES
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.DOUBLE -> Double.SIZE_BYTES
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY,
                org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY -> null
            }

        private fun malformedFooter(message: String): Nothing =
            throw TrinoException(INVALID_PROCEDURE_ARGUMENT, message)
    }
}
