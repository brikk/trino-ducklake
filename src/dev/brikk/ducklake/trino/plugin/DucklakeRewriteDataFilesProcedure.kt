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
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.DucklakePartitionField
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.PartialMergedFile
import dev.brikk.ducklake.trino.plugin.DucklakeRewritePartitionMetadataResolver.CoarsePartitionGroup
import dev.brikk.ducklake.trino.plugin.DucklakeRewritePartitionMetadataResolver.PartitionGroup
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.authorizedSystemProcedure
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkNoColumnMasks
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkNoRowFilters
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkTableRewrite
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkTableUpdateColumns
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.columnSchemasForMaskCheck
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.normalizeTableTarget
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.requireArg
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.requireDistinctNormalizedColumnNames
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.resolveTable
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.translatingCatalogExceptions
import io.airlift.log.Logger
import io.airlift.slice.Slices.utf8Slice
import io.airlift.units.DataSize
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.spi.NodeVersion
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ColumnHandle
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorPageSource
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.ConnectorSplit
import io.trino.spi.connector.ConnectorSplitSource
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.DynamicFilter
import io.trino.spi.connector.DynamicFilterSnapshot
import io.trino.spi.procedure.Procedure
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.Type
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.VarcharType.VARCHAR
import org.apache.parquet.format.CompressionCodec
import java.util.Optional
import java.util.UUID

/**
 * Implements `CALL <catalog>.system.rewrite_data_files(schema_name, table_name,
 * file_size_threshold => '100MB', target_file_size => '512MB', reclaim_sources_immediately =>
 * false)` — the compaction writer (see dev-docs/DESIGN-maintenance.md). It reads the live rows of a
 * table's small data files through the connector's **real read path** (so positional/parquet/puffin
 * delete files, `partial_max` snapshot filtering, and schema evolution all apply) and rewrites them
 * into fewer, larger Parquet files.
 *
 * Surface:
 *   - **Partitioned tables**: sources are grouped by partition (a file's `partition_id`, its stored
 *     partition values, and whether that metadata is still valid under the active spec and current
 *     column versions); each group is compacted independently. Current-era groups inherit their
 *     `partition_id` and stored partition values so partition pruning still works. Groups whose
 *     sources predate a partition column's current catalog version or come from a retired spec emit
 *     unpartitioned metadata (`partition_id = null`, empty values) so stale partition text is never
 *     trusted under a newer column version (all columns and fresh stats are written into the
 *     Parquet body by [ParquetFileWriter]). A partition with fewer than two compactable files is
 *     left alone.
 *   - **Size-bounded output**: within a group the merged rows roll over to a new file once
 *     `target_file_size` is reached, so compaction never produces one unbounded file.
 *   - **`reclaim_sources_immediately`**: when true, emit PARTIAL (merge_adjacent) files — each row
 *     tagged with its source file's begin_snapshot via `_ducklake_internal_snapshot_id`, back-dated
 *     so the merged file serves time-travel on its own, and the sources are deleted + scheduled NOW.
 *     Partial mode requires non-partial sources (already-`partial_max` files are skipped). When
 *     false (default), the non-partial / Iceberg-style shape: sources are end-snapshotted and stay
 *     readable for time-travel until `expire_snapshots` reclaims them; already-partial sources may
 *     be folded in too.
 *
 * Source candidates are the **parquet** data files smaller than `file_size_threshold`. Concurrency:
 * a commit that modifies a source between the read and the commit aborts the rewrite non-retryably
 * (see the catalog primitives).
 */
class DucklakeRewriteDataFilesProcedure @Inject constructor(
        private val catalog: DucklakeCatalog,
        private val fileSystemFactory: DucklakeFileSystemFactory,
        private val typeConverter: DucklakeTypeConverter,
        private val pathResolver: DucklakePathResolver,
        private val splitManager: DucklakeSplitManager,
        private val pageSourceProviderFactory: DucklakePageSourceProviderFactory,
        nodeVersion: NodeVersion,
) : Provider<Procedure> {
    private val trinoVersion: String = nodeVersion.toString()
    private val writerOptions: ParquetWriterOptions = ParquetWriterOptions.builder().build()
    internal val discoveryCursors = DucklakeRewriteDiscoveryCursors()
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

    override fun get(): Procedure =
        authorizedSystemProcedure(
                "rewrite_data_files",
                listOf(
                        Procedure.Argument("SCHEMA_NAME", VARCHAR),
                        Procedure.Argument("TABLE_NAME", VARCHAR),
                        Procedure.Argument("FILE_SIZE_THRESHOLD", VARCHAR, false, utf8Slice("100MB")),
                        Procedure.Argument("TARGET_FILE_SIZE", VARCHAR, false, utf8Slice("512MB")),
                        Procedure.Argument("RECLAIM_SOURCES_IMMEDIATELY", BOOLEAN, false, false),
                        // Caps SOURCE FILES consumed per invocation (0 = unlimited) so a
                        // large table doesn't rewrite everything in one commit — mirrors
                        // upstream's max_compacted_files (ducklake main 8b8e0491).
                        Procedure.Argument("MAX_COMPACTED_FILES", BIGINT, false, 0L)),
                this,
                "rewriteDataFiles",
                String::class.java,
                String::class.java,
                String::class.java,
                String::class.java,
                java.lang.Boolean.TYPE,
                java.lang.Long.TYPE)

    @Suppress("unused") // invoked via MethodHandle
    fun rewriteDataFiles(
            session: ConnectorSession,
            accessControl: ConnectorAccessControl,
            schemaName: String?,
            tableName: String?,
            fileSizeThreshold: String?,
            targetFileSize: String?,
            reclaimSourcesImmediately: Boolean,
            maxCompactedFiles: Long) {
        val schemaArg = requireArg(schemaName, "schema_name")
        val tableArg = requireArg(tableName, "table_name")
        val targetRef = normalizeTableTarget(schemaArg, tableArg)
        checkTableRewrite(accessControl, targetRef)
        checkNoRowFilters(accessControl, targetRef)
        val threshold: Long = parseDataSize(fileSizeThreshold, "file_size_threshold", "100MB")
        val targetSize: Long = parseDataSize(targetFileSize, "target_file_size", "512MB")

        val plan = catalog.queryReadSession(session.queryId) {
            DucklakeEncryptedCatalogGuard.requireUnencrypted(catalog)
            val snapshotId = catalog.currentSnapshotId
            val (schema, table) = resolveTable(catalog, schemaArg, tableArg, snapshotId)
            val tableId = table.tableId

            // Authorize every current top-level column and fail closed on column masks before
            // querying data files, deletes, splits, or filesystem payloads.
            val rawAllColumns: List<DucklakeColumn> = catalog.getAllColumnsWithParentage(tableId, snapshotId)
            val rawTopLevelColumns: List<DucklakeColumn> = rawAllColumns.filter { it.parentColumn == null }
            requireDistinctNormalizedColumnNames(rawTopLevelColumns, targetRef)
            checkTableUpdateColumns(
                    accessControl,
                    targetRef,
                    rawTopLevelColumns.mapTo(mutableSetOf()) { it.columnName })
            checkNoColumnMasks(
                    accessControl,
                    targetRef,
                    columnSchemasForMaskCheck(rawTopLevelColumns, rawAllColumns, typeConverter))

            val tableDataPath: String = pathResolver.resolveTableDataPath(schema, table)

            // Upstream merge_adjacent refuses partial/back-dated rewrites of sources carrying any
            // deletion state. Physically dropping tombstoned rows and back-dating that result makes
            // those rows disappear from snapshots where they were still live. Ordinary (non-partial)
            // rewrite is safe because sources remain available to older snapshots.
            val filesWithInlinedDeletes = filesWithInlinedDeletes(tableId, snapshotId, reclaimSourcesImmediately)
            val candidates: List<DucklakeDataFile> = selectCandidates(
                    catalog.getDataFiles(tableId, snapshotId),
                    threshold,
                    reclaimSourcesImmediately,
                    filesWithInlinedDeletes)
            if (candidates.size < 2) {
                log.info("rewrite_data_files: %s.%s has %d compactable file(s) below %d bytes — nothing to compact",
                        schemaArg, tableArg, candidates.size, threshold)
                return@queryReadSession null
            }
            // A basename is not an identity: add_files/hive layouts can register
            // `region=US/data.parquet` and `region=EU/data.parquet`. Key by the same resolved path the
            // split carries, or one candidate overwrites the other and the rewrite retires only one
            // source while writing both files' rows.
            val candidatesByPath: Map<String, DucklakeDataFile> = candidates.associateBy { file ->
                pathResolver.resolveFilePath(file.path, file.pathIsRelative, tableDataPath)
            }

            val (topLevelColumns, allCatalogColumns) = DucklakeTableColumns.fromAllColumns(
                    rawAllColumns, catalog::chargePlanningText)
            val columnHandles: List<DucklakeColumnHandle> = topLevelColumns.map { col ->
                DucklakeColumnHandle(
                        col.columnId,
                        col.columnName,
                        typeConverter.toTrinoType(col, allCatalogColumns),
                        col.nullsAllowed,
                        col.initialDefault,
                        catalogColumnType = DucklakeColumnHandle.catalogTypeMetadata(col.columnType))
            }
            val columnTypes: List<Type> = columnHandles.map { it.columnType }
            val activeSpecsById: Map<Long, DucklakePartitionSpec> =
                    catalog.getPartitionSpecs(tableId, snapshotId).associateBy { it.partitionId }
            val partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>> =
                    if (activeSpecsById.isEmpty() && candidates.none { it.partitionId != null }) emptyMap()
                    else catalog.getFilePartitionValues(tableId, snapshotId)

            val tableHandle = DucklakeTableHandle(schemaArg, tableArg, tableId, snapshotId)
            val matchedSplits: List<DucklakeSplit> = collectCandidateSplits(session, tableHandle, candidatesByPath.keys)
            // Group splits by coarse partition first and apply max_compacted_files + per-call
            // discovery budget lazily so historical column/spec lookups stay strictly bounded and
            // resumable across repeated invocations.
            val selection: SelectionResult = selectCappedGroups(
                    tableId,
                    matchedSplits,
                    candidatesByPath,
                    partitionValuesByFile,
                    activeSpecsById,
                    topLevelColumns,
                    columnHandles,
                    maxCompactedFiles)
            val groups: Map<PartitionGroup, List<DucklakeSplit>> = selection.groups
            if (groups.isEmpty()) {
                selection.cursorSnapshot?.let { discoveryCursors.advanceIfUnchanged(tableId, it, selection.nextCursor) }
                if (selection.discoveryBudget.discoveryExhausted) {
                    log.info("rewrite_data_files: %s.%s paused untrusted era discovery at per-call budget " +
                            "(%d probes, %d historical queries); call again to resume",
                            schemaArg, tableArg, selection.discoveryBudget.untrustedProbesUsed,
                            selection.discoveryBudget.historicalQueriesUsed)
                }
                else {
                    log.info("rewrite_data_files: %s.%s — no partition has >= 2 compactable files; nothing to compact",
                            schemaArg, tableArg)
                }
                return@queryReadSession null
            }
            if (reclaimSourcesImmediately) {
                validatePartialRewriteSchemaCompatibility(
                        tableId, snapshotId, groups, allCatalogColumns,
                        candidatesByPath, eraDiscoveryBudgetFor(maxCompactedFiles))
            }

            RewritePlan(
                    snapshotId,
                    tableId,
                    tableHandle,
                    tableDataPath,
                    candidatesByPath,
                    allCatalogColumns,
                    topLevelColumns.associateBy { it.columnId },
                    activeSpecsById,
                    columnHandles,
                    columnTypes,
                    selection)
        } ?: return

        val fileSystem: TrinoFileSystem = fileSystemFactory.create(session)
        val pageSourceProvider: DucklakePageSourceProvider = pageSourceProviderFactory.createPageSourceProvider()
        val outputs = mutableListOf<MergedOutput>()
        val sourceIds = mutableSetOf<Long>()
        for ((group, splits) in plan.selection.groups) {
            outputs += GroupWriter(fileSystem, plan.tableDataPath, plan.tableHandle, plan.columnHandles,
                    plan.allCatalogColumns, plan.topLevelById, plan.activeSpecsById, plan.columnTypes,
                    reclaimSourcesImmediately, targetSize, group)
                    .write(session, pageSourceProvider, splits)
            sourceIds += splits.mapNotNull { plan.candidatesByPath[it.dataFilePath]?.dataFileId }
        }

        val nonEmpty = outputs.filter { it.fragment.recordCount > 0L }
        if (nonEmpty.isEmpty()) {
            plan.selection.cursorSnapshot?.let { discoveryCursors.advanceIfUnchanged(plan.tableId, it, plan.selection.nextCursor) }
            log.info("rewrite_data_files: %s.%s merged to 0 live rows — skipping (no file written)", schemaArg, tableArg)
            return
        }
        commitRewrite(plan.tableId, sourceIds, nonEmpty, plan.snapshotId, reclaimSourcesImmediately, schemaArg, tableArg)
        discoveryCursors.updateAfterCompaction(plan.tableId, plan.selection.nextCursor)
    }

    private fun filesWithInlinedDeletes(tableId: Long, snapshotId: Long, partial: Boolean): Set<Long> =
        if (partial) {
            catalog.getInlinedFileDeletesBetween(tableId, 0L, snapshotId)
                    .mapTo(mutableSetOf()) { it.dataFileId }
        }
        else {
            emptySet()
        }

    private data class RewritePlan(
            val snapshotId: Long,
            val tableId: Long,
            val tableHandle: DucklakeTableHandle,
            val tableDataPath: String,
            val candidatesByPath: Map<String, DucklakeDataFile>,
            val allCatalogColumns: List<DucklakeColumn>,
            val topLevelById: Map<Long, DucklakeColumn>,
            val activeSpecsById: Map<Long, DucklakePartitionSpec>,
            val columnHandles: List<DucklakeColumnHandle>,
            val columnTypes: List<Type>,
            val selection: SelectionResult)

    private data class SelectionResult(
            val groups: Map<PartitionGroup, List<DucklakeSplit>>,
            val discoveryBudget: EraDiscoveryBudget,
            val cursorSnapshot: DucklakeRewriteDiscoveryCursors.CursorSnapshot?,
            val nextCursor: DucklakeRewriteDiscoveryCursors.DiscoveryCursor?)

    private data class UntrustedGroupOutcome(
            val remainingBudget: Long,
            val resumeCursor: DucklakeRewriteDiscoveryCursors.DiscoveryCursor?)

    /**
     * Groups candidate splits by partition and enforces [maxFiles] (0 or negative = unlimited)
     * BEFORE querying historical column/spec eras. Coarse groups (active spec + stored partition
     * values + metadata validity) are built in-memory with zero extra catalog queries, ordered
     * deterministically by smallest member path, and consumed until the budget is exhausted.
     * Untrusted partitioned coarse groups are sorted by `(beginSnapshot, dataFilePath)` so files
     * in each column era stay contiguous, refined lazily in O(1) per split under a strict per-call
     * [EraDiscoveryBudget], and resumed across repeated calls via [discoveryCursors].
     */
    private fun selectCappedGroups(
            tableId: Long,
            matchedSplits: List<DucklakeSplit>,
            candidatesByPath: Map<String, DucklakeDataFile>,
            partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>>,
            activeSpecsById: Map<Long, DucklakePartitionSpec>,
            topLevelColumns: List<DucklakeColumn>,
            columnHandles: List<DucklakeColumnHandle>,
            maxFiles: Long): SelectionResult {
        val discoveryBudget = eraDiscoveryBudgetFor(maxFiles)
        val topLevelById: Map<Long, DucklakeColumn> = topLevelColumns.associateBy { it.columnId }
        val columnHandlesById: Map<Long, DucklakeColumnHandle> = columnHandles.associateBy { it.columnId }
        val coarseGroups: Map<CoarsePartitionGroup, List<DucklakeSplit>> = matchedSplits
                .groupBy { split ->
                    DucklakeRewritePartitionMetadataResolver.coarsePartitionGroupOf(
                            split, candidatesByPath[split.dataFilePath], partitionValuesByFile,
                            activeSpecsById, topLevelById, columnHandlesById)
                }
                .filterValues { it.size >= 2 }
        val hasUntrustedCoarse = coarseGroups.keys.any { !it.preservePartitionMetadata && it.sourcePartitionId != null }
        val cursorSnapshot = if (hasUntrustedCoarse || discoveryCursors.peek(tableId) != null) {
            discoveryCursors.beginScan(tableId)
        }
        else {
            null
        }
        if (coarseGroups.isEmpty()) {
            return SelectionResult(emptyMap(), discoveryBudget, cursorSnapshot, nextCursor = null)
        }

        val orderedCoarse = coarseGroups.entries.sortedBy { entry -> entry.value.minOf { it.dataFilePath } }
        val startIndex = findResumeStartIndex(orderedCoarse, cursorSnapshot?.cursor)
        val effectiveCursor = if (startIndex >= 0) cursorSnapshot?.cursor else null
        val resumeStart = if (startIndex >= 0) startIndex else 0
        val scanOrder = resumeStart until orderedCoarse.size

        val capped = LinkedHashMap<PartitionGroup, List<DucklakeSplit>>()
        var budget = if (maxFiles > 0L) maxFiles else Long.MAX_VALUE
        val eraResolver = LazyEraResolver(tableId, activeSpecsById, topLevelColumns, discoveryBudget)
        var nextCursor: DucklakeRewriteDiscoveryCursors.DiscoveryCursor? = null

        for (index in scanOrder) {
            if (budget < 2L) {
                break
            }
            val (coarse, rawSplits) = orderedCoarse[index]
            if (coarse.preservePartitionMetadata || coarse.sourcePartitionId == null) {
                val sortedSplits = rawSplits.sortedBy { it.dataFilePath }
                val take = minOf(budget, sortedSplits.size.toLong()).toInt()
                val group = PartitionGroup(
                        coarse.sourcePartitionId, coarse.sourcePartitionValues, coarse.preservePartitionMetadata, null)
                capped[group] = if (take == sortedSplits.size) sortedSplits else sortedSplits.take(take)
                budget -= take
            }
            else if (!discoveryBudget.discoveryExhausted) {
                val skipThrough = if (index == startIndex) effectiveCursor else null
                val outcome = selectUntrustedCoarseGroup(
                        coarse, rawSplits, skipThrough, candidatesByPath, eraResolver, discoveryBudget, budget, capped)
                budget = outcome.remainingBudget
                if (outcome.resumeCursor != null) {
                    nextCursor = outcome.resumeCursor
                }
            }
        }
        return SelectionResult(capped, discoveryBudget, cursorSnapshot, nextCursor)
    }

    private fun findResumeStartIndex(
            orderedCoarse: List<Map.Entry<CoarsePartitionGroup, List<DucklakeSplit>>>,
            cursor: DucklakeRewriteDiscoveryCursors.DiscoveryCursor?): Int {
        if (cursor == null) {
            return -1
        }
        return orderedCoarse.indexOfFirst { (coarse, _) ->
            !coarse.preservePartitionMetadata &&
                coarse.sourcePartitionId == cursor.sourcePartitionId &&
                coarse.sourcePartitionValues == cursor.sourcePartitionValues
        }
    }

    private fun selectUntrustedCoarseGroup(
            coarse: CoarsePartitionGroup,
            rawSplits: List<DucklakeSplit>,
            skipThrough: DucklakeRewriteDiscoveryCursors.DiscoveryCursor?,
            candidatesByPath: Map<String, DucklakeDataFile>,
            eraResolver: LazyEraResolver,
            discoveryBudget: EraDiscoveryBudget,
            initialBudget: Long,
            out: MutableMap<PartitionGroup, List<DucklakeSplit>>): UntrustedGroupOutcome {
        val sortedSplits = rawSplits.sortedWith(compareBy<DucklakeSplit>({ it.beginSnapshot }, { it.dataFilePath }))
        val scan = scanUntrustedSplits(
                sortedSplits, skipThrough, candidatesByPath, eraResolver, discoveryBudget, initialBudget)
        var budget = initialBudget
        for (eraKey in scan.admittedEras) {
            val eraSplits = scan.byEra.getValue(eraKey)
            if (eraSplits.size >= 2 && budget >= 2L) {
                val take = minOf(budget, eraSplits.size.toLong()).toInt()
                val group = PartitionGroup(
                        coarse.sourcePartitionId, coarse.sourcePartitionValues, preservePartitionMetadata = false, eraKey)
                out[group] = if (take == eraSplits.size) eraSplits else eraSplits.take(take)
                budget -= take
            }
        }
        val resumeCursor = computeResumeCursor(coarse, scan, discoveryBudget)
        return UntrustedGroupOutcome(budget, resumeCursor)
    }

    private class UntrustedScanState(
            val byEra: LinkedHashMap<DucklakeRewriteDiscoveryCursors.SourceEraKey, MutableList<DucklakeSplit>>,
            val eraEndSnapshots: HashMap<DucklakeRewriteDiscoveryCursors.SourceEraKey, Long?>,
            val admittedEras: LinkedHashSet<DucklakeRewriteDiscoveryCursors.SourceEraKey>,
            val stoppedOnQueryBudget: Boolean,
            val stoppedOnProbeBudget: Boolean,
            val stoppedWithRemainingFiles: Boolean,
            val lastResolvedSplit: DucklakeSplit?,
            val nextUnprocessedSplit: DucklakeSplit?,
            val resumedFromCursor: DucklakeRewriteDiscoveryCursors.DiscoveryCursor?)

    private fun scanUntrustedSplits(
            sortedSplits: List<DucklakeSplit>,
            skipThrough: DucklakeRewriteDiscoveryCursors.DiscoveryCursor?,
            candidatesByPath: Map<String, DucklakeDataFile>,
            eraResolver: LazyEraResolver,
            discoveryBudget: EraDiscoveryBudget,
            initialBudget: Long): UntrustedScanState {
        val byEra = LinkedHashMap<DucklakeRewriteDiscoveryCursors.SourceEraKey, MutableList<DucklakeSplit>>()
        val eraEndSnapshots = HashMap<DucklakeRewriteDiscoveryCursors.SourceEraKey, Long?>()
        val admittedEras = LinkedHashSet<DucklakeRewriteDiscoveryCursors.SourceEraKey>()
        val splitsToScan = if (skipThrough == null) {
            sortedSplits
        }
        else {
            seedPendingUnmatchedEras(sortedSplits, skipThrough, byEra, eraEndSnapshots)
            sortedSplits.filter { isAfterCursor(it, skipThrough) }
        }

        var remainingBudget = initialBudget
        var lastResolvedSplit: DucklakeSplit? = null
        var stoppedOnQueryBudget = false
        var stoppedOnProbeBudget = false
        var stoppedForOddRemainingBudget = false

        var nextIndex = 0
        while (nextIndex < splitsToScan.size && remainingBudget > 0L && !stoppedForOddRemainingBudget) {
            if (discoveryBudget.discoveryExhausted) {
                break
            }
            if (!discoveryBudget.tryConsumeProbe()) {
                stoppedOnProbeBudget = true
            }
            else {
                val split = splitsToScan[nextIndex]
                val file = candidatesByPath[split.dataFilePath]
                val resolved = file?.let { eraResolver.tryResolveEra(it) }
                if (file != null && resolved == null) {
                    stoppedOnQueryBudget = true
                }
                else if (resolved != null) {
                    val eraKey = resolved.eraKey
                    if (remainingBudget < 2L && eraKey !in admittedEras) {
                        stoppedForOddRemainingBudget = true
                    }
                    else {
                        lastResolvedSplit = split
                        eraEndSnapshots.putIfAbsent(eraKey, resolved.endSnapshot)
                        remainingBudget = recordEraSplit(eraKey, split, byEra, admittedEras, remainingBudget)
                        nextIndex++
                    }
                }
                else {
                    nextIndex++
                }
            }
        }
        val nextUnprocessedSplit = splitsToScan.getOrNull(nextIndex)
        val stoppedWithRemainingFiles = nextUnprocessedSplit != null &&
                (stoppedForOddRemainingBudget || remainingBudget == 0L)
        return UntrustedScanState(
                byEra, eraEndSnapshots, admittedEras, stoppedOnQueryBudget, stoppedOnProbeBudget,
                stoppedWithRemainingFiles, lastResolvedSplit, nextUnprocessedSplit, skipThrough)
    }

    /**
     * Rehydrates carried pending unmatched singleton eras from [skipThrough] against the current
     * snapshot's [sortedSplits]. Splits that were deleted, compacted, or are not strictly before
     * the cursor boundary are ignored so stale state can never be admitted or duplicated.
     */
    private fun seedPendingUnmatchedEras(
            sortedSplits: List<DucklakeSplit>,
            skipThrough: DucklakeRewriteDiscoveryCursors.DiscoveryCursor,
            byEra: MutableMap<DucklakeRewriteDiscoveryCursors.SourceEraKey, MutableList<DucklakeSplit>>,
            eraEndSnapshots: MutableMap<DucklakeRewriteDiscoveryCursors.SourceEraKey, Long?>) {
        if (skipThrough.pendingUnmatchedByEra.isEmpty()) {
            return
        }
        val splitsByPath = sortedSplits.associateBy { it.dataFilePath }
        for ((eraKey, pendingEra) in skipThrough.pendingUnmatchedByEra) {
            val pendingSplit = splitsByPath[pendingEra.dataFilePath]
            if (pendingSplit != null && !isAfterCursor(pendingSplit, skipThrough)) {
                byEra[eraKey] = mutableListOf(pendingSplit)
                eraEndSnapshots[eraKey] = pendingEra.endSnapshot
            }
        }
    }

    private fun recordEraSplit(
            eraKey: DucklakeRewriteDiscoveryCursors.SourceEraKey,
            split: DucklakeSplit,
            byEra: MutableMap<DucklakeRewriteDiscoveryCursors.SourceEraKey, MutableList<DucklakeSplit>>,
            admittedEras: MutableSet<DucklakeRewriteDiscoveryCursors.SourceEraKey>,
            remainingBudget: Long): Long {
        val eraSplits = byEra.getOrPut(eraKey) { mutableListOf() }
        eraSplits.add(split)
        if (eraSplits.size == 2 && remainingBudget >= 2L) {
            admittedEras.add(eraKey)
            return remainingBudget - 2L
        }
        if (eraSplits.size > 2 && eraKey in admittedEras && remainingBudget >= 1L) {
            return remainingBudget - 1L
        }
        return remainingBudget
    }

    private fun isAfterCursor(
            split: DucklakeSplit,
            cursor: DucklakeRewriteDiscoveryCursors.DiscoveryCursor): Boolean =
        split.beginSnapshot > cursor.resumeAfterBeginSnapshot ||
            (split.beginSnapshot == cursor.resumeAfterBeginSnapshot && split.dataFilePath > cursor.resumeAfterPath)

    /**
     * Computes the resume cursor when untrusted discovery stops before reaching the end of [coarse].
     * Resumes strictly after [UntrustedScanState.lastResolvedSplit] (the next unprocessed file) and
     * carries all live unmatched singleton era membership across the cutoff up to
     * [EraDiscoveryBudget.maxPendingEras]. Never silently evicts a live unmatched era: if live
     * pending eras overflow the bounded cap, throws `TrinoException(NOT_SUPPORTED)` without
     * committing or modifying cursor state.
     */
    private fun computeResumeCursor(
            coarse: CoarsePartitionGroup,
            scan: UntrustedScanState,
            discoveryBudget: EraDiscoveryBudget): DucklakeRewriteDiscoveryCursors.DiscoveryCursor? {
        if (!scan.stoppedOnQueryBudget && !scan.stoppedOnProbeBudget && !scan.stoppedWithRemainingFiles) {
            return null
        }
        val anchor = scan.lastResolvedSplit
        if (anchor == null) {
            return scan.resumedFromCursor ?: DucklakeRewriteDiscoveryCursors.DiscoveryCursor(
                    coarse.sourcePartitionId, coarse.sourcePartitionValues, Long.MIN_VALUE, "")
        }
        // Prune dead eras against the FIRST UNPROCESSED split's beginSnapshot (not anchor), because
        // every remaining split in beginSnapshot-sorted order has beginSnapshot >= nextUnprocessed.
        val pruneCutoffSnapshot = scan.nextUnprocessedSplit?.beginSnapshot ?: anchor.beginSnapshot
        val pending = collectLivePendingUnmatched(
                scan.byEra, scan.admittedEras, scan.eraEndSnapshots, pruneCutoffSnapshot, discoveryBudget.maxPendingEras)
        return DucklakeRewriteDiscoveryCursors.DiscoveryCursor(
                coarse.sourcePartitionId, coarse.sourcePartitionValues, anchor.beginSnapshot, anchor.dataFilePath, pending)
    }

    private fun collectLivePendingUnmatched(
            byEra: Map<DucklakeRewriteDiscoveryCursors.SourceEraKey, List<DucklakeSplit>>,
            admittedEras: Set<DucklakeRewriteDiscoveryCursors.SourceEraKey>,
            eraEndSnapshots: Map<DucklakeRewriteDiscoveryCursors.SourceEraKey, Long?>,
            pruneCutoffSnapshot: Long,
            maxPendingEras: Int): Map<DucklakeRewriteDiscoveryCursors.SourceEraKey, DucklakeRewriteDiscoveryCursors.PendingEra> {
        val livePending = LinkedHashMap<DucklakeRewriteDiscoveryCursors.SourceEraKey, DucklakeRewriteDiscoveryCursors.PendingEra>()
        for ((eraKey, splits) in byEra) {
            val endSnapshot = eraEndSnapshots[eraKey]
            // Drop only mathematically dead eras that can never match any remaining unprocessed
            // split: ByFileSnapshot keys older than pruneCutoffSnapshot or ended ByPartitionColumns eras.
            val isDead = when (eraKey) {
                is DucklakeRewriteDiscoveryCursors.SourceEraKey.ByFileSnapshot ->
                    eraKey.beginSnapshot < pruneCutoffSnapshot
                is DucklakeRewriteDiscoveryCursors.SourceEraKey.ByPartitionColumns ->
                    endSnapshot != null && endSnapshot <= pruneCutoffSnapshot
            }
            if (eraKey !in admittedEras && splits.size == 1 && !isDead) {
                livePending[eraKey] = DucklakeRewriteDiscoveryCursors.PendingEra(splits[0].dataFilePath, endSnapshot)
            }
        }
        if (livePending.size > maxPendingEras) {
            throw TrinoException(
                    NOT_SUPPORTED,
                    "Cannot carry ${livePending.size} live unmatched partition-column eras across bounded " +
                            "rewrite_data_files resume cursor (limit $maxPendingEras): increase max_compacted_files " +
                            "or reduce candidate scope (e.g. smaller file_size_threshold) so matching eras can " +
                            "be resolved within budget")
        }
        return livePending
    }

    private fun eraDiscoveryBudgetFor(maxFiles: Long): EraDiscoveryBudget {
        if (maxFiles <= 0L) {
            return EraDiscoveryBudget(
                    MAX_ERA_CATALOG_QUERIES_PER_CALL,
                    MAX_UNTRUSTED_FILE_PROBES_PER_CALL,
                    DucklakeRewriteDiscoveryCursors.MAX_PENDING_ERAS_PER_CURSOR)
        }
        val boundedMaxFiles = minOf(maxFiles, MAX_UNTRUSTED_FILE_PROBES_PER_CALL)
        val maxQueries = minOf(
                MAX_ERA_CATALOG_QUERIES_PER_CALL,
                maxOf(MIN_ERA_CATALOG_QUERIES, boundedMaxFiles * ERA_QUERIES_PER_CAP_FILE))
        val maxProbes = minOf(
                MAX_UNTRUSTED_FILE_PROBES_PER_CALL,
                maxOf(MIN_UNTRUSTED_FILE_PROBES, boundedMaxFiles * UNTRUSTED_PROBES_PER_CAP_FILE))
        val maxPendingEras = minOf(
                DucklakeRewriteDiscoveryCursors.MAX_PENDING_ERAS_PER_CURSOR.toLong(),
                maxOf(DucklakeRewriteDiscoveryCursors.MIN_PENDING_ERAS_PER_CURSOR.toLong(),
                        boundedMaxFiles * PENDING_ERAS_PER_CAP_FILE)).toInt()
        return EraDiscoveryBudget(maxQueries, maxProbes, maxPendingEras)
    }

    private class EraDiscoveryBudget(
            val maxHistoricalQueries: Long,
            private val maxUntrustedProbes: Long,
            val maxPendingEras: Int) {
        var historicalQueriesUsed: Long = 0L
            private set
        var untrustedProbesUsed: Long = 0L
            private set
        var probesExhausted: Boolean = false
            private set
        var historicalQueriesExhausted: Boolean = false
            private set

        val discoveryExhausted: Boolean
            get() = probesExhausted || historicalQueriesExhausted

        fun tryConsumeProbe(): Boolean {
            if (probesExhausted || untrustedProbesUsed >= maxUntrustedProbes) {
                probesExhausted = true
                return false
            }
            untrustedProbesUsed++
            return true
        }

        fun tryConsumeHistoricalQuery(): Boolean {
            if (historicalQueriesExhausted || historicalQueriesUsed >= maxHistoricalQueries) {
                historicalQueriesExhausted = true
                return false
            }
            historicalQueriesUsed++
            return true
        }
    }

    /** Parquet data files below [threshold]; partial mode also requires clean, non-partial sources. */
    private fun selectCandidates(
            dataFiles: List<DucklakeDataFile>,
            threshold: Long,
            partial: Boolean,
            filesWithInlinedDeletes: Set<Long>): List<DucklakeDataFile> =
        dataFiles.filter { f ->
            FORMAT_PARQUET.equals(f.fileFormat, ignoreCase = true) &&
                f.fileSizeBytes < threshold &&
                (!partial || (f.partialMax == null && f.deleteFilePath == null && f.dataFileId !in filesWithInlinedDeletes))
        }

    private data class ResolvedEra(
            val eraKey: DucklakeRewriteDiscoveryCursors.SourceEraKey,
            val endSnapshot: Long?)

    /**
     * Lazily resolves partition-column schema eras using `[beginSnapshot, endSnapshot)` column
     * lifetime intervals and immutable `partition_id -> DucklakePartitionSpec` mappings under a
     * strict per-call [EraDiscoveryBudget], so files sharing a column version or retired spec
     * reuse cached metadata and singleton-era scans terminate strictly within budget.
     */
    private inner class LazyEraResolver(
            private val tableId: Long,
            activeSpecsById: Map<Long, DucklakePartitionSpec>,
            currentTopLevelColumns: List<DucklakeColumn>,
            private val budget: EraDiscoveryBudget) {
        private val specsById = HashMap<Long, DucklakePartitionSpec>(activeSpecsById)
        private val queriedSpecSnapshots = mutableSetOf<Long>()
        private val columnVersionsById = mutableMapOf<Long, MutableList<DucklakeColumn>>()
        private val queriedColumnSnapshots = mutableSetOf<Long>()

        init {
            recordColumns(currentTopLevelColumns)
        }

        /** Returns the source era and its lifetime upper bound, or `null` when [budget] query limit is exhausted. */
        fun tryResolveEra(file: DucklakeDataFile): ResolvedEra? {
            val partitionId = file.partitionId
                    ?: return ResolvedEra(
                            DucklakeRewriteDiscoveryCursors.SourceEraKey.ByFileSnapshot(file.beginSnapshot, file.partialMax),
                            endSnapshot = null)
            val spec = resolveSpec(partitionId, file.beginSnapshot)
            if (budget.historicalQueriesExhausted) {
                return null
            }
            if (spec == null || spec.fields.isEmpty()) {
                return ResolvedEra(
                        DucklakeRewriteDiscoveryCursors.SourceEraKey.ByFileSnapshot(file.beginSnapshot, file.partialMax),
                        endSnapshot = null)
            }
            val orderedFields = spec.fields.sortedBy { it.partitionKeyIndex }
            val beginInfo = partitionColumnVersionsAt(file.beginSnapshot, orderedFields) ?: return null
            val partialMax = file.partialMax
            if (partialMax != null) {
                val maxInfo = partitionColumnVersionsAt(partialMax, orderedFields) ?: return null
                if (maxInfo.first != beginInfo.first) {
                    return ResolvedEra(
                            DucklakeRewriteDiscoveryCursors.SourceEraKey.ByFileSnapshot(file.beginSnapshot, partialMax),
                            endSnapshot = null)
                }
            }
            return ResolvedEra(
                    DucklakeRewriteDiscoveryCursors.SourceEraKey.ByPartitionColumns(beginInfo.first),
                    endSnapshot = beginInfo.second)
        }

        private fun resolveSpec(partitionId: Long, beginSnapshot: Long): DucklakePartitionSpec? {
            specsById[partitionId]?.let { return it }
            if (queriedSpecSnapshots.add(beginSnapshot)) {
                if (!budget.tryConsumeHistoricalQuery()) {
                    return null
                }
                for (spec in catalog.getPartitionSpecs(tableId, beginSnapshot)) {
                    specsById.putIfAbsent(spec.partitionId, spec)
                }
            }
            return specsById[partitionId]
        }

        private fun partitionColumnVersionsAt(
                snapshotId: Long,
                orderedFields: List<DucklakePartitionField>): Pair<List<Triple<Long, Long?, String?>>, Long?>? {
            val missingAny = orderedFields.any { field -> cachedColumnAt(field.columnId, snapshotId) == null }
            if (missingAny && queriedColumnSnapshots.add(snapshotId)) {
                if (!budget.tryConsumeHistoricalQuery()) {
                    return null
                }
                recordColumns(catalog.getTableColumns(tableId, snapshotId))
            }
            var hasMissing = false
            var minEndSnapshot: Long? = null
            val versions = orderedFields.map { field ->
                val col = cachedColumnAt(field.columnId, snapshotId)
                if (col == null) {
                    hasMissing = true
                }
                else {
                    val colEnd = col.endSnapshot
                    if (colEnd != null && (minEndSnapshot == null || colEnd < minEndSnapshot)) {
                        minEndSnapshot = colEnd
                    }
                }
                Triple(field.columnId, col?.beginSnapshot, col?.columnType)
            }
            return versions to if (hasMissing) null else minEndSnapshot
        }

        private fun cachedColumnAt(columnId: Long, snapshotId: Long): DucklakeColumn? =
            columnVersionsById[columnId]?.firstOrNull { col ->
                col.beginSnapshot <= snapshotId && (col.endSnapshot == null || snapshotId < col.endSnapshot!!)
            }

        private fun recordColumns(columns: List<DucklakeColumn>) {
            for (col in columns) {
                val list = columnVersionsById.getOrPut(col.columnId) { mutableListOf() }
                if (list.none { it.beginSnapshot == col.beginSnapshot && it.endSnapshot == col.endSnapshot }) {
                    list.add(col)
                }
            }
        }
    }

    /**
     * Refuses partial (`reclaim_sources_immediately = true`) compaction before writing any file or
     * retiring any source whenever a selected source file's schema at `begin_snapshot` differs from
     * the current schema (column promotion, rename, add/drop, or nested field evolution). Uses the
     * catalog's monotonic `schema_version` as an O(1) fast path for unchanged tables, and otherwise
     * verifies distinct source snapshots against its own bounded [validationBudget] so untrusted
     * era discovery exhaustion cannot starve validation of selected files while dropped columns are
     * still detected without unbounded per-file catalog queries.
     */
    private fun validatePartialRewriteSchemaCompatibility(
            tableId: Long,
            readSnapshotId: Long,
            groups: Map<PartitionGroup, List<DucklakeSplit>>,
            allCatalogColumns: List<DucklakeColumn>,
            candidatesByPath: Map<String, DucklakeDataFile>,
            validationBudget: EraDiscoveryBudget) {
        val selectedFiles = groups.values.flatten().mapNotNull { candidatesByPath[it.dataFilePath] }
        if (selectedFiles.isEmpty()) {
            return
        }
        for (file in selectedFiles) {
            if (allCatalogColumns.any { file.beginSnapshot < it.beginSnapshot }) {
                rejectPartialRewrite(
                        "Cannot run rewrite_data_files with reclaim_sources_immediately=true across schema evolution: " +
                                "source file ${file.dataFileId} (begin_snapshot=${file.beginSnapshot}) predates current column versions; " +
                                "run ordinary rewrite_data_files (reclaim_sources_immediately=false) instead")
            }
        }
        val minSourceBegin = selectedFiles.minOf { it.beginSnapshot }
        val minSnapshot = catalog.getSnapshot(minSourceBegin)
        val readSnapshot = catalog.getSnapshot(readSnapshotId)
        if (minSnapshot != null && readSnapshot != null && minSnapshot.schemaVersion == readSnapshot.schemaVersion) {
            return
        }

        val currentVersions: Set<Pair<Long, Long>> =
                allCatalogColumns.mapTo(mutableSetOf()) { it.columnId to it.beginSnapshot }
        val checkedSnapshots = mutableSetOf<Long>()
        for (file in selectedFiles) {
            val sourceBegin = file.beginSnapshot
            if (checkedSnapshots.add(sourceBegin)) {
                if (!validationBudget.tryConsumeHistoricalQuery()) {
                    rejectPartialRewrite(
                            "Cannot verify schema compatibility for rewrite_data_files with " +
                                    "reclaim_sources_immediately=true: distinct source snapshots exceed per-call " +
                                    "historical query budget (${validationBudget.maxHistoricalQueries}); pass a smaller " +
                                    "max_compacted_files or run ordinary rewrite_data_files instead")
                }
                val eraVersions: Set<Pair<Long, Long>> = catalog.getAllColumnsWithParentage(tableId, sourceBegin)
                        .mapTo(mutableSetOf()) { it.columnId to it.beginSnapshot }
                if (eraVersions != currentVersions) {
                    rejectPartialRewrite(
                            "Cannot run rewrite_data_files with reclaim_sources_immediately=true across schema evolution: " +
                                    "source file ${file.dataFileId} (begin_snapshot=$sourceBegin) has a different schema than the current snapshot; " +
                                    "run ordinary rewrite_data_files (reclaim_sources_immediately=false) instead")
                }
            }
        }
    }

    private fun rejectPartialRewrite(message: String): Nothing {
        throw TrinoException(NOT_SUPPORTED, message)
    }

    private fun commitRewrite(
            tableId: Long,
            sourceIds: Set<Long>,
            outputs: List<MergedOutput>,
            snapshotId: Long,
            partial: Boolean,
            schemaArg: String,
            tableArg: String) {
        translatingCatalogExceptions {
            if (partial) {
                catalog.rewriteDataFilesPartial(tableId, sourceIds,
                        outputs.map { PartialMergedFile(it.fragment, it.beginSnapshot, it.partialMax) }, snapshotId)
            }
            else {
                catalog.rewriteDataFiles(tableId, sourceIds, outputs.map { it.fragment }, snapshotId)
            }
        }
        log.info("rewrite_data_files: %s.%s compacted %d files into %d (%d rows, partial=%b)",
                schemaArg, tableArg, sourceIds.size, outputs.size, outputs.sumOf { it.fragment.recordCount }, partial)
    }

    /** Drain the table's splits and keep the ones whose file matches a compaction candidate. */
    private fun collectCandidateSplits(
            session: ConnectorSession,
            tableHandle: DucklakeTableHandle,
            candidatePaths: Set<String>): List<DucklakeSplit> {
        val matched: MutableList<DucklakeSplit> = mutableListOf()
        val source: ConnectorSplitSource = splitManager.getSplits(
                null, session, tableHandle, mutableSetOf(), Constraint.alwaysTrue())
        try {
            while (!source.isFinished) {
                val batch: List<ConnectorSplit> = source.getNextBatch(SPLIT_BATCH_SIZE, DynamicFilterSnapshot.EMPTY).get()
                for (split: ConnectorSplit in batch) {
                    if (split is DucklakeSplit && split.dataFilePath in candidatePaths) {
                        matched.add(split)
                    }
                }
            }
        }
        finally {
            source.close()
        }
        return matched
    }

    private fun pageSource(
            pageSourceProvider: DucklakePageSourceProvider,
            session: ConnectorSession,
            tableHandle: DucklakeTableHandle,
            split: DucklakeSplit,
            columns: List<ColumnHandle>): ConnectorPageSource =
        pageSourceProvider.createPageSource(
                null, session, split, tableHandle, Optional.empty(), columns, DynamicFilter.EMPTY)

    /** One output file: the registration fragment + (for partial) the back-date bounds of its rows. */
    private class MergedOutput(val fragment: DucklakeWriteFragment, val beginSnapshot: Long, val partialMax: Long)

    /**
     * Streams one partition group's source rows through the real read path into one or more Parquet
     * files, rolling over to a new file at [targetSize]. Every merged file embeds the row-lineage
     * column `_ducklake_internal_row_id` (field-id 2147483540), as upstream compaction does, holding
     * each surviving row's original rowid, and the native per-row insert snapshot with its reserved
     * field ID. In partial mode, separate begin/partial_max bounds retain source-file visibility,
     * not original row insertion times. Both internal columns follow the data columns, so catalog
     * stats (leaf targets built over the table columns only) are unaffected.
     */
    private inner class GroupWriter(
            private val fileSystem: TrinoFileSystem,
            private val tableDataPath: String,
            private val tableHandle: DucklakeTableHandle,
            private val columnHandles: List<DucklakeColumnHandle>,
            private val allCatalogColumns: List<DucklakeColumn>,
            private val topLevelById: Map<Long, DucklakeColumn>,
            private val activeSpecsById: Map<Long, DucklakePartitionSpec>,
            private val columnTypes: List<Type>,
            private val partial: Boolean,
            private val targetSize: Long,
            private val group: PartitionGroup) {
        private val outputs = mutableListOf<MergedOutput>()
        private val unsignedRangeChecker: DucklakeUnsignedRangeChecker =
            DucklakeUnsignedRangeChecker.build(columnHandles, allCatalogColumns)
        private var activeWriter: ActiveWriter? = null
        private var minBegin = Long.MAX_VALUE
        private var maxBegin = Long.MIN_VALUE

        fun write(
                session: ConnectorSession,
                pageSourceProvider: DucklakePageSourceProvider,
                splits: List<DucklakeSplit>): List<MergedOutput> {
            var success = false
            try {
                // $row_id prefers a source's embedded lineage over rowIdStart+position, so
                // recompaction keeps original ids, and is injected before delete filtering.
                val readColumns = columnHandles + VirtualKind.ROW_SNAPSHOT_ID.columnHandle() + VirtualKind.ROW_ID.columnHandle()
                for (split in splits) {
                    DucklakePageSourceDrains.drain(pageSource(pageSourceProvider, session, tableHandle, split, readColumns)) { sourcePage ->
                        addPage(sourcePage.page, split.beginSnapshot)
                    }
                }
                if (activeWriter != null) {
                    finishCurrent()
                }
                success = true
            }
            finally {
                // On failure abort the open file and delete any unpublished rolled-over outputs
                // created during this group write so rejected pages leave no partial files behind.
                if (!success) {
                    activeWriter?.let { active ->
                        abortUnfinishedParquetOutput(
                                active.parquetWriter,
                                active.outputStream,
                                fileSystem,
                                active.location,
                                log)
                    }
                    for (output in outputs) {
                        val location = Location.of(tableDataPath).appendPath(output.fragment.path)
                        runCatching { fileSystem.deleteFile(location) }.onFailure { failure ->
                            log.warn(failure, "Failed to delete unpublished rewrite file %s", location)
                        }
                    }
                }
            }
            return outputs
        }

        private fun addPage(page: Page, sourceBegin: Long) {
            val snapshots = page.getBlock(page.channelCount - 2)
            // Partial compaction backdates output begin_snapshot to min(sourceBegin) while keeping
            // embedded row origin snapshots for snapshot filtering. Reject any source whose row
            // origin snapshots differ from its visibility begin (both > sourceBegin, which would
            // hide live rows, and < sourceBegin, e.g. ordinary-rewritten files whose retired
            // originals remain visible before sourceBegin and would duplicate rows if backdated).
            if (partial && (0 until page.positionCount).any { BIGINT.getLong(snapshots, it) != sourceBegin })
                throw TrinoException(NOT_SUPPORTED,
                        "Cannot backdate a source file whose row origin snapshots differ from its visibility begin")
            // Incoming/output order: data…, native row snapshot, logical rowid.
            val rowIdBlock = page.getBlock(page.channelCount - 1)
            val dataBlocks = Array(page.channelCount - 2) { page.getBlock(it) }
            val dataPage = Page(page.positionCount, *dataBlocks)
            unsignedRangeChecker.validate(dataPage)
            val current = activeWriter ?: openNew()
            current.rowVerifier.verifyPage(dataBlocks, page.positionCount)
            val outPage = dataPage.appendColumn(snapshots)
            if (partial) {
                minBegin = minOf(minBegin, sourceBegin)
                maxBegin = maxOf(maxBegin, sourceBegin)
            }
            current.fileWriter.write(outPage.appendColumn(rowIdBlock))
            if (current.fileWriter.getApproximateWrittenBytes() >= targetSize) {
                finishCurrent()
            }
        }

        private fun openNew(): ActiveWriter {
            val names = columnHandles.map { it.columnName } +
                    listOf(DucklakeDeleteFileReader.INTERNAL_SNAPSHOT_ID_COLUMN) +
                    listOf(DucklakePageSink.LINEAGE_COLUMN_NAME)
            val writeSchema = DucklakeParquetWriteSchema(columnTypes + listOf<Type>(BIGINT, BIGINT), names)
            val messageType = DucklakeParquetSchemaBuilder.buildMessageType(
                    columnHandles, allCatalogColumns, writeSchema.messageType,
                    mapOf(DucklakePageSink.LINEAGE_COLUMN_NAME to
                            DucklakeDeleteFileReader.ROW_ID_PARQUET_FIELD_ID.toLong(),
                        DucklakeDeleteFileReader.INTERNAL_SNAPSHOT_ID_COLUMN to
                            DucklakeDeleteFileReader.SNAPSHOT_ID_PARQUET_FIELD_ID.toLong()))
            val fileName = "ducklake-${UUID.randomUUID()}.parquet"
            val location = Location.of(tableDataPath).appendPath(fileName)
            var outputStream: java.io.OutputStream? = null
            var parquetWriter: ParquetWriter? = null
            var opened: ActiveWriter? = null
            try {
                val stream = fileSystem.newOutputFile(location).create()
                outputStream = stream
                val rawWriter = parquetWriterFactory(stream, messageType, writeSchema.primitiveTypes)
                parquetWriter = rawWriter
                val fileWriter = ParquetFileWriter(rawWriter, stream, fileSystem, location, fileName,
                        group.outputPartitionValues, group.outputPartitionId, columnHandles, allCatalogColumns, messageType)
                val rowVerifier = DucklakeRewritePartitionMetadataResolver.IdentityPartitionRowVerifier.create(
                        group.preservePartitionMetadata,
                        group.outputPartitionId?.let { activeSpecsById[it] },
                        group.outputPartitionValues,
                        columnHandles,
                        topLevelById,
                        splitManager.temporalPartitionEncoding,
                        splitManager.temporalPartitionEncodingReadLeniency)
                opened = ActiveWriter(fileWriter, rawWriter, stream, location, rowVerifier)
            }
            finally {
                if (opened == null) {
                    abortUnfinishedParquetOutput(parquetWriter, outputStream, fileSystem, location, log)
                }
            }
            activeWriter = opened
            minBegin = Long.MAX_VALUE
            maxBegin = Long.MIN_VALUE
            return opened
        }

        private fun finishCurrent() {
            val active = activeWriter ?: return
            if (group.preservePartitionMetadata && !active.rowVerifier.isVerified) {
                active.fileWriter.clearPartitionMetadata()
            }
            val fragment = active.fileWriter.finishAndBuildFragment()
            // begin/partial_max are only meaningful for partial files; for a 0-row file the bounds
            // stay at their sentinels but the caller drops empty fragments before committing.
            outputs.add(MergedOutput(fragment, if (minBegin == Long.MAX_VALUE) 0L else minBegin,
                    if (maxBegin == Long.MIN_VALUE) 0L else maxBegin))
            activeWriter = null
        }
    }

    private class ActiveWriter(
            val fileWriter: ParquetFileWriter,
            val parquetWriter: ParquetWriter,
            val outputStream: java.io.OutputStream,
            val location: Location,
            val rowVerifier: DucklakeRewritePartitionMetadataResolver.IdentityPartitionRowVerifier)

    private fun parseDataSize(value: String?, argName: String, default: String): Long {
        val raw = if (value.isNullOrBlank()) default else value
        return try {
            DataSize.valueOf(raw).toBytes()
        }
        catch (e: IllegalArgumentException) {
            throw TrinoException(INVALID_PROCEDURE_ARGUMENT, "Invalid $argName '$raw': ${e.message}", e)
        }
    }

    companion object {
        private val log: Logger = Logger.get(DucklakeRewriteDataFilesProcedure::class.java)
        private const val FORMAT_PARQUET: String = "parquet"
        private const val SPLIT_BATCH_SIZE: Int = 1000
        private const val MIN_ERA_CATALOG_QUERIES: Long = 8L
        private const val ERA_QUERIES_PER_CAP_FILE: Long = 4L
        private const val MAX_ERA_CATALOG_QUERIES_PER_CALL: Long = 64L
        private const val MIN_UNTRUSTED_FILE_PROBES: Long = 16L
        private const val UNTRUSTED_PROBES_PER_CAP_FILE: Long = 8L
        private const val MAX_UNTRUSTED_FILE_PROBES_PER_CALL: Long = 1024L
        private const val PENDING_ERAS_PER_CAP_FILE: Long = 8L
    }
}
