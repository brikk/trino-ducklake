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

import com.google.common.collect.ImmutableMap
import com.google.inject.Inject
import io.airlift.log.Logger
import io.airlift.slice.Slices
import dev.brikk.ducklake.catalog.ColumnRangePredicate
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeInlinedDataInfo
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeTable
import io.trino.filesystem.cache.SplitAffinityProvider
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.connector.ColumnHandle
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.ConnectorSplit
import io.trino.spi.connector.ConnectorSplitManager
import io.trino.spi.connector.ConnectorSplitSource
import io.trino.spi.connector.ConnectorTableHandle
import io.trino.spi.connector.ConnectorTransactionHandle
import io.trino.spi.connector.Constraint
import io.trino.spi.TrinoException
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.connector.FixedSplitSource
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.Range
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.Type
import io.trino.spi.type.VarcharType

import java.time.DateTimeException
import java.util.Locale
import java.util.ArrayList
import java.util.LinkedHashMap
import java.util.Optional

/**
 * Split manager for Ducklake connector.
 * Discovers data files from SQL catalog and creates splits for each Parquet file.
 */
class DucklakeSplitManager private constructor(
        private val catalog: DucklakeCatalog,
        config: DucklakeConfig,
        private val pathResolver: DucklakePathResolver,
        private val splitAffinityProvider: SplitAffinityProvider,
        private val transactionManager: DucklakeTransactionManager?,
        private val catalogStatsGuard: DucklakeCatalogStatsGuard,
        normalSplitLimits: SplitPlanningLimits = SplitPlanningLimits.DEFAULT) : ConnectorSplitManager {
    private val temporalPartitionEncoding: DucklakeTemporalPartitionEncoding = config.getTemporalPartitionEncoding()
    private val temporalPartitionEncodingReadLeniency: Boolean = config.isTemporalPartitionEncodingReadLeniency()
    private val planningReads = DucklakeSplitPlanningReads(catalog, config, normalSplitLimits)
    private val readWorkLimits = DucklakeReadWorkLimits(config)
    private val readStrategy = DucklakeReadStrategy.of(config)

    @Inject
    internal constructor(
            catalog: DucklakeCatalog,
            config: DucklakeConfig,
            pathResolver: DucklakePathResolver,
            splitAffinityProvider: SplitAffinityProvider,
            transactionManager: DucklakeTransactionManager,
            fileSystemFactory: DucklakeFileSystemFactory,
            parquetReaderConfig: ParquetReaderConfig,
            fileFormatDataSourceStats: FileFormatDataSourceStats,
            catalogStatsGuardPolicy: DucklakeCatalogStatsGuardPolicy) : this(
            catalog, config, pathResolver, splitAffinityProvider,
            fileSystemFactory, parquetReaderConfig, fileFormatDataSourceStats,
            transactionManager = transactionManager,
            footerInspectionEnabled = catalogStatsGuardPolicy.footerInspectionEnabled)

    internal constructor(
            catalog: DucklakeCatalog,
            config: DucklakeConfig,
            pathResolver: DucklakePathResolver,
            splitAffinityProvider: SplitAffinityProvider,
            fileSystemFactory: DucklakeFileSystemFactory?,
            parquetReaderConfig: ParquetReaderConfig,
            fileFormatDataSourceStats: FileFormatDataSourceStats,
            maxStatsGuardFooterInspections: Int = DucklakeCatalogStatsGuard.DEFAULT_MAX_INSPECTED_FILES,
            transactionManager: DucklakeTransactionManager? = null,
            footerInspectionEnabled: Boolean = true,
            normalSplitLimits: SplitPlanningLimits = SplitPlanningLimits.DEFAULT) : this(
            catalog, config, pathResolver, splitAffinityProvider, transactionManager,
            DucklakeCatalogStatsGuard(
                    fileSystemFactory, pathResolver, parquetReaderConfig.toParquetReaderOptions(),
                    fileFormatDataSourceStats, maxInspectedFiles = maxStatsGuardFooterInspections,
                    footerInspectionEnabled = footerInspectionEnabled),
            normalSplitLimits)

    constructor(
            catalog: DucklakeCatalog,
            config: DucklakeConfig,
            pathResolver: DucklakePathResolver,
            splitAffinityProvider: SplitAffinityProvider) : this(
            catalog, config, pathResolver, splitAffinityProvider, SplitPlanningLimits.DEFAULT)

    internal constructor(
            catalog: DucklakeCatalog,
            config: DucklakeConfig,
            pathResolver: DucklakePathResolver,
            splitAffinityProvider: SplitAffinityProvider,
            normalSplitLimits: SplitPlanningLimits) : this(
            catalog, config, pathResolver, splitAffinityProvider,
            fileSystemFactory = null,
            parquetReaderConfig = ParquetReaderConfig(),
            fileFormatDataSourceStats = FileFormatDataSourceStats(),
            normalSplitLimits = normalSplitLimits)

    override fun getSplits(
            transaction: ConnectorTransactionHandle?,
            session: ConnectorSession?,
            table: ConnectorTableHandle,
            dynamicFilterColumns: MutableSet<ColumnHandle>,
            constraint: Constraint): ConnectorSplitSource = catalog.queryReadSession(session?.queryId) {
        // All descriptors, paths, partition/name maps and inline deletes share one owned view.
        specialSplitSource(table)?.let { return@queryReadSession it }

        val tableHandle: DucklakeTableHandle = table as DucklakeTableHandle
        DucklakeSnapshotResolver.requireActiveSnapshot(catalog, tableHandle.snapshotId)

        log.debug("Getting splits for table %s at snapshot %d", tableHandle.tableName, tableHandle.snapshotId)

        val splitAccounting = planningReads.newAccounting()
        val dataFiles: List<DucklakeDataFile> = planningReads.loadDataFiles(tableHandle, splitAccounting)
        readWorkLimits.files(dataFiles)

        log.debug("Found %d data files for table %s", dataFiles.size, tableHandle.tableName)

        validateDataFileFormats(dataFiles, tableHandle)
        validateDeleteFileFormats(dataFiles, tableHandle)
        validateNoUnfilterablePartialFiles(tableHandle)

        val tableHasNoDataFiles: Boolean = dataFiles.isEmpty()
        // getInlinedDataInfos already records, per schema version, whether rows are live at the
        // snapshot (computed in the same EXISTS probe that confirms the table exists), so we filter
        // on the carried flag instead of issuing a second per-element hasInlinedRows round trip.
        val inlinedDataInfos: List<DucklakeInlinedDataInfo> = catalog.getInlinedDataInfos(tableHandle.tableId, tableHandle.snapshotId)
        readWorkLimits.descriptors(dataFiles.size.toLong() + inlinedDataInfos.size)
        var inlinedSplits: List<DucklakeInlinedSplit> = inlinedDataInfos
                .filter { info -> info.hasLiveRows }
                .map { info ->
                    log.debug("Found inlined data for table %s (tableId=%d, schemaVersion=%d)",
                            tableHandle.tableName, info.tableId, info.schemaVersion)
                    DucklakeInlinedSplit(info.tableId, info.schemaVersion, tableHandle.snapshotId)
                }

        val parquetSplits: List<DucklakeSplit> = if (dataFiles.isEmpty()) listOf()
            else dataFileSplits(transaction, tableHandle, dataFiles, constraint, session, splitAccounting)

        // Empty table (no data files at all) with an inlined data table: emit an inlined
        // split so the engine gets a proper empty result instead of zero splits.
        // This does NOT apply when pruning eliminated all files — that means no rows match.
        if (readStrategy.emitsEmptyInlinedSplit(tableHasNoDataFiles) && inlinedSplits.isEmpty() && !inlinedDataInfos.isEmpty()) {
            val latestInfo: DucklakeInlinedDataInfo = inlinedDataInfos.last()
            log.debug("Emitting empty inlined split for table %s (tableId=%d, schemaVersion=%d)",
                    tableHandle.tableName, latestInfo.tableId, latestInfo.schemaVersion)
            inlinedSplits = listOf(DucklakeInlinedSplit(latestInfo.tableId, latestInfo.schemaVersion, tableHandle.snapshotId))
        }

        if (parquetSplits.isEmpty() && inlinedSplits.isEmpty()) {
            log.debug("No data files or inlined data found for table %s", tableHandle.tableName)
            return@queryReadSession FixedSplitSource(listOf<ConnectorSplit>())
        }

        val allSplits: MutableList<ConnectorSplit> = ArrayList(parquetSplits.size + inlinedSplits.size)
        allSplits.addAll(parquetSplits)
        allSplits.addAll(inlinedSplits)

        log.debug("Created %d splits for table %s (%d parquet, %d inlined)",
                allSplits.size,
                tableHandle.tableName,
                parquetSplits.size,
                inlinedSplits.size)

        FixedSplitSource(allSplits)
    }

    /** One split per data file (its delete files merged in), after `$path`, partition and stats pruning. */
    private fun dataFileSplits(
            transaction: ConnectorTransactionHandle?,
            tableHandle: DucklakeTableHandle,
            dataFiles: List<DucklakeDataFile>,
            constraint: Constraint,
            session: ConnectorSession?,
            accounting: SplitPlanningAccounting?): List<DucklakeSplit> {
        val tableMetadata: DucklakeTable = catalog.getTableById(tableHandle.tableId, tableHandle.snapshotId)
                ?: throw IllegalStateException("Table metadata missing for table ID: ${tableHandle.tableId}")
        val schemaMetadata: DucklakeSchema = catalog.getSchema(tableHandle.schemaName, tableHandle.snapshotId)
                ?: throw IllegalStateException("Schema metadata missing for schema: ${tableHandle.schemaName}")
        val tableDataPath: String = pathResolver.resolveTableDataPath(schemaMetadata, tableMetadata)

        val fileStatisticsDomain: TupleDomain<DucklakeColumnHandle> = SplitStatisticsPredicates.buildFileStatisticsDomain(constraint)
                .intersect(tableHandle.unenforcedPredicate)
        var cachedStoredColumns: Map<Long, DucklakeColumn>? = null
        val storedColumnsProvider: () -> Map<Long, DucklakeColumn> = {
            cachedStoredColumns ?: catalog.getTableColumns(tableHandle.tableId, tableHandle.snapshotId)
                    .associateBy { it.columnId }
                    .also { cachedStoredColumns = it }
        }
        val cachedNameMaps: MutableMap<Long, Map<Long, String>> = hashMapOf()
        val pathPruned = pruneByPath(dataFiles, tableHandle, tableDataPath)
        if (pathPruned.isEmpty()) {
            return listOf()
        }
        val pathMappingIds: Set<Long> = pathPruned.mapNotNull { it.mappingId }.toSet()
        var cachedPartitionNameMaps: Map<Long, Map<Long, String>>? = null
        val partitionNameMapsProvider: () -> Map<Long, Map<Long, String>> = {
            cachedPartitionNameMaps ?: fetchPartitionNameMaps(pathMappingIds).also { cachedPartitionNameMaps = it }
        }
        val partitionPruneResult = pruneByPartitionValues(
                pathPruned, tableHandle, tableDataPath, storedColumnsProvider, partitionNameMapsProvider, accounting)
        val prunedFiles: List<DucklakeDataFile> = pruneDataFiles(
                partitionPruneResult.files,
                transaction,
                tableHandle,
                fileStatisticsDomain,
                storedColumnsProvider,
                partitionNameMapsProvider,
                session,
                tableDataPath,
                cachedNameMaps)
        if (prunedFiles.isEmpty()) {
            return listOf()
        }

        // Pre-fetch partition spec + file partition values for the splits we're about
        // to build. The page source uses these to constant-fill partition columns
        // when the parquet body is missing them (hive-style external file imports).
        val specsForProjection: List<DucklakePartitionSpec> = partitionPruneResult.activeSpecs
                ?: planningReads.loadActivePartitionSpecs(tableHandle, accounting)
        val activeSpec: Optional<DucklakePartitionSpec> = if (specsForProjection.isEmpty())
            Optional.empty()
        else
            Optional.of(specsForProjection.last())
        val partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>> = if (activeSpec.isPresent) {
            val projectionFiles = prunedFiles.filter {
                it.partitionId == null || it.partitionId == activeSpec.get().partitionId
            }
            val neededFileIds = projectionFiles.map { it.dataFileId }.toSet()
            val alreadyLoaded = partitionPruneResult.filePartitionValues
            if (alreadyLoaded != null && partitionPruneResult.lookedUpFileIds.containsAll(neededFileIds)) {
                alreadyLoaded
            }
            else {
                val missingFiles = projectionFiles.filter { it.dataFileId !in partitionPruneResult.lookedUpFileIds }
                val loaded = planningReads.loadFilePartitionValues(tableHandle, missingFiles, accounting)
                if (alreadyLoaded == null) loaded else alreadyLoaded + loaded
            }
        }
        else {
            mapOf()
        }

        // Batch-fetch the source-name overrides recorded in ducklake_name_mapping for
        // files registered via add_files (those carry a non-null mapping_id). The page
        // source uses these when a column's table name doesn't appear in the parquet
        // schema (e.g. case-difference, or a renamed column whose old file kept the old
        // parquet name). Avoid the query when no files in this set have mapping_ids.
        val mappingIds: Set<Long> = prunedFiles.mapNotNull { it.mappingId }.toSet()
        val missingNameMapIds: Set<Long> = mappingIds.filterTo(linkedSetOf()) { it !in cachedNameMaps }
        if (missingNameMapIds.isNotEmpty()) {
            cachedNameMaps.putAll(fetchNameMaps(missingNameMapIds))
        }
        val nameMapsByMappingId: Map<Long, Map<Long, String>> = cachedNameMaps
        // Hive-partition entries of the same name maps: columns whose value lives in the
        // data-file PATH (`key=value/`) rather than the parquet body. Reuse the maps already
        // fetched during pruning when present, or fetch only for the surviving mapping_ids.
        val partitionNameMapsByMappingId: Map<Long, Map<Long, String>> =
                cachedPartitionNameMaps ?: fetchPartitionNameMaps(mappingIds)

        // Fetch inlined-delete rows for this table at this snapshot, grouped by
        // data_file_id. DuckLake stores small deletes (below DATA_INLINING_ROW_LIMIT)
        // in ducklake_inlined_delete_<tableId>(file_id, row_id, begin_snapshot) rather
        // than as a parquet delete file. The page source merges these positions into
        // the same deleted-row set as parquet delete files. Empty map when the per-table
        // metadata table doesn't exist (common case).
        val inlinedDeletesByFileId: Map<Long, Set<Long>> = if (catalog.hasInlinedDeletes(
                        tableHandle.tableId, tableHandle.snapshotId))
            catalog.getInlinedDeletes(tableHandle.tableId, tableHandle.snapshotId)
        else
            emptyMap()

        val groupedFiles: Map<Long, List<DucklakeDataFile>> = prunedFiles.groupBy { it.dataFileId }
        return groupedFiles.values
                .map { group ->
                    createMergedSplit(group, tableDataPath, fileStatisticsDomain, activeSpec, partitionValuesByFile,
                            nameMapsByMappingId, partitionNameMapsByMappingId, inlinedDeletesByFileId, tableHandle.snapshotId)
                }
    }

    /**
     * Fixed-split sources for the non-data-file handles: metadata tables ($files etc.) and the
     * change-feed PTF scan. Null for ordinary tables.
     */
    private fun specialSplitSource(table: ConnectorTableHandle): ConnectorSplitSource? = when (table) {
        is DucklakeMetadataTableHandle -> {
            DucklakeSnapshotResolver.requireActiveSnapshot(catalog, table.snapshotId)
            FixedSplitSource(listOf(DucklakeMetadataSplit(
                    table.baseTableId,
                    table.snapshotId,
                    table.metadataTableType)))
        }
        is ChangeFeedTableHandle -> {
            DucklakeSnapshotResolver.requireActiveSnapshot(catalog, table.startSnapshot)
            if (table.endSnapshot != table.startSnapshot) {
                DucklakeSnapshotResolver.requireActiveSnapshot(catalog, table.endSnapshot)
            }
            FixedSplitSource(listOf(ChangeFeedSplit(table.tableId)))
        }
        else -> null
    }

    /**
     * Splits for table-function execution. The change feed is
     * always planned as a table scan via [DucklakeMetadata.applyTableFunction], so this path is
     * never taken; fail clearly if it ever is.
     */
    override fun getSplits(
            transaction: ConnectorTransactionHandle,
            session: ConnectorSession,
            function: io.trino.spi.function.table.ConnectorTableFunctionHandle): ConnectorSplitSource {
        throw IllegalArgumentException("Unknown table function handle: ${function.javaClass.name}")
    }

    private fun fetchNameMaps(mappingIds: Set<Long>): Map<Long, Map<Long, String>> =
        if (mappingIds.isEmpty()) mapOf() else catalog.getNameMaps(mappingIds)

    private fun fetchPartitionNameMaps(mappingIds: Set<Long>): Map<Long, Map<Long, String>> =
        if (mappingIds.isEmpty()) mapOf() else catalog.getPartitionNameMaps(mappingIds)

    /**
     * Drops data files whose catalog column stats prove that no row can satisfy [predicate]. Trino's
     * `SplitSourceFactory` calls `getSplits` with a `TupleDomain.all()` summary, so the domains that
     * matter arrive through [DucklakeTableHandle.unenforcedPredicate], which [predicate] is intersected
     * with. A column only prunes when [DucklakeStatsPredicateNormalizer] can render its bounds exactly
     * for the stored DuckLake type; anything else retains every file.
     */
    private fun pruneDataFiles(
            dataFiles: List<DucklakeDataFile>,
            transaction: ConnectorTransactionHandle?,
            tableHandle: DucklakeTableHandle,
            predicate: TupleDomain<DucklakeColumnHandle>,
            storedColumnsProvider: () -> Map<Long, DucklakeColumn>,
            partitionNameMapsProvider: () -> Map<Long, Map<Long, String>>,
            session: ConnectorSession?,
            tableDataPath: String,
            cachedNameMaps: MutableMap<Long, Map<Long, String>>): List<DucklakeDataFile> {
        if (dataFiles.isEmpty() || predicate.isAll) {
            return dataFiles
        }
        if (predicate.isNone) {
            return listOf()
        }

        if (readStrategy.skipsCatalogStatsPruning) return dataFiles

        val candidates: List<Pair<DucklakeColumnHandle, Range>> = SplitStatisticsPredicates.statsPruningSpans(predicate) ?: return listOf()
        if (candidates.isEmpty()) {
            return dataFiles
        }

        val storedColumns: Map<Long, DucklakeColumn> = storedColumnsProvider()
        val partitionNameMaps: Map<Long, Map<Long, String>> = partitionNameMapsProvider()
        val primaryFileById: Map<Long, DucklakeDataFile> = dataFiles.associateBy { it.dataFileId }
        val candidateFileIds: MutableSet<Long> = primaryFileById.keys.toMutableSet()
        var pruningApplied = false
        var statsGuardSession: DucklakeCatalogStatsGuard.Session? = null

        // Evaluate unguarded predicates first to narrow candidateFileIds before any bounded
        // footer check on decimal or floating-point columns.
        val orderedCandidates = candidates.sortedBy { DucklakeCatalogStatsGuard.requiresGuard(it.first) }
        val guardedColumns = orderedCandidates.map { it.first }.filter { DucklakeCatalogStatsGuard.requiresGuard(it) }

        // Lazy, so each range is rendered just before its catalog query, as the loop reaches it.
        val ranges = orderedCandidates.asSequence().mapNotNull { (column, span) ->
            storedColumns[column.columnId]?.let { stored -> SplitStatisticsPredicates.statsRange(column, span, stored)?.let { Triple(column, stored, it) } }
        }
        for ((column, stored, range) in ranges) {
            val matchingFileIds: Set<Long> = catalog.findDataFileIdsInRange(
                    tableHandle.tableId,
                    tableHandle.snapshotId,
                    range).toSet()
            pruningApplied = true
            val guardSession = if (DucklakeCatalogStatsGuard.requiresGuard(column)) {
                val missingIds = DucklakeCatalogStatsGuard.missingExcludedNameMapIds(
                        candidateFileIds, matchingFileIds, stored.beginSnapshot, primaryFileById, cachedNameMaps)
                if (missingIds.isNotEmpty()) {
                    cachedNameMaps.putAll(fetchNameMaps(missingIds))
                }
                statsGuardSession ?: catalogStatsGuard.newSessionForTransaction(
                        transactionManager, transaction, session, tableDataPath, guardedColumns, cachedNameMaps) {
                    catalog.getTableColumns(tableHandle.tableId, it)
                }.also { statsGuardSession = it }
            }
            else {
                null
            }
            // A file written before the column's current version began may carry stats text of an
            // earlier type (e.g. FLOAT bounds the catalog keeps verbatim across a REAL -> DOUBLE
            // promotion); parsing it under the current type is not exact, so such a file is kept.
            // Likewise, a Hive-mapped column's values come from the decoded path rather than
            // parquet body stats, so never drop it on stale catalog column-stats bounds.
            candidateFileIds.removeIf { fileId ->
                val file = primaryFileById.getValue(fileId)
                val isHiveMapped = file.mappingId?.let { partitionNameMaps[it]?.containsKey(column.columnId) } == true
                fileId !in matchingFileIds &&
                        file.beginSnapshot >= stored.beginSnapshot &&
                        !isHiveMapped &&
                        (guardSession == null || guardSession.canSafelyExclude(file, column, range))
            }

            if (candidateFileIds.isEmpty()) {
                log.debug("Pruned all data files for table %s using column %s", tableHandle.tableName, column.columnName)
                return listOf()
            }
        }

        if (!pruningApplied) {
            return dataFiles
        }

        val prunedDataFiles: List<DucklakeDataFile> = dataFiles.filter { it.dataFileId in candidateFileIds }
        log.debug("Pruned data files from %d to %d for table %s", dataFiles.size, prunedDataFiles.size, tableHandle.tableName)
        return prunedDataFiles
    }

    /**
     * Prune data files by a predicate on the `$path` virtual column (e.g. `WHERE "$path" = '…'`
     * or an IN-list). `$path` is not a partition column, so its domain lands in
     * [DucklakeTableHandle.unenforcedPredicate]; we evaluate each file's RESOLVED path (the same
     * value the `$path` virtual exposes) against that domain. Purely an optimization — the engine
     * re-applies the predicate above the scan (it's unenforced), so retaining an extra file is safe.
     *
     * Only data files are pruned here; inlined splits (whose `$path` is NULL) are
     * left to the engine's filter — they are small and few, so pruning them isn't worth the code.
     */
    private fun pruneByPath(
            dataFiles: List<DucklakeDataFile>,
            tableHandle: DucklakeTableHandle,
            tableDataPath: String): List<DucklakeDataFile> {
        val pathDomain: Domain = tableHandle.unenforcedPredicate.domains.orElse(emptyMap()).entries
                .firstOrNull { it.key.virtualKind() == VirtualKind.PATH }
                ?.value
                ?: return dataFiles
        if (pathDomain.isAll) {
            return dataFiles
        }
        return dataFiles.filter { df ->
            val resolvedPath: String = pathResolver.resolveFilePath(df.path, df.pathIsRelative, tableDataPath)
            pathDomain.includesNullableValue(Slices.utf8Slice(resolvedPath))
        }
    }

    private class PartitionPruneResult(
            val files: List<DucklakeDataFile>,
            val activeSpecs: List<DucklakePartitionSpec>? = null,
            val filePartitionValues: Map<Long, List<DucklakeFilePartitionValue>>? = null,
            val lookedUpFileIds: Set<Long> = emptySet())

    private fun pruneByPartitionValues(
            dataFiles: List<DucklakeDataFile>,
            tableHandle: DucklakeTableHandle,
            tableDataPath: String,
            storedColumnsProvider: () -> Map<Long, DucklakeColumn>,
            partitionNameMapsProvider: () -> Map<Long, Map<Long, String>>,
            accounting: SplitPlanningAccounting?): PartitionPruneResult {
        val enforced: TupleDomain<DucklakeColumnHandle> = tableHandle.enforcedPredicate
        if (enforced.isAll) {
            return PartitionPruneResult(dataFiles)
        }
        if (enforced.isNone) {
            return PartitionPruneResult(listOf())
        }
        if (dataFiles.isEmpty()) {
            return PartitionPruneResult(dataFiles)
        }

        val allFilesHavePartitionId = dataFiles.all { it.partitionId != null }
        val activeSpecs: List<DucklakePartitionSpec>?
        val specs: List<DucklakePartitionSpec>
        if (allFilesHavePartitionId && planningReads.supportsByIdPartitionSpecs()) {
            val partitionIds = dataFiles.mapNotNull { it.partitionId }.distinct()
            activeSpecs = null
            specs = planningReads.loadPartitionSpecsByIds(tableHandle, partitionIds, accounting)
        }
        else {
            val loaded = planningReads.loadActivePartitionSpecs(tableHandle, accounting)
            activeSpecs = loaded
            specs = loaded
        }
        if (specs.isEmpty()) {
            return PartitionPruneResult(dataFiles, activeSpecs)
        }

        val storedColumns: Map<Long, DucklakeColumn> = storedColumnsProvider()
        val partitionNameMaps: Map<Long, Map<Long, String>> = partitionNameMapsProvider()
        val partKeysBySpecId: Map<Long, Map<Long, List<PartitionKeyMapping>>> = specs.associate { spec ->
            spec.partitionId to partitionKeysByColumn(spec)
        }
        val singleSpecPartKeys: Map<Long, List<PartitionKeyMapping>>? =
                if (specs.size == 1 && activeSpecs != null) partKeysBySpecId.getValue(specs.single().partitionId) else null

        val candidateFilesForLookup: List<DucklakeDataFile> = dataFiles.filter { file ->
            val pid = file.partitionId
            if (pid != null) pid in partKeysBySpecId else singleSpecPartKeys != null
        }
        val candidateFileIdsForLookup: Set<Long> = candidateFilesForLookup.map { it.dataFileId }.toSet()
        val filePartValues: Map<Long, List<DucklakeFilePartitionValue>> =
                planningReads.loadFilePartitionValues(tableHandle, candidateFilesForLookup, accounting)

        // Partition-evolution guard (see buildIdentityPartitionValues): a file's partition
        // values are keyed by the key indices of the spec it was written under, and specs
        // number keys from 0. Match each file strictly against its own spec's mappings.
        val dataFileById: Map<Long, DucklakeDataFile> = dataFiles.associateBy { it.dataFileId }
        val parsedPathCache: MutableMap<Long, DucklakeHivePartitionCodec.ParsedHivePath> = hashMapOf()

        val candidateFileIds: MutableSet<Long> = dataFileById.keys.toMutableSet()

        for (entry in enforced.getDomains().orElse(mapOf<DucklakeColumnHandle, Domain>()).entries) {
            val column: DucklakeColumnHandle = entry.key
            val domain: Domain = entry.value
            // A file written before the partition column's current catalog version may carry
            // partition text formatted under an earlier type (e.g. FLOAT "0.1" kept verbatim
            // across REAL -> DOUBLE); keep it conservatively just as catalog-stats pruning does.
            val columnBeginSnapshot: Long = storedColumns[column.columnId]?.beginSnapshot ?: Long.MAX_VALUE

            candidateFileIds.removeIf { fileId ->
                val file = dataFileById.getValue(fileId)
                if (file.beginSnapshot < columnBeginSnapshot) {
                    return@removeIf false
                }
                val filePartitionId: Long? = file.partitionId
                val specPartKeys: Map<Long, List<PartitionKeyMapping>> = when {
                    filePartitionId != null -> partKeysBySpecId[filePartitionId] ?: return@removeIf false
                    singleSpecPartKeys != null -> singleSpecPartKeys
                    else -> return@removeIf false
                }
                val mappings: List<PartitionKeyMapping> = specPartKeys[column.columnId] ?: return@removeIf false
                val values: List<DucklakeFilePartitionValue> = filePartValues.getOrDefault(fileId, listOf())
                val filePartitionNameMap: Map<Long, String> = file.mappingId?.let { partitionNameMaps[it] } ?: emptyMap()
                val hiveSourceName: String? = filePartitionNameMap[column.columnId]
                val parsedPathProvider: () -> DucklakeHivePartitionCodec.ParsedHivePath = {
                    parsedPathCache.computeIfAbsent(fileId) {
                        val resolved = pathResolver.resolveFilePath(file.path, file.pathIsRelative, tableDataPath)
                        DucklakeHivePartitionCodec.parsePath(resolved)
                    }
                }
                mappings.any { mapping ->
                    transformExcludesFile(
                            column,
                            domain,
                            mapping,
                            values,
                            hiveSourceName,
                            filePartitionNameMap.values,
                            parsedPathProvider)
                }
            }

            if (candidateFileIds.isEmpty()) {
                log.debug("Pruned all data files by partition values for table %s", tableHandle.tableName)
                return PartitionPruneResult(listOf(), activeSpecs, filePartValues, candidateFileIdsForLookup)
            }
        }

        val result: List<DucklakeDataFile> = dataFiles.filter { it.dataFileId in candidateFileIds }
        log.debug("Partition pruning: %d -> %d files for table %s", dataFiles.size, result.size, tableHandle.tableName)
        return PartitionPruneResult(result, activeSpecs, filePartValues, candidateFileIdsForLookup)
    }

    /**
     * columnId -> list of (partitionKeyIndex, transform) for all fields in [spec]. A single column
     * can have multiple transforms (e.g., year + month on the same date column, or identity + bucket).
     */
    private fun partitionKeysByColumn(spec: DucklakePartitionSpec): Map<Long, List<PartitionKeyMapping>> {
        val columnToPartKeys: MutableMap<Long, MutableList<PartitionKeyMapping>> = mutableMapOf()
        for (field in spec.fields) {
            columnToPartKeys.getOrPut(field.columnId) { mutableListOf() }
                    .add(PartitionKeyMapping(field.partitionKeyIndex, field.transform))
        }
        return columnToPartKeys
    }

    private fun transformExcludesFile(
            column: DucklakeColumnHandle,
            domain: Domain,
            mapping: PartitionKeyMapping,
            values: List<DucklakeFilePartitionValue>,
            hiveSourceName: String?,
            allMappedSourceNames: Collection<String>,
            parsedPathProvider: () -> DucklakeHivePartitionCodec.ParsedHivePath): Boolean {
        if (!DucklakeFilterPushdown.supportsPartitionPruning(mapping.transform, column.columnType)) {
            return false
        }
        val partEntry: DucklakeFilePartitionValue = values.firstOrNull { v -> v.partitionKeyIndex == mapping.keyIndex }
                ?: return false
        if (hiveSourceName != null) {
            return hiveTransformExcludesFile(
                    column,
                    domain,
                    mapping,
                    partEntry.partitionValue,
                    hiveSourceName,
                    allMappedSourceNames,
                    parsedPathProvider())
        }
        // NULL partition value: for IDENTITY every row's source value is NULL, so a domain
        // excluding NULL definitively excludes the file. Temporal transforms (year/month/day/hour)
        // also map non-NULL DuckDB DATE/TIMESTAMP infinity and -infinity to NULL, so a NULL
        // temporal partition value cannot prove the file holds only NULLs — keep it conservatively.
        val partValue: String = partEntry.partitionValue
                ?: return mapping.transform.isIdentity() && !domain.isNullAllowed
        return !partitionValueMatchesDomain(column.columnType, partValue, domain, mapping.transform)
    }

    /**
     * Partition pruning for a Hive-mapped (`is_partition = true`) column. Uses the decoded path
     * value consistently with projection — including pre-RV-16 legacy imports where the catalog
     * recorded raw escaped text (`us%20east`) or literal `__HIVE_DEFAULT_PARTITION__`. When
     * path/catalog agreement cannot be established (missing/ambiguous path segment, non-identity
     * transform, or contradictory catalog text), retains the file conservatively rather than
     * trusting stale catalog values.
     */
    private fun hiveTransformExcludesFile(
            column: DucklakeColumnHandle,
            domain: Domain,
            mapping: PartitionKeyMapping,
            catalogValue: String?,
            hiveSourceName: String,
            allMappedSourceNames: Collection<String>,
            parsedPath: DucklakeHivePartitionCodec.ParsedHivePath): Boolean {
        if (!mapping.transform.isIdentity()) {
            return false
        }
        val matched = parsedPath.lookupMapped(hiveSourceName, allMappedSourceNames) as? DucklakeHivePartitionCodec.LookupResult.Matched
                ?: return false
        val hiveEntry = matched.entry
        if (!hivePathAgreesWithCatalog(column.columnType, hiveEntry, catalogValue)) {
            return false
        }
        val decodedValue = hiveEntry.value ?: return !domain.isNullAllowed
        return !partitionValueMatchesDomain(column.columnType, decodedValue, domain, mapping.transform)
    }

    private fun partitionValueMatchesDomain(
            columnType: Type,
            partitionValue: String,
            domain: Domain,
            transform: DucklakePartitionTransform): Boolean {
        try {
            if (transform.isIdentity()) {
                return identityPartitionValueMatchesDomain(columnType, partitionValue, domain)
            }
            if (transform.isTemporal()) {
                return DucklakeTemporalPartitionMatcher.partitionValueMatchesDomain(
                        columnType,
                        partitionValue,
                        domain,
                        transform,
                        temporalPartitionEncoding,
                        temporalPartitionEncodingReadLeniency)
            }
            return true // unknown/non-pruning transform — don't prune
        }
        catch (_: RuntimeException) {
            return true // parse failure — don't prune to avoid false negatives
        }
    }

    /**
     * Matches an identity partition value against [domain]. For `TIMESTAMP` and `TIMESTAMPTZ`,
     * unsigned or `+`-prefixed positive-year values without an explicit `(BC)` era marker are
     * ambiguous with legacy Trino metadata (where `yyyy` formatted year `0` as `0001`, `-43` as
     * `0044`, `-9999` as `+10000`, etc.): test both the CE value and, if valid, its legacy BCE
     * counterpart so matching BCE rows are never pruned while CE queries retain exact pruning.
     * Exclude only when at least one valid interpretation proves non-match and no other
     * interpretation matches or is unevaluable; if neither interpretation is valid (e.g.
     * `0002-02-29`), retain conservatively.
     */
    internal fun identityPartitionValueMatchesDomain(
            columnType: Type,
            partitionValue: String,
            domain: Domain): Boolean {
        if (columnType !is TimestampType && columnType !is TimestampWithTimeZoneType) {
            return domain.includesNullableValue(parsePartitionValue(columnType, partitionValue))
        }
        val legacyBce = DucklakeTimestampValues.legacyBceCounterpart(
                partitionValue,
                withTimeZone = columnType is TimestampWithTimeZoneType)
        val primary = DucklakeTimestampValues.parseForPruning(columnType, partitionValue)
        val primaryValid = when (primary) {
            is ParsedIdentityTimestamp.Value -> {
                if (domain.includesNullableValue(primary.nativeValue)) {
                    return true
                }
                true
            }
            ParsedIdentityTimestamp.InvalidCalendarDate -> false
            ParsedIdentityTimestamp.Unevaluable -> return true
        }
        if (legacyBce == null) {
            return !primaryValid
        }
        return when (val bce = DucklakeTimestampValues.parseForPruning(columnType, legacyBce)) {
            is ParsedIdentityTimestamp.Value -> domain.includesNullableValue(bce.nativeValue)
            ParsedIdentityTimestamp.InvalidCalendarDate -> !primaryValid
            ParsedIdentityTimestamp.Unevaluable -> true
        }
    }

    /**
     * True when the joined delete-file format may carry embedded deletion snapshots. Upstream
     * applies `_ducklake_internal_snapshot_id <= S` whenever that column is present and never
     * gates it on catalog `partial_max`; flush-written files can carry several snapshots while
     * leaving `partial_max` NULL. The readers fall back to the full union when the Parquet column
     * (or Puffin per-blob property) is absent, so supplying [snapshotId] is safe for legacy files.
     */
    private fun needsPartialDeleteSnapshotFilter(df: DucklakeDataFile): Boolean {
        val deleteFormat = df.deleteFileFormat?.lowercase(Locale.ROOT)
        return deleteFormat == "parquet" || deleteFormat == "puffin"
    }

    private data class PartitionKeyMapping(val keyIndex: Int, val transform: DucklakePartitionTransform)

    private fun createMergedSplit(
            dataFileGroup: List<DucklakeDataFile>,
            tableDataPath: String,
            fileStatisticsDomain: TupleDomain<DucklakeColumnHandle>,
            activePartitionSpec: Optional<DucklakePartitionSpec>,
            partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>>,
            nameMapsByMappingId: Map<Long, Map<Long, String>>,
            partitionNameMapsByMappingId: Map<Long, Map<Long, String>>,
            inlinedDeletesByFileId: Map<Long, Set<Long>>,
            snapshotId: Long): DucklakeSplit {
        val primary: DucklakeDataFile = dataFileGroup.first()
        val dataFilePath: String = pathResolver.resolveFilePath(primary.path, primary.pathIsRelative, tableDataPath)

        // Collect all delete file paths from the group (multiple delete files for same
        // data file) together with each delete file's footer-size hint. Built in a single
        // pass so resolved paths line up with their catalog-recorded footer sizes; paths
        // are still deduplicated, and when duplicates carry different (or absent) hints we
        // prefer the first recorded positive hint.
        val deleteFileFooterSizes: LinkedHashMap<String, Long> = linkedMapOf()
        val deleteFileSnapshotFilters: LinkedHashMap<String, Long> = linkedMapOf()
        for (df in dataFileGroup) {
            val deleteFilePath = df.deleteFilePath ?: continue
            val resolvedDeletePath: String = pathResolver.resolveFilePath(
                    deleteFilePath,
                    df.deleteFilePathIsRelative ?: false,
                    tableDataPath)
            val hint: Long = df.deleteFileFooterSize ?: 0L
            deleteFileFooterSizes.merge(resolvedDeletePath, hint) { existing, incoming -> if (existing > 0) existing else incoming }
            // Always offer the read snapshot for formats that may embed per-deletion snapshots.
            // The reader applies it only when the marker exists; this cannot be inferred from
            // partial_max (upstream flush files can leave partial_max NULL).
            if (needsPartialDeleteSnapshotFilter(df)) {
                deleteFileSnapshotFilters[resolvedDeletePath] = snapshotId
            }
        }
        val deleteFilePaths: List<String> = deleteFileFooterSizes.keys.toList()

        val partitionValuesByColumnId: Map<Long, String?> = resolvePartitionValuesByColumnId(
                primary,
                dataFilePath,
                activePartitionSpec,
                partitionValuesByFile,
                partitionNameMapsByMappingId)

        val hasNameMap: Boolean = primary.mappingId != null
        val fieldIdToParquetSourceName: Map<Long, String> = primary.mappingId
                ?.let { mid -> nameMapsByMappingId.getOrDefault(mid, mapOf()) }
                ?: mapOf()
        val hivePartitionColumnIds: Set<Long> = primary.mappingId
                ?.let { mid -> partitionNameMapsByMappingId[mid]?.keys }
                ?.toSet()
                ?: emptySet()

        @Suppress("UNCHECKED_CAST")
        val inlinedDeletedRowPositions: Set<Long> = inlinedDeletesByFileId.getOrDefault(primary.dataFileId, emptySet<Long>()) as Set<Long>

        val affinityKey: Optional<String> = splitAffinityProvider.getKey(dataFilePath, 0L, primary.fileSizeBytes)

        // Partial (cross-snapshot compacted) file holding rows newer than this read → the page
        // source must drop rows whose _ducklake_internal_snapshot_id > snapshotId. partial_max <=
        // snapshotId means every row is valid → no filter.
        val partialMax: Long? = primary.partialMax
        val snapshotFilterMax: Long? = if (partialMax != null && partialMax > snapshotId) snapshotId else null

        return DucklakeSplit(
                dataFilePath,
                deleteFilePaths,
                primary.rowIdStart,
                primary.recordCount,
                primary.fileSizeBytes,
                primary.fileFormat,
                fileStatisticsDomain,
                primary.footerSize,
                deleteFileFooterSizes,
                partitionValuesByColumnId,
                fieldIdToParquetSourceName,
                inlinedDeletedRowPositions,
                affinityKey,
                primary.beginSnapshot,
                snapshotFilterMax,
                deleteFileSnapshotFilters,
                primary.dataFileId,
                hasNameMap,
                hivePartitionColumnIds)
    }

    /**
     * Defensive gate for a partial DELETE file in a format we cannot snapshot-filter. Partial DATA
      * files and partial PARQUET + PUFFIN delete files are filtered on read (via
     * [DucklakeSplit.snapshotFilterMax] / [DucklakeSplit.deleteFileSnapshotFilters]); this only
     * fires for an unknown delete-file format (which [validateDeleteFileFormats] also rejects). See
     * dev-docs/DESIGN-maintenance.md § 6.
     */
    private fun validateNoUnfilterablePartialFiles(tableHandle: DucklakeTableHandle) {
        if (catalog.hasPartialDeleteFilesRequiringSnapshotFilter(tableHandle.tableId, tableHandle.snapshotId)) {
            throw TrinoException(NOT_SUPPORTED, String.format(
                    "Table %s.%s has a cross-snapshot consolidated delete file in an unsupported format whose " +
                            "deletions extend beyond snapshot %d. Read at the latest snapshot, or expire old snapshots.",
                    tableHandle.schemaName,
                    tableHandle.tableName,
                    tableHandle.snapshotId))
        }
    }

    /**
     * The `column_id → partition value` map used to constant-fill partition columns absent from a
     * file's parquet body. Merges IDENTITY-transform active-spec values (from
     * `ducklake_file_partition_value`) with Hive-mapped columns (`is_partition` name-map entries,
     * decoded from the file PATH). Decoded Hive path values take precedence for Hive-mapped fields
     * (so pre-RV-16 legacy imports with raw escaped catalog text or literal
     * `__HIVE_DEFAULT_PARTITION__` project the same decoded value used for pruning), while
     * active-spec catalog values remain authoritative for non-Hive fields. Both sources preserve
     * three distinct states: absent key (eligible for `initialDefault`), key -> `null` (explicit
     * SQL NULL), and key -> `""` (empty string).
     */
    internal fun resolvePartitionValuesByColumnId(
            primary: DucklakeDataFile,
            dataFilePath: String,
            activePartitionSpec: Optional<DucklakePartitionSpec>,
            partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>>,
            partitionNameMapsByMappingId: Map<Long, Map<Long, String>>): Map<Long, String?> {
        val identityPartitionValues: Map<Long, String?> = buildIdentityPartitionValues(
                primary.dataFileId,
                primary.partitionId,
                activePartitionSpec,
                partitionValuesByFile)
        val hivePartitionValues: Map<Long, String?> = primary.mappingId
                ?.let { mid -> partitionNameMapsByMappingId[mid] }
                ?.let { partitionKeysByColumnId -> parseHivePartitionColumnValues(dataFilePath, partitionKeysByColumnId) }
                ?: mapOf()
        return when {
            hivePartitionValues.isEmpty() -> identityPartitionValues
            identityPartitionValues.isEmpty() -> hivePartitionValues
            else -> identityPartitionValues + hivePartitionValues
        }
    }

    companion object {
        private val log: Logger = Logger.get(DucklakeSplitManager::class.java)

        /**
         * Reject unsupported data-file formats rather than skip files and silently under-return rows.
         */
        private fun validateDataFileFormats(dataFiles: List<DucklakeDataFile>, tableHandle: DucklakeTableHandle) {
            for (dataFile in dataFiles) {
                val format: String = dataFile.fileFormat
                if (!"parquet".equals(format, ignoreCase = true)) {
                    throw TrinoException(NOT_SUPPORTED, String.format(
                            "Table %s.%s references a data file with format '%s', but this connector reads only " +
                                    "parquet data files. The duckdb/vortex/lance data-file formats were removed " +
                                    "(see brikk/duckbridge). Recreate the table as parquet to read it here. (file: %s)",
                            tableHandle.schemaName,
                            tableHandle.tableName,
                            format,
                            dataFile.path))
                }
            }
        }

        /**
         * Reject snapshots that reference delete files in formats this connector cannot read.
         * Today `parquet` positional delete files and `puffin` deletion-vector
         * files (DuckLake's Roaring-bitmap format, written when `write_deletion_vectors`
         * is enabled) are both supported. Anything else fails the query rather than silently
         * skipping deletes — a missed delete returns rows that should not be visible.
         */
        private fun validateDeleteFileFormats(dataFiles: List<DucklakeDataFile>, tableHandle: DucklakeTableHandle) {
            val deleteFileFormat: String = dataFiles.firstNotNullOfOrNull { dataFile ->
                dataFile.deleteFileFormat?.takeUnless { it.lowercase(Locale.ROOT) in READABLE_DELETE_FILE_FORMATS }
            } ?: return
            throw TrinoException(NOT_SUPPORTED, String.format(
                    "Table %s.%s references a delete file with format '%s', which this connector cannot read. " +
                            "Supported formats are 'parquet' (positional delete files) and 'puffin' (DuckLake " +
                            "deletion-vector files). Compact the table to materialize deletes before reading.",
                    tableHandle.schemaName,
                    tableHandle.tableName,
                    deleteFileFormat))
        }

        private val READABLE_DELETE_FILE_FORMATS: Set<String> = setOf("parquet", "puffin")

        private fun parsePartitionValue(type: Type, value: String): Any =
            DucklakePartitionValueParser.parseIdentity(type, value)

        /**
         * True when the catalog's stored `partition_value` agrees with the decoded Hive path
         * segment: either exact decoded match (new imports, including `null == null` and `"" == ""`),
         * exact raw-segment match (pre-RV-16 legacy imports storing raw `us%20east` or literal
         * `__HIVE_DEFAULT_PARTITION__`), or typed value equivalence for non-VARCHAR columns.
         * Contradictory or unparseable pairs return `false` so pruning retains the file safely.
         */
        internal fun hivePathAgreesWithCatalog(
                columnType: Type,
                hiveEntry: DucklakeHivePartitionCodec.HivePartitionEntry,
                catalogValue: String?): Boolean {
            if (catalogValue == hiveEntry.value || catalogValue == hiveEntry.rawValue) {
                return true
            }
            if (catalogValue == null || hiveEntry.value == null || columnType is VarcharType) {
                return false
            }
            return try {
                DucklakePartitionValueParser.parseIdentity(columnType, catalogValue) ==
                        DucklakePartitionValueParser.parseIdentity(columnType, hiveEntry.value)
            }
            catch (_: IllegalArgumentException) {
                false
            }
            catch (_: ArithmeticException) {
                false
            }
            catch (_: DateTimeException) {
                false
            }
        }

        /**
         * Extract this file's hive-partition column values from its PATH using the shared
         * [DucklakeHivePartitionCodec.parsePath] contract. [partitionKeysByColumnId] maps each
         * partition column's catalog `column_id` to its path key (the name-map `source_name`
         * recorded at add_files time — rename-safe because it is keyed by `column_id`).
         * Returns `column_id → decoded value`: `__HIVE_DEFAULT_PARTITION__` maps to explicit
         * `null` (so `initialDefault` never replaces it), empty `key=` maps to `""`, and a key
         * absent from the path is omitted.
         */
        internal fun parseHivePartitionColumnValues(
                dataFilePath: String,
                partitionKeysByColumnId: Map<Long, String>): Map<Long, String?> {
            if (partitionKeysByColumnId.isEmpty()) {
                return mapOf()
            }
            val parsedPath: DucklakeHivePartitionCodec.ParsedHivePath =
                    DucklakeHivePartitionCodec.parsePath(dataFilePath)
            if (parsedPath.isEmpty()) {
                return mapOf()
            }
            val claimedRawKeys = parsedPath.claimedRawKeysLower(partitionKeysByColumnId.values)
            val out: MutableMap<Long, String?> = linkedMapOf()
            for ((columnId, sourceName) in partitionKeysByColumnId) {
                val matched = parsedPath.lookup(sourceName, claimedRawKeys) as? DucklakeHivePartitionCodec.LookupResult.Matched
                        ?: continue
                out[columnId] = matched.entry.value
            }
            return out
        }

        /**
         * Build the per-file `columnId -> partitionValue` map for IDENTITY-transform
         * partition fields. Skip non-identity transforms — their stored value is derived
         * (e.g. `year(date)` = 2024 or `bucket(N, x)` = 3) and can't be projected back as
         * the original column. Explicit SQL NULL entries are preserved as `columnId -> null`
         * (distinct from absent keys) so projection never substitutes `initialDefault`.
         */
        internal fun buildIdentityPartitionValues(
                dataFileId: Long,
                filePartitionId: Long?,
                activePartitionSpec: Optional<DucklakePartitionSpec>,
                partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>>): Map<Long, String?> {
            if (activePartitionSpec.isEmpty) {
                return mapOf()
            }
            val spec: DucklakePartitionSpec = activePartitionSpec.get()
            // Partition-evolution guard. A file's stored partition values are keyed by the
            // partition_key_index of the spec the file was WRITTEN under, and every spec
            // numbers its keys from 0. ducklake_file_partition_value carries no partition_id,
            // so the only safe keyIndex->columnId mapping is the file's own spec. When the
            // file was written under a different (e.g. retired) spec than the active one,
            // mapping its values through the active spec would constant-fill the wrong
            // column — so decline to fill rather than surface corrupt data. The page source
            // then reads the column from the file body (or yields NULL). A file with no
            // partition_id trusts the active spec — unpartitioned files carry no partition values.
            if (filePartitionId != null && filePartitionId != spec.partitionId) {
                return mapOf()
            }
            val values: List<DucklakeFilePartitionValue> = partitionValuesByFile.getOrDefault(dataFileId, listOf())
            if (values.isEmpty()) {
                return mapOf()
            }
            val byKeyIndex: MutableMap<Int, String?> = mutableMapOf()
            for (v in values) {
                byKeyIndex[v.partitionKeyIndex] = v.partitionValue
            }
            val out: MutableMap<Long, String?> = linkedMapOf()
            for (field in spec.fields) {
                if (field.transform != DucklakePartitionTransform.IDENTITY) {
                    continue
                }
                if (field.partitionKeyIndex in byKeyIndex) {
                    out[field.columnId] = byKeyIndex[field.partitionKeyIndex]
                }
            }
            return out
        }
    }
}

/** Pure conversion of Trino predicate domains to supported catalog pruning ranges. */
private object SplitStatisticsPredicates {
    /** The span of each real column's domain that can prune, or null when a domain admits no value. */
    fun statsPruningSpans(predicate: TupleDomain<DucklakeColumnHandle>): List<Pair<DucklakeColumnHandle, Range>>? {
        val domains: Map<DucklakeColumnHandle, Domain> = predicate.domains.orElseThrow()
                .filterKeys { !it.isVirtual() && !it.isRowIdColumn() }
        if (domains.values.any { it.isNone }) {
            return null
        }
        return domains.mapNotNull { (column, domain) -> spanOf(domain)?.let { column to it } }
    }

    /** The catalog stats range for [span], or null when its bounds cannot be rendered exactly for the stored type. */
    fun statsRange(column: DucklakeColumnHandle, span: Range, stored: DucklakeColumn): ColumnRangePredicate? {
        if (!DucklakeStatsPredicateNormalizer.supports(column.columnType, stored.columnType)) {
            return null
        }
        val minValue: String? = span.lowValue.orElse(null)?.let { DucklakeStatsPredicateNormalizer.toStatText(column.columnType, it) }
        val maxValue: String? = span.highValue.orElse(null)?.let { DucklakeStatsPredicateNormalizer.toStatText(column.columnType, it) }
        if (minValue == null && maxValue == null) {
            return null
        }
        return ColumnRangePredicate(column.columnId, minValue, maxValue)
    }

    /**
     * The span of an orderable, NULL-excluding domain. A domain that admits NULL cannot prune: the
     * catalog range check ignores null counts, so a file holding the matching NULLs alongside
     * out-of-range values would be dropped.
     */
    private fun spanOf(domain: Domain): Range? {
        if (domain.isNullAllowed || domain.values.isAll || domain.values.isNone) {
            return null
        }
        return domain.values.valuesProcessor.transform(
                { ranges -> if (ranges.rangeCount == 0) null else ranges.span },
                { _ -> null },
                { _ -> null })
    }

    fun buildFileStatisticsDomain(constraint: Constraint?): TupleDomain<DucklakeColumnHandle> {
        if (constraint == null) {
            return TupleDomain.all()
        }

        val summary: TupleDomain<ColumnHandle> = constraint.summary
        if (summary.isAll) {
            return TupleDomain.all()
        }
        if (summary.isNone) {
            return TupleDomain.none()
        }

        val domains: Optional<Map<ColumnHandle, Domain>> = summary.getDomains()
        if (domains.isEmpty || domains.get().isEmpty()) {
            return TupleDomain.all()
        }

        val ducklakeDomains: ImmutableMap.Builder<DucklakeColumnHandle, Domain> = ImmutableMap.builder()
        for (entry in domains.get().entries) {
            val key = entry.key
            if (key is DucklakeColumnHandle) {
                ducklakeDomains.put(key, entry.value)
            }
        }

        val result: Map<DucklakeColumnHandle, Domain> = ducklakeDomains.buildOrThrow()
        if (result.isEmpty()) {
            return TupleDomain.all()
        }
        return TupleDomain.withColumnDomains(result)
    }
}
