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
import io.trino.spi.type.DateType
import io.trino.spi.type.TimestampType.TIMESTAMP_NANOS
import io.trino.spi.type.Type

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
    internal val temporalPartitionEncoding: DucklakeTemporalPartitionEncoding = config.getTemporalPartitionEncoding()
    internal val temporalPartitionEncodingReadLeniency: Boolean = config.isTemporalPartitionEncodingReadLeniency()
    private val planningReads = DucklakeSplitPlanningReads(catalog, config, normalSplitLimits)
    private val partitionPruner = DucklakePartitionPruner(
            planningReads,
            pathResolver,
            temporalPartitionEncoding,
            temporalPartitionEncodingReadLeniency)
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
        val pathPruned = pruneByPath(dataFiles, tableHandle, tableDataPath)
        if (pathPruned.isEmpty()) {
            return listOf()
        }
        val nameMapCache = planningReads.newNameMapCache(accounting)
        val partitionPruneResult = partitionPruner.pruneByPartitionValues(
                pathPruned, tableHandle, tableDataPath, storedColumnsProvider, nameMapCache::ensurePartitionNames, accounting)
        val prunedFiles: List<DucklakeDataFile> = pruneDataFiles(
                partitionPruneResult.files,
                transaction,
                tableHandle,
                fileStatisticsDomain,
                storedColumnsProvider,
                nameMapCache,
                session,
                tableDataPath,
                accounting,
                dataFiles.size)
        if (prunedFiles.isEmpty()) {
            return listOf()
        }

        // Pre-fetch partition specs (both active and retired specs referenced by surviving files)
        // plus file partition values for identity-partitioned splits. The page source uses these to
        // constant-fill partition columns when the parquet body omits them (hive-style imports or
        // files written under retired specs).
        val neededPartitionIds: List<Long> = prunedFiles.mapNotNull { it.partitionId }.distinct()
        val hasNullPartitionId: Boolean = prunedFiles.any { it.partitionId == null }
        val specsById: MutableMap<Long, DucklakePartitionSpec> = LinkedHashMap(partitionPruneResult.specsById)
        var loadedActiveSpecs: List<DucklakePartitionSpec>? = partitionPruneResult.activeSpecs
        if (hasNullPartitionId || (!planningReads.supportsByIdPartitionSpecs() && neededPartitionIds.any { it !in specsById })) {
            val activeSpecs = loadedActiveSpecs ?: planningReads.loadActivePartitionSpecs(tableHandle, accounting)
            loadedActiveSpecs = activeSpecs
            for (spec in activeSpecs) {
                specsById.putIfAbsent(spec.partitionId, spec)
            }
        }
        val missingPartitionIds: List<Long> = neededPartitionIds.filter { it !in specsById }
        if (missingPartitionIds.isNotEmpty() && planningReads.supportsByIdPartitionSpecs()) {
            for (spec in planningReads.loadPartitionSpecsByIds(tableHandle, missingPartitionIds, accounting)) {
                specsById[spec.partitionId] = spec
            }
        }
        val fallbackActiveSpec: Optional<DucklakePartitionSpec> =
                if (hasNullPartitionId) Optional.ofNullable(loadedActiveSpecs?.lastOrNull())
                else Optional.empty()
        val projectionFiles: List<DucklakeDataFile> = prunedFiles.filter { file ->
            val spec = file.partitionId?.let { specsById[it] } ?: fallbackActiveSpec.orElse(null)
            spec != null && spec.fields.any { it.transform == DucklakePartitionTransform.IDENTITY }
        }
        val partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>> = if (projectionFiles.isNotEmpty()) {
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

        // Batch-fetch column + Hive-partition name-map entries ONLY for surviving files that carry
        // a mapping_id, reusing any mapping_ids already loaded during pruning and routing released
        // reads through paged SplitPlanningReads charged to the same accounting instance.
        val survivingMappingIds: Set<Long> = prunedFiles.mapNotNull { it.mappingId }.toCollection(linkedSetOf())
        nameMapCache.ensureBoth(survivingMappingIds)
        val nameMapsByMappingId: Map<Long, Map<Long, String>> = nameMapCache.columnNamesByMappingId
        val partitionNameMapsByMappingId: Map<Long, Map<Long, String>> = nameMapCache.partitionNamesByMappingId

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

        val storedColumnsForHive: Map<Long, DucklakeColumn>? =
                if (survivingMappingIds.any { !partitionNameMapsByMappingId[it].isNullOrEmpty() }) storedColumnsProvider() else null

        val groupedFiles: Map<Long, List<DucklakeDataFile>> = prunedFiles.groupBy { it.dataFileId }
        return groupedFiles.values
                .map { group ->
                    val primary = group.first()
                    val fileSpec: Optional<DucklakePartitionSpec> =
                            primary.partitionId?.let { Optional.ofNullable(specsById[it]) } ?: fallbackActiveSpec
                    createMergedSplit(group, tableDataPath, fileStatisticsDomain, fileSpec, partitionValuesByFile,
                            nameMapsByMappingId, partitionNameMapsByMappingId, inlinedDeletesByFileId,
                            tableHandle.snapshotId, storedColumnsForHive)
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
            DucklakeEncryptedCatalogGuard.requireUnencrypted(catalog)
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
            nameMapCache: SplitNameMapCache,
            session: ConnectorSession?,
            tableDataPath: String,
            accounting: SplitPlanningAccounting?,
            activeFileCount: Int): List<DucklakeDataFile> {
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
        val primaryFileById: Map<Long, DucklakeDataFile> = dataFiles.associateBy { it.dataFileId }
        val candidateFileIds: MutableSet<Long> = primaryFileById.keys.toMutableSet()
        var pruningApplied = false
        var statsGuardSession: DucklakeCatalogStatsGuard.Session? = null

        // Evaluate unguarded predicates first to narrow candidateFileIds before footer checks.
        val orderedCandidates = candidates.sortedBy { DucklakeCatalogStatsGuard.requiresGuard(it.first) }
        val guardedColumns = orderedCandidates.map { it.first }.filter { DucklakeCatalogStatsGuard.requiresGuard(it) }

        val ranges = orderedCandidates.asSequence().mapNotNull { (column, span) ->
            val stored = storedColumns[column.columnId] ?: return@mapNotNull null
            val range = SplitStatisticsPredicates.statsRange(column, span, stored) ?: return@mapNotNull null
            CatalogPruningRange(column, stored, span, range)
        }
        for (candidate in ranges) {
            val column = candidate.column
            val stored = candidate.stored
            val range = candidate.predicate
            val matchingFileIds: Set<Long> = catalog.findDataFileIdsInRange(
                    tableHandle.tableId,
                    tableHandle.snapshotId,
                    range).toSet()
            pruningApplied = true
            // Only files that this range would exclude (and that meet the current column version)
            // need Hive-partition or column name maps; kept files and already-excluded files need none.
            val excludedFiles = candidateFileIds.asSequence()
                    .filter { it !in matchingFileIds }
                    .map { primaryFileById.getValue(it) }
                    .filter { it.beginSnapshot >= stored.beginSnapshot }
                    .toList()
            if (excludedFiles.isEmpty()) continue
            val excludedMappingIds = excludedFiles.mapNotNullTo(linkedSetOf()) { it.mappingId }
            val partitionNameMaps: Map<Long, Map<Long, String>> =
                    if (excludedMappingIds.isEmpty()) emptyMap() else nameMapCache.ensurePartitionNames(excludedMappingIds)
            val temporalRisk = if (DucklakeCatalogStatsGuard.isTemporal(column)) {
                suspectTemporalStats(tableHandle, column, candidate.span, range,
                        excludedFiles.mapTo(hashSetOf()) { it.dataFileId }, activeFileCount, accounting)
            }
            else {
                null
            }
            val needsGuard = temporalRisk?.let { risk -> excludedFiles.any { risk.requiresFooter(it.dataFileId) } }
                    ?: DucklakeCatalogStatsGuard.requiresGuard(column)
            val guardSession = if (needsGuard) {
                if (excludedMappingIds.isNotEmpty()) {
                    nameMapCache.ensureColumnNames(excludedMappingIds)
                }
                statsGuardSession ?: catalogStatsGuard.newSessionForTransaction(
                        transactionManager, transaction, session, tableDataPath, guardedColumns,
                        nameMapCache.columnNamesByMappingId) {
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
                        (guardSession == null || guardSession.canSafelyExclude(
                                file, column, range, temporalRisk?.requiresFooter(fileId) == true))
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

    private data class CatalogPruningRange(
            val column: DucklakeColumnHandle,
            val stored: DucklakeColumn,
            val span: Range,
            val predicate: ColumnRangePredicate)

    private data class TemporalStatsRisk(
            val suspectFileIds: Set<Long> = emptySet(),
            val boundsUnverified: Boolean = false) {
        fun requiresFooter(fileId: Long): Boolean = boundsUnverified || fileId in suspectFileIds
    }

    private fun suspectTemporalStats(
            table: DucklakeTableHandle,
            column: DucklakeColumnHandle,
            span: Range,
            range: ColumnRangePredicate,
            excludedFileIds: Set<Long>,
            activeFileCount: Int,
            accounting: SplitPlanningAccounting?): TemporalStatsRisk {
        val opaqueLow = !span.isLowUnbounded && range.minValue == null
        val opaqueHigh = !span.isHighUnbounded && range.maxValue == null
        if (opaqueLow || opaqueHigh) {
            return TemporalStatsRisk(boundsUnverified = true)
        }
        val suspect = mutableSetOf<Long>()
        if (range.minValue != null) {
            // The catalog can exclude on a known max even when the file's min is opaque (or year zero).
            val withOpaqueMin = planningReads.probeTemporalStats(
                    table, ColumnRangePredicate(column.columnId, null, "0000-12-31T23:59:59.999999999Z"),
                    activeFileCount, accounting) ?: return TemporalStatsRisk(boundsUnverified = true)
            withOpaqueMin.filterTo(suspect) { it in excludedFileIds }
        }
        if (range.maxValue != null) {
            // Past every finite catalog-parsable maximum. Matches indicate an unknown or infinite max.
            val withOpaqueMax = planningReads.probeTemporalStats(
                    table, ColumnRangePredicate(column.columnId, "infinity", null), activeFileCount, accounting)
                    ?: return TemporalStatsRisk(boundsUnverified = true)
            withOpaqueMax.filterTo(suspect) { it in excludedFileIds }
        }
        // With ordinary predicate endpoints, only an open upper side can match a wide year
        // that was lost from both lexical extrema in legacy timestamp stats.
        val canMatchHiddenWideYear = span.isHighUnbounded &&
                column.columnType !is DateType && column.columnType != TIMESTAMP_NANOS
        if (canMatchHiddenWideYear) {
            val candidates = excludedFileIds - suspect
            val proved = planningReads.proveTimestampBoundsHaveNoWideYearGap(
                    table, range, candidates, activeFileCount, accounting)
            suspect += candidates - proved
        }
        return TemporalStatsRisk(suspect)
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

    internal fun identityPartitionValueMatchesDomain(
            columnType: Type,
            partitionValue: String,
            domain: Domain): Boolean =
        partitionPruner.identityPartitionValueMatchesDomain(columnType, partitionValue, domain)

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

    private fun createMergedSplit(
            dataFileGroup: List<DucklakeDataFile>,
            tableDataPath: String,
            fileStatisticsDomain: TupleDomain<DucklakeColumnHandle>,
            activePartitionSpec: Optional<DucklakePartitionSpec>,
            partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>>,
            nameMapsByMappingId: Map<Long, Map<Long, String>>,
            partitionNameMapsByMappingId: Map<Long, Map<Long, String>>,
            inlinedDeletesByFileId: Map<Long, Set<Long>>,
            snapshotId: Long,
            storedColumnsForHive: Map<Long, DucklakeColumn>?): DucklakeSplit {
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
                partitionNameMapsByMappingId,
                storedColumnsForHive)

        val hasNameMap: Boolean = primary.mappingId != null
        val fieldIdToParquetSourceName: Map<Long, String> = primary.mappingId
                ?.let { mid -> nameMapsByMappingId.getOrDefault(mid, mapOf()) }
                ?: mapOf()
        val hivePartitionColumnIds: Set<Long> = primary.mappingId
                ?.let { mid -> partitionNameMapsByMappingId[mid]?.keys }
                ?.let { ids -> if (storedColumnsForHive == null) ids.toSet() else ids.filterTo(linkedSetOf()) { it in storedColumnsForHive } }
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

    internal fun resolvePartitionValuesByColumnId(
            primary: DucklakeDataFile,
            dataFilePath: String,
            activePartitionSpec: Optional<DucklakePartitionSpec>,
            partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>>,
            partitionNameMapsByMappingId: Map<Long, Map<Long, String>>,
            storedColumns: Map<Long, DucklakeColumn>? = null): Map<Long, String?> =
        DucklakePartitionPruner.resolvePartitionValuesByColumnId(
                primary,
                dataFilePath,
                activePartitionSpec,
                partitionValuesByFile,
                partitionNameMapsByMappingId,
                storedColumns)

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

        internal fun hivePathAgreesWithCatalog(
                columnType: Type,
                hiveEntry: DucklakeHivePartitionCodec.HivePartitionEntry,
                catalogValue: String?): Boolean =
            DucklakePartitionPruner.hivePathAgreesWithCatalog(columnType, hiveEntry, catalogValue)

        internal fun parseHivePartitionColumnValues(
                dataFilePath: String,
                partitionKeysByColumnId: Map<Long, String>): Map<Long, String?> =
            DucklakePartitionPruner.parseHivePartitionColumnValues(dataFilePath, partitionKeysByColumnId)

        internal fun buildIdentityPartitionValues(
                dataFileId: Long,
                filePartitionId: Long?,
                activePartitionSpec: Optional<DucklakePartitionSpec>,
                partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>>): Map<Long, String?> =
            DucklakePartitionPruner.buildIdentityPartitionValues(
                    dataFileId,
                    filePartitionId,
                    activePartitionSpec,
                    partitionValuesByFile)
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
