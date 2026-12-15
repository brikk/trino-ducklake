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

import dev.brikk.ducklake.catalog.ColumnRangePredicate
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeDataFileCursor
import dev.brikk.ducklake.catalog.DucklakeFilePartitionCursor
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.DucklakeNameMappingCursor
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import java.time.LocalDate
import java.util.concurrent.CancellationException

/**
 * Aggregate coordinator safety caps for normal released 1.0 split planning.
 *
 * Kept intentionally separate from the experimental candidate `ducklake.read.*` limits so
 * normal 1.0 tables above 10,000 files keep planning while still bounding page, descriptor,
 * metadata-row, path, and text accumulation in coordinator memory.
 */
internal data class SplitPlanningLimits(
        val pageSize: Int = DEFAULT_PAGE_SIZE,
        val maxFiles: Int = DEFAULT_MAX_FILES,
        val maxPages: Int = DEFAULT_MAX_PAGES,
        val maxPaths: Int = DEFAULT_MAX_PATHS,
        val maxMetadataRows: Int = DEFAULT_MAX_METADATA_ROWS,
        val maxTextBytes: Long = DEFAULT_MAX_TEXT_BYTES) {
    init {
        require(pageSize in 1..MAX_CATALOG_PAGE_SIZE) { "pageSize must be in 1..$MAX_CATALOG_PAGE_SIZE: $pageSize" }
        require(maxFiles >= 1) { "maxFiles must be positive: $maxFiles" }
        require(maxPages >= 1) { "maxPages must be positive: $maxPages" }
        require(maxPaths >= 1) { "maxPaths must be positive: $maxPaths" }
        require(maxMetadataRows >= 1) { "maxMetadataRows must be positive: $maxMetadataRows" }
        require(maxTextBytes >= 1L) { "maxTextBytes must be positive: $maxTextBytes" }
    }

    companion object {
        const val MAX_CATALOG_PAGE_SIZE = 1024
        const val DEFAULT_PAGE_SIZE = MAX_CATALOG_PAGE_SIZE
        const val DEFAULT_MAX_FILES = 1_000_000
        const val DEFAULT_MAX_PAGES = 4_096
        const val DEFAULT_MAX_PATHS = 2_000_000
        const val DEFAULT_MAX_METADATA_ROWS = 4_000_000
        const val DEFAULT_MAX_TEXT_BYTES = 256L * 1024L * 1024L
        val DEFAULT = SplitPlanningLimits()
    }
}

internal class SplitPlanningAccounting(private val limits: SplitPlanningLimits) {
    private var pages = 0
    private var files = 0
    private var metadataRows = 0
    private var paths = 0
    private var textBytes = 0L

    fun page() {
        if (++pages > limits.maxPages) refuse("total split planning page budget (${limits.maxPages})")
    }

    fun metadataRow() {
        if (++metadataRows > limits.maxMetadataRows) {
            refuse("total split planning metadata row budget (${limits.maxMetadataRows})")
        }
    }

    fun tryReserveRangeProbe(activeFileCount: Int): Boolean {
        // Catalog 0.21 processes 1024 files per page, using one lookahead row. Round up the reservation.
        val probePages = activeFileCount / SplitPlanningLimits.MAX_CATALOG_PAGE_SIZE + 1
        if (probePages > limits.maxPages - pages || activeFileCount > limits.maxMetadataRows - metadataRows) {
            return false
        }
        pages += probePages
        metadataRows += activeFileCount
        return true
    }

    fun file(file: DucklakeDataFile) {
        metadataRow()
        if (++files > limits.maxFiles) refuse("total file descriptor budget (${limits.maxFiles})")
        path(file.path)
        path(file.deleteFilePath)
        text(file.fileFormat)
        text(file.deleteFileFormat)
    }

    fun path(value: String?) {
        if (value == null) return
        if (++paths > limits.maxPaths) refuse("total split planning path budget (${limits.maxPaths})")
        text(value)
    }

    fun text(value: String?) {
        if (value == null) return
        val charge = value.length.toLong() * 3L
        if (charge > limits.maxTextBytes - textBytes) {
            refuse("total split planning byte budget (${limits.maxTextBytes})")
        }
        textBytes += charge
    }

    private fun refuse(reason: String): Nothing =
        throw TrinoException(NOT_SUPPORTED, "DuckLake read budget exceeded or metadata invalid: $reason; incomplete plan")
}

/**
 * Bounded active-file and partition-metadata catalog reads for [DucklakeSplitManager].
 *
 * Candidate 1.1 reads keep their [DucklakeControlledReads] adapter untouched; released 1.0
 * JDBC catalogs drain SQL-keyset pages via [JdbcDucklakeCatalog.getDataFilesPage] and
 * [JdbcDucklakeCatalog.getActiveFilePartitionValuesPage] inside the owned read session;
 * non-JDBC test doubles delegate directly.
 */
internal class DucklakeSplitPlanningReads(
        private val catalog: DucklakeCatalog,
        config: DucklakeConfig,
        private val normalLimits: SplitPlanningLimits) {
    private val lookupChunkSize: Int =
            if (catalog is DucklakeControlledReads) config.getReadPageSize() else normalLimits.pageSize

    fun newAccounting(): SplitPlanningAccounting? =
            if (catalog is DucklakeControlledReads) null else SplitPlanningAccounting(normalLimits)

    fun newNameMapCache(accounting: SplitPlanningAccounting?): SplitNameMapCache =
            SplitNameMapCache(this, accounting)

    fun supportsByIdPartitionSpecs(): Boolean =
            catalog is JdbcDucklakeCatalog || catalog is DucklakeControlledReads

    /**
     * The catalog range API pages over active file IDs in the owned read session. A one-sided
     * probe keeps files whose opposite stat is unknown or reaches the probe. Use its bounded
     * scan instead of fetching the table's raw file-column stats into the connector.
     */
    fun probeTemporalStats(
            table: DucklakeTableHandle,
            range: ColumnRangePredicate,
            activeFileCount: Int,
            accounting: SplitPlanningAccounting?): List<Long>? {
        checkNotInterrupted()
        if (accounting?.tryReserveRangeProbe(activeFileCount) == false) {
            return null
        }
        return catalog.findDataFileIdsInRange(table.tableId, table.snapshotId, range)
    }

    /**
     * Prove which files excluded by an ordinary lower bound could not have hidden an unsigned wide
     * year between their stored extrema. The legacy Trino writer padded ordinary years to four
     * digits and wrote zoned stats in UTC. An unsigned wide year sorts in the gap after an ordinary
     * year, never inside it. The caller has already checked that the min is ordinary and that the
     * catalog could compare the max to the predicate. Both probes use that same catalog snapshot.
     */
    fun proveTimestampBoundsHaveNoWideYearGap(
            table: DucklakeTableHandle,
            range: ColumnRangePredicate,
            fileIds: Set<Long>,
            activeFileCount: Int,
            accounting: SplitPlanningAccounting?): Set<Long> {
        val lastYear = range.minValue?.substringBefore('-')?.toIntOrNull() ?: return emptySet()
        if (lastYear <= 1000) return fileIds
        if (fileIds.isEmpty() || accounting == null) return emptySet()

        val proved = mutableSetOf<Long>()
        // The first window includes all years through 1000: the first possible bare wide year,
        // 10000, sorts after every ordinary timestamp through the end of 1000.
        val windows = ArrayDeque(listOf(TimestampYearWindow(1000, lastYear, fileIds)))
        while (windows.isNotEmpty()) {
            val children = splitTimestampYearWindow(
                    table, range.columnId, windows.removeFirst(), activeFileCount, accounting) ?: break
            for (child in children) {
                if (child.firstYear == child.lastYear) {
                    proved += child.fileIds
                }
                else if (child.fileIds.isNotEmpty()) {
                    windows.addLast(child)
                }
            }
        }
        return proved
    }

    private fun splitTimestampYearWindow(
            table: DucklakeTableHandle,
            columnId: Long,
            window: TimestampYearWindow,
            activeFileCount: Int,
            accounting: SplitPlanningAccounting): List<TimestampYearWindow>? {
        val splitYear = (window.firstYear + window.lastYear + 1) / 2
        val firstDay = LocalDate.of(splitYear, 1, 1)
        val earlyMin = probeTemporalStats(
                table, ColumnRangePredicate(columnId, null, "${firstDay.minusDays(1)}T23:59:59.999999999Z"),
                activeFileCount, accounting)?.filterTo(hashSetOf()) { it in window.fileIds } ?: return null
        val lateMax = probeTemporalStats(
                table, ColumnRangePredicate(columnId, "${firstDay}T00:00:00Z", null),
                activeFileCount, accounting)?.filterTo(hashSetOf()) { it in window.fileIds } ?: return null

        // A file returned by both probes straddles the lexical gap. Neither probe returning
        // it provides contradictory evidence. Leave both cases subject to verification.
        return listOf(
                TimestampYearWindow(window.firstYear, splitYear - 1, earlyMin - lateMax),
                TimestampYearWindow(splitYear, window.lastYear, lateMax - earlyMin))
    }

    private data class TimestampYearWindow(val firstYear: Int, val lastYear: Int, val fileIds: Set<Long>)

    fun loadDataFiles(
            tableHandle: DucklakeTableHandle,
            accounting: SplitPlanningAccounting?): List<DucklakeDataFile> {
        if (catalog is DucklakeControlledReads || catalog !is JdbcDucklakeCatalog) {
            return catalog.getDataFiles(tableHandle.tableId, tableHandle.snapshotId)
        }
        val result = mutableListOf<DucklakeDataFile>()
        var after: DucklakeDataFileCursor? = null
        while (true) {
            checkNotInterrupted()
            accounting?.page()
            val page = catalog.getDataFilesPage(tableHandle.tableId, tableHandle.snapshotId, after, normalLimits.pageSize)
            if (page.isEmpty()) {
                return result
            }
            for (entry in page) {
                accounting?.file(entry.dataFile)
                result.add(entry.dataFile)
            }
            val next = page.last().cursor
            if (next == after) {
                throw TrinoException(NOT_SUPPORTED,
                        "DuckLake split planning budget exceeded or metadata invalid: non-advancing page cursor; incomplete plan")
            }
            after = next
        }
    }

    fun loadActivePartitionSpecs(
            tableHandle: DucklakeTableHandle,
            accounting: SplitPlanningAccounting?): List<DucklakePartitionSpec> {
        accounting?.page()
        val specs = catalog.getPartitionSpecs(tableHandle.tableId, tableHandle.snapshotId)
        chargeSpecs(specs, accounting)
        return specs
    }

    fun loadPartitionSpecsByIds(
            tableHandle: DucklakeTableHandle,
            partitionIds: List<Long>,
            accounting: SplitPlanningAccounting?): List<DucklakePartitionSpec> =
        partitionIds.chunked(lookupChunkSize).flatMap { chunk ->
            checkNotInterrupted()
            accounting?.page()
            catalog.getPartitionSpecsByIds(tableHandle.tableId, chunk).also { chargeSpecs(it, accounting) }
        }

    fun loadFilePartitionValues(
            tableHandle: DucklakeTableHandle,
            files: List<DucklakeDataFile>,
            accounting: SplitPlanningAccounting?): Map<Long, List<DucklakeFilePartitionValue>> {
        if (files.isEmpty()) {
            return mapOf()
        }
        if (catalog is JdbcDucklakeCatalog) {
            return loadActiveFilePartitionValuesPaged(catalog, tableHandle, files, accounting)
        }
        if (catalog is DucklakeControlledReads) {
            return loadControlledFilePartitionValues(tableHandle, files)
        }
        return catalog.getFilePartitionValues(tableHandle.tableId, tableHandle.snapshotId)
    }

    private fun loadActiveFilePartitionValuesPaged(
            jdbcCatalog: JdbcDucklakeCatalog,
            tableHandle: DucklakeTableHandle,
            files: List<DucklakeDataFile>,
            accounting: SplitPlanningAccounting?): Map<Long, List<DucklakeFilePartitionValue>> {
        val merged = LinkedHashMap<Long, MutableList<DucklakeFilePartitionValue>>()
        val fileIds = files.map { it.dataFileId }.distinct()
        val pageSize = normalLimits.pageSize
        for (chunk in fileIds.chunked(pageSize)) {
            var after: DucklakeFilePartitionCursor? = null
            while (true) {
                checkNotInterrupted()
                accounting?.page()
                val page = jdbcCatalog.getActiveFilePartitionValuesPage(
                        tableHandle.tableId, tableHandle.snapshotId, chunk, after, pageSize)
                if (page.isEmpty()) {
                    break
                }
                for (entry in page) {
                    accounting?.metadataRow()
                    accounting?.text(entry.partitionValue)
                    merged.getOrPut(entry.dataFileId) { mutableListOf() }.add(entry)
                }
                val last = page.last()
                val next = DucklakeFilePartitionCursor(last.dataFileId, last.partitionKeyIndex)
                if (next == after) {
                    throw TrinoException(NOT_SUPPORTED,
                            "DuckLake split planning budget exceeded or metadata invalid: non-advancing page cursor; incomplete plan")
                }
                after = next
            }
        }
        return merged
    }

    private fun loadControlledFilePartitionValues(
            tableHandle: DucklakeTableHandle,
            files: List<DucklakeDataFile>): Map<Long, List<DucklakeFilePartitionValue>> {
        val merged = LinkedHashMap<Long, List<DucklakeFilePartitionValue>>()
        val nonNullIds = files.filter { it.partitionId != null }.map { it.dataFileId }.distinct()
        for (chunk in nonNullIds.chunked(lookupChunkSize)) {
            merged.putAll(catalog.getFilePartitionValuesByFileIds(tableHandle.tableId, chunk))
        }
        val nullIds = files.filter { it.partitionId == null }.map { it.dataFileId }.toSet()
        if (nullIds.isNotEmpty()) {
            val allValues = catalog.getFilePartitionValues(tableHandle.tableId, tableHandle.snapshotId)
            for (fileId in nullIds) {
                allValues[fileId]?.let { merged[fileId] = it }
            }
        }
        return merged
    }

    private fun chargeSpecs(specs: List<DucklakePartitionSpec>, accounting: SplitPlanningAccounting?) {
        if (accounting == null) return
        for (spec in specs) {
            accounting.metadataRow()
            repeat(spec.fields.size) { accounting.metadataRow() }
        }
    }

    internal fun loadNameMappingsInto(
            mappingIds: Collection<Long>,
            needColumnNames: Boolean,
            needPartitionNames: Boolean,
            accounting: SplitPlanningAccounting?,
            cache: SplitNameMapCache) {
        if (mappingIds.isEmpty() || (!needColumnNames && !needPartitionNames)) {
            return
        }
        if (catalog is JdbcDucklakeCatalog) {
            val missing = cache.missingAny(mappingIds)
            if (missing.isNotEmpty()) {
                loadNameMappingsPaged(catalog, missing, accounting, cache)
            }
            return
        }
        if (needColumnNames) {
            val missingCols = cache.missingColumnIds(mappingIds)
            if (missingCols.isNotEmpty()) {
                loadNonJdbcNameMaps(missingCols, partition = false, accounting, cache)
            }
        }
        if (needPartitionNames) {
            val missingParts = cache.missingPartitionIds(mappingIds)
            if (missingParts.isNotEmpty()) {
                loadNonJdbcNameMaps(missingParts, partition = true, accounting, cache)
            }
        }
    }

    private fun loadNameMappingsPaged(
            jdbcCatalog: JdbcDucklakeCatalog,
            mappingIds: Set<Long>,
            accounting: SplitPlanningAccounting?,
            cache: SplitNameMapCache) {
        val pageSize = normalLimits.pageSize
        for (chunk in mappingIds.chunked(pageSize)) {
            drainNameMappingChunk(jdbcCatalog, chunk, pageSize, accounting, cache)
            cache.markBothLoaded(chunk)
        }
    }

    private fun drainNameMappingChunk(
            jdbcCatalog: JdbcDucklakeCatalog,
            chunk: List<Long>,
            pageSize: Int,
            accounting: SplitPlanningAccounting?,
            cache: SplitNameMapCache) {
        var after: DucklakeNameMappingCursor? = null
        while (true) {
            checkNotInterrupted()
            accounting?.page()
            val page = jdbcCatalog.getNameMappingsByIdsPage(chunk, after, pageSize)
            if (page.isEmpty()) {
                return
            }
            for (entry in page) {
                recordNameMappingEntry(entry.cursor.mappingId, entry.row, accounting, cache)
            }
            val next = page.last().cursor
            if (next == after) {
                throw TrinoException(NOT_SUPPORTED,
                        "DuckLake split planning budget exceeded or metadata invalid: non-advancing page cursor; incomplete plan")
            }
            after = next
        }
    }

    private fun recordNameMappingEntry(
            mappingId: Long,
            row: dev.brikk.ducklake.catalog.DucklakeNameMappingRow,
            accounting: SplitPlanningAccounting?,
            cache: SplitNameMapCache) {
        accounting?.metadataRow()
        accounting?.text(row.sourceName)
        if (row.isPartition == true) {
            if (row.parentMappingColumnId == null) {
                cache.putPartitionName(mappingId, row.targetFieldId, row.sourceName)
            }
        }
        else {
            cache.putColumnName(mappingId, row.targetFieldId, row.sourceName)
        }
    }

    private fun loadNonJdbcNameMaps(
            mappingIds: Set<Long>,
            partition: Boolean,
            accounting: SplitPlanningAccounting?,
            cache: SplitNameMapCache) {
        val chunks = if (catalog is DucklakeControlledReads) mappingIds.chunked(lookupChunkSize) else listOf(mappingIds.toList())
        for (chunk in chunks) {
            checkNotInterrupted()
            accounting?.page()
            val chunkSet = chunk.toSet()
            val fetched = if (partition) catalog.getPartitionNameMaps(chunkSet) else catalog.getNameMaps(chunkSet)
            for ((mappingId, entries) in fetched) {
                for ((fieldId, sourceName) in entries) {
                    accounting?.metadataRow()
                    accounting?.text(sourceName)
                    if (partition) {
                        cache.putPartitionName(mappingId, fieldId, sourceName)
                    }
                    else {
                        cache.putColumnName(mappingId, fieldId, sourceName)
                    }
                }
            }
            if (partition) {
                cache.markPartitionLoaded(chunk)
            }
            else {
                cache.markColumnLoaded(chunk)
            }
        }
    }

    private fun checkNotInterrupted() {
        if (Thread.currentThread().isInterrupted) {
            throw CancellationException("DuckLake split planning cancelled")
        }
    }
}

/**
 * Per-planning-call cache for column (`is_partition = false/null`) and Hive partition
 * (`is_partition = true`) name maps backed by [DucklakeSplitPlanningReads]. Loads only requested
 * missing mapping IDs through paged, [SplitPlanningAccounting]-charged catalog reads, populating
 * both maps in a single paged pass on released [JdbcDucklakeCatalog] and reusing cached entries
 * across partition pruning, column-stats pruning, and final split projection.
 */
internal class SplitNameMapCache(
        private val planningReads: DucklakeSplitPlanningReads,
        private val accounting: SplitPlanningAccounting?) {
    private val columnNames: MutableMap<Long, MutableMap<Long, String>> = hashMapOf()
    private val partitionNames: MutableMap<Long, MutableMap<Long, String>> = hashMapOf()
    private val loadedColumnIds: MutableSet<Long> = hashSetOf()
    private val loadedPartitionIds: MutableSet<Long> = hashSetOf()

    val columnNamesByMappingId: Map<Long, Map<Long, String>> get() = columnNames
    val partitionNamesByMappingId: Map<Long, Map<Long, String>> get() = partitionNames

    fun ensurePartitionNames(mappingIds: Collection<Long>): Map<Long, Map<Long, String>> {
        planningReads.loadNameMappingsInto(
                mappingIds, needColumnNames = false, needPartitionNames = true, accounting, this)
        return partitionNames
    }

    fun ensureColumnNames(mappingIds: Collection<Long>): Map<Long, Map<Long, String>> {
        planningReads.loadNameMappingsInto(
                mappingIds, needColumnNames = true, needPartitionNames = false, accounting, this)
        return columnNames
    }

    fun ensureBoth(mappingIds: Collection<Long>) {
        planningReads.loadNameMappingsInto(
                mappingIds, needColumnNames = true, needPartitionNames = true, accounting, this)
    }

    internal fun missingAny(mappingIds: Collection<Long>): Set<Long> =
            mappingIds.filterTo(linkedSetOf()) { it !in loadedColumnIds || it !in loadedPartitionIds }

    internal fun missingColumnIds(mappingIds: Collection<Long>): Set<Long> =
            mappingIds.filterTo(linkedSetOf()) { it !in loadedColumnIds }

    internal fun missingPartitionIds(mappingIds: Collection<Long>): Set<Long> =
            mappingIds.filterTo(linkedSetOf()) { it !in loadedPartitionIds }

    internal fun putColumnName(mappingId: Long, fieldId: Long, sourceName: String) {
        columnNames.getOrPut(mappingId) { linkedMapOf() }[fieldId] = sourceName
    }

    internal fun putPartitionName(mappingId: Long, fieldId: Long, sourceName: String) {
        partitionNames.getOrPut(mappingId) { linkedMapOf() }[fieldId] = sourceName
    }

    internal fun markColumnLoaded(ids: Collection<Long>) {
        loadedColumnIds.addAll(ids)
    }

    internal fun markPartitionLoaded(ids: Collection<Long>) {
        loadedPartitionIds.addAll(ids)
    }

    internal fun markBothLoaded(ids: Collection<Long>) {
        loadedColumnIds.addAll(ids)
        loadedPartitionIds.addAll(ids)
    }
}
