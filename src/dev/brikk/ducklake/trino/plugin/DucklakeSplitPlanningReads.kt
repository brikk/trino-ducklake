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
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeDataFileCursor
import dev.brikk.ducklake.catalog.DucklakeFilePartitionCursor
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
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

    fun supportsByIdPartitionSpecs(): Boolean =
            catalog is JdbcDucklakeCatalog || catalog is DucklakeControlledReads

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

    private fun checkNotInterrupted() {
        if (Thread.currentThread().isInterrupted) {
            throw CancellationException("DuckLake split planning cancelled")
        }
    }
}
