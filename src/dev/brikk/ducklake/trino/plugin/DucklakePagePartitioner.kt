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

import dev.brikk.ducklake.catalog.DucklakePartitionField
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import io.trino.spi.Page
import io.trino.spi.PageIndexer
import io.trino.spi.PageIndexerFactory
import io.trino.spi.block.Block
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.Type

/**
 * Partitions pages by computing DuckLake partition values and routing rows to writer indexes.
 * Uses Trino's [PageIndexerFactory] for efficient partition-to-index mapping.
 */
open class DucklakePagePartitioner(
        private val pageIndexerFactory: PageIndexerFactory,
        private val partitionSpec: DucklakePartitionSpec,
        allColumns: List<DucklakeColumnHandle>,
        private val encoding: DucklakeTemporalPartitionEncoding,
        catalogColumnTypesById: Map<Long, String> = emptyMap()) {
    private val allColumns: List<DucklakeColumnHandle> = allColumns.toList()
    private val partitionColumnMappings: List<PartitionColumnMapping>
    private val partitionKeyNames: Map<Int, String>
    private val partitionTypes: List<Type>
    private var lastMaxIndex: Int = -1

    init {
        val mappings: MutableList<PartitionColumnMapping> = mutableListOf()
        for (field in partitionSpec.fields) {
            val sourceColumnIndex = this.allColumns.indexOfFirst { it.columnId == field.columnId }
            require(sourceColumnIndex >= 0) { "Partition field references unknown column ID: ${field.columnId}" }
            val sourceColumn: DucklakeColumnHandle = this.allColumns[sourceColumnIndex]

            // For the page indexer, the partition column type is:
            // - IDENTITY: the source column type
            // - Temporal / BUCKET: INTEGER (the computed partition value is an integer)
            val indexerType: Type = if (field.transform.isIdentity()) sourceColumn.columnType else INTEGER
            val ducklakeType: String? = catalogColumnTypesById[sourceColumn.columnId]

            mappings.add(PartitionColumnMapping(field, sourceColumnIndex, sourceColumn, indexerType, ducklakeType))
        }
        this.partitionColumnMappings = mappings

        // Hive-path key names, mirroring upstream DuckLakePartitionUtils::
        // GetPartitionKeyName (ducklake_partition_data.cpp incl. the main-branch
        // counter fix, 1add112e): identity → column name; temporal → year/month/
        // day/hour; bucket → "bucket"; collisions cascade to `<prefix>_<column>`
        // then `<prefix>_<column>_2`, `_3`… (case-insensitive). Without this,
        // repeated transforms on one column (e.g. bucket(4, id) + bucket(8, id))
        // emit duplicate `id=` path keys — ambiguous layout, and hive-parsing
        // consumers (add_files) would silently overwrite.
        val usedNames = mutableSetOf<String>()
        val names = mutableMapOf<Int, String>()
        for (mapping in mappings.sortedBy { it.field.partitionKeyIndex }) {
            val columnName = mapping.sourceColumn.columnName
            val prefix = when (mapping.field.transform) {
                DucklakePartitionTransform.IDENTITY -> columnName
                DucklakePartitionTransform.YEAR -> "year"
                DucklakePartitionTransform.MONTH -> "month"
                DucklakePartitionTransform.DAY -> "day"
                DucklakePartitionTransform.HOUR -> "hour"
                DucklakePartitionTransform.BUCKET -> "bucket"
            }
            var name = prefix
            if (!usedNames.add(name.lowercase())) {
                name = "${prefix}_$columnName"
                if (!usedNames.add(name.lowercase())) {
                    var counter = 2
                    while (!usedNames.add("${prefix}_${columnName}_$counter".lowercase())) {
                        counter++
                    }
                    name = "${prefix}_${columnName}_$counter"
                }
            }
            names[mapping.field.partitionKeyIndex] = name
        }
        this.partitionKeyNames = names
        this.partitionTypes = partitionColumnMappings.map { it.indexerType }
    }

    /**
     * Partition a single page into page-local group indexes. A fresh [PageIndexer] is used per
     * page so internal hash-table memory stays bounded by the distinct partitions in the current
     * page rather than growing with historical partition count across the sink's lifetime.
     */
    open fun partitionPage(page: Page): IntArray {
        if (page.positionCount == 0) {
            lastMaxIndex = -1
            return IntArray(0)
        }
        val partitionPage = buildPartitionPage(page)
        val pageIndexer = pageIndexerFactory.createPageIndexer(partitionTypes)
        val indexes = pageIndexer.indexPage(partitionPage)
        lastMaxIndex = pageIndexer.maxIndex
        return indexes
    }

    open fun getMaxIndex(): Int {
        return lastMaxIndex
    }

    /**
     * Compute partition values for a given row position. Returns a map of partitionKeyIndex -> value string.
     */
    open fun getPartitionValues(page: Page, position: Int): Map<Int, String?> {
        val values: MutableMap<Int, String?> = mutableMapOf()
        for (mapping in partitionColumnMappings) {
            val sourceBlock = page.getBlock(mapping.sourceColumnIndex)
            val value = DucklakePartitionComputer.computePartitionValue(
                    mapping.sourceColumn.columnType,
                    sourceBlock,
                    position,
                    mapping.field.transform,
                    mapping.field.arity,
                    encoding,
                    mapping.ducklakeType)
            values[mapping.field.partitionKeyIndex] = value
        }
        return values
    }

    /**
     * Hive-path key name for a partition field (upstream naming convention with
     * collision cascade — see the init block).
     */
    open fun getPartitionColumnName(partitionKeyIndex: Int): String {
        return partitionKeyNames[partitionKeyIndex]
                ?: throw IllegalArgumentException("Unknown partition key index: $partitionKeyIndex")
    }

    open fun getPartitionId(): Long {
        return partitionSpec.partitionId
    }

    private fun buildPartitionPage(page: Page): Page {
        val partitionBlocks: Array<Block?> = arrayOfNulls(partitionColumnMappings.size)
        for (i in partitionColumnMappings.indices) {
            val mapping = partitionColumnMappings[i]
            val sourceBlock = page.getBlock(mapping.sourceColumnIndex)

            if (mapping.field.transform.isIdentity()) {
                partitionBlocks[i] = sourceBlock
            }
            else {
                partitionBlocks[i] = transformBlockToInteger(
                        mapping.sourceColumn.columnType,
                        sourceBlock,
                        mapping.field.transform,
                        mapping.field.arity,
                        mapping.ducklakeType)
            }
        }
        @Suppress("UNCHECKED_CAST")
        return Page(page.positionCount, *(partitionBlocks as Array<Block>))
    }

    private fun transformBlockToInteger(
            sourceType: Type,
            sourceBlock: Block,
            transform: DucklakePartitionTransform,
            arity: Int?,
            ducklakeType: String?): Block {
        val builder = INTEGER.createBlockBuilder(null, sourceBlock.positionCount)
        for (position in 0 until sourceBlock.positionCount) {
            if (sourceBlock.isNull(position)) {
                builder.appendNull()
            }
            else {
                val valueStr = DucklakePartitionComputer.computePartitionValue(
                        sourceType, sourceBlock, position, transform, arity, encoding, ducklakeType)
                if (valueStr == null) {
                    builder.appendNull()
                }
                else {
                    INTEGER.writeLong(builder, valueStr.toLong())
                }
            }
        }
        return builder.build()
    }

    private data class PartitionColumnMapping(
            val field: DucklakePartitionField,
            val sourceColumnIndex: Int,
            val sourceColumn: DucklakeColumnHandle,
            val indexerType: Type,
            val ducklakeType: String?)
}
