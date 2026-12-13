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

import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import io.trino.spi.block.Block
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.TypeUtils.readNativeValue
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.spi.type.VarcharType

/**
 * Resolves and row-verifies preserved partition metadata for `rewrite_data_files`.
 *
 * Rewritten Parquet files have no Hive name-mapping (`mapping_id = NULL`), so attaching raw
 * pre-RV-16 catalog text (such as `"us%20east"`, `"__HIVE_DEFAULT_PARTITION__"`, `"NULL"`, or
 * non-canonical typed strings) onto a replacement file causes post-compaction pruning to drop
 * matching rows. For IDENTITY-transform partition fields, this helper resolves values from
 * `split.partitionValuesByColumnId` (already decoded and type-resolved from the Hive path when
 * Hive-mapped), canonicalizes Hive-derived values into DuckLake's catalog spelling, and verifies
 * every written row against the preserved identity partition values before committing them.
 */
internal object DucklakeRewritePartitionMetadataResolver {

    internal data class CoarsePartitionGroup(
            val sourcePartitionId: Long?,
            val sourcePartitionValues: Map<Int, String?>,
            val preservePartitionMetadata: Boolean)

    /**
     * Identity of a compaction group: the source files' `partition_id` + resolved partition values,
     * whether those values remain valid to preserve on the output file, and (for untrusted
     * partitioned groups) the source partition-column era key. Separating stale and current-era
     * files — and separating distinct untrusted eras — prevents merging rows that share identical
     * text across a type change (e.g. FLOAT `"0.1"` and DOUBLE `"0.1"` even after a later rename).
     */
    internal data class PartitionGroup(
            val sourcePartitionId: Long?,
            val sourcePartitionValues: Map<Int, String?>,
            val preservePartitionMetadata: Boolean,
            val untrustedEraKey: DucklakeRewriteDiscoveryCursors.SourceEraKey?) {
        val outputPartitionId: Long? get() = if (preservePartitionMetadata) sourcePartitionId else null
        val outputPartitionValues: Map<Int, String?> get() = if (preservePartitionMetadata) sourcePartitionValues else emptyMap()
    }

    /** Coarse partition group computed from current catalog metadata and resolved split partition values. */
    fun coarsePartitionGroupOf(
            split: DucklakeSplit,
            file: DucklakeDataFile?,
            partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>>,
            activeSpecsById: Map<Long, DucklakePartitionSpec>,
            topLevelById: Map<Long, DucklakeColumn>,
            columnHandlesById: Map<Long, DucklakeColumnHandle>): CoarsePartitionGroup {
        if (file == null) {
            return CoarsePartitionGroup(null, emptyMap(), preservePartitionMetadata = false)
        }
        val storedValues: Map<Int, String?> = partitionValuesByFile[file.dataFileId]
                ?.associate { it.partitionKeyIndex to it.partitionValue }
                ?: emptyMap()
        if (!canPreservePartitionMetadata(file, storedValues, activeSpecsById, topLevelById)) {
            return CoarsePartitionGroup(file.partitionId, storedValues, preservePartitionMetadata = false)
        }
        val spec = activeSpecsById.getValue(file.partitionId!!)
        val resolvedValues = resolvePreservedPartitionValues(
                split, storedValues, spec, columnHandlesById, topLevelById)
                ?: return CoarsePartitionGroup(file.partitionId, storedValues, preservePartitionMetadata = false)
        return CoarsePartitionGroup(file.partitionId, resolvedValues, preservePartitionMetadata = true)
    }

    /**
     * True iff [file]'s stored `(partitionId, values)` remain eligible for preservation under the
     * active spec and every referenced column's current catalog version. A file written before any
     * partition column's current version began (type promotion, rename, etc.) or under a retired
     * spec must not copy its old partition strings onto a freshly committed output file whose
     * `begin_snapshot` is newer than the column version.
     */
    fun canPreservePartitionMetadata(
            file: DucklakeDataFile,
            values: Map<Int, String?>,
            activeSpecsById: Map<Long, DucklakePartitionSpec>,
            topLevelById: Map<Long, DucklakeColumn>): Boolean {
        val partitionId = file.partitionId ?: return false
        val spec = activeSpecsById[partitionId] ?: return false
        if (spec.fields.isEmpty()) {
            return false
        }
        val expectedKeys = spec.fields.mapTo(mutableSetOf()) { it.partitionKeyIndex }
        if (values.keys != expectedKeys) {
            return false
        }
        return spec.fields.all { field ->
            val column = topLevelById[field.columnId] ?: return@all false
            file.beginSnapshot >= column.beginSnapshot
        }
    }

    /**
     * Returns the resolved, canonical `partitionKeyIndex -> partitionValue` map to preserve on
     * rewritten output files for [split], or `null` if metadata cannot be safely resolved and
     * must be omitted (`partition_id = null`, empty values).
     */
    fun resolvePreservedPartitionValues(
            split: DucklakeSplit,
            storedValues: Map<Int, String?>,
            spec: DucklakePartitionSpec,
            columnHandlesById: Map<Long, DucklakeColumnHandle>,
            topLevelById: Map<Long, DucklakeColumn>): Map<Int, String?>? {
        val resolved = LinkedHashMap<Int, String?>(spec.fields.size)
        for (field in spec.fields) {
            if (field.transform.isIdentity()) {
                if (field.columnId !in split.partitionValuesByColumnId) {
                    return null
                }
                val rawValue: String? = split.partitionValuesByColumnId[field.columnId]
                val resolvedValue: String? = if (rawValue == null) {
                    null
                }
                else if (split.isHivePartitionColumn(field.columnId)) {
                    val colHandle = columnHandlesById[field.columnId] ?: return null
                    val col = topLevelById[field.columnId] ?: return null
                    canonicalizeHiveIdentityValue(colHandle, col.columnType, rawValue) ?: return null
                }
                else {
                    rawValue
                }
                resolved[field.partitionKeyIndex] = resolvedValue
            }
            else {
                // Non-identity transforms (year/month/day/hour/bucket) are not carried in
                // split.partitionValuesByColumnId. Omit metadata if the column is Hive-mapped
                // rather than trusting unverified raw catalog text; non-Hive files keep storedValues.
                if (split.isHivePartitionColumn(field.columnId)) {
                    return null
                }
                resolved[field.partitionKeyIndex] = storedValues[field.partitionKeyIndex]
            }
        }
        return resolved
    }

    private fun canonicalizeHiveIdentityValue(
            colHandle: DucklakeColumnHandle,
            catalogColumnType: String,
            rawValue: String): String? =
        try {
            val parsed = DucklakePartitionValueParser.parseIdentity(
                    colHandle.columnType,
                    rawValue,
                    catalogColumnType,
                    requireExplicitTimeZone = true)
            when {
                colHandle.columnType is VarcharType -> rawValue
                DucklakePartitionComputer.isUnsignedCatalogType(catalogColumnType) ->
                    DucklakePartitionComputer.tryCanonicalizeUnsigned(catalogColumnType, rawValue)
                colHandle.columnType is TimestampWithTimeZoneType ->
                    DucklakePartitionComputer.formatCanonicalUtcTimestamptz(parsed)
                else -> {
                    val singleBlock = writeNativeValue(colHandle.columnType, parsed)
                    DucklakePartitionComputer.computePartitionValue(
                            colHandle.columnType,
                            singleBlock,
                            0,
                            DucklakePartitionTransform.IDENTITY,
                            arity = null,
                            DucklakeTemporalPartitionEncoding.CALENDAR,
                            catalogColumnType)
                }
            }
        }
        catch (_: RuntimeException) {
            null
        }

    /**
     * Streams rewritten pages for one output file and confirms that every written row agrees with
     * every preserved IDENTITY-transform partition value. When any row disagrees (e.g. a non-Hive
     * file with corrupted/stale catalog partition metadata), [isVerified] becomes `false` so the
     * caller omits `partition_id` / `partition_values` on the replacement fragment instead of
     * publishing stale pruning metadata.
     */
    internal class IdentityPartitionRowVerifier private constructor(
            private val checks: List<IdentityFieldCheck>,
            initialVerified: Boolean) {
        var isVerified: Boolean = initialVerified
            private set

        fun verifyPage(dataBlocks: Array<Block>, positionCount: Int) {
            if (!isVerified || checks.isEmpty()) {
                return
            }
            for (check in checks) {
                if (!check.matchesBlock(dataBlocks[check.channel], positionCount)) {
                    isVerified = false
                    return
                }
            }
        }

        private class IdentityFieldCheck(
                val channel: Int,
                private val columnHandle: DucklakeColumnHandle,
                private val catalogColumnType: String,
                private val expectedText: String?,
                private val expectedNative: Any?) {
            fun matchesBlock(block: Block, positionCount: Int): Boolean {
                for (pos in 0 until positionCount) {
                    if (!matchesPosition(block, pos)) {
                        return false
                    }
                }
                return true
            }

            private fun matchesPosition(block: Block, pos: Int): Boolean {
                if (block.isNull(pos)) {
                    return expectedText == null
                }
                if (expectedText == null) {
                    return false
                }
                val actualText = try {
                    DucklakePartitionComputer.computePartitionValue(
                            columnHandle.columnType,
                            block,
                            pos,
                            DucklakePartitionTransform.IDENTITY,
                            arity = null,
                            DucklakeTemporalPartitionEncoding.CALENDAR,
                            catalogColumnType)
                }
                catch (_: RuntimeException) {
                    return false
                }
                if (actualText == expectedText) {
                    return true
                }
                return readNativeValue(columnHandle.columnType, block, pos) == expectedNative
            }
        }

        companion object {
            fun create(
                    preservePartitionMetadata: Boolean,
                    spec: DucklakePartitionSpec?,
                    outputPartitionValues: Map<Int, String?>,
                    columnHandles: List<DucklakeColumnHandle>,
                    topLevelById: Map<Long, DucklakeColumn>): IdentityPartitionRowVerifier {
                if (!preservePartitionMetadata || spec == null) {
                    return IdentityPartitionRowVerifier(emptyList(), initialVerified = false)
                }
                val channelByColId = columnHandles.withIndex().associate { (idx, h) -> h.columnId to idx }
                val checks = mutableListOf<IdentityFieldCheck>()
                for (field in spec.fields) {
                    if (!field.transform.isIdentity()) {
                        continue
                    }
                    val channel = channelByColId[field.columnId]
                            ?: return IdentityPartitionRowVerifier(emptyList(), initialVerified = false)
                    val colHandle = columnHandles[channel]
                    val col = topLevelById[field.columnId]
                            ?: return IdentityPartitionRowVerifier(emptyList(), initialVerified = false)
                    val expectedText = outputPartitionValues[field.partitionKeyIndex]
                    val expectedNative = if (expectedText == null) {
                        null
                    }
                    else {
                        try {
                            DucklakePartitionValueParser.parseIdentity(
                                    colHandle.columnType, expectedText, col.columnType)
                        }
                        catch (_: RuntimeException) {
                            return IdentityPartitionRowVerifier(emptyList(), initialVerified = false)
                        }
                    }
                    checks.add(IdentityFieldCheck(channel, colHandle, col.columnType, expectedText, expectedNative))
                }
                return IdentityPartitionRowVerifier(checks, initialVerified = true)
            }
        }
    }
}
