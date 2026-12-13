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
import dev.brikk.ducklake.catalog.DucklakePartitionField
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import io.trino.spi.block.Block
import io.trino.spi.predicate.Domain
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.Type
import io.trino.spi.type.TypeUtils.readNativeValue
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.spi.type.VarcharType
import java.lang.Float.intBitsToFloat

/**
 * Resolves, canonicalizes, pruner-checks, and row-verifies preserved partition metadata for
 * `rewrite_data_files`.
 *
 * Rewritten Parquet files have no Hive name-mapping (`mapping_id = NULL`), so attaching raw
 * pre-RV-16 catalog text (such as `"us%20east"`, `"__HIVE_DEFAULT_PARTITION__"`, `"NULL"`, or
 * non-canonical/sub-precision typed strings such as `TIMESTAMP(3)` `"2024-01-01 00:00:00.1234"`)
 * onto a replacement file causes post-compaction pruning to drop matching rows. Every preserved
 * IDENTITY value is canonicalized from `split.partitionValuesByColumnId`, verified against the
 * non-Hive pruner (`DucklakePartitionPruner` / `DucklakeTimestampValues.parseForPruning`), and
 * strictly row-verified against every written row; any disagreement omits partition metadata.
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
     * Returns the resolved, canonical, pruner-verified `partitionKeyIndex -> partitionValue` map
     * to preserve on rewritten output files for [split], or `null` if metadata cannot be safely
     * established and must be omitted (`partition_id = null`, empty values).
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
                else {
                    val colHandle = columnHandlesById[field.columnId] ?: return null
                    val col = topLevelById[field.columnId] ?: return null
                    val canonical = canonicalizeIdentityValue(
                            colHandle, col.columnType, rawValue, split.isHivePartitionColumn(field.columnId))
                            ?: return null
                    if (!prunerAgreesWithIdentityValue(
                            colHandle.columnType, col.columnType, canonical.first, canonical.second)) {
                        return null
                    }
                    canonical.first
                }
                resolved[field.partitionKeyIndex] = resolvedValue
            }
            else {
                // Non-identity transforms (year/month/day/hour/bucket) are not carried in
                // split.partitionValuesByColumnId. Omit metadata if the column is Hive-mapped;
                // non-Hive files keep storedValues and are verified per-row in GroupWriter.
                if (split.isHivePartitionColumn(field.columnId)) {
                    return null
                }
                resolved[field.partitionKeyIndex] = storedValues[field.partitionKeyIndex]
            }
        }
        return resolved
    }

    /**
     * Shared verifier/pruner agreement check: confirms that [candidateText] parses identically in
     * both [DucklakePartitionValueParser.parseIdentity] and the non-Hive pruner
     * ([DucklakeTimestampValues.parseForPruning] + [DucklakePartitionPruner.identityPartitionValueMatchesDomain]),
     * guaranteeing that a replacement file (`mapping_id = NULL`) carrying [candidateText] will
     * match queries for [expectedNative] without silent precision or legacy-BCE drift.
     */
    internal fun prunerAgreesWithIdentityValue(
            columnType: Type,
            catalogColumnType: String?,
            candidateText: String?,
            expectedNative: Any?): Boolean {
        if (candidateText == null || expectedNative == null) {
            return candidateText == null && expectedNative == null
        }
        val parsed = try {
            DucklakePartitionValueParser.parseIdentity(columnType, candidateText, catalogColumnType)
        }
        catch (_: RuntimeException) {
            return false
        }
        if (!sameNativeValue(columnType, parsed, expectedNative)) {
            return false
        }
        if (columnType is TimestampType || columnType is TimestampWithTimeZoneType) {
            val pruned = DucklakeTimestampValues.parseForPruning(columnType, candidateText)
            if (pruned !is ParsedIdentityTimestamp.Value || pruned.nativeValue != expectedNative) {
                return false
            }
        }
        if (isFloatingNaN(columnType, expectedNative)) {
            return candidateText == "NaN"
        }
        return try {
            DucklakePartitionPruner.identityPartitionValueMatchesDomain(
                    columnType,
                    candidateText,
                    Domain.singleValue(columnType, expectedNative),
                    catalogColumnType,
                    isHivePartition = false)
        }
        catch (_: RuntimeException) {
            false
        }
    }

    /**
     * Shared verifier/pruner agreement check for non-identity temporal transforms (`year`, `month`,
     * `day`, `hour`): confirms that [candidateText] is a valid canonical integer encoding accepted
     * by [DucklakeTemporalPartitionMatcher] for [rowNative] under the connector's configured
     * [temporalPartitionEncoding] and [temporalPartitionEncodingReadLeniency] without altering
     * pruner semantics.
     */
    internal fun prunerAgreesWithTemporalValue(
            columnType: Type,
            transform: DucklakePartitionTransform,
            candidateText: String?,
            rowNative: Any?,
            temporalPartitionEncoding: DucklakeTemporalPartitionEncoding = DucklakeTemporalPartitionEncoding.CALENDAR,
            temporalPartitionEncodingReadLeniency: Boolean = true): Boolean {
        if (candidateText == null || rowNative == null) {
            return candidateText == null && rowNative == null
        }
        if (!transform.isTemporal() || candidateText.toLongOrNull() == null) {
            return false
        }
        val singleBlock = try {
            writeNativeValue(columnType, rowNative)
        }
        catch (_: RuntimeException) {
            return false
        }
        val matchesConfigured = try {
            DucklakePartitionComputer.computePartitionValue(
                    columnType, singleBlock, 0, transform, arity = null, temporalPartitionEncoding) == candidateText
        }
        catch (_: RuntimeException) {
            false
        }
        val matchesFallback = if (!matchesConfigured && temporalPartitionEncodingReadLeniency) {
            val fallback = if (temporalPartitionEncoding == DucklakeTemporalPartitionEncoding.CALENDAR) {
                DucklakeTemporalPartitionEncoding.EPOCH
            }
            else {
                DucklakeTemporalPartitionEncoding.CALENDAR
            }
            try {
                DucklakePartitionComputer.computePartitionValue(
                        columnType, singleBlock, 0, transform, arity = null, fallback) == candidateText
            }
            catch (_: RuntimeException) {
                false
            }
        }
        else {
            false
        }
        if (!matchesConfigured && !matchesFallback) {
            return false
        }
        return try {
            DucklakeTemporalPartitionMatcher.partitionValueMatchesDomain(
                    columnType,
                    candidateText,
                    Domain.singleValue(columnType, rowNative),
                    transform,
                    temporalPartitionEncoding,
                    temporalPartitionEncodingReadLeniency)
        }
        catch (_: RuntimeException) {
            false
        }
    }

    private fun canonicalizeIdentityValue(
            colHandle: DucklakeColumnHandle,
            catalogColumnType: String,
            rawValue: String,
            requireExplicitTimeZone: Boolean): Pair<String, Any>? =
        try {
            val parsed = DucklakePartitionValueParser.parseIdentity(
                    colHandle.columnType,
                    rawValue,
                    catalogColumnType,
                    requireExplicitTimeZone = requireExplicitTimeZone)
            val canonicalText: String? = when {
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
            canonicalText?.let { it to parsed }
        }
        catch (_: RuntimeException) {
            null
        }

    private fun sameNativeValue(type: Type, left: Any, right: Any): Boolean {
        if (isFloatingNaN(type, left) && isFloatingNaN(type, right)) {
            return true
        }
        return left == right
    }

    private fun isFloatingNaN(type: Type, value: Any): Boolean = when (type) {
        REAL -> value is Long && intBitsToFloat(value.toInt()).isNaN()
        DOUBLE -> value is Double && value.isNaN()
        else -> false
    }

    /**
     * Streams rewritten pages for one output file and confirms that every written row strictly
     * agrees with every preserved prunable partition field (exact canonical identity text + pruner
     * agreement for IDENTITY fields; configured/lenient encoding + pruner agreement for temporal
     * fields; non-prunable transforms such as BUCKET are skipped). On any mismatch, [isVerified]
     * becomes `false` so the caller omits `partition_id` / `partition_values` on the replacement
     * fragment instead of publishing disagreeing metadata.
     */
    internal class IdentityPartitionRowVerifier private constructor(
            private val checks: List<PartitionFieldCheck>,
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

        private class PartitionFieldCheck(
                val channel: Int,
                private val columnHandle: DucklakeColumnHandle,
                private val catalogColumnType: String,
                private val field: DucklakePartitionField,
                private val expectedText: String?,
                private val temporalPartitionEncoding: DucklakeTemporalPartitionEncoding,
                private val temporalPartitionEncodingReadLeniency: Boolean) {
            private var lastVerifiedTemporalNative: Any? = null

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
                return try {
                    when {
                        field.transform.isIdentity() ->
                            computeValue(block, pos, DucklakeTemporalPartitionEncoding.CALENDAR) == expectedText
                        field.transform.isTemporal() -> matchesTemporalPosition(block, pos)
                        else -> false
                    }
                }
                catch (_: RuntimeException) {
                    false
                }
            }

            private fun matchesTemporalPosition(block: Block, pos: Int): Boolean {
                val nativeValue = readNativeValue(columnHandle.columnType, block, pos) ?: return false
                if (nativeValue == lastVerifiedTemporalNative) {
                    return true
                }
                val agreed = prunerAgreesWithTemporalValue(
                        columnHandle.columnType,
                        field.transform,
                        expectedText,
                        nativeValue,
                        temporalPartitionEncoding,
                        temporalPartitionEncodingReadLeniency)
                if (agreed) {
                    lastVerifiedTemporalNative = nativeValue
                }
                return agreed
            }

            private fun computeValue(
                    block: Block,
                    pos: Int,
                    encoding: DucklakeTemporalPartitionEncoding): String? =
                DucklakePartitionComputer.computePartitionValue(
                        columnHandle.columnType,
                        block,
                        pos,
                        field.transform,
                        field.arity,
                        encoding,
                        catalogColumnType)
        }

        companion object {
            fun create(
                    preservePartitionMetadata: Boolean,
                    spec: DucklakePartitionSpec?,
                    outputPartitionValues: Map<Int, String?>,
                    columnHandles: List<DucklakeColumnHandle>,
                    topLevelById: Map<Long, DucklakeColumn>,
                    temporalPartitionEncoding: DucklakeTemporalPartitionEncoding =
                            DucklakeTemporalPartitionEncoding.CALENDAR,
                    temporalPartitionEncodingReadLeniency: Boolean = true): IdentityPartitionRowVerifier {
                if (!preservePartitionMetadata || spec == null) {
                    return IdentityPartitionRowVerifier(emptyList(), initialVerified = false)
                }
                val channelByColId = columnHandles.withIndex().associate { (idx, h) -> h.columnId to idx }
                val checks = mutableListOf<PartitionFieldCheck>()
                for (field in spec.fields) {
                    if (!field.transform.isIdentity() && !field.transform.isTemporal()) {
                        // Non-prunable transforms (such as BUCKET, including DuckDB bucket(N, DOUBLE)
                        // which Trino's DucklakePartitionComputer intentionally does not hash) are
                        // never used for split pruning; skip row verification for those fields.
                        continue
                    }
                    val channel = channelByColId[field.columnId]
                            ?: return IdentityPartitionRowVerifier(emptyList(), initialVerified = false)
                    val colHandle = columnHandles[channel]
                    val col = topLevelById[field.columnId]
                            ?: return IdentityPartitionRowVerifier(emptyList(), initialVerified = false)
                    val expectedText = outputPartitionValues[field.partitionKeyIndex]
                    if (field.transform.isIdentity() &&
                            !verifyIdentityPrunerAgreement(colHandle.columnType, col.columnType, expectedText)) {
                        return IdentityPartitionRowVerifier(emptyList(), initialVerified = false)
                    }
                    if (field.transform.isTemporal() && expectedText != null && expectedText.toLongOrNull() == null) {
                        return IdentityPartitionRowVerifier(emptyList(), initialVerified = false)
                    }
                    checks.add(
                            PartitionFieldCheck(
                                    channel,
                                    colHandle,
                                    col.columnType,
                                    field,
                                    expectedText,
                                    temporalPartitionEncoding,
                                    temporalPartitionEncodingReadLeniency))
                }
                return IdentityPartitionRowVerifier(checks, initialVerified = true)
            }

            private fun verifyIdentityPrunerAgreement(
                    columnType: Type,
                    catalogColumnType: String,
                    expectedText: String?): Boolean {
                if (expectedText == null) {
                    return true
                }
                val parsed = try {
                    DucklakePartitionValueParser.parseIdentity(columnType, expectedText, catalogColumnType)
                }
                catch (_: RuntimeException) {
                    return false
                }
                return prunerAgreesWithIdentityValue(columnType, catalogColumnType, expectedText, parsed)
            }
        }
    }
}
