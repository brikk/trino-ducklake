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
import io.airlift.log.Logger
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.TrinoException
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.Type
import io.trino.spi.type.VarcharType
import java.time.DateTimeException
import java.util.Optional

/**
 * Partition-value pruning and per-split partition-column value resolution for [DucklakeSplitManager].
 * Unifies catalog `ducklake_file_partition_value` matching with Hive-mapped (`is_partition = true`)
 * path decoding so pruning and projection stay consistent across native writes, Trino/DuckDB
 * `add_files`, and pre-RV-16 legacy catalog rows, while honoring bounded paged catalog reads.
 */
internal class DucklakePartitionPruner(
        private val planningReads: DucklakeSplitPlanningReads,
        private val pathResolver: DucklakePathResolver,
        private val temporalPartitionEncoding: DucklakeTemporalPartitionEncoding,
        private val temporalPartitionEncodingReadLeniency: Boolean) {

    internal class PartitionPruneResult(
            val files: List<DucklakeDataFile>,
            val activeSpecs: List<DucklakePartitionSpec>? = null,
            val filePartitionValues: Map<Long, List<DucklakeFilePartitionValue>>? = null,
            val lookedUpFileIds: Set<Long> = emptySet(),
            val specsById: Map<Long, DucklakePartitionSpec> = emptyMap())

    private data class PartitionKeyMapping(val keyIndex: Int, val transform: DucklakePartitionTransform)

    private data class HivePruningContext(
            val sourceName: String,
            val allMappedSourceNames: Collection<String>,
            val catalogColumnType: String?,
    )

    fun pruneByPartitionValues(
            dataFiles: List<DucklakeDataFile>,
            tableHandle: DucklakeTableHandle,
            tableDataPath: String,
            storedColumnsProvider: () -> Map<Long, DucklakeColumn>,
            partitionNameMapsLoader: (Collection<Long>) -> Map<Long, Map<Long, String>>,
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

        val specsById: Map<Long, DucklakePartitionSpec> = specs.associateBy { it.partitionId }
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
            val storedColumn: DucklakeColumn? = storedColumns[column.columnId]
            val columnBeginSnapshot: Long = storedColumn?.beginSnapshot ?: Long.MAX_VALUE

            val neededMappingIds = collectPrunableMappingIds(
                    candidateFileIds,
                    dataFileById,
                    column,
                    columnBeginSnapshot,
                    partKeysBySpecId,
                    singleSpecPartKeys,
                    filePartValues)
            val partitionNameMaps: Map<Long, Map<Long, String>> =
                    if (neededMappingIds.isEmpty()) emptyMap() else partitionNameMapsLoader(neededMappingIds)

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
                val hiveContext: HivePruningContext? = filePartitionNameMap[column.columnId]?.let { sourceName ->
                    HivePruningContext(sourceName, filePartitionNameMap.values, storedColumn?.columnType)
                }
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
                            storedColumn?.columnType ?: column.catalogColumnType,
                            hiveContext,
                            parsedPathProvider)
                }
            }

            if (candidateFileIds.isEmpty()) {
                log.debug("Pruned all data files by partition values for table %s", tableHandle.tableName)
                return PartitionPruneResult(listOf(), activeSpecs, filePartValues, candidateFileIdsForLookup, specsById)
            }
        }

        val result: List<DucklakeDataFile> = dataFiles.filter { it.dataFileId in candidateFileIds }
        log.debug("Partition pruning: %d -> %d files for table %s", dataFiles.size, result.size, tableHandle.tableName)
        return PartitionPruneResult(result, activeSpecs, filePartValues, candidateFileIdsForLookup, specsById)
    }

    /**
     * Minimal set of `mapping_id`s among currently surviving [candidateFileIds] whose partition
     * pruning on [column] can actually inspect `is_partition = true` name-map entries. Files
     * already excluded, predating [columnBeginSnapshot], lacking a prunable spec mapping on
     * [column], or missing a stored partition value row are skipped without catalog lookups.
     */
    private fun collectPrunableMappingIds(
            candidateFileIds: Set<Long>,
            dataFileById: Map<Long, DucklakeDataFile>,
            column: DucklakeColumnHandle,
            columnBeginSnapshot: Long,
            partKeysBySpecId: Map<Long, Map<Long, List<PartitionKeyMapping>>>,
            singleSpecPartKeys: Map<Long, List<PartitionKeyMapping>>?,
            filePartValues: Map<Long, List<DucklakeFilePartitionValue>>): Set<Long> {
        val needed = linkedSetOf<Long>()
        for (fileId in candidateFileIds) {
            val file = dataFileById.getValue(fileId)
            val mappingId = file.mappingId
            if (mappingId != null &&
                    fileNeedsPartitionNameMapForColumn(
                            file, column, columnBeginSnapshot, partKeysBySpecId, singleSpecPartKeys, filePartValues[fileId])) {
                needed.add(mappingId)
            }
        }
        return needed
    }

    private fun fileNeedsPartitionNameMapForColumn(
            file: DucklakeDataFile,
            column: DucklakeColumnHandle,
            columnBeginSnapshot: Long,
            partKeysBySpecId: Map<Long, Map<Long, List<PartitionKeyMapping>>>,
            singleSpecPartKeys: Map<Long, List<PartitionKeyMapping>>?,
            values: List<DucklakeFilePartitionValue>?): Boolean {
        if (file.beginSnapshot < columnBeginSnapshot || values == null) {
            return false
        }
        val specPartKeys = when {
            file.partitionId != null -> partKeysBySpecId[file.partitionId] ?: return false
            singleSpecPartKeys != null -> singleSpecPartKeys
            else -> return false
        }
        val mappings = specPartKeys[column.columnId] ?: return false
        return mappings.any { mapping ->
            DucklakeFilterPushdown.supportsPartitionPruning(mapping.transform, column.columnType) &&
                    values.any { v -> v.partitionKeyIndex == mapping.keyIndex }
        }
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
            catalogColumnType: String?,
            hiveContext: HivePruningContext?,
            parsedPathProvider: () -> DucklakeHivePartitionCodec.ParsedHivePath): Boolean {
        if (!DucklakeFilterPushdown.supportsPartitionPruning(mapping.transform, column.columnType)) {
            return false
        }
        val partEntry: DucklakeFilePartitionValue = values.firstOrNull { v -> v.partitionKeyIndex == mapping.keyIndex }
                ?: return false
        if (hiveContext != null) {
            return hiveTransformExcludesFile(
                    column,
                    domain,
                    mapping,
                    partEntry.partitionValue,
                    hiveContext,
                    parsedPathProvider())
        }
        // NULL partition value: for IDENTITY every row's source value is NULL, so a domain
        // excluding NULL definitively excludes the file. Temporal transforms (year/month/day/hour)
        // also map non-NULL DuckDB DATE/TIMESTAMP infinity and -infinity to NULL, so a NULL
        // temporal partition value cannot prove the file holds only NULLs — keep it conservatively.
        val partValue: String = partEntry.partitionValue
                ?: return mapping.transform.isIdentity() && !domain.isNullAllowed
        return !partitionValueMatchesDomain(column.columnType, partValue, domain, mapping.transform, catalogColumnType)
    }

    /**
     * Partition pruning for a Hive-mapped (`is_partition = true`) column. Uses the type-resolved
     * decoded path value consistently with registration and projection — including pre-RV-16
     * legacy imports where the catalog recorded raw escaped text (`us%20east`), raw empty/NULL
     * markers, or literal `__HIVE_DEFAULT_PARTITION__`. When path/catalog agreement cannot be
     * established (missing/ambiguous/invalid path segment, non-identity transform, or contradictory
     * catalog text), retains the file conservatively rather than trusting stale catalog values.
     */
    private fun hiveTransformExcludesFile(
            column: DucklakeColumnHandle,
            domain: Domain,
            mapping: PartitionKeyMapping,
            catalogValue: String?,
            hiveContext: HivePruningContext,
            parsedPath: DucklakeHivePartitionCodec.ParsedHivePath): Boolean {
        if (!mapping.transform.isIdentity()) {
            return false
        }
        val matched = parsedPath.lookupMapped(hiveContext.sourceName, hiveContext.allMappedSourceNames)
                as? DucklakeHivePartitionCodec.LookupResult.Matched
                ?: return false
        val hiveEntry = matched.entry
        val resolvedValue: String? = try {
            DucklakeHivePartitionCodec.resolveValueForType(hiveEntry, hiveContext.catalogColumnType)
        }
        catch (_: IllegalArgumentException) {
            return false
        }
        if (!hivePathAgreesWithCatalog(column.columnType, hiveEntry, catalogValue, hiveContext.catalogColumnType)) {
            return false
        }
        val nonNullValue = resolvedValue ?: return !domain.isNullAllowed
        return !partitionValueMatchesDomain(
                column.columnType,
                nonNullValue,
                domain,
                mapping.transform,
                hiveContext.catalogColumnType,
                isHivePartition = true)
    }

    private fun partitionValueMatchesDomain(
            columnType: Type,
            partitionValue: String,
            domain: Domain,
            transform: DucklakePartitionTransform,
            catalogColumnType: String? = null,
            isHivePartition: Boolean = false): Boolean {
        try {
            if (transform.isIdentity()) {
                return identityPartitionValueMatchesDomain(
                        columnType,
                        partitionValue,
                        domain,
                        catalogColumnType,
                        isHivePartition)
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
     * Matches an identity partition value against [domain]. For non-Hive `TIMESTAMP` and
     * `TIMESTAMPTZ` catalog values, unsigned or `+`-prefixed positive-year values without an
     * explicit `(BC)` era marker are ambiguous with legacy Trino metadata (where `yyyy` formatted
     * year `0` as `0001`, `-43` as `0044`, `-9999` as `+10000`, etc.): test both the CE value and,
     * if valid, its legacy BCE counterpart so matching BCE rows are never pruned while CE queries
     * retain exact pruning. Hive-mapped columns (`isHivePartition = true`) use strict DuckDB
     * temporal parsing directly (no legacy `+` BCE rewrite), retaining conservatively on any
     * invalid legacy path value.
     */
    fun identityPartitionValueMatchesDomain(
            columnType: Type,
            partitionValue: String,
            domain: Domain,
            catalogColumnType: String? = null,
            isHivePartition: Boolean = false): Boolean =
        Companion.identityPartitionValueMatchesDomain(
                columnType, partitionValue, domain, catalogColumnType, isHivePartition)

    companion object {
        private val log: Logger = Logger.get(DucklakePartitionPruner::class.java)

        fun identityPartitionValueMatchesDomain(
                columnType: Type,
                partitionValue: String,
                domain: Domain,
                catalogColumnType: String? = null,
                isHivePartition: Boolean = false): Boolean {
            if (isHivePartition || (columnType !is TimestampType && columnType !is TimestampWithTimeZoneType)) {
                return domain.includesNullableValue(
                        DucklakePartitionValueParser.parseIdentity(
                                columnType,
                                partitionValue,
                                catalogColumnType,
                                requireExplicitTimeZone = isHivePartition))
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
        fun resolvePartitionValuesByColumnId(
                primary: DucklakeDataFile,
                dataFilePath: String,
                activePartitionSpec: Optional<DucklakePartitionSpec>,
                partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>>,
                partitionNameMapsByMappingId: Map<Long, Map<Long, String>>,
                storedColumns: Map<Long, DucklakeColumn>? = null): Map<Long, String?> {
            val identityPartitionValues: Map<Long, String?> = buildIdentityPartitionValues(
                    primary.dataFileId,
                    primary.partitionId,
                    activePartitionSpec,
                    partitionValuesByFile)
            val allHiveKeys: Map<Long, String> = primary.mappingId
                    ?.let { mid -> partitionNameMapsByMappingId[mid] }
                    ?: mapOf()
            if (allHiveKeys.isEmpty()) {
                return identityPartitionValues
            }
            // Catalog identity fallback applies ONLY to non-Hive columns. Every authoritative
            // Hive-mapped (`is_partition = true`) column must resolve from the file path — never
            // silently falling back to legacy raw catalog text, initialDefault, or NULL.
            val nonHiveIdentityValues: Map<Long, String?> =
                    identityPartitionValues.filterKeys { it !in allHiveKeys }
            val requiredHiveKeys: Map<Long, String> =
                    if (storedColumns == null) allHiveKeys else allHiveKeys.filterKeys { it in storedColumns }
            val catalogTypesByColumnId: Map<Long, String> =
                    storedColumns?.mapValues { it.value.columnType } ?: emptyMap()
            val hivePartitionValues: Map<Long, String?> = resolveRequiredHivePartitionValues(
                    dataFilePath, requiredHiveKeys, allHiveKeys.values, catalogTypesByColumnId)
            return when {
                hivePartitionValues.isEmpty() -> nonHiveIdentityValues
                nonHiveIdentityValues.isEmpty() -> hivePartitionValues
                else -> nonHiveIdentityValues + hivePartitionValues
            }
        }

        /**
         * Strictly resolve every authoritative Hive-mapped column in [partitionKeysByColumnId]
         * from [dataFilePath] using each column's DuckLake catalog type. Fails loudly with
         * [TrinoException] when any mapped key is missing, malformed, ambiguous, invalid UTF-8,
         * or an invalid `uint128` literal (matching DuckLake).
         */
        fun resolveRequiredHivePartitionValues(
                dataFilePath: String,
                partitionKeysByColumnId: Map<Long, String>,
                allMappedSourceNames: Collection<String> = partitionKeysByColumnId.values,
                catalogTypesByColumnId: Map<Long, String> = emptyMap()): Map<Long, String?> {
            if (partitionKeysByColumnId.isEmpty()) {
                return mapOf()
            }
            val parsedPath: DucklakeHivePartitionCodec.ParsedHivePath =
                    DucklakeHivePartitionCodec.parsePath(dataFilePath)
            val claimedRawKeys = parsedPath.claimedRawKeys(allMappedSourceNames)
            val out: MutableMap<Long, String?> = linkedMapOf()
            for ((columnId, sourceName) in partitionKeysByColumnId) {
                val result = parsedPath.lookup(sourceName, claimedRawKeys)
                val catalogColumnType = catalogTypesByColumnId[columnId]
                var resolvedValue: String? = null
                val errorMessage: String? = when (result) {
                    is DucklakeHivePartitionCodec.LookupResult.Matched -> {
                        try {
                            resolvedValue = DucklakeHivePartitionCodec.resolveValueForType(result.entry, catalogColumnType)
                            null
                        }
                        catch (e: IllegalArgumentException) {
                            "Invalid Hive partition value for key '$sourceName' (column_id $columnId) " +
                                    "in file '$dataFilePath': ${e.message}"
                        }
                    }
                    is DucklakeHivePartitionCodec.LookupResult.Ambiguous ->
                        "Ambiguous Hive partition keys ${result.rawKeys} for mapped key '$sourceName' " +
                                "(column_id $columnId) in file '$dataFilePath'"
                    DucklakeHivePartitionCodec.LookupResult.NotFound ->
                        "Failed to resolve Hive partition key '$sourceName' (column_id $columnId) " +
                                "from file path '$dataFilePath'"
                }
                if (errorMessage != null) {
                    throw TrinoException(GENERIC_INTERNAL_ERROR, errorMessage)
                }
                out[columnId] = resolvedValue
            }
            return out
        }

        /**
         * True when the catalog's stored `partition_value` agrees with the type-resolved Hive path
         * segment: either exact resolved match (new imports, including `null == null` and `"" == ""`),
         * exact raw-segment match (pre-RV-16 legacy imports storing raw `us%20east`, raw `NULL`/`""`,
         * or literal `__HIVE_DEFAULT_PARTITION__`), `uint128` canonical equivalence, or typed value
         * equivalence for non-VARCHAR columns. Contradictory or unparseable pairs return `false` so
         * pruning retains the file safely.
         */
        fun hivePathAgreesWithCatalog(
                columnType: Type,
                hiveEntry: DucklakeHivePartitionCodec.HivePartitionEntry,
                catalogValue: String?,
                catalogColumnType: String? = null): Boolean {
            val resolvedValue: String? = try {
                DucklakeHivePartitionCodec.resolveValueForType(hiveEntry, catalogColumnType)
            }
            catch (_: IllegalArgumentException) {
                return false
            }
            if (columnType is TimestampWithTimeZoneType) {
                if (catalogValue == null || resolvedValue == null) {
                    return catalogValue == resolvedValue || catalogValue == hiveEntry.rawValue
                }
                return try {
                    DucklakePartitionValueParser.parseIdentity(columnType, catalogValue, catalogColumnType) ==
                            DucklakePartitionValueParser.parseIdentity(
                                    columnType, resolvedValue, catalogColumnType, requireExplicitTimeZone = true)
                }
                catch (_: UnsupportedOperationException) {
                    false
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
            if (catalogValue == resolvedValue || catalogValue == hiveEntry.rawValue) {
                return true
            }
            if (catalogValue == null || resolvedValue == null) {
                return false
            }
            if (DucklakePartitionComputer.isUnsignedCatalogType(catalogColumnType)) {
                return DucklakePartitionComputer.tryCanonicalizeUnsigned(catalogColumnType, catalogValue) == resolvedValue
            }
            if (columnType is VarcharType) {
                return false
            }
            return try {
                DucklakePartitionValueParser.parseIdentity(columnType, catalogValue, catalogColumnType) ==
                        DucklakePartitionValueParser.parseIdentity(columnType, resolvedValue, catalogColumnType)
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
         * `null` (so `initialDefault` never replaces it), empty `key=` maps to `""`, and keys that
         * are absent, malformed, ambiguous, or invalid UTF-8 are omitted.
         */
        fun parseHivePartitionColumnValues(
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
            val claimedRawKeys = parsedPath.claimedRawKeys(partitionKeysByColumnId.values)
            val out: MutableMap<Long, String?> = linkedMapOf()
            for ((columnId, sourceName) in partitionKeysByColumnId) {
                val matched = parsedPath.lookup(sourceName, claimedRawKeys) as? DucklakeHivePartitionCodec.LookupResult.Matched
                if (matched != null && matched.entry.valueDecodeError == null) {
                    out[columnId] = matched.entry.value
                }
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
        fun buildIdentityPartitionValues(
                dataFileId: Long,
                filePartitionId: Long?,
                activePartitionSpec: Optional<DucklakePartitionSpec>,
                partitionValuesByFile: Map<Long, List<DucklakeFilePartitionValue>>): Map<Long, String?> {
            if (activePartitionSpec.isEmpty) {
                return mapOf()
            }
            val spec: DucklakePartitionSpec = activePartitionSpec.get()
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
