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

import com.google.common.collect.ImmutableList
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeNameMap
import dev.brikk.ducklake.catalog.DucklakeNameMapEntry
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType
import io.trino.spi.type.BooleanType
import io.trino.spi.type.DateType
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType
import io.trino.spi.type.IntegerType
import io.trino.spi.type.MapType
import io.trino.spi.type.RealType
import io.trino.spi.type.RowType
import io.trino.spi.type.SmallintType
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.TinyintType
import io.trino.spi.type.Type
import io.trino.spi.type.UuidType
import io.trino.spi.type.VarbinaryType
import io.trino.spi.type.VarcharType
import org.apache.parquet.schema.GroupType
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.LogicalTypeAnnotationVisitor
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.UUIDLogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import java.time.DateTimeException
import java.util.Locale
import java.util.Optional

/**
 * Recursively matches a parquet file's schema against a DuckLake table's field
 * tree by case-insensitive name, type-checks each leaf, and emits a
 * [DucklakeNameMap] that records the source-name → target-field-id
 * mapping for the file. Mirrors upstream's `DuckLakeFileProcessor::MapColumns`
 * and `MapColumn` in `ducklake_add_data_files.cpp`.
 *
 * Modes:
 *
 *   - `allowMissing` — table columns absent from the file are allowed
 *       (NULL at read time) instead of throwing.
 *   - `ignoreExtraColumns` — parquet columns absent from the table
 *       are silently skipped instead of throwing.
 *   - `hivePartitionValues` — pre-parsed `key=value` pairs from
 *       the file path. When the table has a column matching a key, the column
 *       is treated as a hive-partition column: it gets a `is_partition=true`
 *       name-map entry and a partition value record, and need not exist in the
 *       parquet schema.
 *
 */
internal class DucklakeAddFilesNameMapper(
        private val typeConverter: DucklakeTypeConverter,
        private val allowMissing: Boolean,
        private val ignoreExtraColumns: Boolean,
        private val hivePartitionPath: DucklakeHivePartitionCodec.ParsedHivePath,
        private val fileName: String,
        private val tableName: String,
) {
    private val resultEntries: MutableList<DucklakeNameMapEntry> = mutableListOf()
    private val topLevelMatches: MutableList<TopLevelMatch> = mutableListOf()
    private val partitionValues: MutableMap<Int, String?> = linkedMapOf()
    private val leafStatsTargets: MutableList<LeafStatsTarget> = mutableListOf()
    private val leafCounter: IntArray = intArrayOf(0)

    /**
     * Result bundle returned from [map]. `leafStatsTargets` lists
     * one entry per matched parquet leaf (in file leaf order) for
     * [DucklakeStatsExtractor] to consume; skipped or hive-overridden
     * parquet leaves contribute no entry but still advance the underlying
     * parquet column index so `parquetColumnIndex` on later targets
     * stays aligned with `RowGroup.columns`.
     */
    data class Result(
            val nameMap: DucklakeNameMap,
            val topLevelMatches: List<TopLevelMatch>,
            val partitionValues: Map<Int, String?>,
            val leafStatsTargets: List<LeafStatsTarget>,
    )

    /**
     * One top-level parquet column matched to a DuckLake field. `parquetIndex`
     * is the column's position in the parquet root schema (in file order), used to
     * align the existing stats extractor's positional column lookup.
     */
    data class TopLevelMatch(
            val parquetIndex: Int,
            val fieldId: Long,
            val columnName: String,
            val targetType: Type,
    )

    fun map(parquetSchema: MessageType, allColumns: List<DucklakeColumn>, topLevelColumns: List<DucklakeColumn>): Result {
        val childrenByParent: MutableMap<Long, MutableMap<String, DucklakeColumn>> = hashMapOf()
        for (column in allColumns) {
            column.parentColumn?.let { parentId ->
                childrenByParent
                        .computeIfAbsent(parentId) { _ -> hashMapOf() }[column.columnName.lowercase(Locale.ROOT)] =
                    column
            }
        }

        val topByName: Map<String, DucklakeColumn> =
                topLevelColumns.associateBy { it.columnName.lowercase(Locale.ROOT) }
        val hiveEntryByColumnLower: Map<String, DucklakeHivePartitionCodec.HivePartitionEntry> =
                resolveHiveEntriesForColumns(topLevelColumns)

        val parquetFields: List<org.apache.parquet.schema.Type> = parquetSchema.fields
        val tableColumnsMatched: MutableMap<String, Int> = hashMapOf()

        for (i in parquetFields.indices) {
            val parquetField = parquetFields[i]
            val parquetName = parquetField.name
            val parquetNameLower = parquetName.lowercase(Locale.ROOT)

            val match: DucklakeColumn? = topByName[parquetNameLower]
            if (match == null) {
                if (ignoreExtraColumns) {
                    // Walk past the skipped column's parquet leaves so subsequent
                    // matched leaves get the right RowGroup.columns offset.
                    leafCounter[0] += countParquetLeaves(parquetField)
                    continue
                }
                throw DucklakeAddFilesException(
                        "Column \"$parquetName\" exists in file \"$fileName\" but was not found in table \"$tableName\". " +
                                "Set ignore_extra_columns => true to add the file anyway")
            }
            // If the matched column is also named in the hive path, the path value takes
            // precedence (upstream behavior — a file under part=10/foo.parquet wins over
            // any 'part' column inside the parquet itself).
            if (parquetNameLower in hiveEntryByColumnLower) {
                // Hive value replaces the parquet column entirely — no leaf stats from
                // the parquet column chunks. Advance the counter so later leaves stay
                // aligned with the row group.
                leafCounter[0] += countParquetLeaves(parquetField)
                continue
            }
            val targetType: Type = typeConverter.toTrinoType(match, allColumns)
            val entry = mapField(parquetField, parquetName, match, targetType, childrenByParent)
            resultEntries.add(entry)
            topLevelMatches.add(TopLevelMatch(i, match.columnId, parquetName, targetType))
            tableColumnsMatched[parquetNameLower] = i
        }

        for (column in topLevelColumns) {
            val columnNameLower = column.columnName.lowercase(Locale.ROOT)
            if (tableColumnsMatched.containsKey(columnNameLower)) {
                continue
            }
            val hiveEntry = hiveEntryByColumnLower[columnNameLower]
            if (hiveEntry != null) {
                val targetType: Type = typeConverter.toTrinoType(column, allColumns)
                if (isNestedType(targetType) || !DucklakePartitionComputer.isIdentityPartitionable(targetType)) {
                    throw DucklakeAddFilesException(String.format(
                            "Type \"%s\" is not supported for hive partitioning (column \"%s\")",
                            targetType.displayName, column.columnName))
                }
                val hiveValue: String? = try {
                    DucklakeHivePartitionCodec.resolveValueForType(hiveEntry, column.columnType)
                }
                catch (e: IllegalArgumentException) {
                    throw invalidHivePartitionValue(column, targetType, hiveEntry.rawValue, e)
                }
                if (hiveValue == null && !column.nullsAllowed) {
                    throw DucklakeAddFilesException(String.format(
                            "NOT NULL constraint failed: hive partition column \"%s\" resolved to NULL " +
                                    "(raw segment \"%s\") in file \"%s\"",
                            column.columnName, hiveEntry.rawValue, fileName))
                }
                val storedPartitionValue: String? = if (hiveValue != null) {
                    val parsed = validateHivePartitionValue(column, targetType, hiveValue)
                    when {
                        targetType is TimestampWithTimeZoneType ->
                            DucklakePartitionComputer.formatCanonicalUtcTimestamptz(parsed)
                        targetType == BooleanType.BOOLEAN ->
                            (parsed as Boolean).toString()
                        else -> hiveValue
                    }
                } else {
                    null
                }
                resultEntries.add(DucklakeNameMapEntry(
                        hiveEntry.rawKey, column.columnId, true, listOf()))
                partitionValues[toIntFieldIndex(column.columnId)] = storedPartitionValue
                continue
            }
            if (!allowMissing) {
                throw DucklakeAddFilesException(String.format(
                        "Column \"%s\" exists in table \"%s\" but was not found in file \"%s\". "
                                + "Set allow_missing => true to allow missing fields and columns",
                        column.columnName, tableName, fileName))
            }
        }

        return Result(
                DucklakeNameMap(ImmutableList.copyOf(resultEntries)),
                ImmutableList.copyOf(topLevelMatches),
                LinkedHashMap(partitionValues),
                ImmutableList.copyOf(leafStatsTargets))
    }

    private fun resolveHiveEntriesForColumns(
            topLevelColumns: List<DucklakeColumn>,
    ): Map<String, DucklakeHivePartitionCodec.HivePartitionEntry> {
        if (hivePartitionPath.isEmpty()) {
            return emptyMap()
        }
        val claimedRawKeys = hivePartitionPath.claimedRawKeys(topLevelColumns.map { it.columnName })
        val resolved: MutableMap<String, DucklakeHivePartitionCodec.HivePartitionEntry> = linkedMapOf()
        for (column in topLevelColumns) {
            when (val result = hivePartitionPath.lookup(column.columnName, claimedRawKeys)) {
                is DucklakeHivePartitionCodec.LookupResult.Matched -> {
                    resolved[column.columnName.lowercase(Locale.ROOT)] = result.entry
                }
                is DucklakeHivePartitionCodec.LookupResult.Ambiguous -> {
                    throw DucklakeAddFilesException(String.format(
                            "Ambiguous hive partition keys %s for column \"%s\" in file \"%s\"",
                            result.rawKeys, column.columnName, fileName))
                }
                DucklakeHivePartitionCodec.LookupResult.NotFound -> {}
            }
        }
        return resolved
    }

    private fun validateHivePartitionValue(column: DucklakeColumn, targetType: Type, value: String): Any {
        val parsed = parseHivePartitionValue(column, targetType, value)
        validateUnsignedHiveRange(column, targetType, value)
        return parsed
    }

    private fun parseHivePartitionValue(column: DucklakeColumn, targetType: Type, value: String): Any {
        val failure: RuntimeException = try {
            return DucklakePartitionValueParser.parseIdentity(
                targetType,
                value,
                column.columnType,
                requireExplicitTimeZone = true,
            )
        }
        catch (e: UnsupportedOperationException) {
            throw TrinoException(
                NOT_SUPPORTED,
                "Unsupported hive partition value \"$value\" for column \"${column.columnName}\" " +
                    "(${targetType.displayName}) in file \"$fileName\": ${e.message}",
                e,
            )
        }
        catch (e: IllegalArgumentException) {
            e
        }
        catch (e: ArithmeticException) {
            e
        }
        catch (e: DateTimeException) {
            e
        }
        throw invalidHivePartitionValue(column, targetType, value, failure)
    }

    private fun validateUnsignedHiveRange(column: DucklakeColumn, targetType: Type, value: String) {
        if (!DucklakePartitionComputer.isUnsignedCatalogType(column.columnType)) {
            return
        }
        if (DucklakePartitionComputer.tryCanonicalizeUnsigned(column.columnType, value) == null) {
            throw DucklakeAddFilesException(String.format(
                    "Invalid hive partition value \"%s\" for column \"%s\" (%s) in file \"%s\": out of range for %s",
                    value, column.columnName, targetType.displayName, fileName, column.columnType))
        }
    }

    private fun invalidHivePartitionValue(
            column: DucklakeColumn,
            targetType: Type,
            value: String,
            cause: RuntimeException,
    ): DucklakeAddFilesException =
        DucklakeAddFilesException(String.format(
                "Invalid hive partition value \"%s\" for column \"%s\" (%s) in file \"%s\"",
                value, column.columnName, targetType.displayName, fileName), cause)

    private fun mapField(
            parquetField: org.apache.parquet.schema.Type,
            parquetName: String,
            target: DucklakeColumn,
            targetType: Type,
            childrenByParent: Map<Long, Map<String, DucklakeColumn>>,
    ): DucklakeNameMapEntry {
        if (parquetField.isPrimitive) {
            if (targetType is RowType || targetType is ArrayType || targetType is MapType) {
                throw DucklakeAddFilesException(String.format(
                        "Column \"%s\" in file \"%s\" is primitive but table column has nested type %s",
                        parquetName, fileName, targetType.displayName
                ))
            }
            val primitive = parquetField.asPrimitiveType()
            val isParquetInterval = DucklakeParquetPromotedCoercion.isIntervalLeaf(primitive)
            val isTargetInterval = target.columnType.equals("interval", ignoreCase = true)
            if (isParquetInterval || isTargetInterval) {
                checkIntervalCompatible(primitive, isParquetInterval, isTargetInterval, target, targetType, parquetName)
            }
            else {
                val source: Type = parquetPrimitiveToTrino(primitive, parquetName)
                val requiredUnsignedDigits = DucklakeParquetPromotedCoercion.unsignedDecimalMinIntegerDigits(primitive)
                if (targetType is DecimalType && requiredUnsignedDigits != null) {
                    DucklakeAddFilesTypeChecker.checkUnsignedDecimalCompatible(
                            targetType, requiredUnsignedDigits, parquetName, fileName, tableName)
                }
                else {
                    DucklakeAddFilesTypeChecker.checkCompatible(targetType, source, parquetName, fileName, tableName)
                }
            }
            // Record one leaf stats target per matched parquet primitive. Upstream's
            // MapColumnStats keys these by the catalog field_id (target.columnId()),
            // not by parquet path; DucklakeStatsExtractor decodes min/max bytes using
            // the physical parquet leaf width and widens to targetType as needed.
            leafStatsTargets.add(LeafStatsTarget(
                    target.columnId,
                    targetType,
                    leafCounter[0],
                    DucklakeStatsExtractor.hasUnsafeCatalogBounds(targetType, target.columnType)))
            leafCounter[0]++
            return DucklakeNameMapEntry(parquetName, target.columnId, false, listOf())
        }

        val group: GroupType = parquetField.asGroupType()
        return when (targetType) {
            is RowType -> mapStruct(group, parquetName, target, targetType, childrenByParent)
            is ArrayType -> mapList(group, parquetName, target, targetType, childrenByParent)
            is MapType -> mapMap(group, parquetName, target, targetType, childrenByParent)
            else -> throw DucklakeAddFilesException(String.format(
                    "Column \"%s\" in file \"%s\" is a group but table column has primitive type %s",
                    parquetName, fileName, targetType.displayName
            ))
        }
    }

    private fun checkIntervalCompatible(
            primitive: PrimitiveType,
            isParquetInterval: Boolean,
            isTargetInterval: Boolean,
            target: DucklakeColumn,
            targetType: Type,
            parquetName: String) {
        val reason = when {
            !isParquetInterval ->
                "expected interval, found ${parquetPrimitiveToTrino(primitive, parquetName).displayName}"
            !isTargetInterval || targetType !is VarcharType || !targetType.isUnbounded ->
                "expected ${target.columnType}, found interval"
            primitive.primitiveTypeName != PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY ||
                    primitive.typeLength != DucklakeParquetPromotedCoercion.INTERVAL_BYTE_LENGTH ->
                "invalid Parquet INTERVAL physical type $primitive " +
                        "(expected FIXED_LEN_BYTE_ARRAY(${DucklakeParquetPromotedCoercion.INTERVAL_BYTE_LENGTH}))"
            else -> null
        }
        if (reason != null) {
            throw DucklakeAddFilesException(
                    "Failed to map column \"$parquetName\" from file \"$fileName\" to table \"$tableName\": $reason")
        }
    }

    private fun mapStruct(
            group: GroupType,
            parquetName: String,
            target: DucklakeColumn,
            rowType: RowType,
            childrenByParent: Map<Long, Map<String, DucklakeColumn>>,
    ): DucklakeNameMapEntry {
        val children: Map<String, DucklakeColumn> = childrenByParent[target.columnId] ?: emptyMap()
        val childEntries: MutableList<DucklakeNameMapEntry> = mutableListOf()
        for (field in group.fields) {
            val fieldName = field.name
            val childTarget: DucklakeColumn? = children[fieldName.lowercase(Locale.ROOT)]
            if (childTarget == null) {
                if (ignoreExtraColumns) {
                    leafCounter[0] += countParquetLeaves(field)
                    continue
                }
                throw DucklakeAddFilesException(String.format(
                        "Struct field \"%s.%s\" exists in file \"%s\" but was not found in table \"%s\". "
                                + "Set ignore_extra_columns => true to add the file anyway",
                        parquetName, fieldName, fileName, tableName))
            }
            val childTrinoType: Type = findRowFieldType(rowType, childTarget.columnName)
                ?: // Catalog and Trino-side row type out of sync — shouldn't happen for a
                // freshly converted type. Defensive throw.
                throw DucklakeAddFilesException(
                    String.format(
                        "Internal: struct field \"%s.%s\" not found in target row type for table \"%s\"",
                        parquetName, fieldName, tableName
                    )
                )
            childEntries.add(mapField(field, fieldName, childTarget, childTrinoType, childrenByParent))
        }
        return DucklakeNameMapEntry(parquetName, target.columnId, false, childEntries)
    }

    private fun mapList(
            group: GroupType,
            parquetName: String,
            target: DucklakeColumn,
            arrayType: ArrayType,
            childrenByParent: Map<Long, Map<String, DucklakeColumn>>,
    ): DucklakeNameMapEntry {
        // Parquet LIST: one repeated child group ("list") containing one element field.
        if (group.fieldCount != 1) {
            throw DucklakeAddFilesException(String.format(
                    "Column \"%s\" in file \"%s\" has unexpected LIST shape (expected one child group, found %d)",
                    parquetName, fileName, group.fieldCount
            ))
        }
        val middle: org.apache.parquet.schema.Type = group.getType(0)
        var elementParquetType: org.apache.parquet.schema.Type = middle
        if (!middle.isPrimitive && middle.asGroupType().fieldCount == 1) {
            elementParquetType = middle.asGroupType().getType(0)
        }
        // Catalog has a single synthetic child for list element.
        val children: Map<String, DucklakeColumn> = childrenByParent.getOrDefault(target.columnId, mapOf())
        if (children.size != 1) {
            throw DucklakeAddFilesException(String.format(
                    "Column \"%s\" in file \"%s\" maps to ARRAY but table side has %d list-element columns",
                    parquetName, fileName, children.size))
        }
        val elementTarget: DucklakeColumn = children.values.first()
        val childEntry = mapField(elementParquetType, "element", elementTarget,
                arrayType.elementType, childrenByParent)
        return DucklakeNameMapEntry(parquetName, target.columnId, false, listOf(childEntry))
    }

    private fun mapMap(
            group: GroupType,
            parquetName: String,
            target: DucklakeColumn,
            mapType: MapType,
            childrenByParent: Map<Long, Map<String, DucklakeColumn>>,
    ): DucklakeNameMapEntry {
        // Parquet MAP: one repeated child group ("key_value") with two fields key, value.
        if (group.fieldCount != 1) {
            throw DucklakeAddFilesException(String.format(
                    "Column \"%s\" in file \"%s\" has unexpected MAP shape (expected one child group, found %d)",
                    parquetName, fileName, group.fieldCount
            ))
        }
        // Guard the key_value child shape before asGroupType(): a MAP whose single child is a
        // primitive (a malformed/foreign 2-level encoding) would otherwise throw a raw parquet
        // ClassCastException that escapes the caller's DucklakeAddFilesException catch and
        // surfaces as an internal error instead of a clean INVALID_PROCEDURE_ARGUMENT. Mirrors
        // the !isPrimitive() guard mapList() already applies to its middle group.
        if (group.getType(0).isPrimitive) {
            throw DucklakeAddFilesException(String.format(
                    "Column \"%s\" in file \"%s\" has unexpected MAP shape (key_value child must be a group)",
                    parquetName, fileName))
        }
        val kvGroup: GroupType = group.getType(0).asGroupType()
        if (kvGroup.fieldCount != 2) {
            throw DucklakeAddFilesException(String.format(
                    "Column \"%s\" in file \"%s\" has unexpected MAP shape (key_value group must have 2 fields)",
                    parquetName, fileName))
        }
        val children: Map<String, DucklakeColumn> = childrenByParent.getOrDefault(target.columnId, mapOf())
        val keyTarget: DucklakeColumn? = children["key"]
        val valueTarget: DucklakeColumn? = children["value"]
        if (keyTarget == null || valueTarget == null) {
            throw DucklakeAddFilesException(String.format(
                    "Column \"%s\" maps to MAP but table side is missing key/value child columns",
                    parquetName))
        }
        val keyEntry = mapField(kvGroup.getType(0), "key", keyTarget,
                mapType.keyType, childrenByParent)
        val valueEntry = mapField(kvGroup.getType(1), "value", valueTarget,
                mapType.valueType, childrenByParent)
        return DucklakeNameMapEntry(parquetName, target.columnId, false, listOf(keyEntry, valueEntry))
    }

    /**
     * Best-effort parquet primitive → Trino type. Mirrors upstream's
     * `DuckLakeParquetTypeChecker::DeriveLogicalType`. Errors raised here become
     * "Failed to map column..." messages at the call site.
     */
    private fun parquetPrimitiveToTrino(type: PrimitiveType, parquetName: String): Type {
        val annotation: LogicalTypeAnnotation? = type.logicalTypeAnnotation
        if (annotation != null) {
            val result: Optional<Type> = annotation.accept(object : LogicalTypeAnnotationVisitor<Type> {
                override fun visit(a: StringLogicalTypeAnnotation): Optional<Type> {
                    return Optional.of(VarcharType.VARCHAR)
                }

                override fun visit(a: DecimalLogicalTypeAnnotation): Optional<Type> {
                    return Optional.of(DecimalType.createDecimalType(a.precision, a.scale))
                }

                override fun visit(a: IntLogicalTypeAnnotation): Optional<Type> {
                    if (a.isSigned) {
                        return Optional.of(when (a.bitWidth) {
                            8 -> TinyintType.TINYINT
                            16 -> SmallintType.SMALLINT
                            32 -> IntegerType.INTEGER
                            else -> BigintType.BIGINT
                        })
                    }
                    // unsigned widens upstream — pin to next-larger signed type for safety
                    return Optional.of(when (a.bitWidth) {
                        8 -> SmallintType.SMALLINT
                        16 -> IntegerType.INTEGER
                        32 -> BigintType.BIGINT
                        else -> DecimalType.createDecimalType(20, 0)
                    })
                }

                override fun visit(a: LogicalTypeAnnotation.DateLogicalTypeAnnotation): Optional<Type> {
                    return Optional.of(DateType.DATE)
                }

                override fun visit(a: TimestampLogicalTypeAnnotation): Optional<Type> {
                    val precision = timeUnitPrecision(a.unit)
                    if (a.isAdjustedToUTC) {
                        return Optional.of(TimestampWithTimeZoneType.createTimestampWithTimeZoneType(precision))
                    }
                    return Optional.of(TimestampType.createTimestampType(precision))
                }

                override fun visit(a: TimeLogicalTypeAnnotation): Optional<Type> {
                    val precision = timeUnitPrecision(a.unit)
                    return Optional.of(io.trino.spi.type.TimeType.createTimeType(precision))
                }

                override fun visit(a: UUIDLogicalTypeAnnotation): Optional<Type> {
                    return Optional.of(UuidType.UUID)
                }
            })
            if (result.isPresent) {
                return result.get()
            }
        }
        when (type.primitiveTypeName) {
            PrimitiveType.PrimitiveTypeName.BOOLEAN -> return BooleanType.BOOLEAN
            PrimitiveType.PrimitiveTypeName.INT32 -> return IntegerType.INTEGER
            PrimitiveType.PrimitiveTypeName.INT64 -> return BigintType.BIGINT
            PrimitiveType.PrimitiveTypeName.INT96 -> return TimestampType.createTimestampType(6)
            PrimitiveType.PrimitiveTypeName.FLOAT -> return RealType.REAL
            PrimitiveType.PrimitiveTypeName.DOUBLE -> return DoubleType.DOUBLE
            PrimitiveType.PrimitiveTypeName.BINARY,
            PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY -> return VarbinaryType.VARBINARY
            else -> {}
        }
        throw DucklakeAddFilesException(String.format(
                "Unrecognized parquet primitive type %s for column \"%s\" in file \"%s\"",
                type.primitiveTypeName, parquetName, fileName))
    }

    companion object {
        /**
         * Number of primitive leaves in a parquet schema subtree — i.e., the number
         * of `RowGroup.columns` entries this subtree contributes. Used to
         * advance the leaf-index counter past skipped or hive-overridden parquet
         * columns so subsequent stats targets stay aligned with the row group.
         */
        private fun countParquetLeaves(field: org.apache.parquet.schema.Type): Int {
            if (field.isPrimitive) {
                return 1
            }
            var total = 0
            for (child in field.asGroupType().fields) {
                total += countParquetLeaves(child)
            }
            return total
        }

        private fun findRowFieldType(rowType: RowType, fieldName: String): Type? {
            for (field in rowType.fields) {
                if (field.name.isPresent && field.name.get().equals(fieldName, ignoreCase = true)) {
                    return field.type
                }
            }
            return null
        }

        private fun isNestedType(type: Type): Boolean =
            type is RowType || type is ArrayType || type is MapType

        private fun toIntFieldIndex(columnId: Long): Int {
            if (columnId > Integer.MAX_VALUE) {
                throw DucklakeAddFilesException("DuckLake column_id exceeds Integer range: $columnId")
            }
            return columnId.toInt()
        }

        private fun timeUnitPrecision(unit: TimeUnit): Int {
            return when (unit) {
                TimeUnit.MILLIS -> 3
                TimeUnit.MICROS -> 6
                TimeUnit.NANOS -> 9
            }
        }
    }
}
