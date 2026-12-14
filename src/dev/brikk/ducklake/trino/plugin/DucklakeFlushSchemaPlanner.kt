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
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DateType
import io.trino.spi.type.DecimalType
import io.trino.spi.type.Decimals
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimeType
import io.trino.spi.type.TimeWithTimeZoneType
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.Type
import io.trino.spi.type.UuidType
import io.trino.spi.type.VarbinaryType
import io.trino.spi.type.VarcharType
import org.apache.parquet.schema.LogicalTypeAnnotation.DateLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.UUIDLogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import java.math.BigDecimal
import java.math.BigInteger
import java.math.RoundingMode
import java.util.Locale

/**
 * Plans the physical Parquet write column tree for one historical inlined schema version during
 * `flush_inlined_data`.
 *
 * Keeps each historical column's shape, `column_id`, `column_name`, and historical type whenever
 * the written Parquet representation is readable at both the historical schema (time-travel) and
 * the current schema. When a promoted leaf cannot be written in its historical representation in a
 * form readable at the current schema (`uint128 -> float32/float64`, or `int128 -> float32/float64`
 * when any row exceeds 38 decimal digits), promotes that leaf to its current floating type so the
 * flushed file is exact and readable at the current schema. Refuses flush before opening any
 * Parquet file if any evolved leaf would produce a Parquet physical type unreadable at the current
 * schema.
 */
internal object DucklakeFlushSchemaPlanner {
    private val CONTAINER_TYPES: Set<String> = setOf("struct", "list", "map")
    private val FLOATING_TYPES: Set<String> = setOf("float32", "float64")
    private val TEN_POW_38: BigInteger = BigInteger.TEN.pow(Decimals.MAX_PRECISION)

    private sealed interface LeafStep {
        data class StructField(val fieldName: String) : LeafStep
        data object ListElement : LeafStep
        data object MapKey : LeafStep
        data object MapValue : LeafStep
    }

    private data class LeafLocation(val topLevelIndex: Int, val steps: List<LeafStep>)

    fun planWriteColumns(
            historicalTopLevel: List<DucklakeColumn>,
            historicalAllColumns: List<DucklakeColumn>,
            currentAllColumns: List<DucklakeColumn>,
            changes: List<DucklakeInlinedChangeRow>,
            typeConverter: DucklakeTypeConverter): List<DucklakeColumn> {
        val currentById = currentAllColumns.associateBy { it.columnId }
        val leafLocations = indexLeafLocations(historicalTopLevel, historicalAllColumns)
        return historicalAllColumns.map { histCol ->
            resolveLeafColumn(histCol, currentById[histCol.columnId], leafLocations, changes, typeConverter)
        }
    }

    private fun resolveLeafColumn(
            histCol: DucklakeColumn,
            currCol: DucklakeColumn?,
            leafLocations: Map<Long, LeafLocation>,
            changes: List<DucklakeInlinedChangeRow>,
            typeConverter: DucklakeTypeConverter): DucklakeColumn {
        val histBase = baseType(histCol.columnType)
        if (histBase in CONTAINER_TYPES || currCol == null) {
            return histCol
        }
        val histNorm = normalizeType(histCol.columnType)
        val currNorm = normalizeType(currCol.columnType)
        if (histNorm == currNorm) {
            return histCol
        }
        val effectiveCol = when {
            histNorm == "uint128" && currNorm in FLOATING_TYPES ->
                histCol.copy(columnType = currCol.columnType)
            histNorm == "int128" && currNorm in FLOATING_TYPES &&
                    leafHasValueExceedingDecimal38(leafLocations[histCol.columnId], changes) ->
                histCol.copy(columnType = currCol.columnType)
            else -> histCol
        }
        requireCurrentReadable(histCol, effectiveCol, currCol, typeConverter)
        return effectiveCol
    }

    private fun requireCurrentReadable(
            histCol: DucklakeColumn,
            effectiveCol: DucklakeColumn,
            currCol: DucklakeColumn,
            typeConverter: DucklakeTypeConverter) {
        val writeTrinoType = typeConverter.toTrinoType(effectiveCol.columnType)
        val currentTrinoType = typeConverter.toTrinoType(currCol.columnType)
        val writtenPhysical = DucklakeParquetWriteSchema(listOf(writeTrinoType), listOf(effectiveCol.columnName))
                .messageType.getType(0).asPrimitiveType()
        if (!isParquetPhysicalReadableAs(writtenPhysical, currentTrinoType)) {
            throw TrinoException(
                    NOT_SUPPORTED,
                    "flush_inlined_data cannot flush column '${histCol.columnName}' (column_id=${histCol.columnId}) " +
                            "from historical type '${histCol.columnType}' for current type '${currCol.columnType}': " +
                            "written Parquet physical type $writtenPhysical is not readable as $currentTrinoType")
        }
    }

    internal fun isParquetPhysicalReadableAs(written: PrimitiveType, targetType: Type): Boolean {
        val coercion = try {
            DucklakeParquetPromotedCoercion.primitiveCoercion(targetType, written)
        }
        catch (_: TrinoException) {
            return false
        }
        if (coercion != null) {
            return true
        }
        val annotation = written.logicalTypeAnnotation
        return when (written.primitiveTypeName) {
            PrimitiveTypeName.BOOLEAN -> targetType == BOOLEAN
            PrimitiveTypeName.INT32 -> isInt32ReadableAs(annotation, targetType)
            PrimitiveTypeName.INT64 -> isInt64ReadableAs(annotation, targetType)
            PrimitiveTypeName.FLOAT -> targetType == REAL || targetType == DOUBLE
            PrimitiveTypeName.DOUBLE -> targetType == DOUBLE
            PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY -> isFixedBinaryReadableAs(annotation, targetType)
            PrimitiveTypeName.BINARY -> isBinaryReadableAs(annotation, targetType)
            else -> false
        }
    }

    private fun isInt32ReadableAs(
            annotation: org.apache.parquet.schema.LogicalTypeAnnotation?,
            targetType: Type): Boolean = when (annotation) {
        is DateLogicalTypeAnnotation -> targetType is DateType
        is DecimalLogicalTypeAnnotation -> isWideningDecimal(annotation, targetType)
        null -> targetType == INTEGER || targetType == BIGINT
        is IntLogicalTypeAnnotation -> annotation.isSigned && when (targetType) {
            TINYINT -> annotation.bitWidth <= 8
            SMALLINT -> annotation.bitWidth <= 16
            INTEGER -> annotation.bitWidth <= 32
            BIGINT -> annotation.bitWidth <= 32
            else -> false
        }
        else -> false
    }

    private fun isInt64ReadableAs(
            annotation: org.apache.parquet.schema.LogicalTypeAnnotation?,
            targetType: Type): Boolean = when (annotation) {
        is DecimalLogicalTypeAnnotation -> isWideningDecimal(annotation, targetType)
        is TimeLogicalTypeAnnotation -> targetType is TimeType && targetType.precision == 6
        is TimestampLogicalTypeAnnotation -> when {
            annotation.isAdjustedToUTC -> targetType is TimestampWithTimeZoneType
            targetType is TimestampType -> when (annotation.unit) {
                TimeUnit.MILLIS -> targetType.precision in setOf(3, 6, 9)
                TimeUnit.MICROS -> targetType.precision in setOf(6, 9)
                TimeUnit.NANOS -> targetType.precision == 9
                null -> false
            }
            else -> false
        }
        null -> targetType == BIGINT
        is IntLogicalTypeAnnotation -> annotation.isSigned && targetType == BIGINT
        else -> false
    }

    private fun isFixedBinaryReadableAs(
            annotation: org.apache.parquet.schema.LogicalTypeAnnotation?,
            targetType: Type): Boolean = when (annotation) {
        is DecimalLogicalTypeAnnotation -> isWideningDecimal(annotation, targetType)
        is UUIDLogicalTypeAnnotation -> targetType is UuidType
        else -> false
    }

    private fun isBinaryReadableAs(
            annotation: org.apache.parquet.schema.LogicalTypeAnnotation?,
            targetType: Type): Boolean = when (annotation) {
        is DecimalLogicalTypeAnnotation -> isWideningDecimal(annotation, targetType)
        is StringLogicalTypeAnnotation -> targetType is VarcharType || DucklakeJsonSupport.isJson(targetType)
        null -> targetType is VarbinaryType
        else -> false
    }

    private fun isWideningDecimal(annotation: DecimalLogicalTypeAnnotation, targetType: Type): Boolean =
        targetType is DecimalType &&
                targetType.scale >= annotation.scale &&
                (targetType.precision - targetType.scale) >= (annotation.precision - annotation.scale)

    private fun indexLeafLocations(
            topLevel: List<DucklakeColumn>,
            allColumns: List<DucklakeColumn>): Map<Long, LeafLocation> {
        val childrenByParent = allColumns
                .mapNotNull { col -> col.parentColumn?.let { parent -> parent to col } }
                .groupBy({ it.first }, { it.second })
        val locations = HashMap<Long, LeafLocation>()
        fun walk(node: DucklakeColumn, topLevelIndex: Int, steps: List<LeafStep>) {
            val base = baseType(node.columnType)
            val children = childrenByParent[node.columnId].orEmpty()
            when (base) {
                "struct" -> children.forEach { child ->
                    walk(child, topLevelIndex, steps + LeafStep.StructField(child.columnName))
                }
                "list" -> children.forEach { child ->
                    walk(child, topLevelIndex, steps + LeafStep.ListElement)
                }
                "map" -> children.forEach { child ->
                    val step = if (child.columnName.equals("key", ignoreCase = true)) {
                        LeafStep.MapKey
                    }
                    else {
                        LeafStep.MapValue
                    }
                    walk(child, topLevelIndex, steps + step)
                }
                else -> locations[node.columnId] = LeafLocation(topLevelIndex, steps)
            }
        }
        topLevel.forEachIndexed { index, column -> walk(column, index, emptyList()) }
        return locations
    }

    private fun leafHasValueExceedingDecimal38(
            location: LeafLocation?,
            changes: List<DucklakeInlinedChangeRow>): Boolean {
        if (location == null) {
            return false
        }
        return changes.any { change ->
            valueExceedsDecimal38(change.values[location.topLevelIndex], location.steps, 0)
        }
    }

    private fun valueExceedsDecimal38(value: Any?, steps: List<LeafStep>, depth: Int): Boolean {
        if (value == null) {
            return false
        }
        if (depth == steps.size) {
            return isIntegerExceedingDecimal38(value)
        }
        return when (val step = steps[depth]) {
            is LeafStep.StructField -> {
                val map = value as? Map<*, *> ?: return false
                val entryValue = if (map.containsKey(step.fieldName)) {
                    map[step.fieldName]
                }
                else {
                    map.entries.firstOrNull { (k, _) ->
                        k is String && k.equals(step.fieldName, ignoreCase = true)
                    }?.value
                }
                valueExceedsDecimal38(entryValue, steps, depth + 1)
            }
            is LeafStep.ListElement -> {
                val list = value as? List<*> ?: return false
                list.any { valueExceedsDecimal38(it, steps, depth + 1) }
            }
            is LeafStep.MapKey -> {
                val map = value as? Map<*, *> ?: return false
                map.keys.any { valueExceedsDecimal38(it, steps, depth + 1) }
            }
            is LeafStep.MapValue -> {
                val map = value as? Map<*, *> ?: return false
                map.values.any { valueExceedsDecimal38(it, steps, depth + 1) }
            }
        }
    }

    private fun isIntegerExceedingDecimal38(value: Any): Boolean = when (value) {
        is BigInteger -> value.abs() >= TEN_POW_38
        is BigDecimal -> try {
            value.setScale(0, RoundingMode.UNNECESSARY).precision() > Decimals.MAX_PRECISION
        }
        catch (_: ArithmeticException) {
            false
        }
        else -> false
    }

    private fun normalizeType(raw: String): String = raw.trim().lowercase(Locale.ROOT)

    private fun baseType(raw: String): String = normalizeType(raw).substringBefore('<')
}
