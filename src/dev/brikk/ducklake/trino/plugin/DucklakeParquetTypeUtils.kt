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
import io.trino.parquet.Field
import io.trino.parquet.GroupField
import io.trino.parquet.ParquetTypeUtils.getMapKeyValueColumn
import io.trino.parquet.PrimitiveField
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.block.Bitmap
import io.trino.spi.block.Block
import io.trino.spi.block.BlockBuilder
import io.trino.spi.block.RowBlock
import io.trino.spi.block.RowBlockBuilder
import io.trino.spi.block.RunLengthEncodedBlock
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType
import io.trino.spi.type.BooleanType
import io.trino.spi.type.DateType
import io.trino.spi.type.DecimalType
import io.trino.spi.type.Decimals
import io.trino.spi.type.DoubleType
import io.trino.spi.type.IntegerType
import io.trino.spi.type.MapType
import io.trino.spi.type.RealType
import io.trino.spi.type.RowType
import io.trino.spi.type.TimeType
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.Type
import io.trino.spi.type.UuidType
import io.trino.spi.type.VarbinaryType
import io.trino.spi.type.VarcharType
import org.apache.parquet.io.ColumnIO
import org.apache.parquet.io.GroupColumnIO
import org.apache.parquet.io.PrimitiveColumnIO
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.DateLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.MapLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.UUIDLogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition.OPTIONAL
import org.apache.parquet.schema.Type.Repetition.REPEATED
import java.util.Locale
import java.util.Optional

/**
 * Utility class for converting between Ducklake/Trino types and Parquet Field objects.
 */
object DucklakeParquetTypeUtils {
    private const val MAX_WITNESS_DEPTH = 64

    /**
     * A Parquet [Field] paired with an optional post-decode [DucklakeBlockCoercion] (for promoted
     * physical leaves or witness-backed all-missing-children structs whose parent nullability is
     * preserved from Parquet definition levels).
     */
    internal data class FieldPlan(val field: Field, val coercion: DucklakeBlockCoercion?)

    /**
     * trino-parquet lowercases every file schema name (`ParquetMetadata`, `Locale.ENGLISH`), while
     * catalog column names and DuckLake name-map source names keep the case DuckDB recorded.
     */
    fun childByName(group: GroupColumnIO, name: String): ColumnIO? = group.getChild(name.lowercase(Locale.ENGLISH))

    /**
     * Construct a Parquet Field from a Trino type and Parquet ColumnIO.
     * Recursively handles all nested types (ROW, MAP, ARRAY).
     * Returns Optional.empty() if the columnIO is null (e.g., a struct field missing from an older Parquet file).
     */
    fun constructField(trinoType: Type, columnIO: ColumnIO?): Optional<Field> {
        return constructFieldPlan(trinoType, columnIO, null, null, null).map { it.field }
    }

    /**
     * Identity-aware variant for DuckLake table columns. Nested ROW children resolve by column_id
     * before names, preventing rename/swap/drop-readd from binding the wrong physical child.
     */
    fun constructField(
            trinoType: Type,
            columnIO: ColumnIO?,
            rootColumnId: Long,
            currentColumns: List<DucklakeColumn>,
            eraColumns: List<DucklakeColumn>,
            sourceNamesByFieldId: Map<Long, String>,
            hasNameMap: Boolean,
            authoritativeIds: Boolean = false,
            missingField: ((DucklakeColumn, Type) -> Unit)? = null): Optional<Field> {
        return constructFieldPlan(
                trinoType, columnIO, rootColumnId, currentColumns, eraColumns,
                sourceNamesByFieldId, hasNameMap, missingField, mapTypeFactory = null,
                authoritativeIds = authoritativeIds)
                .map { it.field }
    }

    /**
     * Identity-aware field construction that also plans reader-side widening coercions for
     * pre-promotion physical leaves (`INT -> REAL/DOUBLE`, `DATE -> TIMESTAMP`) when
     * `trino-parquet` has no native widening reader.
     */
    internal fun constructFieldPlan(
            trinoType: Type,
            columnIO: ColumnIO?,
            rootColumnId: Long,
            currentColumns: List<DucklakeColumn>,
            eraColumns: List<DucklakeColumn>,
            sourceNamesByFieldId: Map<Long, String>,
            hasNameMap: Boolean,
            missingField: ((DucklakeColumn, Type) -> Unit)? = null,
            mapTypeFactory: ((Type, Type) -> MapType)? = null,
            authoritativeIds: Boolean = false): Optional<FieldPlan> {
        val context = IdentityContext(
                currentColumns, eraColumns, sourceNamesByFieldId, hasNameMap, authoritativeIds, missingField)
        return constructFieldPlan(trinoType, columnIO, context.identity(rootColumnId), context, mapTypeFactory)
    }

    internal fun constructFieldPlan(
            trinoType: Type,
            columnIO: ColumnIO?,
            mapTypeFactory: ((Type, Type) -> MapType)? = null): Optional<FieldPlan> =
        constructFieldPlan(trinoType, columnIO, null, null, mapTypeFactory)

    private fun constructFieldPlan(
            trinoType: Type,
            columnIO: ColumnIO?,
            identity: DucklakeColumn?,
            context: IdentityContext? = null,
            mapTypeFactory: ((Type, Type) -> MapType)? = null): Optional<FieldPlan> {
        if (columnIO == null) {
            if (identity != null) context?.missingField?.invoke(identity, trinoType)
            return Optional.empty()
        }
        return when (trinoType) {
            is RowType -> constructRowField(
                    trinoType, requireGroup(trinoType, columnIO, identity), identity, context, mapTypeFactory)
            is MapType -> constructMapField(
                    trinoType, requireGroup(trinoType, columnIO, identity), identity, context, mapTypeFactory)
            is ArrayType -> constructArrayField(trinoType, columnIO, identity, context, mapTypeFactory)
            else -> constructPrimitiveField(
                    trinoType, columnIO as? PrimitiveColumnIO ?: throw shapeMismatch(trinoType, columnIO, identity))
        }
    }

    private fun requireGroup(trinoType: Type, columnIO: ColumnIO, identity: DucklakeColumn?): GroupColumnIO =
            columnIO as? GroupColumnIO ?: throw shapeMismatch(trinoType, columnIO, identity)

    // DuckDB writes VARIANT as a Parquet VARIANT group (metadata/value, optionally shredded) while
    // the connector exposes the column as VARCHAR, so file-resident VARIANT data has no decoder.
    private fun shapeMismatch(trinoType: Type, columnIO: ColumnIO, identity: DucklakeColumn?): TrinoException =
            if (identity?.columnType.equals("variant", ignoreCase = true)) {
                TrinoException(NOT_SUPPORTED,
                        "Reading VARIANT column '${columnIO.name}' from a Parquet data file is not supported")
            }
            else {
                TrinoException(GENERIC_INTERNAL_ERROR,
                        "Parquet column '${columnIO.name}' (${columnIO.type}) does not match catalog type $trinoType")
            }

    private fun constructRowField(
            rowType: RowType,
            columnIO: GroupColumnIO,
            identity: DucklakeColumn?,
            context: IdentityContext?,
            mapTypeFactory: ((Type, Type) -> MapType)?): Optional<FieldPlan> {
        val children = ImmutableList.builder<Optional<Field>>()
        val childCoercions = ArrayList<DucklakeBlockCoercion?>(rowType.fields.size)
        var hasAnyField = false
        var hasAnyCoercion = false
        val identityChildren = identity?.let { context?.children(it.columnId) }.orEmpty()
        for ((index, rowField) in rowType.fields.withIndex()) {
            val fieldName = rowField.name
                    .orElseThrow { IllegalArgumentException("ROW type field must have a name") }
            val childIdentity = identityChildren.getOrNull(index)
            val childColumnIO = if (childIdentity == null || context == null) childByName(columnIO, fieldName)
                    else context.resolveChild(columnIO, childIdentity)
            val childPlan = constructFieldPlan(rowField.type, childColumnIO, childIdentity, context, mapTypeFactory)
            val childCoercion = childPlan.map { it.coercion }.orElse(null)
            hasAnyField = hasAnyField or childPlan.isPresent
            hasAnyCoercion = hasAnyCoercion || childCoercion != null
            children.add(childPlan.map { it.field })
            childCoercions.add(childCoercion)
        }
        if (!hasAnyField) {
            return constructAllMissingRowField(rowType, columnIO)
        }
        if (!hasAnyCoercion) {
            return Optional.of(FieldPlan(groupField(rowType, columnIO, children.build()), null))
        }
        val readRowType = RowType.from(rowType.fields.mapIndexed { index, field ->
            RowType.Field(field.name, childCoercions[index]?.readType ?: field.type)
        })
        return Optional.of(FieldPlan(
                groupField(readRowType, columnIO, children.build()),
                DucklakeParquetPromotedCoercion.rowCoercion(readRowType, rowType, childCoercions)))
    }

    private fun constructAllMissingRowField(rowType: RowType, columnIO: GroupColumnIO): Optional<FieldPlan> {
        val witness = constructWitnessFromGroup(columnIO, 0)
                ?: throw TrinoException(
                        NOT_SUPPORTED,
                        "Cannot preserve parent struct nullability for '${columnIO.name}' when all target fields are missing from Parquet file")
        val witnessRowType = RowType.anonymous(listOf(witness.type))
        val witnessField = groupField(witnessRowType, columnIO, ImmutableList.of(Optional.of(witness)))
        return Optional.of(FieldPlan(witnessField, AllMissingStructCoercion(witnessRowType, rowType)))
    }

    private class AllMissingStructCoercion(
            override val readType: RowType,
            override val targetType: RowType) : DucklakeBlockCoercion {
        override fun coerce(block: Block): Block = rewriteAllMissingStructBlock(block, targetType)

        override fun appendPosition(source: Block, position: Int, builder: BlockBuilder) {
            val rowBuilder = builder as RowBlockBuilder
            if (source.isNull(position)) {
                rowBuilder.appendNull()
                return
            }
            rowBuilder.buildEntry<RuntimeException> { fieldBuilders ->
                for (fieldBuilder in fieldBuilders) {
                    fieldBuilder.appendNull()
                }
            }
        }
    }

    private fun constructWitnessFromGroup(group: GroupColumnIO, depth: Int): Field? {
        if (depth > MAX_WITNESS_DEPTH || group.childrenCount == 0) {
            return null
        }
        for (index in 0 until group.childrenCount) {
            val child = group.getChild(index)
            if (child is PrimitiveColumnIO && child.type.repetition != REPEATED) {
                constructWitnessChild(child, depth + 1)?.let { return it }
            }
        }
        for (index in 0 until group.childrenCount) {
            val child = group.getChild(index)
            if (child is PrimitiveColumnIO && child.type.repetition != REPEATED) {
                continue
            }
            constructWitnessChild(child, depth + 1)?.let { return it }
        }
        return null
    }

    private fun constructWitnessChild(columnIO: ColumnIO, depth: Int): Field? {
        if (depth > MAX_WITNESS_DEPTH) {
            return null
        }
        if (columnIO is PrimitiveColumnIO) {
            val primitiveType = witnessPrimitiveType(columnIO.type.asPrimitiveType()) ?: return null
            if (columnIO.type.repetition == REPEATED) {
                if (columnIO.repetitionLevel == 0 || columnIO.definitionLevel == 0) {
                    return null
                }
                val elem = PrimitiveField(primitiveType, true, columnIO.columnDescriptor, columnIO.id)
                return GroupField(
                        ArrayType(primitiveType),
                        columnIO.repetitionLevel - 1,
                        columnIO.definitionLevel - 1,
                        true,
                        ImmutableList.of(Optional.of(elem)))
            }
            return PrimitiveField(primitiveType, columnIO.type.repetition != OPTIONAL, columnIO.columnDescriptor, columnIO.id)
        }
        val group = columnIO as GroupColumnIO
        if (group.childrenCount == 0) {
            return null
        }
        if (group.type.repetition == REPEATED) {
            if (group.repetitionLevel == 0 || group.definitionLevel == 0) {
                return null
            }
            val inner = constructWitnessFromGroup(group, depth + 1) ?: return null
            val elemGroup = GroupField(
                    RowType.anonymous(listOf(inner.type)),
                    group.repetitionLevel,
                    group.definitionLevel,
                    true,
                    ImmutableList.of(Optional.of(inner)))
            return GroupField(
                    ArrayType(elemGroup.type),
                    group.repetitionLevel - 1,
                    group.definitionLevel - 1,
                    true,
                    ImmutableList.of(Optional.of(elemGroup)))
        }
        if (group.childrenCount == 1 && group.getChild(0).type.repetition == REPEATED) {
            val repeatedChild = group.getChild(0)
            if (repeatedChild is PrimitiveColumnIO) {
                val primitiveType = witnessPrimitiveType(repeatedChild.type.asPrimitiveType()) ?: return null
                val elemField = PrimitiveField(primitiveType, true, repeatedChild.columnDescriptor, repeatedChild.id)
                return groupField(ArrayType(primitiveType), group, ImmutableList.of(Optional.of(elemField)))
            }
            val repeatedGroup = repeatedChild as GroupColumnIO
            if (group.type.logicalTypeAnnotation is MapLogicalTypeAnnotation || repeatedGroup.childrenCount != 1) {
                val inner = constructWitnessFromGroup(repeatedGroup, depth + 1) ?: return null
                val elemGroup = groupField(RowType.anonymous(listOf(inner.type)), repeatedGroup, ImmutableList.of(Optional.of(inner)))
                return groupField(ArrayType(elemGroup.type), group, ImmutableList.of(Optional.of(elemGroup)))
            }
            val elem = constructWitnessChild(repeatedGroup.getChild(0), depth + 1) ?: return null
            return groupField(ArrayType(elem.type), group, ImmutableList.of(Optional.of(elem)))
        }
        val inner = constructWitnessFromGroup(group, depth + 1) ?: return null
        return groupField(RowType.anonymous(listOf(inner.type)), group, ImmutableList.of(Optional.of(inner)))
    }

    private fun witnessPrimitiveType(type: PrimitiveType): Type? {
        val annotation: LogicalTypeAnnotation? = type.logicalTypeAnnotation
        return when (annotation) {
            is DecimalLogicalTypeAnnotation ->
                if (annotation.precision in 1..Decimals.MAX_PRECISION && annotation.scale in 0..annotation.precision) {
                    DecimalType.createDecimalType(annotation.precision, annotation.scale)
                }
                else {
                    null
                }
            is DateLogicalTypeAnnotation ->
                if (type.primitiveTypeName == PrimitiveTypeName.INT32) DateType.DATE else null
            is TimeLogicalTypeAnnotation ->
                when {
                    type.primitiveTypeName == PrimitiveTypeName.INT32 && annotation.unit == TimeUnit.MILLIS ->
                        TimeType.createTimeType(3)
                    type.primitiveTypeName == PrimitiveTypeName.INT64 && annotation.unit == TimeUnit.MICROS ->
                        TimeType.createTimeType(6)
                    else -> null
                }
            is TimestampLogicalTypeAnnotation ->
                if (type.primitiveTypeName == PrimitiveTypeName.INT64) {
                    val precision = when (annotation.unit) {
                        TimeUnit.MILLIS -> 3
                        TimeUnit.MICROS -> 6
                        TimeUnit.NANOS -> 9
                    }
                    if (annotation.isAdjustedToUTC) {
                        TimestampWithTimeZoneType.createTimestampWithTimeZoneType(precision)
                    }
                    else {
                        TimestampType.createTimestampType(precision)
                    }
                }
                else {
                    null
                }
            is UUIDLogicalTypeAnnotation ->
                if (type.primitiveTypeName == PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY && type.typeLength == 16) {
                    UuidType.UUID
                }
                else {
                    null
                }
            is IntLogicalTypeAnnotation ->
                when (type.primitiveTypeName) {
                    PrimitiveTypeName.INT32 -> IntegerType.INTEGER
                    PrimitiveTypeName.INT64 -> BigintType.BIGINT
                    else -> null
                }
            is StringLogicalTypeAnnotation ->
                if (type.primitiveTypeName == PrimitiveTypeName.BINARY) VarcharType.VARCHAR else null
            else ->
                when (type.primitiveTypeName) {
                    PrimitiveTypeName.BOOLEAN -> BooleanType.BOOLEAN
                    PrimitiveTypeName.INT32 -> IntegerType.INTEGER
                    PrimitiveTypeName.INT64 -> BigintType.BIGINT
                    PrimitiveTypeName.INT96 -> TimestampType.createTimestampType(6)
                    PrimitiveTypeName.FLOAT -> RealType.REAL
                    PrimitiveTypeName.DOUBLE -> DoubleType.DOUBLE
                    PrimitiveTypeName.BINARY,
                    PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY -> VarbinaryType.VARBINARY
                }
        }
    }

    private fun rewriteAllMissingStructBlock(block: Block, targetRowType: RowType): Block {
        val positionCount = block.positionCount
        val valueIsValid = validityBitmap(block)
        val nullChildren = Array<Block>(targetRowType.fields.size) { index ->
            RunLengthEncodedBlock.create(targetRowType.fields[index].type, null, positionCount)
        }
        return RowBlock.fromNotNullSuppressedFieldBlocks(positionCount, valueIsValid, nullChildren)
    }

    private fun validityBitmap(block: Block): Optional<LongArray> {
        if (!block.mayHaveNull()) {
            return Optional.empty()
        }
        val count = block.positionCount
        val words = LongArray(Bitmap.wordsForBits(count))
        var hasNull = false
        for (position in 0 until count) {
            if (block.isNull(position)) {
                hasNull = true
            }
            else {
                Bitmap.set(words, 0, position)
            }
        }
        return if (hasNull) Optional.of(words) else Optional.empty()
    }

    private fun constructMapField(
            mapType: MapType,
            columnIO: GroupColumnIO,
            identity: DucklakeColumn?,
            context: IdentityContext?,
            mapTypeFactory: ((Type, Type) -> MapType)?): Optional<FieldPlan> {
        val keyValueColumnIO = getMapKeyValueColumn(columnIO)
        if (keyValueColumnIO.childrenCount != 2) {
            return Optional.empty()
        }
        val children = identity?.let { context?.children(it.columnId) }.orEmpty()
        val keyIdentity = children.singleOrNull { it.columnName.equals("key", ignoreCase = true) }
        val valueIdentity = children.singleOrNull { it.columnName.equals("value", ignoreCase = true) }
        val keyPlan = constructFieldPlan(mapType.keyType, keyValueColumnIO.getChild(0), keyIdentity, context, mapTypeFactory)
        val valuePlan = constructFieldPlan(mapType.valueType, keyValueColumnIO.getChild(1), valueIdentity, context, mapTypeFactory)
        val keyCoercion = keyPlan.map { it.coercion }.orElse(null)
        val valueCoercion = valuePlan.map { it.coercion }.orElse(null)
        val childFields = ImmutableList.of(keyPlan.map { it.field }, valuePlan.map { it.field })
        if (keyCoercion == null && valueCoercion == null) {
            return Optional.of(FieldPlan(groupField(mapType, columnIO, childFields), null))
        }
        val readKeyType = keyCoercion?.readType ?: mapType.keyType
        val readValueType = valueCoercion?.readType ?: mapType.valueType
        val readMapType = mapTypeFactory?.invoke(readKeyType, readValueType)
                ?: throw TrinoException(NOT_SUPPORTED, "Promoted map type coercion requires a MapType factory for $mapType")
        return Optional.of(FieldPlan(
                groupField(readMapType, columnIO, childFields),
                DucklakeParquetPromotedCoercion.mapCoercion(readMapType, mapType, keyCoercion, valueCoercion)))
    }

    private fun constructArrayField(
            arrayType: ArrayType,
            columnIO: ColumnIO,
            identity: DucklakeColumn?,
            context: IdentityContext?,
            mapTypeFactory: ((Type, Type) -> MapType)?): Optional<FieldPlan> {
        val repetitionLevel = columnIO.repetitionLevel
        val definitionLevel = columnIO.definitionLevel
        // Legacy 2-level LIST: repeated primitive with no intermediate group.
        if (columnIO is PrimitiveColumnIO) {
            if (columnIO.type.repetition != REPEATED || repetitionLevel == 0 || definitionLevel == 0) {
                throw TrinoException(GENERIC_INTERNAL_ERROR, "Unsupported schema for Parquet column (" + columnIO.columnDescriptor + ")")
            }
            val elementCoercion = DucklakeParquetPromotedCoercion.primitiveCoercion(
                    arrayType.elementType, columnIO.columnDescriptor.primitiveType)
            val readElementType = elementCoercion?.readType ?: arrayType.elementType
            val readArrayType = if (elementCoercion != null) ArrayType(readElementType) else arrayType
            val elementField: Optional<Field> = Optional.of<Field>(PrimitiveField(
                    readElementType, true, columnIO.columnDescriptor, columnIO.id))
            val group = GroupField(
                    readArrayType, repetitionLevel - 1, definitionLevel - 1, true, ImmutableList.of(elementField))
            val coercion = elementCoercion?.let {
                DucklakeParquetPromotedCoercion.arrayCoercion(readArrayType, arrayType, it)
            }
            return Optional.of(FieldPlan(group, coercion))
        }
        val groupColumnIO = columnIO as GroupColumnIO
        if (groupColumnIO.childrenCount != 1) {
            return Optional.empty()
        }
        val elementColumnIO = DucklakeTrinoApi.arrayElementColumn(arrayType.elementType, groupColumnIO.getChild(0))
        val elementIdentity = identity?.let { context?.children(it.columnId)?.singleOrNull() }
        val elementPlan = constructFieldPlan(arrayType.elementType, elementColumnIO, elementIdentity, context, mapTypeFactory)
        val elementCoercion = elementPlan.map { it.coercion }.orElse(null)
        val childFields = ImmutableList.of(elementPlan.map { it.field })
        if (elementCoercion == null) {
            return Optional.of(FieldPlan(groupField(arrayType, groupColumnIO, childFields), null))
        }
        val readArrayType = ArrayType(elementCoercion.readType)
        return Optional.of(FieldPlan(
                groupField(readArrayType, groupColumnIO, childFields),
                DucklakeParquetPromotedCoercion.arrayCoercion(readArrayType, arrayType, elementCoercion)))
    }

    private fun constructPrimitiveField(trinoType: Type, columnIO: PrimitiveColumnIO): Optional<FieldPlan> {
        val required = columnIO.type.repetition != OPTIONAL
        val coercion = DucklakeParquetPromotedCoercion.primitiveCoercion(
                trinoType, columnIO.columnDescriptor.primitiveType)
        val readType = coercion?.readType ?: trinoType
        return Optional.of(FieldPlan(
                PrimitiveField(readType, required, columnIO.columnDescriptor, columnIO.id),
                coercion))
    }

    private fun groupField(type: Type, columnIO: GroupColumnIO, children: List<Optional<Field>>): GroupField =
        GroupField(
                type,
                columnIO.repetitionLevel,
                columnIO.definitionLevel,
                columnIO.type.repetition != OPTIONAL,
                children)

    private class IdentityContext(
            currentColumns: List<DucklakeColumn>,
            eraColumns: List<DucklakeColumn>,
            private val sourceNamesByFieldId: Map<Long, String>,
            private val hasNameMap: Boolean,
            private val authoritativeIds: Boolean,
            val missingField: ((DucklakeColumn, Type) -> Unit)?) {
        private val currentById = currentColumns.associateBy { it.columnId }
        private val eraById = eraColumns.associateBy { it.columnId }
        private val eraByParent = eraColumns.groupBy { it.parentColumn }
        private val childrenByParent = currentColumns
                .mapNotNull { column -> column.parentColumn?.let { parent -> parent to column } }
                .groupBy({ it.first }, { it.second })
                .mapValues { (_, children) -> children.sortedBy { it.columnOrder } }

        fun identity(columnId: Long): DucklakeColumn? = currentById[columnId]

        fun children(columnId: Long): List<DucklakeColumn> = childrenByParent[columnId].orEmpty()

        fun resolveChild(group: GroupColumnIO, child: DucklakeColumn): ColumnIO? {
            if (hasNameMap) {
                return sourceNamesByFieldId[child.columnId]?.let { sourceName ->
                    childByName(group, sourceName)
                }
            }
            directChildWithFieldId(group, child.columnId)?.let { return it }
            if (authoritativeIds && (0 until group.childrenCount).any { group.getChild(it).type.id != null }) {
                if ((0 until group.childrenCount).any { group.getChild(it).type.id == null }) throw TrinoException(NOT_SUPPORTED,
                    "Cannot prove absent final-1.1 nested field in a partially ID-annotated Parquet group")
                return null
            }
            if (eraColumnsAbsent()) {
                return childByNameIfUnconflicted(group, child.columnName, child.columnId)
            }
            val era = eraById[child.columnId] ?: return null
            childByNameIfUnconflicted(group, era.columnName, child.columnId)?.let { return it }
            if (era.columnName.equals(child.columnName, ignoreCase = true)) {
                return null
            }
            if (eraSiblingNameOwnedByOtherId(era.parentColumn, child.columnId, child.columnName)) {
                return null
            }
            return childByNameIfUnconflicted(group, child.columnName, child.columnId)
        }

        private fun eraColumnsAbsent(): Boolean = eraById.isEmpty()

        private fun eraSiblingNameOwnedByOtherId(parentId: Long?, columnId: Long, name: String): Boolean =
            eraByParent[parentId].orEmpty().any {
                it.columnId != columnId && it.columnName.equals(name, ignoreCase = true)
            }

        private fun childByNameIfUnconflicted(group: GroupColumnIO, name: String, expectedColumnId: Long): ColumnIO? {
            val matched = childByName(group, name) ?: return null
            val embeddedId = matched.type.id?.intValue()?.toLong()
            return if (embeddedId == null || embeddedId == expectedColumnId) matched else null
        }

        private fun directChildWithFieldId(group: GroupColumnIO, fieldId: Long): ColumnIO? {
            for (index in 0 until group.childrenCount) {
                val child = group.getChild(index)
                if (child.type.id?.intValue()?.toLong() == fieldId) {
                    return child
                }
            }
            return null
        }
    }
}
