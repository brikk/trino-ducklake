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
import io.trino.spi.type.ArrayType
import io.trino.spi.type.MapType
import io.trino.spi.type.RowType
import io.trino.spi.type.Type
import org.apache.parquet.io.ColumnIO
import org.apache.parquet.io.GroupColumnIO
import org.apache.parquet.io.PrimitiveColumnIO
import org.apache.parquet.schema.Type.Repetition.OPTIONAL
import org.apache.parquet.schema.Type.Repetition.REPEATED
import java.util.Locale
import java.util.Optional

/**
 * Utility class for converting between Ducklake/Trino types and Parquet Field objects.
 */
object DucklakeParquetTypeUtils {
    /** A Parquet [Field] paired with an optional post-decode block coercion for promoted physical types. */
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
            return Optional.empty()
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
        private val childrenByParent = currentColumns
                .mapNotNull { column -> column.parentColumn?.let { parent -> parent to column } }
                .groupBy({ it.first }, { it.second })
                .mapValues { (_, children) -> children.sortedBy { it.columnOrder } }

        fun identity(columnId: Long): DucklakeColumn? = currentById[columnId]

        fun children(columnId: Long): List<DucklakeColumn> = childrenByParent[columnId].orEmpty()

        fun resolveChild(group: GroupColumnIO, child: DucklakeColumn): ColumnIO? {
            sourceNamesByFieldId[child.columnId]?.let { sourceName ->
                return childByName(group, sourceName)
            }
            if (!hasNameMap) {
                directChildWithFieldId(group, child.columnId)?.let { return it }
                if (authoritativeIds && (0 until group.childrenCount).any { group.getChild(it).type.id != null }) {
                    if ((0 until group.childrenCount).any { group.getChild(it).type.id == null }) throw TrinoException(NOT_SUPPORTED,
                        "Cannot prove absent final-1.1 nested field in a partially ID-annotated Parquet group")
                    return null
                }
                val era = eraById[child.columnId]
                if (era != null) {
                    childByName(group, era.columnName)?.let { return it }
                }
                if (eraColumnsAbsent() || era != null) {
                    return childByName(group, child.columnName)
                }
                return null
            }
            // Nested source names may be absent from the map. Legacy reads fall back to names;
            // final-1.1 evolution requires authoritative nested stable IDs.
            if (authoritativeIds) throw TrinoException(NOT_SUPPORTED,
                "Final-1.1 nested name-map file evolution requires authoritative nested stable IDs")
            return childByName(group, child.columnName)
        }

        private fun eraColumnsAbsent(): Boolean = eraById.isEmpty()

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
