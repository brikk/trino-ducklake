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

import dev.brikk.ducklake.trino.plugin.DucklakeDeleteFileReader.DELETE_ROW_PARQUET_FIELD_ID
import dev.brikk.ducklake.trino.plugin.DucklakeDeleteFileReader.FILE_PATH_PARQUET_FIELD_ID
import dev.brikk.ducklake.trino.plugin.DucklakeDeleteFileReader.INTERNAL_SNAPSHOT_ID_COLUMN
import dev.brikk.ducklake.trino.plugin.DucklakeDeleteFileReader.POSITION_PARQUET_FIELD_ID
import dev.brikk.ducklake.trino.plugin.DucklakeDeleteFileReader.ROW_ID_PARQUET_FIELD_ID
import dev.brikk.ducklake.trino.plugin.DucklakeDeleteFileReader.SNAPSHOT_ID_PARQUET_FIELD_ID
import dev.brikk.ducklake.trino.plugin.DucklakeDeleteFileReader.SPEC_FILE_PATH_COLUMN
import dev.brikk.ducklake.trino.plugin.DucklakeDeleteFileReader.SPEC_POSITION_COLUMN
import dev.brikk.ducklake.trino.plugin.DucklakeDeleteFileReader.SPEC_ROW_COLUMN
import dev.brikk.ducklake.trino.plugin.DucklakeDeleteFileReader.TRINO_ROW_ID_COLUMN
import io.trino.parquet.Column
import io.trino.parquet.Field
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.TrinoException
import io.trino.spi.type.BigintType.BIGINT
import org.apache.parquet.io.ColumnIO
import org.apache.parquet.io.MessageColumnIO
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition
import java.util.Locale

/**
 * Resolves and validates DuckLake / Iceberg Parquet delete-file schemas and embedded data-file
 * internal marker columns (`_ducklake_internal_row_id` and `_ducklake_internal_snapshot_id`).
 */
internal object DucklakeDeleteFileSchema {
    private const val LEGACY_FLUSH_FILE_PATH_PARQUET_FIELD_ID: Int = 2_147_483_646
    private const val LEGACY_FLUSH_POSITION_PARQUET_FIELD_ID: Int = 2_147_483_645

    private enum class DeleteColumnRole {
        FILE_PATH,
        POS,
        ROW,
        SNAPSHOT_ID,
        LEGACY_ROW_ID,
    }

    sealed interface DeleteFileSchema {
        data class Spec(val posColumn: Column, val snapshotColumn: Column?) : DeleteFileSchema
        data class LegacyRowId(val rowIdColumn: Column) : DeleteFileSchema
    }

    /** Checks top-level delete schema paths before `getColumnIO` so case collisions fail loudly as [TrinoException]. */
    fun requireUniqueDeletePaths(schema: MessageType, deleteFilePath: String) {
        val seen = HashSet<String>(schema.fieldCount)
        for (field in schema.fields) {
            val normalizedPath = field.name.lowercase(Locale.ENGLISH)
            if (!seen.add(normalizedPath)) {
                failMalformed("Delete file contains colliding normalized Parquet column path '$normalizedPath': $deleteFilePath")
            }
        }
    }

    /** Checks embedded data-file marker paths before `getColumnIO` so case collisions never fail opaquely or alias. */
    fun requireUniqueInternalMarkerPaths(
            schema: MessageType,
            dataFilePath: String,
            checkLineage: Boolean,
            checkOrigins: Boolean) {
        val fields = schema.fields
        if (checkLineage) {
            val lineage = fields.filter { it.id?.intValue() == ROW_ID_PARQUET_FIELD_ID }
            if (lineage.size > 1) {
                failMalformed("Data file contains duplicate embedded row-ID field ID ($ROW_ID_PARQUET_FIELD_ID): $dataFilePath")
            }
            lineage.singleOrNull()?.let { requireUniqueFieldPath(fields, it.name, dataFilePath) }
        }
        if (checkOrigins) {
            val byId = fields.filter { it.id?.intValue() == SNAPSHOT_ID_PARQUET_FIELD_ID }
            if (byId.size > 1) {
                failMalformed("Data file contains duplicate embedded snapshot-ID field ID ($SNAPSHOT_ID_PARQUET_FIELD_ID): $dataFilePath")
            }
            val marker = byId.singleOrNull() ?: run {
                val legacy = fields.filter { it.id == null && it.name.equals(INTERNAL_SNAPSHOT_ID_COLUMN, ignoreCase = true) }
                if (legacy.size > 1) {
                    failMalformed("Data file contains duplicate $INTERNAL_SNAPSHOT_ID_COLUMN columns: $dataFilePath")
                }
                legacy.singleOrNull()
            }
            marker?.let { requireUniqueFieldPath(fields, it.name, dataFilePath) }
        }
    }

    private fun requireUniqueFieldPath(
            fields: List<org.apache.parquet.schema.Type>,
            name: String,
            path: String) {
        val normalizedPath = name.lowercase(Locale.ENGLISH)
        if (fields.count { it.name.lowercase(Locale.ENGLISH) == normalizedPath } > 1) {
            failMalformed("Parquet column '$name' collides on normalized path '$normalizedPath': $path")
        }
    }

    /** Recognizes `(file_path, pos[, row][, snapshot_id])` and legacy `(row_id)` explicitly; rejects unknown shapes. */
    fun resolveDeleteSchema(messageColumnIO: MessageColumnIO, deleteFilePath: String): DeleteFileSchema {
        val children = topLevelChildren(messageColumnIO)
        if (children.isEmpty()) {
            failMalformed("Delete file has no columns: $deleteFilePath")
        }
        val seenNormalizedPaths = HashSet<String>(children.size)
        val byRole = mutableMapOf<DeleteColumnRole, ColumnIO>()
        for (child in children) {
            val normalizedPath = child.name.lowercase(Locale.ENGLISH)
            if (!seenNormalizedPaths.add(normalizedPath)) {
                failMalformed("Delete file contains colliding normalized Parquet column path '$normalizedPath': $deleteFilePath")
            }
            val role = classifyDeleteColumn(child, deleteFilePath)
            if (byRole.put(role, child) != null) {
                failMalformed("Delete file contains duplicate $role column: $deleteFilePath")
            }
        }
        return if (DeleteColumnRole.LEGACY_ROW_ID in byRole) {
            resolveLegacyDeleteSchema(byRole, deleteFilePath)
        }
        else {
            resolveSpecDeleteSchema(byRole, deleteFilePath)
        }
    }

    fun resolveInternalRowIdColumn(messageColumnIO: MessageColumnIO, dataFilePath: String): Column? {
        val matches = topLevelChildren(messageColumnIO)
                .filter { it.type.id?.intValue() == ROW_ID_PARQUET_FIELD_ID }
        if (matches.size > 1) {
            failMalformed("Data file contains duplicate embedded row-ID field ID ($ROW_ID_PARQUET_FIELD_ID): $dataFilePath")
        }
        val column = matches.singleOrNull() ?: return null
        requireUniqueNormalizedPath(messageColumnIO, column, dataFilePath)
        return constructBigintColumn(column, "Embedded DuckLake row-ID column", dataFilePath)
    }

    /** Resolves embedded origin snapshot marker by reserved field ID, or legacy un-annotated column name. */
    fun resolveInternalSnapshotColumn(messageColumnIO: MessageColumnIO, dataFilePath: String): Column? {
        val byFieldId = topLevelChildren(messageColumnIO)
                .filter { it.type.id?.intValue() == SNAPSHOT_ID_PARQUET_FIELD_ID }
        if (byFieldId.size > 1) {
            failMalformed("Data file contains duplicate embedded snapshot-ID field ID ($SNAPSHOT_ID_PARQUET_FIELD_ID): $dataFilePath")
        }
        val matchedById = byFieldId.singleOrNull()
        if (matchedById != null) {
            requireUniqueNormalizedPath(messageColumnIO, matchedById, dataFilePath)
            return constructBigintColumn(matchedById, "Embedded DuckLake $INTERNAL_SNAPSHOT_ID_COLUMN column", dataFilePath)
        }
        val legacyByName = topLevelChildren(messageColumnIO)
                .filter { it.type.id == null && it.name.equals(INTERNAL_SNAPSHOT_ID_COLUMN, ignoreCase = true) }
        if (legacyByName.size > 1) {
            failMalformed("Data file contains duplicate $INTERNAL_SNAPSHOT_ID_COLUMN columns: $dataFilePath")
        }
        val matchedLegacy = legacyByName.singleOrNull() ?: return null
        requireUniqueNormalizedPath(messageColumnIO, matchedLegacy, dataFilePath)
        return constructBigintColumn(matchedLegacy, "Embedded DuckLake $INTERNAL_SNAPSHOT_ID_COLUMN column", dataFilePath)
    }

    fun requireUniqueNormalizedPath(messageColumnIO: MessageColumnIO, columnIO: ColumnIO, path: String) {
        val normalizedPath = columnIO.name.lowercase(Locale.ENGLISH)
        val matches = topLevelChildren(messageColumnIO).count { it.name.lowercase(Locale.ENGLISH) == normalizedPath }
        if (matches > 1) {
            failMalformed("Parquet column '${columnIO.name}' collides on normalized path '$normalizedPath': $path")
        }
    }

    private fun resolveLegacyDeleteSchema(
            byRole: Map<DeleteColumnRole, ColumnIO>,
            deleteFilePath: String): DeleteFileSchema.LegacyRowId {
        if (byRole.size != 1) {
            failMalformed("Legacy '$TRINO_ROW_ID_COLUMN' delete file must contain only '$TRINO_ROW_ID_COLUMN': $deleteFilePath")
        }
        val rowIdColumn = constructBigintColumn(
                byRole.getValue(DeleteColumnRole.LEGACY_ROW_ID),
                "Legacy delete file '$TRINO_ROW_ID_COLUMN' column",
                deleteFilePath)
        return DeleteFileSchema.LegacyRowId(rowIdColumn)
    }

    private fun resolveSpecDeleteSchema(
            byRole: Map<DeleteColumnRole, ColumnIO>,
            deleteFilePath: String): DeleteFileSchema.Spec {
        val filePathColumn = byRole[DeleteColumnRole.FILE_PATH]
        val posColumnIO = byRole[DeleteColumnRole.POS]
        if (filePathColumn == null || posColumnIO == null) {
            failMalformed(
                    "Delete file must have schema ($SPEC_FILE_PATH_COLUMN, $SPEC_POSITION_COLUMN[, $SPEC_ROW_COLUMN][, $INTERNAL_SNAPSHOT_ID_COLUMN]) " +
                            "or legacy ($TRINO_ROW_ID_COLUMN): $deleteFilePath")
        }
        if (!isStringColumn(filePathColumn)) {
            failMalformed("Delete file '$SPEC_FILE_PATH_COLUMN' column must be a scalar STRING column: $deleteFilePath")
        }
        byRole[DeleteColumnRole.ROW]?.let { rowColumn ->
            if (!isStructColumn(rowColumn)) {
                failMalformed("Delete file '$SPEC_ROW_COLUMN' column must be a non-repeated STRUCT column: $deleteFilePath")
            }
        }
        val posColumn = constructBigintColumn(posColumnIO, "Delete file '$SPEC_POSITION_COLUMN' column", deleteFilePath)
        val snapshotColumn = byRole[DeleteColumnRole.SNAPSHOT_ID]?.let {
            constructBigintColumn(it, "Delete file '$INTERNAL_SNAPSHOT_ID_COLUMN' column", deleteFilePath)
        }
        return DeleteFileSchema.Spec(posColumn, snapshotColumn)
    }

    private fun classifyDeleteColumn(columnIO: ColumnIO, deleteFilePath: String): DeleteColumnRole {
        val fieldId = columnIO.type.id?.intValue()
        if (fieldId != null) {
            return when (fieldId) {
                FILE_PATH_PARQUET_FIELD_ID, LEGACY_FLUSH_FILE_PATH_PARQUET_FIELD_ID -> DeleteColumnRole.FILE_PATH
                POSITION_PARQUET_FIELD_ID, LEGACY_FLUSH_POSITION_PARQUET_FIELD_ID -> DeleteColumnRole.POS
                DELETE_ROW_PARQUET_FIELD_ID -> DeleteColumnRole.ROW
                SNAPSHOT_ID_PARQUET_FIELD_ID -> DeleteColumnRole.SNAPSHOT_ID
                else -> failMalformed("Unsupported delete file column '${columnIO.name}' with field ID $fieldId: $deleteFilePath")
            }
        }
        return when {
            columnIO.name.equals(SPEC_FILE_PATH_COLUMN, ignoreCase = true) -> DeleteColumnRole.FILE_PATH
            columnIO.name.equals(SPEC_POSITION_COLUMN, ignoreCase = true) -> DeleteColumnRole.POS
            columnIO.name.equals(SPEC_ROW_COLUMN, ignoreCase = true) -> DeleteColumnRole.ROW
            columnIO.name.equals(INTERNAL_SNAPSHOT_ID_COLUMN, ignoreCase = true) -> DeleteColumnRole.SNAPSHOT_ID
            columnIO.name.equals(TRINO_ROW_ID_COLUMN, ignoreCase = true) -> DeleteColumnRole.LEGACY_ROW_ID
            else -> failMalformed("Unsupported delete file column '${columnIO.name}': $deleteFilePath")
        }
    }

    private fun topLevelChildren(messageColumnIO: MessageColumnIO): List<ColumnIO> =
        (0 until messageColumnIO.childrenCount).map { messageColumnIO.getChild(it) }

    private fun constructBigintColumn(columnIO: ColumnIO, description: String, path: String): Column {
        if (!isSignedInt64Column(columnIO)) {
            failMalformed("$description must be a scalar signed INT64 column: $path")
        }
        val field: Field = DucklakeParquetTypeUtils.constructField(BIGINT, columnIO)
                .orElseThrow { TrinoException(GENERIC_INTERNAL_ERROR, "Could not construct field for $description: $path") }
        return Column(columnIO.name, field)
    }

    private fun isSignedInt64Column(columnIO: ColumnIO): Boolean {
        val type = columnIO.type
        if (!type.isPrimitive || type.asPrimitiveType().primitiveTypeName != PrimitiveTypeName.INT64 ||
                type.repetition == Repetition.REPEATED) {
            return false
        }
        return when (val annotation = type.logicalTypeAnnotation) {
            null -> true
            is IntLogicalTypeAnnotation -> annotation.bitWidth == 64 && annotation.isSigned
            else -> false
        }
    }

    private fun isStringColumn(columnIO: ColumnIO): Boolean {
        val type = columnIO.type
        if (!type.isPrimitive || type.asPrimitiveType().primitiveTypeName != PrimitiveTypeName.BINARY ||
                type.repetition == Repetition.REPEATED) {
            return false
        }
        return type.logicalTypeAnnotation is StringLogicalTypeAnnotation
    }

    private fun isStructColumn(columnIO: ColumnIO): Boolean {
        val type = columnIO.type
        return !type.isPrimitive &&
                type.repetition != Repetition.REPEATED &&
                type.logicalTypeAnnotation == null
    }

    private fun failMalformed(message: String): Nothing = throw TrinoException(GENERIC_INTERNAL_ERROR, message)
}
