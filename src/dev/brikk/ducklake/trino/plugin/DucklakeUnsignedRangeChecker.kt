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
import dev.brikk.ducklake.catalog.DucklakeTypeSignature
import dev.brikk.ducklake.catalog.InlinedTypeNode
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.spi.TrinoException
import io.trino.spi.block.Block
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DecimalType
import io.trino.spi.type.Int128
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.MapType
import io.trino.spi.type.RowType
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.Type
import io.trino.spi.type.TypeUtils.readNativeValue
import io.trino.spi.type.VarcharType
import java.util.Locale

/**
 * Enforces DuckLake unsigned integer type ranges (`uint8`, `uint16`, `uint32`, `uint64`, `uint128`)
 * on write paths — both top-level columns and values nested arbitrarily inside `ROW`, `ARRAY`, and
 * `MAP` containers.
 *
 * DuckLake stores true unsigned types but Trino has no native unsigned integer types. The connector
 * widens unsigned types on read (`uint8` -> `SMALLINT`, `uint16` -> `INTEGER`, `uint32` -> `BIGINT`,
 * `uint64` -> `DECIMAL(20, 0)`, `uint128` -> `VARCHAR`); without this checker, a write of e.g.
 * `SMALLINT 300` into a `uint8` column or `STRUCT(u UTINYINT)` field would silently wrap to 44
 * inside DuckDB because Parquet carries only the widened signed physical type. For `MAP` keys
 * containing `uint128`, keys must already be in strict canonical base-10 representation (no leading
 * zeros such as `"01"` or `"00"`) and canonical keys must be unique within each map so DuckDB
 * neither alters key values nor fails on duplicate `UHUGEINT` map keys.
 *
 * Built once per sink/rewrite writer and short-circuits to a no-op when no column (top-level or
 * nested) contains an unsigned type. When unsigned leaves exist, only channels and nested branches
 * containing unsigned descendants are scanned.
 */
class DucklakeUnsignedRangeChecker private constructor(private val checks: List<ChannelCheck>) {
    fun isNoOp(): Boolean = checks.isEmpty()

    /**
     * Validates a page against all top-level and nested unsigned ranges. Throws on the first
     * out-of-range value. Must be called before the page is handed to the Parquet writer or any
     * output file is opened so invalid pages leave no partial files or snapshots behind.
     */
    fun validate(page: Page) {
        if (checks.isEmpty()) {
            return
        }
        val positions = page.positionCount
        for (check in checks) {
            check.valueCheck.validate(page.getBlock(check.channel), 0, positions)
        }
    }

    private class ChannelCheck(val channel: Int, val valueCheck: ValueCheck)

    private sealed class ValueCheck {
        open val containsUint128: Boolean get() = false

        abstract fun validate(block: Block, start: Int, end: Int)
    }

    private sealed class LeafCheck(
            protected val columnPath: String,
            private val ducklakeType: String) : ValueCheck() {
        protected fun overflow(value: Any, maxLiteral: String): TrinoException =
            TrinoException(
                NUMERIC_VALUE_OUT_OF_RANGE,
                "Value $value for column \"$columnPath\" is out of range for DuckLake $ducklakeType " +
                    "(allowed: 0..$maxLiteral)")
    }

    private class SmallintUnsignedCheck(
            columnPath: String,
            ducklakeType: String,
            private val max: Long) : LeafCheck(columnPath, ducklakeType) {
        override fun validate(block: Block, start: Int, end: Int) {
            for (i in start until end) {
                if (block.isNull(i)) {
                    continue
                }
                val value = SMALLINT.getShort(block, i)
                if (value !in 0..max) {
                    throw overflow(value, max.toString())
                }
            }
        }
    }

    private class IntegerUnsignedCheck(
            columnPath: String,
            ducklakeType: String,
            private val max: Long) : LeafCheck(columnPath, ducklakeType) {
        override fun validate(block: Block, start: Int, end: Int) {
            for (i in start until end) {
                if (block.isNull(i)) {
                    continue
                }
                val value = INTEGER.getInt(block, i)
                if (value !in 0..max) {
                    throw overflow(value, max.toString())
                }
            }
        }
    }

    private class BigintUnsignedCheck(
            columnPath: String,
            ducklakeType: String,
            private val max: Long) : LeafCheck(columnPath, ducklakeType) {
        override fun validate(block: Block, start: Int, end: Int) {
            for (i in start until end) {
                if (block.isNull(i)) {
                    continue
                }
                val value = BIGINT.getLong(block, i)
                if (value !in 0..max) {
                    throw overflow(value, max.toString())
                }
            }
        }
    }

    private class Uint64Check(
            columnPath: String,
            private val type: DecimalType) : LeafCheck(columnPath, "uint64") {
        override fun validate(block: Block, start: Int, end: Int) {
            for (i in start until end) {
                if (block.isNull(i)) {
                    continue
                }
                // Int128 range for a valid uint64 is high == 0, any low; high != 0 is either
                // negative (high < 0) or exceeds 2^64 - 1 (high > 0).
                val value = type.getObject(block, i) as Int128
                if (value.high != 0L) {
                    throw overflow(value.toBigInteger(), UINT64_MAX_LITERAL)
                }
            }
        }
    }

    private class Uint128Check(
            columnPath: String,
            private val type: VarcharType,
            private val requireCanonical: Boolean) : LeafCheck(columnPath, "uint128") {
        override val containsUint128: Boolean = true

        fun canonicalize(block: Block, position: Int): String {
            val raw = type.getSlice(block, position).toStringUtf8()
            return DucklakePartitionComputer.tryCanonicalizeUint128(raw)
                ?: throw overflow(raw, UINT128_MAX_LITERAL)
        }

        override fun validate(block: Block, start: Int, end: Int) {
            for (i in start until end) {
                if (block.isNull(i)) {
                    continue
                }
                val raw = type.getSlice(block, i).toStringUtf8()
                val canonical = DucklakePartitionComputer.tryCanonicalizeUint128(raw)
                    ?: throw overflow(raw, UINT128_MAX_LITERAL)
                if (requireCanonical && canonical != raw) {
                    throw TrinoException(
                        INVALID_ARGUMENTS,
                        "Non-canonical DuckLake uint128 map key \"$raw\" for column \"$columnPath\" " +
                            "(expected canonical \"$canonical\")")
                }
            }
        }
    }

    private class IndexedFieldCheck(val fieldIndex: Int, val check: ValueCheck)

    private class RowCheck(
            private val rowType: RowType,
            private val fieldChecks: List<IndexedFieldCheck>) : ValueCheck() {
        override val containsUint128: Boolean = fieldChecks.any { it.check.containsUint128 }
        private val fieldChecksByIndex: Map<Int, ValueCheck> =
            if (containsUint128) fieldChecks.associate { it.fieldIndex to it.check } else emptyMap()

        fun fieldCheckAt(index: Int): ValueCheck? = fieldChecksByIndex[index]

        override fun validate(block: Block, start: Int, end: Int) {
            for (i in start until end) {
                if (block.isNull(i)) {
                    continue
                }
                val row = rowType.getObject(block, i)
                val rawIndex = row.rawIndex
                for (fieldCheck in fieldChecks) {
                    fieldCheck.check.validate(row.getRawFieldBlock(fieldCheck.fieldIndex), rawIndex, rawIndex + 1)
                }
            }
        }
    }

    private class ArrayCheck(
            private val arrayType: ArrayType,
            val elementCheck: ValueCheck) : ValueCheck() {
        override val containsUint128: Boolean = elementCheck.containsUint128

        override fun validate(block: Block, start: Int, end: Int) {
            for (i in start until end) {
                if (block.isNull(i)) {
                    continue
                }
                val elements = arrayType.getObject(block, i)
                elementCheck.validate(elements, 0, elements.positionCount)
            }
        }
    }

    private class MapCheck(
            private val columnPath: String,
            private val mapType: MapType,
            val keyCheck: ValueCheck?,
            val valueCheck: ValueCheck?) : ValueCheck() {
        override val containsUint128: Boolean =
            (keyCheck?.containsUint128 == true) || (valueCheck?.containsUint128 == true)
        private val enforceUniqueCanonicalUint128Keys: Boolean = keyCheck?.containsUint128 == true

        override fun validate(block: Block, start: Int, end: Int) {
            for (i in start until end) {
                if (block.isNull(i)) {
                    continue
                }
                val sqlMap = mapType.getObject(block, i)
                val rawOffset = sqlMap.rawOffset
                val rawEnd = rawOffset + sqlMap.size
                if (enforceUniqueCanonicalUint128Keys && sqlMap.size >= 2) {
                    validateUniqueCanonicalKeys(sqlMap.rawKeyBlock, rawOffset, rawEnd)
                }
                keyCheck?.validate(sqlMap.rawKeyBlock, rawOffset, rawEnd)
                valueCheck?.validate(sqlMap.rawValueBlock, rawOffset, rawEnd)
            }
        }

        private fun validateUniqueCanonicalKeys(keyBlock: Block, rawOffset: Int, rawEnd: Int) {
            val size = rawEnd - rawOffset
            if (keyCheck is Uint128Check) {
                val seen = HashSet<String>(size)
                for (pos in rawOffset until rawEnd) {
                    if (keyBlock.isNull(pos)) {
                        continue
                    }
                    val canonical = keyCheck.canonicalize(keyBlock, pos)
                    if (!seen.add(canonical)) {
                        throw TrinoException(
                            INVALID_ARGUMENTS,
                            "Duplicate canonical DuckLake uint128 map key \"$canonical\" for column \"$columnPath.key\"")
                    }
                }
                return
            }
            val seen = HashSet<Any?>(size)
            for (pos in rawOffset until rawEnd) {
                if (keyBlock.isNull(pos)) {
                    continue
                }
                val canonicalKey = canonicalKeyValue(mapType.keyType, keyCheck, keyBlock, pos)
                if (!seen.add(canonicalKey)) {
                    throw TrinoException(
                        INVALID_ARGUMENTS,
                        "Duplicate canonical DuckLake uint128 map key for column \"$columnPath.key\"")
                }
            }
        }
    }

    companion object {
        private val NO_OP: DucklakeUnsignedRangeChecker = DucklakeUnsignedRangeChecker(emptyList())

        private const val UINT8_MAX: Long = (1L shl 8) - 1
        private const val UINT16_MAX: Long = (1L shl 16) - 1
        private const val UINT32_MAX: Long = (1L shl 32) - 1
        private val UINT64_MAX_LITERAL: String = requireNotNull(DucklakePartitionComputer.unsignedMaxLiteral("uint64"))
        private val UINT128_MAX_LITERAL: String = requireNotNull(DucklakePartitionComputer.unsignedMaxLiteral("uint128"))

        /**
         * Build a checker from a flat `columnId -> catalogType` map (supports both scalar types
         * and rendered composite DuckLake type signatures such as `struct<u: uint8>`).
         */
        fun build(
                columns: List<DucklakeColumnHandle>,
                catalogColumnTypeById: Map<Long, String>): DucklakeUnsignedRangeChecker {
            val checks = columns.mapIndexedNotNull { channel, column ->
                val ducklakeType = catalogColumnTypeById[column.columnId] ?: return@mapIndexedNotNull null
                buildSignatureCheck(column.columnName, column.columnType, ducklakeType, inMapKey = false)?.let {
                    ChannelCheck(channel, it)
                }
            }
            return if (checks.isEmpty()) NO_OP else DucklakeUnsignedRangeChecker(checks)
        }

        /**
         * Build a recursive checker from the full catalog column tree (`allCatalogColumns` with
         * parent/child rows linked by `parentColumn`). Channels and subtrees with no unsigned
         * leaves are pruned away.
         */
        fun build(
                columns: List<DucklakeColumnHandle>,
                allCatalogColumns: List<DucklakeColumn>): DucklakeUnsignedRangeChecker {
            val columnsById = LinkedHashMap<Long, DucklakeColumn>(allCatalogColumns.size)
            val groupedChildren = HashMap<Long, MutableList<DucklakeColumn>>()
            for (catalogColumn in allCatalogColumns) {
                columnsById.putIfAbsent(catalogColumn.columnId, catalogColumn)
                val parentId = catalogColumn.parentColumn ?: continue
                groupedChildren.getOrPut(parentId) { mutableListOf() }.add(catalogColumn)
            }
            for (children in groupedChildren.values) {
                if (children.size > 1) {
                    children.sortWith(compareBy<DucklakeColumn> { it.columnOrder }.thenBy { it.columnId })
                }
            }
            val checks = columns.mapIndexedNotNull { channel, column ->
                val catalogNode = columnsById[column.columnId] ?: return@mapIndexedNotNull null
                buildColumnNodeCheck(
                    column.columnName, column.columnType, catalogNode, groupedChildren, inMapKey = false,
                )?.let {
                    ChannelCheck(channel, it)
                }
            }
            return if (checks.isEmpty()) NO_OP else DucklakeUnsignedRangeChecker(checks)
        }

        private fun canonicalKeyValue(type: Type, check: ValueCheck?, block: Block, position: Int): Any? {
            if (block.isNull(position)) {
                return null
            }
            if (check is Uint128Check) {
                return check.canonicalize(block, position)
            }
            return when (type) {
                is RowType -> {
                    val row = type.getObject(block, position)
                    val rawIndex = row.rawIndex
                    val rowCheck = check as? RowCheck
                    type.fields.mapIndexed { idx, field ->
                        canonicalKeyValue(field.type, rowCheck?.fieldCheckAt(idx), row.getRawFieldBlock(idx), rawIndex)
                    }
                }
                is ArrayType -> {
                    val elements = type.getObject(block, position)
                    val arrayCheck = check as? ArrayCheck
                    List(elements.positionCount) { idx ->
                        canonicalKeyValue(type.elementType, arrayCheck?.elementCheck, elements, idx)
                    }
                }
                is MapType -> {
                    val nestedMap = type.getObject(block, position)
                    val mapCheck = check as? MapCheck
                    val entries = HashSet<Pair<Any?, Any?>>(nestedMap.size)
                    for (idx in 0 until nestedMap.size) {
                        val entryPos = nestedMap.rawOffset + idx
                        val k = canonicalKeyValue(type.keyType, mapCheck?.keyCheck, nestedMap.rawKeyBlock, entryPos)
                        val v = canonicalKeyValue(type.valueType, mapCheck?.valueCheck, nestedMap.rawValueBlock, entryPos)
                        entries.add(k to v)
                    }
                    entries
                }
                else -> readNativeValue(type, block, position)
            }
        }

        private fun buildColumnNodeCheck(
                path: String,
                trinoType: Type,
                catalogNode: DucklakeColumn,
                childrenByParent: Map<Long, List<DucklakeColumn>>,
                inMapKey: Boolean): ValueCheck? {
            val children = childrenByParent[catalogNode.columnId].orEmpty()
            return when (trinoType) {
                is RowType -> {
                    if (children.isEmpty()) {
                        return buildSignatureCheck(path, trinoType, catalogNode.columnType, inMapKey)
                    }
                    val fieldChecks = trinoType.fields.mapIndexedNotNull { index, field ->
                        val childNode = resolveRowChild(children, index, field) ?: return@mapIndexedNotNull null
                        val fieldLabel = field.name.orElse(childNode.columnName)
                        buildColumnNodeCheck("$path.$fieldLabel", field.type, childNode, childrenByParent, inMapKey)?.let {
                            IndexedFieldCheck(index, it)
                        }
                    }
                    if (fieldChecks.isEmpty()) null else RowCheck(trinoType, fieldChecks)
                }
                is ArrayType -> {
                    if (children.isEmpty()) {
                        return buildSignatureCheck(path, trinoType, catalogNode.columnType, inMapKey)
                    }
                    val elementNode = children.singleOrNull()
                        ?: children.firstOrNull { it.columnName.equals("element", ignoreCase = true) }
                        ?: return null
                    buildColumnNodeCheck("$path.element", trinoType.elementType, elementNode, childrenByParent, inMapKey)?.let {
                        ArrayCheck(trinoType, it)
                    }
                }
                is MapType -> {
                    if (children.isEmpty()) {
                        return buildSignatureCheck(path, trinoType, catalogNode.columnType, inMapKey)
                    }
                    val keyNode = children.singleOrNull { it.columnName.equals("key", ignoreCase = true) }
                        ?: children.getOrNull(0)
                    val valueNode = children.singleOrNull { it.columnName.equals("value", ignoreCase = true) }
                        ?: children.getOrNull(1)
                    val keyCheck = keyNode?.let {
                        buildColumnNodeCheck("$path.key", trinoType.keyType, it, childrenByParent, inMapKey = true)
                    }
                    val valueCheck = valueNode?.let {
                        buildColumnNodeCheck("$path.value", trinoType.valueType, it, childrenByParent, inMapKey)
                    }
                    if (keyCheck == null && valueCheck == null) null else MapCheck(path, trinoType, keyCheck, valueCheck)
                }
                else -> buildLeafCheck(path, trinoType, catalogNode.columnType, inMapKey)
            }
        }

        private fun resolveRowChild(
                children: List<DucklakeColumn>,
                index: Int,
                field: RowType.Field): DucklakeColumn? {
            if (!field.name.isPresent) {
                return children.getOrNull(index)
            }
            val fieldName = field.name.get()
            children.getOrNull(index)?.takeIf { it.columnName.equals(fieldName, ignoreCase = true) }?.let { return it }
            return children.firstOrNull { it.columnName == fieldName }
                ?: children.firstOrNull { it.columnName.equals(fieldName, ignoreCase = true) }
        }

        private fun buildSignatureCheck(
                path: String,
                trinoType: Type,
                ducklakeType: String,
                inMapKey: Boolean): ValueCheck? {
            if (trinoType is RowType || trinoType is ArrayType || trinoType is MapType) {
                val trimmed = ducklakeType.trim()
                val keyword = trimmed.takeWhile { it.isLetterOrDigit() || it == '_' }.lowercase(Locale.ROOT)
                if (keyword !in setOf("struct", "list", "map") || trimmed.length == keyword.length) {
                    return null
                }
                return buildParsedNodeCheck(path, trinoType, DucklakeTypeSignature.parse(trimmed), inMapKey)
            }
            return buildLeafCheck(path, trinoType, ducklakeType, inMapKey)
        }

        private fun buildParsedNodeCheck(
                path: String,
                trinoType: Type,
                node: InlinedTypeNode,
                inMapKey: Boolean): ValueCheck? =
            when (trinoType) {
                is RowType -> {
                    val fieldChecks = trinoType.fields.mapIndexedNotNull { index, field ->
                        val child = resolveParsedRowChild(node.children, index, field) ?: return@mapIndexedNotNull null
                        val fieldLabel = field.name.orElse(child.name)
                        buildParsedNodeCheck("$path.$fieldLabel", field.type, child, inMapKey)?.let {
                            IndexedFieldCheck(index, it)
                        }
                    }
                    if (fieldChecks.isEmpty()) null else RowCheck(trinoType, fieldChecks)
                }
                is ArrayType -> {
                    val element = node.children.singleOrNull() ?: return null
                    buildParsedNodeCheck("$path.element", trinoType.elementType, element, inMapKey)?.let {
                        ArrayCheck(trinoType, it)
                    }
                }
                is MapType -> {
                    val keyNode = node.children.getOrNull(0)
                    val valueNode = node.children.getOrNull(1)
                    val keyCheck = keyNode?.let {
                        buildParsedNodeCheck("$path.key", trinoType.keyType, it, inMapKey = true)
                    }
                    val valueCheck = valueNode?.let {
                        buildParsedNodeCheck("$path.value", trinoType.valueType, it, inMapKey)
                    }
                    if (keyCheck == null && valueCheck == null) null else MapCheck(path, trinoType, keyCheck, valueCheck)
                }
                else -> buildLeafCheck(path, trinoType, node.type, inMapKey)
            }

        private fun resolveParsedRowChild(
                children: List<InlinedTypeNode>,
                index: Int,
                field: RowType.Field): InlinedTypeNode? {
            if (!field.name.isPresent) {
                return children.getOrNull(index)
            }
            val fieldName = field.name.get()
            children.getOrNull(index)?.takeIf { it.name.equals(fieldName, ignoreCase = true) }?.let { return it }
            return children.firstOrNull { it.name == fieldName }
                ?: children.firstOrNull { it.name.equals(fieldName, ignoreCase = true) }
        }

        private fun buildLeafCheck(
                columnPath: String,
                trinoType: Type,
                ducklakeType: String,
                inMapKey: Boolean): ValueCheck? {
            val normalized = ducklakeType.trim().lowercase(Locale.ROOT)
            return when (normalized) {
                "uint8" -> {
                    requireMatchingTrinoType(columnPath, normalized, trinoType == SMALLINT, trinoType)
                    SmallintUnsignedCheck(columnPath, "uint8", UINT8_MAX)
                }
                "uint16" -> {
                    requireMatchingTrinoType(columnPath, normalized, trinoType == INTEGER, trinoType)
                    IntegerUnsignedCheck(columnPath, "uint16", UINT16_MAX)
                }
                "uint32" -> {
                    requireMatchingTrinoType(columnPath, normalized, trinoType == BIGINT, trinoType)
                    BigintUnsignedCheck(columnPath, "uint32", UINT32_MAX)
                }
                "uint64" -> {
                    val decimal = trinoType as? DecimalType
                    requireMatchingTrinoType(
                        columnPath,
                        normalized,
                        decimal != null && !decimal.isShort && decimal.scale == 0,
                        trinoType)
                    Uint64Check(columnPath, decimal!!)
                }
                "uint128" -> {
                    val varchar = trinoType as? VarcharType
                    requireMatchingTrinoType(columnPath, normalized, varchar != null, trinoType)
                    Uint128Check(columnPath, varchar!!, requireCanonical = inMapKey)
                }
                else -> null
            }
        }

        private fun requireMatchingTrinoType(
                columnPath: String,
                ducklakeType: String,
                matches: Boolean,
                actualTrinoType: Type) {
            if (!matches) {
                throw TrinoException(
                    NOT_SUPPORTED,
                    "Cannot validate DuckLake $ducklakeType column \"$columnPath\" with unexpected Trino type $actualTrinoType")
            }
        }
    }
}
