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
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.MapType
import io.trino.spi.type.RowType
import io.trino.spi.type.Type
import io.trino.spi.type.TypeOperators
import io.trino.spi.type.VarcharType.VARCHAR
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

internal class TestDucklakeStatsLeafProjector {
    @Test
    fun flatColumnsEmitOneLeafEach() {
        val handles = listOf(
                handle(10L, "id", INTEGER),
                handle(11L, "name", VARCHAR))

        val leaves = DucklakeStatsLeafProjector.projectFromCatalogTree(handles, listOf())

        assertThat(leaves).containsExactly(
                LeafStatsTarget(10L, INTEGER, 0),
                LeafStatsTarget(11L, VARCHAR, 1))
    }

    @Test
    fun rowColumnEmitsOneLeafPerStructField() {
        // CREATE TABLE t (id INTEGER, data ROW(a INTEGER, b VARCHAR), tail BIGINT)
        // Catalog tree:
        //   id        → field_id 10
        //   data      → field_id 20
        //     data.a  → field_id 21
        //     data.b  → field_id 22
        //   tail      → field_id 30
        val dataRow = RowType.from(listOf(
                RowType.field("a", INTEGER),
                RowType.field("b", VARCHAR)))
        val handles = listOf(
                handle(10L, "id", INTEGER),
                handle(20L, "data", dataRow),
                handle(30L, "tail", BIGINT))
        val all = listOf(
                child(21L, "a", 20L),
                child(22L, "b", 20L))

        val leaves = DucklakeStatsLeafProjector.projectFromCatalogTree(handles, all)

        assertThat(leaves).containsExactly(
                LeafStatsTarget(10L, INTEGER, 0),
                LeafStatsTarget(21L, INTEGER, 1),
                LeafStatsTarget(22L, VARCHAR, 2),
                LeafStatsTarget(30L, BIGINT, 3))
    }

    @Test
    fun arrayColumnEmitsOneLeafForElement() {
        // CREATE TABLE t (id INTEGER, tags ARRAY<VARCHAR>)
        // Catalog tree:
        //   id              → field_id 10
        //   tags            → field_id 20
        //     tags.element  → field_id 21
        val handles = listOf(
                handle(10L, "id", INTEGER),
                handle(20L, "tags", ArrayType(VARCHAR)))
        val all = listOf(child(21L, "element", 20L))

        val leaves = DucklakeStatsLeafProjector.projectFromCatalogTree(handles, all)

        assertThat(leaves).containsExactly(
                LeafStatsTarget(10L, INTEGER, 0),
                LeafStatsTarget(21L, VARCHAR, 1))
    }

    @Test
    fun mapColumnEmitsKeyAndValueLeaves() {
        // CREATE TABLE t (attrs MAP<VARCHAR, BIGINT>)
        // Catalog tree:
        //   attrs        → field_id 10
        //     attrs.key   → field_id 11
        //     attrs.value → field_id 12
        val mapType = MapType(VARCHAR, BIGINT, TYPE_OPERATORS)
        val handles = listOf(handle(10L, "attrs", mapType))
        val all = listOf(
                child(11L, "key", 10L),
                child(12L, "value", 10L))

        val leaves = DucklakeStatsLeafProjector.projectFromCatalogTree(handles, all)

        assertThat(leaves).containsExactly(
                LeafStatsTarget(11L, VARCHAR, 0),
                LeafStatsTarget(12L, BIGINT, 1))
    }

    @Test
    fun arrayOfRowProducesOneLeafPerStructField() {
        // CREATE TABLE t (events ARRAY<ROW(id INTEGER, label VARCHAR)>)
        // Catalog tree:
        //   events                 → field_id 10
        //     events.element       → field_id 11   (the ROW)
        //       events.element.id    → field_id 12
        //       events.element.label → field_id 13
        val rowType = RowType.from(listOf(
                RowType.field("id", INTEGER),
                RowType.field("label", VARCHAR)))
        val handles = listOf(handle(10L, "events", ArrayType(rowType)))
        val all = listOf(
                child(11L, "element", 10L),
                child(12L, "id", 11L),
                child(13L, "label", 11L))

        val leaves = DucklakeStatsLeafProjector.projectFromCatalogTree(handles, all)

        assertThat(leaves).containsExactly(
                LeafStatsTarget(12L, INTEGER, 0),
                LeafStatsTarget(13L, VARCHAR, 1))
    }

    @Test
    fun rowOfRowProducesLeavesInDepthFirstOrder() {
        // CREATE TABLE t (data ROW(a INTEGER, nested ROW(b BIGINT, c VARCHAR)))
        // Catalog tree:
        //   data                  → field_id 10
        //     data.a              → field_id 11
        //     data.nested         → field_id 12
        //       data.nested.b     → field_id 13
        //       data.nested.c     → field_id 14
        val inner = RowType.from(listOf(
                RowType.field("b", BIGINT),
                RowType.field("c", VARCHAR)))
        val outer = RowType.from(listOf(
                RowType.field("a", INTEGER),
                RowType.field("nested", inner)))
        val handles = listOf(handle(10L, "data", outer))
        val all = listOf(
                child(11L, "a", 10L),
                child(12L, "nested", 10L),
                child(13L, "b", 12L),
                child(14L, "c", 12L))

        val leaves = DucklakeStatsLeafProjector.projectFromCatalogTree(handles, all)

        assertThat(leaves).containsExactly(
                LeafStatsTarget(11L, INTEGER, 0),
                LeafStatsTarget(13L, BIGINT, 1),
                LeafStatsTarget(14L, VARCHAR, 2))
    }

    @Test
    fun missingCatalogChildThrows() {
        val rowType = RowType.from(listOf(
                RowType.field("a", INTEGER),
                RowType.field("b", VARCHAR)))
        val handles = listOf(handle(10L, "data", rowType))
        // children list omits "b"
        val all = listOf(child(11L, "a", 10L))

        assertThatThrownBy { DucklakeStatsLeafProjector.projectFromCatalogTree(handles, all) }
                .isInstanceOf(IllegalStateException::class.java)
                .hasMessageContaining("ROW child 'b'")
                .hasMessageContaining("field_id=10")
    }

    @Test
    fun rowIdColumnIsSkipped() {
        val handles = listOf(
                DucklakeColumnHandle.rowIdColumnHandle(),
                handle(10L, "id", INTEGER))

        val leaves = DucklakeStatsLeafProjector.projectFromCatalogTree(handles, listOf())

        // Only the real column gets a leaf, at parquetColumnIndex 0 (the synthetic row_id
        // column is not in the file at all).
        assertThat(leaves).containsExactly(LeafStatsTarget(10L, INTEGER, 0))
    }

    @Test
    fun degradedVarcharCatalogTypesMarkBoundsOmittedWhilePlainVarcharAndUnsignedKeepBounds() {
        val rowType = RowType.from(listOf(
                RowType.field("u128", VARCHAR),
                RowType.field("txt", VARCHAR)))
        val handles = listOf(
                handle(10L, "u128_top", VARCHAR),
                handle(11L, "iv", VARCHAR),
                handle(12L, "var", VARCHAR),
                handle(13L, "plain", VARCHAR),
                handle(14L, "u8", io.trino.spi.type.SmallintType.SMALLINT),
                handle(20L, "nested", rowType))
        val all = listOf(
                catalogCol(10L, "u128_top", "uint128", null),
                catalogCol(11L, "iv", "interval", null),
                catalogCol(12L, "var", "variant", null),
                catalogCol(13L, "plain", "varchar", null),
                catalogCol(14L, "u8", "uint8", null),
                catalogCol(20L, "nested", "struct", null),
                catalogCol(21L, "u128", "uint128", 20L),
                catalogCol(22L, "txt", "varchar", 20L))

        val leaves = DucklakeStatsLeafProjector.projectFromCatalogTree(handles, all)

        assertThat(leaves).containsExactly(
                LeafStatsTarget(10L, VARCHAR, 0, omitBounds = true),
                LeafStatsTarget(11L, VARCHAR, 1, omitBounds = true),
                LeafStatsTarget(12L, VARCHAR, 2, omitBounds = true),
                LeafStatsTarget(13L, VARCHAR, 3, omitBounds = false),
                LeafStatsTarget(14L, io.trino.spi.type.SmallintType.SMALLINT, 4, omitBounds = false),
                LeafStatsTarget(21L, VARCHAR, 5, omitBounds = true),
                LeafStatsTarget(22L, VARCHAR, 6, omitBounds = false))
    }

    @Test
    fun omitBoundsDropsMinMaxWhilePreservingCountsAndUnsignedUint64DecimalLeafOmitsBounds() {
        val schema = org.apache.parquet.schema.Types.buildMessage()
                .addField(org.apache.parquet.schema.Types.optional(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY)
                        .`as`(org.apache.parquet.schema.LogicalTypeAnnotation.stringType()).named("u128"))
                .addField(org.apache.parquet.schema.Types.optional(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64)
                        .`as`(org.apache.parquet.schema.LogicalTypeAnnotation.intType(64, false)).named("u64"))
                .named("root")

        fun chunk(
                type: org.apache.parquet.format.Type,
                minBytes: ByteArray,
                maxBytes: ByteArray,
                nullCount: Long,
                sizeBytes: Long): org.apache.parquet.format.ColumnChunk {
            val stats = org.apache.parquet.format.Statistics().apply {
                setMin_value(minBytes)
                setMax_value(maxBytes)
                setNull_count(nullCount)
            }
            val meta = org.apache.parquet.format.ColumnMetaData().apply {
                setType(type)
                setNum_values(4L)
                setTotal_compressed_size(sizeBytes)
                setStatistics(stats)
            }
            return org.apache.parquet.format.ColumnChunk().apply { setMeta_data(meta) }
        }

        val longBytes = { v: Long ->
            java.nio.ByteBuffer.allocate(8).order(java.nio.ByteOrder.LITTLE_ENDIAN).putLong(v).array()
        }
        val rg = org.apache.parquet.format.RowGroup().apply {
            setNum_rows(4L)
            setTotal_byte_size(0L)
            setColumns(listOf(
                    chunk(org.apache.parquet.format.Type.BYTE_ARRAY, "001".toByteArray(), "1".toByteArray(), 1L, 64L),
                    chunk(org.apache.parquet.format.Type.INT64, longBytes(1L), longBytes(-1L), 0L, 32L)))
        }
        val file = org.apache.parquet.format.FileMetaData().apply {
            setVersion(1)
            setSchema(listOf(org.apache.parquet.format.SchemaElement("root")))
            setNum_rows(4L)
            setRow_groups(listOf(rg))
        }

        val extracted = DucklakeStatsExtractor.extractStats(
                file,
                listOf(
                        LeafStatsTarget(1L, VARCHAR, 0, omitBounds = true),
                        LeafStatsTarget(2L, io.trino.spi.type.DecimalType.createDecimalType(20, 0), 1)),
                schema)

        assertThat(extracted[0].columnSizeBytes).isEqualTo(64L)
        assertThat(extracted[0].valueCount).isEqualTo(3L)
        assertThat(extracted[0].nullCount).isEqualTo(1L)
        assertThat(extracted[0].minValue).isNull()
        assertThat(extracted[0].maxValue).isNull()

        assertThat(extracted[1].columnSizeBytes).isEqualTo(32L)
        assertThat(extracted[1].valueCount).isEqualTo(4L)
        assertThat(extracted[1].nullCount).isEqualTo(0L)
        assertThat(extracted[1].minValue).isNull()
        assertThat(extracted[1].maxValue).isNull()
    }

    companion object {
        private val TYPE_OPERATORS = TypeOperators()

        private fun handle(id: Long, name: String, type: Type): DucklakeColumnHandle {
            return DucklakeColumnHandle(id, name, type, true)
        }

        private fun child(columnId: Long, name: String, parentColumnId: Long): DucklakeColumn =
                catalogCol(columnId, name, "", parentColumnId)

        private fun catalogCol(
                columnId: Long,
                name: String,
                columnType: String,
                parentColumnId: Long?): DucklakeColumn {
            return DucklakeColumn(
                    columnId,
                    0L,
                    null,
                    1L,
                    0L,
                    name,
                    columnType,
                    true,
                    parentColumnId)
        }
    }
}
