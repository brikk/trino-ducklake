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

import io.airlift.slice.Slices
import io.airlift.units.DataSize
import io.trino.filesystem.Location
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.spi.Page
import io.trino.spi.TrinoException
import io.trino.spi.block.Block
import io.trino.spi.block.RowBlockBuilder
import io.trino.spi.connector.FixedPageSource
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.security.ConnectorIdentity
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.MapType
import io.trino.spi.type.RowType
import io.trino.spi.type.Type
import io.trino.spi.type.TypeOperators
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.spi.type.VarcharType.VARCHAR
import org.apache.parquet.format.CompressionCodec
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.nio.file.Files
import java.nio.file.Path
import java.util.Optional

/**
 * Compatibility tests for Iceberg-style positional delete files carrying an optional deleted-row
 * `row` struct (reserved Parquet field ID 2147483544 or canonical un-annotated name `row`).
 * The reader must recognize the optional struct, ignore its payload (including NULLs and nested
 * integers), and continue rejecting non-struct `row` columns or arbitrary extra columns.
 */
class TestDucklakeDeleteFileRowStructCompatibility {
    private val options = ParquetReaderOptions.builder().withSmallFileThreshold(DataSize.ofBytes(0)).build()
    private val stats = FileFormatDataSourceStats()
    private val payloadRowType: RowType = RowType.from(listOf(
        RowType.field("id", BIGINT),
        RowType.field("label", VARCHAR)))

    @Test
    fun acceptsIcebergRowStructByFieldIdOrCanonicalNameAndIgnoresPayload() {
        val fs = MemoryFileSystem()
        val payloadRows = listOf(
            listOf("data.parquet", 2L, 0L to null),
            listOf("data.parquet", 4L, null),
            listOf("data.parquet", 4L, 99L to "deleted"))

        val byFieldId = writeCase(fs, "iceberg-row-field-id",
            listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID), Col("row", payloadRowType, ROW_FIELD_ID)),
            payloadRows)
        val renamedReordered = writeCase(fs, "iceberg-row-renamed-reordered",
            listOf(Col("deleted_payload", payloadRowType, ROW_FIELD_ID), Col("deleted_pos", BIGINT, POSITION_ID), Col("deleted_file", VARCHAR, FILE_PATH_ID)),
            listOf(listOf(0L to "ignored", 2L, "data.parquet"), listOf(null, 4L, "data.parquet")))
        val canonicalUnannotated = writeCase(fs, "iceberg-row-canonical-name",
            listOf(Col("file_path", VARCHAR), Col("pos", BIGINT), Col("row", payloadRowType)),
            payloadRows)
        val reorderedUnannotated = writeCase(fs, "iceberg-row-reordered-name",
            listOf(Col("row", payloadRowType), Col("pos", BIGINT), Col("file_path", VARCHAR)),
            listOf(listOf(0L to null, 2L, "data.parquet"), listOf(1L to "x", 4L, "data.parquet")))

        for (path in listOf(byFieldId, renamedReordered, canonicalUnannotated, reorderedUnannotated)) {
            val all = DucklakeDeleteFileReader.readPositions(fs, path, 0, options, stats)
            assertThat(all.global).`as`(path).isFalse()
            assertThat(all.values.toSet()).`as`(path).containsExactlyInAnyOrder(2L, 4L)

            val filtered = DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, path, 0, 10L, options, stats)
            assertThat(filtered.global).`as`(path).isFalse()
            assertThat(filtered.values.toSet()).`as`(path).containsExactlyInAnyOrder(2L, 4L)

            assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshotsIfPresent(fs, path, 0, options, stats))
                .`as`(path).isNull()
        }

        // Combined with optional deletion snapshot ID (4 recognized roles: file_path, pos, row, snapshot_id).
        val withSnapshot = writeCase(fs, "iceberg-row-with-snapshot",
            listOf(
                Col("file_path", VARCHAR, FILE_PATH_ID),
                Col("pos", BIGINT, POSITION_ID),
                Col("row", payloadRowType, ROW_FIELD_ID),
                Col(SNAP_COL, BIGINT, SNAPSHOT_ID)),
            listOf(
                listOf("data.parquet", 1L, 0L to null, 3L),
                listOf("data.parquet", 3L, null, 7L)))
        assertThat(DucklakeDeleteFileReader.readPositions(fs, withSnapshot, 0, options, stats).values.toSet())
            .containsExactlyInAnyOrder(1L, 3L)
        assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, withSnapshot, 0, 5L, options, stats).values.toSet())
            .containsExactly(1L)
        assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshots(fs, withSnapshot, 0, options, stats))
            .isEqualTo(mapOf(1L to 3L, 3L to 7L))

        // End-to-end split delete filter ignores integer fields inside `row` and deletes only `pos`.
        val filter = DucklakeSplitDeleteFilter(options, stats)
        val filteredSource = filter.apply(
            fs,
            DucklakeSplit(
                dataFilePath = "memory:///data.parquet",
                deleteFilePaths = listOf(byFieldId),
                rowIdStart = 0L,
                recordCount = 5L,
                fileSizeBytes = 0L,
                fileFormat = "parquet",
                fileStatisticsDomain = TupleDomain.all(),
                footerSize = 0L,
                deleteFileFooterSizes = emptyMap(),
                partitionValuesByColumnId = emptyMap(),
                fieldIdToParquetSourceName = emptyMap(),
                inlinedDeletedRowPositions = emptySet(),
                affinityKey = Optional.empty(),
                beginSnapshot = 1L,
                snapshotFilterMax = null,
                deleteFileSnapshotFilters = emptyMap(),
                dataFileId = 1L),
            FixedPageSource(listOf(Page(bigintBlock(10L, 20L, 30L, 40L, 50L)))))
        val surviving = mutableListOf<Long>()
        DucklakePageSourceDrains.drain(filteredSource) { page ->
            val block = page.getBlock(0)
            for (i in 0 until block.positionCount) surviving.add(BIGINT.getLong(block, i))
        }
        assertThat(surviving).containsExactly(10L, 20L, 40L)
    }

    @Test
    fun acceptsDuckdbWrittenIcebergStyleRowStructFixture() {
        val dir = Files.createTempDirectory("ducklake-iceberg-row-delete-")
        try {
            val deleteFile = dir.resolve("iceberg-delete.parquet")
            val escaped = deleteFile.toAbsolutePath().toString().replace("'", "''")
            DucklakeTestCatalogEnvironment.createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute(
                        "COPY (" +
                            "SELECT 'data.parquet' AS file_path, 1::BIGINT AS pos, {'id': 0::BIGINT, 'label': NULL::VARCHAR} AS row " +
                            "UNION ALL " +
                            "SELECT 'data.parquet' AS file_path, 3::BIGINT AS pos, NULL::STRUCT(id BIGINT, label VARCHAR) AS row" +
                            ") TO '$escaped' (FORMAT PARQUET)")
                }
            }
            val fs = LocalFileSystemFactory(Path.of("/")).create(ConnectorIdentity.ofUser("test"))
            val result = DucklakeDeleteFileReader.readPositions(fs, deleteFile.toAbsolutePath().toString(), 0, options, stats)
            assertThat(result.global).isFalse()
            assertThat(result.values.toSet()).containsExactlyInAnyOrder(1L, 3L)
        }
        finally {
            Files.walk(dir).use { w -> w.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) } }
        }
    }

    @Test
    fun rejectsMalformedRowColumnsArbitraryExtraStructsAndNullPosWithRow() {
        val fs = MemoryFileSystem()
        val listType = ArrayType(BIGINT)
        val mapType = MapType(VARCHAR, BIGINT, TypeOperators())

        val malformed = listOf(
            "primitive-bigint-row" to writeCase(fs, "primitive-bigint-row",
                listOf(Col("file_path", VARCHAR), Col("pos", BIGINT), Col("row", BIGINT)),
                listOf(listOf("d", 1L, 9L))),
            "primitive-int32-row" to writeCase(fs, "primitive-int32-row",
                listOf(Col("file_path", VARCHAR), Col("pos", BIGINT), Col("row", INTEGER)),
                listOf(listOf("d", 1L, 9))),
            "primitive-varchar-row" to writeCase(fs, "primitive-varchar-row",
                listOf(Col("file_path", VARCHAR), Col("pos", BIGINT), Col("row", VARCHAR)),
                listOf(listOf("d", 1L, "x"))),
            "primitive-row-with-reserved-id" to writeCase(fs, "primitive-row-with-reserved-id",
                listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID), Col("row", BIGINT, ROW_FIELD_ID)),
                listOf(listOf("d", 1L, 9L))),
            "list-row" to writeCase(fs, "list-row",
                listOf(Col("file_path", VARCHAR), Col("pos", BIGINT), Col("row", listType)), emptyList()),
            "map-row" to writeCase(fs, "map-row",
                listOf(Col("file_path", VARCHAR), Col("pos", BIGINT), Col("row", mapType)), emptyList()),
            "user-field-id-on-row-struct" to writeCase(fs, "user-field-id-on-row-struct",
                listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID), Col("row", payloadRowType, 3)),
                emptyList()),
            "duplicate-row-field-id" to writeCase(fs, "duplicate-row-field-id",
                listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID),
                    Col("r1", payloadRowType, ROW_FIELD_ID), Col("r2", payloadRowType, ROW_FIELD_ID)),
                emptyList()),
            "duplicate-row-id-and-name" to writeCase(fs, "duplicate-row-id-and-name",
                listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID),
                    Col("renamed", payloadRowType, ROW_FIELD_ID), Col("row", payloadRowType)),
                emptyList()),
            "arbitrary-extra-struct" to writeCase(fs, "arbitrary-extra-struct",
                listOf(Col("file_path", VARCHAR), Col("pos", BIGINT), Col("extra_struct", payloadRowType)),
                emptyList()),
            "row-plus-extra-struct" to writeCase(fs, "row-plus-extra-struct",
                listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID),
                    Col("row", payloadRowType, ROW_FIELD_ID), Col("extra", payloadRowType)),
                emptyList()),
            "file-path-and-row-without-pos" to writeCase(fs, "file-path-and-row-without-pos",
                listOf(Col("file_path", VARCHAR), Col("row", payloadRowType)), emptyList()),
            "pos-and-row-without-file-path" to writeCase(fs, "pos-and-row-without-file-path",
                listOf(Col("pos", BIGINT), Col("row", payloadRowType)), emptyList()),
            "row-only" to writeCase(fs, "row-only", listOf(Col("row", payloadRowType)), emptyList()),
            "legacy-row-id-with-row-struct" to writeCase(fs, "legacy-row-id-with-row-struct",
                listOf(Col("row_id", BIGINT), Col("row", payloadRowType)), emptyList()),
            "repeated-row-group" to writeCustomCase(fs, "repeated-row-group",
                MessageType("del",
                    Types.optional(PrimitiveTypeName.BINARY).`as`(LogicalTypeAnnotation.stringType()).named("file_path"),
                    Types.optional(PrimitiveTypeName.INT64).named("pos"),
                    Types.repeatedGroup().optional(PrimitiveTypeName.INT64).named("id").named("row")),
                mapOf(listOf("file_path") to VARCHAR, listOf("pos") to BIGINT, listOf("row", "id") to BIGINT),
                listOf(VARCHAR, BIGINT), emptyList()))

        for ((name, path) in malformed) {
            assertThatThrownBy { DucklakeDeleteFileReader.readPositions(fs, path, 0, options, stats) }
                .`as`("readPositions($name)").hasCauseInstanceOf(TrinoException::class.java)
            assertThatThrownBy { DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, path, 0, 5L, options, stats) }
                .`as`("readPositionsWithSnapshotFilter($name)").hasCauseInstanceOf(TrinoException::class.java)
            assertThatThrownBy { DucklakeDeleteFileReader.readPositionsWithSnapshotsIfPresent(fs, path, 0, options, stats) }
                .`as`("readPositionsWithSnapshotsIfPresent($name)").isInstanceOf(TrinoException::class.java)
        }

        // NULL `pos` with a valid Iceberg `row` struct must still fail loudly.
        val nullPosWithRow = writeCase(fs, "iceberg-row-null-pos",
            listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID), Col("row", payloadRowType, ROW_FIELD_ID)),
            listOf(listOf("data.parquet", null, 0L to "ignored")))
        assertThatThrownBy { DucklakeDeleteFileReader.readPositions(fs, nullPosWithRow, 0, options, stats) }
            .hasCauseInstanceOf(TrinoException::class.java)
        assertThatThrownBy { DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, nullPosWithRow, 0, 5L, options, stats) }
            .hasCauseInstanceOf(TrinoException::class.java)
    }

    private data class Col(val name: String, val type: Type, val fieldId: Int? = null)

    private fun writeCase(fs: MemoryFileSystem, name: String, cols: List<Col>, rows: List<List<Any?>>): String {
        val converter = ParquetSchemaConverter(cols.map { it.type }, cols.map { it.name }, false, false)
        val message = MessageType("test", converter.messageType.fields.mapIndexed { idx, field ->
            cols[idx].fieldId?.let { field.withId(it) } ?: field
        })
        return writeCustomCase(fs, name, message, converter.primitiveTypes, cols.map { it.type }, rows)
    }

    private fun writeCustomCase(
        fs: MemoryFileSystem,
        name: String,
        schema: MessageType,
        primitiveTypes: Map<List<String>, Type>,
        types: List<Type>,
        rows: List<List<Any?>>,
    ): String {
        val path = "memory:///$name.parquet"
        ParquetWriter(
            fs.newOutputFile(Location.of(path)).create(), schema, primitiveTypes,
            ParquetWriterOptions.builder().build(), CompressionCodec.UNCOMPRESSED, "test",
            Optional.empty(), Optional.empty(),
        ).use { writer ->
            if (rows.isNotEmpty()) {
                val blocks = types.indices.map { colIdx -> buildBlock(types[colIdx], rows.map { it[colIdx] }) }
                writer.write(Page(rows.size, *blocks.toTypedArray()))
            }
        }
        return path
    }

    private fun buildBlock(type: Type, values: List<Any?>): Block {
        val builder = type.createBlockBuilder(null, values.size)
        for (value in values) {
            if (value == null) {
                builder.appendNull()
            }
            else if (type == payloadRowType && value is Pair<*, *>) {
                val rowBuilder = builder as RowBlockBuilder
                rowBuilder.buildEntry<RuntimeException> { fieldBuilders ->
                    writeNativeValue(BIGINT, fieldBuilders[0], value.first as Long)
                    val label = value.second as String?
                    if (label == null) fieldBuilders[1].appendNull()
                    else writeNativeValue(VARCHAR, fieldBuilders[1], Slices.utf8Slice(label))
                }
            }
            else {
                val native = when {
                    type == VARCHAR && value is String -> Slices.utf8Slice(value)
                    type == INTEGER && value is Int -> value.toLong()
                    else -> value
                }
                writeNativeValue(type, builder, native)
            }
        }
        return builder.build()
    }

    private fun bigintBlock(vararg values: Long): Block {
        val builder = BIGINT.createBlockBuilder(null, values.size)
        for (value in values) BIGINT.writeLong(builder, value)
        return builder.build()
    }

    companion object {
        private const val FILE_PATH_ID = DucklakeDeleteFileReader.FILE_PATH_PARQUET_FIELD_ID
        private const val POSITION_ID = DucklakeDeleteFileReader.POSITION_PARQUET_FIELD_ID
        private const val ROW_FIELD_ID = DucklakeDeleteFileReader.DELETE_ROW_PARQUET_FIELD_ID
        private const val SNAPSHOT_ID = DucklakeDeleteFileReader.SNAPSHOT_ID_PARQUET_FIELD_ID
        private const val SNAP_COL = DucklakeDeleteFileReader.INTERNAL_SNAPSHOT_ID_COLUMN
    }
}
