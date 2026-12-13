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
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.ParquetTypeUtils.getColumnIO
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.spi.Page
import io.trino.spi.TrinoException
import io.trino.spi.block.Block
import io.trino.spi.connector.FixedPageSource
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.RowType
import io.trino.spi.type.Type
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
import java.util.Optional

/**
 * Regressions for case-colliding Parquet column paths: trino-parquet lowercases physical schema
 * names in the footer, so two distinct Parquet columns whose names differ only by ASCII case
 * (such as `pos` with field ID 2147483545 and `POS` with field ID 2147483539) normalize to the
 * same path and would otherwise alias each other's column chunk during projection.
 */
class TestDucklakeDeleteFilePathCollision {
    private val options = ParquetReaderOptions.builder().withSmallFileThreshold(DataSize.ofBytes(0)).build()
    private val stats = FileFormatDataSourceStats()
    private val payloadRowType: RowType = RowType.from(listOf(RowType.field("id", BIGINT)))

    @Test
    fun rejectsCaseCollidingReservedIdDeleteColumnsInsteadOfReturningWrongSnapshot() {
        val fs = MemoryFileSystem()
        val collidingPosAndSnap = writeCase(
            fs,
            "del-pos-and-POS-snap",
            listOf(
                Col("file_path", VARCHAR, FILE_PATH_ID),
                Col("pos", BIGINT, POSITION_ID),
                Col("POS", BIGINT, SNAPSHOT_ID)),
            listOf(listOf("memory:///data.parquet", 1L, 9L)))

        assertDeleteEntriesReject(fs, collidingPosAndSnap, "pos vs POS snapshot")

        val filter = DucklakeSplitDeleteFilter(options, stats)
        assertThatThrownBy {
            filter.apply(
                fs,
                split("memory:///data.parquet", listOf(collidingPosAndSnap), deleteSnapshots = mapOf(collidingPosAndSnap to 5L)),
                FixedPageSource(listOf(Page(bigintBlock(10L, 20L, 30L)))))
        }.hasCauseInstanceOf(TrinoException::class.java)

        val otherDeleteCollisions = listOf(
            "file-path-vs-pos" to writeCase(fs, "del-fp-vs-pos",
                listOf(Col("pos", VARCHAR, FILE_PATH_ID), Col("POS", BIGINT, POSITION_ID)),
                listOf(listOf("memory:///data.parquet", 1L))),
            "file-path-vs-snap" to writeCase(fs, "del-fp-vs-snap",
                listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID), Col("FILE_PATH", BIGINT, SNAPSHOT_ID)),
                listOf(listOf("memory:///data.parquet", 1L, 9L))),
            "pos-vs-row-struct" to writeCase(fs, "del-pos-vs-row",
                listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID), Col("POS", payloadRowType, DELETE_ROW_ID)),
                emptyList()),
            "row-vs-snap" to writeCase(fs, "del-row-vs-snap",
                listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID),
                    Col("row", payloadRowType, DELETE_ROW_ID), Col("ROW", BIGINT, SNAPSHOT_ID)),
                emptyList()))

        for ((label, path) in otherDeleteCollisions) {
            assertDeleteEntriesReject(fs, path, label)
        }

        // Direct schema resolution before footer lowercasing also rejects case collisions.
        val rawMixedCase = MessageType("del",
            Types.optional(PrimitiveTypeName.BINARY).`as`(LogicalTypeAnnotation.stringType()).id(FILE_PATH_ID).named("file_path"),
            Types.optional(PrimitiveTypeName.INT64).id(POSITION_ID).named("pos"),
            Types.optional(PrimitiveTypeName.INT64).id(SNAPSHOT_ID).named("POS"))
        assertThatThrownBy {
            DucklakeDeleteFileReader.resolveDeleteSchema(getColumnIO(rawMixedCase, rawMixedCase), "memory:///raw.parquet")
        }.isInstanceOf(TrinoException::class.java)
    }

    @Test
    fun rejectsCaseCollidingEmbeddedSnapshotAndLineageColumnsInDataFiles() {
        val fs = MemoryFileSystem()

        // User column `snap = 1` (value 1) collides with reserved snapshot column `SNAP = 2147483539` (value 9).
        val collidingOrigin = writeCase(fs, "data-snap-vs-SNAP",
            listOf(Col("snap", BIGINT, 1), Col("SNAP", BIGINT, SNAPSHOT_ID)),
            listOf(listOf(1L, 9L)))
        // User column with canonical internal name collides with uppercase reserved snapshot column.
        val collidingCanonicalOrigin = writeCase(fs, "data-canonical-snap-collision",
            listOf(Col(SNAP_COL, BIGINT, 1), Col(SNAP_COL.uppercase(), BIGINT, SNAPSHOT_ID)),
            listOf(listOf(1L, 9L)))
        // User struct column `snap = 1` collides with top-level primitive `SNAP = 2147483539`.
        val collidingStructOrigin = writeCase(fs, "data-struct-snap-collision",
            listOf(Col("snap", payloadRowType, 1), Col("SNAP", BIGINT, SNAPSHOT_ID)),
            emptyList())
        // User column `_DUCKLAKE_INTERNAL_SNAPSHOT_ID = 1` collides with legacy un-annotated `_ducklake_internal_snapshot_id`.
        val collidingLegacyOrigin = writeCase(fs, "data-legacy-snap-collision",
            listOf(Col(SNAP_COL.uppercase(), BIGINT, 1), Col(SNAP_COL, BIGINT)),
            listOf(listOf(1L, 9L)))

        for (path in listOf(collidingOrigin, collidingCanonicalOrigin, collidingStructOrigin, collidingLegacyOrigin)) {
            assertThatThrownBy { DucklakeDeleteFileReader.readSnapshotDropPositions(fs, path, 0, 5L, options, stats) }
                .`as`("readSnapshotDropPositions($path)").isInstanceOf(TrinoException::class.java)
            assertThatThrownBy { DucklakeDeleteFileReader.readInternalSnapshotIdsIfPresent(fs, path, 0, options, stats) }
                .`as`("readInternalSnapshotIdsIfPresent($path)").isInstanceOf(TrinoException::class.java)
            assertThatThrownBy { DucklakeDeleteFileReader.readDataFileInfo(fs, path, 0, options, stats) {} }
                .`as`("readDataFileInfo($path)").isInstanceOf(TrinoException::class.java)
        }

        val filter = DucklakeSplitDeleteFilter(options, stats)
        assertThatThrownBy {
            filter.apply(
                fs,
                split(collidingOrigin, emptyList(), snapshotFilterMax = 5L),
                FixedPageSource(listOf(Page(bigintBlock(10L)))))
        }.isInstanceOf(TrinoException::class.java)

        // User column `rid = 1` (value 0) collides with reserved lineage column `RID = 2147483540` (value 100).
        val collidingLineage = writeCase(fs, "data-rid-vs-RID",
            listOf(Col("rid", BIGINT, 1), Col("RID", BIGINT, ROW_ID)),
            listOf(listOf(0L, 100L)))
        assertThatThrownBy { DucklakeDeleteFileReader.readInternalRowIds(fs, collidingLineage, 0, options, stats) }
            .hasCauseInstanceOf(TrinoException::class.java)
        assertThatThrownBy { DucklakeDeleteFileReader.readDataFileInfo(fs, collidingLineage, 0, options, stats) {} }
            .isInstanceOf(TrinoException::class.java)

        // Reserved lineage and reserved snapshot columns collide with each other.
        val collidingBothReserved = writeCase(fs, "data-lineage-vs-snap",
            listOf(Col("marker", BIGINT, ROW_ID), Col("MARKER", BIGINT, SNAPSHOT_ID)),
            listOf(listOf(100L, 9L)))
        assertThatThrownBy { DucklakeDeleteFileReader.readInternalRowIds(fs, collidingBothReserved, 0, options, stats) }
            .hasCauseInstanceOf(TrinoException::class.java)
        assertThatThrownBy { DucklakeDeleteFileReader.readSnapshotDropPositions(fs, collidingBothReserved, 0, 5L, options, stats) }
            .isInstanceOf(TrinoException::class.java)
        assertThatThrownBy { DucklakeDeleteFileReader.readInternalSnapshotIdsIfPresent(fs, collidingBothReserved, 0, options, stats) }
            .isInstanceOf(TrinoException::class.java)
        assertThatThrownBy { DucklakeDeleteFileReader.readDataFileInfo(fs, collidingBothReserved, 0, options, stats) {} }
            .isInstanceOf(TrinoException::class.java)

        // Native $snapshot_id resolver also rejects case-colliding Parquet paths before projection.
        val nativeColliding = MessageType("t",
            Types.optional(PrimitiveTypeName.INT64).id(1).named("snap"),
            Types.optional(PrimitiveTypeName.INT64).id(SNAPSHOT_ID).named("SNAP"))
        assertThatThrownBy { DucklakeNativeSnapshotColumn.resolve(getColumnIO(nativeColliding, nativeColliding)) }
            .isInstanceOf(TrinoException::class.java)
    }

    @Test
    fun distinctMixedCaseNamesWithoutNormalizedCollisionStillSucceed() {
        val fs = MemoryFileSystem()
        val deletePath = writeCase(fs, "del-distinct-mixed-case",
            listOf(Col("File_Path", VARCHAR, FILE_PATH_ID), Col("Pos", BIGINT, POSITION_ID), Col("Del_Snap", BIGINT, SNAPSHOT_ID)),
            listOf(listOf("memory:///data.parquet", 1L, 9L)))

        assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshots(fs, deletePath, 0, options, stats))
            .isEqualTo(mapOf(1L to 9L))
        assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, deletePath, 0, 5L, options, stats).values.toSet())
            .isEmpty()
        assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, deletePath, 0, 9L, options, stats).values.toSet())
            .containsExactly(1L)

        val dataPath = writeCase(fs, "data-distinct-mixed-case",
            listOf(Col("User_Id", BIGINT, 1), Col("Origin_Snap", BIGINT, SNAPSHOT_ID), Col("Lineage_Id", BIGINT, ROW_ID)),
            listOf(listOf(1L, 9L, 100L)))
        assertThat(DucklakeDeleteFileReader.readSnapshotDropPositions(fs, dataPath, 0, 5L, options, stats).toSet())
            .containsExactly(0L)
        assertThat(DucklakeDeleteFileReader.readInternalSnapshotIds(fs, dataPath, 0, options, stats))
            .containsExactly(9L)
        assertThat(DucklakeDeleteFileReader.readInternalRowIds(fs, dataPath, 0, options, stats))
            .containsExactly(100L)
    }

    private fun assertDeleteEntriesReject(fs: MemoryFileSystem, path: String, label: String) {
        assertThatThrownBy { DucklakeDeleteFileReader.readPositions(fs, path, 0, options, stats) }
            .`as`("readPositions($label)").hasCauseInstanceOf(TrinoException::class.java)
        assertThatThrownBy { DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, path, 0, 5L, options, stats) }
            .`as`("readPositionsWithSnapshotFilter($label)").hasCauseInstanceOf(TrinoException::class.java)
        assertThatThrownBy { DucklakeDeleteFileReader.readPositionsWithSnapshotsIfPresent(fs, path, 0, options, stats) }
            .`as`("readPositionsWithSnapshotsIfPresent($label)").isInstanceOf(TrinoException::class.java)
    }

    private data class Col(val name: String, val type: Type, val fieldId: Int? = null)

    private fun writeCase(fs: MemoryFileSystem, name: String, cols: List<Col>, rows: List<List<Any?>>): String {
        val converter = ParquetSchemaConverter(cols.map { it.type }, cols.map { it.name }, false, false)
        val message = MessageType("test", converter.messageType.fields.mapIndexed { idx, field ->
            cols[idx].fieldId?.let { field.withId(it) } ?: field
        })
        val path = "memory:///$name.parquet"
        ParquetWriter(
            fs.newOutputFile(Location.of(path)).create(), message, converter.primitiveTypes,
            ParquetWriterOptions.builder().build(), CompressionCodec.UNCOMPRESSED, "test",
            Optional.empty(), Optional.empty(),
        ).use { writer ->
            if (rows.isNotEmpty()) {
                val blocks = cols.indices.map { colIdx ->
                    val type = cols[colIdx].type
                    val builder = type.createBlockBuilder(null, rows.size)
                    for (row in rows) {
                        val value = row[colIdx]
                        if (value == null) builder.appendNull()
                        else writeNativeValue(type, builder, if (type == VARCHAR && value is String) Slices.utf8Slice(value) else value)
                    }
                    builder.build()
                }
                writer.write(Page(rows.size, *blocks.toTypedArray()))
            }
        }
        return path
    }

    private fun split(
        dataFilePath: String,
        deleteFilePaths: List<String>,
        deleteSnapshots: Map<String, Long> = emptyMap(),
        snapshotFilterMax: Long? = null,
    ): DucklakeSplit = DucklakeSplit(
        dataFilePath = dataFilePath,
        deleteFilePaths = deleteFilePaths,
        rowIdStart = 0L,
        recordCount = 3L,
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
        snapshotFilterMax = snapshotFilterMax,
        deleteFileSnapshotFilters = deleteSnapshots,
        dataFileId = 1L)

    private fun bigintBlock(vararg values: Long): Block {
        val builder = BIGINT.createBlockBuilder(null, values.size)
        for (value in values) BIGINT.writeLong(builder, value)
        return builder.build()
    }

    companion object {
        private const val FILE_PATH_ID = DucklakeDeleteFileReader.FILE_PATH_PARQUET_FIELD_ID
        private const val POSITION_ID = DucklakeDeleteFileReader.POSITION_PARQUET_FIELD_ID
        private const val DELETE_ROW_ID = DucklakeDeleteFileReader.DELETE_ROW_PARQUET_FIELD_ID
        private const val SNAPSHOT_ID = DucklakeDeleteFileReader.SNAPSHOT_ID_PARQUET_FIELD_ID
        private const val ROW_ID = DucklakeDeleteFileReader.ROW_ID_PARQUET_FIELD_ID
        private const val SNAP_COL = DucklakeDeleteFileReader.INTERNAL_SNAPSHOT_ID_COLUMN
    }
}
