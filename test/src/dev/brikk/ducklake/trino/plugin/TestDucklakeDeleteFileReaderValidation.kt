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
import io.trino.spi.connector.ConnectorPageSource
import io.trino.spi.connector.FixedPageSource
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DecimalType.createDecimalType
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.RowType
import io.trino.spi.type.TimestampType.TIMESTAMP_MICROS
import io.trino.spi.type.Type
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.spi.type.VarbinaryType.VARBINARY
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

class TestDucklakeDeleteFileReaderValidation {
    private val options = ParquetReaderOptions.builder().withSmallFileThreshold(DataSize.ofBytes(0)).build()
    private val stats = FileFormatDataSourceStats()

    @Test
    fun validTwoColumnSpecDeleteControls() {
        val fs = MemoryFileSystem()
        val cases = listOf(
            writeCase(fs, "spec-2col-unannotated", listOf(Col("file_path", VARCHAR), Col("pos", BIGINT)),
                listOf(listOf("data.parquet", 0L), listOf("data.parquet", 5L), listOf("data.parquet", 5L))) to setOf(0L, 5L),
            writeCase(fs, "spec-2col-annotated",
                listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID)),
                listOf(listOf("data.parquet", 2L), listOf("data.parquet", 9L))) to setOf(2L, 9L),
            writeCase(fs, "spec-2col-legacy-flush-ids",
                listOf(Col("file_path", VARCHAR, 2_147_483_646), Col("pos", BIGINT, 2_147_483_645)),
                listOf(listOf("data.parquet", 8L))) to setOf(8L),
            writeCase(fs, "spec-2col-reordered-renamed",
                listOf(Col("deleted_pos", BIGINT, POSITION_ID), Col("deleted_file", VARCHAR, FILE_PATH_ID)),
                listOf(listOf(4L, "data.parquet"), listOf(1L, "data.parquet"))) to setOf(1L, 4L),
            writeCase(fs, "spec-2col-reordered-unannotated", listOf(Col("pos", BIGINT), Col("file_path", VARCHAR)),
                listOf(listOf(3L, "data.parquet"))) to setOf(3L),
            writeCase(fs, "spec-2col-mixed-case", listOf(Col("FILE_PATH", VARCHAR), Col("POS", BIGINT)),
                listOf(listOf("data.parquet", 6L))) to setOf(6L),
            writeCase(fs, "spec-2col-empty",
                listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID)),
                emptyList()) to emptySet(),
            writeCustomCase(fs, "spec-2col-required",
                MessageType("del",
                    Types.required(PrimitiveTypeName.BINARY).`as`(LogicalTypeAnnotation.stringType())
                        .id(FILE_PATH_ID).named("file_path"),
                    Types.required(PrimitiveTypeName.INT64).`as`(LogicalTypeAnnotation.intType(64, true))
                        .id(POSITION_ID).named("pos")),
                mapOf(listOf("file_path") to VARCHAR, listOf("pos") to BIGINT),
                listOf(VARCHAR, BIGINT), listOf(listOf("data.parquet", 7L))) to setOf(7L))

        for ((path, expected) in cases) {
            val all = DucklakeDeleteFileReader.readPositions(fs, path, 0, options, stats)
            assertThat(all.global).`as`(path).isFalse()
            assertThat(all.values.toSet()).`as`(path).isEqualTo(expected)

            val filtered = DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, path, 0, 10L, options, stats)
            assertThat(filtered.global).`as`(path).isFalse()
            assertThat(filtered.values.toSet()).`as`(path).isEqualTo(expected)

            assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshotsIfPresent(fs, path, 0, options, stats)).`as`(path).isNull()
            assertThatThrownBy { DucklakeDeleteFileReader.readPositionsWithSnapshots(fs, path, 0, options, stats) }
                .`as`(path).isInstanceOf(TrinoException::class.java)
        }
    }

    @Test
    fun validThreeColumnSpecDeleteControlsIncludingRenamedAndReorderedFieldIds() {
        val fs = MemoryFileSystem()
        val paths = listOf(
            writeCase(fs, "spec-3col-annotated",
                listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID),
                    Col(SNAP_COL, BIGINT, SNAPSHOT_ID)),
                listOf(listOf("d", 0L, 3L), listOf("d", 2L, 5L), listOf("d", 2L, 4L), listOf("d", 7L, 8L))),
            writeCase(fs, "spec-3col-renamed-reordered",
                listOf(Col("del_snap", BIGINT, SNAPSHOT_ID), Col("del_pos", BIGINT, POSITION_ID),
                    Col("del_path", VARCHAR, FILE_PATH_ID)),
                listOf(listOf(3L, 0L, "d"), listOf(5L, 2L, "d"), listOf(4L, 2L, "d"), listOf(8L, 7L, "d"))),
            writeCase(fs, "spec-3col-unannotated",
                listOf(Col(SNAP_COL, BIGINT), Col("file_path", VARCHAR), Col("pos", BIGINT)),
                listOf(listOf(3L, "d", 0L), listOf(5L, "d", 2L), listOf(4L, "d", 2L), listOf(8L, "d", 7L))))

        for (path in paths) {
            val all = DucklakeDeleteFileReader.readPositions(fs, path, 0, options, stats)
            assertThat(all.global).`as`(path).isFalse()
            assertThat(all.values.toSet()).`as`(path).containsExactlyInAnyOrder(0L, 2L, 7L)

            assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, path, 0, 4L, options, stats).values.toSet())
                .`as`(path).containsExactlyInAnyOrder(0L, 2L)
            assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, path, 0, 3L, options, stats).values.toSet())
                .`as`(path).containsExactly(0L)
            assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshotsIfPresent(fs, path, 0, options, stats))
                .`as`(path).isEqualTo(mapOf(0L to 3L, 2L to 4L, 7L to 8L))
            assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshots(fs, path, 0, options, stats))
                .`as`(path).isEqualTo(mapOf(0L to 3L, 2L to 4L, 7L to 8L))
        }
    }

    @Test
    fun validLegacyRowIdDeleteControl() {
        val fs = MemoryFileSystem()
        val path = writeCase(fs, "legacy-row-id", listOf(Col("row_id", BIGINT)), listOf(listOf(100L), listOf(105L)))

        val all = DucklakeDeleteFileReader.readPositions(fs, path, 0, options, stats)
        assertThat(all.global).isTrue()
        assertThat(all.values.toSet()).containsExactlyInAnyOrder(100L, 105L)

        val filtered = DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, path, 0, 5L, options, stats)
        assertThat(filtered.global).isTrue()
        assertThat(filtered.values.toSet()).containsExactlyInAnyOrder(100L, 105L)

        assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshotsIfPresent(fs, path, 0, options, stats)).isNull()
    }

    @Test
    fun rejectsExtraIntegerColumnsAndUnknownDeleteShapesAcrossAllDeleteEntries() {
        val fs = MemoryFileSystem()
        val rowStruct = RowType.from(listOf(RowType.field("nested", BIGINT)))
        val simpleMalformed = listOf(
            Triple("extra-int32-first", listOf(Col("extra", INTEGER), Col("file_path", VARCHAR), Col("pos", BIGINT)), listOf(listOf(0, "d", 2L))),
            Triple("extra-int64-first", listOf(Col("extra", BIGINT), Col("file_path", VARCHAR), Col("pos", BIGINT)), listOf(listOf(0L, "d", 2L))),
            Triple("extra-int64-trailing", listOf(Col("file_path", VARCHAR), Col("pos", BIGINT), Col("extra", BIGINT)), listOf(listOf("d", 2L, 99L))),
            Triple("extra-column-with-row-id", listOf(Col("extra", BIGINT), Col("row_id", BIGINT)), listOf(listOf(0L, 102L))),
            Triple("extra-fourth-column", listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID), Col(SNAP_COL, BIGINT, SNAPSHOT_ID), Col("extra", BIGINT)), listOf(listOf("d", 1L, 3L, 9L))),
            Triple("unknown-single-int64", listOf(Col("id", BIGINT)), listOf(listOf(1L))),
            Triple("unknown-single-int32", listOf(Col("id", INTEGER)), listOf(listOf(1))),
            Triple("pos-without-file-path", listOf(Col("pos", BIGINT)), listOf(listOf(1L))),
            Triple("pos-id-without-file-path", listOf(Col("pos", BIGINT, POSITION_ID)), listOf(listOf(1L))),
            Triple("file-path-without-pos", listOf(Col("file_path", VARCHAR)), listOf(listOf("d"))),
            Triple("file-path-and-snapshot-without-pos", listOf(Col("file_path", VARCHAR), Col(SNAP_COL, BIGINT)), listOf(listOf("d", 3L))),
            Triple("pos-and-snapshot-without-file-path", listOf(Col("pos", BIGINT), Col(SNAP_COL, BIGINT)), listOf(listOf(1L, 3L))),
            Triple("mixed-file-path-and-row-id", listOf(Col("file_path", VARCHAR), Col("row_id", BIGINT)), listOf(listOf("d", 1L))),
            Triple("mixed-spec-and-row-id", listOf(Col("file_path", VARCHAR), Col("pos", BIGINT), Col("row_id", BIGINT)), listOf(listOf("d", 1L, 101L))),
            Triple("mixed-row-id-and-snapshot", listOf(Col("row_id", BIGINT), Col(SNAP_COL, BIGINT)), listOf(listOf(101L, 3L))),
            Triple("user-field-ids-on-spec-names", listOf(Col("file_path", VARCHAR, 1), Col("pos", BIGINT, 2)), listOf(listOf("d", 1L))),
            Triple("user-field-id-on-row-id", listOf(Col("row_id", BIGINT, 1)), listOf(listOf(1L))),
            Triple("user-field-id-on-snapshot", listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID), Col(SNAP_COL, BIGINT, 3)), listOf(listOf("d", 1L, 5L))),
            Triple("data-lineage-id-in-delete-file", listOf(Col("_ducklake_internal_row_id", BIGINT, ROW_ID)), listOf(listOf(1L))),
            Triple("duplicate-pos-field-id", listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("p1", BIGINT, POSITION_ID), Col("p2", BIGINT, POSITION_ID)), listOf(listOf("d", 1L, 2L))),
            Triple("duplicate-pos-id-and-name", listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("renamed", BIGINT, POSITION_ID), Col("pos", BIGINT)), listOf(listOf("d", 1L, 2L))),
            Triple("int32-pos", listOf(Col("file_path", VARCHAR), Col("pos", INTEGER)), listOf(listOf("d", 1))),
            Triple("int32-row-id", listOf(Col("row_id", INTEGER)), listOf(listOf(1))),
            Triple("int32-snapshot", listOf(Col("file_path", VARCHAR), Col("pos", BIGINT), Col(SNAP_COL, INTEGER)), listOf(listOf("d", 1L, 5))),
            Triple("varchar-pos", listOf(Col("file_path", VARCHAR), Col("pos", VARCHAR)), listOf(listOf("d", "1"))),
            Triple("varbinary-file-path", listOf(Col("file_path", VARBINARY), Col("pos", BIGINT)), listOf(listOf(Slices.utf8Slice("d"), 1L))),
            Triple("bigint-file-path", listOf(Col("file_path", BIGINT), Col("pos", BIGINT)), listOf(listOf(1L, 2L))),
            Triple("timestamp-pos", listOf(Col("file_path", VARCHAR), Col("pos", TIMESTAMP_MICROS)), listOf(listOf("d", 1L))),
            Triple("decimal-pos", listOf(Col("file_path", VARCHAR), Col("pos", createDecimalType(18, 2))), listOf(listOf("d", 1L))),
            Triple("group-pos", listOf(Col("file_path", VARCHAR), Col("pos", rowStruct)), emptyList()))

        val paths = simpleMalformed.map { (name, cols, rows) -> name to writeCase(fs, name, cols, rows) } + listOf(
            "uint64-pos" to writeCustomCase(fs, "uint64-pos",
                MessageType("del",
                    Types.optional(PrimitiveTypeName.BINARY).`as`(LogicalTypeAnnotation.stringType()).named("file_path"),
                    Types.optional(PrimitiveTypeName.INT64).`as`(LogicalTypeAnnotation.intType(64, false)).named("pos")),
                mapOf(listOf("file_path") to VARCHAR, listOf("pos") to BIGINT), listOf(VARCHAR, BIGINT), listOf(listOf("d", 1L))),
            "uint64-snapshot" to writeCustomCase(fs, "uint64-snapshot",
                MessageType("del",
                    Types.optional(PrimitiveTypeName.BINARY).`as`(LogicalTypeAnnotation.stringType()).named("file_path"),
                    Types.optional(PrimitiveTypeName.INT64).named("pos"),
                    Types.optional(PrimitiveTypeName.INT64).`as`(LogicalTypeAnnotation.intType(64, false)).id(SNAPSHOT_ID).named(SNAP_COL)),
                mapOf(listOf("file_path") to VARCHAR, listOf("pos") to BIGINT, listOf(SNAP_COL) to BIGINT),
                listOf(VARCHAR, BIGINT, BIGINT), listOf(listOf("d", 1L, 5L))),
            "repeated-pos" to writeCustomCase(fs, "repeated-pos",
                MessageType("del",
                    Types.optional(PrimitiveTypeName.BINARY).`as`(LogicalTypeAnnotation.stringType()).named("file_path"),
                    Types.repeated(PrimitiveTypeName.INT64).named("pos")),
                mapOf(listOf("file_path") to VARCHAR, listOf("pos") to BIGINT), listOf(VARCHAR, BIGINT), emptyList()),
            "repeated-file-path" to writeCustomCase(fs, "repeated-file-path",
                MessageType("del",
                    Types.repeated(PrimitiveTypeName.BINARY).`as`(LogicalTypeAnnotation.stringType()).named("file_path"),
                    Types.optional(PrimitiveTypeName.INT64).named("pos")),
                mapOf(listOf("file_path") to VARCHAR, listOf("pos") to BIGINT), listOf(VARCHAR, BIGINT), emptyList()),
            "repeated-snapshot" to writeCustomCase(fs, "repeated-snapshot",
                MessageType("del",
                    Types.optional(PrimitiveTypeName.BINARY).`as`(LogicalTypeAnnotation.stringType()).named("file_path"),
                    Types.optional(PrimitiveTypeName.INT64).named("pos"),
                    Types.repeated(PrimitiveTypeName.INT64).id(SNAPSHOT_ID).named("snap")),
                mapOf(listOf("file_path") to VARCHAR, listOf("pos") to BIGINT, listOf("snap") to BIGINT),
                listOf(VARCHAR, BIGINT, BIGINT), emptyList()),
            "repeated-row-id" to writeCustomCase(fs, "repeated-row-id",
                MessageType("del", Types.repeated(PrimitiveTypeName.INT64).named("row_id")),
                mapOf(listOf("row_id") to BIGINT), listOf(BIGINT), emptyList()),
            "json-file-path" to writeCustomCase(fs, "json-file-path",
                MessageType("del",
                    Types.optional(PrimitiveTypeName.BINARY).`as`(LogicalTypeAnnotation.jsonType()).named("file_path"),
                    Types.optional(PrimitiveTypeName.INT64).named("pos")),
                mapOf(listOf("file_path") to VARCHAR, listOf("pos") to BIGINT), listOf(VARCHAR, BIGINT), emptyList()))

        for ((name, path) in paths) {
            assertDeleteEntriesReject(fs, path, name)
        }

        val emptySchema = MessageType("empty", emptyList())
        assertThatThrownBy {
            DucklakeDeleteFileReader.resolveDeleteSchema(getColumnIO(emptySchema, emptySchema), "memory:///empty.parquet")
        }.isInstanceOf(TrinoException::class.java)
    }

    @Test
    fun rejectsNullPositionsAndNullSnapshotsAcrossAllDeleteReaders() {
        val fs = MemoryFileSystem()
        val twoColNull = writeCase(fs, "null-pos-2col", listOf(Col("file_path", VARCHAR), Col("pos", BIGINT)),
            listOf(listOf("d", 1L), listOf("d", null)))
        val rowIdNull = writeCase(fs, "null-row-id", listOf(Col("row_id", BIGINT)), listOf(listOf(100L), listOf(null)))
        for (path in listOf(twoColNull, rowIdNull)) {
            assertThatThrownBy { DucklakeDeleteFileReader.readPositions(fs, path, 0, options, stats) }
                .`as`(path).hasCauseInstanceOf(TrinoException::class.java)
            assertThatThrownBy { DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, path, 0, 10L, options, stats) }
                .`as`(path).hasCauseInstanceOf(TrinoException::class.java)
        }

        val specCols = listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID), Col(SNAP_COL, BIGINT, SNAPSHOT_ID))
        val nullSnap3Col = writeCase(fs, "null-snap-3col", specCols, listOf(listOf("d", 1L, 3L), listOf("d", 2L, null)))
        val nullPos3Col = writeCase(fs, "null-pos-3col", specCols, listOf(listOf("d", 1L, 3L), listOf("d", null, 99L)))
        for (path in listOf(nullSnap3Col, nullPos3Col)) {
            assertDeleteEntriesReject(fs, path, path)
        }
    }

    @Test
    fun dataFileOriginSnapshotResolvesByFieldIdLegacyShapeAndRejectsNullOrMalformedMarkers() {
        val fs = MemoryFileSystem()

        val renamedWithCollision = writeCase(fs, "data-renamed-origin",
            listOf(Col("id", BIGINT, 1), Col(SNAP_COL, BIGINT, 3), Col("origin_snap", BIGINT, SNAPSHOT_ID), Col("lineage_id", BIGINT, ROW_ID)),
            listOf(listOf(10L, 999L, 2L, 100L), listOf(20L, 999L, 5L, 101L), listOf(30L, 999L, 7L, 102L)))
        assertThat(DucklakeDeleteFileReader.readSnapshotDropPositions(fs, renamedWithCollision, 0, 5L, options, stats).toSet())
            .containsExactly(2L)
        assertThat(DucklakeDeleteFileReader.readInternalSnapshotIds(fs, renamedWithCollision, 0, options, stats))
            .containsExactly(2L, 5L, 7L)
        assertThat(DucklakeDeleteFileReader.readInternalRowIds(fs, renamedWithCollision, 0, options, stats))
            .containsExactly(100L, 101L, 102L)
        val info = DucklakeDeleteFileReader.readDataFileInfo(fs, renamedWithCollision, 0, options, stats) {}
        assertThat(info.origins).containsExactly(2L, 5L, 7L)
        assertThat(info.lineage).containsExactly(100L, 101L, 102L)

        val userNamedOnly = writeCase(fs, "data-user-named-origin",
            listOf(Col("id", BIGINT, 1), Col(SNAP_COL, BIGINT, 3)), listOf(listOf(10L, 999L)))
        assertThat(DucklakeDeleteFileReader.readInternalSnapshotIdsIfPresent(fs, userNamedOnly, 0, options, stats)).isNull()
        assertThat(DucklakeDeleteFileReader.readDataFileInfo(fs, userNamedOnly, 0, options, stats) {}.origins).isNull()
        assertThatThrownBy { DucklakeDeleteFileReader.readSnapshotDropPositions(fs, userNamedOnly, 0, 5L, options, stats) }
            .isInstanceOf(TrinoException::class.java)
            .hasMessageContaining("Partial data file is missing its $SNAP_COL")

        val legacyUnannotated = writeCase(fs, "data-legacy-unannotated-origin",
            listOf(Col("id", BIGINT, 1), Col(SNAP_COL, BIGINT)), listOf(listOf(10L, 1L), listOf(20L, 6L)))
        assertThat(DucklakeDeleteFileReader.readSnapshotDropPositions(fs, legacyUnannotated, 0, 5L, options, stats).toSet())
            .containsExactly(1L)
        assertThat(DucklakeDeleteFileReader.readInternalSnapshotIdsIfPresent(fs, legacyUnannotated, 0, options, stats))
            .containsExactly(1L, 6L)

        val badOrigins = listOf(
            writeCase(fs, "data-null-origin", listOf(Col("id", BIGINT, 1), Col("origin_snap", BIGINT, SNAPSHOT_ID)),
                listOf(listOf(10L, 2L), listOf(20L, null), listOf(30L, 8L))),
            writeCase(fs, "data-dup-snap-id", listOf(Col("s1", BIGINT, SNAPSHOT_ID), Col("s2", BIGINT, SNAPSHOT_ID)),
                listOf(listOf(1L, 2L))),
            writeCase(fs, "data-int32-snap-id", listOf(Col("s1", INTEGER, SNAPSHOT_ID)), listOf(listOf(1))),
            writeCase(fs, "data-legacy-int32-snap", listOf(Col(SNAP_COL, INTEGER)), listOf(listOf(1))))
        for (path in badOrigins) {
            assertThatThrownBy { DucklakeDeleteFileReader.readSnapshotDropPositions(fs, path, 0, 5L, options, stats) }
                .`as`(path).isInstanceOf(TrinoException::class.java)
            assertThatThrownBy { DucklakeDeleteFileReader.readInternalSnapshotIdsIfPresent(fs, path, 0, options, stats) }
                .`as`(path).isInstanceOf(TrinoException::class.java)
            assertThatThrownBy { DucklakeDeleteFileReader.readDataFileInfo(fs, path, 0, options, stats) {} }
                .`as`(path).isInstanceOf(TrinoException::class.java)
        }

        val badLineage = listOf(
            writeCase(fs, "data-dup-row-id", listOf(Col("r1", BIGINT, ROW_ID), Col("r2", BIGINT, ROW_ID)), listOf(listOf(1L, 2L))),
            writeCase(fs, "data-int32-row-id", listOf(Col("r1", INTEGER, ROW_ID)), listOf(listOf(1))))
        for (path in badLineage) {
            assertThatThrownBy { DucklakeDeleteFileReader.readInternalRowIds(fs, path, 0, options, stats) }
                .`as`(path).hasCauseInstanceOf(TrinoException::class.java)
            assertThatThrownBy { DucklakeDeleteFileReader.readDataFileInfo(fs, path, 0, options, stats) {} }
                .`as`(path).isInstanceOf(TrinoException::class.java)
        }
    }

    @Test
    fun positionAndSnapshotBoundsAcceptExtremesAndRejectNegativeValues() {
        val fs = MemoryFileSystem()
        val aboveIntMax = Int.MAX_VALUE.toLong() + 1L
        val specCols = listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID), Col(SNAP_COL, BIGINT, SNAPSHOT_ID))

        val valid3Col = writeCase(fs, "bounds-valid-3col", specCols,
            listOf(listOf("d", 0L, 0L), listOf("d", aboveIntMax, 10L), listOf("d", Long.MAX_VALUE, Long.MAX_VALUE)))
        assertThat(DucklakeDeleteFileReader.readPositions(fs, valid3Col, 0, options, stats).values.toSet())
            .containsExactlyInAnyOrder(0L, aboveIntMax, Long.MAX_VALUE)
        assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, valid3Col, 0, 0L, options, stats).values.toSet())
            .containsExactly(0L)
        assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, valid3Col, 0, 10L, options, stats).values.toSet())
            .containsExactlyInAnyOrder(0L, aboveIntMax)
        assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, valid3Col, 0, Long.MAX_VALUE, options, stats).values.toSet())
            .containsExactlyInAnyOrder(0L, aboveIntMax, Long.MAX_VALUE)
        assertThat(DucklakeDeleteFileReader.readPositionsWithSnapshots(fs, valid3Col, 0, options, stats))
            .isEqualTo(mapOf(0L to 0L, aboveIntMax to 10L, Long.MAX_VALUE to Long.MAX_VALUE))

        val validLegacy = writeCase(fs, "bounds-valid-row-id", listOf(Col("row_id", BIGINT)),
            listOf(listOf(0L), listOf(aboveIntMax), listOf(Long.MAX_VALUE)))
        val legacy = DucklakeDeleteFileReader.readPositions(fs, validLegacy, 0, options, stats)
        assertThat(legacy.global).isTrue()
        assertThat(legacy.values.toSet()).containsExactlyInAnyOrder(0L, aboveIntMax, Long.MAX_VALUE)

        val validOrigin = writeCase(fs, "bounds-valid-origin", listOf(Col("s", BIGINT, SNAPSHOT_ID)),
            listOf(listOf(0L), listOf(5L), listOf(6L), listOf(Long.MAX_VALUE)))
        assertThat(DucklakeDeleteFileReader.readSnapshotDropPositions(fs, validOrigin, 0, 5L, options, stats).toSet())
            .containsExactlyInAnyOrder(2L, 3L)
        assertThat(DucklakeDeleteFileReader.readSnapshotDropPositions(fs, validOrigin, 0, 0L, options, stats).toSet())
            .containsExactlyInAnyOrder(1L, 2L, 3L)
        assertThat(DucklakeDeleteFileReader.readSnapshotDropPositions(fs, validOrigin, 0, Long.MAX_VALUE, options, stats).toSet())
            .isEmpty()

        for (path in listOf(
            writeCase(fs, "bounds-neg-pos-2col", listOf(Col("file_path", VARCHAR), Col("pos", BIGINT)), listOf(listOf("d", -1L))),
            writeCase(fs, "bounds-min-row-id", listOf(Col("row_id", BIGINT)), listOf(listOf(Long.MIN_VALUE))))) {
            assertThatThrownBy { DucklakeDeleteFileReader.readPositions(fs, path, 0, options, stats) }
                .`as`(path).hasCauseInstanceOf(TrinoException::class.java)
            assertThatThrownBy { DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(fs, path, 0, 10L, options, stats) }
                .`as`(path).hasCauseInstanceOf(TrinoException::class.java)
        }

        for (path in listOf(
            writeCase(fs, "bounds-neg-snap-3col", specCols, listOf(listOf("d", 1L, -1L))),
            writeCase(fs, "bounds-neg-pos-3col", specCols, listOf(listOf("d", -1L, 100L))))) {
            assertDeleteEntriesReject(fs, path, path)
        }

        val negOrigin = writeCase(fs, "bounds-neg-origin", listOf(Col("s", BIGINT, SNAPSHOT_ID)), listOf(listOf(-1L)))
        assertThatThrownBy { DucklakeDeleteFileReader.readSnapshotDropPositions(fs, negOrigin, 0, 5L, options, stats) }
            .isInstanceOf(TrinoException::class.java)
        assertThatThrownBy { DucklakeDeleteFileReader.readInternalSnapshotIdsIfPresent(fs, negOrigin, 0, options, stats) }
            .isInstanceOf(TrinoException::class.java)
        assertThatThrownBy { DucklakeDeleteFileReader.readDataFileInfo(fs, negOrigin, 0, options, stats) {} }
            .isInstanceOf(TrinoException::class.java)

        val negLineage = writeCase(fs, "bounds-neg-lineage", listOf(Col("r", BIGINT, ROW_ID)), listOf(listOf(-1L)))
        assertThatThrownBy { DucklakeDeleteFileReader.readInternalRowIds(fs, negLineage, 0, options, stats) }
            .hasCauseInstanceOf(TrinoException::class.java)
        assertThatThrownBy { DucklakeDeleteFileReader.readDataFileInfo(fs, negLineage, 0, options, stats) {} }
            .isInstanceOf(TrinoException::class.java)
    }

    @Test
    fun splitDeleteFilterNeverResurrectsOrDeletesWrongRowsAndAppliesValidControls() {
        val fs = MemoryFileSystem()
        val filter = DucklakeSplitDeleteFilter(options, stats)
        fun dataSource() = FixedPageSource(listOf(Page(bigintBlock(10L, 20L, 30L, 40L, 50L))))

        val extraIntDelete = writeCase(fs, "split-extra-int-delete",
            listOf(Col("extra", INTEGER), Col("file_path", VARCHAR), Col("pos", BIGINT)),
            listOf(listOf(0, "memory:///data.parquet", 2L)))
        assertThatThrownBy {
            filter.apply(fs, split("memory:///data.parquet", listOf(extraIntDelete), rowIdStart = 100L), dataSource())
        }.hasCauseInstanceOf(TrinoException::class.java)

        val nullSnapDelete = writeCase(fs, "split-null-snap-delete",
            listOf(Col("file_path", VARCHAR, FILE_PATH_ID), Col("pos", BIGINT, POSITION_ID), Col(SNAP_COL, BIGINT, SNAPSHOT_ID)),
            listOf(listOf("memory:///data.parquet", 1L, null)))
        assertThatThrownBy {
            filter.apply(fs, split("memory:///data.parquet", listOf(nullSnapDelete),
                deleteSnapshots = mapOf(nullSnapDelete to 5L)), dataSource())
        }.hasCauseInstanceOf(TrinoException::class.java)

        val nullOriginData = writeCase(fs, "split-null-origin-data",
            listOf(Col("val", BIGINT, 1), Col("origin_snap", BIGINT, SNAPSHOT_ID)),
            listOf(listOf(10L, 2L), listOf(20L, null), listOf(30L, 8L), listOf(40L, 3L), listOf(50L, 9L)))
        assertThatThrownBy {
            filter.apply(fs, split(nullOriginData, emptyList(), snapshotFilterMax = 5L), dataSource())
        }.isInstanceOf(TrinoException::class.java)

        val validPartialData = writeCase(fs, "split-valid-partial-data",
            listOf(Col("val", BIGINT, 1), Col("origin_snap", BIGINT, SNAPSHOT_ID)),
            listOf(listOf(10L, 2L), listOf(20L, 4L), listOf(30L, 5L), listOf(40L, 6L), listOf(50L, 8L)))
        val valid3ColDelete = writeCase(fs, "split-valid-3col-delete",
            listOf(Col("snap", BIGINT, SNAPSHOT_ID), Col("p", BIGINT, POSITION_ID), Col("f", VARCHAR, FILE_PATH_ID)),
            listOf(listOf(4L, 0L, validPartialData), listOf(7L, 1L, validPartialData)))
        val filtered = filter.apply(
            fs,
            split(validPartialData, listOf(valid3ColDelete), deleteSnapshots = mapOf(valid3ColDelete to 5L), snapshotFilterMax = 5L),
            dataSource())
        assertThat(drainBigint(filtered)).containsExactly(20L, 30L)

        val legacyRowIdDelete = writeCase(fs, "split-valid-legacy-row-id", listOf(Col("row_id", BIGINT)), listOf(listOf(4L)))
        val legacyFiltered = filter.apply(
            fs, split("memory:///data.parquet", listOf(legacyRowIdDelete), rowIdStart = 2L), dataSource())
        assertThat(drainBigint(legacyFiltered)).containsExactly(10L, 20L, 40L, 50L)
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

    private fun split(
        dataFilePath: String,
        deleteFilePaths: List<String>,
        deleteSnapshots: Map<String, Long> = emptyMap(),
        snapshotFilterMax: Long? = null,
        rowIdStart: Long = 0L,
    ): DucklakeSplit = DucklakeSplit(
        dataFilePath = dataFilePath,
        deleteFilePaths = deleteFilePaths,
        rowIdStart = rowIdStart,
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
        snapshotFilterMax = snapshotFilterMax,
        deleteFileSnapshotFilters = deleteSnapshots,
        dataFileId = 1L)

    private fun bigintBlock(vararg values: Long): Block {
        val builder = BIGINT.createBlockBuilder(null, values.size)
        for (value in values) BIGINT.writeLong(builder, value)
        return builder.build()
    }

    private fun drainBigint(source: ConnectorPageSource): List<Long> {
        val values = mutableListOf<Long>()
        DucklakePageSourceDrains.drain(source) { page ->
            val block = page.getBlock(0)
            for (i in 0 until block.positionCount) {
                values.add(BIGINT.getLong(block, i))
            }
        }
        return values
    }

    companion object {
        private const val FILE_PATH_ID = DucklakeDeleteFileReader.FILE_PATH_PARQUET_FIELD_ID
        private const val POSITION_ID = DucklakeDeleteFileReader.POSITION_PARQUET_FIELD_ID
        private const val SNAPSHOT_ID = DucklakeDeleteFileReader.SNAPSHOT_ID_PARQUET_FIELD_ID
        private const val ROW_ID = DucklakeDeleteFileReader.ROW_ID_PARQUET_FIELD_ID
        private const val SNAP_COL = DucklakeDeleteFileReader.INTERNAL_SNAPSHOT_ID_COLUMN
    }
}
