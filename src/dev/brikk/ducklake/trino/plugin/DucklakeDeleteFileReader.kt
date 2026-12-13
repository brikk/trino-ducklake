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

import dev.brikk.ducklake.trino.plugin.DucklakeReadSupport.toLocation
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.TrinoInputFile
import io.trino.memory.context.AggregatedMemoryContext
import io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext
import io.trino.parquet.Column
import io.trino.parquet.Field
import io.trino.parquet.ParquetDataSource
import io.trino.parquet.ParquetDataSourceId
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.ParquetTypeUtils.getColumnIO
import io.trino.parquet.ParquetTypeUtils.getDescriptors
import io.trino.parquet.metadata.ParquetMetadata
import io.trino.parquet.predicate.PredicateUtils.buildPredicate
import io.trino.parquet.predicate.PredicateUtils.getFilteredRowGroups
import io.trino.parquet.reader.MetadataReader
import io.trino.parquet.reader.ParquetReader
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetPageSource
import io.trino.plugin.hive.parquet.ParquetPageSourceFactory.createDataSource
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.TrinoException
import io.trino.spi.block.Block
import io.trino.spi.connector.ConnectorPageSource
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.BigintType.BIGINT
import org.apache.parquet.ParquetRuntimeException
import org.apache.parquet.column.ColumnDescriptor
import org.apache.parquet.io.ColumnIO
import org.apache.parquet.io.MessageColumnIO
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition
import org.joda.time.DateTimeZone.UTC
import java.io.IOException
import java.util.Optional
import java.util.OptionalLong

/**
 * Reads positional rows from a DuckLake delete parquet file. Two producer schemas exist,
 * and the value vocabulary follows from which one a file carries:
 *
 *  - DuckLake-spec files — what the DuckDB extension AND this connector's merge sink write —
 *    carry `(file_path, pos)` (with optional `_ducklake_internal_snapshot_id`), whose INT64 `pos`
 *    column holds FILE-LOCAL row offsets;
 *  - Legacy Trino files carry a single
 *    [TRINO_ROW_ID_COLUMN] (`row_id`) INT64 column holding GLOBAL row ids
 *    (`rowIdStart + file position`). DuckDB rejects this shape, which is why the sink no
 *    longer writes it; the reader keeps accepting it for tables deleted by older builds.
 *
 * The reader reports which vocabulary applies via [DeletePositions.global] so callers match
 * each value under exactly one interpretation. Checking both per row phantom-deletes rows
 * whenever a data file's `rowIdStart < recordCount`, because global ids
 * then numerically alias local offsets of the same file.
 *
 * Centralized so both the read path (apply-deletes during scan) and the write
 * path (merge sink unioning prior positions into a superseding file) call the same
 * code. If the two paths drift,
 * the union could mis-interpret values and either lose or re-introduce deletions.
 */
object DucklakeDeleteFileReader {
    /** Column name of LEGACY Trino delete files; marks a file as global-row-id valued. */
    const val TRINO_ROW_ID_COLUMN: String = "row_id"

    /** DuckLake-spec delete file columns (what upstream's writer and reader use). */
    const val SPEC_FILE_PATH_COLUMN: String = "file_path"
    const val SPEC_POSITION_COLUMN: String = "pos"

    /**
     * Physical per-row column DuckLake writes into a cross-snapshot compacted ("partial") data
     * file: each row's origin snapshot id. A read at snapshot S keeps only rows whose value <= S.
     */
    const val INTERNAL_SNAPSHOT_ID_COLUMN: String = "_ducklake_internal_snapshot_id"

    /** Iceberg / DuckLake reserved parquet field-ids for delete file columns. */
    const val FILE_PATH_PARQUET_FIELD_ID: Int = 2_147_483_546
    const val POSITION_PARQUET_FIELD_ID: Int = 2_147_483_545
    private const val LEGACY_FLUSH_FILE_PATH_PARQUET_FIELD_ID: Int = 2_147_483_646
    private const val LEGACY_FLUSH_POSITION_PARQUET_FIELD_ID: Int = 2_147_483_645

    /**
     * Iceberg / DuckLake reserved parquet field-id for the row-lineage column. Files written by
     * UPDATE / compaction embed a column tagged with this field-id (typically named
     * `_ducklake_internal_row_id`) holding each row's ORIGINAL rowid, so lineage survives file
     * rewrites. Matches DuckDB's `MultiFileReader::ROW_ID_FIELD_ID` and datafusion-ducklake's
     * `ROW_ID_PARQUET_FIELD_ID`.
     */
    const val ROW_ID_PARQUET_FIELD_ID: Int = 2_147_483_540
    const val SNAPSHOT_ID_PARQUET_FIELD_ID: Int = 2_147_483_539

    /**
     * Validated values of one delete file, unordered and dedup'd, plus their vocabulary:
     * [global] = true for global row ids (`row_id` schema), false for file-local offsets
     * (DuckLake-spec `pos` schema).
     */
    data class DeletePositions(val values: DucklakeLongSet, val global: Boolean)

    private enum class DeleteColumnRole {
        FILE_PATH,
        POS,
        SNAPSHOT_ID,
        LEGACY_ROW_ID,
    }

    internal sealed interface DeleteFileSchema {
        data class Spec(val posColumn: Column, val snapshotColumn: Column?) : DeleteFileSchema
        data class LegacyRowId(val rowIdColumn: Column) : DeleteFileSchema
    }

    /**
     * Reads all positions from a single parquet delete file. The returned set
     * is unordered and deduplicated, including overlapping tombstones.
     */
    @Throws(IOException::class)
    fun readPositions(
            fileSystem: TrinoFileSystem,
            deleteFilePath: String,
            footerSizeHint: Long,
            parquetReaderOptions: ParquetReaderOptions,
            stats: FileFormatDataSourceStats): DeletePositions =
        readDeletePositions(fileSystem, deleteFilePath, footerSizeHint, null, parquetReaderOptions, stats)

    class DataFileInfo(val metadata: ParquetMetadata, val lineage: LongArray?, val origins: LongArray?) {
        fun getRetainedSizeInBytes(): Long {
            val output = com.google.common.io.CountingOutputStream(java.io.OutputStream.nullOutputStream())
            org.apache.parquet.format.Util.writeFileMetaData(metadata.parquetMetadata, output)
            // Thrift/schema objects expand on heap; reserve headers in addition to encoded bytes.
            return 1024L + output.count * 8 + metadata.blocks.sumOf { 1024L * it.columns.size } +
                    8L * ((lineage?.size ?: 0).toLong() + (origins?.size ?: 0))
        }
    }

    /** Reads the footer and both identity columns together; absent fields remain absent. */
    fun readDataFileInfo(
            fileSystem: TrinoFileSystem, path: String, footerSize: Long,
            options: ParquetReaderOptions, stats: FileFormatDataSourceStats,
            checkRows: (Long) -> Unit): DataFileInfo {
        val input = fileSystem.newInputFile(toLocation(path))
        return readFile(input, footerSize, options, stats, preserveTrino = true) { source, memory ->
            val metadata = MetadataReader.readFooter(source, options, Optional.empty(), Optional.empty())
            val rows = metadata.blocks.fold(0L) { n, block -> Math.addExact(n, block.rowCount) }
            checkRows(rows)
            val schema = metadata.fileMetaData.schema
            val columnIO = getColumnIO(schema, schema)
            val lineage = resolveInternalRowIdColumn(columnIO, path)
            val origins = resolveInternalSnapshotColumn(columnIO, path)
            val columns = listOfNotNull(lineage, origins)
            if (columns.isEmpty()) {
                return@readFile DataFileInfo(metadata, null, null)
            }
            val reader = createParquetReaderForColumns(source, input.length(), metadata, columns, memory, options)
            val arrays = collectInternalColumns(ParquetPageSource(reader), columns, rows, path)
            DataFileInfo(metadata, if (lineage == null) null else arrays[0], if (origins == null) null else arrays.last())
        }
    }

    internal fun collectInternalColumns(pages: ConnectorPageSource, columns: List<Column>, rows: Long, path: String): List<LongArray> {
        val arrays = List(columns.size) { LongArray(Math.toIntExact(rows)) }
        var position = 0
        DucklakePageSourceDrains.drain(pages) { page ->
            for (channel in columns.indices) {
                copyInternalValues(page.getBlock(channel), arrays[channel], position, columns[channel].name, path)
            }
            position += page.positionCount
        }
        check(position.toLong() == rows) { "Embedded DuckLake column row count differs from footer: $path" }
        return arrays
    }

    private fun copyInternalValues(block: Block, target: LongArray, start: Int, column: String, path: String) {
        for (i in 0 until block.positionCount) {
            if (block.isNull(i)) throw TrinoException(GENERIC_INTERNAL_ERROR,
                    "Embedded DuckLake $column column contains NULL: $path")
            val value = BIGINT.getLong(block, i)
            if (value < 0) throw TrinoException(GENERIC_INTERNAL_ERROR,
                    "Embedded DuckLake $column column contains negative value ($value): $path")
            target[start + i] = value
        }
    }

    /**
     * Reads the embedded row-lineage column (parquet field-id [ROW_ID_PARQUET_FIELD_ID]) of a data
     * file, returning each row's ORIGINAL rowid in file order (index = file-local position), or
     * null when the file does not carry it (fresh-INSERT files — the caller then uses
     * `row_id_start + position`). Used by the change feed so UPDATE/compaction-preserved rowids
     * pair into update pre/post-image instead of surfacing as delete+insert.
     */
    @Throws(IOException::class)
    @JvmOverloads
    fun readInternalRowIds(
            fileSystem: TrinoFileSystem,
            dataFilePath: String,
            footerSizeHint: Long,
            parquetReaderOptions: ParquetReaderOptions,
            stats: FileFormatDataSourceStats,
            checkRows: (Long) -> Unit = {}): LongArray? {
        val inputFile = fileSystem.newInputFile(toLocation(dataFilePath))
        return readFile(inputFile, footerSizeHint, parquetReaderOptions, stats) { dataSource, memoryContext ->
            val parquetMetadata = MetadataReader.readFooter(dataSource, parquetReaderOptions, Optional.empty(), Optional.empty())
            checkRows(parquetMetadata.blocks.fold(0L) { n, block -> Math.addExact(n, block.rowCount) })
            val schema: MessageType = parquetMetadata.fileMetaData.schema
            val messageColumnIO = getColumnIO(schema, schema)
            val lineageColumn = resolveInternalRowIdColumn(messageColumnIO, dataFilePath)
                    ?: return@readFile null
            val parquetReader = createParquetReader(
                    dataSource, inputFile.length(), parquetMetadata,
                    lineageColumn, memoryContext, parquetReaderOptions)
            collectRowIdsInOrder(
                    ParquetPageSource(parquetReader),
                    "Embedded DuckLake row-ID column contains NULL: $dataFilePath",
                    "Embedded DuckLake row-ID column contains negative value: $dataFilePath")
        }
    }

    /** A present lineage/snapshot column is authoritative; malformed values must not become positional IDs. */
    internal fun collectRowIdsInOrder(
            pageSource: ConnectorPageSource,
            nullMessage: String,
            negativeMessage: String = "Embedded DuckLake column contains negative value"): LongArray {
        val values = ArrayList<Long>()
        DucklakePageSourceDrains.drain(pageSource) { page ->
            val block = page.getBlock(0)
            for (i in 0 until block.positionCount) {
                if (block.isNull(i)) {
                    throw TrinoException(GENERIC_INTERNAL_ERROR, nullMessage)
                }
                val value = BIGINT.getLong(block, i)
                if (value < 0) {
                    throw TrinoException(GENERIC_INTERNAL_ERROR, "$negativeMessage ($value)")
                }
                values.add(value)
            }
        }
        return values.toLongArray()
    }

    /**
     * Reads the `_ducklake_internal_snapshot_id` column of a cross-snapshot compacted ("partial")
     * DATA file and returns the FILE-LOCAL row positions whose origin snapshot id exceeds
     * [snapshotFilterMax] — i.e. rows written by a snapshot NEWER than the read, which a
     * time-travel read at that snapshot must drop. Positions are physical row indices in file
     * order, matching the file-local-offset vocabulary [DeleteRowFilterTransform] applies.
     *
     * This is invoked ONLY when the split carries a `snapshotFilterMax` (from the catalog's
     * `partial_max`), i.e. the file is KNOWN to hold rows newer than the read — so the marker
     * column MUST be present. If it is absent we THROW rather than return an empty set: an empty
     * set would silently include every newer row in the historical read (fail-open). The normal
     * DuckDB partial-file writer always emits the column, so a missing marker is a data/metadata
     * integrity failure, not a normal path.
     */
    @Throws(IOException::class)
    fun readSnapshotDropPositions(
            fileSystem: TrinoFileSystem,
            dataFilePath: String,
            footerSizeHint: Long,
            snapshotFilterMax: Long,
            parquetReaderOptions: ParquetReaderOptions,
            stats: FileFormatDataSourceStats): DucklakeLongSet {
        val inputFile = fileSystem.newInputFile(toLocation(dataFilePath))
        return readFile(inputFile, footerSizeHint, parquetReaderOptions, stats, preserveTrino = true) { dataSource, memoryContext ->
            val parquetMetadata = MetadataReader.readFooter(dataSource, parquetReaderOptions, Optional.empty(), Optional.empty())
            val schema = parquetMetadata.fileMetaData.schema
            val messageColumnIO = getColumnIO(schema, schema)
            val snapshotColumn = resolveInternalSnapshotColumn(messageColumnIO, dataFilePath)
                    ?: throw TrinoException(
                            GENERIC_INTERNAL_ERROR,
                            "Partial data file is missing its $INTERNAL_SNAPSHOT_ID_COLUMN column, which is " +
                                    "required to drop rows newer than the read snapshot ($snapshotFilterMax): $dataFilePath")
            val parquetReader = createParquetReader(
                    dataSource, inputFile.length(), parquetMetadata,
                    snapshotColumn, memoryContext, parquetReaderOptions)
            collectPositionsAbove(ParquetPageSource(parquetReader), snapshotFilterMax, dataFilePath)
        }
    }

    /**
     * Reads the `_ducklake_internal_snapshot_id` column of a cross-snapshot compacted ("partial")
     * DATA file, returning each row's ORIGIN snapshot id in file order (index = file-local
     * position). Used by the change feed to attribute each merged row's insert event to the
     * snapshot that actually produced it, rather than the merged file's `begin_snapshot` (which is
     * only the MIN across the merged rows).
     *
     * The marker column MUST be present. If it is absent we THROW rather than fall back to
     * `begin_snapshot` for every row: that fallback would silently mis-attribute (and mis-window)
     * every later-origin row — a fail-open the same way an empty drop-set would be in
     * [readSnapshotDropPositions]. A missing marker on a partial file is a data/metadata integrity
     * failure, not a normal path.
     */
    @Throws(IOException::class)
    fun readInternalSnapshotIds(
            fileSystem: TrinoFileSystem,
            dataFilePath: String,
            footerSizeHint: Long,
            parquetReaderOptions: ParquetReaderOptions,
            stats: FileFormatDataSourceStats): LongArray =
        readInternalSnapshotIdsIfPresent(fileSystem, dataFilePath, footerSizeHint, parquetReaderOptions, stats)
            ?: throw TrinoException(GENERIC_INTERNAL_ERROR,
                "Partial data file is missing its $INTERNAL_SNAPSHOT_ID_COLUMN column: $dataFilePath")

    /** Physical presence, not catalog partial_max, decides whether per-row origins exist. */
    @Throws(IOException::class)
    fun readInternalSnapshotIdsIfPresent(
            fileSystem: TrinoFileSystem,
            dataFilePath: String,
            footerSizeHint: Long,
            parquetReaderOptions: ParquetReaderOptions,
            stats: FileFormatDataSourceStats,
            checkRows: (Long) -> Unit = {}): LongArray? {
        val inputFile = fileSystem.newInputFile(toLocation(dataFilePath))
        return readFile(inputFile, footerSizeHint, parquetReaderOptions, stats, preserveTrino = true) { dataSource, memoryContext ->
            val parquetMetadata = MetadataReader.readFooter(dataSource, parquetReaderOptions, Optional.empty(), Optional.empty())
            checkRows(parquetMetadata.blocks.fold(0L) { n, block -> Math.addExact(n, block.rowCount) })
            val schema = parquetMetadata.fileMetaData.schema
            val messageColumnIO = getColumnIO(schema, schema)
            val snapshotColumn = resolveInternalSnapshotColumn(messageColumnIO, dataFilePath)
                    ?: return@readFile null
            val parquetReader = createParquetReader(
                    dataSource, inputFile.length(), parquetMetadata,
                    snapshotColumn, memoryContext, parquetReaderOptions)
            collectRowIdsInOrder(
                    ParquetPageSource(parquetReader),
                    "Partial data file has a null value in $INTERNAL_SNAPSHOT_ID_COLUMN: $dataFilePath",
                    "Partial data file has a negative value in $INTERNAL_SNAPSHOT_ID_COLUMN: $dataFilePath")
        }
    }

    /** File-local positions whose BIGINT origin snapshot strictly exceeds [threshold], in file order. */
    internal fun collectPositionsAbove(
            pageSource: ConnectorPageSource,
            threshold: Long,
            dataFilePath: String = ""): DucklakeLongSet {
        val positions = DucklakeLongSet()
        var base = 0L
        DucklakePageSourceDrains.drain(pageSource) { page ->
            val block = page.getBlock(0)
            for (i in 0 until block.positionCount) {
                if (block.isNull(i)) {
                    throw TrinoException(
                            GENERIC_INTERNAL_ERROR,
                            "Partial data file has a null value in $INTERNAL_SNAPSHOT_ID_COLUMN: $dataFilePath")
                }
                val snapshotId = BIGINT.getLong(block, i)
                if (snapshotId < 0) {
                    throw TrinoException(
                            GENERIC_INTERNAL_ERROR,
                            "Partial data file has a negative value ($snapshotId) in $INTERNAL_SNAPSHOT_ID_COLUMN: $dataFilePath")
                }
                if (snapshotId > threshold) {
                    positions.addLong(base + i)
                }
            }
            base += block.positionCount
        }
        return positions
    }

    /**
     * Reads a PARQUET delete file and applies its embedded deletion snapshots when present.
     * Upstream decides from the physical schema, not catalog `partial_max`: a 3-column file keeps
     * positions whose `_ducklake_internal_snapshot_id <= snapshotFilterMax`; a legacy 2-column
     * `(file_path, pos)` file has no marker and returns the full union. `file_path` is ignored (the
     * catalog row already scopes the file to one data file). Legacy `row_id` files retain their global vocabulary.
     */
    @Throws(IOException::class)
    fun readPositionsWithSnapshotFilter(
            fileSystem: TrinoFileSystem,
            deleteFilePath: String,
            footerSizeHint: Long,
            snapshotFilterMax: Long,
            parquetReaderOptions: ParquetReaderOptions,
            stats: FileFormatDataSourceStats): DeletePositions =
        readDeletePositions(fileSystem, deleteFilePath, footerSizeHint, snapshotFilterMax, parquetReaderOptions, stats)

    private fun readDeletePositions(
            fileSystem: TrinoFileSystem,
            deleteFilePath: String,
            footerSizeHint: Long,
            snapshotFilterMax: Long?,
            parquetReaderOptions: ParquetReaderOptions,
            stats: FileFormatDataSourceStats): DeletePositions {
        val inputFile = fileSystem.newInputFile(toLocation(deleteFilePath))
        return readFile(inputFile, footerSizeHint, parquetReaderOptions, stats) { dataSource, memoryContext ->
            val parquetMetadata = MetadataReader.readFooter(dataSource, parquetReaderOptions, Optional.empty(), Optional.empty())
            val schema: MessageType = parquetMetadata.fileMetaData.schema
            val messageColumnIO = getColumnIO(schema, schema)
            when (val deleteSchema = resolveDeleteSchema(messageColumnIO, deleteFilePath)) {
                is DeleteFileSchema.LegacyRowId -> {
                    val parquetReader = createParquetReader(
                            dataSource, inputFile.length(), parquetMetadata,
                            deleteSchema.rowIdColumn, memoryContext, parquetReaderOptions)
                    DeletePositions(collectDeletePositions(ParquetPageSource(parquetReader), deleteFilePath), true)
                }
                is DeleteFileSchema.Spec -> {
                    val snapColumn = deleteSchema.snapshotColumn
                    if (snapColumn == null) {
                        val parquetReader = createParquetReader(
                                dataSource, inputFile.length(), parquetMetadata,
                                deleteSchema.posColumn, memoryContext, parquetReaderOptions)
                        DeletePositions(collectDeletePositions(ParquetPageSource(parquetReader), deleteFilePath), false)
                    }
                    else {
                        val parquetReader = createParquetReaderForColumns(
                                dataSource, inputFile.length(), parquetMetadata,
                                listOf(deleteSchema.posColumn, snapColumn), memoryContext, parquetReaderOptions)
                        DeletePositions(
                                collectPositionsAtOrBelow(
                                        ParquetPageSource(parquetReader),
                                        snapshotFilterMax ?: Long.MAX_VALUE,
                                        deleteFilePath),
                                false)
                    }
                }
            }
        }
    }

    /**
     * Reads a consolidated ("partial") PARQUET delete file and returns, for each file-local
     * position, the deletion snapshot that recorded it (`pos` → `_ducklake_internal_snapshot_id`).
     * Used by the change feed to attribute each folded deletion to its OWN snapshot instead of the
     * delete file's `begin_snapshot` (the MIN across the folded deletions). The delete-side twin of
     * [readInternalSnapshotIds]; the marker column MUST be present — a missing one is a
     * data/metadata integrity failure and THROWS rather
     * than silently attributing every position to one snapshot.
     */
    @Throws(IOException::class)
    fun readPositionsWithSnapshots(
            fileSystem: TrinoFileSystem,
            deleteFilePath: String,
            footerSizeHint: Long,
            parquetReaderOptions: ParquetReaderOptions,
            stats: FileFormatDataSourceStats): Map<Long, Long> =
            readPositionsWithSnapshotsIfPresent(
                    fileSystem, deleteFilePath, footerSizeHint, parquetReaderOptions, stats)
                ?: throw TrinoException(
                        GENERIC_INTERNAL_ERROR,
                        "Delete file has no $INTERNAL_SNAPSHOT_ID_COLUMN column: $deleteFilePath")

    /**
     * Reads `pos -> deletion snapshot` when the physical Parquet file carries
     * `_ducklake_internal_snapshot_id`; returns null for an ordinary 1/2-column delete file.
     * Catalog `partial_max` is deliberately not consulted — upstream flush files can leave it NULL.
     */
    @Throws(IOException::class)
    fun readPositionsWithSnapshotsIfPresent(
            fileSystem: TrinoFileSystem,
            deleteFilePath: String,
            footerSizeHint: Long,
            parquetReaderOptions: ParquetReaderOptions,
            stats: FileFormatDataSourceStats): Map<Long, Long>? {
        val inputFile = fileSystem.newInputFile(toLocation(deleteFilePath))
        return readFile(inputFile, footerSizeHint, parquetReaderOptions, stats, preserveTrino = true) { dataSource, memoryContext ->
            val parquetMetadata = MetadataReader.readFooter(dataSource, parquetReaderOptions, Optional.empty(), Optional.empty())
            val schema: MessageType = parquetMetadata.fileMetaData.schema
            val messageColumnIO = getColumnIO(schema, schema)
            val deleteSchema = resolveDeleteSchema(messageColumnIO, deleteFilePath)
            val spec = deleteSchema as? DeleteFileSchema.Spec ?: return@readFile null
            val snapColumn = spec.snapshotColumn ?: return@readFile null
            val parquetReader = createParquetReaderForColumns(
                    dataSource, inputFile.length(), parquetMetadata,
                    listOf(spec.posColumn, snapColumn), memoryContext, parquetReaderOptions)
            collectPositionSnapshots(ParquetPageSource(parquetReader), deleteFilePath)
        }
    }

    /** Block 0 = `pos`, block 1 = snapshot id; returns pos → deletion snapshot (both non-null, non-negative). */
    internal fun collectPositionSnapshots(pageSource: ConnectorPageSource, deleteFilePath: String): Map<Long, Long> {
        val result = HashMap<Long, Long>()
        DucklakePageSourceDrains.drain(pageSource) { page ->
            val posBlock = page.getBlock(0)
            val snapBlock = page.getBlock(1)
            for (i in 0 until posBlock.positionCount) {
                if (posBlock.isNull(i) || snapBlock.isNull(i)) {
                    throw TrinoException(GENERIC_INTERNAL_ERROR,
                            "Partial delete file has a null pos/$INTERNAL_SNAPSHOT_ID_COLUMN value: $deleteFilePath")
                }
                // A position folded across snapshots keeps its earliest deletion snapshot (a row
                // is deleted once); MIN is defensive — consolidation writes each pos once.
                val pos = BIGINT.getLong(posBlock, i)
                val snap = BIGINT.getLong(snapBlock, i)
                if (pos < 0 || snap < 0) {
                    throw TrinoException(GENERIC_INTERNAL_ERROR,
                            "Partial delete file has a negative pos ($pos) or $INTERNAL_SNAPSHOT_ID_COLUMN ($snap): $deleteFilePath")
                }
                result.merge(pos, snap) { a, b -> minOf(a, b) }
            }
        }
        return result
    }

    /** Block 0 = `pos`, block 1 = snapshot id; validate every row and keep `pos` where snapshot id <= [threshold]. */
    internal fun collectPositionsAtOrBelow(
            pageSource: ConnectorPageSource,
            threshold: Long,
            deleteFilePath: String = ""): DucklakeLongSet {
        val positions = DucklakeLongSet()
        DucklakePageSourceDrains.drain(pageSource) { page ->
            val posBlock = page.getBlock(0)
            val snapBlock = page.getBlock(1)
            for (i in 0 until posBlock.positionCount) {
                if (posBlock.isNull(i) || snapBlock.isNull(i)) {
                    throw TrinoException(GENERIC_INTERNAL_ERROR,
                            "Partial delete file has a null pos/$INTERNAL_SNAPSHOT_ID_COLUMN value: $deleteFilePath")
                }
                val pos = BIGINT.getLong(posBlock, i)
                val snap = BIGINT.getLong(snapBlock, i)
                if (pos < 0 || snap < 0) {
                    throw TrinoException(GENERIC_INTERNAL_ERROR,
                            "Partial delete file has a negative pos ($pos) or $INTERNAL_SNAPSHOT_ID_COLUMN ($snap): $deleteFilePath")
                }
                if (snap <= threshold) {
                    positions.addLong(pos)
                }
            }
        }
        return positions
    }

    /** Drains a single BIGINT position/row_id column, failing loudly on NULL or negative values. */
    internal fun collectDeletePositions(pageSource: ConnectorPageSource, deleteFilePath: String = ""): DucklakeLongSet {
        val values = DucklakeLongSet()
        DucklakePageSourceDrains.drain(pageSource) { page ->
            val block = page.getBlock(0)
            for (position in 0 until block.positionCount) {
                if (block.isNull(position)) {
                    throw TrinoException(GENERIC_INTERNAL_ERROR, "Delete file contains NULL position: $deleteFilePath")
                }
                val value = BIGINT.getLong(block, position)
                if (value < 0) {
                    throw TrinoException(GENERIC_INTERNAL_ERROR, "Delete file contains negative position ($value): $deleteFilePath")
                }
                values.addLong(value)
            }
        }
        return values
    }

    /** Recognizes `(file_path, pos[, snapshot_id])` and legacy `(row_id)` explicitly; rejects unknown shapes. */
    internal fun resolveDeleteSchema(messageColumnIO: MessageColumnIO, deleteFilePath: String): DeleteFileSchema {
        val children = topLevelChildren(messageColumnIO)
        if (children.isEmpty()) {
            failMalformed("Delete file has no columns: $deleteFilePath")
        }
        val byRole = mutableMapOf<DeleteColumnRole, ColumnIO>()
        for (child in children) {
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
                    "Delete file must have schema ($SPEC_FILE_PATH_COLUMN, $SPEC_POSITION_COLUMN[, $INTERNAL_SNAPSHOT_ID_COLUMN]) " +
                            "or legacy ($TRINO_ROW_ID_COLUMN): $deleteFilePath")
        }
        if (!isStringColumn(filePathColumn)) {
            failMalformed("Delete file '$SPEC_FILE_PATH_COLUMN' column must be a scalar STRING column: $deleteFilePath")
        }
        val posColumn = constructBigintColumn(posColumnIO, "Delete file '$SPEC_POSITION_COLUMN' column", deleteFilePath)
        val snapshotColumn = byRole[DeleteColumnRole.SNAPSHOT_ID]?.let {
            constructBigintColumn(it, "Delete file '$INTERNAL_SNAPSHOT_ID_COLUMN' column", deleteFilePath)
        }
        return DeleteFileSchema.Spec(posColumn, snapshotColumn)
    }

    private fun failMalformed(message: String): Nothing = throw TrinoException(GENERIC_INTERNAL_ERROR, message)

    private fun classifyDeleteColumn(columnIO: ColumnIO, deleteFilePath: String): DeleteColumnRole {
        val fieldId = columnIO.type.id?.intValue()
        if (fieldId != null) {
            return when (fieldId) {
                FILE_PATH_PARQUET_FIELD_ID, LEGACY_FLUSH_FILE_PATH_PARQUET_FIELD_ID -> DeleteColumnRole.FILE_PATH
                POSITION_PARQUET_FIELD_ID, LEGACY_FLUSH_POSITION_PARQUET_FIELD_ID -> DeleteColumnRole.POS
                SNAPSHOT_ID_PARQUET_FIELD_ID -> DeleteColumnRole.SNAPSHOT_ID
                else -> throw TrinoException(
                        GENERIC_INTERNAL_ERROR,
                        "Unsupported delete file column '${columnIO.name}' with field ID $fieldId: $deleteFilePath")
            }
        }
        return when {
            columnIO.name.equals(SPEC_FILE_PATH_COLUMN, ignoreCase = true) -> DeleteColumnRole.FILE_PATH
            columnIO.name.equals(SPEC_POSITION_COLUMN, ignoreCase = true) -> DeleteColumnRole.POS
            columnIO.name.equals(INTERNAL_SNAPSHOT_ID_COLUMN, ignoreCase = true) -> DeleteColumnRole.SNAPSHOT_ID
            columnIO.name.equals(TRINO_ROW_ID_COLUMN, ignoreCase = true) -> DeleteColumnRole.LEGACY_ROW_ID
            else -> throw TrinoException(
                    GENERIC_INTERNAL_ERROR,
                    "Unsupported delete file column '${columnIO.name}': $deleteFilePath")
        }
    }

    private fun resolveInternalRowIdColumn(messageColumnIO: MessageColumnIO, dataFilePath: String): Column? {
        val matches = topLevelChildren(messageColumnIO)
                .filter { it.type.id?.intValue() == ROW_ID_PARQUET_FIELD_ID }
        if (matches.size > 1) {
            throw TrinoException(
                    GENERIC_INTERNAL_ERROR,
                    "Data file contains duplicate embedded row-ID field ID ($ROW_ID_PARQUET_FIELD_ID): $dataFilePath")
        }
        val column = matches.singleOrNull() ?: return null
        return constructBigintColumn(column, "Embedded DuckLake row-ID column", dataFilePath)
    }

    /** Resolves embedded origin snapshot marker by reserved field ID, or legacy un-annotated column name. */
    private fun resolveInternalSnapshotColumn(messageColumnIO: MessageColumnIO, dataFilePath: String): Column? {
        val byFieldId = topLevelChildren(messageColumnIO)
                .filter { it.type.id?.intValue() == SNAPSHOT_ID_PARQUET_FIELD_ID }
        if (byFieldId.size > 1) {
            throw TrinoException(
                    GENERIC_INTERNAL_ERROR,
                    "Data file contains duplicate embedded snapshot-ID field ID ($SNAPSHOT_ID_PARQUET_FIELD_ID): $dataFilePath")
        }
        val matchedById = byFieldId.singleOrNull()
        if (matchedById != null) {
            return constructBigintColumn(matchedById, "Embedded DuckLake $INTERNAL_SNAPSHOT_ID_COLUMN column", dataFilePath)
        }
        val legacyByName = topLevelChildren(messageColumnIO)
                .filter { it.type.id == null && it.name.equals(INTERNAL_SNAPSHOT_ID_COLUMN, ignoreCase = true) }
        if (legacyByName.size > 1) {
            throw TrinoException(
                    GENERIC_INTERNAL_ERROR,
                    "Data file contains duplicate $INTERNAL_SNAPSHOT_ID_COLUMN columns: $dataFilePath")
        }
        val matchedLegacy = legacyByName.singleOrNull() ?: return null
        return constructBigintColumn(matchedLegacy, "Embedded DuckLake $INTERNAL_SNAPSHOT_ID_COLUMN column", dataFilePath)
    }

    private fun topLevelChildren(messageColumnIO: MessageColumnIO): List<ColumnIO> =
        (0 until messageColumnIO.childrenCount).map { messageColumnIO.getChild(it) }

    private fun constructBigintColumn(columnIO: ColumnIO, description: String, path: String): Column {
        if (!isSignedInt64Column(columnIO)) {
            throw TrinoException(GENERIC_INTERNAL_ERROR, "$description must be a scalar signed INT64 column: $path")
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

    private fun <T> readFile(
            input: TrinoInputFile, footerSize: Long, options: ParquetReaderOptions, stats: FileFormatDataSourceStats,
            preserveTrino: Boolean = false, read: (ParquetDataSource, AggregatedMemoryContext) -> T): T {
        val memory = newSimpleAggregatedMemoryContext()
        val failure = try {
            try {
                createDataSource(input, OptionalLong.empty(), options, memory, stats).use { source ->
                    return read(FooterPrefetchingParquetDataSource.wrapIfHintUsable(source, footerSize, options.maxFooterReadSize.toBytes()), memory)
                }
            } finally {
                memory.close()
            }
        } catch (e: IOException) {
            e
        } catch (e: TrinoException) {
            if (preserveTrino) throw e
            e
        } catch (e: ParquetRuntimeException) {
            e
        } catch (e: IllegalArgumentException) {
            e
        } catch (e: IllegalStateException) {
            e
        } catch (e: ArithmeticException) {
            e
        }
        throw readFailure(input, failure)
    }

    private fun readFailure(input: TrinoInputFile, failure: Exception): RuntimeException =
        RuntimeException("Failed to read delete file: ${input.location()}", failure)

    private fun createParquetReader(
            dataSource: ParquetDataSource,
            fileLength: Long,
            parquetMetadata: ParquetMetadata,
            column: Column,
            memoryContext: AggregatedMemoryContext,
            parquetReaderOptions: ParquetReaderOptions): ParquetReader =
        createParquetReaderForColumns(dataSource, fileLength, parquetMetadata,
                listOf(column), memoryContext, parquetReaderOptions)

    private fun createParquetReaderForColumns(
            dataSource: ParquetDataSource,
            fileLength: Long,
            parquetMetadata: ParquetMetadata,
            columns: List<Column>,
            memoryContext: AggregatedMemoryContext,
            parquetReaderOptions: ParquetReaderOptions): ParquetReader {
        val fileMetadata = parquetMetadata.fileMetaData
        val fileSchema: MessageType = fileMetadata.schema
        val descriptorsByPath: Map<List<String>, ColumnDescriptor> = getDescriptors(fileSchema, fileSchema)
        val parquetTupleDomain: TupleDomain<ColumnDescriptor> = TupleDomain.all()
        val parquetPredicate = buildPredicate(fileSchema, parquetTupleDomain, descriptorsByPath, UTC)
        val rowGroups = getFilteredRowGroups(
                0,
                fileLength,
                dataSource,
                parquetMetadata,
                listOf(parquetTupleDomain),
                listOf(parquetPredicate),
                descriptorsByPath,
                UTC,
                Domain.DEFAULT_COMPACTION_THRESHOLD,
                parquetReaderOptions)

        val dataSourceId: ParquetDataSourceId = dataSource.id
        return ParquetReader(
                Optional.ofNullable(fileMetadata.createdBy),
                columns.toList(),
                false,
                rowGroups,
                dataSource,
                UTC,
                memoryContext,
                parquetReaderOptions,
                { exception -> handleParquetException(dataSourceId, exception) },
                Optional.empty(),
                Optional.empty(),
                Optional.empty())
    }

    private fun handleParquetException(dataSourceId: ParquetDataSourceId, exception: Exception): RuntimeException =
        exception as? TrinoException
            ?: TrinoException(
                GENERIC_INTERNAL_ERROR,
                "Error reading Parquet file: $dataSourceId",
                exception)
}
