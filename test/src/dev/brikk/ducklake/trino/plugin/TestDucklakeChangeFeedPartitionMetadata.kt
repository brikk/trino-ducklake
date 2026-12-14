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

import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeChangeFeedDeletion
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.DucklakePartitionField
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.airlift.slice.Slices
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystemFactory
import io.trino.filesystem.local.LocalFileSystem
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.testing.connector.TestingConnectorSession
import io.trino.type.InternalTypeManager
import org.apache.parquet.format.CompressionCodec.UNCOMPRESSED
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32
import org.apache.parquet.schema.Type.Repetition.OPTIONAL
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.util.Optional
import java.util.UUID
import java.util.function.Supplier

/**
 * Regressions for selected-ID partition spec and partition value loading in
 * [DucklakeFileReadMetadata] and [DucklakeChangeFeedPlanner]:
 *
 * - Retired full-file-deleted preimages written under a retired partition spec retain their
 *   identity partition column values (never degrading to NULL) when the Parquet body omits the
 *   partition column.
 * - Narrow CDC windows on large partitioned tables load ONLY selected file/spec IDs via
 *   `getPartitionSpecsByIds` and `getFilePartitionValuesByFileIds`, never calling snapshot-wide
 *   `getPartitionSpecs(tableId, snapshotId)` or `getFilePartitionValues(tableId, snapshotId)`.
 * - Bounded batching, missing-spec fail-closed, conflicting-value rejection, and budgets.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeChangeFeedPartitionMetadata : AbstractDucklakeIntegrationTest() {
    override fun isolatedCatalogName(): String = "cf-partition-metadata"

    private fun latestSnapshot(bareTable: String): Long =
            computeScalar("SELECT max(snapshot_id) FROM test_schema.\"$bareTable\$snapshots\"") as Long

    private fun openJdbcCatalog(): JdbcDucklakeCatalog {
        val server = DucklakeTestCatalogEnvironment.getServer()
        val databaseName = "ducklake_" + isolatedCatalogName().replace('-', '_')
        val dataPath = openCatalogConnection().use { conn ->
            conn.prepareStatement("SELECT value FROM ducklake_metadata WHERE key = 'data_path'").use { stmt ->
                stmt.executeQuery().use { rs ->
                    assertThat(rs.next()).isTrue()
                    rs.getString(1)
                }
            }
        }
        val config = DucklakeConfig()
                .setCatalogDatabaseUrl(server.getJdbcUrl(databaseName))
                .setCatalogDatabaseUser(server.getUser())
                .setCatalogDatabasePassword(server.getPassword())
                .setDataPath(dataPath)
        return JdbcDucklakeCatalog(config.toCatalogConfig())
    }

    @Test
    fun retiredDeletedFileUnderRetiredPartitionSpecPreservesIdentityPartitionValues() {
        val bare = "cf_retired_part_preimage"
        val table = "test_schema.$bare"
        var tempFile: Path? = null
        try {
            computeActual("CREATE TABLE $table (id INTEGER, region VARCHAR, alt VARCHAR) WITH (partitioned_by = ARRAY['region'])")
            val sCreate = latestSnapshot(bare)

            val tableId: Long
            val spec1Id: Long
            val altColId: Long
            openJdbcCatalog().use { catalog ->
                val tbl = requireNotNull(catalog.getTable("test_schema", bare, sCreate))
                tableId = tbl.tableId
                val cols = catalog.getTableColumns(tableId, sCreate)
                val idCol = cols.single { it.columnName == "id" }
                altColId = cols.single { it.columnName == "alt" }.columnId
                val spec1 = catalog.getPartitionSpecs(tableId, sCreate).single()
                spec1Id = spec1.partitionId

                // Write a Parquet file whose body contains ONLY (id, alt) — omitting identity partition column `region`.
                val dir = Files.createTempDirectory("ducklake-retired-part-")
                val parquetPath = dir.resolve("body_without_region.parquet")
                tempFile = parquetPath
                val fs = LocalFileSystem(dir)
                writeIdAndAltParquet(fs, Location.of("local:///body_without_region.parquet"), idCol.columnId.toInt(), altColId.toInt(), 1, "a1")
                val sizeBytes = Files.size(parquetPath)

                catalog.commitInsert(
                        tableId,
                        listOf(DucklakeWriteFragment(
                                parquetPath.toAbsolutePath().toString(),
                                false,
                                "parquet",
                                sizeBytes,
                                0L,
                                1L,
                                emptyList(),
                                mapOf(0 to "east"),
                                spec1Id,
                                null)))
            }
            val sInsert = latestSnapshot(bare)

            // Verify ordinary scan reads identity partition column `region = 'east'` before retirement.
            assertThat(computeActual("SELECT id, region, alt FROM $table ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(listOf(1, "east", "a1"))

            // Retire spec1 and activate spec2 (IDENTITY(alt)) at the next snapshot, then full-file-delete row 1
            // (retiring the data file at sDelete) and insert row 2 under spec2.
            computeActual("INSERT INTO $table VALUES (2, 'west', 'b2')")
            val sSwitch = latestSnapshot(bare)
            openCatalogConnection().use { conn ->
                val nextSpecId = spec1Id + 100L
                conn.prepareStatement(
                        "UPDATE ducklake_partition_info SET end_snapshot = ? WHERE table_id = ? AND partition_id = ?").use { stmt ->
                    stmt.setLong(1, sSwitch)
                    stmt.setLong(2, tableId)
                    stmt.setLong(3, spec1Id)
                    assertThat(stmt.executeUpdate()).isEqualTo(1)
                }
                conn.prepareStatement(
                        "INSERT INTO ducklake_partition_info (partition_id, table_id, begin_snapshot, end_snapshot) VALUES (?, ?, ?, NULL)").use { stmt ->
                    stmt.setLong(1, nextSpecId)
                    stmt.setLong(2, tableId)
                    stmt.setLong(3, sSwitch)
                    stmt.executeUpdate()
                }
                conn.prepareStatement(
                        "INSERT INTO ducklake_partition_column (partition_id, table_id, partition_key_index, column_id, transform) " +
                                "VALUES (?, ?, 0, ?, 'identity')").use { stmt ->
                    stmt.setLong(1, nextSpecId)
                    stmt.setLong(2, tableId)
                    stmt.setLong(3, altColId)
                    stmt.executeUpdate()
                }
            }

            computeActual("DELETE FROM $table WHERE id = 1")
            val sDelete = latestSnapshot(bare)

            // Both full-window and narrowed table_deletions must project region = 'east' (NOT NULL)
            // for retired row 1 using its own retired spec1 and by-ID partition values.
            for (range in listOf("$sInsert, $sDelete", "$sDelete, $sDelete")) {
                assertThat(computeActual(
                        "SELECT id, region, alt FROM TABLE(ducklake.system.table_deletions('test_schema', '$bare', $range)) ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(1, "east", "a1"))
            }

            assertThat(computeActual(
                    "SELECT change_type, id, region, alt FROM TABLE(ducklake.system.table_changes('test_schema', '$bare', $sInsert, $sDelete)) " +
                            "ORDER BY change_type, id")
                    .materializedRows.map { it.fields })
                    .containsExactly(
                            listOf("delete", 1, "east", "a1"),
                            listOf("insert", 1, "east", "a1"),
                            listOf("insert", 2, "west", "b2"))
        }
        finally {
            tryDropTable(table)
            tempFile?.let { file ->
                Files.deleteIfExists(file)
                Files.deleteIfExists(file.parent)
            }
        }
    }

    @Test
    fun retiredNullPartitionValueWithNonNullInitialDefaultProjectsNullInOrdinaryAndCdcScans() {
        val bare = "cf_retired_null_part_default"
        val table = "test_schema.$bare"
        val tempFiles = mutableListOf<Path>()
        try {
            computeActual("CREATE TABLE $table (id INTEGER, part_num INTEGER, alt VARCHAR) WITH (partitioned_by = ARRAY['part_num'])")
            val sCreate = latestSnapshot(bare)

            val tableId: Long
            val spec1Id: Long
            val partColId: Long
            val altColId: Long
            openJdbcCatalog().use { catalog ->
                val tbl = requireNotNull(catalog.getTable("test_schema", bare, sCreate))
                tableId = tbl.tableId
                val cols = catalog.getTableColumns(tableId, sCreate)
                val idCol = cols.single { it.columnName == "id" }
                partColId = cols.single { it.columnName == "part_num" }.columnId
                altColId = cols.single { it.columnName == "alt" }.columnId
                val spec1 = catalog.getPartitionSpecs(tableId, sCreate).single()
                spec1Id = spec1.partitionId

                // Configure a non-null initial_default = '42' on part_num so any accidental default fallback is caught.
                openCatalogConnection().use { conn ->
                    conn.prepareStatement(
                            "UPDATE ducklake_column SET initial_default = '42' WHERE table_id = ? AND column_id = ?").use { stmt ->
                        stmt.setLong(1, tableId)
                        stmt.setLong(2, partColId)
                        assertThat(stmt.executeUpdate()).isEqualTo(1)
                    }
                }

                // Commit two body-only Parquet files (omitting part_num from body) under spec1:
                // file 1 has explicit NULL partition value; file 2 has partition value '7'.
                val dir = Files.createTempDirectory("ducklake-retired-null-part-")
                val nullPartFile = dir.resolve("body_null_part.parquet")
                val nonNullPartFile = dir.resolve("body_seven_part.parquet")
                tempFiles.add(nullPartFile)
                tempFiles.add(nonNullPartFile)
                val fs = LocalFileSystem(dir)
                writeIdAndAltParquet(fs, Location.of("local:///body_null_part.parquet"), idCol.columnId.toInt(), altColId.toInt(), 1, "a1")
                writeIdAndAltParquet(fs, Location.of("local:///body_seven_part.parquet"), idCol.columnId.toInt(), altColId.toInt(), 2, "a2")

                catalog.commitInsert(
                        tableId,
                        listOf(
                                DucklakeWriteFragment(
                                        nullPartFile.toAbsolutePath().toString(),
                                        false,
                                        "parquet",
                                        Files.size(nullPartFile),
                                        0L,
                                        1L,
                                        emptyList(),
                                        mapOf(0 to "placeholder"),
                                        spec1Id,
                                        null),
                                DucklakeWriteFragment(
                                        nonNullPartFile.toAbsolutePath().toString(),
                                        false,
                                        "parquet",
                                        Files.size(nonNullPartFile),
                                        0L,
                                        1L,
                                        emptyList(),
                                        mapOf(0 to "7"),
                                        spec1Id,
                                        null)))

                // Set file 1's stored ducklake_file_partition_value explicitly to SQL NULL.
                openCatalogConnection().use { conn ->
                    conn.prepareStatement(
                            "UPDATE ducklake_file_partition_value SET partition_value = NULL " +
                                    "WHERE table_id = ? AND partition_key_index = 0 AND partition_value = 'placeholder'").use { stmt ->
                        stmt.setLong(1, tableId)
                        assertThat(stmt.executeUpdate()).isEqualTo(1)
                    }
                }
            }
            val sInsert = latestSnapshot(bare)

            // Ordinary scan before spec retirement: stored NULL partition projects NULL (never initialDefault 42).
            assertThat(computeActual("SELECT id, part_num, alt FROM $table ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(
                            listOf(1, null, "a1"),
                            listOf(2, 7, "a2"))

            // Retire spec1 and activate spec2 (IDENTITY(alt)).
            computeActual("INSERT INTO $table VALUES (3, 99, 'b3')")
            val sSwitch = latestSnapshot(bare)
            openCatalogConnection().use { conn ->
                val nextSpecId = spec1Id + 100L
                conn.prepareStatement(
                        "UPDATE ducklake_partition_info SET end_snapshot = ? WHERE table_id = ? AND partition_id = ?").use { stmt ->
                    stmt.setLong(1, sSwitch)
                    stmt.setLong(2, tableId)
                    stmt.setLong(3, spec1Id)
                    assertThat(stmt.executeUpdate()).isEqualTo(1)
                }
                conn.prepareStatement(
                        "INSERT INTO ducklake_partition_info (partition_id, table_id, begin_snapshot, end_snapshot) VALUES (?, ?, ?, NULL)").use { stmt ->
                    stmt.setLong(1, nextSpecId)
                    stmt.setLong(2, tableId)
                    stmt.setLong(3, sSwitch)
                    stmt.executeUpdate()
                }
                conn.prepareStatement(
                        "INSERT INTO ducklake_partition_column (partition_id, table_id, partition_key_index, column_id, transform) " +
                                "VALUES (?, ?, 0, ?, 'identity')").use { stmt ->
                    stmt.setLong(1, nextSpecId)
                    stmt.setLong(2, tableId)
                    stmt.setLong(3, altColId)
                    stmt.executeUpdate()
                }
            }

            // Ordinary scan after spec retirement: row 1 still projects NULL (never 42).
            assertThat(computeActual("SELECT id, part_num, alt FROM $table ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(
                            listOf(1, null, "a1"),
                            listOf(2, 7, "a2"),
                            listOf(3, 99, "b3"))

            // Full-file delete row 1 (retiring file 1 under retired spec1).
            computeActual("DELETE FROM $table WHERE id = 1")
            val sDelete = latestSnapshot(bare)

            // Ordinary scan after delete.
            assertThat(computeActual("SELECT id, part_num, alt FROM $table ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(
                            listOf(2, 7, "a2"),
                            listOf(3, 99, "b3"))

            // CDC insertions, deletions (full + narrowed), and changes must all project NULL for row 1's part_num (never 42).
            assertThat(computeActual(
                    "SELECT id, part_num, alt FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', $sInsert, $sDelete)) ORDER BY id")
                    .materializedRows.map { it.fields })
                    .containsExactly(
                            listOf(1, null, "a1"),
                            listOf(2, 7, "a2"),
                            listOf(3, 99, "b3"))

            for (range in listOf("$sInsert, $sDelete", "$sDelete, $sDelete")) {
                assertThat(computeActual(
                        "SELECT id, part_num, alt FROM TABLE(ducklake.system.table_deletions('test_schema', '$bare', $range)) ORDER BY id")
                        .materializedRows.map { it.fields })
                        .containsExactly(listOf(1, null, "a1"))
            }

            assertThat(computeActual(
                    "SELECT change_type, id, part_num, alt FROM TABLE(ducklake.system.table_changes('test_schema', '$bare', $sInsert, $sDelete)) " +
                            "ORDER BY change_type, id")
                    .materializedRows.map { it.fields })
                    .containsExactly(
                            listOf("delete", 1, null, "a1"),
                            listOf("insert", 1, null, "a1"),
                            listOf("insert", 2, 7, "a2"),
                            listOf("insert", 3, 99, "b3"))
        }
        finally {
            tryDropTable(table)
            for (file in tempFiles) {
                Files.deleteIfExists(file)
            }
            tempFiles.firstOrNull()?.parent?.let { Files.deleteIfExists(it) }
        }
    }

    @Test
    fun narrowCdcWindowOnLargePartitionedTableLoadsOnlySelectedIdsWithoutSnapshotScans() {
        val fs = MemoryFileSystem()
        val filePath = Location.of("memory:///retired_body_only.parquet")
        writeIdOnlyParquet(fs, filePath, idFieldId = 1, idValue = 42)
        val fileLength = fs.newInputFile(filePath).length()

        val retiredFileId = 50_001L
        val retiredSpecId = 7L
        val retiredFile = DucklakeDataFile(
                retiredFileId, 10L, 1L, 500L, 0L, filePath.toString(), false, "parquet",
                1L, fileLength, 0L, 0L, retiredSpecId, null, null, null, null, null, null, null)
        val deletion = DucklakeChangeFeedDeletion(
                500L, 1L, filePath.toString(), false, "parquet", 0L, fileLength, 0L, 1L, true,
                null, null, null, null, null, null, null, null, null, null, retiredFileId)
        val retiredSpec = DucklakePartitionSpec(
                retiredSpecId, 10L, listOf(DucklakePartitionField(0, 2L, DucklakePartitionTransform.IDENTITY)))
        val columns = listOf(
                DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, null),
                DucklakeColumn(2L, 1L, null, 10L, 1L, "region", "varchar", true, null, null))

        val specIdCalls = mutableListOf<List<Long>>()
        val valueFileIdCalls = mutableListOf<List<Long>>()
        val stubCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "readSession" -> (args[0] as Supplier<*>).get()
                "isEncrypted" -> false
                "getSnapshot" -> DucklakeSnapshot(args[0] as Long, java.time.Instant.EPOCH, 0L, 0L, 0L)
                "getSpecVersion" -> "1.0"
                "getDataPath" -> "memory:///"
                "getSchema" -> DucklakeSchema(1L, UUID(0, 1), 1L, null, "test_schema", "memory:///", false)
                "getTableById" -> DucklakeTable(10L, UUID(0, 2), 1L, null, 1L, "large_part_tbl", "memory:///", false)
                "getAllColumnsWithParentage" -> columns
                "getDeletionsBetween" -> listOf(deletion)
                "getDataFilesByIds" -> listOf(retiredFile)
                "getPartitionSpecsByIds" -> {
                    @Suppress("UNCHECKED_CAST")
                    val ids = (args[1] as Collection<Long>).toList()
                    specIdCalls.add(ids)
                    listOf(retiredSpec)
                }
                "getFilePartitionValuesByFileIds" -> {
                    @Suppress("UNCHECKED_CAST")
                    val ids = (args[1] as Collection<Long>).toList()
                    valueFileIdCalls.add(ids)
                    mapOf(retiredFileId to listOf(DucklakeFilePartitionValue(retiredFileId, 0, "east")))
                }
                "getInlinedDataInfos", "getInlinedFileDeletesBetween" -> emptyList<Any>()
                // Snapshot-wide getPartitionSpecs(tableId, snap) and getFilePartitionValues(tableId, snap) MUST NOT be called.
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        val config = DucklakeConfig().setDataPath("memory:///")
        val treeCache = DucklakeColumnTreeCache(stubCatalog) {}
        val parquetFactory = DucklakeParquetPageSourceFactory(
                stubCatalog,
                DucklakeTypeConverter(InternalTypeManager.TESTING_TYPE_MANAGER),
                treeCache,
                DucklakeReadStrategy.of(config),
                ParquetReaderOptions.defaultOptions(),
                FileFormatDataSourceStats())
        val planner = DucklakeChangeFeedPlanner(
                stubCatalog,
                DucklakePathResolver(stubCatalog, config),
                TrinoFileSystemFactory { fs },
                ParquetReaderOptions.defaultOptions(),
                FileFormatDataSourceStats(),
                DucklakeReadStrategy.of(config),
                DucklakeInlinedRowCodec.Selector(stubCatalog, treeCache),
                parquetFactory,
                DucklakeReadWorkLimits(config))

        val idHandle = DucklakeColumnHandle(1L, "id", INTEGER, false)
        val regionHandle = DucklakeColumnHandle(2L, "region", VARCHAR, true)
        val tableHandle = ChangeFeedTableHandle(
                ChangeFeedType.DELETIONS, "test_schema", "large_part_tbl", 10L, 500L, 500L, listOf(idHandle, regionHandle))

        val emitted = mutableListOf<List<Any?>>()
        planner.create(TestingConnectorSession.SESSION, tableHandle, listOf(idHandle, regionHandle)).use { source ->
            while (!source.isFinished) {
                val page = source.getNextSourcePage() ?: continue
                for (row in 0 until page.positionCount) {
                    val id = INTEGER.getInt(page.getBlock(0), row)
                    val region = if (page.getBlock(1).isNull(row)) null else VARCHAR.getSlice(page.getBlock(1), row).toStringUtf8()
                    emitted.add(listOf(id, region))
                }
            }
        }
        assertThat(emitted).containsExactly(listOf(42, "east"))
        assertThat(specIdCalls).containsExactly(listOf(retiredSpecId))
        assertThat(valueFileIdCalls).containsExactly(listOf(retiredFileId))
    }

    @Test
    fun selectedIdPartitionLookupEnforcesBatchingMissingSpecConflictsAndBudgets() {
        val identitySpec = DucklakePartitionSpec(
                1L, 10L, listOf(DucklakePartitionField(0, 2L, DucklakePartitionTransform.IDENTITY)))
        val nonIdentitySpec = DucklakePartitionSpec(
                2L, 10L, listOf(DucklakePartitionField(0, 2L, DucklakePartitionTransform.YEAR)))
        val files = (1L..600L).map { id ->
            DucklakeDataFile(
                    id, 10L, 1L, null, id, "memory:///f_$id.parquet", false, "parquet",
                    1L, 100L, 0L, id, 1L, null, null, null, null, null, null, null)
        }
        val valueBatches = mutableListOf<Int>()
        val catalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "getPartitionSpecsByIds" -> {
                    @Suppress("UNCHECKED_CAST")
                    val ids = args[1] as Collection<Long>
                    listOf(identitySpec, nonIdentitySpec).filter { it.partitionId in ids }
                }
                "getFilePartitionValuesByFileIds" -> {
                    @Suppress("UNCHECKED_CAST")
                    val ids = args[1] as Collection<Long>
                    valueBatches.add(ids.size)
                    ids.associateWith { fid -> listOf(DucklakeFilePartitionValue(fid, 0, "p_$fid")) }
                }
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        // 600 identity-partitioned files batch into <= 256-ID calls.
        val meta = DucklakeFileReadMetadata.load(catalog, 10L, files)
        assertThat(valueBatches).hasSize(3)
        assertThat(valueBatches).allSatisfy { assertThat(it).isLessThanOrEqualTo(DucklakeFileReadMetadata.ID_LOOKUP_BATCH_SIZE) }
        assertThat(meta.partitionValuesByColumnId(files.first(), files.first().path)).containsExactlyEntriesOf(mapOf(2L to "p_1"))
        assertThat(meta.partitionValuesByColumnId(files.last(), files.last().path)).containsExactlyEntriesOf(mapOf(2L to "p_600"))

        // Non-identity-only spec skips getFilePartitionValuesByFileIds completely.
        valueBatches.clear()
        val yearOnlyFile = files.first().copy(partitionId = 2L)
        val yearMeta = DucklakeFileReadMetadata.load(catalog, 10L, listOf(yearOnlyFile))
        assertThat(valueBatches).isEmpty()
        assertThat(yearMeta.partitionValuesByColumnId(yearOnlyFile, yearOnlyFile.path)).isEmpty()

        // Missing partition spec fails closed with GENERIC_INTERNAL_ERROR.
        val missingSpecFile = files.first().copy(partitionId = 999L)
        assertThatThrownBy { DucklakeFileReadMetadata.load(catalog, 10L, listOf(missingSpecFile)) }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("Missing required partition spec 999")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())

        // Conflicting duplicate partition values fail closed with NOT_SUPPORTED.
        val conflictingCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, _ ->
            when (method.name) {
                "getPartitionSpecsByIds" -> listOf(identitySpec)
                "getFilePartitionValuesByFileIds" -> mapOf(
                        1L to listOf(
                                DucklakeFilePartitionValue(1L, 0, "east"),
                                DucklakeFilePartitionValue(1L, 0, "west")))
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog
        assertThatThrownBy { DucklakeFileReadMetadata.load(conflictingCatalog, 10L, listOf(files.first())) }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("Conflicting partition values")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())

        // Lookup file and value budgets fail closed with NOT_SUPPORTED.
        assertThatThrownBy {
            DucklakeFileReadMetadata.load(catalog, 10L, files, FileReadMetadataBudget(maxLookupFiles = 100))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("exceeded file budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())

        assertThatThrownBy {
            DucklakeFileReadMetadata.load(catalog, 10L, files, FileReadMetadataBudget(maxPartitionValues = 100))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("exceeded value budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())
    }

    private fun writeIdAndAltParquet(
            fs: LocalFileSystem,
            location: Location,
            idFieldId: Int,
            altFieldId: Int,
            idValue: Int,
            altValue: String) {
        val message = MessageType(
                "root",
                Types.primitive(INT32, OPTIONAL).id(idFieldId).named("id"),
                Types.primitive(BINARY, OPTIONAL).id(altFieldId).named("alt"))
        val converter = ParquetSchemaConverter(listOf(INTEGER, VARCHAR), listOf("id", "alt"), false, false)
        ParquetWriter(
                fs.newOutputFile(location).create(),
                message,
                converter.primitiveTypes,
                ParquetWriterOptions.builder().build(),
                UNCOMPRESSED,
                "test",
                Optional.empty(),
                Optional.empty()).use { writer ->
            val idBuilder = INTEGER.createBlockBuilder(null, 1)
            INTEGER.writeInt(idBuilder, idValue)
            val altBuilder = VARCHAR.createBlockBuilder(null, 1)
            VARCHAR.writeSlice(altBuilder, Slices.utf8Slice(altValue))
            writer.write(Page(idBuilder.build(), altBuilder.build()))
        }
    }

    private fun writeIdOnlyParquet(fs: MemoryFileSystem, location: Location, idFieldId: Int, idValue: Int) {
        val message = MessageType(
                "root",
                Types.primitive(INT32, OPTIONAL).id(idFieldId).named("id"))
        val converter = ParquetSchemaConverter(listOf(INTEGER), listOf("id"), false, false)
        ParquetWriter(
                fs.newOutputFile(location).create(),
                message,
                converter.primitiveTypes,
                ParquetWriterOptions.builder().build(),
                UNCOMPRESSED,
                "test",
                Optional.empty(),
                Optional.empty()).use { writer ->
            val idBuilder = INTEGER.createBlockBuilder(null, 1)
            INTEGER.writeInt(idBuilder, idValue)
            writer.write(Page(idBuilder.build()))
        }
    }
}
