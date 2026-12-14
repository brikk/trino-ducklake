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
import dev.brikk.ducklake.catalog.DucklakeResolvedNameMap
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.DucklakeTable
import io.airlift.slice.Slices
import io.trino.Session
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystemFactory
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.metadata.QualifiedObjectName
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.TrinoException
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.security.Identity
import io.trino.spi.security.ViewExpression
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.testing.MaterializedRow
import io.trino.testing.TestingAccessControlManager.TestingPrivilegeType.SELECT_COLUMN
import io.trino.testing.TestingAccessControlManager.privilege
import io.trino.testing.connector.TestingConnectorSession
import io.trino.type.InternalTypeManager
import org.apache.parquet.format.CompressionCodec.UNCOMPRESSED
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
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
import java.nio.file.Paths
import java.util.Optional
import java.util.UUID
import java.util.function.Supplier

/**
 * Verifies that change-feed file reads carry authoritative per-file name mappings and partition
 * metadata (reusing normal-scan [DucklakeFileReadMetadata]), and that unmapped legacy files never
 * fall back from a missing file-era column name to an END column name belonging to a different
 * file-era column ID.
 *
 * SAME_THREAD: mutates the shared [io.trino.testing.TestingAccessControlManager] and catalog state.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeChangeFeedFileMappingAccessControl : AbstractDucklakeIntegrationTest() {
    override fun isolatedCatalogName(): String = "change-feed-file-mapping-access"

    private fun userSession(user: String): Session = Session.builder(session)
            .setIdentity(Identity.ofUser(user))
            .build()

    private fun latestSnapshot(bareTable: String): Long =
            computeScalar("SELECT max(snapshot_id) FROM test_schema.\"$bareTable\$snapshots\"") as Long

    private fun rows(session: Session, sql: String): List<MaterializedRow> =
            computeActual(session, sql).materializedRows

    private fun dataPathDir(): String = openCatalogConnection().use { conn ->
        conn.createStatement().use { stmt ->
            stmt.executeQuery("SELECT value FROM ducklake_metadata WHERE key = 'data_path'").use { rs ->
                check(rs.next()) { "ducklake_metadata.data_path missing" }
                rs.getString(1)
            }
        }
    }

    private fun singleFileAbsolutePath(bareTable: String): String {
        val files = computeActual("SELECT path FROM test_schema.\"$bareTable\$files\"")
        assertThat(files.rowCount).isEqualTo(1)
        val storedPath = files.materializedRows[0].getField(0) as String
        val path = Paths.get(storedPath)
        val absolute: Path = if (path.isAbsolute) {
            path
        }
        else {
            Files.walk(Paths.get(dataPathDir())).use { walk ->
                walk.filter { Files.isRegularFile(it) && it.fileName == path.fileName }
                        .findFirst()
                        .orElseThrow { IllegalStateException("File not found under data path: $storedPath") }
            }
        }
        return absolute.toAbsolutePath().toString()
    }

    @Test
    fun addFilesDropSecretRenamePublicToSecretDoesNotDiscloseMaskedBytesInAnyChangeFeed() {
        val seedBare = "cf_map_seed"
        val origBare = "cf_map_orig"
        val dstBare = "cf_map_dst"
        val maskedUser = userSession("restricted_map_mask_user")
        val deniedUser = userSession("restricted_map_deny_user")
        val authorized = userSession("authorized_map_user")
        val accessControl = queryRunner.accessControl
        try {
            computeActual("CREATE TABLE test_schema.$seedBare (id INTEGER, secret VARCHAR)")
            computeActual("INSERT INTO test_schema.$seedBare VALUES (1, 'classified-1'), (2, 'classified-2')")
            val seedFile = singleFileAbsolutePath(seedBare)

            // Register seed file (id, secret) onto orig_tbl (id, secret, public) with allow_missing => true,
            // so columnId(public) is absent from the file's authoritative name mapping.
            computeActual("CREATE TABLE test_schema.$origBare (id INTEGER, secret VARCHAR, public VARCHAR)")
            computeActual(
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', " +
                            "table_name => '$origBare', " +
                            "files => ARRAY['$seedFile'], " +
                            "allow_missing => true)")
            val sAdd = latestSnapshot(origBare)

            // Mask/deny original secret on orig_tbl, then rename table, drop secret, rename public -> secret,
            // and delete row id = 2 so all three feeds read the registered add_files Parquet file.
            val origQon = QualifiedObjectName("ducklake", "test_schema", origBare)
            accessControl.columnMask(
                    origQon,
                    "secret",
                    "restricted_map_mask_user",
                    ViewExpression.builder().identity("restricted_map_mask_user").expression("'REDACTED'").build())
            accessControl.deny(privilege("restricted_map_deny_user", "$origBare.secret", SELECT_COLUMN))

            computeActual("ALTER TABLE test_schema.$origBare RENAME TO $dstBare")
            computeActual("ALTER TABLE test_schema.$dstBare DROP COLUMN secret")
            computeActual("ALTER TABLE test_schema.$dstBare RENAME COLUMN public TO secret")
            computeActual("DELETE FROM test_schema.$dstBare WHERE id = 2")
            val sDelete = latestSnapshot(dstBare)

            // Control: querying historical sAdd where original secret IS still disclosed blocks restricted users.
            for (feed in listOf("table_insertions", "table_deletions", "table_changes")) {
                val origSql = "SELECT * FROM TABLE(ducklake.system.$feed('test_schema', '$origBare', $sAdd, $sAdd))"
                assertQueryFails(maskedUser, origSql, "Column masking not supported")
                assertQueryFails(deniedUser, origSql, "Access Denied:.*")
            }

            // At sDelete, original secret (colId=2) was dropped and public (colId=3) was renamed to secret.
            // Base scan and ALL THREE change feeds must project NULL for colId=3, NEVER classified-* bytes.
            for (user in listOf(maskedUser, deniedUser, authorized)) {
                assertThat(rows(user, "SELECT id, secret FROM test_schema.$dstBare ORDER BY id").map { it.fields })
                        .containsExactly(listOf(1, null))

                assertThat(rows(
                        user,
                        "SELECT id, secret FROM TABLE(ducklake.system.table_insertions('test_schema', '$dstBare', $sAdd, $sDelete)) ORDER BY id")
                        .map { it.fields })
                        .containsExactly(listOf(1, null), listOf(2, null))

                assertThat(rows(
                        user,
                        "SELECT id, secret FROM TABLE(ducklake.system.table_deletions('test_schema', '$dstBare', $sAdd, $sDelete)) ORDER BY id")
                        .map { it.fields })
                        .containsExactly(listOf(2, null))

                assertThat(rows(
                        user,
                        "SELECT id, secret FROM TABLE(ducklake.system.table_deletions('test_schema', '$dstBare', $sDelete, $sDelete)) ORDER BY id")
                        .map { it.fields })
                        .containsExactly(listOf(2, null))

                assertThat(rows(
                        user,
                        "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('test_schema', '$dstBare', $sAdd, $sDelete)) " +
                                "ORDER BY change_type, id")
                        .map { it.fields })
                        .containsExactly(
                                listOf("delete", 2, null),
                                listOf("insert", 1, null),
                                listOf("insert", 2, null))

                assertThat(rows(
                        user,
                        "SELECT change_type, id, secret FROM TABLE(ducklake.system.table_changes('test_schema', '$dstBare', $sDelete, $sDelete)) " +
                                "ORDER BY change_type, id")
                        .map { it.fields })
                        .containsExactly(listOf("delete", 2, null))
            }
        }
        finally {
            accessControl.reset()
            tryDropTable("test_schema.$dstBare")
            tryDropTable("test_schema.$origBare")
            tryDropTable("test_schema.$seedBare")
        }
    }

    @Test
    fun unmappedLegacyFileRejectsEndNameFallbackToDifferentFileEraColumnId() {
        val fs = MemoryFileSystem()
        val conflictPath = Location.of("memory:///legacy_conflict.parquet")
        val validRenamePath = Location.of("memory:///legacy_valid_rename.parquet")
        writeFieldIdLessParquet(fs, conflictPath, secondColumnName = "secret", secondValue = "classified")
        writeFieldIdLessParquet(fs, validRenamePath, secondColumnName = "public", secondValue = "safe-value")

        val eraColumns = listOf(
                DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, null),
                DucklakeColumn(2L, 1L, 2L, 10L, 1L, "secret", "varchar", true, null, null),
                DucklakeColumn(3L, 1L, 2L, 10L, 2L, "public", "varchar", true, null, null))
        val endColumns = listOf(
                DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, null),
                DucklakeColumn(3L, 2L, null, 10L, 2L, "secret", "varchar", true, null, null))

        val stubCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "readSession" -> (args[0] as Supplier<*>).get()
                "isEncrypted" -> false
                "getSnapshot" -> DucklakeSnapshot(args[0] as Long, java.time.Instant.EPOCH, 0L, 0L, 0L)
                "getSpecVersion" -> "1.0"
                "getAllColumnsWithParentage" -> when (args[1] as Long) {
                    1L -> eraColumns
                    2L -> endColumns
                    else -> emptyList<DucklakeColumn>()
                }
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        val factory = DucklakeParquetPageSourceFactory(
                stubCatalog,
                DucklakeTypeConverter(InternalTypeManager.TESTING_TYPE_MANAGER),
                DucklakeColumnTreeCache(stubCatalog) {},
                DucklakeReadStrategy.of(DucklakeConfig()),
                ParquetReaderOptions.defaultOptions(),
                FileFormatDataSourceStats())
        val tableHandle = DucklakeTableHandle("test_schema", "t", 10L, 2L)
        val projected = listOf(
                DucklakeColumnHandle(1L, "id", INTEGER, false),
                DucklakeColumnHandle(3L, "secret", VARCHAR, true))

        // Unmapped file missing era name "public" must NOT fall back to END name "secret" owned by era ID 2.
        assertThat(readSingleRow(factory, fs, conflictPath, tableHandle, projected))
                .containsExactly(1, null)

        // Valid control: unmapped file carrying era name "public" binds cleanly to renamed column ID 3.
        assertThat(readSingleRow(factory, fs, validRenamePath, tableHandle, projected))
                .containsExactly(1, "safe-value")
    }

    @Test
    fun hiveOnlyNameMappingPrefersAuthoritativePartitionPathOverFileBodyAndRejectsMissingMapping() {
        val fs = MemoryFileSystem()
        val hivePath = Location.of("memory:///region=public/hive_only.parquet")
        // Parquet body holds a conflicting column `region = 'classified'`, while the registered
        // Hive-only mapping (mappingId = 42) maps column 2 ONLY via partition path `region=public`.
        writeFieldIdLessParquet(fs, hivePath, secondColumnName = "region", secondValue = "classified")
        val length = fs.newInputFile(hivePath).length()

        val hiveFile = DucklakeDataFile(
                100L, 10L, 1L, null, 0L, hivePath.toString(), false, "parquet",
                1L, length, 0L, 0L, null, null, null, null, null, 42L, null, null)
        val missingMapFile = DucklakeDataFile(
                101L, 10L, 1L, null, 1L, hivePath.toString(), false, "parquet",
                1L, length, 0L, 1L, null, null, null, null, null, 99L, null, null)
        val unmappedFile = DucklakeDataFile(
                102L, 10L, 1L, null, 2L, hivePath.toString(), false, "parquet",
                1L, length, 0L, 2L, null, null, null, null, null, null, null, null)

        val columns = listOf(
                DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", true, null, null),
                DucklakeColumn(2L, 1L, null, 10L, 1L, "region", "varchar", true, null, null))
        val fullDeletion = DucklakeChangeFeedDeletion(
                2L, 1L, hivePath.toString(), false, "parquet", 0L, length, 0L, 1L, true,
                null, null, null, null, null, null, null, null, null, null, hiveFile.dataFileId)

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
                "getTableById" -> DucklakeTable(10L, UUID(0, 2), 1L, null, 1L, "hive_tbl", "memory:///", false)
                "getTableColumns", "getAllColumnsWithParentage" -> columns
                "getNameMapsByIds" -> mapOf(
                        42L to DucklakeResolvedNameMap(42L, 10L, "map_by_name", emptyMap(), mapOf(2L to "region")))
                "getDataFilesAddedBetween" -> listOf(hiveFile)
                "getDeletionsBetween" -> listOf(fullDeletion)
                "getInlinedDataInfos", "getInlinedFileDeletesBetween" -> emptyList<Any>()
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        val metadata = DucklakeFileReadMetadata.load(
                stubCatalog, 10L, listOf(hiveFile, missingMapFile, unmappedFile))

        // Present-empty Hive-only mapping is distinguished from unmapped and from missing mapping_id.
        val hiveMapping = metadata.nameMapping(hiveFile)
        assertThat(hiveMapping.present).isTrue()
        assertThat(hiveMapping.fieldIdToParquetSourceName).isEmpty()
        assertThat(metadata.partitionValuesByColumnId(hiveFile, hivePath.toString())).containsExactlyEntriesOf(mapOf(2L to "public"))

        val unmappedMapping = metadata.nameMapping(unmappedFile)
        assertThat(unmappedMapping.present).isFalse()
        assertThat(unmappedMapping.fieldIdToParquetSourceName).isEmpty()

        assertThatThrownBy { metadata.nameMapping(missingMapFile) }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("Missing registered name mapping 99")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())

        // Both base-file read and CDC (insert + delete) must project authoritative partition value "public"
        // and NULL for unmapped body column `id`, NEVER disclosing body value "classified".
        val config = DucklakeConfig().setDataPath("memory:///")
        val typeConverter = DucklakeTypeConverter(InternalTypeManager.TESTING_TYPE_MANAGER)
        val treeCache = DucklakeColumnTreeCache(stubCatalog) {}
        val parquetFactory = DucklakeParquetPageSourceFactory(
                stubCatalog,
                typeConverter,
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

        val idHandle = DucklakeColumnHandle(1L, "id", INTEGER, true)
        val regionHandle = DucklakeColumnHandle(2L, "region", VARCHAR, true)
        val tableHandle = ChangeFeedTableHandle(
                ChangeFeedType.CHANGES, "test_schema", "hive_tbl", 10L, 1L, 2L, listOf(idHandle, regionHandle))
        val projected = listOf(ChangeFeedColumns.CHANGE_TYPE, idHandle, regionHandle)

        val rowsOut = mutableListOf<List<Any?>>()
        planner.create(TestingConnectorSession.SESSION, tableHandle, projected).use { source ->
            while (!source.isFinished) {
                val page = source.getNextSourcePage() ?: continue
                for (row in 0 until page.positionCount) {
                    val changeType = VARCHAR.getSlice(page.getBlock(0), row).toStringUtf8()
                    val id = if (page.getBlock(1).isNull(row)) null else INTEGER.getInt(page.getBlock(1), row)
                    val region = if (page.getBlock(2).isNull(row)) null else VARCHAR.getSlice(page.getBlock(2), row).toStringUtf8()
                    rowsOut.add(listOf(changeType, id, region))
                }
            }
        }
        assertThat(rowsOut).containsExactlyInAnyOrder(
                listOf("insert", null, "public"),
                listOf("delete", null, "public"))
    }

    @Test
    fun addFilesStructAllTargetChildrenMissingPreservesParentNullability() {
        val seedBare = "cf_all_miss_struct_seed"
        val tblBare = "cf_all_miss_struct_tbl"
        try {
            computeActual("CREATE TABLE test_schema.$seedBare (id INTEGER, s ROW(x VARCHAR))")
            computeActual(
                    "INSERT INTO test_schema.$seedBare VALUES " +
                            "(1, CAST(ROW('old-x-1') AS ROW(x VARCHAR))), " +
                            "(2, CAST(NULL AS ROW(x VARCHAR))), " +
                            "(3, CAST(ROW(CAST(NULL AS VARCHAR)) AS ROW(x VARCHAR)))")
            val seedFile = singleFileAbsolutePath(seedBare)

            computeActual("CREATE TABLE test_schema.$tblBare (id INTEGER, s ROW(x VARCHAR))")
            computeActual(
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', " +
                            "table_name => '$tblBare', " +
                            "files => ARRAY['$seedFile'])")
            val sAdd = latestSnapshot(tblBare)

            // Evolve ROW(x) -> ADD s.y, DROP s.x so ALL target children of s are missing in the old mapped Parquet file.
            computeActual("ALTER TABLE test_schema.$tblBare ADD COLUMN s.y VARCHAR")
            computeActual("ALTER TABLE test_schema.$tblBare DROP COLUMN s.x")
            computeActual("DELETE FROM test_schema.$tblBare WHERE id IN (1, 2)")
            val sDelete = latestSnapshot(tblBare)
            computeActual(
                    "INSERT INTO test_schema.$tblBare VALUES " +
                            "(4, CAST(ROW('new-y-4') AS ROW(y VARCHAR)))")
            val sEnd = latestSnapshot(tblBare)

            // Ordinary scan: row 3 was non-null ROW(NULL), so s IS NULL must be false and s.y null; row 4 has new-y-4.
            assertThat(rows(session, "SELECT id, s IS NULL, s.y FROM test_schema.$tblBare ORDER BY id").map { it.fields })
                    .containsExactly(
                            listOf(3, false, null),
                            listOf(4, false, "new-y-4"))

            // CDC insertions: non-null parents (1, 3) have s IS NULL = false and s.y = null; SQL NULL parent (2) has s IS NULL = true.
            assertThat(rows(
                    session,
                    "SELECT id, s IS NULL, s.y FROM TABLE(ducklake.system.table_insertions('test_schema', '$tblBare', $sAdd, $sEnd)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(
                            listOf(1, false, null),
                            listOf(2, true, null),
                            listOf(3, false, null),
                            listOf(4, false, "new-y-4"))

            // CDC deletions (full + narrowed): row 1 preserves non-null parent (s IS NULL = false), row 2 stays SQL NULL (s IS NULL = true).
            for (range in listOf("$sAdd, $sEnd", "$sDelete, $sDelete")) {
                assertThat(rows(
                        session,
                        "SELECT id, s IS NULL, s.y FROM TABLE(ducklake.system.table_deletions('test_schema', '$tblBare', $range)) ORDER BY id")
                        .map { it.fields })
                        .containsExactly(
                                listOf(1, false, null),
                                listOf(2, true, null))
            }

            // CDC table_changes: both insert and delete events preserve exact parent struct nullability.
            assertThat(rows(
                    session,
                    "SELECT change_type, id, s IS NULL, s.y FROM TABLE(ducklake.system.table_changes('test_schema', '$tblBare', $sAdd, $sEnd)) " +
                            "ORDER BY change_type, id")
                    .map { it.fields })
                    .containsExactly(
                            listOf("delete", 1, false, null),
                            listOf("delete", 2, true, null),
                            listOf("insert", 1, false, null),
                            listOf("insert", 2, true, null),
                            listOf("insert", 3, false, null),
                            listOf("insert", 4, false, "new-y-4"))
        }
        finally {
            tryDropTable("test_schema.$tblBare")
            tryDropTable("test_schema.$seedBare")
        }
    }

    @Test
    fun addFilesDropAndReaddNestedStructFieldReturnsNullAndRetainsMappedSibling() {
        val seedBare = "cf_nest_map_seed"
        val tblBare = "cf_nest_map_tbl"
        try {
            computeActual("CREATE TABLE test_schema.$seedBare (id INTEGER, s ROW(x VARCHAR, y VARCHAR))")
            computeActual(
                    "INSERT INTO test_schema.$seedBare VALUES " +
                            "(1, CAST(ROW('old-secret-1', 'keep-1') AS ROW(x VARCHAR, y VARCHAR))), " +
                            "(2, CAST(ROW('old-secret-2', 'keep-2') AS ROW(x VARCHAR, y VARCHAR)))")
            val seedFile = singleFileAbsolutePath(seedBare)

            computeActual("CREATE TABLE test_schema.$tblBare (id INTEGER, s ROW(x VARCHAR, y VARCHAR))")
            computeActual(
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', " +
                            "table_name => '$tblBare', " +
                            "files => ARRAY['$seedFile'])")
            val sAdd = latestSnapshot(tblBare)

            // Drop s.x (old field ID) and re-add s.x (new field ID), then delete row 2 and insert row 3.
            computeActual("ALTER TABLE test_schema.$tblBare DROP COLUMN s.x")
            computeActual("ALTER TABLE test_schema.$tblBare ADD COLUMN s.x VARCHAR")
            computeActual("DELETE FROM test_schema.$tblBare WHERE id = 2")
            val sDelete = latestSnapshot(tblBare)
            computeActual(
                    "INSERT INTO test_schema.$tblBare VALUES " +
                            "(3, CAST(ROW('keep-3', 'new-x-3') AS ROW(y VARCHAR, x VARCHAR)))")
            val sEnd = latestSnapshot(tblBare)

            // Normal scan: mapped miss s.x (new field ID) is NULL while mapped sibling s.y is retained.
            assertThat(rows(session, "SELECT id, s.x, s.y FROM test_schema.$tblBare ORDER BY id").map { it.fields })
                    .containsExactly(
                            listOf(1, null, "keep-1"),
                            listOf(3, "new-x-3", "keep-3"))

            // CDC feeds: mapped miss s.x is NULL across insertions, deletions, and changes; s.y retained.
            assertThat(rows(
                    session,
                    "SELECT id, s.x, s.y FROM TABLE(ducklake.system.table_insertions('test_schema', '$tblBare', $sAdd, $sEnd)) ORDER BY id")
                    .map { it.fields })
                    .containsExactly(
                            listOf(1, null, "keep-1"),
                            listOf(2, null, "keep-2"),
                            listOf(3, "new-x-3", "keep-3"))

            for (range in listOf("$sAdd, $sEnd", "$sDelete, $sDelete")) {
                assertThat(rows(
                        session,
                        "SELECT id, s.x, s.y FROM TABLE(ducklake.system.table_deletions('test_schema', '$tblBare', $range)) ORDER BY id")
                        .map { it.fields })
                        .containsExactly(listOf(2, null, "keep-2"))
            }

            assertThat(rows(
                    session,
                    "SELECT change_type, id, s.x, s.y FROM TABLE(ducklake.system.table_changes('test_schema', '$tblBare', $sAdd, $sEnd)) " +
                            "ORDER BY change_type, id")
                    .map { it.fields })
                    .containsExactly(
                            listOf("delete", 2, null, "keep-2"),
                            listOf("insert", 1, null, "keep-1"),
                            listOf("insert", 2, null, "keep-2"),
                            listOf("insert", 3, "new-x-3", "keep-3"))
        }
        finally {
            tryDropTable("test_schema.$tblBare")
            tryDropTable("test_schema.$seedBare")
        }
    }

    private fun writeFieldIdLessParquet(
            fs: MemoryFileSystem,
            location: Location,
            secondColumnName: String,
            secondValue: String) {
        val message = MessageType(
                "root",
                Types.primitive(INT32, OPTIONAL).named("id"),
                PrimitiveType(OPTIONAL, BINARY, secondColumnName))
        val converter = ParquetSchemaConverter(listOf(INTEGER, VARCHAR), listOf("id", secondColumnName), false, false)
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
            INTEGER.writeInt(idBuilder, 1)
            val valBuilder = VARCHAR.createBlockBuilder(null, 1)
            VARCHAR.writeSlice(valBuilder, Slices.utf8Slice(secondValue))
            writer.write(Page(idBuilder.build(), valBuilder.build()))
        }
    }

    private fun readSingleRow(
            factory: DucklakeParquetPageSourceFactory,
            fs: MemoryFileSystem,
            location: Location,
            tableHandle: DucklakeTableHandle,
            columns: List<DucklakeColumnHandle>): List<Any?> {
        val length = fs.newInputFile(location).length()
        val split = testingDucklakeSplit(
                dataFilePath = location.toString(),
                deleteFilePaths = emptyList(),
                rowIdStart = 0L,
                recordCount = 1L,
                fileSizeBytes = length,
                fileFormat = "parquet",
                fileStatisticsDomain = TupleDomain.all(),
                beginSnapshot = 1L)
        factory.create(split, tableHandle, columns, TupleDomain.all(), fs).use { pageSource ->
            while (!pageSource.isFinished) {
                val page = pageSource.getNextSourcePage() ?: continue
                if (page.positionCount > 0) {
                    val id = INTEGER.getInt(page.getBlock(0), 0)
                    val value = if (page.getBlock(1).isNull(0)) null else VARCHAR.getSlice(page.getBlock(1), 0).toStringUtf8()
                    return listOf(id, value)
                }
            }
        }
        error("Expected one row from $location")
    }
}
