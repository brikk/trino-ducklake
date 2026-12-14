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
import dev.brikk.ducklake.catalog.DucklakeCatalogCorruptionException
import dev.brikk.ducklake.catalog.DucklakeCleanupLimits
import dev.brikk.ducklake.catalog.DucklakeFileKind
import dev.brikk.ducklake.catalog.DucklakeFileKind.DATA
import dev.brikk.ducklake.catalog.DucklakeFileKind.DELETE
import dev.brikk.ducklake.catalog.DucklakeReferencedFiles
import dev.brikk.ducklake.catalog.DucklakeRetainedFileReference
import dev.brikk.ducklake.catalog.DucklakeScheduledFile
import dev.brikk.ducklake.catalog.DucklakeScheduledFileEntry
import dev.brikk.ducklake.catalog.DucklakeScheduledFileReference
import dev.brikk.ducklake.catalog.DucklakeTableFilePathRef
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.catalog.TableColumnSpec
import dev.brikk.ducklake.catalog.TableLocationSpec
import dev.brikk.ducklake.trino.plugin.DucklakeRemoveOrphanFilesProcedure.EnumerationOptions
import io.airlift.units.Duration
import io.trino.filesystem.FileEntry
import io.trino.filesystem.FileIterator
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.TrinoFileSystemFactory
import io.trino.filesystem.local.LocalFileSystem
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.filesystem.switching.SwitchingFileSystemFactory
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT
import io.trino.spi.StandardErrorCode.USER_CANCELED
import io.trino.spi.TrinoException
import io.trino.spi.security.ConnectorIdentity
import io.trino.testing.connector.TestingConnectorSession.SESSION
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.IOException
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.sql.DriverManager
import java.time.Instant
import java.time.OffsetDateTime
import java.time.temporal.ChronoUnit
import java.util.Optional
import java.util.function.Supplier

/**
 * Verifies bounded paged reference scanning, pinned read sessions, positively identified lazy local
 * enumeration, symlink/backslash fail-closed guards, snapshot-head recheck, cancellation checks,
 * aggregate traversal and path-size budgets, and end-to-end standard local Trino engine execution
 * for `remove_orphan_files`.
 */
class TestDucklakeRemoveOrphanFilesPagedBounds {
    @TempDir
    lateinit var root: Path
    private lateinit var warehouse: Path
    private lateinit var config: DucklakeConfig
    private lateinit var rawCatalog: DucklakeCatalog
    private lateinit var catalog: DucklakeCatalog
    private lateinit var nativeLocalFactory: LocalFileSystemFactory
    private lateinit var fileSystem: TrinoFileSystem
    private var tableId = 0L
    private var inReadSession = false
    private var readSessions = 0
    private val retainedCalls = mutableListOf<RetainedCall>()
    private val scheduledCalls = mutableListOf<ScheduledCall>()
    private val deletions = mutableListOf<Location>()
    private var directoryExistsCalls = 0
    private var listFilesCalls = 0
    private var customFileSystem: TrinoFileSystem? = null
    private var onDirectoryExists: ((Location) -> Unit)? = null
    private var retainedOverride: ((DucklakeFileKind, Long?, Int) -> List<DucklakeRetainedFileReference>)? = null
    private var scheduledOverride: ((DucklakeScheduledFileReference?, Int) -> List<DucklakeScheduledFileReference>)? = null

    @BeforeEach
    fun setUp() {
        warehouse = Files.createDirectories(root.resolve("warehouse"))
        config = DucklakeTestCatalogEnvironment.createLocalCatalog(root.resolve("catalog.db"), warehouse)
                .setRemoveOrphanFilesMinRetention(Duration.valueOf("7d"))
                .setMaintenanceAdminUsers("user")
                .setRemoveOrphanFilesStorageRootOwnership("dedicated")
                .setCleanupBatchSize(2)
                .setCleanupMaxReferenceFiles(64)
        sql("UPDATE ducklake_metadata SET value = 'local:///warehouse/' WHERE key = 'data_path'")
        rawCatalog = JdbcDucklakeCatalog(config.toCatalogConfig())
        rawCatalog.createSchema("test_schema")
        rawCatalog.createTable("test_schema", "t", listOf(TableColumnSpec.leaf("id", "int32", true)),
                null, TableLocationSpec("t/", true))
        tableId = rawCatalog.getTable("test_schema", "t", rawCatalog.currentSnapshotId)!!.tableId

        catalog = object : DucklakeCatalog by rawCatalog {
            override fun getDataPath(): String? =
                    throw AssertionError("remove_orphan_files must bound its root-path fetch")

            override fun getCleanupDataPath(): String? {
                assertThat(inReadSession).isTrue()
                return rawCatalog.getCleanupDataPath()
            }

            override fun listAllReferencedFiles(): DucklakeReferencedFiles =
                    throw AssertionError("remove_orphan_files must not materialize all references")

            override fun listFilesScheduledForDeletion(olderThan: Instant): List<DucklakeScheduledFile> =
                    throw AssertionError("remove_orphan_files must page scheduled references")

            override fun listScheduledFileBatch(olderThan: Instant, limit: Int): List<DucklakeScheduledFileEntry> =
                    throw AssertionError("remove_orphan_files must include all scheduled rows regardless of age")

            override fun <T> readSession(action: Supplier<T>): T = rawCatalog.readSession {
                assertThat(inReadSession).isFalse()
                inReadSession = true
                readSessions++
                try {
                    action.get()
                }
                finally {
                    inReadSession = false
                }
            }

            override fun listRetainedFileReferencePage(
                    kind: DucklakeFileKind,
                    afterFileId: Long?,
                    limit: Int,
            ): List<DucklakeRetainedFileReference> {
                assertThat(inReadSession).isTrue()
                assertThat(limit).isBetween(1, config.getCleanupBatchSize())
                retainedCalls += RetainedCall(kind, afterFileId, limit)
                retainedOverride?.let { return it(kind, afterFileId, limit) }
                return rawCatalog.listRetainedFileReferencePage(kind, afterFileId, limit)
            }

            override fun listScheduledFileReferencePage(
                    after: DucklakeScheduledFileReference?,
                    limit: Int,
            ): List<DucklakeScheduledFileReference> {
                assertThat(inReadSession).isTrue()
                assertThat(limit).isBetween(1, config.getCleanupBatchSize())
                scheduledCalls += ScheduledCall(after, limit)
                scheduledOverride?.let { return it(after, limit) }
                return rawCatalog.listScheduledFileReferencePage(after, limit)
            }
        }

        nativeLocalFactory = LocalFileSystemFactory(root)
        val native = nativeLocalFactory.create(SESSION)
        fileSystem = object : TrinoFileSystem by native {
            override fun directoryExists(location: Location): Optional<Boolean> {
                assertThat(inReadSession).isFalse()
                directoryExistsCalls++
                onDirectoryExists?.invoke(location)
                return (customFileSystem ?: native).directoryExists(location)
            }

            override fun listFiles(location: Location): FileIterator {
                assertThat(inReadSession).isFalse()
                listFilesCalls++
                val custom = customFileSystem
                    ?: throw AssertionError("Standard native-local route must not invoke eager LocalFileIterator")
                return custom.listFiles(location)
            }

            override fun deleteFiles(locations: Collection<Location>) {
                assertThat(inReadSession).isFalse()
                deletions += locations
                (customFileSystem ?: native).deleteFiles(locations)
            }
        }
    }

    @AfterEach
    fun tearDown() {
        if (::rawCatalog.isInitialized) rawCatalog.close()
    }

    @Test
    fun pagesDataDeleteAndScheduledOwnershipIncludingYoungAndUndatedEntries() {
        val dataIds = (1..3).map { ownParquet("test_schema/t/ducklake-data-$it.parquet", "ducklake-data-$it.parquet") }
        val deleteIds = (1..3).map { idx ->
            val path = "test_schema/t/ducklake-delete-$idx.parquet"
            val file = parquet(path, "SELECT 'ducklake-data-$idx.parquet' AS file_path, 0::BIGINT AS pos")
            age(file)
            val id = 200L + idx
            sql("INSERT INTO ducklake_delete_file " +
                    "(delete_file_id, table_id, begin_snapshot, data_file_id, path, path_is_relative, format, delete_count, file_size_bytes, footer_size) " +
                    "VALUES (?, ?, ?, ?, ?, true, 'parquet', 1, ?, 0)",
                    id, tableId, rawCatalog.currentSnapshotId, dataIds[idx - 1], "ducklake-delete-$idx.parquet", Files.size(file))
            id
        }

        val oldScheduled = plantAged("scheduled/ducklake-old.parquet")
        val youngScheduled = plantAged("scheduled/ducklake-young.parquet")
        val undatedScheduled = plantAged("scheduled/ducklake-undated.parquet")
        schedule(5001L, "scheduled/ducklake-old.parquet", relative = true, time = OffsetDateTime.parse("2020-01-01T00:00:00Z"))
        // Same data_file_id with distinct path tests composite keyset progression across pages.
        schedule(5001L, "scheduled/ducklake-young.parquet", relative = true, time = OffsetDateTime.now().plusDays(30))
        schedule(5002L, "scheduled/ducklake-undated.parquet", relative = true, time = null)

        val orphan = plantAged("test_schema/t/ducklake-orphan.parquet")
        val youngOrphan = plant("test_schema/t/ducklake-recent.parquet")

        removeOrphans(schema = null, table = null)

        assertThat(readSessions).isEqualTo(1)
        assertThat(listFilesCalls).isZero()
        assertThat(directoryExistsCalls).isEqualTo(1)
        assertThat(retainedCalls).containsExactly(
                RetainedCall(DATA, null, 2),
                RetainedCall(DATA, dataIds[1], 2),
                RetainedCall(DELETE, null, 2),
                RetainedCall(DELETE, deleteIds[1], 2))
        assertThat(scheduledCalls).containsExactly(
                ScheduledCall(null, 2),
                ScheduledCall(DucklakeScheduledFileReference(5001L, "scheduled/ducklake-young.parquet", true), 2))
        for (idx in 1..3) {
            assertThat(warehouse.resolve("test_schema/t/ducklake-data-$idx.parquet")).exists()
            assertThat(warehouse.resolve("test_schema/t/ducklake-delete-$idx.parquet")).exists()
        }
        assertThat(oldScheduled).exists()
        assertThat(youngScheduled).exists()
        assertThat(undatedScheduled).exists()
        assertThat(youngOrphan).exists()
        assertThat(orphan).doesNotExist()
        assertThat(deletions).containsExactly(Location.of("local:///warehouse/test_schema/t/ducklake-orphan.parquet"))
    }

    @Test
    fun aggregateBudgetEnforcesCatalogAndFsTraversalWithNoPartialPrefix() {
        val data1 = ownParquet("test_schema/t/ducklake-data-1.parquet", "ducklake-data-1.parquet")
        ownParquet("test_schema/t/ducklake-data-2.parquet", "ducklake-data-2.parquet")
        val scheduled = plantAged("scheduled/ducklake-scheduled.parquet")
        schedule(7001L, "scheduled/ducklake-scheduled.parquet", relative = true, time = null)
        val orphan1 = plantAged("test_schema/t/ducklake-orphan-1.parquet")
        val orphan2 = plantAged("test_schema/t/ducklake-orphan-2.parquet")

        // Catalog has 3 refs (2 DATA + 1 SCHEDULED). Budget=2 fails during SCHEDULED before FS enumeration.
        config.setCleanupMaxReferenceFiles(2)
        assertThatThrownBy { removeOrphans(schema = "test_schema", table = "t") }
                .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                    assertThat(failure.errorCode).isEqualTo(GENERIC_USER_ERROR.toErrorCode())
                    assertThat(failure.message).contains("max-reference-files=2", "no files were deleted")
                }
        assertThat(directoryExistsCalls).isZero()
        assertThat(listFilesCalls).isZero()
        assertThat(deletions).isEmpty()
        assertThat(orphan1).exists()
        assertThat(orphan2).exists()
        assertThat(scheduled).exists()
        assertThat(retainedCalls).containsExactly(
                RetainedCall(DATA, null, 2),
                RetainedCall(DATA, data1 + 1, 1),
                RetainedCall(DELETE, null, 1))
        assertThat(scheduledCalls).containsExactly(ScheduledCall(null, 1))

        // Table dir has 4 physical files (2 live + 2 orphans); aggregate refs + FS = 3 + 4 = 7.
        // Budget=6 exhausts during lazy local FS enumeration after seeing orphans -> zero deleted.
        resetCounters()
        config.setCleanupMaxReferenceFiles(6)
        for (dryRun in listOf(true, false)) {
            assertThatThrownBy { removeOrphans(schema = "test_schema", table = "t", dryRun = dryRun) }
                    .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                        assertThat(failure.errorCode).isEqualTo(GENERIC_USER_ERROR.toErrorCode())
                        assertThat(failure.message).contains("max-reference-files=6", "no files were deleted")
                    }
            assertThat(listFilesCalls).isZero()
            assertThat(deletions).isEmpty()
            assertThat(orphan1).exists()
            assertThat(orphan2).exists()
        }

        // Exact aggregate boundary (3 catalog refs + 4 FS entries = 7) succeeds.
        resetCounters()
        config.setCleanupMaxReferenceFiles(7)
        removeOrphans(schema = "test_schema", table = "t", dryRun = true)
        assertThat(deletions).isEmpty()
        assertThat(orphan1).exists()
        assertThat(orphan2).exists()

        resetCounters()
        removeOrphans(schema = "test_schema", table = "t", dryRun = false)
        assertThat(listFilesCalls).isZero()
        assertThat(orphan1).doesNotExist()
        assertThat(orphan2).doesNotExist()
        assertThat(warehouse.resolve("test_schema/t/ducklake-data-1.parquet")).exists()
        assertThat(warehouse.resolve("test_schema/t/ducklake-data-2.parquet")).exists()
        assertThat(scheduled).exists()
    }

    @Test
    fun intermediateAndChildSymlinksFailClosedEvenWhenPointingWithinRoot() {
        // Real table file owned at warehouse/real_schema/t/ducklake-live.parquet.
        rawCatalog.createSchema("real_schema")
        rawCatalog.createTable("real_schema", "t", listOf(TableColumnSpec.leaf("id", "int32", true)),
                null, TableLocationSpec("t/", true))
        val realTableId = rawCatalog.getTable("real_schema", "t", rawCatalog.currentSnapshotId)!!.tableId
        val realFile = parquet("real_schema/t/ducklake-live.parquet")
        age(realFile)
        rawCatalog.commitInsert(realTableId, listOf(DucklakeWriteFragment("ducklake-live.parquet", true, "parquet",
                Files.size(realFile), 0L, 1L, emptyList(), emptyMap(), null, null)))

        // Intermediate symlink INSIDE root: warehouse/alias_schema -> warehouse/real_schema.
        // Without intermediate-symlink rejection, scanning alias_schema/t would resolve realFile under
        // the alias key and mistake it for an orphan!
        Files.createSymbolicLink(warehouse.resolve("alias_schema"), warehouse.resolve("real_schema"))
        rawCatalog.createSchema("alias_schema")
        rawCatalog.createTable("alias_schema", "t", listOf(TableColumnSpec.leaf("id", "int32", true)),
                null, TableLocationSpec("t/", true))

        assertThatThrownBy { removeOrphans(schema = "alias_schema", table = "t") }
                .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                    assertThat(failure.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                    assertThat(failure.message).contains("symbolic links under the local root", "no files were deleted")
                }
        assertThat(realFile).exists()
        assertThat(deletions).isEmpty()

        // Child symlink inside a scanned directory also fails closed without deleting sibling orphans.
        val tableDir = Files.createDirectories(warehouse.resolve("test_schema/t"))
        val orphan = plantAged("test_schema/t/ducklake-orphan.parquet")
        Files.createSymbolicLink(tableDir.resolve("ducklake-link.parquet"), realFile)
        assertThatThrownBy { removeOrphans(schema = "test_schema", table = "t") }
                .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                    assertThat(failure.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                    assertThat(failure.message).contains("symbolic links under the local root", "no files were deleted")
                }
        assertThat(orphan).exists()
        assertThat(realFile).exists()
        assertThat(deletions).isEmpty()
    }

    @Test
    fun literalBackslashFilenamesFailClosedBeforeConversion() {
        val orphan = plantAged("test_schema/t/ducklake-orphan.parquet")
        val backslashFile = plantAged("test_schema/t/ducklake-bad\\name.parquet")

        assertThatThrownBy { removeOrphans(schema = "test_schema", table = "t") }
                .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                    assertThat(failure.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                    assertThat(failure.message).contains("backslashes", "no files were deleted")
                }
        assertThat(orphan).exists()
        assertThat(backslashFile).exists()
        assertThat(deletions).isEmpty()
    }

    @Test
    fun localDirectoriesAreChargedToTraversalAndPathSizeBudgets() {
        val tableDir = Files.createDirectories(warehouse.resolve("test_schema/t"))
        val dirNames = (1..6).map { "subdir_${it}_" + "d".repeat(40) }
        dirNames.forEach { Files.createDirectories(tableDir.resolve(it)) }

        // Directory count bound: 6 directories > budget 5 aborts lazily without invoking LocalFileIterator.
        config.setCleanupMaxReferenceFiles(5)
        assertThatThrownBy { removeOrphans(schema = "test_schema", table = "t") }
                .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                    assertThat(failure.errorCode).isEqualTo(GENERIC_USER_ERROR.toErrorCode())
                    assertThat(failure.message).contains("max-reference-files=5", "no files were deleted")
                }
        assertThat(listFilesCalls).isZero()
        assertThat(deletions).isEmpty()

        // Directory path-size bound: 6 directories (0 regular files) exceed small path-size budget.
        config.setCleanupMaxReferenceFiles(64)
        val scanLen = "local:///warehouse/test_schema/t/".length.toLong()
        val oneDirLen = "local:///warehouse/test_schema/t/${dirNames.first()}".length.toLong()
        assertThatThrownBy {
            removeOrphans(schema = "test_schema", table = "t", maxResolvedPathChars = scanLen + oneDirLen * 2)
        }.isInstanceOfSatisfying(TrinoException::class.java) { failure ->
            assertThat(failure.errorCode).isEqualTo(GENERIC_USER_ERROR.toErrorCode())
            assertThat(failure.message).contains("resolved path-size budget", "no files were deleted")
        }
        assertThat(deletions).isEmpty()
    }

    @Test
    fun arbitraryDefaultFactoryDelegateAndCustomWrapperFailClosed() {
        val orphan = plantAged("test_schema/t/ducklake-orphan.parquet")
        val fsConfig = FileSystemConfig().setLocalEnabled(true)

        // DefaultDucklakeFileSystemFactory wrapping an arbitrary TrinoFileSystemFactory must NOT
        // be treated as a verified native-local route.
        val arbitraryDefault = DefaultDucklakeFileSystemFactory(TrinoFileSystemFactory { fileSystem }, emptyMap())
        val proc1 = DucklakeRemoveOrphanFilesProcedure(
                catalog, arbitraryDefault, config, DucklakeFilePathIdentity(fsConfig), fsConfig,
                localRootOverride = root)
        assertThatThrownBy { proc1.removeOrphanFiles(SESSION, AllowAllAccessControl(), "test_schema", "t", "7d", false) }
                .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                    assertThat(failure.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                    assertThat(failure.message).contains("no bounded enumeration route", "no files were deleted")
                }

        // Subclass of LocalFileSystem is not an exact built-in LocalFileSystem -> fails closed.
        val localSubclass = object : LocalFileSystem(root) {}
        val subclassFactory = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem = localSubclass
        }
        val proc2 = DucklakeRemoveOrphanFilesProcedure(
                catalog, subclassFactory, config, DucklakeFilePathIdentity(fsConfig), fsConfig,
                localRootOverride = root)
        assertThatThrownBy { proc2.removeOrphanFiles(SESSION, AllowAllAccessControl(), "test_schema", "t", "7d", false) }
                .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                    assertThat(failure.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                    assertThat(failure.message).contains("no bounded enumeration route", "no files were deleted")
                }

        // Direct exact LocalFileSystem instance IS positively identified and works via its .toFilePath root.
        val directFactory = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem = nativeLocalFactory.create(identity)
        }
        val proc3 = DucklakeRemoveOrphanFilesProcedure(
                catalog, directFactory, config, DucklakeFilePathIdentity(fsConfig), fsConfig,
                localRootOverride = root)
        proc3.removeOrphanFiles(SESSION, AllowAllAccessControl(), "test_schema", "t", "7d", false)
        assertThat(orphan).doesNotExist()
    }

    @Test
    fun standardLocalTrinoEngineExecutesRemoveOrphanFilesEndToEnd() {
        val localConfig = DucklakeTestCatalogEnvironment.createLocalCatalog(root.resolve("engine-catalog.db"), warehouse)
                .setDataPath("local:///warehouse/")
        DriverManager.getConnection(localConfig.getCatalogDatabaseUrl()).use { conn ->
            conn.createStatement().use { it.execute("UPDATE ducklake_metadata SET value = 'local:///warehouse/' WHERE key = 'data_path'") }
        }
        JdbcDucklakeCatalog(localConfig.toCatalogConfig()).use { it.createSchema("test_schema") }

        DucklakeQueryRunner.builder()
                .useCatalog(localConfig)
                .addConnectorProperty("fs.hadoop.enabled", "false")
                .addConnectorProperty("fs.local.enabled", "true")
                .addConnectorProperty("local.location", root.toString())
                .addConnectorProperty("ducklake.maintenance.admin-users", "user")
                .addConnectorProperty("ducklake.remove-orphan-files.storage-root-ownership", "dedicated")
                .build().use { runner ->
                    runner.execute("CREATE TABLE test_schema.engine_t AS SELECT 42 AS id")
                    val orphan = plantAged("test_schema/engine_t/ducklake-engine-orphan.parquet")
                    assertThat(orphan).exists()

                    runner.execute("CALL system.remove_orphan_files(schema_name => 'test_schema', " +
                            "table_name => 'engine_t', retention_threshold => '7d', dry_run => false)")

                    assertThat(orphan).doesNotExist()
                    assertThat(runner.execute("SELECT id FROM test_schema.engine_t").onlyValue).isEqualTo(42)
                }
    }

    @Test
    fun lanceResidueDetectionIgnoresUriAuthorityAndBareLanceFiles() {
        assertThat(DucklakeRemoveOrphanFilesProcedure.isDucklakeManagedResidue(
                Location.of("s3://ducklake-archive.lance/foreign/notes.txt"))).isFalse()
        assertThat(DucklakeRemoveOrphanFilesProcedure.isDucklakeManagedResidue(
                Location.of("s3://ducklake-archive.lance/notes.txt"))).isFalse()
        assertThat(DucklakeRemoveOrphanFilesProcedure.isDucklakeManagedResidue(
                Location.of("abfs://ducklake-archive.lance@acct.dfs.core.windows.net/foreign/data.bin"))).isFalse()
        assertThat(DucklakeRemoveOrphanFilesProcedure.isDucklakeManagedResidue(
                Location.of("s3://my-bucket/table/ducklake-bare.lance"))).isFalse()
        assertThat(DucklakeRemoveOrphanFilesProcedure.isDucklakeManagedResidue(
                Location.of("s3://my-bucket/table/ducklake-ds.lance/data/part-0.lance"))).isTrue()
        assertThat(DucklakeRemoveOrphanFilesProcedure.isDucklakeManagedResidue(
                Location.of("s3://ducklake-archive.lance/foreign/ducklake-orphan.parquet"))).isTrue()

        // End-to-end S3-namespace sweep against bucket named `ducklake-archive.lance`.
        val aged = Instant.now().minus(8, ChronoUnit.DAYS)
        val foreign = Location.of("s3://ducklake-archive.lance/test_schema/t/notes.txt")
        val bareLance = Location.of("s3://ducklake-archive.lance/test_schema/t/ducklake-file.lance")
        val realOrphan = Location.of("s3://ducklake-archive.lance/test_schema/t/ducklake-orphan.parquet")
        val lanceMember = Location.of("s3://ducklake-archive.lance/test_schema/t/ducklake-ds.lance/data/part-0.lance")
        val entries = listOf(foreign, bareLance, realOrphan, lanceMember)
                .map { FileEntry(it, 3L, aged, Optional.empty()) }
                .iterator()
        val s3Deleted = mutableListOf<Location>()
        val s3Fs = object : TrinoFileSystem by fileSystem {
            override fun listFiles(location: Location): FileIterator = object : FileIterator {
                override fun hasNext(): Boolean = entries.hasNext()
                override fun next(): FileEntry = entries.next()
            }

            override fun deleteFiles(locations: Collection<Location>) {
                s3Deleted += locations
            }
        }
        sql("UPDATE ducklake_metadata SET value = 's3://ducklake-archive.lance/' WHERE key = 'data_path'")
        config.setRemoveOrphanFilesS3RouteVerification(DucklakeOrphanS3RouteVerification.ISOLATED)
        val s3Config = FileSystemConfig().setS3Enabled(true)
        val factory = DefaultDucklakeFileSystemFactory(TrinoFileSystemFactory { s3Fs }, emptyMap())
        val handle = DucklakeCatalogStorageRootHandle.standaloneForTesting(
                catalog, config, s3Config, factory, catalogConfig = mapOf("s3.endpoint" to "https://archive.example"))
        val s3Proc = DucklakeRemoveOrphanFilesProcedure(
                catalog,
                factory,
                config,
                DucklakeFilePathIdentity(s3Config),
                s3Config,
                handle,
                EnumerationOptions(s3FactoryCheckOverride = { true }))

        s3Proc.removeOrphanFiles(SESSION, AllowAllAccessControl(), "test_schema", "t", "7d", false)

        assertThat(s3Deleted).containsExactlyInAnyOrder(realOrphan, lanceMember)
    }

    @Test
    fun headSnapshotAdvancingDuringEnumerationAbortsLiveDeletion() {
        val agedImported = parquet("test_schema/t/ducklake-imported-during-listing.parquet")
        age(agedImported)
        val orphan = plantAged("test_schema/t/ducklake-orphan.parquet")

        // Simulate a concurrent add_files commit of the already-aged file during FS enumeration.
        onDirectoryExists = {
            onDirectoryExists = null
            rawCatalog.commitInsert(tableId, listOf(DucklakeWriteFragment(
                    "ducklake-imported-during-listing.parquet", true, "parquet",
                    Files.size(agedImported), 0L, 1L, emptyList(), emptyMap(), null, null)))
        }

        assertThatThrownBy { removeOrphans(schema = "test_schema", table = "t", dryRun = false) }
                .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                    assertThat(failure.errorCode).isEqualTo(TRANSACTION_CONFLICT.toErrorCode())
                    assertThat(failure.message).contains("catalog snapshot advanced", "no files were deleted")
                }
        assertThat(deletions).isEmpty()
        assertThat(agedImported).exists()
        assertThat(orphan).exists()
    }

    @Test
    fun cancellationByThreadInterruptAndShutdownAbortsBeforeDeletion() {
        val orphan = plantAged("test_schema/t/ducklake-orphan.parquet")

        // Thread interruption during FS phase aborts before deletion and preserves interrupt status.
        onDirectoryExists = {
            onDirectoryExists = null
            Thread.currentThread().interrupt()
        }
        try {
            assertThatThrownBy { removeOrphans(schema = "test_schema", table = "t", dryRun = false) }
                    .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                        assertThat(failure.errorCode).isEqualTo(USER_CANCELED.toErrorCode())
                        assertThat(failure.message).contains("cancelled", "no files were deleted")
                    }
            assertThat(Thread.currentThread().isInterrupted).isTrue()
        }
        finally {
            Thread.interrupted()
        }
        assertThat(deletions).isEmpty()
        assertThat(orphan).exists()

        // Connector shutdown (@PreDestroy) aborts before deletion.
        val procedure = newProcedure()
        onDirectoryExists = {
            onDirectoryExists = null
            procedure.shutdown()
        }
        assertThatThrownBy { procedure.removeOrphanFiles(SESSION, AllowAllAccessControl(), "test_schema", "t", "7d", false) }
                .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                    assertThat(failure.errorCode).isEqualTo(USER_CANCELED.toErrorCode())
                    assertThat(failure.message).contains("cancelled", "no files were deleted")
                }
        assertThat(deletions).isEmpty()
        assertThat(orphan).exists()
    }

    @Test
    fun resolvedPathLengthAndAggregatePathSizeBudgetsFailClosedWithoutPartialDeletion() {
        val orphan1 = plantAged("test_schema/t/ducklake-orphan-1.parquet")
        val orphan2 = plantAged("test_schema/t/ducklake-orphan-2.parquet")

        // Single resolved path > MAX_PATH_LENGTH in scheduled queue fails closed.
        scheduledOverride = { after, _ ->
            if (after == null) listOf(DucklakeScheduledFileReference(1L, "a".repeat(DucklakeCleanupLimits.MAX_PATH_LENGTH), true))
            else emptyList()
        }
        assertThatThrownBy { removeOrphans(schema = "test_schema", table = "t") }
                .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                    assertThat(failure.errorCode).isEqualTo(GENERIC_USER_ERROR.toErrorCode())
                    assertThat(failure.message).contains("bounded file path", "no files were deleted")
                }
        assertThat(deletions).isEmpty()
        assertThat(orphan1).exists()
        assertThat(orphan2).exists()
        scheduledOverride = null

        // Aggregate resolved path-size budget exceeded during FS enumeration after seeing orphan1 -> zero deleted.
        val scanPathLength = "local:///warehouse/test_schema/t/".length.toLong()
        val firstEntryLength = "local:///warehouse/test_schema/t/ducklake-orphan-1.parquet".length.toLong()
        assertThatThrownBy {
            removeOrphans(
                    schema = "test_schema",
                    table = "t",
                    maxResolvedPathChars = scanPathLength + firstEntryLength + 5L)
        }.isInstanceOfSatisfying(TrinoException::class.java) { failure ->
            assertThat(failure.errorCode).isEqualTo(GENERIC_USER_ERROR.toErrorCode())
            assertThat(failure.message).contains("resolved path-size budget", "no files were deleted")
        }
        assertThat(deletions).isEmpty()
        assertThat(orphan1).exists()
        assertThat(orphan2).exists()

        // Oversized catalog data_path fails closed.
        sql("UPDATE ducklake_metadata SET value = ? WHERE key = 'data_path'", "x".repeat(DucklakeCleanupLimits.MAX_PATH_LENGTH + 1))
        assertThatThrownBy { removeOrphans(schema = null, table = null) }
                .isInstanceOf(DucklakeCatalogCorruptionException::class.java)
        assertThat(deletions).isEmpty()
        assertThat(orphan1).exists()
        assertThat(orphan2).exists()
    }

    @Test
    fun malformedAndAmbiguousOwnershipAndMidListingIoFailClosedBeforeDeletion() {
        val orphan = plantAged("test_schema/t/ducklake-orphan.parquet")

        // Ambiguous schemaPathIsRelative = null on a non-blank schema path for a relative file fails closed.
        retainedOverride = { kind, after, _ ->
            if (kind == DATA && after == null) {
                listOf(DucklakeRetainedFileReference(1L,
                        DucklakeTableFilePathRef(1L, "test_schema/", null, tableId, "t/", true, "ducklake-live.parquet", true)))
            }
            else {
                emptyList()
            }
        }
        assertThatThrownBy { removeOrphans(schema = "test_schema", table = "t") }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("bounded file path", "no files were deleted")
        assertThat(deletions).isEmpty()
        assertThat(orphan).exists()

        // Empty scheduled file path fails closed.
        retainedOverride = null
        scheduledOverride = { after, _ ->
            if (after == null) listOf(DucklakeScheduledFileReference(1L, "", true)) else emptyList()
        }
        assertThatThrownBy { removeOrphans(schema = "test_schema", table = "t") }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("bounded file path", "no files were deleted")
        assertThat(deletions).isEmpty()
        assertThat(orphan).exists()

        // Non-advancing scheduled cursor fails closed instead of looping forever.
        val stuck = DucklakeScheduledFileReference(1L, "scheduled/ducklake-stuck.parquet", true)
        scheduledOverride = { _, limit -> List(limit) { stuck } }
        assertThatThrownBy { removeOrphans(schema = "test_schema", table = "t") }
                .isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                    assertThat(failure.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                    assertThat(failure.message).contains("cursor did not advance", "no files were deleted")
                }
        assertThat(deletions).isEmpty()
        assertThat(orphan).exists()
        scheduledOverride = null

        // Mid-listing IOException after collecting an orphan aborts with zero deletions (no partial prefix).
        val aged = Instant.now().minus(8, ChronoUnit.DAYS)
        val baseFs = nativeLocalFactory.create(SESSION)
        customFileSystem = object : TrinoFileSystem by baseFs {
            override fun listFiles(location: Location): FileIterator = object : FileIterator {
                private var step = 0
                override fun hasNext(): Boolean = true
                override fun next(): FileEntry {
                    if (step++ == 0) {
                        return FileEntry(Location.of("local:///warehouse/test_schema/t/ducklake-orphan.parquet"),
                                3L, aged, Optional.empty())
                    }
                    throw IOException("injected mid-listing failure")
                }
            }
        }
        assertThatThrownBy {
            removeOrphans(schema = "test_schema", table = "t", allowCustomLocalIterator = true)
        }.isInstanceOfSatisfying(TrinoException::class.java) { failure ->
            assertThat(failure.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
            assertThat(failure.message).contains("Failed to list files", "no files were deleted")
        }
        assertThat(deletions).isEmpty()
        assertThat(orphan).exists()

        // A missing root is empty only when a separate probe confirms its absence.
        customFileSystem = object : TrinoFileSystem by baseFs {
            override fun listFiles(location: Location): FileIterator = throw NoSuchFileException(location.toString())
            override fun directoryExists(location: Location): Optional<Boolean> = Optional.of(false)
        }
        removeOrphans(schema = "test_schema", table = "t", allowCustomLocalIterator = true)
        assertThat(deletions).isEmpty()
        customFileSystem = null
    }

    @Test
    fun whitespaceScheduledFilenameProtectsExactFileWithoutProtectingSiblings() {
        val whitespaceFile = plantAged(" ")
        val siblingOrphan = plantAged("test_schema/t/ducklake-orphan.parquet")
        schedule(8001L, " ", relative = true, time = null)

        removeOrphans(schema = null, table = null)

        assertThat(whitespaceFile).exists()
        assertThat(siblingOrphan).doesNotExist()
        assertThat(deletions).containsExactly(Location.of("local:///warehouse/test_schema/t/ducklake-orphan.parquet"))
    }

    @Test
    fun latePageAmbiguousScheduledPathFailsClosedOnDryRunAndLive() {
        val orphan = plantAged("test_schema/t/ducklake-orphan.parquet")
        schedule(9001L, "scheduled/ducklake-ok-1.parquet", relative = true, time = null)
        schedule(9002L, "scheduled/ducklake-ok-2.parquet", relative = true, time = OffsetDateTime.now().plusDays(1))
        // Lands on page 2 with batchSize=2.
        schedule(9003L, "file:///warehouse/../ducklake-ambiguous.parquet", relative = false, time = null)

        for (dryRun in listOf(true, false)) {
            resetCounters()
            assertThatThrownBy { removeOrphans(schema = "test_schema", table = "t", dryRun = dryRun) }
                    .isInstanceOf(TrinoException::class.java)
                    .hasMessageContaining("noncanonical local/Hadoop paths")
                    .hasMessageContaining("no files were deleted")
            assertThat(scheduledCalls).containsExactly(
                    ScheduledCall(null, 2),
                    ScheduledCall(DucklakeScheduledFileReference(9002L, "scheduled/ducklake-ok-2.parquet", true), 2))
            assertThat(directoryExistsCalls).isZero()
            assertThat(listFilesCalls).isZero()
            assertThat(deletions).isEmpty()
            assertThat(orphan).exists()
        }
    }

    private fun newProcedure(
            maxResolvedPathChars: Long = DucklakeRemoveOrphanFilesProcedure.DEFAULT_MAX_RESOLVED_PATH_CHARS,
            allowCustomLocalIterator: Boolean = false,
    ): DucklakeRemoveOrphanFilesProcedure {
        val fsConfig = FileSystemConfig().setLocalEnabled(true)
        val factory = if (allowCustomLocalIterator) {
            object : DucklakeFileSystemFactory {
                override fun create(identity: ConnectorIdentity): TrinoFileSystem = fileSystem
            }
        }
        else {
            val observingFactory = TrinoFileSystemFactory { fileSystem }
            val switching = SwitchingFileSystemFactory { observingFactory }
            DefaultDucklakeFileSystemFactory(
                    switching,
                    mapOf("local" to nativeLocalFactory, "file" to nativeLocalFactory))
        }
        val options = EnumerationOptions(
                maxResolvedPathChars = maxResolvedPathChars,
                allowCustomLocalIterator = allowCustomLocalIterator)
        return DucklakeRemoveOrphanFilesProcedure(
                catalog,
                factory,
                config,
                DucklakeFilePathIdentity(fsConfig),
                fsConfig,
                options,
                localRootOverride = root)
    }

    private fun removeOrphans(
            schema: String?,
            table: String?,
            dryRun: Boolean = false,
            maxResolvedPathChars: Long = DucklakeRemoveOrphanFilesProcedure.DEFAULT_MAX_RESOLVED_PATH_CHARS,
            allowCustomLocalIterator: Boolean = false,
    ) {
        newProcedure(maxResolvedPathChars, allowCustomLocalIterator)
                .removeOrphanFiles(SESSION, AllowAllAccessControl(), schema, table, "7d", dryRun)
    }

    private fun resetCounters() {
        readSessions = 0
        retainedCalls.clear()
        scheduledCalls.clear()
        deletions.clear()
        directoryExistsCalls = 0
        listFilesCalls = 0
    }

    private fun ownParquet(relativeToWarehouse: String, storedPath: String, relative: Boolean = true): Long {
        val file = parquet(relativeToWarehouse)
        age(file)
        rawCatalog.commitInsert(tableId, listOf(DucklakeWriteFragment(storedPath, relative, "parquet",
                Files.size(file), 0L, 1L, emptyList(), emptyMap(), null, null)))
        return rawCatalog.getDataFiles(tableId, rawCatalog.currentSnapshotId).single { it.path == storedPath }.dataFileId
    }

    private fun parquet(relativeToWarehouse: String, query: String = "SELECT 42 AS id"): Path {
        val file = warehouse.resolve(relativeToWarehouse)
        Files.createDirectories(file.parent)
        DucklakeTestCatalogEnvironment.createDuckdbConnection().use { connection ->
            connection.createStatement().use { it.execute("COPY ($query) TO '$file' (FORMAT PARQUET)") }
        }
        return file
    }

    private fun plant(relativeToWarehouse: String): Path {
        val file = warehouse.resolve(relativeToWarehouse)
        Files.createDirectories(file.parent)
        return Files.write(file, byteArrayOf(1, 2, 3))
    }

    private fun plantAged(relativeToWarehouse: String): Path = plant(relativeToWarehouse).also { age(it) }

    private fun age(file: Path) {
        Files.setLastModifiedTime(file, FileTime.from(Instant.now().minus(8, ChronoUnit.DAYS)))
    }

    private fun schedule(id: Long, path: String, relative: Boolean, time: OffsetDateTime?) {
        DriverManager.getConnection(config.getCatalogDatabaseUrl()).use { connection ->
            val sql = if (time == null) {
                "INSERT INTO ducklake_files_scheduled_for_deletion " +
                        "(data_file_id, path, path_is_relative, schedule_start) VALUES (?, ?, ?, NULL)"
            }
            else {
                "INSERT INTO ducklake_files_scheduled_for_deletion " +
                        "(data_file_id, path, path_is_relative, schedule_start) VALUES (?, ?, ?, CAST(? AS TIMESTAMPTZ))"
            }
            connection.prepareStatement(sql).use { statement ->
                statement.setLong(1, id)
                statement.setString(2, path)
                statement.setBoolean(3, relative)
                if (time != null) statement.setString(4, time.toString())
                statement.executeUpdate()
            }
        }
    }

    private fun sql(query: String, vararg arguments: Any) {
        DriverManager.getConnection(config.getCatalogDatabaseUrl()).use { connection ->
            connection.prepareStatement(query).use { statement ->
                arguments.forEachIndexed { index, value -> statement.setObject(index + 1, value) }
                statement.executeUpdate()
            }
        }
    }

    private data class RetainedCall(val kind: DucklakeFileKind, val after: Long?, val limit: Int)
    private data class ScheduledCall(val after: DucklakeScheduledFileReference?, val limit: Int)
}
