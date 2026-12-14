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
import dev.brikk.ducklake.catalog.DucklakeFileKind
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakeRetainedFileReference
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.catalog.TableColumnSpec
import dev.brikk.ducklake.catalog.TableLocationSpec
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.security.ConnectorIdentity
import io.trino.testing.TestingConnectorSession
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.IOException
import java.io.StringReader
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.attribute.FileTime
import java.sql.DriverManager
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.MILLISECONDS
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger

class TestDucklakeCatalogMaintenanceImports {
    @TempDir
    lateinit var tempDir: Path

    private val session = TestingConnectorSession.builder().setIdentity(ConnectorIdentity.ofUser("maint_user")).build()
    private val fsConfig = FileSystemConfig().setLocalEnabled(true)
    private val accessControl = AllowAllAccessControl()
    private val registry = DucklakeStorageRootRegistry()
    private val factory by lazy { DefaultDucklakeFileSystemFactory(LocalFileSystemFactory(tempDir)) }

    @Test
    fun nativeSweepProtectsFilesImportedAndScheduledThroughAnAlias() {
        val config = catalogConfig("warehouse")
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog ->
            val tableId = createTable(catalog)
            val dir = Files.createDirectories(tempDir.resolve("warehouse/s/t"))
            Files.createSymbolicLink(tempDir.resolve("alias"), dir)
            val retained = agedParquet(dir.resolve("ducklake-retained.parquet"))
            val orphan = agedParquet(dir.resolve("ducklake-orphan.parquet"))
            val scheduled = agedParquet(dir.resolve("ducklake-queued.parquet"))
            val importedPath = "local:///alias/${retained.fileName}"
            addFiles(catalog, config, importedPath)
            assertThat(catalog.getDataFiles(tableId, catalog.currentSnapshotId).single().path).isEqualTo(importedPath)
            schedule(config, 7001, "file:///alias/${scheduled.fileName}")
            schedule(config, 7002, "file:///alias/missing/ducklake-queued.parquet")

            val sweep = sweepProcedure("self_cat", catalog, config)
            sweep.removeOrphanFiles(session, accessControl, "s", "t", "7d", false)

            assertThat(retained).exists()
            assertThat(scheduled).exists()
            assertThat(orphan).doesNotExist()

            Files.createSymbolicLink(tempDir.resolve("dangling"), tempDir.resolve("absent"))
            schedule(config, 7003, "file:///dangling/ducklake-queued.parquet")
            val laterOrphan = agedParquet(dir.resolve("ducklake-later-orphan.parquet"))
            assertTrinoExceptionThrownBy {
                sweep.removeOrphanFiles(session, accessControl, "s", "t", "7d", false)
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Cannot verify native local path identity")
            assertThat(laterOrphan).exists()
        }
    }

    @Test
    fun nativeSweepProtectsHardlinksToRetainedAndScheduledFiles() {
        val config = catalogConfig("warehouse")
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog ->
            createTable(catalog)
            val dir = Files.createDirectories(tempDir.resolve("warehouse/s/t"))
            val retained = agedParquet(tempDir.resolve("retained.parquet"))
            val scheduled = agedParquet(tempDir.resolve("scheduled.parquet"))
            val retainedAlias = Files.createLink(dir.resolve("ducklake-retained-alias.parquet"), retained)
            val scheduledAlias = Files.createLink(dir.resolve("ducklake-scheduled-alias.parquet"), scheduled)
            val orphan = agedParquet(dir.resolve("ducklake-orphan.parquet"))
            assertThat(retainedAlias.toRealPath()).isNotEqualTo(retained.toRealPath())
            assertThat(Files.isSameFile(retainedAlias, retained)).isTrue()
            addFiles(catalog, config, "local:///retained.parquet")
            schedule(config, 7001, "file:///scheduled.parquet")

            sweepProcedure("self_cat", catalog, config).removeOrphanFiles(session, accessControl, "s", "t", "7d", false)

            assertThat(retainedAlias).exists()
            assertThat(scheduledAlias).exists()
            assertThat(orphan).doesNotExist()
        }
    }

    @Test
    fun nativeSweepRefusesAliasOfRetainedSiblingLanceDirectory() {
        val warehouse = Files.createDirectory(tempDir.resolve("warehouse")).toRealPath()
        val alias = Files.createDirectories(warehouse.resolve("ducklake-alias.lance")).toRealPath()
        val member = agedParquet(Files.createDirectory(alias.resolve("data")).resolve("part-0.lance"))
        val orphan = agedParquet(warehouse.resolve("ducklake-unrelated.parquet"))
        val siblingConfig = catalogConfig("sibling")
        JdbcDucklakeCatalog(siblingConfig.toCatalogConfig()).use { sibling ->
            val tableId = createTable(sibling)
            val dataset = Files.createDirectories(tempDir.resolve("sibling/ducklake-retained.lance")).toRealPath()
            val retained = agedParquet(Files.createDirectory(dataset.resolve("data")).resolve("part-0.lance"))
            sibling.commitInsert(tableId, listOf(DucklakeWriteFragment("local:///sibling/ducklake-retained.lance",
                    false, "lance", Files.size(retained), 0L, 1L, emptyList(), emptyMap(), null, null)))
            val handle = handle("sibling_cat", sibling, siblingConfig)
            handle.register()
            try {
                assertThat(alias).isNotEqualTo(dataset)
                val visited = mutableSetOf<Path>()
                val simulatedBindMount = DucklakeLocalPathIdentity { path ->
                    visited.add(path)
                    // A directory bind mount preserves the file key but has its own real path.
                    Files.readAttributes(if (path == alias) dataset else path, BasicFileAttributes::class.java, NOFOLLOW_LINKS)
                }
                assertTrinoExceptionThrownBy { sweepWarehouse(DucklakeFilePathIdentity(fsConfig, simulatedBindMount)) }
                        .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("overlaps DuckLake catalog 'sibling_cat'")
                assertThat(visited).contains(alias, warehouse, tempDir.toRealPath(), warehouse.root)
                assertThat(member).exists()
                assertThat(orphan).exists()

                val unknownAncestor = DucklakeLocalPathIdentity { path ->
                    if (path == alias) throw IOException("ancestor identity unavailable")
                    Files.readAttributes(path, BasicFileAttributes::class.java, NOFOLLOW_LINKS)
                }
                assertTrinoExceptionThrownBy { sweepWarehouse(DucklakeFilePathIdentity(fsConfig, unknownAncestor)) }
                        .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("candidate ancestor directories")
                assertThat(member).exists()
                assertThat(orphan).exists()

                // Without the simulated alias the two datasets have different directory keys.
                sweepWarehouse(DucklakeFilePathIdentity(fsConfig))
                assertThat(member).doesNotExist()
                assertThat(orphan).doesNotExist()
                assertThat(retained).exists()
            }
            finally {
                handle.unregister()
            }
        }
    }

    private fun sweepWarehouse(pathIdentity: DucklakeFilePathIdentity) {
        val root = "local:///warehouse/"
        sweepProcedure("self_cat", stubOrphanSweepCatalog(root), sweepConfig().setDataPath(root), pathIdentity)
                .removeOrphanFiles(session, accessControl, null, null, "7d", false)
    }

    @Test
    fun nativeSweepRefusesNestedMountOfSiblingLanceSubdirectory() {
        val warehouse = Files.createDirectory(tempDir.resolve("warehouse")).toRealPath()
        val mountPoint = Files.createDirectories(warehouse.resolve("ducklake-alias.lance/data with space\tand\nnewline"))
        val candidate = agedParquet(mountPoint.resolve("part-0.lance"))
        val orphan = agedParquet(warehouse.resolve("ducklake-unrelated.parquet"))
        withRetainedLanceDirectory { data, retained ->
            val covering = noBindMounts()
            val nested = mountRecord(3, 1, data, mountPoint)
            val reads = AtomicInteger()
            val mountTables = listOf(
                    DucklakeLocalMountTable { StringReader(covering + nested) },
                    DucklakeLocalMountTable {
                        StringReader(if (reads.getAndIncrement() == 0) covering else covering + nested)
                    })
            for (mountTable in mountTables) {
                assertTrinoExceptionThrownBy { sweepWarehouse(mountTable) }
                        .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("mounted filesystem subtree", mountPoint.toString())
                assertThat(candidate).exists()
                assertThat(orphan).exists()
                assertThat(retained).exists()
            }
            assertThat(reads.get()).isEqualTo(2)

            val nestedFilesystem = mountRecord(3, 1, Path.of("/"), mountPoint)
            assertTrinoExceptionThrownBy {
                sweepWarehouse(DucklakeLocalMountTable { StringReader(covering + nestedFilesystem) })
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("nested mount", mountPoint.toString())
            assertThat(candidate).exists()
            assertThat(orphan).exists()

            sweepWarehouse(DucklakeLocalMountTable { StringReader(covering) })
            assertThat(candidate).doesNotExist()
            assertThat(orphan).doesNotExist()
            assertThat(retained).exists()
        }
    }

    @Test
    fun nativeSweepRefusesRootAndReverseSubtreeMounts() {
        val alias = Files.createDirectories(tempDir.resolve("warehouse/ducklake-alias.lance")).toRealPath()
        val member = agedParquet(alias.resolve("part-0.lance"))
        val orphan = agedParquet(alias.resolve("ducklake-unrelated.parquet"))
        val sweepRoot = "local:///warehouse/ducklake-alias.lance/"
        withRetainedLanceDirectory { data, retained ->
            val covering = noBindMounts()
            // The first alias would expose the sibling's dataset at the scan root. The second
            // exposes the scan tree at a retained directory elsewhere in the namespace.
            val aliases = listOf(
                    data to alias,
                    data to alias.parent,
                    alias to data,
                    Path.of("/elsewhere/on/same/device/lance/data") to tempDir.resolve("unrelated-destination"))
            for ((sourceRoot, destination) in aliases) {
                val record = mountRecord(3, 1, sourceRoot, destination)
                assertTrinoExceptionThrownBy {
                    sweepWarehouse(DucklakeLocalMountTable { StringReader(covering + record) }, sweepRoot)
                }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining(
                        "mounted filesystem subtree", sourceRoot.toString(), destination.toString())
                assertThat(member).exists()
                assertThat(orphan).exists()
                assertThat(retained).exists()
            }

            val exactRootMount = mountRecord(3, 1, Path.of("/"), alias)
            assertTrinoExceptionThrownBy {
                sweepWarehouse(DucklakeLocalMountTable { StringReader(covering + exactRootMount) }, sweepRoot)
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("mount at native local sweep root", alias.toString())
            assertThat(member).exists()
            assertThat(orphan).exists()
            assertThat(retained).exists()

            sweepWarehouse(DucklakeLocalMountTable { StringReader(covering) }, sweepRoot)
            assertThat(member).doesNotExist()
            assertThat(orphan).doesNotExist()
            assertThat(retained).exists()
        }
    }

    private fun withRetainedLanceDirectory(action: (Path, Path) -> Unit) {
        val siblingConfig = catalogConfig("sibling")
        JdbcDucklakeCatalog(siblingConfig.toCatalogConfig()).use { sibling ->
            val dataset = Files.createDirectories(tempDir.resolve("sibling/ducklake-retained.lance"))
            val data = Files.createDirectory(dataset.resolve("data"))
            val retained = agedParquet(data.resolve("part-0.lance"))
            val tableId = createTable(sibling)
            sibling.commitInsert(tableId, listOf(DucklakeWriteFragment("local:///sibling/ducklake-retained.lance",
                    false, "lance", Files.size(retained), 0L, 1L, emptyList(), emptyMap(), null, null)))
            val handle = handle("sibling_cat", sibling, siblingConfig)
            handle.register()
            try {
                action(data, retained)
            }
            finally {
                handle.unregister()
            }
        }
    }

    @Test
    fun nativeSweepRequiresVerifiableMountInfo() {
        val warehouse = Files.createDirectory(tempDir.resolve("warehouse"))
        val orphan = agedParquet(warehouse.resolve("ducklake-orphan.parquet"))
        val mountTables = listOf(
                DucklakeLocalMountTable { throw IOException("mountinfo unavailable") },
                DucklakeLocalMountTable { StringReader("incomplete mount table") },
                DucklakeLocalMountTable { StringReader("1 0 0:1 / /invalid\\057escape rw - ext4 /dev/source rw\n") },
                DucklakeLocalMountTable { StringReader("1 0 0:1 /invalid\\057source / rw - ext4 /dev/source rw\n") })
        for (mountTable in mountTables) {
            assertTrinoExceptionThrownBy { sweepWarehouse(mountTable) }
                    .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("cannot verify mount table")
            assertThat(orphan).exists()
        }
        for (fileSystemType in listOf("nfs", "cifs", "fuse.sshfs", "overlay", "unknownfs")) {
            val backing = "3 1 0:80 / ${escapeMountPath(tempDir.toRealPath())} rw - $fileSystemType source rw\n"
            assertTrinoExceptionThrownBy { sweepWarehouse(DucklakeLocalMountTable { StringReader(noBindMounts() + backing) }) }
                    .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("unsupported filesystem '$fileSystemType'")
            assertThat(orphan).exists()
        }
    }

    @Test
    fun nativeSweepRefusesSeparateNfsMountsOfSameExport() {
        val sweepDir = Files.createDirectories(tempDir.resolve("nfs-a/warehouse")).toRealPath()
        val candidate = agedParquet(sweepDir.resolve("ducklake-shared.parquet"))
        val siblingConfig = catalogConfig("nfs-b/warehouse")
        val siblingDir = tempDir.resolve("nfs-b/warehouse").toRealPath()
        val retained = agedParquet(siblingDir.resolve(candidate.fileName))
        // Model separate nosharecache mounts: the same export-relative filename has distinct file keys.
        assertThat(Files.isSameFile(candidate, retained)).isFalse()
        JdbcDucklakeCatalog(siblingConfig.toCatalogConfig()).use { sibling ->
            createTable(sibling)
            addFiles(sibling, siblingConfig, "local:///nfs-b/warehouse/ducklake-shared.parquet")
            val handle = handle("sibling_cat", sibling, siblingConfig)
            handle.register()
            try {
                val sweepRoot = "local:///nfs-a/warehouse/"
                val left = nfsMountRecord(5, sweepDir.parent)
                val right = nfsMountRecord(6, siblingDir.parent)
                val mounts = noBindMounts() + left + right
                assertTrinoExceptionThrownBy {
                    sweepWarehouse(DucklakeLocalMountTable { StringReader(mounts) }, sweepRoot)
                }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("unsupported filesystem 'nfs4'", sweepDir.toString())
                assertThat(candidate).exists()
                assertThat(retained).exists()

                assertTrinoExceptionThrownBy {
                    sweepWarehouse(DucklakeLocalMountTable { StringReader(noBindMounts() + right) }, sweepRoot)
                }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("unsupported filesystem 'nfs4'", siblingDir.toString())
                assertThat(candidate).exists()
                assertThat(retained).exists()

                val reads = AtomicInteger()
                val lateSiblingMount = DucklakeLocalMountTable {
                    StringReader(if (reads.getAndIncrement() == 0) noBindMounts() else noBindMounts() + right)
                }
                assertTrinoExceptionThrownBy { sweepWarehouse(lateSiblingMount, sweepRoot) }
                        .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("unsupported filesystem 'nfs4'", siblingDir.toString())
                assertThat(reads.get()).isEqualTo(2)
                assertThat(candidate).exists()
                assertThat(retained).exists()

                sweepWarehouse(DucklakeLocalMountTable { StringReader(noBindMounts()) }, sweepRoot)
                assertThat(candidate).doesNotExist()
                assertThat(retained).exists()
            }
            finally {
                handle.unregister()
            }
        }
    }

    private fun nfsMountRecord(id: Int, destination: Path): String =
        "$id 1 0:${70 + id} / ${escapeMountPath(destination)} rw - nfs4 server:/export rw,vers=4.2,nosharecache\n"

    private fun mountRecord(id: Int, parent: Int, sourceRoot: Path, destination: Path): String =
        "$id $parent 0:1 ${escapeMountPath(sourceRoot)} ${escapeMountPath(destination)} rw shared:1 - ext4 /dev/source rw\n"

    private fun noBindMounts(): String =
        mountRecord(1, 0, Path.of("/"), Path.of("/")) +
                "4 1 0:5 net:[123] /run/netns/unrelated rw - nsfs nsfs rw\n"

    private fun escapeMountPath(path: Path): String =
        path.toString().replace("\\", "\\134").replace(" ", "\\040").replace("\t", "\\011").replace("\n", "\\012")

    private fun sweepWarehouse(mountTable: DucklakeLocalMountTable, root: String = "local:///warehouse/") {
        sweepProcedure("self_cat", stubOrphanSweepCatalog(root), sweepConfig().setDataPath(root),
                options = DucklakeRemoveOrphanFilesProcedure.EnumerationOptions(localMountTable = mountTable))
                .removeOrphanFiles(session, accessControl, null, null, "7d", false)
    }

    @Test
    fun siblingSchemaRenameKeepsIsolationButMovingAnOwnersPathRefusesSweep() {
        val sweepDir = Files.createDirectory(tempDir.resolve("warehouse"))
        val orphan = agedParquet(sweepDir.resolve("ducklake-orphan.parquet"))
        val siblingConfig = catalogConfig("sibling")
        JdbcDucklakeCatalog(siblingConfig.toCatalogConfig()).use { sibling ->
            val tableId = createTable(sibling)
            val before = checkNotNull(sibling.getSchema("s", sibling.currentSnapshotId))
            val dir = Files.createDirectories(tempDir.resolve("sibling/s/t"))
            val retained = agedParquet(dir.resolve("ducklake-retained.parquet"))
            sibling.commitInsert(tableId, listOf(DucklakeWriteFragment(retained.fileName.toString(),
                    true, "parquet", Files.size(retained), 0L, 1L, emptyList(), emptyMap(), null, null)))
            sibling.renameSchema("s", "renamed")
            val after = checkNotNull(sibling.getSchema("renamed", sibling.currentSnapshotId))
            assertThat(after.schemaId).isNotEqualTo(before.schemaId)
            assertThat(after.path).isEqualTo(before.path)

            val handle = handle("sibling_cat", sibling, siblingConfig)
            handle.register()
            try {
                val sweepRoot = "local:///warehouse/"
                val sweep = sweepProcedure("self_cat", stubOrphanSweepCatalog(sweepRoot), sweepConfig().setDataPath(sweepRoot))
                sweep.removeOrphanFiles(session, accessControl, null, null, "7d", false)
                assertThat(orphan).doesNotExist()
                assertThat(retained).exists()

                changeSchemaLocation(siblingConfig, after.schemaId)
                val laterOrphan = agedParquet(sweepDir.resolve("ducklake-later-orphan.parquet"))
                assertThatThrownBy {
                    sweep.removeOrphanFiles(session, accessControl, null, null, "7d", false)
                }.isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                    assertThat(it.cause).hasMessageContaining("Storage location changed across retained owner versions")
                }
                assertThat(laterOrphan).exists()
            }
            finally {
                handle.unregister()
            }
        }
    }

    private fun changeSchemaLocation(config: DucklakeConfig, schemaId: Long) {
        DriverManager.getConnection(config.getCatalogDatabaseUrl()).use { connection ->
            connection.prepareStatement("UPDATE ducklake_schema SET path = 'moved/' WHERE schema_id = ?").use {
                it.setLong(1, schemaId)
                check(it.executeUpdate() == 1)
            }
        }
    }

    @Test
    fun siblingAddFilesWaitsThroughFinalCheckAndRechecksTheFileAfterDeletion() {
        val sweepDir = Files.createDirectory(tempDir.resolve("warehouse"))
        val orphan = agedParquet(sweepDir.resolve("ducklake-orphan.parquet"))
        val config = catalogConfig("sibling")
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { sibling ->
            val tableId = createTable(sibling)
            val preImportHead = sibling.currentSnapshotId
            val finalCheck = CountDownLatch(1)
            val finishFinalCheck = CountDownLatch(1)
            val importTargetRead = CountDownLatch(1)
            val observed = siblingWithBarriers(sibling, finalCheck, finishFinalCheck, importTargetRead)
            val handle = handle("sibling_cat", observed, config)
            handle.register()
            try {
                assertImportWaitsForDeletion(observed, config, finalCheck, finishFinalCheck, importTargetRead)
                assertThat(orphan).doesNotExist()
                assertThat(sibling.currentSnapshotId).isEqualTo(preImportHead)
                assertThat(sibling.getDataFiles(tableId, preImportHead)).isEmpty()
            }
            finally {
                handle.unregister()
            }
        }
    }

    private fun assertImportWaitsForDeletion(
            sibling: DucklakeCatalog,
            config: DucklakeConfig,
            finalCheck: CountDownLatch,
            finishFinalCheck: CountDownLatch,
            importTargetRead: CountDownLatch,
    ) {
        val sweepRoot = "local:///warehouse/"
        val sweep = sweepProcedure("self_cat", stubOrphanSweepCatalog(sweepRoot), sweepConfig().setDataPath(sweepRoot))
        Executors.newFixedThreadPool(2).use { executor ->
            val deletion = executor.submit { sweep.removeOrphanFiles(session, accessControl, null, null, "7d", false) }
            try {
                assertThat(finalCheck.await(10, SECONDS)).isTrue()
                val importing = executor.submit<Throwable?> {
                    runCatching { addFiles(sibling, config, "${sweepRoot}ducklake-orphan.parquet") }.exceptionOrNull()
                }
                assertThat(importTargetRead.await(10, SECONDS)).isTrue()
                assertThatThrownBy { importing.get(200, MILLISECONDS) }.isInstanceOf(TimeoutException::class.java)
                finishFinalCheck.countDown()
                deletion.get(10, SECONDS)
                assertThat(importing.get(10, SECONDS)).isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(INVALID_PROCEDURE_ARGUMENT.toErrorCode())
                    assertThat(it.message).contains("File does not exist")
                }
            }
            finally {
                finishFinalCheck.countDown()
            }
        }
    }

    private fun siblingWithBarriers(
            sibling: DucklakeCatalog,
            finalCheck: CountDownLatch,
            finishFinalCheck: CountDownLatch,
            importTargetRead: CountDownLatch,
    ): DucklakeCatalog = object : DucklakeCatalog by sibling {
        private val dataChecks = AtomicInteger()

        override fun listRetainedFileReferencePage(
                kind: DucklakeFileKind,
                afterFileId: Long?,
                limit: Int,
        ): List<DucklakeRetainedFileReference> {
            if (kind == DucklakeFileKind.DATA && dataChecks.incrementAndGet() == 2) {
                finalCheck.countDown()
                check(finishFinalCheck.await(10, SECONDS)) { "Timed out waiting to release the final check" }
            }
            return sibling.listRetainedFileReferencePage(kind, afterFileId, limit)
        }

        override fun getPartitionSpecs(tableId: Long, snapshotId: Long): List<DucklakePartitionSpec> =
            sibling.getPartitionSpecs(tableId, snapshotId).also { importTargetRead.countDown() }
    }

    private fun addFiles(catalog: DucklakeCatalog, config: DucklakeConfig, path: String) {
        DucklakeAddFilesProcedure(catalog, factory, DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                DucklakePathResolver(catalog, config), FileFormatDataSourceStats(), ParquetReaderConfig(), registry)
                .addFiles(session, accessControl, "s", "t", listOf(path), false, false, false, "parquet")
    }

    private fun handle(name: String, catalog: DucklakeCatalog, config: DucklakeConfig) =
        DucklakeCatalogStorageRootHandle(registry, "node-1", name, catalog, config, emptyMap(), fsConfig, factory,
                ownerHistoryCheckOverride = if (config.getCatalogDatabaseUrl() == null) ({ _, _, _ -> }) else null)

    private fun sweepProcedure(
            name: String,
            catalog: DucklakeCatalog,
            config: DucklakeConfig,
            pathIdentity: DucklakeFilePathIdentity = DucklakeFilePathIdentity(fsConfig),
            options: DucklakeRemoveOrphanFilesProcedure.EnumerationOptions =
                DucklakeRemoveOrphanFilesProcedure.EnumerationOptions(),
    ) =
        DucklakeRemoveOrphanFilesProcedure(
                catalog, factory, config, pathIdentity, fsConfig, handle(name, catalog, config), options)

    private fun sweepConfig() = DucklakeConfig()
            .setMaintenanceAdminUsers("maint_user").setRemoveOrphanFilesStorageRootOwnership("dedicated")

    private fun catalogConfig(warehouse: String): DucklakeConfig {
        val fixture = DucklakeTestCatalogEnvironment.createLocalCatalog(tempDir.resolve("$warehouse.db"), tempDir.resolve(warehouse))
        val location = "local:///$warehouse/"
        DriverManager.getConnection(fixture.getCatalogDatabaseUrl()).use { connection ->
            connection.prepareStatement("UPDATE ducklake_metadata SET value = ? WHERE key = 'data_path'").use {
                it.setString(1, location)
                check(it.executeUpdate() == 1)
            }
        }
        return sweepConfig().setCatalogDatabaseUrl(fixture.getCatalogDatabaseUrl()).setDataPath(location)
    }

    private fun createTable(catalog: DucklakeCatalog): Long {
        catalog.createSchema("s")
        catalog.createTable("s", "t", listOf(TableColumnSpec.leaf("id", "int32", true)), null, TableLocationSpec("t/", true))
        return checkNotNull(catalog.getTable("s", "t", catalog.currentSnapshotId)).tableId
    }

    private fun agedParquet(file: Path): Path {
        DucklakeTestCatalogEnvironment.createDuckdbConnection().use { connection ->
            connection.createStatement().use { it.execute("COPY (SELECT 42 AS id) TO '$file' (FORMAT PARQUET)") }
        }
        Files.setLastModifiedTime(file, FileTime.from(Instant.EPOCH))
        return file
    }

    private fun schedule(config: DucklakeConfig, id: Long, path: String) {
        DriverManager.getConnection(config.getCatalogDatabaseUrl()).use { connection ->
            connection.prepareStatement("INSERT INTO ducklake_files_scheduled_for_deletion " +
                    "(data_file_id, path, path_is_relative, schedule_start) VALUES (?, ?, false, NULL)").use {
                it.setLong(1, id)
                it.setString(2, path)
                it.executeUpdate()
            }
        }
    }
}
