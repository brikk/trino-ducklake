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
import dev.brikk.ducklake.catalog.DucklakeScheduledFileEntry
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.catalog.TableColumnSpec
import dev.brikk.ducklake.catalog.TableLocationSpec
import io.airlift.units.Duration
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.TrinoException
import io.trino.spi.security.ConnectorIdentity
import io.trino.testing.connector.TestingConnectorSession.SESSION
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.FileNotFoundException
import java.io.IOException
import java.nio.file.AccessDeniedException
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.sql.DriverManager
import java.time.Instant
import java.time.OffsetDateTime
import java.util.Optional

/**
 * Fault-injection tests for scheduled deletion against real metadata and native-local storage.
 */
class TestDucklakeMaintenanceIoErrorHandling {
    @TempDir
    lateinit var root: Path
    private lateinit var warehouse: Path
    private lateinit var config: DucklakeConfig
    private lateinit var catalog: DucklakeCatalog
    private lateinit var nativeFileSystem: TrinoFileSystem
    private var tableId = 0L
    private val tableLocation = Location.of("local:///warehouse/test_schema/t/")
    private val oldScheduleTime = OffsetDateTime.parse("2020-01-01T00:00:00.123456Z")

    @BeforeEach
    fun setUp() {
        warehouse = Files.createDirectories(root.resolve("warehouse"))
        config = DucklakeTestCatalogEnvironment.createLocalCatalog(root.resolve("catalog.db"), warehouse)
                .setMaintenanceMinRetention(Duration.valueOf("0s"))
                .setMaintenanceAdminUsers("user")
                .setCleanupBatchSize(8)
                .setCleanupMaxReferenceFiles(64)
        sql("UPDATE ducklake_metadata SET value = 'local:///warehouse/' WHERE key = 'data_path'")
        catalog = JdbcDucklakeCatalog(config.toCatalogConfig())
        catalog.createSchema("test_schema")
        catalog.createTable(
                "test_schema",
                "t",
                listOf(TableColumnSpec.leaf("id", "int32", true)),
                null,
                TableLocationSpec(tableLocation.toString(), false))
        tableId = catalog.getTable("test_schema", "t", catalog.currentSnapshotId)!!.tableId
        nativeFileSystem = LocalFileSystemFactory(root).create(SESSION)
    }

    @AfterEach
    fun tearDown() {
        if (::catalog.isInitialized) catalog.close()
    }

    // ---- RV-26a: cleanup_old_files ----

    @Test
    fun cleanupOldFilesFailsOnPartialDeleteIoExceptionWhilePreservingReclaimedProgress() {
        val owned = ownParquet("owned.parquet")
        val ok = plant("ok.parquet")
        val denied = plant("denied.parquet")
        val ioFail = plant("io-fail.parquet")
        schedule(9001, "owned.parquet")
        schedule(9002, "ok.parquet")
        schedule(9003, "denied.parquet")
        schedule(9004, "io-fail.parquet")
        val before = queued()

        val accessDenied = AccessDeniedException("permission denied")
        val diskError = IOException("disk I/O failure")
        val faultFs = FaultInjectingFileSystem(nativeFileSystem).apply {
            onDeleteFile = { location ->
                when (location) {
                    Location.of("local:///warehouse/denied.parquet") -> throw accessDenied
                    Location.of("local:///warehouse/io-fail.parquet") -> throw diskError
                    else -> nativeFileSystem.deleteFile(location)
                }
            }
        }

        assertThatThrownBy { runCleanup(faultFs) }.isInstanceOfSatisfying(TrinoException::class.java) { failure ->
            assertThat(failure.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
            assertThat(failure.message).contains(
                    "failed to delete 2 of 3",
                    "reclaimed 1",
                    "cancelled 1",
                    "local:///warehouse/denied.parquet")
            assertThat(failure.cause).isSameAs(accessDenied)
            assertThat(failure.suppressed).containsExactly(diskError)
        }

        assertThat(owned).isRegularFile()
        assertThat(ok).doesNotExist()
        assertThat(denied).isRegularFile()
        assertThat(ioFail).isRegularFile()
        assertThat(queued()).containsExactly(before[2], before[3])

        // Once the transient/permission fault is resolved, retrying drains the remaining failed entries.
        faultFs.onDeleteFile = null
        runCleanup(faultFs)

        assertThat(owned).isRegularFile()
        assertThat(denied).doesNotExist()
        assertThat(ioFail).doesNotExist()
        assertThat(queued()).isEmpty()
    }

    @Test
    fun cleanupOldFilesTreatsNotFoundDeleteAsReclaimedAndSucceeds() {
        val untouched = ownParquet("untouched.parquet")
        val present = plant("present.parquet")
        schedule(9001, "native-missing.parquet")
        schedule(9002, "fnf-missing.parquet")
        schedule(9003, "nsfe-missing.parquet")
        schedule(9004, "present.parquet")

        val faultFs = FaultInjectingFileSystem(nativeFileSystem).apply {
            onDeleteFile = { location ->
                when (location) {
                    Location.of("local:///warehouse/fnf-missing.parquet") -> throw FileNotFoundException("already gone")
                    Location.of("local:///warehouse/nsfe-missing.parquet") -> throw NoSuchFileException("already gone")
                    else -> nativeFileSystem.deleteFile(location)
                }
            }
        }

        runCleanup(faultFs)

        assertThat(present).doesNotExist()
        assertThat(untouched).isRegularFile()
        assertThat(queued()).isEmpty()
        assertThat(faultFs.deletedFiles).containsExactly(
                Location.of("local:///warehouse/native-missing.parquet"),
                Location.of("local:///warehouse/fnf-missing.parquet"),
                Location.of("local:///warehouse/nsfe-missing.parquet"),
                Location.of("local:///warehouse/present.parquet"))
    }

    @Test
    fun cleanupOldFilesDoesNotTreatWrappedFileNotFoundCauseAsReclaimed() {
        val file = plant("still-present.parquet")
        schedule(9001, "still-present.parquet")
        val before = queued()
        val wrapped = IOException("storage credentials missing", FileNotFoundException("/etc/creds.json"))
        val faultFs = FaultInjectingFileSystem(nativeFileSystem).apply {
            onDeleteFile = { throw wrapped }
        }

        assertThatThrownBy { runCleanup(faultFs) }.isInstanceOfSatisfying(TrinoException::class.java) { failure ->
            assertThat(failure.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
            assertThat(failure.cause).isSameAs(wrapped)
        }

        assertThat(file).isRegularFile()
        assertThat(queued()).containsExactlyElementsOf(before)
    }

    @Test
    fun cleanupOldFilesFailsOnDirectoryDeleteIoExceptionWhileSiblingSucceeds() {
        val dirFile = plant("dir-fail.lance/data/part.lance")
        val ok = plant("ok.parquet")
        schedule(9001, "dir-fail.lance")
        schedule(9002, "ok.parquet")
        val before = queued()

        val ioFailure = IOException("directory delete failed")
        val faultFs = FaultInjectingFileSystem(nativeFileSystem).apply {
            onDeleteDirectory = { throw ioFailure }
        }
        assertThatThrownBy { runCleanup(faultFs) }.isInstanceOfSatisfying(TrinoException::class.java) { failure ->
            assertThat(failure.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
            assertThat(failure.cause).isSameAs(ioFailure)
        }
        assertThat(ok).doesNotExist()
        assertThat(dirFile).isRegularFile()
        assertThat(queued()).containsExactly(before.first())
    }

    @Test
    fun cleanupOldFilesDirectoryNotFoundReclaimsOnlyWhenDirectoryIsAbsent() {
        val dirFile = plant("dir-absent.lance/data/part.lance")
        schedule(9001, "dir-absent.lance")
        val before = queued()
        val dirLocation = Location.of("local:///warehouse/dir-absent.lance")

        // FileNotFoundException while directory still exists (e.g. child vanished mid-walk) must fail.
        val childVanished = FileNotFoundException("child vanished during recursive walk")
        val faultFs = FaultInjectingFileSystem(nativeFileSystem).apply {
            onDeleteDirectory = { throw childVanished }
        }
        assertThatThrownBy { runCleanup(faultFs) }.isInstanceOfSatisfying(TrinoException::class.java) { failure ->
            assertThat(failure.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
            assertThat(failure.cause).isSameAs(childVanished)
        }
        assertThat(dirFile).isRegularFile()
        assertThat(queued()).containsExactly(before.first())

        // When the directory is actually absent (directoryExists == Optional.of(false)), it counts as reclaimed.
        var postDeleteProbedFalse = false
        faultFs.onDeleteDirectory = { location ->
            assertThat(location).isEqualTo(dirLocation)
            nativeFileSystem.deleteDirectory(location)
            throw NoSuchFileException("directory already deleted concurrently")
        }
        faultFs.onDirectoryExists = { location ->
            nativeFileSystem.directoryExists(location).also { exists ->
                if (location == dirLocation && exists == Optional.of(false)) postDeleteProbedFalse = true
            }
        }
        runCleanup(faultFs)
        assertThat(postDeleteProbedFalse).isTrue()
        assertThat(warehouse.resolve("dir-absent.lance")).doesNotExist()
        assertThat(queued()).isEmpty()
    }

    @Test
    fun cleanupOldFilesDirectoryNotFoundWithInconclusiveProbeLeavesRowQueued() {
        val remaining = plant("dir-inconclusive.lance/data/part-1.lance")
        schedule(9001, "dir-inconclusive.lance")
        val before = queued()
        val dirLocation = Location.of("local:///warehouse/dir-inconclusive.lance")

        for (error in listOf(FileNotFoundException("child vanished"), NoSuchFileException("child vanished"))) {
            var deleteAttempted = false
            val faultFs = FaultInjectingFileSystem(nativeFileSystem).apply {
                onDirectoryExists = { location ->
                    if (location == dirLocation && deleteAttempted) Optional.empty()
                    else nativeFileSystem.directoryExists(location)
                }
                onDeleteDirectory = {
                    deleteAttempted = true
                    throw error
                }
            }
            assertThatThrownBy { runCleanup(faultFs) }.isInstanceOfSatisfying(TrinoException::class.java) { failure ->
                assertThat(failure.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                assertThat(failure.cause).isSameAs(error)
            }
            assertThat(remaining).isRegularFile()
            assertThat(queued()).containsExactlyElementsOf(before)
        }

        // Control: explicit Optional.of(false) after directory deletion counts as reclaimed.
        var deleteAttempted = false
        val controlFs = FaultInjectingFileSystem(nativeFileSystem).apply {
            onDirectoryExists = { location ->
                if (location == dirLocation && deleteAttempted) Optional.of(false)
                else nativeFileSystem.directoryExists(location)
            }
            onDeleteDirectory = { location ->
                deleteAttempted = true
                nativeFileSystem.deleteDirectory(location)
                throw FileNotFoundException("already removed")
            }
        }
        runCleanup(controlFs)
        assertThat(warehouse.resolve("dir-inconclusive.lance")).doesNotExist()
        assertThat(queued()).isEmpty()
    }

    @Test
    fun cleanupOldFilesDirectoryNotFoundWithProbeIoExceptionLeavesRowQueued() {
        val remaining = plant("dir-probe-fail.lance/data/part.lance")
        schedule(9001, "dir-probe-fail.lance")
        val before = queued()
        val dirLocation = Location.of("local:///warehouse/dir-probe-fail.lance")
        val childVanished = FileNotFoundException("child vanished during recursive walk")
        val probeError = IOException("directoryExists stat failed")

        var deleteAttempted = false
        val faultFs = FaultInjectingFileSystem(nativeFileSystem).apply {
            onDirectoryExists = { location ->
                if (location == dirLocation && deleteAttempted) throw probeError
                nativeFileSystem.directoryExists(location)
            }
            onDeleteDirectory = {
                deleteAttempted = true
                throw childVanished
            }
        }
        assertThatThrownBy { runCleanup(faultFs) }.isInstanceOfSatisfying(TrinoException::class.java) { failure ->
            assertThat(failure.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
            assertThat(failure.cause).isSameAs(childVanished)
            assertThat(childVanished.suppressed).contains(probeError)
        }
        assertThat(remaining).isRegularFile()
        assertThat(queued()).containsExactlyElementsOf(before)
    }

    private fun runCleanup(fileSystem: TrinoFileSystem, dryRun: Boolean = false) {
        val factory = fixedFsFactory(fileSystem)
        DucklakeCleanupOldFilesProcedure(
                catalog,
                factory,
                config,
                DucklakeFilePathIdentity(FileSystemConfig().setLocalEnabled(true)))
                .cleanupOldFiles(SESSION, AllowAllAccessControl(), "0s", dryRun)
    }

    private fun fixedFsFactory(fileSystem: TrinoFileSystem): DucklakeFileSystemFactory =
            object : DucklakeFileSystemFactory {
                override fun create(identity: ConnectorIdentity): TrinoFileSystem = fileSystem
            }

    private fun ownParquet(name: String, storedPath: String = "local:///warehouse/$name"): Path {
        val file = warehouse.resolve(name)
        Files.createDirectories(file.parent)
        DucklakeTestCatalogEnvironment.createDuckdbConnection().use { connection ->
            connection.createStatement().use { it.execute("COPY (SELECT 42 AS id) TO '$file' (FORMAT PARQUET)") }
        }
        Files.setLastModifiedTime(file, FileTime.from(Instant.EPOCH))
        catalog.commitInsert(
                tableId,
                listOf(DucklakeWriteFragment(storedPath, false, "parquet", Files.size(file), 0L, 1L, emptyList(), emptyMap(), null, null)))
        return file
    }

    private fun plant(relative: String): Path {
        val file = warehouse.resolve(relative)
        Files.createDirectories(file.parent)
        return Files.write(file, byteArrayOf(1, 2, 3))
    }

    private fun schedule(id: Long, path: String, relative: Boolean = true) {
        sql(
                "INSERT INTO ducklake_files_scheduled_for_deletion " +
                        "(data_file_id, path, path_is_relative, schedule_start) VALUES (?, ?, ?, CAST(? AS TIMESTAMPTZ))",
                id,
                path,
                relative,
                oldScheduleTime.toString())
    }

    private fun queued(): List<DucklakeScheduledFileEntry> =
            catalog.listScheduledFileBatch(Instant.parse("2100-01-01T00:00:00Z"), 1024)

    private fun sql(query: String, vararg arguments: Any) {
        DriverManager.getConnection(config.getCatalogDatabaseUrl()).use { connection ->
            connection.prepareStatement(query).use { statement ->
                arguments.forEachIndexed { index, value -> statement.setObject(index + 1, value) }
                statement.executeUpdate()
            }
        }
    }

    private class FaultInjectingFileSystem(private val delegate: TrinoFileSystem) : TrinoFileSystem by delegate {
        val deletedFiles = mutableListOf<Location>()
        var onDeleteFile: ((Location) -> Unit)? = null
        var onDeleteDirectory: ((Location) -> Unit)? = null
        var onDirectoryExists: ((Location) -> Optional<Boolean>)? = null

        override fun deleteFile(location: Location) {
            deletedFiles += location
            onDeleteFile?.invoke(location) ?: delegate.deleteFile(location)
        }

        override fun deleteDirectory(location: Location) {
            onDeleteDirectory?.invoke(location) ?: delegate.deleteDirectory(location)
        }

        override fun directoryExists(location: Location): Optional<Boolean> =
                onDirectoryExists?.invoke(location) ?: delegate.directoryExists(location)
    }
}
