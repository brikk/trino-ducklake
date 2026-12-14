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
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.catalog.TableColumnSpec
import dev.brikk.ducklake.catalog.TableLocationSpec
import dev.brikk.ducklake.trino.plugin.DucklakeStorageRootRegistry.RegisteredCatalogRoot
import dev.brikk.ducklake.trino.plugin.DucklakeStorageRootRegistry.StorageRootContext
import io.trino.filesystem.FileEntry
import io.trino.filesystem.FileIterator
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.security.ConnectorIdentity
import io.trino.testing.TestingConnectorSession
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.reflect.Proxy
import java.nio.file.Path
import java.sql.DriverManager
import java.time.Instant
import java.util.Optional
import java.util.UUID

class TestDucklakeCatalogMaintenanceS3Aliases {
    @TempDir
    lateinit var tempDir: Path

    private val fsConfig = FileSystemConfig().setS3Enabled(true)
    private val session = TestingConnectorSession.builder().setIdentity(ConnectorIdentity.ofUser("maint_user")).build()
    private val root = "s3://lake-bucket/warehouse/"

    @Test
    fun refusesUnverifiedS3SweepConfiguredAndSiblingRootsBeforeListing() {
        val storage = RecordingStorage(emptyList())
        val arn = "arn:aws:s3:us-east-1:123456789012:accesspoint/lake/warehouse"
        val authorities = listOf(
                "s3://lake-access-abc-s3alias/warehouse" to "unresolved S3 access-point alias",
                "s3a://lake-access-abc-ol-s3alias/warehouse" to "unresolved S3 access-point alias",
                "s3n://lake-access-abc--ol-s3/warehouse" to "unresolved S3 access-point alias",
                "s3://lake-access-abc--op-s3/warehouse" to "unresolved S3 access-point alias",
                "s3://lake-access-usw2-az1--xa--s3/warehouse" to "unresolved S3 access-point alias",
                "s3://lake.mrap/warehouse" to "unresolved S3 access-point alias",
                "s3://lake.s3-accesspoint.us-east-1.amazonaws.com/warehouse" to "unresolved S3 access-point alias",
                "s3a://$arn" to "unresolved S3 ARN",
                arn to "unresolved S3 ARN",
                "s3://lake%2Dbucket/warehouse" to "unverified S3 bucket name")
        for ((path, reason) in authorities) {
            val siblingRegistry = DucklakeStorageRootRegistry()
            siblingRegistry.register(RegisteredCatalogRoot(
                    nodeId = "node-1",
                    catalogName = "sibling_cat",
                    registrationId = UUID.randomUUID(),
                    visitRoots = { _, visit -> visit(path) },
                    contextSupplier = { StorageRootContext(fsConfig) }))
            val procedures = listOf(
                    procedure(stubOrphanSweepCatalog(path), sweepConfig(), storage),
                    procedure(stubOrphanSweepCatalog(root), sweepConfig().setDataPath(path), storage),
                    procedure(stubOrphanSweepCatalog(root), sweepConfig(), storage, siblingRegistry))
            for (sweep in procedures) {
                assertTrinoExceptionThrownBy { runSweep(sweep) }
                        .hasErrorCode(NOT_SUPPORTED).hasMessageContaining(reason, "no files were deleted")
            }
        }
        storage.assertUntouched()
    }

    @Test
    fun retainedAndScheduledS3AliasesAbortButPlainBucketsCanSweep() {
        val fixture = DucklakeTestCatalogEnvironment.createLocalCatalog(tempDir.resolve("catalog.db"), tempDir.resolve("data"))
        val config = fixture.setDataPath(root).setMaintenanceAdminUsers("maint_user")
                .setRemoveOrphanFilesStorageRootOwnership("dedicated")
        execute(config, "UPDATE ducklake_metadata SET value = ? WHERE key = 'data_path'", root)
        val retained = "${root}ducklake-retained.parquet"
        val scheduled = "${root}ducklake-scheduled.parquet"
        val orphan = "${root}ducklake-orphan.parquet"
        val storage = RecordingStorage(listOf(retained, scheduled, orphan).map(Location::of))

        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog ->
            catalog.createSchema("s")
            catalog.createTable("s", "t", listOf(TableColumnSpec.leaf("id", "int32", true)), null, TableLocationSpec("t/", true))
            val tableId = checkNotNull(catalog.getTable("s", "t", catalog.currentSnapshotId)).tableId
            val retainedAlias = "s3://lake-access-abc-s3alias/warehouse/ducklake-retained.parquet"
            val scheduledAlias = "s3a://lake-access-abc-ol-s3alias/warehouse/ducklake-scheduled.parquet"
            catalog.commitInsert(tableId, listOf(DucklakeWriteFragment(
                    retainedAlias, false, "parquet", 3, 0, 1, emptyList(), emptyMap(), null, null)))
            // This filesystem double represents a fixed bucket; the routing integration test uses real S3 factories.
            val sweep = procedure(catalog, config, storage, options =
                    DucklakeRemoveOrphanFilesProcedure.EnumerationOptions(s3FactoryCheckOverride = { true }))

            assertTrinoExceptionThrownBy { runSweep(sweep) }
                    .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("unresolved S3 access-point alias")
            storage.assertUntouched()

            execute(config, "UPDATE ducklake_data_file SET path = ? WHERE path = ?", retained, retainedAlias)
            execute(config, "INSERT INTO ducklake_files_scheduled_for_deletion " +
                    "(data_file_id, path, path_is_relative, schedule_start) VALUES (9000, ?, false, NULL)", scheduledAlias)
            assertTrinoExceptionThrownBy { runSweep(sweep) }
                    .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("unresolved S3 access-point alias")
            storage.assertUntouched()

            execute(config, "UPDATE ducklake_files_scheduled_for_deletion SET path = ? WHERE path = ?", scheduled, scheduledAlias)
            assertTrinoExceptionThrownBy { runSweep(procedure(catalog, config, storage)) }
                    .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("verified native single-endpoint route")
            storage.assertUntouched()

            runSweep(sweep)
            assertThat(storage.listCalls).isEqualTo(1)
            assertThat(storage.deletions).containsExactly(Location.of(orphan))
        }
    }

    private fun execute(config: DucklakeConfig, sql: String, vararg values: String) {
        DriverManager.getConnection(config.getCatalogDatabaseUrl()).use { connection ->
            connection.prepareStatement(sql).use { statement ->
                values.forEachIndexed { index, value -> statement.setString(index + 1, value) }
                check(statement.executeUpdate() == 1)
            }
        }
    }

    private fun sweepConfig() = DucklakeConfig()
            .setMaintenanceAdminUsers("maint_user").setRemoveOrphanFilesStorageRootOwnership("dedicated")

    private fun procedure(
            catalog: DucklakeCatalog,
            config: DucklakeConfig,
            storage: DucklakeFileSystemFactory,
            registry: DucklakeStorageRootRegistry = DucklakeStorageRootRegistry(),
            options: DucklakeRemoveOrphanFilesProcedure.EnumerationOptions =
                    DucklakeRemoveOrphanFilesProcedure.EnumerationOptions(),
    ): DucklakeRemoveOrphanFilesProcedure {
        val handle = DucklakeCatalogStorageRootHandle(
                registry, "node-1", "self_cat", catalog, config, emptyMap(), fsConfig, storage)
        return DucklakeRemoveOrphanFilesProcedure(
                catalog, storage, config, DucklakeFilePathIdentity(fsConfig), fsConfig, handle, options)
    }

    private fun runSweep(sweep: DucklakeRemoveOrphanFilesProcedure) {
        sweep.removeOrphanFiles(session, AllowAllAccessControl(), null, null, "7d", false)
    }

    private class RecordingStorage(private val objects: List<Location>) : DucklakeFileSystemFactory {
        var creations = 0
            private set
        var listCalls = 0
            private set
        val deletions = mutableListOf<Location>()

        override fun create(identity: ConnectorIdentity): TrinoFileSystem {
            creations++
            return Proxy.newProxyInstance(TrinoFileSystem::class.java.classLoader,
                    arrayOf(TrinoFileSystem::class.java)) { _, method, args ->
                when (method.name) {
                    "listFiles" -> {
                        listCalls++
                        val iterator = objects.iterator()
                        object : FileIterator {
                            override fun hasNext() = iterator.hasNext()
                            override fun next() = FileEntry(iterator.next(), 3L, Instant.EPOCH, Optional.empty())
                        }
                    }
                    "deleteFiles" -> {
                        @Suppress("UNCHECKED_CAST")
                        deletions.addAll(args[0] as Collection<Location>)
                        null
                    }
                    else -> throw AssertionError("Unexpected filesystem.${method.name}")
                }
            } as TrinoFileSystem
        }

        fun assertUntouched() {
            assertThat(creations).isZero()
            assertThat(listCalls).isZero()
            assertThat(deletions).isEmpty()
        }
    }
}
