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
import dev.brikk.ducklake.trino.plugin.DucklakeStorageRootRegistry.RegisteredCatalogRoot
import dev.brikk.ducklake.trino.plugin.DucklakeStorageRootRegistry.StorageRootContext
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.classloader.ThreadContextClassLoader
import io.trino.spi.security.ConnectorIdentity
import io.trino.testing.TestingConnectorSession
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FileSystem as HadoopFileSystem
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.StringReader
import java.lang.reflect.Proxy
import java.net.URI
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Supplier

class TestDucklakeCatalogMaintenanceStorageRoutes {
    @TempDir
    lateinit var tempDir: Path

    @Test
    fun bareRootsFailBeforeFilesystemCreationWithClasspathDefaultHdfs() {
        Files.writeString(tempDir.resolve("core-site.xml"), """
            <configuration>
                <property><name>fs.defaultFS</name><value>hdfs://namenode:8020</value></property>
            </configuration>
        """.trimIndent())
        URLClassLoader(arrayOf(tempDir.toUri().toURL()), javaClass.classLoader).use { classLoader ->
            ThreadContextClassLoader(classLoader).use {
                assertThat(HadoopFileSystem.getDefaultUri(Configuration())).isEqualTo(URI.create("hdfs://namenode:8020"))
                assertBareRootRefusal()
            }
        }
    }

    private fun assertBareRootRefusal() {
        val fsConfig = FileSystemConfig().setHadoopEnabled(true)
        val failOnCreate = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                throw AssertionError("An unqualified root must not reach filesystem creation")
        }
        val bareRoot = "/warehouse"
        val qualifiedRoot = "memory:///warehouse"
        val siblingRegistry = DucklakeStorageRootRegistry()
        siblingRegistry.register(RegisteredCatalogRoot(
                nodeId = "node-1",
                catalogName = "sibling_cat",
                registrationId = UUID.randomUUID(),
                visitRoots = { _, visit -> visit(bareRoot) },
                contextSupplier = { throw AssertionError("An unqualified root has no proven filesystem context") }))
        val procedures = listOf(
                procedure(bareRoot, null, DucklakeStorageRootRegistry(), fsConfig, failOnCreate),
                procedure(qualifiedRoot, bareRoot, DucklakeStorageRootRegistry(), fsConfig, failOnCreate),
                procedure(qualifiedRoot, null, siblingRegistry, fsConfig, failOnCreate))
        for (procedure in procedures) {
            for (dryRun in listOf(false, true)) {
                assertTrinoExceptionThrownBy { sweep(procedure, dryRun) }
                        .hasErrorCode(NOT_SUPPORTED)
                        .hasMessageContaining("unqualified storage root", "no verified filesystem")
            }
        }
        assertTrinoExceptionThrownBy {
            DucklakeStorageRootRegistry().validateIsolation(
                    "node-1", "self_cat", UUID.randomUUID(), qualifiedRoot, bareRoot,
                    { throw AssertionError("An unqualified scan root has no proven filesystem context") })
        }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("unqualified storage root", "scan root")
    }

    @Test
    fun s3InteropEndpointRefusesOverlapWithGcsRetainedObject() {
        val registry = DucklakeStorageRootRegistry()
        registry.register(RegisteredCatalogRoot(
                nodeId = "node-1",
                catalogName = "gcs_sibling",
                registrationId = UUID.randomUUID(),
                visitRoots = { _, visit ->
                    visit("gs://shared-bucket/sibling/")
                    visit("gs://shared-bucket/warehouse/ducklake-retained.parquet")
                },
                contextSupplier = { StorageRootContext(FileSystemConfig().setGcsEnabled(true)) }))
        val factory = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                throw AssertionError("An S3/GCS interoperability overlap must not reach filesystem creation")
        }
        val root = "s3://shared-bucket/warehouse/"
        val procedure = procedure(root, root, registry, FileSystemConfig().setS3Enabled(true), factory,
                mapOf("s3.endpoint" to "https://storage.googleapis.com", "s3.path-style-access" to "true"))
        for (dryRun in listOf(false, true)) {
            assertTrinoExceptionThrownBy { sweep(procedure, dryRun) }
                    .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("overlaps DuckLake catalog 'gcs_sibling'")
        }
    }

    @Test
    fun fileSweepCannotTraverseLinkIntoSiblingRetainedData() {
        val warehouse = Files.createDirectory(tempDir.resolve("warehouse"))
        val sibling = Files.createDirectory(tempDir.resolve("sibling"))
        val retained = Files.writeString(sibling.resolve("ducklake-retained.parquet"), "sibling data")
        val orphan = Files.writeString(warehouse.resolve("ducklake-orphan.parquet"), "orphan")
        Files.setLastModifiedTime(retained, FileTime.from(Instant.EPOCH))
        Files.setLastModifiedTime(orphan, FileTime.from(Instant.EPOCH))
        val alias = Files.createSymbolicLink(warehouse.resolve("alias"), sibling)

        val nativeConfig = FileSystemConfig().setLocalEnabled(true)
        val registry = DucklakeStorageRootRegistry()
        registry.register(RegisteredCatalogRoot(
                nodeId = "node-1",
                catalogName = "sibling_cat",
                registrationId = UUID.randomUUID(),
                visitRoots = { _, visit ->
                    visit("file:///sibling/")
                    visit("file:///sibling/ducklake-retained.parquet")
                },
                contextSupplier = { StorageRootContext(nativeConfig, localRootPath = tempDir) }))
        val hadoopRoot = warehouse.toUri().toString()
        val failOnCreate = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                throw AssertionError("A Hadoop-backed file sweep must not create a filesystem")
        }
        val hadoopProcedure = procedure(hadoopRoot, hadoopRoot, registry,
                FileSystemConfig().setHadoopEnabled(true), failOnCreate)
        for (dryRun in listOf(false, true)) {
            assertTrinoExceptionThrownBy { sweep(hadoopProcedure, dryRun) }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("requires a verified native local filesystem")
        }

        val nativeRoot = "file:///warehouse/"
        val nativeProcedure = procedure(nativeRoot, nativeRoot, registry, nativeConfig,
                DefaultDucklakeFileSystemFactory(LocalFileSystemFactory(tempDir)))
        assertTrinoExceptionThrownBy { sweep(nativeProcedure, dryRun = false) }
                .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("cannot safely traverse symbolic links")
        assertThat(retained).exists()
        assertThat(orphan).exists()

        Files.delete(alias)
        sweep(nativeProcedure, dryRun = false)
        assertThat(retained).exists()
        assertThat(orphan).doesNotExist()
    }

    @Test
    fun explicitNativeLocalRootStillDeletesAgedOrphans() {
        val warehouse = Files.createDirectory(tempDir.resolve("warehouse"))
        val orphan = Files.writeString(warehouse.resolve("ducklake-aged.parquet"), "unfinished")
        Files.setLastModifiedTime(orphan, FileTime.from(Instant.EPOCH))
        val root = "local:///warehouse/"
        val procedure = procedure(root, root, DucklakeStorageRootRegistry(),
                FileSystemConfig().setLocalEnabled(true),
                DefaultDucklakeFileSystemFactory(LocalFileSystemFactory(tempDir)))

        sweep(procedure, dryRun = false)

        assertThat(orphan).doesNotExist()
    }

    @Test
    fun nativeSweepIgnoresUnrelatedMountsAppearingOrDisappearingBeforeDeletion() {
        val warehouse = Files.createDirectory(tempDir.resolve("warehouse"))
        val root = "local:///warehouse/"
        val covering = "1 0 0:1 / / rw - ext4 /dev/source rw\n"
        val unrelated = "2 1 0:2 / /isolated-unrelated-overlay rw - overlay overlay rw\n"
        val changed = covering + unrelated
        for ((before, after) in listOf(covering to changed, changed to covering)) {
            val orphan = Files.writeString(warehouse.resolve("ducklake-aged.parquet"), "unfinished")
            Files.setLastModifiedTime(orphan, FileTime.from(Instant.EPOCH))
            val reads = AtomicInteger()
            val mountTable = DucklakeLocalMountTable {
                StringReader(if (reads.getAndIncrement() == 0) before else after)
            }
            val procedure = procedure(root, root, DucklakeStorageRootRegistry(),
                    FileSystemConfig().setLocalEnabled(true), DefaultDucklakeFileSystemFactory(LocalFileSystemFactory(tempDir)),
                    options = DucklakeRemoveOrphanFilesProcedure.EnumerationOptions(localMountTable = mountTable))

            sweep(procedure, dryRun = false)

            assertThat(reads.get()).isEqualTo(2)
            assertThat(orphan).doesNotExist()
        }
    }

    private fun procedure(
            root: String,
            configuredRoot: String?,
            registry: DucklakeStorageRootRegistry,
            fsConfig: FileSystemConfig,
            factory: DucklakeFileSystemFactory,
            catalogProperties: Map<String, String> = emptyMap(),
            options: DucklakeRemoveOrphanFilesProcedure.EnumerationOptions =
                    DucklakeRemoveOrphanFilesProcedure.EnumerationOptions(),
    ): DucklakeRemoveOrphanFilesProcedure {
        val catalog = stubOrphanSweepCatalog(root)
        val config = DucklakeConfig().setDataPath(configuredRoot)
                .setMaintenanceAdminUsers("maint_user")
                .setRemoveOrphanFilesStorageRootOwnership("dedicated")
        val handle = DucklakeCatalogStorageRootHandle(
                registry, "node-1", "self_cat", catalog, config, catalogProperties, fsConfig, factory,
                ownerHistoryCheckOverride = { _, _, _ -> })
        return DucklakeRemoveOrphanFilesProcedure(
                catalog, factory, config, DucklakeFilePathIdentity(fsConfig), fsConfig, handle, options)
    }

    private fun sweep(procedure: DucklakeRemoveOrphanFilesProcedure, dryRun: Boolean) {
        val session = TestingConnectorSession.builder().setIdentity(ConnectorIdentity.ofUser("maint_user")).build()
        procedure.removeOrphanFiles(session, AllowAllAccessControl(), null, null, "7d", dryRun)
    }
}

internal fun stubOrphanSweepCatalog(root: String): DucklakeCatalog =
    Proxy.newProxyInstance(
            DucklakeCatalog::class.java.classLoader,
            arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
        when (method.name) {
            "readSession" -> (args[0] as Supplier<*>).get()
            "isEncrypted" -> false
            "getCurrentSnapshotId" -> 1L
            "getCleanupDataPath" -> root
            "listRetainedFileReferencePage", "listScheduledFileReferencePage" -> emptyList<Any>()
            else -> throw AssertionError("Unexpected catalog.${method.name}")
        }
    } as DucklakeCatalog
