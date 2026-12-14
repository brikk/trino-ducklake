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
import dev.brikk.ducklake.trino.plugin.DucklakeStorageRootRegistry.StorageRootContext
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.PERMISSION_DENIED
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorSecurityContext
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.SchemaRoutineName
import io.trino.spi.security.AccessDeniedException
import io.trino.spi.security.ConnectorIdentity
import io.trino.testing.TestingConnectorSession
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatCode
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Supplier

/**
 * Pure unit tests for catalog-wide maintenance authorization and dedicated storage-root isolation:
 * - EXECUTE-not-admin denial makes zero catalog or filesystem calls (default empty and non-empty allowlists).
 * - Admin-not-EXECUTE denial makes zero catalog or filesystem calls.
 * - Default-disabled `remove_orphan_files` fails closed with zero catalog or filesystem calls.
 * - Canonical storage-root normalization and overlap checks across local/file/bare/symlink/S3/Azure/HDFS,
 *   including unverified/unreadable sibling catalogs and custom scan roots outside catalog data_path.
 */
class TestDucklakeCatalogMaintenancePolicyUnit {
    @TempDir
    lateinit var tempDir: Path

    @Test
    fun executeNotAdminDeniedWithZeroCatalogOrFilesystemCalls() {
        val catalogCalls = AtomicInteger(0)
        val failCatalog = failOnAnyCatalogCall(catalogCalls)
        val fsCalls = AtomicInteger(0)
        val failFs = failOnAnyFsCall(fsCalls)
        val allowExecute = AllowAllAccessControl()

        val configs = listOf(
                // Default empty allowlist (fail closed even for a user named "admin").
                DucklakeConfig()
                        .setDataPath("memory:///warehouse")
                        .setRemoveOrphanFilesStorageRootOwnership("dedicated"),
                // Non-empty allowlist for different user/group (also checks exact username case sensitivity).
                DucklakeConfig()
                        .setDataPath("memory:///warehouse")
                        .setMaintenanceAdminUsers("ops_admin")
                        .setMaintenanceAdminGroups("lake_ops")
                        .setRemoveOrphanFilesStorageRootOwnership("dedicated"))

        val callers = listOf(
                sessionFor("admin"),
                sessionFor("OPS_ADMIN"),
                sessionFor("regular_user", setOf("other_group")))

        for (config in configs) {
            val fsConfig = FileSystemConfig()
            val expireProc = DucklakeExpireSnapshotsProcedure(failCatalog, config)
            val cleanupProc = DucklakeCleanupOldFilesProcedure(
                    failCatalog, failFs, config, DucklakeFilePathIdentity(fsConfig))
            val orphanProc = DucklakeRemoveOrphanFilesProcedure(
                    failCatalog, failFs, config, DucklakeFilePathIdentity(fsConfig), fsConfig)

            for (caller in callers) {
                for (dryRun in listOf(false, true)) {
                    assertTrinoExceptionThrownBy {
                        expireProc.expireSnapshots(caller, allowExecute, "0s", listOf(1L), dryRun)
                    }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")

                    assertTrinoExceptionThrownBy {
                        cleanupProc.cleanupOldFiles(caller, allowExecute, "0s", dryRun)
                    }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")

                    assertTrinoExceptionThrownBy {
                        orphanProc.removeOrphanFiles(caller, allowExecute, "main", "t", "0s", dryRun)
                    }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")
                }

                // Guarded MethodHandle path (real CallTask parameter ordering).
                assertTrinoExceptionThrownBy {
                    expireProc.get().methodHandle.invoke("7d", null, true, caller, allowExecute)
                }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")

                assertTrinoExceptionThrownBy {
                    cleanupProc.get().methodHandle.invoke("7d", true, caller, allowExecute)
                }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")

                assertTrinoExceptionThrownBy {
                    orphanProc.get().methodHandle.invoke("main", "t", "7d", true, caller, allowExecute)
                }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")
            }
        }

        assertThat(catalogCalls.get()).isZero()
        assertThat(fsCalls.get()).isZero()
    }

    @Test
    fun adminNotExecuteDeniedWithZeroCatalogOrFilesystemCalls() {
        val catalogCalls = AtomicInteger(0)
        val failCatalog = failOnAnyCatalogCall(catalogCalls)
        val fsCalls = AtomicInteger(0)
        val failFs = failOnAnyFsCall(fsCalls)
        val checkedProcedures = mutableListOf<SchemaRoutineName>()
        val denyExecute: ConnectorAccessControl = object : AllowAllAccessControl() {
            override fun checkCanExecuteProcedure(
                    context: ConnectorSecurityContext?,
                    procedure: SchemaRoutineName,
            ) {
                assertThat(context).isNull()
                checkedProcedures += procedure
                AccessDeniedException.denyExecuteProcedure("${procedure.schemaName}.${procedure.routineName}")
            }
        }

        val config = DucklakeConfig()
                .setDataPath("memory:///warehouse")
                .setMaintenanceAdminUsers("maint_user")
                .setMaintenanceAdminGroups("maint_group")
                .setRemoveOrphanFilesStorageRootOwnership("dedicated")
        val fsConfig = FileSystemConfig()
        val expireProc = DucklakeExpireSnapshotsProcedure(failCatalog, config)
        val cleanupProc = DucklakeCleanupOldFilesProcedure(
                failCatalog, failFs, config, DucklakeFilePathIdentity(fsConfig))
        val orphanProc = DucklakeRemoveOrphanFilesProcedure(
                failCatalog, failFs, config, DucklakeFilePathIdentity(fsConfig), fsConfig)

        for (caller in listOf(
                sessionFor("maint_user"),
                sessionFor("other_user", setOf("maint_group")))) {
            assertTrinoExceptionThrownBy {
                expireProc.expireSnapshots(caller, denyExecute, "7d", null, false)
            }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")

            assertTrinoExceptionThrownBy {
                cleanupProc.cleanupOldFiles(caller, denyExecute, "7d", false)
            }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")

            assertTrinoExceptionThrownBy {
                orphanProc.removeOrphanFiles(caller, denyExecute, null, null, "7d", false)
            }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")
        }

        assertThat(checkedProcedures).containsExactly(
                SchemaRoutineName("system", "expire_snapshots"),
                SchemaRoutineName("system", "cleanup_old_files"),
                SchemaRoutineName("system", "remove_orphan_files"),
                SchemaRoutineName("system", "expire_snapshots"),
                SchemaRoutineName("system", "cleanup_old_files"),
                SchemaRoutineName("system", "remove_orphan_files"))
        assertThat(catalogCalls.get()).isZero()
        assertThat(fsCalls.get()).isZero()
    }

    @Test
    fun defaultDisabledRemoveOrphanFilesRefusesAuthorizedAdminWithZeroCatalogOrFsCalls() {
        val catalogCalls = AtomicInteger(0)
        val failCatalog = failOnAnyCatalogCall(catalogCalls)
        val fsCalls = AtomicInteger(0)
        val failFs = failOnAnyFsCall(fsCalls)
        val config = DucklakeConfig()
                .setDataPath("memory:///warehouse")
                .setMaintenanceAdminUsers("maint_user")
        // storage-root-ownership intentionally left at default DISABLED.
        val fsConfig = FileSystemConfig()
        val orphanProc = DucklakeRemoveOrphanFilesProcedure(
                failCatalog, failFs, config, DucklakeFilePathIdentity(fsConfig), fsConfig)
        val adminSession = sessionFor("maint_user")

        for (dryRun in listOf(false, true)) {
            assertTrinoExceptionThrownBy {
                orphanProc.removeOrphanFiles(adminSession, AllowAllAccessControl(), null, null, "7d", dryRun)
            }.hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("disabled by default", "storage-root-ownership=dedicated")
        }

        assertThat(catalogCalls.get()).isZero()
        assertThat(fsCalls.get()).isZero()
    }

    @Test
    fun canonicalRootOverlapMatrixDetectsSharedNestedSymlinkAndCrossSchemeAliases() {
        val baseDir = Files.createDirectories(tempDir.resolve("roots"))
        val lakeDir = Files.createDirectories(baseDir.resolve("lake"))
        val childDir = Files.createDirectories(lakeDir.resolve("child"))
        val siblingPrefixDir = Files.createDirectories(baseDir.resolve("lake2"))
        val symlinkToLake = baseDir.resolve("lake_symlink")
        Files.createSymbolicLink(symlinkToLake, lakeDir)
        val symlinkToBase = baseDir.resolve("base_symlink")
        Files.createSymbolicLink(symlinkToBase, baseDir)
        val danglingLink = baseDir.resolve("dangling_link")
        Files.createSymbolicLink(danglingLink, baseDir.resolve("does_not_exist_target"))

        val hadoopCtx = StorageRootContext(FileSystemConfig().setHadoopEnabled(true))
        val localAtBaseCtx = StorageRootContext(FileSystemConfig().setLocalEnabled(true), localRootPath = baseDir)
        val localAtLakeCtx = StorageRootContext(FileSystemConfig().setLocalEnabled(true), localRootPath = lakeDir)
        val s3Ctx = StorageRootContext(FileSystemConfig().setS3Enabled(true))

        // Overlapping pairs (identical, nested, cross-scheme, trailing slash, symlink).
        val overlappingPairs = listOf(
                Pair(lakeDir.toString() to hadoopCtx, "file://${lakeDir}/" to hadoopCtx),
                Pair("file:${lakeDir}" to hadoopCtx, "local:///lake" to localAtBaseCtx),
                Pair("local:///lake/" to localAtBaseCtx, "local:///" to localAtLakeCtx),
                Pair(lakeDir.toString() to hadoopCtx, childDir.toString() to hadoopCtx),
                Pair(childDir.toString() to hadoopCtx, lakeDir.toString() to hadoopCtx),
                Pair(lakeDir.toString() to hadoopCtx, symlinkToLake.toString() to hadoopCtx),
                Pair(childDir.toString() to hadoopCtx, "${symlinkToBase}/lake/child/sub" to hadoopCtx),
                Pair("s3://my-bucket/lake" to s3Ctx, "s3a://my-bucket/lake/" to s3Ctx),
                Pair("s3://my-bucket/lake" to s3Ctx, "s3n://MY-BUCKET/lake/sub" to s3Ctx),
                Pair("s3://my-bucket/" to s3Ctx, "s3://my-bucket/lake" to s3Ctx),
                Pair("s3://my-bucket/lake" to s3Ctx, "s3://my-bucket/" to s3Ctx),
                Pair("abfs://cont@acct.dfs.core.windows.net/lake" to hadoopCtx,
                        "wasbs://CONT@acct.blob.core.windows.net/lake/sub/" to hadoopCtx))

        for ((selfSpec, siblingSpec) in overlappingPairs) {
            val registry = DucklakeStorageRootRegistry()
            val siblingEntry = DucklakeStorageRootRegistry.RegisteredCatalogRoot(
                    nodeId = "node-1",
                    catalogName = "cat_b",
                    registrationId = UUID.randomUUID(),
                    configuredDataPath = siblingSpec.first,
                    catalogRootSupplier = { siblingSpec.first },
                    contextSupplier = { siblingSpec.second })
            registry.register(siblingEntry)

            assertTrinoExceptionThrownBy {
                registry.validateIsolation(
                        nodeId = "node-1",
                        selfCatalogName = "cat_a",
                        selfRegistrationId = UUID.randomUUID(),
                        selfCatalogRootRaw = selfSpec.first,
                        selfScanRootRaw = selfSpec.first,
                        selfContext = selfSpec.second)
            }.hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("overlaps DuckLake catalog 'cat_b'")

            // Unregistering sibling restores isolation.
            registry.unregister(siblingEntry)
            assertThatCode {
                registry.validateIsolation(
                        nodeId = "node-1",
                        selfCatalogName = "cat_a",
                        selfRegistrationId = UUID.randomUUID(),
                        selfCatalogRootRaw = selfSpec.first,
                        selfScanRootRaw = selfSpec.first,
                        selfContext = selfSpec.second)
            }.doesNotThrowAnyException()
        }

        // Disjoint pairs (including shared string prefix /lake vs /lake2 and different nodes).
        val disjointPairs = listOf(
                Pair(lakeDir.toString() to hadoopCtx, siblingPrefixDir.toString() to hadoopCtx),
                Pair("local:///lake" to localAtBaseCtx, "local:///lake2" to localAtBaseCtx),
                Pair("s3://my-bucket/lake" to s3Ctx, "s3://my-bucket/lake2" to s3Ctx),
                Pair("s3://bucket-a/lake" to s3Ctx, "s3://bucket-b/lake" to s3Ctx),
                Pair("s3://my-bucket/lake" to s3Ctx, lakeDir.toString() to hadoopCtx))

        for ((selfSpec, siblingSpec) in disjointPairs) {
            val registry = DucklakeStorageRootRegistry()
            registry.register(DucklakeStorageRootRegistry.RegisteredCatalogRoot(
                    nodeId = "node-1",
                    catalogName = "cat_b",
                    registrationId = UUID.randomUUID(),
                    configuredDataPath = siblingSpec.first,
                    catalogRootSupplier = { siblingSpec.first },
                    contextSupplier = { siblingSpec.second }))
            assertThatCode {
                registry.validateIsolation(
                        nodeId = "node-1",
                        selfCatalogName = "cat_a",
                        selfRegistrationId = UUID.randomUUID(),
                        selfCatalogRootRaw = selfSpec.first,
                        selfScanRootRaw = selfSpec.first,
                        selfContext = selfSpec.second)
            }.doesNotThrowAnyException()
        }

        // Sibling on a DIFFERENT node ID does not collide with this server node.
        val multiNodeRegistry = DucklakeStorageRootRegistry()
        multiNodeRegistry.register(DucklakeStorageRootRegistry.RegisteredCatalogRoot(
                nodeId = "other-node",
                catalogName = "cat_b",
                registrationId = UUID.randomUUID(),
                configuredDataPath = lakeDir.toString(),
                catalogRootSupplier = { lakeDir.toString() },
                contextSupplier = { hadoopCtx }))
        assertThatCode {
            multiNodeRegistry.validateIsolation(
                    nodeId = "node-1",
                    selfCatalogName = "cat_a",
                    selfRegistrationId = UUID.randomUUID(),
                    selfCatalogRootRaw = lakeDir.toString(),
                    selfScanRootRaw = lakeDir.toString(),
                    selfContext = hadoopCtx)
        }.doesNotThrowAnyException()

        // Fail-closed cases when root isolation cannot be established.
        val hadoopWithResourcesCtx = StorageRootContext(
                FileSystemConfig().setHadoopEnabled(true), hasHadoopConfigResources = true)
        val failClosedRoots = listOf(
                Pair(lakeDir.toString(), hadoopWithResourcesCtx),
                Pair(danglingLink.toString(), hadoopCtx),
                Pair("file://${lakeDir}/../escape", hadoopCtx),
                Pair("file://${lakeDir}//double", hadoopCtx),
                Pair("s3://bucket/a\\b", s3Ctx),
                Pair("hdfs:///no-authority/lake", hadoopCtx),
                Pair("customfs://host/lake", hadoopCtx),
                Pair("local:///lake", StorageRootContext(FileSystemConfig().setLocalEnabled(true), localRootPath = null)),
                Pair("local:///lake", StorageRootContext(
                        FileSystemConfig().setLocalEnabled(true), localRootPath = baseDir, localRootConflict = true)))

        for ((badRoot, badCtx) in failClosedRoots) {
            val registry = DucklakeStorageRootRegistry()
            assertTrinoExceptionThrownBy {
                registry.validateIsolation(
                        nodeId = "node-1",
                        selfCatalogName = "cat_a",
                        selfRegistrationId = UUID.randomUUID(),
                        selfCatalogRootRaw = badRoot,
                        selfScanRootRaw = badRoot,
                        selfContext = badCtx)
            }.hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("cannot establish dedicated non-overlapping storage-root isolation")
        }

        // Scan root outside catalog root fails closed.
        assertTrinoExceptionThrownBy {
            DucklakeStorageRootRegistry().validateIsolation(
                    nodeId = "node-1",
                    selfCatalogName = "cat_a",
                    selfRegistrationId = UUID.randomUUID(),
                    selfCatalogRootRaw = lakeDir.toString(),
                    selfScanRootRaw = siblingPrefixDir.toString(),
                    selfContext = hadoopCtx)
        }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("outside catalog 'cat_a' dedicated storage root")

        // Unreadable sibling catalog metadata root fails closed.
        val failingSiblingRegistry = DucklakeStorageRootRegistry()
        failingSiblingRegistry.register(DucklakeStorageRootRegistry.RegisteredCatalogRoot(
                nodeId = "node-1",
                catalogName = "broken_sibling",
                registrationId = UUID.randomUUID(),
                configuredDataPath = siblingPrefixDir.toString(),
                catalogRootSupplier = { throw IllegalStateException("metadata DB unreachable") },
                contextSupplier = { hadoopCtx }))
        assertTrinoExceptionThrownBy {
            failingSiblingRegistry.validateIsolation(
                    nodeId = "node-1",
                    selfCatalogName = "cat_a",
                    selfRegistrationId = UUID.randomUUID(),
                    selfCatalogRootRaw = lakeDir.toString(),
                    selfScanRootRaw = lakeDir.toString(),
                    selfContext = hadoopCtx)
        }.hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("cannot verify storage root of sibling DuckLake catalog 'broken_sibling'")
    }

    @Test
    fun overlappingRootRefusalAbortsBeforeReferencePagingOrFilesystemCreation() {
        val sharedDir = Files.createDirectories(tempDir.resolve("shared"))
        val registry = DucklakeStorageRootRegistry()
        val hadoopCtx = StorageRootContext(FileSystemConfig().setHadoopEnabled(true))
        registry.register(DucklakeStorageRootRegistry.RegisteredCatalogRoot(
                nodeId = "node-1",
                catalogName = "sibling_cat",
                registrationId = UUID.randomUUID(),
                configuredDataPath = "file://${sharedDir}/",
                catalogRootSupplier = { "file://${sharedDir}/" },
                contextSupplier = { hadoopCtx }))

        val catalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "readSession" -> {
                    @Suppress("UNCHECKED_CAST")
                    (args[0] as Supplier<Any?>).get()
                }
                "isEncrypted" -> false
                "getCurrentSnapshotId" -> 1L
                "getCleanupDataPath" -> sharedDir.toString()
                else -> throw AssertionError("Overlapping root must fail before catalog.${method.name}")
            }
        } as DucklakeCatalog
        val fsCalls = AtomicInteger(0)
        val failFs = failOnAnyFsCall(fsCalls)
        val fsConfig = FileSystemConfig().setHadoopEnabled(true)
        val config = DucklakeConfig()
                .setDataPath(sharedDir.toString())
                .setMaintenanceAdminUsers("maint_user")
                .setRemoveOrphanFilesStorageRootOwnership("dedicated")
        val handle = DucklakeCatalogStorageRootHandle(
                registry = registry,
                nodeId = "node-1",
                catalogName = "self_cat",
                catalog = catalog,
                configuredDataPath = config.getDataPath(),
                catalogConfig = mapOf("fs.hadoop.enabled" to "true"),
                fileSystemConfig = fsConfig,
                fileSystemFactory = failFs)
        val proc = DucklakeRemoveOrphanFilesProcedure(
                catalog, failFs, config, DucklakeFilePathIdentity(fsConfig), fsConfig, handle)

        for (dryRun in listOf(false, true)) {
            assertTrinoExceptionThrownBy {
                proc.removeOrphanFiles(sessionFor("maint_user"), AllowAllAccessControl(), null, null, "7d", dryRun)
            }.hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("overlaps DuckLake catalog 'sibling_cat'")
        }
        assertThat(fsCalls.get()).isZero()
    }

    private fun sessionFor(user: String, groups: Set<String> = emptySet()): ConnectorSession =
        TestingConnectorSession.builder()
                .setIdentity(ConnectorIdentity.forUser(user).withGroups(groups).build())
                .build()

    private fun failOnAnyCatalogCall(counter: AtomicInteger): DucklakeCatalog =
        Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, _ ->
            counter.incrementAndGet()
            throw AssertionError("Denied maintenance procedure must not call catalog.${method.name}")
        } as DucklakeCatalog

    private fun failOnAnyFsCall(counter: AtomicInteger): DucklakeFileSystemFactory =
        object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem {
                counter.incrementAndGet()
                throw AssertionError("Denied maintenance procedure must not create filesystem")
            }
        }
}
