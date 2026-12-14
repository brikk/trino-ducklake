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
import dev.brikk.ducklake.trino.plugin.DucklakeStorageRootRegistry.StorageRootContext
import io.trino.filesystem.FileEntry
import io.trino.filesystem.FileIterator
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.PERMISSION_DENIED
import io.trino.spi.StandardErrorCode.USER_CANCELED
import io.trino.spi.TrinoException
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
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.time.Instant
import java.util.Optional
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Supplier

/**
 * Pure unit tests for catalog-wide maintenance authorization and dedicated storage-root isolation:
 * - EXECUTE-not-admin denial makes zero catalog or filesystem calls (default empty and non-empty allowlists).
 * - Admin-not-EXECUTE denial makes zero catalog or filesystem calls.
 * - Default-disabled `remove_orphan_files` fails closed with zero catalog or filesystem calls.
 * - Canonical storage-root normalization, sibling isolation, HDFS root refusal, and scan containment.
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

        val localAtHostRootCtx = StorageRootContext(FileSystemConfig().setLocalEnabled(true), localRootPath = Path.of("/"))
        val localAtBaseCtx = StorageRootContext(FileSystemConfig().setLocalEnabled(true), localRootPath = baseDir)
        val localAtLakeCtx = StorageRootContext(FileSystemConfig().setLocalEnabled(true), localRootPath = lakeDir)
        val s3Ctx = StorageRootContext(FileSystemConfig().setS3Enabled(true))
        val gcsCtx = StorageRootContext(FileSystemConfig().setGcsEnabled(true))

        // Overlapping pairs (identical, nested, cross-scheme, trailing slash, symlink).
        val overlappingPairs = listOf(
                Pair(lakeDir.toUri().toString() to localAtHostRootCtx, "file://${lakeDir}/" to localAtHostRootCtx),
                Pair("file:${lakeDir}" to localAtHostRootCtx, "local:///lake" to localAtBaseCtx),
                Pair("local:///lake/" to localAtBaseCtx, "local:///" to localAtLakeCtx),
                Pair(lakeDir.toUri().toString() to localAtHostRootCtx, childDir.toUri().toString() to localAtHostRootCtx),
                Pair(childDir.toUri().toString() to localAtHostRootCtx, lakeDir.toUri().toString() to localAtHostRootCtx),
                Pair(lakeDir.toUri().toString() to localAtHostRootCtx, symlinkToLake.toUri().toString() to localAtHostRootCtx),
                Pair(childDir.toUri().toString() to localAtHostRootCtx, "file://${symlinkToBase}/lake/child/sub" to localAtHostRootCtx),
                Pair("s3://my-bucket/lake" to s3Ctx, "s3a://my-bucket/lake/" to s3Ctx),
                Pair("s3://my-bucket/lake" to s3Ctx, "s3n://MY-BUCKET/lake/sub" to s3Ctx),
                Pair("s3://my-bucket/" to s3Ctx, "s3://my-bucket/lake" to s3Ctx),
                Pair("s3://my-bucket/lake" to s3Ctx, "s3://my-bucket/" to s3Ctx),
                Pair("s3://my-bucket/lake" to s3Ctx, "gs://my-bucket/lake/sub" to gcsCtx),
                Pair("gs://my-bucket/lake" to gcsCtx, "s3a://my-bucket/lake/sub" to s3Ctx),
                Pair("abfs://cont@acct.dfs.core.windows.net/lake" to localAtHostRootCtx,
                        "wasbs://CONT@acct.blob.core.windows.net/lake/sub/" to localAtHostRootCtx))

        for ((selfSpec, siblingSpec) in overlappingPairs) {
            val registry = DucklakeStorageRootRegistry()
            val siblingEntry = DucklakeStorageRootRegistry.RegisteredCatalogRoot(
                    nodeId = "node-1",
                    catalogName = "cat_b",
                    registrationId = UUID.randomUUID(),
                    visitRoots = { _, visit -> visit(siblingSpec.first) },
                    contextSupplier = { siblingSpec.second })
            registry.register(siblingEntry)

            assertTrinoExceptionThrownBy {
                registry.validateIsolation(
                        nodeId = "node-1",
                        selfCatalogName = "cat_a",
                        selfRegistrationId = UUID.randomUUID(),
                        selfCatalogRootRaw = selfSpec.first,
                        selfScanRootRaw = selfSpec.first,
                        selfContext = { selfSpec.second })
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
                        selfContext = { selfSpec.second })
            }.doesNotThrowAnyException()
        }

        // Disjoint pairs (including shared string prefix /lake vs /lake2 and different nodes).
        val disjointPairs = listOf(
                Pair(lakeDir.toUri().toString() to localAtHostRootCtx, siblingPrefixDir.toUri().toString() to localAtHostRootCtx),
                Pair("local:///lake" to localAtBaseCtx, "local:///lake2" to localAtBaseCtx),
                Pair("s3://my-bucket/lake" to s3Ctx, "s3://my-bucket/lake2" to s3Ctx),
                Pair("s3://bucket-a/lake" to s3Ctx, "s3://bucket-b/lake" to s3Ctx),
                Pair("s3://my-bucket/lake" to s3Ctx, "gs://my-bucket/lake2" to gcsCtx),
                Pair("gs://bucket-a/lake" to gcsCtx, "s3://bucket-b/lake" to s3Ctx),
                Pair("s3://my-bucket/lake" to s3Ctx, lakeDir.toUri().toString() to localAtHostRootCtx))

        for ((selfSpec, siblingSpec) in disjointPairs) {
            val registry = DucklakeStorageRootRegistry()
            registry.register(DucklakeStorageRootRegistry.RegisteredCatalogRoot(
                    nodeId = "node-1",
                    catalogName = "cat_b",
                    registrationId = UUID.randomUUID(),
                    visitRoots = { _, visit -> visit(siblingSpec.first) },
                    contextSupplier = { siblingSpec.second }))
            assertThatCode {
                registry.validateIsolation(
                        nodeId = "node-1",
                        selfCatalogName = "cat_a",
                        selfRegistrationId = UUID.randomUUID(),
                        selfCatalogRootRaw = selfSpec.first,
                        selfScanRootRaw = selfSpec.first,
                        selfContext = { selfSpec.second })
            }.doesNotThrowAnyException()
        }

        // Sibling on a DIFFERENT node ID does not collide with this server node.
        val multiNodeRegistry = DucklakeStorageRootRegistry()
        multiNodeRegistry.register(DucklakeStorageRootRegistry.RegisteredCatalogRoot(
                nodeId = "other-node",
                catalogName = "cat_b",
                registrationId = UUID.randomUUID(),
                visitRoots = { _, visit -> visit(lakeDir.toUri().toString()) },
                contextSupplier = { localAtHostRootCtx }))
        assertThatCode {
            multiNodeRegistry.validateIsolation(
                    nodeId = "node-1",
                    selfCatalogName = "cat_a",
                    selfRegistrationId = UUID.randomUUID(),
                    selfCatalogRootRaw = lakeDir.toUri().toString(),
                    selfScanRootRaw = lakeDir.toUri().toString(),
                    selfContext = { localAtHostRootCtx })
        }.doesNotThrowAnyException()

        // Fail-closed cases when root isolation cannot be established.
        val failClosedRoots = listOf(
                Pair(lakeDir.toString(), localAtHostRootCtx),
                Pair(danglingLink.toUri().toString(), localAtHostRootCtx),
                Pair("file://${lakeDir}/../escape", localAtHostRootCtx),
                Pair("file://${lakeDir}//double", localAtHostRootCtx),
                Pair("FILE://${lakeDir}/", localAtHostRootCtx),
                Pair("s3://bucket/a\\b", s3Ctx),
                Pair("hdfs:///no-authority/lake", localAtHostRootCtx),
                Pair("hdfs://nameservice/lake", localAtHostRootCtx),
                Pair("hdfs://namenode:65536/lake", localAtHostRootCtx),
                Pair("customfs://host/lake", localAtHostRootCtx),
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
                        selfContext = { badCtx })
            }.hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("cannot establish dedicated non-overlapping storage-root isolation")
        }

        // Scan root outside catalog root fails closed.
        assertTrinoExceptionThrownBy {
            DucklakeStorageRootRegistry().validateIsolation(
                    nodeId = "node-1",
                    selfCatalogName = "cat_a",
                    selfRegistrationId = UUID.randomUUID(),
                    selfCatalogRootRaw = lakeDir.toUri().toString(),
                    selfScanRootRaw = siblingPrefixDir.toUri().toString(),
                    selfContext = { localAtHostRootCtx })
        }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("outside catalog 'cat_a' dedicated storage root")

        // Unreadable sibling catalog metadata root fails closed.
        val failingSiblingRegistry = DucklakeStorageRootRegistry()
        failingSiblingRegistry.register(DucklakeStorageRootRegistry.RegisteredCatalogRoot(
                nodeId = "node-1",
                catalogName = "broken_sibling",
                registrationId = UUID.randomUUID(),
                visitRoots = { _, _ -> throw IllegalStateException("metadata DB unreachable") },
                contextSupplier = { localAtHostRootCtx }))
        assertTrinoExceptionThrownBy {
            failingSiblingRegistry.validateIsolation(
                    nodeId = "node-1",
                    selfCatalogName = "cat_a",
                    selfRegistrationId = UUID.randomUUID(),
                    selfCatalogRootRaw = lakeDir.toUri().toString(),
                    selfScanRootRaw = lakeDir.toUri().toString(),
                    selfContext = { localAtHostRootCtx })
        }.hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("cannot verify storage root of sibling DuckLake catalog 'broken_sibling'")
    }

    @Test
    fun hdfsCatalogAndSiblingRootsRefuseSweepBeforeAnyFilesystemWork() {
        val roots = listOf(
                "hdfs://namenode/warehouse",
                "hdfs://namenode.example.com:8020/warehouse/",
                "hdfs://namenode/.reserved",
                "hdfs://namenode/.reserved/raw/warehouse",
                "hdfs://namenode/.reserved/.inodes/16386")
        val fsCalls = AtomicInteger()
        val caller = sessionFor("maint_user")
        for (root in roots) {
            val siblingRegistry = DucklakeStorageRootRegistry()
            siblingRegistry.register(registration(root).copy(
                    contextSupplier = { throw AssertionError("An HDFS root must not need filesystem context") }))
            val cases = listOf(
                    sweepProcedure(DucklakeStorageRootRegistry(), catalogRoot = root,
                            onCreate = { fsCalls.incrementAndGet() }, onDelete = {}) to "catalog 'self_cat' data_path",
                    sweepProcedure(DucklakeStorageRootRegistry(), configuredRoot = root,
                            onCreate = { fsCalls.incrementAndGet() }, onDelete = {}) to "configured data_path",
                    sweepProcedure(siblingRegistry,
                            onCreate = { fsCalls.incrementAndGet() }, onDelete = {}) to "sibling catalog 'sibling_cat'")
            for ((procedure, label) in cases) {
                for (dryRun in listOf(false, true)) {
                    assertTrinoExceptionThrownBy {
                        procedure.removeOrphanFiles(caller, AllowAllAccessControl(), null, null, "7d", dryRun)
                    }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("HDFS storage roots are unsupported", label)
                }
            }
        }
        assertThat(fsCalls.get()).isZero()
    }

    @Test
    fun hdfsScanRootAndConfiguredSiblingRootAreRefused() {
        val registry = DucklakeStorageRootRegistry()
        val fsCalls = AtomicInteger()
        val fsConfig = FileSystemConfig().setHadoopEnabled(true)
        val root = "hdfs://namenode/.reserved/raw/warehouse"
        assertTrinoExceptionThrownBy {
            registry.validateIsolation(
                    "node-1", "self_cat", UUID.randomUUID(), "memory:///warehouse", root,
                    { throw AssertionError("An HDFS scan root must not need filesystem context") })
        }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("HDFS storage roots are unsupported", "scan root")

        val sibling = DucklakeCatalogStorageRootHandle(
                registry, "node-1", "configured_sibling", failOnAnyCatalogCall(AtomicInteger()),
                DucklakeConfig().setDataPath(root),
                emptyMap(), fsConfig, failOnAnyFsCall(fsCalls))
        sibling.register()
        try {
            val procedure = sweepProcedure(registry, onCreate = { fsCalls.incrementAndGet() }, onDelete = {})
            assertTrinoExceptionThrownBy {
                procedure.removeOrphanFiles(sessionFor("maint_user"), AllowAllAccessControl(), null, null, "7d", false)
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining(
                    "HDFS storage roots are unsupported", "sibling catalog 'configured_sibling'")
        }
        finally {
            sibling.unregister()
        }
        assertThat(fsCalls.get()).isZero()
    }

    @Test
    fun isolatedNonHdfsRootStillDeletesOrphansWithDisjointSibling() {
        val registry = DucklakeStorageRootRegistry()
        registry.register(registration("memory:///other_warehouse"))
        val deletes = AtomicInteger()
        val procedure = sweepProcedure(registry, onDelete = { deletes.incrementAndGet() })
        procedure.removeOrphanFiles(sessionFor("maint_user"), AllowAllAccessControl(), null, null, "7d", false)
        assertThat(deletes.get()).isEqualTo(1)
    }

    @Test
    fun overlappingRootRefusalAbortsBeforeReferencePagingOrFilesystemCreation() {
        val sharedDir = Files.createDirectories(tempDir.resolve("shared"))
        val registry = DucklakeStorageRootRegistry()
        val fsConfig = FileSystemConfig().setLocalEnabled(true)
        val localContext = StorageRootContext(fsConfig, localRootPath = Path.of("/"))
        registry.register(DucklakeStorageRootRegistry.RegisteredCatalogRoot(
                nodeId = "node-1",
                catalogName = "sibling_cat",
                registrationId = UUID.randomUUID(),
                visitRoots = { _, visit -> visit("file://${sharedDir}/") },
                contextSupplier = { localContext }))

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
                "getCleanupDataPath" -> sharedDir.toUri().toString()
                else -> throw AssertionError("Overlapping root must fail before catalog.${method.name}")
            }
        } as DucklakeCatalog
        val fsCalls = AtomicInteger(0)
        val failFs = failOnAnyFsCall(fsCalls)
        val config = DucklakeConfig()
                .setDataPath(sharedDir.toUri().toString())
                .setMaintenanceAdminUsers("maint_user")
                .setRemoveOrphanFilesStorageRootOwnership("dedicated")
        val handle = DucklakeCatalogStorageRootHandle(
                registry = registry,
                nodeId = "node-1",
                catalogName = "self_cat",
                catalog = catalog,
                config = config,
                catalogConfig = emptyMap(),
                fileSystemConfig = fsConfig,
                fileSystemFactory = failFs,
                localRootOverride = Path.of("/"))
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

    @Test
    fun siblingPagesVisitRetainedFilesDroppedOwnersAndScheduledPathsWithinBudget() {
        val warehouse = Files.createDirectories(tempDir.resolve("sibling"))
        val config = DucklakeTestCatalogEnvironment.createLocalCatalog(tempDir.resolve("sibling.db"), warehouse)
        val columns = listOf(TableColumnSpec.leaf("id", "int32", true))
        val absoluteFile = tempDir.resolve("external/ducklake-history.parquet").toString()
        val relativeFile = "ducklake-history-relative.parquet"
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { sibling ->
            sibling.createSchema("s")
            sibling.createTable("s", "dropped", columns, null, TableLocationSpec("dropped/", true))
            val tableId = checkNotNull(sibling.getTable("s", "dropped", sibling.currentSnapshotId)).tableId
            sibling.commitInsert(tableId, listOf(
                    DucklakeWriteFragment(absoluteFile, false, "parquet", 10L, 0L, 1L, emptyList(), emptyMap(), null, null),
                    DucklakeWriteFragment(relativeFile, true, "parquet", 10L, 0L, 1L, emptyList(), emptyMap(), null, null)))
            sibling.dropTable("s", "dropped")
            sibling.createTable("s", "first_active", columns, null, TableLocationSpec("first/", true))
            sibling.createTable("s", "second_active", columns, null, TableLocationSpec("second/", true))

            DriverManager.getConnection(config.getCatalogDatabaseUrl()).use { connection ->
                connection.createStatement().use { statement ->
                    statement.executeUpdate(
                            "INSERT INTO ducklake_files_scheduled_for_deletion " +
                                    "(data_file_id, path, path_is_relative, schedule_start) " +
                                    "VALUES (10000, 'scheduled/ducklake-queued.parquet', true, NULL)")
                }
            }
            val locations = DucklakeStorageLocations(sibling, config)
            val paths = mutableListOf<String>()
            val budget = DucklakeStorageLocations.Budget(1, 20, 10_000) {}
            locations.visitRoots(budget) { paths.add(it) }
            assertThat(paths).contains(
                    "$warehouse/", "$warehouse/s/", "$warehouse/s/first/", "$warehouse/s/second/",
                    "$warehouse/s/dropped/", absoluteFile, "$warehouse/s/dropped/$relativeFile",
                    "$warehouse/scheduled/ducklake-queued.parquet")

            assertTrinoExceptionThrownBy {
                locations.visitRoots(DucklakeStorageLocations.Budget(1, 2, 10_000) {}) {}
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("catalog storage location item budget exhausted")

            val cancelled = AtomicBoolean()
            val cancelBetweenPages = DucklakeStorageLocations.Budget(1, 20, 10_000) {
                if (cancelled.get()) throw TrinoException(USER_CANCELED, "cancelled during sibling reference paging")
            }
            assertTrinoExceptionThrownBy {
                locations.visitRoots(cancelBetweenPages) { path ->
                    if (path == absoluteFile) cancelled.set(true)
                }
            }.hasErrorCode(USER_CANCELED)
        }
    }

    @Test
    fun droppedInstanceRemainsVisibleAfterCatalogNameIsRecreatedUntilShutdown() {
        val registry = DucklakeStorageRootRegistry()
        val olderInstance = registration("memory:///warehouse", "self_cat")
        val replacement = registration("memory:///another", "self_cat")
        registry.register(olderInstance)
        // DROP has unpublished the old connector, but Trino has not called its shutdown.
        registry.register(replacement)
        assertTrinoExceptionThrownBy {
            registry.validateIsolation(
                    "node-1", "self_cat", replacement.registrationId,
                    "memory:///warehouse", "memory:///warehouse", { StorageRootContext(FileSystemConfig()) })
        }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("overlaps DuckLake catalog 'self_cat'")

        registry.unregister(olderInstance)
        assertThatCode {
            registry.validateIsolation(
                    "node-1", "self_cat", replacement.registrationId,
                    "memory:///warehouse", "memory:///warehouse", { StorageRootContext(FileSystemConfig()) })
        }.doesNotThrowAnyException()
        assertTrinoExceptionThrownBy {
            registry.validateIsolation(
                    "node-1", "other_cat", UUID.randomUUID(),
                    "memory:///another", "memory:///another", { StorageRootContext(FileSystemConfig()) })
        }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("overlaps DuckLake catalog 'self_cat'")
    }

    @Test
    fun overlappingRegistrationDuringListingIsCaughtBeforeDeletion() {
        val registry = DucklakeStorageRootRegistry()
        val deletes = AtomicInteger()
        val procedure = sweepProcedure(registry, onList = {
            registry.register(registration("memory:///warehouse/sibling"))
        }, onDelete = { deletes.incrementAndGet() })
        assertTrinoExceptionThrownBy {
            procedure.removeOrphanFiles(sessionFor("maint_user"), AllowAllAccessControl(), null, null, "7d", false)
        }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("overlaps DuckLake catalog 'sibling_cat'")
        assertThat(deletes.get()).isZero()
    }

    @Test
    fun registrationWaitsUntilDeletionCompletes() {
        val registry = DucklakeStorageRootRegistry()
        val deleting = CountDownLatch(1)
        val finishDelete = CountDownLatch(1)
        val registering = CountDownLatch(1)
        val procedure = sweepProcedure(registry, onDelete = {
            deleting.countDown()
            check(finishDelete.await(10, TimeUnit.SECONDS))
        })
        Executors.newFixedThreadPool(2).use { executor ->
            val sweep = executor.submit {
                procedure.removeOrphanFiles(sessionFor("maint_user"), AllowAllAccessControl(), null, null, "7d", false)
            }
            try {
                assertThat(deleting.await(10, TimeUnit.SECONDS)).isTrue()
                val registration = executor.submit {
                    registering.countDown()
                    registry.register(registration("memory:///warehouse"))
                }
                assertThat(registering.await(10, TimeUnit.SECONDS)).isTrue()
                assertThatThrownBy { registration.get(200, TimeUnit.MILLISECONDS) }.isInstanceOf(TimeoutException::class.java)
                finishDelete.countDown()
                registration.get(10, TimeUnit.SECONDS)
                sweep.get(10, TimeUnit.SECONDS)
            }
            finally {
                finishDelete.countDown()
            }
        }
    }

    private fun registration(path: String, catalogName: String = "sibling_cat") =
        DucklakeStorageRootRegistry.RegisteredCatalogRoot(
                nodeId = "node-1",
                catalogName = catalogName,
                registrationId = UUID.randomUUID(),
                visitRoots = { _, visit -> visit(path) },
                contextSupplier = { StorageRootContext(FileSystemConfig()) })

    private fun sweepProcedure(
            registry: DucklakeStorageRootRegistry,
            catalogRoot: String = "memory:///warehouse",
            configuredRoot: String? = null,
            onCreate: () -> Unit = {},
            onList: () -> Unit = {},
            onDelete: () -> Unit,
    ): DucklakeRemoveOrphanFilesProcedure {
        val catalog = stubOrphanSweepCatalog(catalogRoot)
        val orphan = Location.of("memory:///warehouse/ducklake-aged.parquet")
        val fileSystem = Proxy.newProxyInstance(
                TrinoFileSystem::class.java.classLoader,
                arrayOf(TrinoFileSystem::class.java)) { _, method, args ->
            when (method.name) {
                "listFiles" -> {
                    onList()
                    val files = listOf(FileEntry(orphan, 1, Instant.EPOCH, Optional.empty())).iterator()
                    object : FileIterator {
                        override fun hasNext() = files.hasNext()
                        override fun next() = files.next()
                    }
                }
                "deleteFiles" -> {
                    assertThat(args[0]).isEqualTo(listOf(orphan))
                    onDelete()
                }
                else -> throw AssertionError("Unexpected filesystem.${method.name}")
            }
        } as TrinoFileSystem
        val fsFactory = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem {
                onCreate()
                return fileSystem
            }
        }
        val config = DucklakeConfig()
                .setDataPath(configuredRoot)
                .setMaintenanceAdminUsers("maint_user")
                .setRemoveOrphanFilesStorageRootOwnership("dedicated")
        val fsConfig = FileSystemConfig().setHadoopEnabled(true)
        val handle = DucklakeCatalogStorageRootHandle(
                registry, "node-1", "self_cat", catalog, config, emptyMap(), fsConfig, fsFactory,
                ownerHistoryCheckOverride = { _, _, _ -> })
        return DucklakeRemoveOrphanFilesProcedure(catalog, fsFactory, config, DucklakeFilePathIdentity(fsConfig), fsConfig, handle)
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
