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
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.plugin.base.security.AllowAllAccessControl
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
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.util.concurrent.atomic.AtomicInteger

/**
 * Pure unit tests for catalog-wide maintenance authorization:
 * - EXECUTE-not-admin denial makes zero catalog or filesystem calls (default empty and non-empty allowlists).
 * - Admin-not-EXECUTE denial makes zero catalog or filesystem calls.
 */
class TestDucklakeCatalogMaintenancePolicyUnit {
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
                        .setDataPath("memory:///warehouse"),
                // Non-empty allowlist for different user/group (also checks exact username case sensitivity).
                DucklakeConfig()
                        .setDataPath("memory:///warehouse")
                        .setMaintenanceAdminUsers("ops_admin")
                        .setMaintenanceAdminGroups("lake_ops"))

        val callers = listOf(
                sessionFor("admin"),
                sessionFor("OPS_ADMIN"),
                sessionFor("regular_user", setOf("other_group")))

        for (config in configs) {
            val fsConfig = FileSystemConfig()
            val expireProc = DucklakeExpireSnapshotsProcedure(failCatalog, config)
            val cleanupProc = DucklakeCleanupOldFilesProcedure(
                    failCatalog, failFs, config, DucklakeFilePathIdentity(fsConfig))

            for (caller in callers) {
                for (dryRun in listOf(false, true)) {
                    assertTrinoExceptionThrownBy {
                        expireProc.expireSnapshots(caller, allowExecute, "0s", listOf(1L), dryRun)
                    }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")

                    assertTrinoExceptionThrownBy {
                        cleanupProc.cleanupOldFiles(caller, allowExecute, "0s", dryRun)
                    }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")
                }

                // Guarded MethodHandle path (real CallTask parameter ordering).
                assertTrinoExceptionThrownBy {
                    expireProc.get().methodHandle.invoke("7d", null, true, caller, allowExecute)
                }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")

                assertTrinoExceptionThrownBy {
                    cleanupProc.get().methodHandle.invoke("7d", true, caller, allowExecute)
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
        val fsConfig = FileSystemConfig()
        val expireProc = DucklakeExpireSnapshotsProcedure(failCatalog, config)
        val cleanupProc = DucklakeCleanupOldFilesProcedure(
                failCatalog, failFs, config, DucklakeFilePathIdentity(fsConfig))

        for (caller in listOf(
                sessionFor("maint_user"),
                sessionFor("other_user", setOf("maint_group")))) {
            assertTrinoExceptionThrownBy {
                expireProc.expireSnapshots(caller, denyExecute, "7d", null, false)
            }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")

            assertTrinoExceptionThrownBy {
                cleanupProc.cleanupOldFiles(caller, denyExecute, "7d", false)
            }.hasErrorCode(PERMISSION_DENIED).hasMessageContaining("Access Denied")
        }

        assertThat(checkedProcedures).containsExactly(
                SchemaRoutineName("system", "expire_snapshots"),
                SchemaRoutineName("system", "cleanup_old_files"),
                SchemaRoutineName("system", "expire_snapshots"),
                SchemaRoutineName("system", "cleanup_old_files"))
        assertThat(catalogCalls.get()).isZero()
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
