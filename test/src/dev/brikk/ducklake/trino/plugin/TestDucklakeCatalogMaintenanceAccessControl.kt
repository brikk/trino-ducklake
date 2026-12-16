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

import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.Session
import io.trino.plugin.base.security.FileBasedSystemAccessControl
import io.trino.plugin.base.security.testing.TestingSystemAccessControlContext
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.security.GroupProvider
import io.trino.spi.security.Identity
import io.trino.testing.AbstractTestQueryFramework
import io.trino.testing.DistributedQueryRunner
import io.trino.testing.QueryRunner
import io.trino.testing.TestingSession.testSessionBuilder
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.sql.DriverManager
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID

/**
 * End-to-end authorization tests for catalog-wide maintenance procedures
 * (`expire_snapshots`, `cleanup_old_files`) using Trino's real
 * [FileBasedSystemAccessControl], multiple mounted DuckLake catalogs in one server, real
 * PostgreSQL metadata catalogs, and real host filesystem directories.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeCatalogMaintenanceAccessControl : AbstractTestQueryFramework() {
    private lateinit var rootDir: Path
    private lateinit var isolatedCatalog: CatalogFixture
    private lateinit var defaultPolicyCatalog: CatalogFixture
    private lateinit var adminCatalog: CatalogFixture

    private data class CatalogFixture(
            val config: DucklakeConfig,
            val dataDir: Path,
    )

    override fun createQueryRunner(): QueryRunner {
        rootDir = Files.createTempDirectory("ducklake-maint-policy-e2e-")

        val rulesFile = rootDir.resolve("rules.json")
        Files.writeString(rulesFile, RULES_JSON)
        val systemAccessControl = FileBasedSystemAccessControl.Factory().create(
                mapOf("security.config-file" to rulesFile.toAbsolutePath().toString()),
                TestingSystemAccessControlContext())

        val defaultSession = testSessionBuilder()
                .setIdentity(Identity.ofUser("maint_admin"))
                .setCatalog(ISOLATED_CATALOG)
                .setSchema(SCHEMA)
                .build()
        val runner = DistributedQueryRunner.builder(defaultSession)
                .setSystemAccessControl(systemAccessControl)
                .build()
        try {
            runner.groupProvider.setConfiguredGroupProvider(GroupProvider { user ->
                if (user == "group_admin") setOf("maint_ops") else emptySet()
            })
            runner.installPlugin(DucklakePlugin())

            val isoDir = Files.createDirectories(rootDir.resolve("iso_lake"))
            val prefixSiblingDir = Files.createDirectories(rootDir.resolve("iso_lake2"))
            isolatedCatalog = mountCatalog(
                    runner, ISOLATED_CATALOG, isoDir, isoDir.toUri().toString(),
                    mapOf(
                            "ducklake.maintenance.admin-users" to "maint_admin,admin_no_exec",
                            "ducklake.maintenance.admin-groups" to "maint_ops",
                            "ducklake.maintenance.min-retention" to "0s"))
            mountCatalog(
                    runner, PREFIX_SIBLING_CATALOG, prefixSiblingDir, prefixSiblingDir.toUri().toString(),
                    mapOf(
                            "ducklake.maintenance.admin-users" to "other_admin",
                            "ducklake.maintenance.min-retention" to "0s"))

            val defaultDir = Files.createDirectories(rootDir.resolve("default_policy"))
            defaultPolicyCatalog = mountCatalog(
                    runner, DEFAULT_POLICY_CATALOG, defaultDir, defaultDir.toUri().toString(),
                    mapOf("ducklake.maintenance.min-retention" to "0s"))

            val adminDir = Files.createDirectories(rootDir.resolve("admin"))
            adminCatalog = mountCatalog(
                    runner, ADMIN_CATALOG, adminDir, adminDir.toUri().toString(),
                    mapOf(
                            "ducklake.maintenance.admin-users" to "maint_admin",
                            "ducklake.maintenance.min-retention" to "0s"))

            return runner
        }
        catch (e: Throwable) {
            runner.close()
            throw e
        }
    }

    @AfterAll
    fun cleanupTempRoot() {
        if (::rootDir.isInitialized && Files.exists(rootDir)) {
            Files.walk(rootDir).use { walk ->
                walk.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
    }

    @Test
    fun executeNotAdminAndAdminNotExecuteDeniedWithZeroCatalogOrFilesystemMutations() {
        val table = "acl_maint_denied_tbl"
        val maintSession = sessionFor("maint_admin", ISOLATED_CATALOG)
        computeActual(maintSession, "CREATE TABLE $ISOLATED_CATALOG.$SCHEMA.$table (id INTEGER)")
        computeActual(maintSession, "INSERT INTO $ISOLATED_CATALOG.$SCHEMA.$table VALUES (1)")
        computeActual(maintSession, "INSERT INTO $ISOLATED_CATALOG.$SCHEMA.$table VALUES (2)")
        val snapshotsBefore = snapshotCount(isolatedCatalog)
        val expirableId = oldestSnapshotId(isolatedCatalog)
        val scheduledFile = plantScheduledFile(isolatedCatalog.dataDir, "ducklake-denied-scheduled.parquet")
        insertScheduledDeletion(isolatedCatalog, 800_001L, scheduledFile.toString(), relative = false)

        try {
            // 1. EXECUTE-not-admin (even with table OWNERSHIP + INSERT/UPDATE/DELETE) is denied on both procedures.
            for (dryRun in listOf(false, true)) {
                assertAccessDenied("exec_only", ISOLATED_CATALOG,
                        "CALL $ISOLATED_CATALOG.system.expire_snapshots(snapshot_ids => ARRAY[$expirableId], dry_run => $dryRun)")
                assertAccessDenied("exec_only", ISOLATED_CATALOG,
                        "CALL $ISOLATED_CATALOG.system.cleanup_old_files(retention_threshold => '0s', dry_run => $dryRun)")
            }

            // 2. Admin-not-EXECUTE (in ducklake.maintenance.admin-users, but no Trino EXECUTE privilege) is denied.
            for (dryRun in listOf(false, true)) {
                assertAccessDenied("admin_no_exec", ISOLATED_CATALOG,
                        "CALL $ISOLATED_CATALOG.system.expire_snapshots(snapshot_ids => ARRAY[$expirableId], dry_run => $dryRun)")
                assertAccessDenied("admin_no_exec", ISOLATED_CATALOG,
                        "CALL $ISOLATED_CATALOG.system.cleanup_old_files(retention_threshold => '0s', dry_run => $dryRun)")
            }

            // 3. Zero catalog or filesystem mutation occurred.
            assertThat(snapshotCount(isolatedCatalog)).isEqualTo(snapshotsBefore)
            assertThat(scheduledDeletionCount(isolatedCatalog)).isEqualTo(1L)
            assertThat(scheduledFile).exists()

            // 4. Table-scoped procedure remains unchanged: non-admin table_writer can still compact tables.
            computeActual(sessionFor("table_writer", ISOLATED_CATALOG),
                    "CALL $ISOLATED_CATALOG.system.rewrite_data_files(schema_name => '$SCHEMA', table_name => '$table')")
            assertThat(computeScalar(maintSession, "SELECT count(*) FROM $ISOLATED_CATALOG.$SCHEMA.$table")).isEqualTo(2L)
        }
        finally {
            deleteScheduledDeletion(isolatedCatalog, 800_001L)
            Files.deleteIfExists(scheduledFile)
            tryDropTable(ISOLATED_CATALOG, table)
        }
    }

    @Test
    fun defaultEmptyAllowlistFailsClosed() {
        val maintDefault = sessionFor("maint_admin", DEFAULT_POLICY_CATALOG)
        val table = "default_policy_tbl"
        computeActual(maintDefault, "CREATE TABLE $DEFAULT_POLICY_CATALOG.$SCHEMA.$table (id INTEGER)")

        val maintAdmin = sessionFor("maint_admin", ADMIN_CATALOG)
        computeActual(maintAdmin, "CREATE TABLE $ADMIN_CATALOG.$SCHEMA.$table (id INTEGER)")
        computeActual(maintAdmin, "INSERT INTO $ADMIN_CATALOG.$SCHEMA.$table VALUES (1)")
        computeActual(maintAdmin, "TRUNCATE TABLE $ADMIN_CATALOG.$SCHEMA.$table")
        computeActual(maintAdmin, "INSERT INTO $ADMIN_CATALOG.$SCHEMA.$table VALUES (2)")

        try {
            // Default empty allowlist denies even maint_admin with full Trino ACLs on both procedures.
            assertAccessDenied("maint_admin", DEFAULT_POLICY_CATALOG,
                    "CALL $DEFAULT_POLICY_CATALOG.system.expire_snapshots(retention_threshold => '7d', dry_run => true)")
            assertAccessDenied("maint_admin", DEFAULT_POLICY_CATALOG,
                    "CALL $DEFAULT_POLICY_CATALOG.system.cleanup_old_files(retention_threshold => '7d', dry_run => true)")
            val expirable = oldestSnapshotId(adminCatalog)
            computeActual(maintAdmin,
                    "CALL $ADMIN_CATALOG.system.expire_snapshots(snapshot_ids => ARRAY[$expirable], dry_run => false)")
            computeActual(maintAdmin,
                    "CALL $ADMIN_CATALOG.system.cleanup_old_files(retention_threshold => '0s', dry_run => false)")
        }
        finally {
            tryDropTable(DEFAULT_POLICY_CATALOG, table)
            tryDropTable(ADMIN_CATALOG, table)
        }
    }

    @Test
    fun maintenanceChecksCatalogSpecificUsersGroupsAndEncryption() {
        val maintIso = sessionFor("maint_admin", ISOLATED_CATALOG)
        val groupIso = sessionFor("group_admin", ISOLATED_CATALOG, groups = setOf("maint_ops"))
        val otherInSiblingSession = sessionFor("other_admin", PREFIX_SIBLING_CATALOG)

        val table = "isolated_ok_tbl"
        computeActual(maintIso, "CREATE TABLE $ISOLATED_CATALOG.$SCHEMA.$table (id INTEGER)")
        computeActual(maintIso, "INSERT INTO $ISOLATED_CATALOG.$SCHEMA.$table VALUES (1)")
        computeActual(maintIso, "TRUNCATE TABLE $ISOLATED_CATALOG.$SCHEMA.$table")
        computeActual(maintIso, "INSERT INTO $ISOLATED_CATALOG.$SCHEMA.$table VALUES (2)")

        val siblingTable = "sibling_ok_tbl"
        computeActual(otherInSiblingSession, "CREATE TABLE $PREFIX_SIBLING_CATALOG.$SCHEMA.$siblingTable (id INTEGER)")
        computeActual(otherInSiblingSession, "INSERT INTO $PREFIX_SIBLING_CATALOG.$SCHEMA.$siblingTable VALUES (10)")

        try {
            // 1. Cross-catalog admin isolation: other_admin is admin ONLY on prefix_sibling_cat, NOT isolated_cat.
            // Even from a prefix_sibling_cat session, calling isolated_cat.system.* MUST be denied.
            assertAccessDenied("other_admin", PREFIX_SIBLING_CATALOG,
                    "CALL $ISOLATED_CATALOG.system.expire_snapshots(retention_threshold => '7d', dry_run => true)")
            assertAccessDenied("other_admin", PREFIX_SIBLING_CATALOG,
                    "CALL $ISOLATED_CATALOG.system.cleanup_old_files(retention_threshold => '7d', dry_run => true)")
            val expirableBefore = oldestSnapshotId(isolatedCatalog)
            computeActual(maintIso,
                    "CALL $ISOLATED_CATALOG.system.expire_snapshots(snapshot_ids => ARRAY[$expirableBefore], dry_run => false)")
            computeActual(maintIso,
                    "CALL $ISOLATED_CATALOG.system.cleanup_old_files(retention_threshold => '0s', dry_run => false)")
            assertThat(computeScalar(maintIso, "SELECT id FROM $ISOLATED_CATALOG.$SCHEMA.$table")).isEqualTo(2)

            // Group authorization works without an individual user grant.
            computeActual(groupIso,
                    "CALL $ISOLATED_CATALOG.system.expire_snapshots(retention_threshold => '7d', dry_run => true)")
            computeActual(groupIso,
                    "CALL $ISOLATED_CATALOG.system.cleanup_old_files(retention_threshold => '7d', dry_run => true)")

            // Even an authorized admin cannot operate on encrypted data.
            setCatalogEncrypted(isolatedCatalog, true)
            try {
                val encryptedMsg = "DuckLake catalog is encrypted; this connector cannot read encrypted data files"
                assertTrinoExceptionThrownBy {
                    computeActual(maintIso,
                            "CALL $ISOLATED_CATALOG.system.expire_snapshots(retention_threshold => '7d', dry_run => true)")
                }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining(encryptedMsg)
                assertTrinoExceptionThrownBy {
                    computeActual(maintIso,
                            "CALL $ISOLATED_CATALOG.system.cleanup_old_files(retention_threshold => '7d', dry_run => true)")
                }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining(encryptedMsg)
            }
            finally {
                setCatalogEncrypted(isolatedCatalog, false)
            }

            // Plaintext restored after clearing encrypted flag.
            computeActual(maintIso,
                    "CALL $ISOLATED_CATALOG.system.cleanup_old_files(retention_threshold => '7d', dry_run => true)")
        }
        finally {
            tryDropTable(ISOLATED_CATALOG, table)
            tryDropTable(PREFIX_SIBLING_CATALOG, siblingTable)
        }
    }

    private fun mountCatalog(
            runner: DistributedQueryRunner,
            catalogName: String,
            dataDir: Path,
            configuredDataPath: String,
            extraProperties: Map<String, String>,
    ): CatalogFixture {
        val dbName = "maint_acl_${catalogName}_${UUID.randomUUID().toString().replace("-", "").take(10)}"
        val config = DucklakeTestCatalogEnvironment.createPostgresCatalog(dbName, configuredDataPath)
                .setDataPath(configuredDataPath)
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { it.createSchema(SCHEMA) }
        val props = DucklakeTestCatalogEnvironment.connectorProperties(config) +
                mapOf("fs.local.enabled" to "true", "local.location" to "/") +
                extraProperties
        runner.createCatalog(catalogName, "ducklake", props)
        return CatalogFixture(config, dataDir)
    }

    private fun sessionFor(
            user: String,
            catalog: String,
            groups: Set<String> = emptySet(),
    ): Session =
        testSessionBuilder()
                .setIdentity(Identity.forUser(user).withGroups(groups).build())
                .setCatalog(catalog)
                .setSchema(SCHEMA)
                .build()

    private fun assertAccessDenied(user: String, catalog: String, sql: String) {
        assertThatThrownBy { computeActual(sessionFor(user, catalog), sql) }
                .hasMessageContaining("Access Denied")
    }

    private fun plantScheduledFile(dir: Path, name: String): Path {
        Files.createDirectories(dir)
        val file = dir.resolve(name)
        Files.write(file, byteArrayOf(1, 2, 3, 4))
        Files.setLastModifiedTime(file, FileTime.from(Instant.now().minus(10, ChronoUnit.DAYS)))
        return file
    }

    private fun snapshotCount(fixture: CatalogFixture): Long = queryLong(fixture, "SELECT count(*) FROM ducklake_snapshot")

    private fun oldestSnapshotId(fixture: CatalogFixture): Long =
        queryLong(fixture, "SELECT min(snapshot_id) FROM ducklake_snapshot")

    private fun scheduledDeletionCount(fixture: CatalogFixture): Long =
        queryLong(fixture, "SELECT count(*) FROM ducklake_files_scheduled_for_deletion")

    private fun insertScheduledDeletion(fixture: CatalogFixture, fileId: Long, path: String, relative: Boolean) {
        DriverManager.getConnection(
                fixture.config.getCatalogDatabaseUrl(),
                fixture.config.getCatalogDatabaseUser(),
                fixture.config.getCatalogDatabasePassword()).use { conn ->
            conn.prepareStatement(
                    "INSERT INTO ducklake_files_scheduled_for_deletion " +
                            "(data_file_id, path, path_is_relative, schedule_start) VALUES (?, ?, ?, TIMESTAMP '2020-01-01 00:00:00')").use { ps ->
                ps.setLong(1, fileId)
                ps.setString(2, path)
                ps.setBoolean(3, relative)
                ps.executeUpdate()
            }
        }
    }

    private fun deleteScheduledDeletion(fixture: CatalogFixture, fileId: Long) {
        DriverManager.getConnection(
                fixture.config.getCatalogDatabaseUrl(),
                fixture.config.getCatalogDatabaseUser(),
                fixture.config.getCatalogDatabasePassword()).use { conn ->
            conn.prepareStatement("DELETE FROM ducklake_files_scheduled_for_deletion WHERE data_file_id = ?").use { ps ->
                ps.setLong(1, fileId)
                ps.executeUpdate()
            }
        }
    }

    private fun setCatalogEncrypted(fixture: CatalogFixture, encrypted: Boolean) {
        DriverManager.getConnection(
                fixture.config.getCatalogDatabaseUrl(),
                fixture.config.getCatalogDatabaseUser(),
                fixture.config.getCatalogDatabasePassword()).use { conn ->
            conn.prepareStatement("DELETE FROM ducklake_metadata WHERE key = 'encrypted'").use { it.executeUpdate() }
            if (encrypted) {
                conn.prepareStatement("INSERT INTO ducklake_metadata (key, value) VALUES ('encrypted', 'true')")
                        .use { it.executeUpdate() }
            }
        }
    }

    private fun queryLong(fixture: CatalogFixture, sql: String): Long {
        DriverManager.getConnection(
                fixture.config.getCatalogDatabaseUrl(),
                fixture.config.getCatalogDatabaseUser(),
                fixture.config.getCatalogDatabasePassword()).use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery(sql).use { rs ->
                    check(rs.next())
                    return rs.getLong(1)
                }
            }
        }
    }

    private fun tryDropTable(catalog: String, table: String) {
        try {
            computeActual(sessionFor("maint_admin", catalog), "DROP TABLE $catalog.$SCHEMA.$table")
        }
        catch (_: Exception) {
        }
    }

    companion object {
        private const val SCHEMA: String = "test_schema"
        private const val ISOLATED_CATALOG: String = "iso_cat"
        private const val PREFIX_SIBLING_CATALOG: String = "prefix_sibling_cat"
        private const val DEFAULT_POLICY_CATALOG: String = "default_policy_cat"
        private const val ADMIN_CATALOG: String = "admin_cat"

        private val RULES_JSON: String = """
            {
              "catalogs": [
                { "user": ".*", "catalog": ".*", "allow": "all" }
              ],
              "schemas": [
                { "user": ".*", "catalog": ".*", "schema": ".*", "owner": true }
              ],
              "procedures": [
                { "user": "maint_admin", "catalog": ".*", "schema": "system", "procedure": ".*", "privileges": ["EXECUTE"] },
                { "user": "group_admin", "catalog": ".*", "schema": "system", "procedure": ".*", "privileges": ["EXECUTE"] },
                { "user": "other_admin", "catalog": ".*", "schema": "system", "procedure": ".*", "privileges": ["EXECUTE"] },
                { "user": "exec_only", "catalog": ".*", "schema": "system", "procedure": ".*", "privileges": ["EXECUTE"] },
                { "user": "table_writer", "catalog": ".*", "schema": "system", "procedure": ".*", "privileges": ["EXECUTE"] }
              ],
              "tables": [
                { "user": ".*", "catalog": ".*", "schema": ".*", "table": ".*", "privileges": ["SELECT", "INSERT", "UPDATE", "DELETE", "OWNERSHIP"] }
              ]
            }
        """.trimIndent()
    }
}
