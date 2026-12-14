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
 * End-to-end security and storage-root isolation tests for catalog-wide maintenance procedures
 * (`expire_snapshots`, `cleanup_old_files`, `remove_orphan_files`) using Trino's real
 * [FileBasedSystemAccessControl], multiple mounted DuckLake catalogs in one server, real
 * PostgreSQL metadata catalogs, and real host filesystem directories.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeCatalogMaintenanceAccessControl : AbstractTestQueryFramework() {
    private lateinit var rootDir: Path
    private lateinit var isolatedCatalog: CatalogFixture
    private lateinit var prefixSiblingCatalog: CatalogFixture
    private lateinit var defaultPolicyCatalog: CatalogFixture
    private lateinit var adminNoOrphanCatalog: CatalogFixture
    private lateinit var sharedACatalog: CatalogFixture
    private lateinit var sharedBCatalog: CatalogFixture
    private lateinit var parentCatalog: CatalogFixture
    private lateinit var childCatalog: CatalogFixture
    private lateinit var symlinkTargetCatalog: CatalogFixture
    private lateinit var symlinkAliasCatalog: CatalogFixture
    private lateinit var externalLocationDir: Path

    private data class CatalogFixture(
            val catalogName: String,
            val config: DucklakeConfig,
            val dataDir: Path,
    )

    override fun createQueryRunner(): QueryRunner {
        rootDir = Files.createTempDirectory("ducklake-maint-policy-e2e-")
        externalLocationDir = Files.createDirectories(rootDir.resolve("external_table_root"))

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

            // 1. Dedicated isolated root alongside a sibling sharing a string prefix (iso_lake vs iso_lake2).
            val isoDir = Files.createDirectories(rootDir.resolve("iso_lake"))
            val prefixSiblingDir = Files.createDirectories(rootDir.resolve("iso_lake2"))
            isolatedCatalog = mountCatalog(
                    runner, ISOLATED_CATALOG, isoDir, isoDir.toUri().toString(),
                    mapOf(
                            "ducklake.maintenance.admin-users" to "maint_admin,admin_no_exec",
                            "ducklake.maintenance.admin-groups" to "maint_ops",
                            "ducklake.maintenance.min-retention" to "0s",
                            "ducklake.remove-orphan-files.storage-root-ownership" to "dedicated"))
            prefixSiblingCatalog = mountCatalog(
                    runner, PREFIX_SIBLING_CATALOG, prefixSiblingDir, prefixSiblingDir.toUri().toString(),
                    mapOf(
                            "ducklake.maintenance.admin-users" to "other_admin",
                            "ducklake.maintenance.min-retention" to "0s",
                            "ducklake.remove-orphan-files.storage-root-ownership" to "dedicated"))

            // 2. Default policy catalog (no admin allowlist, default disabled remove_orphan_files).
            val defaultDir = Files.createDirectories(rootDir.resolve("default_policy"))
            defaultPolicyCatalog = mountCatalog(
                    runner, DEFAULT_POLICY_CATALOG, defaultDir, defaultDir.toUri().toString(),
                    mapOf("ducklake.maintenance.min-retention" to "0s"))

            // 3. Admin-configured catalog with default disabled remove_orphan_files.
            val adminNoOrphanDir = Files.createDirectories(rootDir.resolve("admin_no_orphan"))
            adminNoOrphanCatalog = mountCatalog(
                    runner, ADMIN_NO_ORPHAN_CATALOG, adminNoOrphanDir, adminNoOrphanDir.toUri().toString(),
                    mapOf(
                            "ducklake.maintenance.admin-users" to "maint_admin",
                            "ducklake.maintenance.min-retention" to "0s"))

            // 4. Shared root with two qualified file URI spellings.
            val sharedDir = Files.createDirectories(rootDir.resolve("shared_root"))
            sharedACatalog = mountCatalog(
                    runner, SHARED_A_CATALOG, sharedDir, "file:$sharedDir/",
                    mapOf(
                            "ducklake.maintenance.admin-users" to "maint_admin",
                            "ducklake.remove-orphan-files.storage-root-ownership" to "dedicated"))
            sharedBCatalog = mountCatalog(
                    runner, SHARED_B_CATALOG, sharedDir, "file://${sharedDir}/",
                    emptyMap())

            // 5. Nested parent / child roots.
            val parentDir = Files.createDirectories(rootDir.resolve("nested_root"))
            val childDir = Files.createDirectories(parentDir.resolve("child_lake"))
            parentCatalog = mountCatalog(
                    runner, PARENT_CATALOG, parentDir, parentDir.toUri().toString(),
                    mapOf(
                            "ducklake.maintenance.admin-users" to "maint_admin",
                            "ducklake.remove-orphan-files.storage-root-ownership" to "dedicated"))
            childCatalog = mountCatalog(
                    runner, CHILD_CATALOG, childDir, childDir.toUri().toString(),
                    mapOf(
                            "ducklake.maintenance.admin-users" to "maint_admin",
                            "ducklake.remove-orphan-files.storage-root-ownership" to "dedicated"))

            // 6. Symlink-aliased sibling root.
            val symTargetDir = Files.createDirectories(rootDir.resolve("sym_target"))
            val symLinkDir = rootDir.resolve("sym_alias")
            Files.createSymbolicLink(symLinkDir, symTargetDir)
            symlinkTargetCatalog = mountCatalog(
                    runner, SYMLINK_TARGET_CATALOG, symTargetDir, symTargetDir.toUri().toString(),
                    mapOf(
                            "ducklake.maintenance.admin-users" to "maint_admin",
                            "ducklake.remove-orphan-files.storage-root-ownership" to "dedicated"))
            symlinkAliasCatalog = mountCatalog(
                    runner, SYMLINK_ALIAS_CATALOG, symLinkDir, symLinkDir.toUri().toString(),
                    emptyMap())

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
        val agedOrphan = plantAgedOrphan(isolatedCatalog.dataDir.resolve("$SCHEMA/$table"), "ducklake-denied-orphan.parquet")
        val scheduledFile = plantAgedOrphan(isolatedCatalog.dataDir, "ducklake-denied-scheduled.parquet")
        insertScheduledDeletion(isolatedCatalog, 800_001L, scheduledFile.toString(), relative = false)

        try {
            // 1. EXECUTE-not-admin (even with table OWNERSHIP + INSERT/UPDATE/DELETE) is denied on all 3 procedures.
            for (dryRun in listOf(false, true)) {
                assertAccessDenied("exec_only", ISOLATED_CATALOG,
                        "CALL $ISOLATED_CATALOG.system.expire_snapshots(snapshot_ids => ARRAY[$expirableId], dry_run => $dryRun)")
                assertAccessDenied("exec_only", ISOLATED_CATALOG,
                        "CALL $ISOLATED_CATALOG.system.cleanup_old_files(retention_threshold => '0s', dry_run => $dryRun)")
                assertAccessDenied("exec_only", ISOLATED_CATALOG,
                        "CALL $ISOLATED_CATALOG.system.remove_orphan_files(schema_name => '$SCHEMA', table_name => '$table', retention_threshold => '7d', dry_run => $dryRun)")
            }

            // 2. Admin-not-EXECUTE (in ducklake.maintenance.admin-users, but no Trino EXECUTE privilege) is denied.
            for (dryRun in listOf(false, true)) {
                assertAccessDenied("admin_no_exec", ISOLATED_CATALOG,
                        "CALL $ISOLATED_CATALOG.system.expire_snapshots(snapshot_ids => ARRAY[$expirableId], dry_run => $dryRun)")
                assertAccessDenied("admin_no_exec", ISOLATED_CATALOG,
                        "CALL $ISOLATED_CATALOG.system.cleanup_old_files(retention_threshold => '0s', dry_run => $dryRun)")
                assertAccessDenied("admin_no_exec", ISOLATED_CATALOG,
                        "CALL $ISOLATED_CATALOG.system.remove_orphan_files(schema_name => '$SCHEMA', table_name => '$table', retention_threshold => '7d', dry_run => $dryRun)")
            }

            // 3. Zero catalog or filesystem mutation occurred.
            assertThat(snapshotCount(isolatedCatalog)).isEqualTo(snapshotsBefore)
            assertThat(scheduledDeletionCount(isolatedCatalog)).isEqualTo(1L)
            assertThat(agedOrphan).exists()
            assertThat(scheduledFile).exists()

            // 4. Table-scoped procedure remains unchanged: non-admin table_writer can still compact tables.
            computeActual(sessionFor("table_writer", ISOLATED_CATALOG),
                    "CALL $ISOLATED_CATALOG.system.rewrite_data_files(schema_name => '$SCHEMA', table_name => '$table')")
            assertThat(computeScalar(maintSession, "SELECT count(*) FROM $ISOLATED_CATALOG.$SCHEMA.$table")).isEqualTo(2L)
        }
        finally {
            deleteScheduledDeletion(isolatedCatalog, 800_001L)
            Files.deleteIfExists(agedOrphan)
            Files.deleteIfExists(scheduledFile)
            tryDropTable(ISOLATED_CATALOG, table)
        }
    }

    @Test
    fun defaultEmptyAllowlistAndDefaultDisabledOrphanModeFailClosed() {
        val maintDefault = sessionFor("maint_admin", DEFAULT_POLICY_CATALOG)
        val table = "default_policy_tbl"
        computeActual(maintDefault, "CREATE TABLE $DEFAULT_POLICY_CATALOG.$SCHEMA.$table (id INTEGER)")
        val defaultOrphan = plantAgedOrphan(defaultPolicyCatalog.dataDir.resolve("$SCHEMA/$table"), "ducklake-default-orphan.parquet")

        val maintNoOrphan = sessionFor("maint_admin", ADMIN_NO_ORPHAN_CATALOG)
        computeActual(maintNoOrphan, "CREATE TABLE $ADMIN_NO_ORPHAN_CATALOG.$SCHEMA.$table (id INTEGER)")
        computeActual(maintNoOrphan, "INSERT INTO $ADMIN_NO_ORPHAN_CATALOG.$SCHEMA.$table VALUES (1)")
        computeActual(maintNoOrphan, "TRUNCATE TABLE $ADMIN_NO_ORPHAN_CATALOG.$SCHEMA.$table")
        computeActual(maintNoOrphan, "INSERT INTO $ADMIN_NO_ORPHAN_CATALOG.$SCHEMA.$table VALUES (2)")
        val noOrphanPlanted = plantAgedOrphan(adminNoOrphanCatalog.dataDir.resolve("$SCHEMA/$table"), "ducklake-disabled-orphan.parquet")

        try {
            // Default empty allowlist denies even maint_admin with full Trino ACLs on all 3 procedures.
            assertAccessDenied("maint_admin", DEFAULT_POLICY_CATALOG,
                    "CALL $DEFAULT_POLICY_CATALOG.system.expire_snapshots(retention_threshold => '7d', dry_run => true)")
            assertAccessDenied("maint_admin", DEFAULT_POLICY_CATALOG,
                    "CALL $DEFAULT_POLICY_CATALOG.system.cleanup_old_files(retention_threshold => '7d', dry_run => true)")
            assertAccessDenied("maint_admin", DEFAULT_POLICY_CATALOG,
                    "CALL $DEFAULT_POLICY_CATALOG.system.remove_orphan_files(retention_threshold => '7d', dry_run => true)")
            assertThat(defaultOrphan).exists()

            // Catalog with admin-users configured but default storage-root-ownership=disabled:
            // expire_snapshots & cleanup_old_files succeed, while remove_orphan_files is refused (live + dry_run).
            val expirable = oldestSnapshotId(adminNoOrphanCatalog)
            computeActual(maintNoOrphan,
                    "CALL $ADMIN_NO_ORPHAN_CATALOG.system.expire_snapshots(snapshot_ids => ARRAY[$expirable], dry_run => false)")
            computeActual(maintNoOrphan,
                    "CALL $ADMIN_NO_ORPHAN_CATALOG.system.cleanup_old_files(retention_threshold => '0s', dry_run => false)")

            for (dryRun in listOf(false, true)) {
                assertTrinoExceptionThrownBy {
                    computeActual(maintNoOrphan,
                            "CALL $ADMIN_NO_ORPHAN_CATALOG.system.remove_orphan_files(retention_threshold => '7d', dry_run => $dryRun)")
                }.hasErrorCode(NOT_SUPPORTED)
                        .hasMessageContaining("disabled by default", "storage-root-ownership=dedicated")
            }
            assertThat(noOrphanPlanted).exists()
        }
        finally {
            Files.deleteIfExists(defaultOrphan)
            Files.deleteIfExists(noOrphanPlanted)
            tryDropTable(DEFAULT_POLICY_CATALOG, table)
            tryDropTable(ADMIN_NO_ORPHAN_CATALOG, table)
        }
    }

    @Test
    fun sharedNestedSymlinkAndExternalTableLocationsAreRefusedForRemoveOrphanFiles() {
        val maintShared = sessionFor("maint_admin", SHARED_A_CATALOG)
        val maintParent = sessionFor("maint_admin", PARENT_CATALOG)
        val maintChild = sessionFor("maint_admin", CHILD_CATALOG)
        val maintSymlink = sessionFor("maint_admin", SYMLINK_TARGET_CATALOG)
        val maintIsolated = sessionFor("maint_admin", ISOLATED_CATALOG)

        val sharedOrphan = plantAgedOrphan(sharedACatalog.dataDir, "ducklake-shared-orphan.parquet")
        val parentOrphan = plantAgedOrphan(parentCatalog.dataDir, "ducklake-parent-orphan.parquet")
        val childOrphan = plantAgedOrphan(childCatalog.dataDir, "ducklake-child-orphan.parquet")
        val symOrphan = plantAgedOrphan(symlinkTargetCatalog.dataDir, "ducklake-sym-orphan.parquet")

        val extTable = "external_loc_tbl"
        val extTableDir = Files.createDirectories(externalLocationDir.resolve(extTable))
        computeActual(maintIsolated,
                "CREATE TABLE $ISOLATED_CATALOG.$SCHEMA.$extTable (id INTEGER) WITH (location = 'file://$extTableDir/')")
        val extOrphan = plantAgedOrphan(extTableDir, "ducklake-ext-orphan.parquet")

        try {
            // 1. Shared root across qualified file URI spellings is refused (live + dry_run).
            for (dryRun in listOf(false, true)) {
                assertTrinoExceptionThrownBy {
                    computeActual(maintShared,
                            "CALL $SHARED_A_CATALOG.system.remove_orphan_files(retention_threshold => '7d', dry_run => $dryRun)")
                }.hasErrorCode(NOT_SUPPORTED)
                        .hasMessageContaining("overlaps DuckLake catalog '$SHARED_B_CATALOG'")
            }

            // 2. Nested parent / child roots are refused in BOTH directions.
            assertTrinoExceptionThrownBy {
                computeActual(maintParent,
                        "CALL $PARENT_CATALOG.system.remove_orphan_files(retention_threshold => '7d', dry_run => false)")
            }.hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("overlaps DuckLake catalog '$CHILD_CATALOG'")

            assertTrinoExceptionThrownBy {
                computeActual(maintChild,
                        "CALL $CHILD_CATALOG.system.remove_orphan_files(retention_threshold => '7d', dry_run => false)")
            }.hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("overlaps DuckLake catalog '$PARENT_CATALOG'")

            // 3. Symlink-aliased sibling root is refused.
            assertTrinoExceptionThrownBy {
                computeActual(maintSymlink,
                        "CALL $SYMLINK_TARGET_CATALOG.system.remove_orphan_files(retention_threshold => '7d', dry_run => false)")
            }.hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("overlaps DuckLake catalog '$SYMLINK_ALIAS_CATALOG'")

            // 4. Table with custom location outside catalog's dedicated root is refused.
            assertTrinoExceptionThrownBy {
                computeActual(maintIsolated,
                        "CALL $ISOLATED_CATALOG.system.remove_orphan_files(" +
                                "schema_name => '$SCHEMA', table_name => '$extTable', " +
                                "retention_threshold => '7d', dry_run => false)")
            }.hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("outside catalog '$ISOLATED_CATALOG' dedicated storage root")

            assertThat(sharedOrphan).exists()
            assertThat(parentOrphan).exists()
            assertThat(childOrphan).exists()
            assertThat(symOrphan).exists()
            assertThat(extOrphan).exists()
        }
        finally {
            Files.deleteIfExists(sharedOrphan)
            Files.deleteIfExists(parentOrphan)
            Files.deleteIfExists(childOrphan)
            Files.deleteIfExists(symOrphan)
            Files.deleteIfExists(extOrphan)
            tryDropTable(ISOLATED_CATALOG, extTable)
        }
    }

    @Test
    fun siblingCustomTableUnderDedicatedRootRefusesSweepEvenAfterDrop() {
        val sweepCatalog = "retained_location_sweep"
        val sweepDir = Files.createDirectories(rootDir.resolve(sweepCatalog))
        mountCatalog(distributedQueryRunner, sweepCatalog, sweepDir, sweepDir.toUri().toString(), mapOf(
                "ducklake.maintenance.admin-users" to "maint_admin",
                "ducklake.remove-orphan-files.storage-root-ownership" to "dedicated"))
        val siblingCatalog = "custom_location_sibling"
        val siblingDir = Files.createDirectories(rootDir.resolve(siblingCatalog))
        val siblingFixture = mountCatalog(distributedQueryRunner, siblingCatalog, siblingDir, siblingDir.toUri().toString(), emptyMap())
        val sweeper = sessionFor("maint_admin", sweepCatalog)
        val sibling = sessionFor("maint_admin", siblingCatalog)
        val table = "sibling_custom_location"
        val tableDir = Files.createDirectories(sweepDir.resolve(table))
        val tableName = "$siblingCatalog.$SCHEMA.$table"
        computeActual(sibling, "CREATE TABLE $tableName (id INTEGER) WITH (location = 'file://$tableDir/')")
        try {
            computeActual(sibling, "INSERT INTO $tableName VALUES (42)")
            val liveFile = Files.walk(tableDir).use { paths ->
                paths.filter { it.fileName.toString().endsWith(".parquet") }.findFirst().orElseThrow()
            }
            Files.setLastModifiedTime(liveFile, FileTime.from(Instant.now().minus(10, ChronoUnit.DAYS)))
            for (dryRun in listOf(true, false)) {
                assertTrinoExceptionThrownBy {
                    computeActual(sweeper, "CALL $sweepCatalog.system.remove_orphan_files(dry_run => $dryRun)")
                }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("overlaps DuckLake catalog '$siblingCatalog'")
            }
            val preDrop = queryLong(siblingFixture, "SELECT max(snapshot_id) FROM ducklake_snapshot")
            computeActual(sibling, "DROP TABLE $tableName")
            val historicalRead = "SELECT id FROM $tableName FOR VERSION AS OF $preDrop"
            assertThat(computeScalar(sibling, historicalRead)).isEqualTo(42)
            val unrelatedOrphan = plantAgedOrphan(sweepDir, "ducklake-unrelated-orphan.parquet")
            assertTrinoExceptionThrownBy {
                computeActual(sweeper, "CALL $sweepCatalog.system.remove_orphan_files(dry_run => false)")
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("overlaps DuckLake catalog '$siblingCatalog'")
            assertThat(liveFile).exists()
            assertThat(unrelatedOrphan).exists()
            assertThat(computeScalar(sibling, historicalRead)).isEqualTo(42)
        }
        finally {
            tryDropTable(siblingCatalog, table)
        }
    }

    @Test
    fun isolatedRootSucceedsWithCrossCatalogNormalizationGroupAllowlistAndEncryptedPlaintextControls() {
        val maintIso = sessionFor("maint_admin", ISOLATED_CATALOG)
        val groupIso = sessionFor("group_admin", ISOLATED_CATALOG, groups = setOf("maint_ops"))
        val otherInIsoSession = sessionFor("other_admin", ISOLATED_CATALOG)
        val otherInSiblingSession = sessionFor("other_admin", PREFIX_SIBLING_CATALOG)

        val table = "isolated_ok_tbl"
        computeActual(maintIso, "CREATE TABLE $ISOLATED_CATALOG.$SCHEMA.$table (id INTEGER)")
        computeActual(maintIso, "INSERT INTO $ISOLATED_CATALOG.$SCHEMA.$table VALUES (1)")
        computeActual(maintIso, "TRUNCATE TABLE $ISOLATED_CATALOG.$SCHEMA.$table")
        computeActual(maintIso, "INSERT INTO $ISOLATED_CATALOG.$SCHEMA.$table VALUES (2)")

        val siblingTable = "sibling_ok_tbl"
        computeActual(otherInSiblingSession, "CREATE TABLE $PREFIX_SIBLING_CATALOG.$SCHEMA.$siblingTable (id INTEGER)")
        computeActual(otherInSiblingSession, "INSERT INTO $PREFIX_SIBLING_CATALOG.$SCHEMA.$siblingTable VALUES (10)")

        val isoTableDir = isolatedCatalog.dataDir.resolve("$SCHEMA/$table")
        val agedOrphanUser = plantAgedOrphan(isoTableDir, "ducklake-iso-user-orphan.parquet")
        val agedOrphanGroup = plantAgedOrphan(isoTableDir, "ducklake-iso-group-orphan.parquet")
        val foreignFile = plantAgedOrphan(isoTableDir, "notes.txt")
        val siblingOrphan = plantAgedOrphan(
                prefixSiblingCatalog.dataDir.resolve("$SCHEMA/$siblingTable"),
                "ducklake-sibling-orphan.parquet")

        try {
            // 1. Cross-catalog admin isolation: other_admin is admin ONLY on prefix_sibling_cat, NOT isolated_cat.
            // Even from a prefix_sibling_cat session, calling isolated_cat.system.* MUST be denied.
            assertAccessDenied("other_admin", PREFIX_SIBLING_CATALOG,
                    "CALL $ISOLATED_CATALOG.system.expire_snapshots(retention_threshold => '7d', dry_run => true)")
            assertAccessDenied("other_admin", PREFIX_SIBLING_CATALOG,
                    "CALL $ISOLATED_CATALOG.system.cleanup_old_files(retention_threshold => '7d', dry_run => true)")
            assertAccessDenied("other_admin", PREFIX_SIBLING_CATALOG,
                    "CALL $ISOLATED_CATALOG.system.remove_orphan_files(retention_threshold => '7d', dry_run => true)")

            // Positive cross-catalog control: other_admin succeeds on prefix_sibling_cat even from isolated_cat session.
            computeActual(otherInIsoSession,
                    "CALL $PREFIX_SIBLING_CATALOG.system.remove_orphan_files(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${siblingTable.uppercase()}', " +
                            "retention_threshold => '7d', dry_run => false)")
            assertThat(siblingOrphan).doesNotExist()
            assertThat(agedOrphanUser).exists()

            // 2. Plaintext control + isolated root success via admin-users (mixed-case schema/table normalization).
            val expirableBefore = oldestSnapshotId(isolatedCatalog)
            computeActual(maintIso,
                    "CALL $ISOLATED_CATALOG.system.expire_snapshots(snapshot_ids => ARRAY[$expirableBefore], dry_run => false)")
            computeActual(maintIso,
                    "CALL $ISOLATED_CATALOG.system.cleanup_old_files(retention_threshold => '0s', dry_run => false)")
            computeActual(maintIso,
                    "CALL $ISOLATED_CATALOG.system.remove_orphan_files(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${table.uppercase()}', " +
                            "retention_threshold => '7d', dry_run => true)")
            assertThat(agedOrphanUser).exists()

            computeActual(maintIso,
                    "CALL $ISOLATED_CATALOG.system.remove_orphan_files(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${table.uppercase()}', " +
                            "retention_threshold => '7d', dry_run => false)")
            assertThat(agedOrphanUser).doesNotExist()
            assertThat(agedOrphanGroup).doesNotExist()
            assertThat(foreignFile).exists()
            assertThat(computeScalar(maintIso, "SELECT id FROM $ISOLATED_CATALOG.$SCHEMA.$table")).isEqualTo(2)

            // 3. Group allowlist control: group_admin (in maint_ops) succeeds on isolated root.
            val groupOrphan = plantAgedOrphan(isoTableDir, "ducklake-group-control-orphan.parquet")
            computeActual(groupIso,
                    "CALL $ISOLATED_CATALOG.system.expire_snapshots(retention_threshold => '7d', dry_run => true)")
            computeActual(groupIso,
                    "CALL $ISOLATED_CATALOG.system.cleanup_old_files(retention_threshold => '7d', dry_run => true)")
            computeActual(groupIso,
                    "CALL $ISOLATED_CATALOG.system.remove_orphan_files(retention_threshold => '7d', dry_run => false)")
            assertThat(groupOrphan).doesNotExist()

            // 4. Encrypted guard preservation: authorized admin still gets encrypted-catalog refusal.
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
                assertTrinoExceptionThrownBy {
                    computeActual(maintIso,
                            "CALL $ISOLATED_CATALOG.system.remove_orphan_files(retention_threshold => '7d', dry_run => true)")
                }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining(encryptedMsg)
            }
            finally {
                setCatalogEncrypted(isolatedCatalog, false)
            }

            // Plaintext restored after clearing encrypted flag.
            computeActual(maintIso,
                    "CALL $ISOLATED_CATALOG.system.remove_orphan_files(retention_threshold => '7d', dry_run => true)")
        }
        finally {
            Files.deleteIfExists(agedOrphanUser)
            Files.deleteIfExists(agedOrphanGroup)
            Files.deleteIfExists(foreignFile)
            Files.deleteIfExists(siblingOrphan)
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
        return CatalogFixture(catalogName, config, dataDir)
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

    private fun plantAgedOrphan(dir: Path, name: String): Path {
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
        private const val ADMIN_NO_ORPHAN_CATALOG: String = "admin_no_orphan_cat"
        private const val SHARED_A_CATALOG: String = "shared_a_cat"
        private const val SHARED_B_CATALOG: String = "shared_b_cat"
        private const val PARENT_CATALOG: String = "parent_cat"
        private const val CHILD_CATALOG: String = "child_cat"
        private const val SYMLINK_TARGET_CATALOG: String = "symlink_target_cat"
        private const val SYMLINK_ALIAS_CATALOG: String = "symlink_alias_cat"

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
