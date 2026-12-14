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
import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.READ_SNAPSHOT_ID
import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.READ_SNAPSHOT_TIMESTAMP
import io.trino.Session
import io.trino.testing.AbstractTestQueryFramework
import io.trino.testing.DistributedQueryRunner
import io.trino.testing.QueryRunner
import io.trino.testing.TestingSession.testSessionBuilder
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.fail
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.ZonedDateTime

/**
 * Real-Trino regression suite for the Q-01 read-only snapshot pin contract:
 * any session (`read_snapshot_id` / `read_snapshot_timestamp`) or catalog
 * (`ducklake.default-snapshot-id` / `ducklake.default-snapshot-timestamp`) pin
 * refuses all connector mutations (DML, table/schema/view DDL, ANALYZE, and all
 * 6 `system.*` procedures), even when the pin equals the current snapshot.
 *
 * Valid controls verify that resetting the session pin or targeting an unpinned
 * catalog restores writes, pinned reads and `FOR VERSION AS OF` overrides keep
 * working, and unpinned writes reading from pinned catalogs or explicit
 * time-travel sources remain supported.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeHistoricalPinMutations : AbstractTestQueryFramework() {
    private lateinit var isolatedConfig: DucklakeConfig
    private lateinit var baseConnectorProperties: Map<String, String>
    private var catalogPinSnapshotId: Long = -1L
    private lateinit var catalogPinTimestamp: Instant
    private var catalogHeadAfterFixture: Long = -1L

    @Throws(Exception::class)
    override fun createQueryRunner(): QueryRunner {
        isolatedConfig = createIsolatedCatalogConfig("historical-pin-mutations")
        baseConnectorProperties = DucklakeTestCatalogEnvironment.connectorProperties(isolatedConfig) +
                mapOf("fs.hadoop.enabled" to "true", "fs.local.enabled" to "true", "local.location" to "/",
                        "ducklake.maintenance.admin-users" to "user")

        val defaultSession = testSessionBuilder()
                .setCatalog(UNPINNED_CATALOG)
                .setSchema(SCHEMA)
                .build()
        val runner = DistributedQueryRunner.builder(defaultSession).build()
        try {
            runner.installPlugin(DucklakePlugin())
            runner.createCatalog(UNPINNED_CATALOG, "ducklake", baseConnectorProperties)

            // Seed dedicated fixtures for control reads, ID-pinned catalog mutations, and
            // timestamp-pinned catalog mutations so no test leaks state into another.
            runner.execute("CREATE SCHEMA $UNPINNED_CATALOG.$CAT_EMPTY_SCHEMA")
            for (table in listOf(CAT_CTRL_TABLE, CAT_ID_TABLE, CAT_TS_TABLE)) {
                runner.execute("CREATE TABLE $UNPINNED_CATALOG.$SCHEMA.$table (id INTEGER, label VARCHAR)")
                runner.execute("INSERT INTO $UNPINNED_CATALOG.$SCHEMA.$table VALUES (1, 'v1')")
            }
            for (view in listOf(CAT_CTRL_VIEW, CAT_ID_VIEW, CAT_TS_VIEW)) {
                runner.execute(
                        "CREATE VIEW $UNPINNED_CATALOG.$SCHEMA.$view AS " +
                                "SELECT id, name FROM $UNPINNED_CATALOG.$SCHEMA.simple_table WHERE id = 1")
            }

            val pinnedPoint = captureSnapshotPoint(runner, CAT_CTRL_TABLE)
            catalogPinSnapshotId = pinnedPoint.snapshotId
            catalogPinTimestamp = pinnedPoint.pinTimestamp
            advanceClockPast(catalogPinTimestamp)

            for (table in listOf(CAT_CTRL_TABLE, CAT_ID_TABLE, CAT_TS_TABLE)) {
                runner.execute("ALTER TABLE $UNPINNED_CATALOG.$SCHEMA.$table ADD COLUMN score INTEGER")
                runner.execute("INSERT INTO $UNPINNED_CATALOG.$SCHEMA.$table VALUES (2, 'v2', 200)")
            }
            for (view in listOf(CAT_CTRL_VIEW, CAT_ID_VIEW, CAT_TS_VIEW)) {
                runner.execute(
                        "CREATE OR REPLACE VIEW $UNPINNED_CATALOG.$SCHEMA.$view AS " +
                                "SELECT id, price FROM $UNPINNED_CATALOG.$SCHEMA.simple_table WHERE id <= 3")
            }
            catalogHeadAfterFixture = currentHeadSnapshotId()

            runner.createCatalog(
                    ID_PINNED_CATALOG,
                    "ducklake",
                    baseConnectorProperties + mapOf("ducklake.default-snapshot-id" to catalogPinSnapshotId.toString()))
            runner.createCatalog(
                    TS_PINNED_CATALOG,
                    "ducklake",
                    baseConnectorProperties + mapOf("ducklake.default-snapshot-timestamp" to catalogPinTimestamp.toString()))

            return runner
        }
        catch (e: Throwable) {
            runner.close()
            throw e
        }
    }

    // -------------------------------------------------------------------------
    // Regressions: session-level read snapshot pins (DML, DDL, view, stats)
    // -------------------------------------------------------------------------

    @Test
    fun testSessionSnapshotIdPinRefusesInsertIntoEvolvedLayout() {
        val table = "pin_insert_id_evolved"
        try {
            val pin = createAndEvolveTable(table)
            val pinnedSession = sessionPinnedToId(pin.snapshotId)

            assertQuery(pinnedSession, "SELECT id, label FROM $table", "VALUES (1, 'before_evolve')")
            val headBefore = currentHeadSnapshotId()

            assertPinRefused(pinnedSession, "INSERT INTO $table VALUES (3, 'from_stale_layout')", READ_SNAPSHOT_ID)

            assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
            assertQuery(
                    "SELECT id, label, score FROM $table ORDER BY id",
                    "VALUES (1, 'before_evolve', NULL), (2, 'after_evolve', 200)")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun testSessionSnapshotTimestampPinRefusesInsertIntoEvolvedLayout() {
        val table = "pin_insert_ts_evolved"
        try {
            val pin = createAndEvolveTable(table)
            val pinnedSession = sessionPinnedToTimestamp(pin.pinTimestamp)

            assertQuery(pinnedSession, "SELECT id, label FROM $table", "VALUES (1, 'before_evolve')")
            val headBefore = currentHeadSnapshotId()

            assertPinRefused(pinnedSession, "INSERT INTO $table VALUES (3, 'from_stale_ts')", READ_SNAPSHOT_TIMESTAMP)

            assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
            assertQuery(
                    "SELECT id, label, score FROM $table ORDER BY id",
                    "VALUES (1, 'before_evolve', NULL), (2, 'after_evolve', 200)")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun testSessionSnapshotIdPinRefusesViewCommentRevertingLaterDefinition() {
        val view = "pin_view_comment_revert"
        try {
            val pin = createAndReplaceView(view)
            val pinnedSession = sessionPinnedToId(pin.snapshotId)

            assertQuery(pinnedSession, "SELECT id, name FROM $view", "VALUES (1, 'Product A')")
            assertQuery("SELECT count(*) FROM $view", "VALUES 3")
            val headBefore = currentHeadSnapshotId()

            assertPinRefused(pinnedSession, "COMMENT ON VIEW $view IS 'stale-view-comment'", READ_SNAPSHOT_ID)

            assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
            val showCreateAfter = computeActual("SHOW CREATE VIEW $view").onlyValue as String
            assertThat(showCreateAfter).contains("price").contains("id <= 3").doesNotContain("stale-view-comment")
            assertQuery("SELECT count(*) FROM $view", "VALUES 3")
        }
        finally {
            tryDropView(view)
        }
    }

    @Test
    fun testSessionSnapshotIdPinRefusesViewColumnCommentRevertingLaterDefinition() {
        val view = "pin_view_col_comment_revert"
        try {
            val pin = createAndReplaceView(view)
            val pinnedSession = sessionPinnedToId(pin.snapshotId)
            val headBefore = currentHeadSnapshotId()

            // Column `name` existed in V1 but was removed in V2 (replaced by `price`).
            assertPinRefused(pinnedSession, "COMMENT ON COLUMN $view.name IS 'stale-col-comment'", READ_SNAPSHOT_ID)

            assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
            val showCreateAfter = computeActual("SHOW CREATE VIEW $view").onlyValue as String
            assertThat(showCreateAfter).contains("price").contains("id <= 3").doesNotContain("stale-col-comment")
            assertQuery("SELECT count(*) FROM $view", "VALUES 3")
        }
        finally {
            tryDropView(view)
        }
    }

    @Test
    fun testSessionPinRefusesStaleDeleteUpdateAndMerge() {
        val table = "pin_stale_delete_update"
        try {
            computeActual("CREATE TABLE $table (id INTEGER, label VARCHAR)")
            computeActual("INSERT INTO $table VALUES (1, 'row1')")
            val pin = captureSnapshotPoint(queryRunner, table)
            computeActual("INSERT INTO $table VALUES (2, 'row2')")

            val pinnedSession = sessionPinnedToId(pin.snapshotId)
            val headBefore = currentHeadSnapshotId()

            assertPinRefused(pinnedSession, "DELETE FROM $table", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "UPDATE $table SET label = 'stale_update' WHERE id = 1", READ_SNAPSHOT_ID)
            assertPinRefused(
                    pinnedSession,
                    "MERGE INTO $table t USING (VALUES (1, 'merged')) s(id, label) ON t.id = s.id " +
                            "WHEN MATCHED THEN UPDATE SET label = s.label",
                    READ_SNAPSHOT_ID)

            assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
            assertQuery("SELECT id, label FROM $table ORDER BY id", "VALUES (1, 'row1'), (2, 'row2')")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun testSessionPinRefusesDdlNestedFieldDdlViewDdlAndAnalyze() {
        val table = "pin_ddl_type_narrow"
        val structTable = "pin_ddl_struct"
        val view = "pin_ddl_view"
        try {
            computeActual("CREATE TABLE $table (id INTEGER, amount TINYINT)")
            computeActual("INSERT INTO $table VALUES (1, TINYINT '10')")
            computeActual("CREATE TABLE $structTable (id INTEGER, payload ROW(a TINYINT, b VARCHAR))")
            computeActual("CREATE VIEW $view AS SELECT id, name FROM simple_table WHERE id = 1")
            val pin = captureSnapshotPoint(queryRunner, table)

            // Widen TINYINT -> BIGINT at head and insert a value outside INTEGER range.
            computeActual("ALTER TABLE $table ALTER COLUMN amount SET DATA TYPE BIGINT")
            computeActual("INSERT INTO $table VALUES (2, BIGINT '5000000000')")

            val pinnedSession = sessionPinnedToId(pin.snapshotId)
            val headBefore = currentHeadSnapshotId()

            // Table DDL & stats
            assertPinRefused(pinnedSession, "CREATE TABLE pin_should_not_create (id INTEGER)", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "CREATE TABLE pin_ctas_should_not_create AS SELECT 1 AS id", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "ALTER TABLE $table ALTER COLUMN amount SET DATA TYPE INTEGER", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "ALTER TABLE $table ADD COLUMN extra VARCHAR", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "ALTER TABLE $table DROP COLUMN amount", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "ALTER TABLE $table RENAME COLUMN amount TO amt", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "ALTER TABLE $table RENAME TO ${table}_renamed", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "COMMENT ON TABLE $table IS 'pinned-comment'", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "COMMENT ON COLUMN $table.amount IS 'pinned-col-comment'", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "TRUNCATE TABLE $table", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "DROP TABLE $table", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "ANALYZE $table", READ_SNAPSHOT_ID)

            // Nested struct field DDL
            assertPinRefused(pinnedSession, "ALTER TABLE $structTable ADD COLUMN payload.c INTEGER", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "ALTER TABLE $structTable DROP COLUMN payload.b", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "ALTER TABLE $structTable ALTER COLUMN payload.a SET DATA TYPE INTEGER", READ_SNAPSHOT_ID)

            // View DDL
            assertPinRefused(pinnedSession, "CREATE VIEW pin_new_view AS SELECT 1 AS x", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "CREATE OR REPLACE VIEW $view AS SELECT 1 AS x", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "ALTER VIEW $view RENAME TO ${view}_renamed", READ_SNAPSHOT_ID)
            assertPinRefused(pinnedSession, "DROP VIEW $view", READ_SNAPSHOT_ID)

            assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
            assertQuery(
                    "SELECT id, amount FROM $table ORDER BY id",
                    "VALUES (1, CAST(10 AS BIGINT)), (2, CAST(5000000000 AS BIGINT))")
        }
        finally {
            tryDropTable(table)
            tryDropTable(structTable)
            tryDropTable("pin_should_not_create")
            tryDropTable("pin_ctas_should_not_create")
            tryDropView(view)
            tryDropView("pin_new_view")
        }
    }

    @Test
    fun testSessionAndCatalogPinsRefuseSchemaDdl() {
        val existingSchema = "pin_schema_existing"
        val newSchema = "pin_schema_new"
        val renamedSchema = "pin_schema_renamed"
        try {
            computeActual("CREATE SCHEMA $existingSchema")
            val pin = captureSnapshotPoint(queryRunner, CAT_CTRL_TABLE)
            val idSession = sessionPinnedToId(pin.snapshotId)
            val tsSession = sessionPinnedToTimestamp(pin.pinTimestamp)
            val headBefore = currentHeadSnapshotId()

            // Session ID pin
            assertPinRefused(idSession, "CREATE SCHEMA $newSchema", READ_SNAPSHOT_ID)
            assertPinRefused(idSession, "ALTER SCHEMA $existingSchema RENAME TO $renamedSchema", READ_SNAPSHOT_ID)
            assertPinRefused(idSession, "DROP SCHEMA $existingSchema", READ_SNAPSHOT_ID)

            // Session timestamp pin
            assertPinRefused(tsSession, "CREATE SCHEMA $newSchema", READ_SNAPSHOT_TIMESTAMP)
            assertPinRefused(tsSession, "ALTER SCHEMA $existingSchema RENAME TO $renamedSchema", READ_SNAPSHOT_TIMESTAMP)
            assertPinRefused(tsSession, "DROP SCHEMA $existingSchema", READ_SNAPSHOT_TIMESTAMP)

            // Catalog ID and timestamp pins (use dedicated empty schema so Trino reaches dropSchema)
            assertPinRefused(session, "CREATE SCHEMA $ID_PINNED_CATALOG.$newSchema", "default-snapshot-id")
            assertPinRefused(session, "ALTER SCHEMA $ID_PINNED_CATALOG.$CAT_EMPTY_SCHEMA RENAME TO $renamedSchema", "default-snapshot-id")
            assertPinRefused(session, "DROP SCHEMA $ID_PINNED_CATALOG.$CAT_EMPTY_SCHEMA", "default-snapshot-id")
            assertPinRefused(session, "CREATE SCHEMA $TS_PINNED_CATALOG.$newSchema", "default-snapshot-timestamp")
            assertPinRefused(session, "ALTER SCHEMA $TS_PINNED_CATALOG.$CAT_EMPTY_SCHEMA RENAME TO $renamedSchema", "default-snapshot-timestamp")
            assertPinRefused(session, "DROP SCHEMA $TS_PINNED_CATALOG.$CAT_EMPTY_SCHEMA", "default-snapshot-timestamp")

            assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
            assertThat(computeActual("SHOW SCHEMAS").materializedRows.map { it.getField(0) as String })
                    .contains(existingSchema)
                    .doesNotContain(newSchema, renamedSchema)
        }
        finally {
            tryDropSchema(existingSchema)
            tryDropSchema(newSchema)
            tryDropSchema(renamedSchema)
        }
    }

    @Test
    fun testPinEqualsCurrentStillRefusesMutationsAndResetSessionRestoresWrites() {
        val table = "pin_equals_current_table"
        try {
            computeActual("CREATE TABLE $table (id INTEGER, label VARCHAR)")
            computeActual("INSERT INTO $table VALUES (1, 'initial')")
            val currentPoint = captureSnapshotPoint(queryRunner, table)
            val headBefore = currentHeadSnapshotId()
            assertThat(currentPoint.snapshotId).isEqualTo(headBefore)

            val sessionPinnedToCurrentId = sessionPinnedToId(headBefore)
            val sessionPinnedToCurrentTs = sessionPinnedToTimestamp(currentPoint.pinTimestamp)

            // Configure catalog pins AFTER the last fixture mutation so both ID and timestamp
            // pins genuinely resolve to the current head snapshot when mutations are attempted.
            queryRunner.createCatalog(
                    CURRENT_ID_PINNED_CATALOG,
                    "ducklake",
                    baseConnectorProperties + mapOf("ducklake.default-snapshot-id" to headBefore.toString()))
            queryRunner.createCatalog(
                    CURRENT_TS_PINNED_CATALOG,
                    "ducklake",
                    baseConnectorProperties + mapOf("ducklake.default-snapshot-timestamp" to currentPoint.pinTimestamp.toString()))

            // Confirm pins are still equal to the live current snapshot immediately before refusal.
            assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
            assertThat(currentPoint.snapshotId).isEqualTo(headBefore)
            assertQuery("SELECT id, label FROM $CURRENT_ID_PINNED_CATALOG.$SCHEMA.$table", "VALUES (1, 'initial')")
            assertQuery("SELECT id, label FROM $CURRENT_TS_PINNED_CATALOG.$SCHEMA.$table", "VALUES (1, 'initial')")

            // Pinning to current snapshot ID or timestamp still makes the session read-only.
            assertPinRefused(sessionPinnedToCurrentId, "INSERT INTO $table VALUES (2, 'blocked_id')", READ_SNAPSHOT_ID)
            assertPinRefused(sessionPinnedToCurrentId, "CREATE SCHEMA pin_cur_schema_blocked", READ_SNAPSHOT_ID)
            assertPinRefused(
                    sessionPinnedToCurrentId,
                    "CALL $UNPINNED_CATALOG.system.expire_snapshots(snapshot_ids => ARRAY[], dry_run => true)",
                    READ_SNAPSHOT_ID)
            assertPinRefused(sessionPinnedToCurrentTs, "INSERT INTO $table VALUES (2, 'blocked_ts')", READ_SNAPSHOT_TIMESTAMP)

            // Catalogs pinned to the exact current snapshot (ID and timestamp) are also read-only.
            assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
            assertPinRefused(
                    session,
                    "INSERT INTO $CURRENT_ID_PINNED_CATALOG.$SCHEMA.$table VALUES (2, 'blocked_cat_cur_id')",
                    "default-snapshot-id")
            assertPinRefused(
                    session,
                    "INSERT INTO $CURRENT_TS_PINNED_CATALOG.$SCHEMA.$table VALUES (2, 'blocked_cat_cur_ts')",
                    "default-snapshot-timestamp")

            assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)

            // Resetting the session property (unpinned session) and using the unpinned catalog restores writes.
            computeActual(session, "INSERT INTO $table VALUES (2, 'after_reset')")
            assertQuery("SELECT id, label FROM $table ORDER BY id", "VALUES (1, 'initial'), (2, 'after_reset')")
        }
        finally {
            tryDropTable(table)
            tryDropSchema("pin_cur_schema_blocked")
        }
    }

    @Test
    fun testSessionAndCatalogPinsRefuseAllSixProcedures() {
        val table = "pin_proc_table"
        val tempParquet: Path = Files.createTempFile("ducklake-pin-add-files-", ".parquet")
        try {
            computeActual("CREATE TABLE $table (id INTEGER, label VARCHAR)")
            computeActual("INSERT INTO $table VALUES (1, 'a')")
            computeActual("INSERT INTO $table VALUES (2, 'b')")
            DucklakeTestCatalogEnvironment.createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("COPY (SELECT 3 AS id, 'c' AS label) TO '$tempParquet' (FORMAT PARQUET)")
                }
            }
            val currentPoint = captureSnapshotPoint(queryRunner, table)
            val idSession = sessionPinnedToId(currentPoint.snapshotId)
            val tsSession = sessionPinnedToTimestamp(currentPoint.pinTimestamp)
            val headBefore = currentHeadSnapshotId()

            val fileUri = tempParquet.toUri().toString()
            val unpinnedProcs = listOf(
                    "CALL $UNPINNED_CATALOG.system.add_files(schema_name => '$SCHEMA', table_name => '$table', files => ARRAY['$fileUri'])",
                    "CALL $UNPINNED_CATALOG.system.flush_inlined_data(schema_name => '$SCHEMA', table_name => '$table')",
                    "CALL $UNPINNED_CATALOG.system.remove_orphan_files(schema_name => '$SCHEMA', table_name => '$table', retention_threshold => '7d', dry_run => true)",
                    "CALL $UNPINNED_CATALOG.system.expire_snapshots(snapshot_ids => ARRAY[], dry_run => true)",
                    "CALL $UNPINNED_CATALOG.system.cleanup_old_files(retention_threshold => '7d', dry_run => true)",
                    "CALL $UNPINNED_CATALOG.system.rewrite_data_files(schema_name => '$SCHEMA', table_name => '$table')")

            for (sql in unpinnedProcs) {
                assertPinRefused(idSession, sql, READ_SNAPSHOT_ID)
                assertPinRefused(tsSession, sql, READ_SNAPSHOT_TIMESTAMP)
            }

            // All 6 procedures under catalog-level ID and timestamp pins.
            for ((catalog, expectedToken) in listOf(
                    ID_PINNED_CATALOG to "default-snapshot-id",
                    TS_PINNED_CATALOG to "default-snapshot-timestamp")) {
                val catProcs = listOf(
                        "CALL $catalog.system.add_files(schema_name => '$SCHEMA', table_name => '$CAT_ID_TABLE', files => ARRAY['$fileUri'])",
                        "CALL $catalog.system.flush_inlined_data(schema_name => '$SCHEMA', table_name => '$CAT_ID_TABLE')",
                        "CALL $catalog.system.remove_orphan_files(schema_name => '$SCHEMA', table_name => '$CAT_ID_TABLE', retention_threshold => '7d', dry_run => true)",
                        "CALL $catalog.system.expire_snapshots(snapshot_ids => ARRAY[], dry_run => true)",
                        "CALL $catalog.system.cleanup_old_files(retention_threshold => '7d', dry_run => true)",
                        "CALL $catalog.system.rewrite_data_files(schema_name => '$SCHEMA', table_name => '$CAT_ID_TABLE')")
                for (sql in catProcs) {
                    assertPinRefused(session, sql, expectedToken)
                }
            }

            assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
            assertQuery("SELECT id, label FROM $table ORDER BY id", "VALUES (1, 'a'), (2, 'b')")

            // Control: procedures work normally on an unpinned session and catalog.
            computeActual("CALL $UNPINNED_CATALOG.system.expire_snapshots(snapshot_ids => ARRAY[], dry_run => true)")
            computeActual("CALL $UNPINNED_CATALOG.system.cleanup_old_files(retention_threshold => '7d', dry_run => true)")
            computeActual("CALL $UNPINNED_CATALOG.system.flush_inlined_data(schema_name => '$SCHEMA', table_name => '$table')")
            computeActual("CALL $UNPINNED_CATALOG.system.rewrite_data_files(schema_name => '$SCHEMA', table_name => '$table')")
            computeActual("CALL $UNPINNED_CATALOG.system.add_files(schema_name => '$SCHEMA', table_name => '$table', files => ARRAY['$fileUri'])")
            assertQuery("SELECT id, label FROM $table ORDER BY id", "VALUES (1, 'a'), (2, 'b'), (3, 'c')")

            // Dedicated non-overlapping catalog control for remove_orphan_files.
            val dedicatedProps = DucklakeTestCatalogEnvironment.connectorProperties(createIsolatedCatalogConfig("historical-pin-dedicated-orphan")) +
                    mapOf("fs.hadoop.enabled" to "true", "fs.local.enabled" to "true", "local.location" to "/",
                            "ducklake.maintenance.admin-users" to "user",
                            "ducklake.remove-orphan-files.storage-root-ownership" to "dedicated")
            val dedicated = "ducklake_unpinned_orphan_ctrl"
            queryRunner.createCatalog(dedicated, "ducklake", dedicatedProps)
            computeActual("CREATE TABLE $dedicated.$SCHEMA.$table (id INTEGER)")
            assertPinRefused(testSessionBuilder().setCatalog(dedicated).setSchema(SCHEMA)
                    .setCatalogSessionProperty(dedicated, READ_SNAPSHOT_ID, "1").build(),
                    "CALL $dedicated.system.remove_orphan_files(schema_name => '$SCHEMA', table_name => '$table', retention_threshold => '7d', dry_run => true)",
                    READ_SNAPSHOT_ID)
            computeActual("CALL $dedicated.system.remove_orphan_files(schema_name => '$SCHEMA', table_name => '$table', retention_threshold => '7d', dry_run => true)")
        }
        finally {
            tryDropTable(table)
            Files.deleteIfExists(tempParquet)
        }
    }

    // -------------------------------------------------------------------------
    // Regressions: catalog-level read snapshot pins
    // -------------------------------------------------------------------------

    @Test
    fun testCatalogDefaultSnapshotIdPinRefusesInsertIntoEvolvedLayout() {
        val headBefore = currentHeadSnapshotId()
        assertThat(headBefore).isGreaterThanOrEqualTo(catalogHeadAfterFixture)

        assertPinRefused(
                session,
                "INSERT INTO $ID_PINNED_CATALOG.$SCHEMA.$CAT_ID_TABLE VALUES (99, 'from_catalog_id_pin')",
                "default-snapshot-id")

        assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
        assertQuery(
                "SELECT id, label, score FROM $UNPINNED_CATALOG.$SCHEMA.$CAT_ID_TABLE ORDER BY id",
                "VALUES (1, 'v1', NULL), (2, 'v2', 200)")
    }

    @Test
    fun testCatalogDefaultSnapshotIdPinRefusesViewCommentRevert() {
        val headBefore = currentHeadSnapshotId()

        assertPinRefused(
                session,
                "COMMENT ON VIEW $ID_PINNED_CATALOG.$SCHEMA.$CAT_ID_VIEW IS 'from_catalog_id_pin'",
                "default-snapshot-id")

        assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
        val showCreateAfter = computeActual("SHOW CREATE VIEW $UNPINNED_CATALOG.$SCHEMA.$CAT_ID_VIEW").onlyValue as String
        assertThat(showCreateAfter).contains("price").contains("id <= 3").doesNotContain("from_catalog_id_pin")
        assertQuery("SELECT count(*) FROM $UNPINNED_CATALOG.$SCHEMA.$CAT_ID_VIEW", "VALUES 3")
    }

    @Test
    fun testCatalogDefaultSnapshotTimestampPinRefusesInsertIntoEvolvedLayout() {
        val headBefore = currentHeadSnapshotId()

        assertPinRefused(
                session,
                "INSERT INTO $TS_PINNED_CATALOG.$SCHEMA.$CAT_TS_TABLE VALUES (100, 'from_catalog_ts_pin')",
                "default-snapshot-timestamp")

        assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
        assertQuery(
                "SELECT id, label, score FROM $UNPINNED_CATALOG.$SCHEMA.$CAT_TS_TABLE ORDER BY id",
                "VALUES (1, 'v1', NULL), (2, 'v2', 200)")
    }

    @Test
    fun testCatalogDefaultSnapshotTimestampPinRefusesViewCommentRevert() {
        val headBefore = currentHeadSnapshotId()

        assertPinRefused(
                session,
                "COMMENT ON VIEW $TS_PINNED_CATALOG.$SCHEMA.$CAT_TS_VIEW IS 'from_catalog_ts_pin'",
                "default-snapshot-timestamp")

        assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
        val showCreateAfter = computeActual("SHOW CREATE VIEW $UNPINNED_CATALOG.$SCHEMA.$CAT_TS_VIEW").onlyValue as String
        assertThat(showCreateAfter).contains("price").contains("id <= 3").doesNotContain("from_catalog_ts_pin")
        assertQuery("SELECT count(*) FROM $UNPINNED_CATALOG.$SCHEMA.$CAT_TS_VIEW", "VALUES 3")
    }

    // -------------------------------------------------------------------------
    // Valid controls: unpinned current mutations, pinned reads, explicit time
    // travel, and cross-catalog target-handle controls
    // -------------------------------------------------------------------------

    @Test
    fun testControlUnpinnedCurrentMutationsSucceed() {
        val table = "ctrl_unpinned_table"
        val view = "ctrl_unpinned_view"
        try {
            createAndEvolveTable(table)
            computeActual("INSERT INTO $table VALUES (3, 'third', 300)")
            computeActual("UPDATE $table SET score = 350 WHERE id = 3")
            computeActual("DELETE FROM $table WHERE id = 1")
            assertQuery(
                    "SELECT id, label, score FROM $table ORDER BY id",
                    "VALUES (2, 'after_evolve', 200), (3, 'third', 350)")

            createAndReplaceView(view)
            computeActual("COMMENT ON VIEW $view IS 'v2-view-comment'")
            computeActual("COMMENT ON COLUMN $view.price IS 'v2-price-comment'")
            val showCreate = computeActual("SHOW CREATE VIEW $view").onlyValue as String
            assertThat(showCreate).contains("price").contains("id <= 3").contains("COMMENT 'v2-view-comment'")
            assertQuery("SELECT count(*) FROM $view", "VALUES 3")
        }
        finally {
            tryDropTable(table)
            tryDropView(view)
        }
    }

    @Test
    fun testControlPinnedReadsSucceedForSessionAndCatalogPins() {
        val idSession = sessionPinnedToId(catalogPinSnapshotId)
        val tsSession = sessionPinnedToTimestamp(catalogPinTimestamp)

        // Session-pinned reads (both ID and timestamp).
        assertQuery(idSession, "SELECT id, label FROM $CAT_CTRL_TABLE", "VALUES (1, 'v1')")
        assertQuery(tsSession, "SELECT id, label FROM $CAT_CTRL_TABLE", "VALUES (1, 'v1')")
        assertQuery(idSession, "SELECT id, name FROM $CAT_CTRL_VIEW", "VALUES (1, 'Product A')")
        assertQuery(tsSession, "SELECT id, name FROM $CAT_CTRL_VIEW", "VALUES (1, 'Product A')")
        assertQueryReturnsEmptyResult(
                idSession,
                "SELECT column_name FROM information_schema.columns " +
                        "WHERE table_schema = '$SCHEMA' AND table_name = '$CAT_CTRL_TABLE' AND column_name = 'score'")

        // Catalog-pinned reads (both default-snapshot-id and default-snapshot-timestamp).
        assertQuery("SELECT id, label FROM $ID_PINNED_CATALOG.$SCHEMA.$CAT_CTRL_TABLE", "VALUES (1, 'v1')")
        assertQuery("SELECT id, label FROM $TS_PINNED_CATALOG.$SCHEMA.$CAT_CTRL_TABLE", "VALUES (1, 'v1')")
        assertQuery("SELECT id, name FROM $ID_PINNED_CATALOG.$SCHEMA.$CAT_CTRL_VIEW", "VALUES (1, 'Product A')")
        assertQuery("SELECT id, name FROM $TS_PINNED_CATALOG.$SCHEMA.$CAT_CTRL_VIEW", "VALUES (1, 'Product A')")

        // Explicit FOR VERSION AS OF overrides both catalog and session pins for reads.
        assertQuery(
                "SELECT id, label, score FROM $ID_PINNED_CATALOG.$SCHEMA.$CAT_CTRL_TABLE " +
                        "FOR VERSION AS OF $catalogHeadAfterFixture ORDER BY id",
                "VALUES (1, 'v1', NULL), (2, 'v2', 200)")
        assertQuery(
                idSession,
                "SELECT id, label, score FROM $CAT_CTRL_TABLE " +
                        "FOR VERSION AS OF $catalogHeadAfterFixture ORDER BY id",
                "VALUES (1, 'v1', NULL), (2, 'v2', 200)")
    }

    @Test
    fun testControlExplicitTimeTravelSourceFeedsUnpinnedWrites() {
        val dstInsert = "ctrl_tt_insert_dst"
        val dstCtas = "ctrl_tt_ctas_dst"
        val histView = "ctrl_tt_hist_view"
        try {
            computeActual("CREATE TABLE $dstInsert (id INTEGER, label VARCHAR)")
            computeActual(
                    "INSERT INTO $dstInsert " +
                            "SELECT id, label FROM $CAT_CTRL_TABLE FOR VERSION AS OF $catalogPinSnapshotId")
            assertQuery("SELECT id, label FROM $dstInsert", "VALUES (1, 'v1')")

            computeActual(
                    "CREATE TABLE $dstCtas AS " +
                            "SELECT id, label FROM $CAT_CTRL_TABLE " +
                            "FOR TIMESTAMP AS OF from_iso8601_timestamp('$catalogPinTimestamp')")
            assertQuery("SELECT id, label FROM $dstCtas", "VALUES (1, 'v1')")

            computeActual(
                    "CREATE VIEW $histView AS " +
                            "SELECT id, label FROM $CAT_CTRL_TABLE FOR VERSION AS OF $catalogPinSnapshotId")
            assertQuery("SELECT id, label FROM $histView", "VALUES (1, 'v1')")
        }
        finally {
            tryDropTable(dstInsert)
            tryDropTable(dstCtas)
            tryDropView(histView)
        }
    }

    @Test
    fun testControlTargetHandlePinDistinguishesPinnedSourceFromPinnedTarget() {
        val dstInsert = "ctrl_xcat_insert_dst"
        val dstCtas = "ctrl_xcat_ctas_dst"
        val dstMerge = "ctrl_xcat_merge_dst"
        try {
            // Unpinned target reading from pinned catalog source -> MUST SUCCEED.
            computeActual("CREATE TABLE $dstInsert (id INTEGER, label VARCHAR)")
            computeActual(
                    "INSERT INTO $UNPINNED_CATALOG.$SCHEMA.$dstInsert " +
                            "SELECT id, label FROM $ID_PINNED_CATALOG.$SCHEMA.$CAT_CTRL_TABLE")
            assertQuery("SELECT id, label FROM $dstInsert", "VALUES (1, 'v1')")

            computeActual(
                    "CREATE TABLE $UNPINNED_CATALOG.$SCHEMA.$dstCtas AS " +
                            "SELECT id, label FROM $TS_PINNED_CATALOG.$SCHEMA.$CAT_CTRL_TABLE")
            assertQuery("SELECT id, label FROM $dstCtas", "VALUES (1, 'v1')")

            computeActual("CREATE TABLE $dstMerge (id INTEGER, label VARCHAR)")
            computeActual("INSERT INTO $dstMerge VALUES (1, 'old')")
            computeActual(
                    "MERGE INTO $UNPINNED_CATALOG.$SCHEMA.$dstMerge t " +
                            "USING $ID_PINNED_CATALOG.$SCHEMA.$CAT_CTRL_TABLE s ON t.id = s.id " +
                            "WHEN MATCHED THEN UPDATE SET label = s.label")
            assertQuery("SELECT id, label FROM $dstMerge", "VALUES (1, 'v1')")

            // Pinned target reading from unpinned catalog source -> MUST FAIL.
            val headBefore = currentHeadSnapshotId()
            assertPinRefused(
                    session,
                    "INSERT INTO $ID_PINNED_CATALOG.$SCHEMA.$CAT_ID_TABLE " +
                            "SELECT id, label FROM $UNPINNED_CATALOG.$SCHEMA.$dstInsert",
                    "default-snapshot-id")
            assertPinRefused(
                    session,
                    "CREATE TABLE $TS_PINNED_CATALOG.$SCHEMA.blocked_xcat_ctas AS " +
                            "SELECT id, label FROM $UNPINNED_CATALOG.$SCHEMA.$dstInsert",
                    "default-snapshot-timestamp")
            assertThat(currentHeadSnapshotId()).isEqualTo(headBefore)
        }
        finally {
            tryDropTable(dstInsert)
            tryDropTable(dstCtas)
            tryDropTable(dstMerge)
            tryDropTable("blocked_xcat_ctas")
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private fun assertPinRefused(targetSession: Session, sql: String, expectedPinToken: String) {
        val outcome = runCatching { computeActual(targetSession, sql) }
        if (outcome.isSuccess) {
            fail<Unit>("Expected mutation under read snapshot pin to fail, but succeeded: $sql")
        }
        val error = outcome.exceptionOrNull()!!
        assertThat(error.message ?: "")
                .`as`("Mutation refused for read-only pin ($sql)")
                .containsIgnoringCase("pinned")
                .contains(expectedPinToken)
    }

    private fun createAndEvolveTable(table: String): SnapshotPoint {
        computeActual("CREATE TABLE $table (id INTEGER, label VARCHAR)")
        computeActual("INSERT INTO $table VALUES (1, 'before_evolve')")
        val point = captureSnapshotPoint(queryRunner, table)
        advanceClockPast(point.pinTimestamp)

        computeActual("ALTER TABLE $table ADD COLUMN score INTEGER")
        computeActual("INSERT INTO $table VALUES (2, 'after_evolve', 200)")
        return point
    }

    private fun createAndReplaceView(view: String): SnapshotPoint {
        computeActual("CREATE VIEW $view AS SELECT id, name FROM simple_table WHERE id = 1")
        val point = captureSnapshotPoint(queryRunner, "simple_table")
        advanceClockPast(point.pinTimestamp)

        computeActual("CREATE OR REPLACE VIEW $view AS SELECT id, price FROM simple_table WHERE id <= 3")
        return point
    }

    private fun sessionPinnedToId(snapshotId: Long): Session =
            Session.builder(session)
                    .setCatalogSessionProperty(UNPINNED_CATALOG, READ_SNAPSHOT_ID, snapshotId.toString())
                    .build()

    private fun sessionPinnedToTimestamp(instant: Instant): Session =
            Session.builder(session)
                    .setCatalogSessionProperty(UNPINNED_CATALOG, READ_SNAPSHOT_TIMESTAMP, instant.toString())
                    .build()

    private fun currentHeadSnapshotId(): Long {
        JdbcDucklakeCatalog(isolatedConfig.toCatalogConfig()).use { catalog ->
            return catalog.currentSnapshotId
        }
    }

    private fun tryDropTable(tableName: String) {
        try {
            computeActual("DROP TABLE IF EXISTS $tableName")
        }
        catch (_: Exception) {
        }
    }

    private fun tryDropView(viewName: String) {
        try {
            computeActual("DROP VIEW IF EXISTS $viewName")
        }
        catch (_: Exception) {
        }
    }

    private fun tryDropSchema(schemaName: String) {
        try {
            computeActual("DROP SCHEMA IF EXISTS $schemaName")
        }
        catch (_: Exception) {
        }
    }

    private fun captureSnapshotPoint(runner: QueryRunner, tableForSnapshots: String): SnapshotPoint {
        val result = runner.execute(
                "SELECT snapshot_id, snapshot_time FROM $UNPINNED_CATALOG.$SCHEMA.\"$tableForSnapshots\$snapshots\" " +
                        "ORDER BY snapshot_id DESC LIMIT 1")
        val row = result.materializedRows.single()
        val snapshotId = (row.getField(0) as Number).toLong()
        val snapshotTime = (row.getField(1) as ZonedDateTime).toInstant()
        // `$snapshots` exposes millisecond precision while catalog timestamps can carry microseconds.
        // Adding 2ms places pinTimestamp strictly after snapshotId while advanceClockPast ensures
        // the subsequent evolution snapshot occurs strictly after pinTimestamp.
        return SnapshotPoint(snapshotId, snapshotTime.plusMillis(2))
    }

    companion object {
        private const val UNPINNED_CATALOG = "ducklake"
        private const val ID_PINNED_CATALOG = "ducklake_id_pinned"
        private const val TS_PINNED_CATALOG = "ducklake_ts_pinned"
        private const val CURRENT_ID_PINNED_CATALOG = "ducklake_cur_id_pinned"
        private const val CURRENT_TS_PINNED_CATALOG = "ducklake_cur_ts_pinned"
        private const val SCHEMA = "test_schema"
        private const val CAT_EMPTY_SCHEMA = "cat_pin_empty_schema"
        private const val CAT_CTRL_TABLE = "cat_pin_ctrl_table"
        private const val CAT_CTRL_VIEW = "cat_pin_ctrl_view"
        private const val CAT_ID_TABLE = "cat_pin_id_table"
        private const val CAT_ID_VIEW = "cat_pin_id_view"
        private const val CAT_TS_TABLE = "cat_pin_ts_table"
        private const val CAT_TS_VIEW = "cat_pin_ts_view"
    }
}

private data class SnapshotPoint(val snapshotId: Long, val pinTimestamp: Instant)

private fun advanceClockPast(target: Instant) {
    val deadline = target.plusMillis(15)
    while (Instant.now().isBefore(deadline)) {
        Thread.sleep(5)
    }
}

@Throws(Exception::class)
private fun createIsolatedCatalogConfig(testName: String): DucklakeConfig {
    val isolated: DucklakeCatalogGenerator.IsolatedCatalog = when (DucklakeTestCatalogEnvironment.selectedBackend()) {
        DucklakeTestCatalogBackend.POSTGRES ->
            DucklakeCatalogGenerator.generateIsolatedPostgreSqlCatalog(
                    DucklakeTestCatalogEnvironment.getServer(), testName)
        DucklakeTestCatalogBackend.DUCKDB_LOCAL ->
            DucklakeCatalogGenerator.generateIsolatedLocalDuckDbCatalog(
                    DucklakeTestCatalogEnvironment.getLocalDuckDbFixture(), testName)
        DucklakeTestCatalogBackend.DUCKDB_QUACK ->
            DucklakeCatalogGenerator.generateIsolatedDuckDbQuackCatalog(
                    DucklakeTestCatalogEnvironment.getQuackServer(), testName)
    }
    val config = DucklakeConfig()
            .setCatalogDatabaseUrl(isolated.jdbcUrl)
            .setDataPath(isolated.dataDir.toAbsolutePath().toString())
            .setCatalogDatabaseUser(isolated.user)
            .setCatalogDatabasePassword(isolated.password)
    return DucklakeTestCatalogEnvironment.qualifyLocalDataPath(config)
}
