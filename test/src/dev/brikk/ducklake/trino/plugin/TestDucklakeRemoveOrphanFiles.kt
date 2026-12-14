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

import io.trino.testing.AbstractTestQueryFramework
import io.trino.testing.QueryRunner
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
import java.util.stream.Collectors

/**
 * End-to-end coverage of `CALL system.remove_orphan_files(...)`. Orphans are files under a table's data path that
 * no catalog row references (the residue of failed commits); the procedure deletes them only when
 * they are older than the retention threshold (the grace period that protects in-flight writers),
 * and the threshold is floored by `ducklake.remove-orphan-files.min-retention`.
 *
 * Self-contained: a PostgreSQL metadata catalog ATTACHed with a LOCAL data path the test owns, so
 * it can plant orphan files directly on disk and backdate their mtime to exercise the real
 * grace-period behavior (rather than overriding the retention floor).
 *
 * SAME_THREAD: writes to one shared catalog.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeRemoveOrphanFiles : AbstractTestQueryFramework() {

    private var pgServer: dev.brikk.ducklake.catalog.TestingDucklakePostgreSqlCatalogServer? = null
    private lateinit var dataDir: Path
    private val dbName = "ducklake_remove_orphans_e2e"

    @Throws(Exception::class)
    override fun createQueryRunner(): QueryRunner {
        val pg = DucklakeTestCatalogEnvironment.getServer()
        pgServer = pg
        dataDir = Files.createTempDirectory("ducklake-orphans-")
        val config = DucklakeTestCatalogEnvironment.createPostgresCatalog(dbName, dataDir.toUri().toString())
        dev.brikk.ducklake.catalog.JdbcDucklakeCatalog(config.toCatalogConfig()).use { it.createSchema("test_schema") }
        return DucklakeQueryRunner.builder().useCatalog(config)
            .addConnectorProperty("fs.local.enabled", "true")
            .addConnectorProperty("local.location", "/")
            .addConnectorProperty("ducklake.maintenance.admin-users", "user")
            .addConnectorProperty("ducklake.remove-orphan-files.storage-root-ownership", "dedicated")
            .build()
    }

    @AfterAll
    fun cleanup() {
        if (::dataDir.isInitialized && Files.exists(dataDir)) {
            Files.walk(dataDir).use { w ->
                w.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
    }

    /**
     * The data directory of a SPECIFIC table (`<root>/test_schema/<bareTableName>/`), resolved
     * deterministically. Must not be a "first .parquet under dataDir" scan: this suite is
     * SAME_THREAD over one shared catalog + data dir, and dropped-table files linger physically,
     * so a first-match scan can return a *different* table's dir — which silently plants the test's
     * orphan where the per-table sweep never looks.
     */
    private fun tableDataDir(bareTableName: String): Path =
        dataDir.resolve("test_schema").resolve(bareTableName)

    private fun parquetFiles(dir: Path): List<String> {
        Files.list(dir).use { s ->
            return s.filter { it.toString().endsWith(".parquet") }
                    .map { it.fileName.toString() }
                    .collect(Collectors.toList())
        }
    }

    private fun plantOrphan(dir: Path, name: String, ageDays: Long): Path {
        val orphan = dir.resolve(name)
        Files.write(orphan, byteArrayOf(1, 2, 3))
        Files.setLastModifiedTime(orphan, FileTime.from(Instant.now().minus(ageDays, ChronoUnit.DAYS)))
        return orphan
    }

    @Test
    fun deletesAgedOrphanAndKeepsRealData() {
        val table = "test_schema.orphan_basic"
        try {
            computeActual("CREATE TABLE $table AS SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t(id, name)")
            val dir = tableDataDir("orphan_basic")
            val realBefore = parquetFiles(dir).toSet()
            assertThat(realBefore).isNotEmpty
            // An orphan older than the 7d default retention floor.
            val orphan = plantOrphan(dir, "ducklake-orphan-aged.parquet", ageDays = 8)
            assertThat(Files.exists(orphan)).isTrue()

            computeActual("CALL system.remove_orphan_files(schema_name => 'test_schema', "
                    + "table_name => 'orphan_basic', retention_threshold => '7d', dry_run => false)")

            assertThat(Files.exists(orphan)).`as`("aged orphan deleted").isFalse()
            assertThat(parquetFiles(dir)).`as`("real data files untouched").containsExactlyInAnyOrderElementsOf(realBefore)
            // Table still reads correctly.
            assertThat(computeActual("SELECT id FROM $table ORDER BY id").materializedRows.map { it.getField(0) as Int })
                    .containsExactly(1, 2)
        }
        finally {
            tryDrop(table)
        }
    }

    @Test
    fun leavesForeignAndNonDucklakeFilesAlone() {
        val table = "test_schema.orphan_foreign"
        try {
            computeActual("CREATE TABLE $table AS SELECT * FROM (VALUES (1, 'a')) AS t(id, name)")
            val dir = tableDataDir("orphan_foreign")
            val realBefore = parquetFiles(dir).toSet()

            // Foreign files a user could legitimately park under the data path — all aged past the
            // retention floor. NONE should be deleted: no ducklake- prefix (or not a managed type).
            val foreign = listOf(
                plantOrphan(dir, "_SUCCESS", ageDays = 30),
                plantOrphan(dir, "foo.txt", ageDays = 30),
                plantOrphan(dir, "notes.md", ageDays = 30),
                // A user's OWN parquet that we didn't write (no ducklake- prefix) — must survive.
                plantOrphan(dir, "my-export.parquet", ageDays = 30),
                // Right prefix but not a managed data/delete extension — must survive.
                plantOrphan(dir, "ducklake-scratch.log", ageDays = 30),
                // A DuckDB metadata catalog can legally live under data_path. Even with the
                // managed prefix it must never be eligible for orphan deletion.
                plantOrphan(dir, "ducklake-metadata.db", ageDays = 30),
            )
            // A genuine aged ducklake- orphan as a positive control (proves the sweep ran).
            val realOrphan = plantOrphan(dir, "ducklake-orphan-aged.parquet", ageDays = 30)

            computeActual("CALL system.remove_orphan_files(schema_name => 'test_schema', "
                    + "table_name => 'orphan_foreign', retention_threshold => '7d', dry_run => false)")

            assertThat(Files.exists(realOrphan)).`as`("aged ducklake- orphan deleted (control)").isFalse()
            for (f in foreign) {
                assertThat(Files.exists(f)).`as`("foreign file must be left alone: ${f.fileName}").isTrue()
            }
            assertThat(parquetFiles(dir)).`as`("real data files untouched").containsAll(realBefore)
        }
        finally {
            tryDrop(table)
        }
    }

    @Test
    fun catalogWideSweepReclaimsAllTablesAndFailedCreateResidue() {
        val tableA = "test_schema.cw_a"
        val tableB = "test_schema.cw_b"
        try {
            computeActual("CREATE TABLE $tableA AS SELECT * FROM (VALUES (1, 'a')) AS t(id, name)")
            computeActual("CREATE TABLE $tableB AS SELECT * FROM (VALUES (2, 'b')) AS t(id, name)")
            val schemaDir = dataDir.resolve("test_schema")

            // Aged ducklake- orphans under each live table's dir.
            val orphanA = plantOrphan(schemaDir.resolve("cw_a"), "ducklake-orphan-a.parquet", ageDays = 8)
            val orphanB = plantOrphan(schemaDir.resolve("cw_b"), "ducklake-orphan-b.parquet", ageDays = 8)
            // Residue from a FAILED CREATE TABLE: files under a table dir with NO catalog row.
            // A per-table sweep couldn't reach this (nothing to name); catalog-wide must.
            val ghostDir = schemaDir.resolve("cw_ghost")
            Files.createDirectories(ghostDir)
            val ghost = plantOrphan(ghostDir, "ducklake-${java.util.UUID.randomUUID()}.parquet", ageDays = 8)
            // Foreign file at the warehouse root — must survive even a catalog-wide sweep.
            val foreign = plantOrphan(dataDir, "_SUCCESS", ageDays = 8)

            // No schema_name / table_name => catalog-wide.
            computeActual("CALL system.remove_orphan_files(retention_threshold => '7d', dry_run => false)")

            assertThat(Files.exists(orphanA)).`as`("table A orphan reclaimed").isFalse()
            assertThat(Files.exists(orphanB)).`as`("table B orphan reclaimed").isFalse()
            assertThat(Files.exists(ghost)).`as`("failed-CREATE residue reclaimed catalog-wide").isFalse()
            assertThat(Files.exists(foreign)).`as`("foreign root file survives").isTrue()
            assertThat(computeScalar("SELECT count(*) FROM $tableA") as Long).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $tableB") as Long).isEqualTo(1L)
        }
        finally {
            tryDrop(tableA)
            tryDrop(tableB)
        }
    }

    /**
     * A dropped table/schema remains time-travel-owned until its snapshots expire. Active-object
     * listing cannot see it, so ownership must include retained history.
     */
    @Test
    fun catalogWideSweepProtectsDroppedUnexpiredSchemaFiles() {
        val schema = "orphan_dropped_schema"
        val table = "$schema.t"
        computeActual("CREATE SCHEMA $schema")
        computeActual("CREATE TABLE $table AS SELECT 42 AS id")
        val snapshot = computeScalar("SELECT max(snapshot_id) FROM $schema.\"t\$snapshots\"") as Long
        val dataFile = dataDir.resolve(schema).resolve("t").let { dir ->
            Files.list(dir).use { files ->
                files.filter { it.toString().endsWith(".parquet") }.findFirst().orElseThrow()
            }
        }
        Files.setLastModifiedTime(dataFile, FileTime.from(Instant.now().minus(8, ChronoUnit.DAYS)))

        computeActual("DROP TABLE $table")
        computeActual("DROP SCHEMA $schema")
        computeActual("CALL system.remove_orphan_files(retention_threshold => '7d', dry_run => false)")

        assertThat(Files.exists(dataFile))
                .`as`("dropped-but-unexpired table file remains catalog-owned")
                .isTrue()
        assertThat(computeActual("SELECT id FROM $table FOR VERSION AS OF $snapshot").onlyValue)
                .`as`("time travel through the retained file still works")
                .isEqualTo(42)
    }

    @Test
    fun catalogWideSweepRefusesMovedOwnSchemaWithRetainedRelativeFiles() {
        val oldSchema = "orphan_owner_before"
        val renamedSchema = "orphan_owner_after"
        val movedPath = "orphan_owner_new_location/"
        val oldTable = "$oldSchema.t"
        val currentTable = "$renamedSchema.t"
        computeActual("CREATE SCHEMA $oldSchema")
        try {
            computeActual("CREATE TABLE $oldTable AS SELECT 42 AS id")
            val retainedSnapshot = computeScalar("SELECT max(snapshot_id) FROM $oldSchema.\"t\$snapshots\"") as Long
            val oldDir = dataDir.resolve("$oldSchema/t")
            val oldFile = oldDir.resolve(parquetFiles(oldDir).single())
            Files.setLastModifiedTime(oldFile, FileTime.from(Instant.now().minus(10, ChronoUnit.DAYS)))

            computeActual("ALTER SCHEMA $oldSchema RENAME TO $renamedSchema")
            val newDir = Files.createDirectories(dataDir.resolve(movedPath).resolve("t"))
            Files.copy(oldFile, newDir.resolve(oldFile.fileName))
            setCurrentSchemaLocation(renamedSchema, movedPath)
            try {
                val historicalRead = "SELECT id FROM $oldTable FOR VERSION AS OF $retainedSnapshot"
                assertThat(computeScalar("SELECT id FROM $currentTable")).isEqualTo(42)
                assertThat(computeScalar(historicalRead)).isEqualTo(42)
                val orphan = plantOrphan(dataDir, "ducklake-owner-move-orphan.parquet", ageDays = 10)

                assertThatThrownBy {
                    computeActual("CALL system.remove_orphan_files(dry_run => false)")
                }.hasMessageContaining("Storage location changed across retained owner versions", "no files were deleted")

                assertThat(oldFile).exists()
                assertThat(orphan).exists()
                assertThat(computeScalar(historicalRead)).isEqualTo(42)
            }
            finally {
                setCurrentSchemaLocation(renamedSchema, "$oldSchema/")
            }
        }
        finally {
            tryDrop(currentTable)
            tryDrop(oldTable)
        }
    }

    private fun setCurrentSchemaLocation(schema: String, path: String) {
        val pg = checkNotNull(pgServer)
        DriverManager.getConnection(pg.getJdbcUrl(dbName), pg.getUser(), pg.getPassword()).use { connection ->
            connection.prepareStatement("UPDATE ducklake_schema SET path = ? WHERE schema_name = ? AND end_snapshot IS NULL")
                    .use { statement ->
                        statement.setString(1, path)
                        statement.setString(2, schema)
                        check(statement.executeUpdate() == 1)
                    }
        }
    }

    /** Scheduled relative paths are rooted at catalog data_path, including young/future and undated queue entries. */
    @Test
    fun catalogWideSweepProtectsCatalogRootRelativeScheduledFile() {
        val relative = "scheduled/ducklake-scheduled.parquet"
        val physical = dataDir.resolve(relative)
        val undatedRelative = "scheduled/ducklake-scheduled-undated.parquet"
        val undatedPhysical = dataDir.resolve(undatedRelative)
        Files.createDirectories(physical.parent)
        Files.write(physical, byteArrayOf(1, 2, 3))
        Files.setLastModifiedTime(physical, FileTime.from(Instant.now().minus(8, ChronoUnit.DAYS)))
        Files.write(undatedPhysical, byteArrayOf(1, 2, 3))
        Files.setLastModifiedTime(undatedPhysical, FileTime.from(Instant.now().minus(8, ChronoUnit.DAYS)))
        val fileId = 9_000_001L
        val undatedFileId = 9_000_002L
        val pg = checkNotNull(pgServer)
        DriverManager.getConnection(pg.getJdbcUrl(dbName), pg.getUser(), pg.getPassword()).use { connection ->
            connection.prepareStatement(
                    "INSERT INTO ducklake_files_scheduled_for_deletion " +
                            "(data_file_id, path, path_is_relative, schedule_start) VALUES (?, ?, true, CURRENT_TIMESTAMP)").use { statement ->
                statement.setLong(1, fileId)
                statement.setString(2, relative)
                statement.executeUpdate()
            }
            connection.prepareStatement(
                    "INSERT INTO ducklake_files_scheduled_for_deletion " +
                            "(data_file_id, path, path_is_relative, schedule_start) VALUES (?, ?, true, NULL)").use { statement ->
                statement.setLong(1, undatedFileId)
                statement.setString(2, undatedRelative)
                statement.executeUpdate()
            }
        }
        try {
            computeActual("CALL system.remove_orphan_files(retention_threshold => '7d', dry_run => false)")
            assertThat(Files.exists(physical))
                    .`as`("scheduled path resolved from catalog root and excluded from orphans")
                    .isTrue()
            assertThat(Files.exists(undatedPhysical))
                    .`as`("undated scheduled path resolved from catalog root and excluded from orphans")
                    .isTrue()
        }
        finally {
            DriverManager.getConnection(pg.getJdbcUrl(dbName), pg.getUser(), pg.getPassword()).use { connection ->
                connection.prepareStatement(
                        "DELETE FROM ducklake_files_scheduled_for_deletion WHERE data_file_id IN (?, ?)").use { statement ->
                    statement.setLong(1, fileId)
                    statement.setLong(2, undatedFileId)
                    statement.executeUpdate()
                }
            }
            Files.deleteIfExists(physical)
            Files.deleteIfExists(undatedPhysical)
        }
    }

    @Test
    fun tableNameWithoutSchemaIsRejected() {
        assertThatThrownBy {
            computeActual("CALL system.remove_orphan_files(table_name => 'orders')")
        }.hasMessageContaining("table_name requires schema_name")
    }

    @Test
    fun reclaimsOrphanDatasetFilesButKeepsDirectories() {
        val table = "test_schema.orphan_dataset_dir"
        try {
            computeActual("CREATE TABLE $table AS SELECT * FROM (VALUES (1, 'a')) AS t(id, name)")
            val dir = tableDataDir("orphan_dataset_dir")
            // Legacy dataset residue is recognized by its enclosing directory, not member filenames.
            val dataset = dir.resolve("ducklake-${java.util.UUID.randomUUID()}.lance")
            val part = dataset.resolve("data").resolve("part-0.lance")
            val manifest = dataset.resolve("_versions").resolve("1.manifest")
            Files.createDirectories(part.parent)
            Files.createDirectories(manifest.parent)
            for (f in listOf(part, manifest)) {
                Files.write(f, byteArrayOf(7, 7, 7))
                Files.setLastModifiedTime(f, FileTime.from(Instant.now().minus(8, ChronoUnit.DAYS)))
            }
            assertThat(Files.exists(dataset)).isTrue()

            computeActual("CALL system.remove_orphan_files(schema_name => 'test_schema', "
                    + "table_name => 'orphan_dataset_dir', retention_threshold => '7d', dry_run => false)")

            assertThat(part).doesNotExist()
            assertThat(manifest).doesNotExist()
            // Directory shells are not safe to recursively delete after an emptiness check.
            assertThat(dataset).isDirectory()
            assertThat(part.parent).isDirectory()
            assertThat(manifest.parent).isDirectory()
            assertThat(computeActual("SELECT id FROM $table").materializedRows.map { it.getField(0) as Int })
                    .containsExactly(1)
        }
        finally {
            tryDrop(table)
        }
    }

    @Test
    fun mixedBareAndImportedFileUriPathsFailBeforeDeletingAnything() {
        val table = "test_schema.orphan_mixed_paths"
        val live = tableDataDir("orphan_mixed_paths").resolve("ducklake-imported.parquet")
        val importedPath = live.toUri().toString()
        try {
            computeActual("CREATE TABLE $table (id INTEGER)")
            val dir = Files.createDirectories(tableDataDir("orphan_mixed_paths"))
            DucklakeTestCatalogEnvironment.createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("COPY (SELECT 42 AS id) TO '$live' (FORMAT PARQUET)")
                }
            }
            Files.setLastModifiedTime(live, FileTime.from(Instant.now().minus(8, ChronoUnit.DAYS)))
            computeActual("CALL system.add_files(schema_name => 'test_schema', table_name => 'orphan_mixed_paths', " +
                    "files => ARRAY['$importedPath'])")
            rewriteImportedPath(importedPath, live.toString())
            val orphan = plantOrphan(dir, "ducklake-orphan-aged.parquet", ageDays = 8)
            for (dryRun in listOf(true, false)) {
                assertThatThrownBy {
                    computeActual("CALL system.remove_orphan_files(schema_name => 'test_schema', " +
                            "table_name => 'orphan_mixed_paths', dry_run => $dryRun)")
                }.hasMessageContaining("mixed Hadoop/unqualified").hasMessageContaining("no files were deleted")
                assertThat(live).exists()
                assertThat(orphan).exists()
            }
            assertThat(computeScalar("SELECT id FROM $table")).isEqualTo(42)
            assertThat(computeScalar("SELECT path FROM \"orphan_mixed_paths\$files\"")).isEqualTo(live.toString())
        }
        finally {
            tryDrop(table)
            // Retained references must not leave the shared fixture permanently mixed-namespace.
            rewriteImportedPath(live.toString(), importedPath)
        }
    }

    private fun rewriteImportedPath(from: String, to: String) {
        val pg = checkNotNull(pgServer)
        DriverManager.getConnection(pg.getJdbcUrl(dbName), pg.getUser(), pg.getPassword()).use { connection ->
            connection.prepareStatement("UPDATE ducklake_data_file SET path = ?, path_is_relative = false WHERE path = ?")
                    .use { statement ->
                        statement.setString(1, to)
                        statement.setString(2, from)
                        statement.executeUpdate()
                    }
        }
    }

    @Test
    fun protectsRecentOrphanWithinGracePeriod() {
        val table = "test_schema.orphan_recent"
        try {
            computeActual("CREATE TABLE $table AS SELECT 1 AS id")
            val dir = tableDataDir("orphan_recent")
            // A freshly-written orphan (age 0) — could be an in-flight writer's file; must survive.
            val orphan = plantOrphan(dir, "ducklake-orphan-recent.parquet", ageDays = 0)

            computeActual("CALL system.remove_orphan_files(schema_name => 'test_schema', "
                    + "table_name => 'orphan_recent', retention_threshold => '7d', dry_run => false)")

            assertThat(Files.exists(orphan)).`as`("recent orphan protected by the grace period").isTrue()
        }
        finally {
            tryDrop(table)
        }
    }

    @Test
    fun dryRunDeletesNothing() {
        val table = "test_schema.orphan_dryrun"
        try {
            computeActual("CREATE TABLE $table AS SELECT 1 AS id")
            val dir = tableDataDir("orphan_dryrun")
            val orphan = plantOrphan(dir, "ducklake-orphan-dryrun.parquet", ageDays = 30)

            computeActual("CALL system.remove_orphan_files(schema_name => 'test_schema', "
                    + "table_name => 'orphan_dryrun', retention_threshold => '7d', dry_run => true)")

            assertThat(Files.exists(orphan)).`as`("dry_run leaves the orphan in place").isTrue()
        }
        finally {
            tryDrop(table)
        }
    }

    @Test
    fun rejectsRetentionBelowMinimum() {
        val table = "test_schema.orphan_floor"
        try {
            computeActual("CREATE TABLE $table AS SELECT 1 AS id")
            // Below the 7d min-retention floor — must be rejected, not silently honored.
            assertThatThrownBy {
                computeActual("CALL system.remove_orphan_files(schema_name => 'test_schema', "
                        + "table_name => 'orphan_floor', retention_threshold => '1h', dry_run => false)")
            }.hasMessageContaining("below the minimum")
        }
        finally {
            tryDrop(table)
        }
    }

    private fun tryDrop(table: String) {
        try {
            computeActual("DROP TABLE $table")
        }
        catch (ignored: Exception) {
        }
    }
}
