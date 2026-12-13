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

import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.sql.DriverManager
import java.time.LocalDate

/**
 * Cross-engine regressions for Hive name-map authority and pre-RV-16 legacy catalog upgrades:
 * - Legacy raw `ducklake_file_partition_value` rows (`us%20east`, `__HIVE_DEFAULT_PARTITION__`)
 *   and stale `ducklake_file_column_stats` bounds project and prune consistently using the decoded
 *   Hive path, while contradictory catalog rows are retained conservatively.
 * - Hive-only registered name maps (zero physical `is_partition = false` entries, e.g. 1-column
 *   `region VARCHAR` tables) remain authoritative and never bind a conflicting Parquet body
 *   column (by name OR embedded Parquet field_id) or its row-group statistics.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeHiveNameMappingUpgradeCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "rv16-hive-mapping-upgrade"

    @Test
    fun legacyRawCatalogHiveRowsProjectAndPruneConsistentlyOnUpgrade() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_upgrade_legacy_raw")
        val legacyEscapedFile = writeParquet(
            baseDir.resolve("region=us%20east").resolve("f_legacy_escaped.parquet"),
            "SELECT 2 AS id",
        )
        val legacyNullFile = writeParquet(
            baseDir.resolve("region=__HIVE_DEFAULT_PARTITION__").resolve("f_legacy_null.parquet"),
            "SELECT 3 AS id",
        )
        val disjointControlFile = writeParquet(
            baseDir.resolve("region=eu").resolve("f_eu.parquet"),
            "SELECT 4 AS id",
        )
        val conflictFile = writeParquet(
            baseDir.resolve("region=ap%20south").resolve("f_conflict.parquet"),
            "SELECT 5 AS id",
        )

        val tableName = "rv16_legacy_upgrade"
        val table = "test_schema.$tableName"
        try {
            computeActual("CREATE TABLE $table (id INTEGER)")
            // Pre-ALTER absent file: must project initialDefault 'fallback' and stay conservatively retained.
            computeActual("INSERT INTO $table VALUES (1)")

            createDuckdbConnection().use { duckdb ->
                duckdb.createStatement().use { stmt ->
                    stmt.execute("ALTER TABLE ducklake_db.$table ADD COLUMN region VARCHAR DEFAULT 'fallback'")
                    stmt.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (region)")
                }
            }

            computeActual(
                "CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', " +
                    "table_name => '$tableName', " +
                    "files => ARRAY['$legacyEscapedFile', '$legacyNullFile', '$disjointControlFile'], " +
                    "hive_partitioning => true)",
            )

            // Seed pre-RV-16 legacy catalog rows: raw escaped string "us%20east", raw NULL sentinel
            // "__HIVE_DEFAULT_PARTITION__", and stale catalog column stats bounds on the escaped file.
            overwriteStoredPartitionValue(tableName, legacyEscapedFile.toString(), 0, "us%20east")
            overwriteStoredPartitionValue(tableName, legacyNullFile.toString(), 0, "__HIVE_DEFAULT_PARTITION__")
            seedStaleColumnStats(tableName, legacyEscapedFile.toString(), "region", "us%20east", "us%20east")

            // Projection must use decoded Hive path values (never raw catalog text or initialDefault for NULL).
            val projected = computeActual("SELECT id, region FROM $table ORDER BY id")
                .materializedRows.map { it.getField(0) to it.getField(1) }
            assertThat(projected).containsExactly(
                1 to "fallback",
                2 to "us east",
                3 to null,
                4 to "eu",
            )

            // Equality and disjoint pruning controls (file 1 is pre-ALTER absent so always retained):
            assertScan("SELECT id FROM $table WHERE region = 'us east'", setOf(2), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE region IS NULL", setOf(3), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE region = 'eu'", setOf(4), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE region = 'fallback'", setOf(1), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE region = 'us%20east'", emptySet(), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE region = '__HIVE_DEFAULT_PARTITION__'", emptySet(), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE region = 'nowhere'", emptySet(), expectedSplits = 1L)

            // Add a file whose catalog partition_value contradicts its Hive path (neither decoded
            // "ap south" nor raw "ap%20south"): path/catalog agreement cannot be established, so
            // pruning must retain it conservatively while projection still decodes the path.
            computeActual(
                "CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', " +
                    "table_name => '$tableName', " +
                    "files => ARRAY['$conflictFile'], " +
                    "hive_partitioning => true)",
            )
            overwriteStoredPartitionValue(tableName, conflictFile.toString(), 0, "stale_unrelated")
            seedStaleColumnStats(tableName, conflictFile.toString(), "region", "stale_unrelated", "stale_unrelated")

            assertScan("SELECT id FROM $table WHERE region = 'ap south'", setOf(5), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE region = 'nowhere'", emptySet(), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE region = 'stale_unrelated'", emptySet(), expectedSplits = 2L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun singleColumnHiveOnlyMappingNeverBindsConflictingParquetBodyOrRowGroupStats() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_hive_only_one_col")
        // Parquet file 1 (DuckDB-written, name match): body holds region='body' (row-group stats 'body'..'body').
        val duckdbBodyConflict = writeParquet(
            baseDir.resolve("duck_body").resolve("region=us%20east").resolve("body_conflict.parquet"),
            "SELECT 'body' AS region",
        )

        val srcFieldIdTable = "test_schema.rv16_one_col_src_id"
        val partTableName = "rv16_one_col_part"
        val partTable = "test_schema.$partTableName"
        val unpartTableName = "rv16_one_col_unpart"
        val unpartTable = "test_schema.$unpartTableName"
        val unmappedCtrlTable = "test_schema.rv16_one_col_unmapped_ctrl"
        computeActual("CREATE TABLE $srcFieldIdTable (region VARCHAR)")
        computeActual("CREATE TABLE $partTable (region VARCHAR) WITH (partitioned_by = ARRAY['region'])")
        computeActual("CREATE TABLE $unpartTable (region VARCHAR)")
        computeActual("CREATE TABLE $unmappedCtrlTable (region VARCHAR)")
        try {
            // Parquet file 2 (Trino-written, BOTH matching name "region" AND matching Parquet field_id=1!).
            computeActual("INSERT INTO $srcFieldIdTable VALUES ('body')")
            val trinoSrcFile = singleFileAbsolutePath("rv16_one_col_src_id")
            val trinoBodyConflict = baseDir.resolve("trino_body_id").resolve("region=us%20east").resolve("id_conflict.parquet")
            Files.createDirectories(trinoBodyConflict.parent)
            Files.copy(Paths.get(trinoSrcFile), trinoBodyConflict)

            // Unmapped control (mapping_id IS NULL): binds Parquet body normally.
            computeActual("INSERT INTO $unmappedCtrlTable VALUES ('body')")
            assertThat(computeActual("SELECT region FROM $unmappedCtrlTable").onlyColumnAsSet)
                .containsExactly("body")
            assertThat(computeActual("SELECT region FROM $unmappedCtrlTable WHERE region = 'body'").onlyColumnAsSet)
                .containsExactly("body")

            // Current Hive-only registration on 1-column partitioned table (both name-only and field-id Parquet bodies).
            computeActual(
                "CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', " +
                    "table_name => '$partTableName', " +
                    "files => ARRAY['$duckdbBodyConflict', '${trinoBodyConflict.toAbsolutePath()}'], " +
                    "hive_partitioning => true)",
            )
            assertSingleColumnUsEastProjection(partTable, expectedRowCount = 2)

            // Legacy raw catalog row control on the same 1-column partitioned table.
            overwriteStoredPartitionValue(partTableName, duckdbBodyConflict.toString(), 0, "us%20east")
            overwriteStoredPartitionValue(partTableName, trinoBodyConflict.toAbsolutePath().toString(), 0, "us%20east")
            assertSingleColumnUsEastProjection(partTable, expectedRowCount = 2)

            // Unpartitioned 1-column table with Hive-only name map (no ducklake_file_partition_value rows):
            // relies entirely on worker authoritative mapping + ignoring conflicting body row-group stats.
            computeActual(
                "CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', " +
                    "table_name => '$unpartTableName', " +
                    "files => ARRAY['$duckdbBodyConflict', '${trinoBodyConflict.toAbsolutePath()}'], " +
                    "hive_partitioning => true)",
            )
            assertSingleColumnUsEastProjection(unpartTable, expectedRowCount = 2)
        }
        finally {
            tryDropTable(srcFieldIdTable)
            tryDropTable(partTable)
            tryDropTable(unpartTable)
            tryDropTable(unmappedCtrlTable)
        }
    }

    @Test
    fun addFilesAcceptsExactTrinoDateIntBoundariesAndProjectsCleanly() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_date_boundaries")
        val minDate = LocalDate.ofEpochDay(Int.MIN_VALUE.toLong())
        val maxDate = LocalDate.ofEpochDay(Int.MAX_VALUE.toLong())
        val minFile = writeParquet(
            baseDir.resolve("d=$minDate").resolve("min_date.parquet"),
            "SELECT 1 AS id",
        )
        val maxFile = writeParquet(
            baseDir.resolve("d=$maxDate").resolve("max_date.parquet"),
            "SELECT 2 AS id",
        )

        val tableName = "rv16_date_bounds"
        val table = "test_schema.$tableName"
        computeActual("CREATE TABLE $table (d DATE, id INTEGER) WITH (partitioned_by = ARRAY['d'])")
        try {
            computeActual(
                "CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', " +
                    "table_name => '$tableName', " +
                    "files => ARRAY['$minFile', '$maxFile'], " +
                    "hive_partitioning => true)",
            )

            val rows = computeActual("SELECT id, d FROM $table ORDER BY id")
                .materializedRows.map { it.getField(0) to it.getField(1) }
            assertThat(rows).containsExactly(1 to minDate, 2 to maxDate)

            assertScan("SELECT id FROM $table WHERE d = DATE '$minDate'", setOf(1), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE d = DATE '$maxDate'", setOf(2), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE d = DATE '2024-01-15'", emptySet(), expectedSplits = 0L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun collidingRawAndDecodedHiveKeysPreserveDistinctColumnsDuplicatesNullsEmptyAndFilters() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_colliding_keys")

        // Part A: Partitioned table with colliding raw/decoded columns "region" and "%72egion"
        // (both URL-decode to "region"), explicit NULL, empty string, and initialDefault.
        // Cross-engine Trino + DuckDB agreement on unique colliding paths:
        val valFile = writeParquet(
            baseDir.resolve("part")
                .resolve("region=lit%20val")
                .resolve("%72egion=enc%20val")
                .resolve("f2.parquet"),
            "SELECT 2 AS id",
        )
        val nullEmptyFile = writeParquet(
            baseDir.resolve("part")
                .resolve("region=__HIVE_DEFAULT_PARTITION__")
                .resolve("%72egion=")
                .resolve("f3.parquet"),
            "SELECT 3 AS id",
        )
        val emptyNullFile = writeParquet(
            baseDir.resolve("part")
                .resolve("region=")
                .resolve("%72egion=__HIVE_DEFAULT_PARTITION__")
                .resolve("f4.parquet"),
            "SELECT 4 AS id",
        )
        // Duplicate-directory colliding path: Trino uses innermost semantics consistently across
        // registration, projection, and pruning (DuckDB's HivePartitioning::Parse uses insert() /
        // outermost, so duplicate-dir verification is tested on a dedicated table below).
        val dupFile = writeParquet(
            baseDir.resolve("part_dup")
                .resolve("region=lit%20outer")
                .resolve("region=lit%20inner")
                .resolve("%72egion=enc%20outer")
                .resolve("%72egion=enc%20inner")
                .resolve("f_dup.parquet"),
            "SELECT 5 AS id",
        )
        val dupNullEmptyFile = writeParquet(
            baseDir.resolve("part_dup")
                .resolve("region=outer_lit")
                .resolve("region=__HIVE_DEFAULT_PARTITION__")
                .resolve("%72egion=__HIVE_DEFAULT_PARTITION__")
                .resolve("%72egion=")
                .resolve("f_dup_null_empty.parquet"),
            "SELECT 6 AS id",
        )

        val partTableName = "rv16_collide_part"
        val partTable = "test_schema.$partTableName"
        val dupTableName = "rv16_collide_dup"
        val dupTable = "test_schema.$dupTableName"
        try {
            computeActual("CREATE TABLE $partTable (id INTEGER)")
            computeActual("INSERT INTO $partTable VALUES (1)")
            createDuckdbConnection().use { duckdb ->
                duckdb.createStatement().use { stmt ->
                    stmt.execute("ALTER TABLE ducklake_db.$partTable ADD COLUMN \"region\" VARCHAR DEFAULT 'fallback'")
                    stmt.execute("ALTER TABLE ducklake_db.$partTable ADD COLUMN \"%72egion\" VARCHAR DEFAULT 'fallback'")
                    stmt.execute("ALTER TABLE ducklake_db.$partTable SET PARTITIONED BY (\"region\", \"%72egion\")")
                }
            }

            computeActual(
                "CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', " +
                    "table_name => '$partTableName', " +
                    "files => ARRAY['$valFile', '$nullEmptyFile', '$emptyNullFile'], " +
                    "hive_partitioning => true)",
            )

            val trinoRows = computeActual("SELECT id, \"region\", \"%72egion\" FROM $partTable ORDER BY id")
                .materializedRows.map { Triple(it.getField(0), it.getField(1), it.getField(2)) }
            assertThat(trinoRows).containsExactly(
                Triple(1, "fallback", "fallback"),
                Triple(2, "lit val", "enc val"),
                Triple(3, null, ""),
                Triple(4, "", null),
            )

            // Equality, NULL, empty, and disjoint filter pruning controls (file 1 is pre-ALTER absent so retained).
            assertScan("SELECT id FROM $partTable WHERE \"region\" = 'lit val'", setOf(2), expectedSplits = 2L)
            assertScan("SELECT id FROM $partTable WHERE \"%72egion\" = 'enc val'", setOf(2), expectedSplits = 2L)
            assertScan("SELECT id FROM $partTable WHERE \"region\" = 'enc val'", emptySet(), expectedSplits = 1L)
            assertScan("SELECT id FROM $partTable WHERE \"%72egion\" = 'lit val'", emptySet(), expectedSplits = 1L)
            assertScan("SELECT id FROM $partTable WHERE \"region\" IS NULL", setOf(3), expectedSplits = 2L)
            assertScan("SELECT id FROM $partTable WHERE \"%72egion\" = ''", setOf(3), expectedSplits = 2L)
            assertScan("SELECT id FROM $partTable WHERE \"region\" = ''", setOf(4), expectedSplits = 2L)
            assertScan("SELECT id FROM $partTable WHERE \"%72egion\" IS NULL", setOf(4), expectedSplits = 2L)

            val duckPartRows = queryDuckdb("SELECT id, \"region\", \"%72egion\" FROM ducklake_db.$partTable ORDER BY id") { rs ->
                Triple(rs.getInt(1), rs.getString(2), rs.getString(3))
            }
            assertThat(duckPartRows).containsExactly(
                Triple(1, "fallback", "fallback"),
                Triple(2, "lit val", "enc val"),
                Triple(3, null, ""),
                Triple(4, "", null),
            )

            // Duplicate directory colliding keys: innermost wins consistently across registration,
            // projection, and pruning.
            computeActual(
                "CREATE TABLE $dupTable (id INTEGER, \"region\" VARCHAR, \"%72egion\" VARCHAR) " +
                    "WITH (partitioned_by = ARRAY['region', '%72egion'])",
            )
            computeActual(
                "CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', " +
                    "table_name => '$dupTableName', " +
                    "files => ARRAY['$dupFile', '$dupNullEmptyFile'], " +
                    "hive_partitioning => true)",
            )
            val dupRows = computeActual("SELECT id, \"region\", \"%72egion\" FROM $dupTable ORDER BY id")
                .materializedRows.map { Triple(it.getField(0), it.getField(1), it.getField(2)) }
            assertThat(dupRows).containsExactly(
                Triple(5, "lit inner", "enc inner"),
                Triple(6, null, ""),
            )
            assertScan("SELECT id FROM $dupTable WHERE \"region\" = 'lit inner'", setOf(5), expectedSplits = 1L)
            assertScan("SELECT id FROM $dupTable WHERE \"region\" = 'lit outer'", emptySet(), expectedSplits = 0L)
            assertScan("SELECT id FROM $dupTable WHERE \"%72egion\" = 'enc inner'", setOf(5), expectedSplits = 1L)
            assertScan("SELECT id FROM $dupTable WHERE \"%72egion\" = 'enc outer'", emptySet(), expectedSplits = 0L)
            assertScan("SELECT id FROM $dupTable WHERE \"region\" IS NULL", setOf(6), expectedSplits = 1L)
            assertScan("SELECT id FROM $dupTable WHERE \"%72egion\" = ''", setOf(6), expectedSplits = 1L)
        }
        finally {
            tryDropTable(partTable)
            tryDropTable(dupTable)
        }

        // Ambiguous decoded fallback (two distinct raw encodings for "region" with no literal "region")
        // must fail loudly before add_files commits.
        val ambigTableName = "rv16_ambig_keys"
        val ambigTable = "test_schema.$ambigTableName"
        computeActual("CREATE TABLE $ambigTable (id INTEGER, region VARCHAR) WITH (partitioned_by = ARRAY['region'])")
        try {
            val ambigFile = writeParquet(
                baseDir.resolve("ambig").resolve("%72egion=v1").resolve("%72%65gion=v2").resolve("f.parquet"),
                "SELECT 1 AS id",
            )
            assertTrinoExceptionThrownBy {
                computeActual(
                    "CALL ducklake.system.add_files(" +
                        "schema_name => 'test_schema', " +
                        "table_name => '$ambigTableName', " +
                        "files => ARRAY['$ambigFile'], " +
                        "hive_partitioning => true)",
                )
            }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                .hasMessageContaining("Ambiguous hive partition keys")
            assertThat(computeScalar("SELECT count(*) FROM \"$ambigTableName\$files\"")).isEqualTo(0L)
        }
        finally {
            tryDropTable(ambigTable)
        }

        // Part B: DuckDB-imported unpartitioned table with colliding "a b" vs "a%20b" columns.
        val spacePctVal = writeParquet(
            baseDir.resolve("unpart")
                .resolve("a b=space%20val")
                .resolve("a%20b=pct%20val")
                .resolve("f2.parquet"),
            "SELECT 2 AS id",
        )
        val spaceNullPctEmpty = writeParquet(
            baseDir.resolve("unpart")
                .resolve("a b=__HIVE_DEFAULT_PARTITION__")
                .resolve("a%20b=")
                .resolve("f3.parquet"),
            "SELECT 3 AS id",
        )
        val spaceEmptyPctNull = writeParquet(
            baseDir.resolve("unpart")
                .resolve("a b=")
                .resolve("a%20b=__HIVE_DEFAULT_PARTITION__")
                .resolve("f4.parquet"),
            "SELECT 4 AS id",
        )

        val unpartTableName = "rv16_collide_duckdb_unpart"
        val unpartTable = "test_schema.$unpartTableName"
        try {
            computeActual("CREATE TABLE $unpartTable (id INTEGER)")
            computeActual("INSERT INTO $unpartTable VALUES (1)")
            createDuckdbConnection().use { duckdb ->
                duckdb.createStatement().use { stmt ->
                    stmt.execute("ALTER TABLE ducklake_db.$unpartTable ADD COLUMN \"a b\" VARCHAR DEFAULT 'fallback'")
                    stmt.execute("ALTER TABLE ducklake_db.$unpartTable ADD COLUMN \"a%20b\" VARCHAR DEFAULT 'fallback'")
                    for (path in listOf(spacePctVal, spaceNullPctEmpty, spaceEmptyPctNull)) {
                        stmt.execute(
                            "CALL ducklake_add_data_files('ducklake_db', '$unpartTableName', '$path', " +
                                "schema => 'test_schema', hive_partitioning => true)",
                        )
                    }
                }
            }

            val trinoUnpartRows = computeActual("SELECT id, \"a b\", \"a%20b\" FROM $unpartTable ORDER BY id")
                .materializedRows.map { Triple(it.getField(0) as Int, it.getField(1) as String?, it.getField(2) as String?) }
            assertThat(trinoUnpartRows).containsExactly(
                Triple(1, "fallback", "fallback"),
                Triple(2, "space val", "pct val"),
                Triple(3, null, ""),
                Triple(4, "", null),
            )
            assertThat(computeActual("SELECT id FROM $unpartTable WHERE \"a b\" = 'space val'").onlyColumnAsSet).containsExactly(2)
            assertThat(computeActual("SELECT id FROM $unpartTable WHERE \"a%20b\" = 'pct val'").onlyColumnAsSet).containsExactly(2)
            assertThat(computeActual("SELECT id FROM $unpartTable WHERE \"a b\" = 'pct val'").rowCount).isEqualTo(0)
            assertThat(computeActual("SELECT id FROM $unpartTable WHERE \"a%20b\" = 'space val'").rowCount).isEqualTo(0)
            assertThat(computeActual("SELECT id FROM $unpartTable WHERE \"a b\" IS NULL").onlyColumnAsSet).containsExactly(3)
            assertThat(computeActual("SELECT id FROM $unpartTable WHERE \"a%20b\" = ''").onlyColumnAsSet).containsExactly(3)
            assertThat(computeActual("SELECT id FROM $unpartTable WHERE \"a b\" = ''").onlyColumnAsSet).containsExactly(4)
            assertThat(computeActual("SELECT id FROM $unpartTable WHERE \"a%20b\" IS NULL").onlyColumnAsSet).containsExactly(4)

            val duckUnpartRows = queryDuckdb("SELECT id, \"a b\", \"a%20b\" FROM ducklake_db.$unpartTable ORDER BY id") { rs ->
                Triple(rs.getInt(1), rs.getString(2), rs.getString(3))
            }
            assertThat(duckUnpartRows).containsExactlyElementsOf(trinoUnpartRows)
        }
        finally {
            tryDropTable(unpartTable)
        }
    }

    private fun assertSingleColumnUsEastProjection(table: String, expectedRowCount: Int) {
        val unfiltered = computeActual("SELECT region FROM $table").materializedRows.map { it.getField(0) }
        assertThat(unfiltered).containsExactlyElementsOf(List(expectedRowCount) { "us east" })

        val matched = computeActual("SELECT region FROM $table WHERE region = 'us east'").materializedRows.map { it.getField(0) }
        assertThat(matched).containsExactlyElementsOf(List(expectedRowCount) { "us east" })

        assertThat(computeActual("SELECT region FROM $table WHERE region = 'body'").rowCount).isEqualTo(0)
        assertThat(computeActual("SELECT region FROM $table WHERE region = 'us%20east'").rowCount).isEqualTo(0)
    }

    private fun singleFileAbsolutePath(unqualifiedTable: String): String {
        val storedPath = computeActual("SELECT path FROM \"$unqualifiedTable\$files\"")
            .materializedRows.single().getField(0) as String
        val path = Paths.get(storedPath)
        if (path.isAbsolute) {
            return path.toAbsolutePath().toString()
        }
        val dataDir = getIsolatedCatalog().dataDir
        Files.walk(dataDir).use { stream ->
            return stream
                .filter { it.fileName.toString() == path.fileName.toString() }
                .findFirst()
                .orElseThrow { IllegalStateException("File $storedPath not found under $dataDir") }
                .toAbsolutePath()
                .toString()
        }
    }

    private fun <T> queryDuckdb(sql: String, mapRow: (java.sql.ResultSet) -> T): List<T> =
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.executeQuery(sql).use { rs ->
                    buildList {
                        while (rs.next()) {
                            add(mapRow(rs))
                        }
                    }
                }
            }
        }

    private fun writeParquet(target: Path, selectSql: String): Path {
        Files.createDirectories(target.parent)
        val absolute = target.toAbsolutePath()
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.execute("COPY ($selectSql) TO '$absolute' (FORMAT PARQUET)")
            }
        }
        return absolute
    }

    private fun overwriteStoredPartitionValue(
        tableName: String,
        filePath: String,
        partitionKeyIndex: Int,
        partitionValue: String?,
    ) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.prepareStatement(
                "UPDATE ducklake_file_partition_value SET partition_value = ? " +
                    "WHERE partition_key_index = ? AND data_file_id = (" +
                    "SELECT df.data_file_id FROM ducklake_data_file df " +
                    "JOIN ducklake_table t ON t.table_id = df.table_id " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL AND df.path = ?)",
            ).use { stmt ->
                stmt.setString(1, partitionValue)
                stmt.setInt(2, partitionKeyIndex)
                stmt.setString(3, tableName)
                stmt.setString(4, filePath)
                assertThat(stmt.executeUpdate()).isEqualTo(1)
            }
        }
    }

    private fun seedStaleColumnStats(
        tableName: String,
        filePath: String,
        columnName: String,
        minValue: String,
        maxValue: String,
    ) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.prepareStatement(
                "INSERT INTO ducklake_file_column_stats " +
                    "(data_file_id, table_id, column_id, column_size_bytes, value_count, null_count, min_value, max_value, contains_nan) " +
                    "SELECT df.data_file_id, t.table_id, c.column_id, 16, 1, 0, ?, ?, false " +
                    "FROM ducklake_data_file df " +
                    "JOIN ducklake_table t ON t.table_id = df.table_id " +
                    "JOIN ducklake_column c ON c.table_id = t.table_id " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL " +
                    "AND df.path = ? AND c.column_name = ? AND c.end_snapshot IS NULL",
            ).use { stmt ->
                stmt.setString(1, minValue)
                stmt.setString(2, maxValue)
                stmt.setString(3, tableName)
                stmt.setString(4, filePath)
                stmt.setString(5, columnName)
                assertThat(stmt.executeUpdate()).isEqualTo(1)
            }
        }
    }

    private fun assertScan(sql: String, expectedIds: Set<Int>, expectedSplits: Long) {
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("rows of %s", sql).isEqualTo(expectedIds)
        val scans = runner.coordinator.queryManager.getFullQueryInfo(result.queryId())
            .queryStats
            .operatorSummaries
            .filter { it.operatorType == "ScanFilterAndProjectOperator" || it.operatorType == "TableScanOperator" }
        val drivers = scans.sumOf { it.totalDrivers }
        val bytesRead = scans.sumOf { it.physicalInputDataSize.toBytes() }
        val scanned = if (drivers == 1L && bytesRead == 0L) 0L else drivers
        assertThat(scanned).`as`("splits scanned by %s", sql).isEqualTo(expectedSplits)
    }
}
