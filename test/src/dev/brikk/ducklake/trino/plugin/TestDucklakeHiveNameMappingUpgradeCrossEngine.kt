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
import org.assertj.core.api.Assertions.assertThatThrownBy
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

            addHiveFiles(tableName, listOf(legacyEscapedFile, legacyNullFile, disjointControlFile))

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
            addHiveFiles(tableName, listOf(conflictFile))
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
            addHiveFiles(partTableName, listOf(duckdbBodyConflict, trinoBodyConflict.toAbsolutePath()))
            assertSingleColumnUsEastProjection(partTable, expectedRowCount = 2)

            // Legacy raw catalog row control on the same 1-column partitioned table.
            overwriteStoredPartitionValue(partTableName, duckdbBodyConflict.toString(), 0, "us%20east")
            overwriteStoredPartitionValue(partTableName, trinoBodyConflict.toAbsolutePath().toString(), 0, "us%20east")
            assertSingleColumnUsEastProjection(partTable, expectedRowCount = 2)

            // Unpartitioned 1-column table with Hive-only name map (no ducklake_file_partition_value rows):
            // relies entirely on worker authoritative mapping + ignoring conflicting body row-group stats.
            addHiveFiles(unpartTableName, listOf(duckdbBodyConflict, trinoBodyConflict.toAbsolutePath()))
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
    fun addFilesAcceptsExactDuckdbDateCalendarBoundariesAndProjectsCleanly() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_date_boundaries")
        // DuckDB 2.0.1 finite DATE range (date.hpp): -5877641-06-25 (-2^31+2) .. 5881580-07-10 (2^31-2).
        val minDate = LocalDate.of(-5877641, 6, 25)
        val maxDate = LocalDate.of(5881580, 7, 10)
        val minLiteral = "-5877641-06-25"
        val maxLiteral = "5881580-07-10"
        val minFile = writeParquet(
            baseDir.resolve("d=$minLiteral").resolve("min_date.parquet"),
            "SELECT 1 AS id",
        )
        val maxFile = writeParquet(
            baseDir.resolve("d=$maxLiteral").resolve("max_date.parquet"),
            "SELECT 2 AS id",
        )
        val trinoIntMinFile = writeParquet(
            baseDir.resolve("d=${LocalDate.ofEpochDay(Int.MIN_VALUE.toLong())}").resolve("int_min.parquet"),
            "SELECT 3 AS id",
        )
        val trinoIntMaxFile = writeParquet(
            baseDir.resolve("d=${LocalDate.ofEpochDay(Int.MAX_VALUE.toLong())}").resolve("int_max.parquet"),
            "SELECT 4 AS id",
        )

        val tableName = "rv16_date_bounds"
        val table = "test_schema.$tableName"
        computeActual("CREATE TABLE $table (d DATE, id INTEGER) WITH (partitioned_by = ARRAY['d'])")
        try {
            addHiveFiles(tableName, listOf(minFile, maxFile))

            val rows = computeActual("SELECT id, d FROM $table ORDER BY id")
                .materializedRows.map { it.getField(0) to it.getField(1) }
            assertThat(rows).containsExactly(1 to minDate, 2 to maxDate)

            assertScan("SELECT id FROM $table WHERE d = DATE '$minLiteral'", setOf(1), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE d = DATE '$maxLiteral'", setOf(2), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE d = DATE '2024-01-15'", emptySet(), expectedSplits = 0L)

            // Same Trino-added DuckDB boundary files must read identically in DuckDB.
            val duckRows = queryDuckdb("SELECT id, CAST(d AS VARCHAR) FROM ducklake_db.$table ORDER BY id") { rs ->
                rs.getInt(1) to rs.getString(2)
            }
            assertThat(duckRows).containsExactly(1 to "5877642-06-25 (BC)", 2 to "5881580-07-10")

            // Extreme Trino Int endpoints outside DuckDB's finite DATE range must fail pre-commit.
            for (badFile in listOf(trinoIntMinFile, trinoIntMaxFile)) {
                assertThatThrownBy { addHiveFiles(tableName, listOf(badFile)) }
                    .isInstanceOf(RuntimeException::class.java)
            }
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun collidingRawAndDecodedHiveKeysPreserveDistinctColumnsDuplicatesNullsEmptyAndFilters() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_colliding_keys")

        // Part A: Partitioned table with colliding raw/decoded columns "region" and "%72egion",
        // repeated identical raw keys (OUTERMOST precedence matching DuckDB), explicit NULL,
        // empty string, and initialDefault — verified on the SAME files in BOTH Trino and DuckDB.
        val dupFile = writeParquet(
            baseDir.resolve("part")
                .resolve("region=lit%20outer")
                .resolve("region=lit%20inner")
                .resolve("%72egion=enc%20outer")
                .resolve("%72egion=enc%20inner")
                .resolve("f2.parquet"),
            "SELECT 2 AS id",
        )
        val nullEmptyFile = writeParquet(
            baseDir.resolve("part")
                .resolve("region=__HIVE_DEFAULT_PARTITION__")
                .resolve("region=inner_ignored")
                .resolve("%72egion=")
                .resolve("%72egion=__HIVE_DEFAULT_PARTITION__")
                .resolve("f3.parquet"),
            "SELECT 3 AS id",
        )
        val emptyNullFile = writeParquet(
            baseDir.resolve("part")
                .resolve("region=")
                .resolve("region=__HIVE_DEFAULT_PARTITION__")
                .resolve("%72egion=__HIVE_DEFAULT_PARTITION__")
                .resolve("%72egion=inner_ignored")
                .resolve("f4.parquet"),
            "SELECT 4 AS id",
        )

        val partTableName = "rv16_collide_part"
        val partTable = "test_schema.$partTableName"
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

            addHiveFiles(partTableName, listOf(dupFile, nullEmptyFile, emptyNullFile))

            val expectedPartRows = listOf(
                Triple(1, "fallback", "fallback"),
                Triple(2, "lit outer", "enc outer"),
                Triple(3, null, ""),
                Triple(4, "", null),
            )
            val trinoRows = computeActual("SELECT id, \"region\", \"%72egion\" FROM $partTable ORDER BY id")
                .materializedRows.map { Triple(it.getField(0) as Int, it.getField(1) as String?, it.getField(2) as String?) }
            assertThat(trinoRows).containsExactlyElementsOf(expectedPartRows)

            // Equality, NULL, empty, and disjoint filter pruning controls (file 1 is pre-ALTER absent so retained).
            assertScan("SELECT id FROM $partTable WHERE \"region\" = 'lit outer'", setOf(2), expectedSplits = 2L)
            assertScan("SELECT id FROM $partTable WHERE \"region\" = 'lit inner'", emptySet(), expectedSplits = 1L)
            assertScan("SELECT id FROM $partTable WHERE \"%72egion\" = 'enc outer'", setOf(2), expectedSplits = 2L)
            assertScan("SELECT id FROM $partTable WHERE \"%72egion\" = 'enc inner'", emptySet(), expectedSplits = 1L)
            assertScan("SELECT id FROM $partTable WHERE \"region\" = 'enc outer'", emptySet(), expectedSplits = 1L)
            assertScan("SELECT id FROM $partTable WHERE \"%72egion\" = 'lit outer'", emptySet(), expectedSplits = 1L)
            assertScan("SELECT id FROM $partTable WHERE \"region\" IS NULL", setOf(3), expectedSplits = 2L)
            assertScan("SELECT id FROM $partTable WHERE \"%72egion\" = ''", setOf(3), expectedSplits = 2L)
            assertScan("SELECT id FROM $partTable WHERE \"region\" = ''", setOf(4), expectedSplits = 2L)
            assertScan("SELECT id FROM $partTable WHERE \"%72egion\" IS NULL", setOf(4), expectedSplits = 2L)

            // Cross-engine DuckDB verification on the EXACT SAME files (projection + filters).
            val duckPartRows = queryDuckdb("SELECT id, \"region\", \"%72egion\" FROM ducklake_db.$partTable ORDER BY id") { rs ->
                Triple(rs.getInt(1), rs.getString(2), rs.getString(3))
            }
            assertThat(duckPartRows).containsExactlyElementsOf(expectedPartRows)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$partTable WHERE \"region\" = 'lit outer'") { it.getInt(1) }).containsExactly(2)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$partTable WHERE \"%72egion\" = 'enc outer'") { it.getInt(1) }).containsExactly(2)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$partTable WHERE \"region\" IS NULL") { it.getInt(1) }).containsExactly(3)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$partTable WHERE \"%72egion\" = ''") { it.getInt(1) }).containsExactly(3)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$partTable WHERE \"region\" = ''") { it.getInt(1) }).containsExactly(4)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$partTable WHERE \"%72egion\" IS NULL") { it.getInt(1) }).containsExactly(4)
        }
        finally {
            tryDropTable(partTable)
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
                addHiveFiles(ambigTableName, listOf(ambigFile))
            }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                .hasMessageContaining("Ambiguous hive partition keys")
            assertThat(computeScalar("SELECT count(*) FROM \"$ambigTableName\$files\"")).isEqualTo(0L)
        }
        finally {
            tryDropTable(ambigTable)
        }

        // Part B: DuckDB-imported unpartitioned table with colliding "a b" vs "a%20b" columns and
        // repeated identical raw keys (OUTERMOST precedence verified in BOTH Trino and DuckDB).
        val spacePctDup = writeParquet(
            baseDir.resolve("unpart")
                .resolve("a b=space%20outer")
                .resolve("a b=space%20inner")
                .resolve("a%20b=pct%20outer")
                .resolve("a%20b=pct%20inner")
                .resolve("f2.parquet"),
            "SELECT 2 AS id",
        )
        val spaceNullPctEmpty = writeParquet(
            baseDir.resolve("unpart")
                .resolve("a b=__HIVE_DEFAULT_PARTITION__")
                .resolve("a b=inner_ignored")
                .resolve("a%20b=")
                .resolve("a%20b=inner_ignored")
                .resolve("f3.parquet"),
            "SELECT 3 AS id",
        )
        val spaceEmptyPctNull = writeParquet(
            baseDir.resolve("unpart")
                .resolve("a b=")
                .resolve("a b=__HIVE_DEFAULT_PARTITION__")
                .resolve("a%20b=__HIVE_DEFAULT_PARTITION__")
                .resolve("a%20b=")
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
                    for (path in listOf(spacePctDup, spaceNullPctEmpty, spaceEmptyPctNull)) {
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
                Triple(2, "space outer", "pct outer"),
                Triple(3, null, ""),
                Triple(4, "", null),
            )
            assertThat(computeActual("SELECT id FROM $unpartTable WHERE \"a b\" = 'space outer'").onlyColumnAsSet).containsExactly(2)
            assertThat(computeActual("SELECT id FROM $unpartTable WHERE \"a%20b\" = 'pct outer'").onlyColumnAsSet).containsExactly(2)
            assertThat(computeActual("SELECT id FROM $unpartTable WHERE \"a b\" = 'space inner'").rowCount).isEqualTo(0)
            assertThat(computeActual("SELECT id FROM $unpartTable WHERE \"a%20b\" = 'pct inner'").rowCount).isEqualTo(0)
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

    @Test
    fun floatingPointHiveLiteralsMatchActualDuckdbGrammarForRealAndDouble() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_float_grammar")
        val javaOnlyLiterals = listOf("1d", "1D", "1f", "1F", "1.5d", "1.5f", "0x1.0p0", "0X1.0P0", "0x1p1")

        // Confirm actual DuckDB rejects every Java-only floating literal for both DOUBLE and FLOAT.
        for (bad in javaOnlyLiterals) {
            for (sqlType in listOf("DOUBLE", "FLOAT")) {
                assertThat(duckdbAcceptsFloatCast(bad, sqlType))
                    .`as`("DuckDB CAST('%s' AS %s) must fail", bad, sqlType)
                    .isFalse()
            }
        }

        // Trino add_files must reject the same Java-only literals BEFORE commit (both REAL and DOUBLE).
        for ((suffix, trinoType) in listOf("dbl" to "DOUBLE", "real" to "REAL")) {
            val rejectName = "rv16_float_reject_$suffix"
            val rejectTable = "test_schema.$rejectName"
            computeActual("CREATE TABLE $rejectTable (p $trinoType, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                for ((idx, bad) in javaOnlyLiterals.withIndex()) {
                    val file = writeParquet(
                        baseDir.resolve("bad_${suffix}_$idx").resolve("p=$bad").resolve("bad.parquet"),
                        "SELECT $idx AS id",
                    )
                    assertTrinoExceptionThrownBy {
                        addHiveFiles(rejectName, listOf(file))
                    }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                        .hasMessageContaining("Invalid hive partition value")
                }
                assertThat(computeScalar("SELECT count(*) FROM \"$rejectName\$files\"")).isEqualTo(0L)
            }
            finally {
                tryDropTable(rejectTable)
            }
        }

        // Valid decimal, exponent, and supported nonfinite controls must succeed in Trino AND DuckDB on the SAME files.
        val validCases = listOf(
            1 to "-1.5",
            2 to ".5",
            3 to "5.",
            4 to "1e3",
            5 to "1E-3",
            6 to "inf",
            7 to "-inf",
            8 to "Infinity",
            9 to "-Infinity",
            10 to "nan",
            11 to "NaN",
        )
        for ((suffix, trinoType) in listOf("dbl" to "DOUBLE", "real" to "REAL")) {
            val validName = "rv16_float_valid_$suffix"
            val validTable = "test_schema.$validName"
            computeActual("CREATE TABLE $validTable (p $trinoType, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                val paths = validCases.map { (id, literal) ->
                    writeParquet(
                        baseDir.resolve("ok_${suffix}_$id").resolve("p=$literal").resolve("ok.parquet"),
                        "SELECT $id AS id",
                    )
                }
                addHiveFiles(validName, paths)

                val trinoById = computeActual("SELECT id, p FROM $validTable ORDER BY id")
                    .materializedRows.associate { (it.getField(0) as Int) to (it.getField(1) as Number).toDouble() }
                val duckById = queryDuckdb("SELECT id, p FROM ducklake_db.$validTable ORDER BY id") { rs ->
                    rs.getInt(1) to rs.getDouble(2)
                }.toMap()

                assertThat(trinoById.keys).containsExactlyElementsOf(validCases.map { it.first })
                assertThat(duckById.keys).containsExactlyElementsOf(validCases.map { it.first })
                for ((id, literal) in validCases) {
                    val trinoVal = trinoById.getValue(id)
                    val duckVal = duckById.getValue(id)
                    if (duckVal.isNaN()) {
                        assertThat(trinoVal).`as`("NaN for %s %s", trinoType, literal).isNaN()
                    }
                    else {
                        assertThat(trinoVal).`as`("value for %s %s", trinoType, literal).isEqualTo(duckVal)
                    }
                }
            }
            finally {
                tryDropTable(validTable)
            }
        }
    }

    private fun duckdbAcceptsFloatCast(literal: String, sqlType: String): Boolean =
        createDuckdbConnection().use { duckdb ->
            try {
                duckdb.prepareStatement("SELECT CAST(? AS $sqlType)").use { ps ->
                    ps.setString(1, literal)
                    ps.executeQuery().use { rs -> rs.next() }
                }
                true
            }
            catch (_: java.sql.SQLException) {
                false
            }
        }

    private fun addHiveFiles(tableName: String, paths: List<Path>) {
        val arrayLiteral = paths.joinToString(", ") { "'${it.toAbsolutePath()}'" }
        computeActual(
            "CALL ducklake.system.add_files(schema_name => 'test_schema', table_name => '$tableName', " +
                "files => ARRAY[$arrayLiteral], hive_partitioning => true)",
        )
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
