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
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.sql.SQLException

/**
 * Cross-engine regressions pinning two DuckDB compatibility boundaries on the SAME Parquet files:
 *  1. Malformed Hive directory segments containing unescaped extra `=` (e.g. `p=a=b`, `p==`) are
 *     skipped BEFORE precedence and raw-key claiming, while percent-encoded `p=a%3Db` remains a
 *     valid `'a=b'` value and NULL/empty inner segments remain intact.
 *  2. REAL/DOUBLE Hive partition literals follow DuckDB's float grammar including valid digit-group
 *     underscores (`1_000.0`, `1e1_2`) and C99 NaN payloads (`nan(foo)`, `nan()`), while rejecting
 *     invalid underscore placements, invalid NaN/Inf payloads, and Java-only forms (`1d`, `0x1.0p0`),
 *     for both Trino-registered and DuckDB-registered tables.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeHiveMalformedAndFloatCrossEngine : AbstractDucklakeCrossEngineTest() {

    override fun isolatedCatalogName(): String = "hive_malformed_float_cross_engine"

    @Test
    fun malformedHiveSegmentsSkippedBeforePrecedenceAndClaimsInBothEngines() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_malformed_hive")
        val fMalformedOuter = writeParquet(
            baseDir.resolve("c1").resolve("p=a=b").resolve("p=inner").resolve("f1.parquet"),
            "SELECT 1 AS id",
        )
        val fMalformedInner = writeParquet(
            baseDir.resolve("c2").resolve("p=outer").resolve("p=a=b").resolve("f2.parquet"),
            "SELECT 2 AS id",
        )
        val fEncodedEquals = writeParquet(
            baseDir.resolve("c3").resolve("p=a%3Db").resolve("f3.parquet"),
            "SELECT 3 AS id",
        )
        val fMalformedThenEncoded = writeParquet(
            baseDir.resolve("c4").resolve("p=a=b").resolve("p=a%3Db").resolve("f4.parquet"),
            "SELECT 4 AS id",
        )
        val fMalformedThenNull = writeParquet(
            baseDir.resolve("c5").resolve("p=a=b").resolve("p=__HIVE_DEFAULT_PARTITION__").resolve("f5.parquet"),
            "SELECT 5 AS id",
        )
        val fMalformedThenEmpty = writeParquet(
            baseDir.resolve("c6").resolve("p=a=b").resolve("p=").resolve("f6.parquet"),
            "SELECT 6 AS id",
        )
        val fDoubleEqualsThenValid = writeParquet(
            baseDir.resolve("c7").resolve("p==").resolve("p=after_double_eq").resolve("f7.parquet"),
            "SELECT 7 AS id",
        )
        val sameFiles = listOf(
            fMalformedOuter,
            fMalformedInner,
            fEncodedEquals,
            fMalformedThenEncoded,
            fMalformedThenNull,
            fMalformedThenEmpty,
            fDoubleEqualsThenValid,
        )
        val expectedRows = listOf(
            1 to "inner",
            2 to "outer",
            3 to "a=b",
            4 to "a=b",
            5 to null,
            6 to "",
            7 to "after_double_eq",
        )

        // 1. Trino-registered partitioned table: both Trino and DuckDB read the exact same files identically.
        val trinoName = "rv16_malformed_trino_reg"
        val trinoTable = "test_schema.$trinoName"
        computeActual("CREATE TABLE $trinoTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addHiveFiles(trinoName, sameFiles)
            assertSameMalformedHiveResults(trinoTable, expectedRows)
        }
        finally {
            tryDropTable(trinoTable)
        }

        // 2. DuckDB-registered table on the exact same files: both Trino and DuckDB agree identically.
        val duckName = "rv16_malformed_duckdb_reg"
        val duckTable = "test_schema.$duckName"
        computeActual("CREATE TABLE $duckTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addDuckdbHiveFiles(duckName, sameFiles)
            assertSameMalformedHiveResults(duckTable, expectedRows)
        }
        finally {
            tryDropTable(duckTable)
        }

        // 3. Malformed outer p=a=b must NOT claim raw key "p" before decoded fallback to %70=decoded.
        val fNoSteal = writeParquet(
            baseDir.resolve("c8").resolve("p=a=b").resolve("%70=decoded").resolve("f8.parquet"),
            "SELECT 8 AS id",
        )
        val noStealName = "rv16_malformed_no_claim"
        val noStealTable = "test_schema.$noStealName"
        computeActual("CREATE TABLE $noStealTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addHiveFiles(noStealName, listOf(fNoSteal))
            val trinoRow = computeActual("SELECT id, p FROM $noStealTable")
                .materializedRows.single().let { (it.getField(0) as Int) to (it.getField(1) as String?) }
            assertThat(trinoRow).isEqualTo(8 to "decoded")
            assertThat(computeActual("SELECT id FROM $noStealTable WHERE p = 'decoded'").onlyColumnAsSet)
                .containsExactly(8)
        }
        finally {
            tryDropTable(noStealTable)
        }
    }

    @Test
    fun duckdbAcceptedFloatLiteralsAndControlsRoundTripFromBothEngines() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_float_duckdb_grammar")
        val validCases = listOf(
            1 to "1_000.0",
            2 to "1_000",
            3 to "1_000.0_1",
            4 to ".5_0",
            5 to "5_0.",
            6 to "1e1_2",
            7 to "1e+1_2",
            8 to "1e-1_2",
            9 to "1_2.3_4e-2",
            10 to "nan(foo)",
            11 to "nan()",
            12 to "nan(foo_bar_123)",
            13 to "+nan(foo)",
            14 to "-nan(foo)",
            15 to "NAN(FOO)",
            16 to "-1.5",
            17 to "inf",
            18 to "-inf",
            19 to "Infinity",
            20 to "-Infinity",
            21 to "nan",
        )
        val invalidControls = listOf(
            "1__000", "_1", "1_", "1_.0", "1._0",
            "1e_2", "1e2_", "1e+_2", "1_e2",
            "nan(a-b)", "nan(a b)", "nan(", "inf(foo)",
            "1d", "1D", "1f", "1F", "1.5d", "1.5f",
            "0x1.0p0", "0X1.0P0", "0x1p1",
        )

        // Confirm actual DuckDB CAST matches every valid and invalid control for BOTH DOUBLE and FLOAT.
        for ((_, good) in validCases) {
            for (sqlType in listOf("DOUBLE", "FLOAT")) {
                assertThat(duckdbAcceptsFloatCast(good, sqlType))
                    .`as`("DuckDB CAST('%s' AS %s) must succeed", good, sqlType)
                    .isTrue()
            }
        }
        for (bad in invalidControls) {
            for (sqlType in listOf("DOUBLE", "FLOAT")) {
                assertThat(duckdbAcceptsFloatCast(bad, sqlType))
                    .`as`("DuckDB CAST('%s' AS %s) must fail", bad, sqlType)
                    .isFalse()
            }
        }

        for ((suffix, trinoType) in listOf("dbl" to "DOUBLE", "real" to "REAL")) {
            val validFiles = validCases.map { (id, literal) ->
                writeParquet(
                    baseDir.resolve("ok_${suffix}_$id").resolve("p=$literal").resolve("ok.parquet"),
                    "SELECT $id AS id",
                )
            }

            // 1. Trino-registered: reject invalid controls before commit; accept valid controls and match DuckDB.
            val rejectName = "rv16_flt2_reject_$suffix"
            val rejectTable = "test_schema.$rejectName"
            computeActual("CREATE TABLE $rejectTable (p $trinoType, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                for ((idx, bad) in invalidControls.withIndex()) {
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

            val trinoValidName = "rv16_flt2_trino_$suffix"
            val trinoValidTable = "test_schema.$trinoValidName"
            computeActual("CREATE TABLE $trinoValidTable (p $trinoType, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                addHiveFiles(trinoValidName, validFiles)
                assertFloatTableMatchesDuckdb(trinoValidTable, trinoType, validCases)
            }
            finally {
                tryDropTable(trinoValidTable)
            }

            // 2. DuckDB-registered on the EXACT SAME files: both Trino and DuckDB read identically.
            val duckValidName = "rv16_flt2_duckdb_$suffix"
            val duckValidTable = "test_schema.$duckValidName"
            computeActual("CREATE TABLE $duckValidTable (p $trinoType, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                addDuckdbHiveFiles(duckValidName, validFiles)
                assertFloatTableMatchesDuckdb(duckValidTable, trinoType, validCases)
            }
            finally {
                tryDropTable(duckValidTable)
            }
        }
    }

    @Test
    fun legacyMalformedOnlyHiveUpgradeFailsLoudlyWhileNonHiveFallbackSucceeds() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_legacy_malformed_upgrade")
        val validSeed = writeParquet(
            baseDir.resolve("seed").resolve("p=seed_ok").resolve("seed.parquet"),
            "SELECT 1 AS id",
        )
        val malformedOnly = writeParquet(
            baseDir.resolve("legacy_malformed").resolve("p=a=b").resolve("legacy.parquet"),
            "SELECT 1 AS id",
        )

        val legacyName = "rv16_legacy_malformed_only"
        val legacyTable = "test_schema.$legacyName"
        computeActual("CREATE TABLE $legacyTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addHiveFiles(legacyName, listOf(validSeed))
            // Simulate pre-RV-16 legacy import: Hive is_partition mapping for 'p', raw catalog
            // partition_value = 'a=b', and data-file path containing ONLY malformed p=a=b.
            rewriteSingleFilePathAndPartitionValue(legacyName, malformedOnly.toAbsolutePath().toString(), "a=b")

            // Both DuckDB and Trino MUST fail loudly (never project 'a=b' from catalog or default/NULL).
            assertThatThrownBy {
                queryDuckdb("SELECT id, p FROM ducklake_db.$legacyTable") { it.getInt(1) to it.getString(2) }
            }.isInstanceOf(SQLException::class.java)
            assertThatThrownBy { computeActual("SELECT id, p FROM $legacyTable") }
                .hasMessageContaining("Hive partition")
            assertThatThrownBy { computeActual("SELECT p FROM $legacyTable") }
                .hasMessageContaining("Hive partition")
            assertThatThrownBy { computeActual("SELECT id FROM $legacyTable WHERE p = 'a=b'") }
                .hasMessageContaining("Hive partition")
        }
        finally {
            tryDropTable(legacyTable)
        }

        // Control: non-Hive natively partitioned file with value 'a=b' plus an evolved column
        // with initialDefault continues to use catalog partition values and initialDefault cleanly.
        val controlName = "rv16_non_hive_fallback_ctrl"
        val controlTable = "test_schema.$controlName"
        computeActual("CREATE TABLE $controlTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            computeActual("INSERT INTO $controlTable VALUES ('a=b', 10)")
            createDuckdbConnection().use { duckdb ->
                duckdb.createStatement().use { stmt ->
                    stmt.execute("ALTER TABLE ducklake_db.$controlTable ADD COLUMN extra VARCHAR DEFAULT 'non_hive_default'")
                }
            }
            val trinoRows = computeActual("SELECT id, p, extra FROM $controlTable")
                .materializedRows.map { Triple(it.getField(0) as Int, it.getField(1) as String?, it.getField(2) as String?) }
            val duckRows = queryDuckdb("SELECT id, p, extra FROM ducklake_db.$controlTable") { rs ->
                Triple(rs.getInt(1), rs.getString(2), rs.getString(3))
            }
            assertThat(trinoRows).containsExactly(Triple(10, "a=b", "non_hive_default"))
            assertThat(duckRows).containsExactlyElementsOf(trinoRows)
            assertThat(computeActual("SELECT id FROM $controlTable WHERE p = 'a=b'").onlyColumnAsSet).containsExactly(10)
        }
        finally {
            tryDropTable(controlTable)
        }
    }

    @Test
    fun percentDecodingEnforcesAsciiHexAndStrictUtf8InBothEngines() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_strict_pct_utf8")
        val validCases = listOf(
            1 to ("%４１" to "%４１"),
            2 to ("%Ａ１" to "%Ａ１"),
            3 to ("a%４１b" to "a%４１b"),
            4 to ("%C3%A9" to "é"),
            5 to ("%F0%9F%8C%8D" to "🌍"),
            6 to ("%41" to "A"),
            7 to ("🌍%20%C3%A9" to "🌍 é"),
        )
        val validFiles = validCases.map { (id, pair) ->
            writeParquet(
                baseDir.resolve("ok_$id").resolve("p=${pair.first}").resolve("ok.parquet"),
                "SELECT $id AS id",
            )
        }
        val expectedRows = validCases.map { (id, pair) -> id to pair.second }

        // 1. Fullwidth literal parity and valid multibyte escapes: same files in Trino AND DuckDB.
        val trinoParityName = "rv16_pct_parity_trino"
        val trinoParityTable = "test_schema.$trinoParityName"
        computeActual("CREATE TABLE $trinoParityTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addHiveFiles(trinoParityName, validFiles)
            assertPercentParityRows(trinoParityTable, expectedRows)
        }
        finally {
            tryDropTable(trinoParityTable)
        }

        val duckParityName = "rv16_pct_parity_duckdb"
        val duckParityTable = "test_schema.$duckParityName"
        computeActual("CREATE TABLE $duckParityTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addDuckdbHiveFiles(duckParityName, validFiles)
            assertPercentParityRows(duckParityTable, expectedRows)
        }
        finally {
            tryDropTable(duckParityTable)
        }

        // 2. Invalid UTF-8 percent-escapes (%FF, overlong, surrogate, truncated): refused by DuckDB AND
        //    refused by Trino add_files BEFORE commit (0 files added).
        val invalidUtf8Segments = listOf("%FF", "%C0%AF", "%ED%A0%80", "%C3", "%80")
        val rejectName = "rv16_pct_invalid_utf8_reject"
        val rejectTable = "test_schema.$rejectName"
        computeActual("CREATE TABLE $rejectTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            for ((idx, bad) in invalidUtf8Segments.withIndex()) {
                val badFile = writeParquet(
                    baseDir.resolve("bad_utf8_$idx").resolve("p=$bad").resolve("bad.parquet"),
                    "SELECT $idx AS id",
                )
                // Confirm actual DuckDB rejects the same file.
                assertThatThrownBy {
                    queryDuckdb(
                        "SELECT p FROM read_parquet('${badFile.toAbsolutePath()}', hive_partitioning=true, hive_types={'p': 'VARCHAR'})",
                    ) { it.getString(1) }
                }.isInstanceOf(SQLException::class.java)

                // Confirm Trino add_files rejects before commit.
                assertTrinoExceptionThrownBy {
                    addHiveFiles(rejectName, listOf(badFile))
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                    .hasMessageContaining("Invalid hive partition value")
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$rejectName\$files\"")).isEqualTo(0L)
        }
        finally {
            tryDropTable(rejectTable)
        }

        // 3. Legacy scan failure: pre-existing catalog row pointing to p=%FF with Hive mapping must
        //    fail loudly in both Trino and DuckDB (never substitute U+FFFD or catalog raw '%FF').
        val legacyUtf8Name = "rv16_legacy_invalid_utf8"
        val legacyUtf8Table = "test_schema.$legacyUtf8Name"
        val seedFile = writeParquet(
            baseDir.resolve("legacy_seed").resolve("p=ok").resolve("seed.parquet"),
            "SELECT 99 AS id",
        )
        val legacyBadFile = writeParquet(
            baseDir.resolve("legacy_bad_utf8").resolve("p=%FF").resolve("legacy_bad.parquet"),
            "SELECT 99 AS id",
        )
        computeActual("CREATE TABLE $legacyUtf8Table (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addHiveFiles(legacyUtf8Name, listOf(seedFile))
            rewriteSingleFilePathAndPartitionValue(legacyUtf8Name, legacyBadFile.toAbsolutePath().toString(), "%FF")

            assertThatThrownBy {
                queryDuckdb("SELECT id, p FROM ducklake_db.$legacyUtf8Table") { it.getInt(1) to it.getString(2) }
            }.isInstanceOf(SQLException::class.java)
            assertThatThrownBy { computeActual("SELECT id, p FROM $legacyUtf8Table") }
                .hasMessageContaining("Invalid UTF-8")
            assertThatThrownBy { computeActual("SELECT id FROM $legacyUtf8Table WHERE p = '%FF'") }
                .hasMessageContaining("Invalid UTF-8")
        }
        finally {
            tryDropTable(legacyUtf8Table)
        }
    }

    private fun assertPercentParityRows(table: String, expectedRows: List<Pair<Int, String>>) {
        val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
            .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as String) }
        val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") { rs ->
            rs.getInt(1) to rs.getString(2)
        }
        assertThat(trinoRows).containsExactlyElementsOf(expectedRows)
        assertThat(duckRows).containsExactlyElementsOf(expectedRows)

        assertThat(computeActual("SELECT id FROM $table WHERE p = '%４１'").onlyColumnAsSet).containsExactly(1)
        assertThat(computeActual("SELECT id FROM $table WHERE p = 'A'").onlyColumnAsSet).containsExactly(6)
        assertThat(computeActual("SELECT id FROM $table WHERE p = '🌍'").onlyColumnAsSet).containsExactly(5)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = '%４１'") { it.getInt(1) })
            .containsExactly(1)
    }

    private fun rewriteSingleFilePathAndPartitionValue(tableName: String, newPath: String, newPartitionValue: String?) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.prepareStatement(
                "UPDATE ducklake_data_file SET path = ?, path_is_relative = false " +
                    "WHERE end_snapshot IS NULL AND table_id = (" +
                    "SELECT table_id FROM ducklake_table WHERE table_name = ? AND end_snapshot IS NULL)",
            ).use { stmt ->
                stmt.setString(1, newPath)
                stmt.setString(2, tableName)
                assertThat(stmt.executeUpdate()).isEqualTo(1)
            }
            conn.prepareStatement(
                "UPDATE ducklake_file_partition_value SET partition_value = ? " +
                    "WHERE partition_key_index = 0 AND data_file_id = (" +
                    "SELECT df.data_file_id FROM ducklake_data_file df " +
                    "JOIN ducklake_table t ON t.table_id = df.table_id " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL)",
            ).use { stmt ->
                stmt.setString(1, newPartitionValue)
                stmt.setString(2, tableName)
                assertThat(stmt.executeUpdate()).isEqualTo(1)
            }
        }
    }

    private fun assertSameMalformedHiveResults(table: String, expectedRows: List<Pair<Int, String?>>) {
        val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
            .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as String?) }
        val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") { rs ->
            rs.getInt(1) to rs.getString(2)
        }
        assertThat(trinoRows).containsExactlyElementsOf(expectedRows)
        assertThat(duckRows).containsExactlyElementsOf(expectedRows)

        assertThat(computeActual("SELECT id FROM $table WHERE p = 'inner'").onlyColumnAsSet).containsExactly(1)
        assertThat(computeActual("SELECT id FROM $table WHERE p = 'outer'").onlyColumnAsSet).containsExactly(2)
        assertThat(computeActual("SELECT id FROM $table WHERE p = 'a=b'").onlyColumnAsSet).containsExactlyInAnyOrder(3, 4)
        assertThat(computeActual("SELECT id FROM $table WHERE p IS NULL").onlyColumnAsSet).containsExactly(5)
        assertThat(computeActual("SELECT id FROM $table WHERE p = ''").onlyColumnAsSet).containsExactly(6)
        assertThat(computeActual("SELECT id FROM $table WHERE p = 'after_double_eq'").onlyColumnAsSet).containsExactly(7)
        assertThat(computeActual("SELECT id FROM $table WHERE p = 'a'").rowCount).isEqualTo(0)

        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = 'a=b' ORDER BY id") { it.getInt(1) })
            .containsExactly(3, 4)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p IS NULL") { it.getInt(1) })
            .containsExactly(5)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = ''") { it.getInt(1) })
            .containsExactly(6)
    }

    private fun assertFloatTableMatchesDuckdb(table: String, trinoType: String, validCases: List<Pair<Int, String>>) {
        val trinoById = computeActual("SELECT id, p FROM $table ORDER BY id")
            .materializedRows.associate { (it.getField(0) as Int) to (it.getField(1) as Number).toDouble() }
        val duckById = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") { rs ->
            rs.getInt(1) to rs.getDouble(2)
        }.toMap()

        assertThat(trinoById.keys).containsExactlyElementsOf(validCases.map { it.first })
        assertThat(duckById.keys).containsExactlyElementsOf(validCases.map { it.first })
        for ((id, literal) in validCases) {
            val trinoVal = trinoById.getValue(id)
            val duckVal = duckById.getValue(id)
            if (duckVal.isNaN()) {
                assertThat(trinoVal).`as`("NaN for %s %s in %s", trinoType, literal, table).isNaN()
            }
            else {
                assertThat(trinoVal).`as`("value for %s %s in %s", trinoType, literal, table).isEqualTo(duckVal)
            }
        }

        // Verify filter/pruning agreement on underscore decimals and NaN payloads.
        assertThat(computeActual("SELECT id FROM $table WHERE p = CAST(1000.0 AS $trinoType)").onlyColumnAsSet)
            .containsExactlyInAnyOrder(1, 2)
        assertThat(computeActual("SELECT id FROM $table WHERE p = CAST(1e12 AS $trinoType)").onlyColumnAsSet)
            .containsExactlyInAnyOrder(6, 7)
        assertThat(computeActual("SELECT id FROM $table WHERE is_nan(p)").onlyColumnAsSet)
            .containsExactlyInAnyOrder(10, 11, 12, 13, 14, 15, 21)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE isnan(p) ORDER BY id") { it.getInt(1) })
            .containsExactly(10, 11, 12, 13, 14, 15, 21)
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
            catch (_: SQLException) {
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

    private fun addDuckdbHiveFiles(tableName: String, paths: List<Path>) {
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                for (path in paths) {
                    stmt.execute(
                        "CALL ducklake_add_data_files('ducklake_db', '$tableName', '${path.toAbsolutePath()}', " +
                            "schema => 'test_schema', hive_partitioning => true)",
                    )
                }
            }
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
}
