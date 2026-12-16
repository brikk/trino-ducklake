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
import java.math.BigDecimal
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.sql.SQLException

/**
 * Cross-engine regressions pinning ASCII lexical grammar parity with DuckDB 2.0.1 for signed
 * integer widths (`TINYINT`/`SMALLINT`/`INTEGER`/`BIGINT`) and short/long `DECIMAL` Hive
 * partitions:
 *  - Unicode digits (fullwidth `４２` on `INTEGER`, Arabic-Indic `٤٢.٥` and fullwidth `４２.５` on
 *    short/long `DECIMAL`) are rejected by actual DuckDB AND rejected atomically by Trino
 *    `add_files` in single and mixed valid+invalid batches (INVALID_PROCEDURE_ARGUMENT, 0 files,
 *    unchanged snapshot_id, no partial registration).
 *  - Ordinary base-10 values round-trip through both engines with split pruning.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeHiveAsciiNumericGrammarCrossEngine : AbstractDucklakeCrossEngineTest() {

    override fun isolatedCatalogName(): String = "hive_ascii_numeric_grammar"

    @Test
    fun unicodeDigitsRejectedAtomicallyForSignedIntegersAndShortLongDecimals() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_unicode_digits")

        data class UnicodeRejectSpec(
            val tag: String,
            val trinoType: String,
            val duckdbType: String,
            val validRaw: String,
            val invalidUnicodeRaws: List<String>,
        )

        val specs = listOf(
            UnicodeRejectSpec("i8", "TINYINT", "TINYINT", "42", listOf("４２", "٤٢")),
            UnicodeRejectSpec("i16", "SMALLINT", "SMALLINT", "42", listOf("４２", "٤٢")),
            UnicodeRejectSpec("i32", "INTEGER", "INTEGER", "42", listOf("４２", "٤٢", "+４２")),
            UnicodeRejectSpec("i64", "BIGINT", "BIGINT", "42", listOf("４２", "٤٢")),
            UnicodeRejectSpec("dec10", "DECIMAL(10, 2)", "DECIMAL(10, 2)", "42.50", listOf("٤٢.٥", "４２.５", "４２")),
            UnicodeRejectSpec("dec30", "DECIMAL(30, 2)", "DECIMAL(30, 2)", "42.50", listOf("٤٢.٥", "４２.５", "٤٢")),
        )

        for (spec in specs) {
            val dir = baseDir.resolve(spec.tag)
            val validFile = writeParquet(dir.resolve("ok").resolve("p=${spec.validRaw}").resolve("ok.parquet"), "SELECT 1 AS id")
            val tableName = "rv16_uni_${spec.tag}"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (p ${spec.trinoType}, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                val snapshotBefore = currentSnapshotId()
                for ((idx, bad) in spec.invalidUnicodeRaws.withIndex()) {
                    val badFile = writeParquet(dir.resolve("bad_$idx").resolve("p=$bad").resolve("bad.parquet"), "SELECT ${idx + 2} AS id")

                    // Confirm actual DuckDB rejects the exact same file.
                    assertThatThrownBy {
                        queryDuckdb(
                            "SELECT p FROM read_parquet('${badFile.toAbsolutePath()}', " +
                                "hive_partitioning=true, hive_types={'p': '${spec.duckdbType}'})",
                        ) { it.getObject(1) }
                    }.`as`("DuckDB must reject %s '%s'", spec.duckdbType, bad)
                        .isInstanceOf(SQLException::class.java)

                    // Single-file refusal.
                    assertTrinoExceptionThrownBy {
                        addHiveFiles(tableName, listOf(badFile))
                    }.`as`("Trino add_files must reject %s '%s'", spec.trinoType, bad)
                        .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                        .hasMessageContaining("Invalid hive partition value")

                    // Mixed batch atomicity (both orders): valid + invalid AND invalid + valid.
                    for (batch in listOf(listOf(validFile, badFile), listOf(badFile, validFile))) {
                        assertTrinoExceptionThrownBy {
                            addHiveFiles(tableName, batch)
                        }.`as`("Mixed batch must fail atomically for %s '%s'", spec.trinoType, bad)
                            .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                            .hasMessageContaining("Invalid hive partition value")
                    }
                }
                assertThat(computeScalar("SELECT count(*) FROM \"$tableName\$files\"")).isEqualTo(0L)
                assertThat(currentSnapshotId()).isEqualTo(snapshotBefore)
                assertThat(computeScalar("SELECT count(*) FROM $table")).isEqualTo(0L)
            }
            finally {
                tryDropTable(table)
            }
        }
    }

    @Test
    fun standardIntegerAndDecimalFormsMatchDuckdbOnSameFiles() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_valid_ascii_numeric")

        val intCases = listOf(
            1 to ("+42" to 42),
            2 to ("-42" to -42),
            3 to ("0042" to 42),
            4 to ("1000" to 1000),
            5 to ("-1000" to -1000),
            6 to ("%207%20" to 7),
        )
        val intFiles = intCases.map { (id, pair) ->
            writeParquet(baseDir.resolve("int_$id").resolve("p=${pair.first}").resolve("ok.parquet"), "SELECT $id AS id")
        }
        val expectedIntRows = intCases.map { (id, pair) -> id to pair.second }
        for ((regTag, useDuckdb) in listOf("trino" to false, "duckdb" to true)) {
            val tableName = "rv16_ascii_int_$regTag"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (p INTEGER, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                if (useDuckdb) addDuckdbHiveFiles(tableName, intFiles) else addHiveFiles(tableName, intFiles)
                val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as Int) }
                val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") {
                    it.getInt(1) to it.getInt(2)
                }
                assertThat(trinoRows).containsExactlyElementsOf(expectedIntRows)
                assertThat(duckRows).containsExactlyElementsOf(expectedIntRows)
                assertScan("SELECT id FROM $table WHERE p = 1000", expectedIds = setOf(4), expectedSplits = 1L)
                assertScan("SELECT id FROM $table WHERE p = 42", expectedIds = setOf(1, 3), expectedSplits = 2L)
            }
            finally {
                tryDropTable(table)
            }
        }

        val shortDecCases = listOf(
            1 to ("+12.50" to "12.50"),
            2 to ("-12.50" to "-12.50"),
            3 to (".5" to "0.50"),
            4 to ("5." to "5.00"),
            5 to ("1000.50" to "1000.50"),
            6 to ("1000.05" to "1000.05"),
            7 to ("1.25" to "1.25"),
            8 to ("012.50" to "12.50"),
            9 to ("125.00" to "125.00"),
            10 to ("%203.5%20" to "3.50"),
        )
        val shortDecFiles = shortDecCases.map { (id, pair) ->
            writeParquet(baseDir.resolve("sdec_$id").resolve("p=${pair.first}").resolve("ok.parquet"), "SELECT $id AS id")
        }
        val expectedShortDecRows = shortDecCases.map { (id, pair) -> id to pair.second }
        for ((regTag, useDuckdb) in listOf("trino" to false, "duckdb" to true)) {
            val tableName = "rv16_ascii_sdec_$regTag"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (p DECIMAL(10, 2), id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                if (useDuckdb) addDuckdbHiveFiles(tableName, shortDecFiles) else addHiveFiles(tableName, shortDecFiles)
                val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to formatDec(it.getField(1)) }
                val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") {
                    it.getInt(1) to formatDec(it.getBigDecimal(2))
                }
                assertThat(trinoRows).containsExactlyElementsOf(expectedShortDecRows)
                assertThat(duckRows).containsExactlyElementsOf(expectedShortDecRows)
                assertScan("SELECT id FROM $table WHERE p = DECIMAL '12.50'", expectedIds = setOf(1, 8), expectedSplits = 2L)
                assertScan("SELECT id FROM $table WHERE p = DECIMAL '1000.05'", expectedIds = setOf(6), expectedSplits = 1L)
            }
            finally {
                tryDropTable(table)
            }
        }

        val longDecCases = listOf(
            1 to ("1000000000000" to "1000000000000.00"),
            2 to ("1000000000000.05" to "1000000000000.05"),
            3 to ("-1234567890123456789012345678.99" to "-1234567890123456789012345678.99"),
        )
        val longDecFiles = longDecCases.map { (id, pair) ->
            writeParquet(baseDir.resolve("ldec_$id").resolve("p=${pair.first}").resolve("ok.parquet"), "SELECT $id AS id")
        }
        val expectedLongDecRows = longDecCases.map { (id, pair) -> id to pair.second }
        for ((regTag, useDuckdb) in listOf("trino" to false, "duckdb" to true)) {
            val tableName = "rv16_ascii_ldec_$regTag"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (p DECIMAL(30, 2), id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                if (useDuckdb) addDuckdbHiveFiles(tableName, longDecFiles) else addHiveFiles(tableName, longDecFiles)
                val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to formatDec(it.getField(1)) }
                val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") {
                    it.getInt(1) to formatDec(it.getBigDecimal(2))
                }
                assertThat(trinoRows).containsExactlyElementsOf(expectedLongDecRows)
                assertThat(duckRows).containsExactlyElementsOf(expectedLongDecRows)
                assertScan(
                    "SELECT id FROM $table WHERE p = DECIMAL '1000000000000.00'",
                    expectedIds = setOf(1),
                    expectedSplits = 1L,
                )
            }
            finally {
                tryDropTable(table)
            }
        }
    }

    @Test
    fun unsupportedNumericFormsRefuseTheEntireBatch() {
        val dir = getIsolatedCatalog().dataDir.parent.resolve("nonstandard_numbers")
        val validFile = writeParquet(dir.resolve("p=42/ok.parquet"), "SELECT 1 AS id")
        for ((tag, type) in listOf("int" to "INTEGER", "short" to "DECIMAL(10, 2)", "long" to "DECIMAL(30, 2)")) {
            val cases = listOf("1_000", "1e2", "0x10", "0b11") + if (type == "INTEGER") listOf("1.5") else listOf("99999999999999999999999999999.995")
            verifyAtomicRejections(dir.resolve(tag), tag, type, validFile, cases)
        }
    }

    private fun verifyAtomicRejections(
        dir: Path,
        tag: String,
        trinoType: String,
        validFile: Path,
        invalidCases: List<String>,
    ) {
        val tableName = "rv16_sem_rej_$tag"
        val table = "test_schema.$tableName"
        computeActual("CREATE TABLE $table (p $trinoType, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            val snapshotBefore = currentSnapshotId()
            for ((idx, bad) in invalidCases.withIndex()) {
                val badFile = writeParquet(dir.resolve("bad_$idx").resolve("p=$bad").resolve("bad.parquet"), "SELECT ${idx + 100} AS id")
                assertTrinoExceptionThrownBy {
                    addHiveFiles(tableName, listOf(badFile))
                }.`as`("Trino add_files must reject %s '%s'", trinoType, bad)
                    .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                    .hasMessageContaining("Invalid hive partition value")
                for (batch in listOf(listOf(validFile, badFile), listOf(badFile, validFile))) {
                    assertTrinoExceptionThrownBy {
                        addHiveFiles(tableName, batch)
                    }.`as`("Mixed batch must fail atomically for %s '%s'", trinoType, bad)
                        .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                        .hasMessageContaining("Invalid hive partition value")
                }
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$tableName\$files\"")).isEqualTo(0L)
            assertThat(currentSnapshotId()).isEqualTo(snapshotBefore)
            assertThat(computeScalar("SELECT count(*) FROM $table")).isEqualTo(0L)
        }
        finally {
            tryDropTable(table)
        }
    }

    private fun formatDec(value: Any?): String = (value as BigDecimal).toPlainString()

    private fun currentSnapshotId(): Long {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery("SELECT MAX(snapshot_id) FROM ducklake_snapshot").use { rs ->
                    assertThat(rs.next()).isTrue()
                    return rs.getLong(1)
                }
            }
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
