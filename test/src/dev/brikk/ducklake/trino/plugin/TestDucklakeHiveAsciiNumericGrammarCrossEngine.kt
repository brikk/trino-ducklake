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
 *  - Valid DuckDB-accepted ASCII signed forms, digit underscores, and decimal/exponent forms
 *    round-trip identically across Trino and DuckDB on the exact same files with split pruning.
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
    fun validAsciiSignedIntegerAndDecimalUnderscoreExponentFormsMatchDuckdbOnSameFiles() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_valid_ascii_numeric")

        // 1. INTEGER: signed +/-, leading zeros, digit underscores, and ASCII space padding.
        val intCases = listOf(
            1 to ("+42" to 42),
            2 to ("-42" to -42),
            3 to ("0042" to 42),
            4 to ("1_000" to 1000),
            5 to ("-1_000" to -1000),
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

        // 2. Short DECIMAL(10, 2): signed +/-, leading/trailing dot, underscores, scientific exponent, ASCII space.
        val shortDecCases = listOf(
            1 to ("+12.50" to "12.50"),
            2 to ("-12.50" to "-12.50"),
            3 to (".5" to "0.50"),
            4 to ("5." to "5.00"),
            5 to ("1_000.50" to "1000.50"),
            6 to ("1_000.0_5" to "1000.05"),
            7 to ("125e-2" to "1.25"),
            8 to ("125_0e-2" to "12.50"),
            9 to ("1.25E+2" to "125.00"),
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

        // 3. Long DECIMAL(30, 2): underscores, scientific exponent with underscore, and wide 30-digit value.
        val longDecCases = listOf(
            1 to ("1e1_2" to "1000000000000.00"),
            2 to ("1_000_000_000_000.0_5" to "1000000000000.05"),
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
    fun duckdbValueSemanticsForDecimalAndIntegerExponentsRoundingAndBoundsMatchBothEngines() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_duckdb_numeric_semantics")

        // 1. DECIMAL(10, 2): Sol's (a) 0.0000000000000000001e1_9 -> 0.00, (b) 9_999_999_999e-2 rejected,
        //    plus rounding ties (+/- half away from zero), exponents, and bounds on both engines.
        val dec10Valid = listOf(
            1 to ("0.0000000000000000001e1_9" to "0.00"),
            2 to ("0.000000000000000001e1_8" to "1.00"),
            3 to ("1.234" to "1.23"),
            4 to ("1.235" to "1.24"),
            5 to ("1.225" to "1.23"),
            6 to ("-1.235" to "-1.24"),
            7 to ("-1.225" to "-1.23"),
            8 to ("1.235e0" to "1.24"),
            9 to ("1.25e-1" to "0.13"),
            10 to ("-1.25e-1" to "-0.13"),
            11 to ("0.05e-1" to "0.01"),
            12 to ("0.05e-2" to "0.00"),
            13 to ("99999999.994" to "99999999.99"),
            14 to ("9.999999999e7" to "99999999.99"),
        )
        verifyDecimalMatrix(
            baseDir = baseDir.resolve("dec10"),
            tag = "d10",
            trinoType = "DECIMAL(10, 2)",
            validCases = dec10Valid,
            invalidCases = listOf(
                "9_999_999_999e-2",
                "99999999.995",
                "-99999999.995",
                "9.9999999999e7",
                "0.123456789e9",
                "12.345e7",
                "0e32768",
                "1e-32769",
                "0x10",
            ),
            filterChecks = listOf(
                Triple("p = 0", setOf(1, 12), 2L),
                Triple("p = DECIMAL '0.00'", setOf(1, 12), 2L),
                Triple("p = DECIMAL '1.00'", setOf(2), 1L),
                Triple("p = DECIMAL '1.24'", setOf(4, 8), 2L),
                Triple("p = DECIMAL '-1.24'", setOf(6), 1L),
                Triple("p = DECIMAL '99999999.99'", setOf(13, 14), 2L),
            ),
        )

        // 2. DECIMAL width-dependent store cutoffs: DECIMAL(4,2) [max=4], DECIMAL(9,2) [max=9], DECIMAL(30,2) [max=38].
        verifyDecimalMatrix(
            baseDir = baseDir.resolve("dec4"),
            tag = "d4",
            trinoType = "DECIMAL(4, 2)",
            validCases = listOf(
                1 to ("0.0001e4" to "1.00"),
                2 to ("0.00001e5" to "0.00"),
                3 to ("1.2345e1" to "12.34"),
                4 to ("1.235" to "1.24"),
                5 to ("-1.235" to "-1.24"),
            ),
            invalidCases = listOf("99.995", "-99.995", "12345e-3"),
            filterChecks = listOf(
                Triple("p = 0", setOf(2), 1L),
                Triple("p = DECIMAL '12.34'", setOf(3), 1L),
            ),
        )
        verifyDecimalMatrix(
            baseDir = baseDir.resolve("dec9"),
            tag = "d9",
            trinoType = "DECIMAL(9, 2)",
            validCases = listOf(
                1 to ("0.000000001e9" to "1.00"),
                2 to ("0.0000000001e10" to "0.00"),
                3 to ("1.2345e1" to "12.35"),
                4 to ("12345e-3" to "12.35"),
            ),
            invalidCases = listOf("9999999999e-2"),
            filterChecks = listOf(
                Triple("p = 0", setOf(2), 1L),
                Triple("p = DECIMAL '12.35'", setOf(3, 4), 2L),
            ),
        )
        verifyDecimalMatrix(
            baseDir = baseDir.resolve("dec30"),
            tag = "d30",
            trinoType = "DECIMAL(30, 2)",
            validCases = listOf(
                1 to ("0.0000000000000000001e19" to "1.00"),
                2 to ("0.${"0".repeat(38)}1e39" to "0.00"),
                3 to ("9_999_999_999e-2" to "99999999.99"),
                4 to ("-1.235" to "-1.24"),
            ),
            invalidCases = listOf("9".repeat(29) + "e-1"),
            filterChecks = listOf(
                Triple("p = 0", setOf(2), 1L),
                Triple("p = DECIMAL '1.00'", setOf(1), 1L),
                Triple("p = DECIMAL '99999999.99'", setOf(3), 1L),
            ),
        )

        // 3. INTEGER: Sol's (c) 1e2 -> 100, fractional/tie rounding, negative/positive exponents, hex/binary, bounds.
        val intValid = listOf(
            1 to ("1e2" to 100L),
            2 to ("1e0_2" to 100L),
            3 to ("12.5" to 13L),
            4 to ("-12.5" to -13L),
            5 to ("12.4" to 12L),
            6 to ("-12.4" to -12L),
            7 to (".5" to 1L),
            8 to ("-.5" to -1L),
            9 to ("1.25e1" to 13L),
            10 to ("-1.25e1" to -13L),
            11 to ("15e-1" to 2L),
            12 to ("-15e-1" to -2L),
            13 to ("15.9e-1" to 2L),
            14 to ("14.9e-1" to 1L),
            15 to ("0x1_0" to 16L),
            16 to ("0b10_10" to 10L),
            17 to ("2147483647.4" to 2147483647L),
            18 to ("-2147483648.4" to -2147483648L),
        )
        verifyIntegerMatrix(
            baseDir = baseDir.resolve("int32"),
            tag = "i32",
            trinoType = "INTEGER",
            validCases = intValid,
            invalidCases = listOf("2147483647.5", "-2147483648.5", "1e1_2", "0e32768", "0x10%20", "-0x10"),
            filterChecks = listOf(
                Triple("p = 100", setOf(1, 2), 2L),
                Triple("p = 13", setOf(3, 9), 2L),
                Triple("p = -13", setOf(4, 10), 2L),
                Triple("p = 16", setOf(15), 1L),
                Triple("p = 10", setOf(16), 1L),
            ),
        )

        // 4. TINYINT and BIGINT boundary rounding & exponent parity.
        verifyIntegerMatrix(
            baseDir = baseDir.resolve("int8"),
            tag = "i8",
            trinoType = "TINYINT",
            validCases = listOf(
                1 to ("1e2" to 100L),
                2 to ("127.4" to 127L),
                3 to ("-128.4" to -128L),
            ),
            invalidCases = listOf("127.5", "-128.5"),
            filterChecks = listOf(Triple("p = TINYINT '100'", setOf(1), 1L)),
        )
        verifyIntegerMatrix(
            baseDir = baseDir.resolve("int64"),
            tag = "i64",
            trinoType = "BIGINT",
            validCases = listOf(
                1 to ("9.223372036854775807e18" to Long.MAX_VALUE),
                2 to ("-9.223372036854775808e18" to Long.MIN_VALUE),
                3 to ("0.0000000000000000001e19" to 1L),
            ),
            invalidCases = listOf("9223372036854775807.5", "-9223372036854775808.5", "1e19"),
            filterChecks = listOf(
                Triple("p = BIGINT '1'", setOf(3), 1L),
                Triple("p = BIGINT '9223372036854775807'", setOf(1), 1L),
            ),
        )
    }

    private fun verifyDecimalMatrix(
        baseDir: Path,
        tag: String,
        trinoType: String,
        validCases: List<Pair<Int, Pair<String, String>>>,
        invalidCases: List<String>,
        filterChecks: List<Triple<String, Set<Int>, Long>>,
    ) {
        val validFiles = validCases.map { (id, pair) ->
            writeParquet(baseDir.resolve("ok_$id").resolve("p=${pair.first}").resolve("ok.parquet"), "SELECT $id AS id")
        }
        val expectedRows = validCases.map { (id, pair) -> id to pair.second }
        for ((regTag, useDuckdb) in listOf("trino" to false, "duckdb" to true)) {
            val tableName = "rv16_sem_${tag}_$regTag"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (p $trinoType, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                if (useDuckdb) addDuckdbHiveFiles(tableName, validFiles) else addHiveFiles(tableName, validFiles)
                val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to formatDec(it.getField(1)) }
                val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") {
                    it.getInt(1) to formatDec(it.getBigDecimal(2))
                }
                assertThat(trinoRows).`as`("Trino rows %s (%s)", trinoType, regTag).containsExactlyElementsOf(expectedRows)
                assertThat(duckRows).`as`("DuckDB rows %s (%s)", trinoType, regTag).containsExactlyElementsOf(expectedRows)
                for ((predicate, expectedIds, expectedSplits) in filterChecks) {
                    assertScan("SELECT id FROM $table WHERE $predicate", expectedIds, expectedSplits)
                    val duckPredicate = predicate.replace("DECIMAL '", "CAST('").replace(Regex("(CAST\\('[^']+)'"), "$1' AS $trinoType)")
                    val duckIds = queryDuckdb("SELECT id FROM ducklake_db.$table WHERE $duckPredicate") { it.getInt(1) }.toSet()
                    assertThat(duckIds).`as`("DuckDB filter %s on %s (%s)", duckPredicate, trinoType, regTag).isEqualTo(expectedIds)
                }
            }
            finally {
                tryDropTable(table)
            }
        }
        verifyAtomicRejections(baseDir.resolve("rej"), tag, trinoType, validFiles.first(), invalidCases)
    }

    private fun verifyIntegerMatrix(
        baseDir: Path,
        tag: String,
        trinoType: String,
        validCases: List<Pair<Int, Pair<String, Long>>>,
        invalidCases: List<String>,
        filterChecks: List<Triple<String, Set<Int>, Long>>,
    ) {
        val validFiles = validCases.map { (id, pair) ->
            writeParquet(baseDir.resolve("ok_$id").resolve("p=${pair.first}").resolve("ok.parquet"), "SELECT $id AS id")
        }
        val expectedRows = validCases.map { (id, pair) -> id to pair.second }
        for ((regTag, useDuckdb) in listOf("trino" to false, "duckdb" to true)) {
            val tableName = "rv16_sem_${tag}_$regTag"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (p $trinoType, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                if (useDuckdb) addDuckdbHiveFiles(tableName, validFiles) else addHiveFiles(tableName, validFiles)
                val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as Number).toLong() }
                val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") {
                    it.getInt(1) to it.getLong(2)
                }
                assertThat(trinoRows).`as`("Trino rows %s (%s)", trinoType, regTag).containsExactlyElementsOf(expectedRows)
                assertThat(duckRows).`as`("DuckDB rows %s (%s)", trinoType, regTag).containsExactlyElementsOf(expectedRows)
                for ((predicate, expectedIds, expectedSplits) in filterChecks) {
                    assertScan("SELECT id FROM $table WHERE $predicate", expectedIds, expectedSplits)
                    val duckPred = predicate.replace("TINYINT '", "CAST('").replace("BIGINT '", "CAST('")
                        .replace(Regex("(CAST\\('[^']+)'"), "$1' AS $trinoType)")
                    val duckIds = queryDuckdb("SELECT id FROM ducklake_db.$table WHERE $duckPred") { it.getInt(1) }.toSet()
                    assertThat(duckIds).`as`("DuckDB filter %s on %s (%s)", duckPred, trinoType, regTag).isEqualTo(expectedIds)
                }
            }
            finally {
                tryDropTable(table)
            }
        }
        verifyAtomicRejections(baseDir.resolve("rej"), tag, trinoType, validFiles.first(), invalidCases)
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
                assertThatThrownBy {
                    addDuckdbHiveFiles(tableName, listOf(badFile))
                }.`as`("DuckLake must reject %s '%s'", trinoType, bad)
                    .isInstanceOf(SQLException::class.java)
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
