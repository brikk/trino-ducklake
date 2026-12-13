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
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.math.BigDecimal
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

/**
 * Cross-engine regressions for Sol review blockers atop f275d54:
 *  - Blocker 2: `add_files` enforces unsigned reader integer-digit requirements on `DECIMAL`
 *    targets (`UINT64` needs `precision - scale >= 20`, `UINT32` needs `>= 10`), and narrow
 *    `UINT32`/`UINT64` decimal targets fail explicitly with `NOT_SUPPORTED` in the reader rather
 *    than falling back into `trino-parquet`'s signed short-decimal decoder returning `-1`.
 *  - Blocker 1: legacy `add_files` `UINT64` rows with signed `[-2, -1]` catalog stats under a
 *    `DECIMAL(20, 0)` target and positive equality predicate `v = 18446744073709551615`.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeUnsignedAdmissionCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "unsigned-admission-cross-engine"

    @Test
    fun addFilesEnforcesUnsignedDecimalIntegerDigitsAndReadsExactValues() {
        val dir = outputDir("admission_digits")
        val uint64File = writeDuckdbParquet(
                dir.resolve("u64_max.parquet"),
                "SELECT 9223372036854775808::UBIGINT AS v UNION ALL SELECT 18446744073709551615::UBIGINT " +
                        "UNION ALL SELECT NULL::UBIGINT")
        val uint32File = writeDuckdbParquet(
                dir.resolve("u32_max.parquet"),
                "SELECT 2147483648::UINTEGER AS v UNION ALL SELECT 4294967295::UINTEGER " +
                        "UNION ALL SELECT NULL::UINTEGER")

        val createdTables = mutableListOf<String>()
        try {
            // 1) Reject narrow DECIMAL targets for UINT64 (precision - scale < 20).
            for ((suffix, trinoType) in listOf(
                    "u64_dec18_0" to "DECIMAL(18, 0)",
                    "u64_dec19_0" to "DECIMAL(19, 0)",
                    "u64_dec20_2" to "DECIMAL(20, 2)",
                    "u64_dec21_2" to "DECIMAL(21, 2)")) {
                val table = "test_schema.$suffix"
                createdTables += table
                computeActual("CREATE TABLE $table (v $trinoType)")
                assertTrinoExceptionThrownBy {
                    addFiles(suffix, uint64File)
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            }

            // 2) Reject narrow DECIMAL targets for UINT32 (precision - scale < 10).
            for ((suffix, trinoType) in listOf(
                    "u32_dec9_0" to "DECIMAL(9, 0)",
                    "u32_dec10_2" to "DECIMAL(10, 2)",
                    "u32_dec18_9" to "DECIMAL(18, 9)")) {
                val table = "test_schema.$suffix"
                createdTables += table
                computeActual("CREATE TABLE $table (v $trinoType)")
                assertTrinoExceptionThrownBy {
                    addFiles(suffix, uint32File)
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            }

            // 3) Accept exact-fit and wider DECIMAL targets for UINT64 and read exact values.
            val u64Dec22Name = "u64_dec22_2"
            val u64Dec22 = "test_schema.$u64Dec22Name"
            createdTables += u64Dec22
            computeActual("CREATE TABLE $u64Dec22 (v DECIMAL(22, 2))")
            addFiles(u64Dec22Name, uint64File)
            assertThat(computeActual("SELECT v FROM $u64Dec22 ORDER BY v NULLS LAST")
                    .materializedRows.map { (it.getField(0) as BigDecimal?)?.toPlainString() })
                    .containsExactly("9223372036854775808.00", "18446744073709551615.00", null)
            assertThat(computeScalar("SELECT count(*) FROM $u64Dec22 WHERE v = DECIMAL '18446744073709551615.00'"))
                    .isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $u64Dec22 WHERE v < DECIMAL '0.00'")).isEqualTo(0L)

            val u64Dec38Name = "u64_dec38_0"
            val u64Dec38 = "test_schema.$u64Dec38Name"
            createdTables += u64Dec38
            computeActual("CREATE TABLE $u64Dec38 (v DECIMAL(38, 0))")
            addFiles(u64Dec38Name, uint64File)
            assertThat(computeScalar("SELECT count(*) FROM $u64Dec38 WHERE v = DECIMAL '18446744073709551615'"))
                    .isEqualTo(1L)

            // 4) Accept exact-fit and wider DECIMAL targets for UINT32 (short and long decimals + uint64).
            val u32Dec10Name = "u32_dec10_0"
            val u32Dec10 = "test_schema.$u32Dec10Name"
            createdTables += u32Dec10
            computeActual("CREATE TABLE $u32Dec10 (v DECIMAL(10, 0))")
            addFiles(u32Dec10Name, uint32File)
            assertThat(computeActual("SELECT v FROM $u32Dec10 ORDER BY v NULLS LAST")
                    .materializedRows.map { (it.getField(0) as BigDecimal?)?.toPlainString() })
                    .containsExactly("2147483648", "4294967295", null)
            assertThat(computeScalar("SELECT count(*) FROM $u32Dec10 WHERE v = DECIMAL '4294967295'")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $u32Dec10 WHERE v < DECIMAL '0'")).isEqualTo(0L)

            val u32Dec12Name = "u32_dec12_2"
            val u32Dec12 = "test_schema.$u32Dec12Name"
            createdTables += u32Dec12
            computeActual("CREATE TABLE $u32Dec12 (v DECIMAL(12, 2))")
            addFiles(u32Dec12Name, uint32File)
            assertThat(computeActual("SELECT v FROM $u32Dec12 ORDER BY v NULLS LAST")
                    .materializedRows.map { (it.getField(0) as BigDecimal?)?.toPlainString() })
                    .containsExactly("2147483648.00", "4294967295.00", null)
            assertThat(computeScalar("SELECT count(*) FROM $u32Dec12 WHERE v = DECIMAL '4294967295.00'")).isEqualTo(1L)

            val u32IntoU64Name = "u32_into_u64"
            val u32IntoU64 = "test_schema.$u32IntoU64Name"
            createdTables += u32IntoU64
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$u32IntoU64 (v UBIGINT)")
                }
            }
            addFiles(u32IntoU64Name, uint32File)
            assertThat(computeActual("SELECT v FROM $u32IntoU64 ORDER BY v NULLS LAST")
                    .materializedRows.map { (it.getField(0) as BigDecimal?)?.toPlainString() })
                    .containsExactly("2147483648", "4294967295", null)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$u32IntoU64 WHERE v = 4294967295::UBIGINT", 1L)
        }
        finally {
            createdTables.forEach(::tryDropTable)
        }
    }

    @Test
    fun narrowDecimalTargetFailsLoudlyInsteadOfSignedShortFallback() {
        val dir = outputDir("narrow_reader_refusal")
        val uint32File = writeDuckdbParquet(
                dir.resolve("u32_all_ones.parquet"),
                "SELECT 4294967295::UINTEGER AS v")
        val uint64File = writeDuckdbParquet(
                dir.resolve("u64_all_ones.parquet"),
                "SELECT 18446744073709551615::UBIGINT AS v")

        val createdTables = mutableListOf<String>()
        try {
            // Register valid files first, then rewrite the catalog column type in PostgreSQL to a
            // narrow DECIMAL target (simulating external/legacy metadata) so the real Trino Parquet
            // reader path is exercised end-to-end. Before this fix, UINT32 -> DECIMAL(9,0)/(10,2)
            // fell through null coercion into trino-parquet's signed short-decimal INT32 decoder and
            // silently returned -1 / -0.01.
            for ((suffix, sourceFile, narrowCatalogType) in listOf(
                    Triple("narrow_u32_dec9_0", uint32File, "decimal(9,0)"),
                    Triple("narrow_u32_dec10_2", uint32File, "decimal(10,2)"),
                    Triple("narrow_u32_int32", uint32File, "int32"),
                    Triple("narrow_u64_dec18_0", uint64File, "decimal(18,0)"),
                    Triple("narrow_u64_dec20_2", uint64File, "decimal(20,2)"),
                    Triple("narrow_u64_int64", uint64File, "int64"))) {
                val table = "test_schema.$suffix"
                createdTables += table
                computeActual("CREATE TABLE $table (v DECIMAL(20, 0))")
                addFiles(suffix, sourceFile)
                overrideActiveColumnType(suffix, "v", narrowCatalogType)

                assertTrinoExceptionThrownBy {
                    computeActual("SELECT v FROM $table")
                }.hasErrorCode(NOT_SUPPORTED)
            }
        }
        finally {
            createdTables.forEach(::tryDropTable)
        }
    }

    @Test
    fun legacyAddFilesUint64SignedStatsUnderDecimalDoesNotPrunePositiveMax() {
        val dir = outputDir("legacy_signed_u64_stats")
        val uint64File = writeDuckdbParquet(
                dir.resolve("u64_legacy_max.parquet"),
                "SELECT 18446744073709551614::UBIGINT AS v UNION ALL SELECT 18446744073709551615::UBIGINT")
        val signedControl = writeDuckdbParquet(
                dir.resolve("dec20_control.parquet"),
                "SELECT 10::DECIMAL(20, 0) AS v UNION ALL SELECT 20::DECIMAL(20, 0)")
        val tableName = "legacy_u64_signed_stats"
        val table = "test_schema.$tableName"
        try {
            computeActual("CREATE TABLE $table (v DECIMAL(20, 0))")
            addFiles(tableName, uint64File, signedControl)
            // Simulate legacy add_files catalog stats persisted before f275d54:
            // raw UINT64 bytes (2^64-2, 2^64-1) decoded as signed INT64 -> [-2, -1].
            overrideFileColumnStatsBounds(tableName, "v", uint64File, "-2", "-1")

            // Bounded footer guard retains the unsigned UINT64 file while pruning the disjoint DECIMAL(20,0) control.
            assertScan(
                    "SELECT count(*) FROM $table WHERE v = DECIMAL '18446744073709551615'",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertScan(
                    "SELECT count(*) FROM $table WHERE v = DECIMAL '18446744073709551614'",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertScan(
                    "SELECT count(*) FROM $table WHERE v = DECIMAL '10'",
                    expectedScalar = 1L,
                    expectedSplits = 2L)
            assertThat(computeScalar("SELECT count(*) FROM $table")).isEqualTo(4L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun legacyAddFilesUint32SignedStatsUnderBigintDoesNotPruneHighValuesAndPrunesSignedControls() {
        val dir = outputDir("legacy_signed_u32_stats")
        val uint32File = writeDuckdbParquet(
                dir.resolve("u32_legacy_high.parquet"),
                "SELECT 3000000000::UINTEGER AS v UNION ALL SELECT 4294967295::UINTEGER")
        val bigintControl = writeDuckdbParquet(
                dir.resolve("bigint_control.parquet"),
                "SELECT 10::BIGINT AS v UNION ALL SELECT 20::BIGINT")
        val int32Control = writeDuckdbParquet(
                dir.resolve("int32_control.parquet"),
                "SELECT 100::INTEGER AS v UNION ALL SELECT 200::INTEGER")
        val tableName = "legacy_u32_signed_stats"
        val table = "test_schema.$tableName"
        try {
            computeActual("CREATE TABLE $table (v BIGINT)")
            addFiles(tableName, uint32File, bigintControl, int32Control)
            // Simulate legacy add_files signed INT32 bounds for [3000000000u, 4294967295u] -> [-1294967296, -1].
            overrideFileColumnStatsBounds(tableName, "v", uint32File, "-1294967296", "-1")

            // Unsigned UINT32 file is retained despite legacy negative catalog bounds, while BOTH disjoint
            // signed import controls (INT64 [10,20] and widened INT32 [100,200]) still prune cleanly.
            assertScan(
                    "SELECT count(*) FROM $table WHERE v = BIGINT '4294967295'",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertScan(
                    "SELECT count(*) FROM $table WHERE v = BIGINT '3000000000'",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            // Matching signed control [10, 20] + retained unsigned file = 2 splits (disjoint [100, 200] pruned).
            assertScan(
                    "SELECT count(*) FROM $table WHERE v = BIGINT '10'",
                    expectedScalar = 1L,
                    expectedSplits = 2L)
            // Disjoint signed control [100, 200] + retained unsigned file = 2 splits (disjoint [10, 20] pruned).
            assertScan(
                    "SELECT count(*) FROM $table WHERE v = BIGINT '100'",
                    expectedScalar = 1L,
                    expectedSplits = 2L)
            assertScan(
                    "SELECT count(*) FROM $table WHERE v < BIGINT '0'",
                    expectedScalar = 0L,
                    expectedSplits = 1L)
            assertThat(computeScalar("SELECT count(*) FROM $table")).isEqualTo(6L)
        }
        finally {
            tryDropTable(table)
        }
    }

    private fun assertScan(sql: String, expectedScalar: Long, expectedSplits: Long) {
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("result of %s", sql).containsExactly(expectedScalar)
        val scans = runner.coordinator.queryManager.getFullQueryInfo(result.queryId())
                .queryStats
                .operatorSummaries
                .filter { it.operatorType == "ScanFilterAndProjectOperator" || it.operatorType == "TableScanOperator" }
        val drivers = scans.sumOf { it.totalDrivers }
        val bytesRead = scans.sumOf { it.physicalInputDataSize.toBytes() }
        val scanned = if (drivers == 1L && bytesRead == 0L) 0L else drivers
        assertThat(scanned).`as`("splits scanned by %s", sql).isEqualTo(expectedSplits)
    }

    private fun outputDir(name: String): Path {
        val dir = getIsolatedCatalog().dataDir.parent.resolve("unsigned_admission_$name")
        Files.createDirectories(dir)
        return dir
    }

    private fun writeDuckdbParquet(path: Path, query: String): Path {
        val absolute = path.toAbsolutePath()
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("COPY ($query) TO '$absolute' (FORMAT PARQUET)")
            }
        }
        return absolute
    }

    private fun addFiles(tableName: String, vararg paths: Path) {
        val arrayLiteral = paths.joinToString(", ") { "'${it.toAbsolutePath()}'" }
        computeActual(
                "CALL ducklake.system.add_files(" +
                        "schema_name => 'test_schema', " +
                        "table_name => '$tableName', " +
                        "files => ARRAY[$arrayLiteral])")
    }

    private fun overrideActiveColumnType(tableName: String, columnName: String, ducklakeType: String) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
            connection.prepareStatement(
                    "UPDATE ducklake_column c SET column_type = ? " +
                            "FROM ducklake_table t " +
                            "WHERE c.table_id = t.table_id AND t.table_name = ? AND c.column_name = ? " +
                            "AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL")
                    .use { statement ->
                        statement.setString(1, ducklakeType)
                        statement.setString(2, tableName)
                        statement.setString(3, columnName)
                        assertThat(statement.executeUpdate()).isEqualTo(1)
                    }
        }
    }

    private fun overrideFileColumnStatsBounds(
            tableName: String,
            columnName: String,
            filePath: Path,
            minValue: String,
            maxValue: String) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
            connection.prepareStatement(
                    "UPDATE ducklake_file_column_stats s SET min_value = ?, max_value = ? " +
                            "FROM ducklake_column c, ducklake_table t, ducklake_data_file f " +
                            "WHERE s.table_id = t.table_id AND s.column_id = c.column_id " +
                            "AND s.data_file_id = f.data_file_id " +
                            "AND c.table_id = t.table_id AND t.table_name = ? AND c.column_name = ? " +
                            "AND f.path = ? " +
                            "AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL AND f.end_snapshot IS NULL")
                    .use { statement ->
                        statement.setString(1, minValue)
                        statement.setString(2, maxValue)
                        statement.setString(3, tableName)
                        statement.setString(4, columnName)
                        statement.setString(5, filePath.toAbsolutePath().toString())
                        assertThat(statement.executeUpdate()).isEqualTo(1)
                    }
        }
    }

    private fun assertDuckdbLong(sql: String, expected: Long) {
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery(sql).use { rs ->
                    assertThat(rs.next()).isTrue()
                    assertThat(rs.getLong(1)).`as`(sql).isEqualTo(expected)
                }
            }
        }
    }
}
