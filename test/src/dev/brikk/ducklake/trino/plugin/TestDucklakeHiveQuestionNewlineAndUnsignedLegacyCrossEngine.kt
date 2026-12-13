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
 * Cross-engine regressions pinning DuckDB 2.0.1 parity for:
 *  1. Raw `?` and LF (`\n`, including CRLF `\r\n`) Hive directory segments are skipped before
 *     duplicate precedence and raw-key claiming, while raw CR (`\r`) alone and percent-escaped
 *     `%3F` / `%0A` / `%0D` remain valid decoded values across registration, projection, and pruning.
 *  2. Shared unsigned integer range validation across `uint8` / `uint16` / `uint32` / `uint64`
 *     (including `> Long.MAX_VALUE` and leading zeros) / `uint128` at both registration and read:
 *     legacy out-of-range values fail loudly on projection AND are conservatively retained on
 *     pruning so disjoint filters never hide corrupt legacy rows, while valid signed controls succeed.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeHiveQuestionNewlineAndUnsignedLegacyCrossEngine : AbstractDucklakeCrossEngineTest() {

    override fun isolatedCatalogName(): String = "hive_qmark_lf_unsigned_legacy"

    @Test
    fun rawQuestionMarkAndNewlineSegmentsSkippedWhileCrAndEscapedRemainValidInBothEngines() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_qmark_lf")
        val sameFiles = listOf(
            writeParquet(baseDir.resolve("c1").resolve("p=bad?x").resolve("p=good").resolve("f1.parquet"), "SELECT 1 AS id"),
            writeParquet(baseDir.resolve("c2").resolve("p=good_outer").resolve("p=bad?x").resolve("f2.parquet"), "SELECT 2 AS id"),
            writeParquet(baseDir.resolve("c3").resolve("p=bad\nx").resolve("p=after_lf").resolve("f3.parquet"), "SELECT 3 AS id"),
            writeParquet(baseDir.resolve("c4").resolve("p=bad\r\nx").resolve("p=after_crlf").resolve("f4.parquet"), "SELECT 4 AS id"),
            writeParquet(baseDir.resolve("c5").resolve("p=bad\rx").resolve("p=inner_after_cr").resolve("f5.parquet"), "SELECT 5 AS id"),
            writeParquet(baseDir.resolve("c6").resolve("p=bad%3Fx").resolve("f6.parquet"), "SELECT 6 AS id"),
            writeParquet(baseDir.resolve("c7").resolve("p=bad%0Ax").resolve("f7.parquet"), "SELECT 7 AS id"),
            writeParquet(baseDir.resolve("c8").resolve("p=bad%0Dx").resolve("f8.parquet"), "SELECT 8 AS id"),
            writeParquet(
                baseDir.resolve("c9").resolve("p=bad?x").resolve("p=__HIVE_DEFAULT_PARTITION__").resolve("f9.parquet"),
                "SELECT 9 AS id",
            ),
            writeParquet(baseDir.resolve("c10").resolve("p=bad\nx").resolve("p=").resolve("f10.parquet"), "SELECT 10 AS id"),
        )
        val expectedRows = listOf(
            1 to "good",
            2 to "good_outer",
            3 to "after_lf",
            4 to "after_crlf",
            5 to "bad\rx",
            6 to "bad?x",
            7 to "bad\nx",
            8 to "bad\rx",
            9 to null,
            10 to "",
        )

        // 1. Trino-registered on the exact same 10 files: both Trino and DuckDB agree identically.
        val trinoName = "rv16_qlf_trino"
        val trinoTable = "test_schema.$trinoName"
        computeActual("CREATE TABLE $trinoTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addHiveFiles(trinoName, sameFiles)
            assertQmarkLfParityAndPruning(trinoTable, expectedRows)
        }
        finally {
            tryDropTable(trinoTable)
        }

        // 2. DuckDB-registered on the exact same 10 files: both Trino and DuckDB agree identically.
        val duckName = "rv16_qlf_duckdb"
        val duckTable = "test_schema.$duckName"
        computeActual("CREATE TABLE $duckTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addDuckdbHiveFiles(duckName, sameFiles)
            assertQmarkLfParityAndPruning(duckTable, expectedRows)
        }
        finally {
            tryDropTable(duckTable)
        }

        // 3. Raw '?' / LF outer segments must NOT claim raw key "p" before decoded fallback to %70=decoded.
        val noClaimFiles = listOf(
            writeParquet(baseDir.resolve("nc1").resolve("p=bad?x").resolve("%70=from_qmark").resolve("f1.parquet"), "SELECT 1 AS id"),
            writeParquet(baseDir.resolve("nc2").resolve("p=bad\nx").resolve("%70=from_lf").resolve("f2.parquet"), "SELECT 2 AS id"),
        )
        val noClaimName = "rv16_qlf_no_claim"
        val noClaimTable = "test_schema.$noClaimName"
        computeActual("CREATE TABLE $noClaimTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addHiveFiles(noClaimName, noClaimFiles)
            val rows = computeActual("SELECT id, p FROM $noClaimTable ORDER BY id")
                .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as String?) }
            assertThat(rows).containsExactly(1 to "from_qmark", 2 to "from_lf")
        }
        finally {
            tryDropTable(noClaimTable)
        }

        // 4. Legacy malformed-only p=bad?x / p=bad\nx with Hive mapping + raw catalog must FAIL loudly in both engines.
        for ((tag, seg) in listOf("qmark" to "p=bad?x", "lf" to "p=bad\nx")) {
            val legName = "rv16_qlf_legacy_$tag"
            val legTable = "test_schema.$legName"
            val badFile = writeParquet(baseDir.resolve("leg_$tag").resolve(seg).resolve("bad.parquet"), "SELECT 1 AS id")
            computeActual("CREATE TABLE $legTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                addHiveFiles(legName, listOf(sameFiles.first()))
                rewriteSingleFilePathAndPartitionValue(legName, badFile.toAbsolutePath().toString(), "stale")
                assertThatThrownBy { computeActual("SELECT id, p FROM $legTable") }
                    .hasMessageContaining("Hive partition")
                assertThatThrownBy {
                    queryDuckdb("SELECT id, p FROM ducklake_db.$legTable") { it.getInt(1) to it.getString(2) }
                }.isInstanceOf(SQLException::class.java)
            }
            finally {
                tryDropTable(legTable)
            }
        }
    }

    @Test
    fun legacyUnsignedHiveReadsFailLoudlyAndRetainInPruningAcrossAllUnsignedWidths() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_unsigned_legacy")

        // 1. Valid boundaries & leading zeros (including >Long uint64) + pre-commit rejection + legacy invalid scans.
        val unsignedSpecs = listOf(
            UnsignedSpec(
                tag = "u8",
                duckdbType = "UTINYINT",
                validRawToExpected = listOf(
                    "0" to "0",
                    "001" to "1",
                    "+1" to "1",
                    "-0" to "0",
                    "-000" to "0",
                    "%2B1" to "1",
                    "%2D0" to "0",
                    "+00255" to "255",
                    "%2B00255" to "255",
                ),
                trinoMatchFilter = "u = 255",
                trinoMatchIds = setOf(8, 9),
                trinoDisjointFilter = "u = 1",
                trinoNoMatchFilter = "u = 99",
                duckMatchFilter = "u = 255",
                invalidLiterals = listOf("-1", "-01", "256", "+256", "++1", "--0", "+", "-"),
                legacyInvalidRaw = "256",
                trinoInvalidFilter = "u = 256",
            ),
            UnsignedSpec(
                tag = "u16",
                duckdbType = "USMALLINT",
                validRawToExpected = listOf(
                    "0" to "0",
                    "001" to "1",
                    "+1" to "1",
                    "-0" to "0",
                    "%2B1" to "1",
                    "%2D0" to "0",
                    "+0065535" to "65535",
                ),
                trinoMatchFilter = "u = 65535",
                trinoMatchIds = setOf(7),
                trinoDisjointFilter = "u = 1",
                trinoNoMatchFilter = "u = 99",
                duckMatchFilter = "u = 65535",
                invalidLiterals = listOf("-1", "65536", "+65536"),
                legacyInvalidRaw = "65536",
                trinoInvalidFilter = "u = 65536",
            ),
            UnsignedSpec(
                tag = "u32",
                duckdbType = "UINTEGER",
                validRawToExpected = listOf(
                    "0" to "0",
                    "001" to "1",
                    "+1" to "1",
                    "-0" to "0",
                    "%2B1" to "1",
                    "%2D0" to "0",
                    "+004294967295" to "4294967295",
                ),
                trinoMatchFilter = "u = 4294967295",
                trinoMatchIds = setOf(7),
                trinoDisjointFilter = "u = 1",
                trinoNoMatchFilter = "u = 99",
                duckMatchFilter = "u = 4294967295",
                invalidLiterals = listOf("-1", "4294967296", "+4294967296"),
                legacyInvalidRaw = "4294967296",
                trinoInvalidFilter = "u = 4294967296",
            ),
            UnsignedSpec(
                tag = "u64",
                duckdbType = "UBIGINT",
                validRawToExpected = listOf(
                    "0" to "0",
                    "001" to "1",
                    "+1" to "1",
                    "-0" to "0",
                    "-0000" to "0",
                    "%2B1" to "1",
                    "%2D0" to "0",
                    "+9223372036854775808" to "9223372036854775808",
                    "+0018446744073709551615" to "18446744073709551615",
                    "%2B18446744073709551615" to "18446744073709551615",
                ),
                trinoMatchFilter = "u = DECIMAL '18446744073709551615'",
                trinoMatchIds = setOf(9, 10),
                trinoDisjointFilter = "u = DECIMAL '1'",
                trinoNoMatchFilter = "u = DECIMAL '99'",
                duckMatchFilter = "u = 18446744073709551615::UBIGINT",
                invalidLiterals = listOf("-1", "-9223372036854775808", "18446744073709551616", "+18446744073709551616"),
                legacyInvalidRaw = "18446744073709551616",
                trinoInvalidFilter = "u = DECIMAL '18446744073709551616'",
            ),
        )
        for (spec in unsignedSpecs) {
            verifyUnsignedWidthEndToEnd(baseDir.resolve(spec.tag), spec)
        }

        // 2. Valid signed controls: SMALLINT (256, -1), INTEGER (65536, -1), BIGINT (4294967296, -1),
        //    DECIMAL(20, 0) (18446744073709551616, -1) all register, read, and prune identically in both engines.
        val signedControls = listOf(
            Triple("s16", "SMALLINT", listOf("-1", "256")),
            Triple("s32", "INTEGER", listOf("-1", "65536")),
            Triple("s64", "BIGINT", listOf("-1", "4294967296")),
            Triple("sdec", "DECIMAL(20, 0)", listOf("-1", "18446744073709551616")),
        )
        for ((tag, sqlType, values) in signedControls) {
            val tableName = "rv16_signed_ctrl_$tag"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (u $sqlType, id INTEGER) WITH (partitioned_by = ARRAY['u'])")
            try {
                val files = values.mapIndexed { idx, v ->
                    writeParquet(baseDir.resolve("signed_${tag}_$idx").resolve("u=$v").resolve("ok.parquet"), "SELECT ${idx + 1} AS id")
                }
                addHiveFiles(tableName, files)
                val trinoVals = computeActual("SELECT id, u FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to normalizeNumeric(it.getField(1)) }
                val duckVals = queryDuckdb("SELECT id, u FROM ducklake_db.$table ORDER BY id") { rs ->
                    rs.getInt(1) to normalizeNumeric(rs.getObject(2))
                }
                val expected = values.mapIndexed { idx, v -> (idx + 1) to v }
                assertThat(trinoVals).containsExactlyElementsOf(expected)
                assertThat(duckVals).containsExactlyElementsOf(expected)
            }
            finally {
                tryDropTable(table)
            }
        }
    }

    private data class UnsignedSpec(
        val tag: String,
        val duckdbType: String,
        val validRawToExpected: List<Pair<String, String>>,
        val trinoMatchFilter: String,
        val trinoMatchIds: Set<Int>,
        val trinoDisjointFilter: String,
        val trinoNoMatchFilter: String,
        val duckMatchFilter: String,
        val invalidLiterals: List<String>,
        val legacyInvalidRaw: String,
        val trinoInvalidFilter: String,
    )

    private fun verifyUnsignedWidthEndToEnd(dir: Path, spec: UnsignedSpec) {
        val validFiles = spec.validRawToExpected.mapIndexed { idx, (raw, _) ->
            writeParquet(dir.resolve("ok_$idx").resolve("u=$raw").resolve("ok.parquet"), "SELECT ${idx + 1} AS id")
        }
        val expectedRows = spec.validRawToExpected.mapIndexed { idx, (_, expected) -> (idx + 1) to expected }
        val expectedZeroIds = expectedRows.filter { it.second == "0" }.mapTo(linkedSetOf()) { it.first }
        val expectedOneIds = expectedRows.filter { it.second == "1" }.mapTo(linkedSetOf()) { it.first }

        // A. Valid boundaries + signed +1/-0 + leading zeros via BOTH Trino add_files AND DuckDB ducklake_add_data_files.
        for ((regTag, useDuckdb) in listOf("trino" to false, "duckdb" to true)) {
            val tableName = "rv16_uns_${spec.tag}_$regTag"
            val table = "test_schema.$tableName"
            createDuckdbPartitionedTable(tableName, "u", spec.duckdbType)
            try {
                if (useDuckdb) addDuckdbHiveFiles(tableName, validFiles) else addHiveFiles(tableName, validFiles)

                val trinoRows = computeActual("SELECT id, u FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to normalizeNumeric(it.getField(1)) }
                val duckRows = queryDuckdb("SELECT id, u FROM ducklake_db.$table ORDER BY id") { rs ->
                    rs.getInt(1) to normalizeNumeric(rs.getObject(2))
                }
                assertThat(trinoRows).`as`("%s (%s) Trino rows", spec.tag, regTag).containsExactlyElementsOf(expectedRows)
                assertThat(duckRows).`as`("%s (%s) DuckDB rows", spec.tag, regTag).containsExactlyElementsOf(expectedRows)

                assertScan(
                    "SELECT id FROM $table WHERE ${spec.trinoMatchFilter}",
                    expectedIds = spec.trinoMatchIds,
                    expectedSplits = spec.trinoMatchIds.size.toLong(),
                )
                assertScan(
                    "SELECT id FROM $table WHERE ${spec.trinoDisjointFilter}",
                    expectedIds = expectedOneIds,
                    expectedSplits = expectedOneIds.size.toLong(),
                )
                assertScan(
                    "SELECT id FROM $table WHERE u = ${if (spec.tag == "u64") "DECIMAL '0'" else "0"}",
                    expectedIds = expectedZeroIds,
                    expectedSplits = expectedZeroIds.size.toLong(),
                )
                assertScan(
                    "SELECT id FROM $table WHERE ${spec.trinoNoMatchFilter}",
                    expectedIds = emptySet(),
                    expectedSplits = 0L,
                )
                assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE ${spec.duckMatchFilter} ORDER BY id") { it.getInt(1) })
                    .containsExactlyInAnyOrderElementsOf(spec.trinoMatchIds)
            }
            finally {
                tryDropTable(table)
            }
        }

        // B. Pre-commit rejection controls on Trino add_files (0 files added).
        val rejectName = "rv16_uns_${spec.tag}_reject"
        val rejectTable = "test_schema.$rejectName"
        createDuckdbPartitionedTable(rejectName, "u", spec.duckdbType)
        try {
            for ((idx, bad) in spec.invalidLiterals.withIndex()) {
                val badFile = writeParquet(dir.resolve("bad_$idx").resolve("u=$bad").resolve("bad.parquet"), "SELECT $idx AS id")
                assertTrinoExceptionThrownBy {
                    addHiveFiles(rejectName, listOf(badFile))
                }.`as`("%s add_files must reject %s", spec.tag, bad)
                    .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                    .hasMessageContaining("Invalid hive partition value")
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$rejectName\$files\"")).isEqualTo(0L)
        }
        finally {
            tryDropTable(rejectTable)
        }

        // C. Legacy invalid unsigned Hive file alongside a valid file (u=1):
        //    projection MUST fail loudly, AND disjoint filter (WHERE u = 1) MUST RETAIN the invalid file
        //    so pruning never hides the invalid legacy row.
        val legacyName = "rv16_uns_${spec.tag}_legacy"
        val legacyTable = "test_schema.$legacyName"
        val legacyBadFile = writeParquet(
            dir.resolve("legacy_bad").resolve("u=${spec.legacyInvalidRaw}").resolve("bad.parquet"),
            "SELECT 99 AS id",
        )
        createDuckdbPartitionedTable(legacyName, "u", spec.duckdbType)
        try {
            val validOne = validFiles[1] // u=001, id=2
            val seedToCorrupt = validFiles[0] // u=0, id=1 -> rewrite to legacyInvalidRaw
            addHiveFiles(legacyName, listOf(seedToCorrupt, validOne))
            rewriteMatchingFilePathAndPartitionValue(
                legacyName,
                seedToCorrupt.toAbsolutePath().toString(),
                legacyBadFile.toAbsolutePath().toString(),
                spec.legacyInvalidRaw,
            )

            // Both DuckDB and Trino fail loudly on unfiltered scan.
            assertThatThrownBy {
                queryDuckdb("SELECT id, u FROM ducklake_db.$legacyTable") { it.getInt(1) to it.getObject(2) }
            }.isInstanceOf(SQLException::class.java)
            assertThatThrownBy { computeActual("SELECT id, u FROM $legacyTable") }
                .`as`("%s unfiltered legacy scan must fail", spec.tag)
                .hasMessageContaining("Invalid Hive partition value")

            // Matching filter fails loudly.
            assertThatThrownBy { computeActual("SELECT id FROM $legacyTable WHERE ${spec.trinoInvalidFilter}") }
                .`as`("%s matching-filter legacy scan must fail", spec.tag)
                .hasMessageContaining("Invalid Hive partition value")

            // Disjoint filter (WHERE u = 1) retains the invalid file rather than false-excluding it, so it fails loudly too.
            assertThatThrownBy { computeActual("SELECT id FROM $legacyTable WHERE ${spec.trinoDisjointFilter}") }
                .`as`("%s disjoint-filter legacy scan must retain invalid file and fail", spec.tag)
                .hasMessageContaining("Invalid Hive partition value")
        }
        finally {
            tryDropTable(legacyTable)
        }
    }

    private fun assertQmarkLfParityAndPruning(table: String, expectedRows: List<Pair<Int, String?>>) {
        val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
            .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as String?) }
        val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") { rs ->
            rs.getInt(1) to rs.getString(2)
        }
        assertThat(trinoRows).containsExactlyElementsOf(expectedRows)
        assertThat(duckRows).containsExactlyElementsOf(expectedRows)

        assertScan("SELECT id FROM $table WHERE p = 'good'", expectedIds = setOf(1), expectedSplits = 1L)
        assertScan("SELECT id FROM $table WHERE p = 'after_lf'", expectedIds = setOf(3), expectedSplits = 1L)
        assertScan("SELECT id FROM $table WHERE p = 'after_crlf'", expectedIds = setOf(4), expectedSplits = 1L)
        assertScan("SELECT id FROM $table WHERE p = 'bad?x'", expectedIds = setOf(6), expectedSplits = 1L)
        assertScan("SELECT id FROM $table WHERE p = 'bad' || chr(10) || 'x'", expectedIds = setOf(7), expectedSplits = 1L)
        assertScan("SELECT id FROM $table WHERE p = 'bad' || chr(13) || 'x'", expectedIds = setOf(5, 8), expectedSplits = 2L)
        assertScan("SELECT id FROM $table WHERE p IS NULL", expectedIds = setOf(9), expectedSplits = 1L)
        assertScan("SELECT id FROM $table WHERE p = ''", expectedIds = setOf(10), expectedSplits = 1L)
    }

    private fun normalizeNumeric(value: Any?): String? = when (value) {
        null -> null
        is BigDecimal -> value.stripTrailingZeros().toPlainString()
        else -> value.toString()
    }

    private fun createDuckdbPartitionedTable(tableName: String, colName: String, duckdbType: String) {
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.execute("CREATE TABLE ducklake_db.test_schema.$tableName ($colName $duckdbType, id INTEGER)")
                stmt.execute("ALTER TABLE ducklake_db.test_schema.$tableName SET PARTITIONED BY ($colName)")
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

    private fun rewriteMatchingFilePathAndPartitionValue(
        tableName: String,
        oldPath: String,
        newPath: String,
        newPartitionValue: String?,
    ) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.prepareStatement(
                "UPDATE ducklake_file_partition_value SET partition_value = ? " +
                    "WHERE partition_key_index = 0 AND data_file_id = (" +
                    "SELECT df.data_file_id FROM ducklake_data_file df " +
                    "JOIN ducklake_table t ON t.table_id = df.table_id " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL AND df.path = ?)",
            ).use { stmt ->
                stmt.setString(1, newPartitionValue)
                stmt.setString(2, tableName)
                stmt.setString(3, oldPath)
                assertThat(stmt.executeUpdate()).isEqualTo(1)
            }
            conn.prepareStatement(
                "UPDATE ducklake_data_file SET path = ?, path_is_relative = false " +
                    "WHERE end_snapshot IS NULL AND path = ? AND table_id = (" +
                    "SELECT table_id FROM ducklake_table WHERE table_name = ? AND end_snapshot IS NULL)",
            ).use { stmt ->
                stmt.setString(1, newPath)
                stmt.setString(2, oldPath)
                stmt.setString(3, tableName)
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
