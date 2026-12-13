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

import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.predicate.Domain
import io.trino.spi.type.BooleanType.BOOLEAN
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
 * Cross-engine regressions pinning DuckDB 2.0.1 ASCII `BOOLEAN` text grammar parity across
 * registration (`add_files`), split pruning, and Hive partition-column projection:
 *  - All DuckDB 2.0.1 accepted ASCII tokens (`true`/`false`, `t`/`f`, `yes`/`no`, `y`/`n`, `1`/`0`,
 *    ASCII case-insensitive only) plus NULL markers round-trip identically on the exact same files
 *    across Trino and DuckDB with exact equality / `IS NULL` split pruning.
 *  - Unicode lookalikes (`fal%C5%BFe` / `falſe`, `FAL%C5%BFE`, `ye%C5%BF` / `yeſ`, fullwidth
 *    `ｔｒｕｅ`/`ｆａｌｓｅ`/`１`/`０`, `trüe`), unsupported ASCII words (`on`/`off`, prefixes `tru`/`fal`),
 *    multi-digit numerics (`01`/`00`/`+1`/`-0`), and any leading/trailing whitespace (`%20true`,
 *    `true%20`, `%09true`, `%201`) are rejected by actual DuckDB AND rejected atomically by Trino
 *    `add_files` (single-file and mixed valid+invalid batches in both orders).
 *  - Legacy/corrupted invalid BOOLEAN values (`fal%C5%BFe`, `on`, `%20true%20`) prune
 *    conservatively (never drop candidate files) and fail loudly on projection instead of silently
 *    coercing to `false` or `NULL`.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeHiveBooleanGrammarCrossEngine : AbstractDucklakeCrossEngineTest() {

    override fun isolatedCatalogName(): String = "hive_boolean_grammar"

    @Test
    fun validDuckdbAsciiBooleanFormsMatchDuckdbOnSameFilesWithExactPruning() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_bool_valid")
        val tableName = "rv16_bool_valid"
        val table = "test_schema.$tableName"

        val cases: List<Triple<Int, String, Boolean?>> = listOf(
            // Accepted TRUE spellings (all DuckDB 2.0.1 token families & ASCII cases)
            Triple(1, "true", true),
            Triple(2, "TRUE", true),
            Triple(3, "True", true),
            Triple(4, "t", true),
            Triple(5, "T", true),
            Triple(6, "1", true),
            Triple(7, "yes", true),
            Triple(8, "YES", true),
            Triple(9, "Yes", true),
            Triple(10, "y", true),
            Triple(11, "Y", true),
            // Accepted FALSE spellings (all DuckDB 2.0.1 token families & ASCII cases)
            Triple(12, "false", false),
            Triple(13, "FALSE", false),
            Triple(14, "False", false),
            Triple(15, "f", false),
            Triple(16, "F", false),
            Triple(17, "0", false),
            Triple(18, "no", false),
            Triple(19, "NO", false),
            Triple(20, "No", false),
            Triple(21, "n", false),
            Triple(22, "N", false),
            // NULL markers
            Triple(23, "", null),
            Triple(24, "NULL", null),
            Triple(25, "__HIVE_DEFAULT_PARTITION__", null),
        )

        val files = cases.map { (id, rawSegment, expected) ->
            val file = writeParquet(baseDir.resolve("case_$id").resolve("b=$rawSegment").resolve("d.parquet"), "SELECT $id AS id")
            // Confirm DuckDB's Hive reader parses the exact same file identically.
            if (rawSegment != "__HIVE_DEFAULT_PARTITION__" && rawSegment != "NULL" && rawSegment.isNotEmpty()) {
                val duckdbVal = queryDuckdb(
                    "SELECT b FROM read_parquet('${file.toAbsolutePath()}', " +
                        "hive_partitioning=true, hive_types={'b': 'BOOLEAN'})",
                ) { it.getObject(1) as Boolean? }
                assertThat(duckdbVal).`as`("DuckDB read_parquet for b=%s", rawSegment).containsExactly(expected)
            }
            file
        }

        computeActual("CREATE TABLE $table (b BOOLEAN, id INTEGER) WITH (partitioned_by = ARRAY['b'])")
        try {
            addHiveFiles(tableName, files)
            assertThat(computeScalar("SELECT count(*) FROM \"$tableName\$files\"")).isEqualTo(cases.size.toLong())

            val trueIds = cases.filter { it.third == true }.map { it.first }.toSet()
            val falseIds = cases.filter { it.third == false }.map { it.first }.toSet()
            val nullIds = cases.filter { it.third == null }.map { it.first }.toSet()

            // Exact equality and IS NULL pruning in Trino.
            assertScan("SELECT id FROM $table WHERE b = true", trueIds, expectedSplits = trueIds.size.toLong())
            assertScan("SELECT id FROM $table WHERE b = false", falseIds, expectedSplits = falseIds.size.toLong())
            assertScan("SELECT id FROM $table WHERE b IS NULL", nullIds, expectedSplits = nullIds.size.toLong())

            // Full projection parity across Trino and DuckDB on the exact same registered files.
            val expectedPairs = cases.map { it.first to it.third }
            val trinoRows = computeActual("SELECT id, b FROM $table ORDER BY id")
                .materializedRows
                .map { (it.getField(0) as Int) to (it.getField(1) as Boolean?) }
            assertThat(trinoRows).containsExactlyElementsOf(expectedPairs)

            val duckdbRows = queryDuckdb("SELECT id, b FROM ducklake_db.$table ORDER BY id") { rs ->
                val v = rs.getObject(2)
                rs.getInt(1) to (v as Boolean?)
            }
            assertThat(duckdbRows).containsExactlyElementsOf(expectedPairs)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE b = true ORDER BY id") { it.getInt(1) })
                .containsExactlyElementsOf(trueIds.sorted())
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE b = false ORDER BY id") { it.getInt(1) })
                .containsExactlyElementsOf(falseIds.sorted())
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE b IS NULL ORDER BY id") { it.getInt(1) })
                .containsExactlyElementsOf(nullIds.sorted())
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun unicodeLookalikesUnsupportedWordsAndWhitespaceRejectedAtomicallyMatchingDuckdb() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_bool_reject")
        val tableName = "rv16_bool_reject"
        val table = "test_schema.$tableName"

        val validFile = writeParquet(baseDir.resolve("ok").resolve("b=yes").resolve("ok.parquet"), "SELECT 1 AS id")
        val invalidRawSegments = listOf(
            // Unicode case-folding / lookalikes (Latin small letter long s 'ſ' U+017F, fullwidth, umlaut)
            "fal%C5%BFe", // falſe (String.equalsIgnoreCase folds ſ -> S!)
            "FAL%C5%BFE", // FALſE
            "ye%C5%BF", // yeſ
            "YE%C5%BF", // YEſ
            "%EF%BD%94%EF%BD%92%EF%BD%95%EF%BD%85", // ｔｒｕｅ
            "%EF%BD%86%EF%BD%81%EF%BD%8C%EF%BD%93%EF%BD%85", // ｆａｌｓｅ
            "%EF%BC%91", // １
            "%EF%BC%90", // ０
            "tr%C3%BCe", // trüe
            // Unsupported ASCII words / prefixes / multi-digit numerics
            "on",
            "ON",
            "off",
            "OFF",
            "tr",
            "tru",
            "fa",
            "fal",
            "fals",
            "ye",
            "01",
            "00",
            "+1",
            "-0",
            "maybe",
            // Leading / trailing ASCII and Unicode whitespace (DuckDB TryCastToBoolean rejects all whitespace)
            "%20true",
            "true%20",
            "%20true%20",
            "%09true",
            "true%0A",
            "%0Dtrue",
            "%0Btrue",
            "%0Ctrue",
            "%201",
            "0%20",
            "%20yes%20",
            "%C2%A0true",
        )

        computeActual("CREATE TABLE $table (b BOOLEAN, id INTEGER) WITH (partitioned_by = ARRAY['b'])")
        try {
            val snapshotBefore = currentSnapshotId()
            for ((idx, badRaw) in invalidRawSegments.withIndex()) {
                val badFile = writeParquet(
                    baseDir.resolve("bad_$idx").resolve("b=$badRaw").resolve("bad.parquet"),
                    "SELECT ${idx + 2} AS id",
                )

                // Confirm actual DuckDB rejects the exact same file.
                assertThatThrownBy {
                    queryDuckdb(
                        "SELECT b FROM read_parquet('${badFile.toAbsolutePath()}', " +
                            "hive_partitioning=true, hive_types={'b': 'BOOLEAN'})",
                    ) { it.getObject(1) }
                }.`as`("DuckDB must reject BOOLEAN Hive segment b=%s", badRaw)
                    .isInstanceOf(SQLException::class.java)

                // Single-file refusal in Trino.
                assertTrinoExceptionThrownBy {
                    addHiveFiles(tableName, listOf(badFile))
                }.`as`("Trino add_files must reject BOOLEAN Hive segment b=%s", badRaw)
                    .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                    .hasMessageContaining("Invalid hive partition value")

                // Mixed-batch atomicity in both orders: valid+invalid and invalid+valid.
                for (batch in listOf(listOf(validFile, badFile), listOf(badFile, validFile))) {
                    assertTrinoExceptionThrownBy {
                        addHiveFiles(tableName, batch)
                    }.`as`("Mixed batch must fail atomically for b=%s", badRaw)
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

    @Test
    fun legacyInvalidBooleanPrunesConservativelyAndFailsLoudlyOnProjection() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_bool_legacy")
        val tableName = "rv16_bool_legacy"

        // Each legacy invalid BOOLEAN case (Unicode long-s "fal%C5%BFe" / "falſe", unsupported "on",
        // and whitespace-padded "%20true%20") is tested alongside a valid b=true file so we verify
        // BOTH conservative pruning (not dropped under WHERE b = false OR WHERE b = true) AND loud
        // projection failure (never silently coerced to false or NULL).
        val legacyCases = listOf(
            Triple("long_s", "fal%C5%BFe", "fal\u017Fe"),
            Triple("on_word", "on", "on"),
            Triple("padded", "%20true%20", " true "),
        )
        for ((tag, badRawSegment, badCatalogValue) in legacyCases) {
            val caseTableName = "${tableName}_$tag"
            val caseTable = "test_schema.$caseTableName"
            val validTrueFile = writeParquet(baseDir.resolve(tag).resolve("ok_true").resolve("b=true").resolve("ok.parquet"), "SELECT 1 AS id")
            val seedFile = writeParquet(baseDir.resolve(tag).resolve("seed").resolve("b=false").resolve("bad.parquet"), "SELECT 2 AS id")
            val legacyBadFile = writeParquet(baseDir.resolve(tag).resolve("legacy").resolve("b=$badRawSegment").resolve("bad.parquet"), "SELECT 2 AS id")

            computeActual("CREATE TABLE $caseTable (b BOOLEAN, id INTEGER) WITH (partitioned_by = ARRAY['b'])")
            try {
                addHiveFiles(caseTableName, listOf(validTrueFile, seedFile))
                rewriteDataFilePathAndPartitionValue(
                    caseTableName,
                    seedFile.toAbsolutePath().toString(),
                    legacyBadFile.toAbsolutePath().toString(),
                    badCatalogValue,
                )

                // Unfiltered read of id (not projecting b) succeeds across both files.
                assertScan("SELECT id FROM $caseTable", setOf(1, 2), expectedSplits = 2L)

                // Pruning MUST retain the invalid legacy file conservatively under BOTH b = false
                // (where validTrueFile is pruned, leaving ONLY the legacy file!) AND b = true;
                // Trino's residual/projection then fails loudly instead of silently returning
                // false/NULL or silently dropping the legacy file.
                assertTrinoExceptionThrownBy {
                    computeActual("SELECT id FROM $caseTable WHERE b = false")
                }.`as`("Legacy %s must be retained for WHERE b = false and fail loudly on projection", tag)
                    .hasErrorCode(GENERIC_INTERNAL_ERROR)
                    .hasMessageContaining("Invalid")

                assertTrinoExceptionThrownBy {
                    computeActual("SELECT id FROM $caseTable WHERE b = true")
                }.`as`("Legacy %s must be retained for WHERE b = true and fail loudly on projection", tag)
                    .hasErrorCode(GENERIC_INTERNAL_ERROR)
                    .hasMessageContaining("Invalid")

                assertTrinoExceptionThrownBy {
                    computeActual("SELECT id, b FROM $caseTable WHERE id = 2")
                }.`as`("Legacy %s projection must fail loudly", tag)
                    .hasErrorCode(GENERIC_INTERNAL_ERROR)
                    .hasMessageContaining("Invalid")
            }
            finally {
                tryDropTable(caseTable)
            }
        }

        // Direct shared pruner contract: invalid BOOLEAN text never matches silently and throws
        // in parseIdentity so DucklakePartitionPruner catches and retains conservatively.
        for (bad in listOf("fal\u017Fe", "FAL\u017FE", "ye\u017F", "on", "off", " true ", "01")) {
            assertThatThrownBy {
                DucklakePartitionPruner.identityPartitionValueMatchesDomain(
                    BOOLEAN, bad, Domain.singleValue(BOOLEAN, false), "boolean", isHivePartition = true,
                )
            }.isInstanceOf(IllegalArgumentException::class.java)
            assertThatThrownBy {
                DucklakePartitionPruner.identityPartitionValueMatchesDomain(
                    BOOLEAN, bad, Domain.singleValue(BOOLEAN, true), "boolean", isHivePartition = true,
                )
            }.isInstanceOf(IllegalArgumentException::class.java)
        }
    }

    private fun rewriteDataFilePathAndPartitionValue(
        tableName: String,
        oldPath: String,
        newPath: String,
        newPartitionValue: String,
    ) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            val fileId = conn.prepareStatement(
                "SELECT df.data_file_id FROM ducklake_data_file df " +
                    "JOIN ducklake_table t ON t.table_id = df.table_id " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL AND df.path = ?",
            ).use { ps ->
                ps.setString(1, tableName)
                ps.setString(2, oldPath)
                ps.executeQuery().use { rs ->
                    assertThat(rs.next()).isTrue()
                    rs.getLong(1)
                }
            }
            conn.prepareStatement("UPDATE ducklake_data_file SET path = ? WHERE data_file_id = ?").use { ps ->
                ps.setString(1, newPath)
                ps.setLong(2, fileId)
                assertThat(ps.executeUpdate()).isEqualTo(1)
            }
            conn.prepareStatement(
                "UPDATE ducklake_file_partition_value SET partition_value = ? WHERE data_file_id = ? AND partition_key_index = 0",
            ).use { ps ->
                ps.setString(1, newPartitionValue)
                ps.setLong(2, fileId)
                assertThat(ps.executeUpdate()).isEqualTo(1)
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

    private fun currentSnapshotId(): Long {
        val isolated = getIsolatedCatalog()
        return DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery("SELECT MAX(snapshot_id) FROM ducklake_snapshot").use { rs ->
                    assertThat(rs.next()).isTrue()
                    rs.getLong(1)
                }
            }
        }
    }

    private fun assertScan(sql: String, expected: Set<Int>, expectedSplits: Long) {
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("rows of %s", sql).isEqualTo(expected)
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
