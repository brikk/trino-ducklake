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
 * Cross-engine regressions pinning catalog `int128` (`HUGEINT` in DuckDB, mapped to Trino
 * `DECIMAL(38, 0)`) Hive partition semantics against DuckDB/DuckLake 2.0.1:
 *  - Values outside DuckDB's 128-bit range OR valid in `HUGEINT` (`|x| >= 10^38`) but outside
 *    Trino's `DECIMAL(38, 0)` range fail loudly and atomically on `add_files` and fail loudly on
 *    worker projection of DuckDB-registered files rather than corrupting values.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeHiveInt128CrossEngine : AbstractDucklakeCrossEngineTest() {

    override fun isolatedCatalogName(): String = "hive_int128"

    @Test
    fun int128HivePartitionsMatchDuckdbHugeintWhilePreservingDecimal38Semantics() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_int128_semantics")
        val tenTo37 = "1${"0".repeat(37)}"
        val maxDec38 = "9".repeat(38)

        val validCases = listOf(
            1 to ("1" to "1"), 2 to ("0" to "0"), 3 to ("-1" to "-1"), 4 to ("001" to "1"),
            5 to (tenTo37 to tenTo37), 6 to ("-$tenTo37" to "-$tenTo37"),
            7 to (maxDec38 to maxDec38), 8 to ("-$maxDec38" to "-$maxDec38"),
        )
        val validFiles = validCases.map { (id, pair) ->
            writeParquet(baseDir.resolve("ok_$id").resolve("p=${pair.first}").resolve("ok.parquet"), "SELECT $id AS id")
        }
        val expectedRows = validCases.map { (id, pair) -> id to pair.second }

        for ((regTag, useDuckdb) in listOf("trino" to false, "duckdb" to true)) {
            val tableName = "rv16_int128_$regTag"
            val table = "test_schema.$tableName"
            createDuckdbTable("CREATE TABLE ducklake_db.$table (p HUGEINT, id INTEGER)")
            createDuckdbTable("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (p)")
            try {
                if (useDuckdb) addDuckdbHiveFiles(tableName, validFiles) else addHiveFiles(tableName, validFiles)
                val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to formatNumeric(it.getField(1)) }
                val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") {
                    it.getInt(1) to it.getString(2)
                }
                assertThat(trinoRows).`as`("Trino int128 rows (%s)", regTag).containsExactlyElementsOf(expectedRows)
                assertThat(duckRows).`as`("DuckDB HUGEINT rows (%s)", regTag).containsExactlyElementsOf(expectedRows)

                assertScan("SELECT id FROM $table WHERE p = 1", expectedIds = setOf(1, 4), expectedSplits = 2L)
                assertScan("SELECT id FROM $table WHERE p = 0", expectedIds = setOf(2), expectedSplits = 1L)
                assertScan("SELECT id FROM $table WHERE p = -1", expectedIds = setOf(3), expectedSplits = 1L)
                assertScan("SELECT id FROM $table WHERE p = DECIMAL '$tenTo37'", expectedIds = setOf(5), expectedSplits = 1L)

                assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = 1") { it.getInt(1) }.toSet())
                    .isEqualTo(setOf(1, 4))
                assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = 0") { it.getInt(1) }.toSet())
                    .isEqualTo(setOf(2))
            }
            finally {
                tryDropTable(table)
            }
        }

    }

    @Test
    fun int128RejectsInvalidHugeintAndDecimal38OverflowAtomicallyAndOnProjection() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_int128_rejections")
        val validFile = writeParquet(baseDir.resolve("ok").resolve("p=42").resolve("ok.parquet"), "SELECT 1 AS id")

        // 1. Invalid in BOTH DuckDB HUGEINT and Trino.
        val duckdbInvalid = listOf(
            "170141183460469231731687303715884105728",
            "-170141183460469231731687303715884105729",
            "170141183460469231731687303715884105727.5",
            "-170141183460469231731687303715884105728.5",
            "0.2${"0".repeat(38)}",
            "2e38",
            "-0x10",
            "0x10%20",
            "４２",
            "٤٢",
        )
        // 2. Valid in DuckDB HUGEINT (|x| >= 10^38) but outside Trino DECIMAL(38, 0): Trino must fail loud!
        val trinoRejected = listOf("1.5", "0x1_0", "0b10", "1e2", "1_000",
            "1${"0".repeat(38)}",
            "-1${"0".repeat(38)}",
            "${"9".repeat(38)}.5",
            "-${"9".repeat(38)}.5",
            "170141183460469231731687303715884105727",
            "-170141183460469231731687303715884105728",
        )

        val tableName = "rv16_int128_rej"
        val table = "test_schema.$tableName"
        createDuckdbTable("CREATE TABLE ducklake_db.$table (p HUGEINT, id INTEGER)")
        createDuckdbTable("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (p)")
        try {
            val snapshotBefore = currentSnapshotId()
            for ((idx, bad) in duckdbInvalid.withIndex()) {
                val badFile = writeParquet(baseDir.resolve("dinvalid_$idx").resolve("p=$bad").resolve("bad.parquet"), "SELECT ${idx + 10} AS id")
                assertThatThrownBy { addDuckdbHiveFiles(tableName, listOf(badFile)) }
                    .`as`("DuckLake must reject HUGEINT '%s'", bad)
                    .isInstanceOf(SQLException::class.java)
                assertTrinoAtomicRefusal(tableName, validFile, badFile, bad)
            }
            for ((idx, over) in trinoRejected.withIndex()) {
                val overFile = writeParquet(baseDir.resolve("tover_$idx").resolve("p=$over").resolve("bad.parquet"), "SELECT ${idx + 50} AS id")
                assertTrinoAtomicRefusal(tableName, validFile, overFile, over)
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$tableName\$files\"")).isEqualTo(0L)
            assertThat(currentSnapshotId()).isEqualTo(snapshotBefore)
            assertThat(computeScalar("SELECT count(*) FROM $table")).isEqualTo(0L)

            // If DuckDB itself registers an extreme HUGEINT (10^38) outside Trino DECIMAL(38, 0),
            // Trino must fail loudly on projection instead of silently wrapping/corrupting the value.
            val extremeFile = writeParquet(baseDir.resolve("extreme").resolve("p=1${"0".repeat(38)}").resolve("ext.parquet"), "SELECT 99 AS id")
            addDuckdbHiveFiles(tableName, listOf(extremeFile))
            assertThat(queryDuckdb("SELECT id, p FROM ducklake_db.$table") { it.getInt(1) to it.getString(2) })
                .containsExactly(99 to "1${"0".repeat(38)}")
            assertTrinoExceptionThrownBy {
                computeActual("SELECT id, p FROM $table")
            }.hasErrorCode(GENERIC_INTERNAL_ERROR)
        }
        finally {
            tryDropTable(table)
        }
    }

    private fun assertTrinoAtomicRefusal(tableName: String, validFile: Path, badFile: Path, rawValue: String) {
        assertTrinoExceptionThrownBy { addHiveFiles(tableName, listOf(badFile)) }
            .`as`("Trino add_files must reject int128 '%s'", rawValue)
            .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            .hasMessageContaining("Invalid hive partition value")
        for (batch in listOf(listOf(validFile, badFile), listOf(badFile, validFile))) {
            assertTrinoExceptionThrownBy { addHiveFiles(tableName, batch) }
                .`as`("Mixed batch must fail atomically for int128 '%s'", rawValue)
                .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                .hasMessageContaining("Invalid hive partition value")
        }
    }

    private fun formatNumeric(value: Any?): String = (value as BigDecimal).toPlainString()

    private fun createDuckdbTable(sql: String) {
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt -> stmt.execute(sql) }
        }
    }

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
