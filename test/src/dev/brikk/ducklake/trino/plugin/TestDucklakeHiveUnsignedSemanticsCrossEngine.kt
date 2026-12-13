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
import java.math.BigInteger
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.sql.SQLException

/**
 * Cross-engine regressions pinning DuckDB 2.0.1 unsigned `TrySimpleIntegerCast` semantics across
 * `UTINYINT` (`uint8`), `USMALLINT` (`uint16`), `UINTEGER` (`uint32`), and `UBIGINT` (`uint64`)
 * Hive partitions — while preserving explicitly strict `uint128` unchanged:
 *  - Accepts valid DuckDB forms (`p=1e2` -> `100`, `p=1.5` -> `2`, underscores, fractional/exponent
 *    rounding, `0x`/`0b`, `-0`/`-000`, `> Long.MAX_VALUE` `UBIGINT`) identically across Trino and
 *    DuckDB on the exact same files with split pruning and filters.
 *  - Rejects negative fractional/exponent/underscore/trailing-space zeros (`-0.0`, `-0.4`, `-0e0`,
 *    `-0_0`, `-0%20`), rounding overflows (`255.5`, `65535.5`, `4294967295.5`,
 *    `18446744073709551615.5`), hex/binary overflows/trailing spaces, and Unicode digits atomically
 *    in single and mixed valid+invalid batches (`INVALID_PROCEDURE_ARGUMENT`, 0 files, unchanged snapshot).
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeHiveUnsignedSemanticsCrossEngine : AbstractDucklakeCrossEngineTest() {

    override fun isolatedCatalogName(): String = "hive_unsigned_semantics"

    @Test
    fun unsignedWidthsMatchDuckdbExponentsRoundingHexBinaryAndAtomicity() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_unsigned_duckdb_semantics")

        val commonValid = listOf(
            "1e2" to "100",
            "1e0_2" to "100",
            "1.5" to "2",
            "1.4" to "1",
            ".5" to "1",
            "12." to "12",
            "15e-1" to "2",
            "15.9e-1" to "2",
            "14.9e-1" to "1",
            "1_2.5" to "13",
            "%2042%20" to "42",
            "0x1_0" to "16",
            "%200x10" to "16",
            "0b10_10" to "10",
            "-0" to "0",
            "-000" to "0",
            "%20-0" to "0",
        )
        val commonInvalid = listOf(
            "-0.0", "-0.4", "-0.5", "-0e0", "-0_0", "-0%20",
            "-1", "-0x10", "+0x10", "0x10%20", "0b10%20",
            "0e32768", "1e-32769", "４２", "٤٢",
        )

        verifyUnsignedWidth(
            baseDir.resolve("u8"), "u8", "UTINYINT", isU64 = false,
            validPairs = commonValid + listOf("255.4" to "255", "0xff" to "255"),
            invalidRaws = commonInvalid + listOf("255.5", "256", "0x100", "1_000"),
            extraFilter = "p = 255" to setOf(18, 19),
            duckExtraFilter = "p = 255",
        )
        verifyUnsignedWidth(
            baseDir.resolve("u16"), "u16", "USMALLINT", isU64 = false,
            validPairs = commonValid + listOf("1_000" to "1000", "65535.4" to "65535", "0xffff" to "65535"),
            invalidRaws = commonInvalid + listOf("65535.5", "65536", "0x10000"),
            extraFilter = "p = 65535" to setOf(19, 20),
            duckExtraFilter = "p = 65535",
        )
        verifyUnsignedWidth(
            baseDir.resolve("u32"), "u32", "UINTEGER", isU64 = false,
            validPairs = commonValid + listOf("4294967295.4" to "4294967295", "0xffffffff" to "4294967295"),
            invalidRaws = commonInvalid + listOf("4294967295.5", "4294967296", "0x100000000"),
            extraFilter = "p = 4294967295" to setOf(18, 19),
            duckExtraFilter = "p = 4294967295",
        )
        verifyUnsignedWidth(
            baseDir.resolve("u64"), "u64", "UBIGINT", isU64 = true,
            validPairs = commonValid + listOf(
                "1e19" to "10000000000000000000",
                "18446744073709551615.4" to "18446744073709551615",
                "1.8446744073709551615e19" to "18446744073709551615",
                "1.84467440737095516155e19" to "18446744073709551615",
                "0xffffffffffffffff" to "18446744073709551615",
                "0.00000000000000000005e19" to "1",
            ),
            invalidRaws = commonInvalid + listOf(
                "18446744073709551615.5", "18446744073709551616", "2e19", "0x10000000000000000",
            ),
            extraFilter = "p = DECIMAL '18446744073709551615'" to setOf(19, 20, 21, 22),
            duckExtraFilter = "p = 18446744073709551615::UBIGINT",
        )
    }

    @Test
    fun uint128RemainsExplicitlyStrictDigitsOnly() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_uint128_strict_ctrl")
        val maxU128 = DucklakePartitionComputer.UINT128_MAX_LITERAL
        val validFiles = listOf(
            writeParquet(baseDir.resolve("ok_1").resolve("p=00042").resolve("ok.parquet"), "SELECT 1 AS id"),
            writeParquet(baseDir.resolve("ok_2").resolve("p=$maxU128").resolve("ok.parquet"), "SELECT 2 AS id"),
        )
        val tableName = "rv16_u128_strict"
        val table = "test_schema.$tableName"
        createDuckdbTable("CREATE TABLE ducklake_db.$table (p UHUGEINT, id INTEGER)")
        createDuckdbTable("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (p)")
        try {
            val snapshotBefore = currentSnapshotId()
            val strictRejects = listOf("1e2", "1.5", "1_000", "0x10", "0b10", "-0", "+1", "４２", "340282366920938463463374607431768211456")
            for ((idx, bad) in strictRejects.withIndex()) {
                val badFile = writeParquet(baseDir.resolve("bad_$idx").resolve("p=$bad").resolve("bad.parquet"), "SELECT ${idx + 10} AS id")
                assertTrinoAtomicRefusal(tableName, validFiles.first(), badFile, "uint128", bad)
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$tableName\$files\"")).isEqualTo(0L)
            assertThat(currentSnapshotId()).isEqualTo(snapshotBefore)

            addHiveFiles(tableName, validFiles)
            val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
                .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as String) }
            val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") {
                it.getInt(1) to it.getString(2)
            }
            assertThat(trinoRows).containsExactly(1 to "42", 2 to maxU128)
            assertThat(duckRows).containsExactly(1 to "42", 2 to maxU128)
        }
        finally {
            tryDropTable(table)
        }
    }

    private fun verifyUnsignedWidth(
        dir: Path,
        tag: String,
        duckdbType: String,
        isU64: Boolean,
        validPairs: List<Pair<String, String>>,
        invalidRaws: List<String>,
        extraFilter: Pair<String, Set<Int>>,
        duckExtraFilter: String,
    ) {
        val validFiles = validPairs.mapIndexed { idx, (raw, _) ->
            writeParquet(dir.resolve("ok_$idx").resolve("p=$raw").resolve("ok.parquet"), "SELECT ${idx + 1} AS id")
        }
        val expectedRows = validPairs.mapIndexed { idx, (_, exp) -> (idx + 1) to exp }
        val expected100 = expectedRows.filter { it.second == "100" }.mapTo(linkedSetOf()) { it.first }
        val expected2 = expectedRows.filter { it.second == "2" }.mapTo(linkedSetOf()) { it.first }
        val expected16 = expectedRows.filter { it.second == "16" }.mapTo(linkedSetOf()) { it.first }
        val expected0 = expectedRows.filter { it.second == "0" }.mapTo(linkedSetOf()) { it.first }
        fun trinoEq(lit: String) = if (isU64) "p = DECIMAL '$lit'" else "p = $lit"

        for ((regTag, useDuckdb) in listOf("trino" to false, "duckdb" to true)) {
            val tableName = "rv16_usem_${tag}_$regTag"
            val table = "test_schema.$tableName"
            createDuckdbTable("CREATE TABLE ducklake_db.$table (p $duckdbType, id INTEGER)")
            createDuckdbTable("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (p)")
            try {
                if (useDuckdb) addDuckdbHiveFiles(tableName, validFiles) else addHiveFiles(tableName, validFiles)
                val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to normalizeNum(it.getField(1)) }
                val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") {
                    it.getInt(1) to normalizeNum(it.getObject(2))
                }
                assertThat(trinoRows).`as`("Trino %s (%s)", duckdbType, regTag).containsExactlyElementsOf(expectedRows)
                assertThat(duckRows).`as`("DuckDB %s (%s)", duckdbType, regTag).containsExactlyElementsOf(expectedRows)

                assertScan("SELECT id FROM $table WHERE ${trinoEq("100")}", expected100, expected100.size.toLong())
                assertScan("SELECT id FROM $table WHERE ${trinoEq("2")}", expected2, expected2.size.toLong())
                assertScan("SELECT id FROM $table WHERE ${trinoEq("16")}", expected16, expected16.size.toLong())
                assertScan("SELECT id FROM $table WHERE ${trinoEq("0")}", expected0, expected0.size.toLong())
                assertScan("SELECT id FROM $table WHERE ${extraFilter.first}", extraFilter.second, extraFilter.second.size.toLong())

                assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = 100") { it.getInt(1) }.toSet())
                    .isEqualTo(expected100)
                assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = 2") { it.getInt(1) }.toSet())
                    .isEqualTo(expected2)
                assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE $duckExtraFilter") { it.getInt(1) }.toSet())
                    .isEqualTo(extraFilter.second)
            }
            finally {
                tryDropTable(table)
            }
        }

        val rejTableName = "rv16_usem_rej_$tag"
        val rejTable = "test_schema.$rejTableName"
        createDuckdbTable("CREATE TABLE ducklake_db.$rejTable (p $duckdbType, id INTEGER)")
        createDuckdbTable("ALTER TABLE ducklake_db.$rejTable SET PARTITIONED BY (p)")
        try {
            val snapshotBefore = currentSnapshotId()
            for ((idx, bad) in invalidRaws.withIndex()) {
                val badFile = writeParquet(dir.resolve("bad_$idx").resolve("p=$bad").resolve("bad.parquet"), "SELECT ${idx + 100} AS id")
                assertThatThrownBy { addDuckdbHiveFiles(rejTableName, listOf(badFile)) }
                    .`as`("DuckLake must reject %s '%s'", duckdbType, bad)
                    .isInstanceOf(SQLException::class.java)
                assertTrinoAtomicRefusal(rejTableName, validFiles.first(), badFile, duckdbType, bad)
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$rejTableName\$files\"")).isEqualTo(0L)
            assertThat(currentSnapshotId()).isEqualTo(snapshotBefore)
            assertThat(computeScalar("SELECT count(*) FROM $rejTable")).isEqualTo(0L)
        }
        finally {
            tryDropTable(rejTable)
        }
    }

    private fun assertTrinoAtomicRefusal(
        tableName: String,
        validFile: Path,
        badFile: Path,
        typeLabel: String,
        rawValue: String,
    ) {
        assertTrinoExceptionThrownBy { addHiveFiles(tableName, listOf(badFile)) }
            .`as`("Trino add_files must reject %s '%s'", typeLabel, rawValue)
            .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            .hasMessageContaining("Invalid hive partition value")
        for (batch in listOf(listOf(validFile, badFile), listOf(badFile, validFile))) {
            assertTrinoExceptionThrownBy { addHiveFiles(tableName, batch) }
                .`as`("Mixed batch must fail atomically for %s '%s'", typeLabel, rawValue)
                .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                .hasMessageContaining("Invalid hive partition value")
        }
    }

    private fun normalizeNum(value: Any?): String = when (value) {
        is BigDecimal -> value.toBigIntegerExact().toString()
        is BigInteger -> value.toString()
        is Number -> value.toLong().toString()
        else -> value.toString()
    }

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
