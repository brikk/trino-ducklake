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

import io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

/**
 * Cross-engine regressions for `uint128` (`UHUGEINT`) MAP key validation:
 *  - requires strict canonical base-10 keys (no leading zeros like `'01'` or `'00'`) and rejects
 *    duplicate canonical keys (`'1'` vs `'01'`) recursively wherever maps occur (top-level maps,
 *    maps in structs/arrays/map values, and composite map keys containing `uint128`),
 *  - preserves valid unique canonical keys including `0` and `2^128 - 1` across Trino and DuckDB,
 *  - leaves zero partial files or catalog snapshots on failure,
 *  - keeps `add_files` refusal for `MAP(UHUGEINT, ...)` unchanged.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeUint128MapKeyCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "uint128-map-key-cross-engine"

    @Test
    fun uint128MapKeysRequireStrictCanonicalUniqueKeysRecursivelyAndAddFilesRefusalUnchanged() {
        val maxU128 = "340282366920938463463374607431768211455"
        val tableName = "rv19a_u128_map_keys"
        val table = "test_schema.$tableName"
        val addFilesTargetName = "rv19b_u128_map_add_files"
        val addFilesTarget = "test_schema.$addFilesTargetName"
        val dir = getIsolatedCatalog().dataDir.parent.resolve("uint128_map_key_fixtures")
        Files.createDirectories(dir)
        try {
            duckdb(
                "CREATE TABLE ducklake_db.$table (" +
                    "id INTEGER, " +
                    "m MAP(UHUGEINT, INTEGER), " +
                    "nested_row STRUCT(m MAP(UHUGEINT, INTEGER)), " +
                    "nested_arr MAP(UHUGEINT, INTEGER)[], " +
                    "nested_map MAP(VARCHAR, MAP(UHUGEINT, INTEGER)), " +
                    "comp MAP(STRUCT(u UHUGEINT, tag VARCHAR), INTEGER))",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                    "schema => 'test_schema', table_name => '$tableName')",
            )

            // Valid unique canonical keys (0, 1, max uint128), NULL values, empty maps, and NULL containers.
            computeActual(
                "INSERT INTO $table VALUES " +
                    "(1, " +
                    "MAP(ARRAY['0', '1', '$maxU128'], ARRAY[10, 20, 30]), " +
                    "CAST(ROW(MAP(ARRAY['0', '$maxU128'], ARRAY[1, NULL])) AS ROW(m MAP(VARCHAR, INTEGER))), " +
                    "ARRAY[MAP(ARRAY['0', '1'], ARRAY[100, 200]), MAP(), NULL], " +
                    "MAP(ARRAY['a', 'b'], ARRAY[MAP(ARRAY['0', '$maxU128'], ARRAY[7, 8]), MAP()]), " +
                    "MAP(ARRAY[CAST(ROW('0', 'a') AS ROW(u VARCHAR, tag VARCHAR)), " +
                    "CAST(ROW('1', 'a') AS ROW(u VARCHAR, tag VARCHAR)), " +
                    "CAST(ROW('1', 'b') AS ROW(u VARCHAR, tag VARCHAR)), " +
                    "CAST(ROW('$maxU128', 'z') AS ROW(u VARCHAR, tag VARCHAR))], ARRAY[1, 2, 3, 4])), " +
                    "(2, MAP(), CAST(ROW(MAP()) AS ROW(m MAP(VARCHAR, INTEGER))), ARRAY[], MAP(), MAP()), " +
                    "(3, NULL, NULL, NULL, NULL, NULL)",
            )
            assertRowsWrittenToParquet(tableName)

            // Both Trino and DuckDB read back the exact unique canonical keys including 0 and max uint128.
            assertThat(computeScalar("SELECT element_at(m, '0') FROM $table WHERE id = 1")).isEqualTo(10)
            assertThat(computeScalar("SELECT element_at(m, '$maxU128') FROM $table WHERE id = 1")).isEqualTo(30)
            assertDuckdbLong("SELECT m[0::UHUGEINT]::BIGINT FROM ducklake_db.$table WHERE id = 1", 10L)
            assertDuckdbLong("SELECT m[1::UHUGEINT]::BIGINT FROM ducklake_db.$table WHERE id = 1", 20L)
            assertDuckdbLong("SELECT m[$maxU128::UHUGEINT]::BIGINT FROM ducklake_db.$table WHERE id = 1", 30L)
            assertDuckdbLong("SELECT nested_row.m[0::UHUGEINT]::BIGINT FROM ducklake_db.$table WHERE id = 1", 1L)
            assertDuckdbLong("SELECT nested_arr[1][1::UHUGEINT]::BIGINT FROM ducklake_db.$table WHERE id = 1", 200L)
            assertDuckdbLong("SELECT nested_map['a'][$maxU128::UHUGEINT]::BIGINT FROM ducklake_db.$table WHERE id = 1", 8L)
            assertDuckdbLong("SELECT comp[{'u': $maxU128::UHUGEINT, 'tag': 'z'}]::BIGINT FROM ducklake_db.$table WHERE id = 1", 4L)

            val snapBeforeReject = currentSnapshotId()
            val filesBeforeReject = allParquetFilesInDataDir()

            // Reject duplicate canonical keys across leading-zero forms AND single non-canonical keys everywhere.
            val badMapKeyInserts = listOf(
                "Duplicate canonical" to "INSERT INTO $table VALUES (10, MAP(ARRAY['1', '01'], ARRAY[1, 2]), NULL, NULL, NULL, NULL)",
                "Duplicate canonical" to "INSERT INTO $table VALUES (11, MAP(ARRAY['01', '1'], ARRAY[1, 2]), NULL, NULL, NULL, NULL)",
                "Duplicate canonical" to "INSERT INTO $table VALUES (12, MAP(ARRAY['0', '00'], ARRAY[1, 2]), NULL, NULL, NULL, NULL)",
                "Non-canonical" to "INSERT INTO $table VALUES (13, MAP(ARRAY['01'], ARRAY[1]), NULL, NULL, NULL, NULL)",
                "Non-canonical" to "INSERT INTO $table VALUES (14, MAP(ARRAY['00'], ARRAY[1]), NULL, NULL, NULL, NULL)",
                "Non-canonical" to "INSERT INTO $table VALUES (15, MAP(ARRAY['0$maxU128'], ARRAY[1]), NULL, NULL, NULL, NULL)",
                "Duplicate canonical" to "INSERT INTO $table VALUES (16, NULL, CAST(ROW(MAP(ARRAY['1', '01'], ARRAY[1, 2])) AS ROW(m MAP(VARCHAR, INTEGER))), NULL, NULL, NULL)",
                "Non-canonical" to "INSERT INTO $table VALUES (17, NULL, CAST(ROW(MAP(ARRAY['01'], ARRAY[1])) AS ROW(m MAP(VARCHAR, INTEGER))), NULL, NULL, NULL)",
                "Non-canonical" to "INSERT INTO $table VALUES (18, NULL, NULL, ARRAY[MAP(ARRAY['01'], ARRAY[1])], NULL, NULL)",
                "Duplicate canonical" to "INSERT INTO $table VALUES (19, NULL, NULL, NULL, MAP(ARRAY['x'], ARRAY[MAP(ARRAY['1', '01'], ARRAY[1, 2])]), NULL)",
                "Non-canonical" to "INSERT INTO $table VALUES (20, NULL, NULL, NULL, MAP(ARRAY['x'], ARRAY[MAP(ARRAY['01'], ARRAY[1])]), NULL)",
                "Duplicate canonical" to "INSERT INTO $table VALUES (21, NULL, NULL, NULL, NULL, MAP(ARRAY[CAST(ROW('1', 'a') AS ROW(u VARCHAR, tag VARCHAR)), CAST(ROW('01', 'a') AS ROW(u VARCHAR, tag VARCHAR))], ARRAY[1, 2]))",
                "Non-canonical" to "INSERT INTO $table VALUES (22, NULL, NULL, NULL, NULL, MAP(ARRAY[CAST(ROW('01', 'a') AS ROW(u VARCHAR, tag VARCHAR))], ARRAY[1]))",
            )
            for ((expectedMessage, sql) in badMapKeyInserts) {
                assertTrinoExceptionThrownBy { computeActual(sql) }
                    .`as`("reject uint128 map key INSERT: %s", sql)
                    .hasErrorCode(INVALID_ARGUMENTS)
                    .hasMessageContaining(expectedMessage)
            }
            for (badKey in listOf("-1", "340282366920938463463374607431768211456", "abc")) {
                assertTrinoExceptionThrownBy {
                    computeActual("INSERT INTO $table VALUES (23, MAP(ARRAY['$badKey'], ARRAY[1]), NULL, NULL, NULL, NULL)")
                }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                    .hasMessageContaining("out of range for DuckLake uint128")
            }
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeReject)
            assertThat(allParquetFilesInDataDir()).isEqualTo(filesBeforeReject)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table", 3L)

            // UPDATE and MERGE reject non-canonical and duplicate canonical uint128 map keys with zero data files / snapshots.
            val dataFilesBeforeMutations = allDataParquetFilesInDataDir()
            val deleteRowsBeforeMutations = catalogDeleteFileCount()
            assertTrinoExceptionThrownBy {
                computeActual("UPDATE $table SET m = MAP(ARRAY['1', '01'], ARRAY[1, 2]) WHERE id = 1")
            }.hasErrorCode(INVALID_ARGUMENTS).hasMessageContaining("Duplicate canonical")
            assertTrinoExceptionThrownBy {
                computeActual(
                    "MERGE INTO $table t USING (VALUES (99, '01')) AS src(id, k) ON t.id = src.id " +
                        "WHEN NOT MATCHED THEN INSERT (id, m, nested_row, nested_arr, nested_map, comp) " +
                        "VALUES (src.id, MAP(ARRAY[src.k], ARRAY[1]), NULL, NULL, NULL, NULL)",
                )
            }.hasErrorCode(INVALID_ARGUMENTS).hasMessageContaining("Non-canonical")
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeReject)
            assertThat(allDataParquetFilesInDataDir()).isEqualTo(dataFilesBeforeMutations)
            assertThat(catalogDeleteFileCount()).isEqualTo(deleteRowsBeforeMutations)

            // add_files refusal for MAP(UHUGEINT, INTEGER) remains unchanged even for canonical VARCHAR keys.
            duckdb("CREATE TABLE ducklake_db.$addFilesTarget (m MAP(UHUGEINT, INTEGER))")
            val canonicalVarcharMap = writeDuckdbParquet(
                dir.resolve("u128_map_canonical_varchar.parquet"),
                "SELECT MAP(['0', '$maxU128'], [1, 2]) AS m",
            )
            val dupVarcharMap = writeDuckdbParquet(
                dir.resolve("u128_map_dup_varchar.parquet"),
                "SELECT MAP(['1', '01'], [1, 2]) AS m",
            )
            val snapBeforeAddFiles = currentSnapshotId()
            assertTrinoExceptionThrownBy { addFiles(addFilesTargetName, canonicalVarcharMap) }
                .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            assertTrinoExceptionThrownBy { addFiles(addFilesTargetName, dupVarcharMap) }
                .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeAddFiles)
            assertThat(computeScalar("SELECT count(*) FROM test_schema.\"$addFilesTargetName\$files\"")).isEqualTo(0L)
        }
        finally {
            tryDropTable(addFilesTarget)
            tryDropTable(table)
        }
    }

    private fun duckdb(vararg statements: String) {
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { stmt ->
                for (sql in statements) {
                    stmt.execute(sql)
                }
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
                "files => ARRAY[$arrayLiteral])",
        )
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

    private fun allParquetFilesInDataDir(): Set<Path> {
        val root = getIsolatedCatalog().dataDir
        if (!Files.exists(root)) {
            return emptySet()
        }
        return Files.walk(root).use { walk ->
            walk.filter { Files.isRegularFile(it) && it.fileName.toString().endsWith(".parquet") }
                .map { it.toAbsolutePath().normalize() }
                .toList()
                .toSet()
        }
    }

    private fun allDataParquetFilesInDataDir(): Set<Path> =
        allParquetFilesInDataDir().filterNot { it.fileName.toString().startsWith("ducklake-delete-") }.toSet()

    private fun catalogDeleteFileCount(): Long {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery("SELECT count(*) FROM ducklake_delete_file").use { rs ->
                    assertThat(rs.next()).isTrue()
                    return rs.getLong(1)
                }
            }
        }
    }
}
