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
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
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
 *  - scalar `uint128` MAP keys require strict canonical base-10 keys (no leading zeros like `'01'`
 *    or `'00'`) and unique canonical keys recursively wherever maps occur (top-level maps and maps
 *    nested inside structs, arrays, and map values),
 *  - composite MAP keys whose key subtree contains `uint128` (e.g. `MAP(STRUCT(u UHUGEINT, d INTERVAL), ...)`,
 *    `MAP(ARRAY(UHUGEINT), ...)`, `MAP(MAP(UHUGEINT, ...), ...)`) are refused before publication as
 *    `NOT_SUPPORTED` because complete DuckDB key equality over sibling types (such as `'1 day'` vs
 *    `'1 days'`) cannot be preserved, leaving zero files and zero snapshots,
 *  - valid unique canonical scalar keys (`0`, `1`, `2^128 - 1`), composite controls without
 *    `uint128` in the key, non-key `uint128` values, and `add_files` refusal remain intact.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeUint128MapKeyCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "uint128-map-key-cross-engine"

    @Test
    fun scalarUint128MapKeysRequireStrictCanonicalUniqueKeysRecursivelyAndAddFilesRefusalUnchanged() {
        val maxU128 = "340282366920938463463374607431768211455"
        val tableName = "rv19a_u128_scalar_map_keys"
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
                    "scalar_u128_nested_val MAP(UHUGEINT, STRUCT(u UHUGEINT, tag VARCHAR)))",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                    "schema => 'test_schema', table_name => '$tableName')",
            )

            // Valid unique canonical scalar keys (0, 1, max uint128), NULL values, empty maps, NULL containers,
            // and non-key uint128 value inside a scalar-uint128-keyed map.
            computeActual(
                "INSERT INTO $table VALUES " +
                    "(1, " +
                    "MAP(ARRAY['0', '1', '$maxU128'], ARRAY[10, 20, 30]), " +
                    "CAST(ROW(MAP(ARRAY['0', '$maxU128'], ARRAY[1, NULL])) AS ROW(m MAP(VARCHAR, INTEGER))), " +
                    "ARRAY[MAP(ARRAY['0', '1'], ARRAY[100, 200]), MAP(), NULL], " +
                    "MAP(ARRAY['a', 'b'], ARRAY[MAP(ARRAY['0', '$maxU128'], ARRAY[7, 8]), MAP()]), " +
                    "MAP(ARRAY['0', '$maxU128'], ARRAY[CAST(ROW('001', 'lead_ok_in_val') AS ROW(u VARCHAR, tag VARCHAR)), " +
                    "CAST(ROW('$maxU128', 'max') AS ROW(u VARCHAR, tag VARCHAR))])), " +
                    "(2, MAP(), CAST(ROW(MAP()) AS ROW(m MAP(VARCHAR, INTEGER))), ARRAY[], MAP(), MAP()), " +
                    "(3, NULL, NULL, NULL, NULL, NULL)",
            )
            assertRowsWrittenToParquet(tableName)

            assertThat(computeScalar("SELECT element_at(m, '0') FROM $table WHERE id = 1")).isEqualTo(10)
            assertThat(computeScalar("SELECT element_at(m, '$maxU128') FROM $table WHERE id = 1")).isEqualTo(30)
            assertDuckdbLong("SELECT m[0::UHUGEINT]::BIGINT FROM ducklake_db.$table WHERE id = 1", 10L)
            assertDuckdbLong("SELECT m[1::UHUGEINT]::BIGINT FROM ducklake_db.$table WHERE id = 1", 20L)
            assertDuckdbLong("SELECT m[$maxU128::UHUGEINT]::BIGINT FROM ducklake_db.$table WHERE id = 1", 30L)
            assertDuckdbLong("SELECT nested_row.m[0::UHUGEINT]::BIGINT FROM ducklake_db.$table WHERE id = 1", 1L)
            assertDuckdbLong("SELECT nested_arr[1][1::UHUGEINT]::BIGINT FROM ducklake_db.$table WHERE id = 1", 200L)
            assertDuckdbLong("SELECT nested_map['a'][$maxU128::UHUGEINT]::BIGINT FROM ducklake_db.$table WHERE id = 1", 8L)
            assertDuckdbLong("SELECT scalar_u128_nested_val[0::UHUGEINT].u::BIGINT FROM ducklake_db.$table WHERE id = 1", 1L)

            val snapBeforeReject = currentSnapshotId()
            val filesBeforeReject = allParquetFilesInDataDir()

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

            val dataFilesBeforeMutations = allDataParquetFilesInDataDir()
            val deleteRowsBeforeMutations = catalogDeleteFileCount()
            assertTrinoExceptionThrownBy {
                computeActual("UPDATE $table SET m = MAP(ARRAY['1', '01'], ARRAY[1, 2]) WHERE id = 1")
            }.hasErrorCode(INVALID_ARGUMENTS).hasMessageContaining("Duplicate canonical")
            assertTrinoExceptionThrownBy {
                computeActual(
                    "MERGE INTO $table t USING (VALUES (99, '01')) AS src(id, k) ON t.id = src.id " +
                        "WHEN NOT MATCHED THEN INSERT (id, m, nested_row, nested_arr, nested_map, scalar_u128_nested_val) " +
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

    @Test
    fun compositeUint128MapKeysRejectedAsNotSupportedWhileCompositeControlsSucceed() {
        val intervalCompName = "rv19a_comp_u128_interval"
        val intervalComp = "test_schema.$intervalCompName"
        val intervalCompMergeName = "rv19a_comp_u128_merge_delete"
        val intervalCompMerge = "test_schema.$intervalCompMergeName"
        val arrayCompName = "rv19a_comp_u128_array"
        val arrayComp = "test_schema.$arrayCompName"
        val nestedCompName = "rv19a_comp_u128_nested"
        val nestedComp = "test_schema.$nestedCompName"
        val controlCompName = "rv19a_comp_u8_control"
        val controlComp = "test_schema.$controlCompName"
        val nonKeyU128Name = "rv19a_nonkey_u128_control"
        val nonKeyU128 = "test_schema.$nonKeyU128Name"
        val dir = getIsolatedCatalog().dataDir.parent.resolve("uint128_comp_map_fixtures")
        Files.createDirectories(dir)
        try {
            // 1) Exact Sol regression: MAP(STRUCT(u UHUGEINT, d INTERVAL), INTEGER) with ROW('1', '1 day') vs ROW('1', '1 days').
            duckdb(
                "CREATE TABLE ducklake_db.$intervalComp (id INTEGER, comp MAP(STRUCT(u UHUGEINT, d INTERVAL), INTEGER))",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                    "schema => 'test_schema', table_name => '$intervalCompName')",
                "INSERT INTO ducklake_db.$intervalComp VALUES " +
                    "(1, MAP([{'u': 1::UHUGEINT, 'd': INTERVAL '1 day'}], [10])), " +
                    "(2, MAP([{'u': 2::UHUGEINT, 'd': INTERVAL '2 days'}], [20])), " +
                    "(3, MAP([{'u': 3::UHUGEINT, 'd': INTERVAL '3 days'}], [30]))",
            )
            // Schema-evolved table with composite uint128 MAP key column (existing file has no physical DOUBLE column,
            // allowing Trino MERGE's full-row scan to exercise delete-only MERGE end-to-end).
            duckdb(
                "CREATE TABLE ducklake_db.$intervalCompMerge (id INTEGER)",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                    "schema => 'test_schema', table_name => '$intervalCompMergeName')",
                "INSERT INTO ducklake_db.$intervalCompMerge VALUES (1), (2), (3)",
                "ALTER TABLE ducklake_db.$intervalCompMerge ADD COLUMN comp MAP(STRUCT(u UHUGEINT, d INTERVAL), INTEGER)",
            )
            duckdb(
                "CREATE TABLE ducklake_db.$arrayComp (id INTEGER, comp MAP(UHUGEINT[], INTEGER))",
                "CREATE TABLE ducklake_db.$nestedComp (id INTEGER, wrap STRUCT(comp MAP(STRUCT(u UHUGEINT, tag VARCHAR), INTEGER)))",
            )

            // Pure DELETE on DuckDB-populated composite uint128 MAP key table succeeds with zero new data files.
            val dataFilesBeforeDeletes = allDataParquetFilesInDataDir()
            computeActual("DELETE FROM $intervalComp WHERE id = 2")
            assertThat(allDataParquetFilesInDataDir()).isEqualTo(dataFilesBeforeDeletes)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$intervalComp", 2L)
            assertDuckdbLong("SELECT comp[{'u': 1::UHUGEINT, 'd': INTERVAL '1 day'}]::BIGINT FROM ducklake_db.$intervalComp WHERE id = 1", 10L)
            assertDuckdbLong("SELECT comp[{'u': 3::UHUGEINT, 'd': INTERVAL '3 days'}]::BIGINT FROM ducklake_db.$intervalComp WHERE id = 3", 30L)

            // Pure DELETE and delete-only MERGE (with an inactive WHEN NOT MATCHED THEN INSERT branch) succeed on
            // the composite uint128 MAP key table without constructing any insert sink or writing data files.
            computeActual("DELETE FROM $intervalCompMerge WHERE id = 1")
            computeActual(
                "MERGE INTO $intervalCompMerge t USING (VALUES (2)) AS src(id) ON t.id = src.id " +
                    "WHEN MATCHED THEN DELETE " +
                    "WHEN NOT MATCHED THEN INSERT (id, comp) VALUES (src.id, MAP(" +
                    "ARRAY[CAST(ROW('1', '1 day') AS ROW(u VARCHAR, d VARCHAR))], ARRAY[1]))",
            )
            assertThat(allDataParquetFilesInDataDir()).isEqualTo(dataFilesBeforeDeletes)
            assertThat(computeActual("SELECT id FROM $intervalCompMerge ORDER BY id").materializedRows.map { it.getField(0) })
                .containsExactly(3)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$intervalCompMerge", 1L)
            assertDuckdbLong("SELECT id::BIGINT FROM ducklake_db.$intervalCompMerge", 3L)

            val snapBeforeReject = currentSnapshotId()
            val filesBeforeReject = allParquetFilesInDataDir()

            // Exact ROW('1','1 day') vs ROW('1','1 days') INSERT, single-key INSERT, unmatched MERGE INSERT,
            // and nested/array shapes must fail with NOT_SUPPORTED before writing any file or advancing snapshots.
            assertTrinoExceptionThrownBy {
                computeActual(
                    "INSERT INTO $intervalComp VALUES (4, MAP(" +
                        "ARRAY[CAST(ROW('1', '1 day') AS ROW(u VARCHAR, d VARCHAR)), " +
                        "CAST(ROW('1', '1 days') AS ROW(u VARCHAR, d VARCHAR))], ARRAY[10, 20]))",
                )
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("composite MAP key")

            assertTrinoExceptionThrownBy {
                computeActual(
                    "INSERT INTO $intervalComp VALUES (5, MAP(" +
                        "ARRAY[CAST(ROW('1', '1 day') AS ROW(u VARCHAR, d VARCHAR))], ARRAY[10]))",
                )
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("composite MAP key")

            assertTrinoExceptionThrownBy {
                computeActual(
                    "MERGE INTO $intervalCompMerge t USING (VALUES (99)) AS src(id) ON t.id = src.id " +
                        "WHEN NOT MATCHED THEN INSERT (id, comp) VALUES (src.id, MAP(" +
                        "ARRAY[CAST(ROW('1', '1 day') AS ROW(u VARCHAR, d VARCHAR)), " +
                        "CAST(ROW('1', '1 days') AS ROW(u VARCHAR, d VARCHAR))], ARRAY[10, 20]))",
                )
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("composite MAP key")

            assertTrinoExceptionThrownBy {
                computeActual("INSERT INTO $arrayComp VALUES (1, MAP(ARRAY[ARRAY['1']], ARRAY[10]))")
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("composite MAP key")

            assertTrinoExceptionThrownBy {
                computeActual(
                    "INSERT INTO $nestedComp VALUES (1, CAST(ROW(MAP(" +
                        "ARRAY[CAST(ROW('1', 'a') AS ROW(u VARCHAR, tag VARCHAR))], ARRAY[10])) " +
                        "AS ROW(comp MAP(ROW(u VARCHAR, tag VARCHAR), INTEGER))))",
                )
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("composite MAP key")

            // add_files refusal for composite uint128 MAP key remains unchanged.
            val compVarcharParquet = writeDuckdbParquet(
                dir.resolve("comp_u128_varchar.parquet"),
                "SELECT 1::INTEGER AS id, MAP([{'u': '1', 'd': '1 day'}, {'u': '1', 'd': '1 days'}], [10, 20]) AS comp",
            )
            assertTrinoExceptionThrownBy { addFiles(intervalCompName, compVarcharParquet) }
                .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)

            assertThat(currentSnapshotId()).isEqualTo(snapBeforeReject)
            assertThat(allParquetFilesInDataDir()).isEqualTo(filesBeforeReject)

            // UPDATE with actual inserted row is also rejected with zero data files, zero catalog delete rows, zero snapshots.
            val dataFilesBeforeUpdate = allDataParquetFilesInDataDir()
            val deleteRowsBeforeUpdate = catalogDeleteFileCount()
            assertTrinoExceptionThrownBy {
                computeActual(
                    "UPDATE $intervalCompMerge SET comp = MAP(" +
                        "ARRAY[CAST(ROW('1', '1 day') AS ROW(u VARCHAR, d VARCHAR)), " +
                        "CAST(ROW('1', '1 days') AS ROW(u VARCHAR, d VARCHAR))], ARRAY[10, 20]) WHERE id = 3",
                )
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("composite MAP key")

            assertThat(currentSnapshotId()).isEqualTo(snapBeforeReject)
            assertThat(allDataParquetFilesInDataDir()).isEqualTo(dataFilesBeforeUpdate)
            assertThat(catalogDeleteFileCount()).isEqualTo(deleteRowsBeforeUpdate)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$intervalComp", 2L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$intervalCompMerge", 1L)

            // 2) Composite control WITHOUT uint128 in key: MAP(STRUCT(u UTINYINT, tag VARCHAR), INTEGER) succeeds
            // for valid unsigned bounds and still rejects out-of-range u=300.
            duckdb(
                "CREATE TABLE ducklake_db.$controlComp (id INTEGER, comp MAP(STRUCT(u UTINYINT, tag VARCHAR), INTEGER))",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                    "schema => 'test_schema', table_name => '$controlCompName')",
            )
            computeActual(
                "INSERT INTO $controlComp VALUES (1, MAP(" +
                    "ARRAY[CAST(ROW(SMALLINT '0', 'a') AS ROW(u SMALLINT, tag VARCHAR)), " +
                    "CAST(ROW(SMALLINT '255', 'b') AS ROW(u SMALLINT, tag VARCHAR))], ARRAY[10, 20]))",
            )
            assertDuckdbLong("SELECT comp[{'u': 255::UTINYINT, 'tag': 'b'}]::BIGINT FROM ducklake_db.$controlComp WHERE id = 1", 20L)
            assertTrinoExceptionThrownBy {
                computeActual(
                    "INSERT INTO $controlComp VALUES (2, MAP(" +
                        "ARRAY[CAST(ROW(SMALLINT '300', 'a') AS ROW(u SMALLINT, tag VARCHAR))], ARRAY[10]))",
                )
            }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE).hasMessageContaining("out of range for DuckLake uint8")

            // 3) Non-key composite uint128 control: MAP(VARCHAR, STRUCT(u UHUGEINT, tag VARCHAR)) remains supported.
            duckdb(
                "CREATE TABLE ducklake_db.$nonKeyU128 (id INTEGER, m MAP(VARCHAR, STRUCT(u UHUGEINT, tag VARCHAR)))",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                    "schema => 'test_schema', table_name => '$nonKeyU128Name')",
            )
            computeActual(
                "INSERT INTO $nonKeyU128 VALUES (1, MAP(ARRAY['k'], " +
                    "ARRAY[CAST(ROW('001', 'ok') AS ROW(u VARCHAR, tag VARCHAR))]))",
            )
            assertDuckdbLong("SELECT m['k'].u::BIGINT FROM ducklake_db.$nonKeyU128 WHERE id = 1", 1L)
        }
        finally {
            tryDropTable(nonKeyU128)
            tryDropTable(controlComp)
            tryDropTable(nestedComp)
            tryDropTable(arrayComp)
            tryDropTable(intervalCompMerge)
            tryDropTable(intervalComp)
        }
    }

    @Test
    fun pureDeleteAndDeleteOnlyMergeSucceedOnWriterUnsupportedColumnTypes() {
        val ts0Name = "rv18b_ts0_delete"
        val ts0Table = "test_schema.$ts0Name"
        val timetzName = "rv18b_timetz_delete"
        val timetzTable = "test_schema.$timetzName"
        val normalName = "rv18b_normal_merge_ctrl"
        val normalTable = "test_schema.$normalName"
        try {
            // 1) TIMESTAMP_S (timestamp(0)): DuckDB writes Parquet; Trino writer refuses it, but pure DELETE and
            // delete-only MERGE must succeed without constructing an insert sink.
            duckdb(
                "CREATE TABLE ducklake_db.$ts0Table (id INTEGER, ts TIMESTAMP_S)",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                    "schema => 'test_schema', table_name => '$ts0Name')",
                "INSERT INTO ducklake_db.$ts0Table VALUES " +
                    "(1, TIMESTAMP_S '2024-01-01 00:00:01'), " +
                    "(2, TIMESTAMP_S '2024-01-02 00:00:02'), " +
                    "(3, TIMESTAMP_S '2024-01-03 00:00:03')",
            )
            val dataFilesBeforeTs0Delete = allDataParquetFilesInDataDir()
            computeActual("DELETE FROM $ts0Table WHERE id = 1")
            assertThat(allDataParquetFilesInDataDir()).isEqualTo(dataFilesBeforeTs0Delete)
            assertThat(computeActual("SELECT id FROM $ts0Table ORDER BY id").materializedRows.map { it.getField(0) })
                .containsExactly(2, 3)

            // Delete-only MERGE (even with a WHEN NOT MATCHED THEN INSERT clause that receives 0 rows).
            computeActual(
                "MERGE INTO $ts0Table t USING (VALUES (2)) AS src(id) ON t.id = src.id " +
                    "WHEN MATCHED THEN DELETE " +
                    "WHEN NOT MATCHED THEN INSERT (id, ts) VALUES (src.id, TIMESTAMP '2024-01-09 00:00:00')",
            )
            assertThat(allDataParquetFilesInDataDir()).isEqualTo(dataFilesBeforeTs0Delete)
            assertThat(computeActual("SELECT id FROM $ts0Table ORDER BY id").materializedRows.map { it.getField(0) })
                .containsExactly(3)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$ts0Table", 1L)
            assertDuckdbLong("SELECT id::BIGINT FROM ducklake_db.$ts0Table", 3L)

            // Actual INSERT / UPDATE / unmatched MERGE INSERT on TIMESTAMP_S still fail loudly with NOT_SUPPORTED.
            val snapBeforeTs0Reject = currentSnapshotId()
            val filesBeforeTs0Reject = allParquetFilesInDataDir()
            assertTrinoExceptionThrownBy {
                computeActual("INSERT INTO $ts0Table VALUES (4, TIMESTAMP '2024-01-04 00:00:04')")
            }.hasErrorCode(NOT_SUPPORTED)
            assertTrinoExceptionThrownBy {
                computeActual(
                    "MERGE INTO $ts0Table t USING (VALUES (99)) AS src(id) ON t.id = src.id " +
                        "WHEN NOT MATCHED THEN INSERT (id, ts) VALUES (src.id, TIMESTAMP '2024-01-09 00:00:00')",
                )
            }.hasErrorCode(NOT_SUPPORTED)
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeTs0Reject)
            assertThat(allParquetFilesInDataDir()).isEqualTo(filesBeforeTs0Reject)

            val dataFilesBeforeTs0Update = allDataParquetFilesInDataDir()
            val deleteRowsBeforeTs0Update = catalogDeleteFileCount()
            assertTrinoExceptionThrownBy {
                computeActual("UPDATE $ts0Table SET ts = TIMESTAMP '2024-01-05 00:00:05' WHERE id = 3")
            }.hasErrorCode(NOT_SUPPORTED)
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeTs0Reject)
            assertThat(allDataParquetFilesInDataDir()).isEqualTo(dataFilesBeforeTs0Update)
            assertThat(catalogDeleteFileCount()).isEqualTo(deleteRowsBeforeTs0Update)

            // 2) TIMETZ (time(6) with time zone): pure DELETE succeeds without constructing any insert sink;
            // INSERT fails loudly. (MERGE projects all target columns including TIMETZ, which is reader-unsupported.)
            duckdb(
                "CREATE TABLE ducklake_db.$timetzTable (id INTEGER, tz TIMETZ)",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                    "schema => 'test_schema', table_name => '$timetzName')",
                "INSERT INTO ducklake_db.$timetzTable VALUES " +
                    "(1, TIMETZ '10:00:00+00'), " +
                    "(2, TIMETZ '11:00:00+02'), " +
                    "(3, TIMETZ '12:00:00-05')",
            )
            val dataFilesBeforeTzDelete = allDataParquetFilesInDataDir()
            computeActual("DELETE FROM $timetzTable WHERE id = 1")
            assertThat(allDataParquetFilesInDataDir()).isEqualTo(dataFilesBeforeTzDelete)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$timetzTable", 2L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$timetzTable WHERE id IN (2, 3)", 2L)

            val snapBeforeTzReject = currentSnapshotId()
            assertTrinoExceptionThrownBy {
                computeActual("INSERT INTO $timetzTable VALUES (4, TIME '13:00:00.000000 +00:00')")
            }.hasErrorCode(NOT_SUPPORTED)
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeTzReject)

            // 3) Normal MERGE control with DELETE + UPDATE + INSERT branches all active.
            computeActual("CREATE TABLE $normalTable (id INTEGER, v VARCHAR)")
            computeActual("INSERT INTO $normalTable VALUES (1, 'a'), (2, 'b'), (3, 'c')")
            computeActual(
                "MERGE INTO $normalTable t USING (VALUES (1, 'del'), (2, 'upd'), (4, 'ins')) AS src(id, v) " +
                    "ON t.id = src.id " +
                    "WHEN MATCHED AND src.v = 'del' THEN DELETE " +
                    "WHEN MATCHED THEN UPDATE SET v = src.v " +
                    "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)",
            )
            assertThat(computeActual("SELECT id, v FROM $normalTable ORDER BY id")
                .materializedRows.map { it.getField(0) to it.getField(1) })
                .containsExactly(2 to "upd", 3 to "c", 4 to "ins")
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$normalTable", 3L)
        }
        finally {
            tryDropTable(normalTable)
            tryDropTable(timetzTable)
            tryDropTable(ts0Table)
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
