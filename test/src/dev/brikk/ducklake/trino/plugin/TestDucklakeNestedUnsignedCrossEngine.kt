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
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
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
 * Cross-engine regressions for RV-19a and RV-19b:
 *  - RV-19a: recursive unsigned range checks through ROW/ARRAY/MAP on INSERT, UPDATE, MERGE,
 *    CTAS (signed control), `rewrite_data_files`, and `flush_inlined_data`, rejecting out-of-range
 *    values (such as `300` in `STRUCT(u UTINYINT)`) before writing any file or advancing snapshots.
 *  - RV-19b: `add_files` compatibility preserves physical unsigned Parquet source constraints and
 *    DuckLake catalog unsigned target constraints both top-level and nested, rejecting signed or
 *    too-narrow sources atomically while reading exact unsigned values across Trino and DuckDB.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeNestedUnsignedCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "nested-unsigned-cross-engine"

    @Test
    fun nestedUnsignedInsertUpdateMergeAndCtasSignedControl() {
        val tableName = "rv19a_nested_dml"
        val table = "test_schema.$tableName"
        val ctasTableName = "rv19a_ctas_signed_ctrl"
        val ctasTable = "test_schema.$ctasTableName"
        try {
            duckdb(
                "CREATE TABLE ducklake_db.$table (" +
                    "id INTEGER, " +
                    "s STRUCT(u8 UTINYINT, u16 USMALLINT, u32 UINTEGER, u64 UBIGINT, signed_ctrl SMALLINT), " +
                    "a UTINYINT[], " +
                    "m MAP(UTINYINT, UBIGINT), " +
                    "deep STRUCT(arr STRUCT(u UTINYINT)[], mv MAP(VARCHAR, UINTEGER)))",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                    "schema => 'test_schema', table_name => '$tableName')",
            )

            // Valid boundaries, NULL leaves, NULL containers, empty containers, and negative/300 signed sibling.
            computeActual(
                "INSERT INTO $table VALUES " +
                    "(1, " +
                    "CAST(ROW(SMALLINT '255', INTEGER '65535', BIGINT '4294967295', DECIMAL '18446744073709551615', SMALLINT '300') " +
                    "AS ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20,0), signed_ctrl SMALLINT)), " +
                    "ARRAY[SMALLINT '0', NULL, SMALLINT '255'], " +
                    "MAP(ARRAY[SMALLINT '0', SMALLINT '255'], ARRAY[DECIMAL '0', DECIMAL '18446744073709551615']), " +
                    "CAST(ROW(ARRAY[CAST(ROW(SMALLINT '255') AS ROW(u SMALLINT)), CAST(ROW(NULL) AS ROW(u SMALLINT)), NULL], " +
                    "MAP(ARRAY['max'], ARRAY[BIGINT '4294967295'])) " +
                    "AS ROW(arr ARRAY(ROW(u SMALLINT)), mv MAP(VARCHAR, BIGINT)))), " +
                    "(2, " +
                    "CAST(ROW(NULL, NULL, NULL, NULL, SMALLINT '-32768') " +
                    "AS ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20,0), signed_ctrl SMALLINT)), " +
                    "ARRAY[], " +
                    "MAP(), " +
                    "CAST(ROW(ARRAY[], MAP()) AS ROW(arr ARRAY(ROW(u SMALLINT)), mv MAP(VARCHAR, BIGINT)))), " +
                    "(3, NULL, NULL, NULL, NULL)",
            )
            assertRowsWrittenToParquet(tableName)

            // Verify both Trino and DuckDB read back the exact boundary values.
            assertThat(computeScalar("SELECT s.u8 FROM $table WHERE id = 1")).isEqualTo(255.toShort())
            assertThat(computeScalar("SELECT s.signed_ctrl FROM $table WHERE id = 1")).isEqualTo(300.toShort())
            assertThat(computeScalar("SELECT s.signed_ctrl FROM $table WHERE id = 2")).isEqualTo((-32768).toShort())
            assertDuckdbLong("SELECT s.u8::BIGINT FROM ducklake_db.$table WHERE id = 1", 255L)
            assertDuckdbLong("SELECT s.u16::BIGINT FROM ducklake_db.$table WHERE id = 1", 65535L)
            assertDuckdbLong("SELECT s.u32::BIGINT FROM ducklake_db.$table WHERE id = 1", 4_294_967_295L)
            assertDuckdbString("SELECT s.u64::VARCHAR FROM ducklake_db.$table WHERE id = 1", "18446744073709551615")
            assertDuckdbLong("SELECT deep.arr[1].u::BIGINT FROM ducklake_db.$table WHERE id = 1", 255L)

            val snapBeforeReject = currentSnapshotId()
            val filesBeforeReject = allParquetFilesInDataDir()

            // Every nested out-of-range INSERT must fail with NUMERIC_VALUE_OUT_OF_RANGE, zero files, zero snapshots.
            val badInserts = listOf(
                "uint8" to "INSERT INTO $table VALUES (10, CAST(ROW(SMALLINT '300', INTEGER '0', BIGINT '0', DECIMAL '0', SMALLINT '0') AS ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20,0), signed_ctrl SMALLINT)), NULL, NULL, NULL)",
                "uint8" to "INSERT INTO $table VALUES (11, CAST(ROW(SMALLINT '-1', INTEGER '0', BIGINT '0', DECIMAL '0', SMALLINT '0') AS ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20,0), signed_ctrl SMALLINT)), NULL, NULL, NULL)",
                "uint16" to "INSERT INTO $table VALUES (12, CAST(ROW(SMALLINT '0', INTEGER '65536', BIGINT '0', DECIMAL '0', SMALLINT '0') AS ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20,0), signed_ctrl SMALLINT)), NULL, NULL, NULL)",
                "uint32" to "INSERT INTO $table VALUES (13, CAST(ROW(SMALLINT '0', INTEGER '0', BIGINT '4294967296', DECIMAL '0', SMALLINT '0') AS ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20,0), signed_ctrl SMALLINT)), NULL, NULL, NULL)",
                "uint64" to "INSERT INTO $table VALUES (14, CAST(ROW(SMALLINT '0', INTEGER '0', BIGINT '0', DECIMAL '18446744073709551616', SMALLINT '0') AS ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20,0), signed_ctrl SMALLINT)), NULL, NULL, NULL)",
                "uint8" to "INSERT INTO $table VALUES (15, NULL, ARRAY[SMALLINT '0', NULL, SMALLINT '300'], NULL, NULL)",
                "uint8" to "INSERT INTO $table VALUES (16, NULL, NULL, MAP(ARRAY[SMALLINT '300'], ARRAY[DECIMAL '1']), NULL)",
                "uint64" to "INSERT INTO $table VALUES (17, NULL, NULL, MAP(ARRAY[SMALLINT '1'], ARRAY[DECIMAL '-1']), NULL)",
                "uint8" to "INSERT INTO $table VALUES (18, NULL, NULL, NULL, CAST(ROW(ARRAY[CAST(ROW(SMALLINT '300') AS ROW(u SMALLINT))], MAP()) AS ROW(arr ARRAY(ROW(u SMALLINT)), mv MAP(VARCHAR, BIGINT))))",
                "uint32" to "INSERT INTO $table VALUES (19, NULL, NULL, NULL, CAST(ROW(ARRAY[], MAP(ARRAY['neg'], ARRAY[BIGINT '-1'])) AS ROW(arr ARRAY(ROW(u SMALLINT)), mv MAP(VARCHAR, BIGINT))))",
            )
            for ((expectedType, sql) in badInserts) {
                assertTrinoExceptionThrownBy { computeActual(sql) }
                    .`as`("reject nested %s INSERT: %s", expectedType, sql)
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                    .hasMessageContaining("out of range for DuckLake $expectedType")
            }
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeReject)
            assertThat(allParquetFilesInDataDir()).isEqualTo(filesBeforeReject)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table", 3L)

            // UPDATE: invalid nested update rejected before data file/snapshot; valid nested update succeeds.
            val dataFilesBeforeUpdate = allDataParquetFilesInDataDir()
            val deleteRowsBeforeUpdate = catalogDeleteFileCount()
            assertTrinoExceptionThrownBy {
                computeActual(
                    "UPDATE $table SET s = CAST(ROW(SMALLINT '300', INTEGER '1', BIGINT '1', DECIMAL '1', SMALLINT '0') " +
                        "AS ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20,0), signed_ctrl SMALLINT)) WHERE id = 1",
                )
            }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("out of range for DuckLake uint8")
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeReject)
            assertThat(allDataParquetFilesInDataDir()).isEqualTo(dataFilesBeforeUpdate)
            assertThat(catalogDeleteFileCount()).isEqualTo(deleteRowsBeforeUpdate)

            computeActual(
                "UPDATE $table SET a = ARRAY[SMALLINT '0', SMALLINT '200'], " +
                    "s = CAST(ROW(SMALLINT '200', INTEGER '100', BIGINT '100', DECIMAL '100', SMALLINT '300') " +
                    "AS ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20,0), signed_ctrl SMALLINT)) WHERE id = 1",
            )
            assertDuckdbLong("SELECT s.u8::BIGINT FROM ducklake_db.$table WHERE id = 1", 200L)
            assertDuckdbLong("SELECT a[2]::BIGINT FROM ducklake_db.$table WHERE id = 1", 200L)

            val snapAfterUpdate = currentSnapshotId()
            val dataFilesAfterUpdate = allDataParquetFilesInDataDir()
            val deleteRowsAfterUpdate = catalogDeleteFileCount()

            // MERGE: invalid matched UPDATE and invalid not-matched INSERT both rejected with zero data files/snapshots.
            assertTrinoExceptionThrownBy {
                computeActual(
                    "MERGE INTO $table t USING (VALUES (1, SMALLINT '300')) AS src(id, bad_u8) ON t.id = src.id " +
                        "WHEN MATCHED THEN UPDATE SET a = ARRAY[src.bad_u8]",
                )
            }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("out of range for DuckLake uint8")
            assertThat(currentSnapshotId()).isEqualTo(snapAfterUpdate)
            assertThat(allDataParquetFilesInDataDir()).isEqualTo(dataFilesAfterUpdate)
            assertThat(catalogDeleteFileCount()).isEqualTo(deleteRowsAfterUpdate)

            assertTrinoExceptionThrownBy {
                computeActual(
                    "MERGE INTO $table t USING (VALUES (99, SMALLINT '300')) AS src(id, bad_u8) ON t.id = src.id " +
                        "WHEN NOT MATCHED THEN INSERT (id, s, a, m, deep) VALUES (" +
                        "src.id, CAST(ROW(src.bad_u8, INTEGER '1', BIGINT '1', DECIMAL '1', SMALLINT '0') " +
                        "AS ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20,0), signed_ctrl SMALLINT)), NULL, NULL, NULL)",
                )
            }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("out of range for DuckLake uint8")
            assertThat(currentSnapshotId()).isEqualTo(snapAfterUpdate)
            assertThat(allDataParquetFilesInDataDir()).isEqualTo(dataFilesAfterUpdate)
            assertThat(catalogDeleteFileCount()).isEqualTo(deleteRowsAfterUpdate)

            // Valid MERGE (both UPDATE and INSERT) succeeds.
            computeActual(
                "MERGE INTO $table t USING (VALUES (2, SMALLINT '255'), (4, SMALLINT '0')) AS src(id, ok_u8) ON t.id = src.id " +
                    "WHEN MATCHED THEN UPDATE SET a = ARRAY[src.ok_u8] " +
                    "WHEN NOT MATCHED THEN INSERT (id, s, a, m, deep) VALUES (" +
                    "src.id, CAST(ROW(src.ok_u8, INTEGER '65535', BIGINT '4294967295', DECIMAL '18446744073709551615', SMALLINT '-1') " +
                    "AS ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20,0), signed_ctrl SMALLINT)), " +
                    "ARRAY[src.ok_u8], MAP(ARRAY[src.ok_u8], ARRAY[DECIMAL '18446744073709551615']), NULL)",
            )
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table", 4L)
            assertDuckdbLong("SELECT a[1]::BIGINT FROM ducklake_db.$table WHERE id = 2", 255L)
            assertDuckdbLong("SELECT s.u8::BIGINT FROM ducklake_db.$table WHERE id = 4", 0L)

            // CTAS signed control: CTAS from an unsigned table produces signed Trino catalog columns, so 300/-1 are valid there.
            computeActual("CREATE TABLE $ctasTable AS SELECT id, s, a FROM $table")
            computeActual(
                "INSERT INTO $ctasTable VALUES (" +
                    "100, CAST(ROW(SMALLINT '300', INTEGER '-1', BIGINT '-1', DECIMAL '-1', SMALLINT '-32768') " +
                    "AS ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20,0), signed_ctrl SMALLINT)), " +
                    "ARRAY[SMALLINT '300', SMALLINT '-1'])",
            )
            assertThat(computeScalar("SELECT s.u8 FROM $ctasTable WHERE id = 100")).isEqualTo(300.toShort())
        }
        finally {
            tryDropTable(ctasTable)
            tryDropTable(table)
        }
    }

    @Test
    fun rewriteDataFilesAndFlushInlinedDataValidateNestedUnsignedRanges() {
        val okRewriteName = "rv19a_rewrite_ok"
        val okRewrite = "test_schema.$okRewriteName"
        val badRewriteName = "rv19a_rewrite_bad"
        val badRewrite = "test_schema.$badRewriteName"
        val okFlushName = "rv19a_flush_ok"
        val okFlush = "test_schema.$okFlushName"
        val badFlushName = "rv19a_flush_bad"
        val badFlush = "test_schema.$badFlushName"
        try {
            // 1) Valid rewrite_data_files on nested unsigned table succeeds and preserves exact values.
            duckdb(
                "CREATE TABLE ducklake_db.$okRewrite (id INTEGER, s STRUCT(u UTINYINT), m MAP(UTINYINT, UBIGINT))",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                    "schema => 'test_schema', table_name => '$okRewriteName')",
                "INSERT INTO ducklake_db.$okRewrite VALUES (1, {'u': 0::UTINYINT}, MAP([0::UTINYINT], [0::UBIGINT]))",
                "INSERT INTO ducklake_db.$okRewrite VALUES (2, {'u': 255::UTINYINT}, MAP([255::UTINYINT], [18446744073709551615::UBIGINT]))",
            )
            computeActual("CALL ducklake.system.rewrite_data_files(schema_name => 'test_schema', table_name => '$okRewriteName')")
            assertThat(computeScalar("SELECT count(*) FROM test_schema.\"$okRewriteName\$files\"")).isEqualTo(1L)
            assertDuckdbLong("SELECT s.u::BIGINT FROM ducklake_db.$okRewrite WHERE id = 2", 255L)
            assertDuckdbString("SELECT m[255::UTINYINT]::VARCHAR FROM ducklake_db.$okRewrite WHERE id = 2", "18446744073709551615")

            // 2) Corrupt pre-existing file containing 300 in STRUCT(u UTINYINT): rewrite_data_files rejects before creating output files or snapshot.
            duckdb(
                "CREATE TABLE ducklake_db.$badRewrite (id INTEGER, s STRUCT(u SMALLINT))",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                    "schema => 'test_schema', table_name => '$badRewriteName')",
                "INSERT INTO ducklake_db.$badRewrite VALUES (1, {'u': 10::SMALLINT})",
                "INSERT INTO ducklake_db.$badRewrite VALUES (2, {'u': 300::SMALLINT})",
            )
            overrideActiveColumnType(badRewriteName, "u", "uint8")

            val snapBeforeRewrite = currentSnapshotId()
            val filesBeforeRewrite = allParquetFilesInDataDir()
            assertTrinoExceptionThrownBy {
                computeActual("CALL ducklake.system.rewrite_data_files(schema_name => 'test_schema', table_name => '$badRewriteName')")
            }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("out of range for DuckLake uint8")
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeRewrite)
            if (DucklakeTrinoApi.supportsOutputStreamAbort) {
                assertThat(allParquetFilesInDataDir()).isEqualTo(filesBeforeRewrite)
            }

            // 3) Valid flush_inlined_data on nested unsigned table succeeds.
            duckdb(
                "CREATE TABLE ducklake_db.$okFlush (id INTEGER, s STRUCT(u UTINYINT))",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                    "schema => 'test_schema', table_name => '$okFlushName')",
                "INSERT INTO ducklake_db.$okFlush VALUES (1, {'u': 255::UTINYINT}), (2, {'u': NULL::UTINYINT})",
            )
            assertRowsStayedInlined(okFlushName, 2L)
            computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$okFlushName')")
            assertRowsWrittenToParquet(okFlushName)
            assertDuckdbLong("SELECT s.u::BIGINT FROM ducklake_db.$okFlush WHERE id = 1", 255L)

            // 4) Out-of-range inlined nested value (300 in STRUCT(u UTINYINT)): flush_inlined_data rejects with zero files/snapshots.
            duckdb(
                "CREATE TABLE ducklake_db.$badFlush (id INTEGER, s STRUCT(u SMALLINT))",
                "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                    "schema => 'test_schema', table_name => '$badFlushName')",
                "INSERT INTO ducklake_db.$badFlush VALUES (1, {'u': 300::SMALLINT})",
            )
            assertRowsStayedInlined(badFlushName, 1L)
            overrideActiveColumnType(badFlushName, "u", "uint8")

            val snapBeforeFlush = currentSnapshotId()
            val filesBeforeFlush = allParquetFilesInDataDir()
            assertTrinoExceptionThrownBy {
                computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$badFlushName')")
            }.hasErrorCode(io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR)
                .hasMessageContaining("out of range for uint8")
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeFlush)
            assertThat(allParquetFilesInDataDir()).isEqualTo(filesBeforeFlush)
        }
        finally {
            tryDropTable(badFlush)
            tryDropTable(okFlush)
            tryDropTable(badRewrite)
            tryDropTable(okRewrite)
        }
    }

    @Test
    fun addFilesPreservesUnsignedConstraintsTopLevelAndNestedCrossEngine() {
        val dir = outputDir("rv19b_add_files")
        // Top-level DuckDB Parquet fixtures (unsigned + signed).
        val u8File = writeDuckdbParquet(
            dir.resolve("u8.parquet"),
            "SELECT 0::UTINYINT AS v UNION ALL SELECT 127::UTINYINT UNION ALL SELECT 128::UTINYINT " +
                "UNION ALL SELECT 255::UTINYINT UNION ALL SELECT NULL::UTINYINT",
        )
        val u16File = writeDuckdbParquet(
            dir.resolve("u16.parquet"),
            "SELECT 0::USMALLINT AS v UNION ALL SELECT 32767::USMALLINT UNION ALL SELECT 32768::USMALLINT " +
                "UNION ALL SELECT 65535::USMALLINT UNION ALL SELECT NULL::USMALLINT",
        )
        val i8File = writeDuckdbParquet(dir.resolve("i8.parquet"), "SELECT (-1)::TINYINT AS v UNION ALL SELECT 127::TINYINT")
        val i16File = writeDuckdbParquet(dir.resolve("i16.parquet"), "SELECT (-1)::SMALLINT AS v UNION ALL SELECT 300::SMALLINT")
        val i32File = writeDuckdbParquet(dir.resolve("i32.parquet"), "SELECT (-1)::INTEGER AS v UNION ALL SELECT 70000::INTEGER")
        val i64File = writeDuckdbParquet(dir.resolve("i64.parquet"), "SELECT (-1)::BIGINT AS v UNION ALL SELECT 5000000000::BIGINT")
        val dec20File = writeDuckdbParquet(
            dir.resolve("dec20.parquet"),
            "SELECT (-1)::DECIMAL(20,0) AS v UNION ALL SELECT 99999999999999999999::DECIMAL(20,0)",
        )

        // Nested DuckDB Parquet fixtures (STRUCT / ARRAY / MAP).
        val nestedUnsignedFile = writeDuckdbParquet(
            dir.resolve("nested_unsigned.parquet"),
            "SELECT 1::INTEGER AS id, " +
                "{'u8': 255::UTINYINT, 'u16': 65535::USMALLINT, 'u32': 4294967295::UINTEGER, 'u64': 18446744073709551615::UBIGINT} AS s, " +
                "[0::UTINYINT, 128::UTINYINT, NULL::UTINYINT, 255::UTINYINT] AS a, " +
                "MAP([0::UTINYINT, 255::UTINYINT], [9223372036854775808::UBIGINT, 18446744073709551615::UBIGINT]) AS m " +
                "UNION ALL SELECT 2::INTEGER, {'u8': NULL::UTINYINT, 'u16': NULL::USMALLINT, 'u32': NULL::UINTEGER, 'u64': NULL::UBIGINT}, " +
                "[], MAP([], []) " +
                "UNION ALL SELECT 3::INTEGER, NULL, NULL, NULL",
        )
        val nestedSignedStructFile = writeDuckdbParquet(
            dir.resolve("nested_signed_struct.parquet"),
            "SELECT 1::INTEGER AS id, " +
                "{'u8': 300::SMALLINT, 'u16': 70000::INTEGER, 'u32': 5000000000::BIGINT, 'u64': (-1)::DECIMAL(20,0)} AS s, " +
                "[0::UTINYINT, 255::UTINYINT] AS a, " +
                "MAP([1::UTINYINT], [1::UBIGINT]) AS m",
        )
        val nestedSignedArrayFile = writeDuckdbParquet(
            dir.resolve("nested_signed_array.parquet"),
            "SELECT 1::INTEGER AS id, " +
                "{'u8': 1::UTINYINT, 'u16': 1::USMALLINT, 'u32': 1::UINTEGER, 'u64': 1::UBIGINT} AS s, " +
                "[(-1)::SMALLINT, 300::SMALLINT] AS a, " +
                "MAP([1::UTINYINT], [1::UBIGINT]) AS m",
        )
        val nestedSignedMapKeyFile = writeDuckdbParquet(
            dir.resolve("nested_signed_map_key.parquet"),
            "SELECT 1::INTEGER AS id, " +
                "{'u8': 1::UTINYINT, 'u16': 1::USMALLINT, 'u32': 1::UINTEGER, 'u64': 1::UBIGINT} AS s, " +
                "[1::UTINYINT] AS a, " +
                "MAP([(-1)::SMALLINT], [1::UBIGINT]) AS m",
        )
        val nestedSignedMapValFile = writeDuckdbParquet(
            dir.resolve("nested_signed_map_val.parquet"),
            "SELECT 1::INTEGER AS id, " +
                "{'u8': 1::UTINYINT, 'u16': 1::USMALLINT, 'u32': 1::UINTEGER, 'u64': 1::UBIGINT} AS s, " +
                "[1::UTINYINT] AS a, " +
                "MAP([1::UTINYINT], [(-1)::DECIMAL(20,0)]) AS m",
        )

        val createdTables = mutableListOf<String>()
        try {
            // 1) Top-level signed Parquet files rejected into native unsigned DuckLake tables (zero files/snapshots).
            val u8TargetName = "rv19b_top_u8"
            val u16TargetName = "rv19b_top_u16"
            val u32TargetName = "rv19b_top_u32"
            val u64TargetName = "rv19b_top_u64"
            for ((name, duckType) in listOf(
                u8TargetName to "UTINYINT",
                u16TargetName to "USMALLINT",
                u32TargetName to "UINTEGER",
                u64TargetName to "UBIGINT",
            )) {
                val full = "test_schema.$name"
                createdTables += full
                duckdb("CREATE TABLE ducklake_db.$full (v $duckType)")
            }

            val snapBeforeTopRejects = currentSnapshotId()
            for (badFile in listOf(i8File, i16File, i32File, i64File, u16File)) {
                assertTrinoExceptionThrownBy { addFiles(u8TargetName, badFile) }
                    .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            }
            for (badFile in listOf(i8File, i16File, i32File, i64File)) {
                assertTrinoExceptionThrownBy { addFiles(u16TargetName, badFile) }
                    .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                assertTrinoExceptionThrownBy { addFiles(u32TargetName, badFile) }
                    .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            }
            for (badFile in listOf(i64File, dec20File)) {
                assertTrinoExceptionThrownBy { addFiles(u64TargetName, badFile) }
                    .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            }
            // Atomic batch refusal: [valid, invalid] registers 0 files.
            assertTrinoExceptionThrownBy { addFiles(u8TargetName, u8File, i16File) }
                .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeTopRejects)
            assertThat(computeScalar("SELECT count(*) FROM test_schema.\"$u8TargetName\$files\"")).isEqualTo(0L)

            // 2) Top-level exact unsigned widenings succeed and decode identically in Trino and DuckDB.
            addFiles(u8TargetName, u8File)
            assertThat(computeActual("SELECT v FROM test_schema.$u8TargetName ORDER BY v NULLS LAST")
                .materializedRows.map { it.getField(0) })
                .containsExactly(0.toShort(), 127.toShort(), 128.toShort(), 255.toShort(), null)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.test_schema.$u8TargetName WHERE v = 255::UTINYINT", 1L)

            addFiles(u16TargetName, u8File, u16File)
            assertThat(computeScalar("SELECT count(*) FROM test_schema.$u16TargetName WHERE v = 65535")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM test_schema.$u16TargetName WHERE v = 255")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.test_schema.$u16TargetName WHERE v = 65535::USMALLINT", 1L)

            addFiles(u32TargetName, u8File, u16File)
            assertThat(computeScalar("SELECT count(*) FROM test_schema.$u32TargetName WHERE v = BIGINT '65535'")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.test_schema.$u32TargetName WHERE v = 65535::UINTEGER", 1L)

            addFiles(u64TargetName, u8File, u16File)
            assertThat(computeScalar("SELECT count(*) FROM test_schema.$u64TargetName WHERE v = DECIMAL '65535'")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.test_schema.$u64TargetName WHERE v = 65535::UBIGINT", 1L)

            // Unsigned -> wider signed targets (UINT8 -> SMALLINT, UINT16 -> INTEGER) succeed; narrow (UINT16 -> SMALLINT) fails.
            val i16TargetName = "rv19b_top_i16"
            val i32TargetName = "rv19b_top_i32"
            createdTables += "test_schema.$i16TargetName"
            createdTables += "test_schema.$i32TargetName"
            computeActual("CREATE TABLE test_schema.$i16TargetName (v SMALLINT)")
            computeActual("CREATE TABLE test_schema.$i32TargetName (v INTEGER)")

            assertTrinoExceptionThrownBy { addFiles(i16TargetName, u16File) }
                .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            addFiles(i16TargetName, u8File)
            assertThat(computeActual("SELECT v FROM test_schema.$i16TargetName ORDER BY v NULLS LAST")
                .materializedRows.map { it.getField(0) })
                .containsExactly(0.toShort(), 127.toShort(), 128.toShort(), 255.toShort(), null)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.test_schema.$i16TargetName WHERE v = 255", 1L)

            addFiles(i32TargetName, u16File)
            assertThat(computeActual("SELECT v FROM test_schema.$i32TargetName ORDER BY v NULLS LAST")
                .materializedRows.map { it.getField(0) })
                .containsExactly(0, 32767, 32768, 65535, null)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.test_schema.$i32TargetName WHERE v = 65535", 1L)

            // 3) Nested unsigned target rejects signed Parquet leaves in STRUCT, ARRAY, MAP key, and MAP value; accepts unsigned.
            val nestedTargetName = "rv19b_nested_unsigned_target"
            val nestedTarget = "test_schema.$nestedTargetName"
            createdTables += nestedTarget
            duckdb(
                "CREATE TABLE ducklake_db.$nestedTarget (" +
                    "id INTEGER, " +
                    "s STRUCT(u8 UTINYINT, u16 USMALLINT, u32 UINTEGER, u64 UBIGINT), " +
                    "a UTINYINT[], " +
                    "m MAP(UTINYINT, UBIGINT))",
            )
            val snapBeforeNestedRejects = currentSnapshotId()
            for (badNested in listOf(
                nestedSignedStructFile,
                nestedSignedArrayFile,
                nestedSignedMapKeyFile,
                nestedSignedMapValFile,
            )) {
                assertTrinoExceptionThrownBy { addFiles(nestedTargetName, badNested) }
                    .`as`("reject signed nested file %s into unsigned target", badNested.fileName)
                    .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            }
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeNestedRejects)

            addFiles(nestedTargetName, nestedUnsignedFile)
            val nestedRows = computeActual(
                "SELECT id, s.u8, s.u16, s.u32, s.u64, a, " +
                    "element_at(m, SMALLINT '0'), element_at(m, SMALLINT '255') " +
                    "FROM $nestedTarget ORDER BY id",
            ).materializedRows
            assertThat(nestedRows).hasSize(3)
            assertThat(nestedRows[0].getField(1)).isEqualTo(255.toShort())
            assertThat(nestedRows[0].getField(2)).isEqualTo(65535)
            assertThat(nestedRows[0].getField(3)).isEqualTo(4_294_967_295L)
            assertThat((nestedRows[0].getField(4) as BigDecimal).toPlainString()).isEqualTo("18446744073709551615")
            assertThat(nestedRows[0].getField(5)).isEqualTo(listOf(0.toShort(), 128.toShort(), null, 255.toShort()))
            assertThat((nestedRows[0].getField(6) as BigDecimal).toPlainString()).isEqualTo("9223372036854775808")
            assertThat((nestedRows[0].getField(7) as BigDecimal).toPlainString()).isEqualTo("18446744073709551615")
            assertThat(nestedRows[1].getField(1)).isNull()
            assertThat(nestedRows[2].getField(1)).isNull()
            assertDuckdbLong("SELECT s.u8::BIGINT FROM ducklake_db.$nestedTarget WHERE id = 1", 255L)
            assertDuckdbString("SELECT s.u64::VARCHAR FROM ducklake_db.$nestedTarget WHERE id = 1", "18446744073709551615")

            // 4) Valid signed controls: signed Parquet files (with -1 / 300 / 99999999999999999999) into signed tables succeed.
            val signedDecName = "rv19b_signed_dec20_ctrl"
            val signedNestedName = "rv19b_signed_nested_ctrl"
            createdTables += "test_schema.$signedDecName"
            createdTables += "test_schema.$signedNestedName"
            computeActual("CREATE TABLE test_schema.$signedDecName (v DECIMAL(20, 0))")
            computeActual(
                "CREATE TABLE test_schema.$signedNestedName (" +
                    "id INTEGER, " +
                    "s ROW(u8 SMALLINT, u16 INTEGER, u32 BIGINT, u64 DECIMAL(20, 0)), " +
                    "a ARRAY(SMALLINT), " +
                    "m MAP(SMALLINT, DECIMAL(20, 0)))",
            )
            addFiles(signedDecName, dec20File)
            assertThat(computeActual("SELECT v FROM test_schema.$signedDecName ORDER BY v")
                .materializedRows.map { (it.getField(0) as BigDecimal).toPlainString() })
                .containsExactly("-1", "99999999999999999999")

            addFiles(signedNestedName, nestedSignedStructFile, nestedUnsignedFile)
            assertThat(computeScalar("SELECT s.u8 FROM test_schema.$signedNestedName WHERE id = 1 AND s.u8 = SMALLINT '300'"))
                .isEqualTo(300.toShort())
            assertThat(computeScalar("SELECT s.u8 FROM test_schema.$signedNestedName WHERE id = 1 AND s.u8 = SMALLINT '255'"))
                .isEqualTo(255.toShort())
        }
        finally {
            createdTables.forEach(::tryDropTable)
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

    private fun assertDuckdbString(sql: String, expected: String) {
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery(sql).use { rs ->
                    assertThat(rs.next()).isTrue()
                    assertThat(rs.getString(1)).`as`(sql).isEqualTo(expected)
                }
            }
        }
    }

    private fun outputDir(name: String): Path {
        val dir = getIsolatedCatalog().dataDir.parent.resolve("nested_unsigned_$name")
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

    private fun overrideActiveColumnType(tableName: String, columnName: String, ducklakeType: String) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
            connection.prepareStatement(
                "UPDATE ducklake_column c SET column_type = ? " +
                    "FROM ducklake_table t " +
                    "WHERE c.table_id = t.table_id AND t.table_name = ? AND c.column_name = ? " +
                    "AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL",
            ).use { statement ->
                statement.setString(1, ducklakeType)
                statement.setString(2, tableName)
                statement.setString(3, columnName)
                assertThat(statement.executeUpdate()).isEqualTo(1)
            }
        }
    }
}
