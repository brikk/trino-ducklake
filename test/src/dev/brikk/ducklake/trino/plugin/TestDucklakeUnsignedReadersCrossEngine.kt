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

import org.apache.parquet.format.ConvertedType
import org.apache.parquet.format.LogicalType
import org.apache.parquet.format.Type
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
 * Cross-engine regressions for RV-18c/d: reading and filtering DuckDB-written `UINTEGER`
 * (`INT32 INTEGER(32, false)`) as Trino `BIGINT` and `UBIGINT` (`INT64 INTEGER(64, false)`)
 * as Trino `DECIMAL(20, 0)`, including:
 *  - exact unsigned decoding across signed 32-bit / 64-bit limits and NULLs,
 *  - nested `ROW`, `ARRAY`, and `MAP` containers,
 *  - schema evolution (`UINTEGER -> BIGINT`, `UINTEGER -> UBIGINT`),
 *  - `add_files` of DuckDB-written unsigned Parquet files into `BIGINT`, `DECIMAL(20, 0)`,
 *    and unsigned DuckLake tables without corrupting catalog stats or falsely pruning splits,
 *  - worker row-group pushdown skipping unsigned leaves while keeping sibling-column pruning.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeUnsignedReadersCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "unsigned-readers-cross-engine"

    @Test
    fun duckdbWrittenUint32AndUint64DecodeExactlyAndFilterAcrossSignedLimits() {
        val tableName = "unsigned_u32_u64_basic"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$table " +
                            "(id INTEGER, u32 UINTEGER, u64 UBIGINT, k INTEGER)")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    // Multi-row-group DuckDB file covering 0, signed max, signed limit + 1, high values, max, NULL.
                    stmt.execute("INSERT INTO ducklake_db.$table " +
                            "SELECT i::INTEGER, " +
                            "CASE WHEN i = 1 THEN 0::UINTEGER " +
                            "WHEN i = 2 THEN 1::UINTEGER " +
                            "WHEN i = 3 THEN 2147483647::UINTEGER " +
                            "WHEN i = 4 THEN 2147483648::UINTEGER " +
                            "WHEN i = 5 THEN 3000000000::UINTEGER " +
                            "WHEN i = 6 THEN 4294967295::UINTEGER " +
                            "WHEN i = 7 THEN NULL::UINTEGER " +
                            "ELSE 42::UINTEGER END, " +
                            "CASE WHEN i = 1 THEN 0::UBIGINT " +
                            "WHEN i = 2 THEN 1::UBIGINT " +
                            "WHEN i = 3 THEN 9223372036854775807::UBIGINT " +
                            "WHEN i = 4 THEN 9223372036854775808::UBIGINT " +
                            "WHEN i = 5 THEN 10000000000000000000::UBIGINT " +
                            "WHEN i = 6 THEN 18446744073709551615::UBIGINT " +
                            "WHEN i = 7 THEN NULL::UBIGINT " +
                            "ELSE 18446744073709551614::UBIGINT END, " +
                            "i::INTEGER FROM range(1, 250001) r(i) ORDER BY i")
                    // Second DuckDB file with ONLY values above the signed 32/64-bit boundaries.
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(250001, 3500000000::UINTEGER, 12000000000000000000::UBIGINT, 250001), " +
                            "(250002, 4294967295::UINTEGER, 18446744073709551615::UBIGINT, 250002)")
                }
            }
            // Third file written by Trino (physical INT64 / FIXED_LEN_BYTE_ARRAY DECIMAL(20,0)) in the same table.
            computeActual("INSERT INTO $table VALUES " +
                    "(250003, BIGINT '3000000000', DECIMAL '18446744073709551615', 250003)")

            assertFileCount(table, 3L)
            assertRowsWrittenToParquet(tableName)

            val files = activeDataFilePaths(tableName)
            val duckMultiRg = files.single { readParquetFooter(it).row_groups.size >= 2 }
            assertUnsignedParquetLeaf(duckMultiRg, "u32", Type.INT32, 32)
            assertUnsignedParquetLeaf(duckMultiRg, "u64", Type.INT64, 64)

            // Advertised Trino types and total count across DuckDB + Trino files.
            val types = computeActual("SELECT typeof(u32), typeof(u64) FROM $table LIMIT 1").materializedRows.single()
            assertThat(types.getField(0)).isEqualTo("bigint")
            assertThat(types.getField(1)).isEqualTo("decimal(20,0)")
            assertThat(computeScalar("SELECT count(*) FROM $table")).isEqualTo(250_003L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table", 250_003L)

            // Unfiltered value checks for every boundary row (including NULL and mixed-engine rows).
            val boundaryRows = computeActual(
                    "SELECT id, u32, u64 FROM $table WHERE id IN (1, 2, 3, 4, 5, 6, 7, 250001, 250002, 250003) ORDER BY id")
                    .materializedRows
            assertThat(boundaryRows.map { it.getField(1) }).containsExactly(
                    0L,
                    1L,
                    2_147_483_647L,
                    2_147_483_648L,
                    3_000_000_000L,
                    4_294_967_295L,
                    null,
                    3_500_000_000L,
                    4_294_967_295L,
                    3_000_000_000L)
            assertThat(boundaryRows.map { (it.getField(2) as BigDecimal?)?.toPlainString() }).containsExactly(
                    "0",
                    "1",
                    "9223372036854775807",
                    "9223372036854775808",
                    "10000000000000000000",
                    "18446744073709551615",
                    null,
                    "12000000000000000000",
                    "18446744073709551615",
                    "18446744073709551615")

            // Filtered predicates above signed limits match DuckDB; negative predicates return 0 rows.
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE u32 = BIGINT '2147483648'")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE u32 = 2147483648::UINTEGER", 1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE u32 = BIGINT '4294967295'")).isEqualTo(2L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE u32 = 4294967295::UINTEGER", 2L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE u32 > BIGINT '2147483647'")).isEqualTo(6L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE u32 > 2147483647::UINTEGER", 6L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE u32 < BIGINT '0'")).isEqualTo(0L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE u32 IS NULL")).isEqualTo(1L)

            assertThat(computeScalar("SELECT count(*) FROM $table WHERE u64 = DECIMAL '9223372036854775808'")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE u64 = 9223372036854775808::UBIGINT", 1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE u64 = DECIMAL '18446744073709551615'")).isEqualTo(3L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE u64 = 18446744073709551615::UBIGINT", 3L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE u64 > DECIMAL '9223372036854775807'")).isEqualTo(249_999L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE u64 > 9223372036854775807::UBIGINT", 249_999L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE u64 < DECIMAL '0'")).isEqualTo(0L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE u64 IS NULL")).isEqualTo(1L)

            // Compound filter on multi-row-group DuckDB file: u32/u64 skip unsafe worker pushdown while
            // sibling k still prunes non-matching row groups inside the 250,000-row DuckDB file.
            val u32Full = assertScan(
                    "SELECT count(*) FROM $table WHERE u32 = BIGINT '4294967295'",
                    expectedScalar = 2L,
                    expectedSplits = 3L)
            val u32Compound = assertScan(
                    "SELECT count(*) FROM $table WHERE u32 = BIGINT '4294967295' AND k = 6",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertThat(u32Compound.physicalInputPositions)
                    .`as`("unpromoted k still prunes row groups in multi-RG unsigned file")
                    .isLessThan(u32Full.physicalInputPositions)

            val u64Full = assertScan(
                    "SELECT count(*) FROM $table WHERE u64 = DECIMAL '18446744073709551615'",
                    expectedScalar = 3L,
                    expectedSplits = 3L)
            val u64Compound = assertScan(
                    "SELECT count(*) FROM $table WHERE u64 = DECIMAL '18446744073709551615' AND k = 6",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertThat(u64Compound.physicalInputPositions)
                    .`as`("unpromoted k still prunes row groups alongside u64 predicate")
                    .isLessThan(u64Full.physicalInputPositions)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun nestedContainersWithDuckdbUint32AndUint64DecodeExactly() {
        val tableName = "unsigned_nested_containers"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$table (" +
                            "id INTEGER, " +
                            "s STRUCT(u32 UINTEGER, u64 UBIGINT, label VARCHAR), " +
                            "a32 UINTEGER[], " +
                            "a64 UBIGINT[], " +
                            "m32_64 MAP(UINTEGER, UBIGINT), " +
                            "m64_32 MAP(UBIGINT, UINTEGER), " +
                            "deep STRUCT(arr UBIGINT[], m MAP(VARCHAR, UINTEGER)))")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(1, " +
                            "{'u32': 4294967295::UINTEGER, 'u64': 18446744073709551615::UBIGINT, 'label': 'max'}, " +
                            "[0::UINTEGER, 2147483648::UINTEGER, NULL::UINTEGER, 4294967295::UINTEGER], " +
                            "[0::UBIGINT, 9223372036854775808::UBIGINT, NULL::UBIGINT, 18446744073709551615::UBIGINT], " +
                            "MAP([3000000000::UINTEGER, 4294967295::UINTEGER], [10000000000000000000::UBIGINT, NULL::UBIGINT]), " +
                            "MAP([9223372036854775808::UBIGINT, 18446744073709551615::UBIGINT], [2147483648::UINTEGER, 4294967295::UINTEGER]), " +
                            "{'arr': [18446744073709551615::UBIGINT], 'm': MAP(['hi'], [3000000000::UINTEGER])}), " +
                            "(2, " +
                            "{'u32': NULL::UINTEGER, 'u64': NULL::UBIGINT, 'label': 'nulls'}, " +
                            "[], [], MAP([], []), MAP([], []), " +
                            "{'arr': [], 'm': MAP([], [])}), " +
                            "(3, NULL, NULL, NULL, NULL, NULL, NULL)")
                }
            }
            assertRowsWrittenToParquet(tableName)

            val rows = computeActual(
                    "SELECT id, s.u32, s.u64, s.label, a32, a64, " +
                            "element_at(m32_64, BIGINT '3000000000'), element_at(m32_64, BIGINT '4294967295'), " +
                            "element_at(m64_32, DECIMAL '9223372036854775808'), element_at(m64_32, DECIMAL '18446744073709551615'), " +
                            "element_at(deep.arr, 1), element_at(deep.m, 'hi'), " +
                            "cardinality(m32_64), cardinality(m64_32) " +
                            "FROM $table ORDER BY id")
                    .materializedRows
            assertThat(rows).hasSize(3)

            // Row 1: all values above signed 32/64-bit limits decode unsigned.
            assertThat(rows[0].getField(1)).isEqualTo(4_294_967_295L)
            assertThat((rows[0].getField(2) as BigDecimal).toPlainString()).isEqualTo("18446744073709551615")
            assertThat(rows[0].getField(3)).isEqualTo("max")
            assertThat(rows[0].getField(4)).isEqualTo(listOf(0L, 2_147_483_648L, null, 4_294_967_295L))
            @Suppress("UNCHECKED_CAST")
            val a64 = rows[0].getField(5) as List<BigDecimal?>
            assertThat(a64.map { it?.toPlainString() })
                    .containsExactly("0", "9223372036854775808", null, "18446744073709551615")
            assertThat((rows[0].getField(6) as BigDecimal).toPlainString()).isEqualTo("10000000000000000000")
            assertThat(rows[0].getField(7)).isNull()
            assertThat(rows[0].getField(8)).isEqualTo(2_147_483_648L)
            assertThat(rows[0].getField(9)).isEqualTo(4_294_967_295L)
            assertThat((rows[0].getField(10) as BigDecimal).toPlainString()).isEqualTo("18446744073709551615")
            assertThat(rows[0].getField(11)).isEqualTo(3_000_000_000L)
            assertThat(rows[0].getField(12)).isEqualTo(2L)
            assertThat(rows[0].getField(13)).isEqualTo(2L)

            // Row 2: NULL leaf values + empty containers.
            assertThat(rows[1].getField(1)).isNull()
            assertThat(rows[1].getField(2)).isNull()
            assertThat(rows[1].getField(3)).isEqualTo("nulls")
            assertThat(rows[1].getField(4)).isEqualTo(emptyList<Any>())
            assertThat(rows[1].getField(5)).isEqualTo(emptyList<Any>())
            assertThat(rows[1].getField(12)).isEqualTo(0L)
            assertThat(rows[1].getField(13)).isEqualTo(0L)

            // Row 3: NULL containers.
            assertThat(rows[2].getField(1)).isNull()
            assertThat(rows[2].getField(4)).isNull()
            assertThat(rows[2].getField(5)).isNull()
            assertThat(rows[2].getField(12)).isNull()
            assertThat(rows[2].getField(13)).isNull()

            // Filtered queries over nested unsigned fields match DuckDB.
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE s.u32 = BIGINT '4294967295'")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE s.u32 = 4294967295::UINTEGER", 1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE s.u64 = DECIMAL '18446744073709551615'")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE s.u64 = 18446744073709551615::UBIGINT", 1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE contains(a64, DECIMAL '18446744073709551615')"))
                    .isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE s IS NULL")).isEqualTo(1L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun promotedUint32ToBigintAndUint64ReadOldAndNewFiles() {
        val tableName = "unsigned_promoted_generations"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$table (id INTEGER, a UINTEGER, b UINTEGER)")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    // Pre-ALTER file with physical INT32 INTEGER(32, false) values above Int.MAX_VALUE.
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(1, 2147483648::UINTEGER, 2147483648::UINTEGER), " +
                            "(2, 4294967295::UINTEGER, 4294967295::UINTEGER), " +
                            "(3, NULL::UINTEGER, NULL::UINTEGER)")
                    stmt.execute("ALTER TABLE ducklake_db.$table ALTER a TYPE BIGINT")
                    stmt.execute("ALTER TABLE ducklake_db.$table ALTER b TYPE UBIGINT")
                    // Post-ALTER files: one lower range, one higher range so catalog stats pruning is exercised on `a`.
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(4, (-5)::BIGINT, 18446744073709551615::UBIGINT)")
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(5, 9000000000::BIGINT, 10000000000000000000::UBIGINT)")
                }
            }
            assertFileCount(table, 3L)

            val rows = computeActual("SELECT id, a, b FROM $table ORDER BY id").materializedRows
            assertThat(rows.map { it.getField(1) })
                    .containsExactly(2_147_483_648L, 4_294_967_295L, null, -5L, 9_000_000_000L)
            assertThat(rows.map { (it.getField(2) as BigDecimal?)?.toPlainString() })
                    .containsExactly("2147483648", "4294967295", null, "18446744073709551615", "10000000000000000000")

            // Filtering `a = 4294967295` retains the pre-ALTER file and prunes both out-of-range post-ALTER BIGINT files.
            assertScan(
                    "SELECT count(*) FROM $table WHERE a = BIGINT '4294967295'",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE a = 4294967295", 1L)

            // Filtering `a = 9000000000` retains pre-ALTER + matching post-ALTER file (prunes the -5 file).
            assertScan(
                    "SELECT count(*) FROM $table WHERE a = BIGINT '9000000000'",
                    expectedScalar = 1L,
                    expectedSplits = 2L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE a = 9000000000", 1L)

            // Filtering `b` across pre-ALTER UINT32 and post-ALTER UINT64 files returns exact matches.
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE b = DECIMAL '4294967295'")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE b = 4294967295::UBIGINT", 1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE b = DECIMAL '18446744073709551615'")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE b = 18446744073709551615::UBIGINT", 1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE a < BIGINT '0'")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE b < DECIMAL '0'")).isEqualTo(0L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun addFilesUint32AndUint64PreserveExactValuesAndPreventFalsePruning() {
        val dir = getIsolatedCatalog().dataDir.parent.resolve("unsigned_add_files")
        Files.createDirectories(dir)

        val uint32File = writeDuckdbParquet(
                dir.resolve("uint32_high.parquet"),
                "SELECT 2147483648::UINTEGER AS v UNION ALL SELECT 3000000000::UINTEGER " +
                        "UNION ALL SELECT 4294967295::UINTEGER UNION ALL SELECT NULL::UINTEGER")
        val bigintControl = writeDuckdbParquet(
                dir.resolve("bigint_control.parquet"),
                "SELECT 10::BIGINT AS v UNION ALL SELECT 20::BIGINT")
        // Every non-null UBIGINT value has bit 63 set so naive signed stats decoding would see min <= max < 0.
        val uint64File = writeDuckdbParquet(
                dir.resolve("uint64_high.parquet"),
                "SELECT 9223372036854775808::UBIGINT AS v UNION ALL SELECT 10000000000000000000::UBIGINT " +
                        "UNION ALL SELECT 18446744073709551615::UBIGINT UNION ALL SELECT NULL::UBIGINT")
        val decimalControl = writeDuckdbParquet(
                dir.resolve("decimal_control.parquet"),
                "SELECT 10::DECIMAL(20,0) AS v UNION ALL SELECT 20::DECIMAL(20,0)")
        val combinedUnsigned = writeDuckdbParquet(
                dir.resolve("combined_unsigned.parquet"),
                "SELECT 3000000000::UINTEGER AS u32, 18446744073709551615::UBIGINT AS u64 " +
                        "UNION ALL SELECT 4294967295::UINTEGER, 9223372036854775808::UBIGINT")

        assertUnsignedParquetLeaf(uint32File, "v", Type.INT32, 32)
        assertUnsignedParquetLeaf(uint64File, "v", Type.INT64, 64)

        val bigintTable = "test_schema.add_files_u32_bigint"
        val decimalTable = "test_schema.add_files_u64_decimal"
        val nativeUnsignedTable = "test_schema.add_files_native_unsigned"
        try {
            // 1) add_files UINT32 -> BIGINT table
            computeActual("CREATE TABLE $bigintTable (v BIGINT)")
            addFiles("add_files_u32_bigint", uint32File, bigintControl)

            val u32Stats = storedStats("add_files_u32_bigint", "v").getValue(uint32File.toString())
            assertThat(u32Stats.valueCount).isEqualTo(3L)
            assertThat(u32Stats.nullCount).isEqualTo(1L)
            assertThat(u32Stats.minValue).isNull()
            assertThat(u32Stats.maxValue).isNull()

            assertThat(computeActual("SELECT v FROM $bigintTable ORDER BY v NULLS LAST")
                    .materializedRows.map { it.getField(0) })
                    .containsExactly(10L, 20L, 2_147_483_648L, 3_000_000_000L, 4_294_967_295L, null)
            // Control BIGINT file [10, 20] prunes, while unsigned UINT32 file is retained and returns exact match.
            assertScan("SELECT count(*) FROM $bigintTable WHERE v = BIGINT '3000000000'", 1L, 1L)
            assertScan("SELECT count(*) FROM $bigintTable WHERE v = BIGINT '4294967295'", 1L, 1L)
            assertScan("SELECT count(*) FROM $bigintTable WHERE v < BIGINT '0'", 0L, 1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$bigintTable WHERE v = 3000000000", 1L)

            // 2) add_files UINT64 -> DECIMAL(20, 0) table
            computeActual("CREATE TABLE $decimalTable (v DECIMAL(20, 0))")
            addFiles("add_files_u64_decimal", uint64File, decimalControl)

            val u64Stats = storedStats("add_files_u64_decimal", "v").getValue(uint64File.toString())
            assertThat(u64Stats.valueCount).isEqualTo(3L)
            assertThat(u64Stats.nullCount).isEqualTo(1L)
            assertThat(u64Stats.minValue).isNull()
            assertThat(u64Stats.maxValue).isNull()

            assertThat(computeActual("SELECT v FROM $decimalTable ORDER BY v NULLS LAST")
                    .materializedRows.map { (it.getField(0) as BigDecimal?)?.toPlainString() })
                    .containsExactly("10", "20", "9223372036854775808", "10000000000000000000", "18446744073709551615", null)
            // Control DECIMAL(20,0) file [10, 20] prunes, while unsigned UINT64 file is NOT falsely excluded.
            assertScan("SELECT count(*) FROM $decimalTable WHERE v = DECIMAL '9223372036854775808'", 1L, 1L)
            assertScan("SELECT count(*) FROM $decimalTable WHERE v = DECIMAL '18446744073709551615'", 1L, 1L)
            assertScan("SELECT count(*) FROM $decimalTable WHERE v < DECIMAL '0'", 0L, 1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$decimalTable WHERE v = 18446744073709551615::DECIMAL(20,0)", 1L)

            // 3) add_files UINT32 + UINT64 into a DuckDB-created native (UINTEGER, UBIGINT) table
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$nativeUnsignedTable (u32 UINTEGER, u64 UBIGINT)")
                }
            }
            addFiles("add_files_native_unsigned", combinedUnsigned)
            val combinedRows = computeActual("SELECT u32, u64 FROM $nativeUnsignedTable ORDER BY u32").materializedRows
            assertThat(combinedRows.map { it.getField(0) }).containsExactly(3_000_000_000L, 4_294_967_295L)
            assertThat(combinedRows.map { (it.getField(1) as BigDecimal).toPlainString() })
                    .containsExactly("18446744073709551615", "9223372036854775808")
            assertThat(computeScalar(
                    "SELECT count(*) FROM $nativeUnsignedTable WHERE u64 = DECIMAL '18446744073709551615'"))
                    .isEqualTo(1L)
            assertDuckdbLong(
                    "SELECT count(*) FROM ducklake_db.$nativeUnsignedTable WHERE u64 = 18446744073709551615::UBIGINT",
                    1L)
        }
        finally {
            tryDropTable(bigintTable)
            tryDropTable(decimalTable)
            tryDropTable(nativeUnsignedTable)
        }
    }

    private data class ScanMetrics(val splits: Long, val physicalInputPositions: Long)

    private data class StoredColumnStats(
            val valueCount: Long?,
            val nullCount: Long?,
            val minValue: String?,
            val maxValue: String?)

    private fun assertScan(sql: String, expectedScalar: Long, expectedSplits: Long): ScanMetrics {
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("result of %s", sql).containsExactly(expectedScalar)
        val scans = runner.coordinator.queryManager.getFullQueryInfo(result.queryId())
                .queryStats
                .operatorSummaries
                .filter { it.operatorType == "ScanFilterAndProjectOperator" || it.operatorType == "TableScanOperator" }
        val drivers = scans.sumOf { it.totalDrivers }
        val bytesRead = scans.sumOf { it.physicalInputDataSize.toBytes() }
        val positionsRead = scans.sumOf { it.physicalInputPositions }
        val scanned = if (drivers == 1L && bytesRead == 0L) 0L else drivers
        assertThat(scanned).`as`("splits scanned by %s", sql).isEqualTo(expectedSplits)
        return ScanMetrics(scanned, positionsRead)
    }

    private fun assertUnsignedParquetLeaf(path: Path, columnName: String, expectedType: Type, expectedBits: Int) {
        val footer = readParquetFooter(path)
        val element = footer.schema.single { it.name.equals(columnName, ignoreCase = true) }
        assertThat(element.type).`as`("physical type of %s in %s", columnName, path).isEqualTo(expectedType)
        val hasLogicalUnsigned = element.isSetLogicalType &&
                element.logicalType.setField == LogicalType._Fields.INTEGER &&
                element.logicalType.integer.bitWidth.toInt() == expectedBits &&
                !element.logicalType.integer.isIsSigned
        val expectedConverted = when (expectedBits) {
            32 -> ConvertedType.UINT_32
            64 -> ConvertedType.UINT_64
            else -> error("Unsupported unsigned bit width: $expectedBits")
        }
        val hasConvertedUnsigned = element.isSetConverted_type && element.converted_type == expectedConverted
        assertThat(hasLogicalUnsigned || hasConvertedUnsigned)
                .`as`("unsigned annotation on %s in %s (logical=%s converted=%s)",
                        columnName, path, element.logicalType, element.converted_type)
                .isTrue()
    }

    private fun assertFileCount(table: String, expected: Long) {
        val (schema, name) = table.split('.')
        assertThat(computeScalar("SELECT count(*) FROM $schema.\"$name\$files\""))
                .`as`("data files of %s", table)
                .isEqualTo(expected)
    }

    private fun activeDataFilePaths(unqualifiedTable: String): List<Path> {
        val rows = computeActual("SELECT path FROM test_schema.\"$unqualifiedTable\$files\"").materializedRows
        return rows.map { row ->
            val stored = row.getField(0) as String
            val direct = Path.of(stored)
            if (direct.isAbsolute && Files.exists(direct)) {
                direct.toAbsolutePath()
            }
            else {
                val baseName = direct.fileName.toString()
                Files.walk(getIsolatedCatalog().dataDir).use { walk ->
                    walk.filter { it.fileName.toString() == baseName }.findFirst().orElseThrow().toAbsolutePath()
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
                        "files => ARRAY[$arrayLiteral])")
    }

    private fun storedStats(tableName: String, columnName: String): Map<String, StoredColumnStats> {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
            connection.prepareStatement(
                    "SELECT f.path, s.value_count, s.null_count, s.min_value, s.max_value " +
                            "FROM ducklake_file_column_stats s " +
                            "JOIN ducklake_data_file f ON f.data_file_id = s.data_file_id " +
                            "JOIN ducklake_column c ON c.table_id = s.table_id AND c.column_id = s.column_id " +
                            "JOIN ducklake_table t ON t.table_id = s.table_id " +
                            "WHERE t.table_name = ? AND c.column_name = ? " +
                            "AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL AND f.end_snapshot IS NULL")
                    .use { statement ->
                        statement.setString(1, tableName)
                        statement.setString(2, columnName)
                        statement.executeQuery().use { rs ->
                            val out = linkedMapOf<String, StoredColumnStats>()
                            while (rs.next()) {
                                val path = rs.getString(1)
                                val valueCount = rs.getLong(2).takeUnless { rs.wasNull() }
                                val nullCount = rs.getLong(3).takeUnless { rs.wasNull() }
                                out[path] = StoredColumnStats(valueCount, nullCount, rs.getString(4), rs.getString(5))
                            }
                            return out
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
}
