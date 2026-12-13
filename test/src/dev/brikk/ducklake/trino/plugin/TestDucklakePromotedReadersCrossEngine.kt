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

import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.nio.file.Path
import java.sql.SQLException

/**
 * Cross-engine regressions for reading and filtering promoted Parquet data files across schema
 * evolution (`REAL -> DOUBLE`, signed/unsigned integers `-> REAL/DOUBLE`, `DATE -> TIMESTAMP`):
 *  - unfiltered and filtered reads match DuckDB bit-for-bit across old and new file generations,
 *  - coordinator catalog-stats pruning retains pre-promotion files and prunes post-promotion files,
 *  - worker row-group pushdown skips unsafe coerced columns on old-era files while preserving safe
 *    row-group pruning on unpromoted sibling columns and on post-promotion multi-row-group files.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakePromotedReadersCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "promoted-readers-cross-engine"

    @Test
    fun realToDoublePromotedFilesFilteredUnfilteredAndPruning() {
        val tableName = "prom_real_to_double_rg"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$table (c FLOAT, k INTEGER)")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    // Multi-row-group REAL-era file: row groups split across k ranges, with 0.1f in first RG.
                    stmt.execute("INSERT INTO ducklake_db.$table " +
                            "SELECT CASE WHEN i = 1 THEN 0.1::FLOAT WHEN i = 2 THEN (-0.1)::FLOAT " +
                            "WHEN i = 3 THEN '-Infinity'::FLOAT WHEN i = 4 THEN 'Infinity'::FLOAT " +
                            "WHEN i = 5 THEN 'NaN'::FLOAT WHEN i = 6 THEN NULL::FLOAT " +
                            "ELSE 5.5::FLOAT END, i::INTEGER " +
                            "FROM range(1, 250001) t(i) ORDER BY i")
                    stmt.execute("ALTER TABLE ducklake_db.$table ALTER c TYPE DOUBLE")
                    // Post-promotion DOUBLE-era files: one multi-row-group file with two distinct ranges,
                    // plus one higher-range file that catalog stats should prune.
                    stmt.execute("INSERT INTO ducklake_db.$table " +
                            "SELECT CASE WHEN i <= 125000 THEN 10.5::DOUBLE ELSE 20.5::DOUBLE END, " +
                            "(250000 + i)::INTEGER " +
                            "FROM range(1, 250001) t(i) ORDER BY i")
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES (100.25::DOUBLE, 600000)")
                }
            }
            assertFileCount(table, 3L)
            val filePaths = activeDataFilePaths(tableName)
            assertThat(filePaths.count { readParquetFooter(it).row_groups.size >= 2 })
                    .`as`("both REAL-era and DOUBLE-era bulk files span multiple row groups")
                    .isEqualTo(2)

            // Unfiltered scan across REAL-era and DOUBLE-era files.
            assertThat(computeScalar("SELECT count(*) FROM $table")).isEqualTo(500_001L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table", 500_001L)

            // Filtered equality on widened REAL 0.1 (0.10000000149011612 != DOUBLE 0.1):
            // catalog stats keep the REAL-era file (1 split) and prune both DOUBLE-era files.
            val widenedHit = assertScan(
                    "SELECT count(*) FROM $table WHERE c = CAST(REAL '0.1' AS DOUBLE)",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE c = CAST(0.1::FLOAT AS DOUBLE)", 1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE c = DOUBLE '0.1'")).isEqualTo(0L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE c = 0.1::DOUBLE", 0L)

            // Compound filter on REAL-era file: c skips unsafe worker pushdown while unpromoted k
            // still prunes non-matching row groups inside the 250,000-row REAL-era file.
            val compoundReal = assertScan(
                    "SELECT count(*) FROM $table WHERE c = CAST(REAL '0.1' AS DOUBLE) AND k = 1",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertThat(compoundReal.physicalInputPositions)
                    .`as`("unpromoted k still prunes row groups in REAL-era file")
                    .isLessThan(widenedHit.physicalInputPositions)

            // Post-promotion DOUBLE-era multi-row-group file keeps BOTH catalog stats pruning
            // (drops the 100.25 file; keeps REAL-era + mid DOUBLE file = 2 splits) AND row-group
            // pruning inside the 250,000-row DOUBLE-era file (only the 20.5 row group is read).
            val doubleHit = assertScan(
                    "SELECT count(*) FROM $table WHERE c = 20.5e0",
                    expectedScalar = 125_000L,
                    expectedSplits = 2L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE c = 20.5::DOUBLE", 125_000L)
            assertThat(doubleHit.physicalInputPositions)
                    .`as`("DOUBLE-era multi-row-group file prunes the 10.5 row group")
                    .isLessThan(500_000L)

            // Special float values & NULL predicates match DuckDB.
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE c = -infinity()")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE c = infinity()")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE is_nan(c)")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE c IS NULL")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE c < -0.1e0")).isEqualTo(2L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE c < (-0.1)::DOUBLE", 2L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun identityPartitionedRealToDoubleDoesNotDropHistoricalFloatFile() {
        val tableName = "prom_real_id_part"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$table (c FLOAT, k INTEGER)")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    stmt.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (c)")
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES (0.1::FLOAT, 1)")
                    stmt.execute("ALTER TABLE ducklake_db.$table ALTER c TYPE DOUBLE")
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES (10.5::DOUBLE, 2)")
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES (20.5::DOUBLE, 3)")
                }
            }
            assertFileCount(table, 3L)

            // Historical FLOAT partition text "0.1" must not exclude widened DOUBLE 0.10000000149011612,
            // while post-promotion DOUBLE partitions still prune.
            assertScan(
                    "SELECT sum(k) FROM $table WHERE c = CAST(REAL '0.1' AS DOUBLE)",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertDuckdbLong("SELECT sum(k) FROM ducklake_db.$table WHERE c = CAST(0.1::FLOAT AS DOUBLE)", 1L)
            assertScan(
                    "SELECT sum(k) FROM $table WHERE c = 20.5e0",
                    expectedScalar = 3L,
                    expectedSplits = 2L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun intToDoubleAndRealPromotedOldFilesFilteredUnfilteredAndPruning() {
        val dblName = "prom_int_to_double"
        val dblTable = "test_schema.$dblName"
        val realName = "prom_int_to_real"
        val realTable = "test_schema.$realName"
        try {
            // 1) Signed integer widths -> DOUBLE (DuckDB-created + multi-row-group + Trino ALTER control)
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$dblTable " +
                            "(t TINYINT, s SMALLINT, i INTEGER, b BIGINT, k INTEGER)")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$dblName')")
                    stmt.execute("INSERT INTO ducklake_db.$dblTable " +
                            "SELECT CASE WHEN n = 1 THEN (-128)::TINYINT WHEN n = 2 THEN 127::TINYINT " +
                            "WHEN n = 3 THEN NULL::TINYINT ELSE 7::TINYINT END, " +
                            "CASE WHEN n = 1 THEN (-32768)::SMALLINT WHEN n = 2 THEN 32767::SMALLINT " +
                            "WHEN n = 3 THEN NULL::SMALLINT ELSE 42::SMALLINT END, " +
                            "CASE WHEN n = 1 THEN (-2147483648)::INTEGER WHEN n = 2 THEN 2147483647::INTEGER " +
                            "WHEN n = 3 THEN NULL::INTEGER ELSE 100::INTEGER END, " +
                            "CASE WHEN n = 1 THEN (-9223372036854775808)::BIGINT " +
                            "WHEN n = 2 THEN 9007199254740993::BIGINT " +
                            "WHEN n = 3 THEN NULL::BIGINT ELSE 1000::BIGINT END, " +
                            "n::INTEGER FROM range(1, 250001) r(n) ORDER BY n")
                    stmt.execute("ALTER TABLE ducklake_db.$dblTable ALTER t TYPE DOUBLE")
                    stmt.execute("ALTER TABLE ducklake_db.$dblTable ALTER s TYPE DOUBLE")
                    stmt.execute("ALTER TABLE ducklake_db.$dblTable ALTER i TYPE DOUBLE")
                    stmt.execute("ALTER TABLE ducklake_db.$dblTable ALTER b TYPE DOUBLE")
                    // Post-promotion DOUBLE-era files (one multi-row-group, one higher range)
                    stmt.execute("INSERT INTO ducklake_db.$dblTable " +
                            "SELECT 500.5::DOUBLE, 500.5::DOUBLE, " +
                            "CASE WHEN n <= 125000 THEN 500.5::DOUBLE ELSE 750.5::DOUBLE END, " +
                            "500.5::DOUBLE, (250000 + n)::INTEGER " +
                            "FROM range(1, 250001) r(n) ORDER BY n")
                    stmt.execute("INSERT INTO ducklake_db.$dblTable VALUES (900.25, 900.25, 900.25, 900.25, 600000)")
                }
            }
            assertFileCount(dblTable, 3L)

            // Unfiltered scan across INT-era and DOUBLE-era files matches DuckDB exact values.
            assertThat(computeScalar("SELECT count(*) FROM $dblTable")).isEqualTo(500_001L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$dblTable", 500_001L)
            val edgeRows = computeActual(
                    "SELECT k, t, s, i, b FROM $dblTable WHERE k IN (1, 2, 3, 600000) ORDER BY k")
                    .materializedRows
            assertThat(edgeRows).hasSize(4)
            assertThat(edgeRows[0].getField(1)).isEqualTo(-128.0)
            assertThat(edgeRows[0].getField(2)).isEqualTo(-32768.0)
            assertThat(edgeRows[0].getField(3)).isEqualTo(-2147483648.0)
            assertThat(edgeRows[0].getField(4)).isEqualTo(Long.MIN_VALUE.toDouble())
            assertThat(edgeRows[1].getField(1)).isEqualTo(127.0)
            assertThat(edgeRows[1].getField(2)).isEqualTo(32767.0)
            assertThat(edgeRows[1].getField(3)).isEqualTo(2147483647.0)
            assertThat(edgeRows[1].getField(4)).isEqualTo(9007199254740993L.toDouble())
            assertThat(edgeRows[2].getField(1)).isNull()
            assertThat(edgeRows[2].getField(2)).isNull()
            assertThat(edgeRows[2].getField(3)).isNull()
            assertThat(edgeRows[2].getField(4)).isNull()
            assertThat(edgeRows[3].getField(3)).isEqualTo(900.25)

            // Filtered scans on promoted INT-era columns: skip unsafe worker pushdown (no type error),
            // keep catalog stats pruning on post-promotion files, keep sibling k row-group pruning.
            val intEraFull = assertScan(
                    "SELECT count(*) FROM $dblTable WHERE i = -2147483648.0e0",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$dblTable WHERE i = (-2147483648.0)::DOUBLE", 1L)
            val intEraCompound = assertScan(
                    "SELECT count(*) FROM $dblTable WHERE i = -2147483648.0e0 AND k = 1",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertThat(intEraCompound.physicalInputPositions)
                    .`as`("unpromoted k still prunes row groups in INT-era file")
                    .isLessThan(intEraFull.physicalInputPositions)
            assertThat(computeScalar("SELECT count(*) FROM $dblTable WHERE b = 9007199254740992.0e0")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$dblTable WHERE b = 9007199254740992.0::DOUBLE", 1L)
            assertThat(computeScalar("SELECT count(*) FROM $dblTable WHERE i IS NULL")).isEqualTo(1L)

            // Post-promotion DOUBLE-era multi-row-group file keeps both catalog stats & row-group pruning.
            val postDouble = assertScan(
                    "SELECT count(*) FROM $dblTable WHERE i = 750.5e0",
                    expectedScalar = 125_000L,
                    expectedSplits = 2L)
            assertThat(postDouble.physicalInputPositions).isLessThan(500_000L)

            // 2) Trino-initiated INT32/INT64 -> REAL promotion across file generations.
            computeActual("CREATE TABLE $realTable (i INTEGER, b BIGINT)")
            computeActual("INSERT INTO $realTable VALUES (-10, -100000), (16777217, 9223372036854775807), (NULL, NULL)")
            computeActual("ALTER TABLE $realTable ALTER COLUMN i SET DATA TYPE REAL")
            computeActual("ALTER TABLE $realTable ALTER COLUMN b SET DATA TYPE REAL")
            computeActual("INSERT INTO $realTable VALUES (REAL '1.5', REAL '2.5')")
            computeActual("INSERT INTO $realTable VALUES (REAL '50.5', REAL '60.5')")
            assertFileCount(realTable, 3L)

            assertThat(computeScalar("SELECT typeof(i) FROM $realTable LIMIT 1")).isEqualTo("real")
            assertThat(computeScalar("SELECT count(*) FROM $realTable")).isEqualTo(5L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$realTable", 5L)
            // 16777217 rounds to 16777216.0f in IEEE-754 float (round-to-nearest-even).
            assertScan(
                    "SELECT count(*) FROM $realTable WHERE i = REAL '16777216.0'",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$realTable WHERE i = 16777216.0::FLOAT", 1L)
            assertScan(
                    "SELECT count(*) FROM $realTable WHERE i = REAL '50.5'",
                    expectedScalar = 1L,
                    expectedSplits = 2L)
            assertThat(computeScalar("SELECT count(*) FROM $realTable WHERE b = CAST(BIGINT '9223372036854775807' AS REAL)"))
                    .isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $realTable WHERE i IS NULL")).isEqualTo(1L)
        }
        finally {
            tryDropTable(dblTable)
            tryDropTable(realTable)
        }
    }

    @Test
    fun unsignedIntToFloatAndDoublePromotedOldFilesMatchDuckdb() {
        val tableName = "prom_uint_to_float"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$table " +
                            "(u8 UTINYINT, u16 USMALLINT, u32 UINTEGER, u64 UBIGINT, u32f UINTEGER, u64f UBIGINT)")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(255, 65535, 4294967295, 18446744073709551615, 3000000000, 18446744073709551615), " +
                            "(0, 0, 0, 0, 0, 0), " +
                            "(NULL, NULL, NULL, NULL, NULL, NULL)")
                    stmt.execute("ALTER TABLE ducklake_db.$table ALTER u8 TYPE DOUBLE")
                    stmt.execute("ALTER TABLE ducklake_db.$table ALTER u16 TYPE DOUBLE")
                    stmt.execute("ALTER TABLE ducklake_db.$table ALTER u32 TYPE DOUBLE")
                    stmt.execute("ALTER TABLE ducklake_db.$table ALTER u64 TYPE DOUBLE")
                    stmt.execute("ALTER TABLE ducklake_db.$table ALTER u32f TYPE FLOAT")
                    stmt.execute("ALTER TABLE ducklake_db.$table ALTER u64f TYPE FLOAT")
                }
            }

            val rows = computeActual("SELECT u8, u16, u32, u64, u32f, u64f FROM $table ORDER BY u8 NULLS LAST")
                    .materializedRows
            assertThat(rows).hasSize(3)
            assertThat(rows[0].getField(0)).isEqualTo(0.0)
            assertThat(rows[0].getField(2)).isEqualTo(0.0)
            assertThat(rows[0].getField(3)).isEqualTo(0.0)
            assertThat(rows[1].getField(0)).isEqualTo(255.0)
            assertThat(rows[1].getField(1)).isEqualTo(65535.0)
            assertThat(rows[1].getField(2)).isEqualTo(4294967295.0)
            assertThat(rows[1].getField(3)).isEqualTo(18446744073709551616.0)
            assertThat(rows[1].getField(4)).isEqualTo(3000000000.0f)
            assertThat(rows[1].getField(5)).isEqualTo(18446744073709551616.0f)
            assertThat(rows[2].getField(0)).isNull()

            assertThat(computeScalar("SELECT count(*) FROM $table WHERE u32 = 4294967295.0e0")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE u32 = 4294967295.0::DOUBLE", 1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE u64 = 18446744073709551616.0e0")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE u64 = 18446744073709551616.0::DOUBLE", 1L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun dateToTimestampPromotedOldFilesFilteredUnfilteredAndPruning() {
        val tableName = "prom_date_to_ts"
        val table = "test_schema.$tableName"
        val precName = "prom_date_to_ts_prec"
        val precTable = "test_schema.$precName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$table (d DATE, k INTEGER)")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    // Multi-row-group DATE-era file including pre-epoch, epoch, leap day, NULL.
                    stmt.execute("INSERT INTO ducklake_db.$table " +
                            "SELECT CASE WHEN n = 1 THEN DATE '1969-12-31' " +
                            "WHEN n = 2 THEN DATE '1970-01-01' " +
                            "WHEN n = 3 THEN DATE '2020-02-29' " +
                            "WHEN n = 4 THEN DATE '0001-01-01' " +
                            "WHEN n = 5 THEN NULL::DATE " +
                            "ELSE DATE '2020-01-05' END, n::INTEGER " +
                            "FROM range(1, 250001) r(n) ORDER BY n")
                    stmt.execute("ALTER TABLE ducklake_db.$table ALTER d TYPE TIMESTAMP")
                    // Post-promotion TIMESTAMP-era multi-row-group file + later file.
                    stmt.execute("INSERT INTO ducklake_db.$table " +
                            "SELECT CASE WHEN n <= 125000 THEN TIMESTAMP '2024-06-15 08:30:00' " +
                            "ELSE TIMESTAMP '2025-06-15 12:45:30.123456' END, (250000 + n)::INTEGER " +
                            "FROM range(1, 250001) r(n) ORDER BY n")
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES (TIMESTAMP '2030-01-01 00:00:00', 600000)")
                }
            }
            assertFileCount(table, 3L)

            // Unfiltered scan matches DuckDB.
            assertThat(computeScalar("SELECT count(*) FROM $table")).isEqualTo(500_001L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table", 500_001L)
            val edgeRows = computeActual(
                    "SELECT k, CAST(d AS VARCHAR) FROM $table WHERE k IN (1, 2, 3, 4, 5, 600000) ORDER BY k")
                    .materializedRows
            assertThat(edgeRows.map { it.getField(1) }).containsExactly(
                    "1969-12-31 00:00:00.000000",
                    "1970-01-01 00:00:00.000000",
                    "2020-02-29 00:00:00.000000",
                    "0001-01-01 00:00:00.000000",
                    null,
                    "2030-01-01 00:00:00.000000")

            // Filtered on DATE-era value: catalog stats keep DATE-era file & prune both TIMESTAMP-era files.
            val dateEraHit = assertScan(
                    "SELECT count(*) FROM $table WHERE d = TIMESTAMP '2020-02-29 00:00:00.000000'",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE d = TIMESTAMP '2020-02-29 00:00:00'", 1L)

            // Compound filter on DATE-era file: d skips unsafe worker pushdown while unpromoted k
            // still prunes row groups inside the DATE-era file.
            val dateEraCompound = assertScan(
                    "SELECT count(*) FROM $table WHERE d = TIMESTAMP '2020-02-29 00:00:00.000000' AND k = 3",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertThat(dateEraCompound.physicalInputPositions).isLessThan(dateEraHit.physicalInputPositions)

            // Post-promotion TIMESTAMP-era multi-row-group file keeps both catalog stats & row-group pruning.
            val postTsHit = assertScan(
                    "SELECT count(*) FROM $table WHERE d = TIMESTAMP '2025-06-15 12:45:30.123456'",
                    expectedScalar = 125_000L,
                    expectedSplits = 2L)
            assertDuckdbLong(
                    "SELECT count(*) FROM ducklake_db.$table WHERE d = TIMESTAMP '2025-06-15 12:45:30.123456'",
                    125_000L)
            assertThat(postTsHit.physicalInputPositions).isLessThan(500_000L)

            assertThat(computeScalar("SELECT count(*) FROM $table WHERE d < TIMESTAMP '1970-01-01 00:00:00'"))
                    .isEqualTo(2L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE d IS NULL")).isEqualTo(1L)

            // All supported DuckLake TIMESTAMP precisions (s / ms / us / ns) + Trino ALTER.
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$precTable (ds DATE, dms DATE, dns DATE)")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$precName')")
                    stmt.execute("INSERT INTO ducklake_db.$precTable VALUES " +
                            "(DATE '2020-01-05', DATE '2020-01-05', DATE '2020-01-05')")
                    stmt.execute("ALTER TABLE ducklake_db.$precTable ALTER ds TYPE TIMESTAMP_S")
                    stmt.execute("ALTER TABLE ducklake_db.$precTable ALTER dms TYPE TIMESTAMP_MS")
                    stmt.execute("ALTER TABLE ducklake_db.$precTable ALTER dns TYPE TIMESTAMP_NS")
                }
            }
            val precRow = computeActual("SELECT CAST(ds AS VARCHAR), CAST(dms AS VARCHAR), CAST(dns AS VARCHAR) FROM $precTable")
                    .materializedRows.single()
            assertThat(precRow.getField(0)).isEqualTo("2020-01-05 00:00:00")
            assertThat(precRow.getField(1)).isEqualTo("2020-01-05 00:00:00.000")
            assertThat(precRow.getField(2)).isEqualTo("2020-01-05 00:00:00.000000000")
            assertThat(computeScalar(
                    "SELECT count(*) FROM $precTable WHERE dns = TIMESTAMP '2020-01-05 00:00:00.000000000'"))
                    .isEqualTo(1L)
        }
        finally {
            tryDropTable(table)
            tryDropTable(precTable)
        }
    }

    @Test
    fun dateInfinityPromotedToTimestampFailsLoudlyInsteadOfWrapping() {
        val tableName = "prom_date_inf_ts"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$table (d DATE)")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES (DATE 'infinity')")
                    stmt.execute("ALTER TABLE ducklake_db.$table ALTER d TYPE TIMESTAMP")
                }
            }

            assertTrinoExceptionThrownBy {
                computeActual("SELECT d FROM $table")
            }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun dateToTimestampNsRespectsInt64NanosecondRange() {
        val okName = "prom_date_ts_ns_ok"
        val okTable = "test_schema.$okName"
        val highName = "prom_date_ts_ns_high"
        val highTable = "test_schema.$highName"
        val lowName = "prom_date_ts_ns_low"
        val lowTable = "test_schema.$lowName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    for (name in listOf(okName, highName, lowName)) {
                        stmt.execute("CREATE TABLE ducklake_db.test_schema.$name (d DATE)")
                        stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                                "schema => 'test_schema', table_name => '$name')")
                    }
                    stmt.execute("INSERT INTO ducklake_db.$okTable VALUES (DATE '1677-09-22'), (DATE '2262-04-11')")
                    stmt.execute("INSERT INTO ducklake_db.$highTable VALUES (DATE '2262-04-12')")
                    stmt.execute("INSERT INTO ducklake_db.$lowTable VALUES (DATE '1677-09-21')")
                    for (name in listOf(okName, highName, lowName)) {
                        stmt.execute("ALTER TABLE ducklake_db.test_schema.$name ALTER d TYPE TIMESTAMP_NS")
                    }
                }
            }

            // Boundary dates inside INT64 nanosecond range succeed in both Trino and DuckDB.
            val okRows = computeActual("SELECT CAST(d AS VARCHAR) FROM $okTable ORDER BY d")
                    .materializedRows.map { it.getField(0) }
            assertThat(okRows).containsExactly(
                    "1677-09-22 00:00:00.000000000",
                    "2262-04-11 00:00:00.000000000")
            assertThat(computeScalar(
                    "SELECT count(*) FROM $okTable WHERE d = TIMESTAMP '2262-04-11 00:00:00.000000000'"))
                    .isEqualTo(1L)
            assertDuckdbLong(
                    "SELECT count(*) FROM ducklake_db.$okTable WHERE d = TIMESTAMP_NS '2262-04-11 00:00:00'",
                    1L)
            assertDuckdbLong(
                    "SELECT count(*) FROM ducklake_db.$okTable WHERE d = TIMESTAMP_NS '1677-09-22 00:00:00'",
                    1L)

            // One day outside INT64 nanosecond range fails loudly in Trino (matching DuckDB's rejection).
            assertTrinoExceptionThrownBy {
                computeActual("SELECT d FROM $highTable")
            }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
            assertTrinoExceptionThrownBy {
                computeActual("SELECT d FROM $lowTable")
            }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    for (oobTable in listOf(highTable, lowTable)) {
                        assertThatThrownBy {
                            stmt.executeQuery("SELECT d FROM ducklake_db.$oobTable").use { rs ->
                                while (rs.next()) {
                                    rs.getObject(1)
                                }
                            }
                        }.isInstanceOf(SQLException::class.java)
                    }
                }
            }
        }
        finally {
            tryDropTable(okTable)
            tryDropTable(highTable)
            tryDropTable(lowTable)
        }
    }

    @Test
    fun nestedStructFieldsPromotedIntAndDateReadAcrossGenerations() {
        val tableName = "prom_nested_struct"
        val table = "test_schema.$tableName"
        try {
            computeActual("CREATE TABLE $table (id INTEGER, s ROW(a INTEGER, b BIGINT, d DATE))")
            computeActual("INSERT INTO $table VALUES " +
                    "(1, CAST(ROW(42, BIGINT '9007199254740993', DATE '2020-01-05') AS ROW(a INTEGER, b BIGINT, d DATE))), " +
                    "(2, CAST(ROW(NULL, NULL, NULL) AS ROW(a INTEGER, b BIGINT, d DATE))), " +
                    "(3, NULL)")
            computeActual("ALTER TABLE $table ALTER COLUMN s.a SET DATA TYPE REAL")
            computeActual("ALTER TABLE $table ALTER COLUMN s.b SET DATA TYPE DOUBLE")
            computeActual("ALTER TABLE $table ALTER COLUMN s.d SET DATA TYPE TIMESTAMP(6)")
            computeActual("INSERT INTO $table VALUES " +
                    "(4, CAST(ROW(REAL '1.5', 2.5e0, TIMESTAMP '2025-06-15 12:30:00.000000') AS ROW(a REAL, b DOUBLE, d TIMESTAMP(6))))")

            val rows = computeActual("SELECT id, s.a, s.b, CAST(s.d AS VARCHAR) FROM $table ORDER BY id")
                    .materializedRows
            assertThat(rows).hasSize(4)
            assertThat(rows[0].getField(1)).isEqualTo(42.0f)
            assertThat(rows[0].getField(2)).isEqualTo(9007199254740993L.toDouble())
            assertThat(rows[0].getField(3)).isEqualTo("2020-01-05 00:00:00.000000")
            assertThat(rows[1].getField(1)).isNull()
            assertThat(rows[1].getField(2)).isNull()
            assertThat(rows[1].getField(3)).isNull()
            assertThat(rows[2].getField(1)).isNull()
            assertThat(rows[3].getField(1)).isEqualTo(1.5f)
            assertThat(rows[3].getField(2)).isEqualTo(2.5)
            assertThat(rows[3].getField(3)).isEqualTo("2025-06-15 12:30:00.000000")
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE s IS NULL")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE s IS NOT NULL AND s.a IS NULL")).isEqualTo(1L)
            assertDuckdbLong("SELECT count(*) FROM ducklake_db.$table WHERE s.a = 42.0::FLOAT", 1L)
        }
        finally {
            tryDropTable(table)
        }
    }

    private data class ScanMetrics(val splits: Long, val physicalInputPositions: Long)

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
