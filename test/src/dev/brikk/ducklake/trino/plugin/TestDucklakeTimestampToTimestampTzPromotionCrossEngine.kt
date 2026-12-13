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

import dev.brikk.ducklake.catalog.testing.CatalogQueries
import dev.brikk.ducklake.catalog.testing.CatalogTestSupport
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.sql.DriverManager
import java.sql.SQLException

/**
 * Cross-engine coverage for `TIMESTAMP -> TIMESTAMPTZ` type promotion (`RV-18k`):
 *  - DuckLake stores `timestamptz` at microsecond precision (6), so `TIMESTAMP(9)` / `TIMESTAMP_NS`
 *    (and any target precision narrowing or exceeding precision 6) must be rejected loudly before any
 *    catalog change, leaving max representable sub-microsecond values un-truncated across both
 *    engines;
 *  - valid lossless promotions (`p0`/`TIMESTAMP_S`, `p3`/`TIMESTAMP_MS`, `p6`/`TIMESTAMP` ->
 *    `TIMESTAMPTZ`) work across old and new Parquet file generations in both Trino and DuckDB, both
 *    top-level and inside structs.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeTimestampToTimestampTzPromotionCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "ts-to-tstz-promotion-cross-engine"

    @Test
    fun timestampNsRejectedBeforeCatalogChangePreservingMaxSubMicrosecondValues() {
        val duckName = "rv18k_ts9_duck"
        val duckTable = "test_schema.$duckName"
        val trinoName = "rv18k_ts9_trino"
        val trinoTable = "test_schema.$trinoName"
        try {
            // DuckDB-written TIMESTAMP_NS Parquet file with min & max finite INT64 nanosecond bounds.
            duckdb(
                    "CREATE TABLE ducklake_db.$duckTable (id INTEGER, ts TIMESTAMP_NS)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$duckName')",
                    "INSERT INTO ducklake_db.$duckTable VALUES " +
                            "(1, CAST('1677-09-21 00:12:43.145224194' AS TIMESTAMP_NS)), " +
                            "(2, CAST('1969-12-31 23:59:59.999999999' AS TIMESTAMP_NS)), " +
                            "(3, CAST('1970-01-01 00:00:00.000000001' AS TIMESTAMP_NS)), " +
                            "(4, CAST('2024-06-15 12:34:56.999999999' AS TIMESTAMP_NS)), " +
                            "(5, CAST('2262-04-11 23:47:16.854775806' AS TIMESTAMP_NS)), " +
                            "(6, NULL)")
            assertRowsWrittenToParquet(duckName)

            val duckSnapBefore = latestSnapshotId()
            for (target in listOf(
                    "TIMESTAMP(0) WITH TIME ZONE",
                    "TIMESTAMP(3) WITH TIME ZONE",
                    "TIMESTAMP(6) WITH TIME ZONE",
                    "TIMESTAMP(9) WITH TIME ZONE")) {
                assertTrinoExceptionThrownBy {
                    computeActual("ALTER TABLE $duckTable ALTER COLUMN ts SET DATA TYPE $target")
                }.hasErrorCode(NOT_SUPPORTED)
                        .hasMessageContaining("widening")
                assertThat(latestSnapshotId()).isEqualTo(duckSnapBefore)
                assertThat(activeColumnType(duckName, "ts")).isEqualTo("timestamp_ns")
            }

            // DuckDB itself enforces the same refusal.
            assertThatThrownBy {
                duckdb("ALTER TABLE ducklake_db.$duckTable ALTER ts TYPE TIMESTAMPTZ")
            }.isInstanceOf(SQLException::class.java)
            assertThat(latestSnapshotId()).isEqualTo(duckSnapBefore)

            val expectedDuckRows = listOf(
                    "1|1677-09-21 00:12:43.145224194",
                    "2|1969-12-31 23:59:59.999999999",
                    "3|1970-01-01 00:00:00.000000001",
                    "4|2024-06-15 12:34:56.999999999",
                    "5|2262-04-11 23:47:16.854775806",
                    "6|null")
            assertThat(trinoRows("SELECT id, CAST(ts AS VARCHAR) FROM $duckTable ORDER BY id"))
                    .isEqualTo(expectedDuckRows)
            assertThat(duckdbRows("SELECT id, ts::VARCHAR FROM ducklake_db.$duckTable ORDER BY id"))
                    .isEqualTo(expectedDuckRows)

            // Trino-written TIMESTAMP(9) Parquet file with max representable sub-microsecond values.
            computeActual("CREATE TABLE $trinoTable (id INTEGER, ts TIMESTAMP(9))")
            computeActual("INSERT INTO $trinoTable VALUES " +
                    "(1, TIMESTAMP '1969-12-31 23:59:59.999999999'), " +
                    "(2, TIMESTAMP '1970-01-01 00:00:00.000000001'), " +
                    "(3, TIMESTAMP '2024-06-15 12:34:56.999999999'), " +
                    "(4, TIMESTAMP '2262-04-11 23:47:16.854775806'), " +
                    "(5, NULL)")
            assertRowsWrittenToParquet(trinoName)

            val trinoSnapBefore = latestSnapshotId()
            for (target in listOf(
                    "TIMESTAMP(0) WITH TIME ZONE",
                    "TIMESTAMP(3) WITH TIME ZONE",
                    "TIMESTAMP(6) WITH TIME ZONE",
                    "TIMESTAMP(9) WITH TIME ZONE")) {
                assertTrinoExceptionThrownBy {
                    computeActual("ALTER TABLE $trinoTable ALTER COLUMN ts SET DATA TYPE $target")
                }.hasErrorCode(NOT_SUPPORTED)
                assertThat(latestSnapshotId()).isEqualTo(trinoSnapBefore)
                assertThat(activeColumnType(trinoName, "ts")).isEqualTo("timestamp_ns")
            }

            val expectedTrinoRows = listOf(
                    "1|1969-12-31 23:59:59.999999999",
                    "2|1970-01-01 00:00:00.000000001",
                    "3|2024-06-15 12:34:56.999999999",
                    "4|2262-04-11 23:47:16.854775806",
                    "5|null")
            assertThat(trinoRows("SELECT id, CAST(ts AS VARCHAR) FROM $trinoTable ORDER BY id"))
                    .isEqualTo(expectedTrinoRows)
            assertThat(duckdbRows("SELECT id, ts::VARCHAR FROM ducklake_db.$trinoTable ORDER BY id"))
                    .isEqualTo(expectedTrinoRows)
        }
        finally {
            tryDropTable(duckTable)
            tryDropTable(trinoTable)
        }
    }

    @Test
    fun lossyTargetPrecisionsRejectedBeforeCatalogChange() {
        val tableName = "rv18k_lossy_targets"
        val table = "test_schema.$tableName"
        try {
            computeActual("CREATE TABLE $table (ts0 TIMESTAMP(0), ts3 TIMESTAMP(3), ts6 TIMESTAMP(6))")
            val snapBefore = latestSnapshotId()

            val rejected = listOf(
                    Triple("ts0", "TIMESTAMP(9) WITH TIME ZONE", "timestamp_s"),
                    Triple("ts3", "TIMESTAMP(0) WITH TIME ZONE", "timestamp_ms"),
                    Triple("ts3", "TIMESTAMP(9) WITH TIME ZONE", "timestamp_ms"),
                    Triple("ts6", "TIMESTAMP(0) WITH TIME ZONE", "timestamp"),
                    Triple("ts6", "TIMESTAMP(3) WITH TIME ZONE", "timestamp"),
                    Triple("ts6", "TIMESTAMP(9) WITH TIME ZONE", "timestamp"))
            for ((col, target, expectedType) in rejected) {
                assertTrinoExceptionThrownBy {
                    computeActual("ALTER TABLE $table ALTER COLUMN $col SET DATA TYPE $target")
                }.hasErrorCode(NOT_SUPPORTED)
                assertThat(latestSnapshotId()).isEqualTo(snapBefore)
                assertThat(activeColumnType(tableName, col)).isEqualTo(expectedType)
            }
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun timestampSecondsControlPromotesAcrossOldAndNewFiles() {
        val trinoAlterName = "rv18k_p0_trino_alter"
        val trinoAlterTable = "test_schema.$trinoAlterName"
        val duckAlterName = "rv18k_p0_duck_alter"
        val duckAlterTable = "test_schema.$duckAlterName"
        try {
            // DuckDB writes TIMESTAMP_S old file (Trino has no Parquet writer for TIMESTAMP(0) yet),
            // Trino promotes to TIMESTAMPTZ, then both Trino and DuckDB write new microsecond files.
            duckdb(
                    "CREATE TABLE ducklake_db.$trinoAlterTable (id INTEGER, ts TIMESTAMP_S)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$trinoAlterName')",
                    "INSERT INTO ducklake_db.$trinoAlterTable VALUES " +
                            "(1, TIMESTAMP_S '1969-12-31 23:59:59'), " +
                            "(2, TIMESTAMP_S '1970-01-01 00:00:00'), " +
                            "(3, TIMESTAMP_S '2024-02-29 12:34:56'), " +
                            "(4, NULL)")
            assertRowsWrittenToParquet(trinoAlterName)

            computeActual("ALTER TABLE $trinoAlterTable ALTER COLUMN ts SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE")
            assertThat(activeColumnType(trinoAlterName, "ts")).isEqualTo("timestamptz")

            computeActual("INSERT INTO $trinoAlterTable VALUES (5, TIMESTAMP '2025-06-15 08:30:00.123456 UTC')")
            duckdb("INSERT INTO ducklake_db.$trinoAlterTable VALUES (6, TIMESTAMPTZ '2026-01-01 00:00:00.654321+00')")

            assertThat(trinoRows("SELECT id, CAST(ts AS VARCHAR) FROM $trinoAlterTable ORDER BY id")).containsExactly(
                    "1|1969-12-31 23:59:59.000000 UTC",
                    "2|1970-01-01 00:00:00.000000 UTC",
                    "3|2024-02-29 12:34:56.000000 UTC",
                    "4|null",
                    "5|2025-06-15 08:30:00.123456 UTC",
                    "6|2026-01-01 00:00:00.654321 UTC")
            assertThat(duckdbRows("SELECT id, ts::VARCHAR FROM ducklake_db.$trinoAlterTable ORDER BY id")).containsExactly(
                    "1|1969-12-31 23:59:59+00",
                    "2|1970-01-01 00:00:00+00",
                    "3|2024-02-29 12:34:56+00",
                    "4|null",
                    "5|2025-06-15 08:30:00.123456+00",
                    "6|2026-01-01 00:00:00.654321+00")
            assertThat(computeScalar(
                    "SELECT count(*) FROM $trinoAlterTable WHERE ts = TIMESTAMP '1969-12-31 23:59:59.000000 UTC'"))
                    .isEqualTo(1L)
            assertThat(computeScalar(
                    "SELECT count(*) FROM $trinoAlterTable WHERE ts = TIMESTAMP '2025-06-15 08:30:00.123456 UTC'"))
                    .isEqualTo(1L)

            // DuckDB-initiated TIMESTAMP_S -> TIMESTAMPTZ promotion reads cleanly in Trino.
            duckdb(
                    "CREATE TABLE ducklake_db.$duckAlterTable (id INTEGER, ts TIMESTAMP_S)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$duckAlterName')",
                    "INSERT INTO ducklake_db.$duckAlterTable VALUES (1, TIMESTAMP_S '2024-01-15 10:20:30')",
                    "ALTER TABLE ducklake_db.$duckAlterTable ALTER ts TYPE TIMESTAMPTZ",
                    "INSERT INTO ducklake_db.$duckAlterTable VALUES (2, TIMESTAMPTZ '2025-01-15 10:20:30.000001+00')")
            assertThat(trinoRows("SELECT id, CAST(ts AS VARCHAR) FROM $duckAlterTable ORDER BY id")).containsExactly(
                    "1|2024-01-15 10:20:30.000000 UTC",
                    "2|2025-01-15 10:20:30.000001 UTC")
        }
        finally {
            tryDropTable(trinoAlterTable)
            tryDropTable(duckAlterTable)
        }
    }

    @Test
    fun timestampMillisControlPromotesAcrossOldAndNewFiles() {
        val trinoName = "rv18k_p3_trino"
        val trinoTable = "test_schema.$trinoName"
        val bareTzName = "rv18k_p3_bare_tz"
        val bareTzTable = "test_schema.$bareTzName"
        val duckName = "rv18k_p3_duck"
        val duckTable = "test_schema.$duckName"
        try {
            // 1) Trino-created TIMESTAMP(3) with both Trino-written and DuckDB-written old MILLIS files,
            //    promoted by Trino to TIMESTAMP(6) WITH TIME ZONE, then new MICROS files from both engines.
            computeActual("CREATE TABLE $trinoTable (id INTEGER, ts TIMESTAMP(3))")
            computeActual("INSERT INTO $trinoTable VALUES " +
                    "(1, TIMESTAMP '0001-01-01 00:00:00.001'), " +
                    "(2, TIMESTAMP '1969-12-31 23:59:59.001'), " +
                    "(3, TIMESTAMP '1969-12-31 23:59:59.999'), " +
                    "(4, TIMESTAMP '1970-01-01 00:00:00.000'), " +
                    "(5, TIMESTAMP '2024-02-29 12:34:56.789'), " +
                    "(6, NULL)")
            duckdb(
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$trinoName')",
                    "INSERT INTO ducklake_db.$trinoTable VALUES (7, TIMESTAMP_MS '2024-07-04 18:00:00.456')")

            computeActual("ALTER TABLE $trinoTable ALTER COLUMN ts SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE")
            assertThat(activeColumnType(trinoName, "ts")).isEqualTo("timestamptz")

            computeActual("INSERT INTO $trinoTable VALUES (8, TIMESTAMP '2025-06-15 08:30:00.123456 UTC')")
            duckdb("INSERT INTO ducklake_db.$trinoTable VALUES (9, TIMESTAMPTZ '2026-01-01 00:00:00.654321+00')")

            assertThat(trinoRows("SELECT id, CAST(ts AS VARCHAR) FROM $trinoTable ORDER BY id")).containsExactly(
                    "1|0001-01-01 00:00:00.001000 UTC",
                    "2|1969-12-31 23:59:59.001000 UTC",
                    "3|1969-12-31 23:59:59.999000 UTC",
                    "4|1970-01-01 00:00:00.000000 UTC",
                    "5|2024-02-29 12:34:56.789000 UTC",
                    "6|null",
                    "7|2024-07-04 18:00:00.456000 UTC",
                    "8|2025-06-15 08:30:00.123456 UTC",
                    "9|2026-01-01 00:00:00.654321 UTC")
            assertThat(duckdbRows("SELECT id, ts::VARCHAR FROM ducklake_db.$trinoTable ORDER BY id")).containsExactly(
                    "1|0001-01-01 00:00:00.001+00",
                    "2|1969-12-31 23:59:59.001+00",
                    "3|1969-12-31 23:59:59.999+00",
                    "4|1970-01-01 00:00:00+00",
                    "5|2024-02-29 12:34:56.789+00",
                    "6|null",
                    "7|2024-07-04 18:00:00.456+00",
                    "8|2025-06-15 08:30:00.123456+00",
                    "9|2026-01-01 00:00:00.654321+00")
            assertThat(computeScalar(
                    "SELECT count(*) FROM $trinoTable WHERE ts = TIMESTAMP '1969-12-31 23:59:59.999000 UTC'"))
                    .isEqualTo(1L)
            assertThat(computeScalar(
                    "SELECT count(*) FROM $trinoTable WHERE ts = TIMESTAMP '2025-06-15 08:30:00.123456 UTC'"))
                    .isEqualTo(1L)

            // 2) Bare TIMESTAMP WITH TIME ZONE (Trino default p3) on a p3 column widens losslessly to timestamptz (p6).
            computeActual("CREATE TABLE $bareTzTable (id INTEGER, ts TIMESTAMP(3))")
            computeActual("INSERT INTO $bareTzTable VALUES (1, TIMESTAMP '2024-03-10 01:30:00.500')")
            computeActual("ALTER TABLE $bareTzTable ALTER COLUMN ts SET DATA TYPE TIMESTAMP WITH TIME ZONE")
            assertThat(computeScalar("SELECT typeof(ts) FROM $bareTzTable LIMIT 1"))
                    .isEqualTo("timestamp(6) with time zone")
            assertThat(trinoRows("SELECT id, CAST(ts AS VARCHAR) FROM $bareTzTable"))
                    .containsExactly("1|2024-03-10 01:30:00.500000 UTC")

            // 3) DuckDB-initiated TIMESTAMP_MS -> TIMESTAMPTZ promotion reads cleanly in Trino.
            duckdb(
                    "CREATE TABLE ducklake_db.$duckTable (id INTEGER, ts TIMESTAMP_MS)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$duckName')",
                    "INSERT INTO ducklake_db.$duckTable VALUES " +
                            "(1, TIMESTAMP_MS '1969-12-31 23:59:59.999'), " +
                            "(2, TIMESTAMP_MS '2024-01-15 10:20:30.789')",
                    "ALTER TABLE ducklake_db.$duckTable ALTER ts TYPE TIMESTAMPTZ",
                    "INSERT INTO ducklake_db.$duckTable VALUES (3, TIMESTAMPTZ '2025-01-15 10:20:30.000001+00')")
            assertThat(trinoRows("SELECT id, CAST(ts AS VARCHAR) FROM $duckTable ORDER BY id")).containsExactly(
                    "1|1969-12-31 23:59:59.999000 UTC",
                    "2|2024-01-15 10:20:30.789000 UTC",
                    "3|2025-01-15 10:20:30.000001 UTC")
        }
        finally {
            tryDropTable(trinoTable)
            tryDropTable(bareTzTable)
            tryDropTable(duckTable)
        }
    }

    @Test
    fun timestampMicrosControlPromotesAcrossOldAndNewFiles() {
        val tableName = "rv18k_p6_control"
        val table = "test_schema.$tableName"
        try {
            duckdb(
                    "CREATE TABLE ducklake_db.$table (id INTEGER, ts TIMESTAMP)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')",
                    "INSERT INTO ducklake_db.$table VALUES " +
                            "(1, TIMESTAMP '1969-12-31 23:59:59.999999'), " +
                            "(2, TIMESTAMP '1970-01-01 00:00:00.000000'), " +
                            "(3, NULL)")
            computeActual("INSERT INTO $table VALUES (4, TIMESTAMP '2024-06-15 12:34:56.123456')")

            computeActual("ALTER TABLE $table ALTER COLUMN ts SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE")
            assertThat(activeColumnType(tableName, "ts")).isEqualTo("timestamptz")

            computeActual("INSERT INTO $table VALUES (5, TIMESTAMP '2025-06-15 08:30:00.654321 UTC')")
            duckdb("INSERT INTO ducklake_db.$table VALUES (6, TIMESTAMPTZ '2026-01-01 00:00:00.000001+00')")

            assertThat(trinoRows("SELECT id, CAST(ts AS VARCHAR) FROM $table ORDER BY id")).containsExactly(
                    "1|1969-12-31 23:59:59.999999 UTC",
                    "2|1970-01-01 00:00:00.000000 UTC",
                    "3|null",
                    "4|2024-06-15 12:34:56.123456 UTC",
                    "5|2025-06-15 08:30:00.654321 UTC",
                    "6|2026-01-01 00:00:00.000001 UTC")
            assertThat(duckdbRows("SELECT id, ts::VARCHAR FROM ducklake_db.$table ORDER BY id")).containsExactly(
                    "1|1969-12-31 23:59:59.999999+00",
                    "2|1970-01-01 00:00:00+00",
                    "3|null",
                    "4|2024-06-15 12:34:56.123456+00",
                    "5|2025-06-15 08:30:00.654321+00",
                    "6|2026-01-01 00:00:00.000001+00")
            assertThat(computeScalar(
                    "SELECT count(*) FROM $table WHERE ts = TIMESTAMP '1969-12-31 23:59:59.999999 UTC'"))
                    .isEqualTo(1L)
            assertThat(computeScalar(
                    "SELECT count(*) FROM $table WHERE ts = TIMESTAMP '2025-06-15 08:30:00.654321 UTC'"))
                    .isEqualTo(1L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun nestedStructTimestampPrecisionContractAcrossEngines() {
        val tableName = "rv18k_nested_struct"
        val table = "test_schema.$tableName"
        try {
            duckdb(
                    "CREATE TABLE ducklake_db.$table (id INTEGER, " +
                            "s STRUCT(ts0 TIMESTAMP_S, ts3 TIMESTAMP_MS, ts6 TIMESTAMP, ts9 TIMESTAMP_NS))",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')",
                    "INSERT INTO ducklake_db.$table VALUES " +
                            "(1, {'ts0': TIMESTAMP_S '2024-01-15 10:20:30', " +
                            "'ts3': TIMESTAMP_MS '1969-12-31 23:59:59.999', " +
                            "'ts6': TIMESTAMP '2024-06-15 12:34:56.123456', " +
                            "'ts9': CAST('2262-04-11 23:47:16.854775806' AS TIMESTAMP_NS)}), " +
                            "(2, {'ts0': NULL, 'ts3': NULL, 'ts6': NULL, " +
                            "'ts9': CAST('1677-09-21 00:12:43.145224194' AS TIMESTAMP_NS)}), " +
                            "(3, NULL)")
            assertRowsWrittenToParquet(tableName)

            val snapBefore = latestSnapshotId()
            for (badTarget in listOf("TIMESTAMP(6) WITH TIME ZONE", "TIMESTAMP(9) WITH TIME ZONE")) {
                assertTrinoExceptionThrownBy {
                    computeActual("ALTER TABLE $table ALTER COLUMN s.ts9 SET DATA TYPE $badTarget")
                }.hasErrorCode(NOT_SUPPORTED)
                assertThat(latestSnapshotId()).isEqualTo(snapBefore)
            }

            computeActual("ALTER TABLE $table ALTER COLUMN s.ts0 SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE")
            computeActual("ALTER TABLE $table ALTER COLUMN s.ts3 SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE")
            computeActual("ALTER TABLE $table ALTER COLUMN s.ts6 SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE")

            computeActual("INSERT INTO $table VALUES (4, CAST(ROW(" +
                    "TIMESTAMP '2025-01-01 00:00:00.000001 UTC', " +
                    "TIMESTAMP '2025-01-01 00:00:00.000002 UTC', " +
                    "TIMESTAMP '2025-01-01 00:00:00.000003 UTC', " +
                    "TIMESTAMP '1969-12-31 23:59:59.999999999') AS " +
                    "ROW(ts0 TIMESTAMP(6) WITH TIME ZONE, ts3 TIMESTAMP(6) WITH TIME ZONE, " +
                    "ts6 TIMESTAMP(6) WITH TIME ZONE, ts9 TIMESTAMP(9))))")

            assertThat(trinoRows(
                    "SELECT id, CAST(s.ts0 AS VARCHAR), CAST(s.ts3 AS VARCHAR), " +
                            "CAST(s.ts6 AS VARCHAR), CAST(s.ts9 AS VARCHAR) FROM $table ORDER BY id"))
                    .containsExactly(
                            "1|2024-01-15 10:20:30.000000 UTC|1969-12-31 23:59:59.999000 UTC|" +
                                    "2024-06-15 12:34:56.123456 UTC|2262-04-11 23:47:16.854775806",
                            "2|null|null|null|1677-09-21 00:12:43.145224194",
                            "3|null|null|null|null",
                            "4|2025-01-01 00:00:00.000001 UTC|2025-01-01 00:00:00.000002 UTC|" +
                                    "2025-01-01 00:00:00.000003 UTC|1969-12-31 23:59:59.999999999")
            assertThat(duckdbRows(
                    "SELECT id, s.ts0::VARCHAR, s.ts3::VARCHAR, s.ts6::VARCHAR, s.ts9::VARCHAR " +
                            "FROM ducklake_db.$table ORDER BY id"))
                    .containsExactly(
                            "1|2024-01-15 10:20:30+00|1969-12-31 23:59:59.999+00|" +
                                    "2024-06-15 12:34:56.123456+00|2262-04-11 23:47:16.854775806",
                            "2|null|null|null|1677-09-21 00:12:43.145224194",
                            "3|null|null|null|null",
                            "4|2025-01-01 00:00:00.000001+00|2025-01-01 00:00:00.000002+00|" +
                                    "2025-01-01 00:00:00.000003+00|1969-12-31 23:59:59.999999999")
        }
        finally {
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

    private fun duckdbRows(sql: String): List<String> = createDuckdbConnection().use { conn ->
        conn.createStatement().use { stmt ->
            stmt.executeQuery(sql).use { rs ->
                val cols = rs.metaData.columnCount
                buildList {
                    while (rs.next()) {
                        add((1..cols).joinToString("|") { rs.getObject(it)?.toString() ?: "null" })
                    }
                }
            }
        }
    }

    private fun trinoRows(sql: String): List<String> = computeActual(sql).materializedRows.map { row ->
        row.fields.joinToString("|") { it?.toString() ?: "null" }
    }

    private fun latestSnapshotId(): Long {
        val catalog = getIsolatedCatalog()
        DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { conn ->
            return CatalogQueries.latestSnapshotId(CatalogTestSupport.dsl(conn))
        }
    }

    private fun activeColumnType(tableName: String, columnName: String): String {
        val catalog = getIsolatedCatalog()
        DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { conn ->
            conn.prepareStatement(
                    "SELECT c.column_type FROM ducklake_column c " +
                            "JOIN ducklake_table t ON t.table_id = c.table_id AND t.end_snapshot IS NULL " +
                            "WHERE t.table_name = ? AND c.column_name = ? AND c.end_snapshot IS NULL").use { ps ->
                ps.setString(1, tableName)
                ps.setString(2, columnName)
                ps.executeQuery().use { rs ->
                    assertThat(rs.next()).`as`("active column %s.%s", tableName, columnName).isTrue()
                    return rs.getString(1)
                }
            }
        }
    }
}
