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
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.sql.DriverManager

/**
 * Cross-engine verification for format-1.0 inlined rows inserted BEFORE numeric-to-floating
 * `ALTER TABLE ... ALTER COLUMN ... TYPE FLOAT / DOUBLE` promotions (`HUGEINT`, `UBIGINT`,
 * `DECIMAL` -> `REAL` / `DOUBLE`) across ordinary reads, CDC, and `flush_inlined_data`, checking
 * bit-exact IEEE-754 parity against DuckDB.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeDecodedInlinedPromotionsCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "decoded-inline-promotions"

    private fun latestSnapshot(): Long {
        val catalog = getIsolatedCatalog()
        DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { conn ->
            return CatalogQueries.latestSnapshotId(CatalogTestSupport.dsl(conn))
        }
    }

    private fun duckdbRows(sql: String): List<List<Any?>> {
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery(sql).use { rs ->
                    val cols = rs.metaData.columnCount
                    val rows = mutableListOf<List<Any?>>()
                    while (rs.next()) {
                        rows += (1..cols).map { idx -> rs.getObject(idx) }
                    }
                    return rows
                }
            }
        }
    }

    private fun assertFloatRowsBitEqual(actual: List<List<Any?>>, expected: List<List<Any?>>, label: String) {
        assertThat(actual).`as`(label).hasSameSizeAs(expected)
        for (r in actual.indices) {
            val aRow = actual[r]
            val eRow = expected[r]
            assertThat(aRow).`as`("$label row $r width").hasSameSizeAs(eRow)
            for (c in aRow.indices) {
                val a = aRow[c]
                val e = eRow[c]
                when {
                    a is Float && e is Float -> {
                        if (!(a.isNaN() && e.isNaN())) {
                            assertThat(java.lang.Float.floatToRawIntBits(a))
                                .`as`("$label row $r col $c float ($a vs $e)")
                                .isEqualTo(java.lang.Float.floatToRawIntBits(e))
                        }
                    }
                    a is Double && e is Double -> {
                        if (!(a.isNaN() && e.isNaN())) {
                            assertThat(java.lang.Double.doubleToRawLongBits(a))
                                .`as`("$label row $r col $c double ($a vs $e)")
                                .isEqualTo(java.lang.Double.doubleToRawLongBits(e))
                        }
                    }
                    else -> assertThat(a).`as`("$label row $r col $c").isEqualTo(e)
                }
            }
        }
    }

    @Test
    fun postgresPromotedHugeintUbigintDecimalToFloatingReadsCdcAndFlushMatchDuckDb() {
        val bare = "prom_inl_num_float"
        val table = "test_schema.$bare"
        try {
            val sStart: Long
            val sDelete: Long
            val sEnd: Long
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute(
                        """
                        CREATE TABLE ducklake_db.$table (
                            id INT,
                            h_to_dbl HUGEINT,
                            h_to_flt HUGEINT,
                            u_to_flt UBIGINT,
                            u_to_dbl UBIGINT,
                            d_short_to_flt DECIMAL(9, 3),
                            d_med_to_flt DECIMAL(18, 6),
                            d_long_to_flt DECIMAL(38, 6),
                            d_long_to_dbl DECIMAL(38, 6)
                        )
                        """.trimIndent(),
                    )
                    st.execute(
                        "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                            "schema => 'test_schema', table_name => '$bare')",
                    )
                    sStart = latestSnapshot()

                    // Pre-ALTER rows covering zeros, exact binary fractions, IEEE-754 tie-to-even
                    // midpoints for both float32 and float64, 38-digit HUGEINT/DECIMAL bounds,
                    // UBIGINT max (2^64 - 1), NULLs, and a deleted pre-ALTER row.
                    st.execute(
                        """
                        INSERT INTO ducklake_db.$table VALUES
                            (1, 0::HUGEINT, -1::HUGEINT, 0::UBIGINT, 1::UBIGINT,
                             0.500::DECIMAL(9, 3), -0.250000::DECIMAL(18, 6),
                             0.100000::DECIMAL(38, 6), -0.100000::DECIMAL(38, 6)),
                            (2, 9007199254740993::HUGEINT, 16777217::HUGEINT,
                             9223372586600628224::UBIGINT, 9223372036854776832::UBIGINT,
                             167772.170::DECIMAL(9, 3), 16777217.000000::DECIMAL(18, 6),
                             16777219.000000::DECIMAL(38, 6), 9007199254740993.000000::DECIMAL(38, 6)),
                            (3, 9007199254740995::HUGEINT, 16777219::HUGEINT,
                             9223373686112256000::UBIGINT, 9223372036854778880::UBIGINT,
                             -999999.999::DECIMAL(9, 3), 999999999999.999999::DECIMAL(18, 6),
                             99999999999999999999999999999999.999999::DECIMAL(38, 6),
                             -99999999999999999999999999999999.999999::DECIMAL(38, 6)),
                            (4, 99999999999999999999999999999999999999::HUGEINT,
                             -99999999999999999999999999999999999999::HUGEINT,
                             18446744073709551615::UBIGINT, 18446744073709551615::UBIGINT,
                             0.000::DECIMAL(9, 3), 0.000001::DECIMAL(18, 6),
                             -0.000001::DECIMAL(38, 6), 9007199254740995.000000::DECIMAL(38, 6)),
                            (5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                            (6, 123456789012345678901234567890::HUGEINT, 16777218::HUGEINT,
                             9223372036854775808::UBIGINT, 9223372036854775809::UBIGINT,
                             123.456::DECIMAL(9, 3), 456.789000::DECIMAL(18, 6),
                             789.012345::DECIMAL(38, 6), 9876543210.123456::DECIMAL(38, 6))
                        """.trimIndent(),
                    )
                    st.execute("DELETE FROM ducklake_db.$table WHERE id = 6")
                    sDelete = latestSnapshot()

                    st.execute("ALTER TABLE ducklake_db.$table ALTER h_to_dbl TYPE DOUBLE")
                    st.execute("ALTER TABLE ducklake_db.$table ALTER h_to_flt TYPE FLOAT")
                    st.execute("ALTER TABLE ducklake_db.$table ALTER u_to_flt TYPE FLOAT")
                    st.execute("ALTER TABLE ducklake_db.$table ALTER u_to_dbl TYPE DOUBLE")
                    st.execute("ALTER TABLE ducklake_db.$table ALTER d_short_to_flt TYPE FLOAT")
                    st.execute("ALTER TABLE ducklake_db.$table ALTER d_med_to_flt TYPE FLOAT")
                    st.execute("ALTER TABLE ducklake_db.$table ALTER d_long_to_flt TYPE FLOAT")
                    st.execute("ALTER TABLE ducklake_db.$table ALTER d_long_to_dbl TYPE DOUBLE")

                    // Post-ALTER row including special IEEE-754 values to verify mixed eras.
                    st.execute(
                        """
                        INSERT INTO ducklake_db.$table VALUES
                            (7, 'Infinity'::DOUBLE, '-Infinity'::FLOAT, 'NaN'::FLOAT, 'NaN'::DOUBLE,
                             1.5::FLOAT, -2.5::FLOAT, 'Infinity'::FLOAT, '-Infinity'::DOUBLE)
                        """.trimIndent(),
                    )
                    sEnd = latestSnapshot()
                }
            }
            assertRowsStayedInlined(bare, 6L)

            val cols = "id, h_to_dbl, h_to_flt, u_to_flt, u_to_dbl, d_short_to_flt, d_med_to_flt, d_long_to_flt, d_long_to_dbl"
            val duckdbExpected = duckdbRows("SELECT $cols FROM ducklake_db.$table ORDER BY id")

            // 1. Pre-flush ordinary scan matches DuckDB bit-for-bit.
            val trinoPreFlush = computeActual("SELECT $cols FROM $table ORDER BY id").materializedRows.map { it.fields }
            assertFloatRowsBitEqual(trinoPreFlush, duckdbExpected, "pre-flush ordinary read")

            // 2. Pre-flush CDC insertions & deletions match DuckDB bit-for-bit.
            val cdcInsertions = computeActual(
                "SELECT $cols FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', ${sStart + 1}, $sEnd)) ORDER BY id",
            ).materializedRows.map { it.fields }
            val duckdbDeletedRow6 = duckdbRows(
                "SELECT 6::INT, " +
                    "CAST(123456789012345678901234567890::HUGEINT AS DOUBLE), " +
                    "CAST(16777218::HUGEINT AS FLOAT), " +
                    "CAST(9223372036854775808::UBIGINT AS FLOAT), " +
                    "CAST(9223372036854775809::UBIGINT AS DOUBLE), " +
                    "CAST(123.456::DECIMAL(9, 3) AS FLOAT), " +
                    "CAST(456.789000::DECIMAL(18, 6) AS FLOAT), " +
                    "CAST(789.012345::DECIMAL(38, 6) AS FLOAT), " +
                    "CAST(9876543210.123456::DECIMAL(38, 6) AS DOUBLE)",
            )
            val expectedAllInsertions = (duckdbExpected + duckdbDeletedRow6).sortedBy { it[0] as Int }
            assertFloatRowsBitEqual(cdcInsertions, expectedAllInsertions, "pre-flush CDC insertions")

            val cdcDeletions = computeActual(
                "SELECT $cols FROM TABLE(ducklake.system.table_deletions('test_schema', '$bare', $sDelete, $sEnd)) ORDER BY id",
            ).materializedRows.map { it.fields }
            assertFloatRowsBitEqual(cdcDeletions, duckdbDeletedRow6, "pre-flush CDC deletions")

            val cdcChangesDeleted = computeActual(
                "SELECT $cols FROM TABLE(ducklake.system.table_changes('test_schema', '$bare', $sDelete, $sEnd)) " +
                    "WHERE change_type = 'delete' ORDER BY id",
            ).materializedRows.map { it.fields }
            assertFloatRowsBitEqual(cdcChangesDeleted, duckdbDeletedRow6, "pre-flush CDC table_changes delete")

            // 3. flush_inlined_data succeeds and post-flush Parquet read matches DuckDB bit-for-bit.
            computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bare')")
            assertRowsWrittenToParquet(bare)
            val trinoPostFlush = computeActual("SELECT $cols FROM $table ORDER BY id").materializedRows.map { it.fields }
            assertFloatRowsBitEqual(trinoPostFlush, duckdbExpected, "post-flush Parquet read")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun postgresPromotedExtreme128BitHugeintBoundariesMatchDuckDbOnReadAndCdc() {
        val bare = "prom_inl_hugeint_ext"
        val table = "test_schema.$bare"
        try {
            val sStart: Long
            val sEnd: Long
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute("CREATE TABLE ducklake_db.$table (id INT, h_dbl HUGEINT, h_flt HUGEINT)")
                    st.execute(
                        "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                            "schema => 'test_schema', table_name => '$bare')",
                    )
                    sStart = latestSnapshot()
                    // Full 128-bit signed HUGEINT extremes (-2^127, 2^127 - 1) and 128-bit IEEE tie-to-even midpoints.
                    st.execute(
                        """
                        INSERT INTO ducklake_db.$table VALUES
                            (1, (-170141183460469231731687303715884105727::HUGEINT - 1::HUGEINT),
                                (-170141183460469231731687303715884105727::HUGEINT - 1::HUGEINT)),
                            (2, 170141183460469231731687303715884105727::HUGEINT,
                                170141183460469231731687303715884105727::HUGEINT),
                            (3, (1::HUGEINT << 100) + (1::HUGEINT << 46), (1::HUGEINT << 100) + (1::HUGEINT << 75)),
                            (4, (1::HUGEINT << 100) + (3::HUGEINT << 46), (1::HUGEINT << 100) + (3::HUGEINT << 75))
                        """.trimIndent(),
                    )
                    st.execute("ALTER TABLE ducklake_db.$table ALTER h_dbl TYPE DOUBLE")
                    st.execute("ALTER TABLE ducklake_db.$table ALTER h_flt TYPE FLOAT")
                    sEnd = latestSnapshot()
                }
            }
            assertRowsStayedInlined(bare, 4L)

            val duckdbExpected = duckdbRows("SELECT id, h_dbl, h_flt FROM ducklake_db.$table ORDER BY id")
            val trinoRead = computeActual("SELECT id, h_dbl, h_flt FROM $table ORDER BY id").materializedRows.map { it.fields }
            val trinoCdc = computeActual(
                "SELECT id, h_dbl, h_flt FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', ${sStart + 1}, $sEnd)) ORDER BY id",
            ).materializedRows.map { it.fields }

            assertFloatRowsBitEqual(trinoRead, duckdbExpected, "128-bit HUGEINT ordinary read")
            assertFloatRowsBitEqual(trinoCdc, duckdbExpected, "128-bit HUGEINT CDC")
        }
        finally {
            tryDropTable(table)
        }
    }
}
