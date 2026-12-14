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
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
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
 * End-to-end cross-engine verification for decoded inline reads, CDC, and `flush_inlined_data`
 * covering:
 *  - `UHUGEINT -> DOUBLE/FLOAT` (including `+Infinity` matching DuckDB) and 38-digit
 *    `HUGEINT -> DOUBLE/FLOAT` promotions across ordinary read, CDC, flush, post-flush current
 *    (Trino + DuckDB), and post-flush time-travel;
 *  - Duplicate map key detection on current reads, CDC, and flush preflight;
 *  - Refusal of flush when an evolved column cannot be written for both readers, including
 *    39-digit HUGEINT values outside Trino's historical DECIMAL(38, 0) range;
 *  - Catalog 0.21 fixes (`-nan`, binary32 `REAL`, malformed quoted `BLOB`) end-to-end.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeDecodedInlinedFlushAndEdgeCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "decoded-inline-flush-edge"

    private fun latestSnapshot(): Long {
        val catalog = getIsolatedCatalog()
        DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { conn ->
            return CatalogQueries.latestSnapshotId(CatalogTestSupport.dsl(conn))
        }
    }

    private fun inlinedTableName(bareTable: String): String {
        val catalog = getIsolatedCatalog()
        DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { conn ->
            conn.prepareStatement(
                "SELECT i.table_name FROM ducklake_inlined_data_tables i " +
                    "JOIN ducklake_table t ON t.table_id = i.table_id " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL ORDER BY i.schema_version LIMIT 1",
            ).use { ps ->
                ps.setString(1, bareTable)
                ps.executeQuery().use { rs -> check(rs.next()); return rs.getString(1) }
            }
        }
    }

    private fun parquetFiles(): Set<Path> = Files.walk(getIsolatedCatalog().dataDir).use { paths ->
        paths.filter { it.fileName.toString().endsWith(".parquet") }.toList().toSet()
    }

    private fun promoteInlinedDates(bare: String, vararg dates: String): Long {
        val table = "ducklake_db.test_schema.$bare"
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { st ->
                st.execute("CREATE TABLE $table (d DATE)")
                st.execute(
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                        "schema => 'test_schema', table_name => '$bare')",
                )
                st.execute("INSERT INTO $table VALUES ${dates.joinToString { "(DATE '$it')" }}")
                val insertedAt = latestSnapshot()
                st.execute("ALTER TABLE $table ALTER d TYPE TIMESTAMP_NS")
                return insertedAt
            }
        }
    }

    @Test
    fun dateToTimestampNsAcceptsBothBoundaryDatesAcrossInlineAndParquet() {
        val bare = "inline_date_ns_boundaries"
        val table = "test_schema.$bare"
        try {
            val dates = listOf("1677-09-22", "2262-04-11")
            val insertedAt = promoteInlinedDates(bare, *dates.toTypedArray())
            val promotedAt = latestSnapshot()
            val current = "SELECT CAST(d AS VARCHAR) FROM $table ORDER BY d"
            val cdc = "SELECT CAST(d AS VARCHAR) FROM " +
                "TABLE(ducklake.system.table_insertions('test_schema', '$bare', $insertedAt, $promotedAt)) ORDER BY d"
            val historical = "SELECT CAST(d AS VARCHAR) FROM $table FOR VERSION AS OF $insertedAt ORDER BY d"
            val expected = dates.map { listOf("$it 00:00:00.000000000") }
            val expectedDates = dates.map { listOf(it) }
            val duckdb = "SELECT strftime(d, '%Y-%m-%d') FROM ducklake_db.$table ORDER BY d"

            assertRowsStayedInlined(bare, 2L)
            assertThat(duckdbRows(duckdb)).containsExactlyElementsOf(expectedDates)
            assertThat(computeActual(current).materializedRows.map { it.fields }).containsExactlyElementsOf(expected)
            assertThat(computeActual(cdc).materializedRows.map { it.fields }).containsExactlyElementsOf(expected)
            assertThat(computeActual(historical).materializedRows.map { it.fields }).containsExactlyElementsOf(expectedDates)

            computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bare')")
            assertRowsWrittenToParquet(bare)
            assertThat(duckdbRows(duckdb)).containsExactlyElementsOf(expectedDates)
            assertThat(computeActual(current).materializedRows.map { it.fields }).containsExactlyElementsOf(expected)
            assertThat(computeActual(cdc).materializedRows.map { it.fields }).containsExactlyElementsOf(expected)
            assertThat(computeActual(historical).materializedRows.map { it.fields }).containsExactlyElementsOf(expectedDates)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun dateToTimestampNsRejectsDayBeforeLowerBound() = assertDateToTimestampNsRefusesFlush("1677-09-21")

    @Test
    fun dateToTimestampNsRejectsDayAfterUpperBound() = assertDateToTimestampNsRefusesFlush("2262-04-12")

    @Test
    fun dateToTimestampNsRejectsYear2500() = assertDateToTimestampNsRefusesFlush("2500-01-01")

    private fun assertDateToTimestampNsRefusesFlush(date: String) {
        val bare = "inline_date_ns_${date.replace("-", "")}"
        val table = "test_schema.$bare"
        try {
            val insertedAt = promoteInlinedDates(bare, date)
            val promotedAt = latestSnapshot()
            val historical = "SELECT CAST(d AS VARCHAR) FROM $table FOR VERSION AS OF $insertedAt"
            assertRowsStayedInlined(bare, 1L)
            assertThat(computeScalar(historical)).isEqualTo(date)
            assertThatThrownBy { duckdbRows("SELECT d FROM ducklake_db.$table") }.isInstanceOf(SQLException::class.java)
            assertTrinoExceptionThrownBy { computeActual("SELECT d FROM $table") }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
            assertTrinoExceptionThrownBy {
                computeActual(
                    "SELECT d FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', $insertedAt, $promotedAt))",
                )
            }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)

            val before = parquetFiles()
            assertTrinoExceptionThrownBy {
                computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bare')")
            }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
            assertRowsStayedInlined(bare, 1L)
            assertThat(parquetFiles()).isEqualTo(before)
            assertThat(latestSnapshot()).isEqualTo(promotedAt)
            assertThat(computeScalar(historical)).isEqualTo(date)
        }
        finally {
            tryDropTable(table)
        }
    }

    private fun duckdbRows(sql: String): List<List<Any?>> {
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery(sql).use { rs ->
                    val cols = rs.metaData.columnCount
                    return buildList {
                        while (rs.next()) add((1..cols).map { idx -> rs.getObject(idx) })
                    }
                }
            }
        }
    }

    private fun assertFloatRowsBitEqual(actual: List<List<Any?>>, expected: List<List<Any?>>, label: String) {
        assertThat(actual).`as`(label).hasSameSizeAs(expected)
        for (r in actual.indices) {
            assertThat(actual[r]).`as`("$label row $r width").hasSameSizeAs(expected[r])
            for (c in actual[r].indices) {
                val a = actual[r][c]
                val e = expected[r][c]
                when {
                    a is Float && e is Float -> if (!(a.isNaN() && e.isNaN())) {
                        assertThat(java.lang.Float.floatToRawIntBits(a))
                            .`as`("$label row $r col $c float ($a vs $e)")
                            .isEqualTo(java.lang.Float.floatToRawIntBits(e))
                    }
                    a is Double && e is Double -> if (!(a.isNaN() && e.isNaN())) {
                        assertThat(java.lang.Double.doubleToRawLongBits(a))
                            .`as`("$label row $r col $c double ($a vs $e)")
                            .isEqualTo(java.lang.Double.doubleToRawLongBits(e))
                    }
                    else -> assertThat(a).`as`("$label row $r col $c").isEqualTo(e)
                }
            }
        }
    }

    @Test
    fun uhugeintAndHugeintPromotionsOrdinaryCdcFlushPostFlushAndTimeTravel() {
        val bare = "prom_u128_h128_flush"
        val table = "test_schema.$bare"
        try {
            val sStart: Long
            val sPreAlter: Long
            val sDelete: Long
            val sEnd: Long
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute(
                        """
                        CREATE TABLE ducklake_db.$table (
                            id INT,
                            u_dbl UHUGEINT,
                            u_flt UHUGEINT,
                            h38_dbl HUGEINT,
                            nested STRUCT(u UHUGEINT)
                        )
                        """.trimIndent(),
                    )
                    st.execute(
                        "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                            "schema => 'test_schema', table_name => '$bare')",
                    )
                    sStart = latestSnapshot()
                    st.execute(
                        """
                        INSERT INTO ducklake_db.$table VALUES
                            (1, 0::UHUGEINT, 0::UHUGEINT, 99999999999999999999999999999999999999::HUGEINT, {'u': 0::UHUGEINT}),
                            (2, '340282356779733661637539395458142568447'::UHUGEINT,
                             '340282356779733661637539395458142568447'::UHUGEINT,
                             -99999999999999999999999999999999999999::HUGEINT,
                             {'u': '340282366920938463463374607431768211455'::UHUGEINT}),
                            (3, '340282356779733661637539395458142568448'::UHUGEINT,
                             '340282356779733661637539395458142568448'::UHUGEINT,
                             42::HUGEINT,
                             {'u': 12345::UHUGEINT}),
                            (4, '340282366920938463463374607431768211455'::UHUGEINT,
                             '340282366920938463463374607431768211455'::UHUGEINT,
                             NULL, NULL),
                            (5, '340282366920938463463374607431768211455'::UHUGEINT,
                             '340282366920938463463374607431768211455'::UHUGEINT,
                             7::HUGEINT,
                             {'u': 99::UHUGEINT})
                        """.trimIndent(),
                    )
                    sPreAlter = latestSnapshot()
                    st.execute("DELETE FROM ducklake_db.$table WHERE id = 5")
                    sDelete = latestSnapshot()

                    st.execute("ALTER TABLE ducklake_db.$table ALTER u_dbl TYPE DOUBLE")
                    st.execute("ALTER TABLE ducklake_db.$table ALTER u_flt TYPE FLOAT")
                    st.execute("ALTER TABLE ducklake_db.$table ALTER h38_dbl TYPE DOUBLE")
                    st.execute("ALTER TABLE ducklake_db.$table ALTER nested TYPE STRUCT(u DOUBLE)")
                    sEnd = latestSnapshot()
                }
            }
            assertRowsStayedInlined(bare, 4L)

            val selectExpr = "id, u_dbl, u_flt, h38_dbl, nested.u"
            val historicalTrino = "SELECT $selectExpr FROM $table FOR VERSION AS OF $sPreAlter ORDER BY id"
            val historicalDuckdb = "SELECT id, u_dbl::VARCHAR, u_flt::VARCHAR, h38_dbl::DECIMAL(38,0), nested.u::VARCHAR " +
                "FROM ducklake_db.$table AT (VERSION => $sPreAlter) ORDER BY id"
            val historicalExact = duckdbRows(historicalDuckdb)
            assertThat(computeActual(historicalTrino).materializedRows.map { it.fields })
                .containsExactlyElementsOf(historicalExact)
            val duckdbPreFlush = duckdbRows("SELECT $selectExpr FROM ducklake_db.$table ORDER BY id")
            // Verify DuckDB's UHUGEINT -> FLOAT returns Float.MAX_VALUE at row 2 and +Infinity at rows 3 & 4.
            assertThat(duckdbPreFlush[1][2]).isEqualTo(Float.MAX_VALUE)
            assertThat(duckdbPreFlush[2][2]).isEqualTo(Float.POSITIVE_INFINITY)
            assertThat(duckdbPreFlush[3][2]).isEqualTo(Float.POSITIVE_INFINITY)

            // 1. Pre-flush ordinary read matches DuckDB bit-for-bit.
            val trinoPreFlush = computeActual("SELECT $selectExpr FROM $table ORDER BY id").materializedRows.map { it.fields }
            assertFloatRowsBitEqual(trinoPreFlush, duckdbPreFlush, "pre-flush UHUGEINT/HUGEINT read")

            // 2. Pre-flush CDC insertions & deletions match DuckDB bit-for-bit.
            val deletedRow5 = duckdbRows(
                "SELECT 5::INT, " +
                    "CAST('340282366920938463463374607431768211455'::UHUGEINT AS DOUBLE), " +
                    "CAST('340282366920938463463374607431768211455'::UHUGEINT AS FLOAT), " +
                    "7.0::DOUBLE, " +
                    "99.0::DOUBLE",
            )
            val expectedAllInsertions = (duckdbPreFlush + deletedRow5).sortedBy { it[0] as Int }
            val preCdcIns = computeActual(
                "SELECT $selectExpr FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', ${sStart + 1}, $sEnd)) ORDER BY id",
            ).materializedRows.map { it.fields }
            val preCdcDel = computeActual(
                "SELECT $selectExpr FROM TABLE(ducklake.system.table_deletions('test_schema', '$bare', $sDelete, $sEnd)) ORDER BY id",
            ).materializedRows.map { it.fields }
            assertFloatRowsBitEqual(preCdcIns, expectedAllInsertions, "pre-flush CDC insertions")
            assertFloatRowsBitEqual(preCdcDel, deletedRow5, "pre-flush CDC deletions")

            // Flush retains historical VARCHAR and DECIMAL(38, 0) storage.
            computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bare')")
            assertRowsWrittenToParquet(bare)

            // 4. Post-flush current read matches in BOTH Trino AND DuckDB bit-for-bit!
            val trinoPostFlush = computeActual("SELECT $selectExpr FROM $table ORDER BY id").materializedRows.map { it.fields }
            val duckdbPostFlush = duckdbRows("SELECT $selectExpr FROM ducklake_db.$table ORDER BY id")
            assertFloatRowsBitEqual(trinoPostFlush, duckdbPreFlush, "post-flush Trino current read")
            assertFloatRowsBitEqual(duckdbPostFlush, duckdbPreFlush, "post-flush DuckDB current read")

            // 5. Post-flush CDC matches bit-for-bit.
            val postCdcIns = computeActual(
                "SELECT $selectExpr FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', ${sStart + 1}, $sEnd)) ORDER BY id",
            ).materializedRows.map { it.fields }
            val postCdcDel = computeActual(
                "SELECT $selectExpr FROM TABLE(ducklake.system.table_deletions('test_schema', '$bare', $sDelete, $sEnd)) ORDER BY id",
            ).materializedRows.map { it.fields }
            assertFloatRowsBitEqual(postCdcIns, expectedAllInsertions, "post-flush CDC insertions")
            assertFloatRowsBitEqual(postCdcDel, deletedRow5, "post-flush CDC deletions")

            assertThat(computeActual(historicalTrino).materializedRows.map { it.fields })
                .containsExactlyElementsOf(historicalExact)
            assertThat(duckdbRows(historicalDuckdb)).containsExactlyElementsOf(historicalExact)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun promotedMapDuplicateKeysRefuseFlushWhilePreservingTimeTravel() {
        val bareDup = "prom_map_dup"
        val bareOk = "prom_map_ok"
        val bareUhugeDup = "prom_map_u128_dup"
        val tDup = "test_schema.$bareDup"
        val tOk = "test_schema.$bareOk"
        val tUhugeDup = "test_schema.$bareUhugeDup"
        try {
            val sStart: Long
            val sPreAlter: Long
            val sEnd: Long
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    val schemaSql =
                        "(id INT, m MAP(DECIMAL(18, 0), VARCHAR), " +
                            "r STRUCT(m MAP(DECIMAL(18, 0), VARCHAR)), " +
                            "a MAP(DECIMAL(18, 0), VARCHAR)[], " +
                            "mm MAP(VARCHAR, MAP(DECIMAL(18, 0), VARCHAR)))"
                    st.execute("CREATE TABLE ducklake_db.$tDup $schemaSql")
                    st.execute("CREATE TABLE ducklake_db.$tOk $schemaSql")
                    st.execute("CREATE TABLE ducklake_db.$tUhugeDup (id INT, m MAP(UHUGEINT, VARCHAR))")
                    for (bare in listOf(bareDup, bareOk, bareUhugeDup)) {
                        st.execute(
                            "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                                "schema => 'test_schema', table_name => '$bare')",
                        )
                    }
                    sStart = latestSnapshot()
                    st.execute(
                        "INSERT INTO ducklake_db.$tDup VALUES (1, " +
                            "MAP {16777216: 'a', 16777217: 'b'}, " +
                            "{'m': MAP {16777216: 'a', 16777217: 'b'}}, " +
                            "[MAP {16777216: 'a', 16777217: 'b'}], " +
                            "MAP {'k': MAP {16777216: 'a', 16777217: 'b'}})",
                    )
                    st.execute(
                        "INSERT INTO ducklake_db.$tOk VALUES (1, " +
                            "MAP {16777216: 'a', 16777218: 'b'}, " +
                            "{'m': MAP {16777216: 'a', 16777218: 'b'}}, " +
                            "[MAP {16777216: 'a', 16777218: 'b'}], " +
                            "MAP {'k': MAP {16777216: 'a', 16777218: 'b'}})",
                    )
                    st.execute("INSERT INTO ducklake_db.$tUhugeDup VALUES (1, MAP {16777216::UHUGEINT: 'a', 16777217::UHUGEINT: 'b'})")
                    sPreAlter = latestSnapshot()

                    for (tbl in listOf(tDup, tOk)) {
                        st.execute("ALTER TABLE ducklake_db.$tbl ALTER m TYPE MAP(FLOAT, VARCHAR)")
                        st.execute("ALTER TABLE ducklake_db.$tbl ALTER r TYPE STRUCT(m MAP(FLOAT, VARCHAR))")
                        st.execute("ALTER TABLE ducklake_db.$tbl ALTER a TYPE MAP(FLOAT, VARCHAR)[]")
                        st.execute("ALTER TABLE ducklake_db.$tbl ALTER mm TYPE MAP(VARCHAR, MAP(FLOAT, VARCHAR))")
                    }
                    st.execute("ALTER TABLE ducklake_db.$tUhugeDup ALTER m TYPE MAP(FLOAT, VARCHAR)")
                    sEnd = latestSnapshot()
                }
            }
            assertRowsStayedInlined(bareDup, 1L)
            assertRowsStayedInlined(bareOk, 1L)
            assertRowsStayedInlined(bareUhugeDup, 1L)

            // 1. Pre-flush: colliding top-level & nested maps fail loudly on ordinary read and CDC (matching DuckDB).
            for (col in listOf("m", "r", "a", "mm")) {
                assertThatThrownBy { computeActual("SELECT $col FROM $tDup") }
                    .`as`("pre-flush ordinary read of colliding $col")
                    .hasMessageContaining("Duplicate map keys")
                assertThatThrownBy {
                    computeActual("SELECT $col FROM TABLE(ducklake.system.table_insertions('test_schema', '$bareDup', ${sStart + 1}, $sEnd))")
                }.`as`("pre-flush CDC of colliding $col")
                    .hasMessageContaining("Duplicate map keys")
            }
            // Control table with distinct coerced keys succeeds.
            assertThat(computeScalar("SELECT cardinality(m) FROM $tOk")).isEqualTo(2L)

            val filesBefore = parquetFiles()
            for (bare in listOf(bareDup, bareUhugeDup)) {
                assertThatThrownBy {
                    computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bare')")
                }.hasMessageContaining("Duplicate map keys")
                assertRowsStayedInlined(bare, 1L)
            }
            assertThat(parquetFiles()).isEqualTo(filesBefore)
            assertThat(computeScalar("SELECT element_at(m, '16777217') FROM $tUhugeDup FOR VERSION AS OF $sPreAlter"))
                .isEqualTo("b")

            computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bareOk')")
            assertRowsWrittenToParquet(bareOk)
            assertThat(computeScalar("SELECT cardinality(m) FROM $tOk")).isEqualTo(2L)
            assertThat(computeScalar("SELECT element_at(m, DECIMAL '16777216') FROM $tDup FOR VERSION AS OF $sPreAlter"))
                .isEqualTo("a")
            assertThat(computeScalar("SELECT element_at(m, DECIMAL '16777217') FROM $tDup FOR VERSION AS OF $sPreAlter"))
                .isEqualTo("b")
        }
        finally {
            tryDropTable(tDup)
            tryDropTable(tOk)
            tryDropTable(tUhugeDup)
        }
    }

    @Test
    fun flushRefusesHugeintOutsideHistoricalDecimalRangeWithoutOpeningOutput() {
        val bare = "prom_refuse_wide_hugeint"
        val table = "test_schema.$bare"
        val minHugeint = "-170141183460469231731687303715884105728"
        try {
            val sStart: Long
            val sPreAlter: Long
            val sEnd: Long
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute("CREATE TABLE ducklake_db.$table (id INT, v STRUCT(h HUGEINT))")
                    st.execute(
                        "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                            "schema => 'test_schema', table_name => '$bare')",
                    )
                    sStart = latestSnapshot()
                    st.execute("INSERT INTO ducklake_db.$table VALUES (1, {'h': 42::HUGEINT})")
                    st.execute("ALTER TABLE ducklake_db.$table ADD COLUMN extra INT")
                    st.execute("INSERT INTO ducklake_db.$table VALUES (2, {'h': '$minHugeint'::HUGEINT}, 0)")
                    sPreAlter = latestSnapshot()
                    st.execute("ALTER TABLE ducklake_db.$table ALTER v TYPE STRUCT(h DOUBLE)")
                    sEnd = latestSnapshot()
                }
            }
            assertRowsStayedInlined(bare, 2L)
            val historical = "SELECT v.h::VARCHAR FROM ducklake_db.$table AT (VERSION => $sPreAlter) ORDER BY id"
            val current = "SELECT id, v.h FROM $table ORDER BY id"
            val cdc = "SELECT id, v.h FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', " +
                "${sStart + 1}, $sEnd)) ORDER BY id"
            val expected = duckdbRows("SELECT id, v.h FROM ducklake_db.$table ORDER BY id")
            assertThat(duckdbRows(historical)).containsExactly(listOf("42"), listOf(minHugeint))
            assertFloatRowsBitEqual(computeActual(current).materializedRows.map { it.fields }, expected, "pre-refusal read")
            assertFloatRowsBitEqual(computeActual(cdc).materializedRows.map { it.fields }, expected, "pre-refusal CDC")

            val filesBefore = parquetFiles()
            assertTrinoExceptionThrownBy {
                computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bare')")
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("exceeds historical Trino DECIMAL(38, 0) precision")
            assertRowsStayedInlined(bare, 2L)
            assertThat(parquetFiles()).isEqualTo(filesBefore)
            assertThat(duckdbRows(historical)).containsExactly(listOf("42"), listOf(minHugeint))
            assertFloatRowsBitEqual(computeActual(current).materializedRows.map { it.fields }, expected, "post-refusal read")
            assertFloatRowsBitEqual(computeActual(cdc).materializedRows.map { it.fields }, expected, "post-refusal CDC")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun flushRefusesUnsupportedPromotionWithoutCreatingUnreadableFiles() {
        val bare = "prom_refuse_int_hugeint"
        val table = "test_schema.$bare"
        try {
            val sPreAlter: Long
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute("CREATE TABLE ducklake_db.$table (id INT, v INT)")
                    st.execute(
                        "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                            "schema => 'test_schema', table_name => '$bare')",
                    )
                    st.execute("INSERT INTO ducklake_db.$table VALUES (1, 42)")
                    sPreAlter = latestSnapshot()
                    st.execute("ALTER TABLE ducklake_db.$table ALTER v TYPE HUGEINT")
                }
            }
            assertRowsStayedInlined(bare, 1L)

            assertTrinoExceptionThrownBy {
                computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bare')")
            }.hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("not readable as")

            // No unreadable Parquet file was created; rows stayed inlined and pre-alter time-travel still works.
            assertRowsStayedInlined(bare, 1L)
            assertThat(computeScalar("SELECT v FROM $table FOR VERSION AS OF $sPreAlter")).isEqualTo(42)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun catalog021MalformedQuotedBlobSignedNanAndBinary32RealAcrossReadCdcAndFlush() {
        val bareFloat = "cat021_nan_b32"
        val bareBadBlob = "cat021_bad_blob"
        val tFloat = "test_schema.$bareFloat"
        val tBadBlob = "test_schema.$bareBadBlob"
        try {
            val sStart: Long
            val sEnd: Long
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute(
                        "CREATE TABLE ducklake_db.$tFloat " +
                            "(id INT, r REAL, d DOUBLE, s STRUCT(r REAL, d DOUBLE), rs REAL[])",
                    )
                    st.execute("CREATE TABLE ducklake_db.$tBadBlob (id INT, s STRUCT(b BLOB))")
                    for (bare in listOf(bareFloat, bareBadBlob)) {
                        st.execute(
                            "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                                "schema => 'test_schema', table_name => '$bare')",
                        )
                    }
                    sStart = latestSnapshot()
                    // 7.038531e-26 is a binary32 double-rounding boundary: Float.parseFloat != Double.parseDouble.toFloat.
                    st.execute(
                        """
                        INSERT INTO ducklake_db.$tFloat VALUES
                            (1, CAST('7.038531e-26' AS FLOAT), 1.5,
                             {'r': CAST('7.038531e-26' AS FLOAT), 'd': CAST('NaN' AS DOUBLE)},
                             [CAST('7.038531e-26' AS FLOAT), CAST('NaN' AS FLOAT)]),
                            (2, CAST('NaN' AS FLOAT), CAST('NaN' AS DOUBLE),
                             {'r': CAST('NaN' AS FLOAT), 'd': CAST('NaN' AS DOUBLE)},
                             [CAST('NaN' AS FLOAT)])
                        """.trimIndent(),
                    )
                    st.execute("INSERT INTO ducklake_db.$tBadBlob VALUES (1, {'b': '\\x41'::BLOB})")
                    sEnd = latestSnapshot()
                }
            }
            assertRowsStayedInlined(bareFloat, 2L)
            assertRowsStayedInlined(bareBadBlob, 1L)

            // Seed signed '-nan' & exact decimal binary32 text into PostgreSQL inlined nested text, and
            // malformed quoted BLOB escape '\xZZ' into tBadBlob.
            val catalog = getIsolatedCatalog()
            val floatInlined = inlinedTableName(bareFloat)
            val badBlobInlined = inlinedTableName(bareBadBlob)
            DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { pg ->
                pg.createStatement().use { st ->
                    st.execute(
                        """UPDATE "$floatInlined" SET s = '{''r'': 7.038531e-26, ''d'': -nan}', rs = '[7.038531e-26, 3.4028235677973365e38]' WHERE id = 1""",
                    )
                    st.execute(
                        """UPDATE "$floatInlined" SET s = '{''r'': -nan, ''d'': -nan}', rs = '[-nan]' WHERE id = 2""",
                    )
                    st.execute("""UPDATE "$badBlobInlined" SET s = '{''b'': ''\xZZ''}' WHERE id = 1""")
                }
            }

            // Sanity check: both 7.038531e-26 and 3.4028235677973365e38 differ under Double->Float double-rounding.
            val expectedB32Hex = "%08X".format(java.lang.Float.floatToRawIntBits(java.lang.Float.parseFloat("7.038531e-26")))
            val expectedMaxHex = "%08X".format(java.lang.Float.floatToRawIntBits(Float.MAX_VALUE))
            assertThat(expectedB32Hex).isEqualTo("15AE43FD")
            assertThat("%08X".format(java.lang.Float.floatToRawIntBits("7.038531e-26".toDouble().toFloat()))).isEqualTo("15AE43FE")
            assertThat("3.4028235677973365e38".toDouble().toFloat()).isEqualTo(Float.POSITIVE_INFINITY)

            // Inspect exact in-engine binary32 bits via to_ieee754_32 (avoids JSON test-client double-rounding).
            fun assertFloatTableMatches(source: String, label: String) {
                val rows = computeActual(
                    "SELECT id, to_hex(to_ieee754_32(s.r)), is_nan(s.r), is_nan(s.d), " +
                        "to_hex(to_ieee754_32(element_at(rs, 1))), is_nan(element_at(rs, 1)), " +
                        "to_hex(to_ieee754_32(element_at(rs, 2))) " +
                        "FROM $source ORDER BY id",
                ).materializedRows.map { it.fields }
                assertThat(rows).`as`(label).hasSize(2)
                assertThat(rows[0][1]).`as`("$label row 1 s.r exact binary32").isEqualTo(expectedB32Hex)
                assertThat(rows[0][3]).`as`("$label row 1 s.d -nan").isEqualTo(true)
                assertThat(rows[0][4]).`as`("$label row 1 rs[1] exact binary32").isEqualTo(expectedB32Hex)
                assertThat(rows[0][6]).`as`("$label row 1 rs[2] exact Float.MAX_VALUE").isEqualTo(expectedMaxHex)
                assertThat(rows[1][2]).`as`("$label row 2 s.r -nan").isEqualTo(true)
                assertThat(rows[1][3]).`as`("$label row 2 s.d -nan").isEqualTo(true)
                assertThat(rows[1][5]).`as`("$label row 2 rs[1] -nan").isEqualTo(true)
            }

            // 1. Pre-flush ordinary read & CDC for -nan + exact binary32 REAL.
            assertFloatTableMatches(tFloat, "pre-flush")
            assertFloatTableMatches(
                "TABLE(ducklake.system.table_insertions('test_schema', '$bareFloat', ${sStart + 1}, $sEnd))",
                "pre-flush CDC",
            )

            // 2. Flush & post-flush Parquet read & CDC preserve -nan and exact binary32 REAL.
            computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bareFloat')")
            assertRowsWrittenToParquet(bareFloat)
            assertFloatTableMatches(tFloat, "post-flush")
            assertFloatTableMatches(
                "TABLE(ducklake.system.table_insertions('test_schema', '$bareFloat', ${sStart + 1}, $sEnd))",
                "post-flush CDC",
            )

            // 3. Malformed quoted BLOBs ('\xZZ' and '\a', which 0.20.0 silently dropped) fail loudly
            //    across ordinary read, CDC, and flush (zero files created).
            for (badPayload in listOf("{''b'': ''\\xZZ''}", "{''b'': ''\\a''}")) {
                DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { pg ->
                    pg.createStatement().use { st ->
                        st.execute("""UPDATE "$badBlobInlined" SET s = '$badPayload' WHERE id = 1""")
                    }
                }
                assertThatThrownBy { computeActual("SELECT id, s FROM $tBadBlob") }
                    .`as`("ordinary read rejects $badPayload")
                    .isInstanceOf(RuntimeException::class.java)
                assertThatThrownBy {
                    computeActual("SELECT id, s FROM TABLE(ducklake.system.table_insertions('test_schema', '$bareBadBlob', ${sStart + 1}, $sEnd))")
                }.`as`("CDC rejects $badPayload")
                    .isInstanceOf(RuntimeException::class.java)
                assertThatThrownBy {
                    computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bareBadBlob')")
                }.`as`("flush rejects $badPayload")
                    .isInstanceOf(RuntimeException::class.java)
                assertRowsStayedInlined(bareBadBlob, 1L)
            }

            // 4. Valid quoted BLOB escapes (\', \\\\, \x00) round-trip cleanly through read, CDC, and flush.
            DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { pg ->
                pg.createStatement().use { st ->
                    st.execute("""UPDATE "$badBlobInlined" SET s = '{''b'': ''a\''b\\\\c\x00''}' WHERE id = 1""")
                }
            }
            val expectedBytes = byteArrayOf('a'.code.toByte(), '\''.code.toByte(), 'b'.code.toByte(), '\\'.code.toByte(), 'c'.code.toByte(), 0)
            assertThat(computeScalar("SELECT s.b FROM $tBadBlob")).isEqualTo(expectedBytes)
            assertThat(
                computeScalar("SELECT s.b FROM TABLE(ducklake.system.table_insertions('test_schema', '$bareBadBlob', ${sStart + 1}, $sEnd))"),
            ).isEqualTo(expectedBytes)
            computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bareBadBlob')")
            assertRowsWrittenToParquet(bareBadBlob)
            assertThat(computeScalar("SELECT s.b FROM $tBadBlob")).isEqualTo(expectedBytes)
        }
        finally {
            tryDropTable(tFloat)
            tryDropTable(tBadBlob)
        }
    }
}
