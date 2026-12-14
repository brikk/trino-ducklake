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

import dev.brikk.ducklake.catalog.schema.PublicDbTables.DUCKLAKE_COLUMN
import dev.brikk.ducklake.catalog.schema.PublicDbTables.DUCKLAKE_TABLE
import dev.brikk.ducklake.catalog.testing.CatalogTestSupport
import io.trino.testing.QueryFailedException
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.math.BigDecimal
import java.sql.DriverManager
import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.ZonedDateTime

/**
 * Cross-engine tests for RV-17a: exposing supported current DuckLake column defaults through
 * Trino `ColumnMetadata` so omitted `INSERT` / `MERGE` columns receive the current default
 * instead of `NULL`, while keeping `initial_default` strictly for historical pre-ADD rows and
 * failing loudly on unsupported expression defaults without breaking `SELECT` or schema listing.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeCurrentDefaultsCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "current-defaults-xengine"

    @Test
    fun omittedInsertReceivesSupportedDuckDbDefaultsAndPreservesExplicitValuesAndNulls() {
        val tableName = "curr_defaults_all_types"
        val trino = "test_schema.$tableName"
        val duckdb = "ducklake_db.$trino"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute(
                        "CREATE TABLE $duckdb (" +
                            "id INT, " +
                            "ti TINYINT DEFAULT -5, " +
                            "si SMALLINT DEFAULT 123, " +
                            "i_pos INT DEFAULT 42, " +
                            "i_neg INT DEFAULT -42, " +
                            "bi_min BIGINT DEFAULT -9223372036854775808, " +
                            "ut UTINYINT DEFAULT 255, " +
                            "us USMALLINT DEFAULT 65535, " +
                            "ui UINTEGER DEFAULT 3000000000, " +
                            "ub UBIGINT DEFAULT 18446744073709551615, " +
                            "f_val FLOAT DEFAULT -1.5, " +
                            "d_val DOUBLE DEFAULT 3.14, " +
                            "dec_pos DECIMAL(10, 2) DEFAULT 12.34, " +
                            "dec_neg DECIMAL(10, 2) DEFAULT -0.05, " +
                            "b_true BOOLEAN DEFAULT true, " +
                            "b_false BOOLEAN DEFAULT false, " +
                            "s_plain VARCHAR DEFAULT 'hello', " +
                            "s_quote VARCHAR DEFAULT 'it''s ok', " +
                            "s_empty VARCHAR DEFAULT '', " +
                            "s_lower_null VARCHAR DEFAULT 'null', " +
                            "s_null_str VARCHAR DEFAULT 'NULL', " +
                            "s_sql_null VARCHAR DEFAULT NULL, " +
                            "dt DATE DEFAULT DATE '2024-05-06', " +
                            "tm TIME DEFAULT TIME '12:34:56.123456', " +
                            "ts_ms TIMESTAMP_MS DEFAULT TIMESTAMP_MS '2024-05-06 12:34:56.789', " +
                            "ts_us TIMESTAMP DEFAULT TIMESTAMP '2024-05-06 12:34:56.123456', " +
                            "ts_ns TIMESTAMP_NS DEFAULT TIMESTAMP_NS '2024-05-06 12:34:56.123456789', " +
                            "tstz TIMESTAMPTZ DEFAULT TIMESTAMPTZ '2024-05-06 07:34:56.123456-05:00', " +
                            "u UUID DEFAULT UUID '550e8400-e29b-41d4-a716-446655440000', " +
                            "bl_mix BLOB DEFAULT '\\x00\\x5C\\xFF'::BLOB, " +
                            "bl_empty BLOB DEFAULT ''::BLOB, " +
                            "j_obj JSON DEFAULT '{\"a\":1,\"b\":\"x''y\"}'::JSON" +
                            ")",
                    )
                }
            }

            // 1. Omitted INSERT in Trino: every defaulted column receives its current default.
            computeActual("INSERT INTO $trino (id) VALUES (1)")
            // 2. Explicit NULL overrides defaults while other omitted columns still receive defaults.
            computeActual("INSERT INTO $trino (id, i_pos, s_plain, s_null_str, b_true) VALUES (2, NULL, NULL, NULL, NULL)")
            // 3. Explicit non-NULL values override defaults.
            computeActual("INSERT INTO $trino (id, i_pos, s_plain, s_null_str, b_true) VALUES (3, 999, 'custom', 'other', false)")

            // 4. DuckDB omitted INSERT as cross-engine oracle control.
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("INSERT INTO $duckdb (id) VALUES (4)")
                }
            }

            val trinoRows = computeActual(
                "SELECT id, ti, si, i_pos, i_neg, bi_min, ut, us, ui, ub, f_val, d_val, " +
                    "dec_pos, dec_neg, b_true, b_false, s_plain, s_quote, s_empty, s_lower_null, " +
                    "s_null_str, s_sql_null, dt, tm, ts_ms, ts_us, ts_ns, tstz, u, bl_mix, bl_empty, " +
                    "json_format(j_obj) FROM $trino ORDER BY id",
            ).materializedRows

            assertThat(trinoRows).hasSize(4)
            val row1 = trinoRows[0].fields
            val row2 = trinoRows[1].fields
            val row3 = trinoRows[2].fields
            val row4 = trinoRows[3].fields

            // Trino omitted INSERT row 1 must match DuckDB oracle omitted INSERT row 4 on every column.
            for (colIdx in 1 until row1.size) {
                val actual = row1[colIdx]
                val expected = row4[colIdx]
                when {
                    actual is ByteArray && expected is ByteArray ->
                        assertThat(actual).`as`("column index $colIdx bytes").containsExactly(*expected)
                    actual is ZonedDateTime && expected is ZonedDateTime ->
                        assertThat(actual.toInstant()).`as`("column index $colIdx instant").isEqualTo(expected.toInstant())
                    else ->
                        assertThat(actual).`as`("column index $colIdx").isEqualTo(expected)
                }
            }

            // Spot-check exact values on row 1.
            assertThat(row1[1]).isEqualTo((-5).toByte())
            assertThat(row1[2]).isEqualTo(123.toShort())
            assertThat(row1[3]).isEqualTo(42)
            assertThat(row1[4]).isEqualTo(-42)
            assertThat(row1[5]).isEqualTo(Long.MIN_VALUE)
            assertThat(row1[6]).isEqualTo(255.toShort())
            assertThat(row1[7]).isEqualTo(65535)
            assertThat(row1[8]).isEqualTo(3_000_000_000L)
            assertThat(row1[9]).isEqualTo(BigDecimal("18446744073709551615"))
            assertThat(row1[10]).isEqualTo(-1.5f)
            assertThat(row1[11]).isEqualTo(3.14)
            assertThat(row1[12]).isEqualTo(BigDecimal("12.34"))
            assertThat(row1[13]).isEqualTo(BigDecimal("-0.05"))
            assertThat(row1[14]).isEqualTo(true)
            assertThat(row1[15]).isEqualTo(false)
            assertThat(row1[16]).isEqualTo("hello")
            assertThat(row1[17]).isEqualTo("it's ok")
            assertThat(row1[18]).isEqualTo("")
            assertThat(row1[19]).isEqualTo("null")
            assertThat(row1[20]).isEqualTo("NULL")
            assertThat(row1[21]).isNull()
            assertThat(row1[22]).isEqualTo(LocalDate.of(2024, 5, 6))
            assertThat(row1[23]).isEqualTo(LocalTime.of(12, 34, 56, 123_456_000))
            assertThat(row1[24]).isEqualTo(LocalDateTime.of(2024, 5, 6, 12, 34, 56, 789_000_000))
            assertThat(row1[25]).isEqualTo(LocalDateTime.of(2024, 5, 6, 12, 34, 56, 123_456_000))
            assertThat(row1[26]).isEqualTo(LocalDateTime.of(2024, 5, 6, 12, 34, 56, 123_456_789))
            assertThat((row1[27] as ZonedDateTime).toInstant()).isEqualTo(Instant.parse("2024-05-06T12:34:56.123456Z"))
            assertThat(row1[28].toString()).isEqualTo("550e8400-e29b-41d4-a716-446655440000")
            assertThat(row1[29] as ByteArray).containsExactly(0x00.toByte(), 0x5C.toByte(), 0xFF.toByte())
            assertThat(row1[30] as ByteArray).isEmpty()
            assertThat(row1[31]).isEqualTo("{\"a\":1,\"b\":\"x'y\"}")

            // Row 2: explicit NULLs stayed NULL, omitted columns still got defaults.
            assertThat(row2[3]).isNull()
            assertThat(row2[16]).isNull()
            assertThat(row2[20]).isNull()
            assertThat(row2[14]).isNull()
            assertThat(row2[4]).isEqualTo(-42)
            assertThat(row2[17]).isEqualTo("it's ok")

            // Row 3: explicit non-NULL values overrode defaults.
            assertThat(row3[3]).isEqualTo(999)
            assertThat(row3[16]).isEqualTo("custom")
            assertThat(row3[20]).isEqualTo("other")
            assertThat(row3[14]).isEqualTo(false)
            assertThat(row3[4]).isEqualTo(-42)

            // DuckDB also reads Trino-written rows cleanly with identical values.
            val duckdbRows = queryDuckdbRows(
                "SELECT id, i_pos, i_neg, s_plain, s_quote, s_null_str, s_sql_null, " +
                    "CAST(tstz AT TIME ZONE 'UTC' AS VARCHAR), CAST(u AS VARCHAR), hex(bl_mix), " +
                    "CAST(j_obj AS VARCHAR) FROM $duckdb WHERE id IN (1, 2, 3, 4) ORDER BY id",
                columnCount = 11,
            )
            assertThat(duckdbRows).hasSize(4)
            // Row 1 (Trino omitted) equals Row 4 (DuckDB omitted) across all checked columns.
            assertThat(duckdbRows[0].drop(1)).isEqualTo(duckdbRows[3].drop(1))
            // Row 2 kept explicit NULLs.
            assertThat(duckdbRows[1][1]).isNull()
            assertThat(duckdbRows[1][3]).isNull()
            assertThat(duckdbRows[1][5]).isNull()
            // Row 3 kept explicit overrides.
            assertThat(duckdbRows[2][1]).isEqualTo(999)
            assertThat(duckdbRows[2][3]).isEqualTo("custom")
            assertThat(duckdbRows[2][5]).isEqualTo("other")

            // Metadata surfaces (information_schema + SHOW CREATE TABLE) work cleanly.
            val infoSchemaDefaults = computeActual(
                "SELECT column_name, column_default FROM information_schema.columns " +
                    "WHERE table_schema = 'test_schema' AND table_name = '$tableName'",
            ).materializedRows.associate { it.getField(0) as String to it.getField(1) as String? }
            assertThat(infoSchemaDefaults["id"]).isNull()
            assertThat(infoSchemaDefaults["s_sql_null"]).isNull()
            assertThat(infoSchemaDefaults["i_pos"]).isEqualTo("INTEGER '42'")
            assertThat(infoSchemaDefaults["s_null_str"]).isEqualTo("'NULL'")
            assertThat(infoSchemaDefaults["s_quote"]).isEqualTo("'it''s ok'")
            assertThat(computeActual("SHOW CREATE TABLE $trino").materializedRows).hasSize(1)
        }
        finally {
            tryDropTable(trino)
        }
    }

    @Test
    fun defaultEvolutionSetAndDropDefaultDistinctFromHistoricalInitialDefault() {
        val tableName = "curr_defaults_evolution"
        val trino = "test_schema.$tableName"
        val duckdb = "ducklake_db.$trino"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE $duckdb (id INT, tag VARCHAR, s STRUCT(x INT))")
                    stmt.execute(
                        "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')",
                    )
                    // Historical pre-ALTER file.
                    stmt.execute("INSERT INTO $duckdb VALUES (1, 'pre', {'x': 10})")

                    stmt.execute("ALTER TABLE $duckdb ADD COLUMN b INTEGER DEFAULT 42")
                    stmt.execute("ALTER TABLE $duckdb ADD COLUMN c INTEGER DEFAULT 99")
                    stmt.execute("ALTER TABLE $duckdb ADD COLUMN label VARCHAR DEFAULT 'init'")
                    stmt.execute("ALTER TABLE $duckdb ADD COLUMN s.z INTEGER DEFAULT 7")
                }
            }

            // Post-ADD omitted INSERT uses initial defaults 42 / 99 / 'init', omitted struct = NULL.
            computeActual("INSERT INTO $trino (id, tag) VALUES (2, 'after_add')")

            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("ALTER TABLE $duckdb ALTER COLUMN b SET DEFAULT 77")
                    stmt.execute("ALTER TABLE $duckdb ALTER COLUMN c DROP DEFAULT")
                    stmt.execute("ALTER TABLE $duckdb ALTER COLUMN label SET DEFAULT 'NULL'")
                }
            }

            // Post-SET/DROP DEFAULT omitted INSERT uses evolved defaults 77 / NULL / 'NULL'.
            computeActual("INSERT INTO $trino (id, tag) VALUES (3, 'trino_evolved')")
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("INSERT INTO $duckdb (id, tag) VALUES (4, 'duckdb_evolved')")
                }
            }

            val rows = computeActual("SELECT id, tag, b, c, label, s.x, s.z FROM $trino ORDER BY id")
                .materializedRows
                .map { it.fields }

            assertThat(rows).containsExactly(
                // Pre-ALTER historical row MUST keep initial defaults (42, 99, 'init', s.z=7).
                listOf<Any?>(1, "pre", 42, 99, "init", 10, 7),
                // Row inserted right after ADD COLUMN.
                listOf<Any?>(2, "after_add", 42, 99, "init", null, null),
                // Row inserted by Trino after SET/DROP DEFAULT.
                listOf<Any?>(3, "trino_evolved", 77, null, "NULL", null, null),
                // Row inserted by DuckDB after SET/DROP DEFAULT (oracle control).
                listOf<Any?>(4, "duckdb_evolved", 77, null, "NULL", null, null),
            )
        }
        finally {
            tryDropTable(trino)
        }
    }

    @Test
    fun mergeInsertUsesCurrentDefaultsAndPreservesExplicitValuesAndNulls() {
        val targetName = "curr_defaults_merge_target"
        val sourceName = "curr_defaults_merge_source"
        val targetTrino = "test_schema.$targetName"
        val sourceTrino = "test_schema.$sourceName"
        val targetDuckdb = "ducklake_db.$targetTrino"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute(
                        "CREATE TABLE $targetDuckdb (" +
                            "id INT, " +
                            "b INT DEFAULT 42, " +
                            "label VARCHAR DEFAULT 'seed', " +
                            "nul_str VARCHAR DEFAULT 'NULL')",
                    )
                    stmt.execute(
                        "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$targetName')",
                    )
                    stmt.execute("INSERT INTO $targetDuckdb VALUES (1, 10, 'existing', 'orig')")
                }
            }

            computeActual("CREATE TABLE $sourceTrino (id INTEGER)")
            computeActual("INSERT INTO $sourceTrino VALUES (1), (2), (3)")

            computeActual(
                "MERGE INTO $targetTrino t USING $sourceTrino s ON t.id = s.id " +
                    "WHEN MATCHED THEN UPDATE SET label = 'updated' " +
                    "WHEN NOT MATCHED AND s.id = 2 THEN INSERT (id) VALUES (s.id) " +
                    "WHEN NOT MATCHED AND s.id = 3 THEN INSERT (id, b, label) VALUES (s.id, NULL, 'explicit')",
            )

            val rows = computeActual("SELECT id, b, label, nul_str FROM $targetTrino ORDER BY id")
                .materializedRows
                .map { it.fields }
            assertThat(rows).containsExactly(
                listOf<Any?>(1, 10, "updated", "orig"),
                listOf<Any?>(2, 42, "seed", "NULL"),
                listOf<Any?>(3, null, "explicit", "NULL"),
            )
        }
        finally {
            tryDropTable(targetTrino)
            tryDropTable(sourceTrino)
        }
    }

    @Test
    fun ctasDoesNotInheritSourceTableDefaultsAndReadsSourceWithExpressionDefaults() {
        val srcLiteralName = "curr_defaults_ctas_src"
        val dstLiteralName = "curr_defaults_ctas_dst"
        val srcExprName = "curr_defaults_ctas_expr_src"
        val dstExprName = "curr_defaults_ctas_expr_dst"
        val srcLiteral = "test_schema.$srcLiteralName"
        val dstLiteral = "test_schema.$dstLiteralName"
        val srcExpr = "test_schema.$srcExprName"
        val dstExpr = "test_schema.$dstExprName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$srcLiteral (id INT, b INT DEFAULT 42, label VARCHAR DEFAULT 'seed')")
                    stmt.execute("INSERT INTO ducklake_db.$srcLiteral (id) VALUES (1)")
                    stmt.execute("CREATE TABLE ducklake_db.$srcExpr (id INT, calc INT DEFAULT (1 + 2))")
                    stmt.execute("INSERT INTO ducklake_db.$srcExpr (id) VALUES (1)")
                }
            }

            computeActual("CREATE TABLE $dstLiteral AS SELECT * FROM $srcLiteral")
            computeActual("INSERT INTO $dstLiteral (id) VALUES (2)")

            val dstRows = computeActual("SELECT id, b, label FROM $dstLiteral ORDER BY id")
                .materializedRows
                .map { it.fields }
            assertThat(dstRows).containsExactly(
                listOf<Any?>(1, 42, "seed"),
                listOf<Any?>(2, null, null),
            )

            val dstDefaults = computeActual(
                "SELECT column_name, column_default FROM information_schema.columns " +
                    "WHERE table_schema = 'test_schema' AND table_name = '$dstLiteralName'",
            ).materializedRows.associate { it.getField(0) as String to it.getField(1) as String? }
            assertThat(dstDefaults).containsEntry("b", null).containsEntry("label", null)

            // CTAS reading from a source table that has an unsupported expression default must succeed.
            computeActual("CREATE TABLE $dstExpr AS SELECT * FROM $srcExpr")
            val exprDstRows = computeActual("SELECT id, calc FROM $dstExpr ORDER BY id")
                .materializedRows
                .map { it.fields }
            assertThat(exprDstRows).containsExactly(listOf<Any?>(1, 3))
        }
        finally {
            tryDropTable(dstLiteral)
            tryDropTable(srcLiteral)
            tryDropTable(dstExpr)
            tryDropTable(srcExpr)
        }
    }

    @Test
    fun unsupportedExpressionDefaultsFailLoudlyOnInsertAndMergeWithoutBreakingSelectOrSchemaListing() {
        val tableName = "curr_defaults_unsupported_expr"
        val sourceName = "curr_defaults_unsupported_merge_src"
        val trino = "test_schema.$tableName"
        val sourceTrino = "test_schema.$sourceName"
        val duckdb = "ducklake_db.$trino"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute(
                        "CREATE TABLE $duckdb (" +
                            "id INT, " +
                            "ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP, " +
                            "calc INT DEFAULT (1 + 2))",
                    )
                    stmt.execute("INSERT INTO $duckdb (id) VALUES (1)")
                }
            }

            // Read and schema listing surfaces MUST succeed.
            val readRows = computeActual("SELECT id, calc FROM $trino ORDER BY id")
                .materializedRows
                .map { it.fields }
            assertThat(readRows).containsExactly(listOf<Any?>(1, 3))
            assertThat(computeActual("DESCRIBE $trino").materializedRows).hasSize(3)
            assertThat(computeActual("SHOW COLUMNS FROM $trino").materializedRows).hasSize(3)
            assertThat(computeActual("SHOW CREATE TABLE $trino").materializedRows).hasSize(1)

            val infoDefaults = computeActual(
                "SELECT column_name, column_default FROM information_schema.columns " +
                    "WHERE table_schema = 'test_schema' AND table_name = '$tableName'",
            ).materializedRows.associate { it.getField(0) as String to it.getField(1) as String? }
            assertThat(infoDefaults["ts"]).contains("ducklake_unsupported_default")
            assertThat(infoDefaults["calc"]).contains("ducklake_unsupported_default")

            // Omitted INSERT MUST fail loudly (never silently write NULL).
            assertThatThrownBy { computeActual("INSERT INTO $trino (id) VALUES (2)") }
                .isInstanceOf(QueryFailedException::class.java)
                .hasMessageContaining("Default column value supports only literals")

            // Explicit INSERT also fails loudly because Trino analyzes defaults on all columns.
            assertThatThrownBy {
                computeActual("INSERT INTO $trino (id, ts, calc) VALUES (2, TIMESTAMP '2024-05-06 00:00:00.000000', 10)")
            }
                .isInstanceOf(QueryFailedException::class.java)
                .hasMessageContaining("Default column value supports only literals")

            // MERGE MUST fail loudly as well.
            computeActual("CREATE TABLE $sourceTrino (id INTEGER)")
            computeActual("INSERT INTO $sourceTrino VALUES (2)")
            assertThatThrownBy {
                computeActual(
                    "MERGE INTO $trino t USING $sourceTrino s ON t.id = s.id " +
                        "WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
                )
            }
                .isInstanceOf(QueryFailedException::class.java)
                .hasMessageContaining("Default column value supports only literals")

            // Once DuckDB replaces/drops the unsupported expression defaults, Trino INSERT works immediately.
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("ALTER TABLE $duckdb ALTER COLUMN ts DROP DEFAULT")
                    stmt.execute("ALTER TABLE $duckdb ALTER COLUMN calc SET DEFAULT 55")
                }
            }
            computeActual("INSERT INTO $trino (id) VALUES (2)")
            val afterFix = computeActual("SELECT id, ts, calc FROM $trino WHERE id = 2")
                .materializedRows
                .map { it.fields }
            assertThat(afterFix).containsExactly(listOf<Any?>(2, null, 55))
        }
        finally {
            tryDropTable(sourceTrino)
            tryDropTable(trino)
        }
    }

    @Test
    fun duplicateKeyJsonDefaultsRefuseInsertWithoutBreakingSelectWhileValidControlsWork() {
        val dupTopName = "curr_defaults_json_dup_top"
        val dupNestedName = "curr_defaults_json_dup_nested"
        val validName = "curr_defaults_json_valid_nested"
        val dupTopTrino = "test_schema.$dupTopName"
        val dupNestedTrino = "test_schema.$dupNestedName"
        val validTrino = "test_schema.$validName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$dupTopTrino (id INT, j JSON DEFAULT '{\"k\":1,\"k\":2}'::JSON)")
                    stmt.execute("INSERT INTO ducklake_db.$dupTopTrino (id) VALUES (1)")
                    stmt.execute(
                        "CREATE TABLE ducklake_db.$dupNestedTrino " +
                            "(id INT, j JSON DEFAULT '{\"outer\":[{\"k\":1,\"k\":2}]}'::JSON)",
                    )
                    stmt.execute("INSERT INTO ducklake_db.$dupNestedTrino (id) VALUES (1)")
                    stmt.execute(
                        "CREATE TABLE ducklake_db.$validTrino " +
                            "(id INT, j_obj JSON DEFAULT '{\"a\":{\"k\":1},\"b\":{\"k\":2}}'::JSON, " +
                            "j_arr JSON DEFAULT '[{\"k\":1},{\"k\":2}]'::JSON)",
                    )
                }
            }

            // Duplicate-key JSON defaults: SELECT and schema listing succeed; INSERT fails loudly.
            for ((table, name) in listOf(dupTopTrino to dupTopName, dupNestedTrino to dupNestedName)) {
                assertThat(computeActual("SELECT id FROM $table").materializedRows.map { it.fields })
                    .containsExactly(listOf<Any?>(1))
                assertThat(computeActual("DESCRIBE $table").materializedRows).hasSize(2)
                assertThat(computeActual("SHOW CREATE TABLE $table").materializedRows).hasSize(1)
                val colDefault = computeActual(
                    "SELECT column_default FROM information_schema.columns " +
                        "WHERE table_schema = 'test_schema' AND table_name = '$name' AND column_name = 'j'",
                ).materializedRows.single().getField(0) as String?
                assertThat(colDefault).contains("ducklake_unsupported_default")

                assertThatThrownBy { computeActual("INSERT INTO $table (id) VALUES (2)") }
                    .isInstanceOf(QueryFailedException::class.java)
                    .hasMessageContaining("Default column value supports only literals")
            }

            // Valid sibling-key nested JSON defaults work across Trino and DuckDB.
            computeActual("INSERT INTO $validTrino (id) VALUES (1)")
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("INSERT INTO ducklake_db.$validTrino (id) VALUES (2)")
                }
            }
            val rows = computeActual("SELECT id, json_format(j_obj), json_format(j_arr) FROM $validTrino ORDER BY id")
                .materializedRows
                .map { it.fields }
            assertThat(rows).hasSize(2)
            assertThat(rows[0].drop(1)).isEqualTo(rows[1].drop(1))
        }
        finally {
            tryDropTable(dupTopTrino)
            tryDropTable(dupNestedTrino)
            tryDropTable(validTrino)
        }
    }

    @Test
    fun nonCanonicalJsonDefaultsRefuseInsertWhileCanonicalSortedControlsMatchDuckDbVerbatim() {
        val unsortedTopName = "curr_defaults_json_unsorted_top"
        val unsortedNestedName = "curr_defaults_json_unsorted_nested"
        val wsName = "curr_defaults_json_ws"
        val expName = "curr_defaults_json_exp"
        val canonicalName = "curr_defaults_json_canonical"
        val unsortedTopTrino = "test_schema.$unsortedTopName"
        val unsortedNestedTrino = "test_schema.$unsortedNestedName"
        val wsTrino = "test_schema.$wsName"
        val expTrino = "test_schema.$expName"
        val canonicalTrino = "test_schema.$canonicalName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$unsortedTopTrino (id INT, j JSON DEFAULT '{\"z\":1,\"a\":2}'::JSON)")
                    stmt.execute("INSERT INTO ducklake_db.$unsortedTopTrino (id) VALUES (1)")
                    stmt.execute(
                        "CREATE TABLE ducklake_db.$unsortedNestedTrino " +
                            "(id INT, j JSON DEFAULT '{\"outer\":[{\"z\":1,\"a\":2}]}'::JSON)",
                    )
                    stmt.execute("INSERT INTO ducklake_db.$unsortedNestedTrino (id) VALUES (1)")
                    stmt.execute("CREATE TABLE ducklake_db.$wsTrino (id INT, j JSON DEFAULT '{\"a\": 1, \"b\": 2}'::JSON)")
                    stmt.execute("INSERT INTO ducklake_db.$wsTrino (id) VALUES (1)")
                    stmt.execute("CREATE TABLE ducklake_db.$expTrino (id INT, j JSON DEFAULT '{\"a\":1E+2}'::JSON)")
                    stmt.execute("INSERT INTO ducklake_db.$expTrino (id) VALUES (1)")
                    stmt.execute(
                        "CREATE TABLE ducklake_db.$canonicalTrino (" +
                            "id INT, " +
                            "j_nested JSON DEFAULT '{\"a\":{\"x\":1,\"y\":1.50},\"b\":[{\"k\":1,\"m\":\"é\"},{\"k\":2,\"m\":\"x''y\"}]}'::JSON, " +
                            "j_num JSON DEFAULT '{\"a\":0.0,\"b\":1.0,\"c\":0.000001}'::JSON)",
                    )
                }
            }

            // All non-canonical JSON forms: SELECT/DESCRIBE/SHOW CREATE TABLE succeed; INSERT fails loudly.
            for ((table, name) in listOf(
                unsortedTopTrino to unsortedTopName,
                unsortedNestedTrino to unsortedNestedName,
                wsTrino to wsName,
                expTrino to expName,
            )) {
                assertThat(computeActual("SELECT id FROM $table").materializedRows.map { it.fields })
                    .containsExactly(listOf<Any?>(1))
                assertThat(computeActual("DESCRIBE $table").materializedRows).hasSize(2)
                assertThat(computeActual("SHOW CREATE TABLE $table").materializedRows).hasSize(1)
                val colDefault = computeActual(
                    "SELECT column_default FROM information_schema.columns " +
                        "WHERE table_schema = 'test_schema' AND table_name = '$name' AND column_name = 'j'",
                ).materializedRows.single().getField(0) as String?
                assertThat(colDefault).contains("ducklake_unsupported_default")

                assertThatThrownBy { computeActual("INSERT INTO $table (id) VALUES (2)") }
                    .isInstanceOf(QueryFailedException::class.java)
                    .hasMessageContaining("Default column value supports only literals")
            }

            // Canonical sorted nested JSON defaults: Trino omitted INSERT matches DuckDB verbatim (= in DuckDB).
            computeActual("INSERT INTO $canonicalTrino (id) VALUES (1)")
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("INSERT INTO ducklake_db.$canonicalTrino (id) VALUES (2)")
                }
            }
            val duckEquality = queryDuckdbRows(
                "SELECT t1.j_nested = t2.j_nested, t1.j_num = t2.j_num, " +
                    "CAST(t1.j_nested AS VARCHAR), CAST(t2.j_nested AS VARCHAR), " +
                    "CAST(t1.j_num AS VARCHAR), CAST(t2.j_num AS VARCHAR) " +
                    "FROM ducklake_db.$canonicalTrino t1 JOIN ducklake_db.$canonicalTrino t2 " +
                    "ON t1.id = 1 AND t2.id = 2",
                columnCount = 6,
            ).single()
            assertThat(duckEquality[0]).`as`("DuckDB exact JSON equality on j_nested").isEqualTo(true)
            assertThat(duckEquality[1]).`as`("DuckDB exact JSON equality on j_num").isEqualTo(true)
            assertThat(duckEquality[2]).isEqualTo(duckEquality[3])
            assertThat(duckEquality[4]).isEqualTo(duckEquality[5])
        }
        finally {
            tryDropTable(unsortedTopTrino)
            tryDropTable(unsortedNestedTrino)
            tryDropTable(wsTrino)
            tryDropTable(expTrino)
            tryDropTable(canonicalTrino)
        }
    }

    @Test
    fun tenThousandCharDoubleDefaultDoesNotOverflowStackOnSelectOrInsert() {
        val validName = "curr_defaults_long_double_valid"
        val overflowName = "curr_defaults_long_double_overflow"
        val validTrino = "test_schema.$validName"
        val overflowTrino = "test_schema.$overflowName"
        val exact10001Valid = "1." + "0".repeat(9_999)
        val exact10001Overflow = "1" + "0".repeat(10_000)
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$validTrino (id INT, d DOUBLE DEFAULT 1.0)")
                    stmt.execute("INSERT INTO ducklake_db.$validTrino VALUES (1, 2.5)")
                    stmt.execute("CREATE TABLE ducklake_db.$overflowTrino (id INT, d DOUBLE DEFAULT 1.0)")
                    stmt.execute("INSERT INTO ducklake_db.$overflowTrino VALUES (1, 2.5)")
                }
            }

            val catalog = getIsolatedCatalog()
            DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { pgConn ->
                val dsl = CatalogTestSupport.dsl(pgConn)
                fun setDefaultText(tableName: String, rawDefault: String) {
                    val tableId = dsl.select(DUCKLAKE_TABLE.TABLE_ID)
                        .from(DUCKLAKE_TABLE)
                        .where(DUCKLAKE_TABLE.TABLE_NAME.eq(tableName).and(DUCKLAKE_TABLE.END_SNAPSHOT.isNull))
                        .fetchOne(DUCKLAKE_TABLE.TABLE_ID)!!
                    dsl.update(DUCKLAKE_COLUMN)
                        .set(DUCKLAKE_COLUMN.DEFAULT_VALUE, rawDefault)
                        .set(DUCKLAKE_COLUMN.DEFAULT_VALUE_TYPE, "literal")
                        .set(DUCKLAKE_COLUMN.DEFAULT_VALUE_DIALECT, "duckdb")
                        .where(
                            DUCKLAKE_COLUMN.TABLE_ID.eq(tableId)
                                .and(DUCKLAKE_COLUMN.COLUMN_NAME.eq("d"))
                                .and(DUCKLAKE_COLUMN.END_SNAPSHOT.isNull),
                        )
                        .execute()
                }
                setDefaultText(validName, exact10001Valid)
                setDefaultText(overflowName, exact10001Overflow)
            }

            // Valid 10,001-char DOUBLE default: SELECT and omitted INSERT both succeed without StackOverflowError.
            assertThat(computeActual("SELECT id, d FROM $validTrino ORDER BY id").materializedRows.map { it.fields })
                .containsExactly(listOf<Any?>(1, 2.5))
            computeActual("INSERT INTO $validTrino (id) VALUES (2)")
            assertThat(computeActual("SELECT id, d FROM $validTrino ORDER BY id").materializedRows.map { it.fields })
                .containsExactly(listOf<Any?>(1, 2.5), listOf<Any?>(2, 1.0))

            // Overflowing 10,001-char DOUBLE default: SELECT succeeds without StackOverflowError; INSERT fails loudly.
            assertThat(computeActual("SELECT id, d FROM $overflowTrino ORDER BY id").materializedRows.map { it.fields })
                .containsExactly(listOf<Any?>(1, 2.5))
            assertThatThrownBy { computeActual("INSERT INTO $overflowTrino (id) VALUES (2)") }
                .isInstanceOf(QueryFailedException::class.java)
                .hasMessageContaining("Default column value supports only literals")
        }
        finally {
            tryDropTable(validTrino)
            tryDropTable(overflowTrino)
        }
    }

    private fun queryDuckdbRows(sql: String, columnCount: Int): List<List<Any?>> =
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery(sql).use { rs ->
                    buildList {
                        while (rs.next()) {
                            add((1..columnCount).map { rs.getObject(it) })
                        }
                    }
                }
            }
        }
}
