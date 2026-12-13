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

import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.testing.QueryFailedException
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.math.BigDecimal

/**
 * Cross-engine regressions for RV-07 (`rewrite_data_files` preserving top-level and nested
 * historical `initial_default` values across files from before and after `ADD COLUMN ... DEFAULT`,
 * alongside explicit NULL controls) and RV-06 (refusing unsafe partial rewrites across dropped
 * top-level and nested columns while allowing ordinary rewrites and valid post-drop partial
 * controls).
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeRewriteDefaultsAndHistory : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "rewrite-defaults-history"

    @Test
    fun ordinaryRewritePreservesTopLevelInitialDefaultsAndExplicitNulls() {
        val tableName = "rewrite_top_level_defaults"
        val table = "test_schema.$tableName"
        try {
            var preAddSnapshot = 0L
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (id INT, name VARCHAR)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (1, 'old1')")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (2, 'old2')")
                    preAddSnapshot = currentSnapshotId()

                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN b INTEGER DEFAULT 42")
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN label VARCHAR DEFAULT 'seed'")
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN literal_null VARCHAR DEFAULT 'NULL'")
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN sql_null INTEGER DEFAULT NULL")
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN amount DECIMAL(10, 2) DEFAULT 12.34")

                    // Post-ADD file with explicit NULLs and explicit non-default values
                    statement.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(3, 'nulls', NULL, NULL, NULL, NULL, NULL), " +
                            "(4, 'custom', 100, 'explicit', 'custom', 7, 99.50)")

                    // Change current default, rename, and widen type — pre-ADD rows must keep
                    // historical initial_default 42 (not 77 and not NULL).
                    statement.execute("ALTER TABLE ducklake_db.$table ALTER COLUMN b SET DEFAULT 77")
                    statement.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN b TO b_renamed")
                    statement.execute("ALTER TABLE ducklake_db.$table ALTER COLUMN b_renamed TYPE BIGINT")
                    statement.execute("INSERT INTO ducklake_db.$table (id, name) VALUES (5, 'new_default')")
                }
            }
            assertFileCount(table, 4)

            val expected = listOf(
                    listOf<Any?>(1, "old1", 42L, "seed", "NULL", null, BigDecimal("12.34")),
                    listOf<Any?>(2, "old2", 42L, "seed", "NULL", null, BigDecimal("12.34")),
                    listOf<Any?>(3, "nulls", null, null, null, null, null),
                    listOf<Any?>(4, "custom", 100L, "explicit", "custom", 7, BigDecimal("99.50")),
                    listOf<Any?>(5, "new_default", 77L, "seed", "NULL", null, BigDecimal("12.34")))

            val query = "SELECT id, name, b_renamed, label, literal_null, sql_null, amount FROM $table ORDER BY id"
            assertThat(computeActual(query).materializedRows.map { it.fields })
                    .`as`("Trino read before rewrite")
                    .isEqualTo(expected)
            assertThat(duckdbRows("SELECT id, name, b_renamed, label, literal_null, sql_null, amount " +
                    "FROM ducklake_db.$table ORDER BY id"))
                    .`as`("DuckDB read before rewrite")
                    .isEqualTo(expected)

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tableName')")
            assertFileCount(table, 1)

            assertThat(computeActual(query).materializedRows.map { it.fields })
                    .`as`("Trino read after rewrite must preserve historical initial defaults and explicit NULLs")
                    .isEqualTo(expected)
            assertThat(duckdbRows("SELECT id, name, b_renamed, label, literal_null, sql_null, amount " +
                    "FROM ducklake_db.$table ORDER BY id"))
                    .`as`("DuckDB read after rewrite must match Trino and preserve initial defaults")
                    .isEqualTo(expected)

            assertThat(computeScalar("SELECT count(*) FROM $table WHERE b_renamed = 42")).isEqualTo(2L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE b_renamed IS NULL")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE literal_null = 'NULL'")).isEqualTo(3L)

            val historical = computeActual("SELECT id, name FROM $table FOR VERSION AS OF $preAddSnapshot ORDER BY id")
                    .materializedRows.map { it.fields }
            assertThat(historical).containsExactly(listOf(1, "old1"), listOf(2, "old2"))
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun ordinaryRewritePreservesNestedFieldInitialDefaultsAndNullParents() {
        val tableName = "rewrite_nested_defaults"
        val table = "test_schema.$tableName"
        try {
            var preAddSnapshot = 0L
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (" +
                            "id INT, " +
                            "s STRUCT(a INT, nested STRUCT(x INT)), " +
                            "arr STRUCT(a INT)[], " +
                            "m MAP(VARCHAR, STRUCT(a INT)))")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(1, {'a': 10, 'nested': {'x': 20}}, [{'a': 1}, NULL, {'a': 2}], MAP {'k1': {'a': 100}, 'k2': NULL}), " +
                            "(2, NULL, NULL, NULL), " +
                            "(3, {'a': NULL, 'nested': NULL}, [], MAP {})")
                    preAddSnapshot = currentSnapshotId()

                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN s.b INTEGER DEFAULT 42")
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN s.nested.v VARCHAR DEFAULT 'nested_def'")
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN arr.element.b INTEGER DEFAULT 88")
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN m.value.b INTEGER DEFAULT 99")

                    // Post-ADD file with explicit NULLs and explicit non-default values
                    statement.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(4, {'a': 40, 'nested': {'x': 400, 'v': NULL}, 'b': NULL}, " +
                            "[{'a': 4, 'b': NULL}], MAP {'k4': {'a': 400, 'b': NULL}}), " +
                            "(5, {'a': 50, 'nested': {'x': 500, 'v': 'explicit'}, 'b': 55}, " +
                            "[{'a': 5, 'b': 555}], MAP {'k5': {'a': 500, 'b': 5555}})")
                }
            }
            assertFileCount(table, 2)

            val trinoQuery = """
                SELECT
                    id,
                    s IS NULL,
                    s.a,
                    s.b,
                    s.nested IS NULL,
                    s.nested.x,
                    s.nested.v,
                    arr IS NULL,
                    cardinality(arr),
                    CASE WHEN cardinality(arr) >= 1 THEN arr[1].a END,
                    CASE WHEN cardinality(arr) >= 1 THEN arr[1].b END,
                    CASE WHEN cardinality(arr) >= 2 THEN arr[2] IS NULL END,
                    CASE WHEN cardinality(arr) >= 3 THEN arr[3].b END,
                    m IS NULL,
                    element_at(m, 'k1').b,
                    CASE WHEN m IS NOT NULL AND element_at(m, 'k2') IS NULL AND contains(map_keys(m), 'k2') THEN true ELSE false END,
                    element_at(m, 'k4').b,
                    element_at(m, 'k5').b
                FROM $table
                ORDER BY id
            """.trimIndent()
            val duckdbQuery = """
                SELECT
                    id,
                    s IS NULL,
                    s.a,
                    s.b,
                    s.nested IS NULL,
                    s.nested.x,
                    s.nested.v,
                    arr IS NULL,
                    CAST(len(arr) AS BIGINT),
                    CASE WHEN len(arr) >= 1 THEN arr[1].a END,
                    CASE WHEN len(arr) >= 1 THEN arr[1].b END,
                    CASE WHEN len(arr) >= 2 THEN arr[2] IS NULL END,
                    CASE WHEN len(arr) >= 3 THEN arr[3].b END,
                    m IS NULL,
                    m['k1'].b,
                    CASE WHEN m IS NOT NULL AND list_contains(map_keys(m), 'k2') AND m['k2'] IS NULL THEN true ELSE false END,
                    m['k4'].b,
                    m['k5'].b
                FROM ducklake_db.$table
                ORDER BY id
            """.trimIndent()

            val expected = listOf(
                    listOf<Any?>(1, false, 10, 42, false, 20, "nested_def", false, 3L, 1, 88, true, 88, false, 99, true, null, null),
                    listOf<Any?>(2, true, null, null, true, null, null, true, null, null, null, null, null, true, null, false, null, null),
                    listOf<Any?>(3, false, null, 42, true, null, null, false, 0L, null, null, null, null, false, null, false, null, null),
                    listOf<Any?>(4, false, 40, null, false, 400, null, false, 1L, 4, null, null, null, false, null, false, null, null),
                    listOf<Any?>(5, false, 50, 55, false, 500, "explicit", false, 1L, 5, 555, null, null, false, null, false, null, 5555))

            assertThat(computeActual(trinoQuery).materializedRows.map { it.fields })
                    .`as`("Trino read before rewrite must project nested initial defaults and preserve NULL parents")
                    .isEqualTo(expected)
            assertThat(duckdbRows(duckdbQuery))
                    .`as`("DuckDB read before rewrite")
                    .isEqualTo(expected)

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tableName')")
            assertFileCount(table, 1)

            assertThat(computeActual(trinoQuery).materializedRows.map { it.fields })
                    .`as`("Trino read after rewrite must preserve nested initial defaults, explicit NULLs, and NULL parents")
                    .isEqualTo(expected)
            assertThat(duckdbRows(duckdbQuery))
                    .`as`("DuckDB read after rewrite must match Trino")
                    .isEqualTo(expected)

            val historical = computeActual("SELECT id, s.a, s.nested.x FROM $table FOR VERSION AS OF $preAddSnapshot ORDER BY id")
                    .materializedRows.map { it.fields }
            assertThat(historical).containsExactly(
                    listOf<Any?>(1, 10, 20),
                    listOf<Any?>(2, null, null),
                    listOf<Any?>(3, null, null))
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun ordinaryRewritePreservesParentNullabilityAndDefaultsWhenAllStructTargetChildrenAbsent() {
        val tableName = "rewrite_all_children_absent_default"
        val table = "test_schema.$tableName"
        try {
            var preEvolutionSnapshot = 0L
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (" +
                            "id INT, " +
                            "s STRUCT(a INT), " +
                            "outer_s STRUCT(k INT, inner_s STRUCT(a INT)), " +
                            "arr STRUCT(a INT)[], " +
                            "m MAP(VARCHAR, STRUCT(a INT)))")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(1, {'a': 10}, {'k': 100, 'inner_s': {'a': 11}}, [{'a': 1}, NULL, {'a': NULL}], " +
                            "MAP {'k1': {'a': 1}, 'k2': NULL, 'k3': {'a': NULL}}), " +
                            "(2, NULL, NULL, NULL, NULL), " +
                            "(3, {'a': NULL}, {'k': 300, 'inner_s': NULL}, [], MAP {})")
                    preEvolutionSnapshot = currentSnapshotId()

                    // Add defaulted child then drop the only pre-existing child on every struct:
                    // all target children are physically absent in file 1, while parent groups remain.
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN s.b INTEGER DEFAULT 42")
                    statement.execute("ALTER TABLE ducklake_db.$table DROP COLUMN s.a")
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN outer_s.inner_s.b INTEGER DEFAULT 52")
                    statement.execute("ALTER TABLE ducklake_db.$table DROP COLUMN outer_s.inner_s.a")
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN arr.element.b INTEGER DEFAULT 88")
                    statement.execute("ALTER TABLE ducklake_db.$table DROP COLUMN arr.element.a")
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN m.value.b INTEGER DEFAULT 99")
                    statement.execute("ALTER TABLE ducklake_db.$table DROP COLUMN m.value.a")

                    // Post-evolution file with explicit NULL child, explicit non-default child, and SQL NULL parent.
                    statement.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(4, {'b': NULL}, {'k': 400, 'inner_s': {'b': NULL}}, [{'b': NULL}], MAP {'k4': {'b': NULL}}), " +
                            "(5, {'b': 55}, {'k': 500, 'inner_s': {'b': 555}}, [{'b': 888}], MAP {'k5': {'b': 999}}), " +
                            "(6, NULL, {'k': 600, 'inner_s': NULL}, NULL, NULL)")
                }
            }
            assertFileCount(table, 2)

            val trinoQuery = """
                SELECT
                    id,
                    s IS NULL,
                    s.b,
                    outer_s IS NULL,
                    outer_s.k,
                    outer_s.inner_s IS NULL,
                    outer_s.inner_s.b,
                    arr IS NULL,
                    cardinality(arr),
                    CASE WHEN cardinality(arr) >= 1 THEN arr[1] IS NULL END,
                    CASE WHEN cardinality(arr) >= 1 THEN arr[1].b END,
                    CASE WHEN cardinality(arr) >= 2 THEN arr[2] IS NULL END,
                    CASE WHEN cardinality(arr) >= 3 THEN arr[3] IS NULL END,
                    CASE WHEN cardinality(arr) >= 3 THEN arr[3].b END,
                    m IS NULL,
                    CASE WHEN m IS NOT NULL AND contains(map_keys(m), 'k1') THEN element_at(m, 'k1') IS NULL END,
                    element_at(m, 'k1').b,
                    CASE WHEN m IS NOT NULL AND contains(map_keys(m), 'k2') THEN element_at(m, 'k2') IS NULL END,
                    CASE WHEN m IS NOT NULL AND contains(map_keys(m), 'k3') THEN element_at(m, 'k3') IS NULL END,
                    element_at(m, 'k3').b,
                    element_at(m, 'k4').b,
                    element_at(m, 'k5').b
                FROM $table
                ORDER BY id
            """.trimIndent()
            val duckdbQuery = """
                SELECT
                    id,
                    s IS NULL,
                    s.b,
                    outer_s IS NULL,
                    outer_s.k,
                    outer_s.inner_s IS NULL,
                    outer_s.inner_s.b,
                    arr IS NULL,
                    CAST(len(arr) AS BIGINT),
                    CASE WHEN len(arr) >= 1 THEN arr[1] IS NULL END,
                    CASE WHEN len(arr) >= 1 THEN arr[1].b END,
                    CASE WHEN len(arr) >= 2 THEN arr[2] IS NULL END,
                    CASE WHEN len(arr) >= 3 THEN arr[3] IS NULL END,
                    CASE WHEN len(arr) >= 3 THEN arr[3].b END,
                    m IS NULL,
                    CASE WHEN m IS NOT NULL AND list_contains(map_keys(m), 'k1') THEN m['k1'] IS NULL END,
                    m['k1'].b,
                    CASE WHEN m IS NOT NULL AND list_contains(map_keys(m), 'k2') THEN m['k2'] IS NULL END,
                    CASE WHEN m IS NOT NULL AND list_contains(map_keys(m), 'k3') THEN m['k3'] IS NULL END,
                    m['k3'].b,
                    m['k4'].b,
                    m['k5'].b
                FROM ducklake_db.$table
                ORDER BY id
            """.trimIndent()

            val expected = listOf(
                    listOf<Any?>(1, false, 42, false, 100, false, 52, false, 3L, false, 88, true, false, 88, false, false, 99, true, false, 99, null, null),
                    listOf<Any?>(2, true, null, true, null, true, null, true, null, null, null, null, null, null, true, null, null, null, null, null, null, null),
                    listOf<Any?>(3, false, 42, false, 300, true, null, false, 0L, null, null, null, null, null, false, null, null, null, null, null, null, null),
                    listOf<Any?>(4, false, null, false, 400, false, null, false, 1L, false, null, null, null, null, false, null, null, null, null, null, null, null),
                    listOf<Any?>(5, false, 55, false, 500, false, 555, false, 1L, false, 888, null, null, null, false, null, null, null, null, null, null, 999),
                    listOf<Any?>(6, true, null, false, 600, true, null, true, null, null, null, null, null, null, true, null, null, null, null, null, null, null))

            assertThat(computeActual(trinoQuery).materializedRows.map { it.fields })
                    .`as`("Trino read before rewrite must preserve parent nullability and project defaults when all children are absent")
                    .isEqualTo(expected)
            assertThat(duckdbRows(duckdbQuery))
                    .`as`("DuckDB read before rewrite")
                    .isEqualTo(expected)

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tableName')")
            assertFileCount(table, 1)

            assertThat(computeActual(trinoQuery).materializedRows.map { it.fields })
                    .`as`("Trino read after rewrite must preserve parent nullability and defaults when all children were absent")
                    .isEqualTo(expected)
            assertThat(duckdbRows(duckdbQuery))
                    .`as`("DuckDB read after rewrite must match Trino")
                    .isEqualTo(expected)

            val historical = computeActual("SELECT id, s IS NULL, s.a, outer_s.inner_s.a FROM $table " +
                    "FOR VERSION AS OF $preEvolutionSnapshot ORDER BY id").materializedRows.map { it.fields }
            assertThat(historical).containsExactly(
                    listOf<Any?>(1, false, 10, 11),
                    listOf<Any?>(2, true, null, null),
                    listOf<Any?>(3, false, null, null))
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun ordinaryRewriteOnMappedFileDropAndReaddNestedDefaultDoesNotResurrectOldBytes() {
        val tableName = "rewrite_mapped_drop_readd_default"
        val table = "test_schema.$tableName"
        val externalDir = getIsolatedCatalog().dataDir.parent.resolve("rewrite_mapped_drop_readd")
        java.nio.file.Files.createDirectories(externalDir)
        val parquetPath = externalDir.resolve("mapped_struct_source.parquet").toAbsolutePath()
        try {
            var preDropSnapshot = 0L
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    // External Parquet file without Parquet field IDs; registered via add_files so
                    // DuckLake tracks field identity via an authoritative ducklake_name_mapping.
                    statement.execute(
                            "COPY (" +
                                    "SELECT 1 AS id, {'x': 100} AS s, {'x': 101, 'keep': 'k1'} AS s2 " +
                                    "UNION ALL " +
                                    "SELECT 2 AS id, NULL::STRUCT(x INT) AS s, NULL::STRUCT(x INT, keep VARCHAR) AS s2 " +
                                    "UNION ALL " +
                                    "SELECT 3 AS id, {'x': NULL::INT} AS s, {'x': NULL::INT, 'keep': 'k3'} AS s2" +
                                    ") TO '$parquetPath' (FORMAT PARQUET)")
                    statement.execute("CREATE TABLE ducklake_db.$table (" +
                            "id INT, s STRUCT(x INT), s2 STRUCT(x INT, keep VARCHAR))")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                }
            }
            computeActual("CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', table_name => '$tableName', files => ARRAY['$parquetPath'])")
            preDropSnapshot = currentSnapshotId()

            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    // Drop and re-add s.x with a new column_id and DEFAULT 42 (leaving all target
                    // children of s absent in the mapped file), and drop/re-add s2.x DEFAULT 77
                    // alongside surviving mapped sibling s2.keep.
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN s.tmp INT")
                    statement.execute("ALTER TABLE ducklake_db.$table DROP COLUMN s.x")
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN s.x INTEGER DEFAULT 42")
                    statement.execute("ALTER TABLE ducklake_db.$table DROP COLUMN s.tmp")

                    statement.execute("ALTER TABLE ducklake_db.$table DROP COLUMN s2.x")
                    statement.execute("ALTER TABLE ducklake_db.$table ADD COLUMN s2.x INTEGER DEFAULT 77")

                    // Post-evolution file with explicit NULLs, explicit values, and SQL NULL parents.
                    statement.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(4, {'x': NULL}, {'keep': 'k4', 'x': NULL}), " +
                            "(5, {'x': 555}, {'keep': 'k5', 'x': 777}), " +
                            "(6, NULL, NULL)")
                }
            }
            assertFileCount(table, 2)

            val query = "SELECT id, s IS NULL, s.x, s2 IS NULL, s2.keep, s2.x FROM $table ORDER BY id"
            val duckdbQuery = "SELECT id, s IS NULL, s.x, s2 IS NULL, s2.keep, s2.x FROM ducklake_db.$table ORDER BY id"
            val expected = listOf(
                    listOf<Any?>(1, false, 42, false, "k1", 77),
                    listOf<Any?>(2, true, null, true, null, null),
                    listOf<Any?>(3, false, 42, false, "k3", 77),
                    listOf<Any?>(4, false, null, false, "k4", null),
                    listOf<Any?>(5, false, 555, false, "k5", 777),
                    listOf<Any?>(6, true, null, true, null, null))

            assertThat(computeActual(query).materializedRows.map { it.fields })
                    .`as`("Trino read before rewrite must treat name-map miss as absent and project defaults")
                    .isEqualTo(expected)
            assertThat(duckdbRows(duckdbQuery))
                    .`as`("DuckDB read before rewrite")
                    .isEqualTo(expected)

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tableName')")
            assertFileCount(table, 1)

            assertThat(computeActual(query).materializedRows.map { it.fields })
                    .`as`("Trino read after rewrite must not resurrect dropped s.x/s2.x bytes")
                    .isEqualTo(expected)
            assertThat(duckdbRows(duckdbQuery))
                    .`as`("DuckDB read after rewrite must match Trino")
                    .isEqualTo(expected)

            val historical = computeActual("SELECT id, s IS NULL, s.x, s2.x FROM $table " +
                    "FOR VERSION AS OF $preDropSnapshot ORDER BY id").materializedRows.map { it.fields }
            assertThat(historical).containsExactly(
                    listOf<Any?>(1, false, 100, 101),
                    listOf<Any?>(2, true, null, null),
                    listOf<Any?>(3, false, null, null))
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun partialRewriteRefusesDroppedColumnsAndNestedFieldsWhileControlsSucceed() {
        val topDropName = "rv06_top_drop"
        val topDropTable = "test_schema.$topDropName"
        val nestedDropName = "rv06_nested_drop"
        val nestedDropTable = "test_schema.$nestedDropName"
        val postDropControlName = "rv06_post_drop_control"
        val postDropControlTable = "test_schema.$postDropControlName"
        val addDefaultPartialName = "rv07_add_default_partial_refused"
        val addDefaultPartialTable = "test_schema.$addDefaultPartialName"
        try {
            var topPreDropSnap = 0L
            var nestedPreDropSnap = 0L
            var controlPreDropSnap = 0L
            var controlPostDropFirstSnap = 0L
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    // Subcase A: top-level dropped column
                    statement.execute("CREATE TABLE ducklake_db.$topDropTable (id INT, legacy VARCHAR)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$topDropName')")
                    statement.execute("INSERT INTO ducklake_db.$topDropTable VALUES (1, 'keep_hist_1')")
                    statement.execute("INSERT INTO ducklake_db.$topDropTable VALUES (2, 'keep_hist_2')")
                    topPreDropSnap = currentSnapshotId()
                    statement.execute("ALTER TABLE ducklake_db.$topDropTable DROP COLUMN legacy")

                    // Subcase B: nested dropped struct field
                    statement.execute("CREATE TABLE ducklake_db.$nestedDropTable (id INT, s STRUCT(a INT, legacy_field VARCHAR))")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$nestedDropName')")
                    statement.execute("INSERT INTO ducklake_db.$nestedDropTable VALUES (1, {'a': 10, 'legacy_field': 'nested_1'})")
                    statement.execute("INSERT INTO ducklake_db.$nestedDropTable VALUES (2, {'a': 20, 'legacy_field': 'nested_2'})")
                    nestedPreDropSnap = currentSnapshotId()
                    statement.execute("ALTER TABLE ducklake_db.$nestedDropTable DROP COLUMN s.legacy_field")

                    // Subcase C: valid partial control — partition p=1 has 1 pre-drop file (untouched),
                    // partition p=2 has 2 post-drop files (safe to partial-rewrite).
                    statement.execute("CREATE TABLE ducklake_db.$postDropControlTable (p INT, id INT, legacy VARCHAR)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$postDropControlName')")
                    statement.execute("ALTER TABLE ducklake_db.$postDropControlTable SET PARTITIONED BY (p)")
                    statement.execute("INSERT INTO ducklake_db.$postDropControlTable VALUES (1, 100, 'still_preserved')")
                    controlPreDropSnap = currentSnapshotId()
                    statement.execute("ALTER TABLE ducklake_db.$postDropControlTable DROP COLUMN legacy")
                    statement.execute("INSERT INTO ducklake_db.$postDropControlTable VALUES (2, 200)")
                    controlPostDropFirstSnap = currentSnapshotId()
                    statement.execute("INSERT INTO ducklake_db.$postDropControlTable VALUES (2, 201)")

                    // Subcase D: partial rewrite across ADD COLUMN DEFAULT must refuse; ordinary succeeds
                    statement.execute("CREATE TABLE ducklake_db.$addDefaultPartialTable (id INT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$addDefaultPartialName')")
                    statement.execute("INSERT INTO ducklake_db.$addDefaultPartialTable VALUES (1)")
                    statement.execute("ALTER TABLE ducklake_db.$addDefaultPartialTable ADD COLUMN b INT DEFAULT 42")
                    statement.execute("INSERT INTO ducklake_db.$addDefaultPartialTable VALUES (2, NULL)")
                }
            }
            assertFileCount(topDropTable, 2)
            assertFileCount(nestedDropTable, 2)
            assertFileCount(postDropControlTable, 3)
            assertFileCount(addDefaultPartialTable, 2)

            // Subcase A: partial rewrite refused; historical dropped column preserved; ordinary rewrite succeeds
            assertThatThrownBy {
                computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', " +
                        "table_name => '$topDropName', reclaim_sources_immediately => true)")
            }.isInstanceOf(QueryFailedException::class.java)
            assertFileCount(topDropTable, 2)
            assertThat(computeActual("SELECT id, legacy FROM $topDropTable FOR VERSION AS OF $topPreDropSnap ORDER BY id")
                    .materializedRows.map { it.fields })
                    .containsExactly(listOf(1, "keep_hist_1"), listOf(2, "keep_hist_2"))

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$topDropName')")
            assertFileCount(topDropTable, 1)
            assertThat(computeActual("SELECT id FROM $topDropTable ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(listOf(1), listOf(2))
            assertThat(computeActual("SELECT id, legacy FROM $topDropTable FOR VERSION AS OF $topPreDropSnap ORDER BY id")
                    .materializedRows.map { it.fields })
                    .containsExactly(listOf(1, "keep_hist_1"), listOf(2, "keep_hist_2"))
            assertThat(duckdbRows("SELECT id, legacy FROM ducklake_db.$topDropTable AT (VERSION => $topPreDropSnap) ORDER BY id"))
                    .containsExactly(listOf(1, "keep_hist_1"), listOf(2, "keep_hist_2"))

            // Subcase B: partial rewrite refused on dropped nested field; ordinary rewrite preserves time travel
            assertThatThrownBy {
                computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', " +
                        "table_name => '$nestedDropName', reclaim_sources_immediately => true)")
            }.isInstanceOf(QueryFailedException::class.java)
            assertFileCount(nestedDropTable, 2)
            assertThat(computeActual("SELECT id, s.a, s.legacy_field FROM $nestedDropTable " +
                    "FOR VERSION AS OF $nestedPreDropSnap ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(listOf(1, 10, "nested_1"), listOf(2, 20, "nested_2"))

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$nestedDropName')")
            assertFileCount(nestedDropTable, 1)
            assertThat(computeActual("SELECT id, s.a FROM $nestedDropTable ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(listOf(1, 10), listOf(2, 20))
            assertThat(computeActual("SELECT id, s.a, s.legacy_field FROM $nestedDropTable " +
                    "FOR VERSION AS OF $nestedPreDropSnap ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(listOf(1, 10, "nested_1"), listOf(2, 20, "nested_2"))
            assertThat(duckdbRows("SELECT id, s.a, s.legacy_field FROM ducklake_db.$nestedDropTable " +
                    "AT (VERSION => $nestedPreDropSnap) ORDER BY id"))
                    .containsExactly(listOf(1, 10, "nested_1"), listOf(2, 20, "nested_2"))

            // Subcase C: valid partial control compacts only post-drop partition p=2 while leaving p=1 intact
            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', " +
                    "table_name => '$postDropControlName', reclaim_sources_immediately => true)")
            assertFileCount(postDropControlTable, 2)
            assertThat(computeActual("SELECT p, id, legacy FROM $postDropControlTable " +
                    "FOR VERSION AS OF $controlPreDropSnap ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(listOf(1, 100, "still_preserved"))
            assertThat(computeActual("SELECT p, id FROM $postDropControlTable " +
                    "FOR VERSION AS OF $controlPostDropFirstSnap ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(listOf(1, 100), listOf(2, 200))
            assertThat(computeActual("SELECT p, id FROM $postDropControlTable ORDER BY id")
                    .materializedRows.map { it.fields })
                    .containsExactly(listOf(1, 100), listOf(2, 200), listOf(2, 201))
            assertThat(duckdbRows("SELECT p, id FROM ducklake_db.$postDropControlTable ORDER BY id"))
                    .containsExactly(listOf(1, 100), listOf(2, 200), listOf(2, 201))

            // Subcase D: partial rewrite refused across ADD COLUMN DEFAULT; ordinary rewrite succeeds with default
            assertThatThrownBy {
                computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', " +
                        "table_name => '$addDefaultPartialName', reclaim_sources_immediately => true)")
            }.isInstanceOf(QueryFailedException::class.java)
            assertFileCount(addDefaultPartialTable, 2)
            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$addDefaultPartialName')")
            assertFileCount(addDefaultPartialTable, 1)
            assertThat(computeActual("SELECT id, b FROM $addDefaultPartialTable ORDER BY id").materializedRows.map { it.fields })
                    .containsExactly(listOf<Any?>(1, 42), listOf<Any?>(2, null))
            assertThat(duckdbRows("SELECT id, b FROM ducklake_db.$addDefaultPartialTable ORDER BY id"))
                    .containsExactly(listOf<Any?>(1, 42), listOf<Any?>(2, null))
        }
        finally {
            tryDropTable(topDropTable)
            tryDropTable(nestedDropTable)
            tryDropTable(postDropControlTable)
            tryDropTable(addDefaultPartialTable)
        }
    }

    private fun currentSnapshotId(): Long {
        val isolated = getIsolatedCatalog()
        val config = DucklakeConfig()
                .setCatalogDatabaseUrl(isolated.jdbcUrl)
                .setCatalogDatabaseUser(isolated.user)
                .setCatalogDatabasePassword(isolated.password)
                .setDataPath(isolated.dataDir.toAbsolutePath().toString())
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { return it.currentSnapshotId }
    }

    private fun assertFileCount(table: String, expected: Long) {
        val unqualified = table.substringAfter('.')
        assertThat(computeScalar("SELECT count(*) FROM \"$unqualified\$files\"")).isEqualTo(expected)
    }

    private fun duckdbRows(sql: String): List<List<Any?>> {
        createDuckdbConnection().use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery(sql).use { rs ->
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
}
