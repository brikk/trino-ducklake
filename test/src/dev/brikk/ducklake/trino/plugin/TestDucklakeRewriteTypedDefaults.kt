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
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode

/**
 * Cross-engine regressions for Format 1.0 typed `initial_default` decoding (UUID, BLOB, TIME)
 * across top-level and nested columns during `rewrite_data_files`.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeRewriteTypedDefaults : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "rewrite-typed-defaults"

    @Test
    fun ordinaryRewritePreservesTopLevelAndNestedUuidBlobAndTimeInitialDefaults() {
        val tableName = "rewrite_uuid_blob_time_defaults"
        val table = "test_schema.$tableName"
        try {
            var preAddSnapshot = 0L
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (id INT, s STRUCT(a INT))")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (1, {'a': 10}), (2, NULL)")
                    preAddSnapshot = currentSnapshotId()

                    statement.execute("ALTER TABLE ducklake_db.$table " +
                            "ADD COLUMN u UUID DEFAULT UUID '550e8400-e29b-41d4-a716-446655440000'")
                    statement.execute("ALTER TABLE ducklake_db.$table " +
                            "ADD COLUMN b BLOB DEFAULT '\\x00\\x5C\\xFF'::BLOB")
                    statement.execute("ALTER TABLE ducklake_db.$table " +
                            "ADD COLUMN t TIME DEFAULT TIME '12:34:56.123456'")
                    statement.execute("ALTER TABLE ducklake_db.$table " +
                            "ADD COLUMN s.u UUID DEFAULT UUID '12345678-1234-5678-9abc-def012345678'")
                    statement.execute("ALTER TABLE ducklake_db.$table " +
                            "ADD COLUMN s.b BLOB DEFAULT '\\x01AB\\xFE'::BLOB")
                    statement.execute("ALTER TABLE ducklake_db.$table " +
                            "ADD COLUMN s.t TIME DEFAULT TIME '07:08:09.654321'")

                    statement.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(3, {'a': 30, 'u': NULL, 'b': NULL, 't': NULL}, NULL, NULL, NULL), " +
                            "(4, {'a': 40, 'u': UUID 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee', 'b': '\\xDE\\xAD'::BLOB, " +
                            "'t': TIME '23:59:59.000001'}, UUID '00000000-1111-2222-3333-444444444444', " +
                            "'\\xCA\\xFE'::BLOB, TIME '00:00:01.000002')")
                }
            }
            assertFileCount(table, 2)

            val trinoQuery = """
                SELECT
                    id,
                    CAST(u AS VARCHAR),
                    to_hex(b),
                    CAST(t AS VARCHAR),
                    s IS NULL,
                    s.a,
                    CAST(s.u AS VARCHAR),
                    to_hex(s.b),
                    CAST(s.t AS VARCHAR)
                FROM $table
                ORDER BY id
            """.trimIndent()
            val duckdbQuery = """
                SELECT
                    id,
                    CAST(u AS VARCHAR),
                    hex(b),
                    CAST(t AS VARCHAR),
                    s IS NULL,
                    s.a,
                    CAST(s.u AS VARCHAR),
                    hex(s.b),
                    CAST(s.t AS VARCHAR)
                FROM ducklake_db.$table
                ORDER BY id
            """.trimIndent()
            val expected = listOf(
                    listOf<Any?>(
                            1,
                            "550e8400-e29b-41d4-a716-446655440000",
                            "005CFF",
                            "12:34:56.123456",
                            false,
                            10,
                            "12345678-1234-5678-9abc-def012345678",
                            "014142FE",
                            "07:08:09.654321"),
                    listOf<Any?>(
                            2,
                            "550e8400-e29b-41d4-a716-446655440000",
                            "005CFF",
                            "12:34:56.123456",
                            true,
                            null,
                            null,
                            null,
                            null),
                    listOf<Any?>(3, null, null, null, false, 30, null, null, null),
                    listOf<Any?>(
                            4,
                            "00000000-1111-2222-3333-444444444444",
                            "CAFE",
                            "00:00:01.000002",
                            false,
                            40,
                            "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                            "DEAD",
                            "23:59:59.000001"))

            assertThat(computeActual(trinoQuery).materializedRows.map { it.fields })
                    .`as`("Trino read before rewrite must decode top-level and nested UUID/BLOB/TIME initial defaults")
                    .isEqualTo(expected)
            assertThat(duckdbRows(duckdbQuery))
                    .`as`("DuckDB read before rewrite")
                    .isEqualTo(expected)

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tableName')")
            assertFileCount(table, 1)

            assertThat(computeActual(trinoQuery).materializedRows.map { it.fields })
                    .`as`("Trino read after rewrite must preserve top-level and nested UUID/BLOB/TIME initial defaults")
                    .isEqualTo(expected)
            assertThat(duckdbRows(duckdbQuery))
                    .`as`("DuckDB read after rewrite must match Trino")
                    .isEqualTo(expected)

            val historical = computeActual("SELECT id, s IS NULL, s.a FROM $table " +
                    "FOR VERSION AS OF $preAddSnapshot ORDER BY id").materializedRows.map { it.fields }
            assertThat(historical).containsExactly(
                    listOf<Any?>(1, false, 10),
                    listOf<Any?>(2, true, null))
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun mixedEraInlinedRowsProjectNestedAndTopLevelUuidBlobAndTimeDefaultsAndExplicitValues() {
        val tableName = "inlined_mixed_era_uuid_blob_time"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (id INT, s STRUCT(a INT))")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (1, {'a': 10}), (2, NULL)")
                }
            }
            assertRowsStayedInlined(tableName, 2L)

            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("ALTER TABLE ducklake_db.$table " +
                            "ADD COLUMN t TIME DEFAULT TIME '12:34:56.123456'")
                    statement.execute("ALTER TABLE ducklake_db.$table " +
                            "ADD COLUMN s.u UUID DEFAULT UUID '12345678-1234-5678-9abc-def012345678'")
                    statement.execute("ALTER TABLE ducklake_db.$table " +
                            "ADD COLUMN s.b BLOB DEFAULT '\\x01AB\\xFE'::BLOB")
                    statement.execute("ALTER TABLE ducklake_db.$table " +
                            "ADD COLUMN s.t TIME DEFAULT TIME '07:08:09.654321'")

                    // Newer inlined rows with explicit NULLs and explicit non-NULL TIME/UUID/BLOB values.
                    // Top-level t uses millisecond precision because catalog 0.19.0 legacy readInlinedData
                    // materializes PG TIME via java.sql.Time; nested s.t retains full microsecond text.
                    statement.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(3, {'a': 30, 'u': NULL, 'b': NULL, 't': NULL}, NULL), " +
                            "(4, {'a': 40, 'u': UUID 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee', 'b': '\\xDE\\xAD'::BLOB, " +
                            "'t': TIME '23:59:59.000001'}, TIME '00:00:01.123000')")
                }
            }
            assertRowsStayedInlined(tableName, 4L)

            val trinoQuery = """
                SELECT
                    id,
                    CAST(t AS VARCHAR),
                    s IS NULL,
                    s.a,
                    CAST(s.u AS VARCHAR),
                    to_hex(s.b),
                    CAST(s.t AS VARCHAR)
                FROM $table
                ORDER BY id
            """.trimIndent()
            val duckdbQuery = """
                SELECT
                    id,
                    strftime(DATE '2000-01-01' + t, '%H:%M:%S.%f'),
                    s IS NULL,
                    s.a,
                    CAST(s.u AS VARCHAR),
                    hex(s.b),
                    strftime(DATE '2000-01-01' + s.t, '%H:%M:%S.%f')
                FROM ducklake_db.$table
                ORDER BY id
            """.trimIndent()
            val expected = listOf(
                    listOf<Any?>(
                            1,
                            "12:34:56.123456",
                            false,
                            10,
                            "12345678-1234-5678-9abc-def012345678",
                            "014142FE",
                            "07:08:09.654321"),
                    listOf<Any?>(2, "12:34:56.123456", true, null, null, null, null),
                    listOf<Any?>(3, null, false, 30, null, null, null),
                    listOf<Any?>(
                            4,
                            "00:00:01.123000",
                            false,
                            40,
                            "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                            "DEAD",
                            "23:59:59.000001"))

            assertThat(computeActual(trinoQuery).materializedRows.map { it.fields })
                    .`as`("Trino mixed-era inlined read must decode defaults on older rows and explicit TIME/NULLs on newer rows")
                    .isEqualTo(expected)
            assertThat(duckdbRows(duckdbQuery))
                    .`as`("DuckDB mixed-era inlined read must match Trino")
                    .isEqualTo(expected)
        }
        finally {
            tryDropTable(table)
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
