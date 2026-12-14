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
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.sql.DriverManager

/**
 * PostgreSQL format-1.0 verification of RV-G08: ordinary inline reads, CDC (`table_insertions`,
 * `table_deletions`), and `flush_inlined_data` consume catalog-decoded values — handling typed
 * `CAST(...)` strings, lossless TIME/TIMETZ/timestamps, binary blobs, nested text, NULL/empty,
 * initial defaults, nested schema evolution, and fail-loud malformed payloads.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeDecodedInlinedReadsCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "decoded-inline-reads"

    private fun latestSnapshot(): Long {
        val catalog = getIsolatedCatalog()
        DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { conn ->
            return CatalogQueries.latestSnapshotId(CatalogTestSupport.dsl(conn))
        }
    }

    private fun activeInlinedTableName(bareTable: String): String {
        val catalog = getIsolatedCatalog()
        DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { conn ->
            conn.prepareStatement(
                """
                SELECT i.table_name
                FROM ducklake_inlined_data_tables i
                JOIN ducklake_table t ON t.table_id = i.table_id
                WHERE t.table_name = ? AND t.end_snapshot IS NULL
                ORDER BY i.schema_version ASC
                LIMIT 1
                """.trimIndent(),
            ).use { ps ->
                ps.setString(1, bareTable)
                ps.executeQuery().use { rs ->
                    check(rs.next()) { "No inlined table registered for $bareTable" }
                    return rs.getString(1)
                }
            }
        }
    }

    @Test
    fun postgresDecodedReadsCdcAndFlushPreserveTypedCastAndCrossEngineValues() {
        val bare = "dec_pg_vals"
        val table = "test_schema.$bare"
        val bareTz = "dec_pg_timetz"
        val tableTz = "test_schema.$bareTz"
        try {
            val sBefore: Long
            val sDelete: Long
            val sTzBefore: Long
            val sTzEnd: Long
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute(
                        """
                        CREATE TABLE ducklake_db.$table (
                            id INT,
                            v_str VARCHAR,
                            v_blob BLOB,
                            v_time TIME,
                            v_ts TIMESTAMP,
                            v_tstz TIMESTAMPTZ,
                            v_dec DECIMAL(10, 2),
                            v_uuid UUID,
                            v_list_blob BLOB[],
                            v_map MAP(VARCHAR, VARCHAR),
                            v_struct STRUCT(
                                "back\slash" VARCHAR,
                                "q'uote" VARCHAR,
                                null_lit VARCHAR,
                                empty_str VARCHAR,
                                b BLOB,
                                t TIME,
                                ts TIMESTAMP,
                                tstz TIMESTAMPTZ,
                                d DATE,
                                dec DECIMAL(10, 2),
                                u UUID
                            )
                        )
                        """.trimIndent(),
                    )
                    st.execute(
                        "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                            "schema => 'test_schema', table_name => '$bare')",
                    )
                }
                sBefore = latestSnapshot()
                conn.prepareStatement(
                    """
                    INSERT INTO ducklake_db.$table VALUES (
                        1,
                        ?,
                        '\x00\x5C\x27\x22\xFF'::BLOB,
                        TIME '12:34:56.123456',
                        TIMESTAMP '2024-06-15 10:30:45.123456',
                        TIMESTAMPTZ '2024-06-15 10:30:45.123456+02:00',
                        DECIMAL '12345.67',
                        UUID '550e8400-e29b-41d4-a716-446655440000',
                        ['\x00\x5C\xFF'::BLOB, ''::BLOB, NULL],
                        MAP {'k1': 'it''s', 'k2': 'C:\docs', 'k3': ''},
                        struct_pack(
                            "back\slash" := ?,
                            "q'uote" := ?,
                            null_lit := 'NULL',
                            empty_str := '',
                            b := '\x00\x5C\xDE\xAD'::BLOB,
                            t := TIME '23:59:59.000001',
                            ts := TIMESTAMP '2024-06-15 10:30:45.123456',
                            tstz := TIMESTAMPTZ '2024-06-15 10:30:45.123456+02:00',
                            d := DATE '2024-06-15',
                            dec := DECIMAL '123.45',
                            u := UUID 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'
                        )
                    )
                    """.trimIndent(),
                ).use { ps ->
                    ps.setString(1, "C:\\docs 'it''s'")
                    ps.setString(2, "C:\\docs")
                    ps.setString(3, "it's")
                    ps.executeUpdate()
                }
                conn.createStatement().use { st ->
                    st.execute(
                        """
                        INSERT INTO ducklake_db.$table VALUES
                            (2, '', ''::BLOB, NULL, NULL, NULL, NULL, NULL, [], MAP {}, NULL),
                            (3, 'to-delete', '\x01'::BLOB, TIME '00:00:00.000001', NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                            (4, 'cast-row', '\xAA'::BLOB, TIME '01:02:03.000004', NULL, NULL, NULL, NULL, NULL, NULL, NULL)
                        """.trimIndent(),
                    )
                    st.execute("DELETE FROM ducklake_db.$table WHERE id = 3")
                }
                sDelete = latestSnapshot()

                conn.createStatement().use { st ->
                    st.execute("CREATE TABLE ducklake_db.$tableTz (id INT, tz TIMETZ, s STRUCT(tz TIMETZ))")
                    st.execute(
                        "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                            "schema => 'test_schema', table_name => '$bareTz')",
                    )
                    sTzBefore = latestSnapshot()
                    st.execute(
                        """
                        INSERT INTO ducklake_db.$tableTz VALUES
                            (1, TIMETZ '12:34:56.123456+02:30', {'tz': TIMETZ '01:02:03.456789+05:30'}),
                            (2, NULL, NULL)
                        """.trimIndent(),
                    )
                    sTzEnd = latestSnapshot()
                }
            }

            // Rewrite row 4's nested VARCHAR cells in PostgreSQL with backend-sensitive typed CAST(...)
            // strings that raw DucklakeInlinedValueConverter.NestedTextParser cannot decode.
            val inlinedTable = activeInlinedTableName(bare)
            val inlinedTzTable = activeInlinedTableName(bareTz)
            val catalog = getIsolatedCatalog()
            DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { pg ->
                pg.prepareStatement(
                    """
                    UPDATE "$inlinedTable"
                    SET v_list_blob = ?, v_map = ?, v_struct = ?
                    WHERE id = 4
                    """.trimIndent(),
                ).use { ps ->
                    ps.setString(1, "[CAST('\\xDE\\xAD' AS BLOB), NULL]")
                    ps.setString(2, "{k1=CAST('it''s' AS VARCHAR), k2=CAST('NULL' AS VARCHAR)}")
                    ps.setString(
                        3,
                        "{'back\\\\slash': CAST('C:\\cast' AS VARCHAR), " +
                            "'q\\'uote': CAST('it''s' AS VARCHAR), " +
                            "'null_lit': 'NULL', " +
                            "'empty_str': '', " +
                            "'b': CAST('\\x00\\x5C\\xFF' AS BLOB), " +
                            "'t': CAST('12:34:56.123456' AS TIME), " +
                            "'ts': CAST('2024-06-15 10:30:45.123456' AS TIMESTAMP), " +
                            "'tstz': CAST('2024-06-15 10:30:45.123456+02:00' AS TIMESTAMPTZ), " +
                            "'d': CAST('2024-06-15' AS DATE), " +
                            "'dec': CAST('123.45' AS DECIMAL(10, 2)), " +
                            "'u': CAST('550e8400-e29b-41d4-a716-446655440000' AS UUID)}",
                    )
                    assertThat(ps.executeUpdate()).isEqualTo(1)
                }
                pg.prepareStatement("""UPDATE "$inlinedTzTable" SET s = ? WHERE id = 2""").use { ps ->
                    ps.setString(1, "{'tz': CAST('12:34:56.123456+02:30' AS TIMETZ)}")
                    assertThat(ps.executeUpdate()).isEqualTo(1)
                }
            }
            assertRowsStayedInlined(bare, 3L)
            assertRowsStayedInlined(bareTz, 2L)

            val selectQuery =
                """
                SELECT
                    id,
                    v_str,
                    to_hex(v_blob),
                    CAST(v_time AS VARCHAR),
                    CAST(v_ts AS VARCHAR),
                    CAST(v_tstz AS VARCHAR),
                    CAST(v_dec AS VARCHAR),
                    CAST(v_uuid AS VARCHAR),
                    transform(v_list_blob, x -> to_hex(x)),
                    element_at(v_map, 'k1'),
                    element_at(v_map, 'k2'),
                    v_struct."back\slash",
                    v_struct."q'uote",
                    v_struct.null_lit,
                    v_struct.empty_str,
                    to_hex(v_struct.b),
                    CAST(v_struct.t AS VARCHAR),
                    CAST(v_struct.ts AS VARCHAR),
                    CAST(v_struct.tstz AS VARCHAR),
                    CAST(v_struct.d AS VARCHAR),
                    CAST(v_struct.dec AS VARCHAR),
                    CAST(v_struct.u AS VARCHAR)
                FROM $table
                ORDER BY id
                """.trimIndent()

            val expectedRow1 = listOf<Any?>(
                1,
                "C:\\docs 'it''s'",
                "005C2722FF",
                "12:34:56.123456",
                "2024-06-15 10:30:45.123456",
                "2024-06-15 08:30:45.123456 UTC",
                "12345.67",
                "550e8400-e29b-41d4-a716-446655440000",
                listOf("005CFF", "", null),
                "it's",
                "C:\\docs",
                "C:\\docs",
                "it's",
                "NULL",
                "",
                "005CDEAD",
                "23:59:59.000001",
                "2024-06-15 10:30:45.123456",
                "2024-06-15 08:30:45.123456 UTC",
                "2024-06-15",
                "123.45",
                "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            )
            val expectedRow2 = listOf<Any?>(
                2, "", "", null, null, null, null, null, emptyList<String?>(),
                null, null, null, null, null, null, null, null, null, null, null, null, null,
            )
            val expectedRow4 = listOf<Any?>(
                4,
                "cast-row",
                "AA",
                "01:02:03.000004",
                null,
                null,
                null,
                null,
                listOf("DEAD", null),
                "it's",
                "NULL",
                "C:\\cast",
                "it's",
                "NULL",
                "",
                "005CFF",
                "12:34:56.123456",
                "2024-06-15 10:30:45.123456",
                "2024-06-15 08:30:45.123456 UTC",
                "2024-06-15",
                "123.45",
                "550e8400-e29b-41d4-a716-446655440000",
            )

            assertThat(computeActual(selectQuery).materializedRows.map { it.fields })
                .containsExactly(expectedRow1, expectedRow2, expectedRow4)
            assertThat(
                computeActual("SELECT id, CAST(tz AS VARCHAR), CAST(s.tz AS VARCHAR) FROM $tableTz ORDER BY id")
                    .materializedRows.map { it.fields },
            ).containsExactly(
                listOf(1, "12:34:56.123456+02:30", "01:02:03.456789+05:30"),
                listOf(2, null, "12:34:56.123456+02:30"),
            )

            val cdcInsertRow4 = computeActual(
                """
                SELECT
                    id,
                    transform(v_list_blob, x -> to_hex(x)),
                    element_at(v_map, 'k1'),
                    v_struct."back\slash",
                    v_struct."q'uote",
                    to_hex(v_struct.b),
                    CAST(v_struct.t AS VARCHAR),
                    CAST(v_struct.d AS VARCHAR),
                    CAST(v_struct.dec AS VARCHAR),
                    CAST(v_struct.u AS VARCHAR)
                FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', ${sBefore + 1}, $sDelete))
                WHERE id = 4
                """.trimIndent(),
            ).materializedRows.single().fields
            assertThat(cdcInsertRow4).containsExactly(
                4,
                listOf("DEAD", null),
                "it's",
                "C:\\cast",
                "it's",
                "005CFF",
                "12:34:56.123456",
                "2024-06-15",
                "123.45",
                "550e8400-e29b-41d4-a716-446655440000",
            )
            assertThat(
                computeActual(
                    "SELECT id, CAST(tz AS VARCHAR), CAST(s.tz AS VARCHAR) " +
                        "FROM TABLE(ducklake.system.table_insertions('test_schema', '$bareTz', ${sTzBefore + 1}, $sTzEnd)) ORDER BY id",
                ).materializedRows.map { it.fields },
            ).containsExactly(
                listOf(1, "12:34:56.123456+02:30", "01:02:03.456789+05:30"),
                listOf(2, null, "12:34:56.123456+02:30"),
            )
            assertThat(
                computeActual(
                    "SELECT id, CAST(v_time AS VARCHAR), to_hex(v_blob) " +
                        "FROM TABLE(ducklake.system.table_deletions('test_schema', '$bare', $sDelete, $sDelete))",
                ).materializedRows.map { it.fields },
            ).containsExactly(listOf(3, "00:00:00.000001", "01"))

            computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bare')")
            assertRowsWrittenToParquet(bare)
            assertThat(computeActual(selectQuery).materializedRows.map { it.fields })
                .containsExactly(expectedRow1, expectedRow2, expectedRow4)
        }
        finally {
            tryDropTable(table)
            tryDropTable(tableTz)
        }
    }

    @Test
    fun postgresDecodedReadsCdcAndFlushPreserveInitialDefaultsAndNestedEvolution() {
        val bare = "dec_pg_evol"
        val table = "test_schema.$bare"
        try {
            val sStart: Long
            val sEnd: Long
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute("CREATE TABLE ducklake_db.$table (id INT, s STRUCT(a INT, old_name VARCHAR, drop_me VARCHAR))")
                    st.execute(
                        "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                            "schema => 'test_schema', table_name => '$bare')",
                    )
                    sStart = latestSnapshot()
                    st.execute(
                        "INSERT INTO ducklake_db.$table VALUES " +
                            "(1, {'a': 10, 'old_name': 'keep-1', 'drop_me': 'secret-1'}), (2, NULL)",
                    )
                    st.execute("ALTER TABLE ducklake_db.$table ADD COLUMN t_def TIME DEFAULT TIME '01:02:03.456789'")
                    st.execute("ALTER TABLE ducklake_db.$table ADD COLUMN b_def BLOB DEFAULT '\\x00\\x5C\\xFF'::BLOB")
                    st.execute("ALTER TABLE ducklake_db.$table RENAME COLUMN s.old_name TO new_name")
                    st.execute("ALTER TABLE ducklake_db.$table DROP COLUMN s.drop_me")
                    st.execute("ALTER TABLE ducklake_db.$table ADD COLUMN s.drop_me VARCHAR")
                    st.execute("ALTER TABLE ducklake_db.$table ADD COLUMN s.t_nested TIME DEFAULT TIME '07:08:09.654321'")
                    st.execute(
                        "INSERT INTO ducklake_db.$table VALUES " +
                            "(3, {'a': 30, 'new_name': 'keep-3', 'drop_me': 'fresh-3', 't_nested': TIME '23:59:59.000001'}, " +
                            "NULL, NULL)",
                    )
                    sEnd = latestSnapshot()
                }
            }
            assertRowsStayedInlined(bare, 3L)

            val query =
                """
                SELECT id, s.a, s.new_name, s.drop_me, CAST(s.t_nested AS VARCHAR), CAST(t_def AS VARCHAR), to_hex(b_def)
                FROM $table
                ORDER BY id
                """.trimIndent()
            val expected = listOf(
                listOf<Any?>(1, 10, "keep-1", null, "07:08:09.654321", "01:02:03.456789", "005CFF"),
                listOf<Any?>(2, null, null, null, null, "01:02:03.456789", "005CFF"),
                listOf<Any?>(3, 30, "keep-3", "fresh-3", "23:59:59.000001", null, null),
            )
            assertThat(computeActual(query).materializedRows.map { it.fields }).isEqualTo(expected)
            assertThat(
                computeActual(
                    "SELECT id, s.a, s.new_name, s.drop_me, CAST(s.t_nested AS VARCHAR), CAST(t_def AS VARCHAR), to_hex(b_def) " +
                        "FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', ${sStart + 1}, $sEnd)) ORDER BY id",
                ).materializedRows.map { it.fields },
            ).isEqualTo(expected)

            computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bare')")
            assertRowsWrittenToParquet(bare)
            assertThat(computeActual(query).materializedRows.map { it.fields }).isEqualTo(expected)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun postgresMalformedInlinedValuesFailLoudAcrossReadCdcAndFlush() {
        val bare = "dec_pg_malformed"
        val table = "test_schema.$bare"
        try {
            val sStart: Long
            val sInsert: Long
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute("CREATE TABLE ducklake_db.$table (id INT, s STRUCT(a INT, t TIME))")
                    st.execute(
                        "CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                            "schema => 'test_schema', table_name => '$bare')",
                    )
                    sStart = latestSnapshot()
                    st.execute("INSERT INTO ducklake_db.$table VALUES (1, {'a': 10, 't': TIME '12:34:56.123456'})")
                    sInsert = latestSnapshot()
                }
            }
            val inlinedTable = activeInlinedTableName(bare)
            val catalog = getIsolatedCatalog()
            DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { pg ->
                pg.prepareStatement("""UPDATE "$inlinedTable" SET s = ? WHERE id = 1""").use { ps ->
                    ps.setString(1, "{'a': not_an_int, 't': '12:34:56.123456'}")
                    assertThat(ps.executeUpdate()).isEqualTo(1)
                }
            }

            val snapBefore = latestSnapshot()
            assertThatThrownBy { computeActual("SELECT id, s FROM $table") }
                .hasMessageContaining("cannot be decoded")
            assertThatThrownBy {
                computeActual(
                    "SELECT id, s FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', ${sStart + 1}, $sInsert))",
                )
            }.hasMessageContaining("cannot be decoded")
            assertThatThrownBy {
                computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bare')")
            }.hasMessageContaining("cannot be decoded")
            assertThat(latestSnapshot()).isEqualTo(snapBefore)
            assertRowsStayedInlined(bare, 1L)
        }
        finally {
            tryDropTable(table)
        }
    }
}
