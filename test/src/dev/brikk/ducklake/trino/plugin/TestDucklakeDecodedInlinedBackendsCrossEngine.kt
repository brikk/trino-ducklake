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

import dev.brikk.ducklake.catalog.TestingDucklakeLocalDuckDbCatalogFixture
import dev.brikk.ducklake.catalog.TestingDucklakeMySqlCatalogServer
import io.trino.testing.DistributedQueryRunner
import io.trino.testing.TestingSession.testSessionBuilder
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

/**
 * Local DuckDB and MySQL format-1.0 verification of RV-G08: ordinary inline reads, CDC,
 * `flush_inlined_data`, and fail-loud malformed payload rejection through catalog-decoded APIs.
 */
class TestDucklakeDecodedInlinedBackendsCrossEngine {
    @TempDir
    lateinit var tempDir: Path

    @Test
    fun localDuckDbDecodedReadsCdcFlushAndMalformedFailLoud() {
        TestingDucklakeLocalDuckDbCatalogFixture().use { fixture ->
            val dir = fixture.catalogDirectory("decoded-inline-duckdb")
            Files.createDirectories(dir)
            val dbFile = dir.resolve("lake.db")
            val dataDir = dir.resolve("data")
            val attachUri = "ducklake:${dbFile.toAbsolutePath()}"
            val jdbcUrl = "jdbc:duckdb:${dbFile.toAbsolutePath()}"

            DriverManager.getConnection("jdbc:duckdb:").use { conn ->
                conn.createStatement().use { st ->
                    st.execute("INSTALL ducklake; LOAD ducklake")
                    st.execute(
                        "ATTACH '$attachUri' AS lake " +
                            "(DATA_PATH '$dataDir', DUCKLAKE_VERSION '1.0', AUTOMATIC_MIGRATION FALSE, DATA_INLINING_ROW_LIMIT 100)",
                    )
                    st.execute(
                        """
                        CREATE TABLE lake.main.t_local (
                            id INT,
                            v_str VARCHAR,
                            v_blob BLOB,
                            v_time TIME,
                            v_ts TIMESTAMP,
                            v_tstz TIMESTAMPTZ,
                            v_list_blob BLOB[],
                            v_struct STRUCT("back\slash" VARCHAR, "q'uote" VARCHAR, b BLOB, t TIME)
                        )
                        """.trimIndent(),
                    )
                    conn.prepareStatement(
                        """
                        INSERT INTO lake.main.t_local VALUES (
                            1,
                            ?,
                            '\x00\x5C\x27\xFF'::BLOB,
                            TIME '12:34:56.123456',
                            TIMESTAMP '2024-06-15 10:30:45.123456',
                            TIMESTAMPTZ '2024-06-15 10:30:45.123456+02:00',
                            ['\x00\x5C\xFF'::BLOB, ''::BLOB, NULL],
                            struct_pack("back\slash" := ?, "q'uote" := ?, b := '\xDE\xAD'::BLOB, t := TIME '23:59:59.000001')
                        )
                        """.trimIndent(),
                    ).use { ps ->
                        ps.setString(1, "C:\\docs 'it''s'")
                        ps.setString(2, "C:\\docs")
                        ps.setString(3, "it's")
                        ps.executeUpdate()
                    }
                    st.execute(
                        """
                        INSERT INTO lake.main.t_local VALUES
                            (2, '', ''::BLOB, NULL, NULL, NULL, [], NULL),
                            (3, 'drop', '\x01'::BLOB, TIME '00:00:00.000001', NULL, NULL, NULL, NULL)
                        """.trimIndent(),
                    )
                    st.execute("ALTER TABLE lake.main.t_local ADD COLUMN added_t TIME DEFAULT TIME '01:02:03.456789'")
                    st.execute("ALTER TABLE lake.main.t_local ADD COLUMN v_struct.added_b BLOB DEFAULT '\\xBE\\xEF'::BLOB")
                    st.execute("DELETE FROM lake.main.t_local WHERE id = 3")

                    st.execute("CREATE TABLE lake.main.t_local_tz (id INT, tz TIMETZ)")
                    st.execute("INSERT INTO lake.main.t_local_tz VALUES (1, TIMETZ '12:34:56.123456+02:30'), (2, NULL)")
                }
            }

            val session = testSessionBuilder().setCatalog("lake").setSchema("main").build()
            DistributedQueryRunner.builder(session).setWorkerCount(0).build().use { runner ->
                runner.installPlugin(DucklakePlugin())
                runner.createCatalog(
                    "lake",
                    "ducklake",
                    mapOf(
                        "ducklake.catalog.database-url" to jdbcUrl,
                        "ducklake.data-path" to dataDir.toString(),
                        "fs.hadoop.enabled" to "true",
                    ),
                )

                val selectSql =
                    """
                    SELECT
                        id,
                        v_str,
                        to_hex(v_blob),
                        CAST(v_time AS VARCHAR),
                        CAST(v_ts AS VARCHAR),
                        CAST(v_tstz AS VARCHAR),
                        transform(v_list_blob, x -> to_hex(x)),
                        v_struct."back\slash",
                        v_struct."q'uote",
                        to_hex(v_struct.b),
                        CAST(v_struct.t AS VARCHAR),
                        to_hex(v_struct.added_b),
                        CAST(added_t AS VARCHAR)
                    FROM t_local
                    ORDER BY id
                    """.trimIndent()

                val expected = listOf(
                    listOf<Any?>(
                        1,
                        "C:\\docs 'it''s'",
                        "005C27FF",
                        "12:34:56.123456",
                        "2024-06-15 10:30:45.123456",
                        "2024-06-15 08:30:45.123456 UTC",
                        listOf("005CFF", "", null),
                        "C:\\docs",
                        "it's",
                        "DEAD",
                        "23:59:59.000001",
                        "BEEF",
                        "01:02:03.456789",
                    ),
                    listOf<Any?>(
                        2, "", "", null, null, null, emptyList<String?>(),
                        null, null, null, null, null, "01:02:03.456789",
                    ),
                )

                assertThat(runner.execute(selectSql).materializedRows.map { it.fields })
                    .isEqualTo(expected)
                assertThat(
                    runner.execute("SELECT id, CAST(tz AS VARCHAR) FROM t_local_tz ORDER BY id")
                        .materializedRows.map { it.fields },
                ).containsExactly(listOf(1, "12:34:56.123456+02:30"), listOf(2, null))

                val endSnap = runner.execute("SELECT max(snapshot_id) FROM \"t_local\$snapshots\"").onlyValue as Long
                val cdcRows = runner.execute(
                    """
                    SELECT id, transform(v_list_blob, x -> to_hex(x)), to_hex(v_struct.b), to_hex(v_struct.added_b), CAST(added_t AS VARCHAR)
                    FROM TABLE(lake.system.table_insertions('main', 't_local', 1, $endSnap))
                    ORDER BY id
                    """.trimIndent(),
                ).materializedRows.map { it.fields }
                assertThat(cdcRows).containsExactly(
                    listOf(1, listOf("005CFF", "", null), "DEAD", "BEEF", "01:02:03.456789"),
                    listOf(2, emptyList<String?>(), null, null, "01:02:03.456789"),
                    listOf(3, null, null, null, "01:02:03.456789"),
                )
                assertThat(
                    runner.execute(
                        "SELECT id, CAST(v_time AS VARCHAR), CAST(added_t AS VARCHAR) " +
                            "FROM TABLE(lake.system.table_deletions('main', 't_local', 1, $endSnap))",
                    ).materializedRows.map { it.fields },
                ).containsExactly(listOf(3, "00:00:00.000001", "01:02:03.456789"))

                runner.execute("CALL lake.system.flush_inlined_data(schema_name => 'main', table_name => 't_local')")
                assertThat(runner.execute(selectSql).materializedRows.map { it.fields })
                    .isEqualTo(expected)

                runner.execute("CREATE TABLE t_bad (id INT)")
            }

            DriverManager.getConnection("jdbc:duckdb:").use { conn ->
                conn.createStatement().use { st ->
                    st.execute("INSTALL ducklake; LOAD ducklake")
                    st.execute(
                        "ATTACH '$attachUri' AS lake " +
                            "(DATA_PATH '$dataDir', DUCKLAKE_VERSION '1.0', AUTOMATIC_MIGRATION FALSE, DATA_INLINING_ROW_LIMIT 100)",
                    )
                    st.execute("INSERT INTO lake.main.t_bad VALUES (1)")
                    st.execute("ALTER TABLE lake.main.t_bad ADD COLUMN bad_t TIME DEFAULT TIME '01:02:03'")
                }
            }
            DriverManager.getConnection(jdbcUrl).use { conn ->
                conn.createStatement().use { st ->
                    st.execute("UPDATE ducklake_column SET initial_default = 'not-a-time' WHERE column_name = 'bad_t'")
                }
            }
            DistributedQueryRunner.builder(session).setWorkerCount(0).build().use { runner ->
                runner.installPlugin(DucklakePlugin())
                runner.createCatalog(
                    "lake",
                    "ducklake",
                    mapOf(
                        "ducklake.catalog.database-url" to jdbcUrl,
                        "ducklake.data-path" to dataDir.toString(),
                        "fs.hadoop.enabled" to "true",
                    ),
                )
                assertThatThrownBy { runner.execute("SELECT id, bad_t FROM t_bad") }
                    .isInstanceOf(RuntimeException::class.java)
            }
        }
    }

    @Test
    fun mysqlDecodedReadsCdcFlushAndMalformedFailLoud() {
        TestingDucklakeMySqlCatalogServer().use { server ->
            val dataDir = tempDir.resolve("mysql-decoded-data")
            DriverManager.getConnection("jdbc:duckdb:").use { conn ->
                conn.createStatement().use { st ->
                    st.execute("INSTALL ducklake; LOAD ducklake; INSTALL mysql; LOAD mysql")
                    st.execute(
                        "ATTACH '${server.getDuckDbAttachUri()}' AS lake " +
                            "(DATA_PATH '$dataDir', DUCKLAKE_VERSION '1.0', AUTOMATIC_MIGRATION FALSE)",
                    )
                    st.execute("DETACH lake")
                    st.execute(
                        "ATTACH '${server.getDuckDbAttachUri()}' AS lake " +
                            "(DATA_PATH '$dataDir', DUCKLAKE_VERSION '1.0', AUTOMATIC_MIGRATION FALSE, " +
                            "METADATA_SCHEMA 'ducklake', DATA_INLINING_ROW_LIMIT 100)",
                    )
                    st.execute(
                        """
                        CREATE TABLE lake.main.t_mysql (
                            id BIGINT,
                            v_bool BOOLEAN,
                            v_str VARCHAR,
                            v_blob BLOB,
                            v_date DATE,
                            v_ts TIMESTAMP,
                            v_tstz TIMESTAMPTZ,
                            v_dec DECIMAL(10, 2),
                            v_dbl DOUBLE
                        )
                        """.trimIndent(),
                    )
                    st.execute(
                        """
                        INSERT INTO lake.main.t_mysql VALUES
                            (1, true, 'C:\docs ''it''''s''', '\x00\x5C\x27\xFF'::BLOB, DATE '2024-06-15',
                             TIMESTAMP '2024-06-15 10:30:45.123456', TIMESTAMPTZ '2024-06-15 10:30:45.123456+02:00',
                             DECIMAL '12345.67', 3.5),
                            (2, false, '', ''::BLOB, NULL, NULL, NULL, NULL, NULL)
                        """.trimIndent(),
                    )

                    st.execute("CREATE TABLE lake.main.t_mysql_bad (id BIGINT, v_str VARCHAR)")
                    st.execute("INSERT INTO lake.main.t_mysql_bad VALUES (1, 'not_an_int')")
                }
            }

            val session = testSessionBuilder().setCatalog("lake").setSchema("main").build()
            DistributedQueryRunner.builder(session).setWorkerCount(0).build().use { runner ->
                runner.installPlugin(DucklakePlugin())
                runner.createCatalog(
                    "lake",
                    "ducklake",
                    mapOf(
                        "ducklake.catalog.database-url" to server.getJdbcUrl(),
                        "ducklake.catalog.database-user" to server.getUser(),
                        "ducklake.catalog.database-password" to server.getPassword(),
                        "ducklake.data-path" to dataDir.toString(),
                        "fs.hadoop.enabled" to "true",
                    ),
                )

                val selectSql =
                    """
                    SELECT
                        id,
                        v_bool,
                        v_str,
                        to_hex(v_blob),
                        CAST(v_date AS VARCHAR),
                        CAST(v_ts AS VARCHAR),
                        CAST(v_tstz AS VARCHAR),
                        CAST(v_dec AS VARCHAR),
                        v_dbl
                    FROM t_mysql
                    ORDER BY id
                    """.trimIndent()

                val expected = listOf(
                    listOf<Any?>(
                        1L,
                        true,
                        "C:\\docs 'it''s'",
                        "005C27FF",
                        "2024-06-15",
                        "2024-06-15 10:30:45.123456",
                        "2024-06-15 08:30:45.123456 UTC",
                        "12345.67",
                        3.5,
                    ),
                    listOf<Any?>(2L, false, "", "", null, null, null, null, null),
                )

                assertThat(runner.execute(selectSql).materializedRows.map { it.fields })
                    .isEqualTo(expected)

                val endSnap = runner.execute("SELECT max(snapshot_id) FROM \"t_mysql\$snapshots\"").onlyValue as Long
                assertThat(
                    runner.execute(
                        "SELECT id, to_hex(v_blob), CAST(v_ts AS VARCHAR) " +
                            "FROM TABLE(lake.system.table_insertions('main', 't_mysql', 1, $endSnap)) ORDER BY id",
                    ).materializedRows.map { it.fields },
                ).containsExactly(
                    listOf(1L, "005C27FF", "2024-06-15 10:30:45.123456"),
                    listOf(2L, "", null),
                )

                runner.execute("CALL lake.system.flush_inlined_data(schema_name => 'main', table_name => 't_mysql')")
                assertThat(runner.execute(selectSql).materializedRows.map { it.fields })
                    .isEqualTo(expected)
                runner.execute("DELETE FROM t_mysql WHERE id = 2")
                assertThat(runner.execute("SELECT id FROM t_mysql").materializedRows.map { it.getField(0) })
                    .containsExactly(1L)

                DriverManager.getConnection(server.getJdbcUrl(), server.getUser(), server.getPassword()).use { mc ->
                    mc.createStatement().use { ms ->
                        ms.execute(
                            "UPDATE ducklake_column SET column_type = 'int32' " +
                                "WHERE column_name = 'v_str' AND table_id = (" +
                                "SELECT table_id FROM ducklake_table WHERE table_name = 't_mysql_bad' AND end_snapshot IS NULL)",
                        )
                    }
                }
                val badSnap = runner.execute("SELECT max(snapshot_id) FROM \"t_mysql_bad\$snapshots\"").onlyValue as Long
                assertThatThrownBy { runner.execute("SELECT id, v_str FROM t_mysql_bad") }
                    .hasMessageContaining("cannot be decoded")
                assertThatThrownBy {
                    runner.execute(
                        "SELECT id, v_str FROM TABLE(lake.system.table_insertions('main', 't_mysql_bad', 1, $badSnap))",
                    )
                }.hasMessageContaining("cannot be decoded")
                assertThatThrownBy {
                    runner.execute("CALL lake.system.flush_inlined_data(schema_name => 'main', table_name => 't_mysql_bad')")
                }.hasMessageContaining("cannot be decoded")
            }
        }
    }
}
