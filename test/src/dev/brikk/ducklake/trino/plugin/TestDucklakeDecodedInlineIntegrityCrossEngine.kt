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
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.testing.DistributedQueryRunner
import io.trino.testing.TestingSession.testSessionBuilder
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.math.BigDecimal
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeDecodedInlineIntegrityCrossEngine : AbstractDucklakeDecodedInlineFlushTest() {
    override fun isolatedCatalogName(): String = "decoded-inline-integrity"

    @Test
    fun signedIntegersFlushedAfterTwoPromotionsRemainExactAtHugeintSnapshot() {
        val bare = "int_hugeint_double_history"
        val table = "test_schema.$bare"
        try {
            val insertedAt: Long
            val hugeintAt: Long
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute("CREATE TABLE ducklake_db.$table (id INT, v INT, b BIGINT, n STRUCT(v INT, b BIGINT))")
                    st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                        "schema => 'test_schema', table_name => '$bare')")
                    st.execute(
                        """
                        INSERT INTO ducklake_db.$table VALUES
                            (1, -2147483648, '-9223372036854775808'::BIGINT,
                             {'v': -2147483648, 'b': '9223372036854775807'::BIGINT}),
                            (2, 2147483647, '9223372036854775807'::BIGINT,
                             {'v': 2147483647, 'b': '-9223372036854775808'::BIGINT}),
                            (3, NULL, NULL, NULL)
                        """.trimIndent(),
                    )
                    insertedAt = latestSnapshot()
                    fun promote(type: String) {
                        st.execute("ALTER TABLE ducklake_db.$table ALTER v TYPE $type")
                        st.execute("ALTER TABLE ducklake_db.$table ALTER b TYPE $type")
                        st.execute("ALTER TABLE ducklake_db.$table ALTER n TYPE STRUCT(v $type, b $type)")
                    }
                    promote("HUGEINT")
                    hugeintAt = latestSnapshot()
                    promote("DOUBLE")
                }
            }
            val currentAt = latestSnapshot()
            val columns = "id, v, b, n.v, n.b"
            val original = "SELECT $columns FROM $table FOR VERSION AS OF $insertedAt ORDER BY id"
            val intermediate = "SELECT $columns FROM $table FOR VERSION AS OF $hugeintAt ORDER BY id"
            val current = "SELECT $columns FROM $table ORDER BY id"
            val cdc = "SELECT $columns FROM TABLE(ducklake.system.table_insertions('test_schema', '$bare', " +
                "$insertedAt, $currentAt)) ORDER BY id"
            val originalExact = duckdbRows("SELECT $columns FROM ducklake_db.$table AT (VERSION => $insertedAt) ORDER BY id")
            val hugeintExact = duckdbRows(
                "SELECT id, v::DECIMAL(38,0), b::DECIMAL(38,0), n.v::DECIMAL(38,0), n.b::DECIMAL(38,0) " +
                    "FROM ducklake_db.$table AT (VERSION => $hugeintAt) ORDER BY id",
            )
            val promoted = duckdbRows("SELECT $columns FROM ducklake_db.$table ORDER BY id")

            assertRowsStayedInlined(bare, 3L)
            assertThat(computeActual(original).materializedRows.map { it.fields }).isEqualTo(originalExact)
            assertThat(computeActual(intermediate).materializedRows.map { it.fields }).isEqualTo(hugeintExact)
            assertThat(computeActual(current).materializedRows.map { it.fields }).isEqualTo(promoted)
            assertThat(computeActual(cdc).materializedRows.map { it.fields }).isEqualTo(promoted)

            computeActual("CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bare')")
            assertRowsWrittenToParquet(bare)
            assertThat(computeActual(original).materializedRows.map { it.fields }).isEqualTo(originalExact)
            assertThat(computeActual(intermediate).materializedRows.map { it.fields }).isEqualTo(hugeintExact)
            assertThat(computeActual(current).materializedRows.map { it.fields }).isEqualTo(promoted)
            assertThat(computeActual(cdc).materializedRows.map { it.fields }).isEqualTo(promoted)
            assertThat(duckdbRows("SELECT $columns FROM ducklake_db.$table ORDER BY id")).isEqualTo(promoted)
            assertThat(computeScalar(
                "SELECT b FROM $table FOR VERSION AS OF $hugeintAt WHERE v = DECIMAL '-2147483648'",
            )).isEqualTo(BigDecimal("-9223372036854775808"))
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun duplicateNaNKeysAreRejectedWithoutFlushing() = assertDuplicateKeysRefused(
        "dup_nan_keys",
        "MAP(DOUBLE, INTEGER)",
        "MAP([1::DOUBLE, 2::DOUBLE], [11, 22])",
        "{NaN=11, -nan=22}",
    )

    @Test
    fun duplicateCompositeKeysAreRejectedWithoutFlushing() = assertDuplicateKeysRefused(
        "dup_composite_keys",
        "MAP(STRUCT(k DOUBLE, n INTEGER), INTEGER)",
        "MAP([{'k': 1::DOUBLE, 'n': NULL::INTEGER}, {'k': 2::DOUBLE, 'n': NULL::INTEGER}], [11, 22])",
        "{{'k': NaN, 'n': NULL}=11, {'k': -nan, 'n': NULL}=22}",
    )

    private fun assertDuplicateKeysRefused(bare: String, mapType: String, validMap: String, duplicateMap: String) {
        val table = "test_schema.$bare"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute("CREATE TABLE ducklake_db.$table (id INT, m $mapType)")
                    st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 100, " +
                        "schema => 'test_schema', table_name => '$bare')")
                    st.execute("INSERT INTO ducklake_db.$table VALUES (1, $validMap)")
                }
            }
            val insertedAt = latestSnapshot()
            val cdc = "TABLE(ducklake.system.table_insertions('test_schema', '$bare', $insertedAt, $insertedAt))"
            assertRowsStayedInlined(bare, 1)
            assertThat(computeScalar("SELECT cardinality(m) FROM $table")).isEqualTo(2L)
            assertThat(computeScalar("SELECT cardinality(m) FROM $cdc")).isEqualTo(2L)

            // Write malformed serialized MAP text directly to the metadata cell. DuckDB's MAP
            // constructor rejects duplicate keys, so a normal INSERT cannot seed this fixture.
            seedInlinedMap(bare, duplicateMap)
            val files = parquetFiles()
            for (sql in listOf(
                "SELECT m FROM $table",
                "SELECT m FROM $cdc",
                "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$bare')",
            )) {
                assertTrinoExceptionThrownBy { computeActual(sql) }
                    .hasErrorCode(GENERIC_INTERNAL_ERROR)
                    .hasMessageContaining("duplicate normalized MAP key")
            }
            assertRowsStayedInlined(bare, 1)
            assertThat(latestSnapshot()).isEqualTo(insertedAt)
            assertThat(parquetFiles()).isEqualTo(files)
        }
        finally {
            tryDropTable(table)
        }
    }

    private fun seedInlinedMap(bare: String, map: String) {
        val catalog = getIsolatedCatalog()
        DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { pg ->
            val relation = pg.prepareStatement(
                "SELECT i.table_name FROM ducklake_inlined_data_tables i JOIN ducklake_table t USING (table_id) " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL",
            ).use { ps ->
                ps.setString(1, bare)
                ps.executeQuery().use { rs ->
                    check(rs.next())
                    val name = rs.getString(1)
                    check(!rs.next())
                    name
                }
            }
            pg.prepareStatement("""UPDATE "$relation" SET m = ? WHERE id = 1""").use { ps ->
                ps.setString(1, map)
                assertThat(ps.executeUpdate()).isEqualTo(1)
            }
        }
    }

    @Test
    fun nativeInlineTimestampsIgnoreBuddhistCalendarAndLosAngelesThroughFlush() {
        TestingDucklakeLocalDuckDbCatalogFixture().use { fixture ->
            val dir = fixture.catalogDirectory("decoded-inline-calendar")
            Files.createDirectories(dir)
            val dbFile = dir.resolve("lake.db")
            val dataDir = dir.resolve("data")
            val jdbcUrl = "jdbc:duckdb:$dbFile"
            DriverManager.getConnection("jdbc:duckdb:").use { conn ->
                conn.createStatement().use { st ->
                    st.execute("INSTALL ducklake; LOAD ducklake")
                    st.execute("ATTACH 'ducklake:$dbFile' AS lake (DATA_PATH '$dataDir', DUCKLAKE_VERSION '1.0', " +
                        "AUTOMATIC_MIGRATION FALSE, DATA_INLINING_ROW_LIMIT 100)")
                    st.execute("CREATE TABLE lake.main.t (id INT, ts TIMESTAMP, tz TIMESTAMPTZ, " +
                        "s STRUCT(ns TIMESTAMP_NS, tz TIMESTAMPTZ))")
                    st.execute(
                        """
                        INSERT INTO lake.main.t VALUES
                            (1, TIMESTAMP '2024-06-15 10:30:45.123456', TIMESTAMPTZ '2024-06-15 10:30:45.123456+02:00',
                             {'ns': TIMESTAMP_NS '1969-12-31 23:59:59.999999999',
                              'tz': TIMESTAMPTZ '1969-12-31 16:00:00.123456-08:00'}),
                            (2, NULL, NULL, NULL)
                        """.trimIndent(),
                    )
                }
            }

            // Keep the native database instance alive: new JDBC connections, including the
            // connector's pool, must inherit these settings from this instance.
            DriverManager.getConnection(jdbcUrl).use { anchor ->
                anchor.createStatement().use { st ->
                    st.execute("SET GLOBAL Calendar = 'buddhist'")
                    st.execute("SET GLOBAL TimeZone = 'America/Los_Angeles'")
                }
                assertNewConnectionInheritsCalendarAndZone(jdbcUrl)
                verifyNativeTimestampReadsAndFlush(jdbcUrl, dataDir)
            }
        }
    }

    private fun assertNewConnectionInheritsCalendarAndZone(jdbcUrl: String) {
        DriverManager.getConnection(jdbcUrl).use { conn ->
            conn.createStatement().use { st ->
                st.executeQuery(
                    "SELECT current_setting('Calendar'), current_setting('TimeZone'), " +
                        "date_part('year', TIMESTAMPTZ '2024-06-15 08:30:45.123456+00')",
                ).use { rs ->
                    check(rs.next())
                    assertThat(rs.getString(1)).isEqualTo("buddhist")
                    assertThat(rs.getString(2)).isEqualTo("America/Los_Angeles")
                    assertThat(rs.getInt(3)).isEqualTo(2567)
                }
            }
        }
    }

    private fun verifyNativeTimestampReadsAndFlush(jdbcUrl: String, dataDir: Path) {
        val session = testSessionBuilder().setCatalog("lake").setSchema("main").build()
        DistributedQueryRunner.builder(session).setWorkerCount(0).build().use { runner ->
            runner.installPlugin(DucklakePlugin())
            runner.createCatalog("lake", "ducklake", mapOf(
                "ducklake.catalog.database-url" to jdbcUrl,
                "ducklake.data-path" to dataDir.toString(),
                "fs.hadoop.enabled" to "true",
            ))
            val snapshot = runner.execute("SELECT max(snapshot_id) FROM \"t\$snapshots\"").onlyValue as Long
            val columns = "id, CAST(ts AS VARCHAR), CAST(tz AS VARCHAR), CAST(s.ns AS VARCHAR), CAST(s.tz AS VARCHAR), s IS NULL"
            val current = "SELECT $columns FROM t ORDER BY id"
            val cdc = "SELECT $columns FROM TABLE(lake.system.table_insertions('main', 't', 1, $snapshot)) ORDER BY id"
            val expected = listOf(
                listOf(1, "2024-06-15 10:30:45.123456", "2024-06-15 08:30:45.123456 UTC",
                    "1969-12-31 23:59:59.999999999", "1970-01-01 00:00:00.123456 UTC", false),
                listOf(2, null, null, null, null, true),
            )
            Files.walk(dataDir).use { paths ->
                assertThat(paths.noneMatch { it.fileName.toString().endsWith(".parquet") }).isTrue()
            }
            assertThat(runner.execute(current).materializedRows.map { it.fields }).isEqualTo(expected)
            assertThat(runner.execute(cdc).materializedRows.map { it.fields }).isEqualTo(expected)

            runner.execute("CALL lake.system.flush_inlined_data(schema_name => 'main', table_name => 't')")
            Files.walk(dataDir).use { paths ->
                assertThat(paths.anyMatch { it.fileName.toString().endsWith(".parquet") }).isTrue()
            }
            assertThat(runner.execute(current).materializedRows.map { it.fields }).isEqualTo(expected)
            assertThat(runner.execute(cdc).materializedRows.map { it.fields }).isEqualTo(expected)
        }
    }
}
