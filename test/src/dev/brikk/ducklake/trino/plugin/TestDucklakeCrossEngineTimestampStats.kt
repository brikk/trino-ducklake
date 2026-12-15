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

import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.Range
import io.trino.spi.predicate.ValueSet
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.TimestampType.TIMESTAMP_MICROS
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.sql.DriverManager
import java.sql.Statement
import java.time.LocalDate

/** Cross-engine reads over temporal bounds from both writers. */
class TestDucklakeCrossEngineTimestampStats : AbstractDucklakeStatsFilePruningTest() {
    override fun isolatedCatalogName(): String = "timestamp-stats"

    @Test
    fun extendedTemporalBoundsRetainMatchingRowsInBothEngines() {
        val name = "extended_temporal_bounds"
        val table = "test_schema.$name"
        val dates = listOf("-0043-01-01", "-0001-01-01", "0000-01-01", "9999-12-31", "10000-01-01", "12000-01-01")
        try {
            computeActual("CREATE TABLE $table (id INTEGER, d DATE, ts TIMESTAMP(6))")
            computeActual("INSERT INTO $table VALUES " + dates.mapIndexed { index, date ->
                "($index, DATE '$date', TIMESTAMP '$date 00:00:00.000000')"
            }.joinToString())
            val bounds = catalogBounds(name)
            assertThat(bounds.getValue("d")).containsExactly("0044-01-01 (BC)", "12000-01-01")
            assertThat(bounds.getValue("ts")).containsExactly("0044-01-01 (BC) 00:00:00", "12000-01-01 00:00:00")
            computeActual("INSERT INTO $table VALUES (6, DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00.000000')")
            computeActual("INSERT INTO $table VALUES (7, DATE '2030-01-01', TIMESTAMP '2030-01-01 00:00:00.000000')")
            assertFileCount(table, 3)

            createDuckdbConnection().use { duck ->
                duck.createStatement().use { statement ->
                    assertIdsInBothEngines(statement, table, "", (0..7).toList())
                    dates.forEachIndexed { index, date ->
                        assertIdsInBothEngines(statement, table, "WHERE d = DATE '$date'", listOf(index))
                        assertIdsInBothEngines(statement, table, "WHERE ts = TIMESTAMP '$date 00:00:00.000000'", listOf(index))
                    }
                    assertIdsInBothEngines(statement, table, "WHERE d = DATE '2024-01-01'", listOf(6))
                    assertIdsInBothEngines(statement, table, "WHERE ts = TIMESTAMP '2024-01-01 00:00:00.000000'", listOf(6))
                    assertIdsInBothEngines(statement, table, "WHERE d = DATE '2025-01-01'", emptyList())
                }
            }
            // The broad extreme-year file overlaps 2024; the 2030 file must still be pruned.
            assertScan("SELECT count(*) FROM $table WHERE d = DATE '2024-01-01'", rows = 1, splits = 2)
            assertScan("SELECT count(*) FROM $table WHERE ts = TIMESTAMP '2024-01-01 00:00:00.000000'", rows = 1, splits = 2)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun duckdbWrittenExtendedTemporalBoundsAlsoRetainMatches() {
        val dates = listOf("-0043-01-01", "10000-01-01", "12000-01-01", "2024-01-01", "2030-01-01")
        val rows = dates.mapIndexed { id, date -> "($id, DATE '$date', TIMESTAMP '$date 00:00:00')" }
        withDuckdbFiles("duckdb_extended_temporal_bounds", "id INTEGER, d DATE, ts TIMESTAMP", rows) { table ->
            createDuckdbConnection().use { duck ->
                duck.createStatement().use { statement ->
                    assertIdsInBothEngines(statement, table, "", dates.indices.toList())
                    dates.forEachIndexed { id, date ->
                        assertIdsInBothEngines(statement, table, "WHERE d = DATE '$date'", listOf(id))
                        assertIdsInBothEngines(statement, table, "WHERE ts = TIMESTAMP '$date 00:00:00.000000'", listOf(id))
                    }
                }
            }
            // Catalog 0.21 retains the three opaque extreme-year files, but 2030 is a usable
            // disjoint bound and must not reach the scan.
            assertScan("SELECT count(*) FROM $table WHERE ts = TIMESTAMP '2024-01-01 00:00:00.000000'", rows = 1, splits = 4)
        }
    }

    @Test
    fun legacyLexicalCatalogBoundsDoNotDropMatchingWideYear() {
        val name = "legacy_lexical_temporal_bounds"
        val table = "test_schema.$name"
        try {
            computeActual("CREATE TABLE $table (id INTEGER, d DATE, ts TIMESTAMP(6))")
            computeActual("INSERT INTO $table VALUES (1, DATE '10000-01-01', TIMESTAMP '19990-01-01 00:00:00.000000'), " +
                    "(2, DATE '1999-01-01', TIMESTAMP '1999-01-01 00:00:00.000000'), " +
                    "(4, DATE '2000-01-01', TIMESTAMP '2000-01-01 00:00:00.000000')")
            setLegacyBounds(name, "d", "+10000-01-01", "2000-01-01")
            // Unsigned 19990 sorts between 1999 and 2000, so neither recorded bound exposes it.
            setLegacyBounds(name, "ts", "1999-01-01 00:00:00", "2000-01-01 00:00:00")
            computeActual("INSERT INTO $table VALUES " +
                    "(3, DATE '2000-01-01', TIMESTAMP '2000-01-01 00:00:00.000000'), " +
                    "(5, DATE '2000-06-01', TIMESTAMP '2000-06-01 00:00:00.000000'), " +
                    "(6, DATE '2000-12-31', TIMESTAMP '2000-12-31 23:59:59.999999')")
            assertFileCount(table, 2)
            assertScan("SELECT count(*) FROM $table", rows = 6, splits = 2)
            assertScan("SELECT count(*) FROM $table WHERE d >= DATE '2024-01-01'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $table WHERE ts >= TIMESTAMP '2024-01-01 00:00:00.000000'", rows = 1, splits = 1)

            val actualPath = computeScalar("SELECT \"\$path\" FROM $table WHERE id = 1") as String
            val dateRange = Domain.create(
                    ValueSet.ofRanges(Range.greaterThanOrEqual(DATE, LocalDate.of(2024, 1, 1).toEpochDay())), false)
            assertThat(splitPaths(name, dateRange, "d", footerInspectionEnabled = false)).containsExactly(actualPath)
            assertThat(splitPaths(name, dateRange, "d", maxFooterInspections = 0)).containsExactly(actualPath)
            val timestamp = DucklakeTimestampValues.timestamp("2024-01-01 00:00:00", TIMESTAMP_MICROS)
            val timestampRange = Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(TIMESTAMP_MICROS, timestamp)), false)
            assertThat(splitPaths(name, timestampRange, "ts", footerInspectionEnabled = false)).containsExactly(actualPath)
            assertThat(splitPaths(name, timestampRange, "ts", maxFooterInspections = 0)).containsExactly(actualPath)
        }
        finally {
            tryDropTable(table)
        }
    }

    private fun setLegacyBounds(table: String, column: String, low: String, high: String) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
            connection.prepareStatement(
                    "UPDATE ducklake_file_column_stats s SET min_value=?, max_value=? " +
                            "FROM ducklake_table t, ducklake_column c WHERE s.table_id=t.table_id " +
                            "AND s.column_id=c.column_id AND c.table_id=t.table_id " +
                            "AND t.table_name=? AND c.column_name=? AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL").use { statement ->
                statement.setString(1, low)
                statement.setString(2, high)
                statement.setString(3, table)
                statement.setString(4, column)
                assertThat(statement.executeUpdate()).isEqualTo(1)
            }
        }
    }

    private fun assertIdsInBothEngines(statement: Statement, table: String, filter: String, ids: List<Int>) {
        val trino = computeActual("SELECT id FROM $table $filter ORDER BY id")
        assertThat(trino.materializedRows.map { it.getField(0) }).`as`("Trino: $filter").containsExactlyElementsOf(ids)
        statement.executeQuery("SELECT id FROM ducklake_db.$table $filter ORDER BY id").use { rows ->
            val actual = buildList { while (rows.next()) add(rows.getInt(1)) }
            assertThat(actual).`as`("DuckDB: $filter").containsExactlyElementsOf(ids)
        }
    }

    @Test
    fun trinoWrittenTimestampUnitsAndBoundsAreDuckdbCompatible()
    {
        val table = "test_schema.timestamp_stat_units"
        try {
            computeActual(
                    "CREATE TABLE $table (id INTEGER, ts_ms TIMESTAMP(3), " +
                            "ts_us TIMESTAMP(6), ts_ns TIMESTAMP(9))")
            computeActual(
                    "INSERT INTO $table VALUES " +
                            "(1, TIMESTAMP '2024-01-15 10:30:00.123', " +
                            "TIMESTAMP '2024-01-15 10:30:00.123456', TIMESTAMP '2024-01-15 10:30:00.123456789'), " +
                            "(2, TIMESTAMP '2024-06-30 23:59:59.987', " +
                            "TIMESTAMP '2024-06-30 23:59:59.987654', TIMESTAMP '2024-06-30 23:59:59.987654321')")

            val stats = catalogBounds("timestamp_stat_units")
            assertThat(stats.getValue("ts_ms")).containsExactly(
                    "2024-01-15 10:30:00.123", "2024-06-30 23:59:59.987")
            assertThat(stats.getValue("ts_us")).containsExactly(
                    "2024-01-15 10:30:00.123456", "2024-06-30 23:59:59.987654")
            assertThat(stats.getValue("ts_ns")).containsExactly(
                    "2024-01-15 10:30:00.123456789", "2024-06-30 23:59:59.987654321")

            assertDuckdbPredicatesRetainFile(table)
        }
        finally {
            tryDropTable(table)
        }
    }

    private fun assertDuckdbPredicatesRetainFile(table: String) {
        createDuckdbConnection().use { duck ->
            duck.createStatement().use { statement ->
                for ((column, predicateValue) in mapOf(
                        "ts_ms" to "TIMESTAMP '2024-01-15 10:30:00.123'",
                        "ts_us" to "TIMESTAMP '2024-01-15 10:30:00.123456'",
                        "ts_ns" to "CAST('2024-01-15 10:30:00.123456789' AS TIMESTAMP_NS)")) {
                    statement.executeQuery(
                            "SELECT id FROM ducklake_db.$table WHERE $column = $predicateValue").use { rows ->
                        assertThat(rows.next()).`as`("DuckDB retained file for $column predicate").isTrue()
                        assertThat(rows.getInt(1)).isEqualTo(1)
                        assertThat(rows.next()).isFalse()
                    }
                }
            }
        }
    }

    private fun catalogBounds(tableName: String): Map<String, List<String>> {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
            connection.prepareStatement(
                    "SELECT c.column_name, s.min_value, s.max_value FROM ducklake_file_column_stats s " +
                            "JOIN ducklake_column c ON c.table_id=s.table_id AND c.column_id=s.column_id " +
                            "JOIN ducklake_table t ON t.table_id=s.table_id " +
                            "WHERE t.table_name=? AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL").use { statement ->
                statement.setString(1, tableName)
                statement.executeQuery().use { rows ->
                    val result = linkedMapOf<String, List<String>>()
                    while (rows.next()) {
                        result[rows.getString(1)] = listOf(rows.getString(2), rows.getString(3))
                    }
                    return result
                }
            }
        }
    }
}
