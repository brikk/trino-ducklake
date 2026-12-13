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

import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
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
import java.time.LocalDate

/**
 * Cross-engine regressions pinning DuckDB 2.0.1 Hive temporal grammar, bounds, and timezone
 * semantics for `DATE`, `TIMESTAMP(0/3/6/9)`, and `TIMESTAMPTZ(6)`:
 *  - Rejects leading `+` extended years (`+10000-01-01`, `+5881580-07-10`, `+10000-01-01 00:00:00`)
 *    that Java accepts but DuckDB rejects, while accepting DuckDB's unsigned extended years, BC
 *    syntax, single-digit fields, `epoch`, `24:00:00`, and valid timestamp suffixes.
 *  - Enforces DuckDB's actual finite DATE bounds (`-5877641-06-25` .. `5881580-07-10`) and finite
 *    TIMESTAMP/TIMESTAMP_NS bounds (excluding `±infinity` sentinels) before commit and on legacy
 *    projection while keeping pruning conservative on invalid legacy Hive paths.
 *  - Aligns `TIMESTAMP` (ignores offsets/zones) vs `TIMESTAMPTZ` (applies UTC offsets & IANA
 *    zones, rejects unknown zone names) and sub-second rounding (`TIMESTAMP_S`/`TIMESTAMP_MS`) vs
 *    truncation (`TIMESTAMP(6)`/`TIMESTAMP_NS`).
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeHiveTemporalBoundsAndGrammarCrossEngine : AbstractDucklakeCrossEngineTest() {

    override fun isolatedCatalogName(): String = "hive_temporal_bounds"

    @Test
    fun dateHiveGrammarBoundsAtomicityAndLegacyGuardsMatchDuckdb() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_date_bounds")

        val validCases = listOf(
            1 to ("5881580-07-10" to "+5881580-07-10"),
            2 to ("-5877641-06-25" to "-5877641-06-25"),
            3 to ("5877642-06-25 (BC)" to "-5877641-06-25"),
            4 to ("10000-01-01" to "+10000-01-01"),
            5 to ("-10000-01-01" to "-10000-01-01"),
            6 to ("0001-01-01 (BC)" to "0000-01-01"),
            7 to ("0000-01-01" to "0000-01-01"),
            8 to ("2024-1-5" to "2024-01-05"),
            9 to ("2024%2F01%2F15" to "2024-01-15"),
            10 to ("2024-01-15 10:30:00" to "2024-01-15"),
            11 to ("epoch" to "1970-01-01"),
        )
        val validFiles = validCases.map { (id, pair) ->
            writeParquet(baseDir.resolve("ok_$id").resolve("p=${pair.first}").resolve("ok.parquet"), "SELECT $id AS id")
        }
        val expectedTrinoIso = validCases.map { (id, pair) -> id to pair.second }
        val expectedDuckEpochDays = validCases.map { (id, pair) -> id to LocalDate.parse(pair.second).toEpochDay() }

        for ((regTag, useDuckdb) in listOf("trino" to false, "duckdb" to true)) {
            val tableName = "rv16_date_ok_$regTag"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (p DATE, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                if (useDuckdb) addDuckdbHiveFiles(tableName, validFiles) else addHiveFiles(tableName, validFiles)
                val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as LocalDate).toString() }
                val duckDays = queryDuckdb("SELECT id, datediff('day', DATE '1970-01-01', p) FROM ducklake_db.$table ORDER BY id") {
                    it.getInt(1) to it.getLong(2)
                }
                assertThat(trinoRows).`as`("Trino DATE rows (%s)", regTag).containsExactlyElementsOf(expectedTrinoIso)
                assertThat(duckDays).`as`("DuckDB DATE epoch days (%s)", regTag).containsExactlyElementsOf(expectedDuckEpochDays)

                assertScan("SELECT id FROM $table WHERE p = DATE '1970-01-01'", expectedIds = setOf(11), expectedSplits = 1L)
                assertScan("SELECT id FROM $table WHERE p = DATE '2024-01-15'", expectedIds = setOf(9, 10), expectedSplits = 2L)
                assertScan("SELECT id FROM $table WHERE p = DATE '0000-01-01'", expectedIds = setOf(6, 7), expectedSplits = 2L)
                assertScan("SELECT id FROM $table WHERE p = DATE '10000-01-01'", expectedIds = setOf(4), expectedSplits = 1L)
                assertScan("SELECT id FROM $table WHERE p = DATE '5881580-07-10'", expectedIds = setOf(1), expectedSplits = 1L)
                assertScan("SELECT id FROM $table WHERE p = DATE '-5877641-06-25'", expectedIds = setOf(2, 3), expectedSplits = 2L)

                assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = DATE '10000-01-01'") { it.getInt(1) }.toSet())
                    .isEqualTo(setOf(4))
                assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = DATE '5881580-07-10'") { it.getInt(1) }.toSet())
                    .isEqualTo(setOf(1))
            }
            finally {
                tryDropTable(table)
            }
        }

        // Rejections: DuckDB-invalid DATE forms (including Java-only '+10000-01-01', Trino Int boundaries,
        // and out-of-range dates) + non-representable DuckDB DATE infinities fail atomically before commit.
        val duckdbInvalidDates = listOf(
            "+10000-01-01",
            "+2024-01-15",
            "+5881580-07-10",
            "5881580-07-11",
            "-5877641-06-24",
            "-5877641-06-23",
            "5877642-06-24 (BC)",
            "0000-01-01 (BC)",
            "-0001-01-01 (BC)",
            "2023-02-29",
            "2024-01-15 extra",
            "２０２４-01-15",
        )
        val rejTableName = "rv16_date_rej"
        val rejTable = "test_schema.$rejTableName"
        computeActual("CREATE TABLE $rejTable (p DATE, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            val snapshotBefore = currentSnapshotId()
            for ((idx, bad) in duckdbInvalidDates.withIndex()) {
                val badFile = writeParquet(baseDir.resolve("bad_$idx").resolve("p=$bad").resolve("bad.parquet"), "SELECT ${idx + 50} AS id")
                assertThatThrownBy { addDuckdbHiveFiles(rejTableName, listOf(badFile)) }
                    .`as`("DuckLake must reject DATE '%s'", bad)
                    .isInstanceOf(SQLException::class.java)
                assertTrinoAtomicRefusal(rejTableName, validFiles.last(), badFile, "DATE", bad)
            }
            for ((idx, inf) in listOf("infinity", "-infinity").withIndex()) {
                val infFile = writeParquet(baseDir.resolve("inf_$idx").resolve("p=$inf").resolve("bad.parquet"), "SELECT ${idx + 90} AS id")
                assertTrinoAtomicRefusal(rejTableName, validFiles.last(), infFile, "DATE", inf)
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$rejTableName\$files\"")).isEqualTo(0L)
            assertThat(currentSnapshotId()).isEqualTo(snapshotBefore)
            assertThat(computeScalar("SELECT count(*) FROM $rejTable")).isEqualTo(0L)

            // Legacy invalid Hive DATE path (e.g. pre-fix '+10000-01-01' or '5881580-07-11'):
            // pruning must retain conservatively and projection must fail loudly.
            val seedFile = writeParquet(baseDir.resolve("legacy").resolve("p=2024-01-15").resolve("f.parquet"), "SELECT 1 AS id")
            val badLegacyPath = writeParquet(baseDir.resolve("legacy_bad").resolve("p=+10000-01-01").resolve("f.parquet"), "SELECT 1 AS id")
            addHiveFiles(rejTableName, listOf(seedFile))
            rewriteFilePathAndPartitionValue(rejTableName, seedFile.toString(), badLegacyPath.toString(), "+10000-01-01")
            // Conservative pruning retains the invalid file even under a disjoint predicate, and projection fails loud.
            assertScan("SELECT id FROM $rejTable WHERE p = DATE '1999-01-01'", expectedIds = emptySet(), expectedSplits = 0L, expectFailure = true)
            assertTrinoExceptionThrownBy { computeActual("SELECT id, p FROM $rejTable") }
                .hasErrorCode(GENERIC_INTERNAL_ERROR)
        }
        finally {
            tryDropTable(rejTable)
        }
    }

    @Test
    fun timestampAndTimestamptzHiveExtendedYearsZonesRoundingAndBoundsMatchDuckdb() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_ts_bounds")

        // 1. TIMESTAMP(6) & TIMESTAMPTZ(6): extended years, BC, offsets, IANA zones, 24:00:00, finite bounds.
        val ts6Cases = listOf(
            1 to ("10000-01-01 00:00:00" to "+10000-01-01T00:00"),
            2 to ("10000-01-01 00:00:00+02" to "+10000-01-01T00:00"),
            3 to ("0001-01-01 (BC) 00:00:00" to "0000-01-01T00:00"),
            4 to ("0001-01-01 (BC) 00:00:00+02" to "0000-01-01T00:00"),
            5 to ("2024-01-15 10:30:00+02" to "2024-01-15T10:30"),
            6 to ("2024-01-15 10:30:00 America%2FNew_York" to "2024-01-15T10:30"),
            7 to ("2024-01-15 24:00:00" to "2024-01-16T00:00"),
            8 to ("2024-01-15" to "2024-01-15T00:00"),
            9 to ("2024-1-5 9:5:3" to "2024-01-05T09:05:03"),
            10 to ("2024-01-15 10:30:00.1234569" to "2024-01-15T10:30:00.123456"),
            11 to ("294247-01-10 04:00:54.775806" to "+294247-01-10T04:00:54.775806"),
            12 to ("290309-12-21 (BC) 19:59:05.224192" to "-290308-12-21T19:59:05.224192"),
            13 to ("epoch" to "1970-01-01T00:00"),
        )
        val ts6Files = ts6Cases.map { (id, pair) ->
            writeParquet(baseDir.resolve("ts6_$id").resolve("p=${pair.first}").resolve("ok.parquet"), "SELECT $id AS id")
        }
        for ((regTag, useDuckdb) in listOf("trino" to false, "duckdb" to true)) {
            val tableName = "rv16_ts6_$regTag"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (p TIMESTAMP(6), id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                if (useDuckdb) addDuckdbHiveFiles(tableName, ts6Files) else addHiveFiles(tableName, ts6Files)
                val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to it.getField(1).toString() }
                assertThat(trinoRows).containsExactlyElementsOf(ts6Cases.map { it.first to it.second.second })
                assertScan("SELECT id FROM $table WHERE p = TIMESTAMP '10000-01-01 00:00:00.000000'", setOf(1, 2), 2L)
                assertScan("SELECT id FROM $table WHERE p = TIMESTAMP '2024-01-15 10:30:00.000000'", setOf(5, 6), 2L)
                assertScan("SELECT id FROM $table WHERE p = TIMESTAMP '2024-01-16 00:00:00.000000'", setOf(7), 1L)
                assertScan("SELECT id FROM $table WHERE p = TIMESTAMP '1970-01-01 00:00:00.000000'", setOf(13), 1L)
                assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = TIMESTAMP '10000-01-01 00:00:00'") { it.getInt(1) }.toSet())
                    .isEqualTo(setOf(1, 2))
            }
            finally {
                tryDropTable(table)
            }
        }

        // 2. TIMESTAMPTZ(6): offsets & IANA zones shift to UTC instant; extended years and BC align with DuckDB.
        val tz6Cases = listOf(
            1 to ("10000-01-01 00:00:00+02" to "+9999-12-31T22:00Z"),
            2 to ("0001-01-01 (BC) 00:00:00+02" to "-0001-12-31T22:00Z"),
            3 to ("2024-01-15 10:30:00+02" to "2024-01-15T08:30Z"),
            4 to ("2024-01-15 10:30:00+02:30" to "2024-01-15T08:00Z"),
            5 to ("2024-01-15 10:30:00-05:30:15" to "2024-01-15T16:00:15Z"),
            6 to ("2024-01-15 10:30:00Z" to "2024-01-15T10:30Z"),
            7 to ("2024-01-15 10:30:00 UTC" to "2024-01-15T10:30Z"),
            8 to ("2024-01-15 10:30:00 Etc%2FGMT+5" to "2024-01-15T15:30Z"),
            9 to ("2024-01-15 24:00:00+02" to "2024-01-15T22:00Z"),
            10 to ("epoch" to "1970-01-01T00:00Z"),
        )
        val tz6Files = tz6Cases.map { (id, pair) ->
            writeParquet(baseDir.resolve("tz6_$id").resolve("p=${pair.first}").resolve("ok.parquet"), "SELECT $id AS id")
        }
        for ((regTag, useDuckdb) in listOf("trino" to false, "duckdb" to true)) {
            val tableName = "rv16_tz6_$regTag"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (p TIMESTAMP(6) WITH TIME ZONE, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                if (useDuckdb) addDuckdbHiveFiles(tableName, tz6Files) else addHiveFiles(tableName, tz6Files)
                val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as java.time.ZonedDateTime).toInstant().toString() }
                assertThat(trinoRows).containsExactlyElementsOf(
                    tz6Cases.map { it.first to it.second.second.removePrefix("+").let { s -> if (s.endsWith("Z")) formatInstant(s) else s } },
                )
                assertScan("SELECT id FROM $table WHERE p = TIMESTAMP '2024-01-15 15:30:00.000000 UTC'", setOf(8), 1L)
                assertScan("SELECT id FROM $table WHERE p = TIMESTAMP '2024-01-15 08:30:00.000000 UTC'", setOf(3), 1L)
                assertScan("SELECT id FROM $table WHERE p = TIMESTAMP '9999-12-31 22:00:00.000000 UTC'", setOf(1), 1L)
                assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = TIMESTAMPTZ '2024-01-15 15:30:00+00'") { it.getInt(1) }.toSet())
                    .isEqualTo(setOf(8))
            }
            finally {
                tryDropTable(table)
            }
        }

        // 3. TIMESTAMP(0) [TIMESTAMP_S], TIMESTAMP(3) [TIMESTAMP_MS], TIMESTAMP(9) [TIMESTAMP_NS] precision/bounds.
        val subsecFiles = listOf(
            writeParquet(baseDir.resolve("s_1").resolve("p=2024-01-15 10:30:00.5").resolve("ok.parquet"), "SELECT 1 AS id"),
            writeParquet(baseDir.resolve("s_2").resolve("p=1969-12-31 23:59:59.5").resolve("ok.parquet"), "SELECT 2 AS id"),
            writeParquet(baseDir.resolve("s_3").resolve("p=2024-01-15 10:30:00.1235").resolve("ok.parquet"), "SELECT 3 AS id"),
        )
        val ts0Table = "test_schema.rv16_ts0"
        computeActual("CREATE TABLE $ts0Table (p TIMESTAMP(0), id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addHiveFiles("rv16_ts0", subsecFiles)
            val rows = computeActual("SELECT id, p FROM $ts0Table ORDER BY id")
                .materializedRows.map { (it.getField(0) as Int) to it.getField(1).toString() }
            assertThat(rows).containsExactly(
                1 to "2024-01-15T10:30:01",
                2 to "1969-12-31T23:59:59",
                3 to "2024-01-15T10:30",
            )
            val duckRows = queryDuckdb("SELECT id, p::VARCHAR FROM ducklake_db.$ts0Table ORDER BY id") { it.getInt(1) to it.getString(2) }
            assertThat(duckRows).containsExactly(
                1 to "2024-01-15 10:30:01",
                2 to "1969-12-31 23:59:59",
                3 to "2024-01-15 10:30:00",
            )
        }
        finally {
            tryDropTable(ts0Table)
        }

        val ts9Table = "test_schema.rv16_ts9"
        computeActual("CREATE TABLE $ts9Table (p TIMESTAMP(9), id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            val nsOk = listOf(
                writeParquet(baseDir.resolve("ns_1").resolve("p=2262-04-11 23:47:16.854775806").resolve("ok.parquet"), "SELECT 1 AS id"),
                writeParquet(baseDir.resolve("ns_2").resolve("p=1677-09-21 00:12:43.145224192").resolve("ok.parquet"), "SELECT 2 AS id"),
            )
            addHiveFiles("rv16_ts9", nsOk)
            val duckNs = queryDuckdb("SELECT id, p::VARCHAR FROM ducklake_db.$ts9Table ORDER BY id") { it.getInt(1) to it.getString(2) }
            assertThat(duckNs).containsExactly(
                1 to "2262-04-11 23:47:16.854775806",
                2 to "1677-09-21 00:12:43.145224192",
            )
            for (badNs in listOf("2262-04-11 23:47:16.854775807", "1677-09-21 00:12:43.145224193", "10000-01-01 00:00:00")) {
                val f = writeParquet(baseDir.resolve("ns_bad_${badNs.hashCode()}").resolve("p=$badNs").resolve("bad.parquet"), "SELECT 9 AS id")
                assertTrinoAtomicRefusal("rv16_ts9", nsOk.first(), f, "TIMESTAMP(9)", badNs)
            }
        }
        finally {
            tryDropTable(ts9Table)
        }

        // 4. Rejections on TIMESTAMP(6) and TIMESTAMPTZ(6) (leading '+', ±infinity sentinels, bad offset/zone).
        val tsRejects = listOf(
            "+10000-01-01 00:00:00",
            "+10000-01-01 00:00:00+00",
            "+2024-01-15 00:00:00",
            "0000-01-01 (BC) 00:00:00",
            "294247-01-10 04:00:54.775807",
            "290309-12-21 (BC) 19:59:05.224193",
            "2024-01-15 10:30:00+2",
            "2024-01-15 10:30:00z",
            "2024-01-15t10:30:00",
            "2024-01-15 24:00:01",
        )
        for ((tag, trinoType) in listOf(
            "ts6_rej" to "TIMESTAMP(6)",
            "tz6_rej" to "TIMESTAMP(6) WITH TIME ZONE",
        )) {
            val tableName = "rv16_$tag"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (p $trinoType, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                val snap = currentSnapshotId()
                for ((idx, bad) in tsRejects.withIndex()) {
                    val badFile = writeParquet(baseDir.resolve("${tag}_$idx").resolve("p=$bad").resolve("bad.parquet"), "SELECT ${idx + 1} AS id")
                    assertThatThrownBy { addDuckdbHiveFiles(tableName, listOf(badFile)) }
                        .`as`("DuckLake must reject %s '%s'", trinoType, bad)
                        .isInstanceOf(SQLException::class.java)
                    assertTrinoAtomicRefusal(tableName, ts6Files.last(), badFile, trinoType, bad)
                }
                if (tag == "tz6_rej") {
                    for ((idx, namedZone) in listOf(
                        "2024-01-15 10:30:00 America%2FNew_York",
                        "2024-01-15 10:30:00 Not%2FA_Zone",
                    ).withIndex()) {
                        val namedFile = writeParquet(
                            baseDir.resolve("${tag}_named_$idx").resolve("p=$namedZone").resolve("bad.parquet"),
                            "SELECT ${idx + 1} AS id",
                        )
                        assertTrinoExceptionThrownBy { addHiveFiles(tableName, listOf(namedFile)) }
                            .`as`("Trino add_files must refuse named TIMESTAMPTZ zone '%s' as NOT_SUPPORTED", namedZone)
                            .hasErrorCode(NOT_SUPPORTED)
                    }
                }
                assertThat(computeScalar("SELECT count(*) FROM \"$tableName\$files\"")).isEqualTo(0L)
                assertThat(currentSnapshotId()).isEqualTo(snap)

                // Legacy invalid '+10000-01-01 00:00:00' Hive path fails loudly on projection.
                val seedLiteral = if (tag == "tz6_rej") "2024-01-15 00:00:00+00" else "2024-01-15 00:00:00"
                val seed = writeParquet(baseDir.resolve("${tag}_seed").resolve("p=$seedLiteral").resolve("f.parquet"), "SELECT 1 AS id")
                val badLegacy = writeParquet(baseDir.resolve("${tag}_lbad").resolve("p=+10000-01-01 00:00:00").resolve("f.parquet"), "SELECT 1 AS id")
                addHiveFiles(tableName, listOf(seed))
                rewriteFilePathAndPartitionValue(tableName, seed.toString(), badLegacy.toString(), "+10000-01-01 00:00:00")
                assertTrinoExceptionThrownBy { computeActual("SELECT id, p FROM $table") }
                    .hasErrorCode(GENERIC_INTERNAL_ERROR)
            }
            finally {
                tryDropTable(table)
            }
        }
    }

    private fun formatInstant(iso: String): String =
        java.time.OffsetDateTime.parse(iso).toInstant().toString()

    private fun rewriteFilePathAndPartitionValue(tableName: String, oldPath: String, newPath: String, newPartVal: String) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.prepareStatement(
                "UPDATE ducklake_file_partition_value SET partition_value = ? " +
                    "WHERE data_file_id IN (SELECT df.data_file_id FROM ducklake_data_file df " +
                    "JOIN ducklake_table t ON t.table_id = df.table_id " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.path = ?)",
            ).use { ps ->
                ps.setString(1, newPartVal)
                ps.setString(2, tableName)
                ps.setString(3, oldPath)
                assertThat(ps.executeUpdate()).isEqualTo(1)
            }
            conn.prepareStatement(
                "UPDATE ducklake_data_file SET path = ? " +
                    "WHERE path = ? AND table_id IN (SELECT table_id FROM ducklake_table WHERE table_name = ? AND end_snapshot IS NULL)",
            ).use { ps ->
                ps.setString(1, newPath)
                ps.setString(2, oldPath)
                ps.setString(3, tableName)
                assertThat(ps.executeUpdate()).isEqualTo(1)
            }
        }
    }

    private fun assertTrinoAtomicRefusal(tableName: String, validFile: Path, badFile: Path, typeLabel: String, rawValue: String) {
        assertTrinoExceptionThrownBy { addHiveFiles(tableName, listOf(badFile)) }
            .`as`("Trino add_files must reject %s '%s'", typeLabel, rawValue)
            .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            .hasMessageContaining("Invalid hive partition value")
        for (batch in listOf(listOf(validFile, badFile), listOf(badFile, validFile))) {
            assertTrinoExceptionThrownBy { addHiveFiles(tableName, batch) }
                .`as`("Mixed batch must fail atomically for %s '%s'", typeLabel, rawValue)
                .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                .hasMessageContaining("Invalid hive partition value")
        }
    }

    private fun currentSnapshotId(): Long {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery("SELECT MAX(snapshot_id) FROM ducklake_snapshot").use { rs ->
                    assertThat(rs.next()).isTrue()
                    return rs.getLong(1)
                }
            }
        }
    }

    private fun addHiveFiles(tableName: String, paths: List<Path>) {
        val arrayLiteral = paths.joinToString(", ") { "'${it.toAbsolutePath()}'" }
        computeActual(
            "CALL ducklake.system.add_files(schema_name => 'test_schema', table_name => '$tableName', " +
                "files => ARRAY[$arrayLiteral], hive_partitioning => true)",
        )
    }

    private fun addDuckdbHiveFiles(tableName: String, paths: List<Path>) {
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                for (path in paths) {
                    stmt.execute(
                        "CALL ducklake_add_data_files('ducklake_db', '$tableName', '${path.toAbsolutePath()}', " +
                            "schema => 'test_schema', hive_partitioning => true)",
                    )
                }
            }
        }
    }

    private fun <T> queryDuckdb(sql: String, mapRow: (java.sql.ResultSet) -> T): List<T> =
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.executeQuery(sql).use { rs ->
                    buildList {
                        while (rs.next()) {
                            add(mapRow(rs))
                        }
                    }
                }
            }
        }

    private fun writeParquet(target: Path, selectSql: String): Path {
        Files.createDirectories(target.parent)
        val absolute = target.toAbsolutePath()
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.execute("COPY ($selectSql) TO '$absolute' (FORMAT PARQUET)")
            }
        }
        return absolute
    }

    private fun assertScan(sql: String, expectedIds: Set<Int>, expectedSplits: Long, expectFailure: Boolean = false) {
        if (expectFailure) {
            assertTrinoExceptionThrownBy { computeActual(sql) }.hasErrorCode(GENERIC_INTERNAL_ERROR)
            return
        }
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("rows of %s", sql).isEqualTo(expectedIds)
        val scans = runner.coordinator.queryManager.getFullQueryInfo(result.queryId())
            .queryStats
            .operatorSummaries
            .filter { it.operatorType == "ScanFilterAndProjectOperator" || it.operatorType == "TableScanOperator" }
        val drivers = scans.sumOf { it.totalDrivers }
        val bytesRead = scans.sumOf { it.physicalInputDataSize.toBytes() }
        val scanned = if (drivers == 1L && bytesRead == 0L) 0L else drivers
        assertThat(scanned).`as`("splits scanned by %s", sql).isEqualTo(expectedSplits)
    }
}
