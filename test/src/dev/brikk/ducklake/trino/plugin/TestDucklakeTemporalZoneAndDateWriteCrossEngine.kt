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

import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.sql.SQLException
import java.time.Instant
import java.time.LocalDate
import java.time.ZonedDateTime

/**
 * Cross-engine regressions for:
 *  1. DuckDB 2.0.1 `TIMESTAMPTZ` Hive zone semantics: rule-independent fixed numeric offsets/`Z`,
 *     fixed `UTC`/`GMT`/`Etc/GMT` aliases, custom `UTC±...` (`UTC+05:30` -> `Etc/GMT-5`), and
 *     custom `GMT±...` (`GMT+05:30` -> `+05:30`) across UTC and non-UTC DuckDB sessions; explicit
 *     `NOT_SUPPORTED` refusal for region/named zones (including tzdata-divergent 2027
 *     `Africa/Casablanca` and `America/Vancouver`, `America/New_York`, `america/new_york`, `pst`)
 *     and zone-less `TIMESTAMPTZ` Hive paths (with conservative pruning on DuckDB-registered
 *     legacy paths and zero wrong persisted catalog values/files/snapshots).
 *  2. Pre-write refusal of DuckDB `DATE` `±infinity` sentinels (`5881580-07-11`, `-5877641-06-24`)
 *     and `Int.MIN_VALUE` (`-5877641-06-23`) across identity-partitioned, unpartitioned, nested
 *     (`ROW`/`ARRAY`/`MAP`), and `UPDATE` Parquet writes (0 files, 0 snapshots) with adjacent
 *     finite controls (`-5877641-06-25`, `5881580-07-10`).
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeTemporalZoneAndDateWriteCrossEngine : AbstractDucklakeCrossEngineTest() {

    override fun isolatedCatalogName(): String = "temporal-zone-date-write-cross-engine"

    @Test
    fun timestamptzFixedOffsetsMatchDuckdbAcrossNonUtcSessionsAndRegionOrZoneLessRefused() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_tz_icu_nonutc")
        val explicitFixedCases = listOf(
            // DuckDB ICU maps UTC+05:30 -> Etc/GMT-5 (+5h, NOT +5h30m!), whereas GMT+05:30 parses full +05:30.
            1 to Triple("2024-01-15 12:00:00 UTC+05:30", "2024-01-15T07:00:00Z", "2024-01-15 07:00:00+00"),
            2 to Triple("2024-01-15 12:00:00 UTC-05:30", "2024-01-15T17:00:00Z", "2024-01-15 17:00:00+00"),
            3 to Triple("2024-01-15 12:00:00 GMT+05:30", "2024-01-15T06:30:00Z", "2024-01-15 06:30:00+00"),
            4 to Triple("2024-01-15 12:00:00 gmt-05:30", "2024-01-15T17:30:00Z", "2024-01-15 17:30:00+00"),
            5 to Triple("2024-01-15 12:00:00 etc%2Fgmt+5", "2024-01-15T17:00:00Z", "2024-01-15 17:00:00+00"),
            6 to Triple("2024-01-15 12:00:00 ETC%2FGMT-5", "2024-01-15T07:00:00Z", "2024-01-15 07:00:00+00"),
            7 to Triple("2024-01-15 12:00:00 utc", "2024-01-15T12:00:00Z", "2024-01-15 12:00:00+00"),
            8 to Triple("2024-01-15 12:00:00 etc%2Futc", "2024-01-15T12:00:00Z", "2024-01-15 12:00:00+00"),
            9 to Triple("2024-01-15 12:00:00 gmt", "2024-01-15T12:00:00Z", "2024-01-15 12:00:00+00"),
            10 to Triple("2024-01-15 12:00:00+05:30", "2024-01-15T06:30:00Z", "2024-01-15 06:30:00+00"),
            // Equivalent explicit-offset controls for the 2027 Casablanca & Vancouver instants.
            11 to Triple("2027-03-15 12:00:00+00", "2027-03-15T12:00:00Z", "2027-03-15 12:00:00+00"),
            12 to Triple("2027-01-15 12:00:00-07:00", "2027-01-15T19:00:00Z", "2027-01-15 19:00:00+00"),
            13 to Triple("epoch", "1970-01-01T00:00:00Z", "1970-01-01 00:00:00+00"),
        )
        val explicitFiles = explicitFixedCases.map { (id, triple) ->
            writeParquet(baseDir.resolve("exp_$id").resolve("tz=${triple.first}").resolve("ok.parquet"), "SELECT $id AS id")
        }

        // Same files registered by Trino OR by DuckDB under a non-UTC session must agree across UTC, New York, and Tokyo.
        for ((tag, useDuckdb) in listOf("trino" to false, "duckdb_ny" to true)) {
            val tableName = "rv16_tz_fixed_$tag"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (tz TIMESTAMP(6) WITH TIME ZONE, id INTEGER) WITH (partitioned_by = ARRAY['tz'])")
            try {
                if (useDuckdb) {
                    addDuckdbHiveFilesWithSessionTz(tableName, explicitFiles, "America/New_York")
                } else {
                    addHiveFiles(tableName, explicitFiles)
                }

                val trinoRows = computeActual("SELECT id, tz FROM $table ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as ZonedDateTime).toInstant().toString() }
                assertThat(trinoRows).containsExactlyElementsOf(explicitFixedCases.map { it.first to it.second.second })

                // Pruning on fixed offsets and fixed UTC/GMT/Etc aliases matches exact UTC instants.
                assertScan("SELECT id FROM $table WHERE tz = TIMESTAMP '2024-01-15 07:00:00.000000 UTC'", setOf(1, 6), 2L)
                assertScan("SELECT id FROM $table WHERE tz = TIMESTAMP '2024-01-15 06:30:00.000000 UTC'", setOf(3, 10), 2L)
                assertScan("SELECT id FROM $table WHERE tz = TIMESTAMP '2024-01-15 17:00:00.000000 UTC'", setOf(2, 5), 2L)
                assertScan("SELECT id FROM $table WHERE tz = TIMESTAMP '2024-01-15 12:00:00.000000 UTC'", setOf(7, 8, 9), 3L)
                assertScan("SELECT id FROM $table WHERE tz = TIMESTAMP '2027-03-15 12:00:00.000000 UTC'", setOf(11), 1L)
                assertScan("SELECT id FROM $table WHERE tz = TIMESTAMP '2027-01-15 19:00:00.000000 UTC'", setOf(12), 1L)
                assertScan("SELECT id FROM $table WHERE tz = TIMESTAMP '2024-01-15 00:00:00.000000 UTC'", emptySet(), 0L)

                // Verify catalog persisted partition_value matches canonical DuckDB UTC+00 spelling.
                val persisted = storedPartitionValuesByPath(tableName)
                for ((id, triple) in explicitFixedCases) {
                    val path = explicitFiles[id - 1].toAbsolutePath().toString()
                    assertThat(persisted[path])
                        .`as`("Catalog partition_value for %s (%s)", tag, triple.first)
                        .isEqualTo(triple.third)
                }

                // Verify DuckDB reads identical instants across UTC, America/New_York, and Asia/Tokyo sessions.
                for (sessionTz in listOf("UTC", "America/New_York", "Asia/Tokyo")) {
                    val duckEpochUs = queryDuckdbWithSessionTz(
                        sessionTz,
                        "SELECT id, epoch_us(tz) FROM ducklake_db.$table ORDER BY id",
                    ) { it.getInt(1) to it.getLong(2) }
                    val expectedEpochUs = explicitFixedCases.map { (id, triple) ->
                        val inst = Instant.parse(triple.second)
                        id to (inst.epochSecond * 1_000_000L + inst.nano / 1_000L)
                    }
                    assertThat(duckEpochUs)
                        .`as`("DuckDB (%s) vs Trino (%s) mismatch", sessionTz, tag)
                        .containsExactlyElementsOf(expectedEpochUs)
                }
            }
            finally {
                tryDropTable(table)
            }
        }

        // Invalid custom UTC/GMT/Etc offset forms rejected by BOTH DuckDB and Trino before commit.
        val invalidZoneTableName = "rv16_tz_fixed_bad"
        val invalidZoneTable = "test_schema.$invalidZoneTableName"
        computeActual("CREATE TABLE $invalidZoneTable (tz TIMESTAMP(6) WITH TIME ZONE, id INTEGER) WITH (partitioned_by = ARRAY['tz'])")
        try {
            val snap = currentSnapshotId()
            for ((idx, bad) in listOf(
                "2024-01-15 12:00:00 utc+05:30",
                "2024-01-15 12:00:00 UTC+15",
                "2024-01-15 12:00:00 UTC-13",
                "2024-01-15 12:00:00 GMT+24",
                "2024-01-15 12:00:00 GMT+05:60",
                "2024-01-15 12:00:00 Etc%2FGMT+13",
                "2024-01-15 12:00:00 Etc%2FGMT-15",
                "2024-01-15 12:00:00 Etc%2FGMT+05",
            ).withIndex()) {
                val badFile = writeParquet(baseDir.resolve("bad_tz_$idx").resolve("tz=$bad").resolve("bad.parquet"), "SELECT 1 AS id")
                assertThatThrownBy { addDuckdbHiveFilesWithSessionTz(invalidZoneTableName, listOf(badFile), "America/New_York") }
                    .`as`("DuckDB must reject invalid TIMESTAMPTZ offset zone '%s'", bad)
                    .isInstanceOf(SQLException::class.java)
                assertTrinoAtomicInvalidRefusal(invalidZoneTableName, explicitFiles.first(), badFile, bad)
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$invalidZoneTableName\$files\"")).isEqualTo(0L)
            assertThat(currentSnapshotId()).isEqualTo(snap)
        }
        finally {
            tryDropTable(invalidZoneTable)
        }

        // Named/region TIMESTAMPTZ Hive zones (including tzdata-divergent 2027 Africa/Casablanca and
        // America/Vancouver, plus America/New_York, america/new_york, pst) MUST be refused loudly as
        // NOT_SUPPORTED before commit (0 files, 0 snapshots, no wrong UTC catalog row) and on
        // projection of DuckDB-registered files, while pruning conservatively retains them.
        val regionTableName = "rv16_tz_region_refused"
        val regionTable = "test_schema.$regionTableName"
        computeActual("CREATE TABLE $regionTable (tz TIMESTAMP(6) WITH TIME ZONE, id INTEGER) WITH (partitioned_by = ARRAY['tz'])")
        try {
            val snapBefore = currentSnapshotId()
            val filesBefore = countParquetFilesInDataDir()
            val casablancaFile = writeParquet(
                baseDir.resolve("reg_casa").resolve("tz=2027-03-15 12:00:00 Africa%2FCasablanca").resolve("f.parquet"),
                "SELECT 1 AS id",
            )
            val vancouverFile = writeParquet(
                baseDir.resolve("reg_van").resolve("tz=2027-01-15 12:00:00 America%2FVancouver").resolve("f.parquet"),
                "SELECT 2 AS id",
            )
            val nyLowerFile = writeParquet(
                baseDir.resolve("reg_ny_lo").resolve("tz=2024-01-15 12:00:00 america%2Fnew_york").resolve("f.parquet"),
                "SELECT 3 AS id",
            )
            val nyFile = writeParquet(
                baseDir.resolve("reg_ny").resolve("tz=2024-01-15 12:00:00 America%2FNew_York").resolve("f.parquet"),
                "SELECT 4 AS id",
            )
            val pstFile = writeParquet(
                baseDir.resolve("reg_pst").resolve("tz=2024-01-15 12:00:00 pst").resolve("f.parquet"),
                "SELECT 5 AS id",
            )
            val regionFiles = listOf(
                "Africa/Casablanca" to casablancaFile,
                "America/Vancouver" to vancouverFile,
                "america/new_york" to nyLowerFile,
                "America/New_York" to nyFile,
                "pst" to pstFile,
            )
            for ((label, badFile) in regionFiles) {
                assertTrinoExceptionThrownBy { addHiveFiles(regionTableName, listOf(badFile)) }
                    .`as`("Trino add_files must refuse named/region TIMESTAMPTZ zone '%s' as unsupported", label)
                    .hasErrorCode(NOT_SUPPORTED)
                for (batch in listOf(listOf(explicitFiles.first(), badFile), listOf(badFile, explicitFiles.first()))) {
                    assertTrinoExceptionThrownBy { addHiveFiles(regionTableName, batch) }
                        .`as`("Mixed batch with named/region zone '%s' must fail atomically", label)
                        .hasErrorCode(NOT_SUPPORTED)
                }
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$regionTableName\$files\"")).isEqualTo(0L)
            assertThat(storedPartitionValuesByPath(regionTableName)).isEmpty()
            assertThat(currentSnapshotId()).isEqualTo(snapBefore)
            assertThat(countParquetFilesInDataDir()).isEqualTo(filesBefore)

            // DuckDB registers the exact same Casablanca + Vancouver files under its pinned ICU tzdata.
            addDuckdbHiveFilesWithSessionTz(regionTableName, listOf(casablancaFile, vancouverFile), "America/New_York")
            // Conservative pruning: count(*) retains both files; neither DuckDB's nor JDK 25's instant
            // filters silently prune them — projection fails loudly with NOT_SUPPORTED instead.
            assertThat(computeScalar("SELECT count(*) FROM $regionTable")).isEqualTo(2L)
            assertTrinoExceptionThrownBy { computeActual("SELECT id, tz FROM $regionTable") }
                .hasErrorCode(NOT_SUPPORTED)
            for (probeUtc in listOf(
                "2027-03-15 12:00:00.000000 UTC", // DuckDB ICU Casablanca
                "2027-03-15 11:00:00.000000 UTC", // JDK 25 tzdb Casablanca
                "2027-01-15 19:00:00.000000 UTC", // DuckDB ICU Vancouver
                "2027-01-15 20:00:00.000000 UTC", // JDK 25 tzdb Vancouver
            )) {
                assertTrinoExceptionThrownBy {
                    computeActual("SELECT id, tz FROM $regionTable WHERE tz = TIMESTAMP '$probeUtc'")
                }.`as`("Conservative pruning must retain Casablanca/Vancouver for filter %s and fail on projection", probeUtc)
                    .hasErrorCode(NOT_SUPPORTED)
            }
        }
        finally {
            tryDropTable(regionTable)
        }

        // Zone-less TIMESTAMPTZ Hive paths are session-timezone-dependent in DuckDB; Trino must refuse loudly
        // as NOT_SUPPORTED on registration (atomically) and on projection of DuckDB-registered files, while
        // pruning conservatively retains them rather than assuming UTC.
        val zonelessTableName = "rv16_tz_zoneless"
        val zonelessTable = "test_schema.$zonelessTableName"
        computeActual("CREATE TABLE $zonelessTable (tz TIMESTAMP(6) WITH TIME ZONE, id INTEGER) WITH (partitioned_by = ARRAY['tz'])")
        try {
            val snapBefore = currentSnapshotId()
            val zonelessFiles = listOf(
                "2024-01-15 12:00:00",
                "2024-01-15",
                "2024-01-15 12:00:00 ",
            ).mapIndexed { idx, raw ->
                raw to writeParquet(baseDir.resolve("zless_$idx").resolve("tz=$raw").resolve("z.parquet"), "SELECT ${idx + 1} AS id")
            }
            for ((raw, badFile) in zonelessFiles) {
                assertTrinoExceptionThrownBy { addHiveFiles(zonelessTableName, listOf(badFile)) }
                    .`as`("Trino add_files must refuse zone-less TIMESTAMPTZ '%s' as unsupported", raw)
                    .hasErrorCode(NOT_SUPPORTED)
                for (batch in listOf(listOf(explicitFiles.first(), badFile), listOf(badFile, explicitFiles.first()))) {
                    assertTrinoExceptionThrownBy { addHiveFiles(zonelessTableName, batch) }
                        .`as`("Mixed batch with zone-less TIMESTAMPTZ '%s' must fail atomically", raw)
                        .hasErrorCode(NOT_SUPPORTED)
                }
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$zonelessTableName\$files\"")).isEqualTo(0L)
            assertThat(currentSnapshotId()).isEqualTo(snapBefore)

            val zlessFile = zonelessFiles.first().second
            addDuckdbHiveFilesWithSessionTz(zonelessTableName, listOf(zlessFile), "America/New_York")
            assertThat(computeScalar("SELECT count(*) FROM $zonelessTable")).isEqualTo(1L)
            assertTrinoExceptionThrownBy { computeActual("SELECT id, tz FROM $zonelessTable") }
                .hasErrorCode(NOT_SUPPORTED)
            assertTrinoExceptionThrownBy {
                computeActual("SELECT id, tz FROM $zonelessTable WHERE tz = TIMESTAMP '2024-01-15 12:00:00.000000 UTC'")
            }.hasErrorCode(NOT_SUPPORTED)
            assertTrinoExceptionThrownBy {
                computeActual("SELECT id, tz FROM $zonelessTable WHERE tz = TIMESTAMP '2024-01-15 17:00:00.000000 UTC'")
            }.hasErrorCode(NOT_SUPPORTED)
        }
        finally {
            tryDropTable(zonelessTable)
        }
    }

    @Test
    fun dateWritesRejectDuckdbInfinitySentinelsBeforeWriteAndAcceptAdjacentFiniteBounds() {
        val sentinels = listOf(
            "5881580-07-11", // Int.MAX_VALUE: DuckDB DATE +infinity sentinel
            "-5877641-06-24", // Int.MIN_VALUE + 1: DuckDB DATE -infinity sentinel
            "-5877641-06-23", // Int.MIN_VALUE: below DuckDB DATE -infinity
        )
        val finiteMin = LocalDate.of(-5877641, 6, 25)
        val finiteMax = LocalDate.of(5881580, 7, 10)

        // 1. Identity-partitioned DATE writes: reject sentinels before any file or snapshot; accept adjacent finite bounds.
        val partName = "rv16_date_write_part"
        val partTable = "test_schema.$partName"
        computeActual("CREATE TABLE $partTable (d DATE, id INTEGER) WITH (partitioned_by = ARRAY['d'])")
        try {
            val snapBefore = currentSnapshotId()
            val filesBefore = countParquetFilesInDataDir()
            for (bad in sentinels) {
                assertTrinoExceptionThrownBy {
                    computeActual("INSERT INTO $partTable VALUES (DATE '$bad', 1)")
                }.`as`("Partitioned DATE INSERT must reject sentinel '%s'", bad)
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                assertTrinoExceptionThrownBy {
                    computeActual("INSERT INTO $partTable VALUES (DATE '2024-01-15', 1), (DATE '$bad', 2)")
                }.`as`("Mixed partitioned DATE INSERT must fail atomically on '%s'", bad)
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$partName\$files\"")).isEqualTo(0L)
            assertThat(currentSnapshotId()).isEqualTo(snapBefore)
            assertThat(countParquetFilesInDataDir()).isEqualTo(filesBefore)

            computeActual("INSERT INTO $partTable VALUES (DATE '-5877641-06-25', 1), (DATE '5881580-07-10', 2)")
            val trinoRows = computeActual("SELECT id, d FROM $partTable ORDER BY id")
                .materializedRows.map { it.getField(0) to it.getField(1) }
            assertThat(trinoRows).containsExactly(1 to finiteMin, 2 to finiteMax)
            val duckRows = queryDuckdbWithSessionTz(
                "UTC",
                "SELECT id, CAST(d AS VARCHAR), isfinite(d) FROM ducklake_db.$partTable ORDER BY id",
            ) { Triple(it.getInt(1), it.getString(2), it.getBoolean(3)) }
            assertThat(duckRows).containsExactly(
                Triple(1, "5877642-06-25 (BC)", true),
                Triple(2, "5881580-07-10", true),
            )
        }
        finally {
            tryDropTable(partTable)
        }

        // 2. General unpartitioned Parquet DATE writes (top-level + UPDATE): reject sentinels before any file/snapshot.
        val unpartName = "rv16_date_write_unpart"
        val unpartTable = "test_schema.$unpartName"
        computeActual("CREATE TABLE $unpartTable (id INTEGER, d DATE)")
        try {
            val snapBefore = currentSnapshotId()
            val filesBefore = countParquetFilesInDataDir()
            for (bad in sentinels) {
                assertTrinoExceptionThrownBy {
                    computeActual("INSERT INTO $unpartTable VALUES (1, DATE '$bad')")
                }.`as`("Unpartitioned Parquet DATE INSERT must reject sentinel '%s'", bad)
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                assertTrinoExceptionThrownBy {
                    computeActual("INSERT INTO $unpartTable VALUES (1, DATE '2024-01-15'), (2, DATE '$bad')")
                }.`as`("Mixed unpartitioned DATE INSERT must fail atomically on '%s'", bad)
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$unpartName\$files\"")).isEqualTo(0L)
            assertThat(currentSnapshotId()).isEqualTo(snapBefore)
            assertThat(countParquetFilesInDataDir()).isEqualTo(filesBefore)

            computeActual("INSERT INTO $unpartTable VALUES (1, DATE '-5877641-06-25'), (2, DATE '5881580-07-10')")
            val trinoRows = computeActual("SELECT id, d FROM $unpartTable ORDER BY id")
                .materializedRows.map { it.getField(0) to it.getField(1) }
            assertThat(trinoRows).containsExactly(1 to finiteMin, 2 to finiteMax)
            val duckRows = queryDuckdbWithSessionTz(
                "UTC",
                "SELECT id, CAST(d AS VARCHAR), isfinite(d) FROM ducklake_db.$unpartTable ORDER BY id",
            ) { Triple(it.getInt(1), it.getString(2), it.getBoolean(3)) }
            assertThat(duckRows).containsExactly(
                Triple(1, "5877642-06-25 (BC)", true),
                Triple(2, "5881580-07-10", true),
            )

            val snapBeforeUpdate = currentSnapshotId()
            val dataFilesBeforeUpdate = countDataParquetFilesInDataDir()
            val catalogFilesBeforeUpdate = computeScalar("SELECT count(*) FROM \"$unpartName\$files\"")
            assertTrinoExceptionThrownBy {
                computeActual("UPDATE $unpartTable SET d = DATE '5881580-07-11' WHERE id = 1")
            }.hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
            assertThat(currentSnapshotId()).isEqualTo(snapBeforeUpdate)
            assertThat(computeScalar("SELECT count(*) FROM \"$unpartName\$files\"")).isEqualTo(catalogFilesBeforeUpdate)
            assertThat(countDataParquetFilesInDataDir()).isEqualTo(dataFilesBeforeUpdate)
            val rowsAfterFailedUpdate = computeActual("SELECT id, d FROM $unpartTable ORDER BY id")
                .materializedRows.map { it.getField(0) to it.getField(1) }
            assertThat(rowsAfterFailedUpdate).containsExactly(1 to finiteMin, 2 to finiteMax)
        }
        finally {
            tryDropTable(unpartTable)
        }

        // 3. Nested DATE inside ROW / ARRAY / MAP: reject sentinels before any file/snapshot; accept adjacent finite bounds.
        val nestedName = "rv16_date_write_nested"
        val nestedTable = "test_schema.$nestedName"
        computeActual("CREATE TABLE $nestedTable (id INTEGER, r ROW(d DATE), a ARRAY(DATE), m MAP(INTEGER, DATE))")
        try {
            val snapBefore = currentSnapshotId()
            val filesBefore = countParquetFilesInDataDir()
            for (badSql in listOf(
                "INSERT INTO $nestedTable VALUES (1, ROW(DATE '5881580-07-11'), NULL, NULL)",
                "INSERT INTO $nestedTable VALUES (2, NULL, ARRAY[DATE '-5877641-06-24'], NULL)",
                "INSERT INTO $nestedTable VALUES (3, NULL, NULL, MAP(ARRAY[1], ARRAY[DATE '-5877641-06-23']))",
            )) {
                assertTrinoExceptionThrownBy { computeActual(badSql) }
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$nestedName\$files\"")).isEqualTo(0L)
            assertThat(currentSnapshotId()).isEqualTo(snapBefore)
            assertThat(countParquetFilesInDataDir()).isEqualTo(filesBefore)

            computeActual(
                "INSERT INTO $nestedTable VALUES " +
                    "(1, ROW(DATE '-5877641-06-25'), ARRAY[DATE '5881580-07-10', NULL], MAP(ARRAY[1], ARRAY[DATE '-5877641-06-25'])), " +
                    "(2, NULL, NULL, NULL)",
            )
            assertThat(computeScalar("SELECT count(*) FROM $nestedTable")).isEqualTo(2L)
            val duckFinite = queryDuckdbWithSessionTz(
                "UTC",
                "SELECT id, isfinite(r.d), isfinite(a[1]), isfinite(m[1]) FROM ducklake_db.$nestedTable WHERE id = 1",
            ) { listOf(it.getInt(1), it.getBoolean(2), it.getBoolean(3), it.getBoolean(4)) }
            assertThat(duckFinite).containsExactly(listOf(1, true, true, true))
        }
        finally {
            tryDropTable(nestedTable)
        }
    }

    private fun assertTrinoAtomicInvalidRefusal(tableName: String, validFile: Path, badFile: Path, rawValue: String) {
        assertTrinoExceptionThrownBy { addHiveFiles(tableName, listOf(badFile)) }
            .`as`("Trino add_files must reject TIMESTAMPTZ '%s'", rawValue)
            .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            .hasMessageContaining("Invalid hive partition value")
        for (batch in listOf(listOf(validFile, badFile), listOf(badFile, validFile))) {
            assertTrinoExceptionThrownBy { addHiveFiles(tableName, batch) }
                .`as`("Mixed batch must fail atomically for TIMESTAMPTZ '%s'", rawValue)
                .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                .hasMessageContaining("Invalid hive partition value")
        }
    }

    private fun countParquetFilesInDataDir(): Long {
        val dataDir = getIsolatedCatalog().dataDir
        if (!Files.exists(dataDir)) {
            return 0L
        }
        return Files.walk(dataDir).use { stream ->
            stream.filter { Files.isRegularFile(it) && it.toString().endsWith(".parquet") }.count()
        }
    }

    private fun countDataParquetFilesInDataDir(): Long {
        val dataDir = getIsolatedCatalog().dataDir
        if (!Files.exists(dataDir)) {
            return 0L
        }
        return Files.walk(dataDir).use { stream ->
            stream.filter {
                Files.isRegularFile(it) &&
                    it.fileName.toString().endsWith(".parquet") &&
                    !it.fileName.toString().startsWith("ducklake-delete-")
            }.count()
        }
    }

    private fun storedPartitionValuesByPath(tableName: String): Map<String, String?> {
        val isolated = getIsolatedCatalog()
        return DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.prepareStatement(
                "SELECT df.path, pv.partition_value " +
                    "FROM ducklake_data_file df " +
                    "JOIN ducklake_table t ON t.table_id = df.table_id " +
                    "LEFT JOIN ducklake_file_partition_value pv ON pv.data_file_id = df.data_file_id " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL",
            ).use { ps ->
                ps.setString(1, tableName)
                ps.executeQuery().use { rs ->
                    buildMap {
                        while (rs.next()) {
                            put(rs.getString(1), rs.getString(2))
                        }
                    }
                }
            }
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

    private fun addDuckdbHiveFilesWithSessionTz(tableName: String, paths: List<Path>, sessionTz: String) {
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.execute("SET TimeZone = '$sessionTz'")
                for (path in paths) {
                    stmt.execute(
                        "CALL ducklake_add_data_files('ducklake_db', '$tableName', '${path.toAbsolutePath()}', " +
                            "schema => 'test_schema', hive_partitioning => true)",
                    )
                }
            }
        }
    }

    private fun <T> queryDuckdbWithSessionTz(sessionTz: String, sql: String, mapRow: (java.sql.ResultSet) -> T): List<T> =
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.execute("SET TimeZone = '$sessionTz'")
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

    private fun assertScan(sql: String, expected: Set<Int>, expectedSplits: Long) {
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("rows of %s", sql).isEqualTo(expected)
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
