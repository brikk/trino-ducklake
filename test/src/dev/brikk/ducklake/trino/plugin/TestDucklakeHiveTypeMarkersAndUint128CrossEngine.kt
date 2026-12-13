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

import io.airlift.slice.Slices
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.type.VarcharType.VARCHAR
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
 * Cross-engine regressions pinning DuckDB 2.0.1 parity for:
 *  1. Type-aware Hive NULL / empty / `__HIVE_DEFAULT_PARTITION__` markers across VARCHAR, INTEGER,
 *     and representative numeric/temporal types (raw `p=` and `p=NULL`/`p=null` are SQL NULL for
 *     non-string catalog types but literal `''`/`'NULL'` for VARCHAR; percent-escaped `%4EULL` and
 *     `%5F_HIVE_DEFAULT_PARTITION__` are never treated as NULL markers).
 *  2. Strict `uint128` (`UHUGEINT`) Hive partition validation (`0..2^128-1`, ASCII digits only,
 *     leading-zero canonicalization, pre-commit refusal on negative/overflow/non-digits) with
 *     same-file read/pruning parity and bucket canonicalization controls.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeHiveTypeMarkersAndUint128CrossEngine : AbstractDucklakeCrossEngineTest() {

    override fun isolatedCatalogName(): String = "hive_markers_uint128_cross_engine"

    @Test
    fun hiveNullEmptyDefaultMarkersMatchDuckdbAcrossStringNumericAndTemporalTypes() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_type_markers")

        // 1. INTEGER: raw p=, p=NULL, p=null, p=Null, p=__HIVE_DEFAULT_PARTITION__ -> SQL NULL;
        //    percent-escaped %4EULL, %6Eull, %5F_HIVE_DEFAULT_PARTITION__ -> rejected before commit.
        verifyIntegerMarkers(baseDir.resolve("int_markers"))

        // 2. VARCHAR: raw p= -> '', raw p=NULL/p=null/%4EULL -> literal string,
        //    percent-escaped %5F_HIVE_DEFAULT_PARTITION__ -> literal '__HIVE_DEFAULT_PARTITION__',
        //    only raw __HIVE_DEFAULT_PARTITION__ -> SQL NULL.
        verifyVarcharMarkers(baseDir.resolve("varchar_markers"))

        // 3. Representative numeric and temporal types: DOUBLE, DECIMAL(10, 2), BOOLEAN, DATE,
        //    TIMESTAMP, TIMESTAMPTZ — raw empty/NULL/default -> SQL NULL, escaped markers rejected.
        val typedCases = listOf(
            TypedMarkerCase("dbl", "DOUBLE", "DOUBLE", "12.5", "p = 12.5"),
            TypedMarkerCase("dec", "DECIMAL(10, 2)", "DECIMAL(10, 2)", "12.50", "p = DECIMAL '12.50'"),
            TypedMarkerCase("bool", "BOOLEAN", "BOOLEAN", "true", "p = true"),
            TypedMarkerCase("dt", "DATE", "DATE", "2024-01-15", "p = DATE '2024-01-15'"),
            TypedMarkerCase("ts", "TIMESTAMP(6)", "TIMESTAMP", "2024-01-15%2010%3A30%3A00", "p = TIMESTAMP '2024-01-15 10:30:00'"),
            TypedMarkerCase("tstz", "TIMESTAMP(6) WITH TIME ZONE", "TIMESTAMPTZ", "2024-01-15%2010%3A30%3A00%2B00", "p = TIMESTAMP '2024-01-15 10:30:00 UTC'"),
        )
        for (tc in typedCases) {
            verifyTypedNullMarkers(baseDir.resolve("typed_${tc.suffix}"), tc)
        }
    }

    @Test
    fun uint128HivePartitionsValidateStrictlyAndMatchDuckdbReadPruneAndBucket() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_uint128_hive")
        val maxUint128 = "340282366920938463463374607431768211455"
        val overflowUint128 = "340282366920938463463374607431768211456"

        // 1. Pre-commit refusal for negative, overflow, non-digit, sign, whitespace, and escaped NULL.
        val rejectName = "rv16_u128_reject"
        val rejectTable = "test_schema.$rejectName"
        createDuckdbPartitionedTable(rejectName, "UHUGEINT")
        try {
            val invalidLiterals = listOf(
                "-1",
                "-0",
                overflowUint128,
                "9999999999999999999999999999999999999999",
                "+1",
                "12a",
                "12.0",
                "1e2",
                "1_000",
                "%2042%20",
                "%4EULL",
                "%5F_HIVE_DEFAULT_PARTITION__",
            )
            for ((idx, bad) in invalidLiterals.withIndex()) {
                val badFile = writeParquet(
                    baseDir.resolve("bad_$idx").resolve("p=$bad").resolve("bad.parquet"),
                    "SELECT $idx AS id",
                )
                assertTrinoExceptionThrownBy {
                    addHiveFiles(rejectName, listOf(badFile))
                }.`as`("add_files must reject invalid uint128 '%s'", bad)
                    .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                    .hasMessageContaining("Invalid hive partition value")
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$rejectName\$files\"")).isEqualTo(0L)
        }
        finally {
            tryDropTable(rejectTable)
        }

        // 2. Valid uint128 literals (zero, leading zeros, max, leading-zero max) + raw NULL/empty/default
        //    registered via BOTH Trino add_files AND DuckDB ducklake_add_data_files on the SAME files.
        val validCases = listOf(
            1 to ("0" to "0"),
            2 to ("0000" to "0"),
            3 to ("000042" to "42"),
            4 to (maxUint128 to maxUint128),
            5 to ("00$maxUint128" to maxUint128),
            6 to ("" to null),
            7 to ("NULL" to null),
            8 to ("null" to null),
            9 to ("__HIVE_DEFAULT_PARTITION__" to null),
        )
        val sameFiles = validCases.map { (id, pair) ->
            writeParquet(
                baseDir.resolve("ok_$id").resolve("p=${pair.first}").resolve("ok.parquet"),
                "SELECT $id AS id",
            )
        }
        val expectedRows = validCases.map { (id, pair) -> id to pair.second }

        val trinoName = "rv16_u128_trino"
        val trinoTable = "test_schema.$trinoName"
        createDuckdbPartitionedTable(trinoName, "UHUGEINT")
        try {
            addHiveFiles(trinoName, sameFiles)
            assertUint128ParityAndPruning(trinoTable, expectedRows, maxUint128)
        }
        finally {
            tryDropTable(trinoTable)
        }

        val duckName = "rv16_u128_duckdb"
        val duckTable = "test_schema.$duckName"
        createDuckdbPartitionedTable(duckName, "UHUGEINT")
        try {
            addDuckdbHiveFiles(duckName, sameFiles)
            assertUint128ParityAndPruning(duckTable, expectedRows, maxUint128)
        }
        finally {
            tryDropTable(duckTable)
        }

        // 3. Bucket canonicalization control: leading zeros hash identically to DuckDB UHUGEINT buckets.
        for ((leadingZero, canonical) in listOf(
            "0000" to "0",
            "000042" to "42",
            "00$maxUint128" to maxUint128,
        )) {
            val duckBucket = queryDuckdb("SELECT (murmur3_32($canonical::UHUGEINT) & 2147483647) % 8") { it.getInt(1) }.single()
            val trinoLead = DucklakePartitionComputer.computeBucket(VARCHAR, singleVarcharBlock(leadingZero), 0, 8, "uint128")
            val trinoCanon = DucklakePartitionComputer.computeBucket(VARCHAR, singleVarcharBlock(canonical), 0, 8, "uint128")
            assertThat(trinoLead).isEqualTo(duckBucket)
            assertThat(trinoCanon).isEqualTo(duckBucket)
        }
        for (bad in listOf("-1", overflowUint128, "12a")) {
            assertThatThrownBy {
                DucklakePartitionComputer.computeBucket(VARCHAR, singleVarcharBlock(bad), 0, 8, "uint128")
            }.hasMessageContaining("out of range for DuckLake uint128")
        }
    }

    @Test
    fun nonNullableHivePartitionColumnsRejectResolvedNullBeforeCommit() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_not_null_hive")
        val validIntFile = writeParquet(baseDir.resolve("int_ok").resolve("p=42").resolve("ok.parquet"), "SELECT 1 AS id")
        val rawNullMarkers = listOf("", "NULL", "null", "Null", "__HIVE_DEFAULT_PARTITION__")
        val nullIntFiles = rawNullMarkers.mapIndexed { idx, raw ->
            raw to writeParquet(baseDir.resolve("int_null_$idx").resolve("p=$raw").resolve("null.parquet"), "SELECT ${idx + 2} AS id")
        }

        // 1. DuckDB-created INTEGER NOT NULL partitioned table: all raw NULL markers fail before commit
        //    with INVALID_PROCEDURE_ARGUMENT, 0 files added, and 0 snapshot side effects (single and batch).
        val intNotNullName = "rv16_int_not_null"
        val intNotNullTable = "test_schema.$intNotNullName"
        createDuckdbPartitionedTable(intNotNullName, "INTEGER NOT NULL")
        try {
            val snapshotBefore = currentSnapshotId()
            for ((raw, badFile) in nullIntFiles) {
                assertTrinoExceptionThrownBy {
                    addHiveFiles(intNotNullName, listOf(badFile))
                }.`as`("INTEGER NOT NULL must reject raw marker '%s'", raw)
                    .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                    .hasMessageContaining("NOT NULL")
                // Batch mixing a valid file + NULL marker must also fail atomically with 0 files/snapshots.
                assertTrinoExceptionThrownBy {
                    addHiveFiles(intNotNullName, listOf(validIntFile, badFile))
                }.`as`("INTEGER NOT NULL batch with raw marker '%s' must fail atomically", raw)
                    .hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                    .hasMessageContaining("NOT NULL")
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$intNotNullName\$files\"")).isEqualTo(0L)
            assertThat(currentSnapshotId()).isEqualTo(snapshotBefore)

            // Valid non-null control succeeds on INTEGER NOT NULL and matches DuckDB.
            addHiveFiles(intNotNullName, listOf(validIntFile))
            assertThat(computeActual("SELECT id, p FROM $intNotNullTable").materializedRows.single().let {
                (it.getField(0) as Int) to (it.getField(1) as Int?)
            }).isEqualTo(1 to 42)
            assertThat(queryDuckdb("SELECT id, p FROM ducklake_db.$intNotNullTable") { it.getInt(1) to it.getInt(2) })
                .containsExactly(1 to 42)
        }
        finally {
            tryDropTable(intNotNullTable)
        }

        // 2. VARCHAR NOT NULL control: raw __HIVE_DEFAULT_PARTITION__ fails before commit, while raw
        //    p= ('') and p=NULL ('NULL') are non-null strings and succeed in both engines.
        val vchNotNullName = "rv16_vch_not_null"
        val vchNotNullTable = "test_schema.$vchNotNullName"
        val vchEmpty = writeParquet(baseDir.resolve("vch_empty").resolve("p=").resolve("ok.parquet"), "SELECT 1 AS id")
        val vchLiteralNull = writeParquet(baseDir.resolve("vch_null").resolve("p=NULL").resolve("ok.parquet"), "SELECT 2 AS id")
        val vchDefaultSentinel = writeParquet(
            baseDir.resolve("vch_sentinel").resolve("p=__HIVE_DEFAULT_PARTITION__").resolve("bad.parquet"),
            "SELECT 3 AS id",
        )
        createDuckdbPartitionedTable(vchNotNullName, "VARCHAR NOT NULL")
        try {
            val snapshotBefore = currentSnapshotId()
            assertTrinoExceptionThrownBy {
                addHiveFiles(vchNotNullName, listOf(vchDefaultSentinel))
            }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                .hasMessageContaining("NOT NULL")
            assertThat(computeScalar("SELECT count(*) FROM \"$vchNotNullName\$files\"")).isEqualTo(0L)
            assertThat(currentSnapshotId()).isEqualTo(snapshotBefore)

            addHiveFiles(vchNotNullName, listOf(vchEmpty, vchLiteralNull))
            val trinoRows = computeActual("SELECT id, p FROM $vchNotNullTable ORDER BY id")
                .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as String?) }
            val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$vchNotNullTable ORDER BY id") {
                it.getInt(1) to it.getString(2)
            }
            assertThat(trinoRows).containsExactly(1 to "", 2 to "NULL")
            assertThat(duckRows).containsExactlyElementsOf(trinoRows)
        }
        finally {
            tryDropTable(vchNotNullTable)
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

    private data class TypedMarkerCase(
        val suffix: String,
        val trinoType: String,
        val duckdbType: String,
        val validRawSegment: String,
        val trinoValidFilter: String,
    )

    private fun verifyIntegerMarkers(dir: Path) {
        val validCases = listOf(
            1 to ("42" to 42),
            2 to ("" to null),
            3 to ("NULL" to null),
            4 to ("null" to null),
            5 to ("Null" to null),
            6 to ("__HIVE_DEFAULT_PARTITION__" to null),
        )
        val sameFiles = validCases.map { (id, pair) ->
            writeParquet(dir.resolve("ok_$id").resolve("p=${pair.first}").resolve("ok.parquet"), "SELECT $id AS id")
        }
        val expectedRows = validCases.map { (id, pair) -> id to pair.second }

        val trinoName = "rv16_int_markers_trino"
        val trinoTable = "test_schema.$trinoName"
        computeActual("CREATE TABLE $trinoTable (p INTEGER, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addHiveFiles(trinoName, sameFiles)
            assertIntegerParityAndPruning(trinoTable, expectedRows)
        }
        finally {
            tryDropTable(trinoTable)
        }

        val duckName = "rv16_int_markers_duckdb"
        val duckTable = "test_schema.$duckName"
        computeActual("CREATE TABLE $duckTable (p INTEGER, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addDuckdbHiveFiles(duckName, sameFiles)
            assertIntegerParityAndPruning(duckTable, expectedRows)
        }
        finally {
            tryDropTable(duckTable)
        }

        // Percent-escaped NULL/default markers and lowercase default sentinel must be rejected on INTEGER.
        val rejectName = "rv16_int_markers_reject"
        val rejectTable = "test_schema.$rejectName"
        computeActual("CREATE TABLE $rejectTable (p INTEGER, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            for ((idx, bad) in listOf("%4EULL", "%6Eull", "%5F_HIVE_DEFAULT_PARTITION__", "__hive_default_partition__", "%20").withIndex()) {
                val badFile = writeParquet(dir.resolve("bad_$idx").resolve("p=$bad").resolve("bad.parquet"), "SELECT $idx AS id")
                assertThatThrownBy {
                    queryDuckdb("SELECT p FROM read_parquet('${badFile.toAbsolutePath()}', hive_partitioning=true, hive_types={'p': 'INTEGER'})") {
                        it.getObject(1)
                    }
                }.isInstanceOf(SQLException::class.java)
                assertTrinoExceptionThrownBy {
                    addHiveFiles(rejectName, listOf(badFile))
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                    .hasMessageContaining("Invalid hive partition value")
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$rejectName\$files\"")).isEqualTo(0L)
        }
        finally {
            tryDropTable(rejectTable)
        }

        // Unresolved-key fail-loud preserved on INTEGER (legacy malformed p=1=2 + catalog '1').
        val legacyName = "rv16_int_legacy_malformed"
        val legacyTable = "test_schema.$legacyName"
        val malformedFile = writeParquet(dir.resolve("legacy_bad").resolve("p=1=2").resolve("bad.parquet"), "SELECT 1 AS id")
        computeActual("CREATE TABLE $legacyTable (p INTEGER, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addHiveFiles(legacyName, listOf(sameFiles.first()))
            rewriteSingleFilePathAndPartitionValue(legacyName, malformedFile.toAbsolutePath().toString(), "1")
            assertThatThrownBy { computeActual("SELECT id, p FROM $legacyTable") }
                .hasMessageContaining("Hive partition")
            assertThatThrownBy {
                queryDuckdb("SELECT id, p FROM ducklake_db.$legacyTable") { it.getInt(1) to it.getObject(2) }
            }.isInstanceOf(SQLException::class.java)
        }
        finally {
            tryDropTable(legacyTable)
        }
    }

    private fun verifyVarcharMarkers(dir: Path) {
        val validCases = listOf(
            1 to ("" to ""),
            2 to ("NULL" to "NULL"),
            3 to ("null" to "null"),
            4 to ("%4EULL" to "NULL"),
            5 to ("%5F_HIVE_DEFAULT_PARTITION__" to "__HIVE_DEFAULT_PARTITION__"),
            6 to ("__hive_default_partition__" to "__hive_default_partition__"),
            7 to ("__HIVE_DEFAULT_PARTITION__" to null),
            8 to ("plain" to "plain"),
        )
        val sameFiles = validCases.map { (id, pair) ->
            writeParquet(dir.resolve("ok_$id").resolve("p=${pair.first}").resolve("ok.parquet"), "SELECT $id AS id")
        }
        val expectedRows = validCases.map { (id, pair) -> id to pair.second }

        val trinoName = "rv16_vch_markers_trino"
        val trinoTable = "test_schema.$trinoName"
        computeActual("CREATE TABLE $trinoTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addHiveFiles(trinoName, sameFiles)
            assertVarcharMarkerParity(trinoTable, expectedRows)
        }
        finally {
            tryDropTable(trinoTable)
        }

        val duckName = "rv16_vch_markers_duckdb"
        val duckTable = "test_schema.$duckName"
        computeActual("CREATE TABLE $duckTable (p VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            addDuckdbHiveFiles(duckName, sameFiles)
            assertVarcharMarkerParity(duckTable, expectedRows)
        }
        finally {
            tryDropTable(duckTable)
        }
    }

    private fun verifyTypedNullMarkers(dir: Path, tc: TypedMarkerCase) {
        val sameFiles = listOf(
            1 to tc.validRawSegment,
            2 to "",
            3 to "NULL",
            4 to "null",
            5 to "__HIVE_DEFAULT_PARTITION__",
        ).map { (id, raw) ->
            writeParquet(dir.resolve("ok_$id").resolve("p=$raw").resolve("ok.parquet"), "SELECT $id AS id")
        }

        for ((regTag, registerWithDuckdb) in listOf("trino" to false, "duckdb" to true)) {
            val tableName = "rv16_typed_${tc.suffix}_$regTag"
            val table = "test_schema.$tableName"
            computeActual("CREATE TABLE $table (p ${tc.trinoType}, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
            try {
                if (registerWithDuckdb) addDuckdbHiveFiles(tableName, sameFiles) else addHiveFiles(tableName, sameFiles)

                val trinoNulls = computeActual("SELECT id FROM $table WHERE p IS NULL").onlyColumnAsSet
                val duckNulls = queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p IS NULL ORDER BY id") { it.getInt(1) }
                assertThat(trinoNulls).`as`("%s (%s) IS NULL", tc.trinoType, regTag).containsExactlyInAnyOrder(2, 3, 4, 5)
                assertThat(duckNulls).`as`("%s (%s) DuckDB IS NULL", tc.trinoType, regTag).containsExactly(2, 3, 4, 5)

                val trinoNonNull = computeActual("SELECT id FROM $table WHERE ${tc.trinoValidFilter}").onlyColumnAsSet
                val duckNonNull = queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p IS NOT NULL") { it.getInt(1) }
                assertThat(trinoNonNull).`as`("%s (%s) valid filter", tc.trinoType, regTag).containsExactly(1)
                assertThat(duckNonNull).`as`("%s (%s) DuckDB IS NOT NULL", tc.trinoType, regTag).containsExactly(1)
            }
            finally {
                tryDropTable(table)
            }
        }

        // Escaped markers must be rejected on every non-VARCHAR type before commit.
        val rejectName = "rv16_typed_${tc.suffix}_reject"
        val rejectTable = "test_schema.$rejectName"
        computeActual("CREATE TABLE $rejectTable (p ${tc.trinoType}, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            for ((idx, bad) in listOf("%4EULL", "%5F_HIVE_DEFAULT_PARTITION__").withIndex()) {
                val badFile = writeParquet(dir.resolve("bad_$idx").resolve("p=$bad").resolve("bad.parquet"), "SELECT $idx AS id")
                assertTrinoExceptionThrownBy {
                    addHiveFiles(rejectName, listOf(badFile))
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                    .hasMessageContaining("Invalid hive partition value")
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$rejectName\$files\"")).isEqualTo(0L)
        }
        finally {
            tryDropTable(rejectTable)
        }
    }

    private fun assertIntegerParityAndPruning(table: String, expectedRows: List<Pair<Int, Int?>>) {
        val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
            .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as Int?) }
        val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") { rs ->
            rs.getInt(1) to (rs.getObject(2) as Number?)?.toInt()
        }
        assertThat(trinoRows).containsExactlyElementsOf(expectedRows)
        assertThat(duckRows).containsExactlyElementsOf(expectedRows)

        assertScan("SELECT id FROM $table WHERE p = 42", expectedIds = setOf(1), expectedSplits = 1L)
        assertScan("SELECT id FROM $table WHERE p IS NULL", expectedIds = setOf(2, 3, 4, 5, 6), expectedSplits = 5L)
        assertThat(computeActual("SELECT id FROM $table WHERE p IS NOT NULL").onlyColumnAsSet).containsExactly(1)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = 42") { it.getInt(1) }).containsExactly(1)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p IS NULL ORDER BY id") { it.getInt(1) })
            .containsExactly(2, 3, 4, 5, 6)
    }

    private fun assertVarcharMarkerParity(table: String, expectedRows: List<Pair<Int, String?>>) {
        val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
            .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as String?) }
        val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") { rs ->
            rs.getInt(1) to rs.getString(2)
        }
        assertThat(trinoRows).containsExactlyElementsOf(expectedRows)
        assertThat(duckRows).containsExactlyElementsOf(expectedRows)

        assertScan("SELECT id FROM $table WHERE p = ''", expectedIds = setOf(1), expectedSplits = 1L)
        assertScan("SELECT id FROM $table WHERE p = 'NULL'", expectedIds = setOf(2, 4), expectedSplits = 2L)
        assertScan("SELECT id FROM $table WHERE p = '__HIVE_DEFAULT_PARTITION__'", expectedIds = setOf(5), expectedSplits = 1L)
        assertScan("SELECT id FROM $table WHERE p IS NULL", expectedIds = setOf(7), expectedSplits = 1L)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = ''") { it.getInt(1) }).containsExactly(1)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = 'NULL' ORDER BY id") { it.getInt(1) })
            .containsExactly(2, 4)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = '__HIVE_DEFAULT_PARTITION__'") { it.getInt(1) })
            .containsExactly(5)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p IS NULL") { it.getInt(1) }).containsExactly(7)
    }

    private fun assertUint128ParityAndPruning(table: String, expectedRows: List<Pair<Int, String?>>, maxUint128: String) {
        val trinoRows = computeActual("SELECT id, p FROM $table ORDER BY id")
            .materializedRows.map { (it.getField(0) as Int) to (it.getField(1) as String?) }
        val duckRows = queryDuckdb("SELECT id, p FROM ducklake_db.$table ORDER BY id") { rs ->
            rs.getInt(1) to rs.getString(2)
        }
        assertThat(trinoRows).containsExactlyElementsOf(expectedRows)
        assertThat(duckRows).containsExactlyElementsOf(expectedRows)

        assertScan("SELECT id FROM $table WHERE p = '0'", expectedIds = setOf(1, 2), expectedSplits = 2L)
        assertScan("SELECT id FROM $table WHERE p = '42'", expectedIds = setOf(3), expectedSplits = 1L)
        assertScan("SELECT id FROM $table WHERE p = '$maxUint128'", expectedIds = setOf(4, 5), expectedSplits = 2L)
        assertScan("SELECT id FROM $table WHERE p IS NULL", expectedIds = setOf(6, 7, 8, 9), expectedSplits = 4L)

        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = 42::UHUGEINT") { it.getInt(1) }).containsExactly(3)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p = $maxUint128::UHUGEINT ORDER BY id") { it.getInt(1) })
            .containsExactly(4, 5)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE p IS NULL ORDER BY id") { it.getInt(1) })
            .containsExactly(6, 7, 8, 9)
    }

    private fun createDuckdbPartitionedTable(tableName: String, duckdbType: String) {
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.execute("CREATE TABLE ducklake_db.test_schema.$tableName (p $duckdbType, id INTEGER)")
                stmt.execute("ALTER TABLE ducklake_db.test_schema.$tableName SET PARTITIONED BY (p)")
            }
        }
    }

    private fun singleVarcharBlock(value: String) =
        VARCHAR.createBlockBuilder(null, 1).also { VARCHAR.writeSlice(it, Slices.utf8Slice(value)) }.build()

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

    private fun rewriteSingleFilePathAndPartitionValue(tableName: String, newPath: String, newPartitionValue: String?) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.prepareStatement(
                "UPDATE ducklake_data_file SET path = ?, path_is_relative = false " +
                    "WHERE end_snapshot IS NULL AND table_id = (" +
                    "SELECT table_id FROM ducklake_table WHERE table_name = ? AND end_snapshot IS NULL)",
            ).use { stmt ->
                stmt.setString(1, newPath)
                stmt.setString(2, tableName)
                assertThat(stmt.executeUpdate()).isEqualTo(1)
            }
            conn.prepareStatement(
                "UPDATE ducklake_file_partition_value SET partition_value = ? " +
                    "WHERE partition_key_index = 0 AND data_file_id = (" +
                    "SELECT df.data_file_id FROM ducklake_data_file df " +
                    "JOIN ducklake_table t ON t.table_id = df.table_id " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL)",
            ).use { stmt ->
                stmt.setString(1, newPartitionValue)
                stmt.setString(2, tableName)
                assertThat(stmt.executeUpdate()).isEqualTo(1)
            }
        }
    }

    private fun assertScan(sql: String, expectedIds: Set<Int>, expectedSplits: Long) {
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
