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
import io.trino.spi.type.RealType.REAL
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode

/** Verifies non-finite DOUBLE and REAL statistics and pruning across writers. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeNonFiniteStatsCrossEngine : AbstractDucklakeStatsCrossEngineTest() {
    override fun isolatedCatalogName(): String = "non-finite-stats"

    @Test
    fun nonFiniteDoubleAndRealWrittenAndReadCrossEngineNeverDropInfinities() {
        val trinoDouble = "test_schema.cross_engine_trino_double_inf"
        val trinoReal = "test_schema.cross_engine_trino_real_inf"
        val duckDouble = "test_schema.cross_engine_duck_double_inf"
        val duckReal = "test_schema.cross_engine_duck_real_inf"
        val addFilesReal = "test_schema.add_files_multi_rg_real_inf"
        try {
            // 1. Trino-written DOUBLE table with -Infinity, +Infinity, finite files, and NaN.
            computeActual("CREATE TABLE $trinoDouble (v DOUBLE)")
            computeActual("INSERT INTO $trinoDouble VALUES (-infinity()), (-2.0e0)")
            computeActual("INSERT INTO $trinoDouble VALUES (-1.0e0), (-0.5e0)")
            computeActual("INSERT INTO $trinoDouble VALUES (10.0e0), (20.0e0)")
            computeActual("INSERT INTO $trinoDouble VALUES (30.0e0), (infinity())")
            computeActual("INSERT INTO $trinoDouble VALUES (nan()), (NULL)")

            assertScan("SELECT count(*) FROM $trinoDouble", rows = 10L, splits = 5L)
            assertScan("SELECT count(*) FROM $trinoDouble WHERE v = -infinity()", rows = 1L, splits = 5L)
            assertScan("SELECT count(*) FROM $trinoDouble WHERE v = infinity()", rows = 1L, splits = 5L)
            assertScan("SELECT count(*) FROM $trinoDouble WHERE v < -10.0e0", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $trinoDouble WHERE v <= -2.0e0", rows = 2L, splits = 2L)
            assertScan("SELECT count(*) FROM $trinoDouble WHERE v > 25.0e0 AND NOT is_nan(v)", rows = 2L, splits = 2L)
            assertScan("SELECT count(*) FROM $trinoDouble WHERE v IN (-infinity(), 10.0e0)", rows = 2L, splits = 4L)
            assertScan("SELECT count(*) FROM $trinoDouble WHERE v BETWEEN -1.0e0 AND 0.0e0", rows = 2L, splits = 2L)

            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$trinoDouble WHERE v = '-Infinity'::DOUBLE", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$trinoDouble WHERE v = 'Infinity'::DOUBLE", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$trinoDouble WHERE v < -10.0::DOUBLE", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$trinoDouble WHERE v > 25.0::DOUBLE AND NOT isnan(v)", 2L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$trinoDouble WHERE isnan(v)", 1L)

            // 2. Trino-written REAL table with -Infinity, +Infinity, finite files.
            computeActual("CREATE TABLE $trinoReal (v REAL)")
            computeActual("INSERT INTO $trinoReal VALUES (CAST(-infinity() AS REAL)), (REAL '-2.0')")
            computeActual("INSERT INTO $trinoReal VALUES (REAL '-1.0'), (REAL '-0.5')")
            computeActual("INSERT INTO $trinoReal VALUES (REAL '10.0'), (CAST(infinity() AS REAL))")

            assertScan("SELECT count(*) FROM $trinoReal WHERE v = CAST(-infinity() AS REAL)", rows = 1L, splits = 3L)
            assertScan("SELECT count(*) FROM $trinoReal WHERE v = CAST(infinity() AS REAL)", rows = 1L, splits = 3L)
            assertScan("SELECT count(*) FROM $trinoReal WHERE v < REAL '-10.0'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $trinoReal WHERE v > REAL '5.0'", rows = 2L, splits = 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$trinoReal WHERE v = '-Infinity'::FLOAT", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$trinoReal WHERE v = 'Infinity'::FLOAT", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$trinoReal WHERE v < (-10.0)::FLOAT", 1L)

            // 3. DuckDB-written DOUBLE and FLOAT tables (catalog stats contain '-inf' / 'inf').
            createDuckdbConnection().use { duckdb ->
                duckdb.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$duckDouble (v DOUBLE)")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => 'cross_engine_duck_double_inf')")
                    stmt.execute("INSERT INTO ducklake_db.$duckDouble VALUES ('-Infinity'::DOUBLE), (-2.0)")
                    stmt.execute("INSERT INTO ducklake_db.$duckDouble VALUES (-1.0), (-0.5)")
                    stmt.execute("INSERT INTO ducklake_db.$duckDouble VALUES (10.0), ('Infinity'::DOUBLE)")

                    stmt.execute("CREATE TABLE ducklake_db.$duckReal (v FLOAT)")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => 'cross_engine_duck_real_inf')")
                    stmt.execute("INSERT INTO ducklake_db.$duckReal VALUES ('-Infinity'::FLOAT), (-2.0::FLOAT)")
                    stmt.execute("INSERT INTO ducklake_db.$duckReal VALUES (-1.0::FLOAT), (-0.5::FLOAT)")
                    stmt.execute("INSERT INTO ducklake_db.$duckReal VALUES (10.0::FLOAT), ('Infinity'::FLOAT)")
                }
            }

            assertScan("SELECT count(*) FROM $duckDouble WHERE v = -infinity()", rows = 1L, splits = 3L)
            assertScan("SELECT count(*) FROM $duckDouble WHERE v = infinity()", rows = 1L, splits = 3L)
            assertScan("SELECT count(*) FROM $duckDouble WHERE v < -10.0e0", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $duckDouble WHERE v > 5.0e0", rows = 2L, splits = 1L)
            assertScan("SELECT count(*) FROM $duckDouble WHERE v IN (-infinity(), -0.5e0)", rows = 2L, splits = 2L)

            assertScan("SELECT count(*) FROM $duckReal WHERE v = CAST(-infinity() AS REAL)", rows = 1L, splits = 3L)
            assertScan("SELECT count(*) FROM $duckReal WHERE v = CAST(infinity() AS REAL)", rows = 1L, splits = 3L)
            assertScan("SELECT count(*) FROM $duckReal WHERE v < REAL '-10.0'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $duckReal WHERE v > REAL '5.0'", rows = 2L, splits = 1L)

            // 4. Multi-row-group REAL add_files with -Infinity in RG1 and +Infinity in RG2.
            val dir = outputDir("multi_rg_real_inf")
            val realMultiRg = writeMultiRowGroupParquet(
                    dir.resolve("real_both_inf_multi_rg.parquet"),
                    "SELECT CASE WHEN i = 1 THEN '-Infinity'::FLOAT WHEN i <= 2048 THEN (-2.0)::FLOAT " +
                            "WHEN i = 2049 THEN (-1.0)::FLOAT WHEN i < 4096 THEN (-0.5)::FLOAT " +
                            "ELSE 'Infinity'::FLOAT END AS v " +
                            "FROM range(1, 4097) t(i) ORDER BY i",
                    rowGroupSize = 2048)
            val realFinite = writeParquet(
                    dir.resolve("real_finite.parquet"),
                    "SELECT 5.0::FLOAT AS v UNION ALL SELECT 10.0::FLOAT")
            assertThat(readParquetFooter(realMultiRg).row_groups).hasSize(2)

            computeActual("CREATE TABLE $addFilesReal (v REAL)")
            addFiles("add_files_multi_rg_real_inf", realMultiRg, realFinite)
            val realStats = storedStats("add_files_multi_rg_real_inf", "v")
            assertColumnStats(realStats.getValue(realMultiRg.toString()), 4096L, 0L, "-Infinity" to "Infinity", false)
            assertThat(splitPaths(
                    "add_files_multi_rg_real_inf",
                    "v",
                    Domain.create(ValueSet.ofRanges(Range.lessThan(REAL, (-10.0f).toRawBits().toLong())), false)))
                    .containsExactly(realMultiRg.toString())
            assertScan("SELECT count(*) FROM $addFilesReal WHERE v = CAST(-infinity() AS REAL)", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $addFilesReal WHERE v = CAST(infinity() AS REAL)", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $addFilesReal WHERE v < REAL '-10.0'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $addFilesReal WHERE v > REAL '20.0'", rows = 1L, splits = 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$addFilesReal WHERE v = '-Infinity'::FLOAT", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$addFilesReal WHERE v = 'Infinity'::FLOAT", 1L)
        }
        finally {
            tryDropTable(trinoDouble)
            tryDropTable(trinoReal)
            tryDropTable(duckDouble)
            tryDropTable(duckReal)
            tryDropTable(addFilesReal)
        }
    }

    @Test
    fun legacySeededFloatBoundsWithNegativeInfinityRetainMatchingRowAndPruneFiniteDisjointControl() {
        val dir = outputDir("legacy_seeded_float_inf_bounds")
        val importedMultiRgInf = writeMultiRowGroupParquet(
                dir.resolve("imported_double_inf_multi_rg.parquet"),
                "SELECT CASE WHEN i = 1 THEN '-Infinity'::DOUBLE WHEN i <= 2048 THEN (-2.0)::DOUBLE " +
                        "WHEN i = 2049 THEN (-1.0)::DOUBLE ELSE (-0.5)::DOUBLE END AS v " +
                        "FROM range(1, 4097) t(i) ORDER BY i",
                rowGroupSize = 2048)
        val importedFiniteControl = writeParquet(
                dir.resolve("imported_double_finite_control.parquet"),
                "SELECT 30.0::DOUBLE AS v UNION ALL SELECT 40.0::DOUBLE")
        assertThat(readParquetFooter(importedMultiRgInf).row_groups).hasSize(2)

        val doubleTableName = "legacy_seeded_double_inf"
        val doubleTable = "test_schema.$doubleTableName"
        val realTableName = "legacy_seeded_real_inf"
        val realTable = "test_schema.$realTableName"
        computeActual("CREATE TABLE $doubleTable (v DOUBLE)")
        computeActual("CREATE TABLE $realTable (v REAL)")
        try {
            // Native (mapping_id IS NULL) -Infinity file + native finite disjoint control.
            computeActual("INSERT INTO $doubleTable VALUES (-infinity()), (-2.0e0), (-1.0e0), (-0.5e0)")
            val nativeInfPath = storedStats(doubleTableName, "v").keys.single()
            computeActual("INSERT INTO $doubleTable VALUES (10.0e0), (20.0e0)")
            // Imported (mapping_id IS NOT NULL) multi-RG -Infinity file + imported finite disjoint control.
            addFiles(doubleTableName, importedMultiRgInf, importedFiniteControl)

            // Seed legacy pre-RV-20a lexical-fallback bounds (min = -1.0, max = -0.5, contains_nan = false)
            // on BOTH the native file and the imported multi-RG file.
            seedColumnStatBounds(doubleTableName, "v", nativeInfPath, "-1.0", "-0.5")
            seedColumnStatBounds(doubleTableName, "v", importedMultiRgInf.toString(), "-1.0", "-0.5")

            val seededDouble = storedStats(doubleTableName, "v")
            assertThat(seededDouble.getValue(nativeInfPath).minValue).isEqualTo("-1.0")
            assertThat(seededDouble.getValue(importedMultiRgInf.toString()).minValue).isEqualTo("-1.0")

            // Finite predicate v < -3.0 MUST retain BOTH -Infinity files (native + imported) and
            // STILL prune BOTH finite disjoint controls (native [10,20] + imported [30,40]).
            assertScan("SELECT count(*) FROM $doubleTable WHERE v < -3.0e0", rows = 2L, splits = 2L)
            assertScan("SELECT count(*) FROM $doubleTable WHERE v = -2.0e0", rows = 2048L, splits = 2L)
            assertScan("SELECT count(*) FROM $doubleTable WHERE v = 10.0e0", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $doubleTable WHERE v = 30.0e0", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $doubleTable WHERE v = 25.0e0", rows = 0L, splits = 0L)

            // Same regression on native REAL table (mapping_id IS NULL).
            computeActual("INSERT INTO $realTable VALUES (CAST(-infinity() AS REAL)), (REAL '-2.0'), (REAL '-1.0'), (REAL '-0.5')")
            val nativeRealInfPath = storedStats(realTableName, "v").keys.single()
            computeActual("INSERT INTO $realTable VALUES (REAL '10.0'), (REAL '20.0')")
            seedColumnStatBounds(realTableName, "v", nativeRealInfPath, "-1.0", "-0.5")

            assertScan("SELECT count(*) FROM $realTable WHERE v < REAL '-3.0'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $realTable WHERE v = REAL '10.0'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $realTable WHERE v = REAL '25.0'", rows = 0L, splits = 0L)
        }
        finally {
            tryDropTable(doubleTable)
            tryDropTable(realTable)
        }
    }
}
