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

import dev.brikk.ducklake.catalog.ColumnRangePredicate
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.DynamicFilterSnapshot
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.Range
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.predicate.ValueSet
import io.trino.spi.type.DecimalType.createDecimalType
import io.trino.spi.type.Int128
import io.trino.spi.type.RealType.REAL
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import io.trino.testing.connector.TestingConnectorSession.SESSION
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.math.BigInteger
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.sql.Types

/**
 * Cross-engine verification of RV-20a (non-finite DOUBLE/REAL statistics & pruning) and
 * RV-20b (imported DECIMAL physical-scale statistics decoding & pruning).
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeStatsCorrectnessCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "stats-correctness-cross-engine"

    @Test
    fun decimalScaleAndPrecisionWideningPreservesExactBoundsAndPruning() {
        val dir = outputDir("decimal_scale_widening")
        val dec10Scale2Pos = writeParquet(
                dir.resolve("dec10_2_pos.parquet"),
                "SELECT CAST(123.45 AS DECIMAL(10, 2)) AS v " +
                        "UNION ALL SELECT CAST(999.99 AS DECIMAL(10, 2)) " +
                        "UNION ALL SELECT NULL::DECIMAL(10, 2)")
        val dec10Scale2MultiRg = writeMultiRowGroupParquet(
                dir.resolve("dec10_2_multi_rg.parquet"),
                "SELECT CASE WHEN i = 1 THEN CAST(-500.25 AS DECIMAL(10, 2)) " +
                        "WHEN i <= 2048 THEN CAST(-10.50 AS DECIMAL(10, 2)) " +
                        "WHEN i = 2049 THEN CAST(-5.00 AS DECIMAL(10, 2)) " +
                        "ELSE CAST(10.25 AS DECIMAL(10, 2)) END AS v " +
                        "FROM range(1, 4097) t(i) ORDER BY i",
                rowGroupSize = 2048)
        val dec5Scale2Int32 = writeParquet(
                dir.resolve("dec5_2_int32.parquet"),
                "SELECT CAST(200.00 AS DECIMAL(5, 2)) AS v UNION ALL SELECT CAST(300.50 AS DECIMAL(5, 2))")
        val dec8Scale0 = writeParquet(
                dir.resolve("dec8_0_scale0.parquet"),
                "SELECT CAST(5000 AS DECIMAL(8, 0)) AS v UNION ALL SELECT CAST(6000 AS DECIMAL(8, 0))")
        val unsafeDec10Scale0 = writeParquet(
                dir.resolve("dec10_0_unsafe.parquet"),
                "SELECT CAST(5000 AS DECIMAL(10, 0)) AS v UNION ALL SELECT CAST(6000 AS DECIMAL(10, 0))")
        val controlDec12Scale4 = writeParquet(
                dir.resolve("control_dec12_4.parquet"),
                "SELECT CAST(1.2345 AS DECIMAL(12, 4)) AS v UNION ALL SELECT CAST(1.5000 AS DECIMAL(12, 4))")

        assertThat(readParquetFooter(dec10Scale2MultiRg).row_groups).hasSize(2)

        val table = "test_schema.add_files_decimal_scale_widening"
        computeActual("CREATE TABLE $table (v DECIMAL(12, 4))")
        try {
            // DECIMAL(10, 0) has 10 integer digits > target DECIMAL(12, 4)'s 8 integer digits -> rejected.
            assertTrinoExceptionThrownBy {
                addFiles("add_files_decimal_scale_widening", unsafeDec10Scale0)
            }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)

            addFiles(
                    "add_files_decimal_scale_widening",
                    dec10Scale2Pos,
                    dec10Scale2MultiRg,
                    dec5Scale2Int32,
                    dec8Scale0,
                    controlDec12Scale4)

            val statsByPath = storedStats("add_files_decimal_scale_widening", "v")
            assertThat(statsByPath).hasSize(5)
            assertColumnStats(statsByPath.getValue(dec10Scale2Pos.toString()), 2L, 1L, "123.4500" to "999.9900")
            assertColumnStats(statsByPath.getValue(dec10Scale2MultiRg.toString()), 4096L, 0L, "-500.2500" to "10.2500")
            assertColumnStats(statsByPath.getValue(dec5Scale2Int32.toString()), 2L, 0L, "200.0000" to "300.5000")
            assertColumnStats(statsByPath.getValue(dec8Scale0.toString()), 2L, 0L, "5000.0000" to "6000.0000")
            assertColumnStats(statsByPath.getValue(controlDec12Scale4.toString()), 2L, 0L, "1.2345" to "1.5000")

            // Exact SQL reads + split counts: dec10Scale2Pos must match 123.4500 (not 1.2345).
            assertScan("SELECT count(*) FROM $table", rows = 4105L, splits = 5L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '123.4500'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '1.2345'", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '200.0000'", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '5000.0000'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $table WHERE v < DECIMAL '-100.0000'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $table WHERE v > DECIMAL '9999.0000'", rows = 0L, splits = 0L)
            assertScan("SELECT count(*) FROM $table WHERE v IS NULL", rows = 1L, splits = 5L)

            val targetType = createDecimalType(12, 4)
            assertThat(splitPaths("add_files_decimal_scale_widening", "v", Domain.singleValue(targetType, 1_234_500L)))
                    .containsExactly(dec10Scale2Pos.toString())
            assertThat(splitPaths("add_files_decimal_scale_widening", "v", Domain.singleValue(targetType, 12_345L)))
                    .containsExactlyInAnyOrder(controlDec12Scale4.toString(), dec10Scale2MultiRg.toString())
            assertThat(splitPaths("add_files_decimal_scale_widening", "v", Domain.singleValue(targetType, 50_000_000L)))
                    .containsExactly(dec8Scale0.toString())

            // Cross-engine DuckDB reads over the same catalog stats.
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = 123.4500", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = 1.2345", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = -500.2500", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = 200.0000", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = 5000.0000", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v > 9999.0000", 0L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun longDecimalScaleAndPrecisionWideningPreservesExactBoundsAndPruning() {
        val dir = outputDir("long_decimal_scale_widening")
        val dec5Scale2 = writeParquet(
                dir.resolve("dec5_2.parquet"),
                "SELECT CAST(-12.34 AS DECIMAL(5, 2)) AS v UNION ALL SELECT CAST(56.78 AS DECIMAL(5, 2))")
        val dec10Scale2 = writeParquet(
                dir.resolve("dec10_2.parquet"),
                "SELECT CAST(123.45 AS DECIMAL(10, 2)) AS v UNION ALL SELECT CAST(98765.43 AS DECIMAL(10, 2))")
        val dec19Scale2 = writeParquet(
                dir.resolve("dec19_2.parquet"),
                "SELECT CAST(-12345678901234567.89 AS DECIMAL(19, 2)) AS v " +
                        "UNION ALL SELECT CAST(12345678901234567.89 AS DECIMAL(19, 2))")
        val controlDec24Scale5 = writeParquet(
                dir.resolve("control_dec24_5.parquet"),
                "SELECT CAST(99999999999999999.00001 AS DECIMAL(24, 5)) AS v " +
                        "UNION ALL SELECT CAST(99999999999999999.99999 AS DECIMAL(24, 5))")

        val table = "test_schema.add_files_long_decimal_widening"
        computeActual("CREATE TABLE $table (v DECIMAL(24, 5))")
        try {
            addFiles("add_files_long_decimal_widening", dec5Scale2, dec10Scale2, dec19Scale2, controlDec24Scale5)

            val statsByPath = storedStats("add_files_long_decimal_widening", "v")
            assertThat(statsByPath).hasSize(4)
            assertColumnStats(statsByPath.getValue(dec5Scale2.toString()), 2L, 0L, "-12.34000" to "56.78000")
            assertColumnStats(statsByPath.getValue(dec10Scale2.toString()), 2L, 0L, "123.45000" to "98765.43000")
            assertColumnStats(
                    statsByPath.getValue(dec19Scale2.toString()),
                    2L,
                    0L,
                    "-12345678901234567.89000" to "12345678901234567.89000")
            assertColumnStats(
                    statsByPath.getValue(controlDec24Scale5.toString()),
                    2L,
                    0L,
                    "99999999999999999.00001" to "99999999999999999.99999")

            assertScan("SELECT count(*) FROM $table", rows = 8L, splits = 4L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '123.45000'", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '56.78000'", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '-12345678901234567.89000'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '99999999999999999.00001'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '0.12345'", rows = 0L, splits = 2L)

            val targetType = createDecimalType(24, 5)
            val hugeNeg = Int128.valueOf(BigInteger("-1234567890123456789000"))
            assertThat(splitPaths("add_files_long_decimal_widening", "v", Domain.singleValue(targetType, hugeNeg)))
                    .containsExactly(dec19Scale2.toString())

            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = 123.45000", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = -12345678901234567.89000", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = 99999999999999999.00001", 1L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun decimalNarrowerIntegerDigitsRejectedByAddFilesAndValidScaleWideningAccepted() {
        val dir = outputDir("decimal_overflow_target_precision")
        val dec10Scale2File = writeParquet(
                dir.resolve("dec10_2_overflow.parquet"),
                "SELECT CAST(123.45 AS DECIMAL(10, 2)) AS v UNION ALL SELECT CAST(12345678.99 AS DECIMAL(10, 2))")
        val controlDec12Scale4 = writeParquet(
                dir.resolve("control_dec12_4.parquet"),
                "SELECT CAST(10.0000 AS DECIMAL(12, 4)) AS v UNION ALL SELECT CAST(20.0000 AS DECIMAL(12, 4))")

        val narrowTable = "test_schema.add_files_decimal_narrow_int_digits"
        val validTable = "test_schema.add_files_decimal_equal_int_digits"
        computeActual("CREATE TABLE $narrowTable (v DECIMAL(11, 4))")
        computeActual("CREATE TABLE $validTable (v DECIMAL(12, 4))")
        try {
            // DECIMAL(10, 2) has 8 integer digits > DECIMAL(11, 4)'s 7 integer digits -> rejected at admission.
            assertTrinoExceptionThrownBy {
                addFiles("add_files_decimal_narrow_int_digits", dec10Scale2File)
            }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)

            // DECIMAL(10, 2) -> DECIMAL(12, 4) has 8 integer digits each and scale 2 <= 4 -> admitted & prunes cleanly.
            addFiles("add_files_decimal_equal_int_digits", dec10Scale2File, controlDec12Scale4)

            val statsByPath = storedStats("add_files_decimal_equal_int_digits", "v")
            assertColumnStats(statsByPath.getValue(dec10Scale2File.toString()), 2L, 0L, "123.4500" to "12345678.9900")
            assertColumnStats(statsByPath.getValue(controlDec12Scale4.toString()), 2L, 0L, "10.0000" to "20.0000")

            val targetType = createDecimalType(12, 4)
            assertThat(splitPaths("add_files_decimal_equal_int_digits", "v", Domain.singleValue(targetType, 1_234_500L)))
                    .containsExactly(dec10Scale2File.toString())
            assertThat(splitPaths("add_files_decimal_equal_int_digits", "v", Domain.singleValue(targetType, 150_000L)))
                    .containsExactly(controlDec12Scale4.toString())
            assertScan("SELECT count(*) FROM $validTable WHERE v = DECIMAL '12345678.9900'", rows = 1L, splits = 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$validTable WHERE v = 12345678.9900", 1L)
        }
        finally {
            tryDropTable(narrowTable)
            tryDropTable(validTable)
        }
    }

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
    fun legacySeededImportedDecimalBoundsRetainMatchingRowsAndStillPruneDisjointFiles() {
        val dir = outputDir("legacy_seeded_decimal_bounds")
        val legacyMatch = writeParquet(
                dir.resolve("legacy_match.parquet"),
                "SELECT CAST(123.45 AS DECIMAL(10, 2)) AS v UNION ALL SELECT CAST(999.99 AS DECIMAL(10, 2))")
        val legacyDisjointHigh = writeParquet(
                dir.resolve("legacy_disjoint_high.parquet"),
                "SELECT CAST(5000.00 AS DECIMAL(10, 2)) AS v UNION ALL SELECT CAST(6000.00 AS DECIMAL(10, 2))")
        val sameScaleImported = writeParquet(
                dir.resolve("same_scale_imported.parquet"),
                "SELECT CAST(1.2345 AS DECIMAL(12, 4)) AS v UNION ALL SELECT CAST(1.5000 AS DECIMAL(12, 4))")
        val legacyAfterStruct = writeParquet(
                dir.resolve("legacy_after_struct.parquet"),
                "SELECT {'a': 1, 'b': 2} AS extra, CAST(333.33 AS DECIMAL(10, 2)) AS v")

        val tableName = "legacy_seeded_decimal_bounds"
        val table = "test_schema.$tableName"
        computeActual("CREATE TABLE $table (v DECIMAL(12, 4))")
        try {
            addFiles(tableName, legacyMatch, legacyDisjointHigh, sameScaleImported)
            computeActual(
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', " +
                            "table_name => '$tableName', " +
                            "files => ARRAY['${legacyAfterStruct.toAbsolutePath()}'], " +
                            "ignore_extra_columns => true)")
            // Native Trino INSERT (mapping_id IS NULL) to verify non-imported decimal pruning stays direct.
            computeActual("INSERT INTO $table VALUES (DECIMAL '8000.0000'), (DECIMAL '9000.0000')")

            // Seed old pre-RV-20b wrong-scale bounds (10^(4-2) = 100x too small) directly in catalog metadata.
            seedColumnStatBounds(tableName, "v", legacyMatch.toString(), "1.2345", "9.9999")
            seedColumnStatBounds(tableName, "v", legacyDisjointHigh.toString(), "50.0000", "60.0000")
            seedColumnStatBounds(tableName, "v", legacyAfterStruct.toString(), "3.3333", "3.3333")

            val seeded = storedStats(tableName, "v")
            assertThat(seeded.getValue(legacyMatch.toString()).minValue).isEqualTo("1.2345")
            assertThat(seeded.getValue(legacyMatch.toString()).maxValue).isEqualTo("9.9999")
            assertThat(seeded.getValue(legacyDisjointHigh.toString()).minValue).isEqualTo("50.0000")
            assertThat(seeded.getValue(legacyAfterStruct.toString()).minValue).isEqualTo("3.3333")

            // Matching rows in legacy files MUST be retained while genuinely disjoint files still prune.
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '123.4500'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '999.9900'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '333.3300'", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '5000.0000'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '8000.0000'", rows = 1L, splits = 1L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '7000.0000'", rows = 0L, splits = 0L)
            assertScan("SELECT count(*) FROM $table WHERE v > DECIMAL '2000.0000'", rows = 4L, splits = 2L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '1.2345'", rows = 1L, splits = 2L)

            // Verify direct SplitManager injection, bounded per-file inspection budget, and fail-safe
            // retention when no filesystem is available (while native files still prune).
            val targetType = createDecimalType(12, 4)
            assertThat(splitPaths(tableName, "v", Domain.singleValue(targetType, 1_234_500L)))
                    .containsExactly(legacyMatch.toString())
            assertThat(splitPaths(tableName, "v", Domain.singleValue(targetType, 70_000_000L)))
                    .isEmpty()

            // With budget=1 on disjoint query 7000.0000: native file prunes with 0 footer reads,
            // 1 of the 4 imported files is inspected and pruned, and the remaining 3 beyond budget
            // are retained conservatively.
            val budgetLimited = splitPaths(
                    tableName,
                    "v",
                    Domain.singleValue(targetType, 70_000_000L),
                    maxDecimalFooterInspections = 1)
            assertThat(budgetLimited).hasSize(3)
            assertThat(budgetLimited).allSatisfy { path ->
                assertThat(path).isIn(
                        legacyMatch.toString(),
                        legacyDisjointHigh.toString(),
                        sameScaleImported.toString(),
                        legacyAfterStruct.toString())
            }

            // Without a filesystem factory (legacy 4-arg constructor), all 4 imported files are
            // conservatively retained while the native file (mapping_id IS NULL) still prunes.
            val withoutFs = splitPaths(
                    tableName,
                    "v",
                    Domain.singleValue(targetType, 70_000_000L),
                    injectFileSystem = false)
            assertThat(withoutFs).containsExactlyInAnyOrder(
                    legacyMatch.toString(),
                    legacyDisjointHigh.toString(),
                    sameScaleImported.toString(),
                    legacyAfterStruct.toString())

            // With fs.cache.enabled=true policy (footerInspectionEnabled=false), all 4 imported
            // files are conservatively retained with zero guard I/O while the native file still prunes.
            val cacheEnabled = splitPaths(
                    tableName,
                    "v",
                    Domain.singleValue(targetType, 70_000_000L),
                    footerInspectionEnabled = false)
            assertThat(cacheEnabled).containsExactlyInAnyOrder(
                    legacyMatch.toString(),
                    legacyDisjointHigh.toString(),
                    sameScaleImported.toString(),
                    legacyAfterStruct.toString())
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun legacyContradictoryCatalogStatsRetainMatchingRowsAndStillPruneDisjointFile() {
        val tableName = "legacy_contradictory_catalog_stats"
        val table = "test_schema.$tableName"
        val dir = outputDir(tableName)
        val invertedBounds = writeRequiredInt64Parquet(dir.resolve("inverted_bounds.parquet"), listOf(11L, 111L))
        val requiredWithNulls = writeRequiredInt64Parquet(dir.resolve("required_with_nulls.parquet"), listOf(12L, 112L))
        val disjoint = writeRequiredInt64Parquet(dir.resolve("disjoint.parquet"), listOf(300L, 400L))

        createDuckdbConnection().use { connection ->
            connection.createStatement().use { statement ->
                statement.execute("CREATE TABLE ducklake_db.$table (v BIGINT NOT NULL)")
            }
        }
        try {
            addFiles(tableName, invertedBounds, requiredWithNulls, disjoint)

            // Simulate metadata left by an older writer without changing any Parquet footer.
            // Both bounds would exclude real matches if trusted. The second file has the same
            // ordered bounds as the control; only its positive null count contradicts NOT NULL.
            seedColumnStatBounds(tableName, "v", invertedBounds.toString(), "200", "100")
            seedIsolatedColumnStatBounds(
                    getIsolatedCatalog(), tableName, "v", requiredWithNulls.toString(), "300", "400", nullCount = 1L)
            val seeded = storedStats(tableName, "v")
            assertColumnStats(seeded.getValue(invertedBounds.toString()), 2L, 0L, "200" to "100", null)
            assertColumnStats(seeded.getValue(requiredWithNulls.toString()), 2L, 1L, "300" to "400", null)
            assertColumnStats(seeded.getValue(disjoint.toString()), 2L, 0L, "300" to "400", null)

            // Reopen the persisted catalog and test its range API directly, before any connector fallback.
            val isolated = getIsolatedCatalog()
            val config = DucklakeConfig()
                    .setCatalogDatabaseUrl(isolated.jdbcUrl)
                    .setCatalogDatabaseUser(isolated.user)
                    .setCatalogDatabasePassword(isolated.password)
                    .setDataPath(isolated.dataDir.toAbsolutePath().toString())
            JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog ->
                val snapshotId = catalog.currentSnapshotId
                val tableId = requireNotNull(catalog.getTable("test_schema", tableName, snapshotId)).tableId
                val column = catalog.getTableColumns(tableId, snapshotId).single()
                assertThat(column.nullsAllowed).isFalse()
                val filesByPath = catalog.getDataFiles(tableId, snapshotId).associateBy { it.path }
                assertThat(filesByPath.keys).containsExactlyInAnyOrder(
                        invertedBounds.toString(), requiredWithNulls.toString(), disjoint.toString())
                val range = ColumnRangePredicate(column.columnId, "10", "20")
                assertThat(catalog.findDataFileIdsInRange(tableId, snapshotId, range))
                        .containsExactlyInAnyOrder(
                                filesByPath.getValue(invertedBounds.toString()).dataFileId,
                                filesByPath.getValue(requiredWithNulls.toString()).dataFileId)
            }

            val filtered = "FROM $table WHERE v BETWEEN BIGINT '10' AND BIGINT '20'"
            assertScan("SELECT count(*) $filtered", rows = 2L, splits = 2L)
            assertThat(computeActual("SELECT v $filtered").onlyColumnAsSet).containsExactlyInAnyOrder(11L, 12L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun contradictoryRequiredLeafAllNullMixedRowGroupsCannotDropMatchingDecimalRow() {
        val dir = outputDir("contradictory_required_decimal_mixed_rg")
        // Build two multi-row-group Parquet files where RG1 actually holds matching value 123.45
        // and RG2 holds [500.00, 600.00]: one rescaled DECIMAL(10, 2) and one same-scale DECIMAL(12, 4).
        val rescaledPath = writeMultiRowGroupParquet(
                dir.resolve("req_rescaled_mixed_rg.parquet"),
                "SELECT CASE WHEN i = 1 THEN CAST(123.45 AS DECIMAL(10, 2)) " +
                        "WHEN i <= 2048 THEN CAST(124.00 AS DECIMAL(10, 2)) " +
                        "WHEN i = 2049 THEN CAST(500.00 AS DECIMAL(10, 2)) " +
                        "ELSE CAST(600.00 AS DECIMAL(10, 2)) END AS v " +
                        "FROM range(1, 4097) t(i) ORDER BY i",
                rowGroupSize = 2048)
        val sameScalePath = writeMultiRowGroupParquet(
                dir.resolve("req_same_scale_mixed_rg.parquet"),
                "SELECT CASE WHEN i = 1 THEN CAST(123.4500 AS DECIMAL(12, 4)) " +
                        "WHEN i <= 2048 THEN CAST(124.0000 AS DECIMAL(12, 4)) " +
                        "WHEN i = 2049 THEN CAST(500.0000 AS DECIMAL(12, 4)) " +
                        "ELSE CAST(600.0000 AS DECIMAL(12, 4)) END AS v " +
                        "FROM range(1, 4097) t(i) ORDER BY i",
                rowGroupSize = 2048)
        val disjointControl = writeParquet(
                dir.resolve("disjoint_control.parquet"),
                "SELECT CAST(9000.0000 AS DECIMAL(12, 4)) AS v UNION ALL SELECT CAST(9500.0000 AS DECIMAL(12, 4))")

        // Mark column `v` REQUIRED in the Parquet schema before registering so both files have a
        // real required leaf (maxDefinitionLevel == 0).
        rewriteFooter(rescaledPath, rescaledPath) { meta ->
            meta.schema[1].setRepetition_type(org.apache.parquet.format.FieldRepetitionType.REQUIRED)
        }
        rewriteFooter(sameScalePath, sameScalePath) { meta ->
            meta.schema[1].setRepetition_type(org.apache.parquet.format.FieldRepetitionType.REQUIRED)
        }

        val tableName = "contradictory_req_decimal_mixed_rg"
        val table = "test_schema.$tableName"
        computeActual("CREATE TABLE $table (v DECIMAL(12, 4))")
        try {
            addFiles(tableName, rescaledPath, sameScalePath, disjointControl)

            // Patch both registered files on disk to simulate legacy contradictory footers:
            // RG1 has required leaf with null_count == num_values and absent bounds (while still
            // holding real row 123.45), RG2 has [500.00, 600.00]; seed catalog bounds [500, 600].
            for (path in listOf(rescaledPath, sameScalePath)) {
                rewriteFooter(path, path) { meta ->
                    val rg1Chunk = meta.row_groups[0].columns[0].meta_data
                    val stats = rg1Chunk.statistics
                    stats.setNull_count(rg1Chunk.num_values)
                    stats.unsetMin_value()
                    stats.unsetMax_value()
                    stats.unsetMin()
                    stats.unsetMax()
                }
                val newSize = Files.size(path)
                val newFooterLen = footerLengthOf(path)
                updateCatalogFileSizes(tableName, path.toString(), newSize, newFooterLen)
                seedColumnStatBounds(tableName, "v", path.toString(), "500.0000", "600.0000")
            }

            // Coordinator guard must invalidate exclusion for both contradictory files (keeping
            // matching rows in RG1), worker must skip unsafe pushdown and return both 123.4500 rows,
            // while disjointControl is still pruned (2 splits scanned, not 3).
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '123.4500'", rows = 2L, splits = 2L)
            assertScan("SELECT count(*) FROM $table WHERE v = DECIMAL '9000.0000'", rows = 1L, splits = 3L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun multiScanSameQuerySharesCumulativeFooterBudgetWhileSeparateQueryGetsFreshBudget() {
        val dir = outputDir("multi_scan_shared_budget")
        val base = writeParquet(
                dir.resolve("base.parquet"),
                "SELECT CAST(5000.00 AS DECIMAL(10, 2)) AS v UNION ALL SELECT CAST(6000.00 AS DECIMAL(10, 2))")
        // 3 files per table × ~3.5 MiB footer = ~10.5 MiB per table (~21 MiB combined > 16 MiB cap).
        val t1Files = (1..3).map { idx ->
            writePaddedFooterParquet(base, dir.resolve("t1_$idx.parquet"), padBytes = 3 * 1024 * 1024 + 512 * 1024)
        }
        val t2Files = (1..3).map { idx ->
            writePaddedFooterParquet(base, dir.resolve("t2_$idx.parquet"), padBytes = 3 * 1024 * 1024 + 512 * 1024)
        }

        val t1Name = "shared_budget_t1"
        val t2Name = "shared_budget_t2"
        val t1 = "test_schema.$t1Name"
        val t2 = "test_schema.$t2Name"
        computeActual("CREATE TABLE $t1 (v DECIMAL(12, 4))")
        computeActual("CREATE TABLE $t2 (v DECIMAL(12, 4))")
        try {
            addFiles(t1Name, *t1Files.toTypedArray())
            addFiles(t2Name, *t2Files.toTypedArray())

            // Single query scanning both t1 and t2 shares ONE 16 MiB cumulative budget:
            // at most 4 of the 6 (~3.5 MiB) files fit in 16 MiB (~14 MiB), so 2 files must be
            // conservatively retained rather than resetting the budget per getSplits.
            assertScan(
                    "SELECT count(*) FROM (" +
                            "SELECT v FROM $t1 WHERE v = DECIMAL '123.4500' " +
                            "UNION ALL " +
                            "SELECT v FROM $t2 WHERE v = DECIMAL '123.4500')",
                    rows = 0L,
                    splits = 2L)

            // Separate-query control: a fresh query on t2 alone gets a fresh 16 MiB budget and
            // inspects + prunes all 3 (~10.5 MiB) files cleanly.
            assertScan("SELECT count(*) FROM $t2 WHERE v = DECIMAL '123.4500'", rows = 0L, splits = 0L)
        }
        finally {
            tryDropTable(t1)
            tryDropTable(t2)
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

    private fun updateCatalogFileSizes(tableName: String, filePath: String, fileSize: Long, footerSize: Long) =
        updateIsolatedCatalogFileSizes(getIsolatedCatalog(), tableName, filePath, fileSize, footerSize)

    private fun seedColumnStatBounds(
            tableName: String,
            columnName: String,
            filePath: String,
            minValue: String,
            maxValue: String) =
        seedIsolatedColumnStatBounds(getIsolatedCatalog(), tableName, columnName, filePath, minValue, maxValue)

    private fun outputDir(name: String): Path {
        val dir = getIsolatedCatalog().dataDir.parent.resolve("stats_correctness_$name")
        Files.createDirectories(dir)
        return dir
    }

    private fun writeParquet(path: Path, query: String): Path {
        val absolute = path.toAbsolutePath()
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.execute("COPY ($query) TO '$absolute' (FORMAT PARQUET)")
            }
        }
        return absolute
    }

    private fun writeMultiRowGroupParquet(path: Path, query: String, rowGroupSize: Int): Path {
        val absolute = path.toAbsolutePath()
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.execute("COPY ($query) TO '$absolute' (FORMAT PARQUET, ROW_GROUP_SIZE $rowGroupSize)")
            }
        }
        return absolute
    }

    private fun addFiles(tableName: String, vararg paths: Path) {
        val arrayLiteral = paths.joinToString(", ") { "'${it.toAbsolutePath()}'" }
        computeActual(
                "CALL ducklake.system.add_files(" +
                        "schema_name => 'test_schema', " +
                        "table_name => '$tableName', " +
                        "files => ARRAY[$arrayLiteral])")
    }

    private fun storedStats(tableName: String, columnName: String): Map<String, StoredColumnStats> =
        loadIsolatedStoredStats(getIsolatedCatalog(), tableName, columnName)

    private fun splitPaths(
            tableName: String,
            columnName: String,
            domain: Domain,
            injectFileSystem: Boolean = true,
            maxDecimalFooterInspections: Int? = null,
            footerInspectionEnabled: Boolean = true): List<String> =
        collectIsolatedSplitPaths(
                getIsolatedCatalog(),
                tableName,
                columnName,
                domain,
                injectFileSystem,
                maxDecimalFooterInspections,
                footerInspectionEnabled)

    private fun assertScan(sql: String, rows: Long, splits: Long) {
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("rows of %s", sql).containsExactly(rows)
        val scans = runner.coordinator.queryManager.getFullQueryInfo(result.queryId())
                .queryStats
                .operatorSummaries
                .filter { it.operatorType == "ScanFilterAndProjectOperator" || it.operatorType == "TableScanOperator" }
        val scanned = scans.sumOf { summary ->
            if (summary.totalDrivers == 1L && summary.physicalInputDataSize.toBytes() == 0L) 0L else summary.totalDrivers
        }
        assertThat(scanned).`as`("splits scanned by %s", sql).isEqualTo(splits)
    }

    private fun assertDuckdbCount(sql: String, expected: Long) {
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.executeQuery(sql).use { rs ->
                    assertThat(rs.next()).isTrue()
                    assertThat(rs.getLong(1)).`as`(sql).isEqualTo(expected)
                }
            }
        }
    }
}

private fun writePaddedFooterParquet(source: Path, destination: Path, padBytes: Int): Path {
    val bytes = Files.readAllBytes(source)
    val oldFooterLen = java.nio.ByteBuffer.wrap(bytes, bytes.size - 8, 4).order(java.nio.ByteOrder.LITTLE_ENDIAN).int
    val oldFooterStart = bytes.size - 8 - oldFooterLen
    val metadata = org.apache.parquet.format.Util.readFileMetaData(
            java.io.ByteArrayInputStream(bytes, oldFooterStart, oldFooterLen))
    val kv = metadata.getKey_value_metadata()?.toMutableList() ?: mutableListOf()
    kv.add(org.apache.parquet.format.KeyValue("test.padding").setValue("x".repeat(padBytes)))
    metadata.setKey_value_metadata(kv)
    val newFooter = java.io.ByteArrayOutputStream()
    org.apache.parquet.format.Util.writeFileMetaData(metadata, newFooter)
    val footerBytes = newFooter.toByteArray()
    val out = java.io.ByteArrayOutputStream(oldFooterStart + footerBytes.size + 8)
    out.write(bytes, 0, oldFooterStart)
    out.write(footerBytes)
    out.write(java.nio.ByteBuffer.allocate(4).order(java.nio.ByteOrder.LITTLE_ENDIAN).putInt(footerBytes.size).array())
    out.write("PAR1".toByteArray(Charsets.US_ASCII))
    Files.write(destination, out.toByteArray())
    return destination.toAbsolutePath()
}

private fun footerLengthOf(path: Path): Long {
    val bytes = Files.readAllBytes(path)
    return java.nio.ByteBuffer.wrap(bytes, bytes.size - 8, 4).order(java.nio.ByteOrder.LITTLE_ENDIAN).int.toLong()
}

private fun updateIsolatedCatalogFileSizes(
        isolated: DucklakeCatalogGenerator.IsolatedCatalog,
        tableName: String,
        filePath: String,
        fileSize: Long,
        footerSize: Long) {
    DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
        connection.prepareStatement(
                "UPDATE ducklake_data_file f " +
                        "SET file_size_bytes = ?, footer_size = ? " +
                        "FROM ducklake_table t " +
                        "WHERE f.table_id = t.table_id " +
                        "AND t.table_name = ? AND f.path = ? " +
                        "AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL")
                .use { statement ->
                    statement.setLong(1, fileSize)
                    statement.setLong(2, footerSize)
                    statement.setString(3, tableName)
                    statement.setString(4, filePath)
                    assertThat(statement.executeUpdate()).isEqualTo(1)
                }
    }
}

private fun seedIsolatedColumnStatBounds(
        isolated: DucklakeCatalogGenerator.IsolatedCatalog,
        tableName: String,
        columnName: String,
        filePath: String,
        minValue: String,
        maxValue: String,
        nullCount: Long? = null) {
    DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
        connection.prepareStatement(
                "UPDATE ducklake_file_column_stats s " +
                        "SET min_value = ?, max_value = ?, null_count = COALESCE(?, s.null_count) " +
                        "FROM ducklake_data_file f, ducklake_column c, ducklake_table t " +
                        "WHERE s.data_file_id = f.data_file_id " +
                        "AND s.table_id = t.table_id AND s.column_id = c.column_id " +
                        "AND c.table_id = t.table_id " +
                        "AND t.table_name = ? AND c.column_name = ? AND f.path = ? " +
                        "AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL AND f.end_snapshot IS NULL")
                .use { statement ->
                    statement.setString(1, minValue)
                    statement.setString(2, maxValue)
                    statement.setObject(3, nullCount, Types.BIGINT)
                    statement.setString(4, tableName)
                    statement.setString(5, columnName)
                    statement.setString(6, filePath)
                    assertThat(statement.executeUpdate()).isEqualTo(1)
                }
    }
}

private fun loadIsolatedStoredStats(
        isolated: DucklakeCatalogGenerator.IsolatedCatalog,
        tableName: String,
        columnName: String): Map<String, StoredColumnStats> {
    DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
        connection.prepareStatement(
                "SELECT f.path, s.column_size_bytes, s.value_count, s.null_count, " +
                        "s.min_value, s.max_value, s.contains_nan " +
                        "FROM ducklake_file_column_stats s " +
                        "JOIN ducklake_data_file f ON f.data_file_id = s.data_file_id " +
                        "JOIN ducklake_column c ON c.table_id = s.table_id AND c.column_id = s.column_id " +
                        "JOIN ducklake_table t ON t.table_id = s.table_id " +
                        "WHERE t.table_name = ? AND c.column_name = ? " +
                        "AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL AND f.end_snapshot IS NULL")
                .use { statement ->
                    statement.setString(1, tableName)
                    statement.setString(2, columnName)
                    statement.executeQuery().use { rs ->
                        val out = linkedMapOf<String, StoredColumnStats>()
                        while (rs.next()) {
                            val path = rs.getString(1)
                            val size = rs.getLong(2)
                            val valueCount = rs.getLong(3).takeUnless { rs.wasNull() }
                            val nullCount = rs.getLong(4).takeUnless { rs.wasNull() }
                            val minValue = rs.getString(5)
                            val maxValue = rs.getString(6)
                            val containsNan = rs.getBoolean(7).takeUnless { rs.wasNull() }
                            out[path] = StoredColumnStats(
                                    path, size, valueCount, nullCount, minValue, maxValue, containsNan)
                        }
                        return out
                    }
                }
    }
}

private fun collectIsolatedSplitPaths(
        isolated: DucklakeCatalogGenerator.IsolatedCatalog,
        tableName: String,
        columnName: String,
        domain: Domain,
        injectFileSystem: Boolean,
        maxDecimalFooterInspections: Int?,
        footerInspectionEnabled: Boolean): List<String> {
    val config = DucklakeConfig()
            .setCatalogDatabaseUrl(isolated.jdbcUrl)
            .setCatalogDatabaseUser(isolated.user)
            .setCatalogDatabasePassword(isolated.password)
            .setDataPath(isolated.dataDir.toAbsolutePath().toString())
    JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog: DucklakeCatalog ->
        val snapshotId = catalog.currentSnapshotId
        val table = catalog.getTable("test_schema", tableName, snapshotId)!!
        val column = catalog.getTableColumns(table.tableId, snapshotId).single { it.columnName == columnName }
        val handle = DucklakeColumnHandle(column.columnId, columnName, domain.type, true)
        val tableHandle = DucklakeTableHandle(
                "test_schema", tableName, table.tableId, snapshotId,
                TupleDomain.withColumnDomains(mapOf(handle to domain)), TupleDomain.all())
        val pathResolver = DucklakePathResolver(catalog, config)
        val splitManager = if (!injectFileSystem) {
            DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
        }
        else {
            DucklakeSplitManager(
                    catalog,
                    config,
                    pathResolver,
                    NoopSplitAffinityProvider(),
                    DefaultDucklakeFileSystemFactory(LocalFileSystemFactory(Path.of("/"))),
                    ParquetReaderConfig(),
                    FileFormatDataSourceStats(),
                    maxStatsGuardFooterInspections = maxDecimalFooterInspections
                            ?: DucklakeCatalogStatsGuard.DEFAULT_MAX_INSPECTED_FILES,
                    footerInspectionEnabled = footerInspectionEnabled)
        }
        splitManager.getSplits(null, SESSION, tableHandle, mutableSetOf(), Constraint.alwaysTrue()).use { source ->
            val paths = mutableListOf<String>()
            while (!source.isFinished) {
                source.getNextBatch(1000, DynamicFilterSnapshot.EMPTY).get()
                        .forEach { paths += (it as DucklakeSplit).dataFilePath }
            }
            return paths
        }
    }
}
