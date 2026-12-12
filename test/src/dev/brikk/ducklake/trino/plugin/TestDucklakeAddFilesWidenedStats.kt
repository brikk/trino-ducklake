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

import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.DynamicFilterSnapshot
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.Range
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.predicate.ValueSet
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.testing.connector.TestingConnectorSession.SESSION
import org.apache.parquet.format.FileMetaData
import org.apache.parquet.format.Util
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

/**
 * End-to-end verification of Q-06: `add_files` importing real Parquet files whose physical leaf
 * width is narrower than the target DuckLake table column (`INT32 -> BIGINT`, `FLOAT -> DOUBLE`).
 * Verifies exact persisted `ducklake_file_column_stats` (bounds + compressed/value/null counts),
 * same-width controls, negative and special float bounds (`NaN`, `-Infinity`, `+Infinity`), and
 * that catalog-stats pruning cannot lose rows.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeAddFilesWidenedStats : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "add-files-widened-stats"

    private data class StoredColumnStats(
            val path: String,
            val columnSizeBytes: Long,
            val valueCount: Long?,
            val nullCount: Long?,
            val minValue: String?,
            val maxValue: String?,
            val containsNan: Boolean?)

    @Test
    fun int32IntoBigintPreservesExactBoundsCountsAndPruning() {
        val dir = outputDir("int32_to_bigint")
        val negFile = writeParquet(
                dir.resolve("neg_int32.parquet"),
                "SELECT (-2147483648)::INTEGER AS v UNION ALL SELECT (-10)::INTEGER UNION ALL SELECT NULL::INTEGER")
        val posFile = writeParquet(
                dir.resolve("pos_int32.parquet"),
                "SELECT 100::INTEGER AS v UNION ALL SELECT 2147483647::INTEGER")
        val allNullFile = writeParquet(
                dir.resolve("null_int32.parquet"),
                "SELECT NULL::INTEGER AS v UNION ALL SELECT NULL::INTEGER")
        val controlInt64File = writeParquet(
                dir.resolve("control_int64.parquet"),
                "SELECT 5000000000::BIGINT AS v UNION ALL SELECT 6000000000::BIGINT")

        val table = "test_schema.add_files_int32_to_bigint"
        computeActual("CREATE TABLE $table (v BIGINT)")
        try {
            addFiles("add_files_int32_to_bigint", negFile, posFile, allNullFile, controlInt64File)

            val statsByPath = storedStats("add_files_int32_to_bigint", "v")
            assertThat(statsByPath).hasSize(4)

            val negStats = statsByPath.getValue(negFile.toString())
            assertThat(negStats.columnSizeBytes).isGreaterThan(0L)
            assertThat(negStats.valueCount).isEqualTo(2L)
            assertThat(negStats.nullCount).isEqualTo(1L)
            assertThat(negStats.minValue).isEqualTo("-2147483648")
            assertThat(negStats.maxValue).isEqualTo("-10")

            val posStats = statsByPath.getValue(posFile.toString())
            assertThat(posStats.columnSizeBytes).isGreaterThan(0L)
            assertThat(posStats.valueCount).isEqualTo(2L)
            assertThat(posStats.nullCount).isEqualTo(0L)
            assertThat(posStats.minValue).isEqualTo("100")
            assertThat(posStats.maxValue).isEqualTo("2147483647")

            val allNullStats = statsByPath.getValue(allNullFile.toString())
            assertThat(allNullStats.columnSizeBytes).isGreaterThan(0L)
            assertThat(allNullStats.valueCount).isEqualTo(0L)
            assertThat(allNullStats.nullCount).isEqualTo(2L)
            assertThat(allNullStats.minValue).isNull()
            assertThat(allNullStats.maxValue).isNull()

            val ctrlStats = statsByPath.getValue(controlInt64File.toString())
            assertThat(ctrlStats.columnSizeBytes).isGreaterThan(0L)
            assertThat(ctrlStats.valueCount).isEqualTo(2L)
            assertThat(ctrlStats.nullCount).isEqualTo(0L)
            assertThat(ctrlStats.minValue).isEqualTo("5000000000")
            assertThat(ctrlStats.maxValue).isEqualTo("6000000000")

            // Real Trino SQL reads & pruning: exact rows + pruned split counts.
            // The all-null file has unknown bounds, so non-null range predicates keep it (at most 1 extra split),
            // while the other out-of-range files are pruned.
            assertScan("SELECT count(*) FROM $table", rows = 9L, splits = 4L)
            assertScan("SELECT count(*) FROM $table WHERE v = BIGINT '-2147483648'", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $table WHERE v = BIGINT '-10'", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $table WHERE v = BIGINT '100'", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $table WHERE v = BIGINT '2147483647'", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $table WHERE v = BIGINT '5000000000'", rows = 1L, splits = 2L)
            assertScan("SELECT count(*) FROM $table WHERE v BETWEEN BIGINT '0' AND BIGINT '50'", rows = 0L, splits = 1L)
            assertScan("SELECT count(*) FROM $table WHERE v IS NULL", rows = 3L, splits = 4L)

            assertThat(splitPaths("add_files_int32_to_bigint", "v", Domain.singleValue(BIGINT, -2147483648L)))
                    .containsExactlyInAnyOrder(negFile.toString(), allNullFile.toString())
            assertThat(splitPaths("add_files_int32_to_bigint", "v", Domain.singleValue(BIGINT, 2147483647L)))
                    .containsExactlyInAnyOrder(posFile.toString(), allNullFile.toString())
            assertThat(splitPaths("add_files_int32_to_bigint", "v", Domain.singleValue(BIGINT, 5000000000L)))
                    .containsExactlyInAnyOrder(controlInt64File.toString(), allNullFile.toString())

            // Cross-engine check: DuckDB reads and prunes using the stats Trino wrote.
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = -2147483648", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = 2147483647", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = 5000000000", 1L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun floatIntoDoublePreservesExactBoundsSpecialValuesCountsAndPruning() {
        val dir = outputDir("float_to_double")
        val negFile = writeParquet(
                dir.resolve("neg_float.parquet"),
                "SELECT (-3.5)::FLOAT AS v UNION ALL SELECT (-0.1)::FLOAT UNION ALL SELECT NULL::FLOAT")
        val posFile = writeParquet(
                dir.resolve("pos_float.parquet"),
                "SELECT 0.1::FLOAT AS v UNION ALL SELECT 1.2::FLOAT")
        val infFile = writeParquet(
                dir.resolve("inf_float.parquet"),
                "SELECT '-Infinity'::FLOAT AS v UNION ALL SELECT 'Infinity'::FLOAT")
        val nanOnlyFile = writeParquet(
                dir.resolve("nan_only_float.parquet"),
                "SELECT 'NaN'::FLOAT AS v UNION ALL SELECT 'NaN'::FLOAT")
        val finiteAndNanFile = writeParquet(
                dir.resolve("finite_nan_float.parquet"),
                "SELECT 2.5::FLOAT AS v UNION ALL SELECT 'NaN'::FLOAT")
        val trinoFiniteFile = writeTrinoRealParquet(
                "add_files_trino_real_src",
                "(REAL '2.5'), (REAL '3.5')")
        val controlDoubleFile = writeParquet(
                dir.resolve("control_double.parquet"),
                "SELECT 10.25::DOUBLE AS v UNION ALL SELECT 20.5::DOUBLE")

        val table = "test_schema.add_files_float_to_double"
        computeActual("CREATE TABLE $table (v DOUBLE)")
        try {
            addFiles(
                    "add_files_float_to_double",
                    negFile,
                    posFile,
                    infFile,
                    nanOnlyFile,
                    finiteAndNanFile,
                    trinoFiniteFile,
                    controlDoubleFile)

            val statsByPath = storedStats("add_files_float_to_double", "v")
            assertThat(statsByPath).hasSize(7)

            val negStats = statsByPath.getValue(negFile.toString())
            assertThat(negStats.columnSizeBytes).isGreaterThan(0L)
            assertThat(negStats.valueCount).isEqualTo(2L)
            assertThat(negStats.nullCount).isEqualTo(1L)
            assertThat(negStats.minValue).isEqualTo("-3.5")
            assertThat(negStats.maxValue).isEqualTo((-0.1f).toDouble().toString())

            val posStats = statsByPath.getValue(posFile.toString())
            assertThat(posStats.columnSizeBytes).isGreaterThan(0L)
            assertThat(posStats.valueCount).isEqualTo(2L)
            assertThat(posStats.nullCount).isEqualTo(0L)
            assertThat(posStats.minValue).isEqualTo(0.1f.toDouble().toString())
            assertThat(posStats.maxValue).isEqualTo(1.2f.toDouble().toString())

            val infStats = statsByPath.getValue(infFile.toString())
            assertThat(infStats.columnSizeBytes).isGreaterThan(0L)
            assertThat(infStats.valueCount).isEqualTo(2L)
            assertThat(infStats.nullCount).isEqualTo(0L)
            assertThat(infStats.minValue).isEqualTo("-Infinity")
            assertThat(infStats.maxValue).isEqualTo("Infinity")

            val nanOnlyStats = statsByPath.getValue(nanOnlyFile.toString())
            assertThat(nanOnlyStats.columnSizeBytes).isGreaterThan(0L)
            assertThat(nanOnlyStats.valueCount).isEqualTo(2L)
            assertThat(nanOnlyStats.nullCount).isEqualTo(0L)
            assertThat(nanOnlyStats.minValue).isNull()
            assertThat(nanOnlyStats.maxValue).isNull()

            // Parquet chunks containing NaN omit/invalidate bounds -> conservative unknown, counts preserved.
            val finiteAndNanStats = statsByPath.getValue(finiteAndNanFile.toString())
            assertThat(finiteAndNanStats.columnSizeBytes).isGreaterThan(0L)
            assertThat(finiteAndNanStats.valueCount).isEqualTo(2L)
            assertThat(finiteAndNanStats.nullCount).isEqualTo(0L)
            assertThat(finiteAndNanStats.minValue).isNull()
            assertThat(finiteAndNanStats.maxValue).isNull()

            // Trino-written finite REAL Parquet file widens cleanly to exact DOUBLE bounds.
            val trinoFiniteStats = statsByPath.getValue(trinoFiniteFile.toString())
            assertThat(trinoFiniteStats.columnSizeBytes).isGreaterThan(0L)
            assertThat(trinoFiniteStats.valueCount).isEqualTo(2L)
            assertThat(trinoFiniteStats.nullCount).isEqualTo(0L)
            assertThat(trinoFiniteStats.minValue).isEqualTo("2.5")
            assertThat(trinoFiniteStats.maxValue).isEqualTo("3.5")
            assertThat(trinoFiniteStats.containsNan).isNull()

            val ctrlStats = statsByPath.getValue(controlDoubleFile.toString())
            assertThat(ctrlStats.columnSizeBytes).isGreaterThan(0L)
            assertThat(ctrlStats.valueCount).isEqualTo(2L)
            assertThat(ctrlStats.nullCount).isEqualTo(0L)
            assertThat(ctrlStats.minValue).isEqualTo("10.25")
            assertThat(ctrlStats.maxValue).isEqualTo("20.5")

            // Unfiltered Trino scan reads all 15 rows from the widened Parquet files.
            assertThat(computeScalar("SELECT count(*) FROM $table")).isEqualTo(15L)

            // Catalog-stats pruning via DucklakeSplitManager (driven directly because Trino's
            // row-group predicate on promoted FLOAT -> DOUBLE is a separate known issue).
            // Exact widened 0.1f (= 0.10000000149011612) must keep posFile and prune files whose
            // finite min exceeds it (trinoFiniteFile [2.5, 3.5] and controlDoubleFile [10.25, 20.5]).
            val atWidenedPosPointOne = splitPaths(
                    "add_files_float_to_double", "v", Domain.singleValue(DOUBLE, 0.1f.toDouble()))
            assertThat(atWidenedPosPointOne)
                    .contains(posFile.toString(), infFile.toString(), nanOnlyFile.toString(), finiteAndNanFile.toString())
                    .doesNotContain(trinoFiniteFile.toString(), controlDoubleFile.toString())

            // Predicate `v <= 0.1` (double 0.1 < 0.1f.toDouble()) must prune posFile, trinoFiniteFile,
            // and controlDoubleFile, while keeping negFile (-3.5, -0.1f), infFile, nanOnlyFile, finiteAndNanFile.
            val atMostDoublePointOne = splitPaths(
                    "add_files_float_to_double",
                    "v",
                    Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(DOUBLE, 0.1)), false))
            assertThat(atMostDoublePointOne)
                    .contains(negFile.toString(), infFile.toString(), nanOnlyFile.toString(), finiteAndNanFile.toString())
                    .doesNotContain(posFile.toString(), trinoFiniteFile.toString(), controlDoubleFile.toString())

            // Predicate `v < -0.1` must keep negFile because (-0.1f).toDouble() = -0.10000000149011612 < -0.1.
            val belowNegPointOne = splitPaths(
                    "add_files_float_to_double",
                    "v",
                    Domain.create(ValueSet.ofRanges(Range.lessThan(DOUBLE, -0.1)), false))
            assertThat(belowNegPointOne)
                    .contains(negFile.toString(), infFile.toString(), nanOnlyFile.toString(), finiteAndNanFile.toString())
                    .doesNotContain(posFile.toString(), trinoFiniteFile.toString(), controlDoubleFile.toString())

            // Predicate `v <= -10.0` prunes every file with a finite min > -10.0, keeping only
            // infFile (-Infinity) and files with unknown bounds (nanOnlyFile, finiteAndNanFile).
            val belowNegTen = splitPaths(
                    "add_files_float_to_double",
                    "v",
                    Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(DOUBLE, -10.0)), false))
            assertThat(belowNegTen)
                    .containsExactlyInAnyOrder(infFile.toString(), nanOnlyFile.toString(), finiteAndNanFile.toString())

            // Predicate `v > 5.0` keeps trinoFiniteFile because contains_nan is unknown (NULL),
            // so upper-bound pruning conservatively retains files whose NaN status is unverified.
            val aboveFive = splitPaths(
                    "add_files_float_to_double",
                    "v",
                    Domain.create(ValueSet.ofRanges(Range.greaterThan(DOUBLE, 5.0)), false))
            assertThat(aboveFive)
                    .contains(
                            infFile.toString(),
                            nanOnlyFile.toString(),
                            finiteAndNanFile.toString(),
                            trinoFiniteFile.toString(),
                            controlDoubleFile.toString())

            // Predicate `v > 0.1` must keep posFile (contains 0.1f.toDouble() > 0.1 and 1.2f.toDouble()).
            val aboveDoublePointOne = splitPaths(
                    "add_files_float_to_double",
                    "v",
                    Domain.create(ValueSet.ofRanges(Range.greaterThan(DOUBLE, 0.1)), false))
            assertThat(aboveDoublePointOne)
                    .contains(
                            posFile.toString(),
                            infFile.toString(),
                            nanOnlyFile.toString(),
                            finiteAndNanFile.toString(),
                            trinoFiniteFile.toString(),
                            controlDoubleFile.toString())

            // Cross-engine check: DuckDB SQL predicates over the same catalog stats lose zero rows.
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = CAST(0.1::FLOAT AS DOUBLE)", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v > 0.1::DOUBLE AND NOT isnan(v)", 8L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = CAST((-0.1)::FLOAT AS DOUBLE)", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v < (-0.1)::DOUBLE", 3L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = '-Infinity'::DOUBLE", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = 'Infinity'::DOUBLE", 1L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE isnan(v)", 3L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v = 20.5::DOUBLE", 1L)
        }
        finally {
            tryDropTable(table)
            tryDropTable("test_schema.add_files_trino_real_src")
        }
    }

    @Test
    fun uint32IntoBigintKeepsBoundsUnknownAndCannotPrune() {
        val dir = outputDir("uint32_to_bigint")
        val uint32File = writeParquet(
                dir.resolve("uint32_high.parquet"),
                "SELECT 3000000000::UINTEGER AS v UNION ALL SELECT 4000000000::UINTEGER UNION ALL SELECT NULL::UINTEGER")
        val controlFile = writeParquet(
                dir.resolve("control_int64.parquet"),
                "SELECT 10::BIGINT AS v UNION ALL SELECT 20::BIGINT")

        val table = "test_schema.add_files_uint32_to_bigint"
        computeActual("CREATE TABLE $table (v BIGINT)")
        try {
            addFiles("add_files_uint32_to_bigint", uint32File, controlFile)

            val statsByPath = storedStats("add_files_uint32_to_bigint", "v")
            val uintStats = statsByPath.getValue(uint32File.toString())
            assertThat(uintStats.columnSizeBytes).isGreaterThan(0L)
            assertThat(uintStats.valueCount).isEqualTo(2L)
            assertThat(uintStats.nullCount).isEqualTo(1L)
            assertThat(uintStats.minValue).isNull()
            assertThat(uintStats.maxValue).isNull()

            // Unknown bounds retain the unsigned file for both unsigned and sign-extended predicates
            // while still allowing the signed control file to prune.
            val signExtended = 3_000_000_000L.toInt().toLong()
            assertThat(splitPaths("add_files_uint32_to_bigint", "v", Domain.singleValue(BIGINT, signExtended)))
                    .containsExactly(uint32File.toString())
            assertThat(splitPaths("add_files_uint32_to_bigint", "v", Domain.singleValue(BIGINT, 3_000_000_000L)))
                    .containsExactly(uint32File.toString())
            assertThat(splitPaths(
                    "add_files_uint32_to_bigint",
                    "v",
                    Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 0L)), false)))
                    .containsExactly(uint32File.toString())
            assertThat(splitPaths("add_files_uint32_to_bigint", "v", Domain.singleValue(BIGINT, 15L)))
                    .containsExactlyInAnyOrder(uint32File.toString(), controlFile.toString())
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun malformedFooterStatWidthsSucceedWithUnknownBoundsAndPreservedCounts() {
        val dir = outputDir("malformed_footer_widths")
        val baseInt32 = writeParquet(
                dir.resolve("base_int32.parquet"),
                "SELECT 10::INTEGER AS v UNION ALL SELECT 20::INTEGER UNION ALL SELECT NULL::INTEGER")
        val baseFloat = writeParquet(
                dir.resolve("base_float.parquet"),
                "SELECT 1.5::FLOAT AS v UNION ALL SELECT 2.5::FLOAT UNION ALL SELECT NULL::FLOAT")

        val int32Short3 = rewriteFooterStats(
                baseInt32, dir.resolve("int32_short3.parquet"), byteArrayOf(10, 0, 0), byteArrayOf(20, 0, 0))
        val int32Wide5 = rewriteFooterStats(
                baseInt32, dir.resolve("int32_wide5.parquet"), byteArrayOf(10, 0, 0, 0, 99), byteArrayOf(20, 0, 0, 0, 99))
        val floatShort3 = rewriteFooterStats(
                baseFloat, dir.resolve("float_short3.parquet"), byteArrayOf(0, 0, -64), byteArrayOf(0, 0, 32))
        val floatWide5 = rewriteFooterStats(
                baseFloat,
                dir.resolve("float_wide5.parquet"),
                byteArrayOf(0, 0, -64, 63, 99),
                byteArrayOf(0, 0, 32, 64, 99))

        val intTable = "test_schema.add_files_malformed_int32"
        val floatTable = "test_schema.add_files_malformed_float"
        computeActual("CREATE TABLE $intTable (v BIGINT)")
        computeActual("CREATE TABLE $floatTable (v DOUBLE)")
        try {
            addFiles("add_files_malformed_int32", int32Short3, int32Wide5)
            addFiles("add_files_malformed_float", floatShort3, floatWide5)

            val intStats = storedStats("add_files_malformed_int32", "v")
            for (path in listOf(int32Short3, int32Wide5)) {
                val stat = intStats.getValue(path.toString())
                assertThat(stat.columnSizeBytes).isGreaterThan(0L)
                assertThat(stat.valueCount).isEqualTo(2L)
                assertThat(stat.nullCount).isEqualTo(1L)
                assertThat(stat.minValue).isNull()
                assertThat(stat.maxValue).isNull()
            }
            assertThat(splitPaths("add_files_malformed_int32", "v", Domain.singleValue(BIGINT, 999L)))
                    .containsExactlyInAnyOrder(int32Short3.toString(), int32Wide5.toString())

            val floatStats = storedStats("add_files_malformed_float", "v")
            for (path in listOf(floatShort3, floatWide5)) {
                val stat = floatStats.getValue(path.toString())
                assertThat(stat.columnSizeBytes).isGreaterThan(0L)
                assertThat(stat.valueCount).isEqualTo(2L)
                assertThat(stat.nullCount).isEqualTo(1L)
                assertThat(stat.minValue).isNull()
                assertThat(stat.maxValue).isNull()
            }
            assertThat(splitPaths("add_files_malformed_float", "v", Domain.singleValue(DOUBLE, -999.0)))
                    .containsExactlyInAnyOrder(floatShort3.toString(), floatWide5.toString())
        }
        finally {
            tryDropTable(intTable)
            tryDropTable(floatTable)
        }
    }

    @Test
    fun multiRowGroupNegativeInfinityFloatPreservesMinAndRetainsSplits() {
        val dir = outputDir("multi_rg_neg_inf")
        val floatMultiRg = writeMultiRowGroupParquet(
                dir.resolve("float_neg_inf_multi_rg.parquet"),
                "SELECT CASE WHEN i = 1 THEN '-Infinity'::FLOAT WHEN i <= 2048 THEN (-2.0)::FLOAT " +
                        "WHEN i = 2049 THEN (-1.0)::FLOAT ELSE (-0.5)::FLOAT END AS v " +
                        "FROM range(1, 4097) t(i) ORDER BY i",
                rowGroupSize = 2048)
        val doubleMultiRg = writeMultiRowGroupParquet(
                dir.resolve("double_neg_inf_multi_rg.parquet"),
                "SELECT CASE WHEN i = 1 THEN '-Infinity'::DOUBLE WHEN i <= 2048 THEN (-2.0)::DOUBLE " +
                        "WHEN i = 2049 THEN (-1.0)::DOUBLE ELSE (-0.5)::DOUBLE END AS v " +
                        "FROM range(1, 4097) t(i) ORDER BY i",
                rowGroupSize = 2048)
        val finitePositive = writeParquet(
                dir.resolve("finite_pos_float.parquet"),
                "SELECT 5.0::FLOAT AS v UNION ALL SELECT 10.0::FLOAT")

        assertThat(readParquetFooter(floatMultiRg).row_groups).hasSize(2)
        assertThat(readParquetFooter(doubleMultiRg).row_groups).hasSize(2)

        val table = "test_schema.add_files_multi_rg_neg_inf"
        computeActual("CREATE TABLE $table (v DOUBLE)")
        try {
            addFiles("add_files_multi_rg_neg_inf", floatMultiRg, doubleMultiRg, finitePositive)

            val statsByPath = storedStats("add_files_multi_rg_neg_inf", "v")
            for (path in listOf(floatMultiRg, doubleMultiRg)) {
                val stat = statsByPath.getValue(path.toString())
                assertThat(stat.columnSizeBytes).isGreaterThan(0L)
                assertThat(stat.valueCount).isEqualTo(4096L)
                assertThat(stat.nullCount).isEqualTo(0L)
                assertThat(stat.minValue).isEqualTo("-Infinity")
                assertThat(stat.maxValue).isEqualTo("-0.5")
            }

            // Predicate `v < -10.0` must retain both -Infinity files (and prune finitePositive [5, 10]).
            val belowNegTen = splitPaths(
                    "add_files_multi_rg_neg_inf",
                    "v",
                    Domain.create(ValueSet.ofRanges(Range.lessThan(DOUBLE, -10.0)), false))
            assertThat(belowNegTen)
                    .containsExactlyInAnyOrder(floatMultiRg.toString(), doubleMultiRg.toString())

            // Predicate `v <= -2.0` must also retain both -Infinity files.
            val atMostNegTwo = splitPaths(
                    "add_files_multi_rg_neg_inf",
                    "v",
                    Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(DOUBLE, -2.0)), false))
            assertThat(atMostNegTwo)
                    .containsExactlyInAnyOrder(floatMultiRg.toString(), doubleMultiRg.toString())

            // Cross-engine DuckDB query verifies no rows are lost.
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v < -10.0::DOUBLE", 2L)
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$table WHERE v <= -2.0::DOUBLE", 4096L)
        }
        finally {
            tryDropTable(table)
        }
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

    private fun readParquetFooter(path: Path): FileMetaData {
        val bytes = Files.readAllBytes(path)
        val footerLen = ByteBuffer.wrap(bytes, bytes.size - 8, 4).order(ByteOrder.LITTLE_ENDIAN).int
        val footerStart = bytes.size - 8 - footerLen
        return Util.readFileMetaData(ByteArrayInputStream(bytes, footerStart, footerLen))
    }

    private fun rewriteFooterStats(source: Path, destination: Path, minBytes: ByteArray, maxBytes: ByteArray): Path {
        val bytes = Files.readAllBytes(source)
        val oldFooterLen = ByteBuffer.wrap(bytes, bytes.size - 8, 4).order(ByteOrder.LITTLE_ENDIAN).int
        val oldFooterStart = bytes.size - 8 - oldFooterLen
        val metadata = Util.readFileMetaData(ByteArrayInputStream(bytes, oldFooterStart, oldFooterLen))
        for (rg in metadata.row_groups) {
            for (chunk in rg.columns) {
                val stats = chunk.meta_data.statistics
                stats.setMin_value(minBytes)
                stats.setMax_value(maxBytes)
            }
        }
        val newFooter = ByteArrayOutputStream()
        Util.writeFileMetaData(metadata, newFooter)
        val footerBytes = newFooter.toByteArray()
        val out = ByteArrayOutputStream(oldFooterStart + footerBytes.size + 8)
        out.write(bytes, 0, oldFooterStart)
        out.write(footerBytes)
        out.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(footerBytes.size).array())
        out.write("PAR1".toByteArray(Charsets.US_ASCII))
        Files.write(destination, out.toByteArray())
        return destination.toAbsolutePath()
    }

    private fun writeTrinoRealParquet(unqualifiedTable: String, valuesSql: String): Path {
        computeActual("CREATE TABLE test_schema.$unqualifiedTable (v REAL)")
        computeActual("INSERT INTO test_schema.$unqualifiedTable VALUES $valuesSql")
        val files = computeActual("SELECT path FROM \"$unqualifiedTable\$files\"")
        assertThat(files.rowCount).isEqualTo(1)
        val stored = files.materializedRows[0].getField(0) as String
        val path = Path.of(stored)
        if (path.isAbsolute) {
            return path.toAbsolutePath()
        }
        val baseName = path.fileName.toString()
        Files.walk(getIsolatedCatalog().dataDir).use { walk ->
            return walk.filter { it.fileName.toString() == baseName }.findFirst().orElseThrow().toAbsolutePath()
        }
    }

    private fun outputDir(name: String): Path {
        val dir = getIsolatedCatalog().dataDir.parent.resolve("widened_stats_$name")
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

    private fun addFiles(tableName: String, vararg paths: Path) {
        val arrayLiteral = paths.joinToString(", ") { "'${it.toAbsolutePath()}'" }
        computeActual(
                "CALL ducklake.system.add_files(" +
                        "schema_name => 'test_schema', " +
                        "table_name => '$tableName', " +
                        "files => ARRAY[$arrayLiteral])")
    }

    private fun storedStats(tableName: String, columnName: String): Map<String, StoredColumnStats> {
        val isolated = getIsolatedCatalog()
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

    private fun splitPaths(tableName: String, columnName: String, domain: Domain): List<String> {
        val isolated = getIsolatedCatalog()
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
            val splitManager = DucklakeSplitManager(
                    catalog, config, DucklakePathResolver(catalog, config), NoopSplitAffinityProvider())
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

    private fun assertScan(sql: String, rows: Long, splits: Long) {
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("rows of %s", sql).containsExactly(rows)
        val scans = runner.coordinator.queryManager.getFullQueryInfo(result.queryId())
                .queryStats
                .operatorSummaries
                .filter { it.operatorType == "ScanFilterAndProjectOperator" || it.operatorType == "TableScanOperator" }
        val drivers = scans.sumOf { it.totalDrivers }
        val bytesRead = scans.sumOf { it.physicalInputDataSize.toBytes() }
        val scanned = if (drivers == 1L && bytesRead == 0L) 0L else drivers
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
