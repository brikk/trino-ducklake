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
import io.trino.spi.predicate.Domain
import io.trino.spi.type.DecimalType.createDecimalType
import io.trino.spi.type.Int128
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.math.BigInteger

/** Verifies exact bounds and pruning for DECIMAL imports widened by add_files. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeDecimalWideningStatsCrossEngine : AbstractDucklakeStatsCrossEngineTest() {
    override fun isolatedCatalogName(): String = "decimal-widening-stats"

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
}
