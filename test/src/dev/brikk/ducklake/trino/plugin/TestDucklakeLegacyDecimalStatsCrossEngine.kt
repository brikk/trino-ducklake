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
import io.trino.spi.type.DecimalType.createDecimalType
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.nio.file.Path

/** Verifies legacy DECIMAL bounds recovery and its footer inspection budgets. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeLegacyDecimalStatsCrossEngine : AbstractDucklakeStatsCrossEngineTest() {
    override fun isolatedCatalogName(): String = "legacy-decimal-stats"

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
