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
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

/** Verifies that contradictory catalog and required Parquet leaf statistics cannot drop matching rows. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeContradictoryStatsCrossEngine : AbstractDucklakeStatsCrossEngineTest() {
    override fun isolatedCatalogName(): String = "contradictory-stats"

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

    private fun updateCatalogFileSizes(tableName: String, filePath: String, fileSize: Long, footerSize: Long) =
        updateIsolatedCatalogFileSizes(getIsolatedCatalog(), tableName, filePath, fileSize, footerSize)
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
