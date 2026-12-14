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

import org.apache.parquet.format.ConvertedType
import org.apache.parquet.format.Type
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

/**
 * Cross-engine regressions for RV-18f: reading and filtering DuckDB-written Parquet `INTERVAL`
 * (`FIXED_LEN_BYTE_ARRAY(12)`) leaves as DuckDB-compatible `VARCHAR` interval text in Trino,
 * including:
 *  - corpus cases (`1 day`, `3 months`), zero, fractional seconds, unsigned 32-bit millis, and NULLs,
 *  - mixed-sign and overflow-boundary 12-byte Parquet `INTERVAL` payloads with exact DuckDB parity,
 *  - filtered/unfiltered scans and sibling-column row-group pruning in multi-row-group files,
 *  - ordinary `VARCHAR` and `VARBINARY` columns preserved alongside `INTERVAL`,
 *  - `add_files` via both Trino and DuckDB with safe catalog stats and type-mismatch refusals,
 *  - nested `ROW`, `ARRAY`, and `MAP` (key and value) containers.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeIntervalReadersCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "interval-readers-cross-engine"

    @Test
    fun duckdbWrittenParquetIntervalsMatchDuckdbTextFilteredUnfilteredAndPruneSiblings() {
        val tableName = "interval_basic_matrix"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$table (" +
                            "id INTEGER, iv INTERVAL, label VARCHAR, raw_bin BLOB, k INTEGER)")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    // Multi-row-group DuckDB Parquet file covering corpus cases, fractional seconds,
                    // unsigned 32-bit millis (> Int.MAX_VALUE), Int.MAX_VALUE months/days, and NULL.
                    stmt.execute("INSERT INTO ducklake_db.$table " +
                            "SELECT i::INTEGER, " +
                            "CASE WHEN i = 1 THEN INTERVAL '1 day' " +
                            "WHEN i = 2 THEN INTERVAL '3 months' " +
                            "WHEN i = 3 THEN INTERVAL '0 seconds' " +
                            "WHEN i = 4 THEN INTERVAL '1 month' " +
                            "WHEN i = 5 THEN INTERVAL '12 months' " +
                            "WHEN i = 6 THEN INTERVAL '13 months' " +
                            "WHEN i = 7 THEN INTERVAL '24 months' " +
                            "WHEN i = 8 THEN INTERVAL '25 months' " +
                            "WHEN i = 9 THEN INTERVAL '2 days' " +
                            "WHEN i = 10 THEN INTERVAL '1 millisecond' " +
                            "WHEN i = 11 THEN INTERVAL '10 milliseconds' " +
                            "WHEN i = 12 THEN INTERVAL '100 milliseconds' " +
                            "WHEN i = 13 THEN INTERVAL '123 milliseconds' " +
                            "WHEN i = 14 THEN INTERVAL '1 hour 2 minutes 3 seconds 450 milliseconds' " +
                            "WHEN i = 15 THEN INTERVAL '25 hours 0 minutes 1 second' " +
                            "WHEN i = 16 THEN INTERVAL '1 year 2 months 3 days 4 hours 5 minutes 6.789 seconds' " +
                            "WHEN i = 17 THEN INTERVAL '4294967295 milliseconds' " +
                            "WHEN i = 18 THEN INTERVAL '2147483647 months' " +
                            "WHEN i = 19 THEN INTERVAL '2147483647 days' " +
                            "WHEN i = 20 THEN NULL::INTERVAL " +
                            "ELSE INTERVAL '7 days' END, " +
                            "CASE WHEN i <= 20 THEN 'row_' || i::VARCHAR ELSE 'bulk' END, " +
                            "CASE WHEN i = 1 THEN '\\x01\\x02\\x03'::BLOB ELSE '\\xFF'::BLOB END, " +
                            "i::INTEGER FROM range(1, 250001) r(i) ORDER BY i")
                }
            }

            assertRowsWrittenToParquet(tableName)
            val dataFile = activeDataFilePaths(tableName).single()
            assertThat(readParquetFooter(dataFile).row_groups.size).isGreaterThanOrEqualTo(2)
            assertIntervalParquetLeaf(dataFile, "iv")

            // Exact cross-engine text parity for all 20 matrix rows (unfiltered / ordered).
            val trinoRows = computeActual(
                    "SELECT id, iv, label, to_hex(raw_bin) FROM $table WHERE id <= 20 ORDER BY id")
                    .materializedRows
            val duckdbRows = queryDuckdbPairs(
                    "SELECT id, CAST(iv AS VARCHAR) FROM ducklake_db.$table WHERE id <= 20 ORDER BY id")
            assertThat(trinoRows.map { it.getField(0) as Int to (it.getField(1) as String?) })
                    .containsExactlyElementsOf(duckdbRows)
            assertThat(trinoRows.map { it.getField(1) as String? }).containsExactly(
                    "1 day",
                    "3 months",
                    "00:00:00",
                    "1 month",
                    "1 year",
                    "1 year 1 month",
                    "2 years",
                    "2 years 1 month",
                    "2 days",
                    "00:00:00.001",
                    "00:00:00.01",
                    "00:00:00.1",
                    "00:00:00.123",
                    "01:02:03.45",
                    "25:00:01",
                    "1 year 2 months 3 days 04:05:06.789",
                    "1193:02:47.295",
                    "178956970 years 7 months",
                    "2147483647 days",
                    null)
            // Sibling ordinary VARCHAR and VARBINARY columns remain intact.
            assertThat(trinoRows[0].getField(2)).isEqualTo("row_1")
            assertThat(trinoRows[0].getField(3)).isEqualTo("010203")

            // Filtered queries on INTERVAL text + NULLs match DuckDB.
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE iv = '1 day'")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE iv = '3 months'")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE iv = '1193:02:47.295'")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE iv IN ('1 day', '3 months')")).isEqualTo(2L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE iv IS NULL")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE iv = 'nonexistent'")).isEqualTo(0L)

            // Coerced iv skips unsafe worker pushdown while sibling k still prunes row groups.
            val ivFull = assertScan(
                    "SELECT count(*) FROM $table WHERE iv = '1 day'",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            val ivCompound = assertScan(
                    "SELECT count(*) FROM $table WHERE iv = '1 day' AND k = 1",
                    expectedScalar = 1L,
                    expectedSplits = 1L)
            assertThat(ivCompound.physicalInputPositions)
                    .`as`("sibling k still prunes row groups alongside coerced iv predicate")
                    .isLessThan(ivFull.physicalInputPositions)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun mixedSignAndOverflowParquetIntervalsMatchDuckdbTextParityViaAddFiles() {
        val dir = getIsolatedCatalog().dataDir.parent.resolve("interval_mixed_sign")
        Files.createDirectories(dir)

        val cases = listOf(
                1 to packInterval(0, 1, 0),
                2 to packInterval(3, 0, 0),
                3 to packInterval(-1, 0, 0),
                4 to packInterval(0, -1, 0),
                5 to packInterval(1, -1, 500),
                6 to packInterval(-13, -1, 1_000),
                7 to packInterval(-1, 2, -1),
                8 to packInterval(0, 0, Int.MIN_VALUE), // 0x80000000u ms = 596:31:23.648
                9 to packInterval(0, 0, -1), // 0xFFFFFFFFu ms = 1193:02:47.295
                10 to packInterval(Int.MIN_VALUE, 0, 0),
                11 to packInterval(0, Int.MIN_VALUE, 0),
                12 to packInterval(Int.MIN_VALUE, Int.MIN_VALUE, -1))
        val parquetFile = writePatchedIntervalParquet(dir.resolve("mixed_sign_intervals.parquet"), cases)
        assertIntervalParquetLeaf(parquetFile, "iv")

        val tableName = "interval_mixed_sign_tbl"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$table (id INTEGER, iv INTERVAL)")
                }
            }
            addFiles(tableName, parquetFile)

            val trinoRows = computeActual("SELECT id, iv FROM $table ORDER BY id")
                    .materializedRows
                    .map { it.getField(0) as Int to (it.getField(1) as String?) }
            val duckdbRows = queryDuckdbPairs(
                    "SELECT id, CAST(iv AS VARCHAR) FROM ducklake_db.$table ORDER BY id")
            assertThat(trinoRows).containsExactlyElementsOf(duckdbRows)
            assertThat(trinoRows.map { it.second }).containsExactly(
                    "1 day",
                    "3 months",
                    "-1 month",
                    "-1 day",
                    "1 month -1 day 00:00:00.5",
                    "-1 year -1 month -1 day 00:00:01",
                    "-1 month 2 days 1193:02:47.295",
                    "596:31:23.648",
                    "1193:02:47.295",
                    "-178956970 years -8 months",
                    "-2147483648 days",
                    "-178956970 years -8 months -2147483648 days 1193:02:47.295")

            assertThat(computeScalar("SELECT count(*) FROM $table WHERE iv = '1 month -1 day 00:00:00.5'"))
                    .isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE iv = '-2147483648 days'"))
                    .isEqualTo(1L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun addFilesCorpusIntervalsViaTrinoAndDuckdbPreserveStatsAndRejectTypeMismatches() {
        val dir = getIsolatedCatalog().dataDir.parent.resolve("interval_add_files")
        Files.createDirectories(dir)

        // Exact corpus cases: 1 day and 3 months (+ NULL in a second file).
        val corpusFile = writeDuckdbParquet(
                dir.resolve("corpus_intervals.parquet"),
                "SELECT INTERVAL '1 day' AS iv UNION ALL SELECT INTERVAL '3 months'")
        val withNullFile = writeDuckdbParquet(
                dir.resolve("interval_with_null.parquet"),
                "SELECT INTERVAL '1 day' AS iv UNION ALL SELECT NULL::INTERVAL UNION ALL SELECT INTERVAL '3 months'")
        val varcharFile = writeDuckdbParquet(
                dir.resolve("plain_varchar.parquet"),
                "SELECT '1 day'::VARCHAR AS iv")
        val blobFile = writeDuckdbParquet(
                dir.resolve("plain_blob.parquet"),
                "SELECT '\\x01\\x02\\x03'::BLOB AS b")
        assertIntervalParquetLeaf(corpusFile, "iv")

        val trinoAdded = "test_schema.interval_add_files_trino"
        val duckdbAdded = "test_schema.interval_add_files_duckdb"
        val varcharTable = "test_schema.interval_reject_varchar"
        val blobTable = "test_schema.interval_plain_blob"
        try {
            // 1) Trino add_files into DuckDB-created INTERVAL table (with NULL + corpus cases).
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$trinoAdded (iv INTERVAL)")
                }
            }
            addFiles("interval_add_files_trino", withNullFile)

            // DuckDB omits Parquet Statistics (null_count/min/max) on INTERVAL chunks, so catalog stats
            // stay unknown rather than fabricating counts or leaking raw FLBA(12) bounds.
            val chunkMeta = readParquetFooter(withNullFile).row_groups.single().columns.single().meta_data
            assertThat(chunkMeta.isSetStatistics && chunkMeta.statistics.isSetNull_count).isFalse()
            val stats = storedStats("interval_add_files_trino", "iv").getValue(withNullFile.toString())
            assertThat(stats.valueCount).isNull()
            assertThat(stats.nullCount).isNull()
            assertThat(stats.minValue).isNull()
            assertThat(stats.maxValue).isNull()

            assertThat(computeActual("SELECT iv FROM $trinoAdded ORDER BY iv NULLS LAST")
                    .materializedRows.map { it.getField(0) })
                    .containsExactly("1 day", "3 months", null)
            assertThat(computeScalar("SELECT count(*) FROM $trinoAdded WHERE iv = '1 day'")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $trinoAdded WHERE iv = '3 months'")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $trinoAdded WHERE iv IS NULL")).isEqualTo(1L)

            // 2) DuckDB ducklake_add_data_files (mirroring corpus add_files_legacy_parquet_types.test:86).
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$duckdbAdded (iv INTERVAL)")
                    stmt.execute("CALL ducklake_add_data_files('ducklake_db', 'interval_add_files_duckdb', " +
                            "'${corpusFile.toAbsolutePath()}', schema => 'test_schema')")
                }
            }
            val corpusResult = computeActual("SELECT iv FROM $duckdbAdded ORDER BY iv")
                    .materializedRows.map { it.getField(0) }
            assertThat(corpusResult).containsExactly("1 day", "3 months")
            assertThat(queryDuckdbStrings("SELECT CAST(iv AS VARCHAR) FROM ducklake_db.$duckdbAdded ORDER BY iv"))
                    .containsExactly("1 day", "3 months")

            // 3) Reject INTERVAL parquet into VARCHAR table, and VARCHAR parquet into INTERVAL table.
            computeActual("CREATE TABLE $varcharTable (iv VARCHAR)")
            assertThatThrownBy { addFiles("interval_reject_varchar", corpusFile) }
                    .hasMessageContaining("interval")
            assertThatThrownBy { addFiles("interval_add_files_trino", varcharFile) }
                    .hasMessageContaining("interval")

            // 4) Ordinary VARCHAR and VARBINARY add_files remain preserved.
            addFiles("interval_reject_varchar", varcharFile)
            assertThat(computeScalar("SELECT iv FROM $varcharTable")).isEqualTo("1 day")
            computeActual("CREATE TABLE $blobTable (b VARBINARY)")
            addFiles("interval_plain_blob", blobFile)
            assertThat(computeScalar("SELECT to_hex(b) FROM $blobTable")).isEqualTo("010203")
        }
        finally {
            tryDropTable(trinoAdded)
            tryDropTable(duckdbAdded)
            tryDropTable(varcharTable)
            tryDropTable(blobTable)
        }
    }

    @Test
    fun nestedRowArrayAndMapWithDuckdbParquetIntervalsDecodeExactly() {
        val tableName = "interval_nested_containers"
        val table = "test_schema.$tableName"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$table (" +
                            "id INTEGER, " +
                            "s STRUCT(iv INTERVAL, label VARCHAR), " +
                            "arr INTERVAL[], " +
                            "mv MAP(VARCHAR, INTERVAL), " +
                            "mk MAP(INTERVAL, VARCHAR), " +
                            "deep STRUCT(arr INTERVAL[], m MAP(VARCHAR, INTERVAL)))")
                    stmt.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => '$tableName')")
                    stmt.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(1, " +
                            "{'iv': INTERVAL '1 day', 'label': 'corpus'}, " +
                            "[INTERVAL '1 day', NULL::INTERVAL, INTERVAL '3 months', INTERVAL '4294967295 milliseconds'], " +
                            "MAP(['a', 'b'], [INTERVAL '1 year 2 months 3 days 4 hours 5 minutes 6.789 seconds', NULL::INTERVAL]), " +
                            "MAP([INTERVAL '1 day', INTERVAL '3 months'], ['one_day', 'three_months']), " +
                            "{'arr': [INTERVAL '0 seconds', INTERVAL '13 months'], 'm': MAP(['k'], [INTERVAL '100 milliseconds'])}), " +
                            "(2, " +
                            "{'iv': NULL::INTERVAL, 'label': 'nulls'}, " +
                            "[], MAP([], []), MAP([], []), " +
                            "{'arr': [], 'm': MAP([], [])}), " +
                            "(3, NULL, NULL, NULL, NULL, NULL)")
                }
            }
            assertRowsWrittenToParquet(tableName)

            val rows = computeActual(
                    "SELECT id, s.iv, s.label, arr, " +
                            "element_at(mv, 'a'), element_at(mv, 'b'), " +
                            "element_at(mk, '1 day'), element_at(mk, '3 months'), " +
                            "deep.arr, element_at(deep.m, 'k'), " +
                            "cardinality(mv), cardinality(mk) " +
                            "FROM $table ORDER BY id")
                    .materializedRows
            assertThat(rows).hasSize(3)

            // Row 1: full nested values
            assertThat(rows[0].getField(1)).isEqualTo("1 day")
            assertThat(rows[0].getField(2)).isEqualTo("corpus")
            assertThat(rows[0].getField(3)).isEqualTo(listOf("1 day", null, "3 months", "1193:02:47.295"))
            assertThat(rows[0].getField(4)).isEqualTo("1 year 2 months 3 days 04:05:06.789")
            assertThat(rows[0].getField(5)).isNull()
            assertThat(rows[0].getField(6)).isEqualTo("one_day")
            assertThat(rows[0].getField(7)).isEqualTo("three_months")
            assertThat(rows[0].getField(8)).isEqualTo(listOf("00:00:00", "1 year 1 month"))
            assertThat(rows[0].getField(9)).isEqualTo("00:00:00.1")
            assertThat(rows[0].getField(10)).isEqualTo(2L)
            assertThat(rows[0].getField(11)).isEqualTo(2L)

            // Row 2: NULL leaf + empty containers
            assertThat(rows[1].getField(1)).isNull()
            assertThat(rows[1].getField(2)).isEqualTo("nulls")
            assertThat(rows[1].getField(3)).isEqualTo(emptyList<Any>())
            assertThat(rows[1].getField(10)).isEqualTo(0L)
            assertThat(rows[1].getField(11)).isEqualTo(0L)

            // Row 3: NULL containers
            assertThat(rows[2].getField(1)).isNull()
            assertThat(rows[2].getField(3)).isNull()
            assertThat(rows[2].getField(10)).isNull()
            assertThat(rows[2].getField(11)).isNull()

            // Filtered queries on nested INTERVAL fields match DuckDB.
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE s.iv = '1 day'")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE contains(arr, '3 months')")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE element_at(mk, '3 months') = 'three_months'"))
                    .isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE s IS NULL")).isEqualTo(1L)
        }
        finally {
            tryDropTable(table)
        }
    }

    private data class ScanMetrics(val splits: Long, val physicalInputPositions: Long)

    private data class StoredColumnStats(
            val valueCount: Long?,
            val nullCount: Long?,
            val minValue: String?,
            val maxValue: String?)

    private fun assertScan(sql: String, expectedScalar: Long, expectedSplits: Long): ScanMetrics {
        val runner = distributedQueryRunner
        val result = runner.executeWithPlan(session, sql)
        assertThat(result.result().onlyColumnAsSet).`as`("result of %s", sql).containsExactly(expectedScalar)
        val scans = runner.coordinator.queryManager.getFullQueryInfo(result.queryId())
                .queryStats
                .operatorSummaries
                .filter { it.operatorType == "ScanFilterAndProjectOperator" || it.operatorType == "TableScanOperator" }
        val drivers = scans.sumOf { it.totalDrivers }
        val bytesRead = scans.sumOf { it.physicalInputDataSize.toBytes() }
        val positionsRead = scans.sumOf { it.physicalInputPositions }
        val scanned = if (drivers == 1L && bytesRead == 0L) 0L else drivers
        assertThat(scanned).`as`("splits scanned by %s", sql).isEqualTo(expectedSplits)
        return ScanMetrics(scanned, positionsRead)
    }

    private fun assertIntervalParquetLeaf(path: Path, columnName: String) {
        val footer = readParquetFooter(path)
        val element = footer.schema.single { it.name.equals(columnName, ignoreCase = true) }
        assertThat(element.type).`as`("physical type of %s in %s", columnName, path)
                .isEqualTo(Type.FIXED_LEN_BYTE_ARRAY)
        assertThat(element.type_length).`as`("length of %s in %s", columnName, path).isEqualTo(12)
        assertThat(element.converted_type).`as`("converted type of %s in %s", columnName, path)
                .isEqualTo(ConvertedType.INTERVAL)
    }

    /**
     * Writes an uncompressed DuckDB Parquet file with unique sentinel positive intervals and
     * patches each 12-byte FLBA payload in-place so negative/mixed-sign/overflow Parquet INTERVAL
     * bit patterns (which DuckDB's writer rejects but DuckDB's reader decodes) can be tested
     * end-to-end against both engines.
     */
    private fun writePatchedIntervalParquet(path: Path, cases: List<Pair<Int, ByteArray>>): Path {
        val absolute = path.toAbsolutePath()
        val sentinels = cases.mapIndexed { idx, (id, _) ->
            val m = 0x11220000 + idx + 1
            val d = 0x22330000 + idx + 1
            val ms = 0x33440000 + idx + 1
            Triple(id, packInterval(m, d, ms), "SELECT $id AS id, INTERVAL '$m months $d days $ms milliseconds' AS iv")
        }
        val query = sentinels.joinToString(" UNION ALL ") { it.third }
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("COPY ($query) TO '$absolute' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)")
            }
        }
        val bytes = Files.readAllBytes(absolute)
        for (i in cases.indices) {
            val sentinel = sentinels[i].second
            val offset = findBytes(bytes, sentinel)
            assertThat(offset).`as`("sentinel %d in %s", i, absolute).isGreaterThanOrEqualTo(0)
            System.arraycopy(cases[i].second, 0, bytes, offset, 12)
        }
        Files.write(absolute, bytes)
        return absolute
    }

    private fun packInterval(months: Int, days: Int, millis: Int): ByteArray =
            ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN)
                    .putInt(months)
                    .putInt(days)
                    .putInt(millis)
                    .array()

    private fun findBytes(haystack: ByteArray, needle: ByteArray): Int {
        outer@ for (i in 0..(haystack.size - needle.size)) {
            for (j in needle.indices) {
                if (haystack[i + j] != needle[j]) continue@outer
            }
            return i
        }
        return -1
    }

    private fun activeDataFilePaths(unqualifiedTable: String): List<Path> {
        val rows = computeActual("SELECT path FROM test_schema.\"$unqualifiedTable\$files\"").materializedRows
        return rows.map { row ->
            val stored = row.getField(0) as String
            val direct = Path.of(stored)
            if (direct.isAbsolute && Files.exists(direct)) {
                direct.toAbsolutePath()
            }
            else {
                val baseName = direct.fileName.toString()
                Files.walk(getIsolatedCatalog().dataDir).use { walk ->
                    walk.filter { it.fileName.toString() == baseName }.findFirst().orElseThrow().toAbsolutePath()
                }
            }
        }
    }

    private fun writeDuckdbParquet(path: Path, query: String): Path {
        val absolute = path.toAbsolutePath()
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { stmt ->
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
                    "SELECT f.path, s.value_count, s.null_count, s.min_value, s.max_value " +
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
                                val valueCount = rs.getLong(2).takeUnless { rs.wasNull() }
                                val nullCount = rs.getLong(3).takeUnless { rs.wasNull() }
                                out[path] = StoredColumnStats(valueCount, nullCount, rs.getString(4), rs.getString(5))
                            }
                            return out
                        }
                    }
        }
    }

    private fun queryDuckdbPairs(sql: String): List<Pair<Int, String?>> {
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery(sql).use { rs ->
                    val out = mutableListOf<Pair<Int, String?>>()
                    while (rs.next()) {
                        out += rs.getInt(1) to rs.getString(2)
                    }
                    return out
                }
            }
        }
    }

    private fun queryDuckdbStrings(sql: String): List<String?> {
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery(sql).use { rs ->
                    val out = mutableListOf<String?>()
                    while (rs.next()) {
                        out += rs.getString(1)
                    }
                    return out
                }
            }
        }
    }
}
