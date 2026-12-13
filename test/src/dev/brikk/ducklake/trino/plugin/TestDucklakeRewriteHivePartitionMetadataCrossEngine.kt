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

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

/**
 * Cross-engine regressions for `rewrite_data_files` preserving resolved identity partition metadata
 * across pre-RV-16 Hive files (raw percent-escaped text, literal `__HIVE_DEFAULT_PARTITION__`,
 * non-string empty/`NULL` markers, non-canonical typed literals) and omitting unverified/stale
 * catalog partition metadata when rows disagree.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeRewriteHivePartitionMetadataCrossEngine : AbstractDucklakeCrossEngineTest() {

    override fun isolatedCatalogName(): String = "rewrite-hive-part-meta-cross-engine"

    @Test
    fun rewriteResolvesLegacyHiveEscapedTextDefaultNullAndEmptyStringPartitionMetadata() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_rewrite_varchar")
        val tableName = "rv16_rw_varchar"
        val table = "test_schema.$tableName"
        computeActual("CREATE TABLE $table (region VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['region'])")
        try {
            val us1 = writeParquet(baseDir.resolve("u1").resolve("region=us%20east").resolve("f1.parquet"), "SELECT 1 AS id")
            val us2 = writeParquet(baseDir.resolve("u2").resolve("region=us%20east").resolve("f2.parquet"), "SELECT 2 AS id")
            val null1 = writeParquet(baseDir.resolve("n1").resolve("region=__HIVE_DEFAULT_PARTITION__").resolve("f1.parquet"), "SELECT 3 AS id")
            val null2 = writeParquet(baseDir.resolve("n2").resolve("region=__HIVE_DEFAULT_PARTITION__").resolve("f2.parquet"), "SELECT 4 AS id")
            val empty1 = writeParquet(baseDir.resolve("e1").resolve("region=").resolve("f1.parquet"), "SELECT 5 AS id")
            val empty2 = writeParquet(baseDir.resolve("e2").resolve("region=").resolve("f2.parquet"), "SELECT 6 AS id")
            addHiveFiles(tableName, listOf(us1, us2, null1, null2, empty1, empty2))

            // Simulate pre-RV-16 legacy catalog rows that stored raw escaped/marker strings verbatim.
            overwriteStoredPartitionValue(tableName, us1.toString(), 0, "us%20east")
            overwriteStoredPartitionValue(tableName, us2.toString(), 0, "us%20east")
            overwriteStoredPartitionValue(tableName, null1.toString(), 0, "__HIVE_DEFAULT_PARTITION__")
            overwriteStoredPartitionValue(tableName, null2.toString(), 0, "__HIVE_DEFAULT_PARTITION__")

            // Before compaction: Trino & DuckDB agree on decoded values, explicit NULL, and empty string.
            assertVarcharParity(table, expectedSplitsPerMatch = 2L)

            // Compact via rewrite_data_files: replacement files have no Hive mapping (mapping_id IS NULL)
            // and MUST carry resolved partition metadata ("us east", NULL, ""), never stale raw text.
            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tableName')")
            assertThat(computeScalar("SELECT count(*) FROM \"$tableName\$files\"")).isEqualTo(3L)

            val activeMeta = activeFilePartitionMetadata(tableName)
            assertThat(activeMeta).hasSize(3)
            assertThat(activeMeta.all { it.mappingId == null }).isTrue()
            assertThat(activeMeta.all { it.partitionId != null }).isTrue()
            assertThat(activeMeta.map { it.partitionValues[0] })
                .containsExactlyInAnyOrder("us east", null, "")

            // After compaction: exact 1-split equality/IS NULL pruning, 0-split disjoint/raw-marker pruning,
            // and full DuckDB parity.
            assertVarcharParity(table, expectedSplitsPerMatch = 1L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun rewriteResolvesLegacyHiveNonStringNullEmptyMarkersAndCanonicalTypedValues() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_rewrite_typed")

        // Part A: INTEGER table with empty, NULL, and __HIVE_DEFAULT_PARTITION__ markers + non-canonical "0042".
        val intName = "rv16_rw_int"
        val intTable = "test_schema.$intName"
        computeActual("CREATE TABLE $intTable (p INTEGER, id INTEGER) WITH (partitioned_by = ARRAY['p'])")
        try {
            val nEmpty = writeParquet(baseDir.resolve("i_n1").resolve("p=").resolve("f1.parquet"), "SELECT 1 AS id")
            val nNull = writeParquet(baseDir.resolve("i_n2").resolve("p=NULL").resolve("f2.parquet"), "SELECT 2 AS id")
            val nDef = writeParquet(baseDir.resolve("i_n3").resolve("p=__HIVE_DEFAULT_PARTITION__").resolve("f3.parquet"), "SELECT 3 AS id")
            val v1 = writeParquet(baseDir.resolve("i_v1").resolve("p=0042").resolve("f1.parquet"), "SELECT 4 AS id")
            val v2 = writeParquet(baseDir.resolve("i_v2").resolve("p=42").resolve("f2.parquet"), "SELECT 5 AS id")
            addHiveFiles(intName, listOf(nEmpty, nNull, nDef, v1, v2))

            // Simulate pre-RV-16 legacy raw strings in ducklake_file_partition_value.
            overwriteStoredPartitionValue(intName, nEmpty.toString(), 0, "")
            overwriteStoredPartitionValue(intName, nNull.toString(), 0, "NULL")
            overwriteStoredPartitionValue(intName, nDef.toString(), 0, "__HIVE_DEFAULT_PARTITION__")
            overwriteStoredPartitionValue(intName, v1.toString(), 0, "0042")

            // Before compaction: all 5 rows readable in Trino.
            assertThat(computeActual("SELECT id, p FROM $intTable ORDER BY id").materializedRows.map { it.getField(0) to it.getField(1) })
                .containsExactly(1 to null, 2 to null, 3 to null, 4 to 42, 5 to 42)

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$intName')")
            assertThat(computeScalar("SELECT count(*) FROM \"$intName\$files\"")).isEqualTo(2L)

            val meta = activeFilePartitionMetadata(intName)
            assertThat(meta).hasSize(2)
            assertThat(meta.all { it.partitionId != null && it.mappingId == null }).isTrue()
            assertThat(meta.map { it.partitionValues[0] }).containsExactlyInAnyOrder(null, "42")

            assertScan("SELECT id FROM $intTable WHERE p IS NULL", setOf(1, 2, 3), expectedSplits = 1L)
            assertScan("SELECT id FROM $intTable WHERE p = 42", setOf(4, 5), expectedSplits = 1L)
            assertScan("SELECT id FROM $intTable WHERE p = 99", emptySet(), expectedSplits = 0L)

            assertThat(queryDuckdb("SELECT id, p FROM ducklake_db.$intTable ORDER BY id") { it.getInt(1) to it.getObject(2) })
                .containsExactly(1 to null, 2 to null, 3 to null, 4 to 42, 5 to 42)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$intTable WHERE p IS NULL ORDER BY id") { it.getInt(1) })
                .containsExactly(1, 2, 3)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$intTable WHERE p = 42 ORDER BY id") { it.getInt(1) })
                .containsExactly(4, 5)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$intTable WHERE p = 99") { it.getInt(1) })
                .isEmpty()
        }
        finally {
            tryDropTable(intTable)
        }

        // Part B: TIMESTAMPTZ table with UTC+05:30 fixed offset + NULL marker and stale raw catalog strings.
        val tzName = "rv16_rw_tz"
        val tzTable = "test_schema.$tzName"
        computeActual("CREATE TABLE $tzTable (tz TIMESTAMP(6) WITH TIME ZONE, id INTEGER) WITH (partitioned_by = ARRAY['tz'])")
        try {
            val t1 = writeParquet(baseDir.resolve("t1").resolve("tz=2024-01-15 12:00:00 UTC+05:30").resolve("f1.parquet"), "SELECT 1 AS id")
            val t2 = writeParquet(baseDir.resolve("t2").resolve("tz=2024-01-15 07:00:00+00").resolve("f2.parquet"), "SELECT 2 AS id")
            val tn1 = writeParquet(baseDir.resolve("tn1").resolve("tz=__HIVE_DEFAULT_PARTITION__").resolve("f1.parquet"), "SELECT 3 AS id")
            val tn2 = writeParquet(baseDir.resolve("tn2").resolve("tz=NULL").resolve("f2.parquet"), "SELECT 4 AS id")
            addHiveFiles(tzName, listOf(t1, t2, tn1, tn2))

            overwriteStoredPartitionValue(tzName, t1.toString(), 0, "2024-01-15 12:00:00 UTC+05:30")
            overwriteStoredPartitionValue(tzName, tn1.toString(), 0, "__HIVE_DEFAULT_PARTITION__")
            overwriteStoredPartitionValue(tzName, tn2.toString(), 0, "NULL")

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tzName')")
            assertThat(computeScalar("SELECT count(*) FROM \"$tzName\$files\"")).isEqualTo(2L)

            val tzMeta = activeFilePartitionMetadata(tzName)
            assertThat(tzMeta).hasSize(2)
            assertThat(tzMeta.map { it.partitionValues[0] })
                .containsExactlyInAnyOrder("2024-01-15 07:00:00+00", null)

            assertScan("SELECT id FROM $tzTable WHERE tz = TIMESTAMP '2024-01-15 07:00:00.000000 UTC'", setOf(1, 2), expectedSplits = 1L)
            assertScan("SELECT id FROM $tzTable WHERE tz IS NULL", setOf(3, 4), expectedSplits = 1L)
            assertScan("SELECT id FROM $tzTable WHERE tz = TIMESTAMP '2024-01-15 06:30:00.000000 UTC'", emptySet(), expectedSplits = 0L)

            for (sessionTz in listOf("UTC", "America/New_York")) {
                assertThat(queryDuckdbWithSessionTz(
                    sessionTz,
                    "SELECT id FROM ducklake_db.$tzTable WHERE tz = TIMESTAMPTZ '2024-01-15 07:00:00+00' ORDER BY id",
                ) { it.getInt(1) }).containsExactly(1, 2)
                assertThat(queryDuckdbWithSessionTz(
                    sessionTz,
                    "SELECT id FROM ducklake_db.$tzTable WHERE tz IS NULL ORDER BY id",
                ) { it.getInt(1) }).containsExactly(3, 4)
            }
        }
        finally {
            tryDropTable(tzTable)
        }
    }

    @Test
    fun rewriteOmitsContradictoryPartitionMetadataWhenWrittenRowsDisagree() {
        val tableName = "rv16_rw_mismatch"
        val table = "test_schema.$tableName"
        computeActual("CREATE TABLE $table (region VARCHAR, id INTEGER) WITH (partitioned_by = ARRAY['region'])")
        try {
            computeActual("INSERT INTO $table VALUES ('real_east', 1)")
            computeActual("INSERT INTO $table VALUES ('real_east', 2)")
            val paths = activeFilePartitionMetadata(tableName).map { it.path }
            assertThat(paths).hasSize(2)

            // Corrupt stored non-Hive catalog partition metadata to disagree with the actual Parquet body rows.
            for (path in paths) {
                overwriteStoredPartitionValue(tableName, path, 0, "stale_wrong")
            }

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tableName')")
            assertThat(computeScalar("SELECT count(*) FROM \"$tableName\$files\"")).isEqualTo(1L)

            // Row verification caught the mismatch and omitted stale partition metadata rather than
            // attaching "stale_wrong" onto the replacement file.
            val meta = activeFilePartitionMetadata(tableName).single()
            assertThat(meta.partitionId).isNull()
            assertThat(meta.partitionValues).isEmpty()

            assertScan("SELECT id FROM $table WHERE region = 'real_east'", setOf(1, 2), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE region = 'stale_wrong'", emptySet(), expectedSplits = 0L)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE region = 'real_east' ORDER BY id") { it.getInt(1) })
                .containsExactly(1, 2)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE region = 'stale_wrong'") { it.getInt(1) })
                .isEmpty()
        }
        finally {
            tryDropTable(table)
        }
    }

    private fun assertVarcharParity(table: String, expectedSplitsPerMatch: Long) {
        assertScan("SELECT id FROM $table WHERE region = 'us east'", setOf(1, 2), expectedSplitsPerMatch)
        assertScan("SELECT id FROM $table WHERE region IS NULL", setOf(3, 4), expectedSplitsPerMatch)
        assertScan("SELECT id FROM $table WHERE region = ''", setOf(5, 6), expectedSplitsPerMatch)
        if (expectedSplitsPerMatch == 1L) {
            assertScan("SELECT id FROM $table WHERE region = 'us%20east'", emptySet(), expectedSplits = 0L)
            assertScan("SELECT id FROM $table WHERE region = '__HIVE_DEFAULT_PARTITION__'", emptySet(), expectedSplits = 0L)
            assertScan("SELECT id FROM $table WHERE region = 'apac'", emptySet(), expectedSplits = 0L)
        }
        else {
            assertThat(computeActual("SELECT id FROM $table WHERE region = 'us%20east'").rowCount).isEqualTo(0)
            assertThat(computeActual("SELECT id FROM $table WHERE region = '__HIVE_DEFAULT_PARTITION__'").rowCount).isEqualTo(0)
        }

        assertThat(queryDuckdb("SELECT id, region FROM ducklake_db.$table ORDER BY id") { it.getInt(1) to it.getString(2) })
            .containsExactly(1 to "us east", 2 to "us east", 3 to null, 4 to null, 5 to "", 6 to "")
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE region = 'us east' ORDER BY id") { it.getInt(1) })
            .containsExactly(1, 2)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE region IS NULL ORDER BY id") { it.getInt(1) })
            .containsExactly(3, 4)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE region = '' ORDER BY id") { it.getInt(1) })
            .containsExactly(5, 6)
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE region = 'us%20east'") { it.getInt(1) })
            .isEmpty()
        assertThat(queryDuckdb("SELECT id FROM ducklake_db.$table WHERE region = '__HIVE_DEFAULT_PARTITION__'") { it.getInt(1) })
            .isEmpty()
    }

    private data class FileMeta(
        val path: String,
        val partitionId: Long?,
        val mappingId: Long?,
        val partitionValues: Map<Int, String?>,
    )

    private fun activeFilePartitionMetadata(tableName: String): List<FileMeta> {
        val isolated = getIsolatedCatalog()
        return DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            loadActiveDataFiles(conn, tableName).map { (fileId, path, ids) ->
                FileMeta(path, ids.first, ids.second, loadPartitionValues(conn, fileId))
            }
        }
    }

    private fun loadActiveDataFiles(
            conn: java.sql.Connection,
            tableName: String): List<Triple<Long, String, Pair<Long?, Long?>>> =
        conn.prepareStatement(
            "SELECT df.data_file_id, df.path, df.partition_id, df.mapping_id " +
                "FROM ducklake_data_file df " +
                "JOIN ducklake_table t ON t.table_id = df.table_id " +
                "WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL " +
                "ORDER BY df.data_file_id",
        ).use { ps ->
            ps.setString(1, tableName)
            ps.executeQuery().use { rs ->
                buildList {
                    while (rs.next()) {
                        val partId = rs.getObject(3)?.let { (it as Number).toLong() }
                        val mapId = rs.getObject(4)?.let { (it as Number).toLong() }
                        add(Triple(rs.getLong(1), rs.getString(2), partId to mapId))
                    }
                }
            }
        }

    private fun loadPartitionValues(conn: java.sql.Connection, fileId: Long): Map<Int, String?> =
        conn.prepareStatement(
            "SELECT partition_key_index, partition_value FROM ducklake_file_partition_value WHERE data_file_id = ?",
        ).use { ps ->
            ps.setLong(1, fileId)
            ps.executeQuery().use { rs ->
                buildMap {
                    while (rs.next()) {
                        put(rs.getInt(1), rs.getString(2))
                    }
                }
            }
        }

    private fun overwriteStoredPartitionValue(tableName: String, filePath: String, keyIndex: Int, value: String?) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.prepareStatement(
                "UPDATE ducklake_file_partition_value SET partition_value = ? " +
                    "WHERE partition_key_index = ? AND data_file_id IN (" +
                    "  SELECT df.data_file_id FROM ducklake_data_file df " +
                    "  JOIN ducklake_table t ON t.table_id = df.table_id " +
                    "  WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL AND df.path = ?" +
                    ")",
            ).use { ps ->
                ps.setString(1, value)
                ps.setInt(2, keyIndex)
                ps.setString(3, tableName)
                ps.setString(4, filePath)
                assertThat(ps.executeUpdate()).isEqualTo(1)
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

    private fun <T> queryDuckdb(sql: String, mapRow: (java.sql.ResultSet) -> T): List<T> =
        queryDuckdbWithSessionTz("UTC", sql, mapRow)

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
