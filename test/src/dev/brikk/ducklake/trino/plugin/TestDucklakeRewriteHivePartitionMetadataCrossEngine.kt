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

    @Test
    fun rewriteCanonicalizesOrOmitsNonHiveSubPrecisionTemporalAndLegacyBcePartitionMetadata() {
        // Part A: Non-Hive TIMESTAMP(3) with non-canonical stored ".1234" on physical ".123" rows,
        // disagreeing stored ".1235" (rounds to ".124") on physical ".123" rows, and NULL control.
        val ts3Name = "rv16_rw_nonhive_ts3"
        val ts3Table = "test_schema.$ts3Name"
        computeActual("CREATE TABLE $ts3Table (ts TIMESTAMP(3), id INTEGER) WITH (partitioned_by = ARRAY['ts'])")
        try {
            computeActual("INSERT INTO $ts3Table VALUES (TIMESTAMP '2024-01-01 00:00:00.123', 1)")
            computeActual("INSERT INTO $ts3Table VALUES (TIMESTAMP '2024-01-01 00:00:00.123', 2)")
            computeActual("INSERT INTO $ts3Table VALUES (TIMESTAMP '2024-01-01 00:00:00.123', 3)")
            computeActual("INSERT INTO $ts3Table VALUES (TIMESTAMP '2024-01-01 00:00:00.123', 4)")
            computeActual("INSERT INTO $ts3Table VALUES (NULL, 5)")
            computeActual("INSERT INTO $ts3Table VALUES (NULL, 6)")

            val initialPaths = activeFilePartitionMetadata(ts3Name).map { it.path }
            assertThat(initialPaths).hasSize(6)
            // First two files: stored non-canonical ".1234" on physical ".123" (rounds to .123 in
            // DuckDB parser, but non-Hive pruner reads micros 123_400 and would prune WHERE .123!).
            overwriteStoredPartitionValue(ts3Name, initialPaths[0], 0, "2024-01-01 00:00:00.1234")
            overwriteStoredPartitionValue(ts3Name, initialPaths[1], 0, "2024-01-01 00:00:00.1234")
            // Next two files: stored ".1235" (rounds to .124, disagreeing with physical ".123").
            overwriteStoredPartitionValue(ts3Name, initialPaths[2], 0, "2024-01-01 00:00:00.1235")
            overwriteStoredPartitionValue(ts3Name, initialPaths[3], 0, "2024-01-01 00:00:00.1235")

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$ts3Name')")
            assertThat(computeScalar("SELECT count(*) FROM \"$ts3Name\$files\"")).isEqualTo(3L)

            val meta = activeFilePartitionMetadata(ts3Name)
            assertThat(meta).hasSize(3)
            // No replacement file may preserve non-canonical ".1234" or disagreeing ".1235"/".124".
            assertThat(meta.mapNotNull { it.partitionValues[0] })
                .doesNotContain("2024-01-01 00:00:00.1234", "2024-01-01 00:00:00.1235", "2024-01-01 00:00:00.124")
            // The .1234 group publishes canonical actual-row value ".123", the NULL group preserves
            // explicit NULL, and the disagreeing .1235 group omits partition metadata safely.
            val partitioned = meta.filter { it.partitionId != null }
            val unpartitioned = meta.filter { it.partitionId == null }
            assertThat(partitioned.map { it.partitionValues[0] })
                .containsExactlyInAnyOrder("2024-01-01 00:00:00.123", null)
            assertThat(unpartitioned).hasSize(1)
            assertThat(unpartitioned.single().partitionValues).isEmpty()

            // Exact post-rewrite equality must NEVER prune the .123 rows; disjoint .124/.122 prune to 0 splits.
            // For IS NULL: the canonicalized .123 file is pruned by partition value (leaving only the
            // preserved NULL file + the unpartitioned .1235-omitted file = 2 splits out of 3).
            assertScan("SELECT id FROM $ts3Table WHERE ts = TIMESTAMP '2024-01-01 00:00:00.123'", setOf(1, 2, 3, 4), expectedSplits = 2L)
            assertScan("SELECT id FROM $ts3Table WHERE ts IS NULL", setOf(5, 6), expectedSplits = 2L)
            assertScan("SELECT id FROM $ts3Table WHERE ts = TIMESTAMP '2024-01-01 00:00:00.124'", emptySet(), expectedSplits = 0L)
            assertScan("SELECT id FROM $ts3Table WHERE ts = TIMESTAMP '2024-01-01 00:00:00.122'", emptySet(), expectedSplits = 0L)

            assertThat(queryDuckdb(
                "SELECT id FROM ducklake_db.$ts3Table WHERE ts = TIMESTAMP_MS '2024-01-01 00:00:00.123' ORDER BY id",
            ) { it.getInt(1) }).containsExactly(1, 2, 3, 4)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$ts3Table WHERE ts IS NULL ORDER BY id") { it.getInt(1) })
                .containsExactly(5, 6)
            assertThat(queryDuckdb(
                "SELECT id FROM ducklake_db.$ts3Table WHERE ts = TIMESTAMP_MS '2024-01-01 00:00:00.124'",
            ) { it.getInt(1) }).isEmpty()
        }
        finally {
            tryDropTable(ts3Table)
        }

        // Part B: Adjacent precision TIMESTAMP(6) with non-canonical sub-microsecond ".1234567" on
        // physical ".123456" + temporal year(ts), ts, plus TIMESTAMPTZ with ".1234567+00" / "+05:30"
        // and NULL controls.
        val ts6Name = "rv16_rw_nonhive_ts6_temp"
        val ts6Table = "test_schema.$ts6Name"
        computeActual("CREATE TABLE $ts6Table (ts TIMESTAMP(6), id INTEGER) WITH (partitioned_by = ARRAY['year(ts)', 'ts'])")
        try {
            computeActual("INSERT INTO $ts6Table VALUES (TIMESTAMP '2024-01-01 00:00:00.123456', 1)")
            computeActual("INSERT INTO $ts6Table VALUES (TIMESTAMP '2024-01-01 00:00:00.123456', 2)")
            computeActual("INSERT INTO $ts6Table VALUES (NULL, 3)")
            computeActual("INSERT INTO $ts6Table VALUES (NULL, 4)")

            val initialPaths = activeFilePartitionMetadata(ts6Name).map { it.path }
            assertThat(initialPaths).hasSize(4)
            overwriteStoredPartitionValue(ts6Name, initialPaths[0], 1, "2024-01-01 00:00:00.1234567")
            overwriteStoredPartitionValue(ts6Name, initialPaths[1], 1, "2024-01-01 00:00:00.1234567")

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$ts6Name')")
            assertThat(computeScalar("SELECT count(*) FROM \"$ts6Name\$files\"")).isEqualTo(2L)

            val meta = activeFilePartitionMetadata(ts6Name)
            assertThat(meta).hasSize(2)
            assertThat(meta.all { it.partitionId != null }).isTrue()
            assertThat(meta.map { it.partitionValues[0] to it.partitionValues[1] })
                .containsExactlyInAnyOrder("2024" to "2024-01-01 00:00:00.123456", null to null)

            assertScan("SELECT id FROM $ts6Table WHERE ts = TIMESTAMP '2024-01-01 00:00:00.123456'", setOf(1, 2), expectedSplits = 1L)
            assertScan("SELECT id FROM $ts6Table WHERE ts IS NULL", setOf(3, 4), expectedSplits = 1L)
            assertScan("SELECT id FROM $ts6Table WHERE ts = TIMESTAMP '2024-01-01 00:00:00.123457'", emptySet(), expectedSplits = 0L)

            assertThat(queryDuckdb(
                "SELECT id FROM ducklake_db.$ts6Table WHERE ts = TIMESTAMP '2024-01-01 00:00:00.123456' ORDER BY id",
            ) { it.getInt(1) }).containsExactly(1, 2)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$ts6Table WHERE ts IS NULL ORDER BY id") { it.getInt(1) })
                .containsExactly(3, 4)
        }
        finally {
            tryDropTable(ts6Table)
        }

        val tzName = "rv16_rw_nonhive_tstz"
        val tzTable = "test_schema.$tzName"
        computeActual("CREATE TABLE $tzTable (tz TIMESTAMP(6) WITH TIME ZONE, id INTEGER) WITH (partitioned_by = ARRAY['tz'])")
        try {
            computeActual("INSERT INTO $tzTable VALUES (TIMESTAMP '2024-01-01 00:00:00.123456 UTC', 1)")
            computeActual("INSERT INTO $tzTable VALUES (TIMESTAMP '2024-01-01 00:00:00.123456 UTC', 2)")
            computeActual("INSERT INTO $tzTable VALUES (NULL, 3)")
            computeActual("INSERT INTO $tzTable VALUES (NULL, 4)")

            val initialPaths = activeFilePartitionMetadata(tzName).map { it.path }
            assertThat(initialPaths).hasSize(4)
            // Non-canonical sub-microsecond + non-UTC offset spellings for the same physical instant.
            overwriteStoredPartitionValue(tzName, initialPaths[0], 0, "2024-01-01 00:00:00.1234567+00")
            overwriteStoredPartitionValue(tzName, initialPaths[1], 0, "2024-01-01 05:30:00.1234567+05:30")

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$tzName')")
            assertThat(computeScalar("SELECT count(*) FROM \"$tzName\$files\"")).isEqualTo(2L)

            val meta = activeFilePartitionMetadata(tzName)
            assertThat(meta).hasSize(2)
            assertThat(meta.all { it.partitionId != null }).isTrue()
            assertThat(meta.map { it.partitionValues[0] })
                .containsExactlyInAnyOrder("2024-01-01 00:00:00.123456+00", null)

            assertScan("SELECT id FROM $tzTable WHERE tz = TIMESTAMP '2024-01-01 00:00:00.123456 UTC'", setOf(1, 2), expectedSplits = 1L)
            assertScan("SELECT id FROM $tzTable WHERE tz IS NULL", setOf(3, 4), expectedSplits = 1L)
            assertScan("SELECT id FROM $tzTable WHERE tz = TIMESTAMP '2024-01-01 00:00:00.123457 UTC'", emptySet(), expectedSplits = 0L)

            assertThat(queryDuckdb(
                "SELECT id FROM ducklake_db.$tzTable WHERE tz = TIMESTAMPTZ '2024-01-01 00:00:00.123456+00' ORDER BY id",
            ) { it.getInt(1) }).containsExactly(1, 2)
            assertThat(queryDuckdb("SELECT id FROM ducklake_db.$tzTable WHERE tz IS NULL ORDER BY id") { it.getInt(1) })
                .containsExactly(3, 4)
        }
        finally {
            tryDropTable(tzTable)
        }

        // Part C: Legacy BCE TIMESTAMP(6) with ambiguous CE catalog text "0001-01-01 00:00:00" on
        // physical 0001-01-01 (BC) rows must NOT preserve misleading CE partition text after rewrite.
        val bceName = "rv16_rw_nonhive_bce"
        val bceTable = "test_schema.$bceName"
        computeActual("CREATE TABLE $bceTable (ts TIMESTAMP(6), id INTEGER) WITH (partitioned_by = ARRAY['ts'])")
        try {
            computeActual("INSERT INTO $bceTable VALUES (TIMESTAMP '0000-01-01 00:00:00.000000', 1)")
            computeActual("INSERT INTO $bceTable VALUES (TIMESTAMP '0000-01-01 00:00:00.000000', 2)")
            val paths = activeFilePartitionMetadata(bceName).map { it.path }
            assertThat(paths).hasSize(2)
            for (path in paths) {
                overwriteStoredPartitionValue(bceName, path, 0, "0001-01-01 00:00:00")
            }

            computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => '$bceName')")
            assertThat(computeScalar("SELECT count(*) FROM \"$bceName\$files\"")).isEqualTo(1L)

            val meta = activeFilePartitionMetadata(bceName).single()
            // Row verifier catches physical "0001-01-01 (BC) 00:00:00" != legacy CE "0001-01-01 00:00:00"
            // and omits stale partition metadata safely.
            assertThat(meta.partitionId).isNull()
            assertThat(meta.partitionValues).isEmpty()

            // Catalog 0.22 treats DuckDB's (BC) bounds as unknown. With no partition metadata
            // either, both predicates must scan the file and let Trino distinguish the eras.
            val isolated = getIsolatedCatalog()
            DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
                val fileId = loadActiveDataFiles(conn, bceName).single().first
                conn.prepareStatement(
                    "SELECT s.min_value, s.max_value FROM ducklake_file_column_stats s " +
                        "JOIN ducklake_column c USING (table_id, column_id) " +
                        "WHERE s.data_file_id = ? AND c.column_name = 'ts' AND c.end_snapshot IS NULL",
                ).use { ps ->
                    ps.setLong(1, fileId)
                    ps.executeQuery().use { rs ->
                        assertThat(rs.next()).isTrue()
                        assertThat(rs.getString(1)).isEqualTo("0001-01-01 (BC) 00:00:00")
                        assertThat(rs.getString(2)).isEqualTo(rs.getString(1))
                    }
                }
            }
            assertScan("SELECT id FROM $bceTable WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000'", setOf(1, 2), expectedSplits = 1L)
            assertScan("SELECT id FROM $bceTable WHERE ts = TIMESTAMP '0001-01-01 00:00:00.000000'", emptySet(), expectedSplits = 1L)
            assertThat(queryDuckdb(
                "SELECT id FROM ducklake_db.$bceTable WHERE ts = TIMESTAMP '0001-01-01 (BC) 00:00:00' ORDER BY id",
            ) { it.getInt(1) }).containsExactly(1, 2)
        }
        finally {
            tryDropTable(bceTable)
        }

        // Direct shared verifier/pruner agreement checks: non-canonical sub-precision strings,
        // ambiguous CE-for-BCE text, and disallowed temporal encodings must be rejected while
        // canonical spellings, matching encodings, and explicit NULL pass.
        val ts3 = io.trino.spi.type.TimestampType.createTimestampType(3)
        val ts0 = io.trino.spi.type.TimestampType.createTimestampType(0)
        val ts6 = io.trino.spi.type.TimestampType.createTimestampType(6)
        val ts9 = io.trino.spi.type.TimestampType.createTimestampType(9)
        val tstz = io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType(6)
        val ms123 = DucklakePartitionValueParser.parseIdentity(ts3, "2024-01-01 00:00:00.123")
        val s0 = DucklakePartitionValueParser.parseIdentity(ts0, "2024-01-01 00:00:00")
        val ns789 = DucklakePartitionValueParser.parseIdentity(ts9, "2024-01-01 00:00:00.123456789")
        val tz456 = DucklakePartitionValueParser.parseIdentity(tstz, "2024-01-01 00:00:00.123456+00")
        val ce1 = DucklakePartitionValueParser.parseIdentity(ts6, "0001-01-01 00:00:00")
        val bce1 = DucklakePartitionValueParser.parseIdentity(ts6, "0001-01-01 (BC) 00:00:00")
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithIdentityValue(ts3, "timestamp_ms", "2024-01-01 00:00:00.1234", ms123))
            .isFalse()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithIdentityValue(ts3, "timestamp_ms", "2024-01-01 00:00:00.123", ms123))
            .isTrue()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithIdentityValue(ts0, "timestamp_s", "2024-01-01 00:00:00.4", s0))
            .isFalse()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithIdentityValue(ts0, "timestamp_s", "2024-01-01 00:00:00", s0))
            .isTrue()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithIdentityValue(ts9, "timestamp_ns", "2024-01-01 00:00:00.1234567899", ns789))
            .isFalse()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithIdentityValue(ts9, "timestamp_ns", "2024-01-01 00:00:00.123456789", ns789))
            .isTrue()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithIdentityValue(tstz, "timestamptz", "2024-01-01 00:00:00.1234567+00", tz456))
            .isFalse()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithIdentityValue(tstz, "timestamptz", "2024-01-01 00:00:00.123456+00", tz456))
            .isTrue()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithIdentityValue(ts6, "timestamp", "0001-01-01 00:00:00", bce1))
            .isFalse()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithIdentityValue(ts6, "timestamp", "0001-01-01 00:00:00", ce1))
            .isTrue()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithIdentityValue(ts6, "timestamp", "0001-01-01 (BC) 00:00:00", bce1))
            .isTrue()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithIdentityValue(ts3, "timestamp_ms", null, null))
            .isTrue()
        // Temporal encoding agreement: epoch month "648" for 2024-01 is accepted under CALENDAR only
        // when readLeniency is enabled, and rejected when readLeniency is disabled.
        val monthTransform = dev.brikk.ducklake.catalog.DucklakePartitionTransform.MONTH
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithTemporalValue(
            ts0, monthTransform, "1", s0, DucklakeTemporalPartitionEncoding.CALENDAR, temporalPartitionEncodingReadLeniency = false))
            .isTrue()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithTemporalValue(
            ts0, monthTransform, "648", s0, DucklakeTemporalPartitionEncoding.CALENDAR, temporalPartitionEncodingReadLeniency = false))
            .isFalse()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithTemporalValue(
            ts0, monthTransform, "648", s0, DucklakeTemporalPartitionEncoding.CALENDAR, temporalPartitionEncodingReadLeniency = true))
            .isTrue()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithTemporalValue(
            ts0, monthTransform, "2", s0, DucklakeTemporalPartitionEncoding.CALENDAR, temporalPartitionEncodingReadLeniency = true))
            .isFalse()
        assertThat(DucklakeRewritePartitionMetadataResolver.prunerAgreesWithTemporalValue(
            ts0, monthTransform, null, null, DucklakeTemporalPartitionEncoding.CALENDAR, temporalPartitionEncodingReadLeniency = false))
            .isTrue()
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
