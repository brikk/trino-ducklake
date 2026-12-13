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
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.time.LocalDateTime

/**
 * Cross-engine regressions for RV-16a-e:
 * - RV-16a: Hive path unescaping for keys and values across registration, projection and pruning
 * - RV-16b: `__HIVE_DEFAULT_PARTITION__` registered and read as SQL NULL (not literal text)
 * - RV-16c: Empty `key=` partition values preserved as empty string (not skipped or NULL)
 * - RV-16d: Explicit NULL vs absent vs empty string with non-NULL `initialDefault`
 * - RV-16e: Malformed typed Hive partition values fail loudly before registration
 * - Conservative identity / bucket interactions
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakePartitionValuesCrossEngine : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "rv16-partition-values"

    @Test
    fun addFilesUnescapesEncodedKeysValuesAndTimestampsAcrossEngines() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16a_escaped")
        val files = listOf(
            "us%20east" to "2024-01-15%2010%3A30%3A00" to (1 to "space"),
            "a%2Fb" to "2024-02-20%2008%3A15%3A00" to (2 to "slash"),
            "50%25%20off" to "2024-03-01%2000%3A00%3A00" to (3 to "percent"),
            "k%3Dv" to "2024-04-01%2012%3A00%3A00" to (4 to "equals"),
            "a+b" to "2024-05-01%2006%3A00%3A00" to (5 to "plus"),
            "caf%C3%A9" to "2024-06-01%2018%3A45%3A00" to (6 to "unicode"),
        )
        val parquetPaths = files.map { (keys, row) ->
            val (encodedRegion, encodedTs) = keys
            val (id, label) = row
            val dir = baseDir.resolve("my%20region=$encodedRegion").resolve("event%20ts=$encodedTs")
            writeParquet(dir.resolve("part_$id.parquet"), "SELECT $id AS id, '$label' AS label")
        }

        val table = "test_schema.rv16a_encoded_part"
        computeActual(
            "CREATE TABLE $table (\"my region\" VARCHAR, \"event ts\" TIMESTAMP(6), id INTEGER, label VARCHAR) " +
                "WITH (partitioned_by = ARRAY['my region', 'event ts'])",
        )
        try {
            val arrayLiteral = parquetPaths.joinToString(", ") { "'$it'" }
            computeActual(
                "CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', " +
                    "table_name => 'rv16a_encoded_part', " +
                    "files => ARRAY[$arrayLiteral], " +
                    "hive_partitioning => true)",
            )

            // Catalog must store decoded values, never raw percent-escapes.
            val storedRegions = storedPartitionValues("rv16a_encoded_part", 0)
            assertThat(storedRegions)
                .containsExactlyInAnyOrder("us east", "a/b", "50% off", "k=v", "a+b", "café")
                .doesNotContain("us%20east", "a%2Fb", "50%25%20off", "k%3Dv", "caf%C3%A9")

            // Projection + pruning must match decoded values and reject raw escaped spellings.
            assertScan("SELECT id FROM $table WHERE \"my region\" = 'us east'", setOf(1), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE \"my region\" = 'us%20east'", emptySet(), expectedSplits = 0L)
            assertThat(computeScalar("SELECT id FROM $table WHERE \"my region\" = 'us east'")).isEqualTo(1)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE \"my region\" = 'us%20east'")).isEqualTo(0L)
            assertThat(computeScalar("SELECT id FROM $table WHERE \"my region\" = 'a/b'")).isEqualTo(2)
            assertThat(computeScalar("SELECT id FROM $table WHERE \"my region\" = '50% off'")).isEqualTo(3)
            assertThat(computeScalar("SELECT id FROM $table WHERE \"my region\" = 'k=v'")).isEqualTo(4)
            assertThat(computeScalar("SELECT id FROM $table WHERE \"my region\" = 'a+b'")).isEqualTo(5)
            assertThat(computeScalar("SELECT id FROM $table WHERE \"my region\" = 'café'")).isEqualTo(6)
            assertThat(
                computeScalar(
                    "SELECT id FROM $table WHERE \"my region\" = 'us east' " +
                        "AND \"event ts\" = TIMESTAMP '2024-01-15 10:30:00'",
                ),
            ).isEqualTo(1)

            val projected = computeActual(
                "SELECT id, \"my region\", \"event ts\" FROM $table ORDER BY id",
            ).materializedRows.map { Triple(it.getField(0), it.getField(1), it.getField(2)) }
            assertThat(projected).containsExactly(
                Triple(1, "us east", LocalDateTime.parse("2024-01-15T10:30:00")),
                Triple(2, "a/b", LocalDateTime.parse("2024-02-20T08:15:00")),
                Triple(3, "50% off", LocalDateTime.parse("2024-03-01T00:00:00")),
                Triple(4, "k=v", LocalDateTime.parse("2024-04-01T12:00:00")),
                Triple(5, "a+b", LocalDateTime.parse("2024-05-01T06:00:00")),
                Triple(6, "café", LocalDateTime.parse("2024-06-01T18:45:00")),
            )

            // Cross-engine verification: DuckDB reads and filters the exact same decoded values.
            val duckRows = queryDuckdb(
                "SELECT id, \"my region\" FROM ducklake_db.$table " +
                    "WHERE \"my region\" IN ('us east', 'a/b', 'café') ORDER BY id",
            ) { rs -> rs.getInt(1) to rs.getString(2) }
            assertThat(duckRows).containsExactly(1 to "us east", 2 to "a/b", 6 to "café")

            val rawEscapedCount = queryDuckdb(
                "SELECT count(*) FROM ducklake_db.$table WHERE \"my region\" = 'us%20east'",
            ) { rs -> rs.getLong(1) }.single()
            assertThat(rawEscapedCount).isEqualTo(0L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun addFilesTreatsHiveDefaultSentinelAsNullAndPreservesEmptyStringWithInitialDefault() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16bcd_null_empty_default")
        val nullFile = writeParquet(
            baseDir.resolve("tag=__HIVE_DEFAULT_PARTITION__").resolve("code=__HIVE_DEFAULT_PARTITION__").resolve("f_null.parquet"),
            "SELECT 2 AS id",
        )
        val emptyFile = writeParquet(
            baseDir.resolve("tag=").resolve("code=7").resolve("f_empty.parquet"),
            "SELECT 3 AS id",
        )
        val escapedFile = writeParquet(
            baseDir.resolve("tag=us%20east").resolve("code=9").resolve("f_escaped.parquet"),
            "SELECT 4 AS id",
        )

        val table = "test_schema.rv16bcd_part_default"
        try {
            computeActual("CREATE TABLE $table (id INTEGER)")
            // Pre-ALTER file: tag and code are truly absent -> must project initialDefault.
            computeActual("INSERT INTO $table VALUES (1)")

            createDuckdbConnection().use { duckdb ->
                duckdb.createStatement().use { stmt ->
                    stmt.execute("ALTER TABLE ducklake_db.$table ADD COLUMN tag VARCHAR DEFAULT 'fallback'")
                    stmt.execute("ALTER TABLE ducklake_db.$table ADD COLUMN code INTEGER DEFAULT 42")
                    stmt.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (tag, code)")
                }
            }

            computeActual(
                "CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', " +
                    "table_name => 'rv16bcd_part_default', " +
                    "files => ARRAY['$nullFile', '$emptyFile', '$escapedFile'], " +
                    "hive_partitioning => true)",
            )

            // Verify catalog stores SQL NULL for sentinel and empty string "" for key=.
            assertThat(storedPartitionValues("rv16bcd_part_default", 0))
                .containsExactlyInAnyOrder(null, "", "us east")
            assertThat(storedPartitionValues("rv16bcd_part_default", 1))
                .containsExactlyInAnyOrder(null, "7", "9")

            // Full projection: absent -> initialDefault, explicit NULL -> NULL, empty -> "", escaped -> decoded.
            val rows = computeActual("SELECT id, tag, code FROM $table ORDER BY id")
                .materializedRows.map { Triple(it.getField(0), it.getField(1), it.getField(2)) }
            assertThat(rows).containsExactly(
                Triple(1, "fallback", 42),
                Triple(2, null, null),
                Triple(3, "", 7),
                Triple(4, "us east", 9),
            )

            // Predicates and split pruning must agree with projection on every state:
            // pre-ALTER file (id=1) has no partition value so it is conservatively retained, while
            // non-matching explicit NULL, empty string and decoded files are pruned.
            assertScan("SELECT id FROM $table WHERE tag = 'fallback'", setOf(1), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE tag IS NULL", setOf(2), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE tag = ''", setOf(3), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE tag = 'us east'", setOf(4), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE tag = '__HIVE_DEFAULT_PARTITION__'", emptySet(), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE tag = 'us%20east'", emptySet(), expectedSplits = 1L)
            assertThat(computeActual("SELECT id FROM $table WHERE tag = 'fallback'").onlyColumnAsSet).containsExactly(1)
            assertThat(computeActual("SELECT id FROM $table WHERE tag IS NULL").onlyColumnAsSet).containsExactly(2)
            assertThat(computeActual("SELECT id FROM $table WHERE code IS NULL").onlyColumnAsSet).containsExactly(2)
            assertThat(computeActual("SELECT id FROM $table WHERE code = 42").onlyColumnAsSet).containsExactly(1)
            assertThat(computeActual("SELECT id FROM $table WHERE tag = ''").onlyColumnAsSet).containsExactly(3)
            assertThat(computeActual("SELECT id FROM $table WHERE tag = 'us east'").onlyColumnAsSet).containsExactly(4)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE tag = '__HIVE_DEFAULT_PARTITION__'")).isEqualTo(0L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE tag = 'us%20east'")).isEqualTo(0L)

            // Cross-engine DuckDB read agrees on all 4 rows.
            val duckRows = queryDuckdb("SELECT id, tag, code FROM ducklake_db.$table ORDER BY id") { rs ->
                val id = rs.getInt(1)
                val tag = rs.getString(2)
                val rawCode = rs.getInt(3)
                Triple(id, tag, if (rs.wasNull()) null else rawCode)
            }
            assertThat(duckRows).containsExactly(
                Triple(1, "fallback", 42),
                Triple(2, null, null),
                Triple(3, "", 7),
                Triple(4, "us east", 9),
            )
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun duckdbImportedUnpartitionedHivePathsPreserveNullEmptyEscapedAndInitialDefault() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_duckdb_unpart_hive")
        // DuckDB's HivePartitioning::Parse unescapes values but matches directory keys literally,
        // so DuckDB's ducklake_add_data_files expects literal "my tag=" on disk, while Trino
        // add_files also handles percent-encoded "my%20tag=" and records the raw on-disk key so
        // both Trino and DuckDB read it back.
        val nullFile = writeParquet(
            baseDir.resolve("my tag=__HIVE_DEFAULT_PARTITION__").resolve("f_null.parquet"),
            "SELECT 2 AS id",
        )
        val emptyFile = writeParquet(
            baseDir.resolve("my tag=").resolve("f_empty.parquet"),
            "SELECT 3 AS id",
        )
        val escapedFile = writeParquet(
            baseDir.resolve("my tag=us%20east").resolve("f_escaped.parquet"),
            "SELECT 4 AS id",
        )
        val encodedKeyFile = writeParquet(
            baseDir.resolve("my%20tag=a%2Fb").resolve("f_encoded_key.parquet"),
            "SELECT 5 AS id",
        )

        val table = "test_schema.rv16_duckdb_hive_import"
        try {
            computeActual("CREATE TABLE $table (id INTEGER)")
            computeActual("INSERT INTO $table VALUES (1)")

            createDuckdbConnection().use { duckdb ->
                duckdb.createStatement().use { stmt ->
                    stmt.execute("ALTER TABLE ducklake_db.$table ADD COLUMN \"my tag\" VARCHAR DEFAULT 'fallback'")
                    for (path in listOf(nullFile, emptyFile, escapedFile)) {
                        stmt.execute(
                            "CALL ducklake_add_data_files('ducklake_db', 'rv16_duckdb_hive_import', '$path', " +
                                "schema => 'test_schema', hive_partitioning => true)",
                        )
                    }
                }
            }

            computeActual(
                "CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', " +
                    "table_name => 'rv16_duckdb_hive_import', " +
                    "files => ARRAY['$encodedKeyFile'], " +
                    "hive_partitioning => true)",
            )

            val rows = computeActual("SELECT id, \"my tag\" FROM $table ORDER BY id")
                .materializedRows.map { it.getField(0) to it.getField(1) }
            assertThat(rows).containsExactly(
                1 to "fallback",
                2 to null,
                3 to "",
                4 to "us east",
                5 to "a/b",
            )
            assertThat(computeActual("SELECT id FROM $table WHERE \"my tag\" IS NULL").onlyColumnAsSet).containsExactly(2)
            assertThat(computeActual("SELECT id FROM $table WHERE \"my tag\" = ''").onlyColumnAsSet).containsExactly(3)
            assertThat(computeActual("SELECT id FROM $table WHERE \"my tag\" = 'us east'").onlyColumnAsSet).containsExactly(4)
            assertThat(computeActual("SELECT id FROM $table WHERE \"my tag\" = 'a/b'").onlyColumnAsSet).containsExactly(5)
            assertThat(computeActual("SELECT id FROM $table WHERE \"my tag\" = 'fallback'").onlyColumnAsSet).containsExactly(1)

            // DuckDB reads all 5 rows identically, including the Trino-added percent-encoded key file.
            val duckRows = queryDuckdb("SELECT id, \"my tag\" FROM ducklake_db.$table ORDER BY id") { rs ->
                rs.getInt(1) to rs.getString(2)
            }
            assertThat(duckRows).containsExactly(
                1 to "fallback",
                2 to null,
                3 to "",
                4 to "us east",
                5 to "a/b",
            )
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun addFilesRejectsMalformedAndOutOfRangeTypedHiveValuesLoudly() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16e_malformed")
        val cases = listOf(
            Triple("rv16e_int", "p INTEGER", listOf("p=not-an-int", "p=12.5", "p=")),
            Triple("rv16e_bool", "p BOOLEAN", listOf("p=maybe", "p=")),
            Triple("rv16e_date", "p DATE", listOf("p=2024-02-30", "p=not-a-date", "p=")),
            Triple("rv16e_dec", "p DECIMAL(5, 2)", listOf("p=1.234", "p=999999.99", "p=abc", "p=")),
            Triple("rv16e_dbl", "p DOUBLE", listOf("p=not-a-double", "p=")),
            Triple("rv16e_ts", "p TIMESTAMP(6)", listOf("p=not-a-ts", "p=")),
        )

        for ((name, colDef, badSegments) in cases) {
            val partTable = "test_schema.${name}_part"
            val unpartTable = "test_schema.${name}_unpart"
            computeActual("CREATE TABLE $partTable ($colDef, v VARCHAR) WITH (partitioned_by = ARRAY['p'])")
            computeActual("CREATE TABLE $unpartTable ($colDef, v VARCHAR)")
            try {
                for ((idx, segment) in badSegments.withIndex()) {
                    val file = writeParquet(
                        baseDir.resolve("${name}_$idx").resolve(segment).resolve("bad.parquet"),
                        "SELECT 'x' AS v",
                    )
                    assertTrinoExceptionThrownBy {
                        computeActual(
                            "CALL ducklake.system.add_files(" +
                                "schema_name => 'test_schema', " +
                                "table_name => '${name}_part', " +
                                "files => ARRAY['$file'], " +
                                "hive_partitioning => true)",
                        )
                    }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                        .hasMessageContaining("Invalid hive partition value")

                    assertTrinoExceptionThrownBy {
                        computeActual(
                            "CALL ducklake.system.add_files(" +
                                "schema_name => 'test_schema', " +
                                "table_name => '${name}_unpart', " +
                                "files => ARRAY['$file'], " +
                                "hive_partitioning => true)",
                        )
                    }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                        .hasMessageContaining("Invalid hive partition value")
                }
                assertThat(computeScalar("SELECT count(*) FROM \"${name}_part\$files\"")).isEqualTo(0L)
                assertThat(computeScalar("SELECT count(*) FROM \"${name}_unpart\$files\"")).isEqualTo(0L)
            }
            finally {
                tryDropTable(partTable)
                tryDropTable(unpartTable)
            }
        }

        // DuckDB unsigned integer column: negative and > 255 values must fail loudly too.
        val uintName = "rv16e_utinyint"
        val uintTable = "test_schema.$uintName"
        try {
            createDuckdbConnection().use { duckdb ->
                duckdb.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE ducklake_db.$uintTable (u UTINYINT, v VARCHAR)")
                    stmt.execute("ALTER TABLE ducklake_db.$uintTable SET PARTITIONED BY (u)")
                }
            }
            for ((idx, seg) in listOf("u=-1", "u=256", "u=").withIndex()) {
                val file = writeParquet(
                    baseDir.resolve("uint_$idx").resolve(seg).resolve("bad.parquet"),
                    "SELECT 'x' AS v",
                )
                assertTrinoExceptionThrownBy {
                    computeActual(
                        "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', " +
                            "table_name => '$uintName', " +
                            "files => ARRAY['$file'], " +
                            "hive_partitioning => true)",
                    )
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                    .hasMessageContaining("Invalid hive partition value")
            }
            assertThat(computeScalar("SELECT count(*) FROM \"$uintName\$files\"")).isEqualTo(0L)
        }
        finally {
            tryDropTable(uintTable)
        }

        // Non-identity-partitionable types (VARBINARY, UUID, TIME, ROW) must fail loudly for hive paths too.
        for ((suffix, colDef) in listOf(
            "bin" to "p VARBINARY",
            "uuid" to "p UUID",
            "time" to "p TIME(6)",
            "row" to "p ROW(a INTEGER)",
        )) {
            val badTypeName = "rv16e_unsupported_$suffix"
            val badTypeTable = "test_schema.$badTypeName"
            computeActual("CREATE TABLE $badTypeTable ($colDef, v VARCHAR)")
            try {
                for ((idx, seg) in listOf("p=abc", "p=__HIVE_DEFAULT_PARTITION__").withIndex()) {
                    val file = writeParquet(
                        baseDir.resolve("unsup_${suffix}_$idx").resolve(seg).resolve("bad.parquet"),
                        "SELECT 'x' AS v",
                    )
                    assertTrinoExceptionThrownBy {
                        computeActual(
                            "CALL ducklake.system.add_files(" +
                                "schema_name => 'test_schema', " +
                                "table_name => '$badTypeName', " +
                                "files => ARRAY['$file'], " +
                                "hive_partitioning => true)",
                        )
                    }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                        .hasMessageContaining("not supported for hive partitioning")
                }
                assertThat(computeScalar("SELECT count(*) FROM \"$badTypeName\$files\"")).isEqualTo(0L)
            }
            finally {
                tryDropTable(badTypeTable)
            }
        }
    }

    @Test
    fun mixedIdentityAndBucketPartitionInteractionsStayConservative() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_mixed_bucket")
        for ((suffix, specSql) in listOf(
            "id_first" to "region, bucket(4, region)",
            "bucket_first" to "bucket(4, region), region",
        )) {
            val tableName = "rv16_mixed_$suffix"
            val table = "test_schema.$tableName"
            try {
                createDuckdbConnection().use { duckdb ->
                    duckdb.createStatement().use { stmt ->
                        stmt.execute("CREATE TABLE ducklake_db.$table (id INTEGER)")
                        stmt.execute(
                            "CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                                "schema => 'test_schema', table_name => '$tableName')",
                        )
                        stmt.execute("INSERT INTO ducklake_db.$table VALUES (1)")
                        stmt.execute("ALTER TABLE ducklake_db.$table ADD COLUMN region VARCHAR DEFAULT 'fallback'")
                        stmt.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY ($specSql)")
                        stmt.execute("INSERT INTO ducklake_db.$table VALUES (2, NULL)")
                        stmt.execute("INSERT INTO ducklake_db.$table VALUES (3, '')")
                        stmt.execute("INSERT INTO ducklake_db.$table VALUES (4, 'us east')")
                        stmt.execute("INSERT INTO ducklake_db.$table VALUES (5, 'a/b')")
                    }
                }

                // add_files on any spec containing bucket() must fail loudly with NOT_SUPPORTED.
                val file = writeParquet(
                    baseDir.resolve(suffix).resolve("region=us").resolve("f.parquet"),
                    "SELECT 99 AS id",
                )
                assertTrinoExceptionThrownBy {
                    computeActual(
                        "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', " +
                            "table_name => '$tableName', " +
                            "files => ARRAY['$file'], " +
                            "hive_partitioning => true)",
                    )
                }.hasErrorCode(NOT_SUPPORTED)

                val allRows = computeActual("SELECT id, region FROM $table ORDER BY id")
                    .materializedRows.map { it.getField(0) to it.getField(1) }
                assertThat(allRows).containsExactly(
                    1 to "fallback",
                    2 to null,
                    3 to "",
                    4 to "us east",
                    5 to "a/b",
                )

                assertThat(computeActual("SELECT id FROM $table WHERE region = 'fallback'").onlyColumnAsSet).containsExactly(1)
                assertThat(computeActual("SELECT id FROM $table WHERE region IS NULL").onlyColumnAsSet).containsExactly(2)
                assertThat(computeActual("SELECT id FROM $table WHERE region = ''").onlyColumnAsSet).containsExactly(3)
                assertThat(computeActual("SELECT id FROM $table WHERE region = 'us east'").onlyColumnAsSet).containsExactly(4)
                assertThat(computeActual("SELECT id FROM $table WHERE region = 'a/b'").onlyColumnAsSet).containsExactly(5)
                assertThat(computeActual("SELECT id FROM $table WHERE region IS NOT NULL ORDER BY id").materializedRows.map { it.getField(0) })
                    .containsExactly(1, 3, 4, 5)

                if (suffix == "id_first") {
                    // Identity-first admits identity pruning while keeping bucket conservative:
                    // pre-ALTER absent file is retained, non-matching explicit NULL/empty/decoded files prune.
                    assertScan("SELECT id FROM $table WHERE region IS NULL", setOf(2), expectedSplits = 2L)
                    assertScan("SELECT id FROM $table WHERE region = ''", setOf(3), expectedSplits = 2L)
                    assertScan("SELECT id FROM $table WHERE region = 'us east'", setOf(4), expectedSplits = 2L)
                    assertScan("SELECT id FROM $table WHERE region = 'fallback'", setOf(1), expectedSplits = 1L)
                }
                else {
                    // Bucket-first stays conservative (not admitted to partition pruning; IS NULL
                    // cannot use stats pruning either, so all 5 splits are scanned and residuals filter).
                    assertScan("SELECT id FROM $table WHERE region IS NULL", setOf(2), expectedSplits = 5L)
                }
            }
            finally {
                tryDropTable(table)
            }
        }
    }

    @Test
    fun legacyRawCatalogHiveRowsProjectAndPruneConsistentlyOnUpgrade() {
        val baseDir = getIsolatedCatalog().dataDir.parent.resolve("rv16_upgrade_legacy_raw")
        val legacyEscapedFile = writeParquet(
            baseDir.resolve("region=us%20east").resolve("f_legacy_escaped.parquet"),
            "SELECT 2 AS id",
        )
        val legacyNullFile = writeParquet(
            baseDir.resolve("region=__HIVE_DEFAULT_PARTITION__").resolve("f_legacy_null.parquet"),
            "SELECT 3 AS id",
        )
        val disjointControlFile = writeParquet(
            baseDir.resolve("region=eu").resolve("f_eu.parquet"),
            "SELECT 4 AS id",
        )
        val conflictFile = writeParquet(
            baseDir.resolve("region=ap%20south").resolve("f_conflict.parquet"),
            "SELECT 5 AS id",
        )

        val tableName = "rv16_legacy_upgrade"
        val table = "test_schema.$tableName"
        try {
            computeActual("CREATE TABLE $table (id INTEGER)")
            // Pre-ALTER absent file: must project initialDefault 'fallback' and stay conservatively retained.
            computeActual("INSERT INTO $table VALUES (1)")

            createDuckdbConnection().use { duckdb ->
                duckdb.createStatement().use { stmt ->
                    stmt.execute("ALTER TABLE ducklake_db.$table ADD COLUMN region VARCHAR DEFAULT 'fallback'")
                    stmt.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (region)")
                }
            }

            computeActual(
                "CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', " +
                    "table_name => '$tableName', " +
                    "files => ARRAY['$legacyEscapedFile', '$legacyNullFile', '$disjointControlFile'], " +
                    "hive_partitioning => true)",
            )

            // Seed pre-RV-16 legacy catalog rows: raw escaped string "us%20east", raw NULL sentinel
            // "__HIVE_DEFAULT_PARTITION__", and stale catalog column stats bounds on the escaped file.
            overwriteStoredPartitionValue(tableName, legacyEscapedFile.toString(), 0, "us%20east")
            overwriteStoredPartitionValue(tableName, legacyNullFile.toString(), 0, "__HIVE_DEFAULT_PARTITION__")
            seedStaleColumnStats(tableName, legacyEscapedFile.toString(), "region", "us%20east", "us%20east")

            // Projection must use decoded Hive path values (never raw catalog text or initialDefault for NULL).
            val projected = computeActual("SELECT id, region FROM $table ORDER BY id")
                .materializedRows.map { it.getField(0) to it.getField(1) }
            assertThat(projected).containsExactly(
                1 to "fallback",
                2 to "us east",
                3 to null,
                4 to "eu",
            )

            // Equality and disjoint pruning controls (file 1 is pre-ALTER absent so always retained):
            assertScan("SELECT id FROM $table WHERE region = 'us east'", setOf(2), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE region IS NULL", setOf(3), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE region = 'eu'", setOf(4), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE region = 'fallback'", setOf(1), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE region = 'us%20east'", emptySet(), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE region = '__HIVE_DEFAULT_PARTITION__'", emptySet(), expectedSplits = 1L)
            assertScan("SELECT id FROM $table WHERE region = 'nowhere'", emptySet(), expectedSplits = 1L)

            // Now add a file whose catalog partition_value contradicts its Hive path (neither decoded
            // "ap south" nor raw "ap%20south"): path/catalog agreement cannot be established, so
            // pruning must retain it conservatively while projection still decodes the path.
            computeActual(
                "CALL ducklake.system.add_files(" +
                    "schema_name => 'test_schema', " +
                    "table_name => '$tableName', " +
                    "files => ARRAY['$conflictFile'], " +
                    "hive_partitioning => true)",
            )
            overwriteStoredPartitionValue(tableName, conflictFile.toString(), 0, "stale_unrelated")
            seedStaleColumnStats(tableName, conflictFile.toString(), "region", "stale_unrelated", "stale_unrelated")

            assertScan("SELECT id FROM $table WHERE region = 'ap south'", setOf(5), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE region = 'nowhere'", emptySet(), expectedSplits = 2L)
            assertScan("SELECT id FROM $table WHERE region = 'stale_unrelated'", emptySet(), expectedSplits = 2L)
        }
        finally {
            tryDropTable(table)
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

    private fun overwriteStoredPartitionValue(
        tableName: String,
        filePath: String,
        partitionKeyIndex: Int,
        partitionValue: String?,
    ) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.prepareStatement(
                "UPDATE ducklake_file_partition_value SET partition_value = ? " +
                    "WHERE partition_key_index = ? AND data_file_id = (" +
                    "SELECT df.data_file_id FROM ducklake_data_file df " +
                    "JOIN ducklake_table t ON t.table_id = df.table_id " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL AND df.path = ?)",
            ).use { stmt ->
                stmt.setString(1, partitionValue)
                stmt.setInt(2, partitionKeyIndex)
                stmt.setString(3, tableName)
                stmt.setString(4, filePath)
                assertThat(stmt.executeUpdate()).isEqualTo(1)
            }
        }
    }

    private fun seedStaleColumnStats(
        tableName: String,
        filePath: String,
        columnName: String,
        minValue: String,
        maxValue: String,
    ) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.prepareStatement(
                "INSERT INTO ducklake_file_column_stats " +
                    "(data_file_id, table_id, column_id, column_size_bytes, value_count, null_count, min_value, max_value, contains_nan) " +
                    "SELECT df.data_file_id, t.table_id, c.column_id, 16, 1, 0, ?, ?, false " +
                    "FROM ducklake_data_file df " +
                    "JOIN ducklake_table t ON t.table_id = df.table_id " +
                    "JOIN ducklake_column c ON c.table_id = t.table_id " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL " +
                    "AND df.path = ? AND c.column_name = ? AND c.end_snapshot IS NULL",
            ).use { stmt ->
                stmt.setString(1, minValue)
                stmt.setString(2, maxValue)
                stmt.setString(3, tableName)
                stmt.setString(4, filePath)
                stmt.setString(5, columnName)
                assertThat(stmt.executeUpdate()).isEqualTo(1)
            }
        }
    }

    private fun storedPartitionValues(tableName: String, partitionKeyIndex: Int): List<String?> {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.prepareStatement(
                "SELECT pv.partition_value " +
                    "FROM ducklake_file_partition_value pv " +
                    "JOIN ducklake_data_file df ON df.data_file_id = pv.data_file_id " +
                    "JOIN ducklake_table t ON t.table_id = df.table_id " +
                    "WHERE t.table_name = ? AND t.end_snapshot IS NULL " +
                    "AND df.end_snapshot IS NULL AND pv.partition_key_index = ?",
            ).use { stmt ->
                stmt.setString(1, tableName)
                stmt.setInt(2, partitionKeyIndex)
                stmt.executeQuery().use { rs ->
                    val out = mutableListOf<String?>()
                    while (rs.next()) {
                        out.add(rs.getString(1))
                    }
                    return out
                }
            }
        }
    }
}
