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
import io.trino.spi.type.TimestampType.TIMESTAMP_MICROS
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.sql.DriverManager
import java.time.LocalDateTime
import java.time.ZoneOffset

/**
 * Cross-engine verification of BCE/year-0000 and early-CE `TIMESTAMP`/`TIMESTAMPTZ` identity
 * partition encoding, parsing, legacy ambiguous Trino metadata compatibility, reversed
 * `(bucket, identity)` mixed specs (admitted by 625d37c), and the separate catalog-stats and
 * Parquet file-body limits.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeBceTimestampIdentityPartition : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "bce-ts-id-part"

    @Test
    fun trinoTimestampIdentityPartitionBceAndEarlyCeRoundTrip() {
        val table = "test_schema.trino_ts_bce_part"
        try {
            computeActual(
                    "CREATE TABLE $table (id INTEGER, ts TIMESTAMP(6)) " +
                            "WITH (partitioned_by = ARRAY['ts'])")
            computeActual(
                    "INSERT INTO $table VALUES " +
                            "(1, TIMESTAMP '-0043-03-15 12:34:56.500000'), " +
                            "(2, TIMESTAMP '-0001-12-31 23:59:59.000000'), " +
                            "(3, TIMESTAMP '0000-01-01 00:00:00.000000'), " +
                            "(4, TIMESTAMP '0000-02-29 12:30:45.123456'), " +
                            "(5, TIMESTAMP '0001-01-01 00:00:00.000000'), " +
                            "(6, TIMESTAMP '0044-03-15 12:34:56.500000'), " +
                            "(7, TIMESTAMP '2024-01-03 10:30:15.000000'), " +
                            "(8, NULL)")

            val partValues = partitionValuesByKeyIndex("trino_ts_bce_part")
            assertThat(partValues).containsExactlyInAnyOrder(
                    mapOf(0 to "0044-03-15 (BC) 12:34:56.5"),
                    mapOf(0 to "0002-12-31 (BC) 23:59:59"),
                    mapOf(0 to "0001-01-01 (BC) 00:00:00"),
                    mapOf(0 to "0001-02-29 (BC) 12:30:45.123456"),
                    mapOf(0 to "0001-01-01 00:00:00"),
                    mapOf(0 to "0044-03-15 12:34:56.5"),
                    mapOf(0 to "2024-01-03 10:30:15"),
                    mapOf(0 to null))

            // On-disk hive paths percent-encode `(BC)` just like DuckLake (%20%28BC%29%20).
            val pathsById = computeActual("SELECT id, \"\$path\" FROM $table ORDER BY id")
                    .materializedRows.associate { (it.getField(0) as Number).toInt() to it.getField(1) as String }
            assertThat(pathsById[1]).contains("/ts=0044-03-15%20%28BC%29%2012%3A34%3A56.5/")
            assertThat(pathsById[3]).contains("/ts=0001-01-01%20%28BC%29%2000%3A00%3A00/")
            assertThat(pathsById[5]).contains("/ts=0001-01-01%2000%3A00%3A00/")

            // 1 BC matches its unambiguous (BC) file + the legacy-ambiguous CE 0001-01-01 file (2 splits);
            // residual filter drops the CE row so only row 3 returns.
            assertScan("SELECT id FROM $table WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000'",
                    expectedIds = setOf(3), expectedSplits = 2)
            // 2 BC has no CE 0002-12-31 file, and 1 BC Feb 29 has no CE counterpart -> 1 split each.
            assertScan("SELECT id FROM $table WHERE ts = TIMESTAMP '-0001-12-31 23:59:59.000000'",
                    expectedIds = setOf(2), expectedSplits = 1)
            assertScan("SELECT id FROM $table WHERE ts = TIMESTAMP '0000-02-29 12:30:45.123456'",
                    expectedIds = setOf(4), expectedSplits = 1)
            assertScan("SELECT id FROM $table WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.500000'",
                    expectedIds = setOf(1), expectedSplits = 2)
            // CE queries prune unambiguous (BC) files -> 1 split each.
            assertScan("SELECT id FROM $table WHERE ts = TIMESTAMP '0001-01-01 00:00:00.000000'",
                    expectedIds = setOf(5), expectedSplits = 1)
            assertScan("SELECT id FROM $table WHERE ts = TIMESTAMP '0044-03-15 12:34:56.500000'",
                    expectedIds = setOf(6), expectedSplits = 1)
            assertScan("SELECT id FROM $table WHERE ts = TIMESTAMP '2024-01-03 10:30:15.000000'",
                    expectedIds = setOf(7), expectedSplits = 1)
            assertScan("SELECT id FROM $table WHERE ts IS NULL",
                    expectedIds = setOf(8), expectedSplits = 1)

            // Verify actual Parquet file-body values round-trip in Trino (not just id).
            assertThat(computeActual(
                    "SELECT id, CAST(ts AS VARCHAR) FROM $table WHERE ts < TIMESTAMP '0001-01-01 00:00:00.000000' ORDER BY id")
                    .materializedRows.map { (it.getField(0) as Number).toInt() to it.getField(1) as String })
                    .containsExactly(
                            1 to "-0043-03-15 12:34:56.500000",
                            2 to "-0001-12-31 23:59:59.000000",
                            3 to "0000-01-01 00:00:00.000000",
                            4 to "0000-02-29 12:30:45.123456")

            // DuckDB filtered reads over Trino-written files (checking both id and file-body ts value)
            createDuckdbConnection().use { duck ->
                duck.createStatement().use { st ->
                    assertThat(duckIdAndTs(st, "SELECT id, CAST(ts AS VARCHAR) FROM ducklake_db.$table WHERE ts = make_timestamp(-43, 3, 15, 12, 34, 56.5)"))
                            .containsExactly(1 to "0044-03-15 (BC) 12:34:56.5")
                    assertThat(duckIdAndTs(st, "SELECT id, CAST(ts AS VARCHAR) FROM ducklake_db.$table WHERE ts = make_timestamp(-1, 12, 31, 23, 59, 59)"))
                            .containsExactly(2 to "0002-12-31 (BC) 23:59:59")
                    assertThat(duckIdAndTs(st, "SELECT id, CAST(ts AS VARCHAR) FROM ducklake_db.$table WHERE ts = make_timestamp(0, 1, 1, 0, 0, 0)"))
                            .containsExactly(3 to "0001-01-01 (BC) 00:00:00")
                    assertThat(duckIdAndTs(st, "SELECT id, CAST(ts AS VARCHAR) FROM ducklake_db.$table WHERE ts = make_timestamp(0, 2, 29, 12, 30, 45.123456)"))
                            .containsExactly(4 to "0001-02-29 (BC) 12:30:45.123456")
                    assertThat(duckIdAndTs(st, "SELECT id, CAST(ts AS VARCHAR) FROM ducklake_db.$table WHERE ts = make_timestamp(1, 1, 1, 0, 0, 0)"))
                            .containsExactly(5 to "0001-01-01 00:00:00")
                    assertThat(duckIdAndTs(st, "SELECT id, CAST(ts AS VARCHAR) FROM ducklake_db.$table WHERE ts = make_timestamp(44, 3, 15, 12, 34, 56.5)"))
                            .containsExactly(6 to "0044-03-15 12:34:56.5")
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$table WHERE ts < make_timestamp(1, 1, 1, 0, 0, 0) ORDER BY id"))
                            .containsExactly(1, 2, 3, 4)
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$table WHERE ts IS NULL"))
                            .containsExactly(8)
                }
            }
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun trinoTimestampTzIdentityPartitionBceAndEarlyCeRoundTrip() {
        val table = "test_schema.trino_tz_bce_part"
        try {
            computeActual(
                    "CREATE TABLE $table (id INTEGER, ts TIMESTAMP(6) WITH TIME ZONE) " +
                            "WITH (partitioned_by = ARRAY['ts'])")
            computeActual(
                    "INSERT INTO $table VALUES " +
                            "(1, TIMESTAMP '-0043-03-15 12:34:56.123456 UTC'), " +
                            "(2, TIMESTAMP '0000-01-01 00:00:00.000000 UTC'), " +
                            // 0001-01-01 01:00:00+02:00 is 0000-12-31 23:00:00Z (1 BC in UTC!)
                            "(3, TIMESTAMP '0001-01-01 01:00:00.000000+02:00'), " +
                            "(4, TIMESTAMP '0001-01-01 00:00:00.000000 UTC'), " +
                            "(5, TIMESTAMP '2024-01-03 10:30:15.000000 UTC'), " +
                            "(6, NULL)")

            val partValues = partitionValuesByKeyIndex("trino_tz_bce_part")
            assertThat(partValues).containsExactlyInAnyOrder(
                    mapOf(0 to "0044-03-15 (BC) 12:34:56.123456+00"),
                    mapOf(0 to "0001-01-01 (BC) 00:00:00+00"),
                    mapOf(0 to "0001-12-31 (BC) 23:00:00+00"),
                    mapOf(0 to "0001-01-01 00:00:00+00"),
                    mapOf(0 to "2024-01-03 10:30:15+00"),
                    mapOf(0 to null))

            assertScan("SELECT id FROM $table WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000 UTC'",
                    expectedIds = setOf(2), expectedSplits = 2)
            // Non-UTC query literal matching the same UTC instant (0000-01-01 00:00:00Z)
            assertScan("SELECT id FROM $table WHERE ts = TIMESTAMP '0000-01-01 02:00:00.000000+02:00'",
                    expectedIds = setOf(2), expectedSplits = 2)
            assertScan("SELECT id FROM $table WHERE ts = TIMESTAMP '0000-12-31 23:00:00.000000 UTC'",
                    expectedIds = setOf(3), expectedSplits = 1)
            assertScan("SELECT id FROM $table WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.123456 UTC'",
                    expectedIds = setOf(1), expectedSplits = 1)
            assertScan("SELECT id FROM $table WHERE ts = TIMESTAMP '0001-01-01 00:00:00.000000 UTC'",
                    expectedIds = setOf(4), expectedSplits = 1)
            assertScan("SELECT id FROM $table WHERE ts IS NULL",
                    expectedIds = setOf(6), expectedSplits = 1)

            // DuckDB filtered reads (under non-UTC session zone to verify UTC semantics)
            createDuckdbConnection().use { duck ->
                duck.createStatement().use { st ->
                    st.execute("SET TimeZone = 'America/New_York'")
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$table WHERE ts = TIMESTAMPTZ '0001-01-01 (BC) 00:00:00+00'"))
                            .containsExactly(2)
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$table WHERE ts = TIMESTAMPTZ '0001-12-31 (BC) 23:00:00+00'"))
                            .containsExactly(3)
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$table WHERE ts = TIMESTAMPTZ '0044-03-15 (BC) 12:34:56.123456+00'"))
                            .containsExactly(1)
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$table WHERE ts = TIMESTAMPTZ '0001-01-01 00:00:00+00'"))
                            .containsExactly(4)
                }
            }
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun separateStatsAndFileBodyLimitsAreHonest() {
        // 1) Catalog stats layer (separate from identity partition pruning):
        // DucklakeStatsPredicateNormalizer returns null for BCE bounds (ducklake-catalog 0.18.0's
        // DucklakeStatTypes.parseTemporal only recognizes four-digit CE years), so BCE pruning
        // comes from identity partitions while catalog stats stay conservatively open.
        val bc1Micros = LocalDateTime.of(0, 1, 1, 0, 0, 0).toEpochSecond(ZoneOffset.UTC) * 1_000_000L
        assertThat(DucklakeStatsPredicateNormalizer.toStatText(TIMESTAMP_MICROS, bc1Micros)).isNull()
        assertThat(DucklakeStatsPredicateNormalizer.toStatText(
                TIMESTAMP_TZ_MICROS,
                io.trino.spi.type.LongTimestampWithTimeZone.fromEpochMillisAndFraction(
                        bc1Micros / 1_000L, 0, io.trino.spi.type.TimeZoneKey.UTC_KEY))).isNull()

        // 2) File-body precision limits:
        // - TIMESTAMP(3) (INT64 millis in Parquet) supports BCE round-trip end-to-end.
        val msTable = "test_schema.trino_tsms_bce_part"
        // - TIMESTAMP(0) (timestamp_s): DuckDB-written BCE identity-partitioned table reads and
        //   prunes cleanly in Trino (Trino's TIMESTAMP(0) Parquet writer refusal is separate, RV-18a).
        val sTable = "test_schema.duck_tss_bce_part"
        // - TIMESTAMP(9) (INT64 nanos in Parquet): Parquet file body overflows outside 1677..2262.
        val nsTable = "test_schema.trino_tsns_bce_part"
        try {
            computeActual(
                    "CREATE TABLE $msTable (id INTEGER, ts TIMESTAMP(3)) " +
                            "WITH (partitioned_by = ARRAY['ts'])")
            computeActual(
                    "INSERT INTO $msTable VALUES " +
                            "(1, TIMESTAMP '0000-01-01 00:00:00.123'), " +
                            "(2, TIMESTAMP '-0043-03-15 12:34:56.789'), " +
                            "(3, TIMESTAMP '0001-01-01 00:00:00.123')")

            assertThat(partitionValuesByKeyIndex("trino_tsms_bce_part")).containsExactlyInAnyOrder(
                    mapOf(0 to "0001-01-01 (BC) 00:00:00.123"),
                    mapOf(0 to "0044-03-15 (BC) 12:34:56.789"),
                    mapOf(0 to "0001-01-01 00:00:00.123"))

            assertScan("SELECT id FROM $msTable WHERE ts = TIMESTAMP '0000-01-01 00:00:00.123'",
                    expectedIds = setOf(1), expectedSplits = 2)
            assertScan("SELECT id FROM $msTable WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.789'",
                    expectedIds = setOf(2), expectedSplits = 1)
            assertScan("SELECT id FROM $msTable WHERE ts = TIMESTAMP '0001-01-01 00:00:00.123'",
                    expectedIds = setOf(3), expectedSplits = 1)

            createDuckdbConnection().use { duck ->
                duck.createStatement().use { st ->
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$msTable WHERE ts = CAST(make_timestamp(0, 1, 1, 0, 0, 0.123) AS TIMESTAMP_MS)"))
                            .containsExactly(1)
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$msTable WHERE ts = CAST(make_timestamp(-43, 3, 15, 12, 34, 56.789) AS TIMESTAMP_MS)"))
                            .containsExactly(2)
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$msTable WHERE ts = CAST(make_timestamp(1, 1, 1, 0, 0, 0.123) AS TIMESTAMP_MS)"))
                            .containsExactly(3)

                    st.execute("CREATE TABLE ducklake_db.$sTable (id INT, ts TIMESTAMP_S)")
                    st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => 'duck_tss_bce_part')")
                    st.execute("ALTER TABLE ducklake_db.$sTable SET PARTITIONED BY (ts)")
                    st.execute("INSERT INTO ducklake_db.$sTable VALUES " +
                            "(1, CAST(make_timestamp(-43, 3, 15, 12, 34, 56) AS TIMESTAMP_S)), " +
                            "(2, CAST(make_timestamp(0, 1, 1, 0, 0, 0) AS TIMESTAMP_S)), " +
                            "(3, CAST(make_timestamp(1, 1, 1, 0, 0, 0) AS TIMESTAMP_S))")
                }
            }

            assertScan("SELECT id FROM $sTable WHERE ts = TIMESTAMP '-0043-03-15 12:34:56'",
                    expectedIds = setOf(1), expectedSplits = 1)
            assertScan("SELECT id FROM $sTable WHERE ts = TIMESTAMP '0000-01-01 00:00:00'",
                    expectedIds = setOf(2), expectedSplits = 2)
            assertScan("SELECT id FROM $sTable WHERE ts = TIMESTAMP '0001-01-01 00:00:00'",
                    expectedIds = setOf(3), expectedSplits = 1)

            computeActual(
                    "CREATE TABLE $nsTable (id INTEGER, ts TIMESTAMP(9)) " +
                            "WITH (partitioned_by = ARRAY['ts'])")
            assertThatThrownBy {
                computeActual("INSERT INTO $nsTable VALUES (1, TIMESTAMP '0000-01-01 00:00:00.000000123')")
            }.isInstanceOf(RuntimeException::class.java)
        }
        finally {
            tryDropTable(msTable)
            tryDropTable(sTable)
            tryDropTable(nsTable)
        }
    }

    @Test
    fun duckdbNativeBceMixedIdentityAndBucketSpecs() {
        val tsIdFirst = "test_schema.duck_ts_id_bucket"
        val tsMsIdFirst = "test_schema.duck_tsms_id_bucket"
        val tzIdFirst = "test_schema.duck_tz_id_bucket"
        val tsRev = "test_schema.duck_ts_rev_bucket_id"
        val tzRev = "test_schema.duck_tz_rev_bucket_id"
        try {
            createDuckdbConnection().use { duck ->
                duck.createStatement().use { st ->
                    st.execute("SET TimeZone = 'America/New_York'")
                    // Identity-first mixed specs: identity prunes BCE/CE cleanly while unsafe bucket is skipped.
                    st.execute("CREATE TABLE ducklake_db.$tsIdFirst (id INT, ts TIMESTAMP)")
                    st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => 'duck_ts_id_bucket')")
                    st.execute("ALTER TABLE ducklake_db.$tsIdFirst SET PARTITIONED BY (ts, bucket(4, ts))")
                    st.execute("INSERT INTO ducklake_db.$tsIdFirst VALUES " +
                            "(1, make_timestamp(-43, 3, 15, 12, 34, 56.5)), " +
                            "(2, make_timestamp(0, 1, 1, 0, 0, 0)), " +
                            "(3, make_timestamp(1, 1, 1, 0, 0, 0)), " +
                            "(4, make_timestamp(2024, 1, 3, 10, 30, 15)), " +
                            "(5, NULL)")

                    st.execute("CREATE TABLE ducklake_db.$tsMsIdFirst (id INT, ts TIMESTAMP_MS)")
                    st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => 'duck_tsms_id_bucket')")
                    st.execute("ALTER TABLE ducklake_db.$tsMsIdFirst SET PARTITIONED BY (ts, bucket(8, ts))")
                    st.execute("INSERT INTO ducklake_db.$tsMsIdFirst VALUES " +
                            "(1, CAST(make_timestamp(-43, 3, 15, 12, 34, 56.123) AS TIMESTAMP_MS)), " +
                            "(2, CAST(make_timestamp(0, 1, 1, 0, 0, 0.123) AS TIMESTAMP_MS)), " +
                            "(3, CAST(make_timestamp(1, 1, 1, 0, 0, 0.123) AS TIMESTAMP_MS))")

                    st.execute("CREATE TABLE ducklake_db.$tzIdFirst (id INT, ts TIMESTAMPTZ)")
                    st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => 'duck_tz_id_bucket')")
                    st.execute("ALTER TABLE ducklake_db.$tzIdFirst SET PARTITIONED BY (ts, bucket(4, ts))")
                    st.execute("INSERT INTO ducklake_db.$tzIdFirst VALUES " +
                            "(1, TIMESTAMPTZ '0044-03-15 (BC) 12:34:56.123456+00'), " +
                            "(2, TIMESTAMPTZ '0001-01-01 (BC) 00:00:00+00'), " +
                            "(3, TIMESTAMPTZ '0001-01-01 00:00:00+00'), " +
                            "(4, TIMESTAMPTZ '2024-01-03 10:30:15+00')")

                    // Reversed bucket-first controls: not admitted to partition pruning; exact rows returned.
                    st.execute("CREATE TABLE ducklake_db.$tsRev (id INT, ts TIMESTAMP)")
                    st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => 'duck_ts_rev_bucket_id')")
                    st.execute("ALTER TABLE ducklake_db.$tsRev SET PARTITIONED BY (bucket(4, ts), ts)")
                    st.execute("INSERT INTO ducklake_db.$tsRev VALUES " +
                            "(1, make_timestamp(-43, 3, 15, 12, 34, 56.5)), " +
                            "(2, make_timestamp(0, 1, 1, 0, 0, 0)), " +
                            "(3, make_timestamp(1, 1, 1, 0, 0, 0)), " +
                            "(4, NULL)")

                    st.execute("CREATE TABLE ducklake_db.$tzRev (id INT, ts TIMESTAMPTZ)")
                    st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => 'duck_tz_rev_bucket_id')")
                    st.execute("ALTER TABLE ducklake_db.$tzRev SET PARTITIONED BY (bucket(4, ts), ts)")
                    st.execute("INSERT INTO ducklake_db.$tzRev VALUES " +
                            "(1, TIMESTAMPTZ '0044-03-15 (BC) 12:34:56.123456+00'), " +
                            "(2, TIMESTAMPTZ '0001-01-01 (BC) 00:00:00+00'), " +
                            "(3, TIMESTAMPTZ '0001-01-01 00:00:00+00')")
                }
            }

            // Verify native DuckDB partition values at key index 0 (identity-first) and 1 (bucket-first)
            assertThat(partitionValuesByKeyIndex("duck_ts_id_bucket").map { it[0] }).containsExactlyInAnyOrder(
                    "0044-03-15 (BC) 12:34:56.5",
                    "0001-01-01 (BC) 00:00:00",
                    "0001-01-01 00:00:00",
                    "2024-01-03 10:30:15",
                    null)
            assertThat(partitionValuesByKeyIndex("duck_tz_id_bucket").map { it[0] }).containsExactlyInAnyOrder(
                    "0044-03-15 (BC) 12:34:56.123456+00",
                    "0001-01-01 (BC) 00:00:00+00",
                    "0001-01-01 00:00:00+00",
                    "2024-01-03 10:30:15+00")
            assertThat(partitionValuesByKeyIndex("duck_ts_rev_bucket_id").map { it[1] }).containsExactlyInAnyOrder(
                    "0044-03-15 (BC) 12:34:56.5",
                    "0001-01-01 (BC) 00:00:00",
                    "0001-01-01 00:00:00",
                    null)

            // Identity-first mixed specs prune cleanly on BCE/CE while skipping bucket transforms
            assertScan("SELECT id FROM $tsIdFirst WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.500000'",
                    expectedIds = setOf(1), expectedSplits = 1)
            assertScan("SELECT id FROM $tsIdFirst WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000'",
                    expectedIds = setOf(2), expectedSplits = 2)
            assertScan("SELECT id FROM $tsIdFirst WHERE ts = TIMESTAMP '0001-01-01 00:00:00.000000'",
                    expectedIds = setOf(3), expectedSplits = 1)
            assertScan("SELECT id FROM $tsIdFirst WHERE ts IS NULL",
                    expectedIds = setOf(5), expectedSplits = 1)

            // TIMESTAMP_MS identity-first: bucket mismatch (ms vs us) must not drop BCE rows
            assertScan("SELECT id FROM $tsMsIdFirst WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.123'",
                    expectedIds = setOf(1), expectedSplits = 1)
            assertScan("SELECT id FROM $tsMsIdFirst WHERE ts = TIMESTAMP '0000-01-01 00:00:00.123'",
                    expectedIds = setOf(2), expectedSplits = 2)
            assertScan("SELECT id FROM $tsMsIdFirst WHERE ts = TIMESTAMP '0001-01-01 00:00:00.123'",
                    expectedIds = setOf(3), expectedSplits = 1)

            assertScan("SELECT id FROM $tzIdFirst WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.123456 UTC'",
                    expectedIds = setOf(1), expectedSplits = 1)
            assertScan("SELECT id FROM $tzIdFirst WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000 UTC'",
                    expectedIds = setOf(2), expectedSplits = 2)
            assertScan("SELECT id FROM $tzIdFirst WHERE ts = TIMESTAMP '0001-01-01 00:00:00.000000 UTC'",
                    expectedIds = setOf(3), expectedSplits = 1)

            // Reversed bucket-first controls: not admitted to partition pruning (BCE queries scan all files)
            assertScan("SELECT id FROM $tsRev WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.500000'",
                    expectedIds = setOf(1), expectedSplits = 4)
            assertScan("SELECT id FROM $tsRev WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000'",
                    expectedIds = setOf(2), expectedSplits = 4)
            assertThat(computeActual("SELECT id FROM $tsRev WHERE ts = TIMESTAMP '0001-01-01 00:00:00.000000'").onlyColumnAsSet)
                    .containsExactly(3)
            assertScan("SELECT id FROM $tsRev WHERE ts IS NULL",
                    expectedIds = setOf(4), expectedSplits = 4)
            assertScan("SELECT id FROM $tzRev WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.123456 UTC'",
                    expectedIds = setOf(1), expectedSplits = 3)
            assertScan("SELECT id FROM $tzRev WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000 UTC'",
                    expectedIds = setOf(2), expectedSplits = 3)
            assertThat(computeActual("SELECT id FROM $tzRev WHERE ts = TIMESTAMP '0001-01-01 00:00:00.000000 UTC'").onlyColumnAsSet)
                    .containsExactly(3)
        }
        finally {
            tryDropTable(tsIdFirst)
            tryDropTable(tsMsIdFirst)
            tryDropTable(tzIdFirst)
            tryDropTable(tsRev)
            tryDropTable(tzRev)
        }
    }

    @Test
    fun legacyAmbiguousTrinoPartitionMetadataDoesNotExcludeMatchingBceRows() {
        // Test plain (ts) and identity-first (ts, bucket(4, ts)) where partition pruning is active,
        // plus reversed (bucket(4, ts), ts) as a no-pruning control, for both TIMESTAMP and TIMESTAMPTZ.
        for ((suffix, spec, pruned) in listOf(
                Triple("identity", "ARRAY['ts']", true),
                Triple("id_first", "ARRAY['ts', 'bucket(4, ts)']", true),
                Triple("bucket_first", "ARRAY['bucket(4, ts)', 'ts']", false))) {
            val tsTable = "test_schema.legacy_bce_ts_$suffix"
            val tzTable = "test_schema.legacy_bce_tz_$suffix"
            try {
                computeActual("CREATE TABLE $tsTable (id INTEGER, ts TIMESTAMP(6)) WITH (partitioned_by = $spec)")
                computeActual(
                        "INSERT INTO $tsTable VALUES " +
                                "(1, TIMESTAMP '0000-01-01 00:00:00.000000'), " +
                                "(2, TIMESTAMP '0000-02-29 12:30:45.123456'), " +
                                "(3, TIMESTAMP '-0043-03-15 12:34:56.500000'), " +
                                "(4, TIMESTAMP '-9999-01-01 00:00:00.000000'), " +
                                "(5, TIMESTAMP '0001-01-01 00:00:00.000000'), " +
                                "(6, TIMESTAMP '0004-02-29 12:30:45.000000'), " +
                                "(7, TIMESTAMP '2024-01-03 10:30:15.000000')")

                rewritePartitionValue("legacy_bce_ts_$suffix", "0001-01-01 (BC) 00:00:00", "0001-01-01 00:00:00")
                rewritePartitionValue("legacy_bce_ts_$suffix", "0001-02-29 (BC) 12:30:45.123456", "0001-02-29 12:30:45.123456")
                rewritePartitionValue("legacy_bce_ts_$suffix", "0044-03-15 (BC) 12:34:56.5", "0044-03-15 12:34:56.5")
                // Legacy Java yyyy (SignStyle.EXCEEDS_PAD) wrote proleptic -9999 as "+10000-..."
                rewritePartitionValue("legacy_bce_ts_$suffix", "10000-01-01 (BC) 00:00:00", "+10000-01-01 00:00:00")

                assertScan("SELECT id FROM $tsTable WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000'",
                        expectedIds = setOf(1), expectedSplits = if (pruned) 2 else 7)
                assertScan("SELECT id FROM $tsTable WHERE ts = TIMESTAMP '0000-02-29 12:30:45.123456'",
                        expectedIds = setOf(2), expectedSplits = if (pruned) 1 else 7)
                assertScan("SELECT id FROM $tsTable WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.500000'",
                        expectedIds = setOf(3), expectedSplits = if (pruned) 1 else 7)
                assertScan("SELECT id FROM $tsTable WHERE ts = TIMESTAMP '-9999-01-01 00:00:00.000000'",
                        expectedIds = setOf(4), expectedSplits = if (pruned) 1 else 7)
                // CE leap day 0004-02-29 has no valid 4 BC counterpart so it is pruned on a BCE query
                // when partition pruning is active, while legacy-ambiguous CE 0001-01-01 and BCE files survive.
                assertScan("SELECT id FROM $tsTable WHERE ts < TIMESTAMP '0001-01-01 00:00:00.000000'",
                        expectedIds = setOf(1, 2, 3, 4), expectedSplits = 5)
                assertThat(computeActual("SELECT id FROM $tsTable WHERE ts = TIMESTAMP '0001-01-01 00:00:00.000000'").onlyColumnAsSet)
                        .containsExactly(5)
                if (pruned) {
                    assertScan("SELECT id FROM $tsTable WHERE ts = TIMESTAMP '0004-02-29 12:30:45.000000'",
                            expectedIds = setOf(6), expectedSplits = 1)
                    assertScan("SELECT id FROM $tsTable WHERE ts = TIMESTAMP '2024-01-03 10:30:15.000000'",
                            expectedIds = setOf(7), expectedSplits = 1)
                }
                else {
                    assertThat(computeActual("SELECT id FROM $tsTable WHERE ts = TIMESTAMP '0004-02-29 12:30:45.000000'").onlyColumnAsSet)
                            .containsExactly(6)
                    assertThat(computeActual("SELECT id FROM $tsTable WHERE ts = TIMESTAMP '2024-01-03 10:30:15.000000'").onlyColumnAsSet)
                            .containsExactly(7)
                }

                computeActual("CREATE TABLE $tzTable (id INTEGER, ts TIMESTAMP(6) WITH TIME ZONE) WITH (partitioned_by = $spec)")
                computeActual(
                        "INSERT INTO $tzTable VALUES " +
                                "(1, TIMESTAMP '0000-01-01 00:00:00.000000 UTC'), " +
                                "(2, TIMESTAMP '-0043-03-15 12:34:56.123456 UTC'), " +
                                "(3, TIMESTAMP '-9999-01-01 00:00:00.000000 UTC'), " +
                                "(4, TIMESTAMP '0001-01-01 00:00:00.000000 UTC'), " +
                                "(5, TIMESTAMP '2024-01-03 10:30:15.000000 UTC')")

                rewritePartitionValue("legacy_bce_tz_$suffix", "0001-01-01 (BC) 00:00:00+00", "0001-01-01 00:00:00+00")
                // Also test pre-d799179 legacy Trino TIMESTAMPTZ without `+00` suffix
                rewritePartitionValue("legacy_bce_tz_$suffix", "0044-03-15 (BC) 12:34:56.123456+00", "0044-03-15 12:34:56.123456")
                // Signed legacy yyyy extended year for TIMESTAMPTZ
                rewritePartitionValue("legacy_bce_tz_$suffix", "10000-01-01 (BC) 00:00:00+00", "+10000-01-01 00:00:00+00")

                assertScan("SELECT id FROM $tzTable WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000 UTC'",
                        expectedIds = setOf(1), expectedSplits = if (pruned) 2 else 5)
                assertScan("SELECT id FROM $tzTable WHERE ts = TIMESTAMP '0000-01-01 02:00:00.000000+02:00'",
                        expectedIds = setOf(1), expectedSplits = if (pruned) 2 else 5)
                assertScan("SELECT id FROM $tzTable WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.123456 UTC'",
                        expectedIds = setOf(2), expectedSplits = if (pruned) 1 else 5)
                assertScan("SELECT id FROM $tzTable WHERE ts = TIMESTAMP '-9999-01-01 00:00:00.000000 UTC'",
                        expectedIds = setOf(3), expectedSplits = if (pruned) 1 else 5)
                assertThat(computeActual("SELECT id FROM $tzTable WHERE ts = TIMESTAMP '0001-01-01 00:00:00.000000 UTC'").onlyColumnAsSet)
                        .containsExactly(4)
                if (pruned) {
                    assertScan("SELECT id FROM $tzTable WHERE ts = TIMESTAMP '2024-01-03 10:30:15.000000 UTC'",
                            expectedIds = setOf(5), expectedSplits = 1)
                }
                else {
                    assertThat(computeActual("SELECT id FROM $tzTable WHERE ts = TIMESTAMP '2024-01-03 10:30:15.000000 UTC'").onlyColumnAsSet)
                            .containsExactly(5)
                }
            }
            finally {
                tryDropTable(tsTable)
                tryDropTable(tzTable)
            }
        }
    }

    @Test
    fun corruptInvalidBothErasPartitionValueIsRetainedAndScanned() {
        // When NEITHER CE (0002-02-29) NOR legacy BCE (0002-02-29 (BC) = -0001-02-29) is a valid
        // calendar date, partition pruning must retain the file conservatively (matching baseline
        // parse-failure retention) so a BCE body row is still scanned and returned.
        val tsTable = "test_schema.corrupt_0002_02_29_ts"
        val tzTable = "test_schema.corrupt_0002_02_29_tz"
        try {
            computeActual("CREATE TABLE $tsTable (id INTEGER, ts TIMESTAMP(6)) WITH (partitioned_by = ARRAY['ts'])")
            computeActual(
                    "INSERT INTO $tsTable VALUES " +
                            "(1, TIMESTAMP '0000-01-01 00:00:00.000000'), " +
                            "(2, TIMESTAMP '2024-01-03 10:30:15.000000')")
            rewritePartitionValue("corrupt_0002_02_29_ts", "0001-01-01 (BC) 00:00:00", "0002-02-29 00:00:00")

            assertScan("SELECT id FROM $tsTable WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000'",
                    expectedIds = setOf(1), expectedSplits = 1)
            // Non-matching BCE query (catalog stats stay open for BCE): corrupt 0002-02-29 file is
            // conservatively scanned (1 split) while 2024 CE file is pruned, and residual yields 0 rows.
            assertScan("SELECT id FROM $tsTable WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.000000'",
                    expectedIds = emptySet(), expectedSplits = 1)
            // Catalog 0.21 cannot interpret the canonical (BC) stats. The corrupt partition
            // value cannot prune either; the worker's residual still returns only the CE row.
            assertScan("SELECT id FROM $tsTable WHERE ts = TIMESTAMP '2024-01-03 10:30:15.000000'",
                    expectedIds = setOf(2), expectedSplits = 2)

            computeActual("CREATE TABLE $tzTable (id INTEGER, ts TIMESTAMP(6) WITH TIME ZONE) WITH (partitioned_by = ARRAY['ts'])")
            computeActual(
                    "INSERT INTO $tzTable VALUES " +
                            "(1, TIMESTAMP '0000-01-01 00:00:00.000000 UTC'), " +
                            "(2, TIMESTAMP '2024-01-03 10:30:15.000000 UTC')")
            rewritePartitionValue("corrupt_0002_02_29_tz", "0001-01-01 (BC) 00:00:00+00", "0002-02-29 00:00:00+00")

            assertScan("SELECT id FROM $tzTable WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000 UTC'",
                    expectedIds = setOf(1), expectedSplits = 1)
            assertScan("SELECT id FROM $tzTable WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.000000 UTC'",
                    expectedIds = emptySet(), expectedSplits = 1)
            assertScan("SELECT id FROM $tzTable WHERE ts = TIMESTAMP '2024-01-03 10:30:15.000000 UTC'",
                    expectedIds = setOf(2), expectedSplits = 2)
        }
        finally {
            tryDropTable(tsTable)
            tryDropTable(tzTable)
        }
    }

    @Test
    fun trinoWrittenBceOnlyTableAndReversedBucketIdentityControlInBothEngines() {
        val bceOnly = "test_schema.trino_bce_only_ts"
        val revTs = "test_schema.trino_rev_bucket_id_ts"
        val revTz = "test_schema.trino_rev_bucket_id_tz"
        try {
            // Table with ONLY negative-year BCE rows (-43 and -1):
            // verify both engines return exact rows even though catalog stats are a separate layer (RV-20c).
            computeActual(
                    "CREATE TABLE $bceOnly (id INTEGER, ts TIMESTAMP(6)) " +
                            "WITH (partitioned_by = ARRAY['ts'])")
            computeActual(
                    "INSERT INTO $bceOnly VALUES " +
                            "(1, TIMESTAMP '-0043-03-15 12:34:56.000000'), " +
                            "(2, TIMESTAMP '-0001-12-31 23:59:59.000000')")

            assertScan("SELECT id FROM $bceOnly WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.000000'",
                    expectedIds = setOf(1), expectedSplits = 1)
            assertScan("SELECT id FROM $bceOnly WHERE ts = TIMESTAMP '-0001-12-31 23:59:59.000000'",
                    expectedIds = setOf(2), expectedSplits = 1)

            createDuckdbConnection().use { duck ->
                duck.createStatement().use { st ->
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$bceOnly WHERE ts = make_timestamp(-43, 3, 15, 12, 34, 56)"))
                            .containsExactly(1)
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$bceOnly WHERE ts = make_timestamp(-1, 12, 31, 23, 59, 59)"))
                            .containsExactly(2)
                }
            }

            // Reversed (bucket(4, ts), ts) written by Trino: Trino does not admit bucket-first to
            // partition pruning (all BCE splits scanned), and both Trino and DuckDB return exact rows.
            computeActual(
                    "CREATE TABLE $revTs (id INTEGER, ts TIMESTAMP(6)) " +
                            "WITH (partitioned_by = ARRAY['bucket(4, ts)', 'ts'])")
            computeActual(
                    "INSERT INTO $revTs VALUES " +
                            "(1, TIMESTAMP '-0043-03-15 12:34:56.500000'), " +
                            "(2, TIMESTAMP '0000-01-01 00:00:00.000000'), " +
                            "(3, TIMESTAMP '0001-01-01 00:00:00.000000'), " +
                            "(4, TIMESTAMP '2024-01-03 10:30:15.000000')")

            assertScan("SELECT id FROM $revTs WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.500000'",
                    expectedIds = setOf(1), expectedSplits = 4)
            assertScan("SELECT id FROM $revTs WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000'",
                    expectedIds = setOf(2), expectedSplits = 4)
            assertThat(computeActual("SELECT id FROM $revTs WHERE ts = TIMESTAMP '0001-01-01 00:00:00.000000'").onlyColumnAsSet)
                    .containsExactly(3)

            computeActual(
                    "CREATE TABLE $revTz (id INTEGER, ts TIMESTAMP(6) WITH TIME ZONE) " +
                            "WITH (partitioned_by = ARRAY['bucket(4, ts)', 'ts'])")
            computeActual(
                    "INSERT INTO $revTz VALUES " +
                            "(1, TIMESTAMP '-0043-03-15 12:34:56.123456 UTC'), " +
                            "(2, TIMESTAMP '0000-01-01 00:00:00.000000 UTC'), " +
                            "(3, TIMESTAMP '0001-01-01 00:00:00.000000 UTC')")

            assertScan("SELECT id FROM $revTz WHERE ts = TIMESTAMP '-0043-03-15 12:34:56.123456 UTC'",
                    expectedIds = setOf(1), expectedSplits = 3)
            assertScan("SELECT id FROM $revTz WHERE ts = TIMESTAMP '0000-01-01 00:00:00.000000 UTC'",
                    expectedIds = setOf(2), expectedSplits = 3)
            assertThat(computeActual("SELECT id FROM $revTz WHERE ts = TIMESTAMP '0001-01-01 00:00:00.000000 UTC'").onlyColumnAsSet)
                    .containsExactly(3)

            createDuckdbConnection().use { duck ->
                duck.createStatement().use { st ->
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$revTs WHERE ts = make_timestamp(-43, 3, 15, 12, 34, 56.5)"))
                            .containsExactly(1)
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$revTs WHERE ts = make_timestamp(0, 1, 1, 0, 0, 0)"))
                            .containsExactly(2)
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$revTs WHERE ts = make_timestamp(1, 1, 1, 0, 0, 0)"))
                            .containsExactly(3)
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$revTz WHERE ts = TIMESTAMPTZ '0044-03-15 (BC) 12:34:56.123456+00'"))
                            .containsExactly(1)
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$revTz WHERE ts = TIMESTAMPTZ '0001-01-01 (BC) 00:00:00+00'"))
                            .containsExactly(2)
                    assertThat(duckIds(st, "SELECT id FROM ducklake_db.$revTz WHERE ts = TIMESTAMPTZ '0001-01-01 00:00:00+00'"))
                            .containsExactly(3)
                }
            }
        }
        finally {
            tryDropTable(bceOnly)
            tryDropTable(revTs)
            tryDropTable(revTz)
        }
    }

    private fun duckIdAndTs(statement: java.sql.Statement, sql: String): List<Pair<Int, String>> {
        statement.executeQuery(sql).use { rs ->
            val out = mutableListOf<Pair<Int, String>>()
            while (rs.next()) {
                out += rs.getInt(1) to rs.getString(2)
            }
            return out
        }
    }

    private fun rewritePartitionValue(tableName: String, fromValue: String, toValue: String) {
        val isolated = getIsolatedCatalog()
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.prepareStatement(
                    "UPDATE ducklake_file_partition_value pv " +
                            "SET partition_value = ? " +
                            "FROM ducklake_data_file df " +
                            "JOIN ducklake_table t ON t.table_id = df.table_id " +
                            "WHERE pv.data_file_id = df.data_file_id " +
                            "AND t.table_name = ? AND t.end_snapshot IS NULL " +
                            "AND pv.partition_value = ?").use { ps ->
                ps.setString(1, toValue)
                ps.setString(2, tableName)
                ps.setString(3, fromValue)
                assertThat(ps.executeUpdate()).isEqualTo(1)
            }
        }
    }

    private fun duckIds(statement: java.sql.Statement, sql: String): List<Int> {
        statement.executeQuery(sql).use { rs ->
            val out = mutableListOf<Int>()
            while (rs.next()) {
                out += rs.getInt(1)
            }
            return out
        }
    }

    private fun partitionValuesByKeyIndex(tableName: String): List<Map<Int, String?>> {
        val isolated = getIsolatedCatalog()
        val config = DucklakeConfig()
                .setCatalogDatabaseUrl(isolated.jdbcUrl)
                .setCatalogDatabaseUser(isolated.user)
                .setCatalogDatabasePassword(isolated.password)
                .setDataPath(isolated.dataDir.toAbsolutePath().toString())
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog: DucklakeCatalog ->
            val snapshotId = catalog.currentSnapshotId
            val table = catalog.getTable("test_schema", tableName, snapshotId)!!
            return catalog.getFilePartitionValues(table.tableId, snapshotId).values.map { entries ->
                entries.associate { it.partitionKeyIndex to it.partitionValue }
            }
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
}
