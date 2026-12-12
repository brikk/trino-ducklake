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
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.DynamicFilterSnapshot
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import io.trino.testing.connector.TestingConnectorSession.SESSION
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.time.LocalDateTime
import java.time.ZoneOffset

/**
 * Catalog-stats file pruning through real SQL. Every case asserts the row count AND the number of
 * data-file splits the scan actually ran, so a pruning path that is silently never reached cannot
 * pass: each table holds one data file per INSERT, and a selective predicate must scan fewer splits
 * than files. Boundary predicates sit exactly on a file's stored min/max, where an inexact
 * normalization in the dropping direction would lose rows. Types the connector cannot write are
 * written by DuckDB, which also covers DuckDB's own stats spellings.
 *
 * Range bounds reach the catalog as inclusive, so `c < 11` keeps a file whose min is 11.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeStatsFilePruning : AbstractDucklakeStatsFilePruningTest() {
    override fun isolatedCatalogName(): String = "stats-file-pruning"

    @Test
    fun integerTypesPrune() {
        for (type in listOf("TINYINT", "SMALLINT", "INTEGER", "BIGINT")) {
            withFiles("prune_${type.lowercase()}", type, "1, 2", "11, 12", "21, 22") { t ->
                assertScan("SELECT count(*) FROM $t WHERE c = $type '12'", rows = 1, splits = 1)
                assertScan("SELECT count(*) FROM $t WHERE c >= $type '12'", rows = 3, splits = 2)
                assertScan("SELECT count(*) FROM $t WHERE c < $type '10'", rows = 2, splits = 1)
                assertScan("SELECT count(*) FROM $t WHERE c > $type '22'", rows = 0, splits = 1)
                assertScan("SELECT count(*) FROM $t WHERE c > $type '25'", rows = 0, splits = 0)
            }
        }
    }

    @Test
    fun doublePrunes() {
        withFiles("prune_double", "DOUBLE", "0.1, 0.2", "1.1, 1.2", "2.1, 2.2") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = 1.2e0", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c >= 1.2e0", rows = 3, splits = 2)
            assertScan("SELECT count(*) FROM $t WHERE c <= 1.1e0", rows = 3, splits = 2)
            assertScan("SELECT count(*) FROM $t WHERE c BETWEEN 0.3e0 AND 1.0e0", rows = 0, splits = 0)
        }
    }

    @Test
    fun realPrunesOnItsFloatValue() {
        // 0.1f is 0.100000001490116..., so the Trino-native float bits must be rendered as the float,
        // not as the bits and not as a double that would fall outside the file's [min, max].
        withFiles("prune_real", "REAL", "REAL '0.1', REAL '0.2'", "REAL '1.1', REAL '1.2'", "REAL '2.1', REAL '2.2'") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = REAL '1.1'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c >= REAL '1.2'", rows = 3, splits = 2)
            assertScan("SELECT count(*) FROM $t WHERE c <= REAL '0.2'", rows = 2, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c > REAL '2.25'", rows = 0, splits = 0)
        }
    }

    @Test
    fun decimalPrunesOnScaledValue() {
        withFiles("prune_short_decimal", "DECIMAL(10, 2)", "1.25, 2.50", "11.25, 12.50", "21.25, 22.50") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = DECIMAL '12.50'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c >= DECIMAL '12.5'", rows = 3, splits = 2)
            assertScan("SELECT count(*) FROM $t WHERE c BETWEEN DECIMAL '2.51' AND DECIMAL '11.24'", rows = 0, splits = 0)
        }
        withFiles(
                "prune_long_decimal",
                "DECIMAL(30, 4)",
                "DECIMAL '-12345678901234567890.0001', DECIMAL '-1.0000'",
                "DECIMAL '1.0000', DECIMAL '12345678901234567890.0001'",
                "DECIMAL '12345678901234567890.0002', DECIMAL '99999999999999999999.9999'") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = DECIMAL '12345678901234567890.0001'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c >= DECIMAL '12345678901234567890.0002'", rows = 2, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c < DECIMAL '0'", rows = 2, splits = 1)
        }
    }

    @Test
    fun datePrunes() {
        withFiles(
                "prune_date",
                "DATE",
                "DATE '0100-01-01', DATE '1969-12-31'",
                "DATE '2024-01-01', DATE '2024-01-31'",
                "DATE '2024-02-01', DATE '9999-12-31'") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = DATE '2024-01-31'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c >= DATE '2024-01-31'", rows = 3, splits = 2)
            assertScan("SELECT count(*) FROM $t WHERE c < DATE '1970-01-01'", rows = 2, splits = 1)
        }
    }

    @Test
    fun timestampPrunesAtTrinoWritablePrecisions() {
        withFiles(
                "prune_ts3",
                "TIMESTAMP(3)",
                "TIMESTAMP '2024-01-01 00:00:00.000', TIMESTAMP '2024-01-01 10:00:00.122'",
                "TIMESTAMP '2024-01-01 10:00:00.123', TIMESTAMP '2024-01-01 10:00:00.124'",
                "TIMESTAMP '2024-01-01 10:00:00.125', TIMESTAMP '2024-01-02 00:00:00.000'") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = TIMESTAMP '2024-01-01 10:00:00.124'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c <= TIMESTAMP '2024-01-01 10:00:00.123'", rows = 3, splits = 2)
        }
        withFiles(
                "prune_ts6",
                "TIMESTAMP(6)",
                "TIMESTAMP '1960-06-01 12:00:00.000001', TIMESTAMP '2024-01-01 10:00:00.123455'",
                "TIMESTAMP '2024-01-01 10:00:00.123456', TIMESTAMP '2024-01-01 10:00:00.123457'",
                "TIMESTAMP '2024-01-01 10:00:00.123458', TIMESTAMP '2025-01-01 00:00:00.000000'") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = TIMESTAMP '2024-01-01 10:00:00.123457'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c >= TIMESTAMP '2024-01-01 10:00:00.123457'", rows = 3, splits = 2)
            assertScan("SELECT count(*) FROM $t WHERE c < TIMESTAMP '1970-01-01 00:00:00'", rows = 1, splits = 1)
        }
        withFiles(
                "prune_ts9",
                "TIMESTAMP(9)",
                "TIMESTAMP '2024-01-01 00:00:00.000000000', TIMESTAMP '2024-01-01 10:00:00.123456788'",
                "TIMESTAMP '2024-01-01 10:00:00.123456789', TIMESTAMP '2024-01-01 10:00:00.123456790'",
                "TIMESTAMP '2024-01-01 10:00:00.123456791', TIMESTAMP '2024-01-02 00:00:00.000000000'") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = TIMESTAMP '2024-01-01 10:00:00.123456790'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c <= TIMESTAMP '2024-01-01 10:00:00.123456789'", rows = 3, splits = 2)
        }
    }

    @Test
    fun timestampWithTimeZonePrunesOnTheInstant() {
        withFiles(
                "prune_tstz6",
                "TIMESTAMP(6) WITH TIME ZONE",
                "TIMESTAMP '1900-01-01 00:00:00.000001 UTC', TIMESTAMP '2024-01-01 10:00:00.123455 UTC'",
                "TIMESTAMP '2024-01-01 11:00:00.123456 +01:00', TIMESTAMP '2024-01-01 10:00:00.123457 UTC'",
                "TIMESTAMP '2024-01-01 10:00:00.123458 UTC', TIMESTAMP '2025-01-01 00:00:00.000000 UTC'") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = TIMESTAMP '2024-01-01 19:00:00.123456 Asia/Tokyo'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c >= TIMESTAMP '2024-01-01 10:00:00.123457 UTC'", rows = 3, splits = 2)
            assertScan("SELECT count(*) FROM $t WHERE c < TIMESTAMP '1970-01-01 00:00:00 UTC'", rows = 1, splits = 1)
        }
        // Stored as microseconds, like every DuckLake timestamptz; bounds sit on the millisecond.
        withFiles(
                "prune_tstz3",
                "TIMESTAMP(3) WITH TIME ZONE",
                "TIMESTAMP '2024-01-01 00:00:00.000 UTC', TIMESTAMP '2024-01-01 10:00:00.122 UTC'",
                "TIMESTAMP '2024-01-01 10:00:00.123 UTC', TIMESTAMP '2024-01-01 10:00:00.124 UTC'",
                "TIMESTAMP '2024-01-01 10:00:00.125 UTC', TIMESTAMP '2024-01-02 00:00:00.000 UTC'") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = TIMESTAMP '2024-01-01 10:00:00.124 UTC'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c <= TIMESTAMP '2024-01-01 10:00:00.123 UTC'", rows = 3, splits = 2)
        }
    }

    @Test
    fun timePrunesOnTimeOfDay() {
        withFiles(
                "prune_time",
                "TIME(6)",
                "TIME '00:00:00', TIME '09:59:59.999999'",
                "TIME '10:00:00', TIME '10:00:00.5'",
                "TIME '10:00:00.500001', TIME '23:59:59.999999'") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = TIME '10:00:00.500000'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c >= TIME '10:00:00.5'", rows = 3, splits = 2)
            assertScan("SELECT count(*) FROM $t WHERE c <= TIME '09:59:59.999999'", rows = 2, splits = 1)
        }
    }

    @Test
    fun uuidPrunesInUnsignedByteOrder() {
        // Trino and the catalog both order UUIDs by their unsigned big-endian bytes, so a UUID with
        // the high bit set sorts last rather than first.
        withFiles(
                "prune_uuid",
                "UUID",
                "UUID '00000000-0000-0000-0000-000000000001', UUID '0fffffff-ffff-ffff-ffff-ffffffffffff'",
                "UUID '550e8400-e29b-41d4-a716-446655440000', UUID '7fffffff-ffff-ffff-ffff-ffffffffffff'",
                "UUID '80000000-0000-0000-0000-000000000000', UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = UUID '550e8400-e29b-41d4-a716-446655440000'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c >= UUID '7fffffff-ffff-ffff-ffff-ffffffffffff'", rows = 3, splits = 2)
            assertScan("SELECT count(*) FROM $t WHERE c > UUID 'ffffffff-ffff-ffff-ffff-fffffffffff0'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c = UUID '10000000-0000-0000-0000-000000000000'", rows = 0, splits = 0)
        }
    }

    @Test
    fun varcharPrunesInCodePointOrder() {
        // U+FB00 sorts after the surrogate pair of U+1F600 in UTF-16 but before it by code point,
        // which is the order of both Trino and the catalog.
        withFiles("prune_varchar", "VARCHAR", "'apple', 'apricot'", "'banana', 'ﬀ'", "'😀', '😃'") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = 'banana'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c = 'ﬀ'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c >= '😀'", rows = 2, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE c < 'b'", rows = 2, splits = 1)
        }
    }

    @Test
    fun booleanPrunes() {
        withFiles("prune_boolean", "BOOLEAN", "false, false", "true, true", "false, true") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c", rows = 3, splits = 2)
            assertScan("SELECT count(*) FROM $t WHERE c = false", rows = 3, splits = 2)
            assertScan("SELECT count(*) FROM $t WHERE NOT c", rows = 3, splits = AtLeast(2))
        }
    }

    @Test
    fun predicateAdmittingNullKeepsFilesWithNulls() {
        withFiles("prune_nulls", "BIGINT", "1, 2", "11, 12", "NULL, 30") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c IS NULL OR c = 12", rows = 2, splits = 3)
            assertScan("SELECT count(*) FROM $t WHERE c = 30", rows = 1, splits = 1)
        }
    }

    @Test
    fun floatPredicateThatAdmitsNaNKeepsTheNaNFile() {
        withFiles("prune_nan", "DOUBLE", "1.0e0, 2.0e0", "10.0e0, nan()", "20.0e0, 30.0e0") { t ->
            assertScan("SELECT count(*) FROM $t WHERE NOT (c >= 5)", rows = 3, splits = AtLeast(2))
            assertScan("SELECT count(*) FROM $t WHERE NOT (c <= 15)", rows = 3, splits = AtLeast(2))
            // contains_nan invalidates the [10, 10] file's max, so it is kept for a lower bound.
            assertScan("SELECT count(*) FROM $t WHERE c > 15", rows = 2, splits = 2)
        }
    }

    @Test
    fun duckdbWrittenStatsPruneForEverySupportedType() {
        val columns = mapOf(
                "i" to "BIGINT",
                "f" to "FLOAT",
                "d" to "DOUBLE",
                "dec" to "DECIMAL(18, 3)",
                "dt" to "DATE",
                "ts" to "TIMESTAMP",
                "ts_s" to "TIMESTAMP_S",
                "ts_ms" to "TIMESTAMP_MS",
                "ts_ns" to "TIMESTAMP_NS",
                "tz" to "TIMESTAMPTZ",
                "s" to "VARCHAR",
                "b" to "BOOLEAN",
                "t" to "TIME",
                "u" to "UUID")
        val files = listOf(
                "(1, 0.1, 0.1, 1.001, DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00.000001', TIMESTAMP_S '2024-01-01 00:00:00', " +
                        "TIMESTAMP_MS '2024-01-01 00:00:00.001', '2024-01-01 00:00:00.000000001'::TIMESTAMP_NS, " +
                        "TIMESTAMPTZ '2024-01-01 02:00:00.000001+02', 'apple', false, TIME '01:00:00', UUID '00000000-0000-0000-0000-000000000001')",
                "(2, 1.1, 1.1, 2.002, DATE '2024-01-02', TIMESTAMP '2024-01-02 00:00:00.000002', TIMESTAMP_S '2024-01-02 00:00:01', " +
                        "TIMESTAMP_MS '2024-01-02 00:00:00.002', '2024-01-02 00:00:00.000000002'::TIMESTAMP_NS, " +
                        "TIMESTAMPTZ '2024-01-02 03:00:00.000002+03', 'banana', true, TIME '02:00:00.5', UUID '7fffffff-0000-0000-0000-000000000000')",
                "(3, 2.1, 2.1, 3.003, DATE '2024-01-03', TIMESTAMP '2024-01-03 00:00:00.000003', TIMESTAMP_S '2024-01-03 00:00:02', " +
                        "TIMESTAMP_MS '2024-01-03 00:00:00.003', '2024-01-03 00:00:00.000000003'::TIMESTAMP_NS, " +
                        "TIMESTAMPTZ '2024-01-03 00:00:00.000003+00', 'cherry', true, TIME '03:00:00', UUID 'ffffffff-0000-0000-0000-000000000000')")
        withDuckdbFiles("duck_types", columns.entries.joinToString(", ") { "${it.key} ${it.value}" }, files) { t ->
            val secondFile = mapOf(
                    "i" to "BIGINT '2'",
                    "f" to "REAL '1.1'",
                    "d" to "1.1e0",
                    "dec" to "DECIMAL '2.002'",
                    "dt" to "DATE '2024-01-02'",
                    "ts" to "TIMESTAMP '2024-01-02 00:00:00.000002'",
                    "ts_s" to "TIMESTAMP '2024-01-02 00:00:01'",
                    "ts_ms" to "TIMESTAMP '2024-01-02 00:00:00.002'",
                    "ts_ns" to "TIMESTAMP '2024-01-02 00:00:00.000000002'",
                    "tz" to "TIMESTAMP '2024-01-02 09:00:00.000002 Asia/Tokyo'",
                    "s" to "'banana'",
                    "t" to "TIME '02:00:00.5'",
                    "u" to "UUID '7fffffff-0000-0000-0000-000000000000'")
            for ((column, literal) in secondFile) {
                assertScan("SELECT count(*) FROM $t WHERE $column = $literal", rows = 1, splits = 1)
            }
            assertScan("SELECT count(*) FROM $t WHERE b = false", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE tz > TIMESTAMP '2024-01-02 00:00:00.000002 UTC'", rows = 1, splits = 2)
            assertScan("SELECT count(*) FROM $t WHERE tz >= TIMESTAMP '2024-01-02 00:00:00.000003 UTC'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $t WHERE ts_ns <= TIMESTAMP '2024-01-02 00:00:00.000000001'", rows = 1, splits = 1)
        }
    }

    @Test
    fun duckdbUuidBucketsPruneOnDuckLakesHash() {
        // DuckLake buckets a UUID by murmur3 of its text; hashing the 16 bytes picks another bucket
        // and would drop the matching file.
        val table = "test_schema.duck_uuid_bucket"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (u UUID)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => 'duck_uuid_bucket')")
                    statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (bucket(16, u))")
                    for (i in 1..4) {
                        statement.execute("INSERT INTO ducklake_db.$table VALUES (UUID '00000000-0000-0000-0000-00000000000$i')")
                    }
                }
            }
            assertFileCount(table, 4)
            for (i in 1..4) {
                assertScan("SELECT count(*) FROM $table WHERE u = UUID '00000000-0000-0000-0000-00000000000$i'",
                        rows = 1, splits = 1)
            }
        }
        finally {
            tryDropTable(table)
        }
    }

}
