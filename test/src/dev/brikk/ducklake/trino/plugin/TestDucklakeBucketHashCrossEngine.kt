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

import io.airlift.slice.Slices
import io.trino.spi.predicate.Domain
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.Int128
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.StandardTypes
import io.trino.spi.type.TimeType.TIME_MICROS
import io.trino.spi.type.TimestampType.TIMESTAMP_MICROS
import io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS
import io.trino.spi.type.TimestampType.TIMESTAMP_NANOS
import io.trino.spi.type.TimestampType.TIMESTAMP_SECONDS
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.Type
import io.trino.spi.type.TypeDescriptor
import io.trino.spi.type.UuidType.UUID
import io.trino.spi.type.UuidType.javaUuidToTrinoUuid
import io.trino.spi.type.VarbinaryType.VARBINARY
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.math.BigInteger
import java.sql.DriverManager
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.OffsetDateTime
import java.time.ZoneOffset

/**
 * Cross-engine verification of RV-21a-c bucket hash parity against real DuckDB (`ducklake_murmur3.cpp`):
 * - Every supported DuckLake physical type (signed/unsigned integers, int128/uint128, short/long decimals,
 *   date, time, timestamp_s/ms/us/ns, timestamptz, uuid, varchar, blob, json) hashes identically to
 *   DuckDB's `murmur3_32`, in both [DucklakePartitionComputer] and [DucklakeBucketPartitionMatcher].
 * - Trino writes (INSERT, UPDATE, MERGE) into DuckDB-created bucket-partitioned tables place rows into
 *   the exact same bucket (catalog `ducklake_file_partition_value`, Hive `bucket=` path, and DuckDB
 *   bucket-pruned queries).
 * - Mixed identity + bucket tables keep pruning safe across both engines.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeBucketHashCrossEngine : AbstractDucklakeStatsFilePruningTest() {
    override fun isolatedCatalogName(): String = "bucket-hash-cross-engine"

    private data class HashCase(
            val duckLiteral: String,
            val trinoType: Type,
            val ducklakeType: String,
            val nativeValue: Any,
    )

    @Test
    fun bucketHashesAndMatcherMatchDuckdbForEverySupportedType() {
        val dec4 = DecimalType.createDecimalType(4, 2)
        val dec9 = DecimalType.createDecimalType(9, 2)
        val dec18 = DecimalType.createDecimalType(18, 4)
        val dec20 = DecimalType.createDecimalType(20, 0)
        val dec20Scale2 = DecimalType.createDecimalType(20, 2)
        val dec38 = DecimalType.createDecimalType(38, 0)
        val dec38Scale6 = DecimalType.createDecimalType(38, 6)
        val jsonType = TESTING_TYPE_MANAGER.getType(TypeDescriptor(StandardTypes.JSON))

        val cases = listOf(
                // Signed integers (INT8..64 -> int64)
                HashCase("(-128)::TINYINT", TINYINT, "int8", -128L),
                HashCase("34::TINYINT", TINYINT, "int8", 34L),
                HashCase("(-32768)::SMALLINT", SMALLINT, "int16", -32768L),
                HashCase("1::SMALLINT", SMALLINT, "int16", 1L),
                HashCase("(-2147483648)::INTEGER", INTEGER, "int32", -2147483648L),
                HashCase("34::INTEGER", INTEGER, "int32", 34L),
                HashCase("(-9223372036854775808)::BIGINT", BIGINT, "int64", Long.MIN_VALUE),
                HashCase("9223372036854775807::BIGINT", BIGINT, "int64", Long.MAX_VALUE),
                // Unsigned integers (UINT8..64 -> VARCHAR cast in ducklake_murmur3.cpp)
                HashCase("0::UTINYINT", SMALLINT, "uint8", 0L),
                HashCase("1::UTINYINT", SMALLINT, "uint8", 1L),
                HashCase("128::UTINYINT", SMALLINT, "uint8", 128L),
                HashCase("255::UTINYINT", SMALLINT, "uint8", 255L),
                HashCase("0::USMALLINT", INTEGER, "uint16", 0L),
                HashCase("1::USMALLINT", INTEGER, "uint16", 1L),
                HashCase("32768::USMALLINT", INTEGER, "uint16", 32768L),
                HashCase("65535::USMALLINT", INTEGER, "uint16", 65535L),
                HashCase("0::UINTEGER", BIGINT, "uint32", 0L),
                HashCase("1::UINTEGER", BIGINT, "uint32", 1L),
                HashCase("2147483648::UINTEGER", BIGINT, "uint32", 2_147_483_648L),
                HashCase("4294967295::UINTEGER", BIGINT, "uint32", 4_294_967_295L),
                HashCase("0::UBIGINT", dec20, "uint64", Int128.ZERO),
                HashCase("1::UBIGINT", dec20, "uint64", Int128.valueOf(1L)),
                HashCase("9223372036854775808::UBIGINT", dec20, "uint64", Int128.valueOf(BigInteger("9223372036854775808"))),
                HashCase("18446744073709551615::UBIGINT", dec20, "uint64", Int128.valueOf(BigInteger("18446744073709551615"))),
                // 128-bit integers (INT128 / UINT128 -> VARCHAR cast)
                HashCase("(-17014118346046923173168730371588410572)::HUGEINT", dec38, "int128",
                        Int128.valueOf(BigInteger("-17014118346046923173168730371588410572"))),
                HashCase("42::HUGEINT", dec38, "int128", Int128.valueOf(42L)),
                HashCase("0::UHUGEINT", VARCHAR, "uint128", Slices.utf8Slice("000")),
                HashCase("1::UHUGEINT", VARCHAR, "uint128", Slices.utf8Slice("001")),
                HashCase("340282366920938463463374607431768211455::UHUGEINT", VARCHAR, "uint128",
                        Slices.utf8Slice("00340282366920938463463374607431768211455")),
                // Short decimals (INT16/INT32/INT64 -> unscaled int64)
                HashCase("'-12.34'::DECIMAL(4, 2)", dec4, "decimal(4,2)", -1234L),
                HashCase("'0.00'::DECIMAL(4, 2)", dec4, "decimal(4,2)", 0L),
                HashCase("'123456.70'::DECIMAL(9, 2)", dec9, "decimal(9,2)", 12_345_670L),
                HashCase("'-9876543210.1230'::DECIMAL(18, 4)", dec18, "decimal(18,4)", -98_765_432_101_230L),
                // Long decimals (INT128 -> VARCHAR cast preserving scale)
                HashCase("'-0.05'::DECIMAL(20, 2)", dec20Scale2, "decimal(20,2)", Int128.valueOf(-5L)),
                HashCase("'0.00'::DECIMAL(20, 2)", dec20Scale2, "decimal(20,2)", Int128.ZERO),
                HashCase("'123456789012345678.90'::DECIMAL(20, 2)", dec20Scale2, "decimal(20,2)",
                        Int128.valueOf(BigInteger("12345678901234567890"))),
                HashCase("'123456789012345678901234567890.000500'::DECIMAL(38, 6)", dec38Scale6, "decimal(38,6)",
                        Int128.valueOf(BigInteger("123456789012345678901234567890000500"))),
                // DATE and TIME
                HashCase("DATE '1969-12-31'", DATE, "date", LocalDate.of(1969, 12, 31).toEpochDay()),
                HashCase("DATE '2017-11-16'", DATE, "date", LocalDate.of(2017, 11, 16).toEpochDay()),
                HashCase("TIME '00:00:00'", TIME_MICROS, "time", 0L),
                HashCase("TIME '12:34:56.5'", TIME_MICROS, "time", LocalTime.parse("12:34:56.5").toNanoOfDay() * 1_000L),
                HashCase("TIME '23:59:59.999999'", TIME_MICROS, "time", LocalTime.parse("23:59:59.999999").toNanoOfDay() * 1_000L),
                // Timestamp units (timestamp_s/ms/us/ns -> stored int64 unit)
                HashCase("TIMESTAMP_S '1969-12-31 23:59:59'", TIMESTAMP_SECONDS, "timestamp_s", -1_000_000L),
                HashCase("TIMESTAMP_S '1970-01-01 00:00:00'", TIMESTAMP_SECONDS, "timestamp_s", 0L),
                HashCase("TIMESTAMP_S '2024-01-15 10:30:01'", TIMESTAMP_SECONDS, "timestamp_s", epochMicros(2024, 1, 15, 10, 30, 1, 0)),
                HashCase("TIMESTAMP_MS '1969-12-31 23:59:59.999'", TIMESTAMP_MILLIS, "timestamp_ms", -1_000L),
                HashCase("TIMESTAMP_MS '1969-12-31 23:59:59.001'", TIMESTAMP_MILLIS, "timestamp_ms", -999_000L),
                HashCase("TIMESTAMP_MS '1970-01-01 00:00:00.000'", TIMESTAMP_MILLIS, "timestamp_ms", 0L),
                HashCase("TIMESTAMP_MS '2024-01-01 00:00:00.001'", TIMESTAMP_MILLIS, "timestamp_ms", epochMicros(2024, 1, 1, 0, 0, 0, 1_000)),
                HashCase("TIMESTAMP '1969-12-31 23:59:59.999999'", TIMESTAMP_MICROS, "timestamp", -1L),
                HashCase("TIMESTAMP '1970-01-01 00:00:00.000000'", TIMESTAMP_MICROS, "timestamp", 0L),
                HashCase("TIMESTAMP '2024-01-15 10:30:00.123456'", TIMESTAMP_MICROS, "timestamp", epochMicros(2024, 1, 15, 10, 30, 0, 123_456)),
                HashCase("TIMESTAMP_NS '1677-09-22 00:00:00.000000001'", TIMESTAMP_NANOS, "timestamp_ns",
                        LongTimestamp(epochMicros(1677, 9, 22, 0, 0, 0, 0), 1_000)),
                HashCase("TIMESTAMP_NS '1969-12-31 23:59:59.999999999'", TIMESTAMP_NANOS, "timestamp_ns", LongTimestamp(-1L, 999_000)),
                HashCase("TIMESTAMP_NS '1969-12-31 23:59:59.000000001'", TIMESTAMP_NANOS, "timestamp_ns", LongTimestamp(-1_000_000L, 1_000)),
                HashCase("TIMESTAMP_NS '1970-01-01 00:00:00.000000001'", TIMESTAMP_NANOS, "timestamp_ns", LongTimestamp(0L, 1_000)),
                HashCase("TIMESTAMP_NS '2024-01-15 10:30:00.123456789'", TIMESTAMP_NANOS, "timestamp_ns",
                        LongTimestamp(epochMicros(2024, 1, 15, 10, 30, 0, 123_456), 789_000)),
                HashCase("TIMESTAMP_NS '2262-04-11 00:00:00.999999999'", TIMESTAMP_NANOS, "timestamp_ns",
                        LongTimestamp(epochMicros(2262, 4, 11, 0, 0, 0, 999_999), 999_000)),
                // TIMESTAMPTZ (epoch micros UTC)
                HashCase("TIMESTAMPTZ '1969-12-31 23:59:59.999999+00'", TIMESTAMP_TZ_MICROS, "timestamptz",
                        DucklakeTimestampValues.timestampWithTimeZone(OffsetDateTime.parse("1969-12-31T23:59:59.999999Z"), TIMESTAMP_TZ_MICROS)),
                HashCase("TIMESTAMPTZ '2024-01-15 10:30:00.123456+00'", TIMESTAMP_TZ_MICROS, "timestamptz",
                        DucklakeTimestampValues.timestampWithTimeZone(OffsetDateTime.parse("2024-01-15T05:30:00.123456-05:00"), TIMESTAMP_TZ_MICROS)),
                // UUID (INT128 -> lowercase hyphenated VARCHAR)
                HashCase("UUID '00000000-0000-0000-0000-000000000000'", UUID, "uuid",
                        javaUuidToTrinoUuid(java.util.UUID.fromString("00000000-0000-0000-0000-000000000000"))),
                HashCase("UUID 'ffffffff-0000-0000-0000-000000000001'", UUID, "uuid",
                        javaUuidToTrinoUuid(java.util.UUID.fromString("ffffffff-0000-0000-0000-000000000001"))),
                HashCase("UUID '550e8400-e29b-41d4-a716-446655440000'", UUID, "uuid",
                        javaUuidToTrinoUuid(java.util.UUID.fromString("550e8400-e29b-41d4-a716-446655440000"))),
                // VARCHAR, BLOB, JSON
                HashCase("''::VARCHAR", VARCHAR, "varchar", Slices.utf8Slice("")),
                HashCase("'café'::VARCHAR", VARCHAR, "varchar", Slices.utf8Slice("café")),
                HashCase("'\\xDE\\xAD\\xBE\\xEF\\x80\\xFF'::BLOB", VARBINARY, "blob",
                        Slices.wrappedBuffer(0xDE.toByte(), 0xAD.toByte(), 0xBE.toByte(), 0xEF.toByte(), 0x80.toByte(), 0xFF.toByte())),
                HashCase("'{\"a\":1}'::JSON", jsonType, "json",
                        DucklakeJsonSupport.nativeValue(jsonType, Slices.utf8Slice("{\"a\":1}"))),
        )

        val arity = 1024
        for (c in cases) {
            val expected = duckdbRows("SELECT (murmur3_32(${c.duckLiteral}) & 2147483647) % $arity").single().toInt()
            val block = singleValueBlock(c.trinoType, c.nativeValue)
            val actual = DucklakePartitionComputer.computeBucket(c.trinoType, block, 0, arity, c.ducklakeType)
            assertThat(actual)
                    .`as`("computeBucket(%s / %s)", c.duckLiteral, c.ducklakeType)
                    .isEqualTo(expected)

            if (c.trinoType.isComparable) {
                val domain = Domain.singleValue(c.trinoType, c.nativeValue)
                assertThat(DucklakeBucketPartitionMatcher.partitionValueMatchesDomain(
                        c.trinoType, expected.toString(), domain, arity, c.ducklakeType))
                        .`as`("matcher matches %s bucket %d", c.duckLiteral, expected)
                        .isTrue()
                assertThat(DucklakeBucketPartitionMatcher.partitionValueMatchesDomain(
                        c.trinoType, ((expected + 1) % arity).toString(), domain, arity, c.ducklakeType))
                        .`as`("matcher excludes non-matching bucket for %s", c.duckLiteral)
                        .isFalse()
            }
        }
    }

    @Test
    fun trinoWritesIntoDuckdbBucketedTablesMatchBucketPathsValuesAndRowsPerType() {
        data class WriteCase(
                val name: String,
                val duckType: String,
                val duckValue: String,
                val trinoValue: String,
                val trinoPredicate: String = "k = $trinoValue",
                val trinoCanReadDuckdbFile: Boolean = true,
        )
        val cases = listOf(
                WriteCase("i8", "TINYINT", "34::TINYINT", "TINYINT '34'"),
                WriteCase("i16", "SMALLINT", "(-42)::SMALLINT", "SMALLINT '-42'"),
                WriteCase("i32", "INTEGER", "12345::INTEGER", "INTEGER '12345'"),
                WriteCase("i64", "BIGINT", "9876543210::BIGINT", "BIGINT '9876543210'"),
                WriteCase("u8", "UTINYINT", "1::UTINYINT", "SMALLINT '1'"),
                WriteCase("u8_hi", "UTINYINT", "255::UTINYINT", "SMALLINT '255'"),
                WriteCase("u16", "USMALLINT", "1::USMALLINT", "INTEGER '1'"),
                WriteCase("u16_hi", "USMALLINT", "65535::USMALLINT", "INTEGER '65535'"),
                // RV-18c/d: Trino Parquet reader cannot yet decode DuckDB-written unsigned INT32/INT64
                // Parquet columns; verify Trino-written rows via DuckDB bucket pruning + catalog metadata.
                WriteCase("u32", "UINTEGER", "3000000000::UINTEGER", "BIGINT '3000000000'", trinoCanReadDuckdbFile = false),
                WriteCase("u64", "UBIGINT", "18446744073709551615::UBIGINT", "DECIMAL '18446744073709551615'", trinoCanReadDuckdbFile = false),
                WriteCase("dec_short", "DECIMAL(10, 2)", "'123.40'::DECIMAL(10, 2)", "DECIMAL '123.40'"),
                WriteCase("dec_long", "DECIMAL(22, 2)", "'123456789012345678.90'::DECIMAL(22, 2)", "DECIMAL '123456789012345678.90'"),
                WriteCase("date", "DATE", "DATE '2017-11-16'", "DATE '2017-11-16'"),
                WriteCase("time", "TIME", "TIME '12:34:56.5'", "TIME '12:34:56.500000'"),
                WriteCase("ts_ms", "TIMESTAMP_MS", "TIMESTAMP_MS '2024-01-01 00:00:00.001'", "TIMESTAMP '2024-01-01 00:00:00.001'"),
                WriteCase("ts_ms_pre", "TIMESTAMP_MS", "TIMESTAMP_MS '1969-12-31 23:59:59.999'", "TIMESTAMP '1969-12-31 23:59:59.999'"),
                WriteCase("ts_us", "TIMESTAMP", "TIMESTAMP '2024-01-15 10:30:00.123456'", "TIMESTAMP '2024-01-15 10:30:00.123456'"),
                WriteCase("ts_ns", "TIMESTAMP_NS", "TIMESTAMP_NS '2024-01-15 10:30:00.123456789'", "TIMESTAMP '2024-01-15 10:30:00.123456789'"),
                WriteCase("ts_ns_pre", "TIMESTAMP_NS", "TIMESTAMP_NS '1969-12-31 23:59:59.999999999'", "TIMESTAMP '1969-12-31 23:59:59.999999999'"),
                WriteCase("tstz", "TIMESTAMPTZ", "TIMESTAMPTZ '2024-01-15 10:30:00.123456+00'",
                        "TIMESTAMP '2024-01-15 05:30:00.123456 America/New_York'"),
                WriteCase("uuid", "UUID", "UUID 'ffffffff-0000-0000-0000-000000000001'", "UUID 'ffffffff-0000-0000-0000-000000000001'"),
                WriteCase("varchar", "VARCHAR", "'café'", "'café'"),
                WriteCase("blob", "BLOB", "'\\xDE\\xAD\\xBE\\xEF'::BLOB", "X'DEADBEEF'"),
                WriteCase("json", "JSON", "'{\"a\":1}'::JSON", "JSON '{\"a\":1}'", trinoPredicate = "json_format(k) = '{\"a\":1}'"),
        )

        for (c in cases) {
            val tableName = "bucket_wr_${c.name}"
            val full = "test_schema.$tableName"
            try {
                duckdb(
                        "CREATE TABLE ducklake_db.$full (k ${c.duckType}, src VARCHAR)",
                        "CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => '$tableName')",
                        "ALTER TABLE ducklake_db.$full SET PARTITIONED BY (bucket(8, k))",
                        "INSERT INTO ducklake_db.$full VALUES (${c.duckValue}, 'duck'), (NULL, 'duck_null')")

                val duckFiles = catalogFilePartitionRows(tableName)
                assertThat(duckFiles).`as`("DuckDB wrote 2 files (non-null + null) for %s", c.name).hasSize(2)
                val duckNonNull = duckFiles.single { it.values[0] != null }
                val expectedBucket = requireNotNull(duckNonNull.values[0])

                computeActual("INSERT INTO $full VALUES (${c.trinoValue}, 'trino'), (NULL, 'trino_null')")

                val allFiles = catalogFilePartitionRows(tableName)
                assertThat(allFiles).`as`("total files for %s", c.name).hasSize(4)
                val nonNullFiles = allFiles.filter { it.values[0] != null }
                val nullFiles = allFiles.filter { it.values[0] == null }
                assertThat(nonNullFiles).hasSize(2).allSatisfy { file ->
                    assertThat(file.values[0]).`as`("partition_value for %s", c.name).isEqualTo(expectedBucket)
                    assertThat(file.path).`as`("bucket path for %s", c.name).contains("bucket=$expectedBucket/")
                }
                assertThat(nullFiles).hasSize(2).allSatisfy { file ->
                    assertThat(file.path).`as`("null bucket path for %s", c.name)
                            .contains("bucket=${DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION}/")
                }

                // DuckDB bucket pruning must find BOTH DuckDB and Trino rows.
                assertThat(duckdbRows("SELECT src FROM ducklake_db.$full WHERE k = ${c.duckValue} ORDER BY src"))
                        .`as`("DuckDB bucket-pruned equality for %s", c.name)
                        .containsExactly("duck", "trino")
                assertThat(duckdbRows("SELECT src FROM ducklake_db.$full WHERE k IS NULL ORDER BY src"))
                        .`as`("DuckDB IS NULL for %s", c.name)
                        .containsExactly("duck_null", "trino_null")

                if (c.trinoCanReadDuckdbFile) {
                    assertThat(computeActual("SELECT src FROM $full WHERE ${c.trinoPredicate} ORDER BY src")
                            .materializedRows.map { it.getField(0) as String })
                            .`as`("Trino equality for %s", c.name)
                            .containsExactly("duck", "trino")
                    assertThat(computeActual("SELECT src FROM $full WHERE k IS NULL ORDER BY src")
                            .materializedRows.map { it.getField(0) as String })
                            .`as`("Trino IS NULL for %s", c.name)
                            .containsExactly("duck_null", "trino_null")
                }
            }
            finally {
                tryDropTable(full)
            }
        }
    }

    @Test
    fun duckdbTimestampSBucketTableMatchesComputedHashAndReadsSafely() {
        val tableName = "bucket_ts_s_mixed"
        val full = "test_schema.$tableName"
        try {
            duckdb(
                    "CREATE TABLE ducklake_db.$full (k TIMESTAMP_S, src VARCHAR)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => '$tableName')",
                    "ALTER TABLE ducklake_db.$full SET PARTITIONED BY (k, bucket(8, k))",
                    "INSERT INTO ducklake_db.$full VALUES (TIMESTAMP_S '1969-12-31 23:59:59', 'pre')",
                    "INSERT INTO ducklake_db.$full VALUES (TIMESTAMP_S '2024-01-15 10:30:01', 'post')",
                    "INSERT INTO ducklake_db.$full VALUES (NULL, 'null_row')")

            val files = catalogFilePartitionRows(tableName)
            assertThat(files).hasSize(3)
            for ((label, micros) in listOf(
                    "1969-12-31 23:59:59" to -1_000_000L,
                    "2024-01-15 10:30:01" to epochMicros(2024, 1, 15, 10, 30, 1, 0))) {
                val file = files.single { it.values[0] == label }
                val duckBucket = requireNotNull(file.values[1]).toInt()
                val block = singleValueBlock(TIMESTAMP_SECONDS, micros)
                assertThat(DucklakePartitionComputer.computeBucket(TIMESTAMP_SECONDS, block, 0, 8, "timestamp_s"))
                        .`as`("timestamp_s bucket for %s", label)
                        .isEqualTo(duckBucket)
                assertThat(file.path).contains("bucket=$duckBucket/")
                assertThat(DucklakeBucketPartitionMatcher.partitionValueMatchesDomain(
                        TIMESTAMP_SECONDS, duckBucket.toString(), Domain.singleValue(TIMESTAMP_SECONDS, micros), 8, "timestamp_s"))
                        .isTrue()
            }

            // Trino reads and safely identity-prunes DuckDB-written TIMESTAMP_S mixed (k, bucket(8, k)).
            assertScan("SELECT count(*) FROM $full WHERE k = TIMESTAMP '2024-01-15 10:30:01'", rows = 1, splits = 1)
            assertThat(computeActual("SELECT src FROM $full WHERE k = TIMESTAMP '1969-12-31 23:59:59'").onlyColumnAsSet)
                    .containsExactly("pre")
            assertThat(computeActual("SELECT src FROM $full WHERE k IS NULL").onlyColumnAsSet)
                    .containsExactly("null_row")

            // Known limit: trino-parquet has no value writer for TIMESTAMP(0), so Trino writes refuse loudly.
            assertThatThrownBy { computeActual("INSERT INTO $full VALUES (TIMESTAMP '2024-01-15 10:30:01', 'trino')") }
                    .hasMessageContaining("trino-parquet has no value writer for timestamp(0)")
        }
        finally {
            tryDropTable(full)
        }
    }

    private data class MixedCase(
            val name: String,
            val duckType: String,
            val duckTarget: String,
            val trinoTarget: String,
            val duckOther: String,
            val trinoOther: String,
            val trinoCanReadDuckdbFile: Boolean = true,
    )

    @Test
    fun trinoWritesIntoDuckdbMixedIdentityAndBucketTablesKeepPruningSafe() {
        val cases = listOf(
                MixedCase("u8", "UTINYINT", "1::UTINYINT", "SMALLINT '1'", "200::UTINYINT", "SMALLINT '200'"),
                MixedCase("u16", "USMALLINT", "1::USMALLINT", "INTEGER '1'", "50000::USMALLINT", "INTEGER '50000'"),
                MixedCase("u32", "UINTEGER", "3000000000::UINTEGER", "BIGINT '3000000000'",
                        "4000000000::UINTEGER", "BIGINT '4000000000'", trinoCanReadDuckdbFile = false),
                MixedCase("u64", "UBIGINT", "18446744073709551615::UBIGINT", "DECIMAL '18446744073709551615'",
                        "42::UBIGINT", "DECIMAL '42'", trinoCanReadDuckdbFile = false),
                MixedCase("ts_ms", "TIMESTAMP_MS",
                        "TIMESTAMP_MS '2024-01-01 00:00:00.001'", "TIMESTAMP '2024-01-01 00:00:00.001'",
                        "TIMESTAMP_MS '1969-12-31 23:59:59.999'", "TIMESTAMP '1969-12-31 23:59:59.999'"),
                MixedCase("ts_ns", "TIMESTAMP_NS",
                        "TIMESTAMP_NS '2024-01-15 10:30:00.123456789'", "TIMESTAMP '2024-01-15 10:30:00.123456789'",
                        "TIMESTAMP_NS '1969-12-31 23:59:59.999999999'", "TIMESTAMP '1969-12-31 23:59:59.999999999'"),
        )

        for ((orderName, spec, identityFirst) in listOf(
                Triple("id_first", "k, bucket(8, k)", true),
                Triple("bucket_first", "bucket(8, k), k", false))) {
            for (c in cases) {
                verifyMixedIdentityAndBucketTable(orderName, spec, identityFirst, c)
            }
        }
    }

    private fun verifyMixedIdentityAndBucketTable(
            orderName: String,
            spec: String,
            identityFirst: Boolean,
            c: MixedCase) {
        val tableName = "mixed_${orderName}_${c.name}"
        val full = "test_schema.$tableName"
        try {
            duckdb(
                    "CREATE TABLE ducklake_db.$full (k ${c.duckType}, src VARCHAR)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => '$tableName')",
                    "ALTER TABLE ducklake_db.$full SET PARTITIONED BY ($spec)",
                    "INSERT INTO ducklake_db.$full VALUES (${c.duckTarget}, 'duck_t')",
                    "INSERT INTO ducklake_db.$full VALUES (${c.duckOther}, 'duck_o')",
                    "INSERT INTO ducklake_db.$full VALUES (NULL, 'duck_n')")

            val duckPartitions = catalogFilePartitionRows(tableName).map { it.values }.toSet()
            assertThat(duckPartitions).hasSize(3)

            computeActual("INSERT INTO $full VALUES (${c.trinoTarget}, 'trino_t')")
            computeActual("INSERT INTO $full VALUES (${c.trinoOther}, 'trino_o')")
            computeActual("INSERT INTO $full VALUES (NULL, 'trino_n')")

            val allFiles = catalogFilePartitionRows(tableName)
            assertThat(allFiles).hasSize(6)
            val trinoFiles = allFiles.drop(3)
            // Every Trino-written file must match one of DuckDB's exact (key0, key1) pairs and Hive bucket= path.
            assertThat(trinoFiles.map { it.values }.toSet())
                    .`as`("partition values of Trino files match DuckDB for %s (%s)", c.name, orderName)
                    .isEqualTo(duckPartitions)
            val bucketKeyIndex = if (identityFirst) 1 else 0
            for (file in allFiles) {
                val expectedSegment = file.values[bucketKeyIndex]?.let { "bucket=$it/" }
                        ?: "bucket=${DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION}/"
                assertThat(file.path).contains(expectedSegment)
            }

            // DuckDB queries (using DuckDB's own identity+bucket pruning) must return BOTH engines' rows.
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$full WHERE k = ${c.duckTarget} ORDER BY src"))
                    .`as`("DuckDB target query %s (%s)", c.name, orderName)
                    .containsExactly("duck_t", "trino_t")
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$full WHERE k = ${c.duckOther} ORDER BY src"))
                    .`as`("DuckDB other query %s (%s)", c.name, orderName)
                    .containsExactly("duck_o", "trino_o")
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$full WHERE k IS NULL ORDER BY src"))
                    .`as`("DuckDB null query %s (%s)", c.name, orderName)
                    .containsExactly("duck_n", "trino_n")

            if (!c.trinoCanReadDuckdbFile) {
                return
            }
            if (identityFirst) {
                // Identity-first prunes non-matching partitions to exactly the 2 matching files.
                assertScan("SELECT count(*) FROM $full WHERE k = ${c.trinoTarget}", rows = 2, splits = 2)
                assertScan("SELECT count(*) FROM $full WHERE k IS NULL", rows = 2, splits = 2)
            }
            assertThat(computeActual("SELECT src FROM $full WHERE k = ${c.trinoTarget} ORDER BY src")
                    .materializedRows.map { it.getField(0) as String })
                    .`as`("Trino target query %s (%s)", c.name, orderName)
                    .containsExactly("duck_t", "trino_t")
            assertThat(computeActual("SELECT src FROM $full WHERE k = ${c.trinoOther} ORDER BY src")
                    .materializedRows.map { it.getField(0) as String })
                    .`as`("Trino other query %s (%s)", c.name, orderName)
                    .containsExactly("duck_o", "trino_o")
            assertThat(computeActual("SELECT src FROM $full WHERE k IS NULL ORDER BY src")
                    .materializedRows.map { it.getField(0) as String })
                    .`as`("Trino null query %s (%s)", c.name, orderName)
                    .containsExactly("duck_n", "trino_n")
        }
        finally {
            tryDropTable(full)
        }
    }

    @Test
    fun trinoUpdateAndMergeIntoDuckdbBucketedTablesPlaceRowsInSameBucket() {
        val u8Table = "test_schema.bucket_merge_u8"
        val tsTable = "test_schema.bucket_merge_tsms"
        try {
            duckdb(
                    "CREATE TABLE ducklake_db.$u8Table (id INTEGER, k UTINYINT, label VARCHAR)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => 'bucket_merge_u8')",
                    "ALTER TABLE ducklake_db.$u8Table SET PARTITIONED BY (bucket(8, k))",
                    "INSERT INTO ducklake_db.$u8Table VALUES (1, 1::UTINYINT, 'orig'), (2, 200::UTINYINT, 'keep')")
            val expectedU8Bucket = duckdbRows("SELECT (murmur3_32(1::UTINYINT) & 2147483647) % 8").single()

            computeActual("UPDATE $u8Table SET label = 'updated' WHERE id = 1")
            computeActual("MERGE INTO $u8Table t USING (VALUES (3, SMALLINT '1', 'merged')) s(id, k, label) " +
                    "ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, k, label) VALUES (s.id, s.k, s.label)")

            assertThat(duckdbRows("SELECT id, label FROM ducklake_db.$u8Table WHERE k = 1::UTINYINT ORDER BY id"))
                    .containsExactly("1|updated", "3|merged")
            val u8Buckets = catalogFilePartitionRows("bucket_merge_u8")
                    .filter { it.values[0] == expectedU8Bucket }
            assertThat(u8Buckets).hasSizeGreaterThanOrEqualTo(2)
                    .allSatisfy { assertThat(it.path).contains("bucket=$expectedU8Bucket/") }

            duckdb(
                    "CREATE TABLE ducklake_db.$tsTable (id INTEGER, ts TIMESTAMP_MS, label VARCHAR)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => 'bucket_merge_tsms')",
                    "ALTER TABLE ducklake_db.$tsTable SET PARTITIONED BY (bucket(8, ts))",
                    "INSERT INTO ducklake_db.$tsTable VALUES (1, TIMESTAMP_MS '2024-01-01 00:00:00.001', 'orig')")
            val expectedTsBucket = duckdbRows(
                    "SELECT (murmur3_32(TIMESTAMP_MS '2024-01-01 00:00:00.001') & 2147483647) % 8").single()

            computeActual("UPDATE $tsTable SET label = 'updated' WHERE id = 1")
            assertThat(duckdbRows(
                    "SELECT id, label FROM ducklake_db.$tsTable WHERE ts = TIMESTAMP_MS '2024-01-01 00:00:00.001'"))
                    .containsExactly("1|updated")
            assertThat(catalogFilePartitionRows("bucket_merge_tsms"))
                    .allSatisfy {
                        assertThat(it.values[0]).isEqualTo(expectedTsBucket)
                        assertThat(it.path).contains("bucket=$expectedTsBucket/")
                    }
        }
        finally {
            tryDropTable(u8Table)
            tryDropTable(tsTable)
        }
    }

    @Test
    fun trinoWriteIntoDuckdbUint128BucketTableCanonicalizesLeadingZerosAndRejectsInvalid() {
        val tableName = "bucket_wr_u128"
        val full = "test_schema.$tableName"
        // 2^127 (39 digits, exact in DuckDB's DOUBLE Parquet encoding for UHUGEINT, unlike 2^128-1 which rounds to 2^128).
        val pow127 = "170141183460469231731687303715884105728"
        try {
            duckdb(
                    "CREATE TABLE ducklake_db.$full (k UHUGEINT, src VARCHAR)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => '$tableName')",
                    "ALTER TABLE ducklake_db.$full SET PARTITIONED BY (bucket(8, k))",
                    "INSERT INTO ducklake_db.$full VALUES (1::UHUGEINT, 'duck_1')",
                    "INSERT INTO ducklake_db.$full VALUES (0::UHUGEINT, 'duck_0')",
                    "INSERT INTO ducklake_db.$full VALUES ($pow127::UHUGEINT, 'duck_pow127')",
                    "INSERT INTO ducklake_db.$full VALUES (NULL, 'duck_null')")

            val duckBucketOne = duckdbRows("SELECT (murmur3_32(1::UHUGEINT) & 2147483647) % 8").single()
            assertThat(duckBucketOne).isEqualTo("3")
            val verbatimVarcharBucket = DucklakePartitionComputer.computeBucket(
                    VARCHAR, singleValueBlock(VARCHAR, Slices.utf8Slice("001")), 0, 8)
            assertThat(verbatimVarcharBucket.toString()).isEqualTo("0").isNotEqualTo(duckBucketOne)

            val duckByBucket = catalogFilePartitionRows(tableName).map { it.values[0] }.toSet()
            assertThat(duckByBucket).contains(duckBucketOne, null)

            // Leading-zero text must canonicalize to UHUGEINT buckets (e.g. '001' -> bucket=3, not bucket=0).
            computeActual("INSERT INTO $full VALUES ('001', 'trino_001')")
            computeActual("INSERT INTO $full VALUES ('000', 'trino_000')")
            computeActual("INSERT INTO $full VALUES ('00$pow127', 'trino_pow127')")
            computeActual("INSERT INTO $full VALUES (NULL, 'trino_null')")

            val allFiles = catalogFilePartitionRows(tableName)
            assertThat(allFiles).hasSize(8)
            val trinoFiles = allFiles.drop(4)
            assertThat(trinoFiles[0].values[0]).isEqualTo(duckBucketOne)
            assertThat(trinoFiles[0].path).contains("bucket=$duckBucketOne/")
            assertThat(trinoFiles.map { it.values[0] }.toSet()).isEqualTo(duckByBucket)
            assertThat(trinoFiles[3].path).contains("bucket=${DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION}/")

            // DuckDB bucket-pruned queries must find both DuckDB and Trino rows (including '001' -> 1::UHUGEINT).
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$full WHERE k = 1::UHUGEINT ORDER BY src"))
                    .containsExactly("duck_1", "trino_001")
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$full WHERE k = 0::UHUGEINT ORDER BY src"))
                    .containsExactly("duck_0", "trino_000")
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$full WHERE k = $pow127::UHUGEINT ORDER BY src"))
                    .containsExactly("duck_pow127", "trino_pow127")
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$full WHERE k IS NULL ORDER BY src"))
                    .containsExactly("duck_null", "trino_null")

            // Out-of-range and non-canonical-digit uint128 inputs fail loudly without writing files.
            for (bad in listOf("-1", "340282366920938463463374607431768211456", "+1", " 001 ", "abc", "")) {
                assertThatThrownBy { computeActual("INSERT INTO $full VALUES ('$bad', 'bad')") }
                        .`as`("reject invalid uint128 literal '%s'", bad)
                        .hasMessageContaining("out of range for DuckLake uint128")
            }
            assertThat(catalogFilePartitionRows(tableName)).hasSize(8)
        }
        finally {
            tryDropTable(full)
        }
    }

    @Test
    fun trinoUint128SameBucketCollisionOmitsUnsafeLexicographicStatsAndPreservesSafeControls() {
        val u128Name = "bucket_u128_stats_collision"
        val u128Full = "test_schema.$u128Name"
        val varcharName = "bucket_varchar_stats_control"
        val varcharFull = "test_schema.$varcharName"
        val u8Name = "bucket_u8_stats_control"
        val u8Full = "test_schema.$u8Name"
        try {
            // 1) Same-file uint128 bucket collision: '001', '019', '1' all canonicalize into bucket 3.
            // Lexicographic VARCHAR min/max ('001'..'1') cast to UHUGEINT would become [1, 1] and
            // make DuckDB prune WHERE k = 19::UHUGEINT.
            assertThat(duckdbRows("SELECT (murmur3_32(1::UHUGEINT) & 2147483647) % 8")).containsExactly("3")
            assertThat(duckdbRows("SELECT (murmur3_32(19::UHUGEINT) & 2147483647) % 8")).containsExactly("3")
            val otherBucketVal = (2..50).first { v ->
                duckdbRows("SELECT (murmur3_32($v::UHUGEINT) & 2147483647) % 8").single() != "3"
            }

            duckdb(
                    "CREATE TABLE ducklake_db.$u128Full (k UHUGEINT, src VARCHAR)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => '$u128Name')",
                    "ALTER TABLE ducklake_db.$u128Full SET PARTITIONED BY (bucket(8, k))")

            computeActual("INSERT INTO $u128Full VALUES ('001', 't_001'), ('019', 't_019'), ('1', 't_1')")
            computeActual("INSERT INTO $u128Full VALUES ('$otherBucketVal', 't_other'), (NULL, 't_null')")

            val u128Files = catalogFilePartitionRows(u128Name)
            val bucket3File = u128Files.single { it.values[0] == "3" }
            assertThat(bucket3File.path).contains("bucket=3/")

            // DuckDB bucket+stats-pruned query must NOT drop 19, while still pruning disjoint bucket files.
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$u128Full WHERE k = 19::UHUGEINT"))
                    .containsExactly("t_019")
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$u128Full WHERE k = 1::UHUGEINT ORDER BY src"))
                    .containsExactly("t_001", "t_1")
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$u128Full WHERE k = $otherBucketVal::UHUGEINT"))
                    .containsExactly("t_other")
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$u128Full WHERE k IS NULL"))
                    .containsExactly("t_null")
            val u128Plan = duckdbRows("EXPLAIN ANALYZE SELECT src FROM ducklake_db.$u128Full WHERE k = 19::UHUGEINT")
                    .joinToString("\n")
            assertThat(u128Plan).`as`("DuckDB still prunes non-bucket-3 files").contains("Total Files Read: 1")

            val bucket3Stats = catalogColumnStats(u128Name, "k").getValue(bucket3File.fileId)
            assertThat(bucket3Stats.columnSizeBytes).isGreaterThan(0L)
            assertThat(bucket3Stats.valueCount).isEqualTo(3L)
            assertThat(bucket3Stats.nullCount).isEqualTo(0L)
            assertThat(bucket3Stats.minValue).`as`("uint128 must omit lexicographic min_value").isNull()
            assertThat(bucket3Stats.maxValue).`as`("uint128 must omit lexicographic max_value").isNull()

            // 2) Safe control: plain VARCHAR keeps exact lexicographic bounds and disjoint stats pruning.
            duckdb(
                    "CREATE TABLE ducklake_db.$varcharFull (k VARCHAR, src VARCHAR)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => '$varcharName')",
                    "ALTER TABLE ducklake_db.$varcharFull SET PARTITIONED BY (bucket(2, k))")
            val b0Strings = (1..30).map { "a_%02d".format(it) }.filter { s ->
                duckdbRows("SELECT (murmur3_32('$s'::VARCHAR) & 2147483647) % 2").single() == "0"
            }
            val lowStr = b0Strings.first()
            val highStr = (1..30).map { "z_%02d".format(it) }.first { s ->
                duckdbRows("SELECT (murmur3_32('$s'::VARCHAR) & 2147483647) % 2").single() == "0"
            }
            computeActual("INSERT INTO $varcharFull VALUES ('$lowStr', 'v_low')")
            computeActual("INSERT INTO $varcharFull VALUES ('$highStr', 'v_high')")

            val varcharStats = catalogColumnStats(varcharName, "k").values.map { it.minValue to it.maxValue }
            assertThat(varcharStats).containsExactlyInAnyOrder(lowStr to lowStr, highStr to highStr)
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$varcharFull WHERE k = '$lowStr'"))
                    .containsExactly("v_low")
            val varcharPlan = duckdbRows("EXPLAIN ANALYZE SELECT src FROM ducklake_db.$varcharFull WHERE k = '$lowStr'")
                    .joinToString("\n")
            assertThat(varcharPlan).`as`("plain VARCHAR retains same-bucket disjoint stats pruning")
                    .contains("Total Files Read: 1")
            assertScan("SELECT count(*) FROM $varcharFull WHERE k = '$lowStr'", rows = 1, splits = 1)

            // 3) Safe control: Trino-written UTINYINT writes signed INT32 Parquet stats in 0..255,
            // so numeric bounds remain exact and prune disjoint same-bucket files.
            val highU8InBucket3 = (100..255).first { v ->
                duckdbRows("SELECT (murmur3_32($v::UTINYINT) & 2147483647) % 8").single() == "3"
            }
            duckdb(
                    "CREATE TABLE ducklake_db.$u8Full (k UTINYINT, src VARCHAR)",
                    "CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => '$u8Name')",
                    "ALTER TABLE ducklake_db.$u8Full SET PARTITIONED BY (bucket(8, k))")
            computeActual("INSERT INTO $u8Full VALUES (SMALLINT '1', 'u8_1'), (SMALLINT '19', 'u8_19')")
            computeActual("INSERT INTO $u8Full VALUES (SMALLINT '$highU8InBucket3', 'u8_high')")

            val u8Stats = catalogColumnStats(u8Name, "k").values.map { it.minValue to it.maxValue }
            assertThat(u8Stats).containsExactlyInAnyOrder(
                    "1" to "19",
                    highU8InBucket3.toString() to highU8InBucket3.toString())
            assertThat(duckdbRows("SELECT src FROM ducklake_db.$u8Full WHERE k = 19::UTINYINT"))
                    .containsExactly("u8_19")
            val u8Plan = duckdbRows("EXPLAIN ANALYZE SELECT src FROM ducklake_db.$u8Full WHERE k = 19::UTINYINT")
                    .joinToString("\n")
            assertThat(u8Plan).`as`("UTINYINT retains same-bucket disjoint numeric stats pruning")
                    .contains("Total Files Read: 1")
        }
        finally {
            tryDropTable(u128Full)
            tryDropTable(varcharFull)
            tryDropTable(u8Full)
        }
    }

    private data class StoredColumnStats(
            val columnSizeBytes: Long,
            val valueCount: Long?,
            val nullCount: Long?,
            val minValue: String?,
            val maxValue: String?,
    )

    private fun catalogColumnStats(tableName: String, columnName: String): Map<Long, StoredColumnStats> {
        val isolated = getIsolatedCatalog()
        return DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery(
                        "SELECT s.data_file_id, s.column_size_bytes, s.value_count, s.null_count, s.min_value, s.max_value " +
                                "FROM ducklake_file_column_stats s " +
                                "JOIN ducklake_data_file f ON f.data_file_id = s.data_file_id AND f.end_snapshot IS NULL " +
                                "JOIN ducklake_column c ON c.column_id = s.column_id AND c.table_id = s.table_id AND c.end_snapshot IS NULL " +
                                "JOIN ducklake_table t ON t.table_id = s.table_id AND t.end_snapshot IS NULL " +
                                "WHERE t.table_name = '$tableName' AND c.column_name = '$columnName' " +
                                "ORDER BY s.data_file_id").use { rs ->
                    buildMap {
                        while (rs.next()) {
                            put(
                                    rs.getLong(1),
                                    StoredColumnStats(
                                            rs.getLong(2),
                                            rs.getObject(3)?.let { (it as Number).toLong() },
                                            rs.getObject(4)?.let { (it as Number).toLong() },
                                            rs.getString(5),
                                            rs.getString(6)))
                        }
                    }
                }
            }
        }
    }

    private data class FilePartitionRow(val fileId: Long, val path: String, val values: Map<Int, String?>)

    private fun epochMicros(year: Int, month: Int, day: Int, hour: Int, minute: Int, second: Int, micro: Int): Long =
        LocalDateTime.of(year, month, day, hour, minute, second).toEpochSecond(ZoneOffset.UTC) * 1_000_000L + micro.toLong()

    private fun singleValueBlock(type: Type, value: Any): io.trino.spi.block.Block {
        val builder = type.createBlockBuilder(null, 1)
        when (value) {
            is Long -> type.writeLong(builder, value)
            is Int -> type.writeLong(builder, value.toLong())
            is io.airlift.slice.Slice -> type.writeSlice(builder, value)
            is Boolean -> type.writeBoolean(builder, value)
            else -> type.writeObject(builder, value)
        }
        return builder.build()
    }

    private fun duckdb(vararg sql: String) {
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { stmt -> sql.forEach { stmt.execute(it) } }
        }
    }

    private fun duckdbRows(sql: String): List<String> =
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery(sql).use { rs ->
                    val cols = rs.metaData.columnCount
                    buildList {
                        while (rs.next()) {
                            add((1..cols).joinToString("|") { rs.getString(it) ?: "null" })
                        }
                    }
                }
            }
        }

    private fun catalogFilePartitionRows(tableName: String): List<FilePartitionRow> {
        val isolated = getIsolatedCatalog()
        return DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery(
                        "SELECT f.data_file_id, f.path, v.partition_key_index, v.partition_value " +
                                "FROM ducklake_data_file f " +
                                "JOIN ducklake_file_partition_value v ON v.data_file_id = f.data_file_id " +
                                "JOIN ducklake_table t ON t.table_id = f.table_id AND t.end_snapshot IS NULL " +
                                "WHERE t.table_name = '$tableName' AND f.end_snapshot IS NULL " +
                                "ORDER BY f.data_file_id, v.partition_key_index").use { rs ->
                    val byFile = linkedMapOf<Long, Pair<String, MutableMap<Int, String?>>>()
                    while (rs.next()) {
                        val fileId = rs.getLong(1)
                        val path = rs.getString(2)
                        val keyIdx = rs.getInt(3)
                        val value = rs.getString(4)
                        byFile.computeIfAbsent(fileId) { path to linkedMapOf() }.second[keyIdx] = value
                    }
                    byFile.map { (id, pair) -> FilePartitionRow(id, pair.first, pair.second) }
                }
            }
        }
    }
}
