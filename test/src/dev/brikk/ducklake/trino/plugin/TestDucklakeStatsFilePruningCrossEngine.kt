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
class TestDucklakeStatsFilePruningCrossEngine : AbstractDucklakeStatsFilePruningTest() {
    override fun isolatedCatalogName(): String = "stats-file-pruning-cross-engine"

    @Test
    fun duckdbMixedIdentityAndBucketPartitionDoesNotDropMatchingUtinyintRow() {
        // DuckLake hashes UTINYINT via its VARCHAR cast (bucket(8, 1::UTINYINT) == 3), whereas
        // Trino's widened SMALLINT bucket hash hashes int64(1) (bucket 4). In a mixed
        // (x, bucket(8, x)) spec, identity pruning is safe and must stay active, while the bucket
        // transform must never exclude a matching file.
        val table = "test_schema.duck_utinyint_mixed_bucket"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (x UTINYINT, label VARCHAR)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => 'duck_utinyint_mixed_bucket')")
                    statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (x, bucket(8, x))")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (1, 'one')")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (2, 'two')")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (10, 'ten')")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (NULL, 'null_row')")
                }
            }
            assertFileCount(table, 4)

            // Confirm the fixture hits DuckLake bucket 3 (UTINYINT VARCHAR cast) vs signed int16
            // bucket 4, and that carrying the DuckLake "uint8" type matches DuckDB bucket 3.
            assertThat(partitionValuesByKeyIndex("duck_utinyint_mixed_bucket"))
                    .contains(mapOf(0 to "1", 1 to "3"))
            val oneBlock = SMALLINT.createBlockBuilder(null, 1).also { SMALLINT.writeLong(it, 1L) }.build()
            assertThat(DucklakePartitionComputer.computeBucket(SMALLINT, oneBlock, 0, 8)).isEqualTo(4)
            assertThat(DucklakePartitionComputer.computeBucket(SMALLINT, oneBlock, 0, 8, "uint8")).isEqualTo(3)

            assertScan("SELECT count(*) FROM $table WHERE x = SMALLINT '1'", rows = 1, splits = 1)
            assertThat(computeActual("SELECT label FROM $table WHERE x = SMALLINT '1'").onlyColumnAsSet)
                    .containsExactly("one")
            assertScan("SELECT count(*) FROM $table WHERE x = SMALLINT '2'", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $table WHERE x = SMALLINT '99'", rows = 0, splits = 0)
            assertScan("SELECT count(*) FROM $table WHERE x IS NULL", rows = 1, splits = 1)
            assertScan("SELECT count(*) FROM $table WHERE x IS NULL OR x = SMALLINT '1'", rows = 2, splits = 2)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun duckdbMixedBucketBeforeIdentityDoesNotPruneAndPreservesResiduals() {
        val table = "test_schema.duck_utinyint_bucket_first"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (x UTINYINT, label VARCHAR)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => 'duck_utinyint_bucket_first')")
                    // Pre-partition file has no partition values; residual filtering must still
                    // drop non-matching rows from it.
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (1, 'pre_one'), (2, 'pre_two')")
                    statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (bucket(8, x), x)")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (1, 'part_one')")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES (2, 'part_two')")
                }
            }
            assertFileCount(table, 3)

            // First-field admission does not admit bucket-first specs to partition pruning (and
            // UTINYINT skips catalog-stats pruning), so all 3 splits are scanned while residuals
            // still return the exact matching rows.
            assertScan("SELECT count(*) FROM $table WHERE x = SMALLINT '1'", rows = 2, splits = 3)
            assertThat(computeActual("SELECT label FROM $table WHERE x = SMALLINT '1'").onlyColumnAsSet)
                    .containsExactlyInAnyOrder("pre_one", "part_one")
            assertScan("SELECT count(*) FROM $table WHERE x = SMALLINT '2'", rows = 2, splits = 3)
            assertThat(computeActual("SELECT label FROM $table WHERE x = SMALLINT '2'").onlyColumnAsSet)
                    .containsExactlyInAnyOrder("pre_two", "part_two")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun duckdbMixedTemporalAndBucketDoesNotDropTimestampMsRow() {
        // DuckLake hashes TIMESTAMP_MS as its int64 epoch milliseconds; Trino hashes microseconds.
        // In a mixed (year(ts), bucket(8, ts)) spec, year pruning stays active while the bucket
        // mismatch must not drop the matching file.
        val table = "test_schema.duck_tsms_mixed_bucket"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$table (ts TIMESTAMP_MS, label VARCHAR)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => 'duck_tsms_mixed_bucket')")
                    statement.execute("ALTER TABLE ducklake_db.$table SET PARTITIONED BY (year(ts), bucket(8, ts))")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(TIMESTAMP_MS '2023-06-01 00:00:00.001', 'old')")
                    statement.execute("INSERT INTO ducklake_db.$table VALUES " +
                            "(TIMESTAMP_MS '2024-01-01 00:00:00.001', 'target')")
                }
            }
            assertFileCount(table, 2)

            // Confirm the fixture value distinguishes ms vs us hashing, and that TIMESTAMP_MILLIS
            // matches DuckLake's millisecond-based bucket.
            val targetMicros = LocalDateTime.of(2024, 1, 1, 0, 0, 0, 1_000_000).toEpochSecond(ZoneOffset.UTC) * 1_000_000L + 1_000L
            val tsBlock = TIMESTAMP_MILLIS.createBlockBuilder(null, 1).also { TIMESTAMP_MILLIS.writeLong(it, targetMicros) }.build()
            val usBlock = io.trino.spi.type.TimestampType.TIMESTAMP_MICROS.createBlockBuilder(null, 1)
                    .also { io.trino.spi.type.TimestampType.TIMESTAMP_MICROS.writeLong(it, targetMicros) }.build()
            val trinoMsBucket = DucklakePartitionComputer.computeBucket(TIMESTAMP_MILLIS, tsBlock, 0, 8)
            val trinoUsBucket = DucklakePartitionComputer.computeBucket(
                    io.trino.spi.type.TimestampType.TIMESTAMP_MICROS, usBlock, 0, 8)
            val duckBucket2024 = requireNotNull(
                    partitionValuesByKeyIndex("duck_tsms_mixed_bucket").single { it[0] == "2024" }[1]).toInt()
            assertThat(duckBucket2024).`as`("DuckLake ms hash differs from us hash").isNotEqualTo(trinoUsBucket)
            assertThat(trinoMsBucket).`as`("Trino TIMESTAMP(3) matches DuckLake ms bucket").isEqualTo(duckBucket2024)

            assertScan("SELECT count(*) FROM $table WHERE ts = TIMESTAMP '2024-01-01 00:00:00.001'",
                    rows = 1, splits = 1)
            assertThat(computeActual("SELECT label FROM $table WHERE ts = TIMESTAMP '2024-01-01 00:00:00.001'")
                    .onlyColumnAsSet)
                    .containsExactly("target")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun duckdbBucketOnlyPartitionIsNotExpandedForPruning() {
        // Bucket-only specs must keep all files whose stats do not exclude the predicate:
        // 1) UTINYINT skips catalog-stats pruning, so both bucket files remain scanned.
        val uintTable = "test_schema.duck_utinyint_bucket_only"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$uintTable (x UTINYINT, label VARCHAR)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => 'duck_utinyint_bucket_only')")
                    statement.execute("ALTER TABLE ducklake_db.$uintTable SET PARTITIONED BY (bucket(8, x))")
                    statement.execute("INSERT INTO ducklake_db.$uintTable VALUES (1, 'one')")
                    statement.execute("INSERT INTO ducklake_db.$uintTable VALUES (2, 'two')")
                }
            }
            assertFileCount(uintTable, 2)

            assertScan("SELECT count(*) FROM $uintTable WHERE x = SMALLINT '1'", rows = 1, splits = 2)
        }
        finally {
            tryDropTable(uintTable)
        }

        // 2) Signed BIGINT with overlapping min/max ranges across two bucket(2) files: catalog
        // stats keep both files, so bucket-only pruning must also leave both splits scanned.
        val bucketOf = { v: Long ->
            val b = BIGINT.createBlockBuilder(null, 1).also { BIGINT.writeLong(it, v) }.build()
            DucklakePartitionComputer.computeBucket(BIGINT, b, 0, 2)
        }
        val b0Low = (1L..50L).first { bucketOf(it) == 0 }
        val b1Mid = ((b0Low + 1)..50L).first { bucketOf(it) == 1 }
        val b0High = ((b1Mid + 1)..50L).first { bucketOf(it) == 0 }

        val bigintTable = "test_schema.duck_bigint_bucket_only"
        try {
            createDuckdbConnection().use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("CREATE TABLE ducklake_db.$bigintTable (id BIGINT)")
                    statement.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, " +
                            "schema => 'test_schema', table_name => 'duck_bigint_bucket_only')")
                    statement.execute("ALTER TABLE ducklake_db.$bigintTable SET PARTITIONED BY (bucket(2, id))")
                    statement.execute("INSERT INTO ducklake_db.$bigintTable VALUES ($b0Low), ($b0High)")
                    statement.execute("INSERT INTO ducklake_db.$bigintTable VALUES ($b1Mid)")
                }
            }
            assertFileCount(bigintTable, 2)

            assertScan("SELECT count(*) FROM $bigintTable WHERE id = BIGINT '$b1Mid'", rows = 1, splits = 2)
        }
        finally {
            tryDropTable(bigintTable)
        }
    }

    @Test
    fun unsupportedTypesRetainAllFiles() {
        withDuckdbFiles("duck_uint", "u UTINYINT", listOf("(1)", "(100)", "(200)")) { t ->
            assertScan("SELECT count(*) FROM $t WHERE u = SMALLINT '100'", rows = 1, splits = 3)
        }
        withFiles("prune_varbinary", "VARBINARY", "X'01'", "X'02'", "X'03'") { t ->
            assertScan("SELECT count(*) FROM $t WHERE c = X'02'", rows = 1, splits = 3)
        }
    }

    @Test
    fun filesFromBeforeATypePromotionAreKept() {
        // The catalog keeps the REAL-era stats text ("0.1") across REAL -> DOUBLE; read as a double
        // it is below the widened row value 0.10000000149011612, so pruning on it would drop the row.
        // Coordinator stats pruning keeps REAL-era files and prunes DOUBLE-era files; worker
        // row-group pushdown skips the widened REAL-era column so filtered SQL returns exact rows.
        val table = "test_schema.prune_promoted"
        try {
            computeActual("CREATE TABLE $table (c REAL)")
            computeActual("INSERT INTO $table VALUES (REAL '0.1')")
            computeActual("INSERT INTO $table VALUES (REAL '5.5')")
            computeActual("ALTER TABLE $table ALTER COLUMN c SET DATA TYPE DOUBLE")
            computeActual("INSERT INTO $table VALUES (10.5e0)")
            computeActual("INSERT INTO $table VALUES (20.5e0)")
            assertFileCount(table, 4)

            assertThat(splitPaths("prune_promoted", Domain.singleValue(DOUBLE, 0.1f.toDouble())))
                    .`as`("both REAL-era files kept, the DOUBLE-era files pruned")
                    .hasSize(2)
                    .allSatisfy { assertThat(it).isIn(splitPaths("prune_promoted", Domain.singleValue(DOUBLE, 5.5))) }
            assertThat(splitPaths("prune_promoted", Domain.singleValue(DOUBLE, 20.5))).hasSize(3)

            assertScan("SELECT count(*) FROM $table", rows = 4, splits = 4)
            assertScan("SELECT count(*) FROM $table WHERE c = CAST(REAL '0.1' AS DOUBLE)", rows = 1, splits = 2)
            assertScan("SELECT count(*) FROM $table WHERE c = 5.5e0", rows = 1, splits = 2)
            assertScan("SELECT count(*) FROM $table WHERE c = 20.5e0", rows = 1, splits = 3)
            assertScan("SELECT count(*) FROM $table WHERE c = 0.1e0", rows = 0, splits = 2)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun nullableChunkAllNullWithBoundsIsRejectedAtImportAndSafeOnWorkerRead() {
        val dir = getIsolatedCatalog().dataDir.parent.resolve("prune_nullable_all_null_bounds")
        java.nio.file.Files.createDirectories(dir)
        val validOptional = writeInt64Parquet(
                dir.resolve("valid_optional_bigint.parquet"), "c", listOf(10L, 20L), required = false)
        assertThat(readParquetFooter(validOptional).schema[1].repetition_type)
                .isEqualTo(org.apache.parquet.format.FieldRepetitionType.OPTIONAL)
        val contradictory = rewriteFooter(
                validOptional, dir.resolve("optional_two_nulls_zero_bounds.parquet")) { metadata ->
            val stats = metadata.row_groups[0].columns[0].meta_data.statistics
            val zeroBytes = java.nio.ByteBuffer.allocate(Long.SIZE_BYTES)
                    .order(java.nio.ByteOrder.LITTLE_ENDIAN).putLong(0L).array()
            stats.setNull_count(2L)
            stats.setMin_value(zeroBytes)
            stats.setMax_value(zeroBytes)
            if (stats.isSetMin()) stats.setMin(zeroBytes)
            if (stats.isSetMax()) stats.setMax(zeroBytes)
        }
        val otherFile = writeInt64Parquet(
                dir.resolve("other_optional_bigint.parquet"), "c", listOf(100L, 200L), required = false)
        val genuineAllNull = writeInt64Parquet(
                dir.resolve("genuine_all_null_bigint.parquet"), "c", listOf(null, null), required = false)

        val table = "test_schema.prune_nullable_all_null_bounds"
        val allNullControlTable = "test_schema.prune_nullable_all_null_control"
        computeActual("CREATE TABLE $table (c BIGINT)")
        computeActual("CREATE TABLE $allNullControlTable (c BIGINT)")
        try {
            // DuckDB's Parquet scanner trusts null_count == num_values in the footer and returns IS NULL
            // for actual non-null rows, so add_files must reject all-null+bounded footers atomically
            // before commit rather than registering them with discarded catalog stats.
            assertTrinoExceptionThrownBy {
                computeActual(
                        "CALL ducklake.system.add_files(schema_name => 'test_schema', " +
                                "table_name => 'prune_nullable_all_null_bounds', " +
                                "files => ARRAY['$otherFile', '$contradictory'])")
            }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            val after = queryCatalogCounts(getIsolatedCatalog(), "prune_nullable_all_null_bounds")
            assertThat(after.dataFileCount).isZero()
            assertThat(after.columnStatsCount).isZero()
            assertThat(after.columnMappingCount).isZero()
            assertThat(computeScalar("SELECT count(*) FROM $table")).isEqualTo(0L)

            // Worker fallback for already-registered files: register a valid optional BIGINT file
            // alongside otherFile, then rewrite its footer in place to null_count = 2 + [0, 0] bounds
            // (identical file size) and verify Trino worker reads suppress pushdown and return all rows.
            val registeredCopy = dir.resolve("registered_optional_bigint.parquet").toAbsolutePath()
            java.nio.file.Files.copy(
                    validOptional, registeredCopy, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
            computeActual(
                    "CALL ducklake.system.add_files(schema_name => 'test_schema', " +
                            "table_name => 'prune_nullable_all_null_bounds', " +
                            "files => ARRAY['$registeredCopy', '$otherFile'])")
            val originalSize = java.nio.file.Files.size(registeredCopy)
            rewriteFooter(registeredCopy, registeredCopy) { metadata ->
                val stats = metadata.row_groups[0].columns[0].meta_data.statistics
                val zeroBytes = java.nio.ByteBuffer.allocate(Long.SIZE_BYTES)
                        .order(java.nio.ByteOrder.LITTLE_ENDIAN).putLong(0L).array()
                stats.setNull_count(2L)
                stats.setMin_value(zeroBytes)
                stats.setMax_value(zeroBytes)
                if (stats.isSetMin()) stats.setMin(zeroBytes)
                if (stats.isSetMax()) stats.setMax(zeroBytes)
            }
            assertThat(java.nio.file.Files.size(registeredCopy)).isEqualTo(originalSize)

            assertThat(splitPaths("prune_nullable_all_null_bounds", Domain.singleValue(BIGINT, 10L)))
                    .containsExactly(registeredCopy.toString())
            assertThat(computeActual("SELECT c FROM $table WHERE c = BIGINT '10'").materializedRows.map {
                it.getField(0) as Long
            }).containsExactly(10L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE c IS NOT NULL")).isEqualTo(4L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE c >= BIGINT '10'")).isEqualTo(4L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE c IS NULL")).isEqualTo(0L)

            // Genuine all-null optional BIGINT (no bounds) remains accepted and accurate in Trino and DuckDB.
            computeActual(
                    "CALL ducklake.system.add_files(schema_name => 'test_schema', " +
                            "table_name => 'prune_nullable_all_null_control', " +
                            "files => ARRAY['$genuineAllNull'])")
            val controlStats = queryStoredStats(getIsolatedCatalog(), "prune_nullable_all_null_control", "c")
            assertColumnStats(controlStats.getValue(genuineAllNull.toString()), 0L, 2L, null to null, null)
            assertThat(computeScalar("SELECT count(*) FROM $allNullControlTable WHERE c IS NULL")).isEqualTo(2L)
            assertThat(computeScalar("SELECT count(*) FROM $allNullControlTable WHERE c IS NOT NULL")).isEqualTo(0L)
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.executeQuery("SELECT count(*) FROM ducklake_db.$allNullControlTable WHERE c IS NULL").use { rs ->
                        rs.next()
                        assertThat(rs.getLong(1)).isEqualTo(2L)
                    }
                    stmt.executeQuery("SELECT count(*) FROM ducklake_db.$allNullControlTable WHERE c IS NOT NULL").use { rs ->
                        rs.next()
                        assertThat(rs.getLong(1)).isEqualTo(0L)
                    }
                }
            }
        }
        finally {
            tryDropTable(table)
            tryDropTable(allNullControlTable)
        }
    }

}
