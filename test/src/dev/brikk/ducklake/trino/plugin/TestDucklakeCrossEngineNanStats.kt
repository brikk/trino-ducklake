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
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.apache.parquet.format.ColumnChunk
import org.apache.parquet.format.ColumnMetaData
import org.apache.parquet.format.CompressionCodec
import org.apache.parquet.format.Encoding
import org.apache.parquet.format.FileMetaData
import org.apache.parquet.format.RowGroup
import org.apache.parquet.format.SchemaElement
import org.apache.parquet.format.Statistics
import org.apache.parquet.format.Type as ParquetType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

/**
 * Cross-engine regression for `contains_nan`: a connector-written REAL/DOUBLE file that
 * contains NaN must persist `contains_nan = TRUE`. DuckLake's own `DuckLakeColumnStats::ToStats`
 * only builds min/max pruning stats for a float column when it positively knows there is no NaN
 * (`has_contains_nan && !contains_nan`); a SQL-NULL flag is read as "no NaN". Because our writers
 * exclude NaN from min/max, a file recorded as `[1.0, 1.0]` with a NULL flag would be PRUNED by
 * DuckDB for `x > 5` — even though NaN sorts above all finite values in DuckDB and qualifies.
 */
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeCrossEngineNanStats : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "xengine-nan-stats"

    @Test
    fun trinoWrittenNaNFileIsNotPrunedByDuckDb() {
        computeActual("CREATE TABLE test_schema.nan_prune (x DOUBLE)")
        try {
            // 1.0 sets min/max = [1.0, 1.0] (NaN is excluded from min/max); nan() is the row a
            // `x > 5` predicate must still find in DuckDB.
            computeActual("INSERT INTO test_schema.nan_prune VALUES (DOUBLE '1.0'), (nan())")
            assertRowsWrittenToParquet("nan_prune")

            assertThat(containsNanPersisted("nan_prune")).`as`("contains_nan persisted TRUE").isTrue()

            // The end-to-end proof: DuckDB reads the file (not pruned) and NaN > 5 is TRUE there,
            // so the NaN row is returned. With a NULL flag the file would be pruned -> 0 rows.
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.executeQuery("SELECT count(*) FROM ducklake_db.test_schema.nan_prune WHERE x > 5").use { rs ->
                        rs.next()
                        assertThat(rs.getLong(1))
                                .`as`("NaN row survives DuckDB file pruning")
                                .isEqualTo(1L)
                    }
                }
            }
        }
        finally {
            tryDropTable("test_schema.nan_prune")
        }
    }

    /**
     * Trino's SCALAR float comparisons are IEEE (proven from `DoubleType`: `<`/`<=` are `left < right`,
     * `>`/`>=` are the flipped `<`, `=` is `left == right`), so `nan() > 5` is FALSE and NaN never
     * satisfies `> / >= / < / <= / =`. The RISK is the pruning path: `DucklakeSplitManager` extracts
     * bounds from `Domain`'s `ranges.span`, which is ordered by the NaN-LAST total-ordering comparator
     * — and a NEGATED predicate like `NOT (x <= 5)` DOES match NaN at the scalar level. If Trino pushes
     * such a domain into the table handle and our max/min bounds prune the NaN file (files are
     * removed from the split list and cannot be recovered), the NaN row would be silently dropped.
     *
     * Fixture: one file holding `1.0` and `nan()`, `contains_nan = TRUE`, min/max = [1.0, 1.0].
     */
    @Test
    fun trinoNanPruningIsCorrectWithoutTheGuard() {
        computeActual("CREATE TABLE test_schema.nan_trino (x DOUBLE)")
        try {
            computeActual("INSERT INTO test_schema.nan_trino VALUES (DOUBLE '1.0'), (nan())")
            assertRowsWrittenToParquet("nan_trino")
            assertThat(containsNanPersisted("nan_trino")).`as`("contains_nan persisted TRUE").isTrue()

            val q = "SELECT count(*) FROM test_schema.nan_trino"

            assertThat(scalarLong("$q")).`as`("total rows").isEqualTo(2L)
            assertThat(scalarLong("$q WHERE is_nan(x)")).`as`("is_nan finds the NaN row").isEqualTo(1L)

            // IEEE-satisfying predicates: NaN never matches, and the [1.0,1.0] file is correctly
            // absent from these results whether or not it is pruned. Expected 0.
            assertThat(scalarLong("$q WHERE x > 5")).`as`("x > 5 (NaN excluded, IEEE)").isEqualTo(0L)
            assertThat(scalarLong("$q WHERE x >= 5")).`as`("x >= 5").isEqualTo(0L)

            // THE CRITICAL CASES — NaN DOES satisfy these at the scalar level. If the file is wrongly
            // pruned on max = 1.0 < 5, these return 0 and the guard is a real Trino correctness need.
            assertThat(scalarLong("$q WHERE NOT (x <= 5)"))
                    .`as`("NOT (x <= 5): NaN matches (NaN<=5 is false), must NOT be pruned away")
                    .isEqualTo(1L)
            assertThat(scalarLong("$q WHERE NOT (x < 5)"))
                    .`as`("NOT (x < 5): NaN matches; 1.0 also matches (1.0<5 -> NOT -> false) -> only NaN")
                    .isEqualTo(1L)
            assertThat(scalarLong("$q WHERE x <> 5"))
                    .`as`("x <> 5: both 1.0 and NaN satisfy <>")
                    .isEqualTo(2L)
        }
        finally {
            tryDropTable("test_schema.nan_trino")
        }
    }

    @Test
    fun nanCountExceedingNonNullValuesInvalidatesStatsAndMarksPushdownUnsafe() {
        val optionalDoubleSchema = Types.buildMessage()
                .addField(Types.optional(PrimitiveTypeName.DOUBLE).named("v"))
                .named("root")
        val descriptor = optionalDoubleSchema.columns.single()

        val contradictory = doubleChunkFile(numValues = 1L, nullCount = 1L, nanCount = 1L)
        val validOneNullOneNan = doubleChunkFile(numValues = 2L, nullCount = 1L, nanCount = 1L)
        val validAllNullZeroNan = doubleChunkFile(numValues = 1L, nullCount = 1L, nanCount = 0L)

        val validOneNullStats = DucklakeStatsExtractor.extractStats(
                validOneNullOneNan, listOf(LeafStatsTarget(1L, DOUBLE, 0)), optionalDoubleSchema).single()
        assertThat(validOneNullStats.valueCount).isEqualTo(1L)
        assertThat(validOneNullStats.nullCount).isEqualTo(1L)
        assertThat(validOneNullStats.containsNan).isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(validOneNullOneNan, descriptor, 0, DOUBLE)).isTrue()

        val validAllNullStats = DucklakeStatsExtractor.extractStats(
                validAllNullZeroNan, listOf(LeafStatsTarget(1L, DOUBLE, 0)), optionalDoubleSchema).single()
        if (DucklakeTrinoApi.supportsParquetStatNanCount) {
            assertThat(validAllNullStats.valueCount).isEqualTo(0L)
            assertThat(validAllNullStats.nullCount).isEqualTo(1L)
            assertThat(validAllNullStats.containsNan).isFalse()
            assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(validAllNullZeroNan, descriptor, 0, DOUBLE)).isTrue()
        }
        else {
            // Without raw footer bytes on 483 (Parquet 1.17.1), non-empty all-null float chunks cannot be
            // verified free of contradictory nan_count > 0: mark both counts unknown and contains_nan = true.
            assertThat(validAllNullStats.valueCount).isNull()
            assertThat(validAllNullStats.nullCount).isNull()
            assertThat(validAllNullStats.minValue).isNull()
            assertThat(validAllNullStats.maxValue).isNull()
            assertThat(validAllNullStats.containsNan).isTrue()
            assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(validAllNullZeroNan, descriptor, 0, DOUBLE)).isFalse()
        }

        val badStats = DucklakeStatsExtractor.extractStats(
                contradictory,
                listOf(LeafStatsTarget(1L, DOUBLE, 0)),
                optionalDoubleSchema,
                footerNanCounts = listOf(listOf(1L))).single()
        assertThat(badStats.valueCount).isNull()
        assertThat(badStats.nullCount).isNull()
        assertThat(badStats.minValue).isNull()
        assertThat(badStats.maxValue).isNull()
        assertThat(badStats.containsNan).isTrue()
        assertThat(DucklakeStatsExtractor.hasSafeRowGroupBounds(contradictory, descriptor, 0, DOUBLE)).isFalse()

        val decodedAllNullStats = DucklakeStatsExtractor.extractStats(
                validAllNullZeroNan,
                listOf(LeafStatsTarget(1L, DOUBLE, 0)),
                optionalDoubleSchema,
                footerNanCounts = listOf(listOf(0L))).single()
        assertThat(decodedAllNullStats.valueCount).isEqualTo(0L)
        assertThat(decodedAllNullStats.nullCount).isEqualTo(1L)
        assertThat(decodedAllNullStats.containsNan).isFalse()
    }

    @Test
    fun nanCountExceedingNonNullValuesIsRejectedAtImportAndSafeOnWorkerRead() {
        val dir = getIsolatedCatalog().dataDir.parent.resolve("nan_exceeds_non_null")
        Files.createDirectories(dir)
        val validNan = writeOptionalDoubleParquet(dir.resolve("valid_nan.parquet"), "c", listOf(Double.NaN))
        // Wire-identical Parquet 1.18+ fixture on both Trino 483 and Trino 484:
        // num_values = 1, null_count = 1, nan_count = 1 (Thrift field 9), no min/max bounds, actual row = NaN.
        val serializedContradictoryNan = writeSerializedNullAndNanCountFixture(
                validNan, dir.resolve("serialized_null1_nan1.parquet"), nullCount = 1L, nanCount = 1L)
        if (DucklakeTrinoApi.supportsParquetStatNanCount) {
            val decodedStats = readParquetFooter(serializedContradictoryNan).row_groups[0].columns[0].meta_data.statistics
            assertThat(decodedStats.null_count).isEqualTo(1L)
            assertThat(DucklakeTrinoApi.parquetStatNanCount(decodedStats)).isEqualTo(1L)
        }
        val genuineAllNull = writeOptionalDoubleParquet(dir.resolve("genuine_all_null.parquet"), "c", listOf(null))

        val table = "test_schema.nan_exceeds_non_null"
        val allNullControlTable = "test_schema.nan_all_null_control"
        computeActual("CREATE TABLE $table (c DOUBLE)")
        computeActual("CREATE TABLE $allNullControlTable (c DOUBLE)")
        try {
            // Both Trino 483 (raw footer field-9 decode) and Trino 484 (Parquet 1.18 Statistics.nan_count)
            // atomically reject the contradictory fixture before commit because DuckDB's Parquet scanner
            // trusts null_count == num_values in the footer and would silently drop the NaN row.
            val before = queryCatalogCounts(getIsolatedCatalog(), "nan_exceeds_non_null")
            assertTrinoExceptionThrownBy {
                computeActual(
                        "CALL ducklake.system.add_files(schema_name => 'test_schema', " +
                                "table_name => 'nan_exceeds_non_null', " +
                                "files => ARRAY['$validNan', '$serializedContradictoryNan'])")
            }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            assertThat(queryCatalogCounts(getIsolatedCatalog(), "nan_exceeds_non_null")).isEqualTo(before)

            // Register a clean NaN file (null_count = 0, nan_count = 1, no bounds), verify both Trino
            // and DuckDB see the NaN row, then rewrite its footer in place to null_count = 1, nan_count = 1
            // (identical Thrift compact varint length) and verify Trino worker pushdown suppression.
            val registeredCopy = writeSerializedNullAndNanCountFixture(
                    validNan, dir.resolve("registered_nan.parquet"), nullCount = 0L, nanCount = 1L)
            computeActual(
                    "CALL ducklake.system.add_files(schema_name => 'test_schema', " +
                            "table_name => 'nan_exceeds_non_null', " +
                            "files => ARRAY['$registeredCopy'])")
            assertThat(containsNanPersisted("nan_exceeds_non_null")).isTrue()
            assertThat(duckdbScalarLong("SELECT count(*) FROM ducklake_db.$table WHERE c IS NOT NULL")).isEqualTo(1L)
            assertThat(duckdbScalarLong("SELECT count(*) FROM ducklake_db.$table WHERE isnan(c)")).isEqualTo(1L)

            val originalSize = Files.size(registeredCopy)
            writeSerializedNullAndNanCountFixture(
                    validNan, registeredCopy, nullCount = 1L, nanCount = 1L)
            assertThat(Files.size(registeredCopy)).isEqualTo(originalSize)

            assertThat(scalarLong("SELECT count(*) FROM $table WHERE c IS NOT NULL")).isEqualTo(1L)
            assertThat(scalarLong("SELECT count(*) FROM $table WHERE is_nan(c)")).isEqualTo(1L)

            // Normal all-null DOUBLE control remains accepted and accurate in both Trino and DuckDB.
            computeActual(
                    "CALL ducklake.system.add_files(schema_name => 'test_schema', " +
                            "table_name => 'nan_all_null_control', " +
                            "files => ARRAY['$genuineAllNull'])")
            assertThat(scalarLong("SELECT count(*) FROM $allNullControlTable WHERE c IS NOT NULL")).isEqualTo(0L)
            assertThat(scalarLong("SELECT count(*) FROM $allNullControlTable WHERE is_nan(c)")).isEqualTo(0L)
            assertThat(scalarLong("SELECT count(*) FROM $allNullControlTable WHERE c IS NULL")).isEqualTo(1L)
            assertThat(duckdbScalarLong("SELECT count(*) FROM ducklake_db.$allNullControlTable WHERE c IS NOT NULL")).isEqualTo(0L)
            assertThat(duckdbScalarLong("SELECT count(*) FROM ducklake_db.$allNullControlTable WHERE isnan(c)")).isEqualTo(0L)
            assertThat(duckdbScalarLong("SELECT count(*) FROM ducklake_db.$allNullControlTable WHERE c IS NULL")).isEqualTo(1L)
        }
        finally {
            tryDropTable(table)
            tryDropTable(allNullControlTable)
        }
    }

    /**
     * Produces a real Parquet 1.18+ file whose Thrift Compact `Statistics` carries both
     * `null_count` (field 3) and `nan_count` (field 9) on wire regardless of whether the local
     * parquet-format-structures JAR is 1.17.1 (Trino 483) or 1.18.1 (Trino 484).
     */
    private fun writeSerializedNullAndNanCountFixture(
            source: Path,
            target: Path,
            nullCount: Long,
            nanCount: Long): Path {
        val raw = Files.readAllBytes(source)
        val oldFooterLen = ByteBuffer.wrap(raw, raw.size - 8, 4).order(ByteOrder.LITTLE_ENDIAN).int
        val dataBytes = raw.copyOfRange(0, raw.size - 8 - oldFooterLen)

        val metaWithNull = readParquetFooter(source).apply {
            row_groups[0].columns[0].meta_data.setStatistics(Statistics().setNull_count(nullCount))
        }
        val metaWithProbeNull = readParquetFooter(source).apply {
            row_groups[0].columns[0].meta_data.setStatistics(Statistics().setNull_count(nullCount + 7L))
        }
        val bytesWithNull = serializeFooter(metaWithNull)
        val bytesWithProbe = serializeFooter(metaWithProbeNull)

        val diffIndices = bytesWithNull.indices.filter { bytesWithNull[it] != bytesWithProbe[it] }
        assertThat(diffIndices).hasSize(1)
        val valuePos = diffIndices.single()
        val zigzagNull = (nullCount shl 1).toByte()
        val zigzagNan = (nanCount shl 1).toByte()
        assertThat(bytesWithNull[valuePos - 1]).isEqualTo(0x36.toByte())
        assertThat(bytesWithNull[valuePos]).isEqualTo(zigzagNull)
        assertThat(bytesWithNull[valuePos + 1]).isEqualTo(0x00.toByte())

        val patchedFooter = bytesWithNull.copyOfRange(0, valuePos + 1) +
                byteArrayOf(0x66.toByte(), zigzagNan) +
                bytesWithNull.copyOfRange(valuePos + 1, bytesWithNull.size)

        val out = ByteArrayOutputStream()
        out.write(dataBytes)
        out.write(patchedFooter)
        out.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(patchedFooter.size).array())
        out.write("PAR1".toByteArray(Charsets.US_ASCII))
        Files.write(target, out.toByteArray())
        return target.toAbsolutePath()
    }

    private fun serializeFooter(metadata: FileMetaData): ByteArray =
        ByteArrayOutputStream().apply { org.apache.parquet.format.Util.writeFileMetaData(metadata, this) }.toByteArray()

    private fun doubleChunkFile(numValues: Long, nullCount: Long, nanCount: Long): FileMetaData {
        val stats = Statistics().setNull_count(nullCount)
        ParquetStatNanCountTestSupport.setNanCount(stats, nanCount)
        val meta = ColumnMetaData()
                .setType(ParquetType.DOUBLE)
                .setEncodings(listOf(Encoding.PLAIN))
                .setPath_in_schema(listOf("v"))
                .setCodec(CompressionCodec.UNCOMPRESSED)
                .setNum_values(numValues)
                .setTotal_uncompressed_size(0L)
                .setTotal_compressed_size(0L)
                .setData_page_offset(0L)
                .setStatistics(stats)
        val chunk = ColumnChunk().setFile_offset(0L).setMeta_data(meta)
        val rg = RowGroup(listOf(chunk), 0L, numValues)
        return FileMetaData(1, listOf(SchemaElement("root")), numValues, listOf(rg))
    }

    private fun scalarLong(sql: String): Long =
            computeActual(sql).materializedRows[0].getField(0) as Long

    private fun duckdbScalarLong(sql: String): Long =
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.executeQuery(sql).use { rs ->
                        check(rs.next()) { "no rows from DuckDB query: $sql" }
                        rs.getLong(1)
                    }
                }
            }

    /** TRUE iff some active data file for `tableName` records `contains_nan = true`. */
    private fun containsNanPersisted(tableName: String): Boolean {
        val catalog = getIsolatedCatalog()
        DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { conn ->
            conn.prepareStatement(
                    "SELECT bool_or(fcs.contains_nan) FROM ducklake_file_column_stats fcs "
                            + "JOIN ducklake_table t ON t.table_id = fcs.table_id "
                            + "WHERE t.table_name = ? AND t.end_snapshot IS NULL").use { ps ->
                ps.setString(1, tableName)
                ps.executeQuery().use { rs ->
                    check(rs.next()) { "no stats rows for $tableName" }
                    return rs.getBoolean(1) // SQL NULL -> false
                }
            }
        }
    }
}
