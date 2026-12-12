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
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.DynamicFilterSnapshot
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.Range
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.predicate.ValueSet
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import io.trino.testing.connector.TestingConnectorSession.SESSION
import org.apache.parquet.format.ColumnCryptoMetaData
import org.apache.parquet.format.CompressionCodec
import org.apache.parquet.format.DictionaryPageHeader
import org.apache.parquet.format.Encoding
import org.apache.parquet.format.EncryptionWithColumnKey
import org.apache.parquet.format.EncryptionWithFooterKey
import org.apache.parquet.format.FieldRepetitionType
import org.apache.parquet.format.FileMetaData
import org.apache.parquet.format.PageHeader
import org.apache.parquet.format.PageType
import org.apache.parquet.format.RowGroup
import org.apache.parquet.format.SchemaElement
import org.apache.parquet.format.Util
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.Optional

/**
 * End-to-end hardening regressions for `add_files` Parquet footer statistics:
 *  - Atomic pre-commit rejection of malformed fixed-width (3-byte / 5-byte) footer statistics,
 *  - Conservative unknown bounds for inverted (`min > max`) and inexact (`is_*_value_exact = false`)
 *    row-group statistics while preserving counts and split retention,
 *  - Conservative `contains_nan = true` when finite float bounds lack NaN attestation and actual
 *    `NaN` values exist, ensuring DuckDB `<>` / `>` / `isnan()` queries cannot drop rows.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
internal class TestDucklakeAddFilesStatsHardening : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "add-files-stats-hardening"

    @Test
    fun malformedFooterStatWidthsAreAtomicallyRejectedBeforeCommit() {
        val dir = outputDir("malformed_footer_widths")
        val validInt32 = writeParquet(
                dir.resolve("valid_int32.parquet"),
                "SELECT 10::INTEGER AS v UNION ALL SELECT 20::INTEGER UNION ALL SELECT NULL::INTEGER")
        val validFloat = writeParquet(
                dir.resolve("valid_float.parquet"),
                "SELECT 1.5::FLOAT AS v UNION ALL SELECT 2.5::FLOAT UNION ALL SELECT NULL::FLOAT")

        val int32Short3 = rewriteFooterStats(
                validInt32, dir.resolve("int32_short3.parquet"), FooterStatPatch(byteArrayOf(10, 0, 0), byteArrayOf(20, 0, 0)))
        val int32Wide5 = rewriteFooterStats(
                validInt32,
                dir.resolve("int32_wide5.parquet"),
                FooterStatPatch(byteArrayOf(10, 0, 0, 0, 99), byteArrayOf(20, 0, 0, 0, 99)))
        val floatShort3 = rewriteFooterStats(
                validFloat, dir.resolve("float_short3.parquet"), FooterStatPatch(byteArrayOf(0, 0, -64), byteArrayOf(0, 0, 32)))
        val floatWide5 = rewriteFooterStats(
                validFloat,
                dir.resolve("float_wide5.parquet"),
                FooterStatPatch(byteArrayOf(0, 0, -64, 63, 99), byteArrayOf(0, 0, 32, 64, 99)))

        val intTable = "test_schema.add_files_malformed_int32"
        val floatTable = "test_schema.add_files_malformed_float"
        computeActual("CREATE TABLE $intTable (v BIGINT)")
        computeActual("CREATE TABLE $floatTable (v DOUBLE)")
        try {
            val intBefore = catalogCounts("add_files_malformed_int32")
            for (badFile in listOf(int32Short3, int32Wide5)) {
                assertTrinoExceptionThrownBy {
                    addFiles("add_files_malformed_int32", validInt32, badFile)
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                assertThat(catalogCounts("add_files_malformed_int32")).isEqualTo(intBefore)
            }

            val floatBefore = catalogCounts("add_files_malformed_float")
            for (badFile in listOf(floatShort3, floatWide5)) {
                assertTrinoExceptionThrownBy {
                    addFiles("add_files_malformed_float", validFloat, badFile)
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                assertThat(catalogCounts("add_files_malformed_float")).isEqualTo(floatBefore)
            }
        }
        finally {
            tryDropTable(intTable)
            tryDropTable(floatTable)
        }
    }

    @Test
    fun missingChunkMetadataAndSwappedPathChunksAreAtomicallyRejectedBeforeCommit() {
        val dir = outputDir("missing_meta_and_swapped_paths")
        val validFile = writeParquet(
                dir.resolve("valid_pair.parquet"),
                "SELECT 1::INTEGER AS a, 100::INTEGER AS b UNION ALL SELECT 2::INTEGER, 200::INTEGER")
        val missingMeta = rewriteFooter(validFile, dir.resolve("missing_chunk_meta.parquet")) { metadata ->
            metadata.row_groups[0].columns[1].unsetMeta_data()
        }
        val swappedPaths = rewriteFooter(validFile, dir.resolve("swapped_same_type_paths.parquet")) { metadata ->
            val cols = metadata.row_groups[0].columns
            metadata.row_groups[0].setColumns(listOf(cols[1], cols[0]))
        }
        val mixedNullAndExternalFilePath = rewriteFooter(
                validFile, dir.resolve("mixed_null_and_external_file_path.parquet")) { metadata ->
            metadata.row_groups[0].columns[1].setFile_path("other.parquet")
        }
        val mixedDistinctFilePaths = rewriteFooter(
                validFile, dir.resolve("mixed_distinct_file_paths.parquet")) { metadata ->
            metadata.row_groups[0].columns[0].setFile_path("a.parquet")
            metadata.row_groups[0].columns[1].setFile_path("b.parquet")
        }
        val encryptedWithFooterKey = rewriteFooter(
                validFile, dir.resolve("encrypted_footer_key_plaintext_meta.parquet")) { metadata ->
            metadata.row_groups[0].columns[1].setCrypto_metadata(
                    ColumnCryptoMetaData.ENCRYPTION_WITH_FOOTER_KEY(EncryptionWithFooterKey()))
        }
        val encryptedWithColumnKey = rewriteFooter(
                validFile, dir.resolve("encrypted_column_key_plaintext_meta.parquet")) { metadata ->
            val chunk = metadata.row_groups[0].columns[1]
            chunk.setCrypto_metadata(
                    ColumnCryptoMetaData.ENCRYPTION_WITH_COLUMN_KEY(EncryptionWithColumnKey(listOf("b"))))
            chunk.setEncrypted_column_metadata(byteArrayOf(1, 2, 3, 4))
        }
        val encryptedMetadataBlobOnly = rewriteFooter(
                validFile, dir.resolve("encrypted_column_metadata_blob_only.parquet")) { metadata ->
            metadata.row_groups[0].columns[1].setEncrypted_column_metadata(byteArrayOf(1, 2, 3, 4))
        }

        val table = "test_schema.add_files_chunk_validation"
        computeActual("CREATE TABLE $table (a BIGINT, b BIGINT)")
        try {
            val before = catalogCounts("add_files_chunk_validation")
            val badFiles = listOf(
                    missingMeta,
                    swappedPaths,
                    mixedNullAndExternalFilePath,
                    mixedDistinctFilePaths,
                    encryptedWithFooterKey,
                    encryptedWithColumnKey,
                    encryptedMetadataBlobOnly)
            for (badFile in badFiles) {
                assertTrinoExceptionThrownBy {
                    addFiles("add_files_chunk_validation", validFile, badFile)
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                assertThat(catalogCounts("add_files_chunk_validation")).isEqualTo(before)
            }
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun unicodeChunkPathUsesEnglishLowercaseMatchingTrino() {
        val dir = outputDir("unicode_chunk_path")
        val validI = writeParquet(
                dir.resolve("valid_i.parquet"),
                "SELECT 10::INTEGER AS i UNION ALL SELECT 20::INTEGER")
        val dotlessChunk = rewriteFooter(validI, dir.resolve("schema_i_chunk_dotless.parquet")) { metadata ->
            metadata.row_groups[0].columns[0].meta_data.setPath_in_schema(listOf("\u0131"))
        }
        val validDottedCapitalI = writeParquet(
                dir.resolve("valid_dotted_capital_i.parquet"),
                "SELECT 10::INTEGER AS \"\u0130\" UNION ALL SELECT 20::INTEGER")
        val dottedFooter = readParquetFooter(validDottedCapitalI)
        assertThat(dottedFooter.schema[1].name).isEqualTo("\u0130")
        assertThat(dottedFooter.row_groups[0].columns[0].meta_data.path_in_schema).containsExactly("\u0130")

        val iTable = "test_schema.add_files_unicode_i"
        val dottedTable = "test_schema.add_files_unicode_dotted_i"
        computeActual("CREATE TABLE $iTable (i BIGINT)")
        computeActual("CREATE TABLE $dottedTable (\"\u0130\" BIGINT)")
        try {
            val before = catalogCounts("add_files_unicode_i")
            assertTrinoExceptionThrownBy {
                addFiles("add_files_unicode_i", validI, dotlessChunk)
            }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            assertThat(catalogCounts("add_files_unicode_i")).isEqualTo(before)

            addFiles("add_files_unicode_dotted_i", validDottedCapitalI)
            assertThat(computeActual("SELECT \"\u0130\" FROM $dottedTable ORDER BY 1").materializedRows.map {
                it.getField(0) as Long
            }).containsExactly(10L, 20L)
        }
        finally {
            tryDropTable(iTable)
            tryDropTable(dottedTable)
        }
    }

    @Test
    fun rowGroupWithNoColumnChunksIsAtomicallyRejectedWhileZeroRowGroupsRemainValid() {
        val dir = outputDir("zero_chunk_row_group")
        val validFile = writeParquet(
                dir.resolve("valid.parquet"),
                "SELECT 10::INTEGER AS v UNION ALL SELECT 20::INTEGER")
        val zeroChunksPositiveRows = writeRootOnlyParquet(dir.resolve("zero_chunks_positive_rows.parquet"), 2L)
        val zeroChunksZeroRows = writeRootOnlyParquet(dir.resolve("zero_chunks_zero_rows.parquet"), 0L)
        val zeroRowGroups = writeRootOnlyParquet(dir.resolve("zero_row_groups.parquet"), null)

        val table = "test_schema.add_files_zero_chunk_rg"
        computeActual("CREATE TABLE $table (v BIGINT)")
        try {
            val before = catalogCounts("add_files_zero_chunk_rg")
            for (badFile in listOf(zeroChunksPositiveRows, zeroChunksZeroRows)) {
                assertTrinoExceptionThrownBy {
                    addFiles("add_files_zero_chunk_rg", validFile, badFile, allowMissing = true)
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                assertThat(catalogCounts("add_files_zero_chunk_rg")).isEqualTo(before)
            }

            addFiles("add_files_zero_chunk_rg", zeroRowGroups, validFile, allowMissing = true)
            val after = catalogCounts("add_files_zero_chunk_rg")
            assertThat(after.dataFileCount).isEqualTo(before.dataFileCount + 2)
            assertThat(computeActual("SELECT v FROM $table ORDER BY v").materializedRows.map {
                it.getField(0) as Long
            }).containsExactly(10L, 20L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun nonRepeatedLeafNumValuesMismatchIsAtomicallyRejectedWhileRepeatedLeafRemainsValid() {
        val dir = outputDir("non_repeated_num_values")
        val validFlat = writeParquet(
                dir.resolve("valid_flat.parquet"),
                "SELECT 10::INTEGER AS v UNION ALL SELECT 20::INTEGER")
        val inflatedNumValues = rewriteFooter(validFlat, dir.resolve("inflated_num_values.parquet")) { metadata ->
            val meta = metadata.row_groups[0].columns[0].meta_data
            meta.setNum_values(5L)
            meta.statistics.setNull_count(2L)
        }
        val underreportedNumValues = rewriteFooter(validFlat, dir.resolve("underreported_num_values.parquet")) { metadata ->
            metadata.row_groups[0].columns[0].meta_data.setNum_values(1L)
        }
        val validStruct = writeParquet(
                dir.resolve("valid_struct.parquet"),
                "SELECT {'x': 10::INTEGER} AS s UNION ALL SELECT {'x': 20::INTEGER}")
        val badStructLeaf = rewriteFooter(validStruct, dir.resolve("bad_struct_leaf_num_values.parquet")) { metadata ->
            metadata.row_groups[0].columns[0].meta_data.setNum_values(4L)
        }
        val validArray = writeParquet(
                dir.resolve("valid_array.parquet"),
                "SELECT [1::INTEGER, 2::INTEGER, 3::INTEGER] AS arr UNION ALL SELECT [4::INTEGER, 5::INTEGER]")
        val arrayFooter = readParquetFooter(validArray)
        assertThat(arrayFooter.row_groups[0].num_rows).isEqualTo(2L)
        assertThat(arrayFooter.row_groups[0].columns[0].meta_data.num_values).isEqualTo(5L)

        val flatTable = "test_schema.add_files_flat_num_values"
        val structTable = "test_schema.add_files_struct_num_values"
        val arrayTable = "test_schema.add_files_array_num_values"
        computeActual("CREATE TABLE $flatTable (v BIGINT)")
        computeActual("CREATE TABLE $structTable (s ROW(x BIGINT))")
        computeActual("CREATE TABLE $arrayTable (arr ARRAY(BIGINT))")
        try {
            val flatBefore = catalogCounts("add_files_flat_num_values")
            for (badFile in listOf(inflatedNumValues, underreportedNumValues)) {
                assertTrinoExceptionThrownBy {
                    addFiles("add_files_flat_num_values", validFlat, badFile)
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                assertThat(catalogCounts("add_files_flat_num_values")).isEqualTo(flatBefore)
            }

            val structBefore = catalogCounts("add_files_struct_num_values")
            assertTrinoExceptionThrownBy {
                addFiles("add_files_struct_num_values", validStruct, badStructLeaf)
            }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
            assertThat(catalogCounts("add_files_struct_num_values")).isEqualTo(structBefore)

            addFiles("add_files_array_num_values", validArray)
            assertThat(computeActual("SELECT cardinality(arr) FROM $arrayTable ORDER BY 1").materializedRows.map {
                it.getField(0) as Long
            }).containsExactly(2L, 3L)
        }
        finally {
            tryDropTable(flatTable)
            tryDropTable(structTable)
            tryDropTable(arrayTable)
        }
    }

    @Test
    fun requiredLeafWithPositiveNullCountIsRejectedOnImportAndSafeOnFilteredRead() {
        val dir = outputDir("required_leaf_null_count")
        val validRequired = writeRequiredInt32Parquet(dir.resolve("valid_required.parquet"), listOf(10, 20))
        val validFooter = readParquetFooter(validRequired)
        assertThat(validFooter.schema[1].repetition_type).isEqualTo(FieldRepetitionType.REQUIRED)
        val allNullContradiction = rewriteFooter(validRequired, dir.resolve("required_all_null.parquet")) { metadata ->
            metadata.row_groups[0].columns[0].meta_data.statistics.setNull_count(2L)
        }
        val partialNullContradiction = rewriteFooter(
                validRequired, dir.resolve("required_partial_null.parquet")) { metadata ->
            metadata.row_groups[0].columns[0].meta_data.statistics.setNull_count(1L)
        }

        val table = "test_schema.add_files_required_null_count"
        computeActual("CREATE TABLE $table (v BIGINT)")
        try {
            val before = catalogCounts("add_files_required_null_count")
            for (badFile in listOf(allNullContradiction, partialNullContradiction)) {
                assertTrinoExceptionThrownBy {
                    addFiles("add_files_required_null_count", validRequired, badFile)
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                assertThat(catalogCounts("add_files_required_null_count")).isEqualTo(before)
            }

            // Simulate an already-registered legacy import carrying the required-leaf null_count == num_values
            // contradiction with [0, 0] bounds BOTH in the Parquet footer and persisted in catalog stats.
            val registeredCopy = dir.resolve("registered_required.parquet").toAbsolutePath()
            val validRequiredInt64 = writeRequiredInt64Parquet(dir.resolve("valid_required_i64.parquet"), listOf(10L, 20L))
            Files.copy(validRequiredInt64, registeredCopy)
            addFiles("add_files_required_null_count", registeredCopy)
            val originalSize = Files.size(registeredCopy)
            rewriteFooter(registeredCopy, registeredCopy) { metadata ->
                val stats = metadata.row_groups[0].columns[0].meta_data.statistics
                val zeroBytes = ByteBuffer.allocate(Long.SIZE_BYTES).order(ByteOrder.LITTLE_ENDIAN).putLong(0L).array()
                stats.setNull_count(2L)
                stats.setMin_value(zeroBytes)
                stats.setMax_value(zeroBytes)
                if (stats.isSetMin()) stats.setMin(zeroBytes)
                if (stats.isSetMax()) stats.setMax(zeroBytes)
            }
            assertThat(Files.size(registeredCopy)).isEqualTo(originalSize)
            corruptLegacyCatalogStats(
                    getIsolatedCatalog(), "add_files_required_null_count", registeredCopy.toString(), nullCount = 2L)

            assertThat(splitPaths("add_files_required_null_count", "v", Domain.singleValue(BIGINT, 10L)))
                    .containsExactly(registeredCopy.toString())
            assertThat(computeActual("SELECT v FROM $table WHERE v = BIGINT '10'").materializedRows.map {
                it.getField(0) as Long
            }).containsExactly(10L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE v IS NOT NULL")).isEqualTo(2L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE v >= BIGINT '10'")).isEqualTo(2L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun invalidChunkOffsetsAndRangesAreAtomicallyRejectedBeforeCommit() {
        val dir = outputDir("invalid_chunk_offsets")
        val validFile = writeParquet(
                dir.resolve("valid_pair.parquet"),
                "SELECT 1::INTEGER AS a, 100::INTEGER AS b UNION ALL SELECT 2::INTEGER, 200::INTEGER")
        val fileSize = Files.size(validFile)
        val pastEof = fileSize + 1024L
        val cases = listOf<Pair<String, (org.apache.parquet.format.FileMetaData) -> Unit>>(
                "neg_first_data_offset" to { it.row_groups[0].columns[0].meta_data.setData_page_offset(-1L) },
                "eof_first_data_offset" to { it.row_groups[0].columns[0].meta_data.setData_page_offset(pastEof) },
                "footer_first_data_offset" to { it.row_groups[0].columns[0].meta_data.setData_page_offset(fileSize - 8L) },
                "magic_first_data_offset" to { it.row_groups[0].columns[0].meta_data.setData_page_offset(0L) },
                "neg_second_data_offset" to { it.row_groups[0].columns[1].meta_data.setData_page_offset(-5L) },
                "neg_dict_offset" to { it.row_groups[0].columns[0].meta_data.setDictionary_page_offset(-1L) },
                "eof_dict_offset" to { it.row_groups[0].columns[0].meta_data.setDictionary_page_offset(pastEof) },
                "neg_compressed_size" to { it.row_groups[0].columns[0].meta_data.setTotal_compressed_size(-1L) },
                "zero_compressed_size" to { it.row_groups[0].columns[0].meta_data.setTotal_compressed_size(0L) },
                "overflow_chunk_end" to { it.row_groups[0].columns[0].meta_data.setTotal_compressed_size(pastEof) },
                "max_long_chunk_end" to { it.row_groups[0].columns[0].meta_data.setTotal_compressed_size(Long.MAX_VALUE) },
                "neg_bloom_offset" to { it.row_groups[0].columns[0].meta_data.setBloom_filter_offset(-1L) },
                "eof_bloom_offset" to { it.row_groups[0].columns[0].meta_data.setBloom_filter_offset(pastEof) },
                "eof_column_index" to {
                    it.row_groups[0].columns[0].setColumn_index_offset(pastEof)
                    it.row_groups[0].columns[0].setColumn_index_length(16)
                },
                "neg_offset_index" to {
                    it.row_groups[0].columns[0].setOffset_index_offset(-1L)
                    it.row_groups[0].columns[0].setOffset_index_length(16)
                })
        val badFiles = cases.map { (name, mutate) -> rewriteFooter(validFile, dir.resolve("$name.parquet"), mutate) }

        val table = "test_schema.add_files_chunk_offsets"
        computeActual("CREATE TABLE $table (a BIGINT, b BIGINT)")
        try {
            val before = catalogCounts("add_files_chunk_offsets")
            for (badFile in badFiles) {
                assertTrinoExceptionThrownBy {
                    addFiles("add_files_chunk_offsets", validFile, badFile)
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                assertThat(catalogCounts("add_files_chunk_offsets")).isEqualTo(before)
            }
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun emptyDictionaryEncodedFileImportsAlongsidePopulatedFileAndRejectsInvalidDictRange() {
        val dir = outputDir("empty_dict_file")
        val populated = writeParquet(
                dir.resolve("populated.parquet"),
                "SELECT 1::INTEGER AS a, 100::INTEGER AS b UNION ALL SELECT 2::INTEGER, 200::INTEGER")
        val emptyDict = writeEmptyDictionaryParquet(populated, dir.resolve("empty_dict.parquet"))
        val badDictEnd = rewriteFooter(emptyDict, dir.resolve("empty_dict_overflow.parquet")) { metadata ->
            metadata.row_groups[0].columns[0].meta_data.setTotal_compressed_size(10_000L)
        }
        val badZeroBothOffsets = rewriteFooter(emptyDict, dir.resolve("empty_zero_offsets_nonzero_size.parquet")) { metadata ->
            metadata.row_groups[0].columns[0].meta_data.setDictionary_page_offset(0L)
        }
        val badNonEmptyZeroDataOffset = rewriteFooter(emptyDict, dir.resolve("nonempty_zero_data_offset.parquet")) { metadata ->
            metadata.setNum_rows(1L)
            metadata.row_groups[0].setNum_rows(1L)
            metadata.row_groups[0].columns[0].meta_data.setNum_values(1L)
        }

        val table = "test_schema.add_files_empty_dict"
        computeActual("CREATE TABLE $table (a BIGINT, b BIGINT)")
        try {
            val before = catalogCounts("add_files_empty_dict")
            for (badFile in listOf(badDictEnd, badZeroBothOffsets, badNonEmptyZeroDataOffset)) {
                assertTrinoExceptionThrownBy {
                    addFiles("add_files_empty_dict", populated, badFile)
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                assertThat(catalogCounts("add_files_empty_dict")).isEqualTo(before)
            }

            addFiles("add_files_empty_dict", emptyDict, populated)
            val after = catalogCounts("add_files_empty_dict")
            assertThat(after.dataFileCount).isEqualTo(before.dataFileCount + 2)
            assertThat(computeActual("SELECT a, b FROM $table ORDER BY a").materializedRows.map {
                it.getField(0) as Long to it.getField(1) as Long
            }).containsExactly(1L to 100L, 2L to 200L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun footerNumRowsMismatchWithRowGroupSumIsAtomicallyRejectedBeforeCommit() {
        val dir = outputDir("num_rows_mismatch")
        val validFile = writeParquet(
                dir.resolve("valid_rows.parquet"),
                "SELECT 10::INTEGER AS v UNION ALL SELECT 20::INTEGER")
        val inflatedNumRows = rewriteFooter(validFile, dir.resolve("inflated_num_rows.parquet")) { metadata ->
            metadata.setNum_rows(999L)
        }
        val zeroNumRows = rewriteFooter(validFile, dir.resolve("zero_num_rows.parquet")) { metadata ->
            metadata.setNum_rows(0L)
        }
        val negativeNumRows = rewriteFooter(validFile, dir.resolve("negative_num_rows.parquet")) { metadata ->
            metadata.setNum_rows(-1L)
        }

        val table = "test_schema.add_files_num_rows_mismatch"
        computeActual("CREATE TABLE $table (v BIGINT)")
        try {
            val before = catalogCounts("add_files_num_rows_mismatch")
            for (badFile in listOf(inflatedNumRows, zeroNumRows, negativeNumRows)) {
                assertTrinoExceptionThrownBy {
                    addFiles("add_files_num_rows_mismatch", validFile, badFile)
                }.hasErrorCode(INVALID_PROCEDURE_ARGUMENT)
                assertThat(catalogCounts("add_files_num_rows_mismatch")).isEqualTo(before)
            }
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun int32WithBloomFilterIntoBigintDoesNotLoseRowsOnEquality() {
        val dir = outputDir("int32_bloom_to_bigint")
        val int32BloomFile = writeInt32ParquetWithBloomFilter(dir.resolve("int32_bloom.parquet"), 1..50)
        val int64BloomFile = writeInt64ParquetWithBloomFilter(dir.resolve("int64_bloom.parquet"), 1001L..1050L)

        assertThat(readParquetFooter(int32BloomFile).row_groups[0].columns[0].meta_data.isSetBloom_filter_offset())
                .`as`("int32 fixture must actually carry a Parquet bloom filter")
                .isTrue()
        assertThat(readParquetFooter(int64BloomFile).row_groups[0].columns[0].meta_data.isSetBloom_filter_offset())
                .`as`("int64 control fixture must actually carry a Parquet bloom filter")
                .isTrue()

        val table = "test_schema.add_files_int32_bloom"
        computeActual("CREATE TABLE $table (v BIGINT)")
        try {
            addFiles("add_files_int32_bloom", int32BloomFile, int64BloomFile)

            val statsByPath = storedStats("add_files_int32_bloom", "v")
            assertColumnStats(statsByPath.getValue(int32BloomFile.toString()), 50L, 0L, "1" to "50", null)
            assertColumnStats(statsByPath.getValue(int64BloomFile.toString()), 50L, 0L, "1001" to "1050", null)

            // Equality on BIGINT against a physical INT32 Parquet bloom filter must NOT hash 8-byte
            // longs into a 4-byte INT32 bloom filter and drop the row group.
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE v = BIGINT '10'")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE v = BIGINT '25'")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE v = BIGINT '42'")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE v = BIGINT '999'")).isEqualTo(0L)
            assertThat(computeScalar("SELECT count(*) FROM $table WHERE v = BIGINT '1025'")).isEqualTo(1L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun invertedBoundsAndInexactFlagsImportWithUnknownBoundsAndRetainSplits() {
        val dir = outputDir("inverted_and_inexact")
        val baseInt32 = writeParquet(
                dir.resolve("base_int32.parquet"),
                "SELECT 10::INTEGER AS v UNION ALL SELECT 20::INTEGER UNION ALL SELECT NULL::INTEGER")
        val baseFloat = writeParquet(
                dir.resolve("base_float.parquet"),
                "SELECT 1.5::FLOAT AS v UNION ALL SELECT 2.5::FLOAT UNION ALL SELECT NULL::FLOAT")

        val intInverted = rewriteFooterStats(
                baseInt32, dir.resolve("int32_inverted.parquet"), FooterStatPatch(intBytes(20), intBytes(10)))
        val intInexactMin = rewriteFooterStats(
                baseInt32, dir.resolve("int32_inexact_min.parquet"), FooterStatPatch(intBytes(10), intBytes(20), minExact = false))
        val floatInverted = rewriteFooterStats(
                baseFloat, dir.resolve("float_inverted.parquet"), FooterStatPatch(floatBytes(2.5f), floatBytes(1.5f)))
        val floatInexactMax = rewriteFooterStats(
                baseFloat, dir.resolve("float_inexact_max.parquet"), FooterStatPatch(floatBytes(1.5f), floatBytes(2.5f), maxExact = false))

        val intTable = "test_schema.add_files_inverted_int32"
        val floatTable = "test_schema.add_files_inverted_float"
        computeActual("CREATE TABLE $intTable (v BIGINT)")
        computeActual("CREATE TABLE $floatTable (v DOUBLE)")
        try {
            addFiles("add_files_inverted_int32", intInverted, intInexactMin)
            addFiles("add_files_inverted_float", floatInverted, floatInexactMax)

            val intStats = storedStats("add_files_inverted_int32", "v")
            for (path in listOf(intInverted, intInexactMin)) {
                assertColumnStats(intStats.getValue(path.toString()), 2L, 1L, null to null, null)
            }
            assertThat(splitPaths("add_files_inverted_int32", "v", Domain.singleValue(BIGINT, 999L)))
                    .containsExactlyInAnyOrder(intInverted.toString(), intInexactMin.toString())
            assertThat(computeScalar("SELECT count(*) FROM $intTable")).isEqualTo(6L)
            // Filtered Trino queries must skip invalid/inexact row-group pushdown and return exact rows.
            assertThat(computeScalar("SELECT count(*) FROM $intTable WHERE v = BIGINT '10'")).isEqualTo(2L)
            assertThat(computeScalar("SELECT count(*) FROM $intTable WHERE v = BIGINT '20'")).isEqualTo(2L)
            assertThat(computeScalar("SELECT count(*) FROM $intTable WHERE v = BIGINT '15'")).isEqualTo(0L)

            val floatStats = storedStats("add_files_inverted_float", "v")
            for (path in listOf(floatInverted, floatInexactMax)) {
                assertColumnStats(
                        floatStats.getValue(path.toString()),
                        2L,
                        1L,
                        null to null,
                        !DucklakeTrinoApi.supportsParquetStatNanCount)
            }
            assertThat(splitPaths("add_files_inverted_float", "v", Domain.singleValue(DOUBLE, -999.0)))
                    .containsExactlyInAnyOrder(floatInverted.toString(), floatInexactMax.toString())
            assertThat(computeScalar("SELECT count(*) FROM $floatTable")).isEqualTo(6L)
            assertThat(computeScalar("SELECT count(*) FROM $floatTable WHERE v = 1.5e0")).isEqualTo(2L)
            assertThat(computeScalar("SELECT count(*) FROM $floatTable WHERE v = 2.5e0")).isEqualTo(2L)
            assertThat(computeScalar("SELECT count(*) FROM $floatTable WHERE v = 9.9e0")).isEqualTo(0L)
        }
        finally {
            tryDropTable(intTable)
            tryDropTable(floatTable)
        }
    }

    @Test
    fun finiteFloatBoundsWithActualNanPersistContainsNanTrueAndKeepDuckdbNotEqual() {
        val dir = outputDir("finite_bounds_with_nan")
        // (1) Real Parquet data page holds 1.0f, 2.0f, and NaN; footer rewritten to finite
        // [1.0f, 2.0f] with nan_count UNSET (PARQUET-1222 shape without nan_count).
        val rawRangeNan = writeParquet(
                dir.resolve("raw_range_nan.parquet"),
                "SELECT 1.0::FLOAT AS v UNION ALL SELECT 2.0::FLOAT UNION ALL SELECT 'NaN'::FLOAT")
        val finiteRangeNoNanCount = rewriteFooterStats(
                rawRangeNan,
                dir.resolve("finite_range_no_nan_count.parquet"),
                FooterStatPatch(floatBytes(1.0f), floatBytes(2.0f), unsetNanCount = true))

        // (2) Real Parquet data page holds 2.5f and NaN; footer rewritten to finite [2.5f, 2.5f]
        // (on 484 with nan_count = 1 so DuckDB's Parquet reader itself does not prune RG on `v <> 2.5`,
        // proving DuckLake catalog pruning does not discard the file either).
        val rawEqNan = writeParquet(
                dir.resolve("raw_eq_nan.parquet"),
                "SELECT 2.5::FLOAT AS v UNION ALL SELECT 'NaN'::FLOAT")
        val finiteEqWithNan = rewriteFooterStats(
                rawEqNan,
                dir.resolve("finite_eq_with_nan.parquet"),
                FooterStatPatch(
                        floatBytes(2.5f),
                        floatBytes(2.5f),
                        nanCount = if (DucklakeTrinoApi.supportsParquetStatNanCount) 1L else null,
                        unsetNanCount = !DucklakeTrinoApi.supportsParquetStatNanCount))

        val allNullFloat = writeParquet(
                dir.resolve("all_null_float.parquet"),
                "SELECT NULL::FLOAT AS v UNION ALL SELECT NULL::FLOAT")

        val rangeTable = "test_schema.add_files_finite_range_nan"
        val eqTable = "test_schema.add_files_finite_eq_nan"
        computeActual("CREATE TABLE $rangeTable (v DOUBLE)")
        computeActual("CREATE TABLE $eqTable (v DOUBLE)")
        try {
            addFiles("add_files_finite_range_nan", finiteRangeNoNanCount, allNullFloat)
            addFiles("add_files_finite_eq_nan", finiteEqWithNan)

            val rangeStats = storedStats("add_files_finite_range_nan", "v")
            // Conservative contains_nan = true causes the catalog to store unknown bounds so neither
            // DuckDB nor Trino can prune away the NaN row.
            assertColumnStats(rangeStats.getValue(finiteRangeNoNanCount.toString()), 3L, 0L, null to null, true)
            assertColumnStats(rangeStats.getValue(allNullFloat.toString()), 0L, 2L, null to null, false)

            val eqStats = storedStats("add_files_finite_eq_nan", "v")
            assertColumnStats(eqStats.getValue(finiteEqWithNan.toString()), 2L, 0L, null to null, true)

            // DuckDB reads all 3 rows (1.0, 2.0, NaN) for `v <> 2.5`.
            assertDuckdbCount("SELECT count(*) FROM ducklake_db.$rangeTable WHERE v <> 2.5::DOUBLE", 3L)

            // With finite [2.5, 2.5] + nan_count = 1 (Parquet 1.18+ on 484), DuckLake catalog
            // contains_nan = true keeps the file so DuckDB `v <> 2.5`, `v > 5.0`, and `isnan(v)`
            // all return the NaN row instead of pruning to 0.
            if (DucklakeTrinoApi.supportsParquetStatNanCount) {
                assertDuckdbCount("SELECT count(*) FROM ducklake_db.$eqTable WHERE v <> 2.5::DOUBLE", 1L)
                assertDuckdbCount("SELECT count(*) FROM ducklake_db.$eqTable WHERE v > 5.0::DOUBLE", 1L)
                assertDuckdbCount("SELECT count(*) FROM ducklake_db.$eqTable WHERE isnan(v)", 1L)
                assertDuckdbCount("SELECT count(*) FROM ducklake_db.$eqTable WHERE v = 2.5::DOUBLE", 1L)
            }

            // Filtered Trino SQL over widened FLOAT -> DOUBLE files with NaN also returns exact rows.
            assertThat(computeScalar("SELECT count(*) FROM $rangeTable WHERE v <> 2.5e0")).isEqualTo(3L)
            assertThat(computeScalar("SELECT count(*) FROM $eqTable WHERE v = 2.5e0")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $eqTable WHERE v <> 2.5e0")).isEqualTo(1L)
            assertThat(computeScalar("SELECT count(*) FROM $eqTable WHERE is_nan(v)")).isEqualTo(1L)

            // Trino catalog pruning retains both NaN-bearing files for all range predicates.
            assertThat(splitPaths(
                    "add_files_finite_eq_nan",
                    "v",
                    Domain.create(ValueSet.ofRanges(Range.greaterThan(DOUBLE, 5.0)), false)))
                    .containsExactly(finiteEqWithNan.toString())
            assertThat(splitPaths(
                    "add_files_finite_eq_nan",
                    "v",
                    Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(DOUBLE, 0.0)), false)))
                    .containsExactly(finiteEqWithNan.toString())
        }
        finally {
            tryDropTable(rangeTable)
            tryDropTable(eqTable)
        }
    }

    private fun outputDir(name: String): Path {
        val dir = getIsolatedCatalog().dataDir.parent.resolve("stats_hardening_$name")
        Files.createDirectories(dir)
        return dir
    }

    private fun writeParquet(path: Path, query: String): Path {
        val absolute = path.toAbsolutePath()
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.execute("COPY ($query) TO '$absolute' (FORMAT PARQUET)")
            }
        }
        return absolute
    }

    private fun addFiles(tableName: String, vararg paths: Path, allowMissing: Boolean = false) {
        val arrayLiteral = paths.joinToString(", ") { "'${it.toAbsolutePath()}'" }
        val allowMissingArg = if (allowMissing) ", allow_missing => true" else ""
        computeActual(
                "CALL ducklake.system.add_files(" +
                        "schema_name => 'test_schema', " +
                        "table_name => '$tableName', " +
                        "files => ARRAY[$arrayLiteral]$allowMissingArg)")
    }

    private fun storedStats(tableName: String, columnName: String): Map<String, StoredColumnStats> =
        queryStoredStats(getIsolatedCatalog(), tableName, columnName)

    private fun catalogCounts(tableName: String): CatalogCounts =
        queryCatalogCounts(getIsolatedCatalog(), tableName)

    private fun splitPaths(tableName: String, columnName: String, domain: Domain): List<String> =
        querySplitPaths(getIsolatedCatalog(), tableName, columnName, domain)

    private fun assertDuckdbCount(sql: String, expected: Long) {
        createDuckdbConnection().use { duckdb ->
            duckdb.createStatement().use { stmt ->
                stmt.executeQuery(sql).use { rs ->
                    assertThat(rs.next()).isTrue()
                    assertThat(rs.getLong(1)).`as`(sql).isEqualTo(expected)
                }
            }
        }
    }
}

internal fun queryStoredStats(
        isolated: DucklakeCatalogGenerator.IsolatedCatalog,
        tableName: String,
        columnName: String): Map<String, StoredColumnStats> {
    DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
        connection.prepareStatement(
                "SELECT f.path, s.column_size_bytes, s.value_count, s.null_count, " +
                        "s.min_value, s.max_value, s.contains_nan " +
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
                            val size = rs.getLong(2)
                            val valueCount = rs.getLong(3).takeUnless { rs.wasNull() }
                            val nullCount = rs.getLong(4).takeUnless { rs.wasNull() }
                            val minValue = rs.getString(5)
                            val maxValue = rs.getString(6)
                            val containsNan = rs.getBoolean(7).takeUnless { rs.wasNull() }
                            out[path] = StoredColumnStats(
                                    path, size, valueCount, nullCount, minValue, maxValue, containsNan)
                        }
                        return out
                    }
                }
    }
}

private data class CatalogCounts(
        val snapshotCount: Long,
        val dataFileCount: Long,
        val columnStatsCount: Long,
        val columnMappingCount: Long)

private fun queryCatalogCounts(
        isolated: DucklakeCatalogGenerator.IsolatedCatalog,
        tableName: String): CatalogCounts {
    DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
        fun scalar(sql: String): Long = connection.prepareStatement(sql).use { stmt ->
            if (sql.contains("?")) {
                stmt.setString(1, tableName)
            }
            stmt.executeQuery().use { rs ->
                check(rs.next())
                rs.getLong(1)
            }
        }
        return CatalogCounts(
                snapshotCount = scalar("SELECT count(*) FROM ducklake_snapshot"),
                dataFileCount = scalar(
                        "SELECT count(*) FROM ducklake_data_file f " +
                                "JOIN ducklake_table t ON t.table_id = f.table_id " +
                                "WHERE t.table_name = ? AND t.end_snapshot IS NULL"),
                columnStatsCount = scalar(
                        "SELECT count(*) FROM ducklake_file_column_stats s " +
                                "JOIN ducklake_table t ON t.table_id = s.table_id " +
                                "WHERE t.table_name = ? AND t.end_snapshot IS NULL"),
                columnMappingCount = scalar("SELECT count(*) FROM ducklake_column_mapping"))
    }
}

private fun querySplitPaths(
        isolated: DucklakeCatalogGenerator.IsolatedCatalog,
        tableName: String,
        columnName: String,
        domain: Domain): List<String> {
    val config = DucklakeConfig()
            .setCatalogDatabaseUrl(isolated.jdbcUrl)
            .setCatalogDatabaseUser(isolated.user)
            .setCatalogDatabasePassword(isolated.password)
            .setDataPath(isolated.dataDir.toAbsolutePath().toString())
    JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog: DucklakeCatalog ->
        val snapshotId = catalog.currentSnapshotId
        val table = catalog.getTable("test_schema", tableName, snapshotId)!!
        val column = catalog.getTableColumns(table.tableId, snapshotId).single { it.columnName == columnName }
        val handle = DucklakeColumnHandle(column.columnId, columnName, domain.type, true)
        val tableHandle = DucklakeTableHandle(
                "test_schema", tableName, table.tableId, snapshotId,
                TupleDomain.withColumnDomains(mapOf(handle to domain)), TupleDomain.all())
        val splitManager = DucklakeSplitManager(
                catalog, config, DucklakePathResolver(catalog, config), NoopSplitAffinityProvider())
        splitManager.getSplits(null, SESSION, tableHandle, mutableSetOf(), Constraint.alwaysTrue()).use { source ->
            val paths = mutableListOf<String>()
            while (!source.isFinished) {
                source.getNextBatch(1000, DynamicFilterSnapshot.EMPTY).get()
                        .forEach { paths += (it as DucklakeSplit).dataFilePath }
            }
            return paths
        }
    }
}

private fun writeEmptyDictionaryParquet(template: Path, target: Path): Path {
    val metadata = readParquetFooter(template)
    val pageBytes = ByteArrayOutputStream().apply {
        Util.writePageHeader(
                PageHeader(PageType.DICTIONARY_PAGE, 0, 0)
                        .setDictionary_page_header(DictionaryPageHeader(0, Encoding.PLAIN)),
                this)
    }.toByteArray()
    val magic = "PAR1".toByteArray(Charsets.US_ASCII)
    val out = ByteArrayOutputStream()
    out.write(magic)
    val rowGroup = metadata.row_groups[0]
    for (chunk in rowGroup.columns) {
        val dictOffset = out.size().toLong()
        out.write(pageBytes)
        chunk.setFile_offset(0L)
        chunk.meta_data
                .setCodec(CompressionCodec.UNCOMPRESSED)
                .setNum_values(0L)
                .setData_page_offset(0L)
                .setDictionary_page_offset(dictOffset)
                .setTotal_compressed_size(pageBytes.size.toLong())
                .setTotal_uncompressed_size(pageBytes.size.toLong())
                .setEncodings(listOf(Encoding.PLAIN, Encoding.RLE, Encoding.RLE_DICTIONARY))
                .unsetStatistics()
    }
    rowGroup.setNum_rows(0L)
    rowGroup.setTotal_byte_size(pageBytes.size.toLong() * rowGroup.columns.size)
    metadata.setNum_rows(0L)
    val footerBytes = ByteArrayOutputStream().apply { Util.writeFileMetaData(metadata, this) }.toByteArray()
    out.write(footerBytes)
    out.write(ByteBuffer.allocate(Int.SIZE_BYTES).order(ByteOrder.LITTLE_ENDIAN).putInt(footerBytes.size).array())
    out.write(magic)
    Files.write(target, out.toByteArray())
    return target
}

private fun writeRootOnlyParquet(target: Path, rowGroupRows: Long?): Path {
    val root = SchemaElement("root").setNum_children(0)
    val rowGroups = if (rowGroupRows != null) {
        listOf(RowGroup(emptyList(), 0L, rowGroupRows))
    }
    else {
        emptyList()
    }
    val metadata = FileMetaData(1, listOf(root), rowGroupRows ?: 0L, rowGroups)
    val magic = "PAR1".toByteArray(Charsets.US_ASCII)
    val footerBytes = ByteArrayOutputStream().apply { Util.writeFileMetaData(metadata, this) }.toByteArray()
    val out = ByteArrayOutputStream()
    out.write(magic)
    out.write(footerBytes)
    out.write(ByteBuffer.allocate(Int.SIZE_BYTES).order(ByteOrder.LITTLE_ENDIAN).putInt(footerBytes.size).array())
    out.write(magic)
    Files.write(target, out.toByteArray())
    return target.toAbsolutePath()
}

private fun writeRequiredInt32Parquet(path: Path, values: List<Int>): Path {
    val absolute = path.toAbsolutePath()
    val schema = Types.buildMessage()
            .addField(Types.required(PrimitiveTypeName.INT32).named("v"))
            .named("root")
    val blockBuilder = INTEGER.createBlockBuilder(null, values.size)
    for (v in values) {
        INTEGER.writeInt(blockBuilder, v)
    }
    Files.newOutputStream(absolute).use { out ->
        ParquetWriter(
                out,
                schema,
                mapOf(listOf("v") to INTEGER),
                ParquetWriterOptions.builder().build(),
                CompressionCodec.UNCOMPRESSED,
                "test",
                Optional.empty(),
                Optional.empty()).use { writer ->
            writer.write(Page(blockBuilder.build()))
        }
    }
    return absolute
}

internal fun writeInt64Parquet(
        path: Path,
        columnName: String = "v",
        values: List<Long>,
        required: Boolean = true): Path {
    val absolute = path.toAbsolutePath()
    val leaf = if (required) {
        Types.required(PrimitiveTypeName.INT64).named(columnName)
    }
    else {
        Types.optional(PrimitiveTypeName.INT64).named(columnName)
    }
    val schema = Types.buildMessage().addField(leaf).named("root")
    val blockBuilder = BIGINT.createBlockBuilder(null, values.size)
    for (v in values) {
        BIGINT.writeLong(blockBuilder, v)
    }
    Files.newOutputStream(absolute).use { out ->
        ParquetWriter(
                out,
                schema,
                mapOf(listOf(columnName) to BIGINT),
                ParquetWriterOptions.builder().build(),
                CompressionCodec.UNCOMPRESSED,
                "test",
                Optional.empty(),
                Optional.empty()).use { writer ->
            writer.write(Page(blockBuilder.build()))
        }
    }
    return absolute
}

internal fun writeRequiredInt64Parquet(path: Path, columnName: String = "v", values: List<Long>): Path =
    writeInt64Parquet(path, columnName, values, required = true)

internal fun writeRequiredInt64Parquet(path: Path, values: List<Long>): Path =
    writeInt64Parquet(path, "v", values, required = true)

internal fun corruptLegacyCatalogStats(
        isolated: DucklakeCatalogGenerator.IsolatedCatalog,
        tableName: String,
        filePath: String,
        nullCount: Long) {
    DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
        connection.prepareStatement(
                "UPDATE ducklake_file_column_stats " +
                        "SET value_count = 0, null_count = ?, min_value = '0', max_value = '0' " +
                        "WHERE data_file_id IN (" +
                        "  SELECT f.data_file_id FROM ducklake_data_file f " +
                        "  JOIN ducklake_table t ON t.table_id = f.table_id " +
                        "  WHERE t.table_name = ? AND f.path = ? AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL" +
                        ")").use { stmt ->
            stmt.setLong(1, nullCount)
            stmt.setString(2, tableName)
            stmt.setString(3, filePath)
            assertThat(stmt.executeUpdate()).isEqualTo(1)
        }
        connection.prepareStatement(
                "UPDATE ducklake_table_column_stats " +
                        "SET contains_null = ?, min_value = '0', max_value = '0' " +
                        "WHERE table_id IN (SELECT table_id FROM ducklake_table WHERE table_name = ? AND end_snapshot IS NULL)")
                .use { stmt ->
                    stmt.setBoolean(1, nullCount > 0)
                    stmt.setString(2, tableName)
                    stmt.executeUpdate()
                }
    }
}

private fun writeInt32ParquetWithBloomFilter(path: Path, values: IntRange): Path {
    val absolute = path.toAbsolutePath()
    val schema = Types.buildMessage()
            .addField(Types.optional(PrimitiveTypeName.INT32).named("v"))
            .named("root")
    val blockBuilder = INTEGER.createBlockBuilder(null, values.count())
    for (v in values) {
        INTEGER.writeInt(blockBuilder, v)
    }
    val options = ParquetWriterOptions.builder().setBloomFilterColumns(setOf("v")).build()
    Files.newOutputStream(absolute).use { out ->
        ParquetWriter(
                out,
                schema,
                mapOf(listOf("v") to INTEGER),
                options,
                CompressionCodec.UNCOMPRESSED,
                "test",
                Optional.empty(),
                Optional.empty()).use { writer ->
            writer.write(Page(blockBuilder.build()))
        }
    }
    return absolute
}

private fun writeInt64ParquetWithBloomFilter(path: Path, values: LongRange): Path {
    val absolute = path.toAbsolutePath()
    val schema = Types.buildMessage()
            .addField(Types.optional(PrimitiveTypeName.INT64).named("v"))
            .named("root")
    val blockBuilder = BIGINT.createBlockBuilder(null, values.count())
    for (v in values) {
        BIGINT.writeLong(blockBuilder, v)
    }
    val options = ParquetWriterOptions.builder().setBloomFilterColumns(setOf("v")).build()
    Files.newOutputStream(absolute).use { out ->
        ParquetWriter(
                out,
                schema,
                mapOf(listOf("v") to BIGINT),
                options,
                CompressionCodec.UNCOMPRESSED,
                "test",
                Optional.empty(),
                Optional.empty()).use { writer ->
            writer.write(Page(blockBuilder.build()))
        }
    }
    return absolute
}
