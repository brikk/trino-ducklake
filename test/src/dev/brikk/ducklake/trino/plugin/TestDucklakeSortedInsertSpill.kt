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

import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import io.airlift.json.JsonCodec
import io.airlift.slice.Slices.allocate
import io.airlift.slice.Slices.utf8Slice
import io.airlift.units.DataSize
import io.airlift.units.DataSize.Unit.KILOBYTE
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.local.LocalFileSystem
import io.trino.plugin.hive.parquet.ParquetWriterConfig
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.spi.TrinoException
import io.trino.spi.block.ArrayBlock
import io.trino.spi.block.Block
import io.trino.spi.block.DictionaryBlock
import io.trino.spi.block.MapBlockBuilder
import io.trino.spi.block.RunLengthEncodedBlock
import io.trino.spi.block.VariableWidthBlock
import io.trino.spi.connector.SortOrder.ASC_NULLS_LAST
import io.trino.spi.connector.SortOrder.DESC_NULLS_FIRST
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.MapType
import io.trino.spi.type.Type
import io.trino.spi.type.TypeOperators
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.testing.TestingConnectorContext
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.IOException
import java.io.UncheckedIOException
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.sql.ResultSet
import java.util.Optional

class TestDucklakeSortedInsertSpill {
    @TempDir
    lateinit var directory: Path
    private val scratch: Path
        get() = directory.resolve("spill")

    @Test
    fun largeInsertKeepsBoundedSortMemoryAndWritesExactRowsInPhysicalOrder() {
        val sink = newSink()
        var inputBytes = 0L
        var peakBytes = 0L
        try {
            for (pageNumber in 0 until PAGE_COUNT) {
                val page = inputPage(pageNumber)
                inputBytes += page.retainedSizeInBytes
                sink.appendPage(page).join()
                peakBytes = maxOf(peakBytes, sink.memoryUsage)
            }
            assertThat(inputBytes).isGreaterThan(40 * MIB)
            assertThat(peakBytes).`as`("peak retained sort memory before finish").isLessThanOrEqualTo(8 * MIB)
            // More than one merge group; an implementation that only merges a single group
            // can pass the buffering assertion but will lose rows or break their order.
            Files.list(scratch).use { runs -> assertThat(runs.count()).isGreaterThan(4) }
            val writerFactory = sink.parquetWriterFactory
            var replayBytes = 0L
            sink.parquetWriterFactory = { stream, schema, primitives ->
                replayBytes = maxOf(replayBytes, sink.memoryUsage)
                writerFactory(stream, schema, primitives)
            }
            val fragments = sink.finish().join().map { codec.fromJson(it.bytes) }
            assertThat(replayBytes).isBetween(1 * MIB, 24 * MIB)
            assertThat(fragments.size).isGreaterThan(1)
            assertThat(scratch).doesNotExist()
            assertThat(sink.memoryUsage).isZero()
            assertPhysicalRows(fragments, PAGE_COUNT * ROWS_PER_PAGE)
        }
        finally {
            sink.abort()
        }
    }

    @Test
    fun emptyAndSmallSortedInsertsNeverCreateScratch() {
        val empty = newSink()
        assertThat(empty.finish().join()).isEmpty()
        assertThat(empty.memoryUsage).isZero()
        assertThat(scratch).doesNotExist()

        val small = newSink()
        small.appendPage(inputPage(0)).join()
        val fragments = small.finish().join().map { codec.fromJson(it.bytes) }
        assertThat(fragments).hasSize(1)
        assertThat(small.memoryUsage).isZero()
        assertThat(scratch).doesNotExist()
        assertPhysicalRows(fragments, ROWS_PER_PAGE)
    }

    @Test
    fun oversizedRowsRetainOnlyTheBufferedRow() {
        val valueBytes = (64 * MIB).toInt()
        val data = allocate(2 * valueBytes)
        val block = VariableWidthBlock(2, data, intArrayOf(0, valueBytes, 2 * valueBytes), Optional.empty())

        newSort(VARCHAR).use { sort ->
            sort.append(Page(block))
            assertThat(scratch).isDirectory()
            assertThat(sort.retainedBytes).isBetween(64 * MIB, 65 * MIB)
        }
        assertThat(scratch).doesNotExist()
    }

    @Test
    fun smallSingletonViewDoesNotRetainAnOversizedUnselectedValue() {
        for (backingMiB in listOf(4, 64)) {
            val block = largeBackingWithSmallValues(backingMiB).getRegion(1, 1)
            assertThat(block.retainedSizeInBytes).isGreaterThan(backingMiB * MIB)

            newSort(VARCHAR).use { sort ->
                sort.append(Page(block))
                assertThat(sort.retainedBytes).isLessThan(MIB)
                assertThat(sortedSmallValues(sort)).containsExactly("a")
            }
            assertThat(scratch).doesNotExist()
        }
    }

    @Test
    fun smallDictionaryRunDoesNotRetainUnselectedBackingStorage() {
        val values = largeBackingWithSmallValues(64)
        val dictionary = DictionaryBlock.create(3, values, intArrayOf(2, 1, 1))
        assertThat(dictionary.retainedSizeInBytes).isGreaterThan(64 * MIB)

        newSort(VARCHAR).use { sort ->
            sort.append(Page(dictionary))
            assertThat(sort.retainedBytes).isLessThan(MIB)
            assertThat(sortedSmallValues(sort)).containsExactly("a", "a", "b")
        }
        assertThat(scratch).doesNotExist()
    }

    @Test
    fun smallNestedSingletonDetachesRunLengthDictionaryBacking() {
        val block = nestedArrayView()
        assertThat(readNestedArray(block, 0)).isEqualTo(nestedValue)
        assertThat(block.retainedSizeInBytes).isGreaterThan(64 * MIB)

        newSort(BIGINT, nestedArrayType).use { sort ->
            sort.append(Page(longBlock(7), block))
            assertThat(sort.retainedBytes).isLessThan(MIB)
            assertThat(sortedNestedRows(sort)).containsExactly(7L to nestedValue)
        }
        assertThat(scratch).doesNotExist()
    }

    @Test
    fun repeatedNestedRowsFitInOneRunAndKeepNullsAndOrder() {
        val rowCount = 64
        val ids = (rowCount - 1 downTo 0).map(Int::toLong).toLongArray()
        val rows = nestedArrayView().copyWithAppendedNull()
        val dictionary = DictionaryBlock.create(rowCount, rows, IntArray(rowCount) { nestedRowIndex(ids[it]) })
        val expected = ids.sorted().map { id -> id to if (nestedRowIndex(id) == 1) null else nestedValue }

        newSort(BIGINT, nestedArrayType).use { sort ->
            sort.append(Page(longBlock(*ids), dictionary))
            assertThat(sort.retainedBytes).isLessThan(MIB)
            assertThat(scratch).doesNotExist()
            assertThat(sortedNestedRows(sort)).containsExactlyElementsOf(expected)
        }
        assertThat(scratch).doesNotExist()
    }

    private fun nestedArrayView(): ArrayBlock {
        val values = largeBackingWithSmallValues(64).copyWithAppendedNull()
        // The large VARCHAR is not selected. The duplicate ID makes the inner
        // dictionary represent a genuine view rather than a contiguous copy.
        val dictionary = DictionaryBlock.create(4, values, intArrayOf(1, 3, 2, 1))
        val inner = ArrayBlock.fromElementBlock(1, Optional.empty(), intArrayOf(0, 4), dictionary)
        val repeated = RunLengthEncodedBlock.create(inner, 2)
        return ArrayBlock.fromElementBlock(1, Optional.empty(), intArrayOf(0, 2), repeated)
    }

    private fun sortedNestedRows(sort: DucklakeWriteSort): List<Pair<Long, List<List<String?>?>?>> = buildList {
        sort.writeSorted { page ->
            for (position in 0 until page.positionCount) {
                add(BIGINT.getLong(page.getBlock(0), position) to readNestedArray(page.getBlock(1), position))
            }
        }
    }

    private fun readNestedArray(block: Block, position: Int): List<List<String?>?>? {
        if (block.isNull(position)) return null
        val arrays = nestedArrayType.getObject(block, position)
        return List(arrays.positionCount) { index ->
            if (arrays.isNull(index)) null else {
                val strings = innerArrayType.getObject(arrays, index)
                List(strings.positionCount) {
                    if (strings.isNull(it)) null else VARCHAR.getSlice(strings, it).toStringUtf8()
                }
            }
        }
    }

    private fun longBlock(vararg values: Long): Block {
        val builder = BIGINT.createFixedSizeBlockBuilder(values.size)
        values.forEach { BIGINT.writeLong(builder, it) }
        return builder.build()
    }

    private fun nestedRowIndex(id: Long): Int = if (id % 3 == 0L) 1 else 0

    private fun sortedSmallValues(sort: DucklakeWriteSort): List<String> = buildList {
        sort.writeSorted { page ->
            val block = page.getBlock(0)
            for (position in 0 until page.positionCount) {
                add(VARCHAR.getSlice(block, position).toStringUtf8())
            }
        }
    }

    private fun largeBackingWithSmallValues(backingMiB: Int): VariableWidthBlock {
        val largeValueBytes = (backingMiB * MIB).toInt()
        val data = allocate(largeValueBytes + 2)
        data.setByte(largeValueBytes, 'a'.code)
        data.setByte(largeValueBytes + 1, 'b'.code)
        return VariableWidthBlock(
                3, data, intArrayOf(0, largeValueBytes, largeValueBytes + 1, largeValueBytes + 2), Optional.empty())
    }

    private fun newSort(vararg types: Type): DucklakeWriteSort =
            DucklakeWriteSort(types.toList(), listOf(DucklakeSortColumn(0, ASC_NULLS_LAST)),
                    TestingConnectorContext().pageSorter) { Files.createDirectory(scratch) }

    @Test
    fun abortRemovesSpillWithoutOpeningOutputAndCanBeRepeated() {
        val fs = FailureTrackingFileSystem()
        val sink = newSink(fs, "memory:///table")
        appendUntilSpilled(sink)

        repeat(2) { sink.abort() }

        assertThat(scratch).doesNotExist()
        assertThat(sink.memoryUsage).isZero()
        assertThat(fs.openedOutputs).isEmpty()
    }

    @Test
    fun spillWriteFailureCleansUpAlreadyWrittenRuns() {
        val fs = FailureTrackingFileSystem()
        val sink = newSink(fs, "memory:///table")
        appendUntilSpilled(sink)
        Files.createDirectory(scratch.resolve("run-0-1"))

        assertThatThrownBy { repeat(PAGES_TO_SPILL) { sink.appendPage(inputPage(it)).join() } }
                .isInstanceOf(UncheckedIOException::class.java)
                .hasCauseInstanceOf(IOException::class.java)

        assertThat(scratch).doesNotExist()
        assertThat(sink.memoryUsage).isZero()
        assertThat(fs.openedOutputs).isEmpty()
    }

    @Test
    fun invalidDateIsRejectedBeforeBufferingAndCleansUpPreviouslySpilledRows() {
        val fs = FailureTrackingFileSystem()
        val sink = newSink(fs, "memory:///table")
        appendUntilSpilled(sink)

        assertThatThrownBy { sink.appendPage(inputPage(PAGES_TO_SPILL, invalidDate = true)).join() }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())
                }

        assertThat(scratch).doesNotExist()
        assertThat(sink.memoryUsage).isZero()
        assertThat(fs.openedOutputs).isEmpty()
    }

    @Test
    fun failedReplayCleansUpSpillAndAbortsUnfinishedParquetStream() {
        val fs = FailureTrackingFileSystem()
        val sink = newSink(fs, "memory:///table")
        appendUntilSpilled(sink)
        val failure = IOException("Parquet output write failed")
        fs.writeFailure = failure

        assertThatThrownBy { sink.finish() }.hasRootCause(failure)

        assertThat(scratch).doesNotExist()
        assertThat(sink.memoryUsage).isZero()
        val output = fs.openedOutputs.single()
        if (DucklakeTrinoApi.supportsOutputStreamAbort) {
            assertThat(fs.abortedOutputs).containsExactly(output)
            assertThat(fs.closedOutputs).isEmpty()
            assertThat(fs.newInputFile(output).exists()).isFalse()
        }
        else {
            assertThat(fs.closedOutputs).containsExactly(output)
        }
        sink.abort()
    }

    private fun appendUntilSpilled(sink: DucklakePageSink) {
        repeat(PAGES_TO_SPILL) { sink.appendPage(inputPage(it)).join() }
        assertThat(scratch).isDirectory()
    }

    private fun assertPhysicalRows(fragments: List<DucklakeWriteFragment>, rowCount: Int) {
        val expected = (0 until rowCount)
                .sortedWith(compareBy<Int> { group(it) ?: Int.MAX_VALUE }.thenByDescending { it })
                .iterator()
        DriverManager.getConnection("jdbc:duckdb:").use { connection ->
            connection.createStatement().use { statement ->
                for (fragment in fragments) {
                    val path = directory.resolve("table").resolve(fragment.path)
                    val sql = """
                        SELECT grp, id, payload, date_diff('day', DATE '1970-01-01', attrs[1]), flag
                        FROM read_parquet('$path', file_row_number=true)
                        ORDER BY file_row_number
                    """.trimIndent()
                    statement.executeQuery(sql).use { assertFileRows(it, expected) }
                }
            }
        }
        assertThat(expected.hasNext()).isFalse()
    }

    private fun assertFileRows(rows: ResultSet, expected: Iterator<Int>) {
        while (rows.next()) {
            val id = expected.next()
            assertThat(rows.getObject(1)).isEqualTo(group(id)?.toLong())
            assertThat(rows.getLong(2)).isEqualTo(id.toLong())
            assertThat(rows.getString(3)).isEqualTo(payload(id))
            assertThat(rows.getObject(4)).isEqualTo(epochDay(id).toLong())
            // This nullable BOOLEAN payload crosses the actual spill and merge path on both targets.
            assertThat(rows.getObject(5)).isEqualTo(flag(id))
        }
    }

    private fun newSink(
            fileSystem: TrinoFileSystem = LocalFileSystem(directory),
            tablePath: String = "local:///table",
    ): DucklakePageSink {
        val handle = DucklakeWritableTableHandle(
                "main", "t", 1L,
                listOf(DucklakeColumnHandle(1L, "grp", BIGINT, false),
                        DucklakeColumnHandle(2L, "id", BIGINT, true),
                        DucklakeColumnHandle(3L, "payload", VARCHAR, true),
                        DucklakeColumnHandle(4L, "attrs", attributesType, true),
                        DucklakeColumnHandle(7L, "flag", BOOLEAN, false)),
                listOf(DucklakeColumn(5L, 1L, null, 1L, 0L, "key", "int64", false, 4L),
                        DucklakeColumn(6L, 1L, null, 1L, 1L, "value", "date", true, 4L)),
                tablePath, Optional.empty(), DucklakeTemporalPartitionEncoding.CALENDAR, "parquet",
                listOf(DucklakeSortColumn(0, ASC_NULLS_LAST), DucklakeSortColumn(1, DESC_NULLS_FIRST)))
        val context = TestingConnectorContext()
        return DucklakePageSink(
                handle, fileSystem, codec, ParquetWriterConfig().setRowGroupSize(DataSize.of(256, KILOBYTE)), "test",
                context.pageIndexerFactory, context.pageSorter).apply {
            createSortSpillDirectory = { Files.createDirectory(scratch) }
        }
    }

    private fun inputPage(pageNumber: Int, invalidDate: Boolean = false): Page {
        val groups = BIGINT.createFixedSizeBlockBuilder(ROWS_PER_PAGE)
        val ids = BIGINT.createFixedSizeBlockBuilder(ROWS_PER_PAGE)
        val payloads = VARCHAR.createBlockBuilder(null, ROWS_PER_PAGE, PAYLOAD_BYTES)
        val attributes = attributesType.createBlockBuilder(null, ROWS_PER_PAGE) as MapBlockBuilder
        val flags = BOOLEAN.createFixedSizeBlockBuilder(ROWS_PER_PAGE)
        for (position in 0 until ROWS_PER_PAGE) {
            val id = pageNumber * ROWS_PER_PAGE + position
            val group = group(id)
            if (group == null) groups.appendNull() else BIGINT.writeLong(groups, group.toLong())
            BIGINT.writeLong(ids, id.toLong())
            VARCHAR.writeSlice(payloads, utf8Slice(payload(id)))
            val flag = flag(id)
            if (flag == null) flags.appendNull() else BOOLEAN.writeBoolean(flags, flag)
            attributes.buildEntry<RuntimeException> { keys, values ->
                BIGINT.writeLong(keys, 1)
                val days = if (invalidDate && position == 0) Int.MAX_VALUE else epochDay(id)
                DATE.writeLong(values, days.toLong())
            }
        }
        return Page(groups.build(), ids.build(), payloads.build(), attributes.build(), flags.build())
    }

    private fun group(id: Int): Int? = (id % 17).takeUnless { it == 0 }

    private fun payload(id: Int): String = id.toString().padEnd(PAYLOAD_BYTES, 'x')

    private fun epochDay(id: Int): Int = id % 365 - 180

    private fun flag(id: Int): Boolean? = when (id % 3) {
        0 -> true
        1 -> false
        else -> null
    }

    companion object {
        private const val MIB = 1024L * 1024
        private const val PAGE_COUNT = 128
        private const val PAGES_TO_SPILL = 32
        private const val ROWS_PER_PAGE = 1024
        private const val PAYLOAD_BYTES = 320
        private val innerArrayType = ArrayType(VARCHAR)
        private val nestedArrayType = ArrayType(innerArrayType)
        private val nestedValue = List(2) { listOf("a", null, "b", "a") }
        private val attributesType = MapType(BIGINT, DATE, TypeOperators())
        private val codec = JsonCodec.jsonCodec(DucklakeWriteFragment::class.java)
    }
}
