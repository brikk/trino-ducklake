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

import com.google.common.collect.AbstractIterator
import com.google.common.io.Closer
import com.google.common.io.MoreFiles
import com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE
import io.airlift.slice.InputStreamSliceInput
import io.airlift.slice.OutputStreamSliceOutput
import io.trino.plugin.hive.util.MergingPageIterator
import io.trino.plugin.hive.util.SortBuffer.appendPositionTo
import io.trino.spi.Page
import io.trino.spi.PageBuilder
import io.trino.spi.PageSorter
import io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES
import io.trino.spi.type.Type
import io.trino.spi.type.TypeOperators
import java.io.Closeable
import java.io.InterruptedIOException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption.CREATE_NEW
import java.nio.file.StandardOpenOption.WRITE

/** Per-sink external sort. Scratch is private worker-local storage, independent of the table filesystem. */
internal class DucklakeWriteSort(
        private val types: List<Type>,
        columns: List<DucklakeSortColumn>,
        private val pageSorter: PageSorter,
        private val createDirectory: () -> Path,
) : Closeable {
    private val sortChannels = columns.map { it.channel }
    private val sortOrders = columns.map { it.sortOrder }
    private val serde by lazy { DucklakeSpillBlockSerde(types) }
    private var pages = ArrayList<Page>()
    private var runBytes = 0L
    private var runRows = 0
    private var runCount = 0L
    private var directory: Path? = null
    private var outputBufferBytes = 0L
    private var pageBuilderBytes = 0L
    private val readers = ArrayList<RunReader>(MERGE_FAN_IN)

    val retainedBytes: Long
        get() = runBytes + outputBufferBytes + pageBuilderBytes + readers.sumOf { it.retainedBytes }

    fun append(page: Page) {
        val bytes = page.retainedSizeInBytes + indexBytes(page)
        if (page.positionCount in 2..MAX_RUN_ROWS && bytes <= MAX_RUN_BYTES) {
            addToRun(page, bytes)
        }
        else {
            appendCompactRegions(page)
        }
    }

    private fun appendCompactRegions(page: Page) {
        val rows = page.positionCount
        // Use the logical size to skip copying a region that already needs splitting.
        // copyPositions also compacts dictionaries that retain unused backing entries.
        if (rows <= MAX_RUN_ROWS && (rows == 1 || page.sizeInBytes + indexBytes(page) <= MAX_RUN_BYTES)) {
            val positions = IntArray(rows) { it }
            val compact = page.copyPositions(positions, 0, rows)
            val bytes = compact.retainedSizeInBytes + indexBytes(compact)
            if (bytes <= MAX_RUN_BYTES) {
                addToRun(compact, bytes)
                return
            }
            if (rows == 1) {
                // copyPositions can leave unused backing under nested run-length and dictionary
                // blocks. Only the typed copy of the selected row may exceed the run budget.
                val builder = PageBuilder(1, types)
                appendPositionTo(page, 0, builder)
                val row = builder.build().also(Page::compact)
                addToRun(row, row.retainedSizeInBytes + indexBytes(row))
                return
            }
        }
        val middle = rows / 2
        appendCompactRegions(page.getRegion(0, middle))
        appendCompactRegions(page.getRegion(middle, rows - middle))
    }

    private fun addToRun(page: Page, bytes: Long) {
        if (runRows != 0 && (runBytes + bytes > MAX_RUN_BYTES || runRows + page.positionCount > MAX_RUN_ROWS)) {
            spillRun()
        }
        pages.add(page)
        runBytes += bytes
        runRows += page.positionCount
    }

    private fun indexBytes(page: Page): Long =
            INDEX_BYTES_PER_ROW * page.positionCount + INDEX_BYTES_PER_PAGE_BLOCK * (1L + page.channelCount)

    fun writeSorted(output: (Page) -> Unit) {
        if (runCount == 0L) {
            if (runRows != 0) sortRun(output)
            return
        }
        if (runRows != 0) spillRun()

        // Runs are numbered consecutively within each pass. No in-memory index of all run files
        // is needed. Each merge releases its readers before the next group and removes its inputs
        // after closing the new run.
        var pass = 0
        var count = runCount
        while (count > MERGE_FAN_IN) {
            var first = 0L
            var nextCount = 0L
            while (first < count) {
                val inputs = runPaths(pass, first, count)
                writeRun(runPath(pass + 1, nextCount++)) { writePage -> merge(inputs, writePage) }
                inputs.forEach(Files::delete)
                first += inputs.size
            }
            pass++
            count = nextCount
        }
        merge(runPaths(pass, 0, count), output)
    }

    override fun close() {
        clearRun()
        directory?.let {
            MoreFiles.deleteRecursively(it, ALLOW_INSECURE)
            directory = null
        }
        runCount = 0
    }

    private fun spillRun() {
        if (directory == null) directory = createDirectory()
        writeRun(runPath(0, runCount), ::sortRun)
        runCount = Math.incrementExact(runCount)
    }

    private fun sortRun(output: (Page) -> Unit) {
        checkInterrupted()
        pageBuilderBytes = PAGE_BUILDER_RESERVE
        try {
            val sorted = pageSorter.sort(types, pages, sortChannels, sortOrders, runRows)
            drain(sorted, output)
        }
        finally {
            pageBuilderBytes = 0
            clearRun()
        }
    }

    private fun clearRun() {
        pages = ArrayList()
        runBytes = 0
        runRows = 0
    }

    private fun runPath(pass: Int, number: Long): Path = checkNotNull(directory).resolve("run-$pass-$number")

    private fun runPaths(pass: Int, first: Long, count: Long): List<Path> =
            List(minOf(count - first, MERGE_FAN_IN.toLong()).toInt()) { runPath(pass, first + it) }

    private fun writeRun(path: Path, producer: ((Page) -> Unit) -> Unit) {
        OutputStreamSliceOutput(Files.newOutputStream(path, CREATE_NEW, WRITE)).use { output ->
            outputBufferBytes = output.retainedSize
            try {
                producer { page ->
                    output.writeInt(page.positionCount)
                    for (channel in types.indices) {
                        serde.writeBlock(output, page.getBlock(channel))
                    }
                }
                output.writeInt(0)
            }
            finally {
                outputBufferBytes = 0
            }
        }
    }

    private fun merge(inputs: List<Path>, output: (Page) -> Unit) {
        pageBuilderBytes = PAGE_BUILDER_RESERVE
        try {
            Closer.create().use { closer ->
                for (path in inputs) {
                    readers.add(closer.register(RunReader(path)))
                }
                val iterators = ArrayList<Iterator<Page>>(readers)
                val merged = MergingPageIterator(iterators, types, sortChannels, sortOrders, typeOperators)
                drain(merged, output)
            }
        }
        finally {
            readers.clear()
            pageBuilderBytes = 0
        }
    }

    private fun drain(iterator: Iterator<Page>, output: (Page) -> Unit) {
        while (iterator.hasNext()) {
            checkInterrupted()
            val page = iterator.next()
            // Estimate the space of Trino's internal page builder and its current output,
            // including the case where a single large value exceeds the normal page target.
            pageBuilderBytes = maxOf(pageBuilderBytes, 2 * page.retainedSizeInBytes)
            output(page)
        }
    }

    private inner class RunReader(path: Path) : AbstractIterator<Page>(), Closeable {
        private val input = InputStreamSliceInput(Files.newInputStream(path))
        private var pageBytes = 0L
        private var previousPageBytes = 0L

        // The merge can still reference the preceding page while advancing this iterator.
        val retainedBytes: Long
            get() = input.retainedSize + pageBytes + previousPageBytes

        override fun computeNext(): Page? {
            checkInterrupted()
            val rows = input.readInt()
            if (rows == 0) {
                check(!input.isReadable) { "Unexpected data after the end of a sorted spill run" }
                return endOfData()
            }
            val blocks = Array(types.size) { serde.readBlock(input) }
            check(rows > 0 && blocks.all { it.positionCount == rows }) { "Invalid sorted spill page: $rows rows" }
            val page = Page(rows, *blocks)
            previousPageBytes = pageBytes
            pageBytes = page.retainedSizeInBytes
            return page
        }

        override fun close() = input.close()
    }

    companion object {
        private const val MAX_RUN_BYTES = 8L * 1024 * 1024
        private const val MAX_RUN_ROWS = 64 * 1024
        private const val MERGE_FAN_IN = 4
        private const val INDEX_BYTES_PER_ROW = 8L
        private const val INDEX_BYTES_PER_PAGE_BLOCK = 16L
        private const val PAGE_BUILDER_RESERVE = 2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES
        private val typeOperators = TypeOperators()

        private fun checkInterrupted() {
            if (Thread.currentThread().isInterrupted) throw InterruptedIOException("Sorted write was interrupted")
        }
    }
}
