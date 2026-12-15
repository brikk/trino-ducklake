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

import com.sun.management.ThreadMXBean
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import io.airlift.json.JsonCodec
import io.airlift.slice.Slice
import io.airlift.slice.Slices.utf8Slice
import io.airlift.units.DataSize
import io.trino.filesystem.Location
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.filesystem.TrinoFileSystem
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.parquet.writer.ParquetWriter
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.spi.Page
import io.trino.spi.block.RunLengthEncodedBlock
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorMergeSink.DELETE_OPERATION_NUMBER
import io.trino.spi.connector.ConnectorMergeSink.INSERT_OPERATION_NUMBER
import io.trino.spi.connector.ConnectorMergeSink.UPDATE_INSERT_OPERATION_NUMBER
import io.trino.spi.connector.ConnectorPageSink
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.apache.parquet.format.FileMetaData
import org.apache.parquet.format.CompressionCodec
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.roaringbitmap.RoaringBitmap
import java.io.IOException
import java.io.UncheckedIOException
import java.lang.management.ManagementFactory
import java.lang.reflect.Proxy
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.Optional
import java.util.concurrent.CompletableFuture
import java.util.zip.CRC32

class TestDucklakeMergeFailures {
    @Test
    fun largeDeleteRetainsCompactPositions() {
        val memory = mutableListOf<Long>()
        val sink = Fixture(recordCount = 100_000).sink(reportMemory = { memory.add(it) })
        storeLargeDelete(sink)
        assertThat(memory.max()).isLessThan(64L * 1024)
        sink.abort()
    }

    @Test
    fun largeDeleteWritesOrderedBoundedPagesToOneFile() {
        val fixture = Fixture(recordCount = 100_000)
        val fs = MemoryFileSystem()
        val sink = fixture.sink(fileSystem = fs)
        val chunks = mutableListOf<Int>()
        var next = 0L
        observeDeletePages(sink) { page ->
            chunks.add(page.positionCount)
            for (position in 0 until page.positionCount) {
                assertThat(BIGINT.getLong(page.getBlock(1), position)).isEqualTo(next)
                next += 2
            }
        }
        storeLargeDelete(sink)
        val tagged = DucklakeMergeFragment.fromSlice(sink.finish().get().single())
        val fragment = fixture.deleteCodec.fromJson(tagged.payload)
        assertThat(chunks).hasSizeGreaterThan(1).allSatisfy { assertThat(it).isBetween(1, 8192) }
        assertThat(chunks.sum()).isEqualTo(50_000)
        assertThat(fragment.deleteCount).isEqualTo(50_000L)
        assertThat(fragment.newDeleteCount).isEqualTo(50_000L)
        val positions = DucklakeDeleteFileReader.readPositions(fs, "memory:///table/${fragment.path}", 0,
            ParquetReaderConfig().toParquetReaderOptions(), FileFormatDataSourceStats())
        assertThat(positions.values).containsExactlyElementsOf(0L.until(100_000L).step(2).asIterable())
    }

    @Test
    fun failureAfterFirstDeleteChunkAbortsUnfinishedOutputAndBothChildren() {
        val fixture = Fixture(recordCount = 100_000)
        val fs = FailureTrackingFileSystem()
        val aborted = mutableListOf<String>()
        val memory = mutableListOf<Long>()
        val sink = fixture.sink(fileSystem = fs,
            insert = fixture.pageSink(abort = { aborted.add("insert") }) { error("must not finish") },
            lineage = fixture.pageSink(abort = { aborted.add("lineage") }) { error("must not finish") },
            reportMemory = { memory.add(it) })
        val failure = IOException("second delete chunk failed")
        var writes = 0
        observeDeletePages(sink) { if (++writes == 2) throw failure }
        storeLargeDelete(sink)
        assertThatThrownBy { sink.finish() }.isInstanceOf(UncheckedIOException::class.java).hasCause(failure)
        sink.abort()
        assertThat(writes).isEqualTo(2)
        assertThat(aborted).containsExactly("lineage", "insert")
        assertThat(memory.last()).isZero()
        val opened = fs.openedOutputs.single()
        assertThat(fs.deleted).isEmpty()
        if (DucklakeTrinoApi.supportsOutputStreamAbort) {
            assertThat(fs.abortedOutputs).containsExactly(opened)
            assertThat(fs.closedOutputs).isEmpty()
            assertThat(fs.newInputFile(opened).exists()).isFalse()
        } else {
            assertThat(fs.closedOutputs).containsExactly(opened)
        }
    }

    @Test
    fun cumulativeDeleteUnionsLegacyAndPuffinOffsetsWithoutNarrowingToInt() {
        val high = 1L shl 32
        val fs = MemoryFileSystem()
        val legacy = Location.of("memory:///table/legacy.parquet")
        val puffin = Location.of("memory:///table/prior.puffin")
        val schema = ParquetSchemaConverter(listOf(BIGINT), listOf("row_id"), false, false)
        val rows = BIGINT.createFixedSizeBlockBuilder(2)
        BIGINT.writeLong(rows, 102L)
        BIGINT.writeLong(rows, 100 + high)
        ParquetWriter(fs.newOutputFile(legacy).create(), schema.messageType, schema.primitiveTypes,
            ParquetWriterOptions.builder().build(), CompressionCodec.ZSTD, "test", Optional.empty(), Optional.empty())
            .use { it.write(Page(rows.build())) }
        fs.newOutputFile(puffin).create().use {
            DucklakePuffinDeleteWriter.writeBlob(DucklakeLongSet.copyOf(listOf(2L, high + 1)), it)
        }

        val fixture = Fixture(recordCount = high + 10, rowIdStart = 100, priorDeletes = listOf(legacy.toString(), puffin.toString()))
        for (writeDeletionVectors in listOf(false, true)) {
            val sink = fixture.sink(fileSystem = fs, writeDeletionVectors = writeDeletionVectors)
            for (position in listOf(high + 2, high, 1L, high + 2)) sink.storeMergedRows(deletePage(position))
            val tagged = DucklakeMergeFragment.fromSlice(sink.finish().get().single())
            val fragment = fixture.deleteCodec.fromJson(tagged.payload)
            val path = "memory:///table/${fragment.path}"
            val positions = if (writeDeletionVectors) {
                DucklakePuffinDeleteReader.readDeletedPositions(fs.newInputFile(Location.of(path)))
            } else {
                DucklakeDeleteFileReader.readPositions(fs, path, 0,
                    ParquetReaderConfig().toParquetReaderOptions(), FileFormatDataSourceStats()).values
            }
            assertThat(positions).containsExactly(1L, 2L, high, high + 1, high + 2)
            assertThat(fragment.deleteCount).isEqualTo(5L)
            assertThat(fragment.newDeleteCount).isEqualTo(2L)
        }
    }

    @Test
    fun oneNewDeleteDoesNotExpandABillionPositionPuffinRun() {
        val runEnd = 1L shl 30
        val prior = Location.of("memory:///table/large-prior.puffin")
        val fs = MemoryFileSystem()
        val run = RoaringBitmap().apply { add(0L, runEnd) }
        val checkedSize = 16 + run.serializedSizeInBytes()
        val blob = ByteBuffer.allocate(checkedSize + 8)
        // Seed an existing wire-format vector directly, independent of the writer under test.
        blob.putInt(checkedSize).putInt(0xd1d33964.toInt())
        blob.order(ByteOrder.LITTLE_ENDIAN).putLong(1L).putInt(0)
        run.serialize(blob)
        val crc = CRC32().apply { update(blob.array(), 4, checkedSize) }
        blob.order(ByteOrder.BIG_ENDIAN).putInt(crc.value.toInt())
        fs.newOutputFile(prior).create().use { it.write(blob.array()) }

        val memory = mutableListOf<Long>()
        val fixture = Fixture(recordCount = runEnd + 3, priorDeletes = listOf(prior.toString()))
        val sink = fixture.sink(fileSystem = fs, writeDeletionVectors = true, reportMemory = { memory.add(it) })
        sink.storeMergedRows(deletePage(runEnd + 1))
        // The entire finish path is synchronous. Total allocations also bound the temporary peak.
        val allocations = (ManagementFactory.getThreadMXBean() as ThreadMXBean)
        allocations.isThreadAllocatedMemoryEnabled = true
        val thread = Thread.currentThread().threadId()
        val before = allocations.getThreadAllocatedBytes(thread)
        val result = sink.finish().get()
        val allocated = allocations.getThreadAllocatedBytes(thread) - before
        assertThat(allocated).`as`("bytes allocated by cumulative Puffin finish").isBetween(1L, 32L * 1024 * 1024)
        assertThat(memory.max()).isLessThan(8L * 1024 * 1024)
        assertThat(memory.last()).isZero()

        val tagged = DucklakeMergeFragment.fromSlice(result.single())
        val fragment = fixture.deleteCodec.fromJson(tagged.payload)
        assertThat(fragment.deleteCount).isEqualTo(runEnd + 1)
        assertThat(fragment.newDeleteCount).isEqualTo(1L)
        assertThat(fragment.fileSizeBytes).isLessThan(256L * 1024)
        val path = Location.of("memory:///table/${fragment.path}")
        assertThat(fs.newInputFile(path).length()).isEqualTo(fragment.fileSizeBytes)
        val actual = DucklakePuffinDeleteReader.readDeletedPositions(fs.newInputFile(path))
        val expected = DucklakeLongSet().apply {
            addRange(0, runEnd)
            addLong(runEnd + 1)
        }
        assertThat(actual.longCardinality).isEqualTo(runEnd + 1)
        assertThat(expected.subtract(actual).isEmpty()).isTrue()
        assertThat(actual.containsLong(runEnd)).isFalse()
    }

    @Test
    fun puffinFailureAfterWritingOneBufferAbortsTheStream() {
        val fs = FailureTrackingFileSystem()
        val failure = IOException("second Puffin buffer failed")
        var writes = 0
        fs.writeFailureFor = { if (++writes == 2) failure else null }
        val memory = mutableListOf<Long>()
        val sink = Fixture(recordCount = 100_000).sink(
            fileSystem = fs, writeDeletionVectors = true, reportMemory = { memory.add(it) })
        storeLargeDelete(sink)

        assertThatThrownBy { sink.finish() }.isInstanceOf(UncheckedIOException::class.java).hasCause(failure)
        sink.abort()
        assertThat(writes).isEqualTo(2)
        assertThat(memory.last()).isZero()
        val opened = fs.openedOutputs.single()
        assertThat(fs.deleted).isEmpty()
        if (DucklakeTrinoApi.supportsOutputStreamAbort) {
            assertThat(fs.abortedOutputs).containsExactly(opened)
            assertThat(fs.closedOutputs).isEmpty()
            assertThat(fs.newInputFile(opened).exists()).isFalse()
        } else {
            assertThat(fs.closedOutputs).containsExactly(opened)
        }
    }

    private fun storeLargeDelete(sink: DucklakeMergeSink) {
        for (start in 100_000L downTo 2_000L step 2_000) {
            val positions = BIGINT.createBlockBuilder(null, 1000)
            for (position in start - 2 downTo start - 2000 step 2) BIGINT.writeLong(positions, position)
            sink.storeMergedRows(Page(
                RunLengthEncodedBlock.create(BIGINT.createNullBlock(), 1000),
                RunLengthEncodedBlock.create(writeNativeValue(TINYINT, DELETE_OPERATION_NUMBER.toLong()), 1000),
                RunLengthEncodedBlock.create(writeNativeValue(INTEGER, 0L), 1000),
                DucklakeMergeRowId.block(7, positions.build())))
        }
        sink.storeMergedRows(deletePage()) // duplicate the first position
    }

    private fun observeDeletePages(sink: DucklakeMergeSink, onWrite: (Page) -> Unit) {
        sink.deleteParquetWriterFactory = { stream, schema, types ->
            object : ParquetWriter(stream, schema, types, ParquetWriterOptions.builder().build(),
                CompressionCodec.ZSTD, "test", Optional.empty(), Optional.empty()) {
                override fun write(page: Page) {
                    onWrite(page)
                    super.write(page)
                }
            }
        }
    }

    @Test
    fun footerSerializationFailureDoesNotBecomeZero() {
        assertThatThrownBy { Fixture().sink().footerSizeOf(FileMetaData()) }
            .isInstanceOfSatisfying(TrinoException::class.java) {
                assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                assertThat(it.cause).isInstanceOf(IOException::class.java)
            }
            .hasMessageContaining("delete file Parquet footer")
    }

    @Test
    fun dataFileFooterSerializationFailureDoesNotBecomeZero() {
        assertThatThrownBy { parquetFooterSize(FileMetaData(), "data file") }
            .isInstanceOfSatisfying(TrinoException::class.java) {
                assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                assertThat(it.cause).isInstanceOf(IOException::class.java)
            }
            .hasMessageContaining("data file Parquet footer")
    }

    @Test
    fun directAndFutureTrinoFailuresArePreserved() {
        val fixture = Fixture()
        val failure = TrinoException(NOT_SUPPORTED, "insert rejected")
        assertThatThrownBy { fixture.sink { throw failure }.finish() }.isSameAs(failure)
        assertThatThrownBy { fixture.sink { CompletableFuture.failedFuture(failure) }.finish() }.isSameAs(failure)
        val lineage = fixture.pageSink { CompletableFuture.failedFuture(failure) }
        assertThatThrownBy { fixture.sink(lineage = lineage).finish() }.isSameAs(failure)
    }

    @Test
    fun nonTrinoInsertFailuresHaveAnErrorCodeAndOriginalCause() {
        val fixture = Fixture()
        val failure = IllegalStateException("writer failed")
        for (finish in listOf<() -> CompletableFuture<Collection<Slice>>>(
            { throw failure }, { CompletableFuture.failedFuture(failure) })) {
            assertThatThrownBy { fixture.sink(finish = finish).finish() }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                }
                .hasCause(failure)
        }
    }

    @Test
    fun interruptedInsertFinishKeepsTheInterruptFlag() {
        val sink = Fixture().sink { CompletableFuture() }
        Thread.currentThread().interrupt()
        try {
            assertThatThrownBy { sink.finish() }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                    assertThat(it.cause).isInstanceOf(InterruptedException::class.java)
                }
            assertThat(Thread.currentThread().isInterrupted).isTrue()
        }
        finally {
            Thread.interrupted()
        }
    }

    @Test
    fun sinkTagsDeletesAndBothInsertSinks() {
        val fixture = Fixture()
        val insert = fixture.writeCodec.toJson(fixture.insert)
        val sink = fixture.sink(
            lineage = fixture.pageSink { CompletableFuture.completedFuture(listOf(utf8Slice(insert))) },
            finish = { CompletableFuture.completedFuture(listOf(utf8Slice(insert))) })
        sink.storeMergedRows(Page(
            BIGINT.createNullBlock(),
            writeNativeValue(TINYINT, DELETE_OPERATION_NUMBER.toLong()),
            writeNativeValue(INTEGER, 0L),
            DucklakeMergeRowId.block(7, writeNativeValue(BIGINT, 0L))))

        val fragments = sink.finish().get()
        assertThat(fragments.map { DucklakeMergeFragment.fromSlice(it).kind }).containsExactly(
            DucklakeMergeFragment.Kind.DELETE, DucklakeMergeFragment.Kind.INSERT, DucklakeMergeFragment.Kind.INSERT)
        fixture.finishMerge(fragments)
        assertThat(fixture.commits).containsExactly("commitMerge")
        assertThat(fixture.committedDeletes).hasSize(1)
        assertThat(fixture.committedInserts).containsExactly(fixture.insert, fixture.insert)
    }

    @Test
    fun coordinatorDispatchesByKindNotPath() {
        val fixture = Fixture()
        val deletion = DucklakeDeleteFragment(7, "arbitrary-name.parquet", 1, 100, 20, 1, "parquet")
        fixture.finishMerge(listOf(
            DucklakeMergeFragment(DucklakeMergeFragment.Kind.DELETE, fixture.deleteCodec.toJson(deletion)).toSlice(),
            DucklakeMergeFragment(DucklakeMergeFragment.Kind.INSERT, fixture.writeCodec.toJson(fixture.insert)).toSlice()))
        assertThat(fixture.commits).containsExactly("commitMerge")
        assertThat(fixture.committedDeletes).containsExactly(deletion)
        assertThat(fixture.committedInserts).containsExactly(fixture.insert)
    }

    @Test
    fun malformedFragmentsFailBeforeAnyCommit() {
        val fixture = Fixture()
        val malformed = listOf(
            "not json", "{}", """{"kind":"UNKNOWN","payload":"{}"}""",
            """{"kind":null,"payload":"{}"}""", """{"kind":"INSERT","payload":null}""",
            """{"kind":"DELETE","payload":"not json"}""",
            """{"kind":"INSERT","payload":"not json"}""")
        val valid = DucklakeMergeFragment(DucklakeMergeFragment.Kind.INSERT, fixture.writeCodec.toJson(fixture.insert)).toSlice()
        for (json in malformed) {
            assertThatThrownBy { fixture.finishMerge(listOf(valid, utf8Slice(json))) }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                    assertThat(it.cause).isInstanceOf(IllegalArgumentException::class.java)
                }
                .hasMessageContaining("deserialize merge fragment")
        }
        assertThat(fixture.commits).isEmpty()
    }

    @Test
    fun deleteWriterClosesItsOutputOnWriteFailureAndPreservesThePrimaryError() {
        for (failure in listOf(IOException("write failed"), IllegalStateException("writer failed"), AssertionError("writer invariant"))) {
            val fixture = Fixture()
            val fs = FailureTrackingFileSystem().apply { writeFailure = failure }
            val sink = fixture.sink(fileSystem = fs, writerOptions = ParquetWriterOptions.builder()
                .setMaxBlockSize(DataSize.ofBytes(1)).setBatchSize(1).build())
            sink.storeMergedRows(deletePage())
            val assertion = assertThatThrownBy { sink.finish() }
            if (failure is IOException) assertion.isInstanceOf(UncheckedIOException::class.java).hasCause(failure)
            else assertion.isSameAs(failure)
            assertThat(fs.openedOutputs).hasSize(1)
            if (DucklakeTrinoApi.supportsOutputStreamAbort) {
                assertThat(fs.abortedOutputs).containsAll(fs.openedOutputs)
                assertThat(fs.closedOutputs).isEmpty()
            }
            else {
                assertThat(fs.closedOutputs).containsAll(fs.openedOutputs)
            }
        }
    }

    @Test
    fun insertFinishFailuresStillAllowBothSinksToBeAborted() {
        val fixture = Fixture()
        val aborted = mutableListOf<String>()
        val failure = UncheckedIOException(IOException("insert output failed"))
        val sink = fixture.sink(
            insert = fixture.pageSink(abort = { aborted.add("insert") }) { throw failure },
            lineage = fixture.pageSink(abort = { aborted.add("lineage") }) { CompletableFuture.completedFuture(emptyList()) })
        assertThatThrownBy { sink.finish() }.isInstanceOfSatisfying(TrinoException::class.java) {
            assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
        }.hasCause(failure)
        sink.abort()
        assertThat(aborted).containsExactly("lineage", "insert")
    }

    @Test
    fun firstAbortFailureStillAbortsSecondSinkAndPreservesFailures() {
        val fixture = Fixture()
        val firstFailure = IllegalStateException("lineage abort failed")
        val firstAborted = assertIsolatedAbort(fixture, firstFailure, null)
        assertThat(firstAborted).containsExactly("lineage", "insert")
        assertThat(firstFailure.suppressed).isEmpty()

        val primary = IllegalStateException("lineage abort failed again")
        val secondary = UncheckedIOException(IOException("insert abort failed"))
        val doubleAborted = assertIsolatedAbort(fixture, primary, secondary)
        assertThat(doubleAborted).containsExactly("lineage", "insert")
        assertThat(primary.suppressed).containsExactly(secondary)

        val fatalFirst = AssertionError("lineage invariant")
        val errorAborted = assertIsolatedAbort(fixture, fatalFirst, null)
        assertThat(errorAborted).containsExactly("lineage", "insert")
    }

    @Test
    fun deleteOnlyMergeNeverConstructsOrFinishesLazyInsertSinks() {
        val fixture = Fixture()
        var insertConstructed = 0
        var lineageConstructed = 0
        val sink = DucklakeMergeSink(
            fixture.handle,
            MemoryFileSystem(),
            fixture.deleteCodec,
            ParquetWriterOptions.builder().build(),
            ParquetReaderConfig().toParquetReaderOptions(),
            FileFormatDataSourceStats(),
            "test",
            false,
            insertSinkFactory = {
                insertConstructed++
                throw TrinoException(NOT_SUPPORTED, "must not build insert sink for delete-only merge")
            },
            lineageInsertSinkFactory = {
                lineageConstructed++
                throw TrinoException(NOT_SUPPORTED, "must not build lineage sink for delete-only merge")
            })
        sink.storeMergedRows(deletePage())
        val fragments = sink.finish().get()
        assertThat(insertConstructed).isEqualTo(0)
        assertThat(lineageConstructed).isEqualTo(0)
        assertThat(fragments.map { DucklakeMergeFragment.fromSlice(it).kind })
            .containsExactly(DucklakeMergeFragment.Kind.DELETE)
        sink.abort()
        assertThat(insertConstructed).isEqualTo(0)
        assertThat(lineageConstructed).isEqualTo(0)
    }

    @Test
    fun lazyInsertSinksAreCreatedOnlyForRowKindReceived() {
        val fixture = Fixture()
        val insertJson = fixture.writeCodec.toJson(fixture.insert)
        var plainConstructed = 0
        var lineageConstructed = 0
        var plainFinished = 0
        var lineageFinished = 0
        fun trackingSink(onFinish: () -> Unit): ConnectorPageSink =
            Proxy.newProxyInstance(ConnectorPageSink::class.java.classLoader, arrayOf(ConnectorPageSink::class.java)) { _, method, _ ->
                when (method.name) {
                    "appendPage" -> CompletableFuture.completedFuture(null)
                    "finish" -> {
                        onFinish()
                        CompletableFuture.completedFuture(listOf(utf8Slice(insertJson)))
                    }
                    "abort" -> Unit
                    "getMemoryUsage" -> 0L
                    else -> error("Unexpected insert sink call ${method.name}")
                }
            } as ConnectorPageSink

        val plainOnlySink = DucklakeMergeSink(
            fixture.handle,
            MemoryFileSystem(),
            fixture.deleteCodec,
            ParquetWriterOptions.builder().build(),
            ParquetReaderConfig().toParquetReaderOptions(),
            FileFormatDataSourceStats(),
            "test",
            false,
            insertSinkFactory = {
                plainConstructed++
                trackingSink { plainFinished++ }
            },
            lineageInsertSinkFactory = {
                lineageConstructed++
                trackingSink { lineageFinished++ }
            })
        plainOnlySink.storeMergedRows(Page(
            writeNativeValue(BIGINT, 42L),
            writeNativeValue(TINYINT, INSERT_OPERATION_NUMBER.toLong()),
            writeNativeValue(INTEGER, 0L),
            DucklakeMergeRowId.TYPE.createNullBlock()))
        val plainFragments = plainOnlySink.finish().get()
        assertThat(plainConstructed).isEqualTo(1)
        assertThat(plainFinished).isEqualTo(1)
        assertThat(lineageConstructed).isEqualTo(0)
        assertThat(lineageFinished).isEqualTo(0)
        assertThat(plainFragments.map { DucklakeMergeFragment.fromSlice(it).kind })
            .containsExactly(DucklakeMergeFragment.Kind.INSERT)

        // When insert factory fails on unsupported column type, first actual inserted row surfaces NOT_SUPPORTED.
        val unsupported = TrinoException(NOT_SUPPORTED, "unsupported write column")
        val failingSink = DucklakeMergeSink(
            fixture.handle,
            MemoryFileSystem(),
            fixture.deleteCodec,
            ParquetWriterOptions.builder().build(),
            ParquetReaderConfig().toParquetReaderOptions(),
            FileFormatDataSourceStats(),
            "test",
            false,
            insertSinkFactory = { throw unsupported },
            lineageInsertSinkFactory = { throw unsupported })
        assertThatThrownBy {
            failingSink.storeMergedRows(Page(
                writeNativeValue(BIGINT, 99L),
                writeNativeValue(TINYINT, UPDATE_INSERT_OPERATION_NUMBER.toLong()),
                writeNativeValue(INTEGER, 0L),
                DucklakeMergeRowId.block(7, writeNativeValue(BIGINT, 0L))))
        }.isSameAs(unsupported)
    }

    private fun assertIsolatedAbort(fixture: Fixture, lineageFailure: Throwable, insertFailure: Throwable?): List<String> {
        val aborted = mutableListOf<String>()
        val sink = fixture.sink(
            insert = fixture.pageSink(abort = {
                aborted.add("insert")
                insertFailure?.let { throw it }
            }) { CompletableFuture.completedFuture(emptyList()) },
            lineage = fixture.pageSink(abort = {
                aborted.add("lineage")
                throw lineageFailure
            }) { CompletableFuture.completedFuture(emptyList()) })
        assertThatThrownBy { sink.abort() }.isSameAs(lineageFailure)
        return aborted
    }

    private fun deletePage(position: Long = 0): Page =
        Page(BIGINT.createNullBlock(), writeNativeValue(TINYINT, DELETE_OPERATION_NUMBER.toLong()),
            writeNativeValue(INTEGER, 0L), DucklakeMergeRowId.block(7, writeNativeValue(BIGINT, position)))

    private class Fixture(recordCount: Long = 1, rowIdStart: Long = 0, priorDeletes: List<String> = emptyList()) {
        val writeCodec = JsonCodec.jsonCodec(DucklakeWriteFragment::class.java)
        val deleteCodec = JsonCodec.jsonCodec(DucklakeDeleteFragment::class.java)
        val insert = DucklakeWriteFragment("ducklake-delete-is-an-insert.parquet", 100, 20, 1, emptyList())
        val handle = DucklakeMergeTableHandle(
            DucklakeTableHandle("main", "t", 1, 1),
            DucklakeWritableTableHandle("main", "t", 1, listOf(DucklakeColumnHandle(1, "id", BIGINT, true)),
                emptyList(), "memory:///table", Optional.empty(), DucklakeTemporalPartitionEncoding.CALENDAR, "parquet"),
            listOf(DucklakeMergeTableHandle.DataFileRange(7, rowIdStart, recordCount, priorDeletes, "memory:///table/data.parquet")))
        val commits = mutableListOf<String>()
        var committedDeletes: List<DucklakeDeleteFragment> = emptyList()
        var committedInserts: List<DucklakeWriteFragment> = emptyList()
        private val catalog = Proxy.newProxyInstance(
            DucklakeCatalog::class.java.classLoader, arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "commitMerge" -> {
                    commits.add(method.name)
                    committedDeletes = (args[1] as List<*>).map { it as DucklakeDeleteFragment }
                    committedInserts = (args[2] as List<*>).map { it as DucklakeWriteFragment }
                    2L
                }
                else -> error("Unexpected catalog call ${method.name}")
            }
        } as DucklakeCatalog
        val metadata = DucklakeMetadata(catalog, DucklakeTypeConverter(TESTING_TYPE_MANAGER),
            DucklakeSnapshotResolver(catalog, null, null), writeCodec, deleteCodec,
            DucklakePathResolver(catalog, DucklakeConfig()), DucklakeTemporalPartitionEncoding.CALENDAR)

        fun finishMerge(fragments: Collection<Slice>) {
            metadata.finishMerge(testingDucklakeSession(), handle, emptyList(), fragments, emptyList())
        }

        fun pageSink(abort: () -> Unit = {}, finish: () -> CompletableFuture<Collection<Slice>>): ConnectorPageSink =
            Proxy.newProxyInstance(ConnectorPageSink::class.java.classLoader, arrayOf(ConnectorPageSink::class.java)) { _, method, _ ->
                when (method.name) {
                    "finish" -> finish()
                    "abort" -> abort()
                    "getMemoryUsage" -> 0L
                    else -> error("Unexpected insert sink call ${method.name}")
                }
            } as ConnectorPageSink

        fun sink(
            lineage: ConnectorPageSink? = null,
            fileSystem: TrinoFileSystem = MemoryFileSystem(),
            insert: ConnectorPageSink? = null,
            writerOptions: ParquetWriterOptions = ParquetWriterOptions.builder().build(),
            reportMemory: (Long) -> Unit = {},
            writeDeletionVectors: Boolean = false,
            finish: () -> CompletableFuture<Collection<Slice>> = { CompletableFuture.completedFuture(emptyList()) }): DucklakeMergeSink =
            DucklakeMergeSink(handle, fileSystem, deleteCodec, writerOptions,
                ParquetReaderConfig().toParquetReaderOptions(), FileFormatDataSourceStats(), "test", writeDeletionVectors,
                insert ?: pageSink(finish = finish), lineage, reportMemory)
    }
}
