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
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.parquet.Column
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.PrimitiveField
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.block.Block
import io.trino.spi.connector.ConnectorPageSource
import io.trino.spi.connector.InMemoryRecordSet
import io.trino.spi.connector.RecordPageSource
import io.trino.spi.connector.SourcePage
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.VarcharType.VARCHAR
import org.apache.parquet.column.ColumnDescriptor
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.Type.Repetition
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.io.IOException
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class TestDucklakePageSourceDrains {
    /**
     * Scripted SPI source that tracks blocked-state polls, close calls, and supports arbitrary
     * null yields, async blocking gates, and injected failures.
     */
    private open class ControlledPageSource(
        private val steps: ArrayDeque<() -> SourcePage?>,
        initialBlocked: CompletableFuture<Void> = CompletableFuture.completedFuture(null),
        private val closeFailure: Throwable? = null,
    ) : ConnectorPageSource {
        @Volatile
        var blocked: CompletableFuture<Void> = initialBlocked
        val blockedChecks = AtomicInteger()
        val pollsWhileBlocked = AtomicInteger()
        val closeCalls = AtomicInteger()
        @Volatile
        private var finished = false

        override fun getCompletedBytes(): Long = 0L
        override fun getReadTimeNanos(): Long = 0L
        override fun isFinished(): Boolean = finished
        override fun isBlocked(): CompletableFuture<*> {
            blockedChecks.incrementAndGet()
            return blocked
        }

        override fun getNextSourcePage(): SourcePage? {
            if (finished) return null
            if (!blocked.isDone || blocked.isCompletedExceptionally) {
                pollsWhileBlocked.incrementAndGet()
                throw AssertionError("Polled nextSourcePage while source was blocked or had failed blocked future")
            }
            if (steps.isEmpty()) {
                finished = true
                return null
            }
            val next = steps.removeFirst().invoke()
            if (steps.isEmpty() && blocked.isDone && next == null) {
                finished = true
            }
            return next
        }

        override fun close() {
            closeCalls.incrementAndGet()
            finished = true
            if (closeFailure != null) {
                throw closeFailure
            }
        }
    }

    private fun bigintBlock(vararg values: Long): Block {
        val builder = BIGINT.createBlockBuilder(null, values.size)
        values.forEach { BIGINT.writeLong(builder, it) }
        return builder.build()
    }

    private fun varcharBlock(vararg values: String): Block {
        val builder = VARCHAR.createBlockBuilder(null, values.size)
        values.forEach { VARCHAR.writeSlice(builder, Slices.utf8Slice(it)) }
        return builder.build()
    }

    private fun bigintPage(vararg values: Long): SourcePage =
        SourcePage.create(Page(values.size, bigintBlock(*values)))

    private fun twoBigintPage(first: LongArray, second: LongArray): SourcePage =
        SourcePage.create(Page(first.size, bigintBlock(*first), bigintBlock(*second)))

    private fun blockedThenDataSource(vararg pages: SourcePage): Pair<ControlledPageSource, () -> Unit> {
        val initialGate = CompletableFuture<Void>()
        val midGate = CompletableFuture<Void>()
        val firstObserved = CountDownLatch(1)
        val executor = Executors.newSingleThreadExecutor()
        val steps = ArrayDeque<() -> SourcePage?>()
        lateinit var source: ControlledPageSource
        steps.add { null }
        pages.forEachIndexed { index, page ->
            steps.add {
                if (index == 0 && pages.size > 1) {
                    source.blocked = midGate
                    executor.execute {
                        firstObserved.await(5, TimeUnit.SECONDS)
                        midGate.complete(null)
                    }
                }
                page
            }
            if (index == 0 && pages.size > 1) {
                steps.add { null }
            }
        }
        source = object : ControlledPageSource(steps, initialBlocked = initialGate) {
            override fun isBlocked(): CompletableFuture<*> {
                val current = super.isBlocked()
                if (current === initialGate && !current.isDone) {
                    executor.execute { initialGate.complete(null) }
                }
                else if (current === midGate && !current.isDone) {
                    firstObserved.countDown()
                }
                return current
            }
        }
        return source to {
            executor.shutdownNow()
            executor.awaitTermination(5, TimeUnit.SECONDS)
        }
    }

    @Test
    fun drainHandlesNullYieldsAsyncBlockingAndResumeWithoutPollingWhileBlocked() {
        val (source, cleanup) = blockedThenDataSource(bigintPage(10L, 20L), bigintPage(30L))
        val collected = mutableListOf<Long>()
        try {
            DucklakePageSourceDrains.drain(source) { page ->
                val block = page.getBlock(0)
                for (i in 0 until block.positionCount) {
                    collected.add(BIGINT.getLong(block, i))
                }
            }
        }
        finally {
            cleanup()
        }
        assertThat(collected).containsExactly(10L, 20L, 30L)
        assertThat(source.pollsWhileBlocked.get()).isZero()
        assertThat(source.closeCalls.get()).isEqualTo(1)
    }

    @Test
    fun drainClosesAlreadyFinishedSourceWithoutPolling() {
        val source = ControlledPageSource(ArrayDeque()).apply { close() }
        val seen = AtomicInteger()
        DucklakePageSourceDrains.drain(source) { seen.incrementAndGet() }
        assertThat(seen.get()).isZero()
        assertThat(source.closeCalls.get()).isEqualTo(2)
    }

    @Test
    fun drainCancellationViaBlockedFutureAndThreadInterruptClosesSourceAndRestoresInterrupt() {
        val cancelledGate = CompletableFuture<Void>().apply { cancel(true) }
        val cancelledSource = ControlledPageSource(ArrayDeque(listOf({ bigintPage(1L) })), cancelledGate)
        assertThatThrownBy { DucklakePageSourceDrains.drain(cancelledSource) {} }
            .isInstanceOf(CancellationException::class.java)
        assertThat(cancelledSource.pollsWhileBlocked.get()).isZero()
        assertThat(cancelledSource.closeCalls.get()).isEqualTo(1)

        // Interrupt while actively awaiting an incomplete blocked future.
        val neverComplete = CompletableFuture<Void>()
        val waitingLatch = CountDownLatch(1)
        val blockedSource = object : ControlledPageSource(ArrayDeque(listOf({ bigintPage(1L) })), neverComplete) {
            override fun isBlocked(): CompletableFuture<*> {
                waitingLatch.countDown()
                return super.isBlocked()
            }
        }
        val caller = Thread.currentThread()
        val interrupter = Executors.newSingleThreadExecutor()
        try {
            interrupter.execute {
                if (waitingLatch.await(5, TimeUnit.SECONDS)) {
                    caller.interrupt()
                }
            }
            assertThatThrownBy { DucklakePageSourceDrains.drain(blockedSource) {} }
                .isInstanceOf(CancellationException::class.java)
            assertThat(Thread.currentThread().isInterrupted).isTrue()
            assertThat(blockedSource.pollsWhileBlocked.get()).isZero()
            assertThat(blockedSource.closeCalls.get()).isEqualTo(1)
        }
        finally {
            Thread.interrupted()
            interrupter.shutdownNow()
            interrupter.awaitTermination(5, TimeUnit.SECONDS)
        }

        // Pre-interrupted thread stops before spinning on unblocked null pages.
        val nullLoopSource = ControlledPageSource(ArrayDeque(listOf({ null }, { bigintPage(2L) })))
        try {
            Thread.currentThread().interrupt()
            assertThatThrownBy { DucklakePageSourceDrains.drain(nullLoopSource) {} }
                .isInstanceOf(CancellationException::class.java)
            assertThat(Thread.currentThread().isInterrupted).isTrue()
            assertThat(nullLoopSource.closeCalls.get()).isEqualTo(1)
        }
        finally {
            Thread.interrupted()
        }
    }

    @Test
    fun drainPreservesExactErrorIdentityAcrossAsyncBlockedAndSyncFailuresAndSuppressesCloseError() {
        val trinoAsync = TrinoException(NOT_SUPPORTED, "async blocked unsupported")
        val asyncGate = CompletableFuture<Void>()
        val executor = Executors.newSingleThreadExecutor()
        val asyncFailing = object : ControlledPageSource(ArrayDeque(listOf({ bigintPage(1L) })), asyncGate) {
            override fun isBlocked(): CompletableFuture<*> {
                val future = super.isBlocked()
                if (!future.isDone) {
                    executor.execute { asyncGate.completeExceptionally(trinoAsync) }
                }
                return future
            }
        }
        try {
            assertThatThrownBy { DucklakePageSourceDrains.drain(asyncFailing) {} }
                .isSameAs(trinoAsync)
            assertThat(trinoAsync.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
            assertThat(asyncFailing.pollsWhileBlocked.get()).isZero()
            assertThat(asyncFailing.closeCalls.get()).isEqualTo(1)
        }
        finally {
            executor.shutdownNow()
            executor.awaitTermination(5, TimeUnit.SECONDS)
        }

        // Already-failed blocked future preserves exact TrinoException and attaches close failure as suppressed.
        val trinoAlreadyFailed = TrinoException(NOT_SUPPORTED, "pre-failed blocked")
        val closeError = IOException("close exploded")
        val preFailed = ControlledPageSource(
            ArrayDeque(listOf({ bigintPage(1L) })),
            CompletableFuture.failedFuture(trinoAlreadyFailed),
            closeFailure = closeError,
        )
        assertThatThrownBy { DucklakePageSourceDrains.drain(preFailed) {} }
            .isSameAs(trinoAlreadyFailed)
        assertThat(trinoAlreadyFailed.suppressed).contains(closeError)
        assertThat(preFailed.pollsWhileBlocked.get()).isZero()
        assertThat(preFailed.closeCalls.get()).isEqualTo(1)

        // Sync nextSourcePage TrinoException identity.
        val trinoNext = TrinoException(NOT_SUPPORTED, "next page failed")
        val syncNextFailing = ControlledPageSource(ArrayDeque(listOf({ throw trinoNext })))
        assertThatThrownBy { DucklakePageSourceDrains.drain(syncNextFailing) {} }
            .isSameAs(trinoNext)
        assertThat(syncNextFailing.closeCalls.get()).isEqualTo(1)

        // Consumer callback TrinoException identity.
        val trinoConsumer = TrinoException(NOT_SUPPORTED, "consumer failed")
        val consumerFailing = ControlledPageSource(ArrayDeque(listOf({ bigintPage(1L) })))
        assertThatThrownBy { DucklakePageSourceDrains.drain(consumerFailing) { throw trinoConsumer } }
            .isSameAs(trinoConsumer)
        assertThat(consumerFailing.closeCalls.get()).isEqualTo(1)

        // Checked IOException from blocked future wraps in GENERIC_INTERNAL_ERROR with original cause.
        val ioCause = IOException("storage timeout")
        val ioFailed = ControlledPageSource(ArrayDeque(), CompletableFuture.failedFuture(ioCause))
        assertThatThrownBy { DucklakePageSourceDrains.drain(ioFailed) {} }
            .isInstanceOf(TrinoException::class.java)
            .satisfies({ ex ->
                assertThat((ex as TrinoException).errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
            })
            .hasCause(ioCause)
        assertThat(ioFailed.closeCalls.get()).isEqualTo(1)

        // Non-Trino RuntimeException and Error keep exact identity.
        val stateError = IllegalStateException("corrupt async state")
        val stateFailed = ControlledPageSource(ArrayDeque(), CompletableFuture.failedFuture(stateError))
        assertThatThrownBy { DucklakePageSourceDrains.drain(stateFailed) {} }.isSameAs(stateError)
        assertThat(stateFailed.closeCalls.get()).isEqualTo(1)

        val fatalError = AssertionError("invariant violated")
        val fatalFailed = ControlledPageSource(ArrayDeque(), CompletableFuture.failedFuture(fatalError))
        assertThatThrownBy { DucklakePageSourceDrains.drain(fatalFailed) {} }.isSameAs(fatalError)
        assertThat(fatalFailed.closeCalls.get()).isEqualTo(1)
    }

    @Test
    fun deleteFileReaderCollectorsRespectBlockedSourcesAndPreserveTrinoException() {
        val dummyColumn = Column(
            "c0",
            PrimitiveField(
                BIGINT,
                true,
                ColumnDescriptor(
                    arrayOf("c0"),
                    PrimitiveType(Repetition.OPTIONAL, PrimitiveType.PrimitiveTypeName.INT64, "c0"),
                    0,
                    1,
                ),
                0,
            ),
        )

        // 1. collectInternalColumns
        run {
            val (src, cleanup) = blockedThenDataSource(bigintPage(100L, 101L), bigintPage(102L))
            try {
                val cols = DucklakeDeleteFileReader.collectInternalColumns(src, listOf(dummyColumn), 3L, "memory:///f.parquet")
                assertThat(cols).hasSize(1)
                assertThat(cols[0]).containsExactly(100L, 101L, 102L)
                assertThat(src.pollsWhileBlocked.get()).isZero()
                assertThat(src.closeCalls.get()).isEqualTo(1)
            }
            finally {
                cleanup()
            }
        }

        // 2. collectRowIdsInOrder
        run {
            val (src, cleanup) = blockedThenDataSource(bigintPage(5L, 6L), bigintPage(7L))
            try {
                val ids = DucklakeDeleteFileReader.collectRowIdsInOrder(src, "null rowid")
                assertThat(ids).containsExactly(5L, 6L, 7L)
                assertThat(src.pollsWhileBlocked.get()).isZero()
                assertThat(src.closeCalls.get()).isEqualTo(1)
            }
            finally {
                cleanup()
            }
        }

        // 3. collectPositionsAbove
        run {
            val (src, cleanup) = blockedThenDataSource(bigintPage(1L, 5L), bigintPage(2L, 8L))
            try {
                val above = DucklakeDeleteFileReader.collectPositionsAbove(src, 3L)
                assertThat(above.toSet()).containsExactlyInAnyOrder(1L, 3L)
                assertThat(src.pollsWhileBlocked.get()).isZero()
                assertThat(src.closeCalls.get()).isEqualTo(1)
            }
            finally {
                cleanup()
            }
        }

        // 4. collectPositionSnapshots
        run {
            val (src, cleanup) = blockedThenDataSource(
                twoBigintPage(longArrayOf(0L, 2L), longArrayOf(4L, 5L)),
                twoBigintPage(longArrayOf(2L, 9L), longArrayOf(3L, 6L)),
            )
            try {
                val map = DucklakeDeleteFileReader.collectPositionSnapshots(src, "memory:///del.parquet")
                assertThat(map).containsExactlyInAnyOrderEntriesOf(mapOf(0L to 4L, 2L to 3L, 9L to 6L))
                assertThat(src.pollsWhileBlocked.get()).isZero()
                assertThat(src.closeCalls.get()).isEqualTo(1)
            }
            finally {
                cleanup()
            }
        }

        // 5. collectPositionsAtOrBelow
        run {
            val (src, cleanup) = blockedThenDataSource(
                twoBigintPage(longArrayOf(10L, 11L), longArrayOf(2L, 7L)),
                twoBigintPage(longArrayOf(12L), longArrayOf(5L)),
            )
            try {
                val kept = DucklakeDeleteFileReader.collectPositionsAtOrBelow(src, 5L)
                assertThat(kept.toSet()).containsExactlyInAnyOrder(10L, 12L)
                assertThat(src.pollsWhileBlocked.get()).isZero()
                assertThat(src.closeCalls.get()).isEqualTo(1)
            }
            finally {
                cleanup()
            }
        }

        // 6. collectDeletePositions
        run {
            val (src, cleanup) = blockedThenDataSource(bigintPage(4L, 8L), bigintPage(12L))
            try {
                val values = DucklakeDeleteFileReader.collectDeletePositions(src, "memory:///del.parquet")
                assertThat(values.toSet()).containsExactlyInAnyOrder(4L, 8L, 12L)
                assertThat(src.pollsWhileBlocked.get()).isZero()
                assertThat(src.closeCalls.get()).isEqualTo(1)
            }
            finally {
                cleanup()
            }
        }

        // Error identity through DeleteFileReader collector when blocked future fails with TrinoException.
        val trinoFailure = TrinoException(NOT_SUPPORTED, "blocked delete read unsupported")
        val failingSource = ControlledPageSource(ArrayDeque(), CompletableFuture.failedFuture(trinoFailure))
        assertThatThrownBy { DucklakeDeleteFileReader.collectDeletePositions(failingSource, "memory:///del.parquet") }
            .isSameAs(trinoFailure)
        assertThat(failingSource.closeCalls.get()).isEqualTo(1)
    }

    @Test
    fun changeFeedPageSourceDrainedThroughSharedHelperHandlesAsyncBlockedUnitsAndTrinoErrors() {
        val valColumn = DucklakeColumnHandle(1L, "val", VARCHAR, true)
        val columns = listOf(ChangeFeedColumns.SNAPSHOT_ID, ChangeFeedColumns.ROWID, ChangeFeedColumns.CHANGE_TYPE, valColumn)
        val p1 = SourcePage.create(Page(1, varcharBlock("x"), bigintBlock(0L)))
        val p2 = SourcePage.create(Page(1, varcharBlock("y"), bigintBlock(1L)))
        val (u1Source, cleanup1) = blockedThenDataSource(p1, p2)
        val (u2Source, cleanup2) = blockedThenDataSource(SourcePage.create(Page(1, varcharBlock("z"), bigintBlock(0L))))

        val rows = mutableListOf<List<Any?>>()
        try {
            val feed = ChangeFeedPageSource(
                listOf(
                    ChangeFeedUnit({ u1Source }, 3L, 0L, null, null, emptySet(), false),
                    ChangeFeedUnit({ u2Source }, 4L, 10L, null, null, emptySet(), false),
                ),
                columns,
                listOf(valColumn),
                true,
            )
            DucklakePageSourceDrains.drain(feed) { page ->
                for (pos in 0 until page.positionCount) {
                    rows.add(listOf(
                        BIGINT.getLong(page.getBlock(0), pos),
                        BIGINT.getLong(page.getBlock(1), pos),
                        VARCHAR.getSlice(page.getBlock(2), pos).toStringUtf8(),
                        VARCHAR.getSlice(page.getBlock(3), pos).toStringUtf8(),
                    ))
                }
            }
        }
        finally {
            cleanup1()
            cleanup2()
        }
        assertThat(rows).containsExactly(
            listOf(3L, 0L, "insert", "x"),
            listOf(3L, 1L, "insert", "y"),
            listOf(4L, 10L, "insert", "z"),
        )
        assertThat(u1Source.pollsWhileBlocked.get()).isZero()
        assertThat(u2Source.pollsWhileBlocked.get()).isZero()
        assertThat(u1Source.closeCalls.get()).isEqualTo(1)
        assertThat(u2Source.closeCalls.get()).isEqualTo(1)

        // Async TrinoException through ChangeFeedPageSource + drain preserves identity and closes delegate.
        val trinoFailure = TrinoException(NOT_SUPPORTED, "async change-feed blocked failure")
        val failingGate = CompletableFuture<Void>()
        val executor = Executors.newSingleThreadExecutor()
        val failingDelegate = object : ControlledPageSource(ArrayDeque(listOf({ p1 })), failingGate) {
            override fun isBlocked(): CompletableFuture<*> {
                val future = super.isBlocked()
                if (!future.isDone) {
                    executor.execute { failingGate.completeExceptionally(trinoFailure) }
                }
                return future
            }
        }
        try {
            val failingFeed = ChangeFeedPageSource(
                listOf(ChangeFeedUnit({ failingDelegate }, 5L, 0L, null, null, emptySet(), false)),
                columns,
                listOf(valColumn),
                true,
            )
            assertThatThrownBy { DucklakePageSourceDrains.drain(failingFeed) {} }
                .isSameAs(trinoFailure)
            assertThat(failingDelegate.pollsWhileBlocked.get()).isZero()
            assertThat(failingDelegate.closeCalls.get()).isEqualTo(1)
        }
        finally {
            executor.shutdownNow()
            executor.awaitTermination(5, TimeUnit.SECONDS)
        }
    }

    @Test
    fun synchronousControlsNativeRowsRecordPageSourceAndFlushDeleteWriterRoundTrip() {
        // 1. DucklakeNativeRowsPageSource (used by DucklakeFlushInlinedDataProcedure).
        val nativeValues = mutableListOf<Pair<Long, String>>()
        val nativeSource = DucklakeNativeRowsPageSource(
            listOf(BIGINT, VARCHAR),
            listOf(listOf(1L, Slices.utf8Slice("one")), listOf(2L, Slices.utf8Slice("two"))),
        )
        DucklakePageSourceDrains.drain(nativeSource) { page ->
            for (i in 0 until page.positionCount) {
                nativeValues.add(
                    BIGINT.getLong(page.getBlock(0), i) to VARCHAR.getSlice(page.getBlock(1), i).toStringUtf8(),
                )
            }
        }
        assertThat(nativeValues).containsExactly(1L to "one", 2L to "two")
        assertThat(nativeSource.isFinished).isTrue()

        // 2. RecordPageSource(InMemoryRecordSet) directly.
        val recordValues = mutableListOf<Long>()
        val recordSource = RecordPageSource(InMemoryRecordSet(listOf(BIGINT), listOf(listOf(7L), listOf(9L))))
        DucklakePageSourceDrains.drain(recordSource) { page ->
            for (i in 0 until page.positionCount) {
                recordValues.add(BIGINT.getLong(page.getBlock(0), i))
            }
        }
        assertThat(recordValues).containsExactly(7L, 9L)
        assertThat(recordSource.isFinished).isTrue()

        // 3. DucklakeFlushDeleteFileWriter -> Parquet file -> DucklakeDeleteFileReader round-trip.
        val fs = MemoryFileSystem()
        val writer = DucklakeFlushDeleteFileWriter(fs, ParquetWriterOptions.builder().build(), "test")
        val fragment = writer.write(
            tableDataPath = "memory:///table/",
            dataFilePath = "memory:///table/data-0.parquet",
            dataFileId = 42L,
            deletions = listOf(
                DucklakeFlushDeleteFileWriter.DeletedPosition(1L, 10L),
                DucklakeFlushDeleteFileWriter.DeletedPosition(4L, 12L),
                DucklakeFlushDeleteFileWriter.DeletedPosition(7L, 15L),
            ),
        )
        val deletePath = "memory:///table/${fragment.path}"
        val options = ParquetReaderOptions.builder().build()
        val stats = FileFormatDataSourceStats()

        val posToSnap = DucklakeDeleteFileReader.readPositionsWithSnapshots(
            fs, deletePath, fragment.footerSize, options, stats,
        )
        assertThat(posToSnap).containsExactlyInAnyOrderEntriesOf(mapOf(1L to 10L, 4L to 12L, 7L to 15L))

        val filtered = DucklakeDeleteFileReader.readPositionsWithSnapshotFilter(
            fs, deletePath, fragment.footerSize, 12L, options, stats,
        )
        assertThat(filtered.global).isFalse()
        assertThat(filtered.values.toSet()).containsExactlyInAnyOrder(1L, 4L)
    }
}
