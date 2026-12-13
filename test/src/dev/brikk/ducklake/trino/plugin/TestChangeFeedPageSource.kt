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
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.block.Block
import io.trino.spi.connector.ConnectorPageSource
import io.trino.spi.connector.ConnectorPageSource.NOT_BLOCKED
import io.trino.spi.connector.SourcePage
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.VarcharType.VARCHAR
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger

/**
 * Direct unit coverage of [ChangeFeedPageSource]'s per-page transform: constant `snapshot_id`,
 * `rowid` (positional OR from the embedded lineage array), `change_type` classification (including
 * the `update_preimage` / `update_postimage` pairing that fires when a preserved lineage rowid is
 * deleted and re-inserted in one snapshot), delete-position filtering, unit concatenation, and
 * projection.
 */
class TestChangeFeedPageSource {
    private val valColumn = DucklakeColumnHandle(1L, "val", VARCHAR, true)

    /** A one-page base source producing [val, rowid] blocks (rowid at the last channel). */
    private class SinglePageSource(private val page: Page) : ConnectorPageSource {
        private var done = false
        override fun getCompletedBytes(): Long = 0L
        override fun getReadTimeNanos(): Long = 0L
        override fun isFinished(): Boolean = done
        override fun getMemoryUsage(): Long = 0L
        override fun getNextSourcePage(): SourcePage? {
            if (done) return null
            done = true
            return SourcePage.create(page)
        }
        override fun close() {
            // no resources to release
        }
    }

    private fun varchar(vararg values: String): Block {
        val builder = VARCHAR.createBlockBuilder(null, values.size)
        values.forEach { VARCHAR.writeSlice(builder, Slices.utf8Slice(it)) }
        return builder.build()
    }

    private fun bigint(vararg values: Long): Block {
        val builder = BIGINT.createBlockBuilder(null, values.size)
        values.forEach { BIGINT.writeLong(builder, it) }
        return builder.build()
    }

    private fun basePage(vals: Array<String>, rowids: LongArray): () -> ConnectorPageSource =
        { SinglePageSource(Page(vals.size, varchar(*vals), bigint(*rowids))) }

    private fun readRows(source: ChangeFeedPageSource, columns: List<DucklakeColumnHandle>): List<List<Any?>> {
        val out = mutableListOf<List<Any?>>()
        DucklakePageSourceDrains.drain(source) { page ->
            for (position in 0 until page.positionCount) {
                out.add(columns.indices.map { channel ->
                    val block: Block = page.getBlock(channel)
                    when (columns[channel].columnType) {
                        BIGINT -> BIGINT.getLong(block, position)
                        VARCHAR -> VARCHAR.getSlice(block, position).toStringUtf8()
                        else -> null
                    }
                })
            }
        }
        return out
    }

    private fun changeColumns(): List<DucklakeColumnHandle> =
        listOf(ChangeFeedColumns.SNAPSHOT_ID, ChangeFeedColumns.ROWID, ChangeFeedColumns.CHANGE_TYPE, valColumn)

    @Test
    fun insertUnitStampsSnapshotRowidAndInsertType() {
        val columns = changeColumns()
        val unit = ChangeFeedUnit(
                baseSource = basePage(arrayOf("a", "b"), longArrayOf(0L, 1L)),
                snapshotId = 7L,
                rowIdStart = 0L,
                lineageRowIds = null,
                keepPositions = null,
                updatedRowids = emptySet(),
                isDelete = false)
        val rows = readRows(ChangeFeedPageSource(listOf(unit), columns, listOf(valColumn), true), columns)
        assertThat(rows).containsExactly(
                listOf(7L, 0L, "insert", "a"),
                listOf(7L, 1L, "insert", "b"))
    }

    @Test
    fun deleteUnitKeepsOnlyDeletedPositionsWithDeleteType() {
        val columns = changeColumns()
        // The trailing read channel carries raw FILE POSITIONS ($file_row_number).
        // rowIdStart=10 -> positional rowids 10,11,12. Delete file position 1.
        val unit = ChangeFeedUnit(
                baseSource = basePage(arrayOf("a", "b", "c"), longArrayOf(0L, 1L, 2L)),
                snapshotId = 9L,
                rowIdStart = 10L,
                lineageRowIds = null,
                keepPositions = setOf(1L),
                updatedRowids = emptySet(),
                isDelete = true)
        val rows = readRows(ChangeFeedPageSource(listOf(unit), columns, listOf(valColumn), true), columns)
        assertThat(rows).containsExactly(listOf(9L, 11L, "delete", "b"))
    }

    @Test
    fun transientPositionFilteringKeepsOtherVersionsOfTheSameStableId() {
        val columns = changeColumns()
        val unit = ChangeFeedUnit(
                baseSource = basePage(arrayOf("transient", "committed"), longArrayOf(0L, 1L)),
                snapshotId = 9L, rowIdStart = null, lineageRowIds = longArrayOf(42L,42L),
                keepPositions = null, updatedRowids = setOf(42L), isDelete = false,
                excludedPositions = setOf(0L))
        val rows = readRows(ChangeFeedPageSource(listOf(unit),columns,listOf(valColumn),true),columns)
        assertThat(rows).containsExactly(listOf(9L,42L,"update_postimage","committed"))
    }

    @Test
    fun embeddedLineagePairsUpdatePreAndPostImage() {
        val columns = changeColumns()
        // Mirrors a lineage-preserving UPDATE of rowid 1:
        //  - old file (rowIdStart=0, no lineage): delete file position 1 -> deleted rowid 1.
        //  - new file (rowIdStart=100, lineage=[1]): its one row carries preserved rowid 1.
        val postImage = ChangeFeedUnit(
                baseSource = basePage(arrayOf("new"), longArrayOf(0L)),
                snapshotId = 3L,
                rowIdStart = 100L,
                lineageRowIds = longArrayOf(1L),
                keepPositions = null,
                updatedRowids = setOf(1L),
                isDelete = false)
        val preImage = ChangeFeedUnit(
                baseSource = basePage(arrayOf("keep", "old"), longArrayOf(0L, 1L)),
                snapshotId = 3L,
                rowIdStart = 0L,
                lineageRowIds = null,
                keepPositions = setOf(1L),
                updatedRowids = setOf(1L),
                isDelete = true)
        val rows = readRows(ChangeFeedPageSource(listOf(postImage, preImage), columns, listOf(valColumn), true), columns)
        assertThat(rows).containsExactly(
                listOf(3L, 1L, "update_postimage", "new"),
                listOf(3L, 1L, "update_preimage", "old"))
    }

    @Test
    fun projectionSelectsRequestedColumnsOnly() {
        val columns = listOf(ChangeFeedColumns.ROWID, valColumn)
        val unit = ChangeFeedUnit(
                baseSource = basePage(arrayOf("x", "y"), longArrayOf(0L, 1L)),
                snapshotId = 2L,
                rowIdStart = 0L,
                lineageRowIds = null,
                keepPositions = setOf(1L),
                updatedRowids = emptySet(),
                isDelete = true)
        val rows = readRows(ChangeFeedPageSource(listOf(unit), columns, listOf(valColumn), false), columns)
        assertThat(rows).containsExactly(listOf(1L, "y"))
    }

    @Test
    fun emptyDeleteUnitYieldsNoRows() {
        val columns = changeColumns()
        val unit = ChangeFeedUnit(
                baseSource = basePage(arrayOf("a", "b"), longArrayOf(0L, 1L)),
                snapshotId = 1L,
                rowIdStart = 0L,
                lineageRowIds = null,
                keepPositions = setOf(99L),
                updatedRowids = emptySet(),
                isDelete = true)
        val rows = readRows(ChangeFeedPageSource(listOf(unit), columns, listOf(valColumn), true), columns)
        assertThat(rows).isEmpty()
    }

    /**
     * Scripted SPI source supporting null yields, blocked futures, async resume, error injection,
     * and close tracking. Each step returns either a page, null (yielding while unfinished), or a
     * thrown exception; a step can also arm an incomplete future on [blocked].
     */
    private class ScriptedPageSource(private val steps: ArrayDeque<() -> SourcePage?>) : ConnectorPageSource {
        var blocked: CompletableFuture<Void> = CompletableFuture.completedFuture(null)
        var pollsWhileBlocked: Int = 0
        var closedCount: Int = 0
        private var finished: Boolean = false

        override fun getCompletedBytes(): Long = 0L
        override fun getReadTimeNanos(): Long = 0L
        override fun isFinished(): Boolean = finished
        override fun isBlocked(): CompletableFuture<*> = blocked
        override fun getMemoryUsage(): Long = if (closedCount > 0) 0L else 64L

        override fun getNextSourcePage(): SourcePage? {
            if (finished) return null
            if (!blocked.isDone) {
                pollsWhileBlocked++
                return null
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
            closedCount++
            finished = true
        }
    }

    private fun page(vals: Array<String>, rowids: LongArray): SourcePage =
        SourcePage.create(Page(vals.size, varchar(*vals), bigint(*rowids)))

    @Test
    fun nullPageFromUnfinishedDelegateDoesNotTruncateUnit() {
        val columns = changeColumns()
        val firstDelegate = ScriptedPageSource(ArrayDeque(listOf(
            { null },
            { page(arrayOf("a"), longArrayOf(0L)) },
            { null },
            { page(arrayOf("b"), longArrayOf(1L)) },
        )))
        val secondDelegate = ScriptedPageSource(ArrayDeque(listOf(
            { null },
            { page(arrayOf("c"), longArrayOf(0L)) },
        )))
        val units = listOf(
            ChangeFeedUnit({ firstDelegate }, 10L, 0L, null, null, emptySet(), false),
            ChangeFeedUnit({ secondDelegate }, 11L, 10L, null, null, emptySet(), false),
        )
        val source = ChangeFeedPageSource(units, columns, listOf(valColumn), true)
        val rows = readRows(source, columns)
        assertThat(rows).containsExactly(
            listOf(10L, 0L, "insert", "a"),
            listOf(10L, 1L, "insert", "b"),
            listOf(11L, 10L, "insert", "c"),
        )
        assertThat(firstDelegate.closedCount).isEqualTo(1)
        assertThat(secondDelegate.closedCount).isEqualTo(1)
    }

    @Test
    fun blockedDelegateForwardsBlockedFutureAndResumesWithoutPrematurePolling() {
        val columns = changeColumns()
        val initialGate = CompletableFuture<Void>()
        val midGate = CompletableFuture<Void>()
        lateinit var delegate: ScriptedPageSource
        delegate = ScriptedPageSource(ArrayDeque(listOf(
            {
                delegate.blocked = midGate
                page(arrayOf("first"), longArrayOf(0L))
            },
            { page(arrayOf("second"), longArrayOf(1L)) },
        ))).apply { blocked = initialGate }

        val unit = ChangeFeedUnit({ delegate }, 5L, 0L, null, null, emptySet(), false)
        val source = ChangeFeedPageSource(listOf(unit), columns, listOf(valColumn), true)

        assertThat(source.isBlocked()).isSameAs(NOT_BLOCKED)
        assertThat(source.nextSourcePage).isNull()
        assertThat(source.isFinished).isFalse()
        assertThat(source.isBlocked()).isSameAs(initialGate)
        assertThat(delegate.pollsWhileBlocked).isZero()

        initialGate.complete(null)
        val firstPage = source.nextSourcePage
        assertThat(firstPage).isNotNull()
        assertThat(VARCHAR.getSlice(firstPage!!.getBlock(3), 0).toStringUtf8()).isEqualTo("first")

        assertThat(source.isBlocked()).isSameAs(midGate)
        assertThat(source.nextSourcePage).isNull()
        assertThat(source.isFinished).isFalse()
        assertThat(delegate.pollsWhileBlocked).isZero()

        midGate.complete(null)
        val secondPage = source.nextSourcePage
        assertThat(secondPage).isNotNull()
        assertThat(VARCHAR.getSlice(secondPage!!.getBlock(3), 0).toStringUtf8()).isEqualTo("second")

        assertThat(source.nextSourcePage).isNull()
        assertThat(source.isFinished).isTrue()
        assertThat(source.isBlocked()).isSameAs(NOT_BLOCKED)
        assertThat(delegate.closedCount).isEqualTo(1)
    }

    @Test
    fun filteredEmptyPageFollowedByBlockedDelegateYieldsInsteadOfSpinning() {
        val columns = changeColumns()
        val gate = CompletableFuture<Void>()
        lateinit var delegate: ScriptedPageSource
        delegate = ScriptedPageSource(ArrayDeque(listOf(
            {
                delegate.blocked = gate
                page(arrayOf("dropped"), longArrayOf(0L))
            },
            { page(arrayOf("kept"), longArrayOf(1L)) },
        )))
        val unit = ChangeFeedUnit({ delegate }, 8L, 0L, null, setOf(1L), emptySet(), true)
        val source = ChangeFeedPageSource(listOf(unit), columns, listOf(valColumn), true)

        assertThat(source.nextSourcePage).isNull()
        assertThat(source.isFinished).isFalse()
        assertThat(source.isBlocked()).isSameAs(gate)
        assertThat(delegate.pollsWhileBlocked).isZero()

        gate.complete(null)
        val rows = readRows(source, columns)
        assertThat(rows).containsExactly(listOf(8L, 1L, "delete", "kept"))
    }

    @Test
    fun closeWhileBlockedCancelsCurrentDelegateSkipsRemainingUnitsAndReleasesOnce() {
        val columns = changeColumns()
        val gate = CompletableFuture<Void>()
        val activeDelegate = ScriptedPageSource(ArrayDeque(listOf({ page(arrayOf("a"), longArrayOf(0L)) })))
            .apply { blocked = gate }
        val secondOpened = AtomicInteger()
        val releases = AtomicInteger()
        val units = listOf(
            ChangeFeedUnit({ activeDelegate }, 1L, 0L, null, null, emptySet(), false),
            ChangeFeedUnit({
                secondOpened.incrementAndGet()
                basePage(arrayOf("b"), longArrayOf(0L)).invoke()
            }, 2L, 0L, null, null, emptySet(), false),
        )
        val source = ChangeFeedPageSource(units, columns, listOf(valColumn), true, retainedFileBytes = 128L) {
            releases.incrementAndGet()
        }

        assertThat(source.nextSourcePage).isNull()
        assertThat(source.isBlocked()).isSameAs(gate)

        source.close()
        source.close()

        assertThat(activeDelegate.closedCount).isEqualTo(1)
        assertThat(secondOpened.get()).isZero()
        assertThat(releases.get()).isEqualTo(1)
        assertThat(source.isFinished).isTrue()
        assertThat(source.isBlocked()).isSameAs(NOT_BLOCKED)
        assertThat(source.memoryUsage).isZero()
        assertThat(source.nextSourcePage).isNull()
    }

    @Test
    fun delegateTrinoExceptionsKeepExactIdentityFromNextPageAndFailedBlockedFuture() {
        val columns = changeColumns()
        val nextFailure = TrinoException(NOT_SUPPORTED, "next page unsupported")
        val failingNext = ScriptedPageSource(ArrayDeque(listOf({ throw nextFailure })))
        ChangeFeedPageSource(
            listOf(ChangeFeedUnit({ failingNext }, 1L, 0L, null, null, emptySet(), false)),
            columns, listOf(valColumn), true
        ).use { source ->
            assertThatThrownBy { source.nextSourcePage }.isSameAs(nextFailure)
        }
        assertThat(failingNext.closedCount).isEqualTo(1)

        val blockedFailure = TrinoException(NOT_SUPPORTED, "blocked future unsupported")
        val failingBlocked = ScriptedPageSource(ArrayDeque(listOf({ page(arrayOf("x"), longArrayOf(0L)) }))).apply {
            blocked = CompletableFuture.failedFuture(blockedFailure)
        }
        ChangeFeedPageSource(
            listOf(ChangeFeedUnit({ failingBlocked }, 1L, 0L, null, null, emptySet(), false)),
            columns, listOf(valColumn), true
        ).use { source ->
            assertThatThrownBy { source.nextSourcePage }.isSameAs(blockedFailure)
        }
        assertThat(failingBlocked.closedCount).isEqualTo(1)
    }

    @Test
    fun synchronousNativeRowsPageSourceControlRemainsExact() {
        val columns = changeColumns()
        val nativeSource: () -> ConnectorPageSource = {
            DucklakeNativeRowsPageSource(
                listOf(VARCHAR, BIGINT),
                listOf(listOf(Slices.utf8Slice("alpha"), 0L), listOf(Slices.utf8Slice("beta"), 1L)),
            )
        }
        val unit = ChangeFeedUnit(nativeSource, 4L, 100L, null, null, emptySet(), false)
        val rows = readRows(ChangeFeedPageSource(listOf(unit), columns, listOf(valColumn), true), columns)
        assertThat(rows).containsExactly(
            listOf(4L, 100L, "insert", "alpha"),
            listOf(4L, 101L, "insert", "beta"),
        )
    }

    @Test
    fun closeInvokesCancelOnAbortOnlyBeforeNormalCompletionAndClosesRacingOpen() {
        val columns = changeColumns()
        val normalAborts = AtomicInteger()
        val normalReleases = AtomicInteger()
        val completedSource = ChangeFeedPageSource(
            listOf(ChangeFeedUnit(basePage(arrayOf("done"), longArrayOf(0L)), 1L, 0L, null, null, emptySet(), false)),
            columns, listOf(valColumn), true,
            cancelOnAbort = { normalAborts.incrementAndGet() },
            releaseFiles = { normalReleases.incrementAndGet() },
        )
        assertThat(readRows(completedSource, columns)).containsExactly(listOf(1L, 0L, "insert", "done"))
        completedSource.close()
        assertThat(normalAborts.get()).isZero()
        assertThat(normalReleases.get()).isEqualTo(1)

        val abortCalls = AtomicInteger()
        val abortReleases = AtomicInteger()
        val openedAfterClose = ScriptedPageSource(ArrayDeque(listOf({ page(arrayOf("late"), longArrayOf(0L)) })))
        lateinit var racingSource: ChangeFeedPageSource
        val racingUnit = ChangeFeedUnit({
            racingSource.close()
            openedAfterClose
        }, 2L, 0L, null, null, emptySet(), false)
        racingSource = ChangeFeedPageSource(
            listOf(racingUnit),
            columns, listOf(valColumn), true,
            cancelOnAbort = { abortCalls.incrementAndGet() },
            releaseFiles = { abortReleases.incrementAndGet() },
        )
        assertThat(racingSource.nextSourcePage).isNull()
        racingSource.close()
        assertThat(abortCalls.get()).isEqualTo(1)
        assertThat(abortReleases.get()).isEqualTo(1)
        assertThat(openedAfterClose.closedCount).isEqualTo(1)
        assertThat(racingSource.retainedUnitCountForTest()).isZero()
        assertThat(racingSource.isFinished).isTrue()
        assertThat(completedSource.retainedUnitCountForTest()).isZero()
    }

    @Test
    fun concurrentCloseDuringLazyOpenAtomicallyClosesOpenedSourceAndFreesUnits() {
        val columns = changeColumns()
        val opened = ScriptedPageSource(ArrayDeque(listOf({ page(arrayOf("late"), longArrayOf(0L)) })))
        val openEntered = java.util.concurrent.CountDownLatch(1)
        val allowOpenReturn = java.util.concurrent.CountDownLatch(1)
        val aborts = AtomicInteger()
        val source = ChangeFeedPageSource(
            listOf(ChangeFeedUnit({
                openEntered.countDown()
                check(allowOpenReturn.await(5, java.util.concurrent.TimeUnit.SECONDS))
                opened
            }, 3L, 0L, null, null, emptySet(), false)),
            columns, listOf(valColumn), true,
            cancelOnAbort = { aborts.incrementAndGet() },
        )
        val executor = java.util.concurrent.Executors.newSingleThreadExecutor()
        try {
            val nextCall = executor.submit<SourcePage?> { source.nextSourcePage }
            check(openEntered.await(5, java.util.concurrent.TimeUnit.SECONDS))
            source.close()
            allowOpenReturn.countDown()
            assertThat(nextCall.get(5, java.util.concurrent.TimeUnit.SECONDS)).isNull()
            assertThat(aborts.get()).isEqualTo(1)
            assertThat(opened.closedCount).isEqualTo(1)
            assertThat(source.retainedUnitCountForTest()).isZero()
            assertThat(source.isFinished).isTrue()
        } finally {
            allowOpenReturn.countDown()
            executor.shutdownNow()
        }
    }
}
