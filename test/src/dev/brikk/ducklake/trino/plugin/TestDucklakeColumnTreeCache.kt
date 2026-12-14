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
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeTable
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.NodeVersion
import io.trino.spi.Page
import io.trino.spi.connector.DynamicFilter
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.security.ConnectorIdentity
import io.trino.spi.type.BigintType.BIGINT
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.apache.parquet.format.CompressionCodec
import org.apache.parquet.schema.MessageType
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.lang.reflect.Proxy
import java.util.Optional
import java.util.UUID
import java.util.concurrent.CancellationException
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import java.util.function.Supplier

@Timeout(30)
class TestDucklakeColumnTreeCache {
    @Test
    fun parallelMissesOnDistinctKeysDoNotSerialize() {
        val enteredBoth = CountDownLatch(2)
        val release = CountDownLatch(1)
        val catalog = stubCatalog { tableId, snapshotId ->
            enteredBoth.countDown()
            check(release.await(5, TimeUnit.SECONDS)) { "Timed out waiting for release" }
            listOf(column(tableId, snapshotId))
        }
        val reportedBytes = AtomicLong(0L)
        val cache = DucklakeColumnTreeCache(catalog) { reportedBytes.set(it) }
        val executor = Executors.newFixedThreadPool(2)
        try {
            val first = executor.submit<List<DucklakeColumn>> { cache.get(1L, 10L) }
            val second = executor.submit<List<DucklakeColumn>> { cache.get(2L, 20L) }
            assertThat(enteredBoth.await(5, TimeUnit.SECONDS))
                    .`as`("distinct-key misses must enter catalog concurrently without global monitor serialization")
                    .isTrue()
            release.countDown()
            assertThat(first.get(5, TimeUnit.SECONDS)).containsExactly(column(1L, 10L))
            assertThat(second.get(5, TimeUnit.SECONDS)).containsExactly(column(2L, 20L))
            assertThat(reportedBytes.get()).isGreaterThan(0L)
        }
        finally {
            release.countDown()
            executor.shutdownNow()
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
        }
    }

    @Test
    fun cacheHitDoesNotBlockBehindSlowMiss() {
        val slowEntered = CountDownLatch(1)
        val releaseSlow = CountDownLatch(1)
        val calls = AtomicInteger(0)
        val catalog = stubCatalog { tableId, snapshotId ->
            calls.incrementAndGet()
            if (tableId == 2L) {
                slowEntered.countDown()
                check(releaseSlow.await(5, TimeUnit.SECONDS)) { "Timed out waiting for release" }
            }
            listOf(column(tableId, snapshotId))
        }
        val cache = DucklakeColumnTreeCache(catalog) {}
        assertThat(cache.get(1L, 10L)).containsExactly(column(1L, 10L))
        assertThat(calls.get()).isEqualTo(1)

        val executor = Executors.newFixedThreadPool(2)
        try {
            val slowMiss = executor.submit<List<DucklakeColumn>> { cache.get(2L, 20L) }
            assertThat(slowEntered.await(5, TimeUnit.SECONDS)).isTrue()

            val fastHit = executor.submit<List<DucklakeColumn>> { cache.get(1L, 10L) }
            assertThat(fastHit.get(2, TimeUnit.SECONDS)).containsExactly(column(1L, 10L))
            assertThat(calls.get()).isEqualTo(2)

            releaseSlow.countDown()
            assertThat(slowMiss.get(5, TimeUnit.SECONDS)).containsExactly(column(2L, 20L))
        }
        finally {
            releaseSlow.countDown()
            executor.shutdownNow()
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
        }
    }

    @Test
    fun sameKeyConcurrentMissesCoalesceSingleFlightAndReuse() {
        val leaderEntered = CountDownLatch(1)
        val releaseLeader = CountDownLatch(1)
        val calls = AtomicInteger(0)
        val memoryReports = CopyOnWriteArrayList<Long>()
        val catalog = stubCatalog { tableId, snapshotId ->
            calls.incrementAndGet()
            leaderEntered.countDown()
            check(releaseLeader.await(5, TimeUnit.SECONDS)) { "Timed out waiting for release" }
            listOf(column(tableId, snapshotId))
        }
        val cache = DucklakeColumnTreeCache(catalog) { memoryReports.add(it) }
        val executor = Executors.newFixedThreadPool(4)
        val waiterThreads = CopyOnWriteArrayList<Thread>()
        val waitersStarted = CountDownLatch(3)
        try {
            val leader = executor.submit<List<DucklakeColumn>> { cache.get(1L, 10L) }
            assertThat(leaderEntered.await(5, TimeUnit.SECONDS)).isTrue()

            val waiters = (1..3).map {
                executor.submit<List<DucklakeColumn>> {
                    waiterThreads.add(Thread.currentThread())
                    waitersStarted.countDown()
                    cache.get(1L, 10L)
                }
            }
            assertThat(waitersStarted.await(5, TimeUnit.SECONDS)).isTrue()
            waiterThreads.forEach { awaitThreadWaiting(it) }

            releaseLeader.countDown()
            val expected = listOf(column(1L, 10L))
            assertThat(leader.get(5, TimeUnit.SECONDS)).isEqualTo(expected)
            waiters.forEach { assertThat(it.get(5, TimeUnit.SECONDS)).isEqualTo(expected) }
            assertThat(cache.get(1L, 10L)).isEqualTo(expected)

            assertThat(calls.get()).isEqualTo(1)
            assertThat(memoryReports).hasSize(1)
            assertThat(memoryReports.single()).isGreaterThan(0L)
        }
        finally {
            releaseLeader.countDown()
            executor.shutdownNow()
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
        }
    }

    @Test
    fun interruptedWaiterCancelsPromptlyWithoutDisruptingLeader() {
        val leaderEntered = CountDownLatch(1)
        val releaseLeader = CountDownLatch(1)
        val calls = AtomicInteger(0)
        val catalog = stubCatalog { tableId, snapshotId ->
            calls.incrementAndGet()
            leaderEntered.countDown()
            check(releaseLeader.await(5, TimeUnit.SECONDS)) { "Timed out waiting for release" }
            listOf(column(tableId, snapshotId))
        }
        val cache = DucklakeColumnTreeCache(catalog) {}
        val waiterThreadRef = AtomicReference<Thread>()
        val waiterStarted = CountDownLatch(1)
        val waiterFinished = CountDownLatch(1)
        val waiterFailure = AtomicReference<Throwable?>()
        val waiterInterruptPreserved = AtomicBoolean(false)

        val executor = Executors.newFixedThreadPool(2)
        try {
            val leader = executor.submit<List<DucklakeColumn>> { cache.get(1L, 10L) }
            assertThat(leaderEntered.await(5, TimeUnit.SECONDS)).isTrue()

            val waiter = executor.submit {
                waiterThreadRef.set(Thread.currentThread())
                waiterStarted.countDown()
                try {
                    cache.get(1L, 10L)
                }
                catch (e: CancellationException) {
                    waiterFailure.set(e)
                    waiterInterruptPreserved.set(Thread.currentThread().isInterrupted)
                }
                finally {
                    Thread.interrupted()
                    waiterFinished.countDown()
                }
            }
            assertThat(waiterStarted.await(5, TimeUnit.SECONDS)).isTrue()
            val waiterThread = waiterThreadRef.get()
            awaitThreadWaiting(waiterThread)

            waiterThread.interrupt()
            assertThat(waiterFinished.await(2, TimeUnit.SECONDS))
                    .`as`("interrupted waiter must abort without waiting for the blocked leader")
                    .isTrue()
            waiter.get(2, TimeUnit.SECONDS)
            assertThat(waiterFailure.get())
                    .isInstanceOf(CancellationException::class.java)
                    .hasCauseInstanceOf(InterruptedException::class.java)
            assertThat(waiterInterruptPreserved.get()).isTrue()

            releaseLeader.countDown()
            val expected = listOf(column(1L, 10L))
            assertThat(leader.get(5, TimeUnit.SECONDS)).isEqualTo(expected)
            assertThat(cache.get(1L, 10L)).isEqualTo(expected)
            assertThat(calls.get()).isEqualTo(1)
        }
        finally {
            releaseLeader.countDown()
            executor.shutdownNow()
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
        }
    }

    @Test
    fun preInterruptedCallerDoesNotStartCatalogLoad() {
        val calls = AtomicInteger(0)
        val catalog = stubCatalog { tableId, snapshotId ->
            calls.incrementAndGet()
            listOf(column(tableId, snapshotId))
        }
        val cache = DucklakeColumnTreeCache(catalog) {}
        val interruptPreserved = AtomicBoolean(false)
        val executor = Executors.newSingleThreadExecutor()
        try {
            val failure = executor.submit<Throwable?> {
                Thread.currentThread().interrupt()
                try {
                    cache.get(9L, 99L)
                    null
                }
                catch (e: CancellationException) {
                    interruptPreserved.set(Thread.currentThread().isInterrupted)
                    e
                }
                finally {
                    Thread.interrupted()
                }
            }.get(5, TimeUnit.SECONDS)
            assertThat(failure).isInstanceOf(CancellationException::class.java)
            assertThat(interruptPreserved.get()).isTrue()
            assertThat(calls.get()).isZero()

            assertThat(cache.get(9L, 99L)).containsExactly(column(9L, 99L))
            assertThat(calls.get()).isEqualTo(1)
        }
        finally {
            executor.shutdownNow()
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
        }
    }

    @Test
    fun failedLoadIsNotCachedAndSubsequentCallRetries() {
        val calls = AtomicInteger(0)
        val memoryReports = CopyOnWriteArrayList<Long>()
        val catalog = stubCatalog { tableId, snapshotId ->
            if (calls.incrementAndGet() == 1) {
                throw IllegalStateException("transient catalog failure")
            }
            listOf(column(tableId, snapshotId))
        }
        val cache = DucklakeColumnTreeCache(catalog) { memoryReports.add(it) }

        assertThatThrownBy { cache.get(1L, 10L) }
                .isInstanceOf(IllegalStateException::class.java)
                .hasMessage("transient catalog failure")
        assertThat(memoryReports).isEmpty()

        val expected = listOf(column(1L, 10L))
        assertThat(cache.get(1L, 10L)).isEqualTo(expected)
        assertThat(cache.get(1L, 10L)).isEqualTo(expected)
        assertThat(calls.get()).isEqualTo(2)
        assertThat(memoryReports).hasSize(1)
    }

    @Test
    fun failedLeaderWakesWaiterToLoadCleanlyUnderItsOwnSession() {
        val leaderEntered = CountDownLatch(1)
        val releaseLeader = CountDownLatch(1)
        val calls = AtomicInteger(0)
        val catalog = stubCatalog { tableId, snapshotId ->
            val attempt = calls.incrementAndGet()
            if (attempt == 1) {
                leaderEntered.countDown()
                check(releaseLeader.await(5, TimeUnit.SECONDS)) { "Timed out waiting for release" }
                throw IllegalStateException("leader query cancelled")
            }
            listOf(column(tableId, snapshotId))
        }
        val cache = DucklakeColumnTreeCache(catalog) {}
        val waiterThreadRef = AtomicReference<Thread>()
        val waiterStarted = CountDownLatch(1)
        val executor = Executors.newFixedThreadPool(2)
        try {
            val leader = executor.submit<List<DucklakeColumn>> { cache.get(1L, 10L) }
            assertThat(leaderEntered.await(5, TimeUnit.SECONDS)).isTrue()

            val waiter = executor.submit<List<DucklakeColumn>> {
                waiterThreadRef.set(Thread.currentThread())
                waiterStarted.countDown()
                cache.get(1L, 10L)
            }
            assertThat(waiterStarted.await(5, TimeUnit.SECONDS)).isTrue()
            awaitThreadWaiting(waiterThreadRef.get())

            releaseLeader.countDown()
            assertThatThrownBy { leader.get(5, TimeUnit.SECONDS) }
                    .hasCauseInstanceOf(IllegalStateException::class.java)
                    .hasMessageContaining("leader query cancelled")

            val expected = listOf(column(1L, 10L))
            assertThat(waiter.get(5, TimeUnit.SECONDS)).isEqualTo(expected)
            assertThat(cache.get(1L, 10L)).isEqualTo(expected)
            assertThat(calls.get()).isEqualTo(2)
        }
        finally {
            releaseLeader.countDown()
            executor.shutdownNow()
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
        }
    }

    @Test
    fun boundedCacheClearsWholesaleAtMaxEntriesAndResetsSharedMemory() {
        val calls = AtomicInteger(0)
        val reportedBytes = AtomicLong(0L)
        val catalog = stubCatalog { tableId, snapshotId ->
            calls.incrementAndGet()
            listOf(column(tableId, snapshotId))
        }
        val cache = DucklakeColumnTreeCache(catalog) { reportedBytes.set(it) }

        cache.get(1L, 0L)
        val singleEntryBytes = reportedBytes.get()
        assertThat(singleEntryBytes).isGreaterThan(0L)

        for (snapshot in 1L until 2048L) {
            cache.get(1L, snapshot)
        }
        assertThat(calls.get()).isEqualTo(2048)
        assertThat(reportedBytes.get()).isEqualTo(2048L * singleEntryBytes)

        // Entry 0 is still cached before overflow.
        cache.get(1L, 0L)
        assertThat(calls.get()).isEqualTo(2048)

        // The 2049th distinct entry triggers wholesale clear and resets shared memory accounting.
        cache.get(1L, 2048L)
        assertThat(calls.get()).isEqualTo(2049)
        assertThat(reportedBytes.get()).isEqualTo(singleEntryBytes)

        // Entry 2048 is retained while evicted entry 0 must reload.
        cache.get(1L, 2048L)
        assertThat(calls.get()).isEqualTo(2049)
        cache.get(1L, 0L)
        assertThat(calls.get()).isEqualTo(2050)
        assertThat(reportedBytes.get()).isEqualTo(2L * singleEntryBytes)
    }

    @Test
    fun rejectedMemoryReservationDoesNotPublishEntryOrCorruptBytesAndWaiterReloads() {
        val leaderEntered = CountDownLatch(1)
        val releaseLeader = CountDownLatch(1)
        val callsForKey2 = AtomicInteger(0)
        val catalog = stubCatalog { tableId, snapshotId ->
            if (tableId == 2L) {
                val attempt = callsForKey2.incrementAndGet()
                if (attempt == 1) {
                    leaderEntered.countDown()
                    check(releaseLeader.await(5, TimeUnit.SECONDS)) { "Timed out waiting for release" }
                }
            }
            listOf(column(tableId, snapshotId))
        }
        val rejectReservations = AtomicBoolean(false)
        val observedReservations = CopyOnWriteArrayList<Long>()
        val cache = DucklakeColumnTreeCache(catalog) { proposedBytes ->
            observedReservations.add(proposedBytes)
            if (rejectReservations.get()) {
                throw IllegalStateException("memory reservation rejected")
            }
        }

        // Seed one valid entry so we can detect retainedBytes corruption on rejected inserts.
        assertThat(cache.get(1L, 10L)).containsExactly(column(1L, 10L))
        val singleEntryBytes = observedReservations.single()

        rejectReservations.set(true)
        val waiterThreadRef = AtomicReference<Thread>()
        val waiterStarted = CountDownLatch(1)
        val executor = Executors.newFixedThreadPool(2)
        try {
            val leader = executor.submit<List<DucklakeColumn>> { cache.get(2L, 20L) }
            assertThat(leaderEntered.await(5, TimeUnit.SECONDS)).isTrue()

            val waiter = executor.submit<List<DucklakeColumn>> {
                waiterThreadRef.set(Thread.currentThread())
                waiterStarted.countDown()
                cache.get(2L, 20L)
            }
            assertThat(waiterStarted.await(5, TimeUnit.SECONDS)).isTrue()
            awaitThreadWaiting(waiterThreadRef.get())

            releaseLeader.countDown()
            assertThatThrownBy { leader.get(5, TimeUnit.SECONDS) }
                    .hasCauseInstanceOf(IllegalStateException::class.java)
                    .hasMessageContaining("memory reservation rejected")
            // Waiter must not receive an unreserved cached entry; it must reload and hit the same reservation gate.
            assertThatThrownBy { waiter.get(5, TimeUnit.SECONDS) }
                    .hasCauseInstanceOf(IllegalStateException::class.java)
                    .hasMessageContaining("memory reservation rejected")
            assertThat(callsForKey2.get()).isEqualTo(2)

            // Subsequent lookup once reservation is allowed must reload and propose the exact uncorrupted total.
            rejectReservations.set(false)
            assertThat(cache.get(2L, 20L)).containsExactly(column(2L, 20L))
            assertThat(callsForKey2.get()).isEqualTo(3)
            assertThat(observedReservations.last()).isEqualTo(2L * singleEntryBytes)
            assertThat(cache.get(2L, 20L)).containsExactly(column(2L, 20L))
            assertThat(callsForKey2.get()).isEqualTo(3)
        }
        finally {
            releaseLeader.countDown()
            executor.shutdownNow()
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
        }
    }

    @Test
    fun rejectedMemoryReservationOnOverflowPreservesExistingCacheAndBytesAndReloads() {
        val calls = AtomicInteger(0)
        val catalog = stubCatalog { tableId, snapshotId ->
            calls.incrementAndGet()
            listOf(column(tableId, snapshotId))
        }
        val rejectOverflow = AtomicBoolean(false)
        val observedReservations = CopyOnWriteArrayList<Long>()
        val cache = DucklakeColumnTreeCache(catalog) { proposedBytes ->
            observedReservations.add(proposedBytes)
            if (rejectOverflow.get()) {
                throw IllegalStateException("overflow reservation rejected")
            }
        }

        cache.get(1L, 0L)
        val singleEntryBytes = observedReservations.single()
        for (snapshot in 1L until 2048L) {
            cache.get(1L, snapshot)
        }
        assertThat(calls.get()).isEqualTo(2048)
        assertThat(observedReservations.last()).isEqualTo(2048L * singleEntryBytes)

        // Reject the 2049th (overflow) reservation: existing entries and retainedBytes must stay intact.
        rejectOverflow.set(true)
        assertThatThrownBy { cache.get(1L, 2048L) }
                .isInstanceOf(IllegalStateException::class.java)
                .hasMessage("overflow reservation rejected")
        assertThat(calls.get()).isEqualTo(2049)
        assertThat(observedReservations.last()).isEqualTo(singleEntryBytes)

        // Existing entries were NOT cleared when the overflow reservation was rejected.
        cache.get(1L, 0L)
        cache.get(1L, 2047L)
        assertThat(calls.get()).isEqualTo(2049)

        // Next lookup for the rejected key reloads and, once allowed, performs the overflow clear cleanly.
        rejectOverflow.set(false)
        assertThat(cache.get(1L, 2048L)).containsExactly(column(1L, 2048L))
        assertThat(calls.get()).isEqualTo(2050)
        assertThat(observedReservations.last()).isEqualTo(singleEntryBytes)

        cache.get(1L, 2048L)
        assertThat(calls.get()).isEqualTo(2050)
        cache.get(1L, 0L)
        assertThat(calls.get()).isEqualTo(2051)
        assertThat(observedReservations.last()).isEqualTo(2L * singleEntryBytes)
    }

    @Test
    fun rewriteDataFilesScopesPageSourceProviderPerInvocationNotConnectorLifetime() {
        val fs = MemoryFileSystem()
        val file1Path = Location.of("memory:///main/t/file1.parquet")
        val file2Path = Location.of("memory:///main/t/file2.parquet")
        writeSingleColumnParquet(fs, file1Path, listOf(1L, 2L))
        writeSingleColumnParquet(fs, file2Path, listOf(3L, 4L))

        val file1 = dataFile(1L, file1Path, fs.newInputFile(file1Path).length(), beginSnapshot = 1L, rowIdStart = 0L)
        val file2 = dataFile(2L, file2Path, fs.newInputFile(file2Path).length(), beginSnapshot = 1L, rowIdStart = 2L)
        val activeFiles = AtomicReference<List<DucklakeDataFile>>(listOf(file1))
        val columnTreeLoads = AtomicInteger(0)
        val commits = AtomicInteger(0)
        val col = DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "int64", true, null)

        val catalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "readSession" -> (args[0] as Supplier<*>).get()
                "isEncrypted" -> false
                "getCurrentSnapshotId" -> 2L
                "getSnapshot" -> dev.brikk.ducklake.catalog.DucklakeSnapshot(args[0] as Long, java.time.Instant.EPOCH, 1L, 10L, 10L)
                "getSpecVersion" -> "1.0"
                "getDataPath" -> "memory:///"
                "getSchema" -> DucklakeSchema(1L, UUID(0L, 1L), 1L, null, "main", "main", true)
                "getTable" -> DucklakeTable(1L, UUID(0L, 2L), 1L, null, 1L, "t", "t", true)
                "getTableById" -> DucklakeTable(1L, UUID(0L, 2L), 1L, null, 1L, "t", "t", true)
                "getDataFiles" -> activeFiles.get()
                "getTableColumns" -> listOf(col)
                "getAllColumnsWithParentage" -> {
                    columnTreeLoads.incrementAndGet()
                    listOf(col)
                }
                "getPartitionSpecs", "getDeleteFiles", "getInlinedDataInfos", "getInlinedFileDeletesBetween" ->
                    emptyList<Any>()
                "getFilePartitionValues", "getNameMaps" -> emptyMap<Any, Any>()
                "hasPartialDeleteFilesRequiringSnapshotFilter", "hasInlinedDeletes" -> false
                "rewriteDataFiles" -> {
                    commits.incrementAndGet()
                    null
                }
                else -> error("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        val config = DucklakeConfig().setDataPath("memory:///")
        val fsFactory = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem = fs
        }
        val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
        val pathResolver = DucklakePathResolver(catalog, config)
        val splitManager = DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
        val createdProviders = CopyOnWriteArrayList<DucklakePageSourceProvider>()
        val providerFactory = object : DucklakePageSourceProviderFactory(
                fsFactory, FileFormatDataSourceStats(), ParquetReaderConfig(), catalog, config, typeConverter) {
            override fun createDucklakePageSourceProvider(reportMemory: (Long) -> Unit): DucklakePageSourceProvider =
                super.createDucklakePageSourceProvider(reportMemory).also { createdProviders.add(it) }
        }

        val procedure = DucklakeRewriteDataFilesProcedure(
                catalog, fsFactory, typeConverter, pathResolver, splitManager, providerFactory, NodeVersion.UNKNOWN)
        assertThat(createdProviders)
                .`as`("singleton procedure construction must not retain a connector-lifetime PageSourceProvider")
                .isEmpty()

        // No-op invocation (< 2 candidate files) should not allocate a PageSourceProvider either.
        procedure.rewriteDataFiles(SESSION, AllowAllAccessControl(), "main", "t", "100MB", "512MB", false, 0L)
        assertThat(createdProviders).isEmpty()
        assertThat(commits.get()).isZero()

        // First real rewrite invocation: creates one provider and reuses its cache across both splits.
        activeFiles.set(listOf(file1, file2))
        columnTreeLoads.set(0)
        procedure.rewriteDataFiles(SESSION, AllowAllAccessControl(), "main", "t", "100MB", "512MB", false, 0L)
        assertThat(commits.get()).isEqualTo(1)
        assertThat(createdProviders).hasSize(1)
        // 1 direct procedure lookup at snapshot 2 + 1 cached lookup for snapshot 2 + 1 cached lookup for era 1
        // (reused across file1 and file2 rather than reloaded per split).
        assertThat(columnTreeLoads.get()).isEqualTo(3)

        // Second rewrite invocation on the same singleton procedure allocates a fresh provider.
        columnTreeLoads.set(0)
        procedure.rewriteDataFiles(SESSION, AllowAllAccessControl(), "main", "t", "100MB", "512MB", false, 0L)
        assertThat(commits.get()).isEqualTo(2)
        assertThat(createdProviders).hasSize(2)
        assertThat(createdProviders[0]).isNotSameAs(createdProviders[1])
        assertThat(columnTreeLoads.get()).isEqualTo(3)
    }

    @Test
    fun pageSourceProviderLoadsDistinctTableColumnTreesInParallel() {
        val fs = MemoryFileSystem()
        val file1Path = Location.of("memory:///main/t1/file1.parquet")
        val file2Path = Location.of("memory:///main/t2/file2.parquet")
        writeSingleColumnParquet(fs, file1Path, listOf(11L, 12L))
        writeSingleColumnParquet(fs, file2Path, listOf(21L, 22L))

        val enteredBoth = CountDownLatch(2)
        val release = CountDownLatch(1)
        val catalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "readSession" -> (args[0] as Supplier<*>).get()
                "getSnapshot" -> dev.brikk.ducklake.catalog.DucklakeSnapshot(args[0] as Long, java.time.Instant.EPOCH, 1L, 10L, 10L)
                "getAllColumnsWithParentage" -> {
                    val tableId = args[0] as Long
                    val snapshotId = args[1] as Long
                    enteredBoth.countDown()
                    check(release.await(5, TimeUnit.SECONDS)) { "Timed out waiting for release" }
                    listOf(DucklakeColumn(1L, snapshotId, null, tableId, 0L, "id", "int64", true, null))
                }
                else -> error("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        val reportedBytes = AtomicLong(0L)
        val provider = DucklakePageSourceProvider(
                { fs },
                FileFormatDataSourceStats(),
                ParquetReaderConfig().toParquetReaderOptions(),
                catalog,
                DucklakeConfig().setDataPath("memory:///"),
                DucklakeTypeConverter(TESTING_TYPE_MANAGER)) { reportedBytes.set(it) }

        val idHandle = DucklakeColumnHandle(1L, "id", BIGINT, true)
        val split1 = testingDucklakeSplit(
                file1Path.toString(), emptyList(), 0L, 2L, fs.newInputFile(file1Path).length(), "parquet", TupleDomain.all())
        val split2 = testingDucklakeSplit(
                file2Path.toString(), emptyList(), 0L, 2L, fs.newInputFile(file2Path).length(), "parquet", TupleDomain.all())
        val table1 = DucklakeTableHandle("main", "t1", 1L, 10L)
        val table2 = DucklakeTableHandle("main", "t2", 2L, 20L)

        val executor = Executors.newFixedThreadPool(2)
        try {
            val first = executor.submit<List<Long>> { readSingleBigintColumn(provider, table1, split1, idHandle) }
            val second = executor.submit<List<Long>> { readSingleBigintColumn(provider, table2, split2, idHandle) }
            assertThat(enteredBoth.await(5, TimeUnit.SECONDS))
                    .`as`("createPageSource calls for distinct tables must load column trees concurrently")
                    .isTrue()
            release.countDown()
            assertThat(first.get(5, TimeUnit.SECONDS)).containsExactly(11L, 12L)
            assertThat(second.get(5, TimeUnit.SECONDS)).containsExactly(21L, 22L)
            assertThat(reportedBytes.get()).isGreaterThan(0L)
        }
        finally {
            release.countDown()
            executor.shutdownNow()
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
        }
    }

    private fun readSingleBigintColumn(
            provider: DucklakePageSourceProvider,
            tableHandle: DucklakeTableHandle,
            split: DucklakeSplit,
            column: DucklakeColumnHandle): List<Long> {
        val values = mutableListOf<Long>()
        DucklakePageSourceDrains.drain(
                provider.createPageSource(null, SESSION, split, tableHandle, Optional.empty(), listOf(column), DynamicFilter.EMPTY)) { page ->
            val block = page.getBlock(0)
            for (position in 0 until page.positionCount) {
                values.add(BIGINT.getLong(block, position))
            }
        }
        return values
    }

    private fun awaitThreadWaiting(thread: Thread) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (System.nanoTime() < deadline) {
            val state = thread.state
            if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING || state == Thread.State.BLOCKED) {
                return
            }
            Thread.onSpinWait()
        }
        throw AssertionError("Thread did not reach a waiting state; last state=${thread.state}")
    }

    private fun stubCatalog(loader: (Long, Long) -> List<DucklakeColumn>): DucklakeCatalog =
        Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "getAllColumnsWithParentage" -> loader(args[0] as Long, args[1] as Long)
                else -> error("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

    private fun column(tableId: Long, snapshotId: Long): DucklakeColumn =
        DucklakeColumn(tableId * 100L, snapshotId, null, tableId, 0L, "col_%04d_%04d".format(tableId, snapshotId), "int64", true, null)

    private fun dataFile(
            fileId: Long,
            location: Location,
            sizeBytes: Long,
            beginSnapshot: Long,
            rowIdStart: Long): DucklakeDataFile =
        DucklakeDataFile(
                fileId, 1L, beginSnapshot, null, fileId, location.toString(), false, "parquet",
                2L, sizeBytes, 0L, rowIdStart, null, null, null, null, null, null)

    private fun writeSingleColumnParquet(fs: MemoryFileSystem, location: Location, values: List<Long>) {
        val schema = ParquetSchemaConverter(listOf(BIGINT), listOf("id"), false, false)
        val message = MessageType("fixture", listOf(schema.messageType.fields.single().withId(1)))
        ParquetWriter(
                fs.newOutputFile(location).create(),
                message,
                schema.primitiveTypes,
                ParquetWriterOptions.builder().build(),
                CompressionCodec.UNCOMPRESSED,
                "test",
                Optional.empty(),
                Optional.empty()).use { writer ->
            val blockBuilder = BIGINT.createBlockBuilder(null, values.size)
            values.forEach { BIGINT.writeLong(blockBuilder, it) }
            writer.write(Page(blockBuilder.build()))
        }
    }
}
