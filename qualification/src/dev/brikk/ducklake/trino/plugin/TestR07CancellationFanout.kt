package dev.brikk.ducklake.trino.plugin

import dev.brikk.ducklake.catalog.DucklakeCatalogConfig
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.TrinoFileSystemFactory
import io.trino.filesystem.TrinoInput
import io.trino.filesystem.TrinoInputFile
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorPageSource
import io.trino.spi.connector.DynamicFilter
import io.trino.spi.connector.EmptyPageSource
import io.trino.spi.type.BigintType.BIGINT
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.catchThrowable
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.io.IOException
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.Driver
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.sql.SQLException
import java.util.Optional
import java.util.Properties
import java.util.UUID
import java.util.concurrent.CancellationException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Supplier

/** Real adapter registration and catalog controls; the JDBC boundary injects cancel faults. */
@Timeout(30)
class TestR07CancellationFanout {
    @Test fun allRegisteredStatementsAreAttemptedAndFailuresRetainTheirDiagnostics() {
        FaultDriver().use { driver -> driver.catalog().use { jdbc ->
            val c = PagedDucklakeCatalog(jdbc, DucklakeConfig())
            val executor = Executors.newFixedThreadPool(3)
            val probes = mutableListOf<StatementProbe>()
            try {
                val reads = (1..3).map {
                    executor.submit<String?> { c.queryRead("query", Supplier { jdbc.getSpecVersion() }) }.also {
                        probes.add(driver.next())
                    }
                }
                val failures = listOf(SQLException("first driver", "57014"), IllegalStateException("second driver"))
                probes[0].cancelAction = { throw failures[0] }
                probes[1].cancelAction = { throw failures[1] }
                val failure = catchThrowable { c.cancelQuery("query") }
                assertThat(probes.map { it.cancels.get() }).containsExactly(1, 1, 1)
                assertThat(listOf(failure) + failure.suppressed).containsExactlyInAnyOrderElementsOf(failures)
                probes.forEach { it.release.countDown() }
                reads.forEach { read -> assertThatThrownBy { read.get(5, TimeUnit.SECONDS) }.isInstanceOf(ExecutionException::class.java) }
                c.cancelQuery("query")
                assertThat(probes.map { it.cancels.get() }).containsExactly(1, 1, 1)
                // Late callback on the cancelled query ID is rejected by its tombstone; a fresh query recovers.
                assertThatThrownBy { c.queryRead("query", Supplier { 7 }) }
                    .isInstanceOf(java.util.concurrent.CancellationException::class.java)
                assertThat(c.queryRead("query-recovery", Supplier { 7 })).isEqualTo(7)
            } finally {
                probes.forEach { it.release.countDown() }
                executor.shutdownNow()
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
            }
        } }
    }

    @Test fun blockingDriverDoesNotHoldRegistrationOrFinalCleanupLocks() {
        FaultDriver().use { driver -> driver.catalog().use { jdbc ->
            val c = PagedDucklakeCatalog(jdbc, DucklakeConfig())
            val executor = Executors.newFixedThreadPool(3)
            val cancelEntered = CountDownLatch(1)
            val cancelRelease = CountDownLatch(1)
            val read = executor.submit<String?> { c.queryRead("query", Supplier { jdbc.getSpecVersion() }) }
            val probe = driver.next()
            probe.cancelAction = { cancelEntered.countDown(); check(cancelRelease.await(10, TimeUnit.SECONDS)) }
            try {
                val cancellation = executor.submit { c.cancelQuery("query") }
                check(cancelEntered.await(5, TimeUnit.SECONDS))
                // Another query must both register and deregister while the first driver's cancel is held.
                val other = executor.submit<Int> { c.queryRead("other-query", Supplier { 9 }) }
                assertThat(other.get(2, TimeUnit.SECONDS)).isEqualTo(9)
                // Late callback on the cancelled query ID is rejected without blocking on the driver cancel.
                assertThatThrownBy { c.queryRead("query", Supplier { 9 }) }
                    .isInstanceOf(java.util.concurrent.CancellationException::class.java)
                probe.release.countDown()
                assertThatThrownBy { read.get(2, TimeUnit.SECONDS) }.isInstanceOf(ExecutionException::class.java)
                c.cancelQuery("query") // First read's final cleanup has already removed its control.
                assertThat(probe.cancels.get()).isEqualTo(1)
                cancelRelease.countDown()
                cancellation.get(5, TimeUnit.SECONDS)
                assertThat(c.queryRead("query-after-cancel", Supplier { 11 })).isEqualTo(11)
            } finally {
                cancelRelease.countDown()
                probe.release.countDown()
                executor.shutdownNow()
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
            }
        } }
    }

    @Test fun closeCancelsInFlightStatementsAndRejectsSubsequentReads() {
        FaultDriver().use { driver -> driver.catalog().use { jdbc ->
            val c = PagedDucklakeCatalog(jdbc, DucklakeConfig())
            val executor = Executors.newFixedThreadPool(2)
            val read = executor.submit<String?> { c.queryRead("q-close", Supplier { jdbc.getSpecVersion() }) }
            val probe = driver.next()
            try {
                c.close()
                assertThat(probe.cancels.get()).isEqualTo(1)
                assertThat(c.retainedQueryCount()).isZero()
                probe.release.countDown()
                assertThatThrownBy { read.get(5, TimeUnit.SECONDS) }.isInstanceOf(ExecutionException::class.java)
                assertThatThrownBy { c.beginQuery("after-close") }.isInstanceOf(IllegalStateException::class.java)
                assertThatThrownBy { c.queryRead("after-close", Supplier { 1 }) }.isInstanceOf(IllegalStateException::class.java)
                assertThatThrownBy { c.readSession(Supplier { 1 }) }.isInstanceOf(IllegalStateException::class.java)
            } finally {
                probe.release.countDown()
                executor.shutdownNow()
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
            }
        } }
    }

    @Test fun scopedCancellationJdbcFailureDoesNotPoisonSiblingOnSharedQuery() {
        FaultDriver().use { driver -> driver.catalog().use { jdbc ->
            val c = PagedDucklakeCatalog(jdbc, DucklakeConfig())
            val executor = Executors.newFixedThreadPool(2)
            val targetScope = Any()
            val siblingScope = Any()
            // Route through PagedDucklakeCatalog.getSpecVersion() so both callbacks go through attemptInView.
            val target = executor.submit<String?> { c.queryRead("q-shared", targetScope, Supplier { c.getSpecVersion() }) }
            val targetProbe = driver.next()
            targetProbe.executeFailure = SQLException("statement cancelled by scope", "57014")
            val sibling = executor.submit<String?> { c.queryRead("q-shared", siblingScope, Supplier { c.getSpecVersion() }) }
            val siblingProbe = driver.next()
            try {
                c.cancelScope(targetScope)
                assertThat(targetProbe.cancels.get()).isEqualTo(1)
                assertThat(siblingProbe.cancels.get()).isZero()

                targetProbe.release.countDown()
                assertThatThrownBy { target.get(5, TimeUnit.SECONDS) }.isInstanceOf(ExecutionException::class.java)

                // Sibling callback and subsequent callbacks on the same query survive unpoisoned.
                siblingProbe.release.countDown()
                assertThat(sibling.get(5, TimeUnit.SECONDS)).isEqualTo("1.0")
                val followup = executor.submit<String?> { c.queryRead("q-shared", Supplier { c.getSpecVersion() }) }
                driver.next().release.countDown()
                assertThat(followup.get(5, TimeUnit.SECONDS)).isEqualTo("1.0")

                // Pre-cancelled scope rejects immediately before registering or borrowing JDBC.
                val preCancelled = Any()
                c.cancelScope(preCancelled)
                assertThatThrownBy { c.queryRead("q-shared", preCancelled, Supplier { c.getSpecVersion() }) }
                    .isInstanceOf(java.util.concurrent.CancellationException::class.java)
                assertThat(driver.hasPending()).isFalse()

                c.cleanupQuery("q-shared")
                assertThat(c.retainedQueryCount()).isZero()
            } finally {
                targetProbe.release.countDown()
                siblingProbe.release.countDown()
                executor.shutdownNow()
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
            }
        } }
    }

    @Test fun sharedQueryDeadlineShrinksStatementTimeoutAndRejectsExpiredCallbacksBeforeBorrow() {
        FaultDriver().use { driver -> driver.catalog().use { jdbc ->
            var nowNanos = 1_000_000_000L
            val config = DucklakeConfig().setReadTimeoutSeconds(30)
            val c = PagedDucklakeCatalog(jdbc, config, clock = { nowNanos })
            c.beginQuery("q-deadline")
            val executor = Executors.newSingleThreadExecutor()
            try {
                val first = executor.submit<String?> { c.queryRead("q-deadline", Supplier { jdbc.getSpecVersion() }) }
                val firstProbe = driver.next()
                val firstTimeout = firstProbe.queryTimeoutSeconds.get()
                assertThat(firstTimeout).isBetween(10, 30)
                firstProbe.release.countDown()
                assertThat(first.get(5, TimeUnit.SECONDS)).isEqualTo("1.0")

                // Advance 28.1 seconds within the same query -> remaining ceiling is 2 seconds.
                nowNanos += TimeUnit.MILLISECONDS.toNanos(28_100)
                val second = executor.submit<String?> { c.queryRead("q-deadline", Supplier { jdbc.getSpecVersion() }) }
                val secondProbe = driver.next()
                val secondTimeout = secondProbe.queryTimeoutSeconds.get()
                assertThat(secondTimeout).isBetween(1, 2)
                assertThat(secondTimeout).isLessThan(firstTimeout)
                secondProbe.release.countDown()
                assertThat(second.get(5, TimeUnit.SECONDS)).isEqualTo("1.0")

                // Advance past the 30-second query deadline -> fails before borrowing or executing JDBC.
                nowNanos += TimeUnit.SECONDS.toNanos(2)
                assertThatThrownBy { c.queryRead("q-deadline", Supplier { jdbc.getSpecVersion() }) }
                    .hasMessageContaining("deadline expired")
                assertThat(driver.hasPending()).isFalse()

                c.cleanupQuery("q-deadline")
                assertThat(c.retainedQueryCount()).isZero()
            } finally {
                executor.shutdownNow()
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
            }
        } }
    }

    @Test fun postActionCancellationClosesUndeliveredPageSourceWithoutClosingBorrowedValues() {
        FaultDriver().use { driver -> driver.catalog().use { jdbc ->
            val c = PagedDucklakeCatalog(jdbc, DucklakeConfig())

            // Post-action query cancellation closes the newly constructed owned page source.
            val cancelledSource = TrackingPageSource()
            assertThatThrownBy {
                c.queryPageSourceSession("q-cancel-ps") {
                    c.cancelQuery("q-cancel-ps")
                    cancelledSource
                }
            }.isInstanceOf(CancellationException::class.java)
            assertThat(cancelledSource.closedCount.get()).isEqualTo(1)

            // Post-action scope cancellation also closes the newly constructed owned page source.
            val scope = Any()
            val scopeSource = TrackingPageSource()
            assertThatThrownBy {
                c.queryPageSourceSession("q-scope-ps", scope) {
                    c.cancelScope(scope)
                    scopeSource
                }
            }.isInstanceOf(CancellationException::class.java)
            assertThat(scopeSource.closedCount.get()).isEqualTo(1)

            // Delivered page sources stay open for the caller.
            val delivered = TrackingPageSource()
            assertThat(c.queryPageSourceSession("q-ok-ps") { delivered }).isSameAs(delivered)
            assertThat(delivered.closedCount.get()).isZero()

            // Generic queryRead must NOT close unrelated borrowed AutoCloseable return values.
            val borrowedClosed = AtomicInteger()
            val borrowed = AutoCloseable { borrowedClosed.incrementAndGet() }
            assertThatThrownBy {
                c.queryRead("q-borrowed", Supplier {
                    c.cancelQuery("q-borrowed")
                    borrowed
                })
            }.isInstanceOf(CancellationException::class.java)
            assertThat(borrowedClosed.get()).isZero()

            c.cleanupQuery("q-scope-ps")
            c.cleanupQuery("q-ok-ps")
        } }
    }

    @Test fun postActionDeadlineAndTeardownCloseUndeliveredPageSourceAndSuppressCloseFailure() {
        FaultDriver().use { driver -> driver.catalog().use { jdbc ->
            var nowNanos = 1_000_000_000L
            val c = PagedDucklakeCatalog(jdbc, DucklakeConfig().setReadTimeoutSeconds(10), clock = { nowNanos })
            c.beginQuery("q-deadline-ps")

            // Candidate post-action deadline expiration closes the page source and preserves primary failure.
            val closeBoom = IOException("deadline close boom")
            val deadlineSource = TrackingPageSource(closeFailure = closeBoom)
            val deadlineFailure = catchThrowable {
                c.queryPageSourceSession("q-deadline-ps") {
                    nowNanos += TimeUnit.SECONDS.toNanos(11)
                    deadlineSource
                }
            }
            assertThat(deadlineFailure)
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("deadline expired")
            assertThat(deadlineFailure.suppressed).containsExactly(closeBoom)
            assertThat(deadlineSource.closedCount.get()).isEqualTo(1)

            // Candidate JDBC session teardown failure closes the undelivered page source.
            val candidateTeardown = IllegalStateException("candidate jdbc teardown")
            val candidateCloseBoom = IOException("candidate close boom")
            val candidateTeardownSource = TrackingPageSource(closeFailure = candidateCloseBoom)
            val candidateFailure = try {
                catchThrowable {
                    c.queryPageSourceSession("q-teardown-ps") {
                        driver.rollbackFailure = candidateTeardown
                        candidateTeardownSource
                    }
                }
            } finally {
                driver.rollbackFailure = null
            }
            assertThat(candidateFailure).isSameAs(candidateTeardown)
            assertThat(candidateFailure.suppressed).containsExactly(candidateCloseBoom)
            assertThat(candidateTeardownSource.closedCount.get()).isEqualTo(1)

            // Normal (non-candidate) JDBC session teardown failure also closes the undelivered page source.
            val normalTeardown = IllegalStateException("normal jdbc teardown")
            val normalCloseBoom = IOException("normal close boom")
            val normalTeardownSource = TrackingPageSource(closeFailure = normalCloseBoom)
            val normalFailure = try {
                catchThrowable {
                    jdbc.queryPageSourceSession("q-normal-teardown") {
                        driver.rollbackFailure = normalTeardown
                        normalTeardownSource
                    }
                }
            } finally {
                driver.rollbackFailure = null
            }
            assertThat(normalFailure).isSameAs(normalTeardown)
            assertThat(normalFailure.suppressed).containsExactly(normalCloseBoom)
            assertThat(normalTeardownSource.closedCount.get()).isEqualTo(1)

            c.cleanupQuery("q-deadline-ps")
            c.cleanupQuery("q-teardown-ps")
        } }
    }

    @Test fun createPageSourcePostActionDeadlineClosesRealParquetPageSource(@TempDir root: Path) {
        val db = root.resolve("metadata.db")
        val data = Files.createDirectories(root.resolve("data"))
        DriverManager.getConnection("jdbc:duckdb:").use { connection ->
            connection.createStatement().use { statement ->
                statement.execute("INSTALL ducklake; LOAD ducklake")
                statement.execute(
                    "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.0', " +
                        "AUTOMATIC_MIGRATION FALSE, DATA_INLINING_ROW_LIMIT 0)")
                statement.execute("CREATE TABLE lake.t (id BIGINT)")
                statement.execute("INSERT INTO lake.t VALUES (1)")
                statement.execute("DETACH lake")
            }
        }
        val config = DucklakeConfig()
            .setCatalogDatabaseUrl("jdbc:duckdb:$db")
            .setDataPath(data.toString())
            .setMaxCatalogConnections(1)
            .setReadTimeoutSeconds(10)
        var nowNanos = 1_000_000_000L
        val openedInputs = AtomicInteger()
        val openInputs = AtomicInteger()
        val localFs = LocalFileSystemFactory(Path.of("/"))
        val trackingFsFactory = TrinoFileSystemFactory { session ->
            val delegate = localFs.create(session)
            proxy(TrinoFileSystem::class.java) { method, args ->
                val result = invoke(delegate, method, args)
                if (method.name == "newInputFile" && result is TrinoInputFile) {
                    proxy(TrinoInputFile::class.java) { fileMethod, fileArgs ->
                        val fileResult = invoke(result, fileMethod, fileArgs)
                        if (fileMethod.name == "newInput" && fileResult is TrinoInput) {
                            openedInputs.incrementAndGet()
                            openInputs.incrementAndGet()
                            // Expire the query deadline after the Parquet input is opened so
                            // ParquetPageSource is created and executeView fails post-action.
                            nowNanos += TimeUnit.SECONDS.toNanos(11)
                            proxy(TrinoInput::class.java) { inputMethod, inputArgs ->
                                if (inputMethod.name == "close") {
                                    openInputs.decrementAndGet()
                                }
                                invoke(fileResult, inputMethod, inputArgs)
                            }
                        } else fileResult
                    }
                } else result
            }
        }
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { jdbc ->
            val paged = PagedDucklakeCatalog(jdbc, config, clock = { nowNanos })
            val splitManager = DucklakeSplitManager(paged, config, DucklakePathResolver(paged, config), NoopSplitAffinityProvider())
            val provider = DucklakePageSourceProvider(
                trackingFsFactory,
                FileFormatDataSourceStats(),
                ParquetReaderConfig().toParquetReaderOptions(),
                paged,
                config,
                DucklakeTypeConverter(TESTING_TYPE_MANAGER))

            val (tableHandle, idColumn) = paged.queryRead("q-plan-parquet", Supplier {
                val snap = paged.currentSnapshotId
                val table = checkNotNull(paged.getTable("main", "t", snap))
                val col = paged.getTableColumns(table.tableId, snap).single { it.columnName == "id" }
                DucklakeTableHandle("main", "t", table.tableId, snap) to
                    DucklakeColumnHandle(col.columnId, col.columnName, BIGINT, true)
            })
            paged.cleanupQuery("q-plan-parquet")
            val split = allSplits(splitManager, tableHandle).single()
            paged.cleanupQuery("test_query_id")

            val scanSession = testingDucklakeSession(queryId = "q-scan-parquet")
            paged.beginQuery("q-scan-parquet")
            assertThatThrownBy {
                provider.createPageSource(
                    null,
                    scanSession,
                    split,
                    tableHandle,
                    Optional.empty(),
                    listOf(idColumn),
                    DynamicFilter.EMPTY)
            }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("deadline expired")
            assertThat(openedInputs.get()).isEqualTo(1)
            assertThat(openInputs.get()).isZero()
            paged.cleanupQuery("q-scan-parquet")
        }
    }

    private class TrackingPageSource(private val closeFailure: Throwable? = null) : ConnectorPageSource by EmptyPageSource() {
        val closedCount = AtomicInteger()
        override fun close() {
            closedCount.incrementAndGet()
            closeFailure?.let { throw it }
        }
    }

    private class StatementProbe {
        val release = CountDownLatch(1)
        val cancels = AtomicInteger()
        val queryTimeoutSeconds = AtomicInteger(-1)
        @Volatile var cancelAction: () -> Unit = {}
        @Volatile var executeFailure: SQLException? = null
    }

    private class FaultDriver : Driver by org.duckdb.DuckDBDriver(), AutoCloseable {
        private val delegate = org.duckdb.DuckDBDriver()
        private val url = "jdbc:r07-cancel:${UUID.randomUUID()}"
        private val executing = LinkedBlockingQueue<StatementProbe>()
        @Volatile var rollbackFailure: RuntimeException? = null
        init { DriverManager.registerDriver(this) }
        override fun acceptsURL(candidate: String?) = candidate == url
        override fun connect(candidate: String?, properties: Properties?): Connection? {
            if (!acceptsURL(candidate)) return null
            val connection = delegate.connect("jdbc:duckdb:", Properties())
            connection.createStatement().use {
                it.execute("CREATE TABLE ducklake_metadata(key VARCHAR, value VARCHAR, scope VARCHAR)")
                it.execute("INSERT INTO ducklake_metadata VALUES('version','1.0',NULL)")
            }
            return proxy(Connection::class.java) { method, args ->
                if (method.name == "rollback") {
                    rollbackFailure?.let { throw it }
                }
                val result = invoke(connection, method, args)
                if (method.name == "prepareStatement" && (args!![0] as String).contains("ducklake_metadata")) {
                    val probe = StatementProbe()
                    proxy(PreparedStatement::class.java) { call, parameters ->
                        when (call.name) {
                            "setQueryTimeout" -> {
                                probe.queryTimeoutSeconds.set(parameters!![0] as Int)
                                invoke(result!!, call, parameters)
                            }
                            "execute", "executeQuery" -> {
                                executing.add(probe)
                                check(probe.release.await(15, TimeUnit.SECONDS))
                                probe.executeFailure?.let { throw it }
                                invoke(result!!, call, parameters)
                            }
                            "cancel" -> { probe.cancels.incrementAndGet(); probe.cancelAction(); null }
                            else -> invoke(result!!, call, parameters)
                        }
                    }
                } else result
            }
        }
        fun hasPending(): Boolean = executing.isNotEmpty()
        fun next(): StatementProbe = checkNotNull(executing.poll(5, TimeUnit.SECONDS)) { "No registered executing statement" }
        fun catalog() = JdbcDucklakeCatalog(DucklakeCatalogConfig().apply {
            catalogDatabaseUrl = url
            maxCatalogConnections = 3
        })
        override fun close() { DriverManager.deregisterDriver(this) }
    }

    companion object {
        private fun invoke(target: Any, method: java.lang.reflect.Method, args: Array<out Any?>?): Any? =
            try { method.invoke(target, *(args ?: emptyArray())) } catch (e: InvocationTargetException) { throw e.targetException }
        private fun <T> proxy(type: Class<T>, action: (java.lang.reflect.Method, Array<out Any?>?) -> Any?): T =
            type.cast(Proxy.newProxyInstance(type.classLoader, arrayOf(type)) { _, method, args -> action(method, args) })
    }
}
