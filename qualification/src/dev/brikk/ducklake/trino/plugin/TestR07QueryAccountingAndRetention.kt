/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dev.brikk.ducklake.trino.plugin

import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.spi.TrinoException
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Supplier

/**
 * Focused candidate regressions for shared thread-safe per-query accounting, views/tags/comments/lists
 * charging, retention policy eviction, teardown cleanup, safe no-query fallback, and unsupported states.
 */
@Timeout(60)
class TestR07QueryAccountingAndRetention {
    @Test
    fun concurrentCallbacksShareThreadSafePerQueryTotalsAndTeardownReleasesState() {
        withCatalog11(maxConnections = 4) { db, data ->
            val config = DucklakeConfig()
                .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                .setDataPath(data.toString())
                .setMaxCatalogConnections(4)
                .setEnableFinal11Reads(true)
                .setReadPageSize(1)
                .setReadMaxRows(500)
            JdbcDucklakeCatalog(config.toCatalogConfig()).use { jdbc ->
                val catalog = PagedDucklakeCatalog(jdbc, config)
                val threads = 4
                val barrier = CyclicBarrier(threads)
                val executor = Executors.newFixedThreadPool(threads)
                try {
                    // 4 threads each charge 125 rows -> exact 500 fits under thread-safe shared total.
                    catalog.beginQuery("q-exact")
                    val exactFutures = (1..threads).map {
                        executor.submit {
                            barrier.await(5, TimeUnit.SECONDS)
                            repeat(25) {
                                catalog.queryRead("q-exact", Supplier {
                                    catalog.chargePhysicalRows(5)
                                })
                            }
                        }
                    }
                    exactFutures.forEach { it.get(10, TimeUnit.SECONDS) }
                    // One more row on the same query crosses the shared 500-row cap.
                    assertThatThrownBy {
                        catalog.queryRead("q-exact", Supplier { catalog.chargePhysicalRows(1) })
                    }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("total physical rows budget")
                    // Poisoned state sticks across subsequent callbacks until teardown.
                    assertThatThrownBy {
                        catalog.queryRead("q-exact", Supplier { catalog.currentSnapshotId })
                    }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("total physical rows budget")
                    assertThat(catalog.retainedQueryCount()).isEqualTo(1)
                    catalog.cleanupQuery("q-exact")
                    assertThat(catalog.retainedQueryCount()).isZero()
                    assertThat(catalog.retiredTombstoneCount()).isEqualTo(1)
                    // Late callbacks on a cleaned-up query ID are rejected rather than recreating a fresh budget.
                    assertThatThrownBy {
                        catalog.queryRead("q-exact", Supplier { catalog.currentSnapshotId })
                    }.isInstanceOf(java.util.concurrent.CancellationException::class.java)

                    // Fresh query with a distinct ID succeeds after teardown.
                    assertThat(catalog.queryRead("q-exact-next", Supplier { catalog.currentSnapshotId })).isGreaterThan(0L)
                    catalog.cleanupQuery("q-exact-next")
                    assertThat(catalog.retainedQueryCount()).isZero()

                    // Concurrent page-budget storm across 4 threads exceeds 1024 shared pages.
                    val overflowCount = AtomicInteger()
                    val pageFutures = (1..threads).map {
                        executor.submit {
                            barrier.await(5, TimeUnit.SECONDS)
                            try {
                                repeat(200) {
                                    catalog.queryRead("q-pages", Supplier {
                                        val snap = catalog.currentSnapshotId
                                        catalog.listSchemas(snap)
                                    })
                                }
                            } catch (e: TrinoException) {
                                if (e.message?.contains("total planning page budget") == true) {
                                    overflowCount.incrementAndGet()
                                } else {
                                    throw e
                                }
                            }
                        }
                    }
                    pageFutures.forEach { it.get(15, TimeUnit.SECONDS) }
                    assertThat(overflowCount.get()).isGreaterThan(0)
                    catalog.cleanupQuery("q-pages")
                    assertThat(catalog.retainedQueryCount()).isZero()
                } finally {
                    executor.shutdownNow()
                    assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
                }
            }
        }
    }

    @Test
    fun viewsTagsCommentsAndListsAccumulateAcrossQueryCallbacks() {
        withCatalog11(
            extraDdl = "CREATE TABLE lake.t(i INTEGER, j VARCHAR); " +
                "INSERT INTO lake.t VALUES(1, 'a'); " +
                "CREATE VIEW lake.v AS SELECT i FROM lake.t",
        ) { db, data ->
            // Attach authored table/column comments and view tags in this disposable fixture to
            // exercise cumulative byte accounting across getView, listViews, getTableComment and
            // getColumnComments in the same query.
            val chunk = "x".repeat(50_000) // fits within catalog's 65,536-char per-comment cap (~150 KB UTF-8 upper bound)
            DriverManager.getConnection("jdbc:duckdb:$db").use { conn ->
                conn.createStatement().use { stmt ->
                    val (tableId, beginSnap) = stmt.executeQuery(
                        "SELECT table_id, begin_snapshot FROM ducklake_table WHERE table_name = 't' AND end_snapshot IS NULL",
                    ).use { rs ->
                        check(rs.next())
                        rs.getLong(1) to rs.getLong(2)
                    }
                    val colId = stmt.executeQuery(
                        "SELECT column_id FROM ducklake_column WHERE table_id = $tableId AND column_name = 'i' AND end_snapshot IS NULL",
                    ).use { rs ->
                        check(rs.next())
                        rs.getLong(1)
                    }
                    val viewId = stmt.executeQuery(
                        "SELECT view_id FROM ducklake_view WHERE view_name = 'v' AND end_snapshot IS NULL",
                    ).use { rs ->
                        check(rs.next())
                        rs.getLong(1)
                    }
                    stmt.execute(
                        "INSERT INTO ducklake_tag(object_id, begin_snapshot, end_snapshot, key, value) " +
                            "VALUES ($tableId, $beginSnap, NULL, 'comment', '$chunk')",
                    )
                    stmt.execute(
                        "INSERT INTO ducklake_column_tag(table_id, column_id, begin_snapshot, end_snapshot, key, value) " +
                            "VALUES ($tableId, $colId, $beginSnap, NULL, 'comment', '$chunk')",
                    )
                    stmt.execute(
                        "INSERT INTO ducklake_tag(object_id, begin_snapshot, end_snapshot, key, value) " +
                            "VALUES ($viewId, $beginSnap, NULL, 'custom.tag', '$chunk')",
                    )
                }
            }

            val config = DucklakeConfig()
                .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                .setDataPath(data.toString())
                .setMaxCatalogConnections(1)
                .setEnableFinal11Reads(true)
                .setReadPageSize(16)
            JdbcDucklakeCatalog(config.toCatalogConfig()).use { jdbc ->
                val catalog = PagedDucklakeCatalog(jdbc, config)
                val (schemaId, tableId, snapshotId) = catalog.readSession(Supplier {
                    val snap = catalog.currentSnapshotId
                    val schema = checkNotNull(catalog.getSchema("main", snap))
                    val table = checkNotNull(catalog.getTable("main", "t", snap))
                    Triple(schema.schemaId, table.tableId, snap)
                })

                // Single read of each surface fits cleanly.
                catalog.beginQuery("q-meta-small")
                catalog.queryRead("q-meta-small", Supplier {
                    assertThat(catalog.getTableComment(tableId, snapshotId)).hasSize(chunk.length)
                    assertThat(catalog.getColumnComments(tableId, snapshotId).values.single()).hasSize(chunk.length)
                    assertThat(catalog.listViews(schemaId, snapshotId).single().tags["custom.tag"]).hasSize(chunk.length)
                    assertThat(catalog.getView("main", "v", snapshotId)!!.tags["custom.tag"]).hasSize(chunk.length)
                    assertThat(catalog.getSortKeys(tableId, snapshotId)).isEmpty()
                    assertThat(catalog.getPartitionSpecsByIds(tableId, emptyList())).isEmpty()
                    assertThat(catalog.getFilePartitionValuesByFileIds(tableId, emptyList())).isEmpty()
                })
                catalog.cleanupQuery("q-meta-small")
                assertThat(catalog.retainedQueryCount()).isZero()

                // Repeated callbacks in ONE query accumulate views, tags, and comments to exceed 16 MiB.
                catalog.beginQuery("q-meta-overflow")
                assertThatThrownBy {
                    repeat(35) {
                        catalog.queryRead("q-meta-overflow", Supplier {
                            catalog.getTableComment(tableId, snapshotId)
                            catalog.getColumnComments(tableId, snapshotId)
                            catalog.listViews(schemaId, snapshotId)
                            catalog.getView("main", "v", snapshotId)
                        })
                    }
                }
                    .isInstanceOf(TrinoException::class.java)
                    .hasMessageContaining("total planning byte budget")
                catalog.cleanupQuery("q-meta-overflow")
                assertThat(catalog.retainedQueryCount()).isZero()
            }
        }
    }

    @Test
    fun safeNoQueryFallbackIsolatesCallsAndUnsupportedStatesRejectLoudly() {
        withCatalog11 { db, data ->
            val config = DucklakeConfig()
                .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                .setDataPath(data.toString())
                .setMaxCatalogConnections(1)
                .setEnableFinal11Reads(true)
                .setReadMaxRows(10)
            JdbcDucklakeCatalog(config.toCatalogConfig()).use { jdbc ->
                val catalog = PagedDucklakeCatalog(jdbc, config)

                // Safe no-query fallback: each detached readSession gets an isolated budget and never leaks into queries.
                repeat(3) {
                    catalog.readSession(Supplier { catalog.chargePhysicalRows(10) })
                }
                assertThat(catalog.retainedQueryCount()).isZero()

                // Detached failure does not poison subsequent detached calls.
                assertThatThrownBy {
                    catalog.readSession(Supplier { catalog.chargePhysicalRows(11) })
                }.hasMessageContaining("total physical rows budget")
                catalog.readSession(Supplier { catalog.chargePhysicalRows(10) })
                assertThat(catalog.retainedQueryCount()).isZero()

                // Reject blank query IDs across lifecycle methods.
                assertThatThrownBy { catalog.beginQuery("   ") }.isInstanceOf(IllegalArgumentException::class.java)
                assertThatThrownBy { catalog.queryRead("", Supplier { 1 }) }.isInstanceOf(IllegalArgumentException::class.java)
                assertThatThrownBy { catalog.cancelQuery(" ") }.isInstanceOf(IllegalArgumentException::class.java)
                assertThatThrownBy { catalog.cleanupQuery("\t") }.isInstanceOf(IllegalArgumentException::class.java)

                // Reject nested mismatched query ID or scope.
                assertThatThrownBy {
                    catalog.queryRead("q1", Supplier {
                        catalog.queryRead("q2", Supplier { 1 })
                    })
                }.isInstanceOf(IllegalStateException::class.java).hasMessageContaining("mismatch")
                assertThatThrownBy {
                    catalog.readSession(Supplier {
                        catalog.queryRead("q1", Supplier { 1 })
                    })
                }.isInstanceOf(IllegalStateException::class.java).hasMessageContaining("mismatch")
                assertThatThrownBy {
                    catalog.queryRead("q1", Any(), Supplier {
                        catalog.queryRead("q1", Any(), Supplier { 1 })
                    })
                }.isInstanceOf(IllegalStateException::class.java).hasMessageContaining("scope mismatch")

                // Nested null queryId inside an owned query reuses the outer query's budget safely.
                catalog.queryRead("q-nest", Supplier {
                    catalog.chargePhysicalRows(6)
                    catalog.readSession(Supplier { catalog.chargePhysicalRows(4) })
                })
                assertThatThrownBy {
                    catalog.queryRead("q-nest", Supplier { catalog.chargePhysicalRows(1) })
                }.hasMessageContaining("total physical rows budget")
                catalog.cleanupQuery("q-nest")
                catalog.cleanupQuery("q1")
                assertThat(catalog.retainedQueryCount()).isZero()

                // Reject catalog read outside an owned view.
                assertThatThrownBy { catalog.listSchemas(1L) }
                    .isInstanceOf(IllegalStateException::class.java)
                    .hasMessageContaining("owned connector read view")
            }
        }
    }

    @Test
    fun idleRetentionPolicyEvictsExpiredAndExcessIdleQueriesWithoutEvictingActiveOnes() {
        withCatalog11(maxConnections = 2) { db, data ->
            var nowNanos = 1_000_000_000L
            val config = DucklakeConfig()
                .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                .setDataPath(data.toString())
                .setMaxCatalogConnections(2)
                .setEnableFinal11Reads(true)
                .setReadMaxRows(10)
                .setReadTimeoutSeconds(60)
            JdbcDucklakeCatalog(config.toCatalogConfig()).use { jdbc ->
                val catalog = PagedDucklakeCatalog(
                    jdbc = jdbc,
                    config = config,
                    maxRetainedQueries = 2,
                    idleRetentionNanos = TimeUnit.SECONDS.toNanos(10),
                    clock = { nowNanos },
                )

                // Capacity eviction: 3 idle queries with maxRetainedQueries=2 evicts oldest idle ("q1").
                catalog.queryRead("q1", Supplier { catalog.chargePhysicalRows(8) })
                nowNanos += TimeUnit.SECONDS.toNanos(1)
                catalog.queryRead("q2", Supplier { catalog.chargePhysicalRows(8) })
                nowNanos += TimeUnit.SECONDS.toNanos(1)
                catalog.queryRead("q3", Supplier { catalog.chargePhysicalRows(8) })
                assertThat(catalog.retainedQueryCount()).isEqualTo(2)

                // q2 is still retained (8 + 3 = 11 > 10 fails), while evicted q1 starts fresh (8 <= 10 succeeds).
                assertThatThrownBy {
                    catalog.queryRead("q2", Supplier { catalog.chargePhysicalRows(3) })
                }.hasMessageContaining("total physical rows budget")
                catalog.queryRead("q1", Supplier { catalog.chargePhysicalRows(8) })

                // TTL expiration: advance past idleRetentionNanos -> idle entries expire on next access.
                nowNanos += TimeUnit.SECONDS.toNanos(15)
                catalog.queryRead("q-fresh", Supplier { catalog.chargePhysicalRows(1) })
                assertThat(catalog.retainedQueryCount()).isEqualTo(1)

                // Active in-flight query is NEVER evicted even when idle capacity is exceeded.
                val entered = CountDownLatch(1)
                val release = CountDownLatch(1)
                val executor = Executors.newSingleThreadExecutor()
                try {
                    val active = executor.submit {
                        catalog.queryRead("q-active", Supplier {
                            catalog.chargePhysicalRows(8)
                            entered.countDown()
                            check(release.await(10, TimeUnit.SECONDS))
                            catalog.chargePhysicalRows(2)
                        })
                    }
                    check(entered.await(5, TimeUnit.SECONDS))
                    nowNanos += TimeUnit.SECONDS.toNanos(20)
                    catalog.queryRead("q-idle-a", Supplier { catalog.chargePhysicalRows(1) })
                    nowNanos += TimeUnit.SECONDS.toNanos(1)
                    catalog.queryRead("q-idle-b", Supplier { catalog.chargePhysicalRows(1) })
                    release.countDown()
                    active.get(5, TimeUnit.SECONDS)
                    // q-active was not evicted while running and still holds its 10-row total.
                    assertThatThrownBy {
                        catalog.queryRead("q-active", Supplier { catalog.chargePhysicalRows(1) })
                    }.hasMessageContaining("total physical rows budget")
                } finally {
                    release.countDown()
                    executor.shutdownNow()
                    assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue()
                }

                // Bounded tombstones: retiring more than maxRetainedQueries evicts oldest tombstones, and TTL clears them.
                catalog.cleanupQuery("tomb-1")
                nowNanos += TimeUnit.SECONDS.toNanos(1)
                catalog.cleanupQuery("tomb-2")
                nowNanos += TimeUnit.SECONDS.toNanos(1)
                catalog.cleanupQuery("tomb-3")
                assertThat(catalog.retiredTombstoneCount()).isEqualTo(2)
                assertThatThrownBy { catalog.queryRead("tomb-3", Supplier { 1 }) }
                    .isInstanceOf(java.util.concurrent.CancellationException::class.java)
                nowNanos += TimeUnit.SECONDS.toNanos(15)
                catalog.cleanupQuery("tomb-4")
                assertThat(catalog.retiredTombstoneCount()).isEqualTo(1)
            }
        }
    }

    @Test
    fun plannedCatalogRowReservationsAndWorkerExecutionRowsAreTrackedSeparately() {
        withCatalog11(
            extraDdl = "CALL lake.set_option('data_inlining_row_limit', 0); " +
                "CREATE TABLE lake.t(i INTEGER); " +
                "INSERT INTO lake.t VALUES (1), (2), (3), (4), (5), (6)",
        ) { db, data ->
            val config = DucklakeConfig()
                .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                .setDataPath(data.toString())
                .setMaxCatalogConnections(1)
                .setEnableFinal11Reads(true)
                .setReadMaxRows(10)
            JdbcDucklakeCatalog(config.toCatalogConfig()).use { jdbc ->
                val catalog = PagedDucklakeCatalog(jdbc, config)
                val (tableId, snapshotId) = catalog.readSession(Supplier {
                    val snap = catalog.currentSnapshotId
                    checkNotNull(catalog.getTable("main", "t", snap)).tableId to snap
                })

                // Same query plans a 6-row file (plannedRows=6 <= 10) AND executes its 6-row footer
                // (executedRows=6 <= 10) on the same coordinator-worker node without double-counting.
                catalog.beginQuery("q-coord-worker")
                val files = catalog.queryRead("q-coord-worker", Supplier { catalog.getDataFiles(tableId, snapshotId) })
                assertThat(files).hasSize(1)
                assertThat(files.single().recordCount).isEqualTo(6L)
                catalog.queryRead("q-coord-worker", Supplier { catalog.chargePhysicalRows(6L) })

                // A second 6-row execution on the same query still fails the executedRows limit (12 > 10).
                assertThatThrownBy {
                    catalog.queryRead("q-coord-worker", Supplier { catalog.chargePhysicalRows(6L) })
                }
                    .isInstanceOf(TrinoException::class.java)
                    .hasMessageContaining("total physical rows budget")
                catalog.cleanupQuery("q-coord-worker")
                assertThat(catalog.retainedQueryCount()).isZero()
            }
        }
    }

    private fun withCatalog11(
        maxConnections: Int = 1,
        extraDdl: String = "CREATE TABLE lake.t(i INTEGER)",
        action: (Path, Path) -> Unit,
    ) {
        val root = Files.createTempDirectory("ducklake-r07-accounting-")
        try {
            val db = root.resolve("metadata.db")
            val data = Files.createDirectories(root.resolve("data"))
            DriverManager.getConnection("jdbc:duckdb:").use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("INSTALL ducklake; LOAD ducklake")
                    stmt.execute(
                        "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.1', " +
                            "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')",
                    )
                    stmt.execute(extraDdl)
                    stmt.execute("DETACH lake")
                }
            }
            check(maxConnections >= 1)
            action(db, data)
        } finally {
            Files.walk(root).use { paths ->
                paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
    }
}
