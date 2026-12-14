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
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentMap

/**
 * Full identity-bearing column tree per (tableId, snapshot), shared by Parquet field-id
 * resolution and inlined nested-field mapping. Bounded + cleared wholesale on overflow.
 *
 * Catalog loads execute per key outside any global monitor so cache hits and distinct-key misses
 * do not serialize behind a slow JDBC call, while same-key concurrent misses coalesce single-flight
 * with interruptible waits and without caching failures.
 */
internal class DucklakeColumnTreeCache(
        private val catalog: DucklakeCatalog,
        private val reportSharedMemory: (Long) -> Unit) {
    private val trees: ConcurrentMap<Key, List<DucklakeColumn>> = ConcurrentHashMap()
    private val inFlight: ConcurrentMap<Key, CompletableFuture<List<DucklakeColumn>>> = ConcurrentHashMap()
    private val stateLock = Any()
    private var retainedBytes = 0L

    private data class Key(val tableId: Long, val beginSnapshot: Long)

    fun get(tableId: Long, snapshotId: Long): List<DucklakeColumn> {
        val key = Key(tableId, snapshotId)
        trees[key]?.let { return it }
        while (true) {
            trees[key]?.let { return it }
            if (Thread.currentThread().isInterrupted) {
                throw CancellationException(
                        "Interrupted while loading column tree (tableId=$tableId, snapshotId=$snapshotId)")
            }
            val candidate = CompletableFuture<List<DucklakeColumn>>()
            val existing = inFlight.putIfAbsent(key, candidate)
            if (existing == null) {
                return loadAsLeader(key, tableId, snapshotId, candidate)
            }
            awaitInFlight(existing, tableId, snapshotId)?.let { return it }
        }
    }

    private fun loadAsLeader(
            key: Key,
            tableId: Long,
            snapshotId: Long,
            inFlightLoad: CompletableFuture<List<DucklakeColumn>>): List<DucklakeColumn> {
        var loaded: List<DucklakeColumn>? = null
        try {
            val result = trees[key] ?: publish(key, catalog.getAllColumnsWithParentage(tableId, snapshotId))
            loaded = result
            return result
        }
        finally {
            inFlight.remove(key, inFlightLoad)
            if (loaded != null) {
                inFlightLoad.complete(loaded)
            }
            else {
                inFlightLoad.cancel(false)
            }
        }
    }

    private fun awaitInFlight(
            inFlightLoad: CompletableFuture<List<DucklakeColumn>>,
            tableId: Long,
            snapshotId: Long): List<DucklakeColumn>? =
        try {
            inFlightLoad.get()
        }
        catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            throw CancellationException(
                    "Interrupted while waiting for column tree load (tableId=$tableId, snapshotId=$snapshotId)")
                    .apply { initCause(e) }
        }
        catch (_: CancellationException) {
            // Leader failed or was cancelled without populating the cache; retry under this
            // caller's own session instead of sharing the leader's failure.
            null
        }

    private fun publish(key: Key, tree: List<DucklakeColumn>): List<DucklakeColumn> =
        synchronized(stateLock) {
            trees[key]?.let { return it }
            val overflow = trees.size >= MAX_ENTRIES
            // Conservative retained-size reservation: map/key/list/record/boxed fields plus UTF-16
            // string storage (also covers compact strings). Reserve the proposed total BEFORE
            // mutating cache entries or retainedBytes so a rejected reservation leaves existing
            // entries, byte accounting, and subsequent lookups intact.
            val entryBytes = retainedSizeBytes(tree)
            val proposedBytes = if (overflow) entryBytes else retainedBytes + entryBytes
            reportSharedMemory(proposedBytes)
            if (overflow) {
                trees.clear()
            }
            trees[key] = tree
            retainedBytes = proposedBytes
            tree
        }

    private fun retainedSizeBytes(tree: List<DucklakeColumn>): Long =
        256L + tree.sumOf { column ->
            256L + 2L * (
                column.columnName.length +
                    column.columnType.length +
                    (column.initialDefault?.length ?: 0) +
                    (column.defaultValue?.length ?: 0) +
                    (column.defaultValueType?.length ?: 0) +
                    (column.defaultValueDialect?.length ?: 0))
        }

    private companion object {
        const val MAX_ENTRIES = 2048
    }
}
