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

/**
 * Bounded, thread-safe coordinator-local LRU cache of untrusted-era discovery resume cursors,
 * keyed by `tableId`. Caps resident entries at [maxEntries] so repeated bounded
 * `rewrite_data_files` calls resume past previously scanned singleton-era prefixes without
 * accumulating unbounded coordinator state. Each scanning table acquires a versioned LRU entry via
 * [beginScan] so unrelated table updates or LRU evictions of other tables never discard its cursor
 * update, while same-table compactions or LRU eviction of the target table's own entry still
 * invalidate stale concurrent calls.
 */
internal class DucklakeRewriteDiscoveryCursors(
        private val maxEntries: Int = MAX_CURSOR_ENTRIES) {
    private val lock = Any()
    private var nextVersion: Long = 1L
    private val entries = object : LinkedHashMap<Long, TableState>(maxEntries, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Long, TableState>): Boolean =
            size > maxEntries
    }

    /**
     * Begins an untrusted-era discovery scan for [tableId], ensuring it holds a versioned entry
     * in the bounded LRU map so only concurrent modification or eviction of [tableId] itself can
     * invalidate the returned [CursorSnapshot].
     */
    fun beginScan(tableId: Long): CursorSnapshot = synchronized(lock) {
        val existing = entries[tableId]
        if (existing != null) {
            CursorSnapshot(existing.cursor, existing.version)
        }
        else {
            val version = nextVersion++
            entries[tableId] = TableState(cursor = null, version = version)
            CursorSnapshot(cursor = null, version = version)
        }
    }

    /** Read-only lookup of [tableId]'s current resume cursor without allocating an LRU entry. */
    fun peek(tableId: Long): DiscoveryCursor? = synchronized(lock) {
        entries[tableId]?.cursor
    }

    /**
     * Advances [tableId]'s cursor to [next] only if [tableId]'s own versioned entry is still
     * resident and unchanged since [snapshot]. Unrelated table updates, compactions, and LRU
     * evictions of other tables do not affect [tableId].
     */
    fun advanceIfUnchanged(tableId: Long, snapshot: CursorSnapshot, next: DiscoveryCursor?) {
        synchronized(lock) {
            val current = entries[tableId] ?: return
            if (current.version != snapshot.version || (next == null && current.cursor == null)) {
                return
            }
            entries[tableId] = TableState(next, nextVersion++)
        }
    }

    /**
     * Updates [tableId]'s cursor after a committed compaction. When [next] is null and [tableId]
     * has a resident entry (such as an in-flight scan or prior cursor), advances its version with
     * a null tombstone so stale concurrent calls cannot restore an old cursor; when [next] is null
     * and [tableId] has no entry, avoids unnecessary LRU churn.
     */
    fun updateAfterCompaction(tableId: Long, next: DiscoveryCursor?) {
        synchronized(lock) {
            if (next == null && !entries.containsKey(tableId)) {
                return
            }
            entries[tableId] = TableState(next, nextVersion++)
        }
    }

    /** Number of resident non-null resume cursors (tombstones excluded; total entries <= [maxEntries]). */
    fun size(): Int = synchronized(lock) { entries.values.count { it.cursor != null } }

    private data class TableState(val cursor: DiscoveryCursor?, val version: Long)

    sealed interface SourceEraKey {
        data class ByPartitionColumns(val versions: List<Triple<Long, Long?, String?>>) : SourceEraKey

        data class ByFileSnapshot(val beginSnapshot: Long, val partialMax: Long?) : SourceEraKey
    }

    data class PendingEra(val dataFilePath: String, val endSnapshot: Long?)

    data class DiscoveryCursor(
            val sourcePartitionId: Long?,
            val sourcePartitionValues: Map<Int, String?>,
            val resumeAfterBeginSnapshot: Long,
            val resumeAfterPath: String,
            val pendingUnmatchedByEra: Map<SourceEraKey, PendingEra> = emptyMap())

    data class CursorSnapshot(val cursor: DiscoveryCursor?, val version: Long)

    companion object {
        const val MAX_CURSOR_ENTRIES: Int = 128
        const val MIN_PENDING_ERAS_PER_CURSOR: Int = 64
        const val MAX_PENDING_ERAS_PER_CURSOR: Int = 1024
    }
}
