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
 * accumulating unbounded coordinator state, while per-table monotonic versions plus an LRU
 * eviction epoch ensure unrelated table activity never discards another table's cursor updates
 * while stale concurrent calls still cannot overwrite same-table compactions or evicted tombstones.
 */
internal class DucklakeRewriteDiscoveryCursors(
        private val maxEntries: Int = MAX_CURSOR_ENTRIES) {
    private val lock = Any()
    private var nextVersion: Long = 1L
    private var evictionEpoch: Long = 0L
    private val entries = object : LinkedHashMap<Long, TableState>(maxEntries, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Long, TableState>): Boolean {
            if (size > maxEntries) {
                evictionEpoch++
                return true
            }
            return false
        }
    }

    fun get(tableId: Long): CursorSnapshot = synchronized(lock) {
        val state = entries[tableId]
        CursorSnapshot(state?.cursor, state?.version ?: NO_ENTRY_VERSION, evictionEpoch)
    }

    /**
     * Advances [tableId]'s cursor to [next] only if no concurrent call on [tableId] modified or
     * cleared its cursor (and no LRU eviction invalidated an absent observation) since [snapshot].
     * Unrelated table updates and no-ops do not interfere with [tableId].
     */
    fun advanceIfUnchanged(tableId: Long, snapshot: CursorSnapshot, next: DiscoveryCursor?) {
        synchronized(lock) {
            val current = entries[tableId]
            val unchanged = if (current != null) {
                current.version == snapshot.version
            }
            else {
                snapshot.version == NO_ENTRY_VERSION && evictionEpoch == snapshot.evictionEpoch
            }
            if (!unchanged || (next == null && current?.cursor == null)) {
                return
            }
            entries[tableId] = TableState(next, nextVersion++)
        }
    }

    /**
     * Updates [tableId]'s cursor after a committed compaction. When [next] is null, stores a
     * bounded tombstone version so stale concurrent scans of [tableId] cannot restore an old
     * cursor even if they observed [tableId] before the compaction.
     */
    fun updateAfterCompaction(tableId: Long, next: DiscoveryCursor?) {
        synchronized(lock) {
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

    data class CursorSnapshot(val cursor: DiscoveryCursor?, val version: Long, val evictionEpoch: Long)

    companion object {
        private const val NO_ENTRY_VERSION: Long = 0L
        const val MAX_CURSOR_ENTRIES: Int = 128
        const val MIN_PENDING_ERAS_PER_CURSOR: Int = 64
        const val MAX_PENDING_ERAS_PER_CURSOR: Int = 1024
    }
}
