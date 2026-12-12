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
 * accumulating unbounded coordinator state, while monotonic epochs prevent stale concurrent calls
 * from overwriting newer compaction or cursor advancements.
 */
internal class DucklakeRewriteDiscoveryCursors(
        private val maxEntries: Int = MAX_CURSOR_ENTRIES) {
    private val lock = Any()
    private var epoch: Long = 0L
    private val cursors = object : LinkedHashMap<Long, DiscoveryCursor>(maxEntries, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Long, DiscoveryCursor>): Boolean =
            size > maxEntries
    }

    fun get(tableId: Long): CursorSnapshot = synchronized(lock) {
        CursorSnapshot(cursors[tableId], epoch)
    }

    /**
     * Advances [tableId]'s cursor to [next] only if no concurrent call has modified or invalidated
     * cursor state since [snapshot] was observed.
     */
    fun advanceIfUnchanged(tableId: Long, snapshot: CursorSnapshot, next: DiscoveryCursor?) {
        synchronized(lock) {
            if (epoch == snapshot.epoch) {
                if (next == null) {
                    cursors.remove(tableId)
                }
                else {
                    cursors[tableId] = next
                }
                epoch++
            }
        }
    }

    /** Updates [tableId]'s cursor after a committed compaction (clears when [next] is null). */
    fun updateAfterCompaction(tableId: Long, next: DiscoveryCursor?) {
        synchronized(lock) {
            if (next == null) {
                cursors.remove(tableId)
            }
            else {
                cursors[tableId] = next
            }
            epoch++
        }
    }

    fun size(): Int = synchronized(lock) { cursors.size }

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

    data class CursorSnapshot(val cursor: DiscoveryCursor?, val epoch: Long)

    companion object {
        const val MAX_CURSOR_ENTRIES: Int = 128
        const val MIN_PENDING_ERAS_PER_CURSOR: Int = 64
        const val MAX_PENDING_ERAS_PER_CURSOR: Int = 1024
    }
}
