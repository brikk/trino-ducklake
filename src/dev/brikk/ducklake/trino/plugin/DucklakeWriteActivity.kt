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

/** Coordinator lease spanning output creation and the transaction's terminal callback. */
internal class DucklakeWriteActivity(private val storage: DucklakeCatalogStorageRootHandle) : AutoCloseable {
    private var active = false
    private var closed = false

    @Synchronized
    fun begin() {
        check(!closed) { "Cannot start a DuckLake write after transaction completion" }
        if (!active) {
            storage.beginWriteActivity()
            active = true
        }
    }

    @Synchronized
    fun publish(action: () -> Unit) {
        check(active && !closed) { "Cannot publish a DuckLake write without an active transaction" }
        storage.observeWriteOutcome(action)
    }

    @Synchronized
    override fun close() {
        if (closed) return
        closed = true
        if (active) storage.endWriteActivity()
    }
}

internal fun DucklakeWriteActivity?.publishFiles(action: () -> Unit) {
    if (this == null) action() else publish(action)
}

internal inline fun <T> withFileWrite(
        storage: DucklakeCatalogStorageRootHandle?,
        action: (DucklakeWriteActivity?) -> T,
): T = storage?.newWriteActivity().use { activity ->
    activity?.begin()
    action(activity)
}
