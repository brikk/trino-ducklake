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

import java.util.Locale

/**
 * Storage-root ownership mode for `system.remove_orphan_files`.
 *
 * - [DISABLED]: default; `remove_orphan_files` is refused (live and dry-run) because deleting
 *   unreferenced files under a shared or nested data root can destroy another catalog's or
 *   external engine's live data.
 * - [DEDICATED]: operator explicitly attests that this catalog exclusively owns a dedicated,
 *   non-overlapping storage root. The connector still validates canonical root isolation against
 *   every discoverable DuckLake catalog mounted on the same Trino server and refuses if overlap
 *   exists or isolation cannot be established.
 */
enum class DucklakeOrphanStorageRootOwnership {
    DISABLED,
    DEDICATED;

    companion object {
        fun fromString(value: String?): DucklakeOrphanStorageRootOwnership {
            val nonNull = value ?: throw IllegalArgumentException(
                    "ducklake.remove-orphan-files.storage-root-ownership must not be null")
            return try {
                valueOf(nonNull.trim().uppercase(Locale.ENGLISH))
            }
            catch (e: IllegalArgumentException) {
                throw IllegalArgumentException(
                        "Invalid ducklake.remove-orphan-files.storage-root-ownership value: '$value' " +
                                "(expected: disabled or dedicated)",
                        e)
            }
        }
    }
}
