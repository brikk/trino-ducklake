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

import io.trino.spi.type.Type

/**
 * One parquet leaf column chunk, paired with the DuckLake catalog field_id
 * the chunk maps to. Consumed by [DucklakeStatsExtractor] to emit
 * one `ducklake_file_column_stats` row per leaf.
 *
 * `parquetColumnIndex` is the leaf's position in the file's
 * `RowGroup.columns` list — depth-first leaf order in the parquet
 * schema. For Trino-written files it advances 0, 1, 2 in step with the
 * leaf walk over Trino types; for `add_files`-registered files it
 * tracks the file's own leaf order, including leaves that have no
 * corresponding catalog column (skipped via `ignore_extra_columns`).
 */
@JvmRecord
data class LeafStatsTarget(
        @get:JvmName("fieldId") val fieldId: Long,
        @get:JvmName("leafType") val leafType: Type,
        @get:JvmName("parquetColumnIndex") val parquetColumnIndex: Int,
        @get:JvmName("omitBounds") val omitBounds: Boolean = false)
