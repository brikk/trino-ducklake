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

import com.google.inject.Inject
import io.airlift.json.JsonCodec
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.catalog.DucklakeWriteFragment

open class DucklakeMetadataFactory @Inject constructor(
    private val catalog: DucklakeCatalog,
    private val typeConverter: DucklakeTypeConverter,
    private val snapshotResolver: DucklakeSnapshotResolver,
    private val fragmentCodec: JsonCodec<DucklakeWriteFragment>,
    private val deleteFragmentCodec: JsonCodec<DucklakeDeleteFragment>,
    private val pathResolver: DucklakePathResolver,
    config: DucklakeConfig,
    private val storageRootHandle: DucklakeCatalogStorageRootHandle? = null)
{
    private val temporalPartitionEncoding: DucklakeTemporalPartitionEncoding = config.getTemporalPartitionEncoding()

    open fun create(): DucklakeMetadata
    {
        return DucklakeMetadata(
                catalog,
                typeConverter,
                snapshotResolver.forTransaction(),
                fragmentCodec,
                deleteFragmentCodec,
                pathResolver,
                temporalPartitionEncoding,
                storageRootHandle?.newWriteActivity())
    }
}
