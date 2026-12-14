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
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.TrinoFileSystemFactory
import io.trino.filesystem.cache.CacheFileSystemFactory
import io.trino.filesystem.local.LocalFileSystem
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.filesystem.s3.S3FileSystemFactory
import io.trino.filesystem.switching.SwitchingFileSystemFactory
import io.trino.filesystem.tracing.TracingFileSystemFactory
import io.trino.filesystem.tracking.TrackingFileSystemFactory
import io.trino.spi.security.ConnectorIdentity

class DefaultDucklakeFileSystemFactory @Inject constructor(
    private val fileSystemFactory: TrinoFileSystemFactory,
    private val schemeFactories: Map<String, @JvmSuppressWildcards TrinoFileSystemFactory> = emptyMap(),
) : DucklakeFileSystemFactory {

    override fun create(identity: ConnectorIdentity): TrinoFileSystem {
        return fileSystemFactory.create(identity)
    }

    /**
     * Returns the positively identified built-in [LocalFileSystem] backing `"local"`/`"file"` when
     * wired through Trino's [io.trino.filesystem.manager.FileSystemModule] factory stack, or `null`
     * for any custom/unknown delegate so callers fail closed rather than enumerating one local tree
     * and deleting through a different wrapper.
     */
    internal fun verifiedNativeLocalFileSystem(identity: ConnectorIdentity, scheme: String): LocalFileSystem? {
        if (scheme != "local" && scheme != "file") {
            return null
        }
        if (fileSystemFactory.javaClass == LocalFileSystemFactory::class.java) {
            return exactLocalFileSystem(fileSystemFactory.create(identity))
        }
        if (!isBuiltInFileSystemModuleFactory(fileSystemFactory)) {
            return null
        }
        val schemeFactory = schemeFactories[scheme] ?: return null
        if (schemeFactory.javaClass != LocalFileSystemFactory::class.java) {
            return null
        }
        return exactLocalFileSystem(schemeFactory.create(identity))
    }

    /**
     * The unmapped Trino S3 factory uses one client. The security-mapped factory
     * selects a client per location, so it cannot certify an orphan sweep.
     */
    internal fun hasSingleNativeS3Route(): Boolean {
        if (fileSystemFactory is S3FileSystemFactory) {
            return true
        }
        if (!isBuiltInFileSystemModuleFactory(fileSystemFactory)) {
            return false
        }
        val s3 = schemeFactories["s3"] as? S3FileSystemFactory ?: return false
        return schemeFactories["s3a"] === s3 && schemeFactories["s3n"] === s3
    }

    private fun exactLocalFileSystem(fileSystem: TrinoFileSystem): LocalFileSystem? =
        if (fileSystem.javaClass == LocalFileSystem::class.java) fileSystem as LocalFileSystem else null

    private fun isBuiltInFileSystemModuleFactory(factory: TrinoFileSystemFactory): Boolean {
        val factoryClass = factory.javaClass
        return factoryClass == TracingFileSystemFactory::class.java ||
                factoryClass == TrackingFileSystemFactory::class.java ||
                factoryClass == CacheFileSystemFactory::class.java ||
                factoryClass == SwitchingFileSystemFactory::class.java
    }
}
