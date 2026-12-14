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
import dev.brikk.ducklake.trino.plugin.DucklakeLocalPathIdentity.Existing
import dev.brikk.ducklake.trino.plugin.DucklakeLocalPathIdentity.Missing
import dev.brikk.ducklake.trino.plugin.DucklakeLocalPathIdentity.Resolved
import io.trino.filesystem.Location
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import java.io.IOException
import java.nio.file.Path
import java.util.Locale

/** Comparison keys only: never rewrite a catalog path or a filesystem deletion target. */
class DucklakeFilePathIdentity internal constructor(
        private val config: FileSystemConfig,
        private val localIdentity: DucklakeLocalPathIdentity,
) {
    @Inject
    constructor(config: FileSystemConfig) : this(config, DucklakeLocalPathIdentity.NATIVE)

    data class Key(val namespace: String, val path: String) {
        fun directoryPrefix(): Key = copy(path = if (path.isEmpty() || path.endsWith('/')) path else "$path/")

        fun isUnder(prefix: Key): Boolean = namespace == prefix.namespace && path.startsWith(prefix.path)
    }

    fun key(path: String): Key {
        DucklakeS3BucketIdentity.rejectArn(path)
        val location = try {
            Location.of(path)
        }
        catch (e: IllegalArgumentException) {
            throw TrinoException(NOT_SUPPORTED, "DuckLake maintenance cannot safely compare an invalid location", e)
        }
        val scheme = location.scheme().orElse("")
        validateAuthority(location, scheme)
        val local = scheme == "file" || scheme == "local"
        if (DucklakeS3BucketIdentity.isS3Scheme(scheme)) {
            val bucket = DucklakeS3BucketIdentity.requirePlainBucket(location)
            if (config.isS3Enabled && scheme == scheme.lowercase(Locale.ENGLISH)) {
                // Object keys are literal: dots, repeated slashes, percent text, and case all matter.
                return Key("s3:$bucket", location.path())
            }
        }
        val relativePath = if (scheme.isEmpty()) path.removePrefix("/") else location.path()
        validateHierarchicalPath(relativePath)
        if (local && config.isLocalEnabled) {
            // Both schemes are routed through the same configured native-local root.
            return Key("local", relativePath)
        }
        val container = location.userInfo().map { "$it@" }.orElse("")
        val host = location.host().orElse("")
        val port = if (location.port().isPresent) ":${location.port().asInt}" else ""
        return Key("opaque:$scheme://$container$host$port", relativePath)
    }

    internal data class OrphanKey(val path: Key, val local: Resolved? = null)

    internal fun orphanKey(path: String, localRoot: Lazy<Path?>): OrphanKey {
        val key = key(path)
        if (key.namespace != "local") return OrphanKey(key)
        val root = localRoot.value ?: unsupported("native local paths without a verified filesystem root")
        val canonical = verifyLocalIdentity(path) { localIdentity.resolve(root, key.path) }
        return OrphanKey(key.copy(path = canonical.path), canonical)
    }

    internal fun hasOwnedLocalAncestor(local: Resolved, directories: Set<Existing>, missing: Set<Missing>): Boolean =
        verifyLocalIdentity(local.path) { localIdentity.hasOwnedAncestor(local.realPath, directories, missing) }

    internal fun candidateDirectoryKeys(parents: Set<Path>, beforeRead: (Path) -> Unit): Set<Existing> =
        verifyLocalIdentity("candidate ancestor directories") { localIdentity.candidateDirectoryKeys(parents, beforeRead) }

    private inline fun <T> verifyLocalIdentity(path: String, resolve: () -> T): T =
        try {
            resolve()
        }
        catch (e: IOException) {
            unverifiedLocalPath(path, e)
        }
        catch (e: IllegalArgumentException) {
            unverifiedLocalPath(path, e)
        }
        catch (e: SecurityException) {
            unverifiedLocalPath(path, e)
        }
    private fun unverifiedLocalPath(path: String, cause: Exception): Nothing =
        throw TrinoException(NOT_SUPPORTED, "Cannot verify native local path identity for '$path'; no files were deleted", cause)

    private fun validateAuthority(location: Location, scheme: String) {
        // Azure uses URI user-info for the container, not a credential.
        val azure = scheme in setOf("abfs", "abfss", "wasb", "wasbs")
        if (location.userInfo().isPresent && !azure) {
            unsupported("locations containing user information")
        }
        val local = scheme == "file" || scheme == "local"
        if (local && (location.host().isPresent || location.port().isPresent)) {
            unsupported("local locations containing an authority or port")
        }
    }

    private fun validateHierarchicalPath(path: String) {
        val noncanonical = path.startsWith('/') || path.contains("//") || path.contains('\\')
        val dotSegments = path.split('/').any { it == "." || it == ".." }
        if (noncanonical || dotSegments) {
            unsupported("noncanonical local/Hadoop paths; use one path spelling without dot segments or repeated separators")
        }
    }

    fun validateNamespaces(keys: Collection<Key>) {
        val namespaces = keys.mapTo(mutableSetOf()) { it.namespace }
        if (namespaces.size > 1 && namespaces.any { it.startsWith("opaque:") }) {
            unsupported("mixed Hadoop/unqualified or unsupported filesystem namespaces; " +
                    "use consistent path spellings because the active Hadoop filesystem identity is unavailable")
        }
    }

    fun validateListing(root: Key, entry: Key) {
        if (root.namespace != entry.namespace) {
            unsupported("a filesystem listing that changes the scan root's namespace")
        }
        if (root.namespace == "local" && !entry.isUnder(root.directoryPrefix())) {
            unsupported("a native local filesystem listing outside the scan root")
        }
    }

    private fun unsupported(reason: String): Nothing =
            throw TrinoException(NOT_SUPPORTED, "DuckLake maintenance cannot safely compare $reason; no files were deleted")
}
