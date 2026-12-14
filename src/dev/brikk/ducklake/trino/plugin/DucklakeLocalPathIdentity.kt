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

import java.io.IOException
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes

/** Resolves comparison keys on the host without changing catalog or filesystem operation paths. */
internal object DucklakeLocalPathIdentity {
    sealed interface Identity

    data class Existing(val fileKey: Any, val directory: Boolean) : Identity

    data class Missing(val parentKey: Any, val suffix: String) : Identity

    data class Resolved(val path: String, val realPath: Path, val identity: Identity)

    fun resolve(baseRoot: Path, relativePath: String): Resolved {
        val base = baseRoot.toAbsolutePath().normalize()
        val target = base.resolve(relativePath).normalize()
        require(target.startsWith(base)) { "Path escapes the native local root" }
        return resolveThroughExistingParent(target)
    }

    /**
     * Directory references own their members, including through another view of the same
     * directory. A missing reference records its nearest existing directory plus the suffix.
     */
    fun hasOwnedAncestor(path: Path, existing: Set<Existing>, missing: Set<Missing>): Boolean {
        if (existing.isEmpty() && missing.isEmpty()) return false
        var parent = path.parent
        while (parent != null) {
            val directory = readIdentity(parent)
            if (!directory.directory) throw IOException("Native local ancestor is not a directory: $parent")
            if (directory in existing ||
                    (missing.isNotEmpty() && Missing(directory.fileKey, parent.relativize(path).toString()) in missing)) {
                return true
            }
            parent = parent.parent
        }
        return false
    }

    private fun resolveThroughExistingParent(target: Path): Resolved {
        val missing = ArrayDeque<Path>()
        var current = target
        while (true) {
            val real = realPathIfPresent(current)
            if (real != null) return resolveFromExistingPath(real, missing)
            val parent = current.parent ?: throw IOException("Cannot resolve local parent: $target")
            missing.addFirst(current.fileName)
            current = parent
        }
    }

    private fun resolveFromExistingPath(real: Path, missing: Collection<Path>): Resolved {
        val existing = readIdentity(real)
        if (missing.isNotEmpty() && !existing.directory) {
            throw IOException("Canonical local parent is not a directory: $real")
        }
        val path = missing.fold(real) { parent, segment -> parent.resolve(segment) }
        val root = requireNotNull(path.root) { "Canonical local path is not absolute" }
        val key = root.relativize(path).toString()
        require(!key.contains('\\')) { "Canonical local path contains backslashes" }
        val identity = if (missing.isEmpty()) existing else Missing(existing.fileKey, real.relativize(path).toString())
        return Resolved(key, path, identity)
    }

    private fun readIdentity(path: Path): Existing {
        val attributes = Files.readAttributes(path, BasicFileAttributes::class.java, NOFOLLOW_LINKS)
        val key = attributes.fileKey()
        if (attributes.isSymbolicLink || key == null) throw IOException("No stable native local file key for $path")
        return Existing(key, attributes.isDirectory)
    }

    private fun realPathIfPresent(path: Path): Path? =
        try {
            path.toRealPath()
        }
        catch (missing: NoSuchFileException) {
            try {
                Files.readAttributes(path, BasicFileAttributes::class.java, NOFOLLOW_LINKS)
                // In particular, a dangling symlink is an entry whose destination we cannot prove.
                throw IOException("Cannot resolve existing local entry: $path", missing)
            }
            catch (_: NoSuchFileException) {
                null
            }
        }
}
