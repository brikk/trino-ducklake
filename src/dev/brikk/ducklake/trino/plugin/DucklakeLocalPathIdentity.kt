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
    fun key(baseRoot: Path, relativePath: String): String {
        val base = baseRoot.toAbsolutePath().normalize()
        val target = base.resolve(relativePath).normalize()
        require(target.startsWith(base)) { "Path escapes the native local root" }
        val real = resolveThroughExistingParent(target)
        val root = requireNotNull(real.root) { "Canonical local path is not absolute" }
        val key = root.relativize(real).toString()
        require(!key.contains('\\')) { "Canonical local path contains backslashes" }
        return key
    }

    private fun resolveThroughExistingParent(target: Path): Path {
        val missing = ArrayDeque<Path>()
        var current = target
        while (true) {
            val real = realPathIfPresent(current)
            if (real != null) {
                if (missing.isNotEmpty() && !Files.readAttributes(real, BasicFileAttributes::class.java).isDirectory) {
                    throw IOException("Canonical local parent is not a directory: $real")
                }
                return missing.fold(real) { parent, segment -> parent.resolve(segment) }
            }
            val parent = current.parent ?: throw IOException("Cannot resolve local parent: $target")
            missing.addFirst(current.fileName)
            current = parent
        }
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
