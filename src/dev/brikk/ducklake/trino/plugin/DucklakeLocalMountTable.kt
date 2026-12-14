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

import dev.brikk.ducklake.trino.plugin.DucklakeStorageRootRegistry.Companion.failIsolation
import java.io.IOException
import java.io.Reader
import java.nio.file.Files
import java.nio.file.Path
import java.util.TreeMap
import java.util.TreeSet

/** A mounted subtree can hide retained ancestor inodes in either direction of the alias. */
internal class DucklakeLocalMountTable(
        private val openMountInfo: () -> Reader = { Files.newBufferedReader(Path.of("/proc/self/mountinfo")) },
) {
    data class Mount(
            val id: UInt,
            val parent: UInt,
            val device: String,
            val destination: Path,
            val fileSystemType: String,
            val source: String,
    )

    class Snapshot(private val byDestination: Map<Path, List<Mount>>) {
        private val destinations = byDestination.keys.mapTo(TreeSet()) { it.toString() }
        private val verifiedPaths = TreeMap<String, Path>()
        private var verifiedPathChars = 0

        fun requireVerifiedBacking(path: Path) {
            val prefix = if (path == FILESYSTEM_ROOT) "/" else "$path/"
            val previous = verifiedPaths.floorKey(prefix)
            if (previous != null && prefix.startsWith(previous)) return

            verifiedMountChain(path)
            // A verified directory has no nested mount, so its proof covers every child.
            while (true) {
                val child = verifiedPaths.ceilingKey(prefix)?.takeIf { it.startsWith(prefix) } ?: break
                verifiedPaths.remove(child)
                verifiedPathChars -= child.length
            }
            if (verifiedPaths.size >= MAX_VERIFIED_PATHS || prefix.length > MAX_VERIFIED_PATH_CHARS - verifiedPathChars) {
                failIsolation("native local mount verification path budget exhausted")
            }
            verifiedPaths[prefix] = path
            verifiedPathChars += prefix.length
        }

        fun verifyUnchanged(after: Snapshot, checkNotCancelled: () -> Unit) {
            for (path in verifiedPaths.values) {
                checkNotCancelled()
                if (verifiedMountChain(path) != after.verifiedMountChain(path)) {
                    failIsolation("mount table changed for native local path '$path'")
                }
            }
        }

        private fun verifiedMountChain(path: Path): List<Mount> {
            val covering = mutableListOf<Mount>()
            var ancestor: Path? = path
            while (ancestor != null) {
                val mounts = byDestination[ancestor]
                if (mounts != null) {
                    if (mounts.size != 1) {
                        failIsolation("cannot verify backing filesystem for '$path': stacked mounts at '$ancestor'")
                    }
                    val mount = mounts.single()
                    if (mount.fileSystemType !in VERIFIED_LOCAL_FILE_SYSTEMS) {
                        failIsolation("cannot verify backing filesystem for '$path': " +
                                "unsupported filesystem '${mount.fileSystemType}' at '$ancestor'")
                    }
                    covering.add(mount)
                }
                ancestor = ancestor.parent
            }
            if (covering.isEmpty()) failIsolation("no mount covers native local path '$path'")

            // Directory ownership cannot be proven across a mount below the directory.
            val nested = if (path == FILESYSTEM_ROOT) {
                destinations.higher("/")
            }
            else {
                val prefix = "$path/"
                destinations.ceiling(prefix)?.takeIf { it.startsWith(prefix) }
            }
            if (nested != null) failIsolation("nested mount '$nested' under native local path '$path'")
            return covering
        }

        fun requireSweepRoot(root: Path) {
            requireVerifiedBacking(root)
            if (root in byDestination) {
                failIsolation("mount at native local sweep root '$root'")
            }
        }
    }

    fun snapshot(checkNotCancelled: () -> Unit): Snapshot =
        checkMountInfo {
            checkNotCancelled()
            val text = openMountInfo().use { readBounded(it, checkNotCancelled) }
            require(text.endsWith('\n')) { "Empty or incomplete mount table" }

            val mounts = mutableListOf<Mount>()
            for (record in text.dropLast(1).splitToSequence('\n')) {
                checkNotCancelled()
                mounts.add(parseMount(record))
            }
            Snapshot(mounts.groupBy { it.destination })
        }

    fun verifyUnchanged(before: Snapshot, sweepRoot: Path?, checkNotCancelled: () -> Unit) {
        val after = snapshot(checkNotCancelled)
        sweepRoot?.let(after::requireSweepRoot)
        before.verifyUnchanged(after, checkNotCancelled)
    }

    private inline fun <T> checkMountInfo(action: () -> T): T =
        try {
            action()
        }
        catch (e: IOException) {
            unverifiableMountInfo(e)
        }
        catch (e: IllegalArgumentException) {
            unverifiableMountInfo(e)
        }
        catch (e: SecurityException) {
            unverifiableMountInfo(e)
        }

    private fun unverifiableMountInfo(cause: Exception): Nothing =
        failIsolation("cannot verify mount table for native local storage: ${cause.message}", cause)

    private fun readBounded(reader: Reader, checkNotCancelled: () -> Unit): String {
        val buffer = CharArray(8192)
        val text = StringBuilder()
        while (true) {
            checkNotCancelled()
            val count = reader.read(buffer)
            if (count == -1) return text.toString()
            require(count > 0) { "Mount table read did not advance" }
            require(count <= MAX_MOUNTINFO_CHARS - text.length) { "Mount table exceeds the inspection limit" }
            text.append(buffer, 0, count)
        }
    }

    private fun parseMount(record: String): Mount {
        require(record.length <= MAX_MOUNTINFO_RECORD_CHARS) { "Mountinfo record exceeds the inspection limit" }
        val fields = record.split(' ')
        val separator = fields.indexOf("-")
        require(separator >= 6 && fields.size == separator + 4 && fields.none { it.isEmpty() }) {
            "Malformed mountinfo record"
        }
        val device = fields[2].split(':')
        require(device.size == 2 && device.all { it.toUIntOrNull() != null }) { "Invalid mountinfo device number" }
        val id = requireNotNull(fields[0].toUIntOrNull()) { "Invalid mountinfo mount ID" }
        val parent = requireNotNull(fields[1].toUIntOrNull()) { "Invalid mountinfo parent ID" }
        // Kernel namespace handles are files, not aliases into a data filesystem.
        val destination = decodeMountPath(fields[4])
        val fileSystemType = fields[separator + 1]
        val source = fields[3]
        val namespaceHandle = fileSystemType == "nsfs" && fields[separator + 2] == "nsfs" &&
                NAMESPACE_HANDLE.matches(source)
        if (!namespaceHandle) {
            val sourceRoot = decodeMountPath(source)
            // The source root is relative to its filesystem, not to the visible namespace.
            if (sourceRoot != FILESYSTEM_ROOT) {
                failIsolation("mounted filesystem subtree '$sourceRoot' at '$destination' prevents verifying native local storage")
            }
        }
        return Mount(id, parent, fields[2], destination, fileSystemType, fields[separator + 2])
    }

    private fun decodeMountPath(encoded: String): Path {
        val decoded = buildString(encoded.length) {
            var offset = 0
            while (offset < encoded.length) {
                val current = encoded[offset++]
                if (current != '\\') {
                    append(current)
                    continue
                }
                require(offset + 3 <= encoded.length) { "Incomplete mountinfo path escape" }
                append(when (encoded.substring(offset, offset + 3)) {
                    "040" -> ' '
                    "011" -> '\t'
                    "012" -> '\n'
                    "134" -> '\\'
                    else -> throw IllegalArgumentException("Invalid mountinfo path escape")
                })
                offset += 3
            }
        }
        val path = Path.of(decoded)
        require(path.isAbsolute && path.normalize().toString() == decoded) {
            "Mountinfo path is not a normalized absolute path"
        }
        return path
    }

    private companion object {
        val FILESYSTEM_ROOT: Path = Path.of("/")
        val NAMESPACE_HANDLE = Regex("[a-z_]+:\\[[0-9]+\\]")
        // Local kernel filesystems with native device/inode identity. A network client,
        // userspace driver, or overlay can expose aliases with different file keys.
        val VERIFIED_LOCAL_FILE_SYSTEMS = setOf("ext2", "ext3", "ext4", "xfs", "tmpfs")
        const val MAX_MOUNTINFO_CHARS = 4 * 1024 * 1024
        const val MAX_MOUNTINFO_RECORD_CHARS = 128 * 1024
        const val MAX_VERIFIED_PATHS = 100_000
        const val MAX_VERIFIED_PATH_CHARS = 64 * 1024 * 1024
    }
}
