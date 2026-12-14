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

/** A mounted subtree can hide retained ancestor inodes in either direction of the alias. */
internal class DucklakeLocalMountTable(
        private val openMountInfo: () -> Reader = { Files.newBufferedReader(Path.of("/proc/self/mountinfo")) },
) {
    data class Snapshot(val sweepRoot: Path, val coveringMounts: Set<String>)

    fun snapshot(sweepRoot: Path, checkNotCancelled: () -> Unit): Snapshot {
        val coveringMounts = checkMountInfo(sweepRoot) {
            checkNotCancelled()
            val text = openMountInfo().use { readBounded(it, checkNotCancelled) }
            require(text.endsWith('\n')) { "Empty or incomplete mount table" }

            val covering = mutableSetOf<String>()
            for (record in text.dropLast(1).splitToSequence('\n')) {
                checkNotCancelled()
                val mount = parseMount(record)
                val sourceRoot = mount.sourceRoot
                val destination = mount.destination
                // The source root is relative to its filesystem, not to the visible namespace.
                // Disjoint destination prefixes therefore cannot prove that a subtree is unrelated.
                if (sourceRoot != null && sourceRoot != FILESYSTEM_ROOT) {
                    failIsolation("mounted filesystem subtree '$sourceRoot' at '$destination' prevents verifying " +
                            "native local sweep root '$sweepRoot'")
                }
                if (destination == sweepRoot) {
                    failIsolation("mount at native local sweep root '$sweepRoot'")
                }
                if (destination.startsWith(sweepRoot)) {
                    failIsolation("nested mount '$destination' under native local sweep root '$sweepRoot'")
                }
                if (sweepRoot.startsWith(destination)) {
                    require(sourceRoot != null) { "A namespace handle cannot cover the sweep root" }
                    covering.add(record)
                }
            }
            require(covering.isNotEmpty()) { "No mount covers the verified sweep root" }
            covering
        }
        return Snapshot(sweepRoot, coveringMounts)
    }

    fun verifyUnchanged(before: Snapshot, checkNotCancelled: () -> Unit) {
        if (snapshot(before.sweepRoot, checkNotCancelled) != before) {
            failIsolation("mount table changed for native local sweep root '${before.sweepRoot}'")
        }
    }

    private inline fun <T> checkMountInfo(sweepRoot: Path, action: () -> T): T =
        try {
            action()
        }
        catch (e: IOException) {
            unverifiableMountInfo(sweepRoot, e)
        }
        catch (e: IllegalArgumentException) {
            unverifiableMountInfo(sweepRoot, e)
        }
        catch (e: SecurityException) {
            unverifiableMountInfo(sweepRoot, e)
        }

    private fun unverifiableMountInfo(root: Path, cause: Exception): Nothing =
        failIsolation("cannot verify mount table for native local sweep root '$root': ${cause.message}", cause)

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

    private data class Mount(val sourceRoot: Path?, val destination: Path)

    private fun parseMount(record: String): Mount {
        require(record.length <= MAX_MOUNTINFO_RECORD_CHARS) { "Mountinfo record exceeds the inspection limit" }
        val fields = record.split(' ')
        val separator = fields.indexOf("-")
        require(separator >= 6 && fields.size == separator + 4 && fields.none { it.isEmpty() }) {
            "Malformed mountinfo record"
        }
        val device = fields[2].split(':')
        require(device.size == 2 && device.all { it.toUIntOrNull() != null }) { "Invalid mountinfo device number" }
        require(fields[0].toUIntOrNull() != null && fields[1].toUIntOrNull() != null) { "Invalid mountinfo mount ID" }
        // Kernel namespace handles are files, not aliases into a data filesystem.
        val source = fields[3]
        val namespaceHandle = fields[separator + 1] == "nsfs" && fields[separator + 2] == "nsfs" &&
                NAMESPACE_HANDLE.matches(source)
        val sourceRoot = if (namespaceHandle) null else decodeMountPath(source)
        return Mount(sourceRoot, decodeMountPath(fields[4]))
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
        const val MAX_MOUNTINFO_CHARS = 4 * 1024 * 1024
        const val MAX_MOUNTINFO_RECORD_CHARS = 128 * 1024
    }
}
