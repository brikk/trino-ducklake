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

import java.io.BufferedOutputStream
import java.io.DataOutputStream
import java.io.IOException
import java.io.OutputStream
import java.util.zip.CRC32
import java.util.zip.CheckedOutputStream

/**
 * Encoder counterpart to [DucklakePuffinDeleteReader]: serializes a set of file-local deleted row
 * positions into a single DuckLake deletion-vector-v1 blob — the bare-blob shape DuckLake writes
 * for one deletion vector (`DuckLakePuffinWriter::Write` with a single blob, no PFA1 container).
 * Byte-exact to `DuckLakeDeletionVectorData::ToBlob`
 * (`ducklake/src/storage/ducklake_deletion_vector.cpp`); see [DucklakePuffinDeleteReader] for
 * the full layout. Both Trino and DuckDB read what this produces.
 */
object DucklakePuffinDeleteWriter {
    internal const val OUTPUT_BUFFER_BYTES = 8192
    private val DELETION_VECTOR_MAGIC = 0xd1d33964.toInt()

    /**
     * Writes a bare deletion vector, returning its exact file length without closing [output].
     * The little-endian count, high words and Roaring32 bodies are the portable Roaring64 format.
     */
    @Throws(IOException::class)
    fun writeBlob(positions: DucklakeLongSet, output: OutputStream): Long {
        positions.optimizeRuns()
        // The size prefix precedes the payload. Count serialized container bytes without buffering
        // them or depending on Roaring's global (legacy vs portable) serialization mode.
        val counter = DataOutputStream(OutputStream.nullOutputStream())
        positions.writePortable(counter)
        val checksummedLength = Math.addExact(Int.SIZE_BYTES, counter.size())
        val fileSize = Math.addExact(2 * Int.SIZE_BYTES, checksummedLength)

        val buffer = BufferedOutputStream(output, OUTPUT_BUFFER_BYTES)
        val framing = DataOutputStream(buffer)
        val crc = CRC32()
        val body = DataOutputStream(CheckedOutputStream(buffer, crc))
        framing.writeInt(checksummedLength)
        body.writeInt(DELETION_VECTOR_MAGIC)
        positions.writePortable(body)
        framing.writeInt(crc.value.toInt())
        buffer.flush()
        return fileSize.toLong()
    }
}
