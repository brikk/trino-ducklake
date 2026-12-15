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

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import io.trino.filesystem.TrinoInputFile
import org.roaringbitmap.RoaringBitmap
import java.io.ByteArrayInputStream
import java.io.DataInputStream
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.AbstractMap.SimpleImmutableEntry
import java.util.zip.CRC32

/**
 * Reader for DuckLake's `.puffin` deletion-vector files. Two on-disk shapes exist (see
 * `ducklake/src/storage/ducklake_puffin.cpp` `DuckLakePuffinWriter::Write`):
 *
 *  1. **Bare blob** — a single deletion-vector-v1 blob written with NO surrounding container
 *     (what DuckLake writes when a file has one deletion vector). Its snapshot is the catalog
 *     `begin_snapshot`; the blob carries no embedded snapshot.
 *  2. **PFA1 container** — `Magic("PFA1") Blob1 … BlobN Footer`, written when deletions from
 *     multiple snapshots are CONSOLIDATED into one file ("partial" delete file, `partial_max`
 *     set). The JSON footer lists each blob's `offset`/`length` and a `ducklake-snapshot-id`
 *     property. A time-travel read at snapshot S must apply only the blobs whose snapshot id
 *     `<= S`.
 *
 * Mirror of upstream `DuckLakePuffinReader::ParseFooter` +
 * `DuckLakeDeleteFilter::ScanDeletionVectorFile`.
 *
 * Single deletion-vector blob layout (all length fields are 4 bytes):
 * <pre>
 *   bytes 0..3        vector_size              uint32 BIG-endian — length of (magic + bitmap_count + bitmaps),
 *                                              excluding vector_size itself and the trailing CRC
 *   bytes 4..7        magic                    0xD1 0xD3 0x39 0x64
 *   bytes 8..15       bitmap_count             int64 LITTLE-endian (DuckDB's Store/Load is native endian)
 *   for each bitmap:
 *     4 bytes         high_bits                int32 LITTLE-endian — high 32 bits of the row positions
 *                                              represented by the following Roaring bitmap
 *     N bytes         bitmap                   portable 32-bit Roaring serialization (CRoaring spec)
 *   bytes (end-3)..end CRC32                   uint32 BIG-endian — checksum over magic+bitmap_count+bitmaps
 * </pre>
 *
 * Row positions are reconstructed as `(high_bits << 32) | (low_bits & 0xFFFFFFFFL)`.
 */
object DucklakePuffinDeleteReader {
    private val DELETION_VECTOR_MAGIC = byteArrayOf(0xD1.toByte(), 0xD3.toByte(), 0x39.toByte(), 0x64.toByte())
    private const val MIN_BLOB_SIZE = 4 + 4 + 8 + 4 // vector_size + magic + bitmap_count + CRC, no bitmaps

    // PFA1 container constants (mirror ducklake_puffin.cpp).
    private val PUFFIN_MAGIC = byteArrayOf('P'.code.toByte(), 'F'.code.toByte(), 'A'.code.toByte(), '1'.code.toByte())
    private const val PUFFIN_MAGIC_SIZE = 4
    // FooterPayloadSize(4) + Flags(4) + trailing Magic(4).
    private const val PUFFIN_FOOTER_TAIL_SIZE = 4 + 4 + PUFFIN_MAGIC_SIZE
    private const val PUFFIN_MIN_FILE_SIZE = PUFFIN_MAGIC_SIZE + PUFFIN_MAGIC_SIZE + PUFFIN_FOOTER_TAIL_SIZE
    private const val DELETION_VECTOR_BLOB_TYPE = "deletion-vector-v1"
    private const val DUCKLAKE_SNAPSHOT_PROPERTY = "ducklake-snapshot-id"
    private const val NO_SNAPSHOT = -1L
    private val MAPPER = ObjectMapper()

    private data class PuffinBlob(val offset: Int, val length: Int, val snapshotId: Long = NO_SNAPSHOT)
    private data class DeletionGroup(val snapshot: Long, val positions: DucklakeLongSet)

    /** Sorted, with one primitive snapshot id and one compressed set per distinct tag. */
    private class DeletionGroups(private val groups: List<DeletionGroup>) : AbstractMap<Long, DucklakeLongSet>() {
        override val size: Int get() = groups.size

        override fun get(key: Long): DucklakeLongSet? {
            val index = groups.binarySearch { it.snapshot.compareTo(key) }
            return if (index >= 0) groups[index].positions else null
        }

        override fun containsKey(key: Long): Boolean = get(key) != null

        override val entries: Set<Map.Entry<Long, DucklakeLongSet>> = object : AbstractSet<Map.Entry<Long, DucklakeLongSet>>() {
            override val size: Int get() = groups.size
            override fun iterator(): Iterator<Map.Entry<Long, DucklakeLongSet>> =
                groups.asSequence().map { SimpleImmutableEntry(it.snapshot, it.positions) }.iterator()
        }
    }

    /** Compatibility view: point lookups probe the groups, and only iteration boxes individual rows. */
    private class DeletionSnapshots(private val groups: List<DeletionGroup>) : AbstractMap<Long, Long>() {
        override val size: Int = groups.sumOf { it.positions.size.toLong() }.coerceAtMost(Int.MAX_VALUE.toLong()).toInt()

        override fun get(key: Long): Long? {
            for (group in groups) {
                if (group.positions.containsLong(key)) return group.snapshot
            }
            return null
        }

        override fun containsKey(key: Long): Boolean = get(key) != null
        override fun containsValue(value: Long): Boolean = groups.any { it.snapshot == value && !it.positions.isEmpty() }

        override val entries: Set<Map.Entry<Long, Long>> = object : AbstractSet<Map.Entry<Long, Long>>() {
            override val size: Int get() = this@DeletionSnapshots.size
            override fun iterator(): Iterator<Map.Entry<Long, Long>> = sequence {
                for (group in groups) {
                    val positions = group.positions.longIterator()
                    while (positions.hasNext()) {
                        yield(SimpleImmutableEntry(positions.next(), group.snapshot))
                    }
                }
            }.iterator()
        }
    }

    /**
     * Read ALL deleted row positions from a puffin file, ignoring any embedded per-blob snapshots
     * (the union of every blob). Use this for a read at the latest snapshot, or for a non-partial
     * (single-blob) file.
     */
    @Throws(IOException::class)
    fun readDeletedPositions(inputFile: TrinoInputFile): DucklakeLongSet =
        decodeFile(readAllBytes(inputFile), inputFile.location().toString(), null)

    /**
     * Read the deleted positions visible at snapshot [snapshotFilterMax] from a CONSOLIDATED puffin
     * file. Mirrors `DuckLakeDeleteFilter::ScanDeletionVectorFile`:
     *  - if NO blob carries an embedded snapshot id → the file isn't snapshot-partitioned; return the
     *    full union (every deletion applies — same as [readDeletedPositions]);
     *  - if EVERY blob carries one → return only the positions of blobs whose snapshot id
     *    `<= snapshotFilterMax` (deletions that had taken effect by the read snapshot);
     *  - a MIX is corrupt (DuckLake rejects it identically).
     */
    @Throws(IOException::class)
    fun readDeletedPositions(inputFile: TrinoInputFile, snapshotFilterMax: Long): DucklakeLongSet =
        decodeFile(readAllBytes(inputFile), inputFile.location().toString(), snapshotFilterMax)

    /** Earliest deletion snapshot per position, or null for a bare/untagged legacy vector. */
    @Throws(IOException::class)
    fun readDeletionSnapshotsIfPresent(inputFile: TrinoInputFile): Map<Long, Long>? =
        decodeDeletionSnapshotsIfPresent(readAllBytes(inputFile), inputFile.location().toString())

    @JvmOverloads
    @Throws(IOException::class)
    fun readDeletionGroupsIfPresent(inputFile: TrinoInputFile, snapshotWindow: LongRange? = null): Map<Long, DucklakeLongSet>? =
        decodeDeletionGroupsIfPresent(readAllBytes(inputFile), inputFile.location().toString(), snapshotWindow)

    @Throws(IOException::class)
    fun decodeDeletionSnapshotsIfPresent(data: ByteArray, path: String): Map<Long, Long>? =
        collectDeletionGroups(data, path, null)?.let(::DeletionSnapshots)

    internal fun decodeDeletionGroupsIfPresent(
        data: ByteArray,
        path: String,
        snapshotWindow: LongRange? = null,
    ): Map<Long, DucklakeLongSet>? = collectDeletionGroups(data, path, snapshotWindow)?.let(::DeletionGroups)

    private fun collectDeletionGroups(data: ByteArray, path: String, snapshotWindow: LongRange?): List<DeletionGroup>? {
        val blobs = verifiedBlobs(data, path)
        if (blobs.none { it.snapshotId != NO_SNAPSHOT }) return null
        val result = ArrayList<DeletionGroup>()
        val seen = DucklakeLongSet()
        // Native containers hold cumulative vectors. The earliest tag is the event, not the
        // container's begin_snapshot, and not current-path minus an identical previous path.
        for (blob in blobs.sortedWith { left, right -> left.snapshotId.compareTo(right.snapshotId) }) {
            val snapshot = blob.snapshotId
            val positions = decodeVerifiedBlob(data, blob.offset, blob.length)
            if (snapshotWindow == null || snapshot in snapshotWindow) {
                positions.subtractInPlace(seen)
                val previous = result.lastOrNull()
                if (previous?.snapshot == snapshot) {
                    previous.positions.addAll(positions)
                } else {
                    result.add(DeletionGroup(snapshot, positions))
                }
            }
            // Earlier vectors must contribute to seen even when outside the reporting window.
            if (snapshotWindow == null || snapshot <= snapshotWindow.last) {
                seen.addAll(positions)
            }
        }
        return result
    }

    /**
     * Decode an entire puffin file (raw bytes) into deleted positions, applying [snapshotFilterMax]
     * if non-null (see [readDeletedPositions]). Visible for testing so unit tests can exercise the
     * PFA1-container + per-blob snapshot logic without filesystem plumbing.
     */
    @Throws(IOException::class)
    fun decodeFile(data: ByteArray, path: String, snapshotFilterMax: Long?): DucklakeLongSet {
        val blobs = verifiedBlobs(data, path)
        val positions = DucklakeLongSet()
        for (blob in blobs) {
            if (snapshotFilterMax != null && blob.snapshotId != NO_SNAPSHOT && blob.snapshotId > snapshotFilterMax) {
                continue
            }
            positions.addAll(decodeVerifiedBlob(data, blob.offset, blob.length))
        }
        return positions
    }

    @Throws(IOException::class)
    private fun readAllBytes(inputFile: TrinoInputFile): ByteArray {
        val length = inputFile.length()
        if (length > Int.MAX_VALUE) {
            throw IOException("Puffin delete file is unreasonably large: $length bytes (path=${inputFile.location()})")
        }
        val data = ByteArray(length.toInt())
        inputFile.newStream().use { `in` ->
            var read = 0
            while (read < data.size) {
                val n = `in`.read(data, read, data.size - read)
                if (n < 0) {
                    throw IOException("Unexpected EOF reading puffin delete file at offset $read of ${data.size} (path=${inputFile.location()})")
                }
                read += n
            }
        }
        return data
    }

    /**
     * Parse a puffin file into its blob regions. A real PFA1 container is parsed via its JSON
     * footer (capturing each blob's `ducklake-snapshot-id`); a bare deletion-vector blob is the
     * whole file as one untagged blob.
     */
    @Throws(IOException::class)
    private fun verifiedBlobs(data: ByteArray, path: String): List<PuffinBlob> {
        val blobs = when {
            data.size >= PUFFIN_MIN_FILE_SIZE && regionEquals(data, 0, PUFFIN_MAGIC) -> parseContainerBlobs(data, path)
            isBareDeletionVector(data) -> listOf(PuffinBlob(0, data.size))
            else -> fail("File is not a valid deletion vector — magic mismatch: $path")
        }
        val tagged = blobs.count { it.snapshotId != NO_SNAPSHOT }
        if (tagged != 0 && tagged != blobs.size) {
            fail("Puffin delete file mixes deletion vectors with and without a snapshot id: $path")
        }
        // Check the whole file before passing any deletion vector to a bitmap decoder.
        for (blob in blobs) {
            verifyBlobIntegrity(data, blob.offset, blob.length)
        }
        return blobs
    }

    private fun fail(message: String, cause: Throwable? = null): Nothing = throw IOException(message, cause)

    /** PFA1 footer: `Magic | FooterPayload | FooterPayloadSize(4 LE) | Flags(4) | Magic`. */
    @Throws(IOException::class)
    private fun parseContainerBlobs(data: ByteArray, path: String): List<PuffinBlob> {
        val payloadStart = locateFooterPayload(data, path)
        val payloadSize = data.size - PUFFIN_FOOTER_TAIL_SIZE - payloadStart
        val blobSectionEnd = payloadStart - PUFFIN_MAGIC_SIZE
        val root: JsonNode? = MAPPER.readTree(data, payloadStart, payloadSize)
        val blobsNode = root?.get("blobs")
        if (blobsNode == null || !blobsNode.isArray) {
            fail("Puffin file corrupt — footer has no valid \"blobs\" list: $path")
        }
        val result = mutableListOf<PuffinBlob>()
        for (blobNode in blobsNode) {
            parseBlobEntry(blobNode, blobSectionEnd, path)?.let { result.add(it) }
        }
        return result
    }

    /** Validate the PFA1 footer and return the offset where the JSON FooterPayload begins. */
    private fun locateFooterPayload(data: ByteArray, path: String): Int {
        val size = data.size
        if (!regionEquals(data, size - PUFFIN_MAGIC_SIZE, PUFFIN_MAGIC)) {
            fail("Puffin file corrupt — trailing magic mismatch: $path")
        }
        val flags = leInt(data, size - PUFFIN_MAGIC_SIZE - 4)
        val payloadSize = leInt(data, size - PUFFIN_FOOTER_TAIL_SIZE)
        if (flags != 0 || payloadSize < 0 || payloadSize > size - PUFFIN_MIN_FILE_SIZE) {
            fail("Puffin file corrupt — unsupported flags ($flags) or footer payload size out of range: $path")
        }
        val payloadStart = size - PUFFIN_FOOTER_TAIL_SIZE - payloadSize
        if (!regionEquals(data, payloadStart - PUFFIN_MAGIC_SIZE, PUFFIN_MAGIC)) {
            fail("Puffin file corrupt — footer magic mismatch: $path")
        }
        return payloadStart
    }

    /** Parse one footer blob entry; null for blob types we don't handle (DuckLake skips them too). */
    private fun parseBlobEntry(blobNode: JsonNode, blobSectionEnd: Int, path: String): PuffinBlob? {
        if (blobNode.get("type")?.asText() != DELETION_VECTOR_BLOB_TYPE) {
            return null
        }
        val offset = blobNode.get("offset")?.asInt(-1) ?: -1
        val blobLen = blobNode.get("length")?.asInt(-1) ?: -1
        if (offset < PUFFIN_MAGIC_SIZE || blobLen < 0 || offset > blobSectionEnd - blobLen) {
            fail("Puffin file corrupt — blob offset/length out of range: $path")
        }
        val tag = blobNode.get("properties")?.get(DUCKLAKE_SNAPSHOT_PROPERTY)
        val snapshotId = tag?.asText()?.toLongOrNull() ?: NO_SNAPSHOT
        if (tag != null && snapshotId < 0) {
            fail("Puffin file corrupt — invalid $DUCKLAKE_SNAPSHOT_PROPERTY: $path")
        }
        return PuffinBlob(offset, blobLen, snapshotId)
    }

    private fun isBareDeletionVector(data: ByteArray): Boolean =
        data.size >= 4 + DELETION_VECTOR_MAGIC.size && regionEquals(data, 4, DELETION_VECTOR_MAGIC)

    private fun regionEquals(data: ByteArray, offset: Int, expected: ByteArray): Boolean {
        if (offset < 0 || offset + expected.size > data.size) {
            return false
        }
        for (i in expected.indices) {
            if (data[offset + i] != expected[i]) {
                return false
            }
        }
        return true
    }

    /** Little-endian 4-byte int at [offset]. */
    private fun leInt(data: ByteArray, offset: Int): Int =
        (data[offset].toInt() and 0xFF) or
            ((data[offset + 1].toInt() and 0xFF) shl 8) or
            ((data[offset + 2].toInt() and 0xFF) shl 16) or
            ((data[offset + 3].toInt() and 0xFF) shl 24)

    /**
     * Decode a single bare deletion-vector blob (offset 0, whole array). Visible for testing.
     */
    @Throws(IOException::class)
    fun decodeBlob(blob: ByteArray): DucklakeLongSet {
        verifyBlobIntegrity(blob, 0, blob.size)
        return decodeVerifiedBlob(blob, 0, blob.size)
    }

    /** Only inspect the fixed framing and raw checksummed bytes here. */
    private fun verifyBlobIntegrity(data: ByteArray, start: Int, length: Int) {
        if (length < MIN_BLOB_SIZE) {
            fail("Puffin delete blob too small: $length bytes (minimum $MIN_BLOB_SIZE)")
        }
        val framing = ByteBuffer.wrap(data)
        val vectorSize = Integer.toUnsignedLong(framing.getInt(start))
        val checksummedLength = length - 2 * Int.SIZE_BYTES // exclude vector_size and CRC
        if (vectorSize != checksummedLength.toLong()) {
            fail("Puffin blob vector_size $vectorSize inconsistent with blob length $length")
        }
        val checksummedStart = start + Int.SIZE_BYTES
        if (!regionEquals(data, checksummedStart, DELETION_VECTOR_MAGIC)) {
            fail("Puffin blob magic mismatch — not a DuckLake deletion vector file")
        }
        val storedCrc = Integer.toUnsignedLong(framing.getInt(checksummedStart + checksummedLength))
        val crc = CRC32()
        crc.update(data, checksummedStart, checksummedLength)
        if (crc.value != storedCrc) {
            fail("Puffin blob CRC mismatch: stored=${storedCrc.toString(16)} computed=${crc.value.toString(16)}")
        }
    }

    private fun decodeVerifiedBlob(data: ByteArray, start: Int, length: Int): DucklakeLongSet {
        // Bound both Roaring readers to the checked payload, excluding the framing and checksum.
        val payloadOffset = Int.SIZE_BYTES + DELETION_VECTOR_MAGIC.size
        val payloadLength = length - payloadOffset - Int.SIZE_BYTES
        val buf = ByteBuffer.wrap(data, start + payloadOffset, payloadLength).slice().order(ByteOrder.LITTLE_ENDIAN)
        val bitmapCount = buf.getLong()
        // Each bitmap needs at least four bytes for the high word before its Roaring body.
        val bytesForBitmaps = buf.remaining()
        if (bitmapCount < 0 || bitmapCount > bytesForBitmaps / 4L) {
            fail("Implausible bitmap_count $bitmapCount for $bytesForBitmaps remaining puffin-blob bytes")
        }

        val positions = decodeBitmaps(buf, bitmapCount)
        if (buf.hasRemaining()) {
            fail("Puffin blob has ${buf.remaining()} unconsumed bytes in its deletion vector")
        }
        return positions
    }

    /**
     * Decode [bitmapCount] `(high_bits, Roaring)` entries from [buf], reconstructing each position as
     * `(high_bits << 32) | (low & 0xFFFFFFFF)`. Per-bitmap reads can throw unchecked
     * buffer, size and Roaring-format errors on a truncated or garbage body; those are
     * translated to IOException so a corrupt file fails the split the same clean way every other
     * corruption mode does.
     */
    private fun decodeBitmaps(buf: ByteBuffer, bitmapCount: Long): DucklakeLongSet {
        val failure = try {
            if (bitmapCount > 1) validateHighWords(buf.duplicate().order(ByteOrder.LITTLE_ENDIAN), bitmapCount)
            // DuckLake's count/high-word/Roaring32 payload is the portable Roaring64 format.
            val input = ByteArrayInputStream(buf.array(), buf.arrayOffset(), buf.limit())
            val positions = DucklakeLongSet.readPortable(DataInputStream(input))
            buf.position(buf.limit() - input.available())
            return positions
        }
        catch (e: IOException) {
            e
        }
        catch (e: java.nio.BufferUnderflowException) {
            e
        }
        catch (e: IllegalArgumentException) {
            e
        }
        catch (e: org.roaringbitmap.InvalidRoaringFormat) {
            e
        }
        catch (e: NegativeArraySizeException) {
            e
        }
        fail("Corrupt puffin deletion vector: bitmap decode failed (bitmap_count=$bitmapCount, payload length=${buf.limit()})", failure)
    }

    private fun validateHighWords(buffer: ByteBuffer, count: Long) {
        val highs = RoaringBitmap()
        repeat(Math.toIntExact(count)) {
            // DuckLake serializes a map; duplicate keys must not silently overwrite tombstones.
            if (!highs.checkedAdd(buffer.getInt())) fail("Corrupt puffin deletion vector: duplicate high word")
            val start = buffer.position()
            val bitmap = RoaringBitmap()
            bitmap.deserialize(buffer)
            buffer.position(start + bitmap.serializedSizeInBytes())
        }
    }
}
