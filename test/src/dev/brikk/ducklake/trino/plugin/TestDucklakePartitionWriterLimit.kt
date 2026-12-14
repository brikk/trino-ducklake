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

import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakePartitionField
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.airlift.bootstrap.Bootstrap
import io.airlift.bootstrap.LifeCycleManager
import io.airlift.json.JsonCodec
import io.airlift.slice.Slices.utf8Slice
import io.trino.filesystem.TrinoFileSystemFactory
import io.trino.filesystem.manager.FileSystemModule
import io.trino.plugin.base.ConnectorContextModule
import io.trino.plugin.hive.parquet.ParquetWriterConfig
import io.trino.spi.Page
import io.trino.spi.PageIndexer
import io.trino.spi.PageIndexerFactory
import io.trino.spi.PageSorter
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.spi.TrinoException
import io.trino.spi.security.ConnectorIdentity
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.testing.TestingConnectorContext
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.IOException
import java.io.UncheckedIOException
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.util.Optional
import java.util.concurrent.atomic.AtomicInteger

class TestDucklakePartitionWriterLimit {
    private val writeCodec = JsonCodec.jsonCodec(DucklakeWriteFragment::class.java)
    private val realIndexerFactory: PageIndexerFactory = TestingConnectorContext().pageIndexerFactory

    @Test
    fun thousandsOfPartitionsAcrossPagesCapsOpenWritersAndRollsEvictedPartitions() {
        val fs = FailureTrackingFileSystem()
        val pCol = DucklakeColumnHandle(1L, "p", INTEGER, true)
        val vCol = DucklakeColumnHandle(2L, "v", BIGINT, true)
        val spec = DucklakePartitionSpec(
                7L,
                1L,
                listOf(DucklakePartitionField(0, 1L, DucklakePartitionTransform.IDENTITY)))
        val handle = DucklakeWritableTableHandle(
                "main",
                "t",
                1L,
                listOf(pCol, vCol),
                emptyList(),
                "memory:///table",
                Optional.of(spec),
                DucklakeTemporalPartitionEncoding.CALENDAR,
                "parquet")

        val cap = 8
        val createdIndexers = AtomicInteger(0)
        var peakPageIndexerMaxIndex = -1
        val spyIndexerFactory = PageIndexerFactory { types ->
            createdIndexers.incrementAndGet()
            val delegate = realIndexerFactory.createPageIndexer(types)
            object : PageIndexer {
                override fun indexPage(page: Page): IntArray {
                    val result = delegate.indexPage(page)
                    val maxIdx = delegate.maxIndex
                    if (maxIdx > peakPageIndexerMaxIndex) {
                        peakPageIndexerMaxIndex = maxIdx
                    }
                    return result
                }

                override fun getMaxIndex(): Int = delegate.maxIndex
            }
        }

        val sink = DucklakePageSink(
                handle,
                fs,
                writeCodec,
                ParquetWriterConfig(),
                "test",
                spyIndexerFactory,
                unusedSorter(),
                maxOpenPartitionWriters = cap)

        // 2,500 distinct partitions across 50 pages (50 partitions/page).
        val totalPartitions = 2_500
        val partitionsPerPage = 50
        for (pageIdx in 0 until totalPartitions / partitionsPerPage) {
            val base = pageIdx * partitionsPerPage
            val pBuilder = INTEGER.createBlockBuilder(null, partitionsPerPage)
            val vBuilder = BIGINT.createBlockBuilder(null, partitionsPerPage)
            for (offset in 0 until partitionsPerPage) {
                val p = base + offset
                INTEGER.writeLong(pBuilder, p.toLong())
                BIGINT.writeLong(vBuilder, p.toLong() * 10L)
            }
            sink.appendPage(Page(pBuilder.build(), vBuilder.build()))
            assertThat(sink.activeWriterCount).isLessThanOrEqualTo(cap)
            assertThat(fs.currentOpenOutputs).isLessThanOrEqualTo(cap)
        }

        // Revisit the first 200 (already-evicted) partitions across 4 more pages so they roll
        // cleanly into new files without colliding with earlier files.
        val revisitedPartitions = 200
        for (pageIdx in 0 until revisitedPartitions / partitionsPerPage) {
            val base = pageIdx * partitionsPerPage
            val pBuilder = INTEGER.createBlockBuilder(null, partitionsPerPage)
            val vBuilder = BIGINT.createBlockBuilder(null, partitionsPerPage)
            for (offset in 0 until partitionsPerPage) {
                val p = base + offset
                INTEGER.writeLong(pBuilder, p.toLong())
                BIGINT.writeLong(vBuilder, p.toLong() * 10L + 1L)
            }
            sink.appendPage(Page(pBuilder.build(), vBuilder.build()))
            assertThat(sink.activeWriterCount).isLessThanOrEqualTo(cap)
            assertThat(fs.currentOpenOutputs).isLessThanOrEqualTo(cap)
        }

        assertThat(sink.memoryUsage).isPositive()
        val fragments = sink.finish().join().map { writeCodec.fromJson(it.bytes) }

        assertThat(fs.peakOpenOutputs).isLessThanOrEqualTo(cap)
        assertThat(fs.currentOpenOutputs).isZero()
        assertThat(sink.activeWriterCount).isZero()
        assertThat(sink.memoryUsage).isZero()
        assertThat(sink.completedBytes).isEqualTo(fragments.sumOf { it.fileSizeBytes })

        // Per-page PageIndexer stays bounded by single-page partition count, never 2,500.
        assertThat(createdIndexers.get()).isEqualTo((totalPartitions + revisitedPartitions) / partitionsPerPage)
        assertThat(peakPageIndexerMaxIndex).isLessThan(partitionsPerPage)

        assertThat(fragments).hasSize(totalPartitions + revisitedPartitions)
        assertThat(fragments.sumOf { it.recordCount }).isEqualTo((totalPartitions + revisitedPartitions).toLong())
        assertThat(fragments).allSatisfy { fragment ->
            assertThat(fragment.recordCount).isPositive()
            assertThat(fragment.partitionId).isEqualTo(7L)
            val partVal = fragment.partitionValues[0]
            assertThat(partVal).isNotNull()
            assertThat(fragment.path).startsWith("p=$partVal/ducklake-")
        }
        assertThat(fragments.map { it.path }.toSet()).hasSize(fragments.size)

        val fileCountByPartition = fragments.groupingBy { it.partitionValues[0] }.eachCount()
        assertThat(fileCountByPartition).hasSize(totalPartitions)
        for (p in 0 until revisitedPartitions) {
            assertThat(fileCountByPartition[p.toString()]).isEqualTo(2)
        }
        for (p in revisitedPartitions until totalPartitions) {
            assertThat(fileCountByPartition[p.toString()]).isEqualTo(1)
        }
    }

    @Test
    fun sparseHistoricalPageIndexerDoesNotAllocateUnboundedArrays() {
        val fs = FailureTrackingFileSystem()
        val pCol = DucklakeColumnHandle(1L, "p", INTEGER, true)
        val spec = DucklakePartitionSpec(
                1L,
                1L,
                listOf(DucklakePartitionField(0, 1L, DucklakePartitionTransform.IDENTITY)))
        val handle = DucklakeWritableTableHandle(
                "main",
                "t",
                1L,
                listOf(pCol),
                emptyList(),
                "memory:///table",
                Optional.of(spec),
                DucklakeTemporalPartitionEncoding.CALENDAR,
                "parquet")
        val sparseIndexer = PageIndexerFactory {
            object : PageIndexer {
                override fun indexPage(page: Page): IntArray = intArrayOf(999_999_998, 999_999_999)
                override fun getMaxIndex(): Int = 999_999_999
            }
        }
        val sink = DucklakePageSink(
                handle,
                fs,
                writeCodec,
                ParquetWriterConfig(),
                "test",
                sparseIndexer,
                unusedSorter(),
                maxOpenPartitionWriters = 2)

        val pBlock = INTEGER.createBlockBuilder(null, 2).also {
            INTEGER.writeLong(it, 1L)
            INTEGER.writeLong(it, 2L)
        }.build()
        sink.appendPage(Page(pBlock))
        val fragments = sink.finish().join().map { writeCodec.fromJson(it.bytes) }
        assertThat(fragments).hasSize(2)
        assertThat(fragments.sumOf { it.recordCount }).isEqualTo(2L)
        assertThat(fs.peakOpenOutputs).isLessThanOrEqualTo(2)
        assertThat(fs.currentOpenOutputs).isZero()
    }

    @Test
    fun capOfOnePreservesNullVsLiteralPartitionKeysAndRollsCleanly() {
        val fs = FailureTrackingFileSystem()
        val pCol = DucklakeColumnHandle(1L, "p", VARCHAR, true)
        val vCol = DucklakeColumnHandle(2L, "v", BIGINT, true)
        val spec = DucklakePartitionSpec(
                3L,
                1L,
                listOf(DucklakePartitionField(0, 1L, DucklakePartitionTransform.IDENTITY)))
        val handle = DucklakeWritableTableHandle(
                "main",
                "t",
                1L,
                listOf(pCol, vCol),
                emptyList(),
                "memory:///table",
                Optional.of(spec),
                DucklakeTemporalPartitionEncoding.CALENDAR,
                "parquet")
        val sink = DucklakePageSink(
                handle,
                fs,
                writeCodec,
                ParquetWriterConfig(),
                "test",
                realIndexerFactory,
                unusedSorter(),
                maxOpenPartitionWriters = 1)

        val keys = listOf(null, "null", DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION, "a/b=c")
        // Two passes over the same 4 keys with cap=1; pass 2 hits the last-open key ("a/b=c")
        // first without rolling it, then rolls the other 3 into new files.
        for (pass in 0..1) {
            val pBuilder = VARCHAR.createBlockBuilder(null, keys.size)
            val vBuilder = BIGINT.createBlockBuilder(null, keys.size)
            for ((idx, key) in keys.withIndex()) {
                if (key == null) {
                    pBuilder.appendNull()
                }
                else {
                    VARCHAR.writeSlice(pBuilder, utf8Slice(key))
                }
                BIGINT.writeLong(vBuilder, (pass * 100 + idx).toLong())
            }
            sink.appendPage(Page(pBuilder.build(), vBuilder.build()))
            assertThat(sink.activeWriterCount).isEqualTo(1)
        }

        val fragments = sink.finish().join().map { writeCodec.fromJson(it.bytes) }
        assertThat(fs.peakOpenOutputs).isEqualTo(1)
        assertThat(fs.currentOpenOutputs).isZero()
        assertThat(fragments.sumOf { it.recordCount }).isEqualTo(8L)
        // 4 files from pass 1; pass 2 reuses open writer for "a/b=c" first, then rolls 3 others = 7 files total.
        assertThat(fragments).hasSize(7)

        val rowsByKey = fragments.groupBy { it.partitionValues[0] }
                .mapValues { (_, list) -> list.sumOf { it.recordCount } }
        assertThat(rowsByKey).containsExactlyInAnyOrderEntriesOf(mapOf(
                null to 2L,
                "null" to 2L,
                DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION to 2L,
                "a/b=c" to 2L))
        assertThat(fragments.filter { it.partitionValues[0] == null })
                .allSatisfy { assertThat(it.path).startsWith("p=${DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION}/") }
    }

    @Test
    fun bucketPlacementAndUnsignedValidationArePreservedUnderCappedWriters() {
        val fs = FailureTrackingFileSystem()
        val idCol = DucklakeColumnHandle(1L, "id", SMALLINT, true, catalogColumnType = "uint8")
        val catalogIdCol = DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "uint8", true, null, null)
        val bucketArity = 16
        val spec = DucklakePartitionSpec(
                5L,
                1L,
                listOf(DucklakePartitionField(0, 1L, DucklakePartitionTransform.BUCKET, bucketArity)))
        val handle = DucklakeWritableTableHandle(
                "main",
                "t",
                1L,
                listOf(idCol),
                listOf(catalogIdCol),
                "memory:///table",
                Optional.of(spec),
                DucklakeTemporalPartitionEncoding.CALENDAR,
                "parquet")

        // 1. Write all uint8 values 0..255 plus NULL across 8 pages with cap=3.
        val sink = DucklakePageSink(
                handle,
                fs,
                writeCodec,
                ParquetWriterConfig(),
                "test",
                realIndexerFactory,
                unusedSorter(),
                maxOpenPartitionWriters = 3)

        val expectedCountByBucket = mutableMapOf<String?, Long>()
        val values = (0..255).map { it.toLong() } + listOf<Long?>(null, null)
        for (chunk in values.chunked(32)) {
            val builder = SMALLINT.createBlockBuilder(null, chunk.size)
            for (v in chunk) {
                if (v == null) {
                    builder.appendNull()
                }
                else {
                    SMALLINT.writeLong(builder, v)
                }
            }
            val block = builder.build()
            for (pos in 0 until block.positionCount) {
                val bucket = DucklakePartitionComputer.computePartitionValue(
                        SMALLINT,
                        block,
                        pos,
                        DucklakePartitionTransform.BUCKET,
                        bucketArity,
                        DucklakeTemporalPartitionEncoding.CALENDAR,
                        "uint8")
                expectedCountByBucket[bucket] = (expectedCountByBucket[bucket] ?: 0L) + 1L
            }
            sink.appendPage(Page(block))
            assertThat(sink.activeWriterCount).isLessThanOrEqualTo(3)
        }

        val fragments = sink.finish().join().map { writeCodec.fromJson(it.bytes) }
        assertThat(fs.peakOpenOutputs).isLessThanOrEqualTo(3)
        assertThat(fs.currentOpenOutputs).isZero()
        val actualCountByBucket = fragments.groupBy { it.partitionValues[0] }
                .mapValues { (_, list) -> list.sumOf { it.recordCount } }
        assertThat(actualCountByBucket).isEqualTo(expectedCountByBucket)
        assertThat(fragments).allSatisfy { fragment ->
            val expectedDir = fragment.partitionValues[0] ?: DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION
            assertThat(fragment.path).startsWith("bucket=$expectedDir/ducklake-")
        }

        // 2. Out-of-range uint8 after eviction fails before opening new writers and abort cleans open streams.
        val fsFail = FailureTrackingFileSystem()
        val failSink = DucklakePageSink(
                handle,
                fsFail,
                writeCodec,
                ParquetWriterConfig(),
                "test",
                realIndexerFactory,
                unusedSorter(),
                maxOpenPartitionWriters = 2)
        // Write enough distinct values to trigger at least one eviction while keeping 2 open.
        val validBlock = SMALLINT.createBlockBuilder(null, 20).also { b ->
            for (v in 0L until 20L) {
                SMALLINT.writeLong(b, v)
            }
        }.build()
        failSink.appendPage(Page(validBlock))
        val openedBeforeBadPage = fsFail.openedOutputs.size
        val openOutputsBeforeBadPage = fsFail.currentOpenOutputs
        assertThat(openOutputsBeforeBadPage).isEqualTo(2)

        val invalidBlock = SMALLINT.createBlockBuilder(null, 1).also { SMALLINT.writeLong(it, 256L) }.build()
        assertThatThrownBy { failSink.appendPage(Page(invalidBlock)) }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())
                }
        assertThat(fsFail.openedOutputs).hasSize(openedBeforeBadPage)

        failSink.abort()
        assertThat(fsFail.currentOpenOutputs).isZero()
        assertThat(failSink.activeWriterCount).isZero()
        assertThat(failSink.memoryUsage).isZero()
        assertThat(fsFail.deleted).isEmpty()
        if (DucklakeTrinoApi.supportsOutputStreamAbort) {
            assertThat(fsFail.abortedOutputs).hasSize(openOutputsBeforeBadPage)
        }
    }

    @Test
    fun evictionCloseFailureAndPostEvictionOpenFailureCleanUpRemainingWriters() {
        val pCol = DucklakeColumnHandle(1L, "p", INTEGER, true)
        val spec = DucklakePartitionSpec(
                1L,
                1L,
                listOf(DucklakePartitionField(0, 1L, DucklakePartitionTransform.IDENTITY)))
        val handle = DucklakeWritableTableHandle(
                "main",
                "t",
                1L,
                listOf(pCol),
                emptyList(),
                "memory:///table",
                Optional.of(spec),
                DucklakeTemporalPartitionEncoding.CALENDAR,
                "parquet")

        // 1. Failure closing the LRU writer during eviction leaves remaining open writer abortable.
        val fsEvictFail = FailureTrackingFileSystem()
        val evictSink = DucklakePageSink(
                handle,
                fsEvictFail,
                writeCodec,
                ParquetWriterConfig(),
                "test",
                realIndexerFactory,
                unusedSorter(),
                maxOpenPartitionWriters = 2)
        evictSink.appendPage(Page(intBlock(1, 2)))
        assertThat(fsEvictFail.openedOutputs).hasSize(2)
        val lruOutput = fsEvictFail.openedOutputs[0]
        val secondOutput = fsEvictFail.openedOutputs[1]
        val evictBoom = IOException("eviction finalize failed")
        fsEvictFail.outputCloseFailureFor = { loc -> if (loc == lruOutput) evictBoom else null }

        assertThatThrownBy { evictSink.appendPage(Page(intBlock(3))) }
                .isInstanceOf(UncheckedIOException::class.java)
                .hasCause(evictBoom)

        // Partition 3 was never opened because eviction failed first; partition 2 is still open.
        assertThat(fsEvictFail.openedOutputs).hasSize(2)
        assertThat(evictSink.activeWriterCount).isEqualTo(1)

        evictSink.abort()
        assertThat(evictSink.activeWriterCount).isZero()
        assertThat(evictSink.memoryUsage).isZero()
        assertThat(fsEvictFail.currentOpenOutputs).isZero()
        assertThat(fsEvictFail.deleted).isEmpty()
        if (DucklakeTrinoApi.supportsOutputStreamAbort) {
            assertThat(fsEvictFail.abortedOutputs).contains(secondOutput)
            assertThat(fsEvictFail.newInputFile(secondOutput).exists()).isFalse()
        }
        else {
            assertThat(fsEvictFail.closedOutputs).contains(secondOutput)
        }

        // 2. Failure constructing ParquetWriter right after eviction aborts the unfinished 3rd stream
        //    and leaves partition 1 finalized and partition 2 abortable.
        val fsOpenFail = FailureTrackingFileSystem()
        val openCount = AtomicInteger(0)
        val ctorBoom = IllegalStateException("post-eviction parquet ctor failed")
        val openFailSink = DucklakePageSink(
                handle,
                fsOpenFail,
                writeCodec,
                ParquetWriterConfig(),
                "test",
                realIndexerFactory,
                unusedSorter(),
                maxOpenPartitionWriters = 2)
        val defaultFactory = openFailSink.parquetWriterFactory
        openFailSink.parquetWriterFactory = { stream, schema, primitives ->
            if (openCount.incrementAndGet() == 3) {
                throw ctorBoom
            }
            defaultFactory(stream, schema, primitives)
        }

        openFailSink.appendPage(Page(intBlock(1, 2)))
        val evictedFinalized = fsOpenFail.openedOutputs[0]
        val stillOpen = fsOpenFail.openedOutputs[1]
        assertThatThrownBy { openFailSink.appendPage(Page(intBlock(3))) }.isSameAs(ctorBoom)
        val failedThird = fsOpenFail.openedOutputs[2]

        openFailSink.abort()
        assertThat(openFailSink.activeWriterCount).isZero()
        assertThat(openFailSink.memoryUsage).isZero()
        assertThat(fsOpenFail.currentOpenOutputs).isZero()
        assertThat(fsOpenFail.deleted).isEmpty()
        assertThat(fsOpenFail.newInputFile(evictedFinalized).exists()).isTrue()
        if (DucklakeTrinoApi.supportsOutputStreamAbort) {
            assertThat(fsOpenFail.abortedOutputs).containsExactlyInAnyOrder(failedThird, stillOpen)
            assertThat(fsOpenFail.newInputFile(failedThird).exists()).isFalse()
            assertThat(fsOpenFail.newInputFile(stillOpen).exists()).isFalse()
        }
        else {
            assertThat(fsOpenFail.closedOutputs).contains(evictedFinalized, failedThird, stillOpen)
        }
    }

    @Test
    fun unmodifiedFileSystemModuleLocalAbortWithCappedWritersDiscardsOnlyUnfinishedOn484(@TempDir root: Path) {
        val tableDir = Files.createDirectories(root.resolve("main/t"))
        val pCol = DucklakeColumnHandle(1L, "p", INTEGER, true)
        val spec = DucklakePartitionSpec(
                1L,
                1L,
                listOf(DucklakePartitionField(0, 1L, DucklakePartitionTransform.IDENTITY)))
        val handle = DucklakeWritableTableHandle(
                "main",
                "t",
                1L,
                listOf(pCol),
                emptyList(),
                "local:///main/t",
                Optional.of(spec),
                DucklakeTemporalPartitionEncoding.CALENDAR,
                "parquet")

        bootUnmodifiedLocalFileSystem(root) { fsFactory ->
            val fs = fsFactory.create(ConnectorIdentity.ofUser("test"))
            val sink = DucklakePageSink(
                    handle,
                    fs,
                    writeCodec,
                    ParquetWriterConfig(),
                    "test",
                    realIndexerFactory,
                    unusedSorter(),
                    maxOpenPartitionWriters = 2)

            // 5 partitions across pages: 3 evicted/finalized, 2 remain open.
            sink.appendPage(Page(intBlock(1, 2, 3)))
            sink.appendPage(Page(intBlock(4, 5)))
            assertThat(sink.activeWriterCount).isEqualTo(2)
            assertThat(listRegularFiles(tableDir)).hasSize(5)

            sink.abort()
            sink.abort()

            assertThat(sink.activeWriterCount).isZero()
            assertThat(sink.memoryUsage).isZero()
            val remaining = listRegularFiles(tableDir)
            if (DucklakeTrinoApi.supportsOutputStreamAbort) {
                // On Trino 484, TrinoOutputStream.abort() removes the 2 unfinished open files
                // while leaving the 3 previously finalized evicted files untouched (RV-24a).
                assertThat(remaining).hasSize(3)
            }
            else {
                // On Trino 483, unfinished outputs close fail-closed without deleteFile.
                assertThat(remaining).hasSize(5)
            }
        }
    }

    @Test
    fun invalidMaxOpenPartitionWritersIsRejected() {
        val fs = FailureTrackingFileSystem()
        val col = DucklakeColumnHandle(1L, "id", BIGINT, true)
        val handle = DucklakeWritableTableHandle(
                "main",
                "t",
                1L,
                listOf(col),
                emptyList(),
                "memory:///table",
                Optional.empty(),
                DucklakeTemporalPartitionEncoding.CALENDAR,
                "parquet")
        for (invalid in listOf(0, -5, DucklakePageSink.MAX_CONFIGURABLE_OPEN_PARTITION_WRITERS + 1)) {
            assertThatThrownBy {
                DucklakePageSink(
                        handle,
                        fs,
                        writeCodec,
                        ParquetWriterConfig(),
                        "test",
                        realIndexerFactory,
                        unusedSorter(),
                        maxOpenPartitionWriters = invalid)
            }.isInstanceOf(IllegalArgumentException::class.java)
                    .hasMessageContaining("maxOpenPartitionWriters")
        }
    }

    @Test
    fun endToEndCatalogThousandsOfPartitionsBucketPlacementAndColumnDefaults(@TempDir root: Path) {
        val warehouse = Files.createDirectories(root.resolve("warehouse"))
        val catalogPath = root.resolve("catalog.db")
        val config = DucklakeTestCatalogEnvironment.createLocalCatalog(catalogPath, warehouse)
                .setDataPath(warehouse.toString())

        DucklakeQueryRunner.builder()
                .useCatalog(config)
                .amendSession { it.setSchema("main") }
                .setWorkerCount(1)
                .addConnectorProperty("ducklake.write.max-open-partition-writers", "8")
                .build().use { runner ->
                    // 1. Thousands of identity partitions interleaved across two passes (forcing eviction + rollover)
                    //    plus NULL partition values.
                    runner.execute(
                            "CREATE TABLE many_parts (p INTEGER, seq INTEGER, label VARCHAR) " +
                                    "WITH (partitioned_by = ARRAY['p'])")
                    runner.execute(
                            "INSERT INTO many_parts " +
                                    "SELECT p, 1, concat('a_', cast(p AS VARCHAR)) FROM UNNEST(sequence(0, 2047)) AS t(p) " +
                                    "UNION ALL " +
                                    "SELECT p, 2, concat('b_', cast(p AS VARCHAR)) FROM UNNEST(sequence(0, 2047)) AS t(p) " +
                                    "UNION ALL " +
                                    "VALUES (CAST(NULL AS INTEGER), 1, 'null_a'), (CAST(NULL AS INTEGER), 2, 'null_b')")

                    val summary = runner.execute("SELECT count(*), count(DISTINCT p), sum(seq) FROM many_parts")
                    assertThat(summary.materializedRows.single().getField(0)).isEqualTo(4_098L)
                    assertThat(summary.materializedRows.single().getField(1)).isEqualTo(2_048L)
                    assertThat(summary.materializedRows.single().getField(2)).isEqualTo(6_147L)

                    val nullRows = runner.execute("SELECT seq, label FROM many_parts WHERE p IS NULL ORDER BY seq")
                    assertThat(nullRows.materializedRows.map { it.getField(0) to it.getField(1) })
                            .containsExactly(1 to "null_a", 2 to "null_b")

                    for (probe in listOf(0, 511, 1024, 2047)) {
                        val probed = runner.execute(
                                "SELECT seq, label FROM many_parts WHERE p = $probe ORDER BY seq")
                        assertThat(probed.materializedRows.map { it.getField(0) to it.getField(1) })
                                .containsExactly(1 to "a_$probe", 2 to "b_$probe")
                    }

                    // 2. Bucket-partitioned table with 32 buckets under cap=8.
                    runner.execute(
                            "CREATE TABLE bucket_parts (id INTEGER, payload VARCHAR) " +
                                    "WITH (partitioned_by = ARRAY['bucket(32, id)'])")
                    runner.execute(
                            "INSERT INTO bucket_parts " +
                                    "SELECT id, concat('v1_', cast(id AS VARCHAR)) FROM UNNEST(sequence(1, 256)) AS t(id) " +
                                    "UNION ALL VALUES (CAST(NULL AS INTEGER), 'v1_null')")
                }

        // Evolve bucket_parts with a column DEFAULT via DuckDB (Trino ADD COLUMN does not accept DEFAULT)
        // and create an unsigned-column partitioned table to verify unsigned validation end-to-end.
        DucklakeTestCatalogEnvironment.createDuckdbConnection("ducklake:$catalogPath", warehouse.toString()).use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("ALTER TABLE lake.main.bucket_parts ADD COLUMN tag VARCHAR DEFAULT 'default_tag'")
                stmt.execute("CREATE TABLE lake.main.uint_parts (p UTINYINT, v INTEGER)")
                stmt.execute("ALTER TABLE lake.main.uint_parts SET PARTITIONED BY (p)")
            }
        }

        DucklakeQueryRunner.builder()
                .useCatalog(config)
                .amendSession { it.setSchema("main") }
                .setWorkerCount(1)
                .addConnectorProperty("ducklake.write.max-open-partition-writers", "8")
                .build().use { runner ->
                    runner.execute(
                            "INSERT INTO bucket_parts " +
                                    "SELECT id, concat('v2_', cast(id AS VARCHAR)), 'explicit_tag' " +
                                    "FROM UNNEST(sequence(1, 128)) AS t(id)")

                    val bucketCounts = runner.execute(
                            "SELECT count(*), count_if(tag = 'default_tag'), count_if(tag = 'explicit_tag') FROM bucket_parts")
                    assertThat(bucketCounts.materializedRows.single().getField(0)).isEqualTo(385L)
                    assertThat(bucketCounts.materializedRows.single().getField(1)).isEqualTo(257L)
                    assertThat(bucketCounts.materializedRows.single().getField(2)).isEqualTo(128L)

                    val id1 = runner.execute("SELECT payload, tag FROM bucket_parts WHERE id = 1 ORDER BY payload")
                    assertThat(id1.materializedRows.map { it.getField(0) to it.getField(1) })
                            .containsExactly("v1_1" to "default_tag", "v2_1" to "explicit_tag")

                    val nullBucket = runner.execute("SELECT payload, tag FROM bucket_parts WHERE id IS NULL")
                    assertThat(nullBucket.materializedRows.map { it.getField(0) to it.getField(1) })
                            .containsExactly("v1_null" to "default_tag")

                    // Unsigned range validation across capped writers: valid 0..63 commits, out-of-range fails.
                    runner.execute(
                            "INSERT INTO uint_parts " +
                                    "SELECT CAST(p AS SMALLINT), p FROM UNNEST(sequence(0, 63)) AS t(p)")
                    assertThat(runner.execute("SELECT count(*) FROM uint_parts").materializedRows.single().getField(0))
                            .isEqualTo(64L)
                    assertThatThrownBy {
                        runner.execute("INSERT INTO uint_parts VALUES (SMALLINT '1', 1), (SMALLINT '256', 2)")
                    }.hasMessageContaining("uint8")
                    assertThat(runner.execute("SELECT count(*) FROM uint_parts").materializedRows.single().getField(0))
                            .isEqualTo(64L)
                }

        // Verify exact catalog file metadata for all tables.
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog ->
            val snapshot = catalog.currentSnapshotId

            val manyTable = checkNotNull(catalog.getTable("main", "many_parts", snapshot))
            val manyFiles = catalog.getDataFiles(manyTable.tableId, snapshot)
            assertThat(manyFiles.sumOf { it.recordCount }).isEqualTo(4_098L)
            assertThat(manyFiles).allSatisfy { file ->
                assertThat(file.recordCount).isPositive()
                assertThat(file.partitionId).isNotNull()
            }
            // At least 2,049 distinct partitions (0..2047 + NULL), and revisiting evicted partitions
            // produces multiple rolled-over catalog files for those partitions.
            assertThat(manyFiles.size).isGreaterThan(2_049)

            val bucketTable = checkNotNull(catalog.getTable("main", "bucket_parts", snapshot))
            val bucketFiles = catalog.getDataFiles(bucketTable.tableId, snapshot)
            assertThat(bucketFiles.sumOf { it.recordCount }).isEqualTo(385L)
            assertThat(bucketFiles).allSatisfy { file ->
                assertThat(file.recordCount).isPositive()
                assertThat(file.partitionId).isNotNull()
                assertThat(file.path).startsWith("bucket=")
            }

            val uintTable = checkNotNull(catalog.getTable("main", "uint_parts", snapshot))
            val uintFiles = catalog.getDataFiles(uintTable.tableId, snapshot)
            assertThat(uintFiles.sumOf { it.recordCount }).isEqualTo(64L)
            assertThat(uintFiles).hasSize(64)
        }
    }

    private fun intBlock(vararg values: Int) = INTEGER.createBlockBuilder(null, values.size).also { b ->
        values.forEach { INTEGER.writeLong(b, it.toLong()) }
    }.build()

    private fun unusedSorter(): PageSorter =
        Proxy.newProxyInstance(PageSorter::class.java.classLoader, arrayOf(PageSorter::class.java)) { _, _, _ ->
            error("sorter unused")
        } as PageSorter

    private fun bootUnmodifiedLocalFileSystem(root: Path, block: (TrinoFileSystemFactory) -> Unit) {
        val context = TestingConnectorContext()
        val injector = Bootstrap(
                "io.trino.bootstrap.catalog.test",
                FileSystemModule("test", context, false),
                ConnectorContextModule("test", context))
                .doNotInitializeLogging()
                .disableSystemProperties()
                .setRequiredConfigurationProperties(mapOf(
                        "fs.hadoop.enabled" to "false",
                        "fs.local.enabled" to "true",
                        "local.location" to root.toString(),
                        "fs.tracking.enabled" to "true"))
                .initialize()
        val lifeCycleManager = injector.getInstance(LifeCycleManager::class.java)
        try {
            block(injector.getInstance(TrinoFileSystemFactory::class.java))
        }
        finally {
            lifeCycleManager.stop()
        }
    }

    private fun listRegularFiles(dir: Path): Set<Path> =
        Files.walk(dir).use { stream -> stream.filter { Files.isRegularFile(it) }.toList().toSet() }
}
