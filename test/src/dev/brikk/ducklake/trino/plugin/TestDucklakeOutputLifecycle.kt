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

import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeCommitOutcomeUnknownException
import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.catalog.DucklakeException
import dev.brikk.ducklake.catalog.DucklakeExpiryCleanupIncompleteException
import dev.brikk.ducklake.catalog.DucklakePartitionField
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import dev.brikk.ducklake.catalog.DucklakePostCommitException
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.catalog.LogicalConflictException
import io.airlift.json.JsonCodec
import io.airlift.slice.Slices.utf8Slice
import io.airlift.units.DataSize
import io.trino.filesystem.Location
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.plugin.hive.parquet.ParquetWriterConfig
import io.trino.spi.Page
import io.trino.spi.PageIndexer
import io.trino.spi.PageIndexerFactory
import io.trino.spi.PageSorter
import io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT
import io.trino.spi.TrinoException
import io.trino.spi.connector.ColumnMetadata
import io.trino.spi.connector.ConnectorMergeSink.DELETE_OPERATION_NUMBER
import io.trino.spi.connector.ConnectorMergeSink.INSERT_OPERATION_NUMBER
import io.trino.spi.connector.ConnectorMergeSink.UPDATE_INSERT_OPERATION_NUMBER
import io.trino.spi.connector.ConnectorPageSink
import io.trino.spi.connector.ConnectorTableMetadata
import io.trino.spi.connector.RetryMode
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.apache.parquet.format.CompressionCodec
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatCode
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.IOException
import java.io.UncheckedIOException
import java.lang.reflect.Proxy
import java.nio.file.FileAlreadyExistsException
import java.nio.file.Files
import java.nio.file.Path
import java.sql.SQLException
import java.util.Optional
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger

/**
 * Fault-injection tests for PARTIAL RV-24 output lifecycle hardening:
 * - Unfinished stream abort runs BEFORE Parquet finalization (`TrinoOutputStream.abort()` on 484;
 *   stream close without storage deletion on 483) and is idempotent.
 * - Synchronous MERGE failures in `storeMergedRows()` and `finish()` internally abort BOTH child
 *   sinks without manual `abort()`, preserving primary/suppressed exceptions and committed files.
 * - Explicitly documents and tests OPEN RV-24a gaps: closed/finished outputs are NOT deleted by
 *   coordinator/sinks (left for operator reconciliation), and MERGE upstream cancellation between
 *   pages remains open because `MergeWriterOperator.close()` does not invoke `abort()`.
 */
class TestDucklakeOutputLifecycle {
    private val writeCodec = JsonCodec.jsonCodec(DucklakeWriteFragment::class.java)
    private val deleteCodec = JsonCodec.jsonCodec(DucklakeDeleteFragment::class.java)

    @Test
    fun parquetFileWriterAbortIsIdempotentAndAbortsStreamBeforeParquetClose() {
        for (abortFailure in listOf<Throwable?>(null, IllegalStateException("stream abort/close boom"))) {
            val fs = FailureTrackingFileSystem()
            val location = Location.of("memory:///table/ducklake-idempotent.parquet")
            val column = DucklakeColumnHandle(1L, "id", BIGINT, true)
            val converter = ParquetSchemaConverter(listOf(BIGINT), listOf("id"), false, false)
            val stream = AbortableOutputStream(fs.newOutputFile(location).create())
            val raw = ParquetWriter(
                    stream,
                    converter.messageType,
                    converter.primitiveTypes,
                    ParquetWriterOptions.builder().build(),
                    CompressionCodec.UNCOMPRESSED,
                    "test",
                    Optional.empty(),
                    Optional.empty())
            val writer = ParquetFileWriter(
                    raw, stream, fs, location, "ducklake-idempotent.parquet",
                    emptyMap(), null, listOf(column), emptyList(), converter.messageType)
            writer.write(Page(bigintBlock(42L)))
            fs.outputCloseFailure = abortFailure

            assertThatCode { writer.abort() }.doesNotThrowAnyException()
            assertThat(fs.deleted).isEmpty()
            if (DucklakeTrinoApi.supportsOutputStreamAbort) {
                assertThat(fs.abortedOutputs).containsExactly(location)
                assertThat(fs.closedOutputs).isEmpty()
                if (abortFailure == null) {
                    assertThat(fs.newInputFile(location).exists()).isFalse()
                }
            }
            else {
                assertThat(fs.closedOutputs).containsExactly(location)
            }

            val abortsAfterFirst = fs.abortedOutputs.size
            val closesAfterFirst = fs.closedOutputs.size
            assertThatCode { writer.abort() }.doesNotThrowAnyException()
            assertThat(fs.abortedOutputs).hasSize(abortsAfterFirst)
            assertThat(fs.closedOutputs).hasSize(closesAfterFirst)
            assertThat(fs.deleted).isEmpty()
        }
    }

    @Test
    fun pageSinkStreamOpenAndConstructorFailuresPreservePreexistingAndAbortUnfinishedStream() {
        // 1. Stream-open failure never touches preexisting object.
        val fsOpen = FailureTrackingFileSystem()
        var attemptedLocation: Location? = null
        fsOpen.outputCreateFailureFor = { location ->
            attemptedLocation = location
            fsOpen.seedObjectWithoutFailures(location, "cross-engine-data".toByteArray())
            FileAlreadyExistsException(location.toString())
        }
        val sinkOpen = newPageSink(fsOpen)
        assertThatThrownBy { sinkOpen.appendPage(Page(bigintBlock(1L))) }
                .isInstanceOf(UncheckedIOException::class.java)
                .hasCauseInstanceOf(FileAlreadyExistsException::class.java)
        val target = checkNotNull(attemptedLocation)
        sinkOpen.abort()
        assertThat(fsOpen.deleted).isEmpty()
        assertThat(fsOpen.newInputFile(target).exists()).isTrue()

        // 2. Constructor failure aborts stream on 484 / closes on 483 without masking primary error.
        for (abortFailure in listOf<Throwable?>(null, IllegalStateException("secondary abort/close failed"))) {
            val fsCtor = FailureTrackingFileSystem().apply { outputCloseFailure = abortFailure }
            val ctorBoom = IllegalStateException("page sink parquet writer ctor failed")
            val sinkCtor = newPageSink(fsCtor).apply {
                parquetWriterFactory = { _, _, _ -> throw ctorBoom }
            }

            assertThatThrownBy { sinkCtor.appendPage(Page(bigintBlock(1L))) }.isSameAs(ctorBoom)
            val created = fsCtor.openedOutputs.single()
            assertThat(fsCtor.deleted).isEmpty()
            if (DucklakeTrinoApi.supportsOutputStreamAbort) {
                assertThat(fsCtor.abortedOutputs).containsExactly(created)
                assertThat(fsCtor.closedOutputs).isEmpty()
                if (abortFailure == null) {
                    assertThat(fsCtor.newInputFile(created).exists()).isFalse()
                }
            }
            else {
                assertThat(fsCtor.closedOutputs).containsExactly(created)
            }
            sinkCtor.abort()
            assertThat(fsCtor.deleted).isEmpty()
        }
    }

    @Test
    fun pageSinkFinishFailureAbortsRemainingOpenWriterWhileLeavingClosedOutputsOpen() {
        val fs = FailureTrackingFileSystem()
        val sink = newPartitionedPageSink(fs, partitionCount = 3)
        sink.appendPage(Page(bigintBlock(1L, 2L, 3L)))
        assertThat(fs.openedOutputs).hasSize(3)
        val alreadyClosedOutput = fs.openedOutputs[0]
        val failingCloseOutput = fs.openedOutputs[1]
        val remainingOpenOutput = fs.openedOutputs[2]

        val closeBoom = IOException("second partition close failed")
        fs.outputCloseFailureFor = { loc -> if (loc == failingCloseOutput) closeBoom else null }

        assertThatThrownBy { sink.finish() }
                .isInstanceOf(UncheckedIOException::class.java)
                .hasCause(closeBoom)

        // Never calls deleteFile for closed outputs (RV-24a finished-output cleanup remains OPEN).
        assertThat(fs.deleted).isEmpty()
        assertThat(fs.newInputFile(alreadyClosedOutput).exists()).isTrue()
        if (DucklakeTrinoApi.supportsOutputStreamAbort) {
            assertThat(fs.abortedOutputs).contains(remainingOpenOutput)
            assertThat(fs.newInputFile(remainingOpenOutput).exists()).isFalse()
        }
        else {
            assertThat(fs.closedOutputs).contains(remainingOpenOutput)
        }
        sink.abort()
        assertThat(fs.deleted).isEmpty()
    }

    @Test
    fun mergeSinkUnfinishedParquetAndPuffinDeleteFailuresAbortStreamWithoutMaskingPrimaryError() {
        for (writeDeletionVectors in listOf(false, true)) {
            val fs = FailureTrackingFileSystem()
            val writeBoom = IOException("delete write failed (dv=$writeDeletionVectors)")
            fs.writeFailure = writeBoom
            val sink = newMergeSink(
                    fs,
                    writeDeletionVectors = writeDeletionVectors,
                    writerOptions = ParquetWriterOptions.builder()
                            .setMaxBlockSize(DataSize.ofBytes(1)).setBatchSize(1).build())
            sink.storeMergedRows(deletePage(7L, 0L))

            assertThatThrownBy { sink.finish() }
                    .isInstanceOf(UncheckedIOException::class.java)
                    .hasCause(writeBoom)

            val opened = fs.openedOutputs.single()
            assertThat(fs.deleted).isEmpty()
            if (DucklakeTrinoApi.supportsOutputStreamAbort) {
                assertThat(fs.abortedOutputs).containsExactly(opened)
                assertThat(fs.closedOutputs).isEmpty()
                assertThat(fs.newInputFile(opened).exists()).isFalse()
            }
            else {
                assertThat(fs.closedOutputs).containsExactly(opened)
            }
        }
    }

    @Test
    fun mergeSinkSynchronousStoreAndFinishFailuresInternallyAbortBothChildSinksWhileUpstreamCancellationAndFinishedCleanupRemainOpen() {
        // 1. Synchronous storeMergedRows() failure after page 1 opened writers in BOTH insertSink and lineageInsertSink:
        //    internally aborts BOTH child sinks without calling sink.abort()!
        val fsStore = FailureTrackingFileSystem()
        val committedCrossEngine = Location.of("memory:///table/ducklake-committed-cross-engine.parquet")
        fsStore.seedObjectWithoutFailures(committedCrossEngine, "cross-engine".toByteArray())
        val realInsert1 = newPageSink(fsStore)
        val realLineage1 = newPageSink(fsStore, writeRowLineage = true)
        val sink1 = newMergeSink(fsStore, writeDeletionVectors = false, insertSink = realInsert1, lineageSink = realLineage1)
        sink1.storeMergedRows(insertMergePage(10L))
        sink1.storeMergedRows(updateInsertMergePage(20L, 7L, 0L))
        val openedBeforeFailure = fsStore.openedOutputs.toList()
        assertThat(openedBeforeFailure).hasSize(2)

        assertThatThrownBy { sink1.storeMergedRows(deletePage(999L, 0L)) }
                .isInstanceOf(IllegalStateException::class.java)
                .hasMessageContaining("Unknown DuckLake mutation data file")

        assertThat(fsStore.deleted).isEmpty()
        assertThat(fsStore.newInputFile(committedCrossEngine).exists()).isTrue()
        if (DucklakeTrinoApi.supportsOutputStreamAbort) {
            assertThat(fsStore.abortedOutputs).containsExactlyInAnyOrderElementsOf(openedBeforeFailure)
            assertThat(openedBeforeFailure).allSatisfy { assertThat(fsStore.newInputFile(it).exists()).isFalse() }
        }
        else {
            assertThat(fsStore.closedOutputs).containsExactlyInAnyOrderElementsOf(openedBeforeFailure)
        }
        val abortsAfterStoreFail = fsStore.abortedOutputs.size
        val closesAfterStoreFail = fsStore.closedOutputs.size
        sink1.abort()
        assertThat(fsStore.abortedOutputs).hasSize(abortsAfterStoreFail)
        assertThat(fsStore.closedOutputs).hasSize(closesAfterStoreFail)

        // 2. Synchronous finish() failure: insertSink.finish() succeeded, lineageInsertSink.finish() fails:
        //    internally invokes abort() on BOTH child sinks without manual sink.abort(), preserves primary + suppressed,
        //    is idempotent on subsequent abort(), and leaves already-closed/finished outputs OPEN (no deleteFile).
        for (writeDeletionVectors in listOf(false, true)) {
            val fsFinish = FailureTrackingFileSystem()
            val committed = Location.of("memory:///table/ducklake-committed.parquet")
            fsFinish.seedObjectWithoutFailures(committed, "committed".toByteArray())
            val insertAbortCalls = AtomicInteger(0)
            val lineageAbortCalls = AtomicInteger(0)
            val lineageFinishBoom = IllegalStateException("lineage finish failed")
            val lineageAbortBoom = IllegalStateException("lineage abort secondary failure")
            val realInsert = newPageSink(fsFinish)
            val trackingInsert = object : ConnectorPageSink by realInsert {
                override fun abort() {
                    insertAbortCalls.incrementAndGet()
                    realInsert.abort()
                }
            }
            val failingLineage = stubPageSink(abort = {
                lineageAbortCalls.incrementAndGet()
                throw lineageAbortBoom
            }) { throw lineageFinishBoom }

            val sink2 = newMergeSink(
                    fsFinish,
                    writeDeletionVectors = writeDeletionVectors,
                    insertSink = trackingInsert,
                    lineageSink = failingLineage)
            sink2.storeMergedRows(deletePage(7L, 0L))
            sink2.storeMergedRows(insertMergePage(100L))
            sink2.storeMergedRows(updateInsertMergePage(200L, 7L, 0L))

            assertThatThrownBy { sink2.finish() }
                    .isInstanceOf(TrinoException::class.java)
                    .hasCause(lineageFinishBoom)
                    .satisfies({ thrown ->
                        assertThat(thrown.suppressed).containsExactly(lineageAbortBoom)
                    })

            assertThat(insertAbortCalls.get()).isEqualTo(1)
            assertThat(lineageAbortCalls.get()).isEqualTo(1)
            assertThat(fsFinish.deleted).isEmpty()
            assertThat(fsFinish.newInputFile(committed).exists()).isTrue()

            // Subsequent manual abort() is idempotent: neither child sink is aborted a second time.
            sink2.abort()
            assertThat(insertAbortCalls.get()).isEqualTo(1)
            assertThat(lineageAbortCalls.get()).isEqualTo(1)
        }

        // 3. Lazy insert/lineage factories (RV-18b): pure DELETE failures NEVER construct child sinks,
        //    and ordinary-insert-only failures abort ONLY the created insert sink without creating lineage sink!
        val fsLazy = FailureTrackingFileSystem()
        val insertFactoryCalls = AtomicInteger(0)
        val lineageFactoryCalls = AtomicInteger(0)
        val handle = DucklakeMergeTableHandle(
                DucklakeTableHandle("main", "t", 1L, 1L),
                writableHandle("memory:///table"),
                listOf(DucklakeMergeTableHandle.DataFileRange(7L, 0L, 10L, emptyList(), "memory:///table/data-7.parquet")))
        val pureDeleteSink = DucklakeMergeSink(
                handle,
                fsLazy,
                deleteCodec,
                ParquetWriterOptions.builder().build(),
                ParquetReaderConfig().toParquetReaderOptions(),
                FileFormatDataSourceStats(),
                "test",
                writeDeletionVectors = false,
                insertSinkFactory = {
                    insertFactoryCalls.incrementAndGet()
                    error("pure DELETE must never construct insertSink")
                },
                lineageInsertSinkFactory = {
                    lineageFactoryCalls.incrementAndGet()
                    error("pure DELETE must never construct lineageInsertSink")
                })
        assertThatThrownBy { pureDeleteSink.storeMergedRows(deletePage(999L, 0L)) }
                .isInstanceOf(IllegalStateException::class.java)
        pureDeleteSink.abort()
        assertThat(insertFactoryCalls.get()).isZero()
        assertThat(lineageFactoryCalls.get()).isZero()

        val lazyInsertAbortCalls = AtomicInteger(0)
        val partialLazySink = DucklakeMergeSink(
                handle,
                fsLazy,
                deleteCodec,
                ParquetWriterOptions.builder().build(),
                ParquetReaderConfig().toParquetReaderOptions(),
                FileFormatDataSourceStats(),
                "test",
                writeDeletionVectors = false,
                insertSinkFactory = {
                    insertFactoryCalls.incrementAndGet()
                    stubPageSink(abort = { lazyInsertAbortCalls.incrementAndGet() }) { CompletableFuture.completedFuture(emptyList()) }
                },
                lineageInsertSinkFactory = {
                    lineageFactoryCalls.incrementAndGet()
                    error("plain insert must never construct lineageInsertSink")
                })
        partialLazySink.storeMergedRows(insertMergePage(42L))
        assertThatThrownBy { partialLazySink.storeMergedRows(deletePage(999L, 0L)) }
                .isInstanceOf(IllegalStateException::class.java)
        partialLazySink.abort()
        assertThat(insertFactoryCalls.get()).isEqualTo(1)
        assertThat(lazyInsertAbortCalls.get()).isEqualTo(1)
        assertThat(lineageFactoryCalls.get()).isZero()
    }

    @Test
    fun coordinatorFinishedOutputDeletionRemainsOpenAcrossInsertCtasAndMergeWhileCtasTableRollbackWorks(@TempDir root: Path) {
        val warehouse = Files.createDirectories(root.resolve("warehouse"))
        val config = DucklakeTestCatalogEnvironment.createLocalCatalog(root.resolve("catalog.db"), warehouse)
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { rawCatalog ->
            rawCatalog.createSchema("test_schema")
            var injectedFailure: RuntimeException? = null
            val catalog = object : DucklakeCatalog by rawCatalog {
                override fun commitInsert(tableId: Long, fragments: List<DucklakeWriteFragment>) {
                    injectedFailure?.let { throw it }
                    rawCatalog.commitInsert(tableId, fragments)
                }
                override fun commitMerge(
                        tableId: Long,
                        deleteFragments: List<DucklakeDeleteFragment>,
                        insertFragments: List<DucklakeWriteFragment>,
                        snapshotId: Long,
                ) {
                    injectedFailure?.let { throw it }
                    rawCatalog.commitMerge(tableId, deleteFragments, insertFragments, snapshotId)
                }
            }
            val transactions = DucklakeTransactionManager(DucklakeMetadataFactory(
                    catalog,
                    DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                    DucklakeSnapshotResolver(catalog, config),
                    writeCodec,
                    deleteCodec,
                    DucklakePathResolver(catalog, config),
                    config))
            val session = testingDucklakeSession()

            // 1. Rejected CTAS drops the empty table on rollback; finished worker file is preserved (OPEN).
            val txReject = DucklakeTransactionHandle()
            transactions.begin(txReject)
            val metaReject = transactions.getMetadata(txReject)
            val handleReject = metaReject.beginCreateTable(
                    session,
                    ConnectorTableMetadata(SchemaTableName("test_schema", "ctas_reject"), listOf(ColumnMetadata("id", BIGINT))),
                    Optional.empty(), RetryMode.NO_RETRIES, false) as DucklakeWritableTableHandle
            val rejectFile = Path.of(handleReject.tableDataPath).resolve("ducklake-ctas-reject.parquet")
            Files.createDirectories(rejectFile.parent)
            Files.writeString(rejectFile, "finished-worker-output")
            injectedFailure = LogicalConflictException("ctas conflict")
            val rejectFrag = utf8Slice(writeCodec.toJson(
                    DucklakeWriteFragment("ducklake-ctas-reject.parquet", 22L, 0L, 1L, emptyList())))

            assertThatThrownBy { metaReject.finishCreateTable(session, handleReject, listOf(rejectFrag), emptyList()) }
                    .isInstanceOfSatisfying(TrinoException::class.java) {
                        assertThat(it.errorCode).isEqualTo(TRANSACTION_CONFLICT.toErrorCode())
                    }
            transactions.rollback(txReject)
            assertThat(rawCatalog.getTable("test_schema", "ctas_reject", rawCatalog.currentSnapshotId)).isNull()
            assertThat(rejectFile).exists().hasContent("finished-worker-output")

            // 2. Unknown / post-commit / expiry-incomplete / non-catalog CTAS preserves BOTH table and finished file.
            val sqlCause = SQLException("lost ack", "08006")
            val retainedOutcomes: List<Pair<String, RuntimeException>> = listOf(
                    "ctas_unknown" to DucklakeCommitOutcomeUnknownException("CTAS", 9L, sqlCause),
                    "ctas_post" to DucklakePostCommitException("CTAS", sqlCause),
                    "ctas_expiry" to DucklakeExpiryCleanupIncompleteException(1, 1, sqlCause),
                    "ctas_runtime" to IllegalStateException("driver failure"),
            )
            for ((name, failure) in retainedOutcomes) {
                val tx = DucklakeTransactionHandle()
                transactions.begin(tx)
                val meta = transactions.getMetadata(tx)
                val handle = meta.beginCreateTable(
                        session,
                        ConnectorTableMetadata(SchemaTableName("test_schema", name), listOf(ColumnMetadata("id", BIGINT))),
                        Optional.empty(), RetryMode.NO_RETRIES, false) as DucklakeWritableTableHandle
                val outFile = Path.of(handle.tableDataPath).resolve("ducklake-$name.parquet")
                Files.createDirectories(outFile.parent)
                Files.writeString(outFile, name)
                injectedFailure = failure
                val frag = utf8Slice(writeCodec.toJson(
                        DucklakeWriteFragment("ducklake-$name.parquet", name.length.toLong(), 0L, 1L, emptyList())))

                assertThatThrownBy { meta.finishCreateTable(session, handle, listOf(frag), emptyList()) }
                        .isInstanceOf(RuntimeException::class.java)
                transactions.rollback(tx)
                assertThat(rawCatalog.getTable("test_schema", name, rawCatalog.currentSnapshotId)).`as`(name).isNotNull()
                assertThat(outFile).`as`(name).exists().hasContent(name)
            }

            // 3. Rejected INSERT and MERGE preserve finished worker outputs (no coordinator path-inferred deletion).
            val txInsert = DucklakeTransactionHandle()
            transactions.begin(txInsert)
            val metaInsert = transactions.getMetadata(txInsert)
            val insFile = warehouse.resolve("ducklake-ins.parquet")
            val delFile = warehouse.resolve("ducklake-delete-1.puffin")
            Files.writeString(insFile, "ins")
            Files.writeString(delFile, "dv")
            injectedFailure = DucklakeException("commit rejected")
            val wHandle = writableHandle(warehouse.toString())
            val insFrag = utf8Slice(writeCodec.toJson(DucklakeWriteFragment("ducklake-ins.parquet", 3L, 0L, 1L, emptyList())))
            assertThatThrownBy { metaInsert.finishInsert(session, wHandle, emptyList(), listOf(insFrag), emptyList()) }
                    .isInstanceOf(TrinoException::class.java)
            val mHandle = DucklakeMergeTableHandle(DucklakeTableHandle("main", "t", 1L, 1L), wHandle, emptyList())
            val mFrags = listOf(
                    DucklakeMergeFragment(DucklakeMergeFragment.Kind.INSERT,
                            writeCodec.toJson(DucklakeWriteFragment("ducklake-ins.parquet", 3L, 0L, 1L, emptyList()))).toSlice(),
                    DucklakeMergeFragment(DucklakeMergeFragment.Kind.DELETE,
                            deleteCodec.toJson(DucklakeDeleteFragment(7L, "ducklake-delete-1.puffin", 1L, 2L, 0L, 1L, "puffin"))).toSlice())
            assertThatThrownBy { metaInsert.finishMerge(session, mHandle, emptyList(), mFrags, emptyList()) }
                    .isInstanceOf(TrinoException::class.java)
            assertThat(insFile).exists().hasContent("ins")
            assertThat(delFile).exists().hasContent("dv")
            transactions.rollback(txInsert)
        }
    }

    // ---- helpers ----

    private fun FailureTrackingFileSystem.seedObjectWithoutFailures(location: Location, bytes: ByteArray) {
        val prevCreate = outputCreateFailureFor
        val prevWrite = writeFailure
        val prevWriteFor = writeFailureFor
        val prevClose = outputCloseFailure
        val prevCloseFor = outputCloseFailureFor
        outputCreateFailureFor = null
        writeFailure = null
        writeFailureFor = null
        outputCloseFailure = null
        outputCloseFailureFor = null
        try {
            newOutputFile(location).create().use { it.write(bytes) }
        }
        finally {
            outputCreateFailureFor = prevCreate
            writeFailure = prevWrite
            writeFailureFor = prevWriteFor
            outputCloseFailure = prevClose
            outputCloseFailureFor = prevCloseFor
            openedOutputs.remove(location)
            closedOutputs.remove(location)
        }
    }

    private fun seedSingleColumnParquetWithoutFailures(
            fs: FailureTrackingFileSystem,
            path: String,
            columnName: String,
            value: Long,
    ) {
        val prevCreate = fs.outputCreateFailureFor
        val prevWrite = fs.writeFailure
        val prevWriteFor = fs.writeFailureFor
        val prevClose = fs.outputCloseFailure
        val prevCloseFor = fs.outputCloseFailureFor
        fs.outputCreateFailureFor = null
        fs.writeFailure = null
        fs.writeFailureFor = null
        fs.outputCloseFailure = null
        fs.outputCloseFailureFor = null
        try {
            val location = Location.of(path)
            val converter = ParquetSchemaConverter(listOf(BIGINT), listOf(columnName), false, false)
            val writer = ParquetWriter(
                    fs.newOutputFile(location).create(),
                    converter.messageType,
                    converter.primitiveTypes,
                    ParquetWriterOptions.builder().build(),
                    CompressionCodec.UNCOMPRESSED,
                    "test",
                    Optional.empty(),
                    Optional.empty())
            writer.use { it.write(Page(bigintBlock(value))) }
        }
        finally {
            fs.outputCreateFailureFor = prevCreate
            fs.writeFailure = prevWrite
            fs.writeFailureFor = prevWriteFor
            fs.outputCloseFailure = prevClose
            fs.outputCloseFailureFor = prevCloseFor
            val loc = Location.of(path)
            fs.openedOutputs.remove(loc)
            fs.closedOutputs.remove(loc)
        }
    }

    private fun bigintBlock(vararg values: Long) = BIGINT.createBlockBuilder(null, values.size).also { b ->
        values.forEach { BIGINT.writeLong(b, it) }
    }.build()

    private fun deletePage(dataFileId: Long, position: Long): Page = Page(
            BIGINT.createNullBlock(),
            writeNativeValue(TINYINT, DELETE_OPERATION_NUMBER.toLong()),
            writeNativeValue(INTEGER, 0L),
            DucklakeMergeRowId.block(dataFileId, writeNativeValue(BIGINT, position)))

    private fun insertMergePage(value: Long): Page = Page(
            writeNativeValue(BIGINT, value),
            writeNativeValue(TINYINT, INSERT_OPERATION_NUMBER.toLong()),
            writeNativeValue(INTEGER, 0L),
            DucklakeMergeRowId.TYPE.createNullBlock())

    private fun updateInsertMergePage(value: Long, dataFileId: Long, position: Long): Page = Page(
            writeNativeValue(BIGINT, value),
            writeNativeValue(TINYINT, UPDATE_INSERT_OPERATION_NUMBER.toLong()),
            writeNativeValue(INTEGER, 0L),
            DucklakeMergeRowId.block(dataFileId, writeNativeValue(BIGINT, position)))

    private fun writableHandle(tableDataPath: String): DucklakeWritableTableHandle = DucklakeWritableTableHandle(
            "main", "t", 1L, listOf(DucklakeColumnHandle(1L, "id", BIGINT, true)),
            emptyList(), tableDataPath, Optional.empty(), DucklakeTemporalPartitionEncoding.CALENDAR, "parquet")

    private fun newPageSink(fs: FailureTrackingFileSystem, writeRowLineage: Boolean = false): DucklakePageSink {
        val handle = writableHandle("memory:///table")
        val indexer = PageIndexerFactory { error("unpartitioned indexer unused") }
        val sorter = Proxy.newProxyInstance(PageSorter::class.java.classLoader, arrayOf(PageSorter::class.java)) { _, _, _ ->
            error("sorter unused")
        } as PageSorter
        return DucklakePageSink(
                handle, fs, writeCodec, ParquetWriterConfig(), "test", indexer, sorter,
                writeRowLineage = writeRowLineage)
    }

    private fun newPartitionedPageSink(fs: FailureTrackingFileSystem, partitionCount: Int = 2): DucklakePageSink {
        val column = DucklakeColumnHandle(1L, "id", BIGINT, true)
        val spec = DucklakePartitionSpec(1L, 1L, listOf(DucklakePartitionField(0, 1L, DucklakePartitionTransform.IDENTITY)))
        val handle = DucklakeWritableTableHandle(
                "main", "t", 1L, listOf(column), emptyList(), "memory:///table",
                Optional.of(spec), DucklakeTemporalPartitionEncoding.CALENDAR, "parquet")
        val indexer = PageIndexerFactory {
            object : PageIndexer {
                override fun indexPage(page: Page): IntArray = IntArray(page.positionCount) { it }
                override fun getMaxIndex(): Int = partitionCount - 1
            }
        }
        val sorter = Proxy.newProxyInstance(PageSorter::class.java.classLoader, arrayOf(PageSorter::class.java)) { _, _, _ ->
            error("sorter unused")
        } as PageSorter
        return DucklakePageSink(handle, fs, writeCodec, ParquetWriterConfig(), "test", indexer, sorter)
    }

    private fun newMergeSink(
            fs: FailureTrackingFileSystem,
            writeDeletionVectors: Boolean = false,
            writerOptions: ParquetWriterOptions = ParquetWriterOptions.builder().build(),
            insertSink: ConnectorPageSink = stubPageSink { CompletableFuture.completedFuture(emptyList()) },
            lineageSink: ConnectorPageSink? = null,
    ): DucklakeMergeSink {
        val data7 = "memory:///table/data-7.parquet"
        val data8 = "memory:///table/data-8.parquet"
        if (lineageSink != null && !fs.newInputFile(Location.of(data7)).exists()) {
            seedSingleColumnParquetWithoutFailures(fs, data7, "id", 1L)
        }
        val handle = DucklakeMergeTableHandle(
                DucklakeTableHandle("main", "t", 1L, 1L),
                writableHandle("memory:///table"),
                listOf(
                        DucklakeMergeTableHandle.DataFileRange(7L, 0L, 10L, emptyList(), data7),
                        DucklakeMergeTableHandle.DataFileRange(8L, 10L, 10L, emptyList(), data8)))
        return DucklakeMergeSink(
                handle,
                fs,
                deleteCodec,
                writerOptions,
                ParquetReaderConfig().toParquetReaderOptions(),
                FileFormatDataSourceStats(),
                "test",
                writeDeletionVectors,
                insertSink,
                lineageSink)
    }

    private fun stubPageSink(
            abort: () -> Unit = {},
            finish: () -> CompletableFuture<Collection<io.airlift.slice.Slice>>,
    ): ConnectorPageSink = object : ConnectorPageSink {
        override fun appendPage(page: Page): CompletableFuture<*> = ConnectorPageSink.NOT_BLOCKED
        override fun finish(): CompletableFuture<Collection<io.airlift.slice.Slice>> = finish()
        override fun abort() = abort()
    }
}
