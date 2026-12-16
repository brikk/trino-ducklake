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

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import dev.brikk.ducklake.catalog.DucklakeInlinedDataTableRegistration
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import io.airlift.bootstrap.Bootstrap
import io.airlift.bootstrap.LifeCycleManager
import io.airlift.json.JsonCodec
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.TrinoFileSystemFactory
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.manager.FileSystemModule
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.ConnectorContextModule
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.plugin.hive.parquet.ParquetWriterConfig
import io.trino.spi.NodeVersion
import io.trino.spi.Page
import io.trino.spi.PageIndexerFactory
import io.trino.spi.PageSorter
import io.trino.spi.connector.ConnectorMergeSink.DELETE_OPERATION_NUMBER
import io.trino.spi.connector.ConnectorMergeSink.INSERT_OPERATION_NUMBER
import io.trino.spi.connector.ConnectorPageSink
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.security.ConnectorIdentity
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.testing.TestingConnectorContext
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.apache.parquet.format.CompressionCodec
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.reflect.Proxy
import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.util.Optional
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList

/**
 * Verifies unfinished-output abort against UNMODIFIED Trino [FileSystemModule] bindings
 * (`TrackingFileSystem` -> `TracingFileSystem` -> `SwitchingFileSystem` -> native `LocalFileSystem`
 * and native `S3FileSystem`).
 *
 * - On Trino 484 (`DucklakeTrinoApi.supportsOutputStreamAbort == true`): `TrinoOutputStream.abort()`
 *   runs BEFORE Parquet finalization can call `close()`, removing local partial files and discarding
 *   native S3 partial/multipart uploads with zero `PutObject` / `CompleteMultipartUpload` /
 *   `DeleteObject` calls while preserving preexisting objects.
 * - On Trino 483 (`DucklakeTrinoApi.supportsOutputStreamAbort == false`): explicit fail-closed
 *   behavior closes streams without calling `deleteFile`, leaving partial objects to
 *   operator reconciliation.
 *
 * Closed/finished output cleanup and MERGE upstream cancellation between pages remain OPEN.
 */
class TestDucklakeUnfinishedOutputAbort {
    private val schema = DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "main", "main/", true)
    private val table = DucklakeTable(10L, UUID.randomUUID(), 1L, null, 1L, "t", "t/", true)
    private val idColumn = DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int64", true, null, null)
    private val writeCodec = JsonCodec.jsonCodec(DucklakeWriteFragment::class.java)
    private val deleteCodec = JsonCodec.jsonCodec(DucklakeDeleteFragment::class.java)

    @Test
    fun unmodifiedFileSystemModuleLocalUnfinishedOutputsAbortOn484AndFailClosedOn483(@TempDir root: Path) {
        val tableDir = Files.createDirectories(root.resolve("main/t"))
        val preexisting = tableDir.resolve("ducklake-preexisting.parquet")
        Files.writeString(preexisting, "cross-engine-data")

        bootUnmodifiedFileSystem(mapOf(
                "fs.hadoop.enabled" to "false",
                "fs.local.enabled" to "true",
                "local.location" to root.toString(),
                "fs.tracking.enabled" to "true",
        )) { fsFactory ->
            val fs = fsFactory.create(ConnectorIdentity.ofUser("test"))
            val tableUri = "local:///main/t"

            // 1. Open DucklakePageSink writer aborted before finish().
            val sink = newPageSink(fs, tableUri)
            sink.appendPage(Page(bigintBlock(1L)))
            assertThat(listRegularFiles(tableDir) - setOf(preexisting)).hasSize(1)
            sink.abort()
            sink.abort()

            // 2. DucklakePageSink ParquetWriter constructor failure.
            val ctorBoom = IllegalStateException("ctor failed under unmodified FileSystemModule")
            val ctorSink = newPageSink(fs, tableUri).apply {
                parquetWriterFactory = failingParquetWriterFactory(ctorBoom)
            }
            assertThatThrownBy { ctorSink.appendPage(Page(bigintBlock(2L))) }.isSameAs(ctorBoom)

            // 3. DucklakeMergeSink storeMergedRows() failure internally aborts open child insert sink.
            val mergeInsertSink = newPageSink(fs, tableUri)
            val mergeSink = newMergeSink(fs, tableUri, writeDeletionVectors = false, insertSink = mergeInsertSink)
            mergeSink.storeMergedRows(insertMergePage(10L))
            assertThatThrownBy { mergeSink.storeMergedRows(deletePage(999L, 0L)) }
                    .isInstanceOf(IllegalStateException::class.java)

            // 4. flush_inlined_data writer constructor failure under unmodified FileSystemModule.
            val flushBoom = IllegalStateException("flush ctor failed under unmodified FileSystemModule")
            val flushProc = newFlushProcedure(fsFactory, "local:///").apply {
                parquetWriterFactory = failingParquetWriterFactory(flushBoom)
            }
            assertThatThrownBy { flushProc.flushInlinedData(SESSION, AllowAllAccessControl(), "main", "t") }
                    .isSameAs(flushBoom)

            // 5. rewrite_data_files writer constructor failure under unmodified FileSystemModule.
            val src1 = tableDir.resolve("src1.parquet")
            val src2 = tableDir.resolve("src2.parquet")
            val s1 = writeSingleColumnParquet(fs, "$tableUri/src1.parquet", 1L)
            val s2 = writeSingleColumnParquet(fs, "$tableUri/src2.parquet", 2L)
            val rewriteBoom = IllegalStateException("rewrite ctor failed under unmodified FileSystemModule")
            val rewriteProc = newRewriteProcedure(
                    fsFactory,
                    "local:///",
                    listOf(dataFile(101L, "src1.parquet", s1, 0L), dataFile(102L, "src2.parquet", s2, 1L))).apply {
                parquetWriterFactory = failingParquetWriterFactory(rewriteBoom)
            }
            assertThatThrownBy {
                rewriteProc.rewriteDataFiles(SESSION, AllowAllAccessControl(), "main", "t", "100MB", "512MB", false, 0L)
            }.isSameAs(rewriteBoom)

            val remaining = listRegularFiles(tableDir) - setOf(preexisting, src1, src2)
            if (DucklakeTrinoApi.supportsOutputStreamAbort) {
                assertThat(remaining).isEmpty()
            }
            else {
                // Trino 483 has no TrinoOutputStream.abort(): fails closed without calling deleteFile.
                assertThat(remaining).isNotEmpty()
            }
            assertThat(preexisting).exists().hasContent("cross-engine-data")
            assertThat(src1).exists()
            assertThat(src2).exists()
        }
    }

    @Test
    fun unmodifiedFileSystemModuleNativeS3UnfinishedOutputsDiscardUploadOn484AndPreservePreexisting() {
        LocalS3HttpStub().use { s3 ->
            val preexistingKey = "/bucket/main/t/ducklake-preexisting.parquet"
            val preexistingBytes = "cross-engine-s3-object".toByteArray()
            s3.objects[preexistingKey] = preexistingBytes

            bootUnmodifiedFileSystem(mapOf(
                    "fs.hadoop.enabled" to "false",
                    "fs.s3.enabled" to "true",
                    "s3.endpoint" to s3.endpoint,
                    "s3.region" to "us-east-1",
                    "s3.path-style-access" to "true",
                    "s3.aws-access-key" to "test",
                    "s3.aws-secret-key" to "test",
                    "fs.tracking.enabled" to "true",
            )) { fsFactory ->
                val fs = fsFactory.create(ConnectorIdentity.ofUser("test"))
                val tableUri = "s3://bucket/main/t"

                // 1. Open DucklakePageSink writer aborted before finish().
                val sink = newPageSink(fs, tableUri)
                sink.appendPage(Page(bigintBlock(1L)))
                sink.abort()
                sink.abort()

                // 2. ParquetWriter constructor failure on native S3.
                val ctorBoom = IllegalStateException("s3 writer ctor failed")
                val ctorSink = newPageSink(fs, tableUri).apply {
                    parquetWriterFactory = failingParquetWriterFactory(ctorBoom)
                }
                assertThatThrownBy { ctorSink.appendPage(Page(bigintBlock(2L))) }.isSameAs(ctorBoom)

                // 3. DucklakeMergeSink Parquet delete constructor failure on native S3.
                val mergeDelBoom = IllegalStateException("s3 merge delete ctor failed")
                val mergeSink = newMergeSink(fs, tableUri, writeDeletionVectors = false).apply {
                    deleteParquetWriterFactory = failingParquetWriterFactory(mergeDelBoom)
                }
                mergeSink.storeMergedRows(deletePage(7L, 0L))
                assertThatThrownBy { mergeSink.finish() }.isSameAs(mergeDelBoom)

                // 4. flush_inlined_data writer constructor failure on native S3.
                val flushBoom = IllegalStateException("s3 flush ctor failed")
                val flushProc = newFlushProcedure(fsFactory, "s3://bucket").apply {
                    parquetWriterFactory = failingParquetWriterFactory(flushBoom)
                }
                assertThatThrownBy { flushProc.flushInlinedData(SESSION, AllowAllAccessControl(), "main", "t") }
                        .isSameAs(flushBoom)

                // Zero DeleteObject calls on BOTH 483 and 484; preexisting S3 object is untouched.
                assertThat(s3.deleteObjectRequests).isEmpty()
                assertThat(s3.objects[preexistingKey]).isEqualTo(preexistingBytes)
                if (DucklakeTrinoApi.supportsOutputStreamAbort) {
                    // On Trino 484, TrinoOutputStream.abort() runs BEFORE ParquetWriter.close(),
                    // so native S3OutputStream discards its buffer with ZERO PutObject or CompleteMultipartUpload calls.
                    assertThat(s3.putObjectRequests).isEmpty()
                    assertThat(s3.completeMultipartRequests).isEmpty()
                }
            }
        }
    }

    private fun newRewriteProcedure(
            fsFactory: TrinoFileSystemFactory,
            dataPath: String,
            files: List<DucklakeDataFile>,
    ): DucklakeRewriteDataFilesProcedure {
        val ducklakeFsFactory = wrapFactory(fsFactory)
        val catalog = proxyCatalog { method, args ->
            when (method) {
                "readSession" -> (args!![0] as java.util.function.Supplier<*>).get()
                "isEncrypted" -> false
                "getCurrentSnapshotId" -> 2L
                "getSnapshot" -> DucklakeSnapshot(args!![0] as Long, Instant.EPOCH, 1L, 10L, 10L)
                "getSchema", "getSchemaById" -> schema
                "getTable", "getTableById" -> table
                "getDataFiles" -> files
                "getTableColumns", "getAllColumnsWithParentage" -> listOf(idColumn)
                "getPartitionSpecs", "getInlinedDataInfos", "getInlinedFileDeletesBetween" -> emptyList<Any>()
                "hasInlinedDeletes", "hasPartialDeleteFilesRequiringSnapshotFilter" -> false
                "getDataPath" -> dataPath
                "getSpecVersion" -> "1.0"
                else -> error("Unexpected catalog call: $method")
            }
        }
        val config = DucklakeConfig().setDataPath(dataPath)
        val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
        val pathResolver = DucklakePathResolver(catalog, config)
        val splitManager = DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
        val pageSourceProviderFactory = DucklakePageSourceProviderFactory(
                ducklakeFsFactory, FileFormatDataSourceStats(), ParquetReaderConfig(), catalog, config, typeConverter)
        return DucklakeRewriteDataFilesProcedure(
                catalog, ducklakeFsFactory, typeConverter, pathResolver, splitManager, pageSourceProviderFactory, NodeVersion.UNKNOWN)
    }

    private fun newFlushProcedure(
            fsFactory: TrinoFileSystemFactory,
            dataPath: String,
    ): DucklakeFlushInlinedDataProcedure {
        val ducklakeFsFactory = wrapFactory(fsFactory)
        val catalog = proxyCatalog { method, args ->
            when (method) {
                "readSession" -> (args!![0] as java.util.function.Supplier<*>).get()
                "isEncrypted" -> false
                "getCurrentSnapshotId" -> 3L
                "getSchema" -> schema
                "getTable" -> table
                "listInlinedDataTableRegistrationsPage" -> listOf(
                        DucklakeInlinedDataTableRegistration(10L, "ducklake_inlined_data_10_1", 1L))
                "countInlinedRows" -> 1L
                "resolveSchemaVersionSnapshot" -> 1L
                "getTableColumns", "getAllColumnsWithParentage" -> listOf(idColumn)
                "getInlinedChangesBetweenDecoded" -> listOf(DucklakeInlinedChangeRow(0L, 1L, null, listOf(7L)))
                "getInlinedFileDeletesBetween", "getPartitionSpecs" -> emptyList<Any>()
                "getDataPath" -> dataPath
                else -> error("Unexpected catalog call: $method")
            }
        }
        val config = DucklakeConfig().setDataPath(dataPath)
        return DucklakeFlushInlinedDataProcedure(
                catalog, ducklakeFsFactory, DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                DucklakePathResolver(catalog, config), ParquetReaderConfig(), FileFormatDataSourceStats(),
                NodeVersion.UNKNOWN, config)
    }

    private fun newPageSink(fs: TrinoFileSystem, tableDataPath: String): DucklakePageSink {
        val indexer = PageIndexerFactory { error("unpartitioned indexer unused") }
        val sorter = Proxy.newProxyInstance(PageSorter::class.java.classLoader, arrayOf(PageSorter::class.java)) { _, _, _ ->
            error("sorter unused")
        } as PageSorter
        return DucklakePageSink(writableHandle(tableDataPath), fs, writeCodec, ParquetWriterConfig(), "test", indexer, sorter)
    }

    private fun newMergeSink(
            fs: TrinoFileSystem,
            tableDataPath: String,
            writeDeletionVectors: Boolean,
            insertSink: ConnectorPageSink = object : ConnectorPageSink {
                override fun appendPage(page: Page): CompletableFuture<*> = ConnectorPageSink.NOT_BLOCKED
                override fun finish(): CompletableFuture<Collection<io.airlift.slice.Slice>> =
                    CompletableFuture.completedFuture(emptyList())
                override fun abort() = Unit
            },
    ): DucklakeMergeSink {
        val handle = DucklakeMergeTableHandle(
                DucklakeTableHandle("main", "t", 1L, 1L),
                writableHandle(tableDataPath),
                listOf(DucklakeMergeTableHandle.DataFileRange(7L, 0L, 10L, emptyList(), "$tableDataPath/data-7.parquet")))
        return DucklakeMergeSink(
                handle, fs, deleteCodec, ParquetWriterOptions.builder().build(),
                ParquetReaderConfig().toParquetReaderOptions(), FileFormatDataSourceStats(),
                "test", writeDeletionVectors, insertSink)
    }
}

private fun failingParquetWriterFactory(
        failure: Throwable,
): (java.io.OutputStream, org.apache.parquet.schema.MessageType, Map<List<String>, io.trino.spi.type.Type>) -> ParquetWriter =
    { _, _, _ -> throw failure }

private fun bootUnmodifiedFileSystem(
        config: Map<String, String>,
        block: (TrinoFileSystemFactory) -> Unit,
) {
    val context = TestingConnectorContext()
    val injector = Bootstrap(
            "io.trino.bootstrap.catalog.test",
            FileSystemModule("test", context, false),
            ConnectorContextModule("test", context))
            .doNotInitializeLogging()
            .disableSystemProperties()
            .setRequiredConfigurationProperties(config)
            .initialize()
    val lifeCycleManager = injector.getInstance(LifeCycleManager::class.java)
    try {
        block(injector.getInstance(TrinoFileSystemFactory::class.java))
    }
    finally {
        lifeCycleManager.stop()
    }
}

private fun wrapFactory(delegate: TrinoFileSystemFactory): DucklakeFileSystemFactory =
    object : DucklakeFileSystemFactory {
        override fun create(identity: ConnectorIdentity): TrinoFileSystem = delegate.create(identity)
        override fun create(session: ConnectorSession): TrinoFileSystem = delegate.create(session)
    }

private fun listRegularFiles(dir: Path): Set<Path> =
    Files.walk(dir).use { stream -> stream.filter { Files.isRegularFile(it) }.toList().toSet() }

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

private fun writableHandle(tableDataPath: String): DucklakeWritableTableHandle = DucklakeWritableTableHandle(
        "main", "t", 1L, listOf(DucklakeColumnHandle(1L, "id", BIGINT, true)),
        emptyList(), tableDataPath, Optional.empty(), DucklakeTemporalPartitionEncoding.CALENDAR, "parquet")

private fun dataFile(id: Long, relativePath: String, sizeBytes: Long, rowIdStart: Long): DucklakeDataFile =
    DucklakeDataFile(
            id, 10L, 1L, null, id, relativePath, true, "parquet", 1L, sizeBytes, 0L, rowIdStart,
            null, null, null, null, null, null, null, null)

private fun writeSingleColumnParquet(fs: TrinoFileSystem, path: String, value: Long): Long {
    val location = Location.of(path)
    val converter = ParquetSchemaConverter(listOf(BIGINT), listOf("id"), false, false)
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
    return fs.newInputFile(location).length()
}

private fun proxyCatalog(handler: (String, Array<out Any?>?) -> Any?): DucklakeCatalog =
    Proxy.newProxyInstance(
            DucklakeCatalog::class.java.classLoader,
            arrayOf(DucklakeCatalog::class.java, DucklakeInlineRegistrationSource::class.java)) { _, method, args ->
        when (method.name) {
            "toString" -> "UnfinishedAbortTestCatalog"
            "hashCode" -> 0
            "equals" -> false
            "close" -> Unit
            else -> handler(method.name, args)
        }
    } as DucklakeCatalog

/** Minimal localhost S3 HTTP stub recording PutObject, CompleteMultipartUpload, AbortMultipartUpload, and DeleteObject. */
private class LocalS3HttpStub : AutoCloseable {
    val objects = ConcurrentHashMap<String, ByteArray>()
    val putObjectRequests = CopyOnWriteArrayList<String>()
    val completeMultipartRequests = CopyOnWriteArrayList<String>()
    val abortMultipartRequests = CopyOnWriteArrayList<String>()
    val deleteObjectRequests = CopyOnWriteArrayList<String>()

    private val server: HttpServer = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
        createContext("/") { exchange -> handle(exchange) }
        start()
    }

    val endpoint: String = "http://127.0.0.1:${server.address.port}"

    private fun handle(exchange: HttpExchange) {
        val method = exchange.requestMethod
        val path = exchange.requestURI.path
        val query = exchange.requestURI.rawQuery.orEmpty()
        val body = exchange.requestBody.use { it.readAllBytes() }
        when {
            method == "PUT" && query.contains("partNumber=") -> {
                exchange.responseHeaders.add("ETag", "\"part-etag\"")
                exchange.sendResponseHeaders(200, -1)
            }
            method == "PUT" -> {
                putObjectRequests.add(path)
                objects[path] = body
                exchange.responseHeaders.add("ETag", "\"obj-etag\"")
                exchange.sendResponseHeaders(200, -1)
            }
            method == "POST" && query.contains("uploads") -> {
                val xml = """<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>${path.removePrefix("/bucket/")}</Key><UploadId>u1</UploadId></InitiateMultipartUploadResult>""".toByteArray()
                exchange.sendResponseHeaders(200, xml.size.toLong())
                exchange.responseBody.use { it.write(xml) }
            }
            method == "POST" && query.contains("uploadId=") -> {
                completeMultipartRequests.add(path)
                val xml = """<CompleteMultipartUploadResult><ETag>"mp-etag"</ETag></CompleteMultipartUploadResult>""".toByteArray()
                exchange.sendResponseHeaders(200, xml.size.toLong())
                exchange.responseBody.use { it.write(xml) }
            }
            method == "DELETE" && query.contains("uploadId=") -> {
                abortMultipartRequests.add(path)
                exchange.sendResponseHeaders(204, -1)
            }
            method == "DELETE" || (method == "POST" && query.contains("delete")) -> {
                deleteObjectRequests.add("$method $path?$query")
                val xml = """<DeleteResult></DeleteResult>""".toByteArray()
                exchange.sendResponseHeaders(200, xml.size.toLong())
                exchange.responseBody.use { it.write(xml) }
            }
            else -> exchange.sendResponseHeaders(200, -1)
        }
        exchange.close()
    }

    override fun close() {
        server.stop(0)
    }
}
