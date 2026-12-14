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
import dev.brikk.ducklake.catalog.DucklakeCatalogCorruptionException
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeCommitOutcomeUnknownException
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeEncryptedCatalogUnsupportedException
import dev.brikk.ducklake.catalog.DucklakeEntityAlreadyExistsException
import dev.brikk.ducklake.catalog.DucklakeEntityNotFoundException
import dev.brikk.ducklake.catalog.DucklakeException
import dev.brikk.ducklake.catalog.DucklakeExpiryCleanupIncompleteException
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import dev.brikk.ducklake.catalog.DucklakeInlinedDataInfo
import dev.brikk.ducklake.catalog.DucklakeInlinedDataTableRegistration
import dev.brikk.ducklake.catalog.DucklakeInvalidOperationException
import dev.brikk.ducklake.catalog.DucklakePostCommitException
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeSchemaNotEmptyException
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.DucklakeUnsupportedCatalogVersionException
import dev.brikk.ducklake.catalog.LogicalConflictException
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.memory.context.AggregatedMemoryContext
import io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.NodeVersion
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.ALREADY_EXISTS
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.SCHEMA_NOT_EMPTY
import io.trino.spi.StandardErrorCode.SCHEMA_NOT_FOUND
import io.trino.spi.StandardErrorCode.TABLE_NOT_FOUND
import io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.security.ConnectorIdentity
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.apache.parquet.format.CompressionCodec
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.io.IOException
import java.lang.reflect.Proxy
import java.sql.SQLException
import java.util.Optional
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

class TestDucklakeProcedureResourceAndErrorHandling {
    private val schema = DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "main", "main/", true)
    private val table = DucklakeTable(10L, UUID.randomUUID(), 1L, null, 1L, "t", "t/", true)
    private val idColumn = DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int64", true, null, null)

    @Test
    fun addFilesClosesAggregatedMemoryContextOnSuccessAndAllFailurePaths() {
        val fs = FailureTrackingFileSystem()
        val validPath = "memory:///warehouse/main/t/valid.parquet"
        val mismatchPath = "memory:///warehouse/main/t/mismatch.parquet"
        writeSingleColumnParquet(fs, validPath, "id", 42L)
        writeSingleColumnParquet(fs, mismatchPath, "other", 99L)

        val opened = AtomicInteger(0)
        val closed = AtomicInteger(0)
        val procedure = createAddFilesProcedure(fs).apply {
            newMemoryContext = { trackingMemoryContext(opened, closed) }
        }

        // 1. Success path closes AggregatedMemoryContext.
        procedure.addFiles(SESSION, AllowAllAccessControl(), "main", "t", listOf(validPath), false, false, false, "parquet")
        assertThat(opened.get()).isEqualTo(1)
        assertThat(closed.get()).isEqualTo(1)

        // 2. Schema-mapping TrinoException closes AggregatedMemoryContext.
        assertThatThrownBy {
            procedure.addFiles(SESSION, AllowAllAccessControl(), "main", "t", listOf(mismatchPath), false, false, false, "parquet")
        }.isInstanceOfSatisfying(TrinoException::class.java) {
            assertThat(it.errorCode).isEqualTo(INVALID_PROCEDURE_ARGUMENT.toErrorCode())
        }
        assertThat(opened.get()).isEqualTo(2)
        assertThat(closed.get()).isEqualTo(2)

        // 3. Footer read IOException closes AggregatedMemoryContext.
        fs.readFailure = IOException("storage read failed")
        assertThatThrownBy {
            procedure.addFiles(SESSION, AllowAllAccessControl(), "main", "t", listOf(validPath), false, false, false, "parquet")
        }.isInstanceOfSatisfying(TrinoException::class.java) {
            assertThat(it.errorCode).isEqualTo(INVALID_PROCEDURE_ARGUMENT.toErrorCode())
            assertThat(it.cause).isInstanceOf(IOException::class.java)
        }
        assertThat(opened.get()).isEqualTo(3)
        assertThat(closed.get()).isEqualTo(3)

        // 4. Input close RuntimeException still closes AggregatedMemoryContext.
        fs.readFailure = null
        val closeBoom = IllegalStateException("input close boom")
        fs.inputCloseFailure = closeBoom
        assertThatThrownBy {
            procedure.addFiles(SESSION, AllowAllAccessControl(), "main", "t", listOf(validPath), false, false, false, "parquet")
        }.isSameAs(closeBoom)
        assertThat(opened.get()).isEqualTo(4)
        assertThat(closed.get()).isEqualTo(4)
    }

    @Test
    fun flushInlinedDataWriterConstructorFailureAbortsOrClosesWithoutMaskingPrimaryError() {
        for (closeFailure in listOf<Throwable?>(null, IllegalStateException("close failed"), java.nio.file.FileAlreadyExistsException("existing"))) {
            val fs = FailureTrackingFileSystem().apply { outputCloseFailure = closeFailure }
            val ctorFailure = IllegalStateException("parquet writer constructor failed")
            val catalog = flushCatalog(listOf(DucklakeInlinedChangeRow(0L, 1L, null, listOf(7L))))
            val config = DucklakeConfig().setDataPath("memory:///warehouse")
            val procedure = DucklakeFlushInlinedDataProcedure(
                    catalog,
                    fixedFsFactory(fs),
                    DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                    DucklakePathResolver(catalog, config),
                    ParquetReaderConfig(),
                    FileFormatDataSourceStats(),
                    NodeVersion.UNKNOWN,
                    config).apply {
                parquetWriterFactory = { _, _, _ -> throw ctorFailure }
            }

            assertThatThrownBy { procedure.flushInlinedData(SESSION, AllowAllAccessControl(), "main", "t") }
                    .isSameAs(ctorFailure)
            assertThat(fs.openedOutputs).hasSize(1)
            assertThat(fs.deleted).isEmpty()
            if (DucklakeTrinoApi.supportsOutputStreamAbort) {
                assertThat(fs.abortedOutputs).containsAll(fs.openedOutputs)
                assertThat(fs.closedOutputs).isEmpty()
                assertThat(fs.newInputFile(fs.openedOutputs.single()).exists()).isFalse()
            }
            else {
                assertThat(fs.closedOutputs).containsAll(fs.openedOutputs)
            }
        }
    }

    @Test
    fun flushDeleteFileWriterConstructorFailureAbortsOrClosesWithoutMaskingPrimaryError() {
        for (closeFailure in listOf<Throwable?>(null, IllegalStateException("close failed"), java.nio.file.FileAlreadyExistsException("existing"))) {
            val fs = FailureTrackingFileSystem().apply { outputCloseFailure = closeFailure }
            val ctorFailure = IllegalStateException("delete writer constructor failed")
            val writer = DucklakeFlushDeleteFileWriter(
                    fs,
                    ParquetWriterOptions.builder().build(),
                    "test") { _, _, _ -> throw ctorFailure }

            assertThatThrownBy {
                writer.write(
                        "memory:///warehouse/main/t",
                        "memory:///warehouse/main/t/data.parquet",
                        100L,
                        listOf(DucklakeFlushDeleteFileWriter.DeletedPosition(0L, 2L)))
            }.isSameAs(ctorFailure)
            assertThat(fs.openedOutputs).hasSize(1)
            assertThat(fs.deleted).isEmpty()
            if (DucklakeTrinoApi.supportsOutputStreamAbort) {
                assertThat(fs.abortedOutputs).containsAll(fs.openedOutputs)
                assertThat(fs.closedOutputs).isEmpty()
                assertThat(fs.newInputFile(fs.openedOutputs.single()).exists()).isFalse()
            }
            else {
                assertThat(fs.closedOutputs).containsAll(fs.openedOutputs)
            }
        }
    }

    @Test
    fun rewriteDataFilesWriterConstructorFailureAbortsOrClosesWithoutMaskingPrimaryError() {
        for (closeFailure in listOf<Throwable?>(null, IllegalStateException("close failed"), java.nio.file.FileAlreadyExistsException("existing"))) {
            val fs = FailureTrackingFileSystem()
            val file1 = "memory:///warehouse/main/t/part-1.parquet"
            val file2 = "memory:///warehouse/main/t/part-2.parquet"
            val size1 = writeSingleColumnParquet(fs, file1, "id", 1L)
            val size2 = writeSingleColumnParquet(fs, file2, "id", 2L)
            fs.openedOutputs.clear()
            fs.closedOutputs.clear()
            fs.abortedOutputs.clear()
            fs.deleted.clear()
            fs.outputCloseFailure = closeFailure

            val ctorFailure = IllegalStateException("rewrite writer constructor failed")
            val catalog = rewriteCatalog(
                    listOf(
                            dataFile(101L, "part-1.parquet", size1, 0L),
                            dataFile(102L, "part-2.parquet", size2, 1L)))
            val config = DucklakeConfig().setDataPath("memory:///warehouse")
            val fsFactory = fixedFsFactory(fs)
            val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
            val pathResolver = DucklakePathResolver(catalog, config)
            val splitManager = DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
            val pageSourceProviderFactory = DucklakePageSourceProviderFactory(
                    fsFactory, FileFormatDataSourceStats(), ParquetReaderConfig(), catalog, config, typeConverter)
            val procedure = DucklakeRewriteDataFilesProcedure(
                    catalog, fsFactory, typeConverter, pathResolver, splitManager, pageSourceProviderFactory, NodeVersion.UNKNOWN)
                .apply {
                    parquetWriterFactory = { _, _, _ -> throw ctorFailure }
                }

            assertThatThrownBy {
                procedure.rewriteDataFiles(SESSION, AllowAllAccessControl(), "main", "t", "100MB", "512MB", false, 0L)
            }.isSameAs(ctorFailure)
            assertThat(fs.openedOutputs).hasSize(1)
            assertThat(fs.deleted).isEmpty()
            if (DucklakeTrinoApi.supportsOutputStreamAbort) {
                assertThat(fs.abortedOutputs).containsAll(fs.openedOutputs)
                assertThat(fs.closedOutputs).isEmpty()
                assertThat(fs.newInputFile(fs.openedOutputs.single()).exists()).isFalse()
            }
            else {
                assertThat(fs.closedOutputs).containsAll(fs.openedOutputs)
            }
        }
    }

    @Test
    fun rewriteDataFilesActiveAbortPreservesPrimaryErrorAndAbortsStreamBeforeParquetClose() {
        val fs = FailureTrackingFileSystem()
        val file1 = "memory:///warehouse/main/t/part-1.parquet"
        val file2 = "memory:///warehouse/main/t/part-2.parquet"
        val size1 = writeSingleColumnParquet(fs, file1, "id", 1L)
        val size2 = writeSingleColumnParquet(fs, file2, "id", 2L)
        fs.openedOutputs.clear()
        fs.closedOutputs.clear()
        fs.abortedOutputs.clear()
        fs.deleted.clear()

        val originalFailure = TrinoException(GENERIC_INTERNAL_ERROR, "second split read failed")
        val catalog = rewriteCatalog(
                listOf(
                        dataFile(101L, "part-1.parquet", size1, 0L),
                        dataFile(102L, "part-2.parquet", size2, 1L)))
        val config = DucklakeConfig().setDataPath("memory:///warehouse")
        val fsFactory = fixedFsFactory(fs)
        val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
        val pathResolver = DucklakePathResolver(catalog, config)
        val splitManager = DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
        val pageSourceProviderFactory = DucklakePageSourceProviderFactory(
                fsFactory, FileFormatDataSourceStats(), ParquetReaderConfig(), catalog, config, typeConverter)
        val procedure = DucklakeRewriteDataFilesProcedure(
                catalog, fsFactory, typeConverter, pathResolver, splitManager, pageSourceProviderFactory, NodeVersion.UNKNOWN)
        val defaultFactory = procedure.parquetWriterFactory
        procedure.parquetWriterFactory = { outputStream, messageType, primitiveTypes ->
            defaultFactory(outputStream, messageType, primitiveTypes).also {
                // Trigger failure on the next split read after the active writer has opened and written.
                fs.readFailure = originalFailure
                fs.outputCloseFailure = IllegalStateException("unchecked output abort/close failure")
            }
        }

        assertThatThrownBy {
            procedure.rewriteDataFiles(SESSION, AllowAllAccessControl(), "main", "t", "100MB", "512MB", false, 0L)
        }.isSameAs(originalFailure)
        assertThat(fs.openedOutputs).hasSize(1)
        assertThat(fs.deleted).isEmpty()
        if (DucklakeTrinoApi.supportsOutputStreamAbort) {
            assertThat(fs.abortedOutputs).containsAll(fs.openedOutputs)
            assertThat(fs.closedOutputs).isEmpty()
        }
        else {
            assertThat(fs.closedOutputs).containsAll(fs.openedOutputs)
        }
    }

    @Test
    fun procedureSupportTranslatesAllDucklakeExceptions() {
        val sqlCause = SQLException("catalog failed", "08006")
        val cases = listOf(
                LogicalConflictException("stale") to TRANSACTION_CONFLICT,
                DucklakeSchemaNotEmptyException("s", listOf("t")) to SCHEMA_NOT_EMPTY,
                DucklakeEntityNotFoundException("schema", "s") to SCHEMA_NOT_FOUND,
                DucklakeEntityNotFoundException("table", "s.t") to TABLE_NOT_FOUND,
                DucklakeEntityAlreadyExistsException("table", "s.t") to ALREADY_EXISTS,
                DucklakeInvalidOperationException("invalid") to INVALID_ARGUMENTS,
                DucklakeEncryptedCatalogUnsupportedException("jdbc:test") to NOT_SUPPORTED,
                DucklakeUnsupportedCatalogVersionException("jdbc:test", "0.3") to NOT_SUPPORTED,
                DucklakeCatalogCorruptionException("corrupt") to GENERIC_INTERNAL_ERROR,
                DucklakeCommitOutcomeUnknownException("OP", 9L, sqlCause) to GENERIC_INTERNAL_ERROR,
                DucklakePostCommitException("OP", sqlCause) to GENERIC_INTERNAL_ERROR,
                DucklakeExpiryCleanupIncompleteException(4, 2, sqlCause) to GENERIC_INTERNAL_ERROR,
                DucklakeException("generic catalog failure") to GENERIC_INTERNAL_ERROR)

        for ((catalogFailure, expectedCode) in cases) {
            assertTranslated(catalogFailure, expectedCode)
        }

        // Schema/table resolution translates catalog DucklakeException too.
        val failingLookupCatalog = proxyCatalog { method, _ ->
            when (method) {
                "getSchema" -> throw DucklakeCatalogCorruptionException("corrupt schema metadata")
                else -> error("Unexpected catalog call: $method")
            }
        }
        assertThatThrownBy {
            DucklakeProcedureSupport.resolveSchema(failingLookupCatalog, "main", 1L)
        }.isInstanceOfSatisfying(TrinoException::class.java) { mapped ->
            assertThat(mapped.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
            assertThat(mapped.cause).isInstanceOf(DucklakeCatalogCorruptionException::class.java)
        }
    }

    @Test
    fun procedureSupportPreservesCleanupIncompleteSemanticsAndTrinoException() {
        val sqlCause = SQLException("catalog failed", "08006")
        val cleanupIncomplete = DucklakeExpiryCleanupIncompleteException(4, 2, sqlCause)
        val expireCatalog = proxyCatalog { method, _ ->
            when (method) {
                "isEncrypted" -> false
                "listExpirableSnapshots" -> listOf(1L, 2L)
                "expireSnapshots" -> throw cleanupIncomplete
                else -> error("Unexpected catalog call: $method")
            }
        }
        val expireProcedure = DucklakeExpireSnapshotsProcedure(
                expireCatalog,
                DucklakeConfig().setMaintenanceAdminUsers("user"))
        val allowAll = AllowAllAccessControl()
        for (invoke in listOf<() -> Unit>(
                { expireProcedure.expireSnapshots(SESSION, allowAll, null, listOf(1L, 2L), false) },
                { expireProcedure.get().methodHandle.invoke(null, listOf(1L, 2L), false, SESSION, allowAll) })) {
            assertThatThrownBy { invoke() }.isInstanceOfSatisfying(TrinoException::class.java) { mapped ->
                assertThat(mapped.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                assertThat(mapped.errorCode).isNotEqualTo(TRANSACTION_CONFLICT.toErrorCode())
                assertThat(mapped.message).contains("expiry is committed", "cleanUpExpiredObjects")
                assertThat(mapped.cause).isSameAs(cleanupIncomplete)
                val cause = mapped.cause as DucklakeExpiryCleanupIncompleteException
                assertThat(cause.expiredSnapshotCount).isEqualTo(4)
                assertThat(cause.scheduledFileCount).isEqualTo(2)
                assertThat(cause.cause).isSameAs(sqlCause)
            }
        }

        // TrinoException passes through unchanged (exact same instance) in both helper and MethodHandle.
        val trinoFailure = TrinoException(INVALID_PROCEDURE_ARGUMENT, "caller error")
        assertTrinoPreserved(trinoFailure)
    }

    private fun assertTranslated(catalogFailure: DucklakeException, expectedCode: io.trino.spi.StandardErrorCode) {
        assertThatThrownBy {
            DucklakeProcedureSupport.translatingCatalogExceptions<Unit> { throw catalogFailure }
        }.isInstanceOfSatisfying(TrinoException::class.java) { mapped ->
            assertThat(mapped.errorCode).isEqualTo(expectedCode.toErrorCode())
            assertThat(mapped.message).isEqualTo(catalogFailure.message)
            assertThat(mapped.cause).isSameAs(catalogFailure)
        }

        val procTarget = ThrowingProcedureTarget { throw catalogFailure }
        val procedure = DucklakeProcedureSupport.systemProcedure("test_op", emptyList(), procTarget, "run")
        assertThatThrownBy { procedure.methodHandle.invoke(SESSION) }
            .isInstanceOfSatisfying(TrinoException::class.java) { mapped ->
                assertThat(mapped.errorCode).isEqualTo(expectedCode.toErrorCode())
                assertThat(mapped.message).isEqualTo(catalogFailure.message)
                assertThat(mapped.cause).isSameAs(catalogFailure)
            }
    }

    private fun assertTrinoPreserved(trinoFailure: TrinoException) {
        assertThatThrownBy {
            DucklakeProcedureSupport.translatingCatalogExceptions<Unit> { throw trinoFailure }
        }.isSameAs(trinoFailure)
        val trinoTarget = ThrowingProcedureTarget { throw trinoFailure }
        val trinoProcedure = DucklakeProcedureSupport.systemProcedure("test_trino", emptyList(), trinoTarget, "run")
        assertThatThrownBy { trinoProcedure.methodHandle.invoke(SESSION) }.isSameAs(trinoFailure)
    }

    class ThrowingProcedureTarget(private val action: () -> Unit) {
        @Suppress("unused")
        fun run(@Suppress("UNUSED_PARAMETER") session: ConnectorSession) {
            action()
        }
    }

    private fun createAddFilesProcedure(fs: TrinoFileSystem): DucklakeAddFilesProcedure {
        val catalog = proxyCatalog { method, _ ->
            when (method) {
                "isEncrypted" -> false
                "getCurrentSnapshotId" -> 1L
                "getSchema" -> schema
                "getTable" -> table
                "getAllColumnsWithParentage" -> listOf(idColumn)
                "getTableColumns" -> listOf(idColumn)
                "getPartitionSpecs" -> emptyList<Any>()
                "commitAddFiles" -> Unit
                else -> error("Unexpected catalog call: $method")
            }
        }
        val config = DucklakeConfig().setDataPath("memory:///warehouse")
        return DucklakeAddFilesProcedure(
                catalog,
                fixedFsFactory(fs),
                DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                DucklakePathResolver(catalog, config),
                FileFormatDataSourceStats(),
                ParquetReaderConfig(),
                DucklakeStorageRootRegistry())
    }

    private fun flushCatalog(changes: List<DucklakeInlinedChangeRow>): DucklakeCatalog =
        proxyCatalog { method, _ ->
            when (method) {
                "isEncrypted" -> false
                "getCurrentSnapshotId" -> 2L
                "getSchema" -> schema
                "getTable" -> table
                "getInlinedDataInfos" -> listOf(DucklakeInlinedDataInfo(10L, "ducklake_inlined_data_10_1", 1L, true))
                "listInlinedDataTableRegistrationsPage" -> listOf(
                        DucklakeInlinedDataTableRegistration(10L, "ducklake_inlined_data_10_1", 1L))
                "countInlinedRows" -> changes.size.toLong()
                "resolveSchemaVersionSnapshot" -> 1L
                "getTableColumns" -> listOf(idColumn)
                "getAllColumnsWithParentage" -> listOf(idColumn)
                "getInlinedChangesBetweenDecoded" -> changes
                "getInlinedFileDeletesBetween" -> emptyList<Any>()
                "getPartitionSpecs" -> emptyList<Any>()
                "getDataPath" -> "memory:///warehouse"
                else -> error("Unexpected catalog call: $method")
            }
        }

    private fun rewriteCatalog(files: List<DucklakeDataFile>): DucklakeCatalog =
        proxyCatalog { method, args ->
            when (method) {
                "readSession" -> (args!![0] as java.util.function.Supplier<*>).get()
                "isEncrypted" -> false
                "getCurrentSnapshotId" -> 2L
                "getSnapshot" -> dev.brikk.ducklake.catalog.DucklakeSnapshot(args!![0] as Long, java.time.Instant.EPOCH, 1L, 10L, 10L)
                "getSchema" -> schema
                "getSchemaById" -> schema
                "getTable" -> table
                "getTableById" -> table
                "getDataFiles" -> files
                "getTableColumns" -> listOf(idColumn)
                "getAllColumnsWithParentage" -> listOf(idColumn)
                "getPartitionSpecs" -> emptyList<Any>()
                "getInlinedDataInfos" -> emptyList<Any>()
                "getInlinedFileDeletesBetween" -> emptyList<Any>()
                "hasInlinedDeletes" -> false
                "hasPartialDeleteFilesRequiringSnapshotFilter" -> false
                "getDataPath" -> "memory:///warehouse"
                "getSpecVersion" -> "1.0"
                else -> error("Unexpected catalog call: $method")
            }
        }

    private fun dataFile(id: Long, relativePath: String, sizeBytes: Long, rowIdStart: Long): DucklakeDataFile =
        DucklakeDataFile(
                id,
                10L,
                1L,
                null,
                id,
                relativePath,
                true,
                "parquet",
                1L,
                sizeBytes,
                0L,
                rowIdStart,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null)

    private fun writeSingleColumnParquet(fs: TrinoFileSystem, path: String, columnName: String, value: Long): Long {
        val location = Location.of(path)
        val converter = ParquetSchemaConverter(listOf(BIGINT), listOf(columnName), false, false)
        ParquetWriter(
                fs.newOutputFile(location).create(),
                converter.messageType,
                converter.primitiveTypes,
                ParquetWriterOptions.builder().build(),
                CompressionCodec.UNCOMPRESSED,
                "test",
                Optional.empty(),
                Optional.empty()).use { writer ->
            writer.write(Page(writeNativeValue(BIGINT, value)))
        }
        return fs.newInputFile(location).length()
    }

    private fun fixedFsFactory(fs: TrinoFileSystem): DucklakeFileSystemFactory =
        object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem = fs
        }

    private fun trackingMemoryContext(opened: AtomicInteger, closed: AtomicInteger): AggregatedMemoryContext {
        opened.incrementAndGet()
        val delegate = newSimpleAggregatedMemoryContext()
        return object : AggregatedMemoryContext by delegate {
            override fun close() {
                closed.incrementAndGet()
                delegate.close()
            }
        }
    }

    private fun proxyCatalog(handler: (String, Array<out Any?>?) -> Any?): DucklakeCatalog =
        Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java, DucklakeInlineRegistrationSource::class.java)) { _, method, args ->
            if (method.name == "readSession") {
                return@newProxyInstance (args!![0] as java.util.function.Supplier<*>).get()
            }
            handler(method.name, args)
        } as DucklakeCatalog
}
