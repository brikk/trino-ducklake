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
import dev.brikk.ducklake.catalog.DucklakeChangeFeedDeletion
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.catalog.DucklakeEncryptedCatalogUnsupportedException
import dev.brikk.ducklake.catalog.DucklakeFileKind
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import dev.brikk.ducklake.catalog.DucklakeInlinedDataInfo
import dev.brikk.ducklake.catalog.DucklakeInlinedDataTableRegistration
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakeRetainedFileReference
import dev.brikk.ducklake.catalog.DucklakeScheduledFileEntry
import dev.brikk.ducklake.catalog.DucklakeScheduledFileReference
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.DucklakeTableFilePathRef
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.ExpireSnapshotsResult
import dev.brikk.ducklake.catalog.FlushedInlinedFile
import io.airlift.json.JsonCodec
import io.airlift.slice.Slices.utf8Slice
import io.airlift.units.Duration
import io.trino.filesystem.FileEntry
import io.trino.filesystem.FileIterator
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.NodeVersion
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ColumnSchema
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorSecurityContext
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.DynamicFilter
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.function.table.Argument
import io.trino.spi.function.table.ScalarArgument
import io.trino.spi.security.AccessDeniedException
import io.trino.spi.security.ConnectorIdentity
import io.trino.spi.security.ViewExpression
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.apache.parquet.format.CompressionCodec
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.Optional
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.function.Supplier

/**
 * Focused SPI/unit regressions for RV-X09 (procedures) and RV-14e (change-feed functions):
 * - All six procedures and all three CDC table functions apply the exact same encrypted-catalog
 *   refusal as normal table reads (`NOT_SUPPORTED` + read-side message) before any catalog data
 *   read, catalog write, or filesystem call.
 * - Defense-in-depth at change-feed split and page-source dispatch refuses encrypted catalogs
 *   while keeping metadata tables (`$snapshots`) accessible.
 * - Normal plaintext controls verify every procedure and CDC function still executes cleanly.
 */
class TestDucklakeEncryptedCatalogAdmissionUnit {
    private val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
    private val writeCodec = JsonCodec.jsonCodec(DucklakeWriteFragment::class.java)
    private val deleteCodec = JsonCodec.jsonCodec(DucklakeDeleteFragment::class.java)
    private val session = testingDucklakeSession()

    @Test
    fun allSixProceduresRefuseEncryptedCatalogBeforeDataReadsCatalogWritesOrFilesystemCalls() {
        val harness = EncryptedAdmissionHarness(encrypted = true)
        val expectedReadError = captureTableReadEncryptedError(harness)
        harness.resetObservations()

        val resolver = DucklakeSnapshotResolver(harness.catalog, harness.config)
        val rewriteProc = harness.rewriteProcedure()
        val flushProc = harness.flushProcedure()
        val addFilesProc = harness.addFilesProcedure()
        val expireProc = harness.expireProcedure()
        val cleanupProc = harness.cleanupProcedure()
        val orphanProc = harness.orphanProcedure()

        val allowAll = allowAllAccessControl()
        val cases: List<Pair<String, () -> Unit>> = listOf(
                "rewrite_data_files (direct, non-partial)" to {
                    rewriteProc.rewriteDataFiles(session, allowAll, "main", "t", "100MB", "512MB", false, 0L)
                },
                "rewrite_data_files (direct, partial)" to {
                    rewriteProc.rewriteDataFiles(session, allowAll, "main", "t", "100MB", "512MB", true, 0L)
                },
                "rewrite_data_files (guarded handle)" to {
                    DucklakeProcedureSupport.guardWritable(rewriteProc.get(), resolver).methodHandle
                            .invoke("main", "t", "100MB", "512MB", false, 0L, session, allowAll)
                },
                "flush_inlined_data (table scope)" to {
                    flushProc.flushInlinedData(session, allowAll, "main", "t")
                },
                "flush_inlined_data (schema scope)" to {
                    flushProc.flushInlinedData(session, allowAll, "main", null)
                },
                "flush_inlined_data (catalog scope)" to {
                    flushProc.flushInlinedData(session, allowAll, null, null)
                },
                "flush_inlined_data (guarded handle)" to {
                    DucklakeProcedureSupport.guardWritable(flushProc.get(), resolver).methodHandle
                            .invoke("main", "t", session, allowAll)
                },
                "add_files (direct)" to {
                    addFilesProc.addFiles(session, allowAll, "main", "t", listOf("memory:///main/t/import.parquet"),
                            false, false, false, "parquet")
                },
                "add_files (guarded handle)" to {
                    DucklakeProcedureSupport.guardWritable(addFilesProc.get(), resolver).methodHandle
                            .invoke("main", "t", listOf("memory:///main/t/import.parquet"),
                                    false, false, false, "parquet", session, allowAll)
                },
                "expire_snapshots (retention)" to {
                    expireProc.expireSnapshots(session, allowAll, "7d", null, false)
                },
                "expire_snapshots (explicit ids, dry_run)" to {
                    expireProc.expireSnapshots(session, allowAll, "7d", listOf(1L), true)
                },
                "expire_snapshots (empty explicit ids)" to {
                    expireProc.expireSnapshots(session, allowAll, "7d", emptyList(), false)
                },
                "expire_snapshots (guarded handle)" to {
                    DucklakeProcedureSupport.guardWritable(expireProc.get(), resolver).methodHandle
                            .invoke("7d", listOf(1L), false, session, allowAll)
                },
                "cleanup_old_files (live)" to {
                    cleanupProc.cleanupOldFiles(session, allowAll, "7d", false)
                },
                "cleanup_old_files (dry_run)" to {
                    cleanupProc.cleanupOldFiles(session, allowAll, "7d", true)
                },
                "cleanup_old_files (guarded handle)" to {
                    DucklakeProcedureSupport.guardWritable(cleanupProc.get(), resolver).methodHandle
                            .invoke("7d", false, session, allowAll)
                },
                "remove_orphan_files (table scope, live)" to {
                    orphanProc.removeOrphanFiles(session, allowAll, "main", "t", "7d", false)
                },
                "remove_orphan_files (schema scope, dry_run)" to {
                    orphanProc.removeOrphanFiles(session, allowAll, "main", null, "7d", true)
                },
                "remove_orphan_files (catalog scope, live)" to {
                    orphanProc.removeOrphanFiles(session, allowAll, null, null, "7d", false)
                },
                "remove_orphan_files (guarded handle)" to {
                    DucklakeProcedureSupport.guardWritable(orphanProc.get(), resolver).methodHandle
                            .invoke("main", "t", "7d", false, session, allowAll)
                })

        for ((label, action) in cases) {
            harness.resetObservations()
            assertMatchesEncryptedRefusal(label, expectedReadError, action)
            assertThat(harness.isEncryptedCalls).`as`("$label must check catalog.isEncrypted()").isEqualTo(1)
            assertThat(harness.readCallsOutsideSession).`as`("$label must check isEncrypted inside readSession").isEmpty()
            assertThat(harness.nonGuardCatalogCalls).`as`("$label must make zero catalog data reads/writes").isEmpty()
            assertThat(harness.filesystemCreateCalls).`as`("$label must make zero filesystem calls").isZero()
        }
    }

    @Test
    fun changeFeedFunctionsAndDispatchRefuseEncryptedCatalogBeforeDataReadsOrFilesystemCalls() {
        val harness = EncryptedAdmissionHarness(encrypted = true)
        val expectedReadError = captureTableReadEncryptedError(harness)
        harness.resetObservations()

        val transactions = harness.transactionManager()
        val tx = DucklakeTransactionHandle()
        transactions.begin(tx)
        val allowAll = allowAllAccessControl()
        val functions = listOf(
                "table_insertions" to TableInsertionsTableFunction(harness.catalog, typeConverter, transactions),
                "table_deletions" to TableDeletionsTableFunction(harness.catalog, typeConverter, transactions),
                "table_changes" to TableChangesTableFunction(harness.catalog, typeConverter, transactions))

        for ((name, fn) in functions) {
            harness.resetObservations()
            assertMatchesEncryptedRefusal("$name.analyze", expectedReadError) {
                fn.analyze(session, tx, changeFeedArgs(), allowAll)
            }
            assertThat(harness.isEncryptedCalls).`as`("$name.analyze must check catalog.isEncrypted()").isEqualTo(1)
            assertThat(harness.readCallsOutsideSession).`as`("$name.analyze must stay inside readSession").isEmpty()
            assertThat(harness.nonGuardCatalogCalls).`as`("$name.analyze must make zero catalog data/history reads").isEmpty()
            assertThat(harness.filesystemCreateCalls).`as`("$name.analyze must make zero filesystem calls").isZero()
        }

        // Defense-in-depth: special-split dispatch and worker change-feed page source refuse encrypted catalogs too.
        val splitManager = harness.splitManager()
        val pageSourceProvider = harness.pageSourceProviderFactory().createPageSourceProvider()
        val dataColumns = listOf(DucklakeColumnHandle(1L, "id", BIGINT, false))
        for (feedType in ChangeFeedType.entries) {
            val handle = ChangeFeedTableHandle(feedType, "main", "t", 1L, 1L, 5L, dataColumns)
            harness.resetObservations()
            assertMatchesEncryptedRefusal("getSplits(${feedType.functionName})", expectedReadError) {
                splitManager.getSplits(tx, session, handle, mutableSetOf(), Constraint.alwaysTrue())
            }
            assertThat(harness.isEncryptedCalls).isEqualTo(1)
            assertThat(harness.readCallsOutsideSession).isEmpty()
            assertThat(harness.nonGuardCatalogCalls).isEmpty()
            assertThat(harness.filesystemCreateCalls).isZero()

            harness.resetObservations()
            assertMatchesEncryptedRefusal("createPageSource(${feedType.functionName})", expectedReadError) {
                pageSourceProvider.createPageSource(
                        tx,
                        session,
                        ChangeFeedSplit(1L),
                        handle,
                        Optional.empty(),
                        ChangeFeedColumns.outputColumns(feedType, dataColumns),
                        DynamicFilter.EMPTY)
            }
            assertThat(harness.isEncryptedCalls).isEqualTo(1)
            assertThat(harness.readCallsOutsideSession).isEmpty()
            assertThat(harness.nonGuardCatalogCalls).isEmpty()
            assertThat(harness.filesystemCreateCalls).isZero()
        }

        // Metadata tables remain accessible on encrypted catalogs for diagnosis.
        harness.resetObservations()
        val metadata = transactions.getMetadata(tx)
        val metaHandle = metadata.getTableHandle(
                session, SchemaTableName("main", "t\$snapshots"), Optional.empty(), Optional.empty())
        assertThat(metaHandle).isInstanceOf(DucklakeMetadataTableHandle::class.java)
        val metaSplits = splitManager.getSplits(tx, session, metaHandle!!, mutableSetOf(), Constraint.alwaysTrue())
        assertThat(metaSplits).isNotNull()

        transactions.commit(tx)
    }

    @Test
    fun encryptedCatalogGuardTranslatesCatalogExceptionsWithoutSwallowingTypedErrors() {
        val cases = listOf(
                DucklakeEncryptedCatalogUnsupportedException("jdbc:test") to NOT_SUPPORTED,
                DucklakeCatalogCorruptionException("corrupt metadata") to GENERIC_INTERNAL_ERROR)
        for ((catalogError, expectedCode) in cases) {
            val harness = EncryptedAdmissionHarness(encrypted = false, isEncryptedFailure = catalogError)
            assertThatThrownBy {
                harness.rewriteProcedure().rewriteDataFiles(
                        session, allowAllAccessControl(), "main", "t", "100MB", "512MB", false, 0L)
            }.isInstanceOfSatisfying(TrinoException::class.java) { mapped ->
                assertThat(mapped.errorCode).isEqualTo(expectedCode.toErrorCode())
                assertThat(mapped.cause).isSameAs(catalogError)
            }
            val transactions = harness.transactionManager()
            val tx = DucklakeTransactionHandle()
            transactions.begin(tx)
            assertThatThrownBy {
                TableChangesTableFunction(harness.catalog, typeConverter, transactions)
                        .analyze(session, tx, changeFeedArgs(), allowAllAccessControl())
            }.isInstanceOfSatisfying(TrinoException::class.java) { mapped ->
                assertThat(mapped.errorCode).isEqualTo(expectedCode.toErrorCode())
                assertThat(mapped.cause).isSameAs(catalogError)
            }
            transactions.commit(tx)
        }
    }

    @Test
    fun authorizationAndEncryptedAdmissionOrderingNeverReadsEncryptedPayloadOrPolicyMetadata() {
        val harness = EncryptedAdmissionHarness(encrypted = true)
        val expectedReadError = captureTableReadEncryptedError(harness)
        val addProc = harness.addFilesProcedure()
        val rewriteProc = harness.rewriteProcedure()
        val flushProc = harness.flushProcedure()

        // 1. Unauthorized caller (no table privileges) is denied BEFORE any catalog call (even isEncrypted).
        val denyAll = object : ConnectorAccessControl {}
        val deniedCases: List<Pair<String, () -> Unit>> = listOf(
                "add_files denied" to {
                    addProc.addFiles(session, denyAll, "main", "t", listOf("memory:///main/t/import.parquet"),
                            false, false, false, "parquet")
                },
                "rewrite_data_files denied" to {
                    rewriteProc.rewriteDataFiles(session, denyAll, "main", "t", "100MB", "512MB", false, 0L)
                },
                "flush_inlined_data explicit denied" to {
                    flushProc.flushInlinedData(session, denyAll, "main", "t")
                },
                "flush_inlined_data schema denied" to {
                    flushProc.flushInlinedData(session, denyAll, "main", null)
                },
                "flush_inlined_data catalog denied" to {
                    flushProc.flushInlinedData(session, denyAll, null, null)
                })
        for ((label, action) in deniedCases) {
            harness.resetObservations()
            assertThatThrownBy(action).`as`(label).isInstanceOf(AccessDeniedException::class.java)
            assertThat(harness.isEncryptedCalls).`as`("$label must not even probe isEncrypted").isZero()
            assertThat(harness.nonGuardCatalogCalls).`as`("$label must make zero catalog calls").isEmpty()
            assertThat(harness.filesystemCreateCalls).`as`("$label must make zero filesystem calls").isZero()
        }

        // 2. Row-filtered caller is refused BEFORE any catalog call (even isEncrypted).
        val rowFiltered = object : AllowAllAccessControl() {
            override fun getRowFilters(
                    context: ConnectorSecurityContext?,
                    tableName: SchemaTableName,
            ): List<ViewExpression> = listOf(ViewExpression.builder().expression("id = 1").build())
        }
        for ((label, action) in listOf(
                "add_files row-filtered" to {
                    addProc.addFiles(session, rowFiltered, "main", "t", listOf("memory:///main/t/import.parquet"),
                            false, false, false, "parquet")
                },
                "rewrite_data_files row-filtered" to {
                    rewriteProc.rewriteDataFiles(session, rowFiltered, "main", "t", "100MB", "512MB", false, 0L)
                },
                "flush_inlined_data row-filtered" to {
                    flushProc.flushInlinedData(session, rowFiltered, "main", "t")
                })) {
            harness.resetObservations()
            assertThatThrownBy(action)
                    .`as`(label)
                    .isInstanceOfSatisfying(TrinoException::class.java) { ex ->
                        assertThat(ex.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                        assertThat(ex.message).contains("Row filtering not supported")
                    }
            assertThat(harness.isEncryptedCalls).`as`("$label must not touch catalog").isZero()
            assertThat(harness.nonGuardCatalogCalls).`as`("$label must make zero catalog calls").isEmpty()
            assertThat(harness.filesystemCreateCalls).`as`("$label must make zero filesystem calls").isZero()
        }

        // 3. Authorized caller on an encrypted catalog (even with a column-mask policy present) is refused
        //    by the encrypted-catalog gate BEFORE reading schema/table/column/registry metadata.
        val columnMasked = object : AllowAllAccessControl() {
            override fun getColumnMasks(
                    context: ConnectorSecurityContext?,
                    tableName: SchemaTableName,
                    columns: List<ColumnSchema>,
            ): Map<ColumnSchema, ViewExpression> =
                columns.associateWith { ViewExpression.builder().expression("NULL").build() }
        }
        for ((label, action) in listOf(
                "add_files encrypted before column metadata" to {
                    addProc.addFiles(session, columnMasked, "main", "t", listOf("memory:///main/t/import.parquet"),
                            false, false, false, "parquet")
                },
                "rewrite_data_files encrypted before column metadata" to {
                    rewriteProc.rewriteDataFiles(session, columnMasked, "main", "t", "100MB", "512MB", false, 0L)
                },
                "flush_inlined_data explicit encrypted before column metadata" to {
                    flushProc.flushInlinedData(session, columnMasked, "main", "t")
                },
                "flush_inlined_data bulk encrypted before schema/table listing" to {
                    flushProc.flushInlinedData(session, columnMasked, "main", null)
                })) {
            harness.resetObservations()
            assertMatchesEncryptedRefusal(label, expectedReadError, action)
            assertThat(harness.isEncryptedCalls).isEqualTo(1)
            assertThat(harness.nonGuardCatalogCalls)
                    .`as`("$label must not read catalog metadata/payload on encrypted catalog")
                    .isEmpty()
            assertThat(harness.filesystemCreateCalls).isZero()
        }
    }

    @Test
    fun plaintextControlAllowsAllSixProceduresAndAllThreeChangeFeedFunctions() {
        val harness = EncryptedAdmissionHarness(encrypted = false)
        harness.seedPlaintextFiles()
        val allowAll = allowAllAccessControl()

        // 1. rewrite_data_files
        harness.rewriteProcedure().rewriteDataFiles(session, allowAll, "main", "t", "100MB", "512MB", false, 0L)
        assertThat(harness.committedRewriteFragments).hasSize(1)
        assertThat(harness.committedRewriteFragments.single().recordCount).isEqualTo(2L)

        // 2. flush_inlined_data
        harness.flushProcedure().flushInlinedData(session, allowAll, "main", "t")
        assertThat(harness.committedFlushedFiles).hasSize(1)

        // 3. add_files
        harness.addFilesProcedure().addFiles(
                session, allowAll, "main", "t", listOf(harness.importFilePath), false, false, false, "parquet")
        assertThat(harness.committedAddFiles).hasSize(1)

        // 4. expire_snapshots
        harness.expireProcedure().expireSnapshots(session, allowAll, "7d", listOf(1L), false)
        assertThat(harness.expiredSnapshotSets).containsExactly(setOf(1L))

        // 5. cleanup_old_files
        harness.cleanupProcedure().cleanupOldFiles(session, allowAll, "0s", false)
        assertThat(harness.removedScheduledEntries).hasSize(1)
        assertThat(harness.memoryFs.newInputFile(Location.of(harness.scheduledFilePath)).exists()).isFalse()

        // 6. remove_orphan_files
        harness.orphanProcedure().removeOrphanFiles(session, allowAll, "main", "t", "0s", false)
        assertThat(harness.deletedOrphanLocations).containsExactly(Location.of(harness.orphanFilePath))

        // 7. All three CDC table functions analyze, split, and open a page source cleanly.
        val transactions = harness.transactionManager()
        val tx = DucklakeTransactionHandle()
        transactions.begin(tx)
        val splitManager = harness.splitManager()
        val pageSourceProvider = harness.pageSourceProviderFactory().createPageSourceProvider()
        val functions = listOf(
                TableInsertionsTableFunction(harness.catalog, typeConverter, transactions),
                TableDeletionsTableFunction(harness.catalog, typeConverter, transactions),
                TableChangesTableFunction(harness.catalog, typeConverter, transactions))
        for (fn in functions) {
            val analysis = fn.analyze(session, tx, changeFeedArgs(), allowAllAccessControl())
            val fnHandle = analysis.handle as ChangeFeedFunctionHandle
            val tableHandle = ChangeFeedTableHandle(
                    fnHandle.feedType,
                    fnHandle.schemaName,
                    fnHandle.tableName,
                    fnHandle.tableId,
                    fnHandle.startSnapshot,
                    fnHandle.endSnapshot,
                    fnHandle.dataColumns)
            val splitSource = splitManager.getSplits(tx, session, tableHandle, mutableSetOf(), Constraint.alwaysTrue())
            assertThat(splitSource).isNotNull()
            pageSourceProvider.createPageSource(
                    tx,
                    session,
                    ChangeFeedSplit(tableHandle.tableId),
                    tableHandle,
                    Optional.empty(),
                    ChangeFeedColumns.outputColumns(tableHandle.feedType, tableHandle.dataColumns),
                    DynamicFilter.EMPTY).use { source ->
                while (!source.isFinished) {
                    source.nextSourcePage
                }
            }
        }
        transactions.commit(tx)

        assertThat(harness.readCallsOutsideSession).isEmpty()
    }

    private fun captureTableReadEncryptedError(harness: EncryptedAdmissionHarness): TrinoException {
        val metadata = testingDucklakeMetadata(harness.catalog, typeConverter)
        var captured: TrinoException? = null
        assertThatThrownBy {
            metadata.getTableHandle(session, SchemaTableName("main", "t"), Optional.empty(), Optional.empty())
        }.isInstanceOfSatisfying(TrinoException::class.java) { error ->
            captured = error
        }
        val error = checkNotNull(captured)
        assertThat(error.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
        assertThat(error.message).isEqualTo("DuckLake catalog is encrypted; this connector cannot read encrypted data files")
        return error
    }

    private fun assertMatchesEncryptedRefusal(label: String, expected: TrinoException, action: () -> Unit) {
        assertThatThrownBy { action() }
                .`as`("$label must apply the exact same encrypted-catalog refusal as table reads")
                .isInstanceOfSatisfying(TrinoException::class.java) { actual ->
                    assertThat(actual.errorCode).isEqualTo(expected.errorCode)
                    assertThat(actual.message).isEqualTo(expected.message)
                }
    }

    private fun changeFeedArgs(): Map<String, Argument> = mapOf(
            AbstractChangeFeedTableFunction.ARG_SCHEMA_NAME to ScalarArgument(VARCHAR, utf8Slice("main")),
            AbstractChangeFeedTableFunction.ARG_TABLE_NAME to ScalarArgument(VARCHAR, utf8Slice("t")),
            AbstractChangeFeedTableFunction.ARG_START_SNAPSHOT to ScalarArgument(BIGINT, 1L),
            AbstractChangeFeedTableFunction.ARG_END_SNAPSHOT to ScalarArgument(BIGINT, 5L),
            AbstractChangeFeedTableFunction.ARG_START_TIMESTAMP to ScalarArgument(TIMESTAMP_TZ_MILLIS, null),
            AbstractChangeFeedTableFunction.ARG_END_TIMESTAMP to ScalarArgument(TIMESTAMP_TZ_MILLIS, null))

    private fun allowAllAccessControl(): ConnectorAccessControl = AllowAllAccessControl()

    private inner class EncryptedAdmissionHarness(
            private val encrypted: Boolean,
            private val isEncryptedFailure: Throwable? = null) {
        val config: DucklakeConfig = DucklakeConfig()
                .setDataPath("memory:///")
                .setMaintenanceMinRetention(Duration(0.0, TimeUnit.SECONDS))
                .setMaintenanceAdminUsers("user")
                .setRemoveOrphanFilesMinRetention(Duration(0.0, TimeUnit.SECONDS))
                .setRemoveOrphanFilesStorageRootOwnership("dedicated")
        val memoryFs = MemoryFileSystem()
        val file1Path = "memory:///main/t/f1.parquet"
        val file2Path = "memory:///main/t/f2.parquet"
        val importFilePath = "memory:///main/t/import.parquet"
        val scheduledFilePath = "memory:///main/t/ducklake-scheduled.parquet"
        val orphanFilePath = "memory:///main/t/ducklake-orphan.parquet"

        private var sessionDepth = 0
        var isEncryptedCalls = 0
            private set
        var filesystemCreateCalls = 0
            private set
        val nonGuardCatalogCalls = mutableListOf<String>()
        val readCallsOutsideSession = mutableListOf<String>()
        val committedRewriteFragments = mutableListOf<DucklakeWriteFragment>()
        val committedFlushedFiles = mutableListOf<FlushedInlinedFile>()
        val committedAddFiles = mutableListOf<DucklakeWriteFragment>()
        val expiredSnapshotSets = mutableListOf<Set<Long>>()
        val removedScheduledEntries = mutableListOf<DucklakeScheduledFileEntry>()
        val deletedOrphanLocations = mutableListOf<Location>()

        private val schema = DucklakeSchema(1L, UUID(0, 1), 1L, null, "main", "main/", true)
        private val table = DucklakeTable(1L, UUID(0, 2), 1L, null, 1L, "t", "t/", true)
        private val idColumn = DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "int64", false, null)
        private var seededDataFiles: List<DucklakeDataFile> = emptyList()
        private var scheduledEntries: List<DucklakeScheduledFileEntry> = emptyList()

        fun resetObservations() {
            isEncryptedCalls = 0
            filesystemCreateCalls = 0
            nonGuardCatalogCalls.clear()
            readCallsOutsideSession.clear()
        }

        fun seedPlaintextFiles() {
            writeSingleBigintParquet(memoryFs, file1Path, 10L)
            writeSingleBigintParquet(memoryFs, file2Path, 20L)
            writeSingleBigintParquet(memoryFs, importFilePath, 30L)
            writeSingleBigintParquet(memoryFs, scheduledFilePath, 40L)
            writeSingleBigintParquet(memoryFs, orphanFilePath, 50L)
            seededDataFiles = listOf(
                    DucklakeDataFile(
                            101L, 1L, 2L, null, 0L, file1Path, false, "parquet", 1L,
                            memoryFs.newInputFile(Location.of(file1Path)).length(), 0L,
                            0L, null, null, null, null, null, null),
                    DucklakeDataFile(
                            102L, 1L, 3L, null, 0L, file2Path, false, "parquet", 1L,
                            memoryFs.newInputFile(Location.of(file2Path)).length(), 0L,
                            1L, null, null, null, null, null, null))
            scheduledEntries = listOf(
                    DucklakeScheduledFileEntry(
                            500L, scheduledFilePath, false, OffsetDateTime.ofInstant(Instant.EPOCH, ZoneOffset.UTC)))
        }

        private val fileSystemFactory: DucklakeFileSystemFactory = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem {
                filesystemCreateCalls++
                return object : TrinoFileSystem by memoryFs {
                    override fun listFiles(location: Location): FileIterator {
                        val entries = listOf(
                                FileEntry(Location.of(file1Path), 10L, Instant.EPOCH, Optional.empty()),
                                FileEntry(Location.of(file2Path), 10L, Instant.EPOCH, Optional.empty()),
                                FileEntry(Location.of(orphanFilePath), 10L, Instant.EPOCH, Optional.empty()))
                        val iter = entries.iterator()
                        return object : FileIterator {
                            override fun hasNext(): Boolean = iter.hasNext()
                            override fun next(): FileEntry = iter.next()
                        }
                    }

                    override fun deleteFiles(locations: Collection<Location>) {
                        deletedOrphanLocations.addAll(locations)
                        memoryFs.deleteFiles(locations)
                    }
                }
            }
        }

        val catalog: DucklakeCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(
                        DucklakeCatalog::class.java,
                        DucklakeVersionHistoryReader::class.java,
                        DucklakeInlineRegistrationSource::class.java)) { _, method, args ->
            if (method.name == "readSession") {
                sessionDepth++
                return@newProxyInstance try {
                    (args!![0] as Supplier<*>).get()
                }
                finally {
                    sessionDepth--
                }
            }
            if (method.name == "isEncrypted") {
                isEncryptedCalls++
                if (sessionDepth == 0) {
                    readCallsOutsideSession += method.name
                }
                isEncryptedFailure?.let { throw it }
                return@newProxyInstance encrypted
            }
            nonGuardCatalogCalls += method.name
            when (method.name) {
                "getCurrentSnapshotId" -> 5L
                "getSnapshot" -> DucklakeSnapshot(args!![0] as Long, Instant.EPOCH, 1L, 10L, 10L)
                "getSchema" -> if (args!![0] == "main") schema else null
                "getSchemaById" -> if (args!![0] == 1L) schema else null
                "listSchemas" -> listOf(schema)
                "getTable" -> if (args!![0] == "main" && args[1] == "t") table else null
                "getTableById" -> if (args!![0] == 1L) table else null
                "listTables" -> listOf(table)
                "getTableDataFileFormat" -> null
                "getAllColumnsWithParentage" -> listOf(idColumn)
                "getTableColumns" -> listOf(idColumn)
                "listTableVersions" -> listOf(table)
                "listSchemaVersions" -> listOf(schema)
                "listColumnVersions" -> listOf(idColumn)
                "getDataPath", "getCleanupDataPath" -> "memory:///"
                "getSpecVersion" -> "1.0"
                "getDataFiles" -> seededDataFiles
                "getDataFilesAddedBetween" -> emptyList<DucklakeDataFile>()
                "getDeletionsBetween" -> emptyList<DucklakeChangeFeedDeletion>()
                "getPartitionSpecs" -> emptyList<DucklakePartitionSpec>()
                "getFilePartitionValues" -> emptyMap<Long, Any>()
                "getNameMaps", "getPartitionNameMaps" -> emptyMap<Long, Any>()
                "getInlinedDataInfos" -> listOf(DucklakeInlinedDataInfo(1L, "ducklake_inlined_data_1_1", 1L, true))
                "listInlinedDataTableRegistrationsPage" -> {
                    val after = args!![2] as Long?
                    val limit = args[3] as Int
                    listOf(DucklakeInlinedDataTableRegistration(1L, "ducklake_inlined_data_1_1", 1L))
                            .filter { after == null || it.schemaVersion > after }
                            .take(limit)
                }
                "countInlinedRows" -> 1L
                "resolveSchemaVersionSnapshot" -> 5L
                "getInlinedChangesBetweenDecoded" -> listOf(DucklakeInlinedChangeRow(10L, 2L, null, listOf(99L)))
                "getInlinedFileDeletesBetween" -> emptyList<Any>()
                "getInlinedDeletes" -> emptyMap<Long, Set<Long>>()
                "hasInlinedDeletes", "hasPartialDeleteFilesRequiringSnapshotFilter" -> false
                "listExpirableSnapshots" -> listOf(1L)
                "expireSnapshots" -> {
                    @Suppress("UNCHECKED_CAST")
                    expiredSnapshotSets += (args!![0] as Set<Long>)
                    ExpireSnapshotsResult(1, 0)
                }
                "listScheduledFileBatch" -> scheduledEntries
                "listRetainedFileReferencePage" -> {
                    val afterId = args!![1] as Long?
                    if (args[0] == DucklakeFileKind.DATA && (afterId == null || afterId < 101L)) {
                        listOf(
                                DucklakeRetainedFileReference(
                                        101L,
                                        DucklakeTableFilePathRef(1L, "main/", true, 1L, "t/", true, file1Path, false)),
                                DucklakeRetainedFileReference(
                                        102L,
                                        DucklakeTableFilePathRef(1L, "main/", true, 1L, "t/", true, file2Path, false)))
                    }
                    else {
                        emptyList<DucklakeRetainedFileReference>()
                    }
                }
                "listScheduledFileReferencePage",
                "listProtectedScheduledFileReferencePage" -> emptyList<DucklakeScheduledFileReference>()
                "removeSelectedScheduledFiles" -> {
                    @Suppress("UNCHECKED_CAST")
                    removedScheduledEntries.addAll(args!![0] as Collection<DucklakeScheduledFileEntry>)
                    Unit
                }
                "commitAddFiles" -> {
                    @Suppress("UNCHECKED_CAST")
                    committedAddFiles.addAll(args!![1] as List<DucklakeWriteFragment>)
                    Unit
                }
                "rewriteDataFiles" -> {
                    @Suppress("UNCHECKED_CAST")
                    committedRewriteFragments.addAll(args!![2] as List<DucklakeWriteFragment>)
                    Unit
                }
                "flushInlinedDataWithSnapshots" -> {
                    @Suppress("UNCHECKED_CAST")
                    committedFlushedFiles.addAll(args!![1] as List<FlushedInlinedFile>)
                    Unit
                }
                "close" -> Unit
                else -> error("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        fun transactionManager(): DucklakeTransactionManager =
                DucklakeTransactionManager(DucklakeMetadataFactory(
                        catalog,
                        typeConverter,
                        DucklakeSnapshotResolver(catalog, config),
                        writeCodec,
                        deleteCodec,
                        DucklakePathResolver(catalog, config),
                        config))

        fun splitManager(): DucklakeSplitManager =
                DucklakeSplitManager(
                        catalog,
                        config,
                        DucklakePathResolver(catalog, config),
                        NoopSplitAffinityProvider(),
                        fileSystemFactory,
                        ParquetReaderConfig(),
                        FileFormatDataSourceStats(),
                        footerInspectionEnabled = false)

        fun pageSourceProviderFactory(): DucklakePageSourceProviderFactory =
                DucklakePageSourceProviderFactory(
                        fileSystemFactory,
                        FileFormatDataSourceStats(),
                        ParquetReaderConfig(),
                        catalog,
                        config,
                        typeConverter)

        fun rewriteProcedure(): DucklakeRewriteDataFilesProcedure =
                DucklakeRewriteDataFilesProcedure(
                        catalog,
                        fileSystemFactory,
                        typeConverter,
                        DucklakePathResolver(catalog, config),
                        splitManager(),
                        pageSourceProviderFactory(),
                        NodeVersion("test"))

        fun flushProcedure(): DucklakeFlushInlinedDataProcedure =
                DucklakeFlushInlinedDataProcedure(
                        catalog,
                        fileSystemFactory,
                        typeConverter,
                        DucklakePathResolver(catalog, config),
                        ParquetReaderConfig(),
                        FileFormatDataSourceStats(),
                        NodeVersion("test"),
                        config)

        fun addFilesProcedure(): DucklakeAddFilesProcedure =
                DucklakeAddFilesProcedure(
                        catalog,
                        fileSystemFactory,
                        typeConverter,
                        DucklakePathResolver(catalog, config),
                        FileFormatDataSourceStats(),
                        ParquetReaderConfig(),
                        DucklakeStorageRootRegistry())

        fun expireProcedure(): DucklakeExpireSnapshotsProcedure =
                DucklakeExpireSnapshotsProcedure(catalog, config)

        fun cleanupProcedure(): DucklakeCleanupOldFilesProcedure =
                DucklakeCleanupOldFilesProcedure(
                        catalog,
                        fileSystemFactory,
                        config,
                        DucklakeFilePathIdentity(FileSystemConfig()))

        fun orphanProcedure(): DucklakeRemoveOrphanFilesProcedure =
                DucklakeRemoveOrphanFilesProcedure(
                        catalog,
                        fileSystemFactory,
                        config,
                        DucklakeFilePathIdentity(FileSystemConfig()),
                        FileSystemConfig(),
                        DucklakeRemoveOrphanFilesProcedure.EnumerationOptions(allowCustomLocalIterator = true),
                        ownerHistoryCheckOverride = { _, _, _ -> })
    }

    private fun writeSingleBigintParquet(fs: MemoryFileSystem, filePath: String, value: Long) {
        val column = DucklakeColumnHandle(1L, "id", BIGINT, false)
        val rawColumn = DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "int64", false, null)
        val writeSchema = DucklakeParquetWriteSchema(listOf(BIGINT), listOf("id"))
        val messageType = DucklakeParquetSchemaBuilder.buildMessageType(
                listOf(column), listOf(rawColumn), writeSchema.messageType)
        val block = BIGINT.createBlockBuilder(null, 1).apply { BIGINT.writeLong(this, value) }.build()
        ParquetWriter(
                fs.newOutputFile(Location.of(filePath)).create(),
                messageType,
                writeSchema.primitiveTypes,
                ParquetWriterOptions.builder().build(),
                CompressionCodec.UNCOMPRESSED,
                "test",
                Optional.empty(),
                Optional.empty()).use { writer ->
            writer.write(Page(block))
        }
    }
}
