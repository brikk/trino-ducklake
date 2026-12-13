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
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.DucklakeSnapshotChange
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.DucklakeView
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.READ_SNAPSHOT_ID
import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.READ_SNAPSHOT_TIMESTAMP
import io.airlift.json.JsonCodec
import io.airlift.slice.Slices.utf8Slice
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.TrinoFileSystemFactory
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorTableVersion
import io.trino.spi.connector.ConnectorViewDefinition
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.DynamicFilter
import io.trino.spi.connector.PointerType
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.connector.SchemaTablePrefix
import io.trino.spi.function.table.ScalarArgument
import io.trino.spi.security.PrincipalType
import io.trino.spi.security.TrinoPrincipal
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone
import io.trino.spi.type.TimeZoneKey.UTC_KEY
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.apache.parquet.format.CompressionCodec
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.time.Instant
import java.util.Optional
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.function.Supplier

/**
 * Focused unit/SPI regressions for RV-09a transaction snapshot isolation:
 * - No JDBC/catalog I/O inside `beginTransaction` / `DucklakeTransactionManager.begin`
 * - Default snapshot pins lazily on the first metadata read in a 1.0 transaction and stays
 *   consistent across repeated reads, separate table resolutions, schema/table/column/view
 *   listings even after concurrent commits advance the catalog head
 * - Explicit `FOR VERSION AS OF` / `FOR TIMESTAMP AS OF`, session pins, and catalog pins are
 *   preserved while unpinned transactions remain writable
 * - Worker-side `$snapshots` / `$snapshot_changes` / `$current_snapshot` / `$files` reads are
 *   scoped to the split's snapshot
 */
class TestDucklakeTransactionIsolationUnit {
    private val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
    private val writeCodec = JsonCodec.jsonCodec(DucklakeWriteFragment::class.java)
    private val deleteCodec = JsonCodec.jsonCodec(DucklakeDeleteFragment::class.java)

    @Test
    fun beginTransactionAvoidsCatalogIoAndPinsDefaultSnapshotAcrossConcurrentCommits() {
        val harness = VersionedCatalogHarness(initialSnapshotId = 10L)
        val config = DucklakeConfig()
        val transactions = newTransactionManager(harness.catalog, config)
        val session = testingDucklakeSession()

        val tx1 = DucklakeTransactionHandle()
        transactions.begin(tx1)
        val metadata1 = transactions.getMetadata(tx1)

        // Zero catalog I/O inside beginTransaction/getMetadata (engine transaction monitor).
        assertThat(harness.totalCatalogCalls.get()).isZero()
        assertThat(harness.currentSnapshotCalls.get()).isZero()

        // First metadata read pins snapshot 10.
        val t1Handle = metadata1.getTableHandle(
                session,
                SchemaTableName("main", "t1"),
                Optional.empty(),
                Optional.empty()) as DucklakeTableHandle
        assertThat(t1Handle.snapshotId).isEqualTo(10L)
        assertThat(t1Handle.snapshotPinned).isFalse()
        assertThat(harness.currentSnapshotCalls.get()).isEqualTo(1)

        // Concurrent commit advances catalog head to snapshot 11 (adds schema s2, table t_later, view v_later).
        harness.advanceHeadTo(11L)

        // Repeated read of t1 and separate table resolution of t2 stay pinned at snapshot 10.
        val t1Repeat = metadata1.getTableHandle(
                session,
                SchemaTableName("main", "t1"),
                Optional.empty(),
                Optional.empty()) as DucklakeTableHandle
        val t2Handle = metadata1.getTableHandle(
                session,
                SchemaTableName("main", "t2"),
                Optional.empty(),
                Optional.empty()) as DucklakeTableHandle
        assertThat(t1Repeat.snapshotId).isEqualTo(10L)
        assertThat(t2Handle.snapshotId).isEqualTo(10L)
        assertThat(t2Handle.snapshotPinned).isFalse()
        assertThat(metadata1.getTableHandle(
                session,
                SchemaTableName("main", "t_later"),
                Optional.empty(),
                Optional.empty())).isNull()

        // Schema, table, column, and view metadata reads stay on snapshot 10 without re-reading head.
        assertThat(metadata1.listSchemaNames(session)).containsExactly("main")
        assertThat(metadata1.listTables(session, Optional.of("main")).map { it.tableName })
                .containsExactlyInAnyOrder("t1", "t2", "v")
        assertThat(metadata1.listTableColumns(session, SchemaTablePrefix("main")).keys.map { it.tableName })
                .containsExactlyInAnyOrder("t1", "t2")
        assertThat(metadata1.listViews(session, Optional.of("main")).map { it.tableName })
                .containsExactly("v")
        assertThat(metadata1.isView(session, SchemaTableName("main", "v_later"))).isFalse()
        assertThat(metadata1.getView(session, SchemaTableName("main", "v")).orElseThrow().originalSql)
                .isEqualTo("SELECT 10 AS snap")
        assertThat(metadata1.getViews(session, Optional.of("main")).keys.map { it.tableName })
                .containsExactly("v")
        assertThat(harness.currentSnapshotCalls.get()).isEqualTo(1)

        // Explicit FOR VERSION AS OF / FOR TIMESTAMP AS OF overrides the transaction pin.
        val explicitVersion = metadata1.getTableHandle(
                session,
                SchemaTableName("main", "t_later"),
                Optional.of(ConnectorTableVersion(PointerType.TARGET_ID, BIGINT, 11L)),
                Optional.empty()) as DucklakeTableHandle
        assertThat(explicitVersion.snapshotId).isEqualTo(11L)
        assertThat(explicitVersion.snapshotPinned).isTrue()

        val packedTs11 = packDateTimeWithZone(harness.snapshotTime(11L).toEpochMilli(), UTC_KEY)
        val explicitTimestamp = metadata1.getTableHandle(
                session,
                SchemaTableName("main", "t_later"),
                Optional.of(ConnectorTableVersion(PointerType.TEMPORAL, TIMESTAMP_TZ_MILLIS, packedTs11)),
                Optional.empty()) as DucklakeTableHandle
        assertThat(explicitTimestamp.snapshotId).isEqualTo(11L)
        assertThat(explicitTimestamp.snapshotPinned).isTrue()

        // Default reads in tx1 remain pinned at 10 even after an explicit override.
        val stillPinned = metadata1.getTableHandle(
                session,
                SchemaTableName("main", "t1"),
                Optional.empty(),
                Optional.empty()) as DucklakeTableHandle
        assertThat(stillPinned.snapshotId).isEqualTo(10L)
        assertThat(stillPinned.snapshotPinned).isFalse()

        transactions.commit(tx1)

        // A fresh transaction observes the committed head (snapshot 11).
        val tx2 = DucklakeTransactionHandle()
        transactions.begin(tx2)
        val metadata2 = transactions.getMetadata(tx2)
        assertThat(harness.currentSnapshotCalls.get()).isEqualTo(1)
        val freshT1 = metadata2.getTableHandle(
                session,
                SchemaTableName("main", "t1"),
                Optional.empty(),
                Optional.empty()) as DucklakeTableHandle
        assertThat(freshT1.snapshotId).isEqualTo(11L)
        assertThat(metadata2.listSchemaNames(session)).containsExactlyInAnyOrder("main", "s2")
        assertThat(metadata2.getTableHandle(
                session,
                SchemaTableName("main", "t_later"),
                Optional.empty(),
                Optional.empty())).isNotNull()
        transactions.commit(tx2)
    }

    @Test
    fun catalogAndSessionPinsPreservedAndUnpinnedTransactionsRemainWritable() {
        val harness = VersionedCatalogHarness(initialSnapshotId = 10L)
        val futureTs = Instant.parse("2099-01-01T00:00:00Z")

        // Catalog timestamp pin: zero catalog I/O on begin, pinned across concurrent commits, read-only.
        val catTsConfig = DucklakeConfig().setDefaultSnapshotTimestamp(futureTs.toString())
        val catTsTransactions = newTransactionManager(harness.catalog, catTsConfig)
        val catTsTx = DucklakeTransactionHandle()
        catTsTransactions.begin(catTsTx)
        assertThat(harness.totalCatalogCalls.get()).isZero()
        val catTsMeta = catTsTransactions.getMetadata(catTsTx)
        val unpinnedSession = testingDucklakeSession()

        val firstHandle = catTsMeta.getTableHandle(
                unpinnedSession, SchemaTableName("main", "t1"), Optional.empty(), Optional.empty()) as DucklakeTableHandle
        assertThat(firstHandle.snapshotId).isEqualTo(10L)
        assertThat(firstHandle.snapshotPinned).isTrue()

        harness.advanceHeadTo(11L)
        val secondHandle = catTsMeta.getTableHandle(
                unpinnedSession, SchemaTableName("main", "t2"), Optional.empty(), Optional.empty()) as DucklakeTableHandle
        assertThat(secondHandle.snapshotId).isEqualTo(10L)

        assertThatThrownBy {
            catTsMeta.createSchema(unpinnedSession, "blocked", emptyMap(), TrinoPrincipal(PrincipalType.USER, "tester"))
        }
                .isInstanceOf(TrinoException::class.java)
                .satisfies({ error ->
                    assertThat((error as TrinoException).errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                })
        catTsTransactions.commit(catTsTx)

        // Session ID & timestamp pins override catalog pin; session timestamp stays pinned per transaction.
        val sessionHarness = VersionedCatalogHarness(initialSnapshotId = 10L)
        val unpinnedTransactions = newTransactionManager(sessionHarness.catalog, DucklakeConfig())
        val tx = DucklakeTransactionHandle()
        unpinnedTransactions.begin(tx)
        val meta = unpinnedTransactions.getMetadata(tx)
        val sessionTs = testingDucklakeSession(mapOf(READ_SNAPSHOT_TIMESTAMP to futureTs.toString()))
        val sFirst = meta.getTableHandle(
                sessionTs, SchemaTableName("main", "t1"), Optional.empty(), Optional.empty()) as DucklakeTableHandle
        assertThat(sFirst.snapshotId).isEqualTo(10L)
        assertThat(sFirst.snapshotPinned).isTrue()

        sessionHarness.advanceHeadTo(11L)
        val sSecond = meta.getTableHandle(
                sessionTs, SchemaTableName("main", "t2"), Optional.empty(), Optional.empty()) as DucklakeTableHandle
        assertThat(sSecond.snapshotId).isEqualTo(10L)

        // Session ID pin still resolves its explicit snapshot.
        val sessionId = testingDucklakeSession(mapOf(READ_SNAPSHOT_ID to 11L))
        val sById = meta.getTableHandle(
                sessionId, SchemaTableName("main", "t_later"), Optional.empty(), Optional.empty()) as DucklakeTableHandle
        assertThat(sById.snapshotId).isEqualTo(11L)
        assertThat(sById.snapshotPinned).isTrue()

        // Unpinned session on the same transaction-pinned metadata remains writable.
        meta.createSchema(unpinnedSession, "allowed_schema", emptyMap(), TrinoPrincipal(PrincipalType.USER, "tester"))
        assertThat(sessionHarness.createdSchemas).containsExactly("allowed_schema")
        unpinnedTransactions.commit(tx)
    }

    @Test
    fun workerMetadataTablePageSourceScopesSnapshotsAndChangesToSplitSnapshot() {
        val harness = VersionedCatalogHarness(initialSnapshotId = 12L)
        val metadataPageSources = DucklakeMetadataTablePageSource(harness.catalog)

        fun readSnapshotIds(type: DucklakeMetadataTableType, splitSnapshotId: Long): List<Long> {
            val split = DucklakeMetadataSplit(1L, splitSnapshotId, type)
            val idColumn = DucklakeMetadataTables.toColumnHandles(DucklakeMetadataTables.getMetadataColumns(type))
                    .getValue("snapshot_id") as DucklakeColumnHandle
            val source = metadataPageSources.create(split, listOf(idColumn))
            val values = mutableListOf<Long>()
            source.use { ps ->
                while (!ps.isFinished) {
                    val page = ps.nextSourcePage ?: continue
                    val block = page.getBlock(0)
                    for (pos in 0 until page.positionCount) {
                        values += BIGINT.getLong(block, pos)
                    }
                }
            }
            return values
        }

        // Catalog head is 12 (snapshots 10, 11, 12), but worker split is pinned at snapshot 10.
        assertThat(readSnapshotIds(DucklakeMetadataTableType.CURRENT_SNAPSHOT, 10L)).containsExactly(10L)
        assertThat(readSnapshotIds(DucklakeMetadataTableType.SNAPSHOTS, 10L)).containsExactly(10L)
        assertThat(readSnapshotIds(DucklakeMetadataTableType.SNAPSHOT_CHANGES, 10L)).containsExactly(10L)

        // Split pinned at snapshot 11 sees 10 and 11, never 12.
        assertThat(readSnapshotIds(DucklakeMetadataTableType.SNAPSHOTS, 11L)).containsExactly(10L, 11L)
        assertThat(readSnapshotIds(DucklakeMetadataTableType.SNAPSHOT_CHANGES, 11L)).containsExactly(10L, 11L)

        // $files queries catalog.getDataFiles at the split's snapshotId (10), never current head (12).
        val filesSplit = DucklakeMetadataSplit(1L, 10L, DucklakeMetadataTableType.FILES)
        val fileIdCol = DucklakeMetadataTables.toColumnHandles(
                DucklakeMetadataTables.getMetadataColumns(DucklakeMetadataTableType.FILES))
                .getValue("data_file_id") as DucklakeColumnHandle
        val fileIds = mutableListOf<Long>()
        metadataPageSources.create(filesSplit, listOf(fileIdCol)).use { ps ->
            while (!ps.isFinished) {
                val page = ps.nextSourcePage ?: continue
                val block = page.getBlock(0)
                for (pos in 0 until page.positionCount) {
                    fileIds += BIGINT.getLong(block, pos)
                }
            }
        }
        assertThat(fileIds).containsExactly(100L)
    }

    @Test
    fun changeFeedAnalyzeUsesTransactionPinnedSnapshotWhenEndOmittedAndHonorsExplicitEnd() {
        val harness = VersionedCatalogHarness(initialSnapshotId = 10L)
        val transactions = newTransactionManager(harness.catalog, DucklakeConfig())
        val function = TableChangesTableFunction(harness.catalog, typeConverter, transactions)
        val allowAll = Proxy.newProxyInstance(
                ConnectorAccessControl::class.java.classLoader,
                arrayOf(ConnectorAccessControl::class.java)) { _, method, _ ->
            when (method.name) {
                "getRowFilters" -> emptyList<Any>()
                "getColumnMasks" -> emptyMap<Any, Any>()
                else -> null
            }
        } as ConnectorAccessControl
        val session = testingDucklakeSession()

        val tx = DucklakeTransactionHandle()
        transactions.begin(tx)
        val metadata = transactions.getMetadata(tx)
        assertThat((metadata.getTableHandle(
                session, SchemaTableName("main", "t1"), Optional.empty(), Optional.empty()) as DucklakeTableHandle).snapshotId)
                .isEqualTo(10L)

        // Concurrent commit advances catalog head to 11.
        harness.advanceHeadTo(11L)

        // Omitted END bound resolves to the transaction's pinned snapshot (10), not head (11).
        val noEndArgs = mapOf(
                AbstractChangeFeedTableFunction.ARG_SCHEMA_NAME to ScalarArgument(VARCHAR, utf8Slice("main")),
                AbstractChangeFeedTableFunction.ARG_TABLE_NAME to ScalarArgument(VARCHAR, utf8Slice("t1")),
                AbstractChangeFeedTableFunction.ARG_START_SNAPSHOT to ScalarArgument(BIGINT, 10L),
                AbstractChangeFeedTableFunction.ARG_END_SNAPSHOT to ScalarArgument(BIGINT, null),
                AbstractChangeFeedTableFunction.ARG_START_TIMESTAMP to ScalarArgument(TIMESTAMP_TZ_MILLIS, null),
                AbstractChangeFeedTableFunction.ARG_END_TIMESTAMP to ScalarArgument(TIMESTAMP_TZ_MILLIS, null))
        val pinnedAnalysis = function.analyze(session, tx, noEndArgs, allowAll)
        val pinnedHandle = pinnedAnalysis.handle as ChangeFeedFunctionHandle
        assertThat(pinnedHandle.endSnapshot).isEqualTo(10L)
        // One getCurrentSnapshotId pinned the transaction at 10; ChangeFeedAccessControl reads live
        // head (11) as the upper policy bound without advancing the pinned data window past 10.
        assertThat(harness.currentSnapshotCalls.get()).isEqualTo(2)

        // Explicit END_SNAPSHOT overrides the transaction pin.
        val explicitEndArgs = noEndArgs + (AbstractChangeFeedTableFunction.ARG_END_SNAPSHOT to ScalarArgument(BIGINT, 11L))
        val explicitHandle = function.analyze(session, tx, explicitEndArgs, allowAll).handle as ChangeFeedFunctionHandle
        assertThat(explicitHandle.endSnapshot).isEqualTo(11L)

        transactions.commit(tx)
    }

    @Test
    fun expiredCachedSnapshotFailsMetadataSplitPlanningAndWorkerReadsWhilePreservingValidTimeTravel() {
        val harness = VersionedCatalogHarness(initialSnapshotId = 10L)
        val config = DucklakeConfig().setDataPath("memory:///")
        val transactions = newTransactionManager(harness.catalog, config)
        val session = testingDucklakeSession()

        val tx = DucklakeTransactionHandle()
        transactions.begin(tx)
        val metadata = transactions.getMetadata(tx)
        val boundHandle = metadata.getTableHandle(
                session, SchemaTableName("main", "t1"), Optional.empty(), Optional.empty()) as DucklakeTableHandle
        assertThat(boundHandle.snapshotId).isEqualTo(10L)

        // Advance head to 11 and expire snapshot 10 (simulating truncate + expire_snapshots mid-transaction).
        harness.advanceHeadTo(11L)
        harness.expireSnapshot(10L)

        fun assertExpiredConflict(action: () -> Unit) {
            assertThatThrownBy(action)
                    .isInstanceOf(TrinoException::class.java)
                    .satisfies({ error ->
                        val trinoError = error as TrinoException
                        assertThat(trinoError.errorCode).isEqualTo(TRANSACTION_CONFLICT.toErrorCode())
                        assertThat(trinoError.message).contains("10")
                    })
        }

        // Cached pinned snapshot lookups in metadata fail explicitly rather than using expired snapshot 10.
        assertExpiredConflict { metadata.getTableHandle(session, SchemaTableName("main", "t1"), Optional.empty(), Optional.empty()) }
        assertExpiredConflict { metadata.listTables(session, Optional.of("main")) }
        assertExpiredConflict { metadata.listSchemaNames(session) }
        assertExpiredConflict { metadata.getView(session, SchemaTableName("main", "v")) }

        // Already-bound handles fail explicitly in metadata consumers and split planning.
        assertExpiredConflict { metadata.getTableMetadata(session, boundHandle) }
        assertExpiredConflict { metadata.getColumnHandles(session, boundHandle) }
        assertExpiredConflict { metadata.getTableStatistics(session, boundHandle) }

        val splitManager = DucklakeSplitManager(
                harness.catalog, config, DucklakePathResolver(harness.catalog, config), NoopSplitAffinityProvider())
        assertExpiredConflict {
            splitManager.getSplits(tx, session, boundHandle, mutableSetOf(), Constraint.alwaysTrue())
        }
        val metaHandle = DucklakeMetadataTableHandle(
                "main", "t1\$files", "t1", 1L, 10L, DucklakeMetadataTableType.FILES)
        assertExpiredConflict {
            splitManager.getSplits(tx, session, metaHandle, mutableSetOf(), Constraint.alwaysTrue())
        }
        val idColumn = DucklakeColumnHandle(1L, "id", BIGINT, true)
        val changeFeedHandle = ChangeFeedTableHandle(
                ChangeFeedType.INSERTIONS, "main", "t1", 1L, 10L, 11L, listOf(idColumn))
        assertExpiredConflict {
            splitManager.getSplits(tx, session, changeFeedHandle, mutableSetOf(), Constraint.alwaysTrue())
        }

        // Worker-side catalog page sources fail explicitly when their split snapshot expired.
        val pageSourceProvider = DucklakePageSourceProvider(
                TrinoFileSystemFactory { MemoryFileSystem() },
                FileFormatDataSourceStats(),
                ParquetReaderConfig().toParquetReaderOptions(),
                harness.catalog,
                config,
                typeConverter)
        for (type in DucklakeMetadataTableType.entries) {
            val split = DucklakeMetadataSplit(1L, 10L, type)
            val col = DucklakeMetadataTables.toColumnHandles(DucklakeMetadataTables.getMetadataColumns(type)).values.first()
            assertExpiredConflict {
                pageSourceProvider.createPageSource(tx, session, split, metaHandle, Optional.empty(), listOf(col), DynamicFilter.EMPTY)
            }
        }
        assertExpiredConflict {
            pageSourceProvider.createPageSource(
                    tx, session, DucklakeInlinedSplit(1L, 1L, 10L), boundHandle, Optional.empty(), listOf(idColumn), DynamicFilter.EMPTY)
        }
        assertExpiredConflict {
            pageSourceProvider.createPageSource(
                    tx, session, ChangeFeedSplit(1L), changeFeedHandle, Optional.empty(),
                    changeFeedHandle.outputColumns(), DynamicFilter.EMPTY)
        }

        // Explicit time travel to surviving snapshot 11 still succeeds within the same transaction.
        val validOverride = metadata.getTableHandle(
                session,
                SchemaTableName("main", "t1"),
                Optional.of(ConnectorTableVersion(PointerType.TARGET_ID, BIGINT, 11L)),
                Optional.empty()) as DucklakeTableHandle
        assertThat(validOverride.snapshotId).isEqualTo(11L)
        assertThat(validOverride.snapshotPinned).isTrue()
        transactions.commit(tx)

        // Cached session-timestamp and catalog-timestamp pins also fail explicitly if their snapshot expires.
        val futureTs = Instant.parse("2099-01-01T00:00:00Z")
        val tsHarness = VersionedCatalogHarness(initialSnapshotId = 10L)
        val tsTransactions = newTransactionManager(tsHarness.catalog, DucklakeConfig().setDefaultSnapshotTimestamp(futureTs.toString()))
        val tsTx = DucklakeTransactionHandle()
        tsTransactions.begin(tsTx)
        val tsMeta = tsTransactions.getMetadata(tsTx)
        assertThat((tsMeta.getTableHandle(
                session, SchemaTableName("main", "t1"), Optional.empty(), Optional.empty()) as DucklakeTableHandle).snapshotId)
                .isEqualTo(10L)
        tsHarness.advanceHeadTo(11L)
        tsHarness.expireSnapshot(10L)
        assertExpiredConflict { tsMeta.getTableHandle(session, SchemaTableName("main", "t1"), Optional.empty(), Optional.empty()) }
        tsTransactions.commit(tsTx)
    }

    @Test
    fun parquetWorkerAndLazyCdcFactoryRejectExpiredBoundSnapshotEvenWithCachedTreeWhileAllowingExpiredFileBeginSnapshot() {
        val fs = FailureTrackingFileSystem()
        val file10Path = "memory:///main/t1/f10.parquet"
        val file11Path = "memory:///main/t1/f11.parquet"
        val size10 = writeSingleBigintParquet(fs, file10Path, 100L)
        val size11 = writeSingleBigintParquet(fs, file11Path, 200L)

        val harness = VersionedCatalogHarness(
                initialSnapshotId = 11L,
                file10SizeBytes = size10,
                file11SizeBytes = size11)
        val config = DucklakeConfig().setDataPath("memory:///")
        val splitManager = DucklakeSplitManager(
                harness.catalog, config, DucklakePathResolver(harness.catalog, config), NoopSplitAffinityProvider())
        val pageSourceProvider = DucklakePageSourceProvider(
                TrinoFileSystemFactory { fs },
                FileFormatDataSourceStats(),
                ParquetReaderConfig().toParquetReaderOptions(),
                harness.catalog,
                config,
                typeConverter)
        val session = testingDucklakeSession()
        val tx = DucklakeTransactionHandle()
        val idColumn = DucklakeColumnHandle(1L, "id", BIGINT, true)
        val handle10 = DucklakeTableHandle("main", "t1", 1L, 10L)
        val handle11 = DucklakeTableHandle("main", "t1", 1L, 11L)

        // Plan splits at snapshot 10 and warm the worker's DucklakeColumnTreeCache for (tableId=1, snapshotId=10).
        val plannedSplits10 = allSplits(splitManager, handle10)
        assertThat(plannedSplits10).hasSize(1)
        val split10 = plannedSplits10.single()
        assertThat(readSingleBigintPageSource(
                pageSourceProvider.createPageSource(tx, session, split10, handle10, Optional.empty(), listOf(idColumn), DynamicFilter.EMPTY)))
                .containsExactly(100L)

        // Plan splits at surviving snapshot 11 (which references f10.parquet with beginSnapshot=10 and f11.parquet with beginSnapshot=11).
        val plannedSplits11 = allSplits(splitManager, handle11)
        val split10UnderLive11 = plannedSplits11.single { it.beginSnapshot == 10L }

        // Expire snapshot 10 AFTER planning & warming the column-tree cache, while snapshot 11 remains active.
        harness.expireSnapshot(10L)
        val opensBeforeExpiredRead = fs.openedInputs.size

        // Ordinary Parquet worker must fail explicitly for expired bound snapshot 10 even though its column tree is cached,
        // and must also fail before loading column metadata on a cold provider cache.
        val coldProvider = DucklakePageSourceProvider(
                TrinoFileSystemFactory { fs },
                FileFormatDataSourceStats(),
                ParquetReaderConfig().toParquetReaderOptions(),
                harness.catalog,
                config,
                typeConverter)
        val columnLoadsBeforeExpiredRead = harness.allColumnsCalls.get()
        for (provider in listOf(pageSourceProvider, coldProvider)) {
            assertThatThrownBy {
                provider.createPageSource(tx, session, split10, handle10, Optional.empty(), listOf(idColumn), DynamicFilter.EMPTY)
            }
                    .isInstanceOf(TrinoException::class.java)
                    .satisfies({ error ->
                        val trinoError = error as TrinoException
                        assertThat(trinoError.errorCode).isEqualTo(TRANSACTION_CONFLICT.toErrorCode())
                        assertThat(trinoError.message).contains("10")
                    })
        }
        assertThat(harness.allColumnsCalls.get()).isEqualTo(columnLoadsBeforeExpiredRead)
        assertThat(fs.openedInputs).hasSize(opensBeforeExpiredRead)

        // Live snapshot 11 reading a file whose beginSnapshot (10) was expired MUST still succeed.
        assertThat(readSingleBigintPageSource(
                pageSourceProvider.createPageSource(
                        tx, session, split10UnderLive11, handle11, Optional.empty(), listOf(idColumn), DynamicFilter.EMPTY)))
                .containsExactly(100L)

        // Lazy CDC factory: create ChangeFeedPageSource while snapshots 11..12 are active, then expire endSnapshot=11 before opening file.
        harness.advanceHeadTo(12L)
        val cdcHandleEnd11 = ChangeFeedTableHandle(
                ChangeFeedType.INSERTIONS, "main", "t1", 1L, 11L, 11L, listOf(idColumn))
        val cdcSourceEnd11 = pageSourceProvider.createPageSource(
                tx, session, ChangeFeedSplit(1L), cdcHandleEnd11, Optional.empty(),
                cdcHandleEnd11.outputColumns(), DynamicFilter.EMPTY)

        // Also prepare a CDC source spanning [11, 12] to test startSnapshot expiring after createPageSource.
        val cdcHandleRange11To12 = ChangeFeedTableHandle(
                ChangeFeedType.INSERTIONS, "main", "t1", 1L, 11L, 12L, listOf(idColumn))
        val cdcSourceRange11To12 = pageSourceProvider.createPageSource(
                tx, session, ChangeFeedSplit(1L), cdcHandleRange11To12, Optional.empty(),
                cdcHandleRange11To12.outputColumns(), DynamicFilter.EMPTY)

        harness.expireSnapshot(11L)

        // Opening the lazy CDC baseSource after endSnapshot=11 expired must fail explicitly.
        cdcSourceEnd11.use { ps ->
            assertThatThrownBy {
                while (!ps.isFinished) {
                    ps.nextSourcePage
                }
            }
                    .isInstanceOf(TrinoException::class.java)
                    .satisfies({ error ->
                        val trinoError = error as TrinoException
                        assertThat(trinoError.errorCode).isEqualTo(TRANSACTION_CONFLICT.toErrorCode())
                        assertThat(trinoError.message).contains("11")
                    })
        }

        // Opening the lazy CDC baseSource after startSnapshot=11 expired (even though endSnapshot=12 is live) must fail explicitly.
        cdcSourceRange11To12.use { ps ->
            assertThatThrownBy {
                while (!ps.isFinished) {
                    ps.nextSourcePage
                }
            }
                    .isInstanceOf(TrinoException::class.java)
                    .satisfies({ error ->
                        val trinoError = error as TrinoException
                        assertThat(trinoError.errorCode).isEqualTo(TRANSACTION_CONFLICT.toErrorCode())
                        assertThat(trinoError.message).contains("11")
                    })
        }
    }

    private fun writeSingleBigintParquet(fs: TrinoFileSystem, path: String, value: Long): Long {
        val location = Location.of(path)
        val converter = ParquetSchemaConverter(listOf(BIGINT), listOf("id"), false, false)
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

    private fun readSingleBigintPageSource(source: io.trino.spi.connector.ConnectorPageSource): List<Long> {
        val values = mutableListOf<Long>()
        source.use { ps ->
            while (!ps.isFinished) {
                val page = ps.nextSourcePage ?: continue
                val block = page.getBlock(0)
                for (pos in 0 until page.positionCount) {
                    values += BIGINT.getLong(block, pos)
                }
            }
        }
        return values
    }

    private fun newTransactionManager(catalog: DucklakeCatalog, config: DucklakeConfig): DucklakeTransactionManager =
            DucklakeTransactionManager(DucklakeMetadataFactory(
                    catalog,
                    typeConverter,
                    DucklakeSnapshotResolver(catalog, config),
                    writeCodec,
                    deleteCodec,
                    DucklakePathResolver(catalog, config),
                    config))

    private class VersionedCatalogHarness(
            initialSnapshotId: Long,
            private val file10SizeBytes: Long = 128L,
            private val file11SizeBytes: Long = 128L) {
        val totalCatalogCalls = AtomicInteger(0)
        val currentSnapshotCalls = AtomicInteger(0)
        val allColumnsCalls = AtomicInteger(0)
        val createdSchemas = mutableListOf<String>()
        private val head = AtomicLong(initialSnapshotId)
        private val expiredSnapshots = mutableSetOf<Long>()

        private val mainSchema = DucklakeSchema(1L, UUID(0, 1), 10L, null, "main", "main/", true)
        private val laterSchema = DucklakeSchema(2L, UUID(0, 2), 11L, null, "s2", "s2/", true)
        private val t1 = DucklakeTable(1L, UUID(0, 11), 10L, null, 1L, "t1", "t1/", true)
        private val t2 = DucklakeTable(2L, UUID(0, 12), 10L, null, 1L, "t2", "t2/", true)
        private val tLater = DucklakeTable(3L, UUID(0, 13), 11L, null, 1L, "t_later", "t_later/", true)
        private val idCol = DucklakeColumn(1L, 10L, null, 1L, 1L, "id", "int64", true, null)

        private val viewV10 = trinoView(10L, UUID(0, 21), "v", "SELECT 10 AS snap", 10L, 11L)
        private val viewV11 = trinoView(10L, UUID(0, 21), "v", "SELECT 11 AS snap", 11L, null)
        private val viewLater = trinoView(11L, UUID(0, 22), "v_later", "SELECT 11 AS snap", 11L, null)

        private fun trinoView(
                viewId: Long,
                uuid: UUID,
                name: String,
                sql: String,
                beginSnapshot: Long,
                endSnapshot: Long?): DucklakeView {
            val definition = ConnectorViewDefinition(
                    sql,
                    Optional.of("ducklake"),
                    Optional.of("main"),
                    listOf(ConnectorViewDefinition.ViewColumn("snap", BIGINT.typeId, Optional.empty())),
                    Optional.empty(),
                    Optional.empty(),
                    true,
                    emptyList())
            val encoded = DucklakeTrinoViewCodec.encode(definition)
            val tags = encoded.tags.mapNotNull { (k, v) -> v?.let { k to it } }.toMap()
            return DucklakeView(
                    viewId, uuid.toString(), 1L, name, sql, DucklakeTrinoViewCodec.DIALECT,
                    encoded.columnAliases, tags, beginSnapshot, endSnapshot, null)
        }

        fun snapshotTime(snapshotId: Long): Instant = Instant.parse("2026-01-01T00:00:00Z").plusSeconds(snapshotId)

        fun advanceHeadTo(newHead: Long) {
            head.set(newHead)
        }

        fun expireSnapshot(snapshotId: Long) {
            expiredSnapshots += snapshotId
        }

        private fun snapshotsUpToHead(): List<DucklakeSnapshot> =
                (10L..head.get())
                        .filterNot { it in expiredSnapshots }
                        .map { id -> DucklakeSnapshot(id, snapshotTime(id), id, 100L, 100L) }

        private fun changesUpToHead(): List<DucklakeSnapshotChange> =
                (10L..head.get())
                        .filterNot { it in expiredSnapshots }
                        .map { id -> DucklakeSnapshotChange(id, "change_$id", "tester", "msg_$id", null) }

        val catalog: DucklakeCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java, DucklakeVersionHistoryReader::class.java)) { _, method, args ->
            if (method.name == "readSession") {
                return@newProxyInstance (args[0] as Supplier<*>).get()
            }
            totalCatalogCalls.incrementAndGet()
            when (method.name) {
                "getCurrentSnapshotId" -> {
                    currentSnapshotCalls.incrementAndGet()
                    head.get()
                }
                "getSnapshot" -> {
                    val requested = args[0] as Long
                    snapshotsUpToHead().firstOrNull { it.snapshotId == requested }
                }
                "getSnapshotAtOrBefore" -> {
                    val ts = args[0] as Instant
                    snapshotsUpToHead().lastOrNull { !it.snapshotTime.isAfter(ts) }
                }
                "listSnapshots" -> snapshotsUpToHead()
                "listSnapshotChanges" -> changesUpToHead()
                "listSchemas" -> {
                    val snap = args[0] as Long
                    if (snap >= 11L) listOf(mainSchema, laterSchema) else listOf(mainSchema)
                }
                "getSchema" -> {
                    val name = args[0] as String
                    val snap = args[1] as Long
                    when {
                        name == "main" -> mainSchema
                        name == "s2" && snap >= 11L -> laterSchema
                        else -> null
                    }
                }
                "listTables" -> {
                    val schemaId = args[0] as Long
                    val snap = args[1] as Long
                    if (schemaId != 1L) emptyList()
                    else if (snap >= 11L) listOf(t1, t2, tLater) else listOf(t1, t2)
                }
                "getTable" -> {
                    val schemaName = args[0] as String
                    val tableName = args[1] as String
                    val snap = args[2] as Long
                    if (schemaName != "main") null
                    else when (tableName) {
                        "t1" -> t1
                        "t2" -> t2
                        "t_later" -> if (snap >= 11L) tLater else null
                        else -> null
                    }
                }
                "listViews" -> {
                    val schemaId = args[0] as Long
                    val snap = args[1] as Long
                    if (schemaId != 1L) emptyList()
                    else if (snap >= 11L) listOf(viewV11, viewLater) else listOf(viewV10)
                }
                "getView" -> {
                    val schemaName = args[0] as String
                    val viewName = args[1] as String
                    val snap = args[2] as Long
                    if (schemaName != "main") null
                    else when (viewName) {
                        "v" -> if (snap >= 11L) viewV11 else viewV10
                        "v_later" -> if (snap >= 11L) viewLater else null
                        else -> null
                    }
                }
                "getAllColumnsWithParentage" -> {
                    allColumnsCalls.incrementAndGet()
                    listOf(idCol)
                }
                "listTableVersions" -> {
                    when (args[0] as Long) {
                        1L -> listOf(t1)
                        2L -> listOf(t2)
                        3L -> listOf(tLater)
                        else -> emptyList<DucklakeTable>()
                    }
                }
                "listSchemaVersions" -> {
                    when (args[0] as Long) {
                        1L -> listOf(mainSchema)
                        2L -> listOf(laterSchema)
                        else -> emptyList<DucklakeSchema>()
                    }
                }
                "listColumnVersions" -> listOf(idCol)
                "getDataFiles" -> {
                    val snap = args[1] as Long
                    if (snap in expiredSnapshots) {
                        emptyList<DucklakeDataFile>()
                    } else {
                        val base = DucklakeDataFile(100L, 1L, 10L, null, 0L, "f10.parquet", true, "parquet",
                                1L, file10SizeBytes, 0L, 0L, null, null, null, null, null, null)
                        val later = DucklakeDataFile(101L, 1L, 11L, null, 0L, "f11.parquet", true, "parquet",
                                1L, file11SizeBytes, 0L, 1L, null, null, null, null, null, null)
                        if (snap >= 11L) listOf(base, later) else listOf(base)
                    }
                }
                "getDataFilesAddedBetween" -> {
                    val start = args[1] as Long
                    val end = args[2] as Long
                    buildList {
                        if (10L in start..end) {
                            add(DucklakeDataFile(100L, 1L, 10L, null, 0L, "f10.parquet", true, "parquet",
                                    1L, file10SizeBytes, 0L, 0L, null, null, null, null, null, null))
                        }
                        if (11L in start..end) {
                            add(DucklakeDataFile(101L, 1L, 11L, null, 0L, "f11.parquet", true, "parquet",
                                    1L, file11SizeBytes, 0L, 1L, null, null, null, null, null, null))
                        }
                    }
                }
                "getTableById" -> when (args[0] as Long) {
                    1L -> t1
                    2L -> t2
                    3L -> tLater
                    else -> null
                }
                "getPartitionSpecs", "getDeletionsBetween", "getInlinedFileDeletesBetween" -> emptyList<Any>()
                "getInlinedDataInfos" -> emptyList<Any>()
                "getTableColumns" -> listOf(idCol)
                "getColumnComments" -> emptyMap<Long, String>()
                "getTableComment" -> null
                "hasInlinedDeletes", "hasPartialDeleteFilesRequiringSnapshotFilter" -> false
                "getLiveRowCount" -> 0L
                "getDataPath" -> "memory:///"
                "getSpecVersion" -> "1.0"
                "isEncrypted" -> false
                "getTableDataFileFormat" -> "parquet"
                "createSchema" -> {
                    createdSchemas += args[0] as String
                    1L
                }
                else -> error("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog
    }
}
