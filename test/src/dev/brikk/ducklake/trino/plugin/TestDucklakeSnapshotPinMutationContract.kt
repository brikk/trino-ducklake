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
import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.READ_SNAPSHOT_ID
import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.READ_SNAPSHOT_TIMESTAMP
import io.airlift.json.JsonCodec
import io.airlift.slice.Slices.utf8Slice
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.spi.security.ConnectorIdentity
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.plugin.hive.parquet.ParquetWriterConfig
import io.trino.spi.NodeVersion
import io.trino.spi.Page
import io.trino.spi.PageIndexer
import io.trino.spi.PageIndexerFactory
import io.trino.spi.PageSorter
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ColumnMetadata
import io.trino.spi.connector.ColumnPosition
import io.trino.spi.connector.ConnectorInsertTableHandle
import io.trino.spi.connector.ConnectorMetadata
import io.trino.spi.connector.ConnectorOutputTableHandle
import io.trino.spi.connector.ConnectorPageSinkId
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.ConnectorTableMetadata
import io.trino.spi.connector.ConnectorTableVersion
import io.trino.spi.connector.ConnectorViewDefinition
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.PointerType
import io.trino.spi.connector.RetryMode
import io.trino.spi.connector.SaveMode
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.procedure.Procedure
import io.trino.spi.security.PrincipalType
import io.trino.spi.security.TrinoPrincipal
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.lang.reflect.Modifier
import java.lang.reflect.Proxy
import java.time.Instant
import java.util.Optional
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Supplier

/**
 * Exhaustive SPI contract tests for the Q-01 read-only snapshot pin rule across every mutating
 * [ConnectorMetadata] entry point, target-handle pin enforcement, and procedure guarding.
 */
class TestDucklakeSnapshotPinMutationContract {
    private val snapshotTime: Instant = Instant.parse("2026-01-01T00:00:00Z")
    private val tableName = SchemaTableName("main", "t")
    private val newTableName = SchemaTableName("main", "t2")
    private val viewName = SchemaTableName("main", "v")
    private val newViewName = SchemaTableName("main", "v2")
    private val principal = TrinoPrincipal(PrincipalType.USER, "tester")
    private val columnHandle = DucklakeColumnHandle(1L, "id", INTEGER, true)
    private val columnMetadata = ColumnMetadata("extra", VARCHAR)
    private val tableMetadata = ConnectorTableMetadata(tableName, listOf(ColumnMetadata("id", INTEGER)))
    private val viewDefinition = ConnectorViewDefinition(
            "SELECT 1 AS id",
            Optional.of("ducklake"),
            Optional.of("main"),
            listOf(ConnectorViewDefinition.ViewColumn("id", INTEGER.typeId, Optional.empty())),
            Optional.empty(),
            Optional.empty(),
            true,
            emptyList())
    private val unpinnedHandle = DucklakeTableHandle("main", "t", 1L, 5L, snapshotPinned = false)
    private val pinnedHandle = DucklakeTableHandle("main", "t", 1L, 5L, snapshotPinned = true)
    private val writeCodec = JsonCodec.jsonCodec(DucklakeWriteFragment::class.java)
    private val deleteCodec = JsonCodec.jsonCodec(DucklakeDeleteFragment::class.java)

    private fun writableHandle() = DucklakeWritableTableHandle(
            "main",
            "t",
            1L,
            listOf(columnHandle),
            listOf(DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "int32", true, null)),
            "memory:///table",
            Optional.empty(),
            DucklakeTemporalPartitionEncoding.CALENDAR,
            "parquet")

    private fun mergeHandle(target: DucklakeTableHandle) = DucklakeMergeTableHandle(target, writableHandle(), emptyList())

    private fun mutatingOperations(targetHandle: DucklakeTableHandle): Map<String, (DucklakeMetadata, ConnectorSession) -> Unit> =
            linkedMapOf(
                    // Stats (ANALYZE)
                    "getStatisticsCollectionMetadata" to { m, s -> m.getStatisticsCollectionMetadata(s, targetHandle, emptyMap()) },
                    "beginStatisticsCollection" to { m, s -> m.beginStatisticsCollection(s, targetHandle) },
                    "finishStatisticsCollection" to { m, s -> m.finishStatisticsCollection(s, targetHandle, emptyList()) },
                    // Schema DDL
                    "createSchema" to { m, s -> m.createSchema(s, "s2", emptyMap(), principal) },
                    "dropSchema" to { m, s -> m.dropSchema(s, "main", false) },
                    "renameSchema" to { m, s -> m.renameSchema(s, "main", "s2") },
                    // Table DDL
                    "createTable" to { m, s -> m.createTable(s, tableMetadata, SaveMode.FAIL) },
                    "dropTable" to { m, s -> m.dropTable(s, targetHandle) },
                    "truncateTable" to { m, s -> m.truncateTable(s, targetHandle) },
                    "renameTable" to { m, s -> m.renameTable(s, targetHandle, newTableName) },
                    "setTableComment" to { m, s -> m.setTableComment(s, targetHandle, Optional.of("c")) },
                    "setColumnComment" to { m, s -> m.setColumnComment(s, targetHandle, columnHandle, Optional.of("c")) },
                    "addColumn" to { m, s -> m.addColumn(s, targetHandle, columnMetadata, ColumnPosition.Last()) },
                    "dropColumn" to { m, s -> m.dropColumn(s, targetHandle, columnHandle) },
                    "renameColumn" to { m, s -> m.renameColumn(s, targetHandle, columnHandle, "id2") },
                    "setColumnType" to { m, s -> m.setColumnType(s, targetHandle, columnHandle, BIGINT) },
                    "setFieldType" to { m, s -> m.setFieldType(s, targetHandle, listOf("s", "f"), BIGINT) },
                    "addField" to { m, s -> m.addField(s, targetHandle, listOf("s"), "f2", INTEGER, false) },
                    "dropField" to { m, s -> m.dropField(s, targetHandle, columnHandle, listOf("f")) },
                    // DML
                    "beginInsert" to { m, s -> m.beginInsert(s, targetHandle, listOf(columnHandle), RetryMode.NO_RETRIES) },
                    "finishInsert" to { m, s -> m.finishInsert(s, writableHandle(), emptyList(), emptyList(), emptyList()) },
                    "beginCreateTable" to { m, s -> m.beginCreateTable(s, tableMetadata, Optional.empty(), RetryMode.NO_RETRIES, false) },
                    "finishCreateTable" to { m, s -> m.finishCreateTable(s, writableHandle(), emptyList(), emptyList()) },
                    "getRowChangeParadigm" to { m, s -> m.getRowChangeParadigm(s, targetHandle) },
                    "getMergeRowIdColumnHandle" to { m, s -> m.getMergeRowIdColumnHandle(s, targetHandle) },
                    "getUpdateLayout" to { m, s -> m.getUpdateLayout(s, targetHandle) },
                    "beginMerge" to { m, s -> m.beginMerge(s, targetHandle, emptyMap(), RetryMode.NO_RETRIES) },
                    "finishMerge" to { m, s -> m.finishMerge(s, mergeHandle(targetHandle), emptyList(), emptyList(), emptyList()) },
                    // View DDL
                    "createView" to { m, s -> m.createView(s, viewName, viewDefinition, emptyMap(), false) },
                    "renameView" to { m, s -> m.renameView(s, viewName, newViewName) },
                    "setViewComment" to { m, s -> m.setViewComment(s, viewName, Optional.of("vc")) },
                    "setViewColumnComment" to { m, s -> m.setViewColumnComment(s, viewName, "id", Optional.of("vcc")) },
                    "dropView" to { m, s -> m.dropView(s, viewName) })

    private val handleTargetedOperations: Set<String> = setOf(
            "getStatisticsCollectionMetadata",
            "beginStatisticsCollection",
            "finishStatisticsCollection",
            "dropTable",
            "truncateTable",
            "renameTable",
            "setTableComment",
            "setColumnComment",
            "addColumn",
            "dropColumn",
            "renameColumn",
            "setColumnType",
            "setFieldType",
            "addField",
            "dropField",
            "beginInsert",
            "getRowChangeParadigm",
            "getMergeRowIdColumnHandle",
            "getUpdateLayout",
            "beginMerge",
            "finishMerge")

    private val readOnlySpiMethods: Set<String> = setOf(
            // These callbacks manage the process-local read budget and cancellation controls only.
            "beginQuery",
            "cleanupQuery",
            "listSchemaNames",
            "getTableHandle",
            "getTableMetadata",
            "getTableProperties",
            "listTables",
            "getColumnHandles",
            "getColumnMetadata",
            "getTableStatistics",
            "applyTableFunction",
            "applyFilter",
            "listTableColumns",
            "getSupportedType",
            "listViews",
            "isView",
            "getView",
            "getViews")

    @Test
    fun everyConnectorMetadataOverrideIsClassifiedAndGuarded() {
        val spiMethodNames = ConnectorMetadata::class.java.methods.map { it.name }.toSet()
        val implementedSpiMethods = (DucklakeMetadata::class.java.declaredMethods.toList() +
                DucklakeMetadataSpi::class.java.declaredMethods.toList())
                .filter { Modifier.isPublic(it.modifiers) && !it.isSynthetic && !it.isBridge }
                .map { it.name }
                .filter { it in spiMethodNames }
                .toSet()

        val testedMutations = mutatingOperations(unpinnedHandle).keys
        assertThat(implementedSpiMethods - readOnlySpiMethods - testedMutations)
                .`as`("Unclassified ConnectorMetadata overrides must be added to either readOnlySpiMethods or mutatingOperations")
                .isEmpty()
        assertThat(testedMutations.intersect(readOnlySpiMethods)).isEmpty()
    }

    @Test
    fun allMutatingConnectorMetadataEntryPointsRefuseSessionAndCatalogPinsWithoutTouchingCatalog() {
        val catalogCalls = AtomicInteger(0)
        val catalog = failOnAnyCatalogCall(catalogCalls)

        val scenarios = listOf(
                PinScenario("session-id", DucklakeSnapshotResolver(catalog, null, null),
                        testingDucklakeSession(mapOf(READ_SNAPSHOT_ID to 5L)), READ_SNAPSHOT_ID),
                PinScenario("session-ts", DucklakeSnapshotResolver(catalog, null, null),
                        testingDucklakeSession(mapOf(READ_SNAPSHOT_TIMESTAMP to snapshotTime.toString())), READ_SNAPSHOT_TIMESTAMP),
                PinScenario("catalog-id", DucklakeSnapshotResolver(catalog, 5L, null),
                        testingDucklakeSession(), "default-snapshot-id"),
                PinScenario("catalog-ts", DucklakeSnapshotResolver(catalog, null, snapshotTime),
                        testingDucklakeSession(), "default-snapshot-timestamp"))

        for (scenario in scenarios) {
            val metadata = newMetadata(catalog, scenario.resolver)
            for ((name, op) in mutatingOperations(unpinnedHandle)) {
                assertThatThrownBy { op(metadata, scenario.session) }
                        .`as`("${scenario.label} must refuse $name")
                        .isInstanceOf(TrinoException::class.java)
                        .satisfies({ error ->
                            val trinoError = error as TrinoException
                            assertThat(trinoError.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                            assertThat(trinoError.message).contains(scenario.expectedToken)
                        })
            }
        }
        assertThat(catalogCalls.get()).isZero()
    }

    @Test
    fun allHandleTargetedMutationsRefuseSnapshotPinnedTargetHandleEvenInUnpinnedSession() {
        val catalogCalls = AtomicInteger(0)
        val catalog = failOnAnyCatalogCall(catalogCalls)
        val metadata = newMetadata(catalog, DucklakeSnapshotResolver(catalog, null, null))
        val unpinnedSession = testingDucklakeSession()

        for ((name, op) in mutatingOperations(pinnedHandle).filterKeys { it in handleTargetedOperations }) {
            assertThatThrownBy { op(metadata, unpinnedSession) }
                    .`as`("Pinned target handle must be refused by $name")
                    .isInstanceOf(TrinoException::class.java)
                    .satisfies({ error ->
                        val trinoError = error as TrinoException
                        assertThat(trinoError.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                        assertThat(trinoError.message).contains("snapshot-pinned table handle")
                    })
        }
        assertThat(catalogCalls.get()).isZero()
    }

    @Test
    fun getTableHandleMarksOnlyExplicitVersionOrUserPinAsSnapshotPinnedAndFilterPushdownPreservesIt() {
        val table = DucklakeTable(1L, UUID.randomUUID(), 1L, null, 1L, "t", "t/", true)
        val catalog = readStubCatalog(table)
        val unpinnedSession = testingDucklakeSession()
        val sessionPinned = testingDucklakeSession(mapOf(READ_SNAPSHOT_ID to 5L))
        val version = ConnectorTableVersion(PointerType.TARGET_ID, BIGINT, 5L)

        // Unpinned session & catalog -> snapshotPinned = false.
        val unpinnedMeta = newMetadata(catalog, DucklakeSnapshotResolver(catalog, null, null))
        val regular = unpinnedMeta.getTableHandle(unpinnedSession, tableName, Optional.empty(), Optional.empty()) as DucklakeTableHandle
        assertThat(regular.snapshotPinned).isFalse()

        // Internal format-1.1 transaction pin is distinct from a user pin -> snapshotPinned = false.
        val internal11Meta = newMetadata(catalog, DucklakeSnapshotResolver(catalog, null, null, pinCurrentSnapshot = true))
        val internal11 = internal11Meta.getTableHandle(unpinnedSession, tableName, Optional.empty(), Optional.empty()) as DucklakeTableHandle
        assertThat(internal11.snapshotPinned).isFalse()

        // Explicit FOR VERSION AS OF -> snapshotPinned = true, preserved across filter pushdown.
        val explicitVersion = unpinnedMeta.getTableHandle(unpinnedSession, tableName, Optional.of(version), Optional.empty()) as DucklakeTableHandle
        assertThat(explicitVersion.snapshotPinned).isTrue()
        val filtered = unpinnedMeta.applyFilter(
                unpinnedSession,
                explicitVersion,
                Constraint(TupleDomain.withColumnDomains(mapOf(columnHandle to Domain.singleValue(INTEGER, 1L)))))
                .orElseThrow().handle as DucklakeTableHandle
        assertThat(filtered.snapshotPinned).isTrue()

        // User session pin -> snapshotPinned = true.
        val fromSessionPin = unpinnedMeta.getTableHandle(sessionPinned, tableName, Optional.empty(), Optional.empty()) as DucklakeTableHandle
        assertThat(fromSessionPin.snapshotPinned).isTrue()

        // User catalog pin -> snapshotPinned = true.
        val catalogPinnedMeta = newMetadata(catalog, DucklakeSnapshotResolver(catalog, 5L, null))
        val fromCatalogPin = catalogPinnedMeta.getTableHandle(unpinnedSession, tableName, Optional.empty(), Optional.empty()) as DucklakeTableHandle
        assertThat(fromCatalogPin.snapshotPinned).isTrue()
    }

    @Test
    fun unpinnedFinishInsertAndFinishMergeAllowTimeTravelSourceTableHandles() {
        val commits = mutableListOf<String>()
        val catalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, _ ->
            when (method.name) {
                "commitInsert" -> {
                    commits += method.name
                    6L
                }
                else -> error("Unexpected catalog call ${method.name}")
            }
        } as DucklakeCatalog
        val metadata = newMetadata(catalog, DucklakeSnapshotResolver(catalog, null, null))
        val unpinnedSession = testingDucklakeSession()
        val insertFragment = DucklakeWriteFragment("ducklake-ok.parquet", 10L, 4L, 1L, emptyList())
        val insertJson = writeCodec.toJson(insertFragment)
        val insertSlice = utf8Slice(insertJson)

        metadata.finishInsert(unpinnedSession, writableHandle(), listOf(pinnedHandle), listOf(insertSlice), emptyList())
        metadata.finishMerge(
                unpinnedSession,
                mergeHandle(unpinnedHandle),
                listOf(pinnedHandle),
                listOf(DucklakeMergeFragment(DucklakeMergeFragment.Kind.INSERT, insertJson).toSlice()),
                emptyList())

        assertThat(commits).containsExactly("commitInsert", "commitInsert")
    }

    @Test
    fun guardWritableRefusesAllSixProcedureInvocationsUnderPinsAndAllowsUnpinnedOrInternal11Pin() {
        val catalog = failOnAnyCatalogCall(AtomicInteger(0))
        val invoked = AtomicInteger(0)
        val target = DummyProcedureTarget(invoked)
        val procedures = listOf(
                DucklakeProcedureSupport.systemProcedure("add_files", emptyList(), target, "run"),
                DucklakeProcedureSupport.systemProcedure("flush_inlined_data", emptyList(), target, "run"),
                DucklakeProcedureSupport.systemProcedure("remove_orphan_files", emptyList(), target, "run"),
                DucklakeProcedureSupport.systemProcedure("expire_snapshots", emptyList(), target, "run"),
                DucklakeProcedureSupport.systemProcedure("cleanup_old_files", emptyList(), target, "run"),
                DucklakeProcedureSupport.systemProcedure("rewrite_data_files", emptyList(), target, "run"))

        val pinnedScenarios = listOf(
                PinScenario("session-id", DucklakeSnapshotResolver(catalog, null, null),
                        testingDucklakeSession(mapOf(READ_SNAPSHOT_ID to 5L)), READ_SNAPSHOT_ID),
                PinScenario("session-ts", DucklakeSnapshotResolver(catalog, null, null),
                        testingDucklakeSession(mapOf(READ_SNAPSHOT_TIMESTAMP to snapshotTime.toString())), READ_SNAPSHOT_TIMESTAMP),
                PinScenario("catalog-id", DucklakeSnapshotResolver(catalog, 5L, null),
                        testingDucklakeSession(), "default-snapshot-id"),
                PinScenario("catalog-ts", DucklakeSnapshotResolver(catalog, null, snapshotTime),
                        testingDucklakeSession(), "default-snapshot-timestamp"))

        for (scenario in pinnedScenarios) {
            for (procedure in procedures) {
                val guarded = DucklakeProcedureSupport.guardWritable(procedure, scenario.resolver)
                assertThatThrownBy { guarded.methodHandle.invoke(scenario.session) }
                        .`as`("${scenario.label} must refuse procedure ${procedure.name}")
                        .isInstanceOf(TrinoException::class.java)
                        .satisfies({ error ->
                            val trinoError = error as TrinoException
                            assertThat(trinoError.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                            assertThat(trinoError.message).contains(scenario.expectedToken)
                        })
            }
        }
        assertThat(invoked.get()).isZero()

        // Unpinned and internal-1.1-pin resolvers allow procedure invocation (1.1 connector hides procedures separately).
        val unpinnedSession = testingDucklakeSession()
        for (resolver in listOf(
                DucklakeSnapshotResolver(catalog, null, null),
                DucklakeSnapshotResolver(catalog, null, null, pinCurrentSnapshot = true))) {
            for (procedure in procedures) {
                DucklakeProcedureSupport.guardWritable(procedure, resolver).methodHandle.invoke(unpinnedSession)
            }
        }
        assertThat(invoked.get()).isEqualTo(procedures.size * 2)
    }

    @Test
    fun pageSinkProviderRefusesPinnedSessionsCatalogsAndMergeTargetsBeforeFileSystemAccess() {
        val fsCalls = AtomicInteger(0)
        val failOnFileSystem = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem {
                fsCalls.incrementAndGet()
                error("Worker SPI must reject pinned writes before creating a filesystem")
            }
        }
        val tx = DucklakeTransactionHandle()
        val sinkId = ConnectorPageSinkId { 0L }
        val outputHandle: ConnectorOutputTableHandle = writableHandle()
        val insertHandle: ConnectorInsertTableHandle = writableHandle()
        val unpinnedMerge = mergeHandle(unpinnedHandle)
        val pinnedMerge = mergeHandle(pinnedHandle)

        val scenarios = listOf(
                WorkerPinScenario("session-id", DucklakeConfig(),
                        testingDucklakeSession(mapOf(READ_SNAPSHOT_ID to 5L)), READ_SNAPSHOT_ID),
                WorkerPinScenario("session-ts", DucklakeConfig(),
                        testingDucklakeSession(mapOf(READ_SNAPSHOT_TIMESTAMP to snapshotTime.toString())), READ_SNAPSHOT_TIMESTAMP),
                WorkerPinScenario("catalog-id", DucklakeConfig().setDefaultSnapshotId(5L),
                        testingDucklakeSession(), "default-snapshot-id"),
                WorkerPinScenario("catalog-ts", DucklakeConfig().setDefaultSnapshotTimestamp(snapshotTime.toString()),
                        testingDucklakeSession(), "default-snapshot-timestamp"),
                WorkerPinScenario("final-1.1", DucklakeConfig().setCatalogFormatVersion("1.1"),
                        testingDucklakeSession(), "read-only"))

        for (scenario in scenarios) {
            val provider = newPageSinkProvider(failOnFileSystem, scenario.config)
            assertWorkerPinRefused("${scenario.label} createPageSink(output)", scenario.expectedToken) {
                provider.createPageSink(tx, scenario.session, outputHandle, Optional.empty(), sinkId)
            }
            assertWorkerPinRefused("${scenario.label} createPageSink(insert)", scenario.expectedToken) {
                provider.createPageSink(tx, scenario.session, insertHandle, Optional.empty(), sinkId)
            }
            assertWorkerPinRefused("${scenario.label} createMergeSink", scenario.expectedToken) {
                testingCreateMergeSink(provider, tx, scenario.session, unpinnedMerge, sinkId)
            }
        }

        // Unpinned session & catalog must still reject a snapshot-pinned merge target handle before FS access.
        val unpinnedProvider = newPageSinkProvider(failOnFileSystem, DucklakeConfig())
        assertWorkerPinRefused("pinned merge target handle", "snapshot-pinned table handle") {
            testingCreateMergeSink(unpinnedProvider, tx, testingDucklakeSession(), pinnedMerge, sinkId)
        }

        assertThat(fsCalls.get()).isZero()
    }

    @Test
    fun pageSinkProviderAllowsUnpinnedOutputInsertAndMergeSinks() {
        val fsCalls = AtomicInteger(0)
        val memoryFs = MemoryFileSystem()
        val countingFsFactory = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem {
                fsCalls.incrementAndGet()
                return memoryFs
            }
        }
        val provider = newPageSinkProvider(countingFsFactory, DucklakeConfig())
        val tx = DucklakeTransactionHandle()
        val sinkId = ConnectorPageSinkId { 0L }
        val unpinnedSession = testingDucklakeSession()
        val outputHandle: ConnectorOutputTableHandle = writableHandle()
        val insertHandle: ConnectorInsertTableHandle = writableHandle()
        val merge = mergeHandle(unpinnedHandle)

        val outputSink = provider.createPageSink(tx, unpinnedSession, outputHandle, Optional.empty(), sinkId)
        outputSink.abort()
        val insertSink = provider.createPageSink(tx, unpinnedSession, insertHandle, Optional.empty(), sinkId)
        insertSink.abort()
        val mergeSink = testingCreateMergeSink(provider, tx, unpinnedSession, merge, sinkId)
        mergeSink.abort()

        assertThat(fsCalls.get()).isGreaterThanOrEqualTo(3)
    }

    private fun assertWorkerPinRefused(label: String, expectedToken: String, action: () -> Unit) {
        assertThatThrownBy(action)
                .`as`("$label must throw NOT_SUPPORTED")
                .isInstanceOf(TrinoException::class.java)
                .satisfies({ error ->
                    val trinoError = error as TrinoException
                    assertThat(trinoError.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                    assertThat(trinoError.message).contains(expectedToken)
                })
    }

    private fun newPageSinkProvider(
            fileSystemFactory: DucklakeFileSystemFactory,
            config: DucklakeConfig): DucklakePageSinkProvider {
        val indexer = PageIndexerFactory {
            object : PageIndexer {
                override fun indexPage(page: Page): IntArray = IntArray(page.positionCount) { it }
                override fun getMaxIndex(): Int = 1
            }
        }
        val sorter = Proxy.newProxyInstance(PageSorter::class.java.classLoader, arrayOf(PageSorter::class.java)) { _, _, _ ->
            error("unpartitioned sorter is not used")
        } as PageSorter
        return DucklakePageSinkProvider(
                fileSystemFactory,
                writeCodec,
                deleteCodec,
                ParquetWriterConfig(),
                ParquetReaderConfig(),
                FileFormatDataSourceStats(),
                NodeVersion("test"),
                indexer,
                sorter,
                config)
    }

    private fun newMetadata(catalog: DucklakeCatalog, resolver: DucklakeSnapshotResolver): DucklakeMetadata =
            DucklakeMetadata(
                    catalog,
                    DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                    resolver,
                    writeCodec,
                    deleteCodec,
                    DucklakePathResolver(catalog, DucklakeConfig()),
                    DucklakeTemporalPartitionEncoding.CALENDAR)

    private fun failOnAnyCatalogCall(counter: AtomicInteger): DucklakeCatalog =
            Proxy.newProxyInstance(
                    DucklakeCatalog::class.java.classLoader,
                    arrayOf(DucklakeCatalog::class.java)) { _, method, _ ->
                counter.incrementAndGet()
                error("Unexpected catalog call ${method.name} while mutation should have been refused")
            } as DucklakeCatalog

    private fun readStubCatalog(table: DucklakeTable): DucklakeCatalog =
            Proxy.newProxyInstance(
                    DucklakeCatalog::class.java.classLoader,
                    arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
                when (method.name) {
                    "readSession" -> (args[0] as Supplier<*>).get()
                    "queryReadSession" -> (args[1] as Supplier<*>).get()
                    "getCurrentSnapshotId" -> 5L
                    "getSnapshot" -> DucklakeSnapshot(5L, snapshotTime, 1L, 10L, 10L)
                    "getSnapshotAtOrBefore" -> DucklakeSnapshot(5L, snapshotTime, 1L, 10L, 10L)
                    "getTable" -> table
                    "isEncrypted" -> false
                    "getTableDataFileFormat" -> "parquet"
                    "getPartitionSpecs" -> emptyList<DucklakePartitionSpec>()
                    "getTableColumns" -> listOf(DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "int32", true, null))
                    "getAllColumnsWithParentage" -> listOf(DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "int32", true, null))
                    else -> error("Unexpected catalog call ${method.name}")
                }
            } as DucklakeCatalog

    private data class PinScenario(
            val label: String,
            val resolver: DucklakeSnapshotResolver,
            val session: ConnectorSession,
            val expectedToken: String)

    private data class WorkerPinScenario(
            val label: String,
            val config: DucklakeConfig,
            val session: ConnectorSession,
            val expectedToken: String)

    class DummyProcedureTarget(private val count: AtomicInteger) {
        @Suppress("unused")
        fun run(@Suppress("UNUSED_PARAMETER") session: ConnectorSession) {
            count.incrementAndGet()
        }
    }
}
