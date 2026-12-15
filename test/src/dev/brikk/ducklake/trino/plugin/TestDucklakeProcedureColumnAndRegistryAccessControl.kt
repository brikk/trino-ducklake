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
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import dev.brikk.ducklake.catalog.DucklakeInlinedDataInfo
import dev.brikk.ducklake.catalog.DucklakeInlinedDataTableRegistration
import dev.brikk.ducklake.catalog.DucklakeInlinedFileDelete
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.catalog.TransactionConflictException
import io.trino.Session
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.plugin.base.security.FileBasedSystemAccessControl
import io.trino.plugin.base.security.ForwardingSystemAccessControl
import io.trino.plugin.base.security.testing.TestingSystemAccessControlContext
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.NodeVersion
import io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT
import io.trino.spi.TrinoException
import io.trino.spi.connector.CatalogSchemaTableName
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorSecurityContext
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.security.AccessDeniedException
import io.trino.spi.security.ConnectorIdentity
import io.trino.spi.security.Identity
import io.trino.spi.security.SystemAccessControl
import io.trino.spi.security.SystemSecurityContext
import io.trino.testing.QueryRunner
import io.trino.testing.TestingSession.testSessionBuilder
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.jooq.Configuration
import org.jooq.ExecuteContext
import org.jooq.ExecuteListener
import org.jooq.ExecuteListenerProvider
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.sql.DriverManager
import java.util.Collections
import java.util.Optional
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Supplier

/**
 * Column-level UPDATE, bounded inline-registry identity, mixed-case/collision normalization, and
 * fail-before-I/O regressions for table-scoped RV-02 procedure authorization.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeProcedureColumnAndRegistryAccessControl : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "procedure-column-registry-acl"

    override fun createQueryRunner(): QueryRunner {
        val rulesFile = Files.createTempFile("ducklake-proc-col-acl-", ".json")
        rulesFile.toFile().deleteOnExit()
        Files.writeString(rulesFile, RULES_JSON)
        val basePolicy = FileBasedSystemAccessControl.Factory().create(
                mapOf("security.config-file" to rulesFile.toAbsolutePath().toString()),
                TestingSystemAccessControlContext())
        val columnRestrictedPolicy = object : ForwardingSystemAccessControl() {
            override fun delegate(): SystemAccessControl = basePolicy

            override fun checkCanUpdateTableColumns(
                    context: SystemSecurityContext,
                    table: CatalogSchemaTableName,
                    branch: Optional<String>,
                    columns: Set<String>,
            ) {
                super.checkCanUpdateTableColumns(context, table, branch, columns)
                if (context.identity.user == "col_writer" &&
                        columns.any { it == "secret" || it == "old_secret" }) {
                    AccessDeniedException.denyUpdateTableColumns(table.toString(), branch, columns)
                }
            }
        }
        return DucklakeQueryRunner.builder()
                .setSystemAccessControl(columnRestrictedPolicy)
                .useIsolatedCatalog(isolatedCatalogName())
                .addConnectorProperty("ducklake.read.max-physical-rows", "2")
                .build()
    }

    private fun sessionFor(user: String): Session =
        testSessionBuilder()
                .setIdentity(Identity.ofUser(user))
                .setCatalog("ducklake")
                .setSchema("test_schema")
                .build()

    @Test
    fun sqlColumnPolicyRejectsDeniedTableBeforeRowBudgetAndBulkFlushesAuthorizedPeer() {
        val admin = sessionFor("admin")
        val writer = sessionFor("col_writer")
        val deniedBig = "col_denied_big"
        val allowedPeer = "col_allowed_peer"
        try {
            computeActual(admin, "CREATE TABLE test_schema.$deniedBig (id INTEGER, secret VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$allowedPeer (id INTEGER, label VARCHAR)")

            writeInlinedRows(deniedBig, "(1, 's1'), (2, 's2'), (3, 's3')")
            writeInlinedRows(allowedPeer, "(10, 'ok1'), (20, 'ok2')")

            // Explicit call fails with Access Denied — NOT the row-budget error (3 > 2).
            assertThatThrownBy {
                computeActual(writer,
                        "CALL ducklake.system.flush_inlined_data(" +
                                "schema_name => 'test_schema', table_name => '$deniedBig')")
            }.hasMessageContaining("Access Denied")
            assertRowsStayedInlined(deniedBig, 3L)

            // Bulk schema flush skips over-budget deniedBig and flushes allowedPeer.
            computeActual(writer, "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema')")
            assertRowsStayedInlined(deniedBig, 3L)
            assertRowsWrittenToParquet(allowedPeer)
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$allowedPeer")).isEqualTo(2L)

            // Re-inline into allowedPeer and verify catalog-wide bulk flush skips deniedBig too.
            writeInlinedRows(allowedPeer, "(30, 'ok3')")
            computeActual(writer, "CALL ducklake.system.flush_inlined_data()")
            assertRowsStayedInlined(deniedBig, 3L)
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$allowedPeer")).isEqualTo(3L)
        }
        finally {
            tryDropAsAdmin("test_schema.$deniedBig")
            tryDropAsAdmin("test_schema.$allowedPeer")
        }
    }

    @Test
    fun inlineRegistryAuthorizesHistoricalDroppedRenamedAndExpiredColumnsWithoutPhysicalProbes() {
        val admin = sessionFor("admin")
        val deniedCurrent = "reg_denied_current"
        val deniedDropped = "reg_denied_dropped"
        val renamedBefore = "reg_rename_before"
        val renamedAfter = "reg_rename_after"
        val expiredDenied = "reg_expired_denied"
        val allowedPeer = "reg_allowed_peer"
        try {
            computeActual(admin, "CREATE TABLE test_schema.$deniedCurrent (id INTEGER, secret VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$deniedDropped (id INTEGER, old_secret VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$renamedBefore (id INTEGER, old_secret VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$expiredDenied (id INTEGER, old_secret VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$allowedPeer (id INTEGER, label VARCHAR)")

            // Exceed row budget (2) on all denied tables; keep allowedPeer within budget.
            writeInlinedRows(deniedCurrent, "(1, 'a'), (2, 'b'), (3, 'c')")
            writeInlinedRows(deniedDropped, "(1, 'd1'), (2, 'd2'), (3, 'd3')")
            computeActual(admin, "ALTER TABLE test_schema.$deniedDropped DROP COLUMN old_secret")

            writeInlinedRows(renamedBefore, "(1, 'r1'), (2, 'r2'), (3, 'r3')")
            computeActual(admin, "ALTER TABLE test_schema.$renamedBefore DROP COLUMN old_secret")
            computeActual(admin, "ALTER TABLE test_schema.$renamedBefore RENAME TO $renamedAfter")

            writeInlinedRows(expiredDenied, "(1, 'e1'), (2, 'e2'), (3, 'e3')")
            val isolated = getIsolatedCatalog()
            val config = testConfig(isolated, readMaxRows = 2)
            val preDropSnapshots: Set<Long>
            JdbcDucklakeCatalog(config.toCatalogConfig()).use { setupCatalog ->
                val snap = setupCatalog.currentSnapshotId
                val table = setupCatalog.getTable("test_schema", expiredDenied, snap)!!
                preDropSnapshots = setupCatalog.listSnapshots()
                        .map { it.snapshotId }
                        .filter { it in table.beginSnapshot..snap }
                        .toSet()
            }
            computeActual(admin, "ALTER TABLE test_schema.$expiredDenied DROP COLUMN old_secret")
            JdbcDucklakeCatalog(config.toCatalogConfig()).use { setupCatalog ->
                val expirable = setupCatalog.listExpirableSnapshots(null, preDropSnapshots)
                assertThat(expirable).containsAll(preDropSnapshots)
                setupCatalog.expireSnapshots(expirable.toSet())
            }
            writeInlinedRows(allowedPeer, "(10, 'ok1'), (20, 'ok2')")

            // Mark historical old_secret with unsupported type time_ns so premature type conversion throws NOT_SUPPORTED.
            DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
                for (tbl in listOf(deniedDropped, renamedAfter, expiredDenied)) {
                    conn.prepareStatement(
                            "UPDATE ducklake_column SET column_type = 'time_ns' " +
                                    "WHERE column_name = 'old_secret' AND table_id = (" +
                                    "SELECT table_id FROM ducklake_table WHERE table_name = ? AND end_snapshot IS NULL)")
                            .use { ps ->
                                ps.setString(1, tbl)
                                assertThat(ps.executeUpdate()).isEqualTo(1)
                            }
                }
            }

            val tracedSql = Collections.synchronizedList(mutableListOf<String>())
            val countCalls = ConcurrentHashMap<Long, AtomicInteger>()
            val changeCalls = ConcurrentHashMap<Long, AtomicInteger>()
            val deleteCalls = ConcurrentHashMap<Long, AtomicInteger>()
            JdbcDucklakeCatalog(config.toCatalogConfig()).use { rawCatalog ->
                attachJooqStatementTracer(rawCatalog, tracedSql)

                val deniedTables = listOf(deniedCurrent, deniedDropped, renamedAfter, expiredDenied)
                val deniedIds = deniedTables.associateWith {
                    rawCatalog.getTable("test_schema", it, rawCatalog.currentSnapshotId)!!.tableId
                }
                val peerId = rawCatalog.getTable("test_schema", allowedPeer, rawCatalog.currentSnapshotId)!!.tableId

                val spyCatalog = object : DucklakeCatalog by rawCatalog, DucklakeInlineRegistrationSource {
                    override fun listSnapshots(): List<DucklakeSnapshot> =
                        throw AssertionError("flush_inlined_data must not call unbounded listSnapshots()")

                    override fun getInlinedDataInfos(tableId: Long, snapshotId: Long): List<DucklakeInlinedDataInfo> =
                        throw AssertionError("flush_inlined_data must use bounded registry pages, not getInlinedDataInfos()")

                    override fun listInlinedDataTableRegistrationsPage(
                            tableId: Long,
                            snapshotId: Long,
                            afterSchemaVersion: Long?,
                            limit: Int,
                    ): List<DucklakeInlinedDataTableRegistration> =
                        rawCatalog.listInlinedDataTableRegistrationsPage(tableId, snapshotId, afterSchemaVersion, limit)

                    override fun countInlinedRows(tableId: Long, schemaVersion: Long, snapshotId: Long): Long {
                        countCalls.computeIfAbsent(tableId) { AtomicInteger() }.incrementAndGet()
                        return rawCatalog.countInlinedRows(tableId, schemaVersion, snapshotId)
                    }

                    override fun getInlinedChangesBetween(
                            tableId: Long,
                            schemaVersion: Long,
                            startSnapshot: Long,
                            endSnapshot: Long,
                            columnIds: List<Long>,
                    ): List<DucklakeInlinedChangeRow> {
                        changeCalls.computeIfAbsent(tableId) { AtomicInteger() }.incrementAndGet()
                        return rawCatalog.getInlinedChangesBetween(tableId, schemaVersion, startSnapshot, endSnapshot, columnIds)
                    }

                    override fun getInlinedChangesBetweenDecoded(
                            tableId: Long,
                            schemaVersion: Long,
                            startSnapshot: Long,
                            endSnapshot: Long,
                            columnIds: List<Long>,
                    ): List<DucklakeInlinedChangeRow> {
                        changeCalls.computeIfAbsent(tableId) { AtomicInteger() }.incrementAndGet()
                        return rawCatalog.getInlinedChangesBetweenDecoded(tableId, schemaVersion, startSnapshot, endSnapshot, columnIds)
                    }

                    override fun getInlinedFileDeletesBetween(
                            tableId: Long,
                            startSnapshot: Long,
                            endSnapshot: Long,
                    ): List<DucklakeInlinedFileDelete> {
                        deleteCalls.computeIfAbsent(tableId) { AtomicInteger() }.incrementAndGet()
                        return rawCatalog.getInlinedFileDeletesBetween(tableId, startSnapshot, endSnapshot)
                    }
                }

                val allowedSet = (deniedTables + allowedPeer).toSet()
                val columnPolicy = object : AllowAllAccessControl() {
                    override fun checkCanUpdateTableColumns(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                            branch: Optional<String>,
                            columns: Set<String>,
                    ) {
                        if (tableName.tableName !in allowedSet) {
                            AccessDeniedException.denyUpdateTableColumns(tableName.toString(), branch, columns)
                        }
                        if ("secret" in columns || "old_secret" in columns) {
                            AccessDeniedException.denyUpdateTableColumns(tableName.toString(), branch, columns)
                        }
                    }
                }

                val noStorage = object : DucklakeFileSystemFactory {
                    override fun create(identity: ConnectorIdentity) =
                        throw AssertionError("denied explicit flush must not touch storage")
                }
                val explicitProc = DucklakeFlushInlinedDataProcedure(
                        spyCatalog, noStorage, DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                        DucklakePathResolver(spyCatalog, config), ParquetReaderConfig(),
                        FileFormatDataSourceStats(), NodeVersion("test"), config)

                for (tbl in deniedTables) {
                    tracedSql.clear()
                    assertThatThrownBy {
                        explicitProc.flushInlinedData(SESSION, columnPolicy, "test_schema", tbl)
                    }.isInstanceOf(AccessDeniedException::class.java)

                    val physicalInlineSql = tracedSql.filter {
                        it.contains("ducklake_inlined_data_", ignoreCase = true) &&
                                !it.contains("ducklake_inlined_data_tables", ignoreCase = true)
                    }
                    assertThat(physicalInlineSql)
                            .`as`("explicit denied flush for %s must not probe physical inline tables; traced=%s", tbl, tracedSql)
                            .isEmpty()
                }

                // Bulk schema flush skips all 4 denied tables with zero physical probes and flushes allowedPeer.
                tracedSql.clear()
                val bulkProc = DucklakeFlushInlinedDataProcedure(
                        spyCatalog, localFsFactory(isolated), DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                        DucklakePathResolver(spyCatalog, config), ParquetReaderConfig(),
                        FileFormatDataSourceStats(), NodeVersion("test"), config)
                bulkProc.flushInlinedData(SESSION, columnPolicy, "test_schema", null)

                for ((tbl, id) in deniedIds) {
                    assertThat(countCalls[id]?.get() ?: 0).`as`("countInlinedRows for %s", tbl).isZero()
                    assertThat(changeCalls[id]?.get() ?: 0).`as`("getInlinedChangesBetween for %s", tbl).isZero()
                    assertThat(deleteCalls[id]?.get() ?: 0).`as`("getInlinedFileDeletesBetween for %s", tbl).isZero()
                    assertThat(tracedSql.filter { it.contains("ducklake_inlined_data_${id}_", ignoreCase = true) })
                            .`as`("bulk flush must not probe physical inline table for %s", tbl)
                            .isEmpty()
                }
                assertThat(countCalls[peerId]?.get() ?: 0).isGreaterThan(0)
                assertThat(changeCalls[peerId]?.get() ?: 0).isGreaterThan(0)
                assertThat(tracedSql.any { it.contains("ducklake_inlined_data_${peerId}_", ignoreCase = true) }).isTrue()
            }

            assertRowsStayedInlined(deniedCurrent, 3L)
            assertRowsStayedInlined(deniedDropped, 3L)
            assertRowsStayedInlined(renamedAfter, 3L)
            assertRowsStayedInlined(expiredDenied, 3L)
            assertRowsWrittenToParquet(allowedPeer)
        }
        finally {
            for (tbl in listOf(deniedCurrent, deniedDropped, renamedBefore, renamedAfter, expiredDenied, allowedPeer)) {
                tryDropAsAdmin("test_schema.$tbl")
            }
        }
    }

    @Test
    fun caseSensitiveUpdatePolicyCatchesMixedCaseHistoricalFlushAndCurrentRewriteBeforeDataReads() {
        val flushMixed = "mixed_case_hist_flush"
        val flushPeer = "mixed_case_flush_peer"
        val rewriteMixed = "mixed_case_cur_rewrite"
        try {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 1000)")
                    st.execute("CREATE TABLE ducklake_db.test_schema.$flushMixed (id INTEGER, \"Old_Secret\" VARCHAR)")
                    st.execute("INSERT INTO ducklake_db.test_schema.$flushMixed VALUES (1, 's1'), (2, 's2'), (3, 's3')")
                    st.execute("ALTER TABLE ducklake_db.test_schema.$flushMixed DROP COLUMN \"Old_Secret\"")

                    st.execute("CREATE TABLE ducklake_db.test_schema.$flushPeer (id INTEGER, label VARCHAR)")
                    st.execute("INSERT INTO ducklake_db.test_schema.$flushPeer VALUES (10, 'ok1'), (20, 'ok2')")

                    st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0)")
                    st.execute("CREATE TABLE ducklake_db.test_schema.$rewriteMixed (id INTEGER, \"Old_Secret\" VARCHAR)")
                    st.execute("INSERT INTO ducklake_db.test_schema.$rewriteMixed VALUES (1, 'a')")
                    st.execute("INSERT INTO ducklake_db.test_schema.$rewriteMixed VALUES (2, 'b')")
                }
            }

            val isolated = getIsolatedCatalog()
            val config = testConfig(isolated, readMaxRows = 2)
            val tracedSql = Collections.synchronizedList(mutableListOf<String>())
            JdbcDucklakeCatalog(config.toCatalogConfig()).use { rawCatalog ->
                attachJooqStatementTracer(rawCatalog, tracedSql)

                val flushTable = rawCatalog.getTable("test_schema", flushMixed, rawCatalog.currentSnapshotId)!!
                val peerTable = rawCatalog.getTable("test_schema", flushPeer, rawCatalog.currentSnapshotId)!!
                val rewriteTable = rawCatalog.getTable("test_schema", rewriteMixed, rawCatalog.currentSnapshotId)!!
                assertThat(rawCatalog.getTableColumns(rewriteTable.tableId, rawCatalog.currentSnapshotId)
                        .map { it.columnName }).contains("Old_Secret")

                val caseSensitivePolicy = object : AllowAllAccessControl() {
                    override fun checkCanUpdateTableColumns(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                            branch: Optional<String>,
                            columns: Set<String>,
                    ) {
                        if (tableName.tableName !in setOf(flushMixed, flushPeer, rewriteMixed)) {
                            AccessDeniedException.denyUpdateTableColumns(tableName.toString(), branch, columns)
                        }
                        if ("old_secret" in columns) {
                            AccessDeniedException.denyUpdateTableColumns(tableName.toString(), branch, columns)
                        }
                    }
                }

                // 1. Historical mixed-case "Old_Secret" in explicit + bulk flush_inlined_data.
                val flushProc = DucklakeFlushInlinedDataProcedure(
                        rawCatalog, localFsFactory(isolated), DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                        DucklakePathResolver(rawCatalog, config), ParquetReaderConfig(),
                        FileFormatDataSourceStats(), NodeVersion("test"), config)

                tracedSql.clear()
                assertThatThrownBy {
                    flushProc.flushInlinedData(SESSION, caseSensitivePolicy, "test_schema", flushMixed)
                }.isInstanceOf(AccessDeniedException::class.java)
                val deniedInlinePrefix = "ducklake_inlined_data_${flushTable.tableId}_"
                assertThat(tracedSql.filter { it.contains(deniedInlinePrefix, ignoreCase = true) }).isEmpty()

                tracedSql.clear()
                flushProc.flushInlinedData(SESSION, caseSensitivePolicy, "test_schema", null)
                assertThat(tracedSql.filter { it.contains(deniedInlinePrefix, ignoreCase = true) }).isEmpty()
                assertThat(tracedSql.any { it.contains("ducklake_inlined_data_${peerTable.tableId}_", ignoreCase = true) })
                        .isTrue()

                // 2. Current mixed-case "Old_Secret" in rewrite_data_files denied BEFORE getDataFiles or storage I/O.
                val getDataFilesCalls = AtomicInteger(0)
                val spyRewriteCatalog = object : DucklakeCatalog by rawCatalog {
                    override fun getDataFiles(tableId: Long, snapshotId: Long): List<DucklakeDataFile> {
                        getDataFilesCalls.incrementAndGet()
                        return rawCatalog.getDataFiles(tableId, snapshotId)
                    }
                }
                val noStorage = object : DucklakeFileSystemFactory {
                    override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                        throw AssertionError("denied mixed-case rewrite must not touch storage")
                }
                val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
                val pathResolver = DucklakePathResolver(spyRewriteCatalog, config)
                val splitManager = DucklakeSplitManager(spyRewriteCatalog, config, pathResolver, NoopSplitAffinityProvider())
                val pageSourceFactory = DucklakePageSourceProviderFactory(
                        noStorage, FileFormatDataSourceStats(), ParquetReaderConfig(), spyRewriteCatalog, config, typeConverter)
                val rewriteProc = DucklakeRewriteDataFilesProcedure(
                        spyRewriteCatalog, noStorage, typeConverter, pathResolver,
                        splitManager, pageSourceFactory, NodeVersion("test"))

                assertThatThrownBy {
                    rewriteProc.rewriteDataFiles(SESSION, caseSensitivePolicy, "test_schema", rewriteMixed,
                            "100MB", "512MB", false, 0L)
                }.isInstanceOf(AccessDeniedException::class.java)
                assertThat(getDataFilesCalls.get())
                        .`as`("rewrite_data_files must check column UPDATE before calling getDataFiles")
                        .isZero()
            }

            assertRowsStayedInlined(flushMixed, 3L)
            assertRowsWrittenToParquet(flushPeer)
        }
        finally {
            tryDropAsAdmin("test_schema.$flushMixed")
            tryDropAsAdmin("test_schema.$flushPeer")
            tryDropAsAdmin("test_schema.$rewriteMixed")
        }
    }

    @Test
    fun boundedRegistryPagingSpansMultiplePagesAndRefusesOverflowAboveLimit() {
        val admin = sessionFor("admin")
        val pagedDenied = "paged_reg_denied"
        val pagedAllowed = "paged_reg_allowed"
        try {
            computeActual(admin, "CREATE TABLE test_schema.$pagedDenied (id INTEGER)")
            writeInlinedRows(pagedDenied, "(1)")
            computeActual(admin, "ALTER TABLE test_schema.$pagedDenied ADD COLUMN c2 VARCHAR")
            writeInlinedRows(pagedDenied, "(2, 'v2')")
            computeActual(admin, "ALTER TABLE test_schema.$pagedDenied ADD COLUMN old_secret VARCHAR")
            writeInlinedRows(pagedDenied, "(3, 'v3', 'classified')")
            computeActual(admin, "ALTER TABLE test_schema.$pagedDenied DROP COLUMN old_secret")

            computeActual(admin, "CREATE TABLE test_schema.$pagedAllowed (id INTEGER)")
            writeInlinedRows(pagedAllowed, "(10)")
            computeActual(admin, "ALTER TABLE test_schema.$pagedAllowed ADD COLUMN c2 VARCHAR")
            writeInlinedRows(pagedAllowed, "(20, 'a2')")
            computeActual(admin, "ALTER TABLE test_schema.$pagedAllowed ADD COLUMN c3 VARCHAR")
            writeInlinedRows(pagedAllowed, "(30, 'a3', 'b3')")

            val isolated = getIsolatedCatalog()
            val config = testConfig(isolated, readMaxRows = 100).setCleanupBatchSize(2)
            val pageCallsByTable = ConcurrentHashMap<Long, AtomicInteger>()

            JdbcDucklakeCatalog(config.toCatalogConfig()).use { rawCatalog ->
                val deniedId = rawCatalog.getTable("test_schema", pagedDenied, rawCatalog.currentSnapshotId)!!.tableId
                val allowedId = rawCatalog.getTable("test_schema", pagedAllowed, rawCatalog.currentSnapshotId)!!.tableId

                val pagedSpy = object : DucklakeCatalog by rawCatalog, DucklakeInlineRegistrationSource {
                    override fun listInlinedDataTableRegistrationsPage(
                            tableId: Long,
                            snapshotId: Long,
                            afterSchemaVersion: Long?,
                            limit: Int,
                    ): List<DucklakeInlinedDataTableRegistration> {
                        assertThat(limit).isLessThanOrEqualTo(2)
                        pageCallsByTable.computeIfAbsent(tableId) { AtomicInteger() }.incrementAndGet()
                        return rawCatalog.listInlinedDataTableRegistrationsPage(tableId, snapshotId, afterSchemaVersion, limit)
                    }
                }
                val policy = object : AllowAllAccessControl() {
                    override fun checkCanUpdateTableColumns(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                            branch: Optional<String>,
                            columns: Set<String>,
                    ) {
                        if (tableName.tableName !in setOf(pagedDenied, pagedAllowed)) {
                            AccessDeniedException.denyUpdateTableColumns(tableName.toString(), branch, columns)
                        }
                        if ("old_secret" in columns) {
                            AccessDeniedException.denyUpdateTableColumns(tableName.toString(), branch, columns)
                        }
                    }
                }
                val proc = DucklakeFlushInlinedDataProcedure(
                        pagedSpy, localFsFactory(isolated), DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                        DucklakePathResolver(pagedSpy, config), ParquetReaderConfig(),
                        FileFormatDataSourceStats(), NodeVersion("test"), config)

                // Denied column sits on page 2 (3rd schema version with batchSize=2).
                assertThatThrownBy {
                    proc.flushInlinedData(SESSION, policy, "test_schema", pagedDenied)
                }.isInstanceOf(AccessDeniedException::class.java)
                assertThat(pageCallsByTable[deniedId]?.get() ?: 0).isGreaterThanOrEqualTo(2)

                // Authorized peer flushes cleanly across 2+ pages.
                proc.flushInlinedData(SESSION, policy, "test_schema", pagedAllowed)
                assertThat(pageCallsByTable[allowedId]?.get() ?: 0).isGreaterThanOrEqualTo(2)
            }

            assertRowsStayedInlined(pagedDenied, 3L)
            assertRowsWrittenToParquet(pagedAllowed)

            // Verify MAX_INLINE_SCHEMA_VERSIONS overflow refusal before any row count or storage access.
            val overflowSchema = DucklakeSchema(1L, UUID(0, 1), 1L, null, "test_schema", "test_schema/", true)
            val overflowTable = DucklakeTable(10L, UUID(0, 2), 1L, null, 1L, "huge_versions", "huge/", true)
            val idCol = DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", true, null)
            val overflowCatalog = Proxy.newProxyInstance(
                    DucklakeCatalog::class.java.classLoader,
                    arrayOf(DucklakeCatalog::class.java, DucklakeInlineRegistrationSource::class.java)) { _, method, args ->
                when (method.name) {
                    "readSession" -> {
                    @Suppress("UNCHECKED_CAST")
                    (args[0] as Supplier<Any?>).get()
                }
                    "isEncrypted" -> false
                    "getCurrentSnapshotId" -> 5L
                    "getSchema" -> overflowSchema
                    "getTable" -> overflowTable
                    "getAllColumnsWithParentage" -> listOf(idCol)
                    "resolveSchemaVersionSnapshot" -> 1L
                    "listInlinedDataTableRegistrationsPage" -> {
                        val after = (args[2] as Long?) ?: 0L
                        val limit = args[3] as Int
                        (1..limit).map { offset ->
                            val sv = after + offset
                            DucklakeInlinedDataTableRegistration(10L, "ducklake_inlined_data_10_$sv", sv)
                        }
                    }
                    else -> throw AssertionError("Unexpected catalog call during overflow refusal: ${method.name}")
                }
            } as DucklakeCatalog
            val noStorage = object : DucklakeFileSystemFactory {
                override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                    throw AssertionError("overflow refusal must not touch storage")
            }
            val overflowConfig = DucklakeConfig().setDataPath("memory:///warehouse").setCleanupBatchSize(500)
            val overflowProc = DucklakeFlushInlinedDataProcedure(
                    overflowCatalog, noStorage, DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                    DucklakePathResolver(overflowCatalog, overflowConfig), ParquetReaderConfig(),
                    FileFormatDataSourceStats(), NodeVersion("test"), overflowConfig)
            assertTrinoExceptionThrownBy {
                overflowProc.flushInlinedData(SESSION, AllowAllAccessControl(), "test_schema", "huge_versions")
            }
                    .hasErrorCode(GENERIC_USER_ERROR)
                    .hasMessageContaining("${DucklakeFlushInlinedDataProcedure.MAX_INLINE_SCHEMA_VERSIONS}")
        }
        finally {
            tryDropAsAdmin("test_schema.$pagedDenied")
            tryDropAsAdmin("test_schema.$pagedAllowed")
        }
    }

    @Test
    fun collidingNormalizedColumnNamesAreRefusedExplicitlyAndSkippedInBulk() {
        val schema = DucklakeSchema(1L, UUID(0, 1), 1L, null, "main", "main/", true)
        val collidingTable = DucklakeTable(10L, UUID(0, 2), 1L, null, 1L, "t_collide", "t_collide/", true)
        val collidingColumns = listOf(
                DucklakeColumn(1L, 1L, null, 10L, 0L, "c_ä", "int32", true, null),
                DucklakeColumn(2L, 1L, null, 10L, 1L, "c_Ä", "int32", true, null))

        val catalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java, DucklakeInlineRegistrationSource::class.java)) { _, method, args ->
            val result: Any? = when (method.name) {
                "readSession" -> {
                    @Suppress("UNCHECKED_CAST")
                    (args[0] as Supplier<Any?>).get()
                }
                "isEncrypted" -> false
                "getCurrentSnapshotId" -> 1L
                "getSchema" -> schema
                "listSchemas" -> listOf(schema)
                "getTable" -> collidingTable
                "listTables" -> listOf(collidingTable)
                "getAllColumnsWithParentage" -> collidingColumns
                else -> throw AssertionError("Colliding column names must fail/skip before ${method.name}")
            }
            result
        } as DucklakeCatalog
        val noStorage = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                throw AssertionError("colliding column table must not touch storage")
        }
        val config = DucklakeConfig().setDataPath("memory:///warehouse")
        val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
        val pathResolver = DucklakePathResolver(catalog, config)
        val splitManager = DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
        val pageSourceFactory = DucklakePageSourceProviderFactory(
                noStorage, FileFormatDataSourceStats(), ParquetReaderConfig(), catalog, config, typeConverter)

        val rewriteProc = DucklakeRewriteDataFilesProcedure(
                catalog, noStorage, typeConverter, pathResolver, splitManager, pageSourceFactory, NodeVersion.UNKNOWN)
        assertTrinoExceptionThrownBy {
            rewriteProc.rewriteDataFiles(SESSION, AllowAllAccessControl(), "main", "t_collide", "100MB", "512MB", false, 0L)
        }
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("normalize to the same Trino column name")

        val flushProc = DucklakeFlushInlinedDataProcedure(
                catalog, noStorage, typeConverter, pathResolver, ParquetReaderConfig(),
                FileFormatDataSourceStats(), NodeVersion.UNKNOWN, config)
        assertTrinoExceptionThrownBy {
            flushProc.flushInlinedData(SESSION, AllowAllAccessControl(), "main", "t_collide")
        }
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("normalize to the same Trino column name")

        // Bulk schema flush skips the colliding table cleanly without probing inline data or touching storage.
        flushProc.flushInlinedData(SESSION, AllowAllAccessControl(), "main", null)
    }

    @Test
    fun deniedTableProceduresFailBeforeAnyCatalogOrFilesystemAccessAndPreserveGuardWritableContract() {
        val catalogCalls = AtomicInteger(0)
        val failCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, _ ->
            catalogCalls.incrementAndGet()
            throw AssertionError("Denied procedure must not call catalog.${method.name}")
        } as DucklakeCatalog
        val fsCalls = AtomicInteger(0)
        val failFs = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem {
                fsCalls.incrementAndGet()
                throw AssertionError("Denied procedure must not create filesystem")
            }
        }
        val denyAll = object : ConnectorAccessControl {}
        val config = DucklakeConfig().setDataPath("memory:///warehouse")
        val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
        val pathResolver = DucklakePathResolver(failCatalog, config)
        val splitManager = DucklakeSplitManager(failCatalog, config, pathResolver, NoopSplitAffinityProvider())
        val pageSourceFactory = DucklakePageSourceProviderFactory(
                failFs, FileFormatDataSourceStats(), ParquetReaderConfig(), failCatalog, config, typeConverter)

        val addProc = DucklakeAddFilesProcedure(
                failCatalog, failFs, typeConverter, pathResolver, FileFormatDataSourceStats(), ParquetReaderConfig(),
                DucklakeStorageRootRegistry())
        val rewriteProc = DucklakeRewriteDataFilesProcedure(
                failCatalog, failFs, typeConverter, pathResolver, splitManager, pageSourceFactory, NodeVersion.UNKNOWN)
        val flushProc = DucklakeFlushInlinedDataProcedure(
                failCatalog, failFs, typeConverter, pathResolver, ParquetReaderConfig(),
                FileFormatDataSourceStats(), NodeVersion.UNKNOWN, config)

        assertThatThrownBy {
            addProc.addFiles(SESSION, denyAll, "main", "t", listOf("/nonexistent.parquet"), false, false, false, "parquet")
        }.isInstanceOf(AccessDeniedException::class.java)
        assertThatThrownBy {
            rewriteProc.rewriteDataFiles(SESSION, denyAll, "main", "t", "100MB", "512MB", false, 0L)
        }.isInstanceOf(AccessDeniedException::class.java)
        assertThatThrownBy {
            flushProc.flushInlinedData(SESSION, denyAll, "main", "t")
        }.isInstanceOf(AccessDeniedException::class.java)
        assertThatThrownBy {
            flushProc.flushInlinedData(SESSION, denyAll, "main", null)
        }.isInstanceOf(AccessDeniedException::class.java)
        assertThatThrownBy {
            flushProc.flushInlinedData(SESSION, denyAll, null, null)
        }.isInstanceOf(AccessDeniedException::class.java)

        assertThat(catalogCalls.get()).isZero()
        assertThat(fsCalls.get()).isZero()

        // Verify authorizedSystemProcedure preserves guardWritable snapshot-pin refusal & DucklakeException translation.
        val invoked = AtomicInteger(0)
        val target = AuthorizedDummyTarget(invoked)
        val proc = DucklakeProcedureSupport.authorizedSystemProcedure("dummy", emptyList(), target, "run")
        val pinnedResolver = DucklakeSnapshotResolver(failCatalog, 7L, null)
        val guarded = DucklakeProcedureSupport.guardWritable(proc, pinnedResolver)
        assertTrinoExceptionThrownBy { guarded.methodHandle.invoke(SESSION, AllowAllAccessControl()) }
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("default-snapshot-id")
        assertThat(invoked.get()).isZero()

        val conflictTarget = AuthorizedThrowingTarget { throw TransactionConflictException("conflict", null) }
        val conflictProc = DucklakeProcedureSupport.authorizedSystemProcedure("conflict", emptyList(), conflictTarget, "run")
        assertTrinoExceptionThrownBy { conflictProc.methodHandle.invoke(SESSION, AllowAllAccessControl()) }
                .hasErrorCode(TRANSACTION_CONFLICT)
                .hasMessageContaining("conflict")
    }

    class AuthorizedDummyTarget(private val invoked: AtomicInteger) {
        @Suppress("unused")
        fun run(
                @Suppress("UNUSED_PARAMETER") session: ConnectorSession,
                @Suppress("UNUSED_PARAMETER") accessControl: ConnectorAccessControl,
        ) {
            invoked.incrementAndGet()
        }
    }

    class AuthorizedThrowingTarget(private val action: () -> Unit) {
        @Suppress("unused")
        fun run(
                @Suppress("UNUSED_PARAMETER") session: ConnectorSession,
                @Suppress("UNUSED_PARAMETER") accessControl: ConnectorAccessControl,
        ) {
            action()
        }
    }

    private fun testConfig(
            isolated: DucklakeCatalogGenerator.IsolatedCatalog,
            readMaxRows: Long,
    ): DucklakeConfig =
        DucklakeConfig()
                .setCatalogDatabaseUrl(isolated.jdbcUrl)
                .setCatalogDatabaseUser(isolated.user)
                .setCatalogDatabasePassword(isolated.password)
                .setDataPath(isolated.dataDir.toAbsolutePath().toString())
                .setReadMaxRows(readMaxRows)

    private fun localFsFactory(isolated: DucklakeCatalogGenerator.IsolatedCatalog): DucklakeFileSystemFactory =
        object : DucklakeFileSystemFactory {
            private val delegate = LocalFileSystemFactory(isolated.dataDir.toAbsolutePath().root)
            override fun create(identity: ConnectorIdentity): TrinoFileSystem {
                val fs = delegate.create(identity)
                return object : TrinoFileSystem by fs {
                    override fun newOutputFile(location: Location) =
                        fs.newOutputFile(if (location.scheme().isPresent) location else Location.of("file://$location"))

                    override fun newInputFile(location: Location) =
                        fs.newInputFile(if (location.scheme().isPresent) location else Location.of("file://$location"))
                }
            }
        }

    private fun attachJooqStatementTracer(catalog: JdbcDucklakeCatalog, tracedSql: MutableList<String>) {
        val listener = object : ExecuteListener {
            override fun executeStart(ctx: ExecuteContext) {
                tracedSql += ctx.sql() ?: ""
            }
        }
        val field = JdbcDucklakeCatalog::class.java.getDeclaredField("jooqConfiguration")
        field.isAccessible = true
        val config = field.get(catalog) as Configuration
        val existing = config.executeListenerProviders().toList()
        config.set(*(existing + ExecuteListenerProvider { listener }).toTypedArray())
    }

    private fun writeInlinedRows(table: String, valuesSql: String) {
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { st ->
                st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 1000)")
                st.execute("INSERT INTO ducklake_db.test_schema.$table VALUES $valuesSql")
            }
        }
    }

    private fun tryDropAsAdmin(tableName: String) {
        try {
            computeActual(sessionFor("admin"), "DROP TABLE $tableName")
        }
        catch (_: Exception) {
        }
    }

    companion object {
        private val RULES_JSON: String = """
            {
              "catalogs": [
                { "user": "admin", "catalog": ".*", "allow": "all" },
                { "user": "col_writer", "catalog": "ducklake", "allow": "all" }
              ],
              "schemas": [
                { "user": "admin", "catalog": ".*", "schema": ".*", "owner": true }
              ],
              "procedures": [
                { "user": ".*", "catalog": "ducklake", "schema": "system", "procedure": ".*", "privileges": ["EXECUTE"] }
              ],
              "tables": [
                { "user": "admin", "catalog": ".*", "schema": ".*", "table": ".*", "privileges": ["SELECT", "INSERT", "UPDATE", "DELETE", "OWNERSHIP"] },
                { "user": "col_writer", "catalog": "ducklake", "schema": "test_schema", "table": "col_.*", "privileges": ["SELECT", "INSERT", "UPDATE"] }
              ]
            }
        """.trimIndent()
    }
}
