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
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import dev.brikk.ducklake.catalog.DucklakeInlinedDataInfo
import dev.brikk.ducklake.catalog.DucklakeInlinedDataTableRegistration
import dev.brikk.ducklake.catalog.DucklakeInlinedFileDelete
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.Session
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.plugin.base.security.FileBasedSystemAccessControl
import io.trino.plugin.base.security.testing.TestingSystemAccessControlContext
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.NodeVersion
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ColumnSchema
import io.trino.spi.connector.ConnectorSecurityContext
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.security.AccessDeniedException
import io.trino.spi.security.ConnectorIdentity
import io.trino.spi.security.Identity
import io.trino.spi.security.ViewExpression
import io.trino.spi.type.BigintType.BIGINT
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
import java.nio.file.Files
import java.sql.DriverManager
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/**
 * Verifies that table-scoped procedures (`add_files`, `rewrite_data_files`, `flush_inlined_data`)
 * fail closed on active Trino row filters and column masks (and skip restricted tables in bulk
 * `flush_inlined_data`) before any payload reads, catalog row counts, physical inline probes, or
 * filesystem work — preventing callers with EXECUTE + INSERT/UPDATE from importing forbidden rows
 * or learning unfiltered live row counts.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeProcedureRowFilterAndColumnMaskAccessControl : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "procedure-filter-mask-acl"

    override fun createQueryRunner(): QueryRunner {
        val rulesFile = Files.createTempFile("ducklake-proc-filter-mask-acl-", ".json")
        rulesFile.toFile().deleteOnExit()
        Files.writeString(rulesFile, RULES_JSON)
        val systemAccessControl = FileBasedSystemAccessControl.Factory().create(
                mapOf("security.config-file" to rulesFile.toAbsolutePath().toString()),
                TestingSystemAccessControlContext())
        return DucklakeQueryRunner.builder()
                .setSystemAccessControl(systemAccessControl)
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
    fun rowFilterBlocksOrdinaryInsertAndExplicitProceduresAndSkipsInBulkWithoutBudgetDisclosure() {
        val admin = sessionFor("admin")
        val restricted = sessionFor("policy_writer")
        val unrestricted = sessionFor("unrestricted_writer")
        val filteredFiles = "policy_filtered_files"
        val filteredInline = "policy_filtered_inline"
        val allowedPeer = "policy_unrestricted_peer"
        val forbiddenParquet = getIsolatedCatalog().dataDir.resolve("rv02_forbidden_row.parquet").toAbsolutePath()
        Files.createDirectories(forbiddenParquet.parent)
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { st ->
                st.execute("COPY (SELECT 2 AS id, 'forbidden' AS secret) TO '$forbiddenParquet' (FORMAT PARQUET)")
            }
        }
        try {
            computeActual(admin, "CREATE TABLE test_schema.$filteredFiles (id INTEGER, secret VARCHAR)")
            computeActual(admin, "INSERT INTO test_schema.$filteredFiles VALUES (1, 'visible')")
            computeActual(admin, "INSERT INTO test_schema.$filteredFiles VALUES (2, 'hidden')")

            computeActual(admin, "CREATE TABLE test_schema.$filteredInline (id INTEGER, secret VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$allowedPeer (id INTEGER, secret VARCHAR)")
            // 3 inlined rows exceed ducklake.read.max-physical-rows=2; peer has 2 rows within budget.
            writeInlinedRows(filteredInline, "(1, 'a'), (2, 'b'), (3, 'c')")
            writeInlinedRows(allowedPeer, "(10, 'p1'), (20, 'p2')")

            // Confirm ordinary INSERT of a row violating the row filter is denied by Trino.
            assertThatThrownBy {
                computeActual(restricted, "INSERT INTO test_schema.$filteredFiles VALUES (2, 'forbidden')")
            }.hasMessageContaining("row filter")

            // 1. add_files must fail closed on active row filter instead of importing forbidden row id=2.
            assertTrinoExceptionThrownBy {
                computeActual(restricted,
                        "CALL ducklake.system.add_files(" +
                                "schema_name => 'test_schema', table_name => '$filteredFiles', " +
                                "files => ARRAY['$forbiddenParquet'])")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("Row filtering not supported")
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$filteredFiles")).isEqualTo(2L)

            // 2. rewrite_data_files must fail closed on active row filter without compacting files.
            assertThat(activeDataFileCount("test_schema", filteredFiles)).isEqualTo(2)
            assertTrinoExceptionThrownBy {
                computeActual(restricted,
                        "CALL ducklake.system.rewrite_data_files(" +
                                "schema_name => 'test_schema', table_name => '$filteredFiles')")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("Row filtering not supported")
            assertThat(activeDataFileCount("test_schema", filteredFiles)).isEqualTo(2)

            // 3. Explicit flush_inlined_data fails closed on row filter — NOT row-budget (3 > 2).
            assertTrinoExceptionThrownBy {
                computeActual(restricted,
                        "CALL ducklake.system.flush_inlined_data(" +
                                "schema_name => 'test_schema', table_name => '$filteredInline')")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("Row filtering not supported")
            assertRowsStayedInlined(filteredInline, 3L)

            // 4. Bulk schema and catalog flush skip row-filtered over-budget table and flush allowed peer.
            computeActual(restricted, "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema')")
            assertRowsStayedInlined(filteredInline, 3L)
            assertRowsWrittenToParquet(allowedPeer)

            writeInlinedRows(allowedPeer, "(30, 'p3')")
            computeActual(restricted, "CALL ducklake.system.flush_inlined_data()")
            assertRowsStayedInlined(filteredInline, 3L)
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$allowedPeer")).isEqualTo(3L)

            // 5. Positive control: unrestricted writer succeeds across ordinary INSERT and all 3 procedures.
            computeActual(unrestricted, "INSERT INTO test_schema.$filteredFiles VALUES (3, 'ok')")
            computeActual(unrestricted,
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', table_name => '$filteredFiles', " +
                            "files => ARRAY['$forbiddenParquet'])")
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$filteredFiles")).isEqualTo(4L)

            computeActual(unrestricted,
                    "CALL ducklake.system.rewrite_data_files(" +
                            "schema_name => 'test_schema', table_name => '$filteredFiles')")
            assertThat(activeDataFileCount("test_schema", filteredFiles)).isEqualTo(1)

            // Reduce filteredInline to 2 rows (within row budget) and confirm unrestricted writer flushes it.
            computeActual(admin, "DROP TABLE test_schema.$filteredInline")
            computeActual(admin, "CREATE TABLE test_schema.$filteredInline (id INTEGER, secret VARCHAR)")
            writeInlinedRows(filteredInline, "(1, 'a'), (2, 'b')")
            computeActual(unrestricted,
                    "CALL ducklake.system.flush_inlined_data(" +
                            "schema_name => 'test_schema', table_name => '$filteredInline')")
            assertRowsWrittenToParquet(filteredInline)
        }
        finally {
            tryDropAsAdmin("test_schema.$filteredFiles")
            tryDropAsAdmin("test_schema.$filteredInline")
            tryDropAsAdmin("test_schema.$allowedPeer")
            Files.deleteIfExists(forbiddenParquet)
        }
    }

    @Test
    fun columnMaskBlocksOrdinaryInsertAndExplicitProceduresAndSkipsInBulkWithoutBudgetDisclosure() {
        val admin = sessionFor("admin")
        val restricted = sessionFor("policy_writer")
        val unrestricted = sessionFor("unrestricted_writer")
        val maskedFiles = "policy_masked_files"
        val maskedInline = "policy_masked_inline"
        val allowedPeer = "policy_unrestricted_mask_peer"
        val importParquet = getIsolatedCatalog().dataDir.resolve("rv02_masked_import.parquet").toAbsolutePath()
        Files.createDirectories(importParquet.parent)
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { st ->
                st.execute("COPY (SELECT 9 AS id, 'plain' AS secret) TO '$importParquet' (FORMAT PARQUET)")
            }
        }
        try {
            computeActual(admin, "CREATE TABLE test_schema.$maskedFiles (id INTEGER, secret VARCHAR)")
            computeActual(admin, "INSERT INTO test_schema.$maskedFiles VALUES (1, 's1')")
            computeActual(admin, "INSERT INTO test_schema.$maskedFiles VALUES (2, 's2')")

            computeActual(admin, "CREATE TABLE test_schema.$maskedInline (id INTEGER, secret VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$allowedPeer (id INTEGER, label VARCHAR)")
            writeInlinedRows(maskedInline, "(1, 's1'), (2, 's2'), (3, 's3')")
            writeInlinedRows(allowedPeer, "(10, 'ok1'), (20, 'ok2')")

            // Confirm ordinary INSERT is refused by Trino on a column-masked table.
            assertTrinoExceptionThrownBy {
                computeActual(restricted, "INSERT INTO test_schema.$maskedFiles VALUES (3, 'blocked')")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("column mask")

            // 1. add_files fails closed on active column mask.
            assertTrinoExceptionThrownBy {
                computeActual(restricted,
                        "CALL ducklake.system.add_files(" +
                                "schema_name => 'test_schema', table_name => '$maskedFiles', " +
                                "files => ARRAY['$importParquet'])")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("Column masking not supported")
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$maskedFiles")).isEqualTo(2L)

            // 2. rewrite_data_files fails closed on active column mask without compacting files.
            assertThat(activeDataFileCount("test_schema", maskedFiles)).isEqualTo(2)
            assertTrinoExceptionThrownBy {
                computeActual(restricted,
                        "CALL ducklake.system.rewrite_data_files(" +
                                "schema_name => 'test_schema', table_name => '$maskedFiles')")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("Column masking not supported")
            assertThat(activeDataFileCount("test_schema", maskedFiles)).isEqualTo(2)

            // 3. Explicit flush_inlined_data fails closed on column mask — NOT row-budget (3 > 2).
            assertTrinoExceptionThrownBy {
                computeActual(restricted,
                        "CALL ducklake.system.flush_inlined_data(" +
                                "schema_name => 'test_schema', table_name => '$maskedInline')")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("Column masking not supported")
            assertRowsStayedInlined(maskedInline, 3L)

            // 4. Bulk schema and catalog flush skip masked over-budget table and flush allowed peer.
            computeActual(restricted, "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema')")
            assertRowsStayedInlined(maskedInline, 3L)
            assertRowsWrittenToParquet(allowedPeer)

            writeInlinedRows(allowedPeer, "(30, 'ok3')")
            computeActual(restricted, "CALL ducklake.system.flush_inlined_data()")
            assertRowsStayedInlined(maskedInline, 3L)
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$allowedPeer")).isEqualTo(3L)

            // 5. Positive control: unrestricted writer succeeds on ordinary INSERT and all 3 procedures.
            computeActual(unrestricted, "INSERT INTO test_schema.$maskedFiles VALUES (3, 's3')")
            computeActual(unrestricted,
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', table_name => '$maskedFiles', " +
                            "files => ARRAY['$importParquet'])")
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$maskedFiles")).isEqualTo(4L)

            computeActual(unrestricted,
                    "CALL ducklake.system.rewrite_data_files(" +
                            "schema_name => 'test_schema', table_name => '$maskedFiles')")
            assertThat(activeDataFileCount("test_schema", maskedFiles)).isEqualTo(1)

            computeActual(admin, "DROP TABLE test_schema.$maskedInline")
            computeActual(admin, "CREATE TABLE test_schema.$maskedInline (id INTEGER, secret VARCHAR)")
            writeInlinedRows(maskedInline, "(1, 's1'), (2, 's2')")
            computeActual(unrestricted,
                    "CALL ducklake.system.flush_inlined_data(" +
                            "schema_name => 'test_schema', table_name => '$maskedInline')")
            assertRowsWrittenToParquet(maskedInline)
        }
        finally {
            tryDropAsAdmin("test_schema.$maskedFiles")
            tryDropAsAdmin("test_schema.$maskedInline")
            tryDropAsAdmin("test_schema.$allowedPeer")
            Files.deleteIfExists(importParquet)
        }
    }

    @Test
    fun flushGatesInlineRegistryAndPhysicalProbesAgainstRowFiltersAndCurrentOrHistoricalColumnMasks() {
        val admin = sessionFor("admin")
        val rowFiltered = "spy_fm_row_filtered"
        val currentMasked = "spy_fm_cur_masked"
        val historicalMasked = "spy_fm_hist_masked"
        val allowedPeer = "spy_fm_allowed_peer"
        try {
            computeActual(admin, "CREATE TABLE test_schema.$rowFiltered (id INTEGER, label VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$currentMasked (id INTEGER, secret VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$historicalMasked (id INTEGER, old_secret VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$allowedPeer (id INTEGER, label VARCHAR)")

            writeInlinedRows(rowFiltered, "(1, 'a'), (2, 'b'), (3, 'c')")
            writeInlinedRows(currentMasked, "(1, 's1'), (2, 's2'), (3, 's3')")
            writeInlinedRows(historicalMasked, "(1, 'h1'), (2, 'h2'), (3, 'h3')")
            computeActual(admin, "ALTER TABLE test_schema.$historicalMasked DROP COLUMN old_secret")
            writeInlinedRows(allowedPeer, "(10, 'ok1'), (20, 'ok2')")

            // Mark dropped old_secret with unsupported type time_ns to confirm mask refusal beats type failure.
            val isolated = getIsolatedCatalog()
            DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { conn ->
                conn.prepareStatement(
                        "UPDATE ducklake_column SET column_type = 'time_ns' " +
                                "WHERE column_name = 'old_secret' AND table_id = (" +
                                "SELECT table_id FROM ducklake_table WHERE table_name = ? AND end_snapshot IS NULL)")
                        .use { ps ->
                            ps.setString(1, historicalMasked)
                            assertThat(ps.executeUpdate()).isEqualTo(1)
                        }
            }

            val config = DucklakeConfig()
                    .setCatalogDatabaseUrl(isolated.jdbcUrl)
                    .setCatalogDatabaseUser(isolated.user)
                    .setCatalogDatabasePassword(isolated.password)
                    .setDataPath(isolated.dataDir.toAbsolutePath().toString())
                    .setReadMaxRows(2)

            val tracedSql = Collections.synchronizedList(mutableListOf<String>())
            val registryCalls = ConcurrentHashMap<Long, AtomicInteger>()
            val countCalls = ConcurrentHashMap<Long, AtomicInteger>()
            val changeCalls = ConcurrentHashMap<Long, AtomicInteger>()
            val deleteCalls = ConcurrentHashMap<Long, AtomicInteger>()

            JdbcDucklakeCatalog(config.toCatalogConfig()).use { rawCatalog ->
                attachJooqStatementTracer(rawCatalog, tracedSql)
                val snap = rawCatalog.currentSnapshotId
                val rowFilteredId = rawCatalog.getTable("test_schema", rowFiltered, snap)!!.tableId
                val curMaskedId = rawCatalog.getTable("test_schema", currentMasked, snap)!!.tableId
                val histMaskedId = rawCatalog.getTable("test_schema", historicalMasked, snap)!!.tableId
                val peerId = rawCatalog.getTable("test_schema", allowedPeer, snap)!!.tableId

                val spyCatalog = object : DucklakeCatalog by rawCatalog, DucklakeInlineRegistrationSource {
                    override fun getInlinedDataInfos(tableId: Long, snapshotId: Long): List<DucklakeInlinedDataInfo> =
                        throw AssertionError("flush_inlined_data must not call getInlinedDataInfos()")

                    override fun listInlinedDataTableRegistrationsPage(
                            tableId: Long,
                            snapshotId: Long,
                            afterSchemaVersion: Long?,
                            limit: Int,
                    ): List<DucklakeInlinedDataTableRegistration> {
                        registryCalls.computeIfAbsent(tableId) { AtomicInteger() }.incrementAndGet()
                        return rawCatalog.listInlinedDataTableRegistrationsPage(tableId, snapshotId, afterSchemaVersion, limit)
                    }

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

                val scopedTables = setOf(rowFiltered, currentMasked, historicalMasked, allowedPeer)
                val policyControl = object : AllowAllAccessControl() {
                    override fun filterTables(
                            context: ConnectorSecurityContext?,
                            tableNames: Set<SchemaTableName>,
                    ): Set<SchemaTableName> = tableNames.filterTo(mutableSetOf()) { it.tableName in scopedTables }

                    override fun getRowFilters(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                    ): List<ViewExpression> =
                        if (tableName.tableName == rowFiltered) {
                            listOf(ViewExpression.builder().expression("id = 1").build())
                        }
                        else {
                            emptyList()
                        }

                    override fun getColumnMasks(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                            columns: List<ColumnSchema>,
                    ): Map<ColumnSchema, ViewExpression> =
                        columns.filter { it.name == "secret" || it.name == "old_secret" }
                                .associateWith { ViewExpression.builder().expression("'REDACTED'").build() }
                }

                val noStorage = object : DucklakeFileSystemFactory {
                    override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                        throw AssertionError("policy-restricted explicit flush must not touch storage")
                }
                val explicitProc = DucklakeFlushInlinedDataProcedure(
                        spyCatalog, noStorage, DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                        DucklakePathResolver(spyCatalog, config), ParquetReaderConfig(),
                        FileFormatDataSourceStats(), NodeVersion("test"), config)

                // Explicit row-filtered table fails closed before any catalog/registry/physical probe.
                tracedSql.clear()
                assertTrinoExceptionThrownBy {
                    explicitProc.flushInlinedData(SESSION, policyControl, "test_schema", rowFiltered)
                }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Row filtering not supported")
                assertThat(tracedSql).isEmpty()

                // Explicit current-masked table fails closed BEFORE inline registry read or physical probe.
                tracedSql.clear()
                assertTrinoExceptionThrownBy {
                    explicitProc.flushInlinedData(SESSION, policyControl, "test_schema", currentMasked)
                }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Column masking not supported")
                assertThat(registryCalls[curMaskedId]?.get() ?: 0).isZero()
                assertThat(tracedSql.filter { it.contains("ducklake_inlined_data_", ignoreCase = true) }).isEmpty()

                // Explicit historical-masked table checks registry metadata, catches mask on old_secret,
                // and executes ZERO physical inline table probes or counts.
                tracedSql.clear()
                assertTrinoExceptionThrownBy {
                    explicitProc.flushInlinedData(SESSION, policyControl, "test_schema", historicalMasked)
                }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Column masking not supported")
                val histPhysicalSql = tracedSql.filter {
                    it.contains("ducklake_inlined_data_", ignoreCase = true) &&
                            !it.contains("ducklake_inlined_data_tables", ignoreCase = true)
                }
                assertThat(histPhysicalSql).isEmpty()

                // Bulk schema flush skips all 3 restricted tables (zero physical probes/counts; zero registry reads
                // on rowFiltered & currentMasked) and flushes allowedPeer.
                tracedSql.clear()
                val bulkProc = DucklakeFlushInlinedDataProcedure(
                        spyCatalog, localFsFactory(isolated), DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                        DucklakePathResolver(spyCatalog, config), ParquetReaderConfig(),
                        FileFormatDataSourceStats(), NodeVersion("test"), config)
                bulkProc.flushInlinedData(SESSION, policyControl, "test_schema", null)

                assertThat(registryCalls[rowFilteredId]?.get() ?: 0).isZero()
                assertThat(registryCalls[curMaskedId]?.get() ?: 0).isZero()
                for (restrictedId in listOf(rowFilteredId, curMaskedId, histMaskedId)) {
                    assertThat(countCalls[restrictedId]?.get() ?: 0).isZero()
                    assertThat(changeCalls[restrictedId]?.get() ?: 0).isZero()
                    assertThat(deleteCalls[restrictedId]?.get() ?: 0).isZero()
                    assertThat(tracedSql.filter { it.contains("ducklake_inlined_data_${restrictedId}_", ignoreCase = true) })
                            .isEmpty()
                }
                assertThat(countCalls[peerId]?.get() ?: 0).isGreaterThan(0)
                assertThat(changeCalls[peerId]?.get() ?: 0).isGreaterThan(0)
                assertThat(tracedSql.any { it.contains("ducklake_inlined_data_${peerId}_", ignoreCase = true) }).isTrue()
            }

            assertRowsStayedInlined(rowFiltered, 3L)
            assertRowsStayedInlined(currentMasked, 3L)
            assertRowsStayedInlined(historicalMasked, 3L)
            assertRowsWrittenToParquet(allowedPeer)
        }
        finally {
            for (tbl in listOf(rowFiltered, currentMasked, historicalMasked, allowedPeer)) {
                tryDropAsAdmin("test_schema.$tbl")
            }
        }
    }

    @Test
    fun hiddenRowIdColumnMaskBlocksOrdinaryUpdateAndExplicitProceduresAndSkipsInBulk() {
        val admin = sessionFor("admin")
        val restricted = sessionFor("policy_writer")
        val unrestricted = sessionFor("unrestricted_writer")
        val rowIdFiles = "policy_rowid_masked_files"
        val rowIdInline = "policy_rowid_masked_inline"
        val allowedPeer = "policy_unrestricted_rowid_peer"
        val importParquet = getIsolatedCatalog().dataDir.resolve("rv02_rowid_masked_import.parquet").toAbsolutePath()
        Files.createDirectories(importParquet.parent)
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { st ->
                st.execute("COPY (SELECT 9 AS id, 'plain' AS secret) TO '$importParquet' (FORMAT PARQUET)")
            }
        }
        try {
            computeActual(admin, "CREATE TABLE test_schema.$rowIdFiles (id INTEGER, secret VARCHAR)")
            computeActual(admin, "INSERT INTO test_schema.$rowIdFiles VALUES (1, 's1')")
            computeActual(admin, "INSERT INTO test_schema.$rowIdFiles VALUES (2, 's2')")

            computeActual(admin, "CREATE TABLE test_schema.$rowIdInline (id INTEGER, secret VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$allowedPeer (id INTEGER, label VARCHAR)")
            writeInlinedRows(rowIdInline, "(1, 's1'), (2, 's2'), (3, 's3')")
            writeInlinedRows(allowedPeer, "(10, 'ok1'), (20, 'ok2')")

            // Confirm ordinary SQL UPDATE is refused by Trino when hidden $row_id is masked.
            assertTrinoExceptionThrownBy {
                computeActual(restricted, "UPDATE test_schema.$rowIdFiles SET secret = 'x' WHERE id = 1")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("column mask")

            // 1. rewrite_data_files fails closed on hidden $row_id mask.
            assertThat(activeDataFileCount("test_schema", rowIdFiles)).isEqualTo(2)
            assertTrinoExceptionThrownBy {
                computeActual(restricted,
                        "CALL ducklake.system.rewrite_data_files(" +
                                "schema_name => 'test_schema', table_name => '$rowIdFiles')")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("Column masking not supported")
            assertThat(activeDataFileCount("test_schema", rowIdFiles)).isEqualTo(2)

            // 2. Explicit flush_inlined_data fails closed on hidden $row_id mask — NOT row-budget (3 > 2).
            assertTrinoExceptionThrownBy {
                computeActual(restricted,
                        "CALL ducklake.system.flush_inlined_data(" +
                                "schema_name => 'test_schema', table_name => '$rowIdInline')")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("Column masking not supported")
            assertRowsStayedInlined(rowIdInline, 3L)

            // 3. add_files fails closed on hidden $row_id mask.
            assertTrinoExceptionThrownBy {
                computeActual(restricted,
                        "CALL ducklake.system.add_files(" +
                                "schema_name => 'test_schema', table_name => '$rowIdFiles', " +
                                "files => ARRAY['$importParquet'])")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("Column masking not supported")
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$rowIdFiles")).isEqualTo(2L)

            // 4. Bulk schema and catalog flush skip $row_id-masked table and flush allowedPeer.
            computeActual(restricted, "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema')")
            assertRowsStayedInlined(rowIdInline, 3L)
            assertRowsWrittenToParquet(allowedPeer)

            writeInlinedRows(allowedPeer, "(30, 'ok3')")
            computeActual(restricted, "CALL ducklake.system.flush_inlined_data()")
            assertRowsStayedInlined(rowIdInline, 3L)
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$allowedPeer")).isEqualTo(3L)

            // 5. Positive control: unrestricted writer succeeds on ordinary UPDATE and all 3 procedures.
            computeActual(unrestricted, "UPDATE test_schema.$rowIdFiles SET secret = 'u1' WHERE id = 1")
            computeActual(unrestricted,
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', table_name => '$rowIdFiles', " +
                            "files => ARRAY['$importParquet'])")
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$rowIdFiles")).isEqualTo(3L)
            computeActual(unrestricted,
                    "CALL ducklake.system.rewrite_data_files(" +
                            "schema_name => 'test_schema', table_name => '$rowIdFiles')")
            assertThat(activeDataFileCount("test_schema", rowIdFiles)).isEqualTo(1)

            computeActual(admin, "DROP TABLE test_schema.$rowIdInline")
            computeActual(admin, "CREATE TABLE test_schema.$rowIdInline (id INTEGER, secret VARCHAR)")
            writeInlinedRows(rowIdInline, "(1, 's1'), (2, 's2')")
            computeActual(unrestricted,
                    "CALL ducklake.system.flush_inlined_data(" +
                            "schema_name => 'test_schema', table_name => '$rowIdInline')")
            assertRowsWrittenToParquet(rowIdInline)
        }
        finally {
            tryDropAsAdmin("test_schema.$rowIdFiles")
            tryDropAsAdmin("test_schema.$rowIdInline")
            tryDropAsAdmin("test_schema.$allowedPeer")
            Files.deleteIfExists(importParquet)
        }
    }

    @Test
    fun bulkFlushSkipsAccessDeniedFromRowFilterAndColumnMaskChecksAndContinuesToLaterPeersWhilePropagatingOtherFailures() {
        val admin = sessionFor("admin")
        val firstPeer = "a_bulk_peer_first"
        val deniedMid = "b_bulk_denied_mid"
        val lastPeer = "c_bulk_peer_last"
        try {
            computeActual(admin, "CREATE TABLE test_schema.$firstPeer (id INTEGER, label VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$deniedMid (id INTEGER, secret VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$lastPeer (id INTEGER, label VARCHAR)")

            writeInlinedRows(firstPeer, "(1, 'f1'), (2, 'f2')")
            writeInlinedRows(deniedMid, "(10, 'd1'), (20, 'd2'), (30, 'd3')")
            writeInlinedRows(lastPeer, "(100, 'l1'), (200, 'l2')")

            val isolated = getIsolatedCatalog()
            val config = DucklakeConfig()
                    .setCatalogDatabaseUrl(isolated.jdbcUrl)
                    .setCatalogDatabaseUser(isolated.user)
                    .setCatalogDatabasePassword(isolated.password)
                    .setDataPath(isolated.dataDir.toAbsolutePath().toString())
                    .setReadMaxRows(2)

            val tracedSql = Collections.synchronizedList(mutableListOf<String>())
            val registryCalls = ConcurrentHashMap<Long, AtomicInteger>()
            val countCalls = ConcurrentHashMap<Long, AtomicInteger>()
            val changeCalls = ConcurrentHashMap<Long, AtomicInteger>()
            val deleteCalls = ConcurrentHashMap<Long, AtomicInteger>()

            JdbcDucklakeCatalog(config.toCatalogConfig()).use { rawCatalog ->
                attachJooqStatementTracer(rawCatalog, tracedSql)
                val snap = rawCatalog.currentSnapshotId
                val deniedMidId = rawCatalog.getTable("test_schema", deniedMid, snap)!!.tableId

                val spyCatalog = object : DucklakeCatalog by rawCatalog, DucklakeInlineRegistrationSource {
                    override fun listTables(schemaId: Long, snapshotId: Long): List<DucklakeTable> =
                        rawCatalog.listTables(schemaId, snapshotId).sortedBy { it.tableName }

                    override fun listInlinedDataTableRegistrationsPage(
                            tableId: Long,
                            snapshotId: Long,
                            afterSchemaVersion: Long?,
                            limit: Int,
                    ): List<DucklakeInlinedDataTableRegistration> {
                        registryCalls.computeIfAbsent(tableId) { AtomicInteger() }.incrementAndGet()
                        return rawCatalog.listInlinedDataTableRegistrationsPage(tableId, snapshotId, afterSchemaVersion, limit)
                    }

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

                val scopedTables = setOf(firstPeer, deniedMid, lastPeer)
                val flushProc = DucklakeFlushInlinedDataProcedure(
                        spyCatalog, localFsFactory(isolated), DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                        DucklakePathResolver(spyCatalog, config), ParquetReaderConfig(),
                        FileFormatDataSourceStats(), NodeVersion("test"), config)

                // 1. AccessDeniedException thrown by getColumnMasks on deniedMid must skip deniedMid (zero registry
                //    or physical probes) while flushing BOTH earlier firstPeer AND later lastPeer.
                val maskAccessDeniedControl = object : AllowAllAccessControl() {
                    override fun filterTables(
                            context: ConnectorSecurityContext?,
                            tableNames: Set<SchemaTableName>,
                    ): Set<SchemaTableName> = tableNames.filterTo(mutableSetOf()) { it.tableName in scopedTables }

                    override fun getColumnMasks(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                            columns: List<ColumnSchema>,
                    ): Map<ColumnSchema, ViewExpression> {
                        if (tableName.tableName == deniedMid) {
                            throw AccessDeniedException("denied column mask lookup for $tableName")
                        }
                        return emptyMap()
                    }
                }
                tracedSql.clear()
                flushProc.flushInlinedData(SESSION, maskAccessDeniedControl, "test_schema", null)

                assertThat(registryCalls[deniedMidId]?.get() ?: 0).isZero()
                assertThat(countCalls[deniedMidId]?.get() ?: 0).isZero()
                assertThat(changeCalls[deniedMidId]?.get() ?: 0).isZero()
                assertThat(deleteCalls[deniedMidId]?.get() ?: 0).isZero()
                assertThat(tracedSql.filter { it.contains("ducklake_inlined_data_${deniedMidId}_", ignoreCase = true) })
                        .isEmpty()
                assertRowsWrittenToParquet(firstPeer)
                assertRowsStayedInlined(deniedMid, 3L)
                assertRowsWrittenToParquet(lastPeer)

                // 2. Re-inline both peers and verify AccessDeniedException thrown by getRowFilters on deniedMid
                //    also skips deniedMid (zero registry/physical probes) while flushing BOTH firstPeer AND lastPeer.
                writeInlinedRows(firstPeer, "(3, 'f3')")
                writeInlinedRows(lastPeer, "(300, 'l3')")
                val filterAccessDeniedControl = object : AllowAllAccessControl() {
                    override fun filterTables(
                            context: ConnectorSecurityContext?,
                            tableNames: Set<SchemaTableName>,
                    ): Set<SchemaTableName> = tableNames.filterTo(mutableSetOf()) { it.tableName in scopedTables }

                    override fun getRowFilters(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                    ): List<ViewExpression> {
                        if (tableName.tableName == deniedMid) {
                            throw AccessDeniedException("denied row filter lookup for $tableName")
                        }
                        return emptyList()
                    }
                }
                tracedSql.clear()
                flushProc.flushInlinedData(SESSION, filterAccessDeniedControl, "test_schema", null)

                assertThat(registryCalls[deniedMidId]?.get() ?: 0).isZero()
                assertThat(countCalls[deniedMidId]?.get() ?: 0).isZero()
                assertThat(tracedSql.filter { it.contains("ducklake_inlined_data_${deniedMidId}_", ignoreCase = true) })
                        .isEmpty()
                assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$firstPeer")).isEqualTo(3L)
                assertRowsStayedInlined(deniedMid, 3L)
                assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$lastPeer")).isEqualTo(3L)

                // 3. Non-policy TrinoException failures from getRowFilters / getColumnMasks MUST propagate.
                val internalFilterFailure = object : AllowAllAccessControl() {
                    override fun filterTables(
                            context: ConnectorSecurityContext?,
                            tableNames: Set<SchemaTableName>,
                    ): Set<SchemaTableName> = tableNames.filterTo(mutableSetOf()) { it.tableName in scopedTables }

                    override fun getRowFilters(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                    ): List<ViewExpression> {
                        if (tableName.tableName == deniedMid) {
                            throw TrinoException(GENERIC_INTERNAL_ERROR, "policy backend unavailable")
                        }
                        return emptyList()
                    }
                }
                assertTrinoExceptionThrownBy {
                    flushProc.flushInlinedData(SESSION, internalFilterFailure, "test_schema", null)
                }
                        .hasErrorCode(GENERIC_INTERNAL_ERROR)
                        .hasMessageContaining("policy backend unavailable")

                val internalMaskFailure = object : AllowAllAccessControl() {
                    override fun filterTables(
                            context: ConnectorSecurityContext?,
                            tableNames: Set<SchemaTableName>,
                    ): Set<SchemaTableName> = tableNames.filterTo(mutableSetOf()) { it.tableName in scopedTables }

                    override fun getColumnMasks(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                            columns: List<ColumnSchema>,
                    ): Map<ColumnSchema, ViewExpression> {
                        if (tableName.tableName == deniedMid) {
                            throw TrinoException(GENERIC_INTERNAL_ERROR, "mask backend unavailable")
                        }
                        return emptyMap()
                    }
                }
                assertTrinoExceptionThrownBy {
                    flushProc.flushInlinedData(SESSION, internalMaskFailure, "test_schema", null)
                }
                        .hasErrorCode(GENERIC_INTERNAL_ERROR)
                        .hasMessageContaining("mask backend unavailable")
            }
        }
        finally {
            tryDropAsAdmin("test_schema.$firstPeer")
            tryDropAsAdmin("test_schema.$deniedMid")
            tryDropAsAdmin("test_schema.$lastPeer")
        }
    }

    @Test
    fun physicalRowIdColumnCollisionFailsClosedExplicitlyAndSkipsInBulkContinuingLaterPeers() {
        val admin = sessionFor("admin")
        val firstPeer = "a_virt_peer_first"
        val collideMid = "b_virt_collide_mid"
        val lastPeer = "c_virt_peer_last"
        try {
            computeActual(admin, "CREATE TABLE test_schema.$firstPeer (id INTEGER, label VARCHAR)")
            computeActual(admin, "CREATE TABLE test_schema.$lastPeer (id INTEGER, label VARCHAR)")

            // Create physical "$ROW_ID" VARCHAR (non-hidden, different type from virtual hidden BIGINT $row_id)
            // directly in DuckDB so the catalog stores the colliding physical column.
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 1000)")
                    st.execute("CREATE TABLE ducklake_db.test_schema.$collideMid (id INTEGER, \"\$ROW_ID\" VARCHAR)")
                    st.execute("INSERT INTO ducklake_db.test_schema.$collideMid VALUES (10, 'x1'), (20, 'x2'), (30, 'x3')")
                }
            }
            writeInlinedRows(firstPeer, "(1, 'f1'), (2, 'f2')")
            writeInlinedRows(lastPeer, "(100, 'l1'), (200, 'l2')")

            val isolated = getIsolatedCatalog()
            val config = DucklakeConfig()
                    .setCatalogDatabaseUrl(isolated.jdbcUrl)
                    .setCatalogDatabaseUser(isolated.user)
                    .setCatalogDatabasePassword(isolated.password)
                    .setDataPath(isolated.dataDir.toAbsolutePath().toString())
                    .setReadMaxRows(2)

            val tracedSql = Collections.synchronizedList(mutableListOf<String>())
            val registryCalls = ConcurrentHashMap<Long, AtomicInteger>()
            val countCalls = ConcurrentHashMap<Long, AtomicInteger>()
            val changeCalls = ConcurrentHashMap<Long, AtomicInteger>()
            val deleteCalls = ConcurrentHashMap<Long, AtomicInteger>()

            JdbcDucklakeCatalog(config.toCatalogConfig()).use { rawCatalog ->
                attachJooqStatementTracer(rawCatalog, tracedSql)
                val snap = rawCatalog.currentSnapshotId
                val collideMidId = rawCatalog.getTable("test_schema", collideMid, snap)!!.tableId

                val spyCatalog = object : DucklakeCatalog by rawCatalog, DucklakeInlineRegistrationSource {
                    override fun listTables(schemaId: Long, snapshotId: Long): List<DucklakeTable> =
                        rawCatalog.listTables(schemaId, snapshotId).sortedBy { it.tableName }

                    override fun listInlinedDataTableRegistrationsPage(
                            tableId: Long,
                            snapshotId: Long,
                            afterSchemaVersion: Long?,
                            limit: Int,
                    ): List<DucklakeInlinedDataTableRegistration> {
                        registryCalls.computeIfAbsent(tableId) { AtomicInteger() }.incrementAndGet()
                        return rawCatalog.listInlinedDataTableRegistrationsPage(tableId, snapshotId, afterSchemaVersion, limit)
                    }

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

                val scopedTables = setOf(firstPeer, collideMid, lastPeer)
                val maskCallsOnCollide = AtomicInteger(0)
                val hiddenRowIdMaskPolicy = object : AllowAllAccessControl() {
                    override fun filterTables(
                            context: ConnectorSecurityContext?,
                            tableNames: Set<SchemaTableName>,
                    ): Set<SchemaTableName> = tableNames.filterTo(mutableSetOf()) { it.tableName in scopedTables }

                    override fun getColumnMasks(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                            columns: List<ColumnSchema>,
                    ): Map<ColumnSchema, ViewExpression> {
                        if (tableName.tableName == collideMid) {
                            maskCallsOnCollide.incrementAndGet()
                            return columns
                                    .filter { it.name == VirtualKind.ROW_ID.columnName && it.isHidden && it.type == BIGINT }
                                    .associateWith { ViewExpression.builder().expression("CAST(0 AS BIGINT)").build() }
                        }
                        return emptyMap()
                    }
                }

                val noStorage = object : DucklakeFileSystemFactory {
                    override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                        throw AssertionError("colliding explicit flush must not touch storage")
                }
                val explicitProc = DucklakeFlushInlinedDataProcedure(
                        spyCatalog, noStorage, DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                        DucklakePathResolver(spyCatalog, config), ParquetReaderConfig(),
                        FileFormatDataSourceStats(), NodeVersion("test"), config)

                // Explicit flush on collideMid fails closed with NOT_SUPPORTED before mask/registry/physical probes.
                tracedSql.clear()
                assertTrinoExceptionThrownBy {
                    explicitProc.flushInlinedData(SESSION, hiddenRowIdMaskPolicy, "test_schema", collideMid)
                }
                        .hasErrorCode(NOT_SUPPORTED)
                        .hasMessageContaining("collides with exposed virtual column '\$row_id'")
                assertThat(maskCallsOnCollide.get()).isZero()
                assertThat(registryCalls[collideMidId]?.get() ?: 0).isZero()
                assertThat(tracedSql.filter { it.contains("ducklake_inlined_data_", ignoreCase = true) }).isEmpty()

                // Bulk schema flush skips collideMid (zero mask/registry/count/physical probes) and flushes BOTH
                // earlier firstPeer AND later lastPeer.
                tracedSql.clear()
                val bulkProc = DucklakeFlushInlinedDataProcedure(
                        spyCatalog, localFsFactory(isolated), DucklakeTypeConverter(TESTING_TYPE_MANAGER),
                        DucklakePathResolver(spyCatalog, config), ParquetReaderConfig(),
                        FileFormatDataSourceStats(), NodeVersion("test"), config)
                bulkProc.flushInlinedData(SESSION, hiddenRowIdMaskPolicy, "test_schema", null)

                assertThat(maskCallsOnCollide.get()).isZero()
                assertThat(registryCalls[collideMidId]?.get() ?: 0).isZero()
                assertThat(countCalls[collideMidId]?.get() ?: 0).isZero()
                assertThat(changeCalls[collideMidId]?.get() ?: 0).isZero()
                assertThat(deleteCalls[collideMidId]?.get() ?: 0).isZero()
                assertThat(tracedSql.filter { it.contains("ducklake_inlined_data_${collideMidId}_", ignoreCase = true) })
                        .isEmpty()
            }

            assertRowsWrittenToParquet(firstPeer)
            assertRowsStayedInlined(collideMid, 3L)
            assertRowsWrittenToParquet(lastPeer)
        }
        finally {
            tryDropAsAdmin("test_schema.$firstPeer")
            tryDropAsAdmin("test_schema.$collideMid")
            tryDropAsAdmin("test_schema.$lastPeer")
        }
    }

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

    private fun activeDataFileCount(schema: String, table: String): Int {
        val catalog = getIsolatedCatalog()
        DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { conn ->
            conn.prepareStatement(
                    "SELECT count(*) FROM ducklake_data_file df " +
                            "JOIN ducklake_table t ON df.table_id = t.table_id " +
                            "JOIN ducklake_schema s ON t.schema_id = s.schema_id " +
                            "WHERE s.schema_name = ? AND s.end_snapshot IS NULL " +
                            "AND t.table_name = ? AND t.end_snapshot IS NULL " +
                            "AND df.end_snapshot IS NULL").use { ps ->
                ps.setString(1, schema)
                ps.setString(2, table)
                ps.executeQuery().use { rs ->
                    rs.next()
                    return rs.getInt(1)
                }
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
                { "user": "policy_writer", "catalog": "ducklake", "allow": "all" },
                { "user": "unrestricted_writer", "catalog": "ducklake", "allow": "all" }
              ],
              "schemas": [
                { "user": "admin", "catalog": ".*", "schema": ".*", "owner": true }
              ],
              "procedures": [
                { "user": ".*", "catalog": "ducklake", "schema": "system", "procedure": ".*", "privileges": ["EXECUTE"] }
              ],
              "tables": [
                { "user": "admin", "catalog": ".*", "schema": ".*", "table": ".*", "privileges": ["SELECT", "INSERT", "UPDATE", "DELETE", "OWNERSHIP"] },
                { "user": "policy_writer", "catalog": "ducklake", "schema": "test_schema", "table": "policy_filtered_.*", "privileges": ["SELECT", "INSERT", "UPDATE"], "filter": "id = 1" },
                { "user": "policy_writer", "catalog": "ducklake", "schema": "test_schema", "table": "policy_masked_.*", "privileges": ["SELECT", "INSERT", "UPDATE"], "columns": [{ "name": "secret", "mask": "'REDACTED'" }] },
                { "user": "policy_writer", "catalog": "ducklake", "schema": "test_schema", "table": "policy_rowid_masked_.*", "privileges": ["SELECT", "INSERT", "UPDATE"], "columns": [{ "name": "${'$'}row_id", "mask": "CAST(0 AS BIGINT)" }] },
                { "user": "policy_writer", "catalog": "ducklake", "schema": "test_schema", "table": "policy_unrestricted_.*", "privileges": ["SELECT", "INSERT", "UPDATE"] },
                { "user": "unrestricted_writer", "catalog": "ducklake", "schema": "test_schema", "table": "policy_.*", "privileges": ["SELECT", "INSERT", "UPDATE"] }
              ]
            }
        """.trimIndent()
    }
}
