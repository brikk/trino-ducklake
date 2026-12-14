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

import io.trino.Session
import io.trino.plugin.base.security.FileBasedSystemAccessControl
import io.trino.plugin.base.security.testing.TestingSystemAccessControlContext
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.security.Identity
import io.trino.testing.QueryRunner
import io.trino.testing.TestingSession.testSessionBuilder
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.nio.file.Files
import java.sql.DriverManager

/**
 * End-to-end RV-02 authorization tests for table-scoped procedures (`add_files`,
 * `rewrite_data_files`, `flush_inlined_data`) using Trino's real [FileBasedSystemAccessControl],
 * two mounted DuckLake catalogs (`ducklake` and `other_ducklake`), and real user identities.
 *
 * Every restricted principal holds `EXECUTE` on `system.*` procedures so tests verify that each
 * table-scoped procedure enforces its appropriate normalized target-table write privileges before
 * catalog reads/mutations or filesystem work — while catalog-wide/orphan maintenance procedures
 * remain out of scope pending the catalog-wide maintenance authorization decision.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestDucklakeTableProcedureAccessControl : AbstractDucklakeCrossEngineTest() {
    private lateinit var otherCatalog: DucklakeCatalogGenerator.IsolatedCatalog

    override fun isolatedCatalogName(): String = "table-procedure-authz"

    override fun createQueryRunner(): QueryRunner {
        val rulesFile = Files.createTempFile("ducklake-table-proc-acl-", ".json")
        rulesFile.toFile().deleteOnExit()
        Files.writeString(rulesFile, RULES_JSON)
        val systemAccessControl = FileBasedSystemAccessControl.Factory().create(
                mapOf("security.config-file" to rulesFile.toAbsolutePath().toString()),
                TestingSystemAccessControlContext())
        val runner = DucklakeQueryRunner.builder()
                .setSystemAccessControl(systemAccessControl)
                .useIsolatedCatalog(isolatedCatalogName())
                .build()

        val server = DucklakeTestCatalogEnvironment.getServer()
        otherCatalog = DucklakeCatalogGenerator.generateIsolatedPostgreSqlCatalog(
                server, "${isolatedCatalogName()}-other")
        val otherProperties = DucklakeTestCatalogEnvironment.connectorProperties(
                DucklakeConfig()
                        .setCatalogDatabaseUrl(otherCatalog.jdbcUrl)
                        .setDataPath(otherCatalog.dataDir.toAbsolutePath().toString())
                        .setCatalogDatabaseUser(otherCatalog.user)
                        .setCatalogDatabasePassword(otherCatalog.password)) +
                mapOf("fs.hadoop.enabled" to "true")
        runner.createCatalog(OTHER_CATALOG, "ducklake", otherProperties)
        return runner
    }

    private fun sessionFor(user: String, catalog: String = "ducklake", schema: String = "test_schema"): Session =
        testSessionBuilder()
                .setIdentity(Identity.ofUser(user))
                .setCatalog(catalog)
                .setSchema(schema)
                .build()

    private fun assertAccessDenied(user: String, sql: String, catalog: String = "ducklake") {
        assertThatThrownBy { computeActual(sessionFor(user, catalog), sql) }
                .hasMessageContaining("Access Denied")
    }

    private fun assertIdentityMismatchRejected(user: String, sql: String) {
        assertTrinoExceptionThrownBy { computeActual(sessionFor(user), sql) }
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("Cannot safely authorize")
    }

    private fun tryDropAsAdmin(qualifiedTable: String) {
        try {
            computeActual(sessionFor("admin"), "DROP TABLE $qualifiedTable")
        }
        catch (_: Exception) {
        }
    }

    private fun tryDropSchemaAsAdmin(qualifiedSchema: String) {
        try {
            computeActual(sessionFor("admin"), "DROP SCHEMA $qualifiedSchema")
        }
        catch (_: Exception) {
        }
    }

    @Test
    fun addFilesEnforcesTargetInsertPrivilegeWithCaseNormalizationAndOwnerWriterControls() {
        val admin = sessionFor("admin")
        val targetDenied = "acl_add_denied"
        val targetInsertOnly = "acl_add_insert_only"
        val targetAllowed = "acl_add_allowed"
        val targetOwned = "acl_add_owned"
        val parquet = getIsolatedCatalog().dataDir.resolve("rv02_add_import.parquet").toAbsolutePath()
        Files.createDirectories(parquet.parent)
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { st ->
                st.execute("COPY (SELECT 10 AS id, 'imported' AS label) TO '$parquet' (FORMAT PARQUET)")
            }
        }
        try {
            for (table in listOf(targetDenied, targetInsertOnly, targetAllowed, targetOwned)) {
                computeActual(admin, "CREATE TABLE test_schema.$table (id INTEGER, label VARCHAR)")
            }

            // EXECUTE-only principal cannot probe nonexistent tables, missing files, or uppercase aliases.
            assertAccessDenied("exec_only",
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', table_name => 'does_not_exist', " +
                            "files => ARRAY['/nonexistent/should_never_be_opened.parquet'])")
            assertAccessDenied("exec_only",
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${targetAllowed.uppercase()}', " +
                            "files => ARRAY['$parquet'])")

            // SELECT-only principal cannot bypass missing INSERT via lowercase or uppercase args.
            assertAccessDenied("table_writer",
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', table_name => '$targetDenied', " +
                            "files => ARRAY['$parquet'])")
            assertAccessDenied("table_writer",
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${targetDenied.uppercase()}', " +
                            "files => ARRAY['$parquet'])")
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$targetDenied")).isEqualTo(0L)

            // INSERT-only writer IS authorized for add_files (including mixed/uppercase normalized args).
            computeActual(sessionFor("table_writer"),
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${targetInsertOnly.uppercase()}', " +
                            "files => ARRAY['$parquet'])")
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$targetInsertOnly")).isEqualTo(1L)

            // INSERT + UPDATE writer IS authorized for add_files.
            computeActual(sessionFor("table_writer"),
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', table_name => '$targetAllowed', " +
                            "files => ARRAY['$parquet'])")
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$targetAllowed")).isEqualTo(1L)

            // Valid table owner control IS authorized on its owned table and denied on unowned tables.
            assertAccessDenied("table_owner",
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', table_name => '$targetAllowed', " +
                            "files => ARRAY['$parquet'])")
            computeActual(sessionFor("table_owner"),
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', table_name => '$targetOwned', " +
                            "files => ARRAY['$parquet'])")
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$targetOwned")).isEqualTo(1L)
        }
        finally {
            for (table in listOf(targetDenied, targetInsertOnly, targetAllowed, targetOwned)) {
                tryDropAsAdmin("ducklake.test_schema.$table")
            }
            Files.deleteIfExists(parquet)
        }
    }

    @Test
    fun rewriteDataFilesEnforcesTargetInsertAndUpdatePrivilegesWithOwnerWriterControls() {
        val admin = sessionFor("admin")
        val targetDenied = "acl_rw_denied"
        val targetInsertOnly = "acl_rw_insert_only"
        val targetAllowed = "acl_rw_allowed"
        val targetOwned = "acl_rw_owned"
        try {
            for (table in listOf(targetDenied, targetInsertOnly, targetAllowed, targetOwned)) {
                computeActual(admin, "CREATE TABLE test_schema.$table (id INTEGER)")
                computeActual(admin, "INSERT INTO test_schema.$table VALUES (1)")
                computeActual(admin, "INSERT INTO test_schema.$table VALUES (2)")
            }

            // EXECUTE-only denied before table resolution (including nonexistent and uppercase targets).
            assertAccessDenied("exec_only",
                    "CALL ducklake.system.rewrite_data_files(schema_name => 'test_schema', table_name => 'missing_tbl')")
            assertAccessDenied("exec_only",
                    "CALL ducklake.system.rewrite_data_files(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${targetAllowed.uppercase()}')")

            // SELECT-only denied (both lowercase and uppercase).
            assertAccessDenied("table_writer",
                    "CALL ducklake.system.rewrite_data_files(schema_name => 'test_schema', table_name => '$targetDenied')")
            assertAccessDenied("table_writer",
                    "CALL ducklake.system.rewrite_data_files(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${targetDenied.uppercase()}')")

            // INSERT-only (no UPDATE) denied for rewrite_data_files.
            assertAccessDenied("table_writer",
                    "CALL ducklake.system.rewrite_data_files(schema_name => 'test_schema', table_name => '$targetInsertOnly')")

            assertThat(activeDataFileCount(getIsolatedCatalog(), "test_schema", targetDenied)).isEqualTo(2)
            assertThat(activeDataFileCount(getIsolatedCatalog(), "test_schema", targetInsertOnly)).isEqualTo(2)

            // Valid writer (INSERT + UPDATE) succeeds, including with uppercase normalized arguments.
            computeActual(sessionFor("table_writer"),
                    "CALL ducklake.system.rewrite_data_files(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${targetAllowed.uppercase()}')")
            assertThat(activeDataFileCount(getIsolatedCatalog(), "test_schema", targetAllowed)).isEqualTo(1)
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$targetAllowed")).isEqualTo(2L)

            // Valid table owner succeeds on owned table and is denied on unowned table.
            assertAccessDenied("table_owner",
                    "CALL ducklake.system.rewrite_data_files(schema_name => 'test_schema', table_name => '$targetDenied')")
            computeActual(sessionFor("table_owner"),
                    "CALL ducklake.system.rewrite_data_files(schema_name => 'test_schema', table_name => '$targetOwned')")
            assertThat(activeDataFileCount(getIsolatedCatalog(), "test_schema", targetOwned)).isEqualTo(1)
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$targetOwned")).isEqualTo(2L)
        }
        finally {
            for (table in listOf(targetDenied, targetInsertOnly, targetAllowed, targetOwned)) {
                tryDropAsAdmin("ducklake.test_schema.$table")
            }
        }
    }

    @Test
    fun flushInlinedDataEnforcesTargetWritePrivilegesAcrossExplicitAndBulkModes() {
        val admin = sessionFor("admin")
        val allowedTable = "acl_flush_allowed"
        val ownedTable = "acl_flush_owned"
        val insertOnlyTable = "acl_flush_insert_only"
        val deniedTable = "acl_flush_denied"
        val privateSchema = "private_acl_schema"
        val privateTable = "acl_flush_secret"
        try {
            computeActual(admin, "CREATE SCHEMA IF NOT EXISTS $privateSchema")
            computeActual(admin, "CREATE TABLE test_schema.$allowedTable (id INTEGER)")
            computeActual(admin, "CREATE TABLE test_schema.$ownedTable (id INTEGER)")
            computeActual(admin, "CREATE TABLE test_schema.$insertOnlyTable (id INTEGER)")
            computeActual(admin, "CREATE TABLE test_schema.$deniedTable (id INTEGER)")
            computeActual(admin, "CREATE TABLE $privateSchema.$privateTable (id INTEGER)")

            writeInlinedRows(getIsolatedCatalog(), "test_schema", allowedTable, "(1), (2)")
            writeInlinedRows(getIsolatedCatalog(), "test_schema", ownedTable, "(5), (6)")
            writeInlinedRows(getIsolatedCatalog(), "test_schema", insertOnlyTable, "(10), (20)")
            writeInlinedRows(getIsolatedCatalog(), "test_schema", deniedTable, "(100), (200)")
            writeInlinedRows(getIsolatedCatalog(), privateSchema, privateTable, "(999)")

            // EXECUTE-only denied on explicit targets (including nonexistent & uppercase) and bulk touches nothing.
            assertAccessDenied("exec_only",
                    "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => 'missing_tbl')")
            assertAccessDenied("exec_only",
                    "CALL ducklake.system.flush_inlined_data(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${allowedTable.uppercase()}')")
            assertAccessDenied("exec_only",
                    "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema')")
            computeActual(sessionFor("exec_only"), "CALL ducklake.system.flush_inlined_data()")
            assertRowsStayedInlined(allowedTable, 2L)
            assertRowsStayedInlined(ownedTable, 2L)

            // SELECT-only, INSERT-only, and private schema denied for table_writer (lowercase & uppercase).
            assertAccessDenied("table_writer",
                    "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$deniedTable')")
            assertAccessDenied("table_writer",
                    "CALL ducklake.system.flush_inlined_data(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${deniedTable.uppercase()}')")
            assertAccessDenied("table_writer",
                    "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$insertOnlyTable')")
            assertAccessDenied("table_writer",
                    "CALL ducklake.system.flush_inlined_data(schema_name => '$privateSchema')")
            assertAccessDenied("table_writer",
                    "CALL ducklake.system.flush_inlined_data(schema_name => '${privateSchema.uppercase()}')")

            // Schema bulk flush as table_writer flushes ONLY allowedTable; unauthorized siblings stay inlined.
            computeActual(sessionFor("table_writer"),
                    "CALL ducklake.system.flush_inlined_data(schema_name => 'TEST_SCHEMA')")
            assertRowsWrittenToParquet(allowedTable)
            assertRowsStayedInlined(ownedTable, 2L)
            assertRowsStayedInlined(insertOnlyTable, 2L)
            assertRowsStayedInlined(deniedTable, 2L)
            assertRowsStayedInlined(privateTable, 1L)

            // Catalog-wide bulk flush as table_writer still touches ONLY authorized tables.
            writeInlinedRows(getIsolatedCatalog(), "test_schema", allowedTable, "(3)")
            computeActual(sessionFor("table_writer"), "CALL ducklake.system.flush_inlined_data()")
            assertRowsStayedInlined(ownedTable, 2L)
            assertRowsStayedInlined(insertOnlyTable, 2L)
            assertRowsStayedInlined(deniedTable, 2L)
            assertRowsStayedInlined(privateTable, 1L)
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$allowedTable")).isEqualTo(3L)

            // Explicit authorized flush succeeds for valid writer (uppercase args) and valid owner.
            writeInlinedRows(getIsolatedCatalog(), "test_schema", allowedTable, "(4)")
            computeActual(sessionFor("table_writer"),
                    "CALL ducklake.system.flush_inlined_data(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${allowedTable.uppercase()}')")
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$allowedTable")).isEqualTo(4L)

            computeActual(sessionFor("table_owner"),
                    "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => '$ownedTable')")
            assertRowsWrittenToParquet(ownedTable)
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.$ownedTable")).isEqualTo(2L)
        }
        finally {
            tryDropAsAdmin("ducklake.test_schema.$allowedTable")
            tryDropAsAdmin("ducklake.test_schema.$ownedTable")
            tryDropAsAdmin("ducklake.test_schema.$insertOnlyTable")
            tryDropAsAdmin("ducklake.test_schema.$deniedTable")
            tryDropAsAdmin("ducklake.$privateSchema.$privateTable")
            tryDropSchemaAsAdmin("ducklake.$privateSchema")
        }
    }

    @Test
    fun crossCatalogPrivilegesCannotAuthorizeProcedureTargetInAnotherCatalog() {
        val admin = sessionFor("admin")
        val sharedTable = "cross_cat_shared"
        val sharedInline = "cross_cat_inline"
        val parquet = getIsolatedCatalog().dataDir.resolve("rv02_cross_cat.parquet").toAbsolutePath()
        Files.createDirectories(parquet.parent)
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { st ->
                st.execute("COPY (SELECT 77 AS id) TO '$parquet' (FORMAT PARQUET)")
            }
        }
        try {
            // Create identically named schema/tables in BOTH catalogs.
            computeActual(admin, "CREATE TABLE ducklake.test_schema.$sharedTable (id INTEGER)")
            computeActual(admin, "INSERT INTO ducklake.test_schema.$sharedTable VALUES (1)")
            computeActual(admin, "INSERT INTO ducklake.test_schema.$sharedTable VALUES (2)")
            computeActual(admin, "CREATE TABLE ducklake.test_schema.$sharedInline (id INTEGER)")
            writeInlinedRows(getIsolatedCatalog(), "test_schema", sharedInline, "(10), (20)")

            computeActual(admin, "CREATE TABLE $OTHER_CATALOG.test_schema.$sharedTable (id INTEGER)")
            computeActual(admin, "INSERT INTO $OTHER_CATALOG.test_schema.$sharedTable VALUES (1)")
            computeActual(admin, "INSERT INTO $OTHER_CATALOG.test_schema.$sharedTable VALUES (2)")
            computeActual(admin, "CREATE TABLE $OTHER_CATALOG.test_schema.$sharedInline (id INTEGER)")
            writeInlinedRows(otherCatalog, "test_schema", sharedInline, "(10), (20)")

            // cross_catalog_writer owns other_ducklake.test_schema.* but has ONLY EXECUTE + SELECT on ducklake.
            // Even when session default catalog is other_ducklake, CALL ducklake.system.* MUST enforce ducklake ACLs.
            assertAccessDenied("cross_catalog_writer",
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', table_name => '$sharedTable', files => ARRAY['$parquet'])",
                    catalog = OTHER_CATALOG)
            assertAccessDenied("cross_catalog_writer",
                    "CALL ducklake.system.rewrite_data_files(" +
                            "schema_name => 'test_schema', table_name => '$sharedTable')",
                    catalog = OTHER_CATALOG)
            assertAccessDenied("cross_catalog_writer",
                    "CALL ducklake.system.flush_inlined_data(" +
                            "schema_name => 'test_schema', table_name => '$sharedInline')",
                    catalog = OTHER_CATALOG)

            // Catalog-prefixed schema argument confusion against ducklake.system.* is denied.
            assertAccessDenied("cross_catalog_writer",
                    "CALL ducklake.system.add_files(" +
                            "schema_name => '$OTHER_CATALOG.test_schema', table_name => '$sharedTable', " +
                            "files => ARRAY['$parquet'])",
                    catalog = OTHER_CATALOG)

            // Bulk flush against ducklake.system.* from other_ducklake session leaves ducklake inline rows untouched.
            computeActual(sessionFor("cross_catalog_writer", catalog = OTHER_CATALOG),
                    "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema')")
            computeActual(sessionFor("cross_catalog_writer", catalog = OTHER_CATALOG),
                    "CALL ducklake.system.flush_inlined_data()")
            assertThat(computeScalar(admin, "SELECT count(*) FROM ducklake.test_schema.$sharedTable")).isEqualTo(2L)
            assertThat(activeDataFileCount(getIsolatedCatalog(), "test_schema", sharedTable)).isEqualTo(2)
            assertRowsStayedInlined(sharedInline, 2L)

            // Positive control: calling other_ducklake.system.* succeeds even when session catalog is ducklake.
            val crossInDucklakeSession = sessionFor("cross_catalog_writer", catalog = "ducklake")
            computeActual(crossInDucklakeSession,
                    "CALL $OTHER_CATALOG.system.add_files(" +
                            "schema_name => 'test_schema', table_name => '$sharedTable', files => ARRAY['$parquet'])")
            assertThat(computeScalar(admin, "SELECT count(*) FROM $OTHER_CATALOG.test_schema.$sharedTable"))
                    .isEqualTo(3L)

            computeActual(crossInDucklakeSession,
                    "CALL $OTHER_CATALOG.system.rewrite_data_files(" +
                            "schema_name => 'test_schema', table_name => '$sharedTable')")
            assertThat(activeDataFileCount(otherCatalog, "test_schema", sharedTable)).isEqualTo(1)

            computeActual(crossInDucklakeSession,
                    "CALL $OTHER_CATALOG.system.flush_inlined_data(" +
                            "schema_name => 'test_schema', table_name => '$sharedInline')")
            assertThat(activeDataFileCount(otherCatalog, "test_schema", sharedInline)).isGreaterThanOrEqualTo(1)
            assertThat(computeScalar(admin, "SELECT count(*) FROM $OTHER_CATALOG.test_schema.$sharedInline"))
                    .isEqualTo(2L)
        }
        finally {
            tryDropAsAdmin("ducklake.test_schema.$sharedTable")
            tryDropAsAdmin("ducklake.test_schema.$sharedInline")
            tryDropAsAdmin("$OTHER_CATALOG.test_schema.$sharedTable")
            tryDropAsAdmin("$OTHER_CATALOG.test_schema.$sharedInline")
            Files.deleteIfExists(parquet)
        }
    }

    @Test
    fun mixedCaseAsciiAndUnicodeCaseFoldingCollisionsAreNormalizedOrRefusedSafely() {
        val admin = sessionFor("admin")
        val writerAe = sessionFor("writer_ae")
        val mixedTable = "Mixed_Ascii_Target"
        val importParquet = getIsolatedCatalog().dataDir.resolve("rv02_unicode_import.parquet").toAbsolutePath()
        Files.createDirectories(importParquet.parent)
        createDuckdbConnection().use { conn ->
            conn.createStatement().use { st ->
                st.execute("COPY (SELECT 99 AS id) TO '$importParquet' (FORMAT PARQUET)")
                st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 1000)")
                st.execute("CREATE TABLE ducklake_db.test_schema.\"$mixedTable\" (id INTEGER)")
                st.execute("INSERT INTO ducklake_db.test_schema.\"$mixedTable\" VALUES (1), (2)")

                // Distinct DuckLake tables ä and Ä fold to the same Trino Locale.ENGLISH SchemaTableName.
                st.execute("CREATE TABLE ducklake_db.test_schema.\"ä\" (id INTEGER)")
                st.execute("CREATE TABLE ducklake_db.test_schema.\"Ä\" (id INTEGER)")
                st.execute("INSERT INTO ducklake_db.test_schema.\"ä\" VALUES (1), (2)")
                st.execute("INSERT INTO ducklake_db.test_schema.\"Ä\" VALUES (10), (20)")

                // Distinct DuckLake schemas s_ä and s_Ä fold to the same Trino Locale.ENGLISH schema name.
                st.execute("CREATE SCHEMA ducklake_db.\"s_ä\"")
                st.execute("CREATE SCHEMA ducklake_db.\"s_Ä\"")
                st.execute("CREATE TABLE ducklake_db.\"s_ä\".t (id INTEGER)")
                st.execute("CREATE TABLE ducklake_db.\"s_Ä\".t (id INTEGER)")
                st.execute("INSERT INTO ducklake_db.\"s_ä\".t VALUES (1)")
                st.execute("INSERT INTO ducklake_db.\"s_Ä\".t VALUES (2)")
            }
        }

        val lowerId = activeTableId(getIsolatedCatalog(), "test_schema", "ä")
        val upperId = activeTableId(getIsolatedCatalog(), "test_schema", "Ä")
        val upperSchemaTableId = activeTableId(getIsolatedCatalog(), "s_Ä", "t")
        assertThat(upperId).isNotEqualTo(lowerId)

        try {
            // 1. Mixed-case ASCII DuckDB table: unauthorized principal denied regardless of arg casing; writer succeeds.
            assertAccessDenied("exec_only",
                    "CALL ducklake.system.flush_inlined_data(" +
                            "schema_name => 'test_schema', table_name => '$mixedTable')")
            assertAccessDenied("exec_only",
                    "CALL ducklake.system.flush_inlined_data(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '${mixedTable.lowercase()}')")
            computeActual(sessionFor("table_writer"),
                    "CALL ducklake.system.flush_inlined_data(" +
                            "schema_name => 'TEST_SCHEMA', table_name => '$mixedTable')")
            assertRowsWrittenToParquet(mixedTable)

            // 2. Unicode table collision (ä vs Ä): writer_ae has ACL ONLY on ä; Ä is rejected across all 3 procedures.
            assertIdentityMismatchRejected("writer_ae",
                    "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema', table_name => 'Ä')")
            assertRowsStayedInlined("Ä", 2L)

            // Bulk flush flushes ä and skips Ä.
            computeActual(writerAe, "CALL ducklake.system.flush_inlined_data(schema_name => 'test_schema')")
            assertRowsWrittenToParquet("ä")
            assertRowsStayedInlined("Ä", 2L)

            // Explicit add_files rejects Ä and allows ä.
            assertIdentityMismatchRejected("writer_ae",
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', table_name => 'Ä', files => ARRAY['$importParquet'])")
            assertThat(activeDataFileCountById(getIsolatedCatalog(), upperId)).isZero()
            computeActual(writerAe,
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 'test_schema', table_name => 'ä', files => ARRAY['$importParquet'])")
            assertThat(computeScalar(admin, "SELECT count(*) FROM test_schema.\"ä\"")).isEqualTo(3L)

            // Explicit rewrite_data_files rejects Ä and compacts ä.
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0)")
                    st.execute("INSERT INTO ducklake_db.test_schema.\"Ä\" VALUES (30)")
                    st.execute("INSERT INTO ducklake_db.test_schema.\"Ä\" VALUES (40)")
                }
            }
            assertThat(activeDataFileCountById(getIsolatedCatalog(), upperId)).isEqualTo(2)
            assertIdentityMismatchRejected("writer_ae",
                    "CALL ducklake.system.rewrite_data_files(schema_name => 'test_schema', table_name => 'Ä')")
            assertThat(activeDataFileCountById(getIsolatedCatalog(), upperId)).isEqualTo(2)
            computeActual(writerAe,
                    "CALL ducklake.system.rewrite_data_files(schema_name => 'test_schema', table_name => 'ä')")
            assertThat(activeDataFileCountById(getIsolatedCatalog(), lowerId)).isEqualTo(1)

            // 3. Unicode schema collision (s_ä vs s_Ä): s_Ä rejected across explicit & bulk; s_ä succeeds.
            assertIdentityMismatchRejected("writer_ae",
                    "CALL ducklake.system.flush_inlined_data(schema_name => 's_Ä', table_name => 't')")
            assertIdentityMismatchRejected("writer_ae",
                    "CALL ducklake.system.flush_inlined_data(schema_name => 's_Ä')")
            assertIdentityMismatchRejected("writer_ae",
                    "CALL ducklake.system.add_files(" +
                            "schema_name => 's_Ä', table_name => 't', files => ARRAY['$importParquet'])")
            assertThat(activeDataFileCountById(getIsolatedCatalog(), upperSchemaTableId)).isZero()

            computeActual(writerAe, "CALL ducklake.system.flush_inlined_data()")
            assertThat(activeDataFileCountById(getIsolatedCatalog(), upperSchemaTableId)).isZero()
            assertThat(activeDataFileCount(getIsolatedCatalog(), "s_ä", "t")).isEqualTo(1)
        }
        finally {
            createDuckdbConnection().use { conn ->
                conn.createStatement().use { st ->
                    st.execute("DROP TABLE IF EXISTS ducklake_db.test_schema.\"$mixedTable\"")
                    st.execute("DROP TABLE IF EXISTS ducklake_db.test_schema.\"ä\"")
                    st.execute("DROP TABLE IF EXISTS ducklake_db.test_schema.\"Ä\"")
                    st.execute("DROP TABLE IF EXISTS ducklake_db.\"s_ä\".t")
                    st.execute("DROP TABLE IF EXISTS ducklake_db.\"s_Ä\".t")
                    st.execute("DROP SCHEMA IF EXISTS ducklake_db.\"s_ä\"")
                    st.execute("DROP SCHEMA IF EXISTS ducklake_db.\"s_Ä\"")
                }
            }
            Files.deleteIfExists(importParquet)
        }
    }

    private fun writeInlinedRows(
            catalog: DucklakeCatalogGenerator.IsolatedCatalog,
            schema: String,
            table: String,
            valuesSql: String,
    ) {
        DucklakeTestCatalogEnvironment.createDuckdbConnection(
                catalog.duckDbAttachUri, catalog.dataDir.toAbsolutePath().toString(), "ducklake_db").use { conn ->
            conn.createStatement().use { st ->
                st.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 1000)")
                st.execute("INSERT INTO ducklake_db.$schema.$table VALUES $valuesSql")
            }
        }
    }

    private fun activeTableId(
            catalog: DucklakeCatalogGenerator.IsolatedCatalog,
            schema: String,
            table: String,
    ): Long {
        DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { conn ->
            conn.prepareStatement(
                    "SELECT t.table_id FROM ducklake_table t " +
                            "JOIN ducklake_schema s ON t.schema_id = s.schema_id " +
                            "WHERE s.schema_name = ? AND s.end_snapshot IS NULL " +
                            "AND t.table_name = ? AND t.end_snapshot IS NULL").use { ps ->
                ps.setString(1, schema)
                ps.setString(2, table)
                ps.executeQuery().use { rs ->
                    check(rs.next()) { "Table not found: $schema.$table" }
                    return rs.getLong(1)
                }
            }
        }
    }

    private fun activeDataFileCount(
            catalog: DucklakeCatalogGenerator.IsolatedCatalog,
            schema: String,
            table: String,
    ): Int = activeDataFileCountById(catalog, activeTableId(catalog, schema, table))

    private fun activeDataFileCountById(
            catalog: DucklakeCatalogGenerator.IsolatedCatalog,
            tableId: Long,
    ): Int {
        DriverManager.getConnection(catalog.jdbcUrl, catalog.user, catalog.password).use { conn ->
            conn.prepareStatement(
                    "SELECT count(*) FROM ducklake_data_file WHERE table_id = ? AND end_snapshot IS NULL").use { ps ->
                ps.setLong(1, tableId)
                ps.executeQuery().use { rs ->
                    rs.next()
                    return rs.getInt(1)
                }
            }
        }
    }

    companion object {
        private const val OTHER_CATALOG: String = "other_ducklake"

        private val RULES_JSON: String = """
            {
              "catalogs": [
                { "user": "admin", "catalog": ".*", "allow": "all" },
                { "user": "exec_only", "catalog": "ducklake", "allow": "all" },
                { "user": "table_writer", "catalog": "ducklake", "allow": "all" },
                { "user": "table_owner", "catalog": "ducklake", "allow": "all" },
                { "user": "cross_catalog_writer", "catalog": "(ducklake|other_ducklake)", "allow": "all" },
                { "user": "writer_ae", "catalog": "ducklake", "allow": "all" }
              ],
              "schemas": [
                { "user": "admin", "catalog": ".*", "schema": ".*", "owner": true },
                { "user": "cross_catalog_writer", "catalog": "other_ducklake", "schema": "test_schema", "owner": true }
              ],
              "procedures": [
                { "user": ".*", "catalog": "(ducklake|other_ducklake)", "schema": "system", "procedure": ".*", "privileges": ["EXECUTE"] }
              ],
              "tables": [
                { "user": "admin", "catalog": ".*", "schema": ".*", "table": ".*", "privileges": ["SELECT", "INSERT", "UPDATE", "DELETE", "OWNERSHIP"] },
                { "user": "table_writer", "catalog": "ducklake", "schema": "test_schema", "table": "acl_.*_allowed", "privileges": ["SELECT", "INSERT", "UPDATE"] },
                { "user": "table_writer", "catalog": "ducklake", "schema": "test_schema", "table": "mixed_ascii_target", "privileges": ["SELECT", "INSERT", "UPDATE"] },
                { "user": "table_writer", "catalog": "ducklake", "schema": "test_schema", "table": "acl_.*_insert_only", "privileges": ["SELECT", "INSERT"] },
                { "user": "table_writer", "catalog": "ducklake", "schema": "test_schema", "table": "acl_.*_denied", "privileges": ["SELECT"] },
                { "user": "table_owner", "catalog": "ducklake", "schema": "test_schema", "table": "acl_.*_owned", "privileges": ["SELECT", "INSERT", "UPDATE", "DELETE", "OWNERSHIP"] },
                { "user": "cross_catalog_writer", "catalog": "other_ducklake", "schema": "test_schema", "table": ".*", "privileges": ["SELECT", "INSERT", "UPDATE", "DELETE", "OWNERSHIP"] },
                { "user": "cross_catalog_writer", "catalog": "ducklake", "schema": "test_schema", "table": ".*", "privileges": ["SELECT"] },
                { "user": "writer_ae", "catalog": "ducklake", "schema": "test_schema", "table": "ä", "privileges": ["SELECT", "INSERT", "UPDATE", "DELETE", "OWNERSHIP"] },
                { "user": "writer_ae", "catalog": "ducklake", "schema": "s_ä", "table": ".*", "privileges": ["SELECT", "INSERT", "UPDATE", "DELETE", "OWNERSHIP"] }
              ]
            }
        """.trimIndent()
    }
}
