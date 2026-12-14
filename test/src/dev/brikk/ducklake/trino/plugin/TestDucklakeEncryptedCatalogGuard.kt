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

import io.trino.testing.QueryRunner
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

/**
 * The connector has no Parquet modular-encryption reader/writer. An encrypted lake must fail at
 * table-handle resolution, procedure admission, and change-feed analysis with the same useful
 * error — before encrypted bytes reach the Parquet reader, before any procedure reads/writes data
 * or touches storage, and before an inlined split can return only part of the table. Metadata
 * tables remain readable so an operator can inspect the lake; metadata-only DDL remains permitted
 * by the catalog library.
 */
class TestDucklakeEncryptedCatalogGuard : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName(): String = "encrypted-catalog-guard"

    override fun createQueryRunner(): QueryRunner =
        DucklakeQueryRunner.builder()
                .useIsolatedCatalog(isolatedCatalogName(), qualifyDataPath = true)
                .addConnectorProperty("fs.local.enabled", "true")
                .addConnectorProperty("local.location", "/")
                .addConnectorProperty("ducklake.maintenance.admin-users", "user")
                .addConnectorProperty("ducklake.remove-orphan-files.storage-root-ownership", "dedicated")
                .build()

    @Test
    fun encryptedLakeFailsClearlyBeforeDataReadButKeepsMetadataAccessible()
    {
        val isolated = getIsolatedCatalog()
        val encryptedError = ".*DuckLake catalog is encrypted; this connector cannot read encrypted data files.*"

        // Plaintext controls: normal table, CDC functions, and maintenance procedures succeed before encryption.
        computeActual("CREATE TABLE test_schema.enc_target (id BIGINT)")
        computeActual("INSERT INTO test_schema.enc_target VALUES (1)")
        val startSnap = latestSnapshotId(isolated)
        computeActual("INSERT INTO test_schema.enc_target VALUES (2)")
        assertThat(computeActual("SELECT count(*) FROM test_schema.enc_target").onlyValue as Long).isEqualTo(2L)
        assertThat(computeActual(
                "SELECT count(*) FROM TABLE(system.table_insertions(schema_name => 'test_schema', table_name => 'enc_target', start_snapshot => $startSnap))")
                .onlyValue as Long).isEqualTo(2L)
        assertThat(computeActual(
                "SELECT count(*) FROM TABLE(system.table_deletions(schema_name => 'test_schema', table_name => 'enc_target', start_snapshot => $startSnap))")
                .onlyValue as Long).isEqualTo(0L)
        assertThat(computeActual(
                "SELECT count(*) FROM TABLE(system.table_changes(schema_name => 'test_schema', table_name => 'enc_target', start_snapshot => $startSnap))")
                .onlyValue as Long).isEqualTo(2L)
        computeActual("CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => 'enc_target')")
        computeActual("CALL system.flush_inlined_data(schema_name => 'test_schema', table_name => 'enc_target')")
        computeActual("CALL system.expire_snapshots(retention_threshold => '7d', dry_run => true)")
        computeActual("CALL system.cleanup_old_files(retention_threshold => '7d', dry_run => true)")
        computeActual("CALL system.remove_orphan_files(schema_name => 'test_schema', table_name => 'enc_target', retention_threshold => '7d', dry_run => true)")

        // Seed two small files so rewrite_data_files has compactable sources if it bypassed the guard.
        computeActual("INSERT INTO test_schema.enc_target VALUES (3)")
        computeActual("INSERT INTO test_schema.enc_target VALUES (4)")

        val snapshotBeforeEncrypt = latestSnapshotId(isolated)
        val filesBeforeEncrypt = listRegularFiles(isolated.dataDir)
        val sampleFile = filesBeforeEncrypt.first { it.endsWith(".parquet") }

        setCatalogEncrypted(isolated, true)
        try {
            assertQueryFails("SELECT * FROM test_schema.simple_table", encryptedError)

            // Change-feed table functions apply the exact same encrypted-catalog refusal.
            assertQueryFails(
                    "SELECT * FROM TABLE(system.table_insertions(schema_name => 'test_schema', table_name => 'enc_target', start_snapshot => $startSnap))",
                    encryptedError)
            assertQueryFails(
                    "SELECT * FROM TABLE(system.table_deletions(schema_name => 'test_schema', table_name => 'enc_target', start_snapshot => $startSnap))",
                    encryptedError)
            assertQueryFails(
                    "SELECT * FROM TABLE(system.table_changes(schema_name => 'test_schema', table_name => 'enc_target', start_snapshot => $startSnap))",
                    encryptedError)

            // Maintenance procedures apply the exact same refusal before reading data, writing catalog, or touching storage.
            assertQueryFails(
                    "CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => 'enc_target')",
                    encryptedError)
            assertQueryFails(
                    "CALL system.rewrite_data_files(schema_name => 'test_schema', table_name => 'enc_target', reclaim_sources_immediately => true)",
                    encryptedError)
            assertQueryFails(
                    "CALL system.flush_inlined_data(schema_name => 'test_schema', table_name => 'enc_target')",
                    encryptedError)
            assertQueryFails("CALL system.flush_inlined_data()", encryptedError)
            assertQueryFails(
                    "CALL system.add_files(schema_name => 'test_schema', table_name => 'enc_target', files => ARRAY['$sampleFile'])",
                    encryptedError)
            assertQueryFails("CALL system.expire_snapshots(retention_threshold => '7d', dry_run => true)", encryptedError)
            assertQueryFails("CALL system.expire_snapshots(snapshot_ids => ARRAY[$startSnap])", encryptedError)
            assertQueryFails("CALL system.cleanup_old_files(retention_threshold => '7d', dry_run => true)", encryptedError)
            assertQueryFails(
                    "CALL system.remove_orphan_files(schema_name => 'test_schema', table_name => 'enc_target', retention_threshold => '7d', dry_run => true)",
                    encryptedError)

            // None of the refused CDC/procedure calls advanced the catalog or created/removed any file on disk.
            assertThat(latestSnapshotId(isolated)).isEqualTo(snapshotBeforeEncrypt)
            assertThat(listRegularFiles(isolated.dataDir)).isEqualTo(filesBeforeEncrypt)

            // The metadata-table path resolves the base table but reads no encrypted data file.
            assertThat(computeActual("SELECT count(*) FROM test_schema.\"simple_table\$snapshots\"").onlyValue as Long)
                    .isGreaterThan(0)
            // Metadata-only DDL remains useful for diagnosis/administration.
            computeActual("CREATE SCHEMA encrypted_admin")
            computeActual("DROP SCHEMA encrypted_admin")
        }
        finally {
            setCatalogEncrypted(isolated, false)
        }
    }

    private fun setCatalogEncrypted(isolated: DucklakeCatalogGenerator.IsolatedCatalog, encrypted: Boolean) {
        DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
            connection.createStatement().use { statement ->
                statement.executeUpdate(
                        "UPDATE ducklake_metadata SET value = '${if (encrypted) "true" else "false"}' WHERE key = 'encrypted'")
            }
        }
    }

    private fun latestSnapshotId(isolated: DucklakeCatalogGenerator.IsolatedCatalog): Long =
            DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { connection ->
                connection.createStatement().use { statement ->
                    statement.executeQuery("SELECT max(snapshot_id) FROM ducklake_snapshot").use { rs ->
                        assertThat(rs.next()).isTrue()
                        rs.getLong(1)
                    }
                }
            }

    private fun listRegularFiles(root: Path): Set<String> =
            Files.walk(root).use { stream ->
                stream.filter { Files.isRegularFile(it) }
                        .map { it.toAbsolutePath().normalize().toString() }
                        .toList()
                        .toSet()
            }
}
