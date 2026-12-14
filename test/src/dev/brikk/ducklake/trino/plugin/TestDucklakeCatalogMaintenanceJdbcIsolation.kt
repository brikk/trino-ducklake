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

import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.sql.Statement
import java.util.UUID

class TestDucklakeCatalogMaintenanceJdbcIsolation {
    @TempDir
    lateinit var tempDir: Path

    @Test
    fun postgresOwnerAndSiblingHistoryUseTransactionLocalIsolation() {
        val warehouse = Files.createDirectory(tempDir.resolve("warehouse")).toUri().toString()
        val database = "owner_history_${UUID.randomUUID().toString().replace("-", "")}"
        val config = DucklakeTestCatalogEnvironment.createPostgresCatalog(database, warehouse)
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog ->
            catalog.createSchema("history")
            val observers = mutableListOf<HistoryConnection>()
            val locations = DucklakeStorageLocations(catalog, config) { url, properties ->
                HistoryConnection(DriverManager.getConnection(url, properties)).also { observers.add(it) }
            }

            locations.verifyOwnerHistory(catalog.getCleanupDataPath(), catalog.currentSnapshotId, budget())
            locations.visitRoots(budget()) {}

            assertThat(observers).hasSize(2).allSatisfy { connection ->
                assertThat(connection.setup).containsExactly(
                        "manual commit", "read only", EXPECTED_ISOLATION_SQL)
                assertThat(connection.metadataReads).isGreaterThan(0)
                assertThat(connection.isClosed).isTrue()
            }
        }
    }

    private fun budget() = DucklakeStorageLocations.Budget(2, 50, 20_000) {}

    private class HistoryConnection(private val physical: Connection) : Connection by physical {
        val setup = mutableListOf<String>()
        var metadataReads = 0
            private set
        private var backendPid: Int? = null

        override fun setAutoCommit(autoCommit: Boolean) {
            assertThat(autoCommit).isFalse()
            setup.add("manual commit")
            physical.autoCommit = autoCommit
        }

        override fun setReadOnly(readOnly: Boolean) {
            assertThat(readOnly).isTrue()
            assertThat(physical.autoCommit).isFalse()
            setup.add("read only")
            physical.isReadOnly = readOnly
        }

        override fun setTransactionIsolation(level: Int) {
            throw AssertionError("PostgreSQL owner history must not set session-level isolation")
        }

        override fun createStatement(): Statement {
            val statement = physical.createStatement()
            return object : Statement by statement {
                override fun execute(sql: String): Boolean {
                    assertThat(physical.autoCommit).isFalse()
                    assertThat(setup).containsExactly("manual commit", "read only")
                    assertThat(sql).isEqualTo(EXPECTED_ISOLATION_SQL)
                    setup.add(sql)
                    return statement.execute(sql)
                }
            }
        }

        override fun prepareStatement(sql: String): PreparedStatement {
            assertThat(setup).containsExactly("manual commit", "read only", EXPECTED_ISOLATION_SQL)
            physical.createStatement().use { statement ->
                statement.executeQuery(
                        "SELECT current_setting('transaction_isolation'), current_setting('transaction_read_only'), pg_backend_pid()")
                        .use { rows ->
                            check(rows.next())
                            assertThat(rows.getString(1)).isEqualTo("repeatable read")
                            assertThat(rows.getString(2)).isEqualTo("on")
                            val pid = rows.getInt(3)
                            assertThat(pid).isEqualTo(backendPid ?: pid)
                            backendPid = pid
                        }
            }
            metadataReads++
            return physical.prepareStatement(sql)
        }
    }

    private companion object {
        const val EXPECTED_ISOLATION_SQL = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"
    }
}
