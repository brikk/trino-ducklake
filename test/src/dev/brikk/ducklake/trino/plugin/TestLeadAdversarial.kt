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
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.spi.connector.ColumnHandle
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.DynamicFilterSnapshot
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.testing.connector.TestingConnectorSession.SESSION
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode

@Execution(ExecutionMode.SAME_THREAD)
class TestLeadAdversarial : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName() = "lead-adversarial"
    private fun fixture(name:String, type:String, spec:String, rows:String, alter:String="") {
        createDuckdbConnection().use { c -> c.createStatement().use { s ->
            val t = "ducklake_db.test_schema.$name"
            s.execute("CREATE TABLE $t(c $type, v INT)")
            s.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => '$name')")
            s.execute("ALTER TABLE $t SET PARTITIONED BY($spec)")
            s.execute("INSERT INTO $t VALUES $rows")
            if (alter.isNotEmpty()) s.execute("ALTER TABLE $t $alter")
        } }
    }
    @Test fun promotion() {
        fixture("prom", "FLOAT", "bucket(8,c),c", "(0.1,1)", "ALTER c TYPE DOUBLE")
        assertThat(splitPaths("prom",Domain.singleValue(DOUBLE, 0.1f.toDouble()))).hasSize(1)
    }
    @Test fun infinity() {
        fixture("inf", "DATE", "bucket(8,c), year(c)", "(DATE 'infinity',1),(DATE '2020-01-01',2),(NULL,4)")
        assertThat(computeScalar("SELECT sum(v) FROM test_schema.inf WHERE c IS NOT NULL")).isEqualTo(3L)
    }
    private fun splitPaths(tableName: String, domain: Domain): List<String> {
        val isolated = getIsolatedCatalog()
        val config = DucklakeConfig()
                .setCatalogDatabaseUrl(isolated.jdbcUrl)
                .setCatalogDatabaseUser(isolated.user)
                .setCatalogDatabasePassword(isolated.password)
                .setDataPath(isolated.dataDir.toAbsolutePath().toString())
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog: DucklakeCatalog ->
            val snapshotId = catalog.currentSnapshotId
            val table = catalog.getTable("test_schema", tableName, snapshotId)!!
            val column = catalog.getTableColumns(table.tableId, snapshotId).single { it.columnName == "c" }
            val handle = DucklakeColumnHandle(column.columnId, "c", domain.type, true)
            val original = DucklakeTableHandle(
                    "test_schema", tableName, table.tableId, snapshotId,
                    TupleDomain.all(), TupleDomain.all())
            val tableHandle = DucklakeFilterPushdown(catalog)
                    .applyFilter(original, Constraint(TupleDomain.withColumnDomains(mapOf<ColumnHandle, Domain>(handle to domain))))
                    .get().handle as DucklakeTableHandle
            val splitManager = DucklakeSplitManager(catalog, config, DucklakePathResolver(catalog, config), NoopSplitAffinityProvider())
            splitManager.getSplits(null, SESSION, tableHandle, mutableSetOf(), Constraint.alwaysTrue()).use { source ->
                val paths = mutableListOf<String>()
                while (!source.isFinished) {
                    source.getNextBatch(1000, DynamicFilterSnapshot.EMPTY).get().forEach { paths += (it as DucklakeSplit).dataFilePath }
                }
                return paths
            }
        }
    }

}
