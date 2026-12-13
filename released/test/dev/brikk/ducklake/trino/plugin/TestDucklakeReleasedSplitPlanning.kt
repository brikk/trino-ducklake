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
import io.airlift.slice.Slices
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.spi.TrinoException
import io.trino.spi.connector.Constraint
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.VarcharType.VARCHAR
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.CancellationException
import java.util.function.Supplier

/**
 * Verifies released 1.0 split planning using legacy-enabled [JdbcDucklakeCatalog.getDataFilesPage],
 * file/path accounting, and by-ID partition lookups.
 */
class TestDucklakeReleasedSplitPlanning {
    @TempDir
    lateinit var tempDir: Path

    @Test
    fun pagedActiveFilesAndByIdPartitionLookupsPlanExactSplitsAndEnforceFileBudget() {
        val db = tempDir.resolve("metadata.db")
        val data = Files.createDirectories(tempDir.resolve("data"))
        DriverManager.getConnection("jdbc:duckdb:").use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("INSTALL ducklake; LOAD ducklake")
                stmt.execute(
                    "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.0', " +
                        "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')",
                )
                stmt.execute("CALL lake.set_option('data_inlining_row_limit', 0)")
                stmt.execute("CREATE TABLE lake.multi(i INTEGER)")
                stmt.execute("INSERT INTO lake.multi VALUES (1), (2)")
                stmt.execute("INSERT INTO lake.multi VALUES (3), (4)")
                stmt.execute("DELETE FROM lake.multi WHERE i = 2")
                stmt.execute("CREATE TABLE lake.single(i INTEGER)")
                stmt.execute("INSERT INTO lake.single VALUES (7)")
                stmt.execute("CREATE TABLE lake.part(i INTEGER, region VARCHAR)")
                stmt.execute("ALTER TABLE lake.part SET PARTITIONED BY (region)")
                stmt.execute("INSERT INTO lake.part VALUES (1, 'us'), (2, 'eu'), (3, 'ap')")
                stmt.execute("DETACH lake")
            }
        }

        val config = DucklakeConfig()
            .setCatalogDatabaseUrl("jdbc:duckdb:$db")
            .setDataPath(data.toString())
            .setCatalogFormatVersion("1.0")
            .setMaxCatalogConnections(1)
            .setReadPageSize(1)
            .setReadMaxFiles(10)

        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog ->
            val pathResolver = DucklakePathResolver(catalog, config)
            val splitManager = DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
            val ids = catalog.readSession(Supplier {
                val snap = catalog.currentSnapshotId
                val multi = checkNotNull(catalog.getTable("main", "multi", snap))
                val single = checkNotNull(catalog.getTable("main", "single", snap))
                val part = checkNotNull(catalog.getTable("main", "part", snap))
                val regionCol = catalog.getTableColumns(part.tableId, snap).single { it.columnName == "region" }
                TableIds(snap, multi.tableId, single.tableId, part.tableId, regionCol.columnId)
            })

            // Multi-file table with a delete file planned across 1-row pages.
            val multiSplits = allSplits(
                splitManager,
                DucklakeTableHandle("main", "multi", ids.multiId, ids.snapshotId),
                Constraint.alwaysTrue(),
            )
            assertThat(multiSplits).hasSize(2)
            assertThat(multiSplits.count { it.deleteFilePaths.isNotEmpty() }).isEqualTo(1)

            // Partitioned table: by-ID partition spec & value lookups prune to the matching partition
            // and carry the identity partition value for projection.
            val regionHandle = DucklakeColumnHandle(ids.regionColId, "region", VARCHAR, true)
            val usDomain = TupleDomain.withColumnDomains(
                mapOf(regionHandle to Domain.singleValue(VARCHAR, Slices.utf8Slice("us"))),
            )
            val partHandle = DucklakeTableHandle(
                "main", "part", ids.partId, ids.snapshotId,
                unenforcedPredicate = usDomain,
                enforcedPredicate = usDomain,
            )
            val partSplits = allSplits(splitManager, partHandle, Constraint.alwaysTrue())
            assertThat(partSplits).hasSize(1)
            assertThat(partSplits.single().partitionValuesByColumnId[ids.regionColId]).isEqualTo("us")

            // File descriptor budget rejects multi-file table before emitting partial splits, and recovers on single.
            val tightConfig = DucklakeConfig()
                .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                .setDataPath(data.toString())
                .setCatalogFormatVersion("1.0")
                .setMaxCatalogConnections(1)
                .setReadPageSize(1)
                .setReadMaxFiles(1)
            val tightManager = DucklakeSplitManager(catalog, tightConfig, pathResolver, NoopSplitAffinityProvider())
            assertThatThrownBy {
                allSplits(tightManager, DucklakeTableHandle("main", "multi", ids.multiId, ids.snapshotId), Constraint.alwaysTrue())
            }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("total file descriptor budget")
            val singleSplits = allSplits(
                tightManager,
                DucklakeTableHandle("main", "single", ids.singleId, ids.snapshotId),
                Constraint.alwaysTrue(),
            )
            assertThat(singleSplits).hasSize(1)

            // Thread interruption fails split planning immediately without partial splits.
            Thread.currentThread().interrupt()
            try {
                assertThatThrownBy {
                    allSplits(splitManager, DucklakeTableHandle("main", "single", ids.singleId, ids.snapshotId), Constraint.alwaysTrue())
                }.isInstanceOf(CancellationException::class.java)
            } finally {
                Thread.interrupted()
            }
        }
    }

    private data class TableIds(
        val snapshotId: Long,
        val multiId: Long,
        val singleId: Long,
        val partId: Long,
        val regionColId: Long,
    )
}
