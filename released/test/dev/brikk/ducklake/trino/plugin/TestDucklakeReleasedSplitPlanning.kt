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
 * Verifies released 1.0 split planning: generous normal split limits (>10k files pass while
 * explicit normal ceilings fail), legacy NULL partition_id compatibility, `$path` pruning before
 * partition lookups, and interruption handling.
 */
class TestDucklakeReleasedSplitPlanning {
    @TempDir
    lateinit var tempDir: Path

    @Test
    fun normalSplitPlanningSupportsOver10kFilesAndEnforcesSeparateNormalCeiling() {
        val db = tempDir.resolve("over10k.db")
        val data = Files.createDirectories(tempDir.resolve("data-over10k"))
        DriverManager.getConnection("jdbc:duckdb:").use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("INSTALL ducklake; LOAD ducklake")
                stmt.execute(
                    "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.0', " +
                        "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')",
                )
                stmt.execute("CALL lake.set_option('data_inlining_row_limit', 0)")
                stmt.execute("CREATE TABLE lake.big(i INTEGER)")
                stmt.execute("INSERT INTO lake.big VALUES (1)")
                stmt.execute("CREATE TABLE lake.small(i INTEGER)")
                stmt.execute("INSERT INTO lake.small VALUES (7)")
                stmt.execute("DETACH lake")
            }
        }
        // Author 10,000 additional active parquet data file rows so the table has 10,001 files
        // (> candidate's 10,000 max-files threshold).
        DriverManager.getConnection("jdbc:duckdb:$db").use { conn ->
            conn.createStatement().use { stmt ->
                val (tableId, beginSnap, maxFileId) = stmt.executeQuery(
                    "SELECT t.table_id, t.begin_snapshot, COALESCE((SELECT max(data_file_id) FROM ducklake_data_file), 0) " +
                        "FROM ducklake_table t WHERE t.table_name = 'big' AND t.end_snapshot IS NULL",
                ).use { rs ->
                    check(rs.next())
                    Triple(rs.getLong(1), rs.getLong(2), rs.getLong(3))
                }
                stmt.execute(
                    "INSERT INTO ducklake_data_file " +
                        "(data_file_id, table_id, begin_snapshot, end_snapshot, file_order, path, path_is_relative, " +
                        "file_format, record_count, file_size_bytes, footer_size, row_id_start, partition_id) " +
                        "SELECT ${maxFileId + 1} + r, $tableId, $beginSnap, NULL, r + 1, " +
                        "'f_' || CAST(r AS VARCHAR) || '.parquet', TRUE, 'parquet', 1, 128, 64, r + 1, NULL " +
                        "FROM range(10000) t(r)",
                )
            }
        }

        // Candidate ducklake.read.max-files=1 must NOT cap normal 1.0 split planning.
        val config = DucklakeConfig()
            .setCatalogDatabaseUrl("jdbc:duckdb:$db")
            .setDataPath(data.toString())
            .setCatalogFormatVersion("1.0")
            .setMaxCatalogConnections(1)
            .setReadMaxFiles(1)

        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog ->
            val pathResolver = DucklakePathResolver(catalog, config)
            val splitManager = DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
            val (snapshotId, bigId, smallId) = catalog.readSession(Supplier {
                val snap = catalog.currentSnapshotId
                val big = checkNotNull(catalog.getTable("main", "big", snap))
                val small = checkNotNull(catalog.getTable("main", "small", snap))
                Triple(snap, big.tableId, small.tableId)
            })

            val bigSplits = allSplits(
                splitManager,
                DucklakeTableHandle("main", "big", bigId, snapshotId),
                Constraint.alwaysTrue(),
            )
            assertThat(bigSplits).hasSize(10_001)

            // Normal aggregate ceiling (files / pages / metadata rows) still rejects loudly and recovers.
            val fileCappedManager = DucklakeSplitManager(
                catalog, config, pathResolver, NoopSplitAffinityProvider(),
                SplitPlanningLimits(pageSize = 1024, maxFiles = 10_000),
            )
            assertThatThrownBy {
                allSplits(fileCappedManager, DucklakeTableHandle("main", "big", bigId, snapshotId), Constraint.alwaysTrue())
            }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("total file descriptor budget")
            assertThat(
                allSplits(fileCappedManager, DucklakeTableHandle("main", "small", smallId, snapshotId), Constraint.alwaysTrue()),
            ).hasSize(1)

            val pageCappedManager = DucklakeSplitManager(
                catalog, config, pathResolver, NoopSplitAffinityProvider(),
                SplitPlanningLimits(pageSize = 1024, maxPages = 5),
            )
            assertThatThrownBy {
                allSplits(pageCappedManager, DucklakeTableHandle("main", "big", bigId, snapshotId), Constraint.alwaysTrue())
            }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("total split planning page budget")
        }
    }

    @Test
    fun preservesLegacyNullPartitionIdFilesAndPrunesPathBeforePartitionLookups() {
        val db = tempDir.resolve("legacy-part.db")
        val data = Files.createDirectories(tempDir.resolve("data-legacy-part"))
        DriverManager.getConnection("jdbc:duckdb:").use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("INSTALL ducklake; LOAD ducklake")
                stmt.execute(
                    "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.0', " +
                        "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')",
                )
                stmt.execute("CALL lake.set_option('data_inlining_row_limit', 0)")
                stmt.execute("CREATE TABLE lake.part(i INTEGER, region VARCHAR)")
                stmt.execute("ALTER TABLE lake.part SET PARTITIONED BY (region)")
                stmt.execute("INSERT INTO lake.part VALUES (1, 'us'), (2, 'eu'), (3, 'ap')")
                stmt.execute("DELETE FROM lake.part WHERE i = 3")
                stmt.execute("DETACH lake")
            }
        }

        // Convert the 'us' file into a legacy NULL partition_id file that still carries its
        // ducklake_file_partition_value row under the single active spec.
        DriverManager.getConnection("jdbc:duckdb:$db").use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute(
                    "UPDATE ducklake_data_file SET partition_id = NULL " +
                        "WHERE data_file_id IN (SELECT data_file_id FROM ducklake_file_partition_value WHERE partition_value = 'us')",
                )
            }
        }

        val config = DucklakeConfig()
            .setCatalogDatabaseUrl("jdbc:duckdb:$db")
            .setDataPath(data.toString())
            .setCatalogFormatVersion("1.0")
            .setMaxCatalogConnections(1)

        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog ->
            val pathResolver = DucklakePathResolver(catalog, config)
            val splitManager = DucklakeSplitManager(
                catalog, config, pathResolver, NoopSplitAffinityProvider(),
                SplitPlanningLimits(pageSize = 1),
            )
            val (snapshotId, partId, regionColId) = catalog.readSession(Supplier {
                val snap = catalog.currentSnapshotId
                val part = checkNotNull(catalog.getTable("main", "part", snap))
                val regionCol = catalog.getTableColumns(part.tableId, snap).single { it.columnName == "region" }
                Triple(snap, part.tableId, regionCol.columnId)
            })

            // Legacy NULL partition_id file matches pruning and projects identity partition value 'us'.
            val regionHandle = DucklakeColumnHandle(regionColId, "region", VARCHAR, true)
            val usDomain = TupleDomain.withColumnDomains(
                mapOf(regionHandle to Domain.singleValue(VARCHAR, Slices.utf8Slice("us"))),
            )
            val usSplits = allSplits(
                splitManager,
                DucklakeTableHandle(
                    "main", "part", partId, snapshotId,
                    unenforcedPredicate = usDomain,
                    enforcedPredicate = usDomain,
                ),
                Constraint.alwaysTrue(),
            )
            assertThat(usSplits).hasSize(1)
            assertThat(usSplits.single().partitionValuesByColumnId[regionColId]).isEqualTo("us")

            // Non-null partition_id file still prunes and projects via by-ID lookup.
            val euDomain = TupleDomain.withColumnDomains(
                mapOf(regionHandle to Domain.singleValue(VARCHAR, Slices.utf8Slice("eu"))),
            )
            val euSplits = allSplits(
                splitManager,
                DucklakeTableHandle(
                    "main", "part", partId, snapshotId,
                    unenforcedPredicate = euDomain,
                    enforcedPredicate = euDomain,
                ),
                Constraint.alwaysTrue(),
            )
            assertThat(euSplits).hasSize(1)
            assertThat(euSplits.single().partitionValuesByColumnId[regionColId]).isEqualTo("eu")

            // $path filter eliminates files before partition lookups (tight metadata row cap would
            // fail if partition values were loaded for eliminated files).
            val nonMatchingPathDomain = TupleDomain.withColumnDomains(
                mapOf(VirtualKind.PATH.columnHandle() to Domain.singleValue(VARCHAR, Slices.utf8Slice("/no/such/file.parquet"))),
            )
            val tightRowsManager = DucklakeSplitManager(
                catalog, config, pathResolver, NoopSplitAffinityProvider(),
                SplitPlanningLimits(pageSize = 1024, maxMetadataRows = 3),
            )
            val emptySplits = allSplits(
                tightRowsManager,
                DucklakeTableHandle(
                    "main", "part", partId, snapshotId,
                    unenforcedPredicate = nonMatchingPathDomain.intersect(euDomain),
                    enforcedPredicate = euDomain,
                ),
                Constraint.alwaysTrue(),
            )
            assertThat(emptySplits).isEmpty()

            // Interruption fails split planning cleanly without emitting partial splits.
            Thread.currentThread().interrupt()
            try {
                assertThatThrownBy {
                    allSplits(splitManager, DucklakeTableHandle("main", "part", partId, snapshotId), Constraint.alwaysTrue())
                }.isInstanceOf(CancellationException::class.java)
            } finally {
                Thread.interrupted()
            }
        }
    }
}
