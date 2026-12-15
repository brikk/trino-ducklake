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
import dev.brikk.ducklake.catalog.DucklakeInvalidOperationException
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.airlift.slice.Slices
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.TrinoException
import io.trino.spi.connector.Constraint
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.Range
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.predicate.ValueSet
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.TimestampType.TIMESTAMP_MICROS
import io.trino.spi.type.VarcharType.VARCHAR
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.time.LocalDate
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
                stmt.execute("CREATE TABLE lake.big(i INTEGER, d DATE, ts TIMESTAMP)")
                stmt.execute("INSERT INTO lake.big SELECT i, DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00' FROM range(3) t(i)")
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
                        "'f_' || CAST(r AS VARCHAR) || '.parquet', TRUE, 'parquet', 3, 128, 64, 3 * r + 3, NULL " +
                        "FROM range(10000) t(r)",
                )
                stmt.execute(
                    "INSERT INTO ducklake_file_column_stats " +
                        "(table_id, data_file_id, column_id, min_value, max_value, null_count, value_count) " +
                        "SELECT f.table_id, f.data_file_id, c.column_id, " +
                        "CASE WHEN c.column_name='d' THEN '2000-01-01' ELSE '2000-01-01 00:00:00' END, " +
                        "CASE WHEN c.column_name='d' THEN '2000-12-31' ELSE '2000-12-31 23:59:59.999999' END, 0, 3 " +
                        "FROM ducklake_data_file f JOIN ducklake_column c ON c.table_id=f.table_id " +
                        "WHERE f.table_id=$tableId AND f.data_file_id>$maxFileId AND c.column_name IN ('d', 'ts')",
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

            val cachePolicy = DucklakeCatalogStatsGuardPolicy.fromCatalogConfig(mapOf("fs.cache.enabled" to "true"))
            val cacheEnabledManager = DucklakeSplitManager(
                catalog, config, pathResolver, NoopSplitAffinityProvider(), null,
                ParquetReaderConfig(), FileFormatDataSourceStats(),
                footerInspectionEnabled = cachePolicy.footerInspectionEnabled,
            )
            // All files describe three rows. The synthetic files have no Parquet bodies, so the
            // planner must prune them using the catalog alone while footer inspection is disabled.
            val date = LocalDate.of(2024, 1, 1).toEpochDay()
            val timestamp = DucklakeTimestampValues.timestamp("2024-01-01 00:00:00", TIMESTAMP_MICROS)
            val columns = catalog.getTableColumns(bigId, snapshotId).associateBy { it.columnName }
            for ((columnName, type, value) in listOf(Triple("d", DATE, date), Triple("ts", TIMESTAMP_MICROS, timestamp))) {
                val column = DucklakeColumnHandle(columns.getValue(columnName).columnId, columnName, type, true)
                for (range in listOf(Range.equal(type, value), Range.greaterThanOrEqual(type, value))) {
                    val filtered = DucklakeTableHandle(
                        "main", "big", bigId, snapshotId,
                        TupleDomain.withColumnDomains(mapOf(column to Domain.create(ValueSet.ofRanges(range), false))),
                        TupleDomain.all(),
                    )
                    assertThat(allSplits(cacheEnabledManager, filtered, Constraint.alwaysTrue()))
                        .`as`("catalog-only $columnName $range pruning with fs.cache.enabled")
                        .hasSize(1)
                }
            }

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

    @Test
    fun selectiveQueryOverManyImportedNameMapsAvoidsNonPagedCapAndChargesSplitPlanningBudget() {
        val db = tempDir.resolve("many-name-maps.db")
        val data = Files.createDirectories(tempDir.resolve("data-many-name-maps"))
        val targetDir = Files.createDirectories(data.resolve("p=us%20east"))
        val targetParquet = targetDir.resolve("target.parquet")

        DriverManager.getConnection("jdbc:duckdb:").use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("INSTALL ducklake; LOAD ducklake")
                stmt.execute("COPY (SELECT 'hit' AS tag, 1 AS b, 2 AS c, 3 AS d) TO '$targetParquet' (FORMAT PARQUET)")
                stmt.execute(
                    "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.0', " +
                        "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')",
                )
                stmt.execute("CALL lake.set_option('data_inlining_row_limit', 0)")
                stmt.execute("CREATE TABLE lake.hive_many(p VARCHAR, tag VARCHAR, b INTEGER, c INTEGER, d INTEGER)")
                stmt.execute("ALTER TABLE lake.hive_many SET PARTITIONED BY (p)")
                stmt.execute("CALL ducklake_add_data_files('lake', 'hive_many', '$targetParquet', hive_partitioning => true)")
                stmt.execute("DETACH lake")
            }
        }

        // Author 4,500 additional imported active data files, each with its own mapping_id and
        // 4 is_partition=true rows (= 18,000 partition name-mapping rows > catalog's 16,384
        // non-paged cap) plus 1 non-partition row for column 'tag' (= 22,500 total name-mapping rows).
        // Each synthetic file has column stats tag in ['miss_r', 'miss_r'] and partition value 'other_r'.
        val extraCount = 4_500
        val allMappingIds: Set<Long>
        val targetFilePath: String
        DriverManager.getConnection("jdbc:duckdb:$db").use { conn ->
            conn.createStatement().use { stmt ->
                val meta = stmt.executeQuery(
                    "SELECT t.table_id, df.begin_snapshot, df.partition_id, " +
                        "COALESCE((SELECT max(data_file_id) FROM ducklake_data_file), 0), " +
                        "COALESCE((SELECT max(mapping_id) FROM ducklake_column_mapping), 0), " +
                        "COALESCE((SELECT max(column_id) FROM ducklake_name_mapping), 0) " +
                        "FROM ducklake_table t JOIN ducklake_data_file df ON df.table_id = t.table_id " +
                        "WHERE t.table_name = 'hive_many' AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL",
                ).use { rs ->
                    check(rs.next())
                    LongArray(6) { rs.getLong(it + 1) }
                }
                val tableId = meta[0]
                val snap = meta[1]
                val partId = meta[2]
                val maxFileId = meta[3]
                val maxMapId = meta[4]
                val maxMapColId = meta[5]
                val colIds = stmt.executeQuery(
                    "SELECT column_name, column_id FROM ducklake_column WHERE table_id = $tableId AND end_snapshot IS NULL",
                ).use { rs ->
                    buildMap {
                        while (rs.next()) {
                            put(rs.getString(1), rs.getLong(2))
                        }
                    }
                }
                val pColId = colIds.getValue("p")
                val tagColId = colIds.getValue("tag")
                val bColId = colIds.getValue("b")
                val cColId = colIds.getValue("c")
                val dColId = colIds.getValue("d")
                targetFilePath = stmt.executeQuery(
                    "SELECT path FROM ducklake_data_file WHERE table_id = $tableId AND end_snapshot IS NULL",
                ).use { rs ->
                    check(rs.next())
                    rs.getString(1)
                }

                stmt.execute(
                    "INSERT INTO ducklake_column_mapping (mapping_id, table_id, type) " +
                        "SELECT ${maxMapId + 1} + r, $tableId, 'map_by_name' FROM range($extraCount) t(r)",
                )
                stmt.execute(
                    "INSERT INTO ducklake_name_mapping (mapping_id, column_id, source_name, target_field_id, parent_column, is_partition) " +
                        "SELECT ${maxMapId + 1} + r, ${maxMapColId + 1} + (r * 5) + k, src, tgt, NULL, is_p " +
                        "FROM range($extraCount) t(r), " +
                        "(VALUES (0, 'p', $pColId, TRUE), (1, 'b', $bColId, TRUE), (2, 'c', $cColId, TRUE), " +
                        "        (3, 'd', $dColId, TRUE), (4, 'tag', $tagColId, FALSE)) v(k, src, tgt, is_p)",
                )
                stmt.execute(
                    "INSERT INTO ducklake_data_file " +
                        "(data_file_id, table_id, begin_snapshot, end_snapshot, file_order, path, path_is_relative, " +
                        "file_format, record_count, file_size_bytes, footer_size, row_id_start, partition_id, mapping_id) " +
                        "SELECT ${maxFileId + 1} + r, $tableId, $snap, NULL, r + 2, " +
                        "'p=other_' || CAST(r AS VARCHAR) || '/b=1/c=2/d=3/f_' || CAST(r AS VARCHAR) || '.parquet', " +
                        "TRUE, 'parquet', 1, 128, 64, r + 2, $partId, ${maxMapId + 1} + r " +
                        "FROM range($extraCount) t(r)",
                )
                stmt.execute(
                    "INSERT INTO ducklake_file_partition_value (data_file_id, table_id, partition_key_index, partition_value) " +
                        "SELECT ${maxFileId + 1} + r, $tableId, 0, 'other_' || CAST(r AS VARCHAR) FROM range($extraCount) t(r)",
                )
                stmt.execute(
                    "INSERT INTO ducklake_file_column_stats " +
                        "(data_file_id, table_id, column_id, column_size_bytes, value_count, null_count, min_value, max_value, contains_nan) " +
                        "SELECT ${maxFileId + 1} + r, $tableId, $tagColId, 8, 1, 0, " +
                        "'miss_' || CAST(r AS VARCHAR), 'miss_' || CAST(r AS VARCHAR), FALSE FROM range($extraCount) t(r)",
                )
                allMappingIds = stmt.executeQuery(
                    "SELECT mapping_id FROM ducklake_data_file WHERE table_id = $tableId AND end_snapshot IS NULL AND mapping_id IS NOT NULL",
                ).use { rs ->
                    buildSet {
                        while (rs.next()) {
                            add(rs.getLong(1))
                        }
                    }
                }
            }
        }

        val config = DucklakeConfig()
            .setCatalogDatabaseUrl("jdbc:duckdb:$db")
            .setDataPath(data.toString())
            .setCatalogFormatVersion("1.0")
            .setMaxCatalogConnections(1)

        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog ->
            // Sanity proof: non-paged getPartitionNameMaps on all 4,501 mapping IDs (>16,384 rows)
            // fails the catalog's 16,384-row non-paged cap.
            assertThatThrownBy {
                catalog.readSession(Supplier { catalog.getPartitionNameMaps(allMappingIds) })
            }.isInstanceOf(DucklakeInvalidOperationException::class.java)

            val pathResolver = DucklakePathResolver(catalog, config)
            val splitManager = DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
            val tableMeta = catalog.readSession(Supplier {
                val snap = catalog.currentSnapshotId
                val table = checkNotNull(catalog.getTable("main", "hive_many", snap))
                val cols = catalog.getTableColumns(table.tableId, snap).associateBy { it.columnName }
                longArrayOf(snap, table.tableId, cols.getValue("p").columnId, cols.getValue("tag").columnId)
            })
            val snapshotId = tableMeta[0]
            val tableId = tableMeta[1]
            val pColId = tableMeta[2]
            val tagColId = tableMeta[3]
            val pHandle = DucklakeColumnHandle(pColId, "p", VARCHAR, true)
            val tagHandle = DucklakeColumnHandle(tagColId, "tag", VARCHAR, true)
            val targetP = TupleDomain.withColumnDomains(mapOf(pHandle to Domain.singleValue(VARCHAR, Slices.utf8Slice("us east"))))
            val targetTag = TupleDomain.withColumnDomains(mapOf(tagHandle to Domain.singleValue(VARCHAR, Slices.utf8Slice("hit"))))
            val resolvedTargetPath = if (Path.of(targetFilePath).isAbsolute) targetFilePath else data.resolve(targetFilePath).toString()

            // 1. Selective query over all 4,501 imported files (>16,384 partition name-mapping rows):
            //    paged SplitPlanningReads avoids the non-paged cap and projects decoded Hive "us east".
            val byPartitionAndStats = allSplits(
                splitManager,
                DucklakeTableHandle(
                    "main", "hive_many", tableId, snapshotId,
                    unenforcedPredicate = targetP.intersect(targetTag),
                    enforcedPredicate = targetP,
                ),
                Constraint.alwaysTrue(),
            )
            assertThat(byPartitionAndStats).hasSize(1)
            assertThat(byPartitionAndStats.single().partitionValuesByColumnId[pColId]).isEqualTo("us east")
            assertThat(byPartitionAndStats.single().hasAuthoritativeNameMap()).isTrue()
            assertThat(byPartitionAndStats.single().hivePartitionColumnIds).containsExactly(pColId)

            // 2. Selective stats-only query (WHERE tag = 'hit', no partition predicate) over 4,501
            //    imported files (>16,384 partition name-mapping rows): succeeds via paged name-map
            //    lookup and narrows 4,501 -> 1 split.
            val byStatsOnly = allSplits(
                splitManager,
                DucklakeTableHandle(
                    "main", "hive_many", tableId, snapshotId,
                    unenforcedPredicate = targetTag,
                    enforcedPredicate = TupleDomain.all(),
                ),
                Constraint.alwaysTrue(),
            )
            assertThat(byStatsOnly).hasSize(1)
            assertThat(byStatsOnly.single().partitionValuesByColumnId[pColId]).isEqualTo("us east")

            // 3. Narrowed $path query succeeds under a tight metadata-row cap well below 18,000 rows,
            //    proving excluded files never trigger name-map reads.
            val pathMatchDomain = TupleDomain.withColumnDomains(
                mapOf(VirtualKind.PATH.columnHandle() to Domain.singleValue(VARCHAR, Slices.utf8Slice(resolvedTargetPath))),
            )
            val tightNarrowManager = DucklakeSplitManager(
                catalog, config, pathResolver, NoopSplitAffinityProvider(),
                SplitPlanningLimits(pageSize = 1024, maxMetadataRows = extraCount + 64),
            )
            val narrowedSplits = allSplits(
                tightNarrowManager,
                DucklakeTableHandle(
                    "main", "hive_many", tableId, snapshotId,
                    unenforcedPredicate = pathMatchDomain.intersect(targetTag),
                    enforcedPredicate = targetP,
                ),
                Constraint.alwaysTrue(),
            )
            assertThat(narrowedSplits).hasSize(1)
            assertThat(narrowedSplits.single().partitionValuesByColumnId[pColId]).isEqualTo("us east")

            // 4. Zero-read control: $path eliminates all files -> tight cap with zero room for
            //    name-map rows still returns empty cleanly.
            val pathMissDomain = TupleDomain.withColumnDomains(
                mapOf(VirtualKind.PATH.columnHandle() to Domain.singleValue(VARCHAR, Slices.utf8Slice("/no/such/file.parquet"))),
            )
            val zeroMapRoomManager = DucklakeSplitManager(
                catalog, config, pathResolver, NoopSplitAffinityProvider(),
                SplitPlanningLimits(pageSize = 1024, maxMetadataRows = extraCount + 1),
            )
            val emptySplits = allSplits(
                zeroMapRoomManager,
                DucklakeTableHandle(
                    "main", "hive_many", tableId, snapshotId,
                    unenforcedPredicate = pathMissDomain.intersect(targetTag),
                    enforcedPredicate = targetP,
                ),
                Constraint.alwaysTrue(),
            )
            assertThat(emptySplits).isEmpty()

            // 5. Budget-charging controls: the SAME SplitPlanningAccounting instance charges paged
            //    name-map reads (rows + pages + text). Tight maxMetadataRows and tight maxPages
            //    must both refuse loudly when name-map reads push over the shared budget.
            val rowBudgetExceededManager = DucklakeSplitManager(
                catalog, config, pathResolver, NoopSplitAffinityProvider(),
                SplitPlanningLimits(pageSize = 1024, maxMetadataRows = extraCount + 4),
            )
            assertThatThrownBy {
                allSplits(
                    rowBudgetExceededManager,
                    DucklakeTableHandle(
                        "main", "hive_many", tableId, snapshotId,
                        unenforcedPredicate = pathMatchDomain,
                        enforcedPredicate = TupleDomain.all(),
                    ),
                    Constraint.alwaysTrue(),
                )
            }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("total split planning metadata row budget")

            // With pageSize=1024: 4,501 files take 5 data-file pages + 1 empty terminator page = 6,
            // plus 1 active-spec page + 2 partition-value pages = 9 pages; name-mapping lookup adds
            // page 10 and hits maxPages = 9.
            val pageBudgetExceededManager = DucklakeSplitManager(
                catalog, config, pathResolver, NoopSplitAffinityProvider(),
                SplitPlanningLimits(pageSize = 1024, maxPages = 9),
            )
            assertThatThrownBy {
                allSplits(
                    pageBudgetExceededManager,
                    DucklakeTableHandle(
                        "main", "hive_many", tableId, snapshotId,
                        unenforcedPredicate = pathMatchDomain,
                        enforcedPredicate = TupleDomain.all(),
                    ),
                    Constraint.alwaysTrue(),
                )
            }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("total split planning page budget")
        }
    }

    @Test
    fun nameMapLookupsSkipUnneededFilesAndReuseCachedMapsAcrossPhases() {
        val db = tempDir.resolve("reuse-maps.db")
        val data = Files.createDirectories(tempDir.resolve("data-reuse-maps"))
        val f1 = Files.createDirectories(data.resolve("p=east")).resolve("f1.parquet")
        val f2 = Files.createDirectories(data.resolve("p=west")).resolve("f2.parquet")

        DriverManager.getConnection("jdbc:duckdb:").use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("INSTALL ducklake; LOAD ducklake")
                stmt.execute("COPY (SELECT 't10' AS tag) TO '$f1' (FORMAT PARQUET)")
                stmt.execute("COPY (SELECT 't20' AS tag) TO '$f2' (FORMAT PARQUET)")
                stmt.execute(
                    "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.0', " +
                        "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')",
                )
                stmt.execute("CALL lake.set_option('data_inlining_row_limit', 0)")
                stmt.execute("CREATE TABLE lake.native_only(p VARCHAR, a INTEGER)")
                stmt.execute("ALTER TABLE lake.native_only SET PARTITIONED BY (p)")
                stmt.execute("INSERT INTO lake.native_only VALUES ('east', 10), ('west', 20)")
                stmt.execute("CREATE TABLE lake.hive_two(p VARCHAR, tag VARCHAR)")
                stmt.execute("ALTER TABLE lake.hive_two SET PARTITIONED BY (p)")
                stmt.execute("CALL ducklake_add_data_files('lake', 'hive_two', '$f1', hive_partitioning => true)")
                stmt.execute("CALL ducklake_add_data_files('lake', 'hive_two', '$f2', hive_partitioning => true)")
                stmt.execute("DETACH lake")
            }
        }

        val config = DucklakeConfig()
            .setCatalogDatabaseUrl("jdbc:duckdb:$db")
            .setDataPath(data.toString())
            .setCatalogFormatVersion("1.0")
            .setMaxCatalogConnections(1)

        JdbcDucklakeCatalog(config.toCatalogConfig()).use { realCatalog ->
            val nameMapCalls = mutableListOf<Pair<String, Set<Long>>>()
            val spyCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java),
            ) { _, method, args ->
                if (method.name == "getNameMaps" || method.name == "getPartitionNameMaps") {
                    @Suppress("UNCHECKED_CAST")
                    nameMapCalls += method.name to (args[0] as Set<Long>).toSet()
                }
                method.invoke(realCatalog, *(args ?: emptyArray()))
            } as DucklakeCatalog

            val pathResolver = DucklakePathResolver(spyCatalog, config)
            val splitManager = DucklakeSplitManager(spyCatalog, config, pathResolver, NoopSplitAffinityProvider())
            val ids = realCatalog.readSession(Supplier {
                val s = realCatalog.currentSnapshotId
                val nt = checkNotNull(realCatalog.getTable("main", "native_only", s))
                val nc = realCatalog.getTableColumns(nt.tableId, s).associateBy { it.columnName }
                val ht = checkNotNull(realCatalog.getTable("main", "hive_two", s))
                val hc = realCatalog.getTableColumns(ht.tableId, s).associateBy { it.columnName }
                longArrayOf(
                    s, nt.tableId, nc.getValue("p").columnId, nc.getValue("a").columnId,
                    ht.tableId, hc.getValue("p").columnId, hc.getValue("tag").columnId,
                )
            })
            val snap = ids[0]
            val nativeId = ids[1]
            val nativePId = ids[2]
            val nativeAId = ids[3]
            val hiveId = ids[4]
            val hivePId = ids[5]
            val hiveTagId = ids[6]

            // 1. Native-only table (no mapping_ids): ZERO name-map calls.
            nameMapCalls.clear()
            val nativeP = TupleDomain.withColumnDomains(
                mapOf(DucklakeColumnHandle(nativePId, "p", VARCHAR, true) to Domain.singleValue(VARCHAR, Slices.utf8Slice("east"))),
            )
            val nativeA = TupleDomain.withColumnDomains(
                mapOf(DucklakeColumnHandle(nativeAId, "a", INTEGER, true) to Domain.singleValue(INTEGER, 10L)),
            )
            assertThat(
                allSplits(
                    splitManager,
                    DucklakeTableHandle("main", "native_only", nativeId, snap, nativeP.intersect(nativeA), nativeP),
                    Constraint.alwaysTrue(),
                ),
            ).hasSize(1)
            assertThat(nameMapCalls).isEmpty()

            // 2. Hive table with stats predicate matching BOTH files (WHERE tag >= 't'): stats pruning
            //    excludes 0 files so it makes ZERO partition-name-map lookups during pruning; only
            //    final projection loads surviving mapping IDs once each.
            nameMapCalls.clear()
            val tagHandle = DucklakeColumnHandle(hiveTagId, "tag", VARCHAR, true)
            val pHandle = DucklakeColumnHandle(hivePId, "p", VARCHAR, true)
            val allMatchTag = TupleDomain.withColumnDomains(
                mapOf(tagHandle to Domain.create(io.trino.spi.predicate.ValueSet.ofRanges(io.trino.spi.predicate.Range.greaterThanOrEqual(VARCHAR, Slices.utf8Slice("t"))), false)),
            )
            val bothSplits = allSplits(
                splitManager,
                DucklakeTableHandle("main", "hive_two", hiveId, snap, allMatchTag, TupleDomain.all()),
                Constraint.alwaysTrue(),
            )
            assertThat(bothSplits).hasSize(2)
            assertThat(bothSplits.map { it.partitionValuesByColumnId[hivePId] }).containsExactlyInAnyOrder("east", "west")
            assertThat(nameMapCalls.count { it.first == "getPartitionNameMaps" }).isEqualTo(1)
            assertThat(nameMapCalls.count { it.first == "getNameMaps" }).isEqualTo(1)

            // 3. Hive table with partition predicate (p = 'east') + stats predicate (tag = 't10'):
            //    partition pruning loads both mapping_ids once, stats pruning reuses cache (0 extra
            //    partition-name-map calls), and final projection loads column names ONLY for the 1
            //    surviving mapping_id (never the excluded 'west' file!).
            nameMapCalls.clear()
            val eastP = TupleDomain.withColumnDomains(mapOf(pHandle to Domain.singleValue(VARCHAR, Slices.utf8Slice("east"))))
            val hitTag = TupleDomain.withColumnDomains(mapOf(tagHandle to Domain.singleValue(VARCHAR, Slices.utf8Slice("t10"))))
            val oneSplit = allSplits(
                splitManager,
                DucklakeTableHandle("main", "hive_two", hiveId, snap, eastP.intersect(hitTag), eastP),
                Constraint.alwaysTrue(),
            )
            assertThat(oneSplit).hasSize(1)
            assertThat(oneSplit.single().partitionValuesByColumnId[hivePId]).isEqualTo("east")
            assertThat(nameMapCalls.filter { it.first == "getPartitionNameMaps" }).hasSize(1)
            val colCalls = nameMapCalls.filter { it.first == "getNameMaps" }
            assertThat(colCalls).hasSize(1)
            assertThat(colCalls.single().second).hasSize(1)

            // 4. Stats pruning eliminates the last surviving file (tag = 'miss'): Phase 2 reuses cached
            //    partition name maps (0 extra calls) and Phase 3 is skipped (0 getNameMaps calls).
            nameMapCalls.clear()
            val missTag = TupleDomain.withColumnDomains(mapOf(tagHandle to Domain.singleValue(VARCHAR, Slices.utf8Slice("miss"))))
            assertThat(
                allSplits(
                    splitManager,
                    DucklakeTableHandle("main", "hive_two", hiveId, snap, eastP.intersect(missTag), eastP),
                    Constraint.alwaysTrue(),
                ),
            ).isEmpty()
            assertThat(nameMapCalls.filter { it.first == "getPartitionNameMaps" }).hasSize(1)
            assertThat(nameMapCalls.filter { it.first == "getNameMaps" }).isEmpty()
        }
    }
}
