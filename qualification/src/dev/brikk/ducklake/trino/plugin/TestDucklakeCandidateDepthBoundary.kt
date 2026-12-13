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
import io.trino.spi.TrinoException
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.connector.SchemaTablePrefix
import io.trino.spi.type.ArrayType
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.Type
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.function.Supplier

/**
 * Verifies that final-1.1 [PagedDucklakeCatalog] and [DucklakeTableColumns] agree on the exact
 * zero-based nesting depth boundary: 64 nested lists (65 column rows including leaf) are accepted,
 * while 65 nested lists (66 column rows) are rejected.
 */
class TestDucklakeCandidateDepthBoundary {
    @Test
    fun pagedCandidateAccepts64NestedListsAndRejects65ConsistentlyWithTableColumns() {
        val root = Files.createTempDirectory("ducklake-candidate-depth-")
        try {
            val db = root.resolve("metadata.db")
            val data = Files.createDirectories(root.resolve("data"))
            seedFinal11NestedDepthTables(db, data)

            val config = DucklakeConfig()
                    .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                    .setDataPath(data.toString())
                    .setMaxCatalogConnections(1)
                    .setEnableFinal11Reads(true)
                    .setReadPageSize(16)
            val converter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
            val session = testingDucklakeSession()

            JdbcDucklakeCatalog(config.toCatalogConfig().apply { enableFinal11Reads = true }).use { jdbc ->
                val paged = PagedDucklakeCatalog(jdbc, config)
                val metadata = testingDucklakeMetadata(paged, converter)

                val (t64Id, t65Id, snapshotId) = paged.readSession(Supplier {
                    val snap = paged.currentSnapshotId
                    val t64 = checkNotNull(paged.getTable("main", "t64", snap)) { "Missing t64" }
                    val t65 = checkNotNull(paged.getTable("main", "t65", snap)) { "Missing t65" }
                    Triple(t64.tableId, t65.tableId, snap)
                })

                val expectedSignature = "${"list<".repeat(64)}int32${">".repeat(64)}"
                val expectedType: Type = (1..64).fold<Int, Type>(INTEGER) { acc, _ -> ArrayType(acc) }

                paged.readSession(Supplier {
                    val rawTree = paged.getAllColumnsWithParentage(t64Id, snapshotId)
                    assertThat(rawTree).hasSize(65)
                    val resolvedViaAdapter = paged.getTableColumns(t64Id, snapshotId)
                    assertThat(resolvedViaAdapter).hasSize(1)
                    assertThat(resolvedViaAdapter.single().columnType).isEqualTo(expectedSignature)

                    val loaded = DucklakeTableColumns.fromAllColumns(rawTree)
                    assertThat(loaded.topLevel).containsExactlyElementsOf(resolvedViaAdapter)
                })

                val t64Handle = DucklakeTableHandle("main", "t64", t64Id, snapshotId)
                val tableMeta = metadata.getTableMetadata(session, t64Handle)
                assertThat(tableMeta.columns.single { it.name == "xs" }.type).isEqualTo(expectedType)
                val handles = metadata.getColumnHandles(session, t64Handle)
                assertThat((handles.getValue("xs") as DucklakeColumnHandle).columnType).isEqualTo(expectedType)

                assertThatThrownBy {
                    paged.readSession(Supplier { paged.getAllColumnsWithParentage(t65Id, snapshotId) })
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("cycle/depth")

                assertThatThrownBy {
                    metadata.getTableMetadata(session, DucklakeTableHandle("main", "t65", t65Id, snapshotId))
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("cycle/depth")
            }
        }
        finally {
            Files.walk(root).use { paths ->
                paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
    }

    @Test
    fun renderedSignatureOverflowChargesCandidateByteBudgetEvenWhenRawColumnsFit() {
        val root = Files.createTempDirectory("ducklake-candidate-render-budget-")
        try {
            val db = root.resolve("metadata.db")
            val data = Files.createDirectories(root.resolve("data"))
            seedFinal11RenderOverflowTables(db, data)

            val config = DucklakeConfig()
                    .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                    .setDataPath(data.toString())
                    .setMaxCatalogConnections(1)
                    .setEnableFinal11Reads(true)
                    .setReadPageSize(64)
            val converter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
            val session = testingDucklakeSession()

            JdbcDucklakeCatalog(config.toCatalogConfig().apply { enableFinal11Reads = true }).use { jdbc ->
                val paged = PagedDucklakeCatalog(jdbc, config)
                val metadata = testingDucklakeMetadata(paged, converter)

                val (overflowId, smallId, snapshotId) = paged.readSession(Supplier {
                    val snap = paged.currentSnapshotId
                    val overflow = checkNotNull(paged.getTable("main", "t_render_overflow", snap))
                    val small = checkNotNull(paged.getTable("main", "t_small", snap))
                    Triple(overflow.tableId, small.tableId, snap)
                })

                // Control: raw column hierarchy fits well within the 16 MiB budget and depth 64 cap.
                val rawRows = paged.readSession(Supplier { paged.getAllColumnsWithParentage(overflowId, snapshotId) })
                assertThat(rawRows).hasSize(124)

                // Rendering 64 nested struct subtrees around 60 x 2000-char leaf names exceeds 16 MiB
                // and must abort through the same owned PlanningBudget on a single read.
                assertThatThrownBy {
                    paged.readSession(Supplier { DucklakeTableColumns.load(paged, overflowId, snapshotId) })
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("total planning byte budget")

                assertThatThrownBy {
                    metadata.getTableMetadata(session, DucklakeTableHandle("main", "t_render_overflow", overflowId, snapshotId))
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("total planning byte budget")

                assertThatThrownBy {
                    metadata.getColumnHandles(session, DucklakeTableHandle("main", "t_render_overflow", overflowId, snapshotId))
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("total planning byte budget")

                // Even if a caller swallows the budget exception inside readSession, the poisoned
                // budget must still fail when the view closes.
                assertThatThrownBy {
                    paged.readSession(Supplier {
                        runCatching { DucklakeTableColumns.load(paged, overflowId, snapshotId) }
                        "must not publish partial plan"
                    })
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("total planning byte budget")

                // Same query remains poisoned until cleanupQuery tears down its shared budget.
                assertThatThrownBy {
                    metadata.getTableMetadata(session, DucklakeTableHandle("main", "t_small", smallId, snapshotId))
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("total planning byte budget")
                metadata.cleanupQuery(session)
                assertThat(paged.retainedQueryCount()).isZero()
                // Late callbacks on a cleaned-up query ID are rejected rather than recreating a fresh budget.
                assertThatThrownBy {
                    metadata.getTableMetadata(session, DucklakeTableHandle("main", "t_small", smallId, snapshotId))
                }.isInstanceOf(java.util.concurrent.CancellationException::class.java)

                // Recovery: subsequent queries on a normal table succeed cleanly.
                val nextSession = testingDucklakeSession(queryId = "20261213_000000_00001_small")
                val smallMeta = metadata.getTableMetadata(nextSession, DucklakeTableHandle("main", "t_small", smallId, snapshotId))
                assertThat(smallMeta.columns.filterNot { it.isHidden }.map { it.name }).containsExactly("i")
                metadata.cleanupQuery(nextSession)
                assertThat(paged.retainedQueryCount()).isZero()
            }
        }
        finally {
            Files.walk(root).use { paths ->
                paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
    }

    @Test
    fun legacy10Accepts65NestedListsWithoutCandidateDepthCap() {
        val root = Files.createTempDirectory("ducklake-legacy10-depth65-")
        try {
            val db = root.resolve("metadata.db")
            val data = Files.createDirectories(root.resolve("data"))
            DriverManager.getConnection("jdbc:duckdb:").use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("INSTALL ducklake; LOAD ducklake")
                    statement.execute(
                            "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.0', " +
                                    "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')")
                    statement.execute("CREATE TABLE lake.t65 (id BIGINT, xs INTEGER)")
                    statement.execute("DETACH lake")
                }
            }
            DriverManager.getConnection("jdbc:duckdb:$db").use { connection ->
                connection.createStatement().use { statement ->
                    val (tableId, beginSnapshot) = statement.executeQuery(
                            "SELECT table_id, begin_snapshot FROM ducklake_table " +
                                    "WHERE table_name = 't65' AND end_snapshot IS NULL").use { rs ->
                        check(rs.next()) { "Missing table t65" }
                        rs.getLong(1) to rs.getLong(2)
                    }
                    statement.execute("DELETE FROM ducklake_column WHERE table_id = $tableId AND column_name = 'xs'")
                    val baseColumnId = tableId * 1000L
                    for (depth in 0..65) {
                        val columnId = baseColumnId + depth + 1L
                        val parentSql = if (depth == 0) "NULL" else (columnId - 1L).toString()
                        val name = if (depth == 0) "xs" else "element"
                        val type = if (depth == 65) "int32" else "list"
                        statement.execute(
                                "INSERT INTO ducklake_column " +
                                        "(column_id, begin_snapshot, end_snapshot, table_id, column_order, " +
                                        "column_name, column_type, initial_default, default_value, nulls_allowed, parent_column) " +
                                        "VALUES ($columnId, $beginSnapshot, NULL, $tableId, ${if (depth == 0) 1 else 0}, " +
                                        "'$name', '$type', NULL, NULL, TRUE, $parentSql)")
                    }
                }
            }

            val config = DucklakeConfig()
                    .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                    .setDataPath(data.toString())
                    .setMaxCatalogConnections(1)
            val converter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
            val session = testingDucklakeSession()

            JdbcDucklakeCatalog(config.toCatalogConfig()).use { jdbc ->
                val metadata = testingDucklakeMetadata(jdbc, converter)
                val (tableId, snapshotId) = jdbc.readSession(Supplier {
                    val snap = jdbc.currentSnapshotId
                    checkNotNull(jdbc.getTable("main", "t65", snap)).tableId to snap
                })
                val handle = DucklakeTableHandle("main", "t65", tableId, snapshotId)
                val expectedDeepType: Type = (1..65).fold<Int, Type>(INTEGER) { acc, _ -> ArrayType(acc) }

                val tableMeta = metadata.getTableMetadata(session, handle)
                val byName = tableMeta.columns.associateBy { it.name }
                assertThat(byName.getValue("id").type).isEqualTo(io.trino.spi.type.BigintType.BIGINT)
                assertThat(byName.getValue("xs").type).isEqualTo(expectedDeepType)

                val handles = metadata.getColumnHandles(session, handle)
                assertThat((handles.getValue("id") as DucklakeColumnHandle).columnType)
                        .isEqualTo(io.trino.spi.type.BigintType.BIGINT)
                assertThat((handles.getValue("xs") as DucklakeColumnHandle).columnType)
                        .isEqualTo(expectedDeepType)
            }
        }
        finally {
            Files.walk(root).use { paths ->
                paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
    }

    @Test
    fun final11RejectsStoredStructSignatureWithChildRowsWhileLegacy10Unchanged() {
        val root = Files.createTempDirectory("ducklake-stored-composite-children-")
        try {
            val db11 = root.resolve("metadata-11.db")
            val data11 = Files.createDirectories(root.resolve("data-11"))
            seedStoredStructSignatureWithChildren(db11, data11, version = "1.1")

            val config11 = DucklakeConfig()
                    .setCatalogDatabaseUrl("jdbc:duckdb:$db11")
                    .setDataPath(data11.toString())
                    .setMaxCatalogConnections(1)
                    .setEnableFinal11Reads(true)
                    .setReadPageSize(16)
            val converter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
            val session = testingDucklakeSession()

            JdbcDucklakeCatalog(config11.toCatalogConfig().apply { enableFinal11Reads = true }).use { jdbc ->
                val paged = PagedDucklakeCatalog(jdbc, config11)
                val metadata = testingDucklakeMetadata(paged, converter)
                val (badId, goodId, snapshotId) = paged.readSession(Supplier {
                    val snap = paged.currentSnapshotId
                    val bad = checkNotNull(paged.getTable("main", "t_bad", snap))
                    val good = checkNotNull(paged.getTable("main", "t_good", snap))
                    Triple(bad.tableId, good.tableId, snap)
                })
                val badHandle = DucklakeTableHandle("main", "t_bad", badId, snapshotId)

                assertThatThrownBy { metadata.getColumnHandles(session, badHandle) }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("scalar column has children")

                assertThatThrownBy { metadata.getTableMetadata(session, badHandle) }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("scalar column has children")

                assertThatThrownBy {
                    paged.readSession(Supplier { paged.getAllColumnsWithParentage(badId, snapshotId) })
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("scalar column has children")

                assertThatThrownBy {
                    paged.readSession(Supplier {
                        runCatching { paged.getAllColumnsWithParentage(badId, snapshotId) }
                        "must not publish partial plan"
                    })
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("scalar column has children")

                assertThatThrownBy {
                    metadata.getColumnHandles(session, DucklakeTableHandle("main", "t_good", goodId, snapshotId))
                }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("scalar column has children")
                metadata.cleanupQuery(session)
                assertThat(paged.retainedQueryCount()).isZero()

                val nextSession = testingDucklakeSession(queryId = "20261213_000000_00002_good")
                val goodHandles = metadata.getColumnHandles(
                        nextSession, DucklakeTableHandle("main", "t_good", goodId, snapshotId))
                assertThat((goodHandles.getValue("i") as DucklakeColumnHandle).columnType).isEqualTo(INTEGER)
                metadata.cleanupQuery(nextSession)
                assertThat(paged.retainedQueryCount()).isZero()
            }

            // Legacy 1.0 behavior remains unchanged (no candidate rejection on pre-rendered struct signature).
            val db10 = root.resolve("metadata-10.db")
            val data10 = Files.createDirectories(root.resolve("data-10"))
            seedStoredStructSignatureWithChildren(db10, data10, version = "1.0")
            val config10 = DucklakeConfig()
                    .setCatalogDatabaseUrl("jdbc:duckdb:$db10")
                    .setDataPath(data10.toString())
                    .setMaxCatalogConnections(1)
            JdbcDucklakeCatalog(config10.toCatalogConfig()).use { jdbc ->
                val metadata = testingDucklakeMetadata(jdbc, converter)
                val (tableId, snapshotId) = jdbc.readSession(Supplier {
                    val snap = jdbc.currentSnapshotId
                    checkNotNull(jdbc.getTable("main", "t_bad", snap)).tableId to snap
                })
                val handles = metadata.getColumnHandles(session, DucklakeTableHandle("main", "t_bad", tableId, snapshotId))
                val sType = (handles.getValue("s") as DucklakeColumnHandle).columnType
                assertThat(sType.displayName).isEqualTo("row(\"actual\" varchar)")
            }
        }
        finally {
            Files.walk(root).use { paths ->
                paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
    }

    @Test
    fun listTableColumnsReusesListedTablesFor127TablesWithinCandidateBudget() {
        val root = Files.createTempDirectory("ducklake-candidate-127-tables-")
        try {
            val db = root.resolve("metadata.db")
            val data = Files.createDirectories(root.resolve("data"))
            val tableCount = 127
            DriverManager.getConnection("jdbc:duckdb:").use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("INSTALL ducklake; LOAD ducklake")
                    statement.execute(
                            "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.1', " +
                                    "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')")
                    val ddl = (0 until tableCount).joinToString("; ") { i ->
                        "CREATE TABLE lake.t%03d (i INTEGER)".format(i)
                    }
                    statement.execute(ddl)
                    statement.execute("DETACH lake")
                }
            }

            val config = DucklakeConfig()
                    .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                    .setDataPath(data.toString())
                    .setMaxCatalogConnections(1)
                    .setEnableFinal11Reads(true)
                    .setReadPageSize(64)
            val converter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
            val session = testingDucklakeSession()

            JdbcDucklakeCatalog(config.toCatalogConfig().apply { enableFinal11Reads = true }).use { jdbc ->
                val paged = PagedDucklakeCatalog(jdbc, config)
                val metadata = testingDucklakeMetadata(paged, converter)

                val bySchema = metadata.listTableColumns(session, SchemaTablePrefix("main"))
                assertThat(bySchema).hasSize(tableCount)
                assertThat(bySchema.getValue(SchemaTableName("main", "t000")).single().type).isEqualTo(INTEGER)
                assertThat(bySchema.getValue(SchemaTableName("main", "t126")).single().type).isEqualTo(INTEGER)

                val allSchemas = metadata.listTableColumns(session, SchemaTablePrefix())
                assertThat(allSchemas).hasSize(tableCount)

                val point = metadata.listTableColumns(session, SchemaTablePrefix("main", "t042"))
                assertThat(point.keys).containsExactly(SchemaTableName("main", "t042"))
                assertThat(point.getValue(SchemaTableName("main", "t042")).single().type).isEqualTo(INTEGER)

                val metaTable = metadata.listTableColumns(session, SchemaTablePrefix("main", "t042\$snapshots"))
                assertThat(metaTable.keys).containsExactly(SchemaTableName("main", "t042\$snapshots"))
                assertThat(metaTable.getValue(SchemaTableName("main", "t042\$snapshots"))).isNotEmpty()
            }
        }
        finally {
            Files.walk(root).use { paths ->
                paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
    }

    @Test
    fun listTableColumnsUnicodeFoldingMatchesPointLookupsInCandidate() {
        val root = Files.createTempDirectory("ducklake-candidate-unicode-list-")
        try {
            val db = root.resolve("metadata.db")
            val data = Files.createDirectories(root.resolve("data"))
            DriverManager.getConnection("jdbc:duckdb:").use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("INSTALL ducklake; LOAD ducklake")
                    statement.execute(
                            "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.1', " +
                                    "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')")
                    statement.execute(
                            "CREATE TABLE lake.\"Ä\" (u INTEGER); " +
                                    "CREATE TABLE lake.\"MiXeD\" (m INTEGER); " +
                                    "CREATE SCHEMA lake.\"Ä_schema\"; " +
                                    "CREATE TABLE lake.\"Ä_schema\".x (x INTEGER)")
                    statement.execute("DETACH lake")
                }
            }

            val config = DucklakeConfig()
                    .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                    .setDataPath(data.toString())
                    .setMaxCatalogConnections(1)
                    .setEnableFinal11Reads(true)
                    .setReadPageSize(16)
            val converter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
            val session = testingDucklakeSession()

            JdbcDucklakeCatalog(config.toCatalogConfig().apply { enableFinal11Reads = true }).use { jdbc ->
                val paged = PagedDucklakeCatalog(jdbc, config)
                val metadata = testingDucklakeMetadata(paged, converter)

                assertThat(metadata.listTableColumns(session, SchemaTablePrefix("main", "Ä"))).isEmpty()
                val bySchema = metadata.listTableColumns(session, SchemaTablePrefix("main"))
                assertThat(bySchema.keys).containsExactly(SchemaTableName("main", "mixed"))

                // Raw schema-only prefix `"Ä_schema"` when only `"Ä_schema"` exists must return empty.
                assertThat(metadata.listTableColumns(session, SchemaTablePrefix("Ä_schema"))).isEmpty()

                val allSchemas = metadata.listTableColumns(session, SchemaTablePrefix())
                assertThat(allSchemas.keys).containsExactly(SchemaTableName("main", "mixed"))
            }
        }
        finally {
            Files.walk(root).use { paths ->
                paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
    }

    @Test
    fun listTableColumnsCandidateHandlesDistinctUnicodeSchemasAndRejectsAsciiDuplicates() {
        val root = Files.createTempDirectory("ducklake-candidate-unicode-dup-")
        try {
            val db = root.resolve("metadata.db")
            val data = Files.createDirectories(root.resolve("data"))
            DriverManager.getConnection("jdbc:duckdb:").use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("INSTALL ducklake; LOAD ducklake")
                    statement.execute(
                            "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.1', " +
                                    "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')")
                    statement.execute(
                            "CREATE SCHEMA lake.\"Ä_schema\"; " +
                                    "CREATE SCHEMA lake.\"ä_schema\"; " +
                                    "CREATE TABLE lake.\"Ä_schema\".shared (u INTEGER); " +
                                    "CREATE TABLE lake.\"Ä_schema\".only_upper (x INTEGER); " +
                                    "CREATE TABLE lake.\"ä_schema\".shared (l VARCHAR); " +
                                    "CREATE TABLE lake.\"ä_schema\".only_lower (y INTEGER); " +
                                    "CREATE TABLE lake.\"Ä\" (u INTEGER); " +
                                    "CREATE TABLE lake.\"ä\" (l VARCHAR); " +
                                    "CREATE SCHEMA lake.dup_s; " +
                                    "CREATE SCHEMA lake.dup_other; " +
                                    "CREATE TABLE lake.dup_s.t (a INTEGER); " +
                                    "CREATE TABLE lake.dup_s.other (b INTEGER)")
                    statement.execute("DETACH lake")
                }
            }

            val config = DucklakeConfig()
                    .setCatalogDatabaseUrl("jdbc:duckdb:$db")
                    .setDataPath(data.toString())
                    .setMaxCatalogConnections(1)
                    .setEnableFinal11Reads(true)
                    .setReadPageSize(16)
            val converter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
            val session = testingDucklakeSession()

            JdbcDucklakeCatalog(config.toCatalogConfig().apply { enableFinal11Reads = true }).use { jdbc ->
                val paged = PagedDucklakeCatalog(jdbc, config)
                val metadata = testingDucklakeMetadata(paged, converter)

                // Distinct `"Ä_schema"` and `"ä_schema"`: raw prefix `"Ä_schema"` publishes only `ä_schema.shared`
                // with `ä_schema`'s column (`l`), never `Ä_schema`'s `u` or `only_upper`.
                val rawPrefix = metadata.listTableColumns(session, SchemaTablePrefix("Ä_schema"))
                assertThat(rawPrefix.keys).containsExactly(SchemaTableName("ä_schema", "shared"))
                assertThat(rawPrefix.getValue(SchemaTableName("ä_schema", "shared")).map { it.name }).containsExactly("l")

                // Distinct `main."Ä"` and `main."ä"`: publishes `main.ä` once with `ä`'s column (`l`).
                val mainCols = metadata.listTableColumns(session, SchemaTablePrefix("main"))
                assertThat(mainCols.keys).containsExactly(SchemaTableName("main", "ä"))
                assertThat(mainCols.getValue(SchemaTableName("main", "ä")).map { it.name }).containsExactly("l")
            }

            // Inject genuine ASCII-duplicate table names (`t` and `T`) -> candidate listTableColumns rejects.
            DriverManager.getConnection("jdbc:duckdb:$db").use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("UPDATE ducklake_table SET table_name = 'T' WHERE table_name = 'other'")
                }
            }
            JdbcDucklakeCatalog(config.toCatalogConfig().apply { enableFinal11Reads = true }).use { jdbc ->
                val paged = PagedDucklakeCatalog(jdbc, config)
                val metadata = testingDucklakeMetadata(paged, converter)
                assertThatThrownBy { metadata.listTableColumns(session, SchemaTablePrefix("dup_s")) }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("duplicate table name")
            }

            // Inject genuine ASCII-duplicate schema names (`dup_s` and `DUP_S`) -> candidate all-schema rejects.
            DriverManager.getConnection("jdbc:duckdb:$db").use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute("UPDATE ducklake_schema SET schema_name = 'DUP_S' WHERE schema_name = 'dup_other'")
                }
            }
            JdbcDucklakeCatalog(config.toCatalogConfig().apply { enableFinal11Reads = true }).use { jdbc ->
                val paged = PagedDucklakeCatalog(jdbc, config)
                val metadata = testingDucklakeMetadata(paged, converter)
                assertThatThrownBy { metadata.listTableColumns(session, SchemaTablePrefix()) }
                        .isInstanceOf(TrinoException::class.java)
                        .hasMessageContaining("duplicate schema name")
            }
        }
        finally {
            Files.walk(root).use { paths ->
                paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
            }
        }
    }

    private fun seedStoredStructSignatureWithChildren(db: Path, data: Path, version: String) {
        DriverManager.getConnection("jdbc:duckdb:").use { connection ->
            connection.createStatement().use { statement ->
                statement.execute("INSTALL ducklake; LOAD ducklake")
                statement.execute(
                        "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '$version', " +
                                "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')")
                statement.execute("CREATE TABLE lake.t_bad (s INTEGER)")
                statement.execute("CREATE TABLE lake.t_good (i INTEGER)")
                statement.execute("DETACH lake")
            }
        }
        DriverManager.getConnection("jdbc:duckdb:$db").use { connection ->
            connection.createStatement().use { statement ->
                val (tableId, beginSnapshot) = statement.executeQuery(
                        "SELECT table_id, begin_snapshot FROM ducklake_table " +
                                "WHERE table_name = 't_bad' AND end_snapshot IS NULL").use { rs ->
                    check(rs.next()) { "Missing table t_bad" }
                    rs.getLong(1) to rs.getLong(2)
                }
                statement.execute("DELETE FROM ducklake_column WHERE table_id = $tableId")
                val parentId = tableId * 1000L + 1L
                val childId = parentId + 1L
                statement.execute(
                        "INSERT INTO ducklake_column " +
                                "(column_id, begin_snapshot, end_snapshot, table_id, column_order, " +
                                "column_name, column_type, initial_default, default_value, nulls_allowed, parent_column) " +
                                "VALUES ($parentId, $beginSnapshot, NULL, $tableId, 0, " +
                                "'s', 'struct<declared:int32>', NULL, NULL, TRUE, NULL)")
                statement.execute(
                        "INSERT INTO ducklake_column " +
                                "(column_id, begin_snapshot, end_snapshot, table_id, column_order, " +
                                "column_name, column_type, initial_default, default_value, nulls_allowed, parent_column) " +
                                "VALUES ($childId, $beginSnapshot, NULL, $tableId, 0, " +
                                "'actual', 'varchar', NULL, NULL, TRUE, $parentId)")
            }
        }
    }

    private fun seedFinal11RenderOverflowTables(db: Path, data: Path) {
        DriverManager.getConnection("jdbc:duckdb:").use { connection ->
            connection.createStatement().use { statement ->
                statement.execute("INSTALL ducklake; LOAD ducklake")
                statement.execute(
                        "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.1', " +
                                "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')")
                statement.execute("CREATE TABLE lake.t_render_overflow (s INTEGER)")
                statement.execute("CREATE TABLE lake.t_small (i INTEGER)")
                statement.execute("DETACH lake")
            }
        }
        DriverManager.getConnection("jdbc:duckdb:$db").use { connection ->
            connection.createStatement().use { statement ->
                val (tableId, beginSnapshot) = statement.executeQuery(
                        "SELECT table_id, begin_snapshot FROM ducklake_table " +
                                "WHERE table_name = 't_render_overflow' AND end_snapshot IS NULL").use { rs ->
                    check(rs.next()) { "Missing table t_render_overflow" }
                    rs.getLong(1) to rs.getLong(2)
                }
                statement.execute("DELETE FROM ducklake_column WHERE table_id = $tableId")
                val baseId = tableId * 1000L
                // 64 nested struct nodes (depths 0..63), then 60 scalar leaf fields at depth 64
                // with 2000-char names (~120 KB raw / ~360 KB charged raw; ~23 MB charged across
                // the 64 rendered struct signatures).
                for (depth in 0 until 64) {
                    val columnId = baseId + depth + 1L
                    val parentSql = if (depth == 0) "NULL" else (columnId - 1L).toString()
                    val name = if (depth == 0) "root" else "s$depth"
                    statement.execute(
                            "INSERT INTO ducklake_column " +
                                    "(column_id, begin_snapshot, end_snapshot, table_id, column_order, " +
                                    "column_name, column_type, initial_default, default_value, nulls_allowed, parent_column) " +
                                    "VALUES ($columnId, $beginSnapshot, NULL, $tableId, 0, " +
                                    "'$name', 'struct', NULL, NULL, TRUE, $parentSql)")
                }
                val deepestStructId = baseId + 64L
                val pad = "a".repeat(1995)
                for (i in 0 until 60) {
                    val columnId = baseId + 65L + i
                    val fieldName = "f%04d%s".format(i, pad)
                    statement.execute(
                            "INSERT INTO ducklake_column " +
                                    "(column_id, begin_snapshot, end_snapshot, table_id, column_order, " +
                                    "column_name, column_type, initial_default, default_value, nulls_allowed, parent_column) " +
                                    "VALUES ($columnId, $beginSnapshot, NULL, $tableId, $i, " +
                                    "'$fieldName', 'varchar', NULL, NULL, TRUE, $deepestStructId)")
                }
            }
        }
    }

    private fun seedFinal11NestedDepthTables(db: Path, data: Path) {
        DriverManager.getConnection("jdbc:duckdb:").use { connection ->
            connection.createStatement().use { statement ->
                statement.execute("INSTALL ducklake; LOAD ducklake")
                statement.execute(
                        "ATTACH 'ducklake:$db' AS lake (DATA_PATH '$data', DUCKLAKE_VERSION '1.1', " +
                                "AUTOMATIC_MIGRATION FALSE, METADATA_CATALOG 'meta')")
                statement.execute("CREATE TABLE lake.t64 (xs INTEGER)")
                statement.execute("CREATE TABLE lake.t65 (xs INTEGER)")
                statement.execute("DETACH lake")
            }
        }
        DriverManager.getConnection("jdbc:duckdb:$db").use { connection ->
            connection.createStatement().use { statement ->
                replaceSingleColumnWithNestedLists(statement, "t64", nestingLevels = 64)
                replaceSingleColumnWithNestedLists(statement, "t65", nestingLevels = 65)
            }
        }
    }

    private fun replaceSingleColumnWithNestedLists(
            statement: java.sql.Statement,
            tableName: String,
            nestingLevels: Int) {
        val (tableId, beginSnapshot) = statement.executeQuery(
                "SELECT table_id, begin_snapshot FROM ducklake_table " +
                        "WHERE table_name = '$tableName' AND end_snapshot IS NULL").use { rs ->
            check(rs.next()) { "Missing table $tableName" }
            rs.getLong(1) to rs.getLong(2)
        }
        statement.execute("DELETE FROM ducklake_column WHERE table_id = $tableId")
        val baseColumnId = tableId * 1000L
        for (depth in 0..nestingLevels) {
            val columnId = baseColumnId + depth + 1L
            val parentColumnSql = if (depth == 0) "NULL" else (columnId - 1L).toString()
            val columnName = if (depth == 0) "xs" else "element"
            val columnType = if (depth == nestingLevels) "int32" else "list"
            statement.execute(
                    "INSERT INTO ducklake_column " +
                            "(column_id, begin_snapshot, end_snapshot, table_id, column_order, " +
                            "column_name, column_type, initial_default, default_value, nulls_allowed, parent_column) " +
                            "VALUES ($columnId, $beginSnapshot, NULL, $tableId, 0, " +
                            "'$columnName', '$columnType', NULL, NULL, TRUE, $parentColumnSql)")
        }
    }
}
