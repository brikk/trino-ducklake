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
import dev.brikk.ducklake.catalog.DucklakeCatalogCorruptionException
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeColumnStats
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeDeletionPageEntry
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import dev.brikk.ducklake.catalog.DucklakeInlinedDataInfo
import dev.brikk.ducklake.catalog.DucklakeInlinedDataTableRegistration
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.DucklakeSortKey
import dev.brikk.ducklake.catalog.DucklakeTable
import dev.brikk.ducklake.catalog.DucklakeView
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.FlushedInlinedFile
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import org.assertj.core.api.Assertions.assertThatThrownBy
import io.airlift.slice.Slices.utf8Slice
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.NodeVersion
import io.trino.spi.Page
import io.trino.spi.connector.ColumnMetadata
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorTableMetadata
import io.trino.spi.connector.ConnectorViewDefinition
import io.trino.spi.connector.RetryMode
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.connector.SchemaTablePrefix
import io.trino.spi.function.table.ScalarArgument
import io.trino.spi.security.ConnectorIdentity
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.RowType
import io.trino.spi.type.StandardTypes
import io.trino.spi.type.TimeWithTimeZoneType.TIME_TZ_MICROS
import io.trino.spi.type.TimestampType.TIMESTAMP_SECONDS
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS
import io.trino.spi.type.Type
import io.trino.spi.type.TypeParameter
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.apache.parquet.format.CompressionCodec
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.time.Instant
import java.util.Optional
import java.util.UUID
import java.util.function.Supplier

/**
 * Q-10 focused regressions: eliminates duplicate back-to-back `getTableColumns` +
 * `getAllColumnsWithParentage` catalog reads, preserves resolved composite top-level types
 * alongside the unmodified raw parent/child tree, and groups related metadata reads into
 * `queryReadSession` without holding sessions across file I/O or writes.
 */
class TestDucklakeCatalogReadGrouping {
    private val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
    private val session = testingDucklakeSession()

    @Test
    fun getTableMetadataReadsColumnTreeOnceAndGroupsMetadataInReadSession() {
        val harness = CountingCatalogHarness()
        val metadata = testingDucklakeMetadata(harness.catalog, typeConverter)

        val tableMetadata = metadata.getTableMetadata(session, TABLE_HANDLE)

        assertThat(harness.getTableColumnsCalls).isZero()
        assertThat(harness.getAllColumnsCalls).isEqualTo(1)
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()

        val byName = tableMetadata.columns.associateBy { it.name }
        assertThat(byName.getValue("id").type).isEqualTo(BIGINT)
        assertThat(byName.getValue("label").comment).isEqualTo(Optional.of("label-comment"))
        assertThat(byName.getValue("s").type).isEqualTo(expectedStructType())
        assertThat(byName.getValue("items").type).isEqualTo(expectedItemsType())
        assertThat(byName.getValue("buckets").type).isEqualTo(expectedBucketsType())
        assertThat(tableMetadata.comment).isEqualTo(Optional.of("table-comment"))
    }

    @Test
    fun getColumnHandlesReadsColumnTreeOnceAndGroupsInReadSession() {
        val harness = CountingCatalogHarness()
        val metadata = testingDucklakeMetadata(harness.catalog, typeConverter)

        val handles = metadata.getColumnHandles(session, TABLE_HANDLE)

        assertThat(harness.getTableColumnsCalls).isZero()
        assertThat(harness.getAllColumnsCalls).isEqualTo(1)
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()

        val label = handles.getValue("label") as DucklakeColumnHandle
        assertThat(label.initialDefault).isEqualTo("'fallback'")
        assertThat((handles.getValue("s") as DucklakeColumnHandle).columnType).isEqualTo(expectedStructType())
        assertThat((handles.getValue("items") as DucklakeColumnHandle).columnType).isEqualTo(expectedItemsType())
        assertThat((handles.getValue("buckets") as DucklakeColumnHandle).columnType).isEqualTo(expectedBucketsType())
    }

    @Test
    fun listTableColumnsReadsEachTableOnceInOneReadSession() {
        val harness = CountingCatalogHarness()
        val metadata = testingDucklakeMetadata(harness.catalog, typeConverter)

        val listed = metadata.listTableColumns(session, SchemaTablePrefix("main"))

        assertThat(harness.getTableColumnsCalls).isZero()
        assertThat(harness.getTableCalls).isZero()
        assertThat(harness.getAllColumnsCalls).isEqualTo(2)
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()

        val tColumns = listed.getValue(SchemaTableName("main", "t")).associateBy { it.name }
        assertThat(tColumns.getValue("s").type).isEqualTo(expectedStructType())
        assertThat(tColumns.getValue("items").type).isEqualTo(expectedItemsType())
        assertThat(tColumns.getValue("buckets").type).isEqualTo(expectedBucketsType())

        harness.resetCounts()
        val single = metadata.listTableColumns(session, SchemaTablePrefix("main", "t"))
        assertThat(single.keys).containsExactly(SchemaTableName("main", "t"))
        assertThat(harness.getTableCalls).isEqualTo(1)
        assertThat(harness.getAllColumnsCalls).isEqualTo(1)
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()
    }

    @Test
    fun listTableColumnsPreservesMetadataSuffixResolutionWithoutPerTableLookups() {
        val baseTable = DucklakeTable(1L, UUID(0, 2), 1L, null, 1L, "t", "t/", true)
        val suffixedPhysical = DucklakeTable(3L, UUID(0, 5), 1L, null, 1L, "t\$files", "t_files/", true)

        // Case 1: physical `t` and physical `t$files` coexist -> `t$files` reports metadata `$files` columns.
        val coexistHarness = CountingCatalogHarness(tables = listOf(baseTable, suffixedPhysical))
        val coexistMetadata = testingDucklakeMetadata(coexistHarness.catalog, typeConverter)
        val coexistColumns = coexistMetadata.listTableColumns(session, SchemaTablePrefix("main"))

        assertThat(coexistHarness.getTableCalls).isZero()
        assertThat(coexistHarness.getAllColumnsCalls).isEqualTo(1)
        assertThat(coexistHarness.topLevelReadSessions).isEqualTo(1)
        assertThat(coexistHarness.readCallsOutsideSession).isEmpty()
        assertThat(coexistColumns.keys).containsExactlyInAnyOrder(
                SchemaTableName("main", "t"),
                SchemaTableName("main", "t\$files"))
        assertThat(coexistColumns.getValue(SchemaTableName("main", "t\$files")))
                .isEqualTo(DucklakeMetadataTables.getMetadataColumns(DucklakeMetadataTableType.FILES))

        // Case 2: physical `t$files` exists while base `t` is absent -> unqueryable name is omitted.
        val absentBaseHarness = CountingCatalogHarness(tables = listOf(suffixedPhysical))
        val absentBaseMetadata = testingDucklakeMetadata(absentBaseHarness.catalog, typeConverter)
        val absentBaseColumns = absentBaseMetadata.listTableColumns(session, SchemaTablePrefix("main"))

        assertThat(absentBaseHarness.getTableCalls).isZero()
        assertThat(absentBaseHarness.getAllColumnsCalls).isZero()
        assertThat(absentBaseHarness.topLevelReadSessions).isEqualTo(1)
        assertThat(absentBaseHarness.readCallsOutsideSession).isEmpty()
        assertThat(absentBaseColumns).isEmpty()
    }

    @Test
    fun listTableColumnsFiltersUnreachableUnicodeFoldedSchemasAndTablesWithoutPerTableLookups() {
        val upperUnicodeTable = DucklakeTable(1L, UUID(0, 10), 1L, null, 1L, "Ä", "upper/", true)
        val lowerUnicodeTable = DucklakeTable(2L, UUID(0, 11), 1L, null, 1L, "ä", "lower/", true)
        val asciiMixedTable = DucklakeTable(1L, UUID(0, 12), 1L, null, 1L, "MiXeD", "mixed/", true)
        val longSTable = DucklakeTable(2L, UUID(0, 13), 1L, null, 1L, "ſ", "longs/", true)

        // Schema-prefix: `main."Ä"` folds to `main."ä"` in Trino but DuckLake ASCII lookup finds nothing.
        val upperOnlyHarness = CountingCatalogHarness(tables = listOf(upperUnicodeTable))
        val upperOnlyMetadata = testingDucklakeMetadata(upperOnlyHarness.catalog, typeConverter)
        assertThat(upperOnlyMetadata.listTableColumns(session, SchemaTablePrefix("main"))).isEmpty()
        assertThat(upperOnlyHarness.getTableCalls).isZero()
        assertThat(upperOnlyHarness.getAllColumnsCalls).isZero()

        // Schema-prefix: when both `main."Ä"` and `main."ä"` exist, publish `main."ä"` once with `ä`'s columns.
        val bothTablesHarness = CountingCatalogHarness(tables = listOf(upperUnicodeTable, lowerUnicodeTable))
        val bothTablesMetadata = testingDucklakeMetadata(bothTablesHarness.catalog, typeConverter)
        val bothTablesColumns = bothTablesMetadata.listTableColumns(session, SchemaTablePrefix("main"))
        assertThat(bothTablesColumns.keys).containsExactly(SchemaTableName("main", "ä"))
        assertThat(bothTablesColumns.getValue(SchemaTableName("main", "ä")).map { it.name }).containsExactly("k")
        assertThat(bothTablesHarness.getTableCalls).isZero()
        assertThat(bothTablesHarness.getAllColumnsCalls).isEqualTo(1)

        // ASCII mixed-case and lowercase Unicode (`ſ`) remain reachable and published.
        val reachableHarness = CountingCatalogHarness(tables = listOf(asciiMixedTable, longSTable))
        val reachableMetadata = testingDucklakeMetadata(reachableHarness.catalog, typeConverter)
        val reachableColumns = reachableMetadata.listTableColumns(session, SchemaTablePrefix("main"))
        assertThat(reachableColumns.keys).containsExactlyInAnyOrder(
                SchemaTableName("main", "mixed"),
                SchemaTableName("main", "ſ"))
        assertThat(reachableHarness.getTableCalls).isZero()

        // All-schema prefix: unreachable `"Ä_schema"` omitted; when `"Ä_schema"` and `"ä_schema"` coexist,
        // only `"ä_schema"`'s table is published once.
        val upperSchema = DucklakeSchema(10L, UUID(0, 20), 1L, null, "Ä_schema", "u/", true)
        val lowerSchema = DucklakeSchema(20L, UUID(0, 21), 1L, null, "ä_schema", "l/", true)
        val upperSchemaTable = DucklakeTable(1L, UUID(0, 22), 1L, null, 10L, "t", "t/", true)
        val lowerSchemaTable = DucklakeTable(2L, UUID(0, 23), 1L, null, 20L, "t2", "t2/", true)

        val upperSchemaOnlyHarness = CountingCatalogHarness(
                schemas = listOf(upperSchema),
                tablesBySchemaId = mapOf(10L to listOf(upperSchemaTable)))
        val upperSchemaOnlyMetadata = testingDucklakeMetadata(upperSchemaOnlyHarness.catalog, typeConverter)
        assertThat(upperSchemaOnlyMetadata.listTableColumns(session, SchemaTablePrefix())).isEmpty()
        assertThat(upperSchemaOnlyHarness.getTableCalls).isZero()
        assertThat(upperSchemaOnlyHarness.getAllColumnsCalls).isZero()

        val bothSchemasHarness = CountingCatalogHarness(
                schemas = listOf(upperSchema, lowerSchema),
                tablesBySchemaId = mapOf(10L to listOf(upperSchemaTable), 20L to listOf(lowerSchemaTable)))
        val bothSchemasMetadata = testingDucklakeMetadata(bothSchemasHarness.catalog, typeConverter)
        val bothSchemasColumns = bothSchemasMetadata.listTableColumns(session, SchemaTablePrefix())
        assertThat(bothSchemasColumns.keys).containsExactly(SchemaTableName("ä_schema", "t2"))
        assertThat(bothSchemasColumns.getValue(SchemaTableName("ä_schema", "t2")).map { it.name }).containsExactly("k")
        assertThat(bothSchemasHarness.getTableCalls).isZero()
        assertThat(bothSchemasHarness.getAllColumnsCalls).isEqualTo(1)

        // Schema-only raw prefix `"Ä_schema"` when only `"Ä_schema"` exists -> empty (folded `ä_schema` unreachable).
        assertThat(upperSchemaOnlyMetadata.listTableColumns(session, SchemaTablePrefix("Ä_schema"))).isEmpty()
        assertThat(upperSchemaOnlyHarness.getTableCalls).isZero()

        // Schema-only raw prefix `"Ä_schema"` when both distinct `"Ä_schema"` and `"ä_schema"` exist:
        // publishes only names present in `"Ä_schema"` that resolve in `"ä_schema"`, with `"ä_schema"`'s columns.
        val upperOnlyTable = DucklakeTable(3L, UUID(0, 24), 1L, null, 10L, "only_upper", "ou/", true)
        val upperSharedTable = DucklakeTable(1L, UUID(0, 25), 1L, null, 10L, "shared", "su/", true)
        val lowerSharedTable = DucklakeTable(2L, UUID(0, 26), 1L, null, 20L, "shared", "sl/", true)
        val lowerOnlyTable = DucklakeTable(4L, UUID(0, 27), 1L, null, 20L, "only_lower", "ol/", true)
        val distinctSchemasHarness = CountingCatalogHarness(
                schemas = listOf(upperSchema, lowerSchema),
                tablesBySchemaId = mapOf(
                        10L to listOf(upperOnlyTable, upperSharedTable),
                        20L to listOf(lowerSharedTable, lowerOnlyTable)))
        val distinctSchemasMetadata = testingDucklakeMetadata(distinctSchemasHarness.catalog, typeConverter)
        val rawPrefixColumns = distinctSchemasMetadata.listTableColumns(session, SchemaTablePrefix("Ä_schema"))
        assertThat(rawPrefixColumns.keys).containsExactly(SchemaTableName("ä_schema", "shared"))
        assertThat(rawPrefixColumns.getValue(SchemaTableName("ä_schema", "shared")).map { it.name }).containsExactly("k")
        assertThat(distinctSchemasHarness.getTableCalls).isZero()
        assertThat(distinctSchemasHarness.getAllColumnsCalls).isEqualTo(1)

        // Duplicate ASCII-folded tables and schemas reject ambiguity rather than picking the first row.
        val dupTablesHarness = CountingCatalogHarness(
                tables = listOf(
                        DucklakeTable(1L, UUID(0, 28), 1L, null, 1L, "t", "t/", true),
                        DucklakeTable(2L, UUID(0, 29), 1L, null, 1L, "T", "T/", true)))
        val dupTablesMetadata = testingDucklakeMetadata(dupTablesHarness.catalog, typeConverter)
        assertThatThrownBy { dupTablesMetadata.listTableColumns(session, SchemaTablePrefix("main")) }
                .isInstanceOf(DucklakeCatalogCorruptionException::class.java)
                .hasMessageContaining("duplicate table name")

        val dupSchemasHarness = CountingCatalogHarness(
                schemas = listOf(
                        DucklakeSchema(1L, UUID(0, 30), 1L, null, "s", "s/", true),
                        DucklakeSchema(2L, UUID(0, 31), 1L, null, "S", "S/", true)),
                tablesBySchemaId = mapOf(1L to emptyList(), 2L to emptyList()))
        val dupSchemasMetadata = testingDucklakeMetadata(dupSchemasHarness.catalog, typeConverter)
        assertThatThrownBy { dupSchemasMetadata.listTableColumns(session, SchemaTablePrefix()) }
                .isInstanceOf(DucklakeCatalogCorruptionException::class.java)
                .hasMessageContaining("duplicate schema name")
    }

    @Test
    fun getTableStatisticsGroupsMetadataAndColumnReadsInOneReadSession() {
        val harness = CountingCatalogHarness()
        val metadata = testingDucklakeMetadata(harness.catalog, typeConverter)

        val stats = metadata.getTableStatistics(session, TABLE_HANDLE)

        assertThat(harness.getTableColumnsCalls).isZero()
        assertThat(harness.getAllColumnsCalls).isEqualTo(1)
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()
        assertThat(stats.rowCount.value).isEqualTo(42.0)
    }

    @Test
    fun beginInsertGroupsMetadataReadsInOneReadSession() {
        val harness = CountingCatalogHarness()
        val metadata = testingDucklakeMetadata(harness.catalog, typeConverter)
        val inputColumns = listOf(DucklakeColumnHandle(1L, "id", BIGINT, true))

        val insertHandle = metadata.beginInsert(session, TABLE_HANDLE, inputColumns, RetryMode.NO_RETRIES) as DucklakeWritableTableHandle

        assertThat(harness.getTableColumnsCalls).isZero()
        assertThat(harness.getAllColumnsCalls).isEqualTo(1)
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()
        assertThat(insertHandle.allCatalogColumns).containsExactlyElementsOf(NESTED_RAW_COLUMNS)
    }

    @Test
    fun beginCreateTableKeepsWriteOutsideSessionAndGroupsPostCreateReads() {
        val harness = CountingCatalogHarness()
        val metadata = testingDucklakeMetadata(harness.catalog, typeConverter)
        val createMeta = ConnectorTableMetadata(
                SchemaTableName("main", "t"),
                listOf(
                        ColumnMetadata("id", BIGINT),
                        ColumnMetadata("label", VARCHAR),
                        ColumnMetadata("s", expectedStructType()),
                        ColumnMetadata("items", expectedItemsType()),
                        ColumnMetadata("buckets", expectedBucketsType()),
                        ColumnMetadata("ts_ns", TIMESTAMP_TZ_MICROS)))

        val handle = metadata.beginCreateTable(session, createMeta, Optional.empty(), RetryMode.NO_RETRIES, false) as DucklakeWritableTableHandle

        assertThat(harness.createTableCalls).isEqualTo(1)
        assertThat(harness.writeCallsInsideSession).isEmpty()
        assertThat(harness.getTableColumnsCalls).isZero()
        assertThat(harness.getAllColumnsCalls).isEqualTo(1)
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()

        val byName = handle.columns.associateBy { it.columnName }
        assertThat(byName.getValue("s").columnType).isEqualTo(expectedStructType())
        assertThat(byName.getValue("items").columnType).isEqualTo(expectedItemsType())
        assertThat(byName.getValue("buckets").columnType).isEqualTo(expectedBucketsType())
        assertThat(byName.getValue("ts_ns").columnType).isEqualTo(TIMESTAMP_TZ_MICROS)
        // Raw parentage tree stays unmodified (raw "struct"/"list"/"map" node types).
        assertThat(handle.allCatalogColumns).containsExactlyElementsOf(NESTED_RAW_COLUMNS)
        assertThat(handle.allCatalogColumns.single { it.columnName == "s" }.columnType).isEqualTo("struct")
    }

    @Test
    fun beginCreateTableRejectsUnsupportedWriteTypesBeforeTouchingCatalog() {
        val harness = CountingCatalogHarness()
        val metadata = testingDucklakeMetadata(harness.catalog, typeConverter)
        val unsupported = listOf(
                TIMESTAMP_TZ_NANOS to "DuckLake stores this type with microsecond precision",
                RowType.from(listOf(RowType.Field(Optional.of("x"), TIMESTAMP_TZ_NANOS))) to
                        "DuckLake stores this type with microsecond precision",
                ArrayType(TIMESTAMP_TZ_NANOS) to "DuckLake stores this type with microsecond precision",
                TIMESTAMP_SECONDS to "trino-parquet has no value writer for timestamp(0)",
                TIME_TZ_MICROS to "Parquet has no time-with-time-zone logical type")

        for ((type, expectedMessage) in unsupported) {
            val createMeta = ConnectorTableMetadata(
                    SchemaTableName("main", "t"),
                    listOf(ColumnMetadata("c", type)))
            assertThatThrownBy {
                metadata.beginCreateTable(session, createMeta, Optional.empty(), RetryMode.NO_RETRIES, false)
            }.isInstanceOf(io.trino.spi.TrinoException::class.java)
                    .hasMessageContaining(expectedMessage)
            assertThat(harness.createTableCalls).isZero()
            assertThat(harness.topLevelReadSessions).isZero()
            assertThat(harness.readCallsOutsideSession).isEmpty()
            assertThat(harness.writeCallsInsideSession).isEmpty()
        }
    }

    @Test
    fun beginMergeReadsColumnTreeOnceAndGroupsMetadataInReadSession() {
        val harness = CountingCatalogHarness()
        val metadata = testingDucklakeMetadata(harness.catalog, typeConverter)

        val mergeHandle = metadata.beginMerge(session, TABLE_HANDLE, emptyMap(), RetryMode.NO_RETRIES) as DucklakeMergeTableHandle

        assertThat(harness.getTableColumnsCalls).isZero()
        assertThat(harness.getAllColumnsCalls).isEqualTo(1)
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()

        val byName = mergeHandle.insertHandle.columns.associateBy { it.columnName }
        assertThat(byName.getValue("s").columnType).isEqualTo(expectedStructType())
        assertThat(byName.getValue("items").columnType).isEqualTo(expectedItemsType())
        assertThat(byName.getValue("buckets").columnType).isEqualTo(expectedBucketsType())
        assertThat(mergeHandle.insertHandle.allCatalogColumns).containsExactlyElementsOf(NESTED_RAW_COLUMNS)
    }

    @Test
    fun changeFeedAnalyzeReadsColumnTreeOnceInOneReadSession() {
        val harness = CountingCatalogHarness()
        val config = DucklakeConfig()
        val transactions = DucklakeTransactionManager(DucklakeMetadataFactory(
                harness.catalog,
                typeConverter,
                DucklakeSnapshotResolver(harness.catalog, config),
                io.airlift.json.JsonCodec.jsonCodec(DucklakeWriteFragment::class.java),
                io.airlift.json.JsonCodec.jsonCodec(dev.brikk.ducklake.catalog.DucklakeDeleteFragment::class.java),
                DucklakePathResolver(harness.catalog, config),
                config))
        val function = TableChangesTableFunction(harness.catalog, typeConverter, transactions)
        val allowAll = Proxy.newProxyInstance(
                ConnectorAccessControl::class.java.classLoader,
                arrayOf(ConnectorAccessControl::class.java)) { _, method, _ ->
            when (method.name) {
                "getRowFilters" -> emptyList<Any>()
                "getColumnMasks" -> emptyMap<Any, Any>()
                else -> null
            }
        } as ConnectorAccessControl
        val args = mapOf(
                AbstractChangeFeedTableFunction.ARG_SCHEMA_NAME to ScalarArgument(VARCHAR, utf8Slice("main")),
                AbstractChangeFeedTableFunction.ARG_TABLE_NAME to ScalarArgument(VARCHAR, utf8Slice("t")),
                AbstractChangeFeedTableFunction.ARG_START_SNAPSHOT to ScalarArgument(BIGINT, 1L),
                AbstractChangeFeedTableFunction.ARG_END_SNAPSHOT to ScalarArgument(BIGINT, 5L),
                AbstractChangeFeedTableFunction.ARG_START_TIMESTAMP to ScalarArgument(TIMESTAMP_TZ_MILLIS, null),
                AbstractChangeFeedTableFunction.ARG_END_TIMESTAMP to ScalarArgument(TIMESTAMP_TZ_MILLIS, null))

        val tx = DucklakeTransactionHandle()
        transactions.begin(tx)
        val analysis = function.analyze(session, tx, args, allowAll)
        transactions.commit(tx)

        assertThat(harness.getTableColumnsCalls).isZero()
        assertThat(harness.getAllColumnsCalls).isZero()
        assertThat(harness.listColumnVersionsCalls).isEqualTo(1)
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()

        val fields = analysis.returnedType.orElseThrow().fields.associateBy { it.name.orElseThrow() }
        assertThat(fields.getValue("s").type).isEqualTo(Optional.of(expectedStructType()))
        assertThat(fields.getValue("items").type).isEqualTo(Optional.of(expectedItemsType()))
        assertThat(fields.getValue("buckets").type).isEqualTo(Optional.of(expectedBucketsType()))
    }

    @Test
    fun addFilesGroupsCatalogReadsClosesSessionBeforeFileIoAndMapsNestedTypes() {
        val memoryFs = MemoryFileSystem()
        val filePath = "memory:///import/nested.parquet"
        writeNestedParquetFile(memoryFs, filePath, rowId = 1L)

        val harness = CountingCatalogHarness()
        val fsFactory = sessionCheckingFsFactory(memoryFs, harness)
        val procedure = DucklakeAddFilesProcedure(
                harness.catalog,
                fsFactory,
                typeConverter,
                DucklakePathResolver(harness.catalog, DucklakeConfig().setDataPath("memory:///")),
                FileFormatDataSourceStats(),
                ParquetReaderConfig(),
                DucklakeStorageRootRegistry())

        procedure.addFiles(session, AllowAllAccessControl(), "main", "t", listOf(filePath), false, false, false, "parquet")

        assertThat(harness.getTableColumnsCalls).isZero()
        assertThat(harness.getAllColumnsCalls).isEqualTo(1)
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()
        assertThat(harness.fileIoInsideSession).isEmpty()
        assertThat(harness.writeCallsInsideSession).isEmpty()
        assertThat(harness.committedAddFiles).hasSize(1)
        val nameMapEntries = harness.committedAddFiles.single().nameMap!!.entries.associateBy { it.sourceName }
        assertThat(nameMapEntries.getValue("s").targetFieldId).isEqualTo(3L)
        assertThat(nameMapEntries.getValue("s").children.map { it.targetFieldId })
                .containsExactlyInAnyOrder(4L, 5L, 6L, 8L, 10L)
        assertThat(nameMapEntries.getValue("items").targetFieldId).isEqualTo(13L)
        assertThat(nameMapEntries.getValue("buckets").targetFieldId).isEqualTo(17L)
    }

    @Test
    fun rewriteDataFilesEliminatesDuplicateColumnReadAndGroupsPlanningReads() {
        val memoryFs = MemoryFileSystem()
        val file1 = "memory:///main/t/f1.parquet"
        val file2 = "memory:///main/t/f2.parquet"
        writeNestedParquetFile(memoryFs, file1, rowId = 1L)
        writeNestedParquetFile(memoryFs, file2, rowId = 2L)

        val dataFiles = listOf(
                parquetDataFile(101L, file1, memoryFs.newInputFile(Location.of(file1)).length()),
                parquetDataFile(102L, file2, memoryFs.newInputFile(Location.of(file2)).length()))
        val harness = CountingCatalogHarness(dataFiles = dataFiles)
        val config = DucklakeConfig().setDataPath("memory:///")
        val fsFactory = sessionCheckingFsFactory(memoryFs, harness)
        val pathResolver = DucklakePathResolver(harness.catalog, config)
        val splitManager = DucklakeSplitManager(harness.catalog, config, pathResolver, NoopSplitAffinityProvider())
        val providerFactory = DucklakePageSourceProviderFactory(
                fsFactory, FileFormatDataSourceStats(), ParquetReaderConfig(), harness.catalog, config, typeConverter)
        val procedure = DucklakeRewriteDataFilesProcedure(
                harness.catalog,
                fsFactory,
                typeConverter,
                pathResolver,
                splitManager,
                providerFactory,
                NodeVersion("test"))

        procedure.rewriteDataFiles(session, AllowAllAccessControl(), "main", "t", "100MB", "512MB", false, 0L)

        assertThat(harness.getTableColumnsCalls).isZero()
        // Initial planning reads columns once; worker page sources may also load column tree via DucklakeColumnTreeCache.
        assertThat(harness.planningAllColumnsCalls).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()
        assertThat(harness.writeCallsInsideSession).isEmpty()
        assertThat(harness.committedRewriteFragments).hasSize(1)
        assertThat(harness.committedRewriteFragments.single().recordCount).isEqualTo(2L)
    }

    @Test
    fun flushInlinedDataEliminatesDuplicateColumnReadAndGroupsCatalogReads() {
        val memoryFs = MemoryFileSystem()
        val harness = CountingCatalogHarness(
                inlinedInfos = listOf(DucklakeInlinedDataInfo(1L, "ducklake_inlined_data_1_1", 1L, true)),
                inlinedChanges = listOf(DucklakeInlinedChangeRow(1L, 2L, null, listOf(10L, "hello", null, null, null, null))))
        val config = DucklakeConfig().setDataPath("memory:///")
        val fsFactory = sessionCheckingFsFactory(memoryFs, harness)
        val procedure = DucklakeFlushInlinedDataProcedure(
                harness.catalog,
                fsFactory,
                typeConverter,
                DucklakePathResolver(harness.catalog, config),
                ParquetReaderConfig(),
                FileFormatDataSourceStats(),
                NodeVersion("test"),
                config)

        procedure.flushInlinedData(session, AllowAllAccessControl(), "main", "t")

        assertThat(harness.getTableColumnsCalls).isZero()
        assertThat(harness.getAllColumnsCalls).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()
        assertThat(harness.fileIoInsideSession).isEmpty()
        assertThat(harness.writeCallsInsideSession).isEmpty()
        assertThat(harness.committedFlushedFiles).hasSize(1)
    }

    @Test
    fun viewReadMetadataGroupsCallsInSingleReadSession() {
        val harness = CountingCatalogHarness()
        val metadata = testingDucklakeMetadata(harness.catalog, typeConverter)

        assertThat(metadata.listViews(session, Optional.of("main"))).containsExactly(SchemaTableName("main", "v"))
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()

        harness.resetCounts()
        assertThat(metadata.isView(session, SchemaTableName("main", "v"))).isTrue()
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()

        harness.resetCounts()
        assertThat(metadata.getView(session, SchemaTableName("main", "v"))).isPresent()
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()

        harness.resetCounts()
        assertThat(metadata.getViews(session, Optional.of("main"))).containsKey(SchemaTableName("main", "v"))
        assertThat(harness.topLevelReadSessions).isEqualTo(1)
        assertThat(harness.readCallsOutsideSession).isEmpty()
    }

    @Test
    fun resolveTopLevelColumnsPreservesCompositeSignaturesAndUnmodifiedRawTree() {
        // Shuffle children to prove resolution uses canonical (columnOrder, columnId) and map key/value names.
        val shuffled = NESTED_RAW_COLUMNS.filter { it.parentColumn == null } +
                NESTED_RAW_COLUMNS.filter { it.parentColumn != null }.reversed()

        val loaded = DucklakeTableColumns.fromAllColumns(shuffled)

        assertThat(loaded.all).containsExactlyElementsOf(shuffled)
        assertThat(loaded.all.single { it.columnName == "s" }.columnType).isEqualTo("struct")
        assertThat(loaded.all.single { it.columnName == "items" }.columnType).isEqualTo("list")
        assertThat(loaded.all.single { it.columnName == "buckets" }.columnType).isEqualTo("map")

        assertThat(loaded.topLevel).containsExactlyElementsOf(NESTED_RESOLVED_TOP_LEVEL)
        for (resolved in loaded.topLevel) {
            val raw = loaded.all.single { it.columnId == resolved.columnId }
            assertThat(typeConverter.toTrinoType(resolved.columnType))
                    .`as`("resolved signature matches tree-based type for ${resolved.columnName}")
                    .isEqualTo(typeConverter.toTrinoType(raw, loaded.all))
        }
    }

    @Test
    fun resolveTopLevelColumnsRejectsMalformedHierarchiesLoudly() {
        val badList = listOf(
                DucklakeColumn(1L, 1L, null, 1L, 0L, "xs", "list", true, null))
        assertThatThrownBy { DucklakeTableColumns.resolveTopLevelColumns(badList) }
                .isInstanceOf(DucklakeCatalogCorruptionException::class.java)
                .hasMessageContaining("List column")

        val badMap = listOf(
                DucklakeColumn(1L, 1L, null, 1L, 0L, "m", "map", true, null),
                DucklakeColumn(2L, 1L, null, 1L, 0L, "key", "varchar", false, 1L))
        assertThatThrownBy { DucklakeTableColumns.resolveTopLevelColumns(badMap) }
                .isInstanceOf(DucklakeCatalogCorruptionException::class.java)
                .hasMessageContaining("Map column")

        val scalarWithChild = listOf(
                DucklakeColumn(1L, 1L, null, 1L, 0L, "n", "int32", true, null),
                DucklakeColumn(2L, 1L, null, 1L, 0L, "bogus", "varchar", true, 1L))
        assertThatThrownBy { DucklakeTableColumns.resolveTopLevelColumns(scalarWithChild) }
                .isInstanceOf(DucklakeCatalogCorruptionException::class.java)
                .hasMessageContaining("Scalar column")

        val cyclic = listOf(
                DucklakeColumn(1L, 1L, null, 1L, 0L, "s", "struct", true, null),
                DucklakeColumn(2L, 1L, null, 1L, 0L, "a", "struct", true, 1L),
                DucklakeColumn(3L, 1L, null, 1L, 0L, "b", "struct", true, 2L),
                DucklakeColumn(2L, 1L, null, 1L, 0L, "back", "struct", true, 3L))
        assertThatThrownBy { DucklakeTableColumns.resolveTopLevelColumns(cyclic) }
                .isInstanceOf(DucklakeCatalogCorruptionException::class.java)
                .hasMessageContaining("cycle")
    }

    @Test
    fun legacyTableColumnsAccepts65NestedListsAlongsideScalarColumn() {
        val deepTree = listOf(DucklakeColumn(1000L, 1L, null, 1L, 0L, "id", "int64", false, null)) +
                nestedLists(65)
        val resolved = DucklakeTableColumns.resolveTopLevelColumns(deepTree)

        assertThat(resolved.map { it.columnName }).containsExactly("id", "xs")
        assertThat(resolved[1].columnType).isEqualTo("${"list<".repeat(65)}int32${">".repeat(65)}")

        val harness = CountingCatalogHarness(rawColumns = deepTree)
        val metadata = testingDucklakeMetadata(harness.catalog, typeConverter)
        val expectedDeepType: Type = (1..65).fold<Int, Type>(INTEGER) { acc, _ -> ArrayType(acc) }

        val tableMeta = metadata.getTableMetadata(session, TABLE_HANDLE)
        val byName = tableMeta.columns.associateBy { it.name }
        assertThat(byName.getValue("id").type).isEqualTo(BIGINT)
        assertThat(byName.getValue("xs").type).isEqualTo(expectedDeepType)

        val handles = metadata.getColumnHandles(session, TABLE_HANDLE)
        assertThat((handles.getValue("id") as DucklakeColumnHandle).columnType).isEqualTo(BIGINT)
        assertThat((handles.getValue("xs") as DucklakeColumnHandle).columnType).isEqualTo(expectedDeepType)
        assertThat(harness.getTableColumnsCalls).isZero()
        assertThat(harness.readCallsOutsideSession).isEmpty()
    }

    private fun nestedLists(nestingLevels: Int): List<DucklakeColumn> =
            (1L..(nestingLevels + 1L)).map { id ->
                val isLeaf = id == nestingLevels + 1L
                DucklakeColumn(
                        id,
                        1L,
                        null,
                        1L,
                        if (id == 1L) 1L else 0L,
                        if (id == 1L) "xs" else "element",
                        if (isLeaf) "int32" else "list",
                        true,
                        if (id == 1L) null else id - 1L)
            }

    @Test
    fun controlledReadsReceiveSessionQueryIdAcrossGroupedMetadataCalls() {
        val harness = CountingCatalogHarness()
        val seenQueryIds = mutableListOf<String?>()
        val begunQueryIds = mutableListOf<String>()
        val cleanedQueryIds = mutableListOf<String>()
        val chargedTexts = mutableListOf<String>()
        val controlledCatalog = object : DucklakeCatalog by harness.catalog, DucklakeControlledReads {
            override val jdbc: JdbcDucklakeCatalog
                get() = error("unused in unit test")

            override fun beginQuery(queryId: String) {
                begunQueryIds += queryId
            }

            override fun <T> queryRead(queryId: String?, scope: Any?, action: Supplier<T>): T {
                seenQueryIds += queryId
                return harness.catalog.readSession(action)
            }

            override fun cancelQuery(queryId: String) = Unit
            override fun cleanupQuery(queryId: String) {
                cleanedQueryIds += queryId
            }

            override fun cancelScope(scope: Any) = Unit
            override fun inlineRows(tableId: Long, version: Long, snapshot: Long, ids: List<Long>) = emptyList<DucklakeInlinedChangeRow>()
            override fun fileDefault(tableId: Long, columnId: Long, snapshot: Long): Any? = null
            override fun chargePlanningText(text: String) {
                chargedTexts += text
            }

            override fun chargePhysicalRows(rows: Long) = Unit
            override fun chargeCdcEvents(events: Long) = Unit
            override fun refusePlanning(reason: String) = Unit
            override fun deletionEntriesBetween(tableId: Long, startSnapshot: Long, endSnapshot: Long): List<DucklakeDeletionPageEntry>? = null
            override fun listTableVersions(
                    tableId: Long,
                    fromSnapshot: Long,
                    toSnapshot: Long,
                    textBudget: VersionHistoryTextBudget): List<DucklakeTable> = emptyList()

            override fun listSchemaVersions(
                    schemaId: Long,
                    fromSnapshot: Long,
                    toSnapshot: Long,
                    textBudget: VersionHistoryTextBudget): List<DucklakeSchema> = emptyList()

            override fun listColumnVersions(
                    tableId: Long,
                    fromSnapshot: Long,
                    toSnapshot: Long,
                    textBudget: VersionHistoryTextBudget): List<DucklakeColumn> = emptyList()
        }
        val metadata = testingDucklakeMetadata(controlledCatalog, typeConverter)

        metadata.beginQuery(session)
        metadata.getTableMetadata(session, TABLE_HANDLE)
        metadata.getColumnHandles(session, TABLE_HANDLE)
        metadata.listTableColumns(session, SchemaTablePrefix("main"))
        metadata.applyFilter(
                session,
                TABLE_HANDLE,
                io.trino.spi.connector.Constraint(io.trino.spi.predicate.TupleDomain.withColumnDomains(
                        mapOf<io.trino.spi.connector.ColumnHandle, io.trino.spi.predicate.Domain>(
                                DucklakeColumnHandle(1L, "id", BIGINT, false) to
                                        io.trino.spi.predicate.Domain.singleValue(BIGINT, 7L)))))
        metadata.cleanupQuery(session)

        assertThat(harness.getTableColumnsCalls).isZero()
        assertThat(harness.readCallsOutsideSession).isEmpty()
        assertThat(begunQueryIds).containsExactly(session.queryId)
        assertThat(cleanedQueryIds).containsExactly(session.queryId)
        assertThat(seenQueryIds).isNotEmpty().containsOnly(session.queryId)
        assertThat(chargedTexts).contains(
                "struct<a:int32,\"Meta,Key:1\":varchar,inner:struct<x:float64>,tags:list<varchar>,props:map<varchar,int64>>",
                "list<struct<code:int32,name:varchar>>",
                "map<varchar,list<int32>>")
    }

    @Test
    fun syntheticHandlesDoNotOpenReadSessions() {
        val harness = CountingCatalogHarness()
        val metadata = testingDucklakeMetadata(harness.catalog, typeConverter)
        val metaHandle = DucklakeMetadataTableHandle("main", "t\$snapshots", "t", 1L, 5L,
                DucklakeMetadataTableType.SNAPSHOTS)

        metadata.getTableMetadata(session, metaHandle)
        metadata.getColumnHandles(session, metaHandle)
        metadata.getTableStatistics(session, metaHandle)

        assertThat(harness.topLevelReadSessions).isZero()
        assertThat(harness.readCallsOutsideSession).isEmpty()
    }

    private fun sessionCheckingFsFactory(memoryFs: MemoryFileSystem, harness: CountingCatalogHarness): DucklakeFileSystemFactory =
            object : DucklakeFileSystemFactory {
                override fun create(identity: ConnectorIdentity): TrinoFileSystem = object : TrinoFileSystem by memoryFs {
                    override fun newInputFile(location: Location) =
                            memoryFs.newInputFile(location).also { harness.recordFileIo("newInputFile:$location") }

                    override fun newInputFile(location: Location, length: Long) =
                            memoryFs.newInputFile(location, length).also { harness.recordFileIo("newInputFile:$location") }

                    override fun newOutputFile(location: Location) =
                            memoryFs.newOutputFile(location).also { harness.recordFileIo("newOutputFile:$location") }
                }
            }

    private fun writeNestedParquetFile(fs: MemoryFileSystem, filePath: String, rowId: Long) {
        val columns = listOf(
                DucklakeColumnHandle(1L, "id", BIGINT, true),
                DucklakeColumnHandle(2L, "label", VARCHAR, true),
                DucklakeColumnHandle(3L, "s", expectedStructType(), true),
                DucklakeColumnHandle(13L, "items", expectedItemsType(), true),
                DucklakeColumnHandle(17L, "buckets", expectedBucketsType(), true),
                DucklakeColumnHandle(21L, "ts_ns", TIMESTAMP_TZ_MICROS, true))
        val types = columns.map { it.columnType }
        val writeSchema = DucklakeParquetWriteSchema(types, columns.map { it.columnName })
        val messageType = DucklakeParquetSchemaBuilder.buildMessageType(columns, NESTED_RAW_COLUMNS, writeSchema.messageType)

        val idBlock = BIGINT.createBlockBuilder(null, 1).apply { BIGINT.writeLong(this, rowId) }.build()
        val labelBlock = VARCHAR.createBlockBuilder(null, 1).apply { VARCHAR.writeSlice(this, utf8Slice("row-$rowId")) }.build()
        val sBlock = expectedStructType().createNullBlock()
        val itemsBlock = expectedItemsType().createNullBlock()
        val bucketsBlock = expectedBucketsType().createNullBlock()
        val tsBlock = TIMESTAMP_TZ_MICROS.createNullBlock()

        ParquetWriter(
                fs.newOutputFile(Location.of(filePath)).create(),
                messageType,
                writeSchema.primitiveTypes,
                ParquetWriterOptions.builder().build(),
                CompressionCodec.UNCOMPRESSED,
                "test",
                Optional.empty(),
                Optional.empty()).use { writer ->
            writer.write(Page(idBlock, labelBlock, sBlock, itemsBlock, bucketsBlock, tsBlock))
        }
    }

    private fun parquetDataFile(id: Long, path: String, size: Long): DucklakeDataFile =
            DucklakeDataFile(
                    id, 1L, 1L, null, 0L, path, false, "parquet", 1L, size, 0L,
                    0L, null, null, null, null, null, null)

    private fun expectedMapPropsType(): Type = TESTING_TYPE_MANAGER.getParameterizedType(
            StandardTypes.MAP,
            listOf(
                    TypeParameter.typeParameter(VARCHAR.typeDescriptor),
                    TypeParameter.typeParameter(BIGINT.typeDescriptor)))

    private fun expectedStructType(): RowType = RowType.from(listOf(
            RowType.Field(Optional.of("a"), INTEGER),
            RowType.Field(Optional.of("Meta,Key:1"), VARCHAR),
            RowType.Field(Optional.of("inner"), RowType.from(listOf(RowType.Field(Optional.of("x"), DOUBLE)))),
            RowType.Field(Optional.of("tags"), ArrayType(VARCHAR)),
            RowType.Field(Optional.of("props"), expectedMapPropsType())))

    private fun expectedItemElementType(): RowType = RowType.from(listOf(
            RowType.Field(Optional.of("code"), INTEGER),
            RowType.Field(Optional.of("name"), VARCHAR)))

    private fun expectedItemsType(): ArrayType = ArrayType(expectedItemElementType())

    private fun expectedBucketsType(): Type = TESTING_TYPE_MANAGER.getParameterizedType(
            StandardTypes.MAP,
            listOf(
                    TypeParameter.typeParameter(VARCHAR.typeDescriptor),
                    TypeParameter.typeParameter(ArrayType(INTEGER).typeDescriptor)))

    private class CountingCatalogHarness(
            private val dataFiles: List<DucklakeDataFile> = listOf(
                    DucklakeDataFile(10L, 1L, 1L, null, 0L, "memory:///main/t/d.parquet", false, "parquet", 42L, 100L, 0L,
                            0L, null, null, null, null, null, null)),
            private val inlinedInfos: List<DucklakeInlinedDataInfo> = emptyList(),
            private val inlinedChanges: List<DucklakeInlinedChangeRow> = emptyList(),
            private val rawColumns: List<DucklakeColumn> = NESTED_RAW_COLUMNS,
            private val tables: List<DucklakeTable>? = null,
            private val schemas: List<DucklakeSchema>? = null,
            private val tablesBySchemaId: Map<Long, List<DucklakeTable>>? = null) {
        private var sessionDepth = 0
        var topLevelReadSessions = 0
            private set
        var getTableColumnsCalls = 0
            private set
        var getTableCalls = 0
            private set
        var getAllColumnsCalls = 0
            private set
        var listColumnVersionsCalls = 0
            private set
        var planningAllColumnsCalls = 0
            private set
        var createTableCalls = 0
            private set
        private var sawFileIo = false
        val readCallsOutsideSession = mutableListOf<String>()
        val writeCallsInsideSession = mutableListOf<String>()
        val fileIoInsideSession = mutableListOf<String>()
        val committedAddFiles = mutableListOf<DucklakeWriteFragment>()
        val committedRewriteFragments = mutableListOf<DucklakeWriteFragment>()
        val committedFlushedFiles = mutableListOf<FlushedInlinedFile>()

        private val schema = DucklakeSchema(1L, UUID(0, 1), 1L, null, "main", "main/", true)
        private val table1 = DucklakeTable(1L, UUID(0, 2), 1L, null, 1L, "t", "t/", true)
        private val table2 = DucklakeTable(2L, UUID(0, 3), 1L, null, 1L, "t2", "t2/", true)
        private val viewDefinition = ConnectorViewDefinition(
                "SELECT 1 AS a",
                Optional.of("ducklake"),
                Optional.of("main"),
                listOf(ConnectorViewDefinition.ViewColumn("a", INTEGER.typeId, Optional.empty())),
                Optional.empty(),
                Optional.empty(),
                true,
                emptyList())
        private val encodedView = DucklakeTrinoViewCodec.encode(viewDefinition)
        private val view = DucklakeView(1L, UUID(0, 4).toString(), 1L, "v", viewDefinition.originalSql,
                DucklakeTrinoViewCodec.DIALECT, encodedView.columnAliases,
                encodedView.tags.mapNotNull { (k, v) -> v?.let { k to it } }.toMap(), 1L, null, null)

        fun resetCounts() {
            topLevelReadSessions = 0
            getTableColumnsCalls = 0
            getTableCalls = 0
            getAllColumnsCalls = 0
            listColumnVersionsCalls = 0
            planningAllColumnsCalls = 0
            createTableCalls = 0
            sawFileIo = false
            readCallsOutsideSession.clear()
            writeCallsInsideSession.clear()
            fileIoInsideSession.clear()
        }

        fun recordFileIo(label: String) {
            sawFileIo = true
            if (sessionDepth > 0) {
                fileIoInsideSession += label
            }
        }

        private fun recordRead(method: String) {
            if (sessionDepth == 0) {
                readCallsOutsideSession += method
            }
        }

        private fun recordWrite(method: String) {
            if (sessionDepth > 0) {
                writeCallsInsideSession += method
            }
        }

        val catalog: DucklakeCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(
                        DucklakeCatalog::class.java,
                        DucklakeVersionHistoryReader::class.java,
                        DucklakeInlineRegistrationSource::class.java)) { _, method, args ->
            when (method.name) {
                "readSession" -> {
                    if (sessionDepth == 0) {
                        topLevelReadSessions++
                    }
                    sessionDepth++
                    try {
                        (args[0] as Supplier<*>).get()
                    } finally {
                        sessionDepth--
                    }
                }
                "getCurrentSnapshotId" -> {
                    recordRead(method.name)
                    5L
                }
                "getSnapshot" -> {
                    recordRead(method.name)
                    val id = args[0] as Long
                    DucklakeSnapshot(id, Instant.EPOCH, 1L, 10L, 10L)
                }
                "getDataPath" -> "memory:///"
                "getSpecVersion" -> "1.0"
                "isEncrypted" -> {
                    recordRead(method.name)
                    false
                }
                "listSchemas" -> {
                    recordRead(method.name)
                    schemas ?: listOf(schema)
                }
                "getSchema" -> {
                    recordRead(method.name)
                    val requested = args[0] as String
                    (schemas ?: listOf(schema)).firstOrNull { com.google.common.base.Ascii.equalsIgnoreCase(it.schemaName, requested) }
                }
                "listTables" -> {
                    recordRead(method.name)
                    val schemaId = args[0] as Long
                    tablesBySchemaId?.get(schemaId) ?: tables ?: listOf(table1, table2)
                }
                "getTable" -> {
                    recordRead(method.name)
                    getTableCalls++
                    when (args[1]) {
                        "t" -> table1
                        "t2" -> table2
                        else -> null
                    }
                }
                "getTableById" -> {
                    recordRead(method.name)
                    when (args[0] as Long) {
                        1L -> table1
                        2L -> table2
                        else -> null
                    }
                }
                "listViews" -> {
                    recordRead(method.name)
                    listOf(view)
                }
                "getView" -> {
                    recordRead(method.name)
                    if (args[0] == "main" && args[1] == "v") view else null
                }
                "getTableColumns" -> {
                    recordRead(method.name)
                    getTableColumnsCalls++
                    if ((args[0] as Long) == 2L) listOf(DucklakeColumn(100L, 1L, null, 2L, 0L, "k", "int32", true, null))
                    else NESTED_RESOLVED_TOP_LEVEL
                }
                "getAllColumnsWithParentage" -> {
                    recordRead(method.name)
                    getAllColumnsCalls++
                    if (!sawFileIo) {
                        planningAllColumnsCalls++
                    }
                    if ((args[0] as Long) == 2L) listOf(DucklakeColumn(100L, 1L, null, 2L, 0L, "k", "int32", true, null))
                    else rawColumns
                }
                "listTableVersions" -> {
                    recordRead(method.name)
                    when (args[0] as Long) {
                        1L -> listOf(table1)
                        2L -> listOf(table2)
                        else -> emptyList<DucklakeTable>()
                    }
                }
                "listSchemaVersions" -> {
                    recordRead(method.name)
                    (schemas ?: listOf(schema)).filter { it.schemaId == (args[0] as Long) }
                }
                "listColumnVersions" -> {
                    recordRead(method.name)
                    listColumnVersionsCalls++
                    if ((args[0] as Long) == 2L) listOf(DucklakeColumn(100L, 1L, null, 2L, 0L, "k", "int32", true, null))
                    else rawColumns
                }
                "getColumnComments" -> {
                    recordRead(method.name)
                    mapOf(2L to "label-comment")
                }
                "getTableComment" -> {
                    recordRead(method.name)
                    "table-comment"
                }
                "getPartitionSpecs" -> {
                    recordRead(method.name)
                    emptyList<DucklakePartitionSpec>()
                }
                "getSortKeys" -> {
                    recordRead(method.name)
                    emptyList<DucklakeSortKey>()
                }
                "getDataFiles" -> {
                    recordRead(method.name)
                    dataFiles
                }
                "getFilePartitionValues" -> {
                    recordRead(method.name)
                    emptyMap<Long, Any>()
                }
                "getNameMaps", "getPartitionNameMaps" -> {
                    recordRead(method.name)
                    emptyMap<Long, Map<Long, String>>()
                }
                "getInlinedDataInfos" -> {
                    recordRead(method.name)
                    inlinedInfos
                }
                "listInlinedDataTableRegistrationsPage" -> {
                    recordRead(method.name)
                    val after = args[2] as Long?
                    val limit = args[3] as Int
                    inlinedInfos
                            .map { DucklakeInlinedDataTableRegistration(it.tableId, it.tableName, it.schemaVersion) }
                            .filter { after == null || it.schemaVersion > after }
                            .take(limit)
                }
                "countInlinedRows" -> {
                    recordRead(method.name)
                    inlinedChanges.size.toLong()
                }
                "resolveSchemaVersionSnapshot" -> {
                    recordRead(method.name)
                    5L
                }
                "getInlinedChangesBetweenDecoded" -> {
                    recordRead(method.name)
                    inlinedChanges
                }
                "getInlinedFileDeletesBetween" -> {
                    recordRead(method.name)
                    emptyList<Any>()
                }
                "getInlinedDeletes" -> {
                    recordRead(method.name)
                    emptyMap<Long, Set<Long>>()
                }
                "hasInlinedDeletes" -> {
                    recordRead(method.name)
                    false
                }
                "hasPartialDeleteFilesRequiringSnapshotFilter" -> {
                    recordRead(method.name)
                    false
                }
                "getLiveRowCount" -> {
                    recordRead(method.name)
                    42L
                }
                "getColumnStats" -> {
                    recordRead(method.name)
                    listOf(DucklakeColumnStats(1L, 42L, 0L, 336L, "1", "42"))
                }
                "createTable" -> {
                    createTableCalls++
                    recordWrite(method.name)
                    null
                }
                "commitAddFiles" -> {
                    recordWrite(method.name)
                    @Suppress("UNCHECKED_CAST")
                    committedAddFiles.addAll(args[1] as List<DucklakeWriteFragment>)
                    null
                }
                "rewriteDataFiles" -> {
                    recordWrite(method.name)
                    @Suppress("UNCHECKED_CAST")
                    committedRewriteFragments.addAll(args[2] as List<DucklakeWriteFragment>)
                    null
                }
                "flushInlinedDataWithSnapshots" -> {
                    recordWrite(method.name)
                    @Suppress("UNCHECKED_CAST")
                    committedFlushedFiles.addAll(args[1] as List<FlushedInlinedFile>)
                    null
                }
                "close" -> null
                else -> error("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog
    }

    private companion object {
        val TABLE_HANDLE = DucklakeTableHandle("main", "t", 1L, 5L)

        val NESTED_RAW_COLUMNS: List<DucklakeColumn> = listOf(
                DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "int64", false, null, null),
                DucklakeColumn(2L, 1L, null, 1L, 1L, "label", "varchar", true, null, "'fallback'"),
                DucklakeColumn(3L, 1L, null, 1L, 2L, "s", "struct", true, null, null),
                DucklakeColumn(4L, 1L, null, 1L, 0L, "a", "int32", true, 3L, null),
                DucklakeColumn(5L, 1L, null, 1L, 1L, "Meta,Key:1", "varchar", true, 3L, null),
                DucklakeColumn(6L, 1L, null, 1L, 2L, "inner", "struct", true, 3L, null),
                DucklakeColumn(7L, 1L, null, 1L, 0L, "x", "float64", true, 6L, null),
                DucklakeColumn(8L, 1L, null, 1L, 3L, "tags", "list", true, 3L, null),
                DucklakeColumn(9L, 1L, null, 1L, 0L, "element", "varchar", true, 8L, null),
                DucklakeColumn(10L, 1L, null, 1L, 4L, "props", "map", true, 3L, null),
                DucklakeColumn(11L, 1L, null, 1L, 0L, "key", "varchar", false, 10L, null),
                DucklakeColumn(12L, 1L, null, 1L, 1L, "value", "int64", true, 10L, null),
                DucklakeColumn(13L, 1L, null, 1L, 3L, "items", "list", true, null, null),
                DucklakeColumn(14L, 1L, null, 1L, 0L, "element", "struct", true, 13L, null),
                DucklakeColumn(15L, 1L, null, 1L, 0L, "code", "int32", true, 14L, null),
                DucklakeColumn(16L, 1L, null, 1L, 1L, "name", "varchar", true, 14L, null),
                DucklakeColumn(17L, 1L, null, 1L, 4L, "buckets", "map", true, null, null),
                DucklakeColumn(18L, 1L, null, 1L, 0L, "key", "varchar", false, 17L, null),
                DucklakeColumn(19L, 1L, null, 1L, 1L, "value", "list", true, 17L, null),
                DucklakeColumn(20L, 1L, null, 1L, 0L, "element", "int32", true, 19L, null),
                DucklakeColumn(21L, 1L, null, 1L, 5L, "ts_ns", "timestamptz", true, null, null))

        val NESTED_RESOLVED_TOP_LEVEL: List<DucklakeColumn> = listOf(
                DucklakeColumn(1L, 1L, null, 1L, 0L, "id", "int64", false, null, null),
                DucklakeColumn(2L, 1L, null, 1L, 1L, "label", "varchar", true, null, "'fallback'"),
                DucklakeColumn(3L, 1L, null, 1L, 2L, "s",
                        "struct<a:int32,\"Meta,Key:1\":varchar,inner:struct<x:float64>,tags:list<varchar>,props:map<varchar,int64>>",
                        true, null, null),
                DucklakeColumn(13L, 1L, null, 1L, 3L, "items", "list<struct<code:int32,name:varchar>>", true, null, null),
                DucklakeColumn(17L, 1L, null, 1L, 4L, "buckets", "map<varchar,list<int32>>", true, null, null),
                DucklakeColumn(21L, 1L, null, 1L, 5L, "ts_ns", "timestamptz", true, null, null))
    }
}
