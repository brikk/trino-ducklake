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
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.DucklakeTable
import io.airlift.slice.Slices
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ColumnSchema
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorSecurityContext
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.function.table.Argument
import io.trino.spi.function.table.ScalarArgument
import io.trino.spi.security.ViewExpression
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.RowType
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.testing.TestingConnectorSession
import io.trino.type.InternalTypeManager
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.time.Instant
import java.util.Optional
import java.util.UUID
import java.util.function.Supplier

/**
 * Unit coverage for [ChangeFeedAccessControl] alias enumeration, historical nested-type
 * preservation, physical `$row_id` collision rejection, and duplicate normalized column-name
 * rejection across checked epochs and [TableChangesTableFunction.analyze].
 */
class TestChangeFeedAccessControlCollisions {
    private val typeConverter = DucklakeTypeConverter(InternalTypeManager.TESTING_TYPE_MANAGER)

    private val allowAllControl = accessControl()

    @Test
    fun intermediateSchemaAndColumnAliasesCheckedAndHistoricalNestedTypePreserved() {
        val schemaUuid = UUID.randomUUID()
        val s1 = DucklakeSchema(1L, schemaUuid, 1L, 3L, "s_old", "s/", true)
        val s2 = DucklakeSchema(1L, schemaUuid, 3L, 5L, "s_mid", "s/", true)
        val s3 = DucklakeSchema(1L, schemaUuid, 5L, null, "s_cur", "s/", true)
        val table = DucklakeTable(10L, UUID.randomUUID(), 1L, null, 1L, "events", "events/", true)

        val colId = DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, null)
        val colA = DucklakeColumn(2L, 1L, 3L, 10L, 1L, "col_a", "varchar", true, null, null)
        val colMid = DucklakeColumn(2L, 3L, 5L, 10L, 1L, "col_mid", "varchar", true, null, null)
        val colCur = DucklakeColumn(2L, 5L, null, 10L, 1L, "col_cur", "varchar", true, null, null)
        val payload = DucklakeColumn(3L, 1L, null, 10L, 2L, "payload", "struct", true, null, null)
        val payloadA = DucklakeColumn(4L, 1L, null, 10L, 0L, "a", "int32", true, 3L, null)
        val payloadB = DucklakeColumn(5L, 3L, null, 10L, 1L, "b", "varchar", true, 3L, null)

        val catalog = historyCatalog(
                listOf(table),
                listOf(s1, s2, s3),
                listOf(colId, colA, colMid, colCur, payload, payloadA, payloadB))

        val seenSelects = mutableListOf<Pair<SchemaTableName, Set<String>>>()
        val seenRowFilters = mutableListOf<SchemaTableName>()
        val seenMasks = mutableListOf<Pair<SchemaTableName, List<ColumnSchema>>>()
        val recordingControl = accessControl(
                onSelect = { tbl, cols -> seenSelects.add(tbl to cols) },
                onRowFilter = { tbl -> seenRowFilters.add(tbl); emptyList() },
                onMasks = { tbl, cols -> seenMasks.add(tbl to cols); emptyMap() })

        val window = ChangeFeedAccessControl.AccessWindow(
                tableId = 10L, startSnapshot = 1L, endSnapshot = 2L, currentSnapshot = 5L, pinnedSnapshot = null)
        val endHandles = ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                catalog, typeConverter, recordingControl, window)

        assertThat(endHandles.map { it.columnName to it.columnType }).containsExactly(
                "id" to INTEGER,
                "col_a" to VARCHAR,
                "payload" to RowType.from(listOf(RowType.field("a", INTEGER))))

        assertThat(seenRowFilters).containsExactlyInAnyOrder(
                SchemaTableName("s_old", "events"),
                SchemaTableName("s_mid", "events"),
                SchemaTableName("s_cur", "events"))
        assertThat(seenSelects).containsExactlyInAnyOrder(
                SchemaTableName("s_old", "events") to setOf("id", "col_a", "payload", "\$row_id"),
                SchemaTableName("s_mid", "events") to setOf("id", "col_mid", "payload", "\$row_id"),
                SchemaTableName("s_cur", "events") to setOf("id", "col_cur", "payload", "\$row_id"))

        val evolvedRowType = RowType.from(listOf(RowType.field("a", INTEGER), RowType.field("b", VARCHAR)))
        assertThat(seenMasks.map { (tbl, cols) -> tbl to cols.first { it.name == "payload" }.type })
                .containsExactlyInAnyOrder(
                        SchemaTableName("s_old", "events") to RowType.from(listOf(RowType.field("a", INTEGER))),
                        SchemaTableName("s_mid", "events") to evolvedRowType,
                        SchemaTableName("s_cur", "events") to evolvedRowType)
    }

    @Test
    fun physicalRowIdColumnCollisionRejectedInEveryCheckedEpochWithValidNoCollisionControl() {
        val schema = DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "s", "s/", true)
        val table = DucklakeTable(10L, UUID.randomUUID(), 1L, null, 1L, "t", "t/", true)

        var maskCallsOnCollision = 0
        val rowIdMask = ViewExpression.builder().identity("u").expression("CAST(0 AS BIGINT)").build()
        val rowIdBigintMaskControl = accessControl(onMasks = { _, cols ->
            maskCallsOnCollision++
            cols.firstOrNull { it.name == "\$row_id" && it.type == BIGINT }?.let { mapOf(it to rowIdMask) }.orEmpty()
        })

        // 1. Direct collision at endSnapshot.
        val endCollisionCatalog = historyCatalog(
                listOf(table),
                listOf(schema),
                listOf(
                        DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, null),
                        DucklakeColumn(2L, 1L, null, 10L, 1L, "\$row_id", "varchar", true, null, null)))
        assertNotSupported("\$row_id", "collides") {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                    endCollisionCatalog,
                    typeConverter,
                    rowIdBigintMaskControl,
                    ChangeFeedAccessControl.AccessWindow(10L, 1L, 1L, 1L, null))
        }
        assertThat(maskCallsOnCollision).isZero()

        // 2. Historical epoch collision (case-insensitive "$ROW_ID" renamed to "label").
        val historicalCollisionCatalog = historyCatalog(
                listOf(table),
                listOf(schema),
                listOf(
                        DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, null),
                        DucklakeColumn(2L, 1L, 2L, 10L, 1L, "\$ROW_ID", "varchar", true, null, null),
                        DucklakeColumn(2L, 2L, null, 10L, 1L, "label", "varchar", true, null, null)))
        assertNotSupported("\$ROW_ID", "collides") {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                    historicalCollisionCatalog,
                    typeConverter,
                    allowAllControl,
                    ChangeFeedAccessControl.AccessWindow(10L, 1L, 2L, 2L, null))
        }

        // 3. Post-end epoch collision ("label" renamed to "$row_id" after endSnapshot).
        val postEndCollisionCatalog = historyCatalog(
                listOf(table),
                listOf(schema),
                listOf(
                        DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, null),
                        DucklakeColumn(2L, 1L, 3L, 10L, 1L, "label", "varchar", true, null, null),
                        DucklakeColumn(2L, 3L, null, 10L, 1L, "\$row_id", "varchar", true, null, null)))
        assertNotSupported("\$row_id", "collides") {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                    postEndCollisionCatalog,
                    typeConverter,
                    allowAllControl,
                    ChangeFeedAccessControl.AccessWindow(10L, 1L, 2L, 3L, null))
        }

        // 4. Direct columnSchemasWithRowId helper guard.
        assertNotSupported("collides") {
            ChangeFeedAccessControl.columnSchemasWithRowId(listOf(
                    DucklakeColumnHandle(1L, "id", INTEGER, false),
                    DucklakeColumnHandle(2L, "\$row_id", VARCHAR, true)))
        }

        // 5. Valid no-collision control: "row_id" + nested struct field "$row_id".
        val validCatalog = historyCatalog(
                listOf(table),
                listOf(schema),
                listOf(
                        DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, null),
                        DucklakeColumn(2L, 1L, null, 10L, 1L, "row_id", "varchar", true, null, null),
                        DucklakeColumn(3L, 1L, null, 10L, 2L, "payload", "struct", true, null, null),
                        DucklakeColumn(4L, 1L, null, 10L, 0L, "\$row_id", "varchar", true, 3L, null)))
        val seenMaskSchemas = mutableListOf<List<ColumnSchema>>()
        val validHandles = ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                validCatalog,
                typeConverter,
                accessControl(onMasks = { _, cols -> seenMaskSchemas.add(cols); emptyMap() }),
                ChangeFeedAccessControl.AccessWindow(10L, 1L, 1L, 1L, null))
        assertThat(validHandles.map { it.columnName }).containsExactly("id", "row_id", "payload")
        val rowIdSchema = seenMaskSchemas.single().single { it.name == "\$row_id" }
        assertThat(rowIdSchema.type).isEqualTo(BIGINT)
        assertThat(rowIdSchema.isHidden).isTrue()

        assertNotSupported("Column masking not supported") {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                    validCatalog,
                    typeConverter,
                    rowIdBigintMaskControl,
                    ChangeFeedAccessControl.AccessWindow(10L, 1L, 1L, 1L, null))
        }
    }

    @Test
    fun duplicateNormalizedPhysicalColumnNamesRejectedInEveryCheckedEpochWithValidControl() {
        val schema = DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "s", "s/", true)
        val table = DucklakeTable(10L, UUID.randomUUID(), 1L, null, 1L, "t", "t/", true)

        var historicalMaskCalls = 0
        val maskExpr = ViewExpression.builder().identity("u").expression("'REDACTED'").build()
        val lowercaseVarcharMaskControl = accessControl(onMasks = { _, cols ->
            historicalMaskCalls++
            cols.firstOrNull { it.name == "\u00E5" && it.type == VARCHAR }?.let { mapOf(it to maskExpr) }.orEmpty()
        })

        // 1. Historical collision (Å INTEGER + å VARCHAR at snap 1) with distinct end names (a_int, a_str).
        val historicalCollisionCatalog = historyCatalog(
                listOf(table),
                listOf(schema),
                listOf(
                        DucklakeColumn(1L, 1L, 2L, 10L, 0L, "\u00C5", "int32", false, null, null),
                        DucklakeColumn(2L, 1L, 2L, 10L, 1L, "\u00E5", "varchar", true, null, null),
                        DucklakeColumn(1L, 2L, null, 10L, 0L, "a_int", "int32", false, null, null),
                        DucklakeColumn(2L, 2L, null, 10L, 1L, "a_str", "varchar", true, null, null)))
        assertNotSupported("normalize to the same Trino column name '\u00E5'") {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                    historicalCollisionCatalog,
                    typeConverter,
                    lowercaseVarcharMaskControl,
                    ChangeFeedAccessControl.AccessWindow(10L, 1L, 2L, 2L, null))
        }
        assertThat(historicalMaskCalls).isEqualTo(1)

        // 2. End-snapshot collision: 0 mask calls.
        var endCollisionMaskCalls = 0
        val endCollisionCatalog = historyCatalog(
                listOf(table),
                listOf(schema),
                listOf(
                        DucklakeColumn(1L, 1L, null, 10L, 0L, "\u00C5", "int32", false, null, null),
                        DucklakeColumn(2L, 1L, null, 10L, 1L, "\u00E5", "varchar", true, null, null)))
        assertNotSupported("normalize to the same Trino column name '\u00E5'") {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                    endCollisionCatalog,
                    typeConverter,
                    accessControl(onMasks = { _, _ -> endCollisionMaskCalls++; emptyMap() }),
                    ChangeFeedAccessControl.AccessWindow(10L, 1L, 1L, 1L, null))
        }
        assertThat(endCollisionMaskCalls).isZero()

        // 3. Post-end collision.
        val postEndCollisionCatalog = historyCatalog(
                listOf(table),
                listOf(schema),
                listOf(
                        DucklakeColumn(1L, 1L, 3L, 10L, 0L, "a_int", "int32", false, null, null),
                        DucklakeColumn(2L, 1L, 3L, 10L, 1L, "a_str", "varchar", true, null, null),
                        DucklakeColumn(1L, 3L, null, 10L, 0L, "\u00C5", "int32", false, null, null),
                        DucklakeColumn(2L, 3L, null, 10L, 1L, "\u00E5", "varchar", true, null, null)))
        assertNotSupported("normalize to the same Trino column name '\u00E5'") {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                    postEndCollisionCatalog,
                    typeConverter,
                    allowAllControl,
                    ChangeFeedAccessControl.AccessWindow(10L, 1L, 2L, 3L, null))
        }

        // 4. Direct columnSchemasWithRowId helper guard.
        assertNotSupported("normalize to the same Trino column name '\u00E5'") {
            ChangeFeedAccessControl.columnSchemasWithRowId(listOf(
                    DucklakeColumnHandle(1L, "\u00C5", INTEGER, false),
                    DucklakeColumnHandle(2L, "\u00E5", VARCHAR, true)))
        }

        // 5. Valid non-colliding controls: distinct Unicode names and sequential cross-epoch rename.
        val validDistinctCatalog = historyCatalog(
                listOf(table),
                listOf(schema),
                listOf(
                        DucklakeColumn(1L, 1L, null, 10L, 0L, "\u00C5", "int32", false, null, null),
                        DucklakeColumn(2L, 1L, null, 10L, 1L, "\u00F6", "varchar", true, null, null)))
        val validDistinctHandles = ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                validDistinctCatalog,
                typeConverter,
                allowAllControl,
                ChangeFeedAccessControl.AccessWindow(10L, 1L, 1L, 1L, null))
        assertThat(validDistinctHandles.map { it.columnName to it.columnType })
                .containsExactly("\u00C5" to INTEGER, "\u00F6" to VARCHAR)

        val validSequentialCatalog = historyCatalog(
                listOf(table),
                listOf(schema),
                listOf(
                        DucklakeColumn(1L, 1L, 2L, 10L, 0L, "\u00C5", "int32", false, null, null),
                        DucklakeColumn(2L, 1L, 2L, 10L, 1L, "other", "varchar", true, null, null),
                        DucklakeColumn(1L, 2L, null, 10L, 0L, "a_int", "int32", false, null, null),
                        DucklakeColumn(2L, 2L, null, 10L, 1L, "\u00E5", "varchar", true, null, null)))
        val sequentialHandles = ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                validSequentialCatalog,
                typeConverter,
                allowAllControl,
                ChangeFeedAccessControl.AccessWindow(10L, 1L, 2L, 2L, null))
        assertThat(sequentialHandles.map { it.columnName to it.columnType })
                .containsExactly("a_int" to INTEGER, "\u00E5" to VARCHAR)

        assertNotSupported("Column masking not supported") {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                    validSequentialCatalog,
                    typeConverter,
                    lowercaseVarcharMaskControl,
                    ChangeFeedAccessControl.AccessWindow(10L, 1L, 2L, 2L, null))
        }
    }

    @Test
    fun rawStructParentStringDoesNotBypassTypeSensitiveColumnMask() {
        val columns = listOf(
                DucklakeColumn(1L, 1L, null, 10L, 0L, "payload", "struct", true, null, null),
                DucklakeColumn(2L, 1L, 2L, 10L, 0L, "x", "int32", true, 1L, null),
                DucklakeColumn(2L, 2L, null, 10L, 0L, "x", "int64", true, 1L, null))
        val currentMaskedType = RowType.from(listOf(RowType.field("x", BIGINT)))
        val maskExpr = ViewExpression.builder().identity("u").expression("CAST(ROW(0) AS ROW(x BIGINT))").build()
        val control = accessControl(onMasks = { _, cols ->
            cols.firstOrNull { it.name == "payload" && it.type == currentMaskedType }
                    ?.let { mapOf(it to maskExpr) }
                    .orEmpty()
        })

        assertNotSupported("Column masking not supported") {
            analyzeTableChanges("cf_raw_struct", currentSnapshot = 2L, startSnapshot = 1L, endSnapshot = 1L, columns, control)
        }
    }

    @Test
    fun physicalRowIdColumnRejectedAtTableFunctionAnalyze() {
        val columns = listOf(
                DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, null),
                DucklakeColumn(2L, 1L, null, 10L, 1L, "\$row_id", "varchar", true, null, null))
        val maskExpr = ViewExpression.builder().identity("u").expression("CAST(0 AS BIGINT)").build()
        val control = accessControl(onMasks = { _, cols ->
            cols.firstOrNull { it.name == "\$row_id" && it.type == BIGINT }?.let { mapOf(it to maskExpr) }.orEmpty()
        })

        assertNotSupported("\$row_id", "collides") {
            analyzeTableChanges("cf_phys_rowid", currentSnapshot = 1L, startSnapshot = 1L, endSnapshot = 1L, columns, control)
        }
    }

    @Test
    fun historicalDuplicateNormalizedColumnNamesWithDistinctEndNamesRejectedAtAnalyze() {
        val columns = listOf(
                DucklakeColumn(1L, 1L, 2L, 10L, 0L, "\u00C5", "int32", false, null, null),
                DucklakeColumn(2L, 1L, 2L, 10L, 1L, "\u00E5", "varchar", true, null, null),
                DucklakeColumn(1L, 2L, null, 10L, 0L, "a_int", "int32", false, null, null),
                DucklakeColumn(2L, 2L, null, 10L, 1L, "a_str", "varchar", true, null, null))
        val maskExpr = ViewExpression.builder().identity("u").expression("'REDACTED'").build()
        val control = accessControl(onMasks = { _, cols ->
            cols.firstOrNull { it.name == "\u00E5" && it.type == VARCHAR }?.let { mapOf(it to maskExpr) }.orEmpty()
        })

        assertNotSupported("normalize to the same Trino column name '\u00E5'") {
            analyzeTableChanges("cf_dup_norm", currentSnapshot = 2L, startSnapshot = 1L, endSnapshot = 2L, columns, control)
        }
    }

    @Test
    fun mixedCaseColumnsAuthorizeBothCanonicalAndRawNamesAcrossAllCheckedEpochs() {
        val schema = DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "test_schema", "test_schema/", true)
        val table = DucklakeTable(10L, UUID.randomUUID(), 1L, null, 1L, "mixed_epochs", "mixed_epochs/", true)
        val columns = listOf(
                DucklakeColumn(1L, 1L, null, 10L, 0L, "Id", "int32", false, null, null),
                DucklakeColumn(2L, 1L, 2L, 10L, 1L, "S\u00CBCRET", "varchar", true, null, null),
                DucklakeColumn(2L, 2L, 3L, 10L, 1L, "MidCol", "varchar", true, null, null),
                DucklakeColumn(2L, 3L, null, 10L, 1L, "Post\u00CBnd", "varchar", true, null, null))
        val catalog = historyCatalog(listOf(table), listOf(schema), columns)
        val window = ChangeFeedAccessControl.AccessWindow(10L, 1L, 2L, 3L, null)

        val seenSelects = mutableListOf<Set<String>>()
        val handles = ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                catalog,
                typeConverter,
                accessControl(onSelect = { _, cols -> seenSelects.add(cols) }),
                window)
        assertThat(handles.map { it.columnName }).containsExactly("Id", "MidCol")
        assertThat(seenSelects).containsExactlyInAnyOrder(
                setOf("id", "Id", "midcol", "MidCol", "\$row_id"),
                setOf("id", "Id", "s\u00EBcret", "S\u00CBCRET", "\$row_id"),
                setOf("id", "Id", "post\u00EBnd", "Post\u00CBnd", "\$row_id"))

        // Both canonical lowercased and exact-case raw denials block across historical, end, and post-end epochs.
        for (denied in listOf("s\u00EBcret", "S\u00CBCRET", "midcol", "MidCol", "post\u00EBnd", "Post\u00CBnd")) {
            val denyingControl = accessControl(onSelect = { _, cols ->
                if (denied in cols) {
                    throw io.trino.spi.security.AccessDeniedException("Denied column $denied")
                }
            })
            assertThatThrownBy {
                ChangeFeedAccessControl.authorizeAndResolveEndColumns(catalog, typeConverter, denyingControl, window)
            }
                    .isInstanceOf(io.trino.spi.security.AccessDeniedException::class.java)
                    .hasMessageContaining(denied)
        }
    }

    @Suppress("LongParameterList")
    private fun analyzeTableChanges(
            tableName: String,
            currentSnapshot: Long,
            startSnapshot: Long,
            endSnapshot: Long,
            columns: List<DucklakeColumn>,
            accessControl: ConnectorAccessControl) {
        val schema = DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "test_schema", "test_schema/", true)
        val table = DucklakeTable(10L, UUID.randomUUID(), 1L, null, 1L, tableName, "$tableName/", true)
        val snapshots = (1L..currentSnapshot).associateWith { snap ->
            DucklakeSnapshot(snap, Instant.parse("2026-01-01T00:00:00Z").plusSeconds(snap * 60L), snap, 100L, 100L)
        }
        val stubCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java, DucklakeVersionHistoryReader::class.java)) { _, method, args ->
            when (method.name) {
                "readSession" -> (args[0] as Supplier<*>).get()
                "isEncrypted" -> false
                "getCurrentSnapshotId" -> currentSnapshot
                "getSnapshot" -> snapshots[args[0] as Long]
                "getSchema" -> schema
                "getTable" -> table
                "listTableVersions" -> listOf(table)
                "listSchemaVersions" -> listOf(schema)
                "listColumnVersions" -> columns
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        val config = DucklakeConfig().setDataPath("memory:///")
        val transactions = DucklakeTransactionManager(DucklakeMetadataFactory(
                stubCatalog,
                typeConverter,
                DucklakeSnapshotResolver(stubCatalog, null, null),
                io.airlift.json.JsonCodec.jsonCodec(dev.brikk.ducklake.catalog.DucklakeWriteFragment::class.java),
                io.airlift.json.JsonCodec.jsonCodec(dev.brikk.ducklake.catalog.DucklakeDeleteFragment::class.java),
                DucklakePathResolver(stubCatalog, config),
                config))
        val tx = DucklakeTransactionHandle()
        transactions.begin(tx)
        val function = TableChangesTableFunction(stubCatalog, typeConverter, transactions)
        val arguments: Map<String, Argument> = mapOf(
                AbstractChangeFeedTableFunction.ARG_SCHEMA_NAME to ScalarArgument(VARCHAR, Slices.utf8Slice("test_schema")),
                AbstractChangeFeedTableFunction.ARG_TABLE_NAME to ScalarArgument(VARCHAR, Slices.utf8Slice(tableName)),
                AbstractChangeFeedTableFunction.ARG_START_SNAPSHOT to ScalarArgument(BIGINT, startSnapshot),
                AbstractChangeFeedTableFunction.ARG_END_SNAPSHOT to ScalarArgument(BIGINT, endSnapshot),
                AbstractChangeFeedTableFunction.ARG_START_TIMESTAMP to ScalarArgument(TIMESTAMP_TZ_MILLIS, null),
                AbstractChangeFeedTableFunction.ARG_END_TIMESTAMP to ScalarArgument(TIMESTAMP_TZ_MILLIS, null))
        val connectorSession = TestingConnectorSession.builder()
                .setPropertyMetadata(DucklakeSessionProperties().getSessionProperties())
                .build()
        try {
            function.analyze(connectorSession, tx, arguments, accessControl)
        } finally {
            transactions.commit(tx)
        }
    }

    private fun assertNotSupported(vararg expectedSubstrings: String, block: () -> Unit) {
        val assertion = assertThatThrownBy { block() }.isInstanceOf(TrinoException::class.java)
        for (substring in expectedSubstrings) {
            assertion.hasMessageContaining(substring)
        }
        assertion.extracting { (it as TrinoException).errorCode }.isEqualTo(NOT_SUPPORTED.toErrorCode())
    }

    private fun accessControl(
            onSelect: (SchemaTableName, Set<String>) -> Unit = { _, _ -> },
            onRowFilter: (SchemaTableName) -> List<ViewExpression> = { emptyList() },
            onMasks: (SchemaTableName, List<ColumnSchema>) -> Map<ColumnSchema, ViewExpression> = { _, _ -> emptyMap() },
    ): ConnectorAccessControl = object : ConnectorAccessControl {
        override fun checkCanSelectFromColumns(
                context: ConnectorSecurityContext?,
                tableName: SchemaTableName,
                branch: Optional<String>,
                columnNames: Set<String>) {
            assertThat(context).isNull()
            onSelect(tableName, columnNames)
        }

        override fun getRowFilters(
                context: ConnectorSecurityContext?,
                tableName: SchemaTableName): List<ViewExpression> {
            assertThat(context).isNull()
            return onRowFilter(tableName)
        }

        override fun getColumnMasks(
                context: ConnectorSecurityContext?,
                tableName: SchemaTableName,
                columns: List<ColumnSchema>): Map<ColumnSchema, ViewExpression> {
            assertThat(context).isNull()
            return onMasks(tableName, columns)
        }
    }

    private fun historyCatalog(
            tableVersions: List<DucklakeTable>,
            schemaVersions: List<DucklakeSchema>,
            columnVersions: List<DucklakeColumn>): DucklakeCatalog = Proxy.newProxyInstance(
            DucklakeCatalog::class.java.classLoader,
            arrayOf(DucklakeCatalog::class.java, DucklakeVersionHistoryReader::class.java)) { _, method, _ ->
        when (method.name) {
            "listTableVersions" -> tableVersions
            "listSchemaVersions" -> schemaVersions
            "listColumnVersions" -> columnVersions
            else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
        }
    } as DucklakeCatalog
}
