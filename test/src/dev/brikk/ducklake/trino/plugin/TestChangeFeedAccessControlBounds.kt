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
import dev.brikk.ducklake.catalog.DucklakeTable
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ColumnSchema
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorSecurityContext
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.security.ViewExpression
import io.trino.spi.type.RowType
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.type.InternalTypeManager
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Assertions.assertTimeoutPreemptively
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.function.ThrowingSupplier
import java.lang.reflect.Proxy
import java.time.Duration
import java.util.Optional
import java.util.UUID

/**
 * Unit coverage for [BoundedVersionHistory] and [ChangeFeedAccessControl] budgets, fail-closed
 * behavior on unsupported catalogs, cumulative policy work and nested mask-node charging,
 * pre-START deletion origin history bounds, and shared legacy version-history text budgets.
 */
class TestChangeFeedAccessControlBounds {
    private val typeConverter = DucklakeTypeConverter(InternalTypeManager.TESTING_TYPE_MANAGER)

    private val allowAllControl = countingControl()

    @Test
    fun drainEnforcesPageBudgetRowBudgetAndAdvancingCursor() {
        var pageCalls = 0L
        assertThatThrownBy {
            BoundedVersionHistory.drain<Long, Long>(
                    kind = "table",
                    fetch = { _, _ -> listOf(++pageCalls) },
                    cursor = { it },
                    budget = VersionHistoryBudget(pageSize = 1, maxPages = 2, maxRows = 100))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("page budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())

        assertThatThrownBy {
            BoundedVersionHistory.drain<Long, Long>(
                    kind = "column",
                    fetch = { after, _ -> if (after == null) listOf(1L, 2L, 3L) else emptyList() },
                    cursor = { it },
                    budget = VersionHistoryBudget(pageSize = 3, maxPages = 10, maxRows = 2))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("row budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())

        assertThatThrownBy {
            BoundedVersionHistory.drain<Long, Long>(
                    kind = "schema",
                    fetch = { _, _ -> listOf(1L) },
                    cursor = { it },
                    budget = VersionHistoryBudget(pageSize = 1, maxPages = 10, maxRows = 10))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("Non-advancing")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
    }

    @Test
    fun catalogWithoutVersionHistorySupportFailsClosed() {
        val unsupportedCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, _ ->
            throw UnsupportedOperationException("Unexpected call: ${method.name}")
        } as DucklakeCatalog

        val window = ChangeFeedAccessControl.AccessWindow(
                tableId = 1L, startSnapshot = 1L, endSnapshot = 1L, currentSnapshot = 1L, pinnedSnapshot = null)
        assertThatThrownBy {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                    unsupportedCatalog, typeConverter, allowAllControl, window)
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("bounded version history")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())
    }

    @Test
    fun boundaryBudgetRefusesOversizedVersionHistory() {
        val schema = DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "s", "s/", true)
        val tableVersions = (1L..(ChangeFeedAccessControl.MAX_POLICY_BOUNDARIES + 2L)).map { snap ->
            DucklakeTable(10L, UUID.randomUUID(), snap, snap + 1L, 1L, "t_$snap", "t/", true)
        }
        val column = DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, null)
        val catalog = historyCatalog(tableVersions, listOf(schema), listOf(column))

        val lastSnap = ChangeFeedAccessControl.MAX_POLICY_BOUNDARIES + 2L
        val window = ChangeFeedAccessControl.AccessWindow(
                tableId = 10L, startSnapshot = 1L, endSnapshot = lastSnap, currentSnapshot = lastSnap, pinnedSnapshot = null)
        assertThatThrownBy {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(catalog, typeConverter, allowAllControl, window)
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("boundary budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())
    }

    @Test
    fun wideTableWith500TableRenamesRefusesWithinWorkBudgetQuickly() {
        val columnCount = 4000
        val renameCount = 500
        val schema = DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "s", "s/", true)
        val tableVersions = (1L..renameCount.toLong()).map { snap ->
            DucklakeTable(
                    10L,
                    UUID.randomUUID(),
                    snap,
                    if (snap == renameCount.toLong()) null else snap + 1L,
                    1L,
                    "t_$snap",
                    "t/",
                    true)
        }
        val columns = (1L..columnCount.toLong()).map { id ->
            DucklakeColumn(id, 1L, null, 10L, id - 1L, "c_$id", "int32", true, null, null)
        }
        val catalog = historyCatalog(tableVersions, listOf(schema), columns)

        var selectCalls = 0
        var maskCalls = 0
        val control = countingControl(onSelect = { selectCalls++ }, onMask = { maskCalls++ })
        val window = ChangeFeedAccessControl.AccessWindow(
                tableId = 10L,
                startSnapshot = 1L,
                endSnapshot = renameCount.toLong(),
                currentSnapshot = renameCount.toLong(),
                pinnedSnapshot = null)

        assertTimeoutPreemptively(Duration.ofSeconds(5)) {
            assertThatThrownBy {
                ChangeFeedAccessControl.authorizeAndResolveEndColumns(catalog, typeConverter, control, window)
            }
                    .isInstanceOf(TrinoException::class.java)
                    .hasMessageContaining("work budget")
                    .extracting { (it as TrinoException).errorCode }
                    .isEqualTo(NOT_SUPPORTED.toErrorCode())
        }
        assertThat(selectCalls).isLessThan(renameCount)
        assertThat(maskCalls).isZero()
    }

    @Test
    fun wideTableWith500NestedEpochsRefusesBeforeTypeConversionExplosion() {
        val scalarCount = 3998
        val nestedEpochCount = 500
        val schema = DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "s", "s/", true)
        val table = DucklakeTable(10L, UUID.randomUUID(), 1L, null, 1L, "wide_nested", "t/", true)
        val columns = mutableListOf<DucklakeColumn>()
        for (i in 1L..scalarCount.toLong()) {
            columns.add(DucklakeColumn(i, 1L, null, 10L, i - 1L, "c_$i", "int32", true, null, null))
        }
        val structId = scalarCount + 1L
        val childId = scalarCount + 2L
        columns.add(DucklakeColumn(structId, 1L, null, 10L, scalarCount.toLong(), "payload", "struct", true, null, null))
        for (snap in 1L..nestedEpochCount.toLong()) {
            val childType = if (snap % 2L == 1L) "int32" else "int64"
            columns.add(DucklakeColumn(
                    childId,
                    snap,
                    if (snap == nestedEpochCount.toLong()) null else snap + 1L,
                    10L,
                    0L,
                    "x",
                    childType,
                    true,
                    structId,
                    null))
        }
        val catalog = historyCatalog(listOf(table), listOf(schema), columns)

        var maskCalls = 0
        val control = countingControl(onMask = { maskCalls++ })
        val window = ChangeFeedAccessControl.AccessWindow(
                tableId = 10L,
                startSnapshot = 1L,
                endSnapshot = nestedEpochCount.toLong(),
                currentSnapshot = nestedEpochCount.toLong(),
                pinnedSnapshot = null)

        assertTimeoutPreemptively(Duration.ofSeconds(5)) {
            assertThatThrownBy {
                ChangeFeedAccessControl.authorizeAndResolveEndColumns(catalog, typeConverter, control, window)
            }
                    .isInstanceOf(TrinoException::class.java)
                    .hasMessageContaining("work budget")
                    .extracting { (it as TrinoException).errorCode }
                    .isEqualTo(NOT_SUPPORTED.toErrorCode())
        }
        assertThat(maskCalls).isLessThan(nestedEpochCount)
    }

    @Test
    fun wide4000ColumnSingleEpochTableConvertsLinearlyWithinBudget() {
        val scalarCount = 3998
        val schema = DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "s", "s/", true)
        val table = DucklakeTable(10L, UUID.randomUUID(), 1L, null, 1L, "wide_ok", "t/", true)
        val columns = mutableListOf<DucklakeColumn>()
        for (i in 1L..scalarCount.toLong()) {
            columns.add(DucklakeColumn(i, 1L, null, 10L, i - 1L, "c_$i", "int32", true, null, null))
        }
        val structId = scalarCount + 1L
        val childId = scalarCount + 2L
        columns.add(DucklakeColumn(structId, 1L, null, 10L, scalarCount.toLong(), "payload", "struct", true, null, null))
        columns.add(DucklakeColumn(childId, 1L, null, 10L, 0L, "x", "varchar", true, structId, null))
        val catalog = historyCatalog(listOf(table), listOf(schema), columns)

        val window = ChangeFeedAccessControl.AccessWindow(
                tableId = 10L, startSnapshot = 1L, endSnapshot = 1L, currentSnapshot = 1L, pinnedSnapshot = null)
        val handles = assertTimeoutPreemptively(Duration.ofSeconds(5), ThrowingSupplier {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(catalog, typeConverter, allowAllControl, window)
        })
        assertThat(handles).hasSize(scalarCount + 1)
        assertThat(handles.last().columnName).isEqualTo("payload")
        assertThat(handles.last().columnType).isEqualTo(RowType.from(listOf(RowType.field("x", VARCHAR))))
    }

    @Test
    fun largeNestedStructAcrossManyAliasesChargesNestedNodesPerMaskCallEvenWhenCached() {
        val nestedFieldCount = 3999
        val renameCount = 500
        val schema = DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "s", "s/", true)
        val tableVersions = (1L..renameCount.toLong()).map { snap ->
            DucklakeTable(
                    10L,
                    UUID.randomUUID(),
                    snap,
                    if (snap == renameCount.toLong()) null else snap + 1L,
                    1L,
                    "alias_$snap",
                    "t/",
                    true)
        }
        val columns = mutableListOf<DucklakeColumn>()
        columns.add(DucklakeColumn(1L, 1L, null, 10L, 0L, "payload", "struct", true, null, null))
        for (i in 1..nestedFieldCount) {
            columns.add(DucklakeColumn(
                    (i + 1).toLong(), 1L, null, 10L, (i - 1).toLong(), "f_$i", "int32", true, 1L, null))
        }
        val catalog = historyCatalog(tableVersions, listOf(schema), columns)

        var selectCalls = 0
        var maskCalls = 0
        val control = countingControl(onSelect = { selectCalls++ }, onMask = { maskCalls++ })
        val window = ChangeFeedAccessControl.AccessWindow(
                tableId = 10L,
                startSnapshot = 1L,
                endSnapshot = renameCount.toLong(),
                currentSnapshot = renameCount.toLong(),
                pinnedSnapshot = null)

        assertTimeoutPreemptively(Duration.ofSeconds(5)) {
            assertThatThrownBy {
                ChangeFeedAccessControl.authorizeAndResolveEndColumns(catalog, typeConverter, control, window)
            }
                    .isInstanceOf(TrinoException::class.java)
                    .hasMessageContaining("work budget")
                    .extracting { (it as TrinoException).errorCode }
                    .isEqualTo(NOT_SUPPORTED.toErrorCode())
        }
        assertThat(selectCalls).isEqualTo(renameCount)
        assertThat(maskCalls).isGreaterThan(0).isLessThan(40)
        assertThat(maskCalls.toLong() * (nestedFieldCount + 2L))
                .isLessThanOrEqualTo(ChangeFeedAccessControl.MAX_POLICY_WORK)

        // Small valid control: 100 nested fields across 10 aliases stays well within work budget.
        val smallRenameCount = 10
        val smallTables = (1L..smallRenameCount.toLong()).map { snap ->
            DucklakeTable(
                    10L,
                    UUID.randomUUID(),
                    snap,
                    if (snap == smallRenameCount.toLong()) null else snap + 1L,
                    1L,
                    "small_alias_$snap",
                    "t/",
                    true)
        }
        val smallColumns = mutableListOf<DucklakeColumn>()
        smallColumns.add(DucklakeColumn(1L, 1L, null, 10L, 0L, "payload", "struct", true, null, null))
        for (i in 1..100) {
            smallColumns.add(DucklakeColumn(
                    (i + 1).toLong(), 1L, null, 10L, (i - 1).toLong(), "f_$i", "int32", true, 1L, null))
        }
        var smallMaskCalls = 0
        val smallHandles = ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                historyCatalog(smallTables, listOf(schema), smallColumns),
                typeConverter,
                countingControl(onMask = { smallMaskCalls++ }),
                ChangeFeedAccessControl.AccessWindow(10L, 1L, smallRenameCount.toLong(), smallRenameCount.toLong(), null))
        assertThat(smallHandles).hasSize(1)
        assertThat(smallMaskCalls).isEqualTo(smallRenameCount)
    }

    @Test
    fun deletionCapableFeedChecksPreStartHistoryAndFailsClosedWhileInsertionsKeepStart() {
        val schema = DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "s", "s/", true)
        val startSnap = ChangeFeedAccessControl.MAX_POLICY_BOUNDARIES + 5L
        val tableVersions = (1L..startSnap).map { snap ->
            DucklakeTable(
                    10L,
                    UUID.randomUUID(),
                    snap,
                    if (snap == startSnap) null else snap + 1L,
                    1L,
                    "t_$snap",
                    "t/",
                    true)
        }
        val column = DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, null)

        val seenFromSnapshots = mutableListOf<Long>()
        val recordingCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java, DucklakeVersionHistoryReader::class.java)) { _, method, args ->
            when (method.name) {
                "listTableVersions" -> {
                    val from = args[1] as Long
                    val to = args[2] as Long
                    seenFromSnapshots.add(from)
                    tableVersions.filter { it.beginSnapshot <= to && (it.endSnapshot == null || it.endSnapshot!! > from) }
                }
                "listSchemaVersions" -> listOf(schema)
                "listColumnVersions" -> listOf(column)
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        assertThatThrownBy {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                    recordingCatalog,
                    typeConverter,
                    allowAllControl,
                    ChangeFeedAccessControl.AccessWindow(
                            10L, startSnap, startSnap, startSnap, null, includesDeletions = true))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("boundary budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())
        assertThat(seenFromSnapshots).containsExactly(0L)

        seenFromSnapshots.clear()
        val handles = ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                recordingCatalog,
                typeConverter,
                allowAllControl,
                ChangeFeedAccessControl.AccessWindow(
                        10L, startSnap, startSnap, startSnap, null, includesDeletions = false))
        assertThat(seenFromSnapshots).containsExactly(startSnap)
        assertThat(handles.map { it.columnName }).containsExactly("id")
    }

    @Test
    fun legacyVersionHistoryEnforcesSharedTextBudgetAcrossTableSchemaAndColumnDrainsBeforeRetainingPages() {
        // 1. Oversized unused initialDefault across column pages fails before retaining page 3 or fetching more.
        val largeDefault = "d".repeat(16 * 1024)
        var columnPagesFetched = 0
        assertThatThrownBy {
            BoundedVersionHistory.drainColumnVersions(
                    fetch = { after, limit ->
                        columnPagesFetched++
                        val startId = (after?.columnId ?: 0L) + 1L
                        (0 until limit).map { i ->
                            val id = startId + i
                            DucklakeColumn(id, 1L, null, 10L, id, "c_$id", "varchar", true, null, largeDefault)
                        }
                    },
                    textBudget = VersionHistoryTextBudget(),
                    budget = VersionHistoryBudget(pageSize = 128, maxPages = 64, maxRows = 8192))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("text budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())
        assertThat(columnPagesFetched).isEqualTo(3)

        // 2. Shared text budget across table + schema + column legacy drains in ChangeFeedAccessControl.
        val pathChunk = "p".repeat(64 * 1024)
        val sharedTablePages = listOf(
                (1L..32L).map { snap ->
                    DucklakeTable(10L, UUID.randomUUID(), snap, if (snap == 32L) null else snap + 1L, 1L, "t_$snap", pathChunk, true)
                })
        val sharedSchemaPages = listOf(
                (1L..32L).map { snap ->
                    DucklakeSchema(1L, UUID.randomUUID(), snap, if (snap == 32L) null else snap + 1L, "s_$snap", pathChunk, true)
                })
        val sharedColumnPages = listOf(
                (1L..32L).map { id ->
                    DucklakeColumn(id, 1L, null, 10L, id - 1L, "c_$id", "varchar", true, null, pathChunk)
                },
                (33L..64L).map { id ->
                    DucklakeColumn(id, 1L, null, 10L, id - 1L, "c_$id", "varchar", true, null, pathChunk)
                })
        var sharedColumnFetches = 0
        val sharedBudgetCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java, DucklakeVersionHistoryReader::class.java)) { _, method, args ->
            when (method.name) {
                "listTableVersions" -> {
                    val textBudget = args[3] as VersionHistoryTextBudget
                    var idx = 0
                    BoundedVersionHistory.drainTableVersions(
                            fetch = { _, _ -> if (idx < sharedTablePages.size) sharedTablePages[idx++] else emptyList() },
                            textBudget = textBudget)
                }
                "listSchemaVersions" -> {
                    val textBudget = args[3] as VersionHistoryTextBudget
                    var idx = 0
                    BoundedVersionHistory.drainSchemaVersions(
                            fetch = { _, _ -> if (idx < sharedSchemaPages.size) sharedSchemaPages[idx++] else emptyList() },
                            textBudget = textBudget)
                }
                "listColumnVersions" -> {
                    val textBudget = args[3] as VersionHistoryTextBudget
                    var idx = 0
                    BoundedVersionHistory.drainColumnVersions(
                            fetch = { _, _ ->
                                sharedColumnFetches++
                                if (idx < sharedColumnPages.size) sharedColumnPages[idx++] else emptyList()
                            },
                            textBudget = textBudget)
                }
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        assertThatThrownBy {
            ChangeFeedAccessControl.authorizeAndResolveEndColumns(
                    sharedBudgetCatalog,
                    typeConverter,
                    allowAllControl,
                    ChangeFeedAccessControl.AccessWindow(10L, 1L, 32L, 32L, null))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("text budget")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())
        assertThat(sharedColumnFetches).isEqualTo(1)

        // 3. Valid control: combined table + schema + column text within budget succeeds cleanly.
        val okBudget = VersionHistoryTextBudget()
        assertThat(BoundedVersionHistory.drainTableVersions(
                fetch = { after, _ ->
                    if (after == null) listOf(DucklakeTable(10L, UUID.randomUUID(), 1L, null, 1L, "t", "t/", true))
                    else emptyList()
                },
                textBudget = okBudget)).hasSize(1)
        assertThat(BoundedVersionHistory.drainSchemaVersions(
                fetch = { after, _ ->
                    if (after == null) listOf(DucklakeSchema(1L, UUID.randomUUID(), 1L, null, "s", "s/", true))
                    else emptyList()
                },
                textBudget = okBudget)).hasSize(1)
        assertThat(BoundedVersionHistory.drainColumnVersions(
                fetch = { after, _ ->
                    if (after == null) listOf(DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", false, null, "0"))
                    else emptyList()
                },
                textBudget = okBudget)).hasSize(1)

        // 4. Current-default fields (defaultValue, defaultValueType, defaultValueDialect) also charge the budget.
        val oversizedCurrentDefault = "x".repeat(1024)
        for (column in listOf(
                DucklakeColumn(1L, 1L, null, 10L, 0L, "c", "varchar", true, null, null, oversizedCurrentDefault, "literal", "duckdb"),
                DucklakeColumn(1L, 1L, null, 10L, 0L, "c", "varchar", true, null, null, "ok", oversizedCurrentDefault, "duckdb"),
                DucklakeColumn(1L, 1L, null, 10L, 0L, "c", "varchar", true, null, null, "ok", "literal", oversizedCurrentDefault))) {
            assertThatThrownBy {
                BoundedVersionHistory.drainColumnVersions(
                        fetch = { after, _ -> if (after == null) listOf(column) else emptyList() },
                        textBudget = VersionHistoryTextBudget(maxTextBytes = 2048L))
            }
                    .isInstanceOf(TrinoException::class.java)
                    .hasMessageContaining("text budget")
                    .extracting { (it as TrinoException).errorCode }
                    .isEqualTo(NOT_SUPPORTED.toErrorCode())
        }
    }

    private fun countingControl(
            onSelect: () -> Unit = {},
            onMask: () -> Unit = {}): ConnectorAccessControl = object : ConnectorAccessControl {
        override fun checkCanSelectFromColumns(
                context: ConnectorSecurityContext?,
                tableName: SchemaTableName,
                branch: Optional<String>,
                columnNames: Set<String>) {
            assertThat(context).isNull()
            onSelect()
        }

        override fun getRowFilters(
                context: ConnectorSecurityContext?,
                tableName: SchemaTableName): List<ViewExpression> {
            assertThat(context).isNull()
            return emptyList()
        }

        override fun getColumnMasks(
                context: ConnectorSecurityContext?,
                tableName: SchemaTableName,
                columns: List<ColumnSchema>): Map<ColumnSchema, ViewExpression> {
            assertThat(context).isNull()
            onMask()
            return emptyMap()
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
