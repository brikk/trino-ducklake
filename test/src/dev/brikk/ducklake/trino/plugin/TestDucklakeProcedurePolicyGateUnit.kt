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
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.NodeVersion
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ColumnSchema
import io.trino.spi.connector.ConnectorSecurityContext
import io.trino.spi.connector.SchemaTableName
import io.trino.spi.security.ConnectorIdentity
import io.trino.spi.security.ViewExpression
import io.trino.spi.type.BigintType.BIGINT
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Supplier

/**
 * Pure unit regressions verifying table-scoped procedure row-filter and column-mask gates:
 * - Active row filters fail closed before any catalog or filesystem access.
 * - Active column masks fail closed before partition, data-file, inline-registry, or filesystem work.
 * - Mask descriptors include every exposed DuckLake hidden virtual column with its exact Trino type.
 */
class TestDucklakeProcedurePolicyGateUnit {
    @Test
    fun rowFilterFailsBeforeAnyCatalogOrFilesystemAccessAcrossAllTableProcedures() {
        val catalogCalls = AtomicInteger(0)
        val failCatalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, _ ->
            catalogCalls.incrementAndGet()
            throw AssertionError("Row-filtered procedure must not call catalog.${method.name}")
        } as DucklakeCatalog
        val fsCalls = AtomicInteger(0)
        val failFs = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem {
                fsCalls.incrementAndGet()
                throw AssertionError("Row-filtered procedure must not create filesystem")
            }
        }
        val rowFilterControls = listOf(
                // Direct return shape (ConnectorAccessControl contract).
                object : AllowAllAccessControl() {
                    override fun getRowFilters(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                    ): List<ViewExpression> = listOf(ViewExpression.builder().expression("id = 1").build())
                },
                // InjectedConnectorAccessControl shape (throws NOT_SUPPORTED directly).
                object : AllowAllAccessControl() {
                    override fun getRowFilters(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                    ): List<ViewExpression> = throw TrinoException(NOT_SUPPORTED, "Row filtering not supported")
                })

        val config = DucklakeConfig().setDataPath("memory:///warehouse")
        val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
        val pathResolver = DucklakePathResolver(failCatalog, config)
        val splitManager = DucklakeSplitManager(failCatalog, config, pathResolver, NoopSplitAffinityProvider())
        val pageSourceFactory = DucklakePageSourceProviderFactory(
                failFs, FileFormatDataSourceStats(), ParquetReaderConfig(), failCatalog, config, typeConverter)

        val addProc = DucklakeAddFilesProcedure(
                failCatalog, failFs, typeConverter, pathResolver, FileFormatDataSourceStats(), ParquetReaderConfig(),
                DucklakeStorageRootRegistry())
        val rewriteProc = DucklakeRewriteDataFilesProcedure(
                failCatalog, failFs, typeConverter, pathResolver, splitManager, pageSourceFactory, NodeVersion.UNKNOWN)
        val flushProc = DucklakeFlushInlinedDataProcedure(
                failCatalog, failFs, typeConverter, pathResolver, ParquetReaderConfig(),
                FileFormatDataSourceStats(), NodeVersion.UNKNOWN, config)

        for (control in rowFilterControls) {
            assertTrinoExceptionThrownBy {
                addProc.addFiles(SESSION, control, "main", "t", listOf("/nonexistent.parquet"), false, false, false, "parquet")
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Row filtering not supported")

            assertTrinoExceptionThrownBy {
                rewriteProc.rewriteDataFiles(SESSION, control, "main", "t", "100MB", "512MB", false, 0L)
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Row filtering not supported")

            assertTrinoExceptionThrownBy {
                flushProc.flushInlinedData(SESSION, control, "main", "t")
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Row filtering not supported")
        }
        assertThat(catalogCalls.get()).isZero()
        assertThat(fsCalls.get()).isZero()
    }

    @Test
    fun columnMaskBlocksAddFilesAndRewriteBeforePartitionDataFileOrFilesystemWork() {
        val schema = DucklakeSchema(1L, UUID(0, 1), 1L, null, "main", "main/", true)
        val table = DucklakeTable(10L, UUID(0, 2), 1L, null, 1L, "t_masked", "t_masked/", true)
        val columns = listOf(
                DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", true, null),
                DucklakeColumn(2L, 1L, null, 10L, 1L, "secret", "varchar", true, null))

        val catalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            val result: Any? = when (method.name) {
                "readSession" -> {
                    @Suppress("UNCHECKED_CAST")
                    (args[0] as Supplier<Any?>).get()
                }
                "isEncrypted" -> false
                "getCurrentSnapshotId" -> 1L
                "getSchema" -> schema
                "getTable" -> table
                "getAllColumnsWithParentage" -> columns
                else -> throw AssertionError("Column-masked table must fail before catalog.${method.name}")
            }
            result
        } as DucklakeCatalog
        val failFs = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                throw AssertionError("Column-masked procedure must not touch filesystem")
        }
        val maskControls = listOf(
                object : AllowAllAccessControl() {
                    override fun getColumnMasks(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                            columns: List<ColumnSchema>,
                    ): Map<ColumnSchema, ViewExpression> =
                        columns.filter { it.name == "secret" }
                                .associateWith { ViewExpression.builder().expression("'REDACTED'").build() }
                },
                object : AllowAllAccessControl() {
                    override fun getColumnMasks(
                            context: ConnectorSecurityContext?,
                            tableName: SchemaTableName,
                            columns: List<ColumnSchema>,
                    ): Map<ColumnSchema, ViewExpression> {
                        if (columns.any { it.name == "secret" }) {
                            throw TrinoException(NOT_SUPPORTED, "Column masking not supported")
                        }
                        return emptyMap()
                    }
                })

        val config = DucklakeConfig().setDataPath("memory:///warehouse")
        val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
        val pathResolver = DucklakePathResolver(catalog, config)
        val splitManager = DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
        val pageSourceFactory = DucklakePageSourceProviderFactory(
                failFs, FileFormatDataSourceStats(), ParquetReaderConfig(), catalog, config, typeConverter)

        val addProc = DucklakeAddFilesProcedure(
                catalog, failFs, typeConverter, pathResolver, FileFormatDataSourceStats(), ParquetReaderConfig(),
                DucklakeStorageRootRegistry())
        val rewriteProc = DucklakeRewriteDataFilesProcedure(
                catalog, failFs, typeConverter, pathResolver, splitManager, pageSourceFactory, NodeVersion.UNKNOWN)

        for (control in maskControls) {
            assertTrinoExceptionThrownBy {
                addProc.addFiles(SESSION, control, "main", "t_masked", listOf("/nonexistent.parquet"), false, false, false, "parquet")
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Column masking not supported")

            assertTrinoExceptionThrownBy {
                rewriteProc.rewriteDataFiles(SESSION, control, "main", "t_masked", "100MB", "512MB", false, 0L)
            }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Column masking not supported")
        }
    }

    @Test
    fun hiddenVirtualColumnMaskDescriptorsIncludeAllExposedVirtualsWithExactTypesBeforeRegistryOrFileWork() {
        val schema = DucklakeSchema(1L, UUID(0, 1), 1L, null, "main", "main/", true)
        val table = DucklakeTable(10L, UUID(0, 2), 1L, null, 1L, "t_virt", "t_virt/", true)
        val columns = listOf(DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", true, null))

        val catalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java, DucklakeInlineRegistrationSource::class.java)) { _, method, args ->
            val result: Any? = when (method.name) {
                "readSession" -> {
                    @Suppress("UNCHECKED_CAST")
                    (args[0] as Supplier<Any?>).get()
                }
                "isEncrypted" -> false
                "getCurrentSnapshotId" -> 1L
                "getSchema" -> schema
                "getTable" -> table
                "getAllColumnsWithParentage" -> columns
                else -> throw AssertionError("Hidden virtual column mask must fail before catalog.${method.name}")
            }
            result
        } as DucklakeCatalog
        val failFs = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                throw AssertionError("Hidden virtual column mask must not touch filesystem")
        }

        val observedSchemas = mutableListOf<List<ColumnSchema>>()
        val virtualMaskControl = object : AllowAllAccessControl() {
            override fun getColumnMasks(
                    context: ConnectorSecurityContext?,
                    tableName: SchemaTableName,
                    columns: List<ColumnSchema>,
            ): Map<ColumnSchema, ViewExpression> {
                observedSchemas += columns
                return columns.filter { it.name == VirtualKind.ROW_ID.columnName }
                        .associateWith { ViewExpression.builder().expression("CAST(0 AS BIGINT)").build() }
            }
        }

        val config = DucklakeConfig().setDataPath("memory:///warehouse")
        val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
        val pathResolver = DucklakePathResolver(catalog, config)
        val splitManager = DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
        val pageSourceFactory = DucklakePageSourceProviderFactory(
                failFs, FileFormatDataSourceStats(), ParquetReaderConfig(), catalog, config, typeConverter)

        val addProc = DucklakeAddFilesProcedure(
                catalog, failFs, typeConverter, pathResolver, FileFormatDataSourceStats(), ParquetReaderConfig(),
                DucklakeStorageRootRegistry())
        val rewriteProc = DucklakeRewriteDataFilesProcedure(
                catalog, failFs, typeConverter, pathResolver, splitManager, pageSourceFactory, NodeVersion.UNKNOWN)
        val flushProc = DucklakeFlushInlinedDataProcedure(
                catalog, failFs, typeConverter, pathResolver, ParquetReaderConfig(),
                FileFormatDataSourceStats(), NodeVersion.UNKNOWN, config)

        assertTrinoExceptionThrownBy {
            addProc.addFiles(SESSION, virtualMaskControl, "main", "t_virt", listOf("/nonexistent.parquet"), false, false, false, "parquet")
        }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Column masking not supported")

        assertTrinoExceptionThrownBy {
            rewriteProc.rewriteDataFiles(SESSION, virtualMaskControl, "main", "t_virt", "100MB", "512MB", false, 0L)
        }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Column masking not supported")

        assertTrinoExceptionThrownBy {
            flushProc.flushInlinedData(SESSION, virtualMaskControl, "main", "t_virt")
        }.hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Column masking not supported")

        assertThat(observedSchemas).hasSize(3)
        for (schemas in observedSchemas) {
            val byName = schemas.associateBy { it.name }
            for (kind in VirtualKind.entries) {
                val descriptor = byName[kind.columnName]
                assertThat(descriptor)
                        .`as`("exposed virtual column %s must be passed to getColumnMasks", kind.columnName)
                        .isNotNull()
                assertThat(descriptor!!.isHidden).isTrue()
                assertThat(descriptor.type).isEqualTo(kind.columnType)
            }
        }
    }

    @Test
    fun physicalColumnCollidingWithExposedVirtualNameIsRejectedBeforeMaskLookupRegistryOrFileWork() {
        val schema = DucklakeSchema(1L, UUID(0, 1), 1L, null, "main", "main/", true)
        val table = DucklakeTable(10L, UUID(0, 2), 1L, null, 1L, "t_virt_collide", "t_virt_collide/", true)

        for (physicalVirtual in listOf(
                DucklakeColumn(2L, 1L, null, 10L, 1L, "\$ROW_ID", "varchar", true, null) to "\$row_id",
                DucklakeColumn(2L, 1L, null, 10L, 1L, "\$Path", "int32", true, null) to "\$path")) {
            val (collidingCol, expectedVirtualName) = physicalVirtual
            val columns = listOf(
                    DucklakeColumn(1L, 1L, null, 10L, 0L, "id", "int32", true, null),
                    collidingCol)
            val catalog = Proxy.newProxyInstance(
                    DucklakeCatalog::class.java.classLoader,
                    arrayOf(DucklakeCatalog::class.java, DucklakeInlineRegistrationSource::class.java)) { _, method, args ->
                val result: Any? = when (method.name) {
                    "readSession" -> {
                        @Suppress("UNCHECKED_CAST")
                        (args[0] as Supplier<Any?>).get()
                    }
                    "isEncrypted" -> false
                    "getCurrentSnapshotId" -> 1L
                    "getSchema" -> schema
                    "getTable" -> table
                    "getAllColumnsWithParentage" -> columns
                    else -> throw AssertionError("Physical/virtual collision must fail before catalog.${method.name}")
                }
                result
            } as DucklakeCatalog
            val failFs = object : DucklakeFileSystemFactory {
                override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                    throw AssertionError("Physical/virtual collision must not touch filesystem")
            }

            // Policy matches hidden BIGINT $row_id (or hidden $path) — a naive dedup by name would let
            // the non-hidden VARCHAR $ROW_ID replace the hidden descriptor and miss this mask entirely.
            val maskLookupCalls = AtomicInteger(0)
            val hiddenTypeSpecificMaskPolicy = object : AllowAllAccessControl() {
                override fun getColumnMasks(
                        context: ConnectorSecurityContext?,
                        tableName: SchemaTableName,
                        columns: List<ColumnSchema>,
                ): Map<ColumnSchema, ViewExpression> {
                    maskLookupCalls.incrementAndGet()
                    return columns
                            .filter { it.name == expectedVirtualName && it.isHidden &&
                                    (expectedVirtualName != VirtualKind.ROW_ID.columnName || it.type == BIGINT) }
                            .associateWith { ViewExpression.builder().expression("NULL").build() }
                }
            }

            val config = DucklakeConfig().setDataPath("memory:///warehouse")
            val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
            val pathResolver = DucklakePathResolver(catalog, config)
            val splitManager = DucklakeSplitManager(catalog, config, pathResolver, NoopSplitAffinityProvider())
            val pageSourceFactory = DucklakePageSourceProviderFactory(
                    failFs, FileFormatDataSourceStats(), ParquetReaderConfig(), catalog, config, typeConverter)

            val addProc = DucklakeAddFilesProcedure(
                    catalog, failFs, typeConverter, pathResolver, FileFormatDataSourceStats(), ParquetReaderConfig(),
                    DucklakeStorageRootRegistry())
            val rewriteProc = DucklakeRewriteDataFilesProcedure(
                    catalog, failFs, typeConverter, pathResolver, splitManager, pageSourceFactory, NodeVersion.UNKNOWN)
            val flushProc = DucklakeFlushInlinedDataProcedure(
                    catalog, failFs, typeConverter, pathResolver, ParquetReaderConfig(),
                    FileFormatDataSourceStats(), NodeVersion.UNKNOWN, config)

            assertTrinoExceptionThrownBy {
                addProc.addFiles(SESSION, hiddenTypeSpecificMaskPolicy, "main", "t_virt_collide",
                        listOf("/nonexistent.parquet"), false, false, false, "parquet")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("collides with exposed virtual column '$expectedVirtualName'")

            assertTrinoExceptionThrownBy {
                rewriteProc.rewriteDataFiles(SESSION, hiddenTypeSpecificMaskPolicy, "main", "t_virt_collide",
                        "100MB", "512MB", false, 0L)
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("collides with exposed virtual column '$expectedVirtualName'")

            assertTrinoExceptionThrownBy {
                flushProc.flushInlinedData(SESSION, hiddenTypeSpecificMaskPolicy, "main", "t_virt_collide")
            }
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining("collides with exposed virtual column '$expectedVirtualName'")

            assertThat(maskLookupCalls.get())
                    .`as`("collision with %s must fail before getColumnMasks lookup", expectedVirtualName)
                    .isZero()
        }
    }
}
