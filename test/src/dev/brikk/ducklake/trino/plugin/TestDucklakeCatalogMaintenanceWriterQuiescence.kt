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
import dev.brikk.ducklake.catalog.DucklakeCommitOutcomeUnknownException
import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.catalog.LogicalConflictException
import dev.brikk.ducklake.catalog.TableColumnSpec
import dev.brikk.ducklake.catalog.TableLocationSpec
import io.airlift.json.JsonCodec
import io.airlift.slice.Slices.utf8Slice
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.TrinoFileSystemFactory
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.filesystem.switching.SwitchingFileSystemFactory
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.spi.ErrorCodeSupplier
import io.trino.spi.Plugin
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT
import io.trino.spi.connector.Connector
import io.trino.spi.connector.ConnectorContext
import io.trino.spi.connector.ConnectorFactory
import io.trino.spi.connector.ConnectorMetadata
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.RetryMode
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Method
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.sql.DriverManager
import java.sql.SQLException
import java.time.Instant
import java.util.Optional
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

class TestDucklakeCatalogMaintenanceWriterQuiescence {
    @TempDir
    lateinit var root: Path

    private val session = testingDucklakeSession()
    private val accessControl = AllowAllAccessControl()
    private val fsConfig = FileSystemConfig().setLocalEnabled(true)
    private val writeCodec = JsonCodec.jsonCodec(DucklakeWriteFragment::class.java)

    @Test
    fun refusesSweepWhilePublishedInsertWaitsForCommit() {
        val config = createCatalog()
        val published = CountDownLatch(1)
        val finish = CountDownLatch(1)
        DucklakeQueryRunner.builder().useCatalog(config)
                .usePlugin(pausedInsertPlugin(published, finish))
                .addConnectorProperty("fs.hadoop.enabled", "false")
                .addConnectorProperty("fs.local.enabled", "true")
                .addConnectorProperty("local.location", root.toString())
                .addConnectorProperty("ducklake.maintenance.admin-users", "user")
                .addConnectorProperty("ducklake.remove-orphan-files.storage-root-ownership", "dedicated")
                .build().use { runner ->
                    runner.execute("CREATE TABLE test_schema.t (id BIGINT)")
                    Executors.newSingleThreadExecutor().use { executor ->
                        val insert = executor.submit { runner.execute("INSERT INTO test_schema.t VALUES (42)") }
                        try {
                            assertThat(published.await(30, SECONDS)).isTrue()
                            val dir = root.resolve("warehouse/test_schema/t")
                            val file = Files.list(dir).use { it.filter { path -> path.toString().endsWith(".parquet") }.toList().single() }
                            Files.setLastModifiedTime(file, FileTime.from(Instant.EPOCH))
                            val orphan = agedFile(dir.resolve("ducklake-unrelated.parquet"))
                            assertTrinoExceptionThrownBy { runner.execute("CALL system.remove_orphan_files()") }
                                    .hasErrorCode(TRANSACTION_CONFLICT).hasMessageContaining("DuckLake write is active")
                            assertThat(file).exists()
                            assertThat(orphan).exists()

                            finish.countDown()
                            insert.get(30, SECONDS)
                            runner.execute("CALL system.remove_orphan_files()")
                            assertThat(orphan).doesNotExist()
                            assertThat(file).exists()
                            assertThat(runner.execute("SELECT id FROM test_schema.t").onlyValue).isEqualTo(42L)
                        }
                        finally {
                            finish.countDown()
                        }
                    }
                }
    }

    private fun pausedInsertPlugin(published: CountDownLatch, finish: CountDownLatch): Plugin = object : Plugin {
        override fun getConnectorFactories(): Iterable<ConnectorFactory> = listOf(object : DucklakeConnectorFactory() {
            override fun create(catalogName: String, config: Map<String, String>, context: ConnectorContext): Connector {
                val delegate = super.create(catalogName, config, context)
                return forwardingProxy(delegate) { method, _, invoke ->
                    val result = invoke()
                    if (method.name != "getMetadata") result
                    else forwardingProxy(result as ConnectorMetadata) { metadataMethod, args, invokeMetadata ->
                        if (metadataMethod.name == "finishInsert") {
                            check((args[3] as Collection<*>).isNotEmpty())
                            published.countDown()
                            check(finish.await(30, SECONDS)) { "Timed out waiting to commit the published INSERT" }
                        }
                        invokeMetadata()
                    }
                }
            }
        })
    }

    private inline fun <reified T : Any> forwardingProxy(
            delegate: T,
            crossinline intercept: (Method, Array<out Any?>, () -> Any?) -> Any?,
    ): T = Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { _, method, args ->
        val arguments = args ?: emptyArray()
        intercept(method, arguments) {
            try {
                method.invoke(delegate, *arguments)
            }
            catch (e: InvocationTargetException) {
                throw e.targetException
            }
        }
    } as T

    @Test
    fun rollbackReleasesWriteButUnknownCommitStillPreventsSweep() {
        val config = createCatalog()
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { raw ->
            raw.createTable("test_schema", "t", listOf(TableColumnSpec.leaf("id", "int64", true)), null, TableLocationSpec("t/", true))
            val table = checkNotNull(raw.getTable("test_schema", "t", raw.currentSnapshotId))
            var failure: RuntimeException = LogicalConflictException("rolled back")
            val catalog = object : DucklakeCatalog by raw {
                override fun commitInsert(tableId: Long, fragments: List<DucklakeWriteFragment>) {
                    throw failure
                }
            }
            val registry = DucklakeStorageRootRegistry()
            val factory = DefaultDucklakeFileSystemFactory(LocalFileSystemFactory(root))
            val storage = handle(registry, catalog, config, factory)
            storage.register()
            try {
                val transactions = DucklakeTransactionManager(DucklakeMetadataFactory(
                        catalog, DucklakeTypeConverter(TESTING_TYPE_MANAGER), DucklakeSnapshotResolver(catalog, config),
                        writeCodec, JsonCodec.jsonCodec(DucklakeDeleteFragment::class.java),
                        DucklakePathResolver(catalog, config), config, storage))
                val sweep = sweepProcedure(catalog, config, factory, storage)
                val rolledBack = rejectInsert(transactions, table.tableId, raw.currentSnapshotId,
                        "ducklake-rolled-back.parquet", TRANSACTION_CONFLICT)
                sweep()
                assertThat(rolledBack).doesNotExist()

                failure = DucklakeCommitOutcomeUnknownException("INSERT", raw.currentSnapshotId, SQLException("lost acknowledgement"))
                val unknown = rejectInsert(transactions, table.tableId, raw.currentSnapshotId,
                        "ducklake-unknown.parquet", GENERIC_INTERNAL_ERROR)
                assertThat(transactions.activeTransactionCount()).isZero()
                assertTrinoExceptionThrownBy { sweep() }
                        .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("unknown outcome")
                assertThat(unknown).exists()

                storage.unregister()
                val recreated = handle(registry, catalog, config, factory)
                recreated.register()
                try {
                    assertTrinoExceptionThrownBy { sweepProcedure(catalog, config, factory, recreated).invoke() }
                            .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("unknown outcome")
                    assertThat(unknown).exists()
                }
                finally {
                    recreated.unregister()
                }
            }
            finally {
                storage.unregister()
            }
        }
    }

    private fun rejectInsert(
            transactions: DucklakeTransactionManager,
            tableId: Long,
            snapshotId: Long,
            name: String,
            error: ErrorCodeSupplier,
    ): Path {
        val transaction = DucklakeTransactionHandle()
        transactions.begin(transaction)
        val metadata = transactions.getMetadata(transaction)
        val table = DucklakeTableHandle("test_schema", "t", tableId, snapshotId)
        val column = metadata.getColumnHandles(session, table).getValue("id")
        val insert = metadata.beginInsert(session, table, listOf(column), RetryMode.NO_RETRIES)
        val dir = Files.createDirectories(root.resolve("warehouse/test_schema/t"))
        val file = agedFile(dir.resolve(name))
        val fragment = utf8Slice(writeCodec.toJson(DucklakeWriteFragment(name, 3L, 0L, 1L, emptyList())))
        try {
            assertTrinoExceptionThrownBy { metadata.finishInsert(session, insert, emptyList(), listOf(fragment), emptyList()) }
                    .hasErrorCode(error)
        }
        finally {
            transactions.rollback(transaction)
        }
        return file
    }

    @Test
    fun finalCheckRefusesWriteThatStartsDuringListing() {
        val config = createCatalog()
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { catalog ->
            val nativeFactory = LocalFileSystemFactory(root)
            val native = nativeFactory.create(session)
            var started: DucklakeWriteActivity? = null
            lateinit var storage: DucklakeCatalogStorageRootHandle
            val observing = object : TrinoFileSystem by native {
                override fun directoryExists(location: Location): Optional<Boolean> {
                    if (started == null) {
                        started = storage.newWriteActivity().also { it.begin() }
                    }
                    return native.directoryExists(location)
                }
            }
            val factory = DefaultDucklakeFileSystemFactory(
                    SwitchingFileSystemFactory { TrinoFileSystemFactory { observing } },
                    mapOf("local" to nativeFactory, "file" to nativeFactory))
            storage = handle(DucklakeStorageRootRegistry(), catalog, config, factory)
            storage.register()
            try {
                val orphan = agedFile(root.resolve("warehouse/ducklake-orphan.parquet"))
                assertTrinoExceptionThrownBy { sweepProcedure(catalog, config, factory, storage).invoke() }
                        .hasErrorCode(TRANSACTION_CONFLICT).hasMessageContaining("DuckLake write is active")
                assertThat(started).isNotNull()
                assertThat(orphan).exists()
            }
            finally {
                started?.close()
                storage.unregister()
            }
        }
    }

    private fun handle(registry: DucklakeStorageRootRegistry, catalog: DucklakeCatalog, config: DucklakeConfig,
            factory: DucklakeFileSystemFactory) =
        DucklakeCatalogStorageRootHandle(registry, "node-1", "ducklake", catalog, config, emptyMap(), fsConfig, factory)

    private fun sweepProcedure(
            catalog: DucklakeCatalog,
            config: DucklakeConfig,
            factory: DucklakeFileSystemFactory,
            storage: DucklakeCatalogStorageRootHandle,
    ): () -> Unit {
        val procedure = DucklakeRemoveOrphanFilesProcedure(catalog, factory, config, DucklakeFilePathIdentity(fsConfig), fsConfig, storage)
        return { procedure.removeOrphanFiles(session, accessControl, null, null, "7d", false) }
    }

    private fun createCatalog(): DucklakeConfig {
        val config = DucklakeTestCatalogEnvironment.createLocalCatalog(root.resolve("writers.db"), root.resolve("warehouse"))
                .setDataPath("local:///warehouse/")
                .setMaintenanceAdminUsers(session.identity.user)
                .setRemoveOrphanFilesStorageRootOwnership("dedicated")
        DriverManager.getConnection(config.getCatalogDatabaseUrl()).use { connection ->
            connection.createStatement().use { it.executeUpdate("UPDATE ducklake_metadata SET value = 'local:///warehouse/' WHERE key = 'data_path'") }
        }
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { it.createSchema("test_schema") }
        return config
    }

    private fun agedFile(path: Path): Path =
        Files.writeString(path, "old").also { Files.setLastModifiedTime(it, FileTime.from(Instant.EPOCH)) }
}
