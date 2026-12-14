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

import dev.brikk.ducklake.catalog.TestingDucklakeDuckDbQuackCatalogServer
import dev.brikk.ducklake.catalog.TestingDucklakeLocalDuckDbCatalogFixture
import dev.brikk.ducklake.catalog.TestingDucklakePostgreSqlCatalogServer
import io.airlift.log.Logger
import io.airlift.log.Logging
import io.airlift.testing.Closeables.closeAllSuppress
import io.trino.spi.Plugin
import io.trino.testing.DistributedQueryRunner
import io.trino.testing.TestingSession.testSessionBuilder

object DucklakeQueryRunner {
    private const val CATALOG = "ducklake"

    @JvmStatic
    fun builder(): Builder {
        return Builder()
    }

    class Builder internal constructor() : DistributedQueryRunner.Builder<Builder>(
            testSessionBuilder()
                    .setCatalog(CATALOG)
                    .setSchema("test_schema")
                    .build()) {
        private val connectorProperties = mutableMapOf<String, String>()
        private var isolatedCatalogName: String? = null
        private var qualifyIsolatedDataPath = false
        private var catalogConfig: DucklakeConfig? = null
        private var plugin: Plugin = DucklakePlugin()

        fun addConnectorProperty(key: String, value: String): Builder {
            this.connectorProperties.put(key, value)
            return self()
        }

        /** Install [plugin] instead of [DucklakePlugin], e.g. one whose connector injects failures. */
        fun usePlugin(plugin: Plugin): Builder {
            this.plugin = plugin
            return self()
        }

        /**
         * Use an isolated catalog (fresh PostgreSQL database) instead of the shared test catalog.
         * Each isolated catalog gets its own database in the shared PostgreSQL container,
         * preventing cross-test interference from write operations.
         */
        fun useIsolatedCatalog(testName: String, qualifyDataPath: Boolean = false): Builder {
            this.isolatedCatalogName = testName
            this.qualifyIsolatedDataPath = qualifyDataPath
            return self()
        }

        fun useCatalog(config: DucklakeConfig): Builder {
            catalogConfig = config
            return self()
        }

        @Throws(Exception::class)
        override fun build(): DistributedQueryRunner {
            val queryRunner: DistributedQueryRunner = super.build()
            try {
                val baseProperties: Map<String, String> = if (catalogConfig != null) {
                    DucklakeTestCatalogEnvironment.connectorProperties(checkNotNull(catalogConfig))
                }
                else if (isolatedCatalogName != null) {
                    buildIsolatedCatalogProperties(isolatedCatalogName!!, qualifyIsolatedDataPath)
                }
                else {
                    DucklakeTestCatalogEnvironment.getConnectorProperties()
                }

                val properties = baseProperties + mapOf("fs.hadoop.enabled" to "true") + connectorProperties

                queryRunner.installPlugin(plugin)
                queryRunner.createCatalog(CATALOG, "ducklake", properties)

                return queryRunner
            }
            catch (e: Throwable) {
                closeAllSuppress(e, queryRunner)
                throw e
            }
        }

        companion object {
            @Throws(Exception::class)
            private fun buildIsolatedCatalogProperties(testName: String, qualifyDataPath: Boolean): Map<String, String> {
                val backend = DucklakeTestCatalogEnvironment.selectedBackend()
                val isolated: DucklakeCatalogGenerator.IsolatedCatalog = when (backend) {
                    DucklakeTestCatalogBackend.POSTGRES -> {
                        val server: TestingDucklakePostgreSqlCatalogServer = DucklakeTestCatalogEnvironment.getServer()
                        DucklakeCatalogGenerator.generateIsolatedPostgreSqlCatalog(server, testName)
                    }
                    DucklakeTestCatalogBackend.DUCKDB_LOCAL -> {
                        val fixture: TestingDucklakeLocalDuckDbCatalogFixture = DucklakeTestCatalogEnvironment.getLocalDuckDbFixture()
                        DucklakeCatalogGenerator.generateIsolatedLocalDuckDbCatalog(fixture, testName)
                    }
                    DucklakeTestCatalogBackend.DUCKDB_QUACK -> {
                        val server: TestingDucklakeDuckDbQuackCatalogServer = DucklakeTestCatalogEnvironment.getQuackServer()
                        DucklakeCatalogGenerator.generateIsolatedDuckDbQuackCatalog(server, testName)
                    }
                }
                val config = DucklakeConfig().setCatalogDatabaseUrl(isolated.jdbcUrl)
                        .setDataPath(isolated.dataDir.toAbsolutePath().toString())
                        .setCatalogDatabaseUser(isolated.user).setCatalogDatabasePassword(isolated.password)
                if (qualifyDataPath) {
                    DucklakeTestCatalogEnvironment.qualifyLocalDataPath(config)
                }
                return DucklakeTestCatalogEnvironment.connectorProperties(config)
            }
        }
    }

    @JvmStatic
    @Throws(Exception::class)
    fun main() {
        Logging.initialize()

        @Suppress("UNUSED_VARIABLE")
        val queryRunner: DistributedQueryRunner = DucklakeQueryRunner.builder()
                .addCoordinatorProperty("http-server.http.port", "8080")
                .build()

        val log: Logger = Logger.get(DucklakeQueryRunner::class.java)
        log.info("======== SERVER STARTED ========")
        log.info("\n====\n%s\n====", queryRunner.coordinator.baseUrl)
    }
}
