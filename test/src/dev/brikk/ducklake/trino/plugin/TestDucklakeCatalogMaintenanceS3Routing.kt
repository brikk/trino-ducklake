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

import com.sun.net.httpserver.HttpServer
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.testing.DistributedQueryRunner
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.ConcurrentLinkedQueue

class TestDucklakeCatalogMaintenanceS3Routing {
    @TempDir
    lateinit var tempDir: Path

    @Test
    fun prefixEndpointOverrideRefusesSweepBeforeListingButFixedEndpointSweeps() {
        val config = createCatalog()
        RecordingEndpoint().use { listingEndpoint ->
            RecordingEndpoint().use { deletionEndpoint ->
                val mapping = Files.writeString(tempDir.resolve("security-mapping.json"), """
                    {"mappings":[
                        {"prefix":"${DATA_PATH}override/", "endpoint":"${deletionEndpoint.url}",
                         "accessKey":"test-key", "secretKey":"test-secret"},
                        {"useClusterDefault":true}
                    ]}
                """.trimIndent())

                runner(config, listingEndpoint.url, attestRoute = false).use { runner ->
                    assertTrinoExceptionThrownBy { runner.execute("CALL system.remove_orphan_files()") }
                            .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("S3 orphan sweep route is unverified")
                }
                runner(config, null).use { runner ->
                    assertTrinoExceptionThrownBy { runner.execute("CALL system.remove_orphan_files()") }
                            .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("explicit s3.endpoint")
                }
                runner(config, listingEndpoint.url, mapping).use { runner ->
                    assertTrinoExceptionThrownBy { runner.execute("CALL system.remove_orphan_files()") }
                            .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("S3 security mapping", "no files were deleted")
                }
                runner(config, "${listingEndpoint.url}/gateway").use { runner ->
                    assertTrinoExceptionThrownBy { runner.execute("CALL system.remove_orphan_files()") }
                            .hasErrorCode(NOT_SUPPORTED).hasMessageContaining("without a path override", "no files were deleted")
                }
                assertThat(listingEndpoint.requests).isEmpty()
                assertThat(deletionEndpoint.requests).isEmpty()

                runner(config, listingEndpoint.url).use { runner ->
                    runner.execute("CALL system.remove_orphan_files()")
                }
                assertThat(listingEndpoint.requests.map { it.method }).containsExactly("GET", "POST")
                assertThat(listingEndpoint.requests.last().body).contains("<Key>$OBJECT_KEY</Key>")
                assertThat(deletionEndpoint.requests).isEmpty()
            }
        }
    }

    private fun createCatalog(): DucklakeConfig {
        val config = DucklakeTestCatalogEnvironment.createLocalCatalog(tempDir.resolve("s3.db"), tempDir.resolve("metadata"))
                .setDataPath(DATA_PATH)
        DriverManager.getConnection(config.getCatalogDatabaseUrl()).use { connection ->
            connection.prepareStatement("UPDATE ducklake_metadata SET value = ? WHERE key = 'data_path'").use {
                it.setString(1, DATA_PATH)
                check(it.executeUpdate() == 1)
            }
        }
        JdbcDucklakeCatalog(config.toCatalogConfig()).use { it.createSchema("test_schema") }
        return config
    }

    private fun runner(
            config: DucklakeConfig,
            endpoint: String?,
            mapping: Path? = null,
            attestRoute: Boolean = true,
    ): DistributedQueryRunner {
        val builder = DucklakeQueryRunner.builder().useCatalog(config)
                .addConnectorProperty("fs.hadoop.enabled", "false")
                .addConnectorProperty("fs.s3.enabled", "true")
                .addConnectorProperty("s3.region", "us-east-1")
                .addConnectorProperty("s3.path-style-access", "true")
                .addConnectorProperty("s3.aws-access-key", "test-key")
                .addConnectorProperty("s3.aws-secret-key", "test-secret")
                .addConnectorProperty("ducklake.maintenance.admin-users", "user")
                .addConnectorProperty("ducklake.remove-orphan-files.storage-root-ownership", "dedicated")
        endpoint?.let { builder.addConnectorProperty("s3.endpoint", it) }
        if (attestRoute) {
            builder.addConnectorProperty("ducklake.remove-orphan-files.s3-route-verification", "isolated")
        }
        if (mapping != null) {
            builder.addConnectorProperty("s3.security-mapping.enabled", "true")
                    .addConnectorProperty("s3.security-mapping.config-file", mapping.toString())
        }
        return builder.build()
    }

    private class RecordingEndpoint : AutoCloseable {
        data class Request(val method: String, val body: String)

        val requests = ConcurrentLinkedQueue<Request>()
        private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/") { exchange ->
                exchange.use {
                    val method = exchange.requestMethod
                    requests.add(Request(method, exchange.requestBody.readAllBytes().decodeToString()))
                    val body = when (method) {
                        "GET" -> """
                            <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                              <Name>lake-bucket</Name><Prefix>warehouse/</Prefix><IsTruncated>false</IsTruncated>
                              <KeyCount>1</KeyCount><MaxKeys>1000</MaxKeys>
                              <Contents><Key>$OBJECT_KEY</Key><LastModified>2000-01-01T00:00:00Z</LastModified>
                              <Size>1</Size><ETag>"etag"</ETag><StorageClass>STANDARD</StorageClass></Contents>
                            </ListBucketResult>
                        """.trimIndent()
                        "POST" -> "<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"/>"
                        else -> "<Error><Code>MethodNotAllowed</Code></Error>"
                    }.encodeToByteArray()
                    exchange.responseHeaders.set("Content-Type", "application/xml")
                    exchange.sendResponseHeaders(if (method == "GET" || method == "POST") 200 else 405, body.size.toLong())
                    exchange.responseBody.write(body)
                }
            }
            start()
        }

        val url: String get() = "http://127.0.0.1:${server.address.port}"

        override fun close() {
            server.stop(0)
        }
    }

    private companion object {
        const val DATA_PATH = "s3://lake-bucket/warehouse/"
        const val OBJECT_KEY = "warehouse/override/ducklake-orphan.parquet"
    }
}
