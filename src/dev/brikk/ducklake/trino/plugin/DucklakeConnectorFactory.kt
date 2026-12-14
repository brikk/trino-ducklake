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

import com.google.inject.Module
import io.airlift.bootstrap.Bootstrap
import io.airlift.json.JsonModule
import io.trino.filesystem.manager.FileSystemModule
import io.trino.plugin.base.ConnectorContextModule
import io.trino.plugin.base.jmx.ConnectorObjectNameGeneratorModule
import io.trino.plugin.base.jmx.MBeanServerModule
import io.trino.spi.classloader.ThreadContextClassLoader
import io.trino.spi.connector.Connector
import io.trino.spi.connector.ConnectorContext
import io.trino.spi.connector.ConnectorFactory
import org.weakref.jmx.guice.MBeanModule

import io.trino.plugin.base.Versions.checkStrictSpiVersionMatch

open class DucklakeConnectorFactory
        : ConnectorFactory
{
    private val storageRootRegistry = DucklakeStorageRootRegistry()

    override fun getName(): String
    {
        return "ducklake"
    }

    override fun create(catalogName: String, config: Map<String, String>, context: ConnectorContext): Connector
    {
        checkStrictSpiVersionMatch(context, this)

        val classLoader = DucklakeConnectorFactory::class.java.classLoader
        ThreadContextClassLoader(classLoader).use { _ ->
            val app = Bootstrap(
                "io.trino.bootstrap.catalog.$catalogName",
                    MBeanModule(),
                    ConnectorObjectNameGeneratorModule("io.trino.plugin.ducklake", "trino.plugin.ducklake"),
                    JsonModule(),
                    DucklakeModule(catalogName, context.currentNode.nodeIdentifier, config, storageRootRegistry),
                    MBeanServerModule(),
                    FileSystemModule(catalogName, context, false),
                    ConnectorContextModule(catalogName, context),
                { binder -> binder.bind(ClassLoader::class.java).toInstance(classLoader) })

            val injector = app
                    .doNotInitializeLogging()
                    .disableSystemProperties()
                    .setRequiredConfigurationProperties(config)
                    .initialize()

            return injector.getInstance(DucklakeConnector::class.java).also { it.registerStorageRoot() }
        }
    }
}
