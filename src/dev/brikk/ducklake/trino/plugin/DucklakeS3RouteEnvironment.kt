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

import software.amazon.awssdk.utils.UserHomeDirectoryUtils
import java.io.IOException
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.util.Locale
import java.util.Properties

/** Checks process-wide routing inputs. Report setting names only, never their values. */
internal class DucklakeS3RouteEnvironment(
        private val environment: () -> Map<String, String> = System::getenv,
        private val properties: () -> Properties = System::getProperties,
        private val sdkHome: () -> String = UserHomeDirectoryUtils::userHomeDirectory,
) {
    fun unverifiedReason(): String? =
        try {
            inspect()
        }
        catch (_: IOException) {
            "cannot inspect default AWS profile files"
        }
        catch (_: IllegalArgumentException) {
            "cannot resolve the default AWS profile location"
        }
        catch (_: IllegalStateException) {
            "cannot resolve the default AWS profile location"
        }
        catch (_: SecurityException) {
            "cannot inspect inherited S3 endpoint, proxy, or profile settings"
        }

    private fun inspect(): String? {
        val env = environment()
        val environmentOverride = env.keys.firstOrNull {
            val name = it.uppercase(Locale.ROOT)
            name == "AWS_ENDPOINT_URL" || name.startsWith("AWS_ENDPOINT_URL_") || name in ENVIRONMENT_OVERRIDES
        }
        if (environmentOverride != null) return "inherited environment override '$environmentOverride' is set"

        val systemProperties = properties()
        val propertyOverride = systemProperties.stringPropertyNames().firstOrNull {
            val name = it.lowercase(Locale.ROOT)
            name.startsWith("aws.endpoint") || name in PROPERTY_OVERRIDES
        }
        if (propertyOverride != null) return "inherited JVM override '$propertyOverride' is set"
        val systemProxy = systemProperties.getProperty("java.net.useSystemProxies")
        if (systemProxy?.equals("false", ignoreCase = true) == false) {
            return "inherited JVM proxy override 'java.net.useSystemProxies' is enabled or unverified"
        }

        return inspectDefaultProfiles()
    }

    private fun inspectDefaultProfiles(): String? {
        val home = Path.of(sdkHome())
        require(home.isAbsolute) { "AWS SDK home must be absolute" }
        val profiles = home.resolve(".aws")
        val directory = attributesIfPresent(profiles) ?: return null
        if (!directory.isDirectory) return "cannot verify the default AWS profile directory"

        // Even a credentials profile may contain endpoint settings. Do not interpret profile
        // contents or follow a redirected profile directory as part of a destructive procedure.
        for (name in listOf("config", "credentials")) {
            if (attributesIfPresent(profiles.resolve(name)) != null) {
                return "default AWS profile file '.aws/$name' is present"
            }
        }
        return null
    }

    private fun attributesIfPresent(path: Path): BasicFileAttributes? =
        try {
            Files.readAttributes(path, BasicFileAttributes::class.java, NOFOLLOW_LINKS)
        }
        catch (_: NoSuchFileException) {
            null
        }

    private companion object {
        val ENVIRONMENT_OVERRIDES = setOf(
                "AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE",
                "AWS_ENDPOINT_DISCOVERY_ENABLED", "AWS_S3_US_EAST_1_REGIONAL_ENDPOINT", "AWS_ACCOUNT_ID_ENDPOINT_MODE",
                "AWS_USE_DUALSTACK_ENDPOINT", "AWS_USE_FIPS_ENDPOINT",
                "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "SOCKS_PROXY")
        val PROPERTY_OVERRIDES = setOf(
                "aws.profile", "aws.configfile", "aws.sharedcredentialsfile",
                "aws.s3useuseast1regionalendpoint", "aws.accountidendpointmode", "aws.usedualstackendpoint", "aws.usefipsendpoint",
                "http.proxyhost", "http.proxyport", "http.proxyuser", "http.proxypassword",
                "https.proxyhost", "https.proxyport", "https.proxyuser", "https.proxypassword",
                "socksproxyhost", "socksproxyport", "proxyhost", "proxyport")
    }
}
