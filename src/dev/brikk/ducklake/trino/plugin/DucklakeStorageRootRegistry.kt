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

import dev.brikk.ducklake.catalog.DucklakeCleanupLimits
import dev.brikk.ducklake.trino.plugin.DucklakeSiblingStorageLocations.Budget
import io.trino.filesystem.Location
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.security.ConnectorIdentity
import java.io.IOException
import java.net.URI
import java.nio.file.Files
import java.nio.file.Path
import java.util.Locale
import java.util.UUID
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/**
 * Tracks DuckLake catalogs mounted on each Trino server node within a [DucklakeConnectorFactory]
 * so `system.remove_orphan_files` can validate canonical storage-root non-overlap against every
 * discoverable sibling DuckLake catalog on the same server before listing or deleting files.
 *
 * This cannot observe non-DuckLake Trino catalogs or external engines (DuckDB, Spark, etc.) —
 * operators must still guarantee external root exclusivity before setting
 * `ducklake.remove-orphan-files.storage-root-ownership=dedicated`.
 */
class DucklakeStorageRootRegistry {
    private val registrationsLock = ReentrantLock(true)
    private val catalogsByNode = mutableMapOf<String, MutableMap<UUID, RegisteredCatalogRoot>>()

    internal fun <T> withStableRegistrations(action: () -> T): T = registrationsLock.withLock(action)

    internal fun register(entry: RegisteredCatalogRoot) {
        withStableRegistrations {
            catalogsByNode.getOrPut(entry.nodeId) { linkedMapOf() }[entry.registrationId] = entry
        }
    }

    internal fun unregister(entry: RegisteredCatalogRoot) {
        withStableRegistrations {
            val nodeMap = catalogsByNode[entry.nodeId] ?: return@withStableRegistrations
            nodeMap.remove(entry.registrationId, entry)
            if (nodeMap.isEmpty()) {
                catalogsByNode.remove(entry.nodeId)
            }
        }
    }

    internal fun validateIsolation(
            nodeId: String,
            selfCatalogName: String,
            selfRegistrationId: UUID,
            selfCatalogRootRaw: String?,
            selfScanRootRaw: String?,
            selfContext: StorageRootContext,
            budget: Budget = Budget(DucklakeCleanupLimits.MAX_BATCH_SIZE, 1000, 1_000_000) {},
    ) = withStableRegistrations {
        val selfCatalogRoot = canonicalizeRoot(selfCatalogRootRaw, selfContext, "catalog '$selfCatalogName' data_path")
        val selfScanRoot = canonicalizeRoot(selfScanRootRaw, selfContext, "catalog '$selfCatalogName' scan root")
        if (!selfScanRoot.isEqualOrUnder(selfCatalogRoot)) {
            failIsolation(
                    "scan root '$selfScanRootRaw' is outside catalog '$selfCatalogName' dedicated storage root " +
                            "'$selfCatalogRootRaw'; cannot establish dedicated storage-root isolation")
        }
        val siblings = catalogsByNode[nodeId]?.values.orEmpty()
        for (sibling in siblings) {
            if (sibling.registrationId == selfRegistrationId) {
                continue
            }
            budget.consumeItem()
            visitSiblingRoots(sibling, budget) { siblingRoot ->
                // The scan root is already proven to be under the catalog root.
                if (selfCatalogRoot.mayOverlap(siblingRoot)) {
                    failIsolation(
                            "catalog '$selfCatalogName' storage root potentially overlaps DuckLake catalog " +
                                    "'${sibling.catalogName}' on this Trino server; refusing remove_orphan_files")
                }
            }
        }
    }

    private fun visitSiblingRoots(
            sibling: RegisteredCatalogRoot,
            budget: Budget,
            checkRoot: (CanonicalRoot) -> Unit,
    ) {
        @Suppress("TooGenericExceptionCaught") // Any sibling catalog lookup failure must fail closed.
        try {
            val context = sibling.contextSupplier()
            sibling.visitRoots(budget) { raw ->
                budget.chargePath(raw)
                checkRoot(canonicalizeRoot(raw, context, "sibling catalog '${sibling.catalogName}' location"))
            }
        }
        catch (e: TrinoException) {
            throw e
        }
        catch (e: Exception) {
            failIsolation(
                    "cannot verify storage root of sibling DuckLake catalog '${sibling.catalogName}' " +
                            "on this Trino server; refusing remove_orphan_files",
                    e)
        }
    }

    internal data class CanonicalRoot(val namespace: String, val path: String) {
        fun mayOverlap(other: CanonicalRoot): Boolean {
            // HDFS authorities identify endpoints, not clusters. Different hosts or ports can
            // reach the same namespace, so only disjoint paths can prove isolation.
            val bothHdfs = namespace.startsWith("hdfs:") && other.namespace.startsWith("hdfs:")
            if (namespace != other.namespace && !bothHdfs) {
                return false
            }
            if (path.isEmpty() || other.path.isEmpty()) {
                return true
            }
            return path == other.path ||
                    path.startsWith("${other.path}/") ||
                    other.path.startsWith("$path/")
        }

        fun isEqualOrUnder(ancestor: CanonicalRoot): Boolean {
            if (namespace != ancestor.namespace) {
                return false
            }
            if (ancestor.path.isEmpty()) {
                return true
            }
            return path == ancestor.path || path.startsWith("${ancestor.path}/")
        }
    }

    internal data class StorageRootContext(
            val fileSystemConfig: FileSystemConfig,
            val localRootPath: Path? = null,
            val hasHadoopConfigResources: Boolean = false,
            val localRootConflict: Boolean = false,
    ) {
        companion object {
            fun fromCatalogConfig(
                    catalogConfig: Map<String, String>,
                    fileSystemConfig: FileSystemConfig,
                    verifiedLocalRoot: Path? = null,
            ): StorageRootContext {
                var invalidConfiguredLocal = false
                val configuredLocal = catalogConfig["local.location"]
                        ?.takeIf { it.isNotBlank() }
                        ?.let { raw ->
                            try {
                                Path.of(raw)
                            }
                            catch (_: IllegalArgumentException) {
                                invalidConfiguredLocal = true
                                null
                            }
                        }
                val conflict = invalidConfiguredLocal || (configuredLocal != null && verifiedLocalRoot != null &&
                        configuredLocal.toAbsolutePath().normalize() != verifiedLocalRoot.toAbsolutePath().normalize())
                val hasHadoopResources = catalogConfig.any { (key, value) ->
                    value.isNotBlank() && (
                            key == "hive.config.resources" ||
                                    key == "hadoop.config.resources" ||
                                    key.endsWith(".config.resources"))
                }
                return StorageRootContext(
                        fileSystemConfig = fileSystemConfig,
                        localRootPath = verifiedLocalRoot ?: configuredLocal,
                        hasHadoopConfigResources = hasHadoopResources,
                        localRootConflict = conflict)
            }
        }
    }

    internal data class RegisteredCatalogRoot(
            val nodeId: String,
            val catalogName: String,
            val registrationId: UUID,
            val visitRoots: (Budget, (String) -> Unit) -> Unit,
            val contextSupplier: () -> StorageRootContext,
    )

    companion object {
        internal fun canonicalizeRoot(
                rawRoot: String?,
                context: StorageRootContext,
                label: String,
        ): CanonicalRoot {
            if (rawRoot.isNullOrBlank() || rawRoot.length > DucklakeCleanupLimits.MAX_PATH_LENGTH) {
                failIsolation("cannot resolve a bounded storage root for $label")
            }
            if (rawRoot.contains('\\')) {
                failIsolation("storage root for $label contains backslashes")
            }
            val location = try {
                Location.of(rawRoot)
            }
            catch (e: IllegalArgumentException) {
                failIsolation("storage root for $label is not a valid location", e)
            }
            val scheme = location.scheme().orElse("").lowercase(Locale.ENGLISH)
            return when (scheme) {
                "s3", "s3a", "s3n" -> canonicalizeS3(location, label)
                "local" -> canonicalizeNativeLocal(location, context, label)
                "file" -> canonicalizeFile(location, context, label)
                "" -> canonicalizeBarePath(rawRoot, context, label)
                "gs" -> canonicalizeGcs(location, label)
                "abfs", "abfss", "wasb", "wasbs" -> canonicalizeAzure(location, label)
                "hdfs" -> canonicalizeHdfs(location, context, label)
                "memory" -> canonicalizeMemory(location, label)
                else -> failIsolation("unsupported storage root scheme '$scheme' for $label")
            }
        }

        private fun canonicalizeS3(location: Location, label: String): CanonicalRoot {
            val bucket = requireBucketHost(location, "S3", label)
            val cleanPath = cleanCanonicalRelativePath(location.path(), allowLeadingSlash = false, label = label)
            return CanonicalRoot("s3:$bucket", cleanPath)
        }

        private fun canonicalizeNativeLocal(
                location: Location,
                context: StorageRootContext,
                label: String,
        ): CanonicalRoot {
            if (!context.fileSystemConfig.isLocalEnabled) {
                failIsolation("local scheme requires fs.local.enabled=true for $label")
            }
            requireNoLocalAuthority(location, label)
            val baseRoot = requireVerifiedLocalBaseRoot(context, label)
            val cleanPath = cleanCanonicalRelativePath(location.path(), allowLeadingSlash = false, label = label)
            return canonicalHostLocal(baseRoot, cleanPath, label)
        }

        private fun canonicalizeFile(
                location: Location,
                context: StorageRootContext,
                label: String,
        ): CanonicalRoot {
            requireNoLocalAuthority(location, label)
            val cleanPath = cleanCanonicalRelativePath(location.path(), allowLeadingSlash = false, label = label)
            if (context.fileSystemConfig.isLocalEnabled) {
                val baseRoot = requireVerifiedLocalBaseRoot(context, label)
                return canonicalHostLocal(baseRoot, cleanPath, label)
            }
            if (!context.fileSystemConfig.isHadoopEnabled) {
                failIsolation("file scheme has no verified local or Hadoop filesystem for $label")
            }
            return canonicalHostLocal(Path.of("/"), cleanPath, label)
        }

        private fun canonicalizeBarePath(
                rawRoot: String,
                context: StorageRootContext,
                label: String,
        ): CanonicalRoot {
            if (!context.fileSystemConfig.isHadoopEnabled) {
                failIsolation("unqualified storage root has no verified filesystem for $label")
            }
            if (context.hasHadoopConfigResources) {
                failIsolation(
                        "unqualified storage root with Hadoop config resources has an unverifiable default filesystem for $label")
            }
            if (!rawRoot.startsWith('/')) {
                failIsolation("relative storage root cannot establish isolation for $label")
            }
            val cleanPath = cleanCanonicalRelativePath(rawRoot, allowLeadingSlash = true, label = label)
            return canonicalHostLocal(Path.of("/"), cleanPath, label)
        }

        private fun canonicalizeGcs(location: Location, label: String): CanonicalRoot {
            val bucket = requireBucketHost(location, "GCS", label)
            val cleanPath = cleanCanonicalRelativePath(location.path(), allowLeadingSlash = false, label = label)
            return CanonicalRoot("gs:$bucket", cleanPath)
        }

        private fun canonicalizeAzure(location: Location, label: String): CanonicalRoot {
            if (location.port().isPresent) {
                failIsolation("invalid Azure storage root authority for $label")
            }
            val container = location.userInfo().orElse("").trim().lowercase(Locale.ENGLISH)
            val host = location.host().orElse("").trim().lowercase(Locale.ENGLISH)
            if (container.isEmpty() || host.isEmpty()) {
                failIsolation("invalid Azure storage root authority for $label")
            }
            val account = host.substringBefore(".dfs.").substringBefore(".blob.")
            val cleanPath = cleanCanonicalRelativePath(location.path(), allowLeadingSlash = false, label = label)
            return CanonicalRoot("azure:$container@$account", cleanPath)
        }

        private fun canonicalizeHdfs(
                location: Location,
                context: StorageRootContext,
                label: String,
        ): CanonicalRoot {
            if (!context.fileSystemConfig.isHadoopEnabled || context.hasHadoopConfigResources) {
                failIsolation("cannot verify the effective HDFS authority for $label")
            }
            val uri = try {
                URI.create(location.toString())
            }
            catch (e: IllegalArgumentException) {
                failIsolation("invalid HDFS storage root URI for $label", e)
            }
            if (uri.rawQuery != null || uri.rawFragment != null || uri.userInfo != null) {
                failIsolation("HDFS storage root cannot contain a query, fragment, or user info for $label")
            }
            val host = uri.host?.lowercase(Locale.ENGLISH)?.removeSuffix(".")
            // Hadoop HdfsClientConfigKeys.DFS_NAMENODE_RPC_PORT_DEFAULT.
            val port = if (uri.port == -1) 8020 else uri.port
            if (host.isNullOrEmpty() || port !in 1..65535 || uri.rawAuthority.endsWith(':')) {
                failIsolation("HDFS storage root requires a valid explicit authority for $label")
            }
            val cleanPath = cleanCanonicalRelativePath(location.path(), allowLeadingSlash = false, label = label)
            return CanonicalRoot("hdfs:$host:$port", cleanPath)
        }

        private fun canonicalizeMemory(location: Location, label: String): CanonicalRoot {
            if (location.userInfo().isPresent || location.host().isPresent || location.port().isPresent) {
                failIsolation("invalid memory storage root authority for $label")
            }
            val cleanPath = cleanCanonicalRelativePath(location.path(), allowLeadingSlash = false, label = label)
            return CanonicalRoot("memory", cleanPath)
        }

        private fun requireBucketHost(location: Location, schemeLabel: String, label: String): String {
            if (location.userInfo().isPresent || location.port().isPresent) {
                failIsolation("invalid $schemeLabel storage root authority for $label")
            }
            val bucket = location.host().orElse("").trim().lowercase(Locale.ENGLISH)
            if (bucket.isEmpty()) {
                failIsolation("invalid $schemeLabel storage root authority for $label")
            }
            return bucket
        }

        private fun requireVerifiedLocalBaseRoot(context: StorageRootContext, label: String): Path {
            if (context.localRootConflict) {
                failIsolation("conflicting local filesystem root configuration for $label")
            }
            return context.localRootPath
                    ?: failIsolation("cannot determine local filesystem root for $label")
        }

        private fun requireNoLocalAuthority(location: Location, label: String) {
            if (location.userInfo().isPresent || location.host().isPresent || location.port().isPresent) {
                failIsolation("local storage root must not contain an authority, port, or user info for $label")
            }
        }

        private fun cleanCanonicalRelativePath(
                raw: String,
                allowLeadingSlash: Boolean,
                label: String,
        ): String {
            if (raw.contains('\\') || raw.contains("//")) {
                failIsolation("noncanonical path separators in storage root for $label")
            }
            val withoutLeading = if (allowLeadingSlash) raw.removePrefix("/") else raw
            if (withoutLeading.startsWith('/')) {
                failIsolation("noncanonical leading separator in storage root for $label")
            }
            val trimmed = if (withoutLeading.endsWith('/')) {
                withoutLeading.substring(0, withoutLeading.length - 1)
            }
            else {
                withoutLeading
            }
            if (trimmed.isEmpty()) {
                return ""
            }
            for (segment in trimmed.split('/')) {
                if (segment.isEmpty() || segment == "." || segment == "..") {
                    failIsolation("noncanonical path segment in storage root for $label")
                }
            }
            return trimmed
        }

        private fun canonicalHostLocal(baseRoot: Path, cleanRelativePath: String, label: String): CanonicalRoot {
            val normalizedBase = baseRoot.toAbsolutePath().normalize()
            val target = if (cleanRelativePath.isEmpty()) {
                normalizedBase
            }
            else {
                normalizedBase.resolve(cleanRelativePath).normalize()
            }
            if (!target.startsWith(normalizedBase)) {
                failIsolation("storage root escapes local base root for $label")
            }
            val realTarget = try {
                resolveRealLocalPath(target)
            }
            catch (e: IOException) {
                failIsolation("cannot resolve canonical local path for $label: ${e.message}", e)
            }
            catch (e: SecurityException) {
                failIsolation("cannot inspect canonical local path for $label: ${e.message}", e)
            }
            val fsRoot = realTarget.root ?: failIsolation("local path has no filesystem root for $label")
            val relative = fsRoot.relativize(realTarget).toString().replace('\\', '/')
            val canonicalPath = if (relative == "." || relative.isEmpty()) "" else relative.trimEnd('/')
            return CanonicalRoot("host-local", canonicalPath)
        }

        private fun resolveRealLocalPath(normalized: Path): Path {
            val missingSegments = ArrayDeque<Path>()
            var current: Path? = normalized
            while (current != null && !Files.exists(current)) {
                if (Files.isSymbolicLink(current)) {
                    throw IOException("dangling symbolic link at $current")
                }
                val fileName = current.fileName ?: break
                missingSegments.addFirst(fileName)
                current = current.parent
            }
            var resolved = if (current != null && Files.exists(current)) {
                current.toRealPath()
            }
            else {
                normalized
            }
            for (segment in missingSegments) {
                resolved = resolved.resolve(segment)
            }
            return resolved.normalize()
        }

        internal fun failIsolation(reason: String, cause: Throwable? = null): Nothing =
            throw TrinoException(
                    NOT_SUPPORTED,
                    "remove_orphan_files cannot establish dedicated non-overlapping storage-root isolation: $reason; " +
                            "no files were deleted",
                    cause)
    }
}

/**
 * Per-catalog registration and isolation validator bound into [DucklakeConnector] and
 * [DucklakeRemoveOrphanFilesProcedure].
 */
class DucklakeCatalogStorageRootHandle internal constructor(
        private val registry: DucklakeStorageRootRegistry,
        private val nodeId: String,
        private val catalogName: String,
        config: DucklakeConfig,
        private val catalogConfig: Map<String, String>,
        private val fileSystemConfig: FileSystemConfig,
        private val fileSystemFactory: DucklakeFileSystemFactory,
        private val localRootOverride: Path? = null,
) {
    private val registrationId = UUID.randomUUID()
    private val entry = DucklakeStorageRootRegistry.RegisteredCatalogRoot(
            nodeId = nodeId,
            catalogName = catalogName,
            registrationId = registrationId,
            visitRoots = DucklakeSiblingStorageLocations(config)::visitRoots,
            contextSupplier = { resolveContext(ConnectorIdentity.ofUser("ducklake-storage-root-check")) })

    fun register() = registry.register(entry)

    fun unregister() = registry.unregister(entry)

    internal fun <T> withStableRegistrations(action: () -> T): T = registry.withStableRegistrations(action)

    internal fun validateOrphanSweepIsolation(
            catalogRootRaw: String?,
            scanRootRaw: String?,
            identity: ConnectorIdentity,
            budget: Budget,
    ) {
        registry.validateIsolation(
                nodeId = nodeId,
                selfCatalogName = catalogName,
                selfRegistrationId = registrationId,
                selfCatalogRootRaw = catalogRootRaw,
                selfScanRootRaw = scanRootRaw,
                selfContext = resolveContext(identity),
                budget = budget)
    }

    private fun resolveContext(identity: ConnectorIdentity): DucklakeStorageRootRegistry.StorageRootContext {
        val verifiedLocalRoot = resolveVerifiedLocalRoot(identity) ?: localRootOverride
        return DucklakeStorageRootRegistry.StorageRootContext.fromCatalogConfig(
                catalogConfig = catalogConfig,
                fileSystemConfig = fileSystemConfig,
                verifiedLocalRoot = verifiedLocalRoot)
    }

    private fun resolveVerifiedLocalRoot(identity: ConnectorIdentity): Path? {
        if (!fileSystemConfig.isLocalEnabled) {
            return null
        }
        val factory = fileSystemFactory as? DefaultDucklakeFileSystemFactory ?: return null
        val localFs = factory.verifiedNativeLocalFileSystem(identity, "local")
                ?: factory.verifiedNativeLocalFileSystem(identity, "file")
                ?: return null
        return localFs.toFilePath(Location.of("local:///__ducklake_root_probe__")).parent
    }

    companion object {
        internal fun standaloneForTesting(
                config: DucklakeConfig,
                fileSystemConfig: FileSystemConfig,
                fileSystemFactory: DucklakeFileSystemFactory,
                localRootOverride: Path? = null,
                catalogConfig: Map<String, String> = emptyMap(),
                registry: DucklakeStorageRootRegistry = DucklakeStorageRootRegistry(),
                nodeId: String = "standalone-test-node",
                catalogName: String = "ducklake",
        ): DucklakeCatalogStorageRootHandle =
            DucklakeCatalogStorageRootHandle(
                    registry = registry,
                    nodeId = nodeId,
                    catalogName = catalogName,
                    config = config,
                    catalogConfig = catalogConfig,
                    fileSystemConfig = fileSystemConfig,
                    fileSystemFactory = fileSystemFactory,
                    localRootOverride = localRootOverride)
    }
}
