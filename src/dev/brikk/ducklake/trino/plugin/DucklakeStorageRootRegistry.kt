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
import dev.brikk.ducklake.catalog.DucklakeCleanupLimits
import dev.brikk.ducklake.catalog.DucklakePostCommitException
import dev.brikk.ducklake.trino.plugin.DucklakeLocalPathIdentity.Existing
import dev.brikk.ducklake.trino.plugin.DucklakeLocalPathIdentity.Resolved
import dev.brikk.ducklake.trino.plugin.DucklakeStorageLocations.Budget
import io.trino.filesystem.Location
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT
import io.trino.spi.StandardErrorCode.USER_CANCELED
import io.trino.spi.TrinoException
import io.trino.spi.security.ConnectorIdentity
import java.io.IOException
import java.net.URI
import java.nio.file.Path
import java.util.Locale
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.locks.ReentrantReadWriteLock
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
    private val registrationsLock = ReentrantReadWriteLock(true)
    private val catalogsByNode = mutableMapOf<String, MutableMap<UUID, RegisteredCatalogRoot>>()
    private val activeWrites = mutableMapOf<String, MutableMap<UUID, Long>>()

    // One latch per coordinator, not one retained lease per failure. Do not clear it when a
    // connector is dropped: another catalog could sweep the same storage after re-registration.
    private val uncertainWrites = ConcurrentHashMap.newKeySet<String>()

    internal fun <T> withExclusiveStorageAccess(action: () -> T): T = registrationsLock.writeLock().withLock(action)

    internal fun <T> withSharedStorageAccess(action: () -> T): T {
        val lock = registrationsLock.readLock()
        try {
            lock.lockInterruptibly()
        }
        catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            throw TrinoException(USER_CANCELED, "Interrupted while waiting for DuckLake storage access", e)
        }
        try {
            return action()
        }
        finally {
            lock.unlock()
        }
    }

    internal fun register(entry: RegisteredCatalogRoot) {
        withExclusiveStorageAccess {
            catalogsByNode.getOrPut(entry.nodeId) { linkedMapOf() }[entry.registrationId] = entry
        }
    }

    internal fun unregister(entry: RegisteredCatalogRoot) {
        withExclusiveStorageAccess {
            val writes = activeWrites[entry.nodeId]
            if (writes?.remove(entry.registrationId) != null) {
                uncertainWrites.add(entry.nodeId)
                if (writes.isEmpty()) activeWrites.remove(entry.nodeId)
            }
            val nodeMap = catalogsByNode[entry.nodeId] ?: return@withExclusiveStorageAccess
            nodeMap.remove(entry.registrationId, entry)
            if (nodeMap.isEmpty()) {
                catalogsByNode.remove(entry.nodeId)
            }
        }
    }

    internal fun beginWrite(entry: RegisteredCatalogRoot) {
        withExclusiveStorageAccess {
            check(catalogsByNode[entry.nodeId]?.get(entry.registrationId) == entry) { "DuckLake connector is no longer registered" }
            val writes = activeWrites.getOrPut(entry.nodeId) { mutableMapOf() }
            writes.merge(entry.registrationId, 1L, Long::plus)
        }
    }

    internal fun endWrite(entry: RegisteredCatalogRoot) {
        withExclusiveStorageAccess {
            val writes = activeWrites[entry.nodeId] ?: return@withExclusiveStorageAccess
            writes.computeIfPresent(entry.registrationId) { _, count -> (count - 1).takeIf { it > 0 } }
            if (writes.isEmpty()) activeWrites.remove(entry.nodeId)
        }
    }

    @Suppress("TooGenericExceptionCaught") // A thrown error during publication can leave its commit outcome unknown.
    internal fun observeWriteOutcome(nodeId: String, action: () -> Unit) {
        try {
            action()
        }
        catch (failure: Throwable) {
            if (failure !is DucklakePostCommitException && !DucklakeOutputLifecycle.isDefiniteUnpublishedCatalogFailure(failure)) {
                uncertainWrites.add(nodeId)
            }
            throw failure
        }
    }

    internal fun requireWriteQuiescence(nodeId: String) {
        withSharedStorageAccess {
            if (nodeId in uncertainWrites) {
                failIsolation("a DuckLake write has an unknown outcome on this coordinator")
            }
            if (activeWrites[nodeId]?.isNotEmpty() == true) {
                throw TrinoException(TRANSACTION_CONFLICT,
                        "remove_orphan_files refused because a DuckLake write is active on this coordinator; no files were deleted")
            }
        }
    }

    internal fun validateIsolation(
            nodeId: String,
            selfCatalogName: String,
            selfRegistrationId: UUID,
            selfCatalogRootRaw: String?,
            selfScanRootRaw: String?,
            selfContext: () -> StorageRootContext,
            budget: Budget = Budget(DucklakeCleanupLimits.MAX_BATCH_SIZE, 1000, 1_000_000) {},
            deletionPathKeys: Set<Existing> = emptySet(),
            verifyLocalBacking: (Path) -> Unit = {},
    ) = withSharedStorageAccess {
        val context by lazy(LazyThreadSafetyMode.NONE, selfContext)
        val selfCatalogRoot = canonicalizeRoot(selfCatalogRootRaw, "catalog '$selfCatalogName' data_path") { context }
        val selfScanRoot = canonicalizeRoot(selfScanRootRaw, "catalog '$selfCatalogName' scan root") { context }
        selfCatalogRoot.local?.realPath?.let(verifyLocalBacking)
        selfScanRoot.local?.realPath?.let(verifyLocalBacking)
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
                siblingRoot.local?.realPath?.let(verifyLocalBacking)
                val localIdentity = siblingRoot.local?.identity
                if (selfCatalogRoot.overlaps(siblingRoot) ||
                        (localIdentity is Existing && localIdentity in deletionPathKeys)) {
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
            val context by lazy(LazyThreadSafetyMode.NONE, sibling.contextSupplier)
            sibling.visitRoots(budget) { raw ->
                budget.chargePath(raw)
                checkRoot(canonicalizeRoot(raw, "sibling catalog '${sibling.catalogName}' location") { context })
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

    internal data class CanonicalRoot(
            val namespace: String,
            val path: String,
            val local: Resolved? = null,
            val interoperableBucket: String? = null,
    ) {
        fun overlaps(other: CanonicalRoot): Boolean {
            // S3 and GCS routes can reach the same bucket through an interoperability endpoint.
            val couldShareBucket = interoperableBucket != null && interoperableBucket == other.interoperableBucket
            if (namespace != other.namespace && !couldShareBucket) {
                return false
            }
            val sameLocalObject = local != null && local.identity == other.local?.identity
            return sameLocalObject || containsPath(other.path) || other.containsPath(path)
        }

        fun isEqualOrUnder(ancestor: CanonicalRoot): Boolean =
            namespace == ancestor.namespace && ancestor.containsPath(path)

        private fun containsPath(child: String): Boolean =
            path.isEmpty() || child == path || child.startsWith("$path/")
    }

    internal data class StorageRootContext(
            val fileSystemConfig: FileSystemConfig,
            val localRootPath: Path? = null,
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
                return StorageRootContext(
                        fileSystemConfig = fileSystemConfig,
                        localRootPath = verifiedLocalRoot,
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
        private fun canonicalizeRoot(
                rawRoot: String?,
                label: String,
                context: () -> StorageRootContext,
        ): CanonicalRoot {
            val location = parseRoot(rawRoot, label)
            val scheme = rootScheme(location)
            return when (scheme) {
                "s3", "s3a", "s3n" -> canonicalizeS3(location, label)
                "local", "file" -> canonicalizeNativeLocal(location, context(), label)
                "" -> unsupportedUnqualifiedRoot(label)
                "gs" -> canonicalizeGcs(location, label)
                "abfs", "abfss", "wasb", "wasbs" -> canonicalizeAzure(location, label)
                "hdfs" -> unsupportedHdfsRoot(label)
                "memory" -> canonicalizeMemory(location, label)
                else -> failIsolation("unsupported storage root scheme '$scheme' for $label")
            }
        }

        internal fun checkConfiguredRoot(rawRoot: String, catalogName: String) {
            val label = "catalog '$catalogName' configured data_path"
            val location = parseRoot(rawRoot, label)
            when (rootScheme(location)) {
                "" -> unsupportedUnqualifiedRoot(label)
                "hdfs" -> unsupportedHdfsRoot(label)
                "s3", "s3a", "s3n" -> DucklakeS3BucketIdentity.requirePlainBucket(location)
            }
        }

        private fun parseRoot(rawRoot: String?, label: String): Location {
            if (rawRoot.isNullOrBlank() || rawRoot.length > DucklakeCleanupLimits.MAX_PATH_LENGTH) {
                failIsolation("cannot resolve a bounded storage root for $label")
            }
            if (rawRoot.contains('\\')) {
                failIsolation("storage root for $label contains backslashes")
            }
            DucklakeS3BucketIdentity.rejectArn(rawRoot)
            return try {
                Location.of(rawRoot)
            }
            catch (e: IllegalArgumentException) {
                failIsolation("storage root for $label is not a valid location", e)
            }
        }

        private fun rootScheme(location: Location): String = location.scheme().orElse("").lowercase(Locale.ENGLISH)

        private fun canonicalizeS3(location: Location, label: String): CanonicalRoot {
            val bucket = DucklakeS3BucketIdentity.requirePlainBucket(location).lowercase(Locale.ENGLISH)
            val cleanPath = cleanCanonicalRelativePath(location.path(), label)
            return CanonicalRoot("s3:$bucket", cleanPath, interoperableBucket = bucket)
        }

        private fun canonicalizeNativeLocal(
                location: Location,
                context: StorageRootContext,
                label: String,
        ): CanonicalRoot {
            val scheme = location.scheme().orElseThrow()
            if (scheme != "local" && scheme != "file") {
                failIsolation("local/file storage root for $label requires a lowercase scheme for verified routing")
            }
            if (!context.fileSystemConfig.isLocalEnabled) {
                failIsolation("local/file storage root for $label requires a verified native local filesystem")
            }
            requireNoLocalAuthority(location, label)
            val baseRoot = requireVerifiedLocalBaseRoot(context, label)
            val cleanPath = cleanCanonicalRelativePath(location.path(), label)
            return canonicalHostLocal(baseRoot, cleanPath, label)
        }

        // Native Trino local filesystems require an explicit scheme. Bare paths use Hadoop's
        // default route, which can come from classpath resources outside the catalog properties.
        private fun unsupportedUnqualifiedRoot(label: String): Nothing =
            failIsolation("unqualified storage root for $label has no verified filesystem; use an explicit storage URI")

        private fun canonicalizeGcs(location: Location, label: String): CanonicalRoot {
            val bucket = requireBucketHost(location, "GCS", label)
            val cleanPath = cleanCanonicalRelativePath(location.path(), label)
            return CanonicalRoot("gs:$bucket", cleanPath, interoperableBucket = bucket)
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
            val cleanPath = cleanCanonicalRelativePath(location.path(), label)
            return CanonicalRoot("azure:$container@$account", cleanPath)
        }

        private fun unsupportedHdfsRoot(label: String): Nothing =
            failIsolation(
                    "HDFS storage roots are unsupported for $label because namespace and inode identity cannot be verified")

        private fun canonicalizeMemory(location: Location, label: String): CanonicalRoot {
            if (location.userInfo().isPresent || location.host().isPresent || location.port().isPresent) {
                failIsolation("invalid memory storage root authority for $label")
            }
            val cleanPath = cleanCanonicalRelativePath(location.path(), label)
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
                label: String,
        ): String {
            if (raw.contains('\\') || raw.contains("//")) {
                failIsolation("noncanonical path separators in storage root for $label")
            }
            if (raw.startsWith('/')) {
                failIsolation("noncanonical leading separator in storage root for $label")
            }
            val trimmed = raw.removeSuffix("/")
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
            val canonical = try {
                DucklakeLocalPathIdentity.NATIVE.resolve(baseRoot, cleanRelativePath)
            }
            catch (e: IOException) {
                failIsolation("cannot resolve canonical local path for $label: ${e.message}", e)
            }
            catch (e: IllegalArgumentException) {
                failIsolation("invalid canonical local path for $label: ${e.message}", e)
            }
            catch (e: SecurityException) {
                failIsolation("cannot inspect canonical local path for $label: ${e.message}", e)
            }
            return CanonicalRoot("host-local", canonical.path, canonical)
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
        catalog: DucklakeCatalog,
        config: DucklakeConfig,
        private val catalogConfig: Map<String, String>,
        private val fileSystemConfig: FileSystemConfig,
        private val fileSystemFactory: DucklakeFileSystemFactory,
        private val localRootOverride: Path? = null,
        ownerHistoryCheckOverride: ((String?, Long, Budget) -> Unit)? = null,
        private val s3RouteEnvironment: DucklakeS3RouteEnvironment = DucklakeS3RouteEnvironment(),
) {
    private val configuredDataPath = config.getDataPath()
    private val s3RouteVerification = config.getRemoveOrphanFilesS3RouteVerification()
    // The native client is long-lived. Removing an inherited override after startup does
    // not prove that the already-created client was never configured with that override.
    private val initialS3RouteProblem = if (s3RouteVerification == DucklakeOrphanS3RouteVerification.ISOLATED) {
        s3RouteEnvironment.unverifiedReason()
    }
    else {
        null
    }
    private val registrationId = UUID.randomUUID()
    private val storageLocations = DucklakeStorageLocations(catalog, config)
    private val ownerHistoryCheck = ownerHistoryCheckOverride ?: storageLocations::verifyOwnerHistory
    private val entry = DucklakeStorageRootRegistry.RegisteredCatalogRoot(
            nodeId = nodeId,
            catalogName = catalogName,
            registrationId = registrationId,
            visitRoots = storageLocations::visitRoots,
            contextSupplier = { resolveContext(ConnectorIdentity.ofUser("ducklake-storage-root-check")) })

    fun register() = registry.register(entry)

    fun unregister() = registry.unregister(entry)

    internal fun <T> withExclusiveStorageAccess(action: () -> T): T = registry.withExclusiveStorageAccess(action)

    internal fun <T> withSharedStorageAccess(action: () -> T): T = registry.withSharedStorageAccess(action)

    internal fun newWriteActivity(): DucklakeWriteActivity = DucklakeWriteActivity(this)

    internal fun beginWriteActivity() = registry.beginWrite(entry)

    internal fun endWriteActivity() = registry.endWrite(entry)

    internal fun observeWriteOutcome(action: () -> Unit) = registry.observeWriteOutcome(nodeId, action)

    internal fun requireWriteQuiescence() = registry.requireWriteQuiescence(nodeId)

    internal fun requireStaticS3Configuration() {
        if (s3RouteVerification != DucklakeOrphanS3RouteVerification.ISOLATED) {
            DucklakeStorageRootRegistry.failIsolation("S3 orphan sweep route is unverified; " +
                    "ducklake.remove-orphan-files.s3-route-verification=isolated requires operator attestation")
        }
        val securityMapping = catalogConfig.any { (name, value) ->
            name.startsWith("s3.security-mapping.") &&
                    (name != "s3.security-mapping.enabled" || !value.equals("false", ignoreCase = true))
        }
        if (securityMapping) {
            DucklakeStorageRootRegistry.failIsolation("S3 security mapping can route listing and deletion to different endpoints")
        }
        if (catalogConfig["s3.cross-region-access"]?.equals("false", ignoreCase = true) == false ||
                "s3.http-proxy" in catalogConfig) {
            DucklakeStorageRootRegistry.failIsolation("S3 cross-region access and proxy routing cannot prove a single endpoint")
        }
        val endpoint = catalogConfig["s3.endpoint"]?.takeIf { it.isNotBlank() }
                ?: DucklakeStorageRootRegistry.failIsolation("S3 orphan sweeps require an explicit s3.endpoint")
        verifyFixedS3Endpoint(endpoint)
        val problem = initialS3RouteProblem ?: s3RouteEnvironment.unverifiedReason()
        if (problem != null) {
            DucklakeStorageRootRegistry.failIsolation("S3 orphan sweep route is unverified: $problem")
        }
    }

    private fun verifyFixedS3Endpoint(raw: String) {
        val endpoint = try {
            URI.create(raw)
        }
        catch (e: IllegalArgumentException) {
            DucklakeStorageRootRegistry.failIsolation("invalid S3 endpoint URI", e)
        }
        val hostEndpoint = endpoint.scheme in setOf("http", "https") && endpoint.host != null && endpoint.rawUserInfo == null
        val plainPath = endpoint.rawPath.isNullOrEmpty() || endpoint.rawPath == "/"
        val pathOverride = !plainPath || endpoint.rawQuery != null || endpoint.rawFragment != null
        if (!hostEndpoint || pathOverride) {
            DucklakeStorageRootRegistry.failIsolation("S3 orphan sweeps require a fixed endpoint without a path override")
        }
    }

    @Suppress("TooGenericExceptionCaught") // A metadata read or path resolution failure must abort the sweep.
    internal fun verifyOwnHistory(root: String?, snapshotId: Long, budget: Budget) {
        try {
            ownerHistoryCheck(root, snapshotId, budget)
        }
        catch (e: TrinoException) {
            throw e
        }
        catch (e: Exception) {
            DucklakeStorageRootRegistry.failIsolation("cannot verify owner history for catalog '$catalogName': ${e.message}", e)
        }
    }

    internal fun validateOrphanSweepIsolation(
            catalogRootRaw: String?,
            scanRootRaw: String?,
            identity: ConnectorIdentity,
            budget: Budget,
            deletionPathKeys: Set<Existing> = emptySet(),
            verifyLocalBacking: (Path) -> Unit,
    ) {
        configuredDataPath?.takeIf { it.isNotBlank() }?.let {
            DucklakeStorageRootRegistry.checkConfiguredRoot(it, catalogName)
        }
        registry.validateIsolation(
                nodeId = nodeId,
                selfCatalogName = catalogName,
                selfRegistrationId = registrationId,
                selfCatalogRootRaw = catalogRootRaw,
                selfScanRootRaw = scanRootRaw,
                selfContext = { resolveContext(identity) },
                budget = budget,
                deletionPathKeys = deletionPathKeys,
                verifyLocalBacking = verifyLocalBacking)
    }

    private fun resolveContext(identity: ConnectorIdentity): DucklakeStorageRootRegistry.StorageRootContext {
        return DucklakeStorageRootRegistry.StorageRootContext.fromCatalogConfig(
                catalogConfig = catalogConfig,
                fileSystemConfig = fileSystemConfig,
                verifiedLocalRoot = localRootForComparison(identity))
    }

    internal fun localRootForComparison(identity: ConnectorIdentity): Path? =
        resolveVerifiedLocalRoot(identity) ?: localRootOverride

    private fun resolveVerifiedLocalRoot(identity: ConnectorIdentity): Path? {
        if (!fileSystemConfig.isLocalEnabled) {
            return null
        }
        val factory = fileSystemFactory as? DefaultDucklakeFileSystemFactory ?: return null
        val localFs = factory.verifiedNativeLocalFileSystem(identity, "local") ?: return null
        val fileFs = factory.verifiedNativeLocalFileSystem(identity, "file") ?: return null
        val localRoot = localFs.toFilePath(Location.of("local:///__ducklake_root_probe__")).parent
        val fileRoot = fileFs.toFilePath(Location.of("file:///__ducklake_root_probe__")).parent
        return localRoot.takeIf { it == fileRoot }
    }

    companion object {
        internal fun standaloneForTesting(
                catalog: DucklakeCatalog,
                config: DucklakeConfig,
                fileSystemConfig: FileSystemConfig,
                fileSystemFactory: DucklakeFileSystemFactory,
                localRootOverride: Path? = null,
                catalogConfig: Map<String, String> = emptyMap(),
                registry: DucklakeStorageRootRegistry = DucklakeStorageRootRegistry(),
                nodeId: String = "standalone-test-node",
                catalogName: String = "ducklake",
                ownerHistoryCheckOverride: ((String?, Long, Budget) -> Unit)? = null,
        ): DucklakeCatalogStorageRootHandle =
            DucklakeCatalogStorageRootHandle(
                    registry = registry,
                    nodeId = nodeId,
                    catalogName = catalogName,
                    catalog = catalog,
                    config = config,
                    catalogConfig = catalogConfig,
                    fileSystemConfig = fileSystemConfig,
                    fileSystemFactory = fileSystemFactory,
                    localRootOverride = localRootOverride,
                    ownerHistoryCheckOverride = ownerHistoryCheckOverride)
    }
}
