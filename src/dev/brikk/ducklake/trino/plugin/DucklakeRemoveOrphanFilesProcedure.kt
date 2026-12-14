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

import com.google.inject.Inject
import com.google.inject.Provider
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeCleanupLimits
import dev.brikk.ducklake.catalog.DucklakeFileKind
import dev.brikk.ducklake.catalog.DucklakeScheduledFileReference
import dev.brikk.ducklake.trino.plugin.DucklakeFilePathIdentity.Key
import dev.brikk.ducklake.trino.plugin.DucklakeFilePathIdentity.OrphanKey
import dev.brikk.ducklake.trino.plugin.DucklakeLocalPathIdentity.Existing
import dev.brikk.ducklake.trino.plugin.DucklakeLocalPathIdentity.Missing
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.DEFAULT_RETENTION
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.authorizedSystemProcedure
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkCatalogMaintenanceAuthorization
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.parseRetention
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.requireSchemaForTable
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.resolveCleanupFilePath
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.resolveCleanupReference
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.resolveCleanupScope
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.resolveSchema
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.resolveTable
import dev.brikk.ducklake.trino.plugin.DucklakeStorageLocations.Budget
import io.airlift.log.Logger
import io.airlift.slice.Slices.utf8Slice
import io.airlift.units.Duration
import io.trino.filesystem.FileEntry
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.local.LocalFileSystem
import io.trino.filesystem.manager.FileSystemConfig
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT
import io.trino.spi.StandardErrorCode.USER_CANCELED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.procedure.Procedure
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.VarcharType.VARCHAR
import jakarta.annotation.PreDestroy
import java.io.FileNotFoundException
import java.io.IOException
import java.nio.file.DirectoryIteratorException
import java.nio.file.DirectoryStream
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.time.Instant
import java.util.Locale
import java.util.Optional
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Implements `CALL <catalog>.system.remove_orphan_files(schema_name => ..., table_name => ...,
 * retention_threshold => '7d', dry_run => false)` — deletes files under the target data path(s)
 * that **no catalog row references** and that are **older than the retention threshold**. Orphans
 * are the residue of failed/aborted commits (a data file written, then the catalog commit lost).
 *
 * Scope by argument presence (the more you supply, the narrower):
 *  - `schema_name` + `table_name` → one table's data path.
 *  - `schema_name` only → every table in the schema; scans the schema's data directory.
 *  - neither → the whole catalog; scans the warehouse root. The known set is the UNION of every
 *      catalog-referenced file, so residue from a **failed CREATE TABLE** (no catalog
 *      row, so no per-table sweep could name it) is reclaimed, and one table's live files are never
 *      mistaken for another's orphans. (Tables with a custom absolute `location` outside the
 *      scanned root are covered by a table-scoped call — the wide scan only walks the root tree.)
 *
 * Safety (see dev-docs/DESIGN-maintenance.md):
 *  - Within a single pinned [DucklakeCatalog.readSession], captures the catalog head snapshot,
 *    resolves the bounded global root ([DucklakeCatalog.getCleanupDataPath]), and pages through
 *    all retained data/delete references ([DucklakeCatalog.listRetainedFileReferencePage]) plus
 *    all scheduled-deletion queue entries including young and undated rows
 *    ([DucklakeCatalog.listScheduledFileReferencePage]).
 *  - Verifies the sweeping catalog's bounded owner history before using relative references
 *    and again before deletion. The latest owner row cannot resolve a moved historical location.
 *  - S3 listing and deletion must use the same verified, unmapped native route with an
 *    explicit fixed endpoint and no inherited routing overrides.
 *  - Checks registered sibling connectors' warehouse, retained ownership and scheduled file paths
 *    before enumeration and again afterward under a registration lock held through deletion.
 *    The final check also compares the file keys of native local candidates and their ancestors
 *    to protect sibling-owned files and directories reached through aliases. Ancestor checks are
 *    bounded, and sibling location checks have their own page, item, and path-size budgets.
 *  - Aggregate traversal across retained data/delete references, scheduled references, and listed
 *    filesystem entries is bounded by `ducklake.cleanup.max-reference-files` (paged in chunks of
 *    `ducklake.cleanup.batch-size`), and resolved path lengths and aggregate resolved path sizes
 *    are bounded before any deletion occurs. Enumeration validates every entry within bounds even
 *    after reaching [MAX_ORPHANS_PER_CALL] so budget exhaustion or late invalid entries abort with
 *    zero deletions (no partial prefix).
 *  - Native Trino `LocalFileIterator` (Trino 483/484) eagerly walks and sorts the entire directory
 *    tree before returning. For positively identified built-in native-local filesystems (an exact
 *    [LocalFileSystem], or [DefaultDucklakeFileSystemFactory] verified against Trino's built-in
 *    `FileSystemModule` factory stack), enumeration derives the root from [LocalFileSystem.toFilePath],
 *    checks [TrinoFileSystem.directoryExists], and streams lazily via [Files.newDirectoryStream]
 *    while charging every entry and path (including directories and vanished entries) before stat,
 *    rejecting literal backslashes and any symbolic links under the root (even pointing within
 *    root). The sweep requires verified local backing filesystems for native paths, refuses
 *    mounted subtrees and mounts at or below the native sweep root, and rechecks mount
 *    information before deletion. Unknown local wrappers fail closed without invoking eager
 *    `LocalFileIterator`.
 *  - Refuses active DuckLake writes on the coordinator before listing and under the same
 *    exclusive lock used to admit writes before deleting. Unknown commit outcomes latch refusal.
 *  - Before live deletion, rechecks a fresh catalog head snapshot and aborts with
 *    [TRANSACTION_CONFLICT] if the head advanced during enumeration (closing the window where an
 *    already-aged file was committed via `add_files` while listing). This is not a cross-engine
 *    physical lease: concurrent aged-file imports must still be excluded operationally.
 *  - Checks thread interruption and connector shutdown before each catalog page, during FS
 *    enumeration, and before live deletion, aborting with [USER_CANCELED] and zero deletions.
 *    Trino 483/484 `CallTask` does not deliver `KILL QUERY` cancellation to running procedures.
 *  - **Type-scoped, not a blind diff**: only recognizably DuckLake-written files are deleted (see
 *    [isDucklakeManagedResidue]), inspecting actual path segments (never URI authority/bucket).
 *  - `dry_run => true` performs all ownership, namespace, enumeration, and budget checks without
 *    deleting files. Directory shells are retained.
 *
 * `.db` is deliberately NOT eligible: DuckDB supports placing the metadata catalog under
 * `data_path`, and a `ducklake-*.db` catalog must never be mistaken for an orphan data file.
 */
class DucklakeRemoveOrphanFilesProcedure internal constructor(
        private val catalog: DucklakeCatalog,
        private val fileSystemFactory: DucklakeFileSystemFactory,
        private val config: DucklakeConfig,
        private val pathIdentity: DucklakeFilePathIdentity,
        private val fileSystemConfig: FileSystemConfig,
        private val storageRootHandle: DucklakeCatalogStorageRootHandle,
        private val options: EnumerationOptions = EnumerationOptions(),
) : Provider<Procedure> {
    @Inject
    constructor(
            catalog: DucklakeCatalog,
            fileSystemFactory: DucklakeFileSystemFactory,
            config: DucklakeConfig,
            pathIdentity: DucklakeFilePathIdentity,
            fileSystemConfig: FileSystemConfig,
            storageRootHandle: DucklakeCatalogStorageRootHandle,
    ) : this(catalog, fileSystemFactory, config, pathIdentity, fileSystemConfig, storageRootHandle, EnumerationOptions())

    internal constructor(
            catalog: DucklakeCatalog,
            fileSystemFactory: DucklakeFileSystemFactory,
            config: DucklakeConfig,
            pathIdentity: DucklakeFilePathIdentity,
            fileSystemConfig: FileSystemConfig,
            options: EnumerationOptions = EnumerationOptions(),
            localRootOverride: Path? = null,
            ownerHistoryCheckOverride: ((String?, Long, Budget) -> Unit)? = null,
    ) : this(
            catalog,
            fileSystemFactory,
            config,
            pathIdentity,
            fileSystemConfig,
            DucklakeCatalogStorageRootHandle.standaloneForTesting(
                    catalog = catalog,
                    config = config,
                    fileSystemConfig = fileSystemConfig,
                    fileSystemFactory = fileSystemFactory,
                    localRootOverride = localRootOverride,
                    ownerHistoryCheckOverride = ownerHistoryCheckOverride),
            options)

    private val minRetention: Duration = config.getRemoveOrphanFilesMinRetention()
    private val storageRootOwnership: DucklakeOrphanStorageRootOwnership =
            config.getRemoveOrphanFilesStorageRootOwnership()
    private val configuredDataPath: String? = config.getDataPath()
    private val batchSize = config.getCleanupBatchSize().also {
        require(it in 1..DucklakeCleanupLimits.MAX_BATCH_SIZE) { "Invalid cleanup batch size" }
    }
    private val maxReferenceFiles = config.getCleanupMaxReferenceFiles().also {
        require(it in 1..10_000_000L) { "Invalid cleanup reference-file limit" }
    }
    private val cancelled = AtomicBoolean(false)

    init {
        require(options.maxResolvedPathChars > 0) { "Invalid resolved path-size budget" }
    }

    @PreDestroy
    fun shutdown() {
        cancelled.set(true)
    }

    override fun get(): Procedure =
        authorizedSystemProcedure(
                "remove_orphan_files",
                listOf(
                        // schema_name / table_name are OPTIONAL: the more you supply, the narrower
                        // the scope — table (both) → schema (schema only) → catalog-wide (neither).
                        Procedure.Argument("SCHEMA_NAME", VARCHAR, false, null),
                        Procedure.Argument("TABLE_NAME", VARCHAR, false, null),
                        Procedure.Argument("RETENTION_THRESHOLD", VARCHAR, false, utf8Slice(DEFAULT_RETENTION)),
                        Procedure.Argument("DRY_RUN", BOOLEAN, false, false)),
                this,
                "removeOrphanFiles",
                String::class.java,
                String::class.java,
                String::class.java,
                java.lang.Boolean.TYPE)

    @Suppress("unused") // invoked via MethodHandle
    fun removeOrphanFiles(
            session: ConnectorSession,
            accessControl: ConnectorAccessControl,
            schemaName: String?,
            tableName: String?,
            retentionThreshold: String?,
            dryRun: Boolean,
    ) {
        checkCatalogMaintenanceAuthorization(session, accessControl, "remove_orphan_files", config)
        requireDedicatedStorageRootOwnership()
        requireSchemaForTable(schemaName, tableName)
        val retention = parseRetention(retentionThreshold, minRetention, "ducklake.remove-orphan-files.min-retention",
                "refusing to delete recently-written files")
        checkNotCancelled()
        val cutoff: Instant = Instant.now().minusMillis(retention.toMillis())

        val isolationBudget = Budget(
                batchSize, maxReferenceFiles, options.maxResolvedPathChars, ::checkNotCancelled)
        val plan = storageRootHandle.withSharedStorageAccess {
            storageRootHandle.requireWriteQuiescence()
            planKnownOwnership(session, schemaName, tableName, isolationBudget)
        }
        requireVerifiedS3SweepRoute(plan.scanRoot)
        val fileSystem: TrinoFileSystem = fileSystemFactory.create(session)
        val batch = findOrphans(session, fileSystem, plan, cutoff)
        storageRootHandle.withExclusiveStorageAccess {
            checkNotCancelled()
            storageRootHandle.requireWriteQuiescence()
            val directoryKeys = pathIdentity.candidateDirectoryKeys(batch.localParents) {
                checkNotCancelled()
                plan.budget.chargePath(requireBoundedPath(it.toString()))
            }
            // Catalogs may mount and sibling locations may change while the filesystem is listed.
            storageRootHandle.validateOrphanSweepIsolation(
                    plan.catalogRoot, plan.scanRoot, session.identity, isolationBudget, batch.localFiles + directoryKeys,
                    plan::verifyLocalBacking)
            applyBatch(fileSystem, plan, batch, dryRun)
        }
    }

    private fun requireVerifiedS3SweepRoute(scanRoot: String) {
        val scheme = Location.of(scanRoot).scheme().orElse("")
        if (!DucklakeS3BucketIdentity.isS3Scheme(scheme)) return

        storageRootHandle.requireStaticS3Configuration()
        val fixedRoute = options.s3FactoryCheckOverride?.invoke()
                ?: ((fileSystemFactory as? DefaultDucklakeFileSystemFactory)?.hasSingleNativeS3Route() == true)
        if (scheme != scheme.lowercase(Locale.ENGLISH) || !fixedRoute) {
            DucklakeStorageRootRegistry.failIsolation("S3 orphan sweeps require a verified native single-endpoint route")
        }
    }

    private fun requireDedicatedStorageRootOwnership() {
        if (storageRootOwnership != DucklakeOrphanStorageRootOwnership.DEDICATED) {
            throw TrinoException(
                    NOT_SUPPORTED,
                    "remove_orphan_files is disabled by default because orphan deletion requires dedicated " +
                            "non-overlapping storage-root ownership; set " +
                            "ducklake.remove-orphan-files.storage-root-ownership=dedicated only when no other " +
                            "catalog or external writer shares this catalog's storage root")
        }
    }

    private fun planKnownOwnership(
            session: ConnectorSession,
            schemaName: String?,
            tableName: String?,
            isolationBudget: Budget,
    ): OwnershipPlan = catalog.queryReadSession(session.queryId) {
        checkNotCancelled()
        DucklakeEncryptedCatalogGuard.requireUnencrypted(catalog)
        val snapshotId = catalog.currentSnapshotId
        val root = catalog.getCleanupDataPath() ?: configuredDataPath
        if (root != null && root.length > DucklakeCleanupLimits.MAX_PATH_LENGTH) {
            throw TrinoException(GENERIC_USER_ERROR,
                    "remove_orphan_files data_path exceeds the path-length limit; no files were deleted")
        }
        val (scanRoot, scopeLabel) = resolveScanScope(schemaName, tableName, snapshotId, root)
        if (scanRoot.isNullOrBlank()) {
            throw TrinoException(GENERIC_USER_ERROR,
                    "remove_orphan_files cannot resolve a bounded scan path; no files were deleted")
        }
        val mounts = lazy(LazyThreadSafetyMode.NONE) { options.localMountTable.snapshot(::checkNotCancelled) }
        storageRootHandle.validateOrphanSweepIsolation(root, scanRoot, session.identity, isolationBudget) {
            mounts.value.requireVerifiedBacking(it)
        }
        // Keep owner-history work bounded separately from the retained-file and listing budgets.
        val historyBudget = Budget(
                batchSize, MAX_OWNER_HISTORY_VERSIONS, DEFAULT_MAX_RESOLVED_PATH_CHARS, ::checkNotCancelled)
        storageRootHandle.verifyOwnHistory(root, snapshotId, historyBudget)
        val localRoot = lazy(LazyThreadSafetyMode.NONE) { storageRootHandle.localRootForComparison(session.identity) }
        val known = KnownOwnership()
        val budget = TraversalBudget(maxReferenceFiles, options.maxResolvedPathChars)
        val rootKey = cleanupKey(scanRoot, localRoot, budget) { mounts.value.requireVerifiedBacking(it) }.path
        val plan = OwnershipPlan(snapshotId, root, scanRoot, rootKey, scopeLabel, localRoot, known, budget, mounts, historyBudget)
        collectRetainedReferences(plan)
        collectScheduledReferences(plan)
        plan
    }

    private fun resolveScanScope(
            schemaName: String?,
            tableName: String?,
            snapshotId: Long,
            root: String?,
    ): Pair<String?, String> =
        when {
            !schemaName.isNullOrEmpty() && !tableName.isNullOrEmpty() -> {
                val (schema, table) = resolveTable(catalog, schemaName, tableName, snapshotId)
                val schemaPath = resolveCleanupScope(schema.path, schema.pathIsRelative, root)
                resolveCleanupScope(table.path, table.pathIsRelative, schemaPath) to "table $schemaName.$tableName"
            }
            !schemaName.isNullOrEmpty() -> {
                val schema = resolveSchema(catalog, schemaName, snapshotId)
                resolveCleanupScope(schema.path, schema.pathIsRelative, root) to "schema $schemaName"
            }
            else -> root to "catalog"
        }

    private fun collectRetainedReferences(plan: OwnershipPlan) {
        val budget = plan.budget
        for (kind in DucklakeFileKind.entries) {
            var afterId: Long? = null
            while (true) {
                checkNotCancelled()
                val remaining = budget.remainingItems()
                val limit = minOf(batchSize.toLong(), remaining + 1).toInt()
                val page = catalog.listRetainedFileReferencePage(kind, afterId, limit)
                checkPageBounds(page.size, limit, remaining, "$kind reference")
                for (reference in page) {
                    val key = cleanupKey(
                            resolveCleanupReference(reference.pathRef, plan.catalogRoot), plan.localRoot, budget,
                            plan::verifyLocalBacking)
                    // One representative suffices: opaque namespaces cannot mix with any other.
                    pathIdentity.validateNamespaces(listOf(plan.rootKey, key.path))
                    plan.known.add(key)
                }
                budget.chargeItems(page.size)
                if (page.size < limit) break
                val nextAfterId = page.last().fileId
                if (afterId != null && nextAfterId <= afterId) {
                    throw TrinoException(GENERIC_INTERNAL_ERROR,
                            "remove_orphan_files $kind reference cursor did not advance; no files were deleted")
                }
                afterId = nextAfterId
            }
        }
    }

    private fun collectScheduledReferences(plan: OwnershipPlan) {
        val budget = plan.budget
        var after: DucklakeScheduledFileReference? = null
        while (true) {
            checkNotCancelled()
            val remaining = budget.remainingItems()
            val limit = minOf(batchSize.toLong(), remaining + 1).toInt()
            val page = catalog.listScheduledFileReferencePage(after, limit)
            checkPageBounds(page.size, limit, remaining, "scheduled reference")
            for (reference in page) {
                val resolved = resolveCleanupFilePath(reference.path, reference.pathIsRelative, plan.catalogRoot)
                val key = cleanupKey(resolved, plan.localRoot, budget, plan::verifyLocalBacking)
                pathIdentity.validateNamespaces(listOf(plan.rootKey, key.path))
                plan.known.add(key)
            }
            budget.chargeItems(page.size)
            if (page.size < limit) break
            val nextAfter = page.last()
            if (nextAfter == after) {
                throw TrinoException(GENERIC_INTERNAL_ERROR,
                        "remove_orphan_files scheduled reference cursor did not advance; no files were deleted")
            }
            after = nextAfter
        }
    }

    private fun checkPageBounds(pageSize: Int, limit: Int, remaining: Long, label: String) {
        if (pageSize > limit) {
            throw TrinoException(GENERIC_INTERNAL_ERROR,
                    "remove_orphan_files received an oversized $label page; no files were deleted")
        }
        if (pageSize > remaining) {
            throw budgetExceeded()
        }
    }

    private fun applyBatch(
            fileSystem: TrinoFileSystem,
            plan: OwnershipPlan,
            batch: OrphanBatch,
            dryRun: Boolean,
    ) {
        checkNotCancelled()
        val orphans = batch.orphans
        val more = if (batch.limitReached) "; limit reached, repeat the call to continue" else ""
        if (!dryRun && orphans.isNotEmpty()) {
            // An aged file committed via add_files during enumeration cannot be deleted from a stale snapshot.
            val currentSnapshotId = catalog.currentSnapshotId
            if (currentSnapshotId != plan.snapshotId) {
                throw TrinoException(TRANSACTION_CONFLICT,
                        "remove_orphan_files aborted because catalog snapshot advanced from ${plan.snapshotId} " +
                                "to $currentSnapshotId during sweep; no files were deleted")
            }
        }
        storageRootHandle.verifyOwnHistory(plan.catalogRoot, plan.snapshotId, plan.historyBudget)
        if (plan.mounts.isInitialized()) {
            options.localMountTable.verifyUnchanged(plan.mounts.value, batch.nativeSweepRoot, ::checkNotCancelled)
        }
        requireVerifiedS3SweepRoute(plan.scanRoot)
        if (orphans.isEmpty()) {
            log.info("remove_orphan_files: no orphans for %s", plan.scopeLabel)
            return
        }
        if (dryRun) {
            log.info("remove_orphan_files (dry_run): %d orphan file(s) for %s would be deleted%s: %s",
                    orphans.size, plan.scopeLabel, more, orphans)
            return
        }
        checkNotCancelled()
        try {
            fileSystem.deleteFiles(orphans)
        }
        catch (e: IOException) {
            throw TrinoException(GENERIC_INTERNAL_ERROR,
                    "Failed to delete orphan files for ${plan.scopeLabel}: ${e.message}", e)
        }
        log.info("remove_orphan_files: deleted %d orphan file(s) for %s%s", orphans.size, plan.scopeLabel, more)
    }

    /**
     * Lists [plan.scanRoot] under the remaining aggregate traversal and path-size budgets and
     * keeps up to [MAX_ORPHANS_PER_CALL] deletable orphans. Every listed entry within bounds is
     * validated even after the deletion cap is reached so budget exhaustion or late invalid entries
     * abort with zero deletions.
     */
    private fun findOrphans(
            session: ConnectorSession,
            fileSystem: TrinoFileSystem,
            plan: OwnershipPlan,
            cutoff: Instant,
    ): OrphanBatch {
        checkNotCancelled()
        val scanLocation = Location.of(plan.scanRoot)
        val scheme = scanLocation.scheme().orElse("")
        if (!scheme.equals("local", ignoreCase = true) && !scheme.equals("file", ignoreCase = true)) {
            return enumerateViaFileIterator(fileSystem, scanLocation, plan, cutoff)
        }
        val nativeLocal = resolveVerifiedNativeLocal(session, fileSystem, scheme)
        if (nativeLocal != null) {
            return enumerateLocalDirectoryBounded(fileSystem, localRootFrom(nativeLocal), scanLocation, plan, cutoff)
        }
        if (options.allowCustomLocalIterator && fileSystemConfig.isLocalEnabled) {
            return enumerateViaFileIterator(fileSystem, scanLocation, plan, cutoff)
        }
        throw TrinoException(NOT_SUPPORTED,
                "remove_orphan_files has no bounded enumeration route for local/file location ${plan.scanRoot}; " +
                        "no files were deleted")
    }

    private fun resolveVerifiedNativeLocal(
            session: ConnectorSession,
            fileSystem: TrinoFileSystem,
            scheme: String,
    ): LocalFileSystem? {
        if (fileSystem.javaClass == LocalFileSystem::class.java) {
            return fileSystem as LocalFileSystem
        }
        if (fileSystemFactory is DefaultDucklakeFileSystemFactory) {
            return fileSystemFactory.verifiedNativeLocalFileSystem(session.identity, scheme)
        }
        return null
    }

    private fun localRootFrom(fileSystem: LocalFileSystem): Path =
        checkNotNull(fileSystem.toFilePath(Location.of("local:///__ducklake_root_probe__")).parent) {
            "LocalFileSystem probe path had no parent root"
        }

    private fun enumerateViaFileIterator(
            fileSystem: TrinoFileSystem,
            scanLocation: Location,
            plan: OwnershipPlan,
            cutoff: Instant,
    ): OrphanBatch {
        val collector = OrphanCollector(plan, cutoff)
        var entriesSeen = false
        try {
            val files = fileSystem.listFiles(scanLocation)
            while (files.hasNext()) {
                // Even if next() fails, the iterator already observed a non-empty root.
                entriesSeen = true
                checkNotCancelled()
                if (!plan.budget.tryConsumeItem()) {
                    throw budgetExceeded()
                }
                collector.inspect(files.next())
            }
        }
        catch (e: IOException) {
            if (isProvenMissingRoot(fileSystem, scanLocation, e, entriesSeen)) {
                // A missing data path (table never written, or already cleaned) means no orphans.
                log.info("remove_orphan_files: %s does not exist (%s) — treating as no orphans",
                        plan.scanRoot, e.message)
                return OrphanBatch(emptyList(), false)
            }
            throw listFailure(plan.scopeLabel, e)
        }
        return collector.toBatch()
    }

    /**
     * Lazy, streaming directory enumeration for positively identified Trino [LocalFileSystem]
     * roots, avoiding Trino 483/484 `LocalFileIterator`'s eager full-tree walk and sort. Honors
     * Trino's exact path mapping and `directoryExists` wrapper path, charges every enumerated entry
     * and path (including directories and vanished entries) before stat I/O, and fails closed on
     * literal backslashes or any symbolic link under the root (even pointing inside the root).
     */
    private fun enumerateLocalDirectoryBounded(
            fileSystem: TrinoFileSystem,
            localRoot: Path,
            scanLocation: Location,
            plan: OwnershipPlan,
            cutoff: Instant,
    ): OrphanBatch {
        val collector = OrphanCollector(plan, cutoff)
        val stack = ArrayDeque<LocalDirFrame>()
        try {
            val normalizedRoot = localRoot.toAbsolutePath().normalize()
            val target = resolveLocalDirectoryPath(normalizedRoot, scanLocation)
            // Fail closed on any intermediate/leaf symlink before trusting directoryExists or walking.
            rejectSymlinksUnderRoot(normalizedRoot, target, scanLocation)
            val realRoot = normalizedRoot.toRealPath()
            val realSweepRoot = realRoot.resolve(normalizedRoot.relativize(target))
            plan.mounts.value.requireSweepRoot(realSweepRoot)
            if (!fileSystem.directoryExists(scanLocation).orElse(true) || !validateLocalTarget(target, realSweepRoot)) {
                return OrphanBatch(emptyList(), false)
            }
            val context = LocalWalkContext(normalizedRoot, realRoot, plan, collector, stack)
            val rootStream = Files.newDirectoryStream(target)
            stack.addLast(LocalDirFrame(rootStream, rootStream.iterator(), 0))
            while (stack.isNotEmpty()) {
                checkNotCancelled()
                val frame = stack.last()
                if (!frame.iterator.hasNext()) {
                    stack.removeLast().stream.close()
                    continue
                }
                visitLocalChild(frame.iterator.next(), frame.depth, context)
            }
            return collector.toBatch().copy(nativeSweepRoot = realSweepRoot)
        }
        catch (e: DirectoryIteratorException) {
            throw listFailure(plan.scopeLabel, e)
        }
        catch (e: IOException) {
            throw listFailure(plan.scopeLabel, e)
        }
        finally {
            while (stack.isNotEmpty()) {
                runCatching { stack.removeLast().stream.close() }
            }
        }
    }

    private fun rejectSymlinksUnderRoot(normalizedRoot: Path, target: Path, scanLocation: Location) {
        val relative = normalizedRoot.relativize(target)
        var current = normalizedRoot
        for (segment in relative) {
            if (segment.toString().isEmpty()) continue
            current = current.resolve(segment)
            if (!Files.exists(current, LinkOption.NOFOLLOW_LINKS)) {
                return
            }
            if (Files.isSymbolicLink(current)) {
                throw symlinkUnsupported(scanLocation.toString())
            }
        }
    }

    private fun validateLocalTarget(target: Path, realSweepRoot: Path): Boolean {
        if (!Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
            return false
        }
        if (!Files.isDirectory(target, LinkOption.NOFOLLOW_LINKS)) {
            throw IOException("Native local scan target is not a directory: $target")
        }
        if (target.toRealPath() != realSweepRoot) {
            throw symlinkUnsupported(target.toString())
        }
        return true
    }

    private fun visitLocalChild(child: Path, parentDepth: Int, context: LocalWalkContext) {
        if (!child.startsWith(context.normalizedRoot)) {
            throw IOException("Entry is not inside of filesystem root")
        }
        // Charge every enumerated entry and its path (including directories and entries that vanish
        // before stat) before performing attribute I/O.
        context.plan.budget.consumeItem()
        val rawRelative = context.normalizedRoot.relativize(child).toString()
        val entryPath = validateAndChargeLocalEntryPath(rawRelative, context.plan.budget)
        val attrs = readAttributesOrVanished(child) ?: return
        if (attrs.isSymbolicLink) {
            throw symlinkUnsupported(entryPath)
        }
        if (attrs.isDirectory) {
            pushLocalDirectory(child, rawRelative, parentDepth + 1, context)
            return
        }
        if (attrs.isRegularFile) {
            val location = Location.of(entryPath)
            val entry = FileEntry(location, attrs.size(), attrs.lastModifiedTime().toInstant(), Optional.empty())
            context.collector.inspectPrecharged(entry, entryPath)
        }
    }

    private fun validateAndChargeLocalEntryPath(rawRelative: String, budget: TraversalBudget): String {
        if (rawRelative.contains('\\')) {
            throw TrinoException(NOT_SUPPORTED,
                    "DuckLake maintenance cannot safely compare local paths containing backslashes; " +
                            "no files were deleted")
        }
        val entryPath = requireBoundedPath("local:///$rawRelative")
        budget.chargePath(entryPath)
        return entryPath
    }

    private fun readAttributesOrVanished(child: Path): BasicFileAttributes? =
        try {
            Files.readAttributes(child, BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS)
        }
        catch (_: NoSuchFileException) {
            null
        }

    private fun pushLocalDirectory(directory: Path, rawRelative: String, depth: Int, context: LocalWalkContext) {
        if (depth > MAX_LOCAL_DIRECTORY_DEPTH) {
            throw TrinoException(GENERIC_USER_ERROR,
                    "remove_orphan_files exceeded local directory depth limit ($MAX_LOCAL_DIRECTORY_DEPTH); " +
                            "no files were deleted")
        }
        val expectedRealDir = context.realRoot.resolve(rawRelative).normalize()
        if (directory.toRealPath() != expectedRealDir) {
            throw symlinkUnsupported("local:///$rawRelative")
        }
        val childStream = Files.newDirectoryStream(directory)
        context.stack.addLast(LocalDirFrame(childStream, childStream.iterator(), depth))
    }

    private fun symlinkUnsupported(path: String): TrinoException =
        TrinoException(NOT_SUPPORTED,
                "DuckLake maintenance cannot safely traverse symbolic links under the local root ($path); " +
                        "no files were deleted")

    private fun listFailure(scopeLabel: String, cause: Exception): TrinoException =
        TrinoException(GENERIC_INTERNAL_ERROR,
                "Failed to list files for $scopeLabel; no files were deleted: ${cause.message}", cause)

    private fun resolveLocalDirectoryPath(normalizedRoot: Path, location: Location): Path {
        val scheme = location.scheme().orElse("")
        require(scheme == "local" || scheme == "file") { "Only 'local' and 'file' scheme is supported: $location" }
        require(location.userInfo().isEmpty) { "Local location cannot contain user info: $location" }
        require(location.host().isEmpty) { "Local location cannot contain a host: $location" }
        require(location.port().isEmpty) { "Local location cannot contain a port: $location" }
        require(Files.isDirectory(normalizedRoot)) { "Local filesystem root is not a directory: $normalizedRoot" }
        val target = normalizedRoot.resolve(location.path()).normalize()
        require(target.startsWith(normalizedRoot)) { "Location references data outside of the root: $location" }
        return target
    }

    private inner class OrphanCollector(
            private val plan: OwnershipPlan,
            private val cutoff: Instant,
    ) {
        private val orphans = mutableListOf<Location>()
        private val localFiles = mutableSetOf<Existing>()
        private val localParents = mutableSetOf<Path>()
        private var limitReached = false

        fun inspect(entry: FileEntry) {
            val entryPath = entry.location().toString()
            val boundedPath = requireBoundedPath(entryPath)
            plan.budget.chargePath(boundedPath)
            inspectPrecharged(entry, boundedPath)
        }

        fun inspectPrecharged(entry: FileEntry, boundedPath: String) {
            val key = pathIdentity.orphanKey(boundedPath, plan.localRoot)
            chargeCanonicalPath(boundedPath, key, plan.budget)
            pathIdentity.validateListing(plan.rootKey, key.path)
            if (isDucklakeManagedResidue(entry.location()) && entry.lastModified().isBefore(cutoff) &&
                    !plan.known.protects(key)) {
                if (orphans.size < MAX_ORPHANS_PER_CALL) {
                    orphans.add(entry.location())
                    key.local?.let { local ->
                        localFiles.add(local.identity as Existing)
                        localParents.add(checkNotNull(local.realPath.parent) { "Deletion candidate has no parent directory" })
                    }
                }
                else {
                    limitReached = true
                }
            }
        }

        fun toBatch(): OrphanBatch = OrphanBatch(orphans, limitReached, localFiles, localParents)
    }

    private fun isProvenMissingRoot(
            fileSystem: TrinoFileSystem,
            rootLocation: Location,
            error: IOException,
            entriesSeen: Boolean,
    ): Boolean {
        if (entriesSeen || !isNotFoundException(error)) {
            return false
        }
        return try {
            fileSystem.directoryExists(rootLocation).map { exists -> !exists }.orElse(false)
        }
        catch (probeError: IOException) {
            error.addSuppressed(probeError)
            false
        }
    }

    private fun isNotFoundException(error: IOException): Boolean =
            error is FileNotFoundException || error is NoSuchFileException

    private inner class KnownOwnership {
        private val paths = mutableSetOf<Key>()
        private val files = mutableSetOf<Existing>()
        private val directories = mutableSetOf<Existing>()
        private val missing = mutableSetOf<Missing>()

        fun add(key: OrphanKey) {
            paths.add(key.path)
            when (val identity = key.local?.identity) {
                is Existing -> if (identity.directory) directories.add(identity) else files.add(identity)
                is Missing -> missing.add(identity)
                null -> Unit
            }
        }

        fun protects(key: OrphanKey): Boolean {
            if (key.path in paths || isInsideKnownDirectory(key.path, paths)) return true
            val local = key.local ?: return false
            // A vanished listing entry is never a deletion candidate.
            return when (val identity = local.identity) {
                is Missing -> true
                is Existing -> identity in files || identity in directories ||
                        pathIdentity.hasOwnedLocalAncestor(local, directories, missing)
            }
        }
    }

    /**
     * Whether some known path is a directory ancestor of [key], i.e. `key.isUnder(known.directoryPrefix())`,
     * found by probing each ancestor of [key] (with and without its trailing slash) in [knownPaths].
     */
    private fun isInsideKnownDirectory(key: Key, knownPaths: Set<Key>): Boolean {
        if (Key(key.namespace, "") in knownPaths) {
            return true
        }
        val path = key.path
        var slash = path.indexOf('/')
        while (slash >= 0) {
            if (Key(key.namespace, path.substring(0, slash)) in knownPaths ||
                    Key(key.namespace, path.substring(0, slash + 1)) in knownPaths) {
                return true
            }
            slash = path.indexOf('/', slash + 1)
        }
        return false
    }

    private fun cleanupKey(
            path: String?,
            localRoot: Lazy<Path?>,
            budget: TraversalBudget,
            verifyLocalBacking: (Path) -> Unit,
    ): OrphanKey {
        val bounded = requireBoundedPath(path)
        budget.chargePath(bounded)
        return pathIdentity.orphanKey(bounded, localRoot).also {
            chargeCanonicalPath(bounded, it, budget)
            it.local?.realPath?.let(verifyLocalBacking)
        }
    }

    private fun chargeCanonicalPath(path: String, key: OrphanKey, budget: TraversalBudget) {
        requireBoundedPath(key.path.path)
        val suffixLength = (key.local?.identity as? Missing)?.suffix?.length ?: 0
        budget.chargePathChars(maxOf(0, key.path.path.length - path.length) + suffixLength)
    }

    private fun requireBoundedPath(path: String?): String {
        if (path == null || path.length > DucklakeCleanupLimits.MAX_PATH_LENGTH) {
            throw TrinoException(GENERIC_USER_ERROR,
                    "remove_orphan_files cannot resolve a bounded file path; no files were deleted")
        }
        return path
    }

    private fun checkNotCancelled() {
        if (Thread.currentThread().isInterrupted || cancelled.get()) {
            throw TrinoException(USER_CANCELED, "remove_orphan_files was cancelled; no files were deleted")
        }
    }

    private fun budgetExceeded(): TrinoException =
        TrinoException(GENERIC_USER_ERROR,
                "remove_orphan_files exceeded ducklake.cleanup.max-reference-files=$maxReferenceFiles; no files were deleted")

    internal data class EnumerationOptions(
            val maxResolvedPathChars: Long = DEFAULT_MAX_RESOLVED_PATH_CHARS,
            val allowCustomLocalIterator: Boolean = false,
            val localMountTable: DucklakeLocalMountTable = DucklakeLocalMountTable(),
            val s3FactoryCheckOverride: (() -> Boolean)? = null,
    )

    private class LocalDirFrame(
            val stream: DirectoryStream<Path>,
            val iterator: Iterator<Path>,
            val depth: Int,
    )

    private class LocalWalkContext(
            val normalizedRoot: Path,
            val realRoot: Path,
            val plan: OwnershipPlan,
            val collector: OrphanCollector,
            val stack: ArrayDeque<LocalDirFrame>,
    )

    private class TraversalBudget(
            private val maxItems: Long,
            private val maxResolvedPathChars: Long,
    ) {
        private var traversedItems: Long = 0L
        private var resolvedPathChars: Long = 0L

        fun remainingItems(): Long = maxItems - traversedItems

        fun chargeItems(count: Int) {
            traversedItems += count
        }

        fun consumeItem() {
            if (traversedItems >= maxItems) {
                throw TrinoException(GENERIC_USER_ERROR,
                        "remove_orphan_files exceeded ducklake.cleanup.max-reference-files=$maxItems; " +
                                "no files were deleted")
            }
            traversedItems++
        }

        fun tryConsumeItem(): Boolean {
            if (traversedItems >= maxItems) return false
            traversedItems++
            return true
        }

        fun chargePath(path: String) = chargePathChars(path.length)

        fun chargePathChars(length: Int) {
            if (length > maxResolvedPathChars - resolvedPathChars) {
                throw TrinoException(GENERIC_USER_ERROR,
                        "remove_orphan_files exceeded resolved path-size budget ($maxResolvedPathChars chars); " +
                                "no files were deleted")
            }
            resolvedPathChars += length
        }
    }

    private data class OwnershipPlan(
            val snapshotId: Long,
            val catalogRoot: String?,
            val scanRoot: String,
            val rootKey: Key,
            val scopeLabel: String,
            val localRoot: Lazy<Path?>,
            val known: KnownOwnership,
            val budget: TraversalBudget,
            val mounts: Lazy<DucklakeLocalMountTable.Snapshot>,
            val historyBudget: Budget,
    ) {
        fun verifyLocalBacking(path: Path) = mounts.value.requireVerifiedBacking(path)
    }

    private data class OrphanBatch(
            val orphans: List<Location>,
            val limitReached: Boolean,
            val localFiles: Set<Existing> = emptySet(),
            val localParents: Set<Path> = emptySet(),
            val nativeSweepRoot: Path? = null,
    )

    companion object {
        private val log: Logger = Logger.get(DucklakeRemoveOrphanFilesProcedure::class.java)

        /** Bounds the in-memory orphan list and the deletion work of one call. */
        internal const val MAX_ORPHANS_PER_CALL: Int = 10_000

        /** Aggregate resolved path character budget (~128 MiB UTF-16) across catalog and FS traversal. */
        internal const val DEFAULT_MAX_RESOLVED_PATH_CHARS: Long = 64L * 1024 * 1024

        /** Aggregate schema and table version rows across the two sweeping-catalog checks. */
        private const val MAX_OWNER_HISTORY_VERSIONS = 100_000L

        /** Bounds local directory nesting depth during lazy streaming traversal. */
        internal const val MAX_LOCAL_DIRECTORY_DEPTH: Int = 64

        private const val DUCKLAKE_FILE_PREFIX: String = "ducklake-"
        private const val LANCE_DATASET_SUFFIX: String = ".lance"
        private val MANAGED_FILE_EXTENSIONS: List<String> = listOf(".parquet", ".puffin", ".vortex")

        /**
         * Whether [location] is a file a DuckLake writer could have produced as data or delete-file
         * residue — the only files `remove_orphan_files` may delete. Uses [Location.path] segments
         * only (never URI scheme, bucket, or authority):
         *
         *  - A **single data/delete file**: basename starts with `ducklake-` and ends with a
         *    managed extension (`.parquet`, `.puffin`, legacy `.vortex`).
         *  - A **Lance dataset member**: an ancestor directory segment (not the authority and not
         *    a bare filename) starts with `ducklake-` and ends with `.lance`.
         */
        internal fun isDucklakeManagedResidue(location: Location): Boolean {
            val relativePath = location.path()
            val lastSlash = relativePath.lastIndexOf('/')
            val basename = if (lastSlash >= 0) relativePath.substring(lastSlash + 1) else relativePath
            if (basename.startsWith(DUCKLAKE_FILE_PREFIX) &&
                    MANAGED_FILE_EXTENSIONS.any { basename.endsWith(it, ignoreCase = true) }) {
                return true
            }
            if (lastSlash <= 0) {
                return false
            }
            val ancestorPath = relativePath.substring(0, lastSlash)
            return ancestorPath.split('/').any { segment ->
                segment.startsWith(DUCKLAKE_FILE_PREFIX) && segment.endsWith(LANCE_DATASET_SUFFIX, ignoreCase = true)
            }
        }
    }
}
