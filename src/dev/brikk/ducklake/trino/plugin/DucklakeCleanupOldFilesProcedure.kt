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
import dev.brikk.ducklake.catalog.DucklakeScheduledFileEntry
import dev.brikk.ducklake.catalog.DucklakeScheduledFileReference
import dev.brikk.ducklake.catalog.DucklakeTableFilePathRef
import dev.brikk.ducklake.trino.plugin.DucklakeFilePathIdentity.Key
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.DEFAULT_RETENTION
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.authorizedSystemProcedure
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkCatalogMaintenanceAuthorization
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.parseRetention
import io.airlift.log.Logger
import io.airlift.slice.Slices.utf8Slice
import io.airlift.units.Duration
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.procedure.Procedure
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.VarcharType.VARCHAR
import java.io.FileNotFoundException
import java.io.IOException
import java.nio.file.NoSuchFileException
import java.time.Instant
import java.util.TreeMap

/**
 * Implements `CALL <catalog>.system.cleanup_old_files(retention_threshold => '7d', dry_run =>
 * false)` — the second half of the two-phase deletion model (see dev-docs/DESIGN-maintenance.md):
 * physically deletes files that `expire_snapshots` (or a cross-engine DuckLake op) previously
 * **scheduled** into `ducklake_files_scheduled_for_deletion`, once they are older than
 * `retention_threshold` (the grace period that protects in-flight, possibly cross-engine, readers).
 * Catalog-scoped, processing one bounded batch per call. Repeat the call to drain further batches.
 *
 * `retention_threshold` defaults to 7d and is floored by `ducklake.maintenance.min-retention`.
 * Retained owners are scanned in bounded pages before any mutation. An exact remaining owner
 * cancels the obsolete queued deletion without removing storage; its eventual retirement can
 * enqueue the object again. Prefix-only overlaps are deferred for manual reconciliation.
 * `dry_run => true` performs the same checks but changes neither storage nor the queue.
 *
 * Scheduled paths written by this connector are absolute; relative ones (written by DuckLake) are
 * resolved against the catalog `data_path` ROOT, not a per-table directory.
 * This does not coordinate concurrent imports or independent engine cleanup.
 */
class DucklakeCleanupOldFilesProcedure @Inject constructor(
        private val catalog: DucklakeCatalog,
        private val fileSystemFactory: DucklakeFileSystemFactory,
        private val config: DucklakeConfig,
        private val pathIdentity: DucklakeFilePathIdentity,
) : Provider<Procedure> {
    private val minRetention: Duration = config.getMaintenanceMinRetention()
    private val configuredDataPath: String? = config.getDataPath()
    private val batchSize = config.getCleanupBatchSize().also {
        require(it in 1..DucklakeCleanupLimits.MAX_BATCH_SIZE) { "Invalid cleanup batch size" }
    }
    private val maxReferenceFiles = config.getCleanupMaxReferenceFiles().also {
        require(it in 1..10_000_000L) { "Invalid cleanup reference-file limit" }
    }

    override fun get(): Procedure =
        authorizedSystemProcedure(
                "cleanup_old_files",
                listOf(
                        Procedure.Argument("RETENTION_THRESHOLD", VARCHAR, false, utf8Slice(DEFAULT_RETENTION)),
                        Procedure.Argument("DRY_RUN", BOOLEAN, false, false)),
                this,
                "cleanupOldFiles",
                String::class.java,
                java.lang.Boolean.TYPE)

    @Suppress("unused") // invoked via MethodHandle
    fun cleanupOldFiles(
            session: ConnectorSession,
            accessControl: ConnectorAccessControl,
            retentionThreshold: String?,
            dryRun: Boolean,
    ) {
        checkCatalogMaintenanceAuthorization(session, accessControl, "cleanup_old_files", config)
        val retention = parseRetention(retentionThreshold, minRetention, "ducklake.maintenance.min-retention",
                "refusing to delete recently-scheduled files")
        val cutoff: Instant = Instant.now().minusMillis(retention.toMillis())
        var resolvedFileSystem: TrinoFileSystem? = null
        val fileSystemProvider: () -> TrinoFileSystem = {
            resolvedFileSystem ?: fileSystemFactory.create(session).also { resolvedFileSystem = it }
        }
        val plan = try {
            planCleanup(session, fileSystemProvider, cutoff)
        }
        catch (e: IOException) {
            throw TrinoException(GENERIC_INTERNAL_ERROR, "Could not plan cleanup_old_files; no files or queue entries were changed", e)
        }
        if (plan.candidates.isEmpty()) {
            log.info("cleanup_old_files: nothing scheduled past the %s grace period", retention)
            return
        }
        val protected = plan.candidates.filter { it.owned }.map { it.entry }
        val deferred = plan.candidates.count { !it.owned && it.overlaps }
        val deletable = plan.candidates.filter { !it.owned && !it.overlaps }
        if (dryRun) {
            log.info("cleanup_old_files (dry_run): %d files deletable, %d obsolete requests cancellable, %d overlaps deferred; batch_full=%s",
                    deletable.size, protected.size, deferred, plan.batchFull)
            return
        }

        // Do not leave a known-obsolete deletion request for another engine to consume later.
        catalog.removeSelectedScheduledFiles(protected)
        val fileSystem = fileSystemProvider()
        val reclaimed = mutableListOf<DucklakeScheduledFileEntry>()
        val failures = mutableListOf<DeleteFailure>()
        for (candidate in deletable) {
            try {
                if (candidate.directory) fileSystem.deleteDirectory(candidate.location)
                else fileSystem.deleteFile(candidate.location)
                reclaimed += candidate.entry
            }
            catch (e: IOException) {
                if (isReclaimedNotFound(fileSystem, candidate, e)) {
                    log.info("cleanup_old_files: %s is already absent (%s) — treating as reclaimed",
                            candidate.location, e.message)
                    reclaimed += candidate.entry
                }
                else {
                    failures += DeleteFailure(candidate.location, e)
                    log.warn(e, "cleanup_old_files: failed to delete %s — leaving its selected request scheduled",
                            candidate.location)
                }
            }
        }
        catalog.removeSelectedScheduledFiles(reclaimed)
        log.info("cleanup_old_files: reclaimed %d, cancelled %d obsolete requests, deferred %d overlaps, failed %d; batch_full=%s",
                reclaimed.size, protected.size, deferred, failures.size, plan.batchFull)
        if (deferred > 0) {
            log.warn("cleanup_old_files: overlapping or retention-protected requests remain scheduled and were deferred")
        }
        if (failures.isNotEmpty()) {
            val first = failures.first()
            val message = "cleanup_old_files failed to delete ${failures.size} of ${deletable.size} file(s) " +
                    "(reclaimed ${reclaimed.size}, cancelled ${protected.size}, deferred $deferred; " +
                    "failed entries remain scheduled). First failure at ${first.location}: ${first.cause.message}"
            val exception = TrinoException(GENERIC_INTERNAL_ERROR, message, first.cause)
            failures.drop(1).forEach { exception.addSuppressed(it.cause) }
            throw exception
        }
        if (plan.batchFull) log.info("cleanup_old_files: batch limit reached; repeat the call to process further eligible requests")
    }

    private fun isReclaimedNotFound(
            fileSystem: TrinoFileSystem,
            candidate: CleanupCandidate,
            error: IOException,
    ): Boolean {
        if (error !is FileNotFoundException && error !is NoSuchFileException) {
            return false
        }
        if (!candidate.directory) {
            return true
        }
        return try {
            fileSystem.directoryExists(candidate.location).map { exists -> !exists }.orElse(false)
        }
        catch (probeError: IOException) {
            error.addSuppressed(probeError)
            false
        }
    }

    private fun planCleanup(session: ConnectorSession, fileSystem: () -> TrinoFileSystem, cutoff: Instant): CleanupPlan =
        catalog.queryReadSession(session.queryId) {
            DucklakeEncryptedCatalogGuard.requireUnencrypted(catalog)
            val entries = catalog.listScheduledFileBatch(cutoff, batchSize)
            if (entries.isEmpty()) return@queryReadSession CleanupPlan(emptyList(), false)
            val root = catalog.getCleanupDataPath() ?: configuredDataPath
            if (root != null && root.length > DucklakeCleanupLimits.MAX_PATH_LENGTH) {
                throw TrinoException(GENERIC_USER_ERROR, "cleanup_old_files data_path exceeds the path-length limit; no files or queue entries were changed")
            }
            val fs = fileSystem()
            val candidates = entries.distinct().map { entry ->
                val path = resolveFileAbsolute(entry.path, entry.pathIsRelative, root)
                val key = cleanupKey(path)
                val location = Location.of(checkNotNull(path))
                CleanupCandidate(entry, location, key, fs.directoryExists(location).orElse(false))
            }
            pathIdentity.validateNamespaces(candidates.map { it.key })
            classifyOwners(candidates, root, cutoff)
            CleanupPlan(candidates, entries.size == batchSize)
        }

    private fun classifyOwners(candidates: List<CleanupCandidate>, root: String?, cutoff: Instant) {
        val byKey = TreeMap<Key, List<CleanupCandidate>>(compareBy({ it.namespace }, { it.path }))
        byKey.putAll(candidates.groupBy { it.key })
        val state = OwnerScanState(candidates.first().key, byKey, candidates.filter { it.directory })
        for (kind in DucklakeFileKind.entries) {
            var afterId: Long? = null
            while (true) {
                val remaining = maxReferenceFiles - state.scanned
                val limit = minOf(batchSize.toLong(), remaining + 1).toInt()
                val page = catalog.listRetainedFileReferencePage(kind, afterId, limit)
                checkReferencePageBounds(page.size, limit, remaining, "$kind reference")
                for (reference in page) {
                    val key = cleanupKey(resolveReference(reference.pathRef, root))
                    // One representative suffices: opaque namespaces cannot mix with any other.
                    pathIdentity.validateNamespaces(listOf(state.namespace, key))
                    markOwner(key, state.byKey, state.directories)
                }
                state.scanned += page.size
                if (page.size < limit) break
                afterId = page.last().fileId
            }
        }
        classifyProtectedScheduled(cutoff, root, state)
    }

    private fun classifyProtectedScheduled(cutoff: Instant, root: String?, state: OwnerScanState) {
        var after: DucklakeScheduledFileReference? = null
        while (true) {
            val remaining = maxReferenceFiles - state.scanned
            val limit = minOf(batchSize.toLong(), remaining + 1).toInt()
            val page = catalog.listProtectedScheduledFileReferencePage(cutoff, after, limit)
            checkReferencePageBounds(page.size, limit, remaining, "protected scheduled reference")
            for (reference in page) {
                val key = cleanupKey(resolveFileAbsolute(reference.path, reference.pathIsRelative, root))
                pathIdentity.validateNamespaces(listOf(state.namespace, key))
                markProtectedScheduledOverlap(key, state.byKey, state.directories)
            }
            state.scanned += page.size
            if (page.size < limit) break
            val nextAfter = page.last()
            if (nextAfter == after) {
                throw TrinoException(GENERIC_INTERNAL_ERROR,
                        "cleanup_old_files protected scheduled reference cursor did not advance; " +
                                "no files or queue entries were changed")
            }
            after = nextAfter
        }
    }

    private fun checkReferencePageBounds(pageSize: Int, limit: Int, remaining: Long, label: String) {
        if (pageSize > limit) {
            throw TrinoException(GENERIC_INTERNAL_ERROR,
                    "cleanup_old_files received an oversized $label page; no files or queue entries were changed")
        }
        if (pageSize > remaining) {
            throw TrinoException(GENERIC_USER_ERROR,
                    "cleanup_old_files exceeded ducklake.cleanup.max-reference-files=$maxReferenceFiles; " +
                            "no files or queue entries were changed")
        }
    }

    private fun markOwner(key: Key, byKey: TreeMap<Key, List<CleanupCandidate>>, directories: List<CleanupCandidate>) {
        byKey[key]?.forEach { it.owned = true }
        val prefix = key.directoryPrefix()
        // A retained dataset also owns candidate members beneath it, but not similarly named siblings.
        byKey.tailMap(prefix).entries.asSequence().takeWhile { it.key.isUnder(prefix) }
                .forEach { (_, values) -> values.forEach { it.overlaps = true } }
        for (directory in directories) {
            if (directory.prefix == prefix) directory.owned = true
            else if (key.isUnder(directory.prefix)) directory.overlaps = true
        }
    }

    private fun markProtectedScheduledOverlap(
            key: Key,
            byKey: TreeMap<Key, List<CleanupCandidate>>,
            directories: List<CleanupCandidate>,
    ) {
        // A younger, equal-cutoff, future, or undated queue row for the same resolved path or an
        // overlapping directory protects storage and defers the eligible entry without acknowledging
        // either row.
        byKey[key]?.forEach { it.overlaps = true }
        val prefix = key.directoryPrefix()
        byKey.tailMap(prefix).entries.asSequence().takeWhile { it.key.isUnder(prefix) }
                .forEach { (_, values) -> values.forEach { it.overlaps = true } }
        for (directory in directories) {
            if (directory.prefix == prefix || key.isUnder(directory.prefix)) {
                directory.overlaps = true
            }
        }
    }

    private fun resolveReference(ref: DucklakeTableFilePathRef, root: String?): String? {
        val schema = resolveScope(ref.schemaPath, ref.schemaPathIsRelative, root)
        val table = resolveScope(ref.tablePath, ref.tablePathIsRelative, schema)
        return resolveFileAbsolute(ref.path, ref.pathIsRelative, table)
    }

    private fun resolveScope(path: String?, relative: Boolean?, parent: String?): String? =
            if (path.isNullOrBlank()) parent else resolveAbsolute(path, relative == true, parent)

    private fun resolveFileAbsolute(path: String, relative: Boolean, parent: String?): String? =
            if (path.isEmpty()) null else resolveAbsolute(path, relative, parent)

    private fun resolveAbsolute(path: String, relative: Boolean, parent: String?): String? {
        if (!relative) return path
        if (parent.isNullOrBlank()) return null
        val separatorLength = if (parent.endsWith('/')) 0 else 1
        if (parent.length.toLong() + separatorLength + path.length > DucklakeCleanupLimits.MAX_PATH_LENGTH) {
            return null
        }
        return if (parent.endsWith('/')) "$parent$path" else "$parent/$path"
    }

    private fun cleanupKey(path: String?): Key {
        if (path == null || path.length > DucklakeCleanupLimits.MAX_PATH_LENGTH) {
            throw TrinoException(GENERIC_USER_ERROR, "cleanup_old_files cannot resolve a bounded file path; no files or queue entries were changed")
        }
        return pathIdentity.key(path)
    }

    private class OwnerScanState(
            val namespace: Key,
            val byKey: TreeMap<Key, List<CleanupCandidate>>,
            val directories: List<CleanupCandidate>,
            var scanned: Long = 0L,
    )

    private data class CleanupPlan(val candidates: List<CleanupCandidate>, val batchFull: Boolean)

    private data class DeleteFailure(val location: Location, val cause: IOException)

    private data class CleanupCandidate(
            val entry: DucklakeScheduledFileEntry,
            val location: Location,
            val key: Key,
            val directory: Boolean,
            var owned: Boolean = false,
            var overlaps: Boolean = false,
    ) {
        val prefix: Key = key.directoryPrefix()
    }

    companion object {
        private val log: Logger = Logger.get(DucklakeCleanupOldFilesProcedure::class.java)
    }
}
