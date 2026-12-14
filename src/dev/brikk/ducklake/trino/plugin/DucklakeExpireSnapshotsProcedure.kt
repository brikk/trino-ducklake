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
import dev.brikk.ducklake.catalog.ExpireSnapshotsResult
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.DEFAULT_RETENTION
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.authorizedSystemProcedure
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.checkCatalogMaintenanceAuthorization
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.parseRetention
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.translatingCatalogExceptions
import io.airlift.log.Logger
import io.airlift.slice.Slices.utf8Slice
import io.airlift.units.Duration
import io.trino.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorAccessControl
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.procedure.Procedure
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.VarcharType.VARCHAR
import java.time.Instant

/**
 * Implements `CALL <catalog>.system.expire_snapshots(retention_threshold => '7d', snapshot_ids =>
 * NULL, dry_run => false)` — removes old DuckLake snapshots and reclaims the data/delete files they
 * (and only they) referenced. DuckLake snapshots are **catalog-wide** versions, so this procedure
 * is catalog-scoped (no schema/table args), mirroring upstream `ducklake_expire_snapshots`.
 *
 * Selection (mutually exclusive): an explicit `snapshot_ids` array, OR everything older than
 * `retention_threshold` (default 7d, floored by `ducklake.maintenance.min-retention` so recent
 * time-travel can't be nuked). The latest snapshot is NEVER expirable.
 *
 * Safety (see dev-docs/DESIGN-maintenance.md): this mints no new snapshot and only
 * **schedules** the now-dead files into `ducklake_files_scheduled_for_deletion`
 * — it never physically deletes (that's `cleanup_old_files`, age-gated). File liveness is the
 * half-open `[begin_snapshot, end_snapshot)` survivor test; dropped-table files are caught too, so
 * nothing leaks. `dry_run => true` lists the snapshots that would be expired and changes nothing.
 *
 * Snapshot removal commits before paged file/metadata cleanup. If the latter fails, the catalog
 * throws DucklakeExpiryCleanupIncompleteException: history stays expired and recovery must call
 * cleanUpExpiredObjects, not retry these ids. Physical cleanup_old_files is a separate operation.
 * Not supported on the Quack backend yet.
 */
class DucklakeExpireSnapshotsProcedure @Inject constructor(
        private val catalog: DucklakeCatalog,
        private val config: DucklakeConfig,
) : Provider<Procedure> {
    private val minRetention: Duration = config.getMaintenanceMinRetention()

    override fun get(): Procedure =
        authorizedSystemProcedure(
                "expire_snapshots",
                listOf(
                        Procedure.Argument("RETENTION_THRESHOLD", VARCHAR, false, utf8Slice(DEFAULT_RETENTION)),
                        Procedure.Argument("SNAPSHOT_IDS", ArrayType(BIGINT), false, null),
                        Procedure.Argument("DRY_RUN", BOOLEAN, false, false)),
                this,
                "expireSnapshots",
                String::class.java,
                List::class.java,
                java.lang.Boolean.TYPE)

    @Suppress("unused") // invoked via MethodHandle
    fun expireSnapshots(
            session: ConnectorSession,
            accessControl: ConnectorAccessControl,
            retentionThreshold: String?,
            snapshotIds: List<Long>?,
            dryRun: Boolean,
    ) {
        checkCatalogMaintenanceAuthorization(session, accessControl, "expire_snapshots", config)
        // Selection is chosen by whether the caller PASSED snapshot_ids at all, not by whether the
        // resulting set is non-empty: an explicit empty array means "expire nothing", and must NOT
        // silently widen into retention-threshold expiry (which would drop every old non-latest
        // snapshot). NULL members are rejected rather than discarded.
        val explicit: List<Long>? = if (snapshotIds != null) {
            val nonNull: List<Long> = snapshotIds.filterNotNull()
            if (nonNull.size != snapshotIds.size) {
                throw TrinoException(INVALID_PROCEDURE_ARGUMENT, "snapshot_ids must not contain NULL")
            }
            nonNull
        }
        else {
            null
        }
        val retention: Duration? = if (explicit == null) {
            parseRetention(retentionThreshold, minRetention, "ducklake.maintenance.min-retention",
                    "refusing to expire recent snapshots. Pass an explicit snapshot_ids array to override.")
        }
        else {
            null
        }

        val expirable: List<Long> = catalog.queryReadSession(session.queryId) {
            DucklakeEncryptedCatalogGuard.requireUnencrypted(catalog)
            if (explicit != null) {
                if (explicit.isEmpty()) {
                    log.info("expire_snapshots: explicit snapshot_ids is empty; nothing to expire")
                    return@queryReadSession emptyList()
                }
                // Explicit ids: intersected with non-latest inside the catalog (the latest is dropped).
                catalog.listExpirableSnapshots(null, explicit.toSet())
            }
            else {
                val cutoff: Instant = Instant.now().minusMillis(checkNotNull(retention).toMillis())
                catalog.listExpirableSnapshots(cutoff, null)
            }
        }

        if (expirable.isEmpty()) {
            log.info("expire_snapshots: no snapshots eligible for expiry")
            return
        }
        if (dryRun) {
            log.info("expire_snapshots (dry_run): %d snapshot(s) would be expired: %s", expirable.size, expirable)
            return
        }
        val result: ExpireSnapshotsResult = translatingCatalogExceptions { catalog.expireSnapshots(expirable.toSet()) }
        log.info("expire_snapshots: expired %d snapshot(s); scheduled %d file(s) for deletion "
                + "(run cleanup_old_files to reclaim the space)",
                result.expiredSnapshotCount, result.scheduledFileCount)
    }

    companion object {
        private val log: Logger = Logger.get(DucklakeExpireSnapshotsProcedure::class.java)
    }
}
