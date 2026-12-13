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
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeCatalogNotInitializedException
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR
import io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS
import io.trino.spi.StandardErrorCode.INVALID_SESSION_PROPERTY
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorSession
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap

/**
 * Resolves the effective snapshot for a read using precedence:
 * query override > session properties > catalog defaults > current snapshot.
 */
open class DucklakeSnapshotResolver @JvmOverloads constructor(
        catalog: DucklakeCatalog,
        private val catalogDefaultSnapshotId: Long?,
        private val catalogDefaultSnapshotTimestamp: Instant?,
        private val pinCurrentSnapshot: Boolean = false) {
    private val catalog: DucklakeCatalog = catalog
    private val pinLock = Any()
    @Volatile
    private var pinnedCurrentSnapshotId: Long? = null
    @Volatile
    private var pinnedCatalogDefaultTimestampSnapshotId: Long? = null
    private val pinnedSessionTimestampSnapshots = ConcurrentHashMap<Instant, Long>()

    init {
        if (this.catalogDefaultSnapshotId != null && this.catalogDefaultSnapshotTimestamp != null) {
            throw TrinoException(INVALID_ARGUMENTS, "Catalog snapshot defaults cannot set both snapshot ID and snapshot timestamp")
        }
    }

    @Inject
    constructor(catalog: DucklakeCatalog, config: DucklakeConfig)
            : this(catalog,
                    config.getDefaultSnapshotId().let { if (it.isPresent) it.asLong else null },
                    config.getDefaultSnapshotTimestamp().orElse(null))

    /**
     * Returns a transaction-scoped resolver that lazily pins default snapshot resolution (and
     * timestamp-based session/catalog pins) on the first metadata read, keeping `beginTransaction`
     * free of catalog JDBC I/O while preserving explicit query time-travel and user pins.
     */
    fun forTransaction(): DucklakeSnapshotResolver =
            DucklakeSnapshotResolver(catalog, catalogDefaultSnapshotId, catalogDefaultSnapshotTimestamp, pinCurrentSnapshot = true)

    /**
     * Describes the active user-configured read snapshot pin (catalog default or session
     * property), or `null` when mutations are allowed. The internal per-transaction snapshot
     * pin ([pinCurrentSnapshot]) is deliberately distinct and is never reported here.
     */
    fun activeUserReadPin(session: ConnectorSession): String? =
            activeUserReadPin(catalogDefaultSnapshotId, catalogDefaultSnapshotTimestamp, session)

    fun isUserReadPinned(session: ConnectorSession): Boolean = activeUserReadPin(session) != null

    /**
     * Enforces the read-only pin contract: any user-configured session or catalog snapshot pin
     * refuses connector mutations unconditionally, even when the pin equals the current snapshot.
     */
    fun requireWritable(session: ConnectorSession) {
        requireWritable(catalogDefaultSnapshotId, catalogDefaultSnapshotTimestamp, session)
    }

    fun resolveSnapshotId(session: ConnectorSession): Long {
        return resolveSnapshotId(session, null, null)
    }

    fun resolveSnapshotId(session: ConnectorSession, querySnapshotId: Long?, querySnapshotTimestamp: Instant?): Long {
        if (querySnapshotId != null && querySnapshotTimestamp != null) {
            throw TrinoException(INVALID_ARGUMENTS, "Query snapshot reference cannot set both snapshot ID and snapshot timestamp")
        }
        if (querySnapshotId != null) {
            return resolveSnapshotIdById(querySnapshotId)
        }
        if (querySnapshotTimestamp != null) {
            return resolveSnapshotIdAtOrBefore(querySnapshotTimestamp)
        }

        // Resolve lazily, outside Connector.beginTransaction's engine-side monitor. JDBC I/O
        // there would prevent Trino's cancellation path from acquiring that monitor.
        return resolvePinnedSnapshotId(session)
                ?: if (pinCurrentSnapshot) resolvePinnedCurrentSnapshot() else notInitializedAware { catalog.currentSnapshotId }
    }

    /**
     * Resolves an explicit session or catalog snapshot pin, or returns `null` when reads follow
     * the live current snapshot (or per-transaction default snapshot pin).
     */
    fun resolvePinnedSnapshotId(session: ConnectorSession): Long? {
        val sessionSnapshotId = DucklakeSessionProperties.getReadSnapshotId(session)
        val sessionSnapshotTimestamp = DucklakeSessionProperties.getReadSnapshotTimestamp(session)
        if (sessionSnapshotId.isPresent && sessionSnapshotTimestamp.isPresent) {
            throw TrinoException(INVALID_SESSION_PROPERTY, "Session properties read_snapshot_id and read_snapshot_timestamp are mutually exclusive")
        }
        if (sessionSnapshotId.isPresent) {
            return resolveSnapshotIdById(sessionSnapshotId.asLong)
        }
        if (sessionSnapshotTimestamp.isPresent) {
            val timestamp = sessionSnapshotTimestamp.get()
            return if (pinCurrentSnapshot) {
                resolvePinnedSessionTimestampSnapshot(timestamp)
            } else {
                resolveSnapshotIdAtOrBefore(timestamp)
            }
        }

        if (catalogDefaultSnapshotId != null) {
            return resolveSnapshotIdById(catalogDefaultSnapshotId)
        }
        if (catalogDefaultSnapshotTimestamp != null) {
            return if (pinCurrentSnapshot) {
                resolvePinnedCatalogDefaultTimestampSnapshot(catalogDefaultSnapshotTimestamp)
            } else {
                resolveSnapshotIdAtOrBefore(catalogDefaultSnapshotTimestamp)
            }
        }
        return null
    }

    private fun resolvePinnedCurrentSnapshot(): Long {
        val cached = pinnedCurrentSnapshotId
        if (cached != null) {
            return requireActiveSnapshot(catalog, cached).snapshotId
        }
        synchronized(pinLock) {
            val existing = pinnedCurrentSnapshotId
            if (existing != null) {
                return requireActiveSnapshot(catalog, existing).snapshotId
            }
            val current = notInitializedAware { catalog.currentSnapshotId }
            pinnedCurrentSnapshotId = current
            return current
        }
    }

    private fun resolvePinnedCatalogDefaultTimestampSnapshot(timestamp: Instant): Long {
        val cached = pinnedCatalogDefaultTimestampSnapshotId
        if (cached != null) {
            return requireActiveSnapshot(catalog, cached).snapshotId
        }
        synchronized(pinLock) {
            val existing = pinnedCatalogDefaultTimestampSnapshotId
            if (existing != null) {
                return requireActiveSnapshot(catalog, existing).snapshotId
            }
            val resolved = resolveSnapshotIdAtOrBefore(timestamp)
            pinnedCatalogDefaultTimestampSnapshotId = resolved
            return resolved
        }
    }

    private fun resolvePinnedSessionTimestampSnapshot(timestamp: Instant): Long {
        val cached = pinnedSessionTimestampSnapshots[timestamp]
        if (cached != null) {
            return requireActiveSnapshot(catalog, cached).snapshotId
        }
        val resolved = resolveSnapshotIdAtOrBefore(timestamp)
        val prior = pinnedSessionTimestampSnapshots.putIfAbsent(timestamp, resolved)
        return if (prior != null) requireActiveSnapshot(catalog, prior).snapshotId else resolved
    }

    fun resolveSnapshotIdById(snapshotId: Long): Long {
        if (snapshotId <= 0) {
            throw TrinoException(INVALID_ARGUMENTS, "DuckLake snapshot ID must be greater than 0: $snapshotId")
        }
        val snapshot: DucklakeSnapshot = notInitializedAware { catalog.getSnapshot(snapshotId) }
                ?: throw TrinoException(INVALID_ARGUMENTS, "DuckLake snapshot ID does not exist: $snapshotId")
        return snapshot.snapshotId
    }

    fun resolveSnapshotIdAtOrBefore(timestamp: Instant): Long {
        val snapshot: DucklakeSnapshot = notInitializedAware { catalog.getSnapshotAtOrBefore(timestamp) }
                ?: throw TrinoException(INVALID_ARGUMENTS, "No DuckLake snapshot exists at or before timestamp: $timestamp")
        return snapshot.snapshotId
    }

    companion object {
        /**
         * Verifies [snapshotId] still exists in the active catalog read scope before consuming
         * cached/bound handles or planning splits. Prevents an expired snapshot from silently
         * yielding empty metadata or zero splits after concurrent expiry.
         */
        internal fun requireActiveSnapshot(catalog: DucklakeCatalog, snapshotId: Long): DucklakeSnapshot =
                notInitializedAware { catalog.getSnapshot(snapshotId) }
                        ?: throw TrinoException(
                                TRANSACTION_CONFLICT,
                                "DuckLake snapshot $snapshotId no longer exists (it may have been expired); " +
                                        "retry in a new transaction")

        /**
         * Translates the catalog-lib [DucklakeCatalogNotInitializedException] (reachable DB, but the
         * `ducklake_*` schema was never bootstrapped) into a user-facing [TrinoException] with the
         * actionable message, instead of letting it surface as an opaque internal error.
         */
        private inline fun <T> notInitializedAware(block: () -> T): T {
            try {
                return block()
            }
            catch (e: DucklakeCatalogNotInitializedException) {
                throw TrinoException(GENERIC_USER_ERROR, e.message, e)
            }
        }
        fun activeUserReadPin(
                catalogDefaultSnapshotId: Long?,
                catalogDefaultSnapshotTimestamp: Instant?,
                session: ConnectorSession): String? {
            if (catalogDefaultSnapshotId != null) {
                return "catalog property ducklake.default-snapshot-id=$catalogDefaultSnapshotId is set; " +
                        "use an unpinned catalog to write"
            }
            if (catalogDefaultSnapshotTimestamp != null) {
                return "catalog property ducklake.default-snapshot-timestamp=$catalogDefaultSnapshotTimestamp is set; " +
                        "use an unpinned catalog to write"
            }

            val sessionSnapshotId = DucklakeSessionProperties.getReadSnapshotId(session)
            val sessionSnapshotTimestamp = DucklakeSessionProperties.getReadSnapshotTimestamp(session)
            return when {
                sessionSnapshotId.isPresent && sessionSnapshotTimestamp.isPresent ->
                    "session properties ${DucklakeSessionProperties.READ_SNAPSHOT_ID} and " +
                            "${DucklakeSessionProperties.READ_SNAPSHOT_TIMESTAMP} are set; reset them to write"
                sessionSnapshotId.isPresent ->
                    "session property ${DucklakeSessionProperties.READ_SNAPSHOT_ID}=${sessionSnapshotId.asLong} is set; " +
                            "reset ${DucklakeSessionProperties.READ_SNAPSHOT_ID} to write"
                sessionSnapshotTimestamp.isPresent ->
                    "session property ${DucklakeSessionProperties.READ_SNAPSHOT_TIMESTAMP}=" +
                            "${sessionSnapshotTimestamp.get()} is set; " +
                            "reset ${DucklakeSessionProperties.READ_SNAPSHOT_TIMESTAMP} to write"
                else -> null
            }
        }

        fun requireWritable(config: DucklakeConfig, session: ConnectorSession) {
            val defaultId = config.getDefaultSnapshotId().let { if (it.isPresent) it.asLong else null }
            val defaultTs = config.getDefaultSnapshotTimestamp().orElse(null)
            requireWritable(defaultId, defaultTs, session)
        }

        internal fun requireWritable(
                catalogDefaultSnapshotId: Long?,
                catalogDefaultSnapshotTimestamp: Instant?,
                session: ConnectorSession) {
            activeUserReadPin(catalogDefaultSnapshotId, catalogDefaultSnapshotTimestamp, session)?.let { reason ->
                throw TrinoException(
                        NOT_SUPPORTED,
                        "DuckLake mutations are disabled while read snapshot is pinned ($reason)")
            }
        }

        fun requireUnpinnedTableHandle(handle: DucklakeTableHandle) {
            if (handle.snapshotPinned) {
                throw TrinoException(
                        NOT_SUPPORTED,
                        "DuckLake mutations are disabled on a snapshot-pinned table handle " +
                                "(${handle.schemaName}.${handle.tableName}@${handle.snapshotId})")
            }
        }
    }
}
