/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dev.brikk.ducklake.trino.plugin

import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeReadSessionControl
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import java.sql.SQLTimeoutException
import java.util.concurrent.CancellationException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.function.Supplier

/**
 * Node-local registry coordinating shared per-query [PlanningBudget]s, wall-clock deadlines,
 * statement cancellation controls, scoped page-source cancellation, and bounded idle/tombstone
 * retention.
 *
 * State is strictly local to one JVM (coordinator or worker) and never implies cross-node or
 * fleet-wide enforcement. Calls without a query ID run with an isolated ephemeral budget.
 */
internal class DucklakeReadQueryRegistry(
    private val jdbc: JdbcDucklakeCatalog,
    private val config: DucklakeConfig,
    private val maxRetainedQueries: Int = DEFAULT_MAX_RETAINED_QUERIES,
    private val idleRetentionNanos: Long = defaultIdleRetentionNanos(config),
    private val clock: () -> Long = System::nanoTime,
) {
    init {
        require(maxRetainedQueries >= 1) { "maxRetainedQueries must be positive: $maxRetainedQueries" }
        require(idleRetentionNanos >= 0L) { "idleRetentionNanos must be non-negative: $idleRetentionNanos" }
    }

    private class QueryState(
        val budget: PlanningBudget,
        val deadlineNanos: Long,
        @Volatile var lastTouchedNanos: Long,
    ) {
        val controls: MutableSet<DucklakeReadSessionControl> = ConcurrentHashMap.newKeySet()
        var activeViews: Int = 0
        @Volatile var retired: Boolean = false
    }

    internal class View(
        val queryId: String?,
        val control: DucklakeReadSessionControl,
        val budget: PlanningBudget,
        val scope: Any?,
    ) {
        var final11: Boolean? = null
        @Volatile var localFailure: Throwable? = null
    }

    private val owned = ThreadLocal<View>()
    private val queries = ConcurrentHashMap<String, QueryState>()
    private val retiredQueries = ConcurrentHashMap<String, Long>()
    private val detachedControls: MutableSet<DucklakeReadSessionControl> = ConcurrentHashMap.newKeySet()
    private val scopedControls = ConcurrentHashMap<Any, MutableSet<DucklakeReadSessionControl>>()
    private val cancelledScopes = ConcurrentHashMap<Any, Long>()
    private val closed = AtomicBoolean(false)

    fun currentView(): View? = owned.get()

    fun retainedQueryCount(): Int = queries.size

    fun retiredTombstoneCount(): Int = retiredQueries.size

    fun beginQuery(queryId: String) {
        requireOpen()
        requireQueryId(queryId)
        val now = clock()
        var rejected = false
        queries.compute(queryId) { _, existing ->
            if (isTombstoned(retiredQueries, queryId, now)) {
                rejected = true
                existing
            } else if (isRetained(existing, now)) {
                existing!!.lastTouchedNanos = now
                existing
            } else {
                existing?.retired = true
                newQueryState(now)
            }
        }
        evictIdleState(now)
        if (rejected) throw CancellationException("DuckLake read query was cancelled or cleaned up: $queryId")
    }

    fun <T> queryRead(queryId: String?, scope: Any?, action: Supplier<T>): T {
        if (queryId != null) requireQueryId(queryId)
        val current = owned.get()
        if (current != null) {
            check(queryId == null || current.queryId == queryId) {
                "Nested DuckLake read query ID mismatch: active=${current.queryId}, requested=$queryId"
            }
            check(scope == null || current.scope == scope) {
                "Nested DuckLake read cancellation scope mismatch"
            }
            checkViewActive(current)
            return jdbc.readSession(action)
        }
        requireOpen()
        if (scope != null && isTombstoned(cancelledScopes, scope, clock())) {
            throw CancellationException("DuckLake read scope was cancelled")
        }
        return if (queryId == null) runDetached(scope, action) else runForQuery(queryId, scope, action)
    }

    /**
     * Runs one catalog call inside [view]. A JDBC/runtime failure caused by scope-local
     * [cancelScope] poisons only [view] so unrelated sibling callbacks on the same query survive.
     */
    @Suppress("TooGenericExceptionCaught")
    fun <T> attemptInView(view: View, action: () -> T): T {
        checkViewActive(view)
        return try {
            action()
        } catch (e: Exception) {
            if (view.scope != null && view.control.isCancelled && !view.budget.isCancelled()) {
                if (view.localFailure == null) view.localFailure = e
                throw e
            }
            view.budget.abort(e)
        }
    }

    fun checkViewActive(view: View) {
        view.localFailure?.let { throw it }
        if (view.control.isCancelled) {
            throw CancellationException("DuckLake read scope was cancelled")
        }
        view.budget.checkActive()
    }

    fun cancelQuery(queryId: String) {
        requireQueryId(queryId)
        retireAndCancelQuery(queryId)
    }

    fun cleanupQuery(queryId: String) {
        requireQueryId(queryId)
        retireAndCancelQuery(queryId)
    }

    fun cancelScope(scope: Any) {
        val now = clock()
        var controls = emptyList<DucklakeReadSessionControl>()
        scopedControls.compute(scope) { _, registered ->
            cancelledScopes[scope] = now
            controls = registered?.toList().orEmpty()
            null
        }
        evictTombstones(cancelledScopes, now)
        cancelControls(controls)
    }

    @Suppress("TooGenericExceptionCaught") // Cancel all in-flight statements and always close the underlying pool.
    fun close() {
        closed.set(true)
        val controls = linkedSetOf<DucklakeReadSessionControl>()
        for (queryId in queries.keys.toList()) {
            queries.computeIfPresent(queryId) { _, state ->
                state.retired = true
                state.budget.markCancelled()
                controls.addAll(state.controls)
                null
            }
        }
        retiredQueries.clear()
        controls.addAll(detachedControls)
        detachedControls.clear()
        for (scope in scopedControls.keys.toList()) {
            scopedControls.computeIfPresent(scope) { _, registered ->
                controls.addAll(registered)
                null
            }
        }
        cancelledScopes.clear()
        var failure: Exception? = null
        try {
            cancelControls(controls)
        } catch (e: Exception) {
            failure = e
        }
        try {
            jdbc.close()
        } catch (e: Exception) {
            if (failure == null) failure = e
            else if (failure !== e) failure.addSuppressed(e)
        }
        failure?.let { throw it }
    }

    private fun <T> runDetached(scope: Any?, action: Supplier<T>): T {
        val timeoutSeconds = config.getReadTimeoutSeconds()
        val now = clock()
        val deadlineNanos = now + TimeUnit.SECONDS.toNanos(timeoutSeconds.toLong())
        val budget = PlanningBudget(deadlineNanos, timeoutSeconds, clock)
        val control = DucklakeReadSessionControl(timeoutSeconds)
        detachedControls.add(control)
        try {
            registerScope(scope, control, now)
            if (closed.get()) {
                cancelControls(listOf(control))
                requireOpen()
            }
            return executeView(View(null, control, budget, scope), action)
        } finally {
            deregisterScope(scope, control)
            detachedControls.remove(control)
        }
    }

    private fun <T> runForQuery(queryId: String, scope: Any?, action: Supplier<T>): T {
        val now = clock()
        val acquired = acquireQueryControl(queryId, now)
        val state = acquired.state
        val activeControl = acquired.control
        try {
            registerScope(scope, activeControl, now)
            if (closed.get()) {
                cancelControls(listOf(activeControl))
                requireOpen()
            }
            state.budget.checkActive()
            return executeView(View(queryId, activeControl, state.budget, scope), action)
        } finally {
            deregisterScope(scope, activeControl)
            releaseQueryView(queryId, state, activeControl)
        }
    }

    private class AcquiredControl(val state: QueryState, val control: DucklakeReadSessionControl)

    private fun acquireQueryControl(queryId: String, now: Long): AcquiredControl {
        var state: QueryState? = null
        var control: DucklakeReadSessionControl? = null
        var tombstoned = false
        var expired = false
        queries.compute(queryId) { _, existing ->
            if (isTombstoned(retiredQueries, queryId, now)) {
                tombstoned = true
                return@compute existing
            }
            val target = if (isRetained(existing, now)) {
                existing!!
            } else {
                existing?.retired = true
                newQueryState(now)
            }
            target.lastTouchedNanos = now
            state = target
            val remainingNanos = target.deadlineNanos - now
            if (remainingNanos <= 0L) {
                expired = true
            } else {
                val remainingSeconds = ((remainingNanos + NANOS_PER_SECOND - 1L) / NANOS_PER_SECOND)
                    .toInt()
                    .coerceIn(1, config.getReadTimeoutSeconds())
                val created = DucklakeReadSessionControl(remainingSeconds)
                control = created
                target.activeViews++
                target.controls.add(created)
            }
            target
        }
        if (tombstoned) {
            evictIdleState(now)
            throw CancellationException("DuckLake read query was cancelled or cleaned up: $queryId")
        }
        if (expired) {
            evictIdleState(now)
            checkNotNull(state).budget.abort(deadlineFailure(config.getReadTimeoutSeconds()))
        }
        return AcquiredControl(checkNotNull(state), checkNotNull(control))
    }

    private fun releaseQueryView(queryId: String, state: QueryState, control: DucklakeReadSessionControl) {
        val finishNow = clock()
        queries.computeIfPresent(queryId) { _, current ->
            if (current === state) {
                current.controls.remove(control)
                current.activeViews--
                current.lastTouchedNanos = finishNow
                if (current.retired && current.activeViews <= 0) null else current
            } else {
                state.controls.remove(control)
                current
            }
        }
        state.controls.remove(control)
        evictIdleState(finishNow)
    }

    private fun <T> executeView(view: View, action: Supplier<T>): T {
        owned.set(view)
        return try {
            jdbc.readSession(view.control, Supplier {
                val result = action.get()
                checkViewActive(view)
                result
            })
        } finally {
            owned.remove()
        }
    }

    private fun retireAndCancelQuery(queryId: String) {
        val now = clock()
        var controls = emptyList<DucklakeReadSessionControl>()
        queries.compute(queryId) { _, state ->
            retiredQueries[queryId] = now
            if (state != null) {
                state.retired = true
                state.budget.markCancelled()
                controls = state.controls.toList()
            }
            null
        }
        evictTombstones(retiredQueries, now)
        // Snapshot atomically with registration/removal, then invoke drivers without a registry lock.
        // A blocking driver may still delay this caller; no executor, kill or late-worker guarantee.
        cancelControls(controls)
    }

    private fun registerScope(scope: Any?, control: DucklakeReadSessionControl, now: Long) {
        if (scope == null) return
        var alreadyCancelled = false
        scopedControls.compute(scope) { _, registered ->
            if (isTombstoned(cancelledScopes, scope, now)) {
                alreadyCancelled = true
                registered
            } else {
                (registered ?: ConcurrentHashMap.newKeySet()).apply { add(control) }
            }
        }
        if (alreadyCancelled) {
            throw CancellationException("DuckLake read scope was cancelled")
        }
    }

    private fun deregisterScope(scope: Any?, control: DucklakeReadSessionControl) {
        if (scope == null) return
        scopedControls.computeIfPresent(scope) { _, registered ->
            registered.remove(control)
            registered.takeIf { it.isNotEmpty() }
        }
    }

    @Suppress("TooGenericExceptionCaught") // JDBC/runtime failures must not prevent cancellation of the other controls.
    private fun cancelControls(controls: Collection<DucklakeReadSessionControl>) {
        var failure: Exception? = null
        for (control in controls) {
            try {
                control.cancel()
            } catch (e: Exception) {
                if (failure == null) failure = e
                else if (failure !== e) failure.addSuppressed(e)
            }
        }
        failure?.let { throw it }
    }

    private fun isRetained(state: QueryState?, now: Long): Boolean =
        state != null && !state.retired && !state.budget.isCancelled() &&
            (state.activeViews > 0 || now - state.lastTouchedNanos < idleRetentionNanos)

    private fun <K : Any> isTombstoned(map: ConcurrentHashMap<K, Long>, key: K, now: Long): Boolean {
        val retiredAt = map[key] ?: return false
        if (now - retiredAt < idleRetentionNanos) return true
        map.remove(key, retiredAt)
        return false
    }

    private fun newQueryState(now: Long): QueryState {
        val timeoutSeconds = config.getReadTimeoutSeconds()
        val deadlineNanos = now + TimeUnit.SECONDS.toNanos(timeoutSeconds.toLong())
        return QueryState(PlanningBudget(deadlineNanos, timeoutSeconds, clock), deadlineNanos, now)
    }

    private fun evictIdleState(now: Long) {
        evictExpiredIdleQueries(now)
        evictExcessIdleQueries()
        evictTombstones(retiredQueries, now)
        evictTombstones(cancelledScopes, now)
    }

    private fun evictExpiredIdleQueries(now: Long) {
        for ((id, candidate) in queries) {
            if (now - candidate.lastTouchedNanos >= idleRetentionNanos) {
                queries.computeIfPresent(id) { _, current ->
                    if (current === candidate && current.activeViews <= 0 &&
                        now - current.lastTouchedNanos >= idleRetentionNanos) {
                        current.retired = true
                        null
                    } else {
                        current
                    }
                }
            }
        }
    }

    private fun evictExcessIdleQueries() {
        val excess = queries.size - maxRetainedQueries
        if (excess <= 0) return
        val oldestIdle = queries.entries
            .filter { it.value.activeViews <= 0 }
            .sortedBy { it.value.lastTouchedNanos }
            .take(excess)
        for ((id, candidate) in oldestIdle) {
            queries.computeIfPresent(id) { _, current ->
                if (current === candidate && current.activeViews <= 0) {
                    current.retired = true
                    null
                } else {
                    current
                }
            }
        }
    }

    private fun <K : Any> evictTombstones(map: ConcurrentHashMap<K, Long>, now: Long) {
        for ((key, retiredAt) in map) {
            if (now - retiredAt >= idleRetentionNanos) {
                map.remove(key, retiredAt)
            }
        }
        val excess = map.size - maxRetainedQueries
        if (excess <= 0) return
        val oldest = map.entries.sortedBy { it.value }.take(excess)
        for ((key, retiredAt) in oldest) {
            map.remove(key, retiredAt)
        }
    }

    private fun requireOpen() {
        if (closed.get()) throw IllegalStateException("DuckLake catalog is closed")
    }

    private fun requireQueryId(queryId: String) {
        require(queryId.isNotBlank()) { "DuckLake read query ID must not be blank" }
    }

    companion object {
        internal const val DEFAULT_MAX_RETAINED_QUERIES = 1024
        private val DEFAULT_IDLE_RETENTION_NANOS = TimeUnit.MINUTES.toNanos(5)
        private const val NANOS_PER_SECOND = 1_000_000_000L

        internal fun defaultIdleRetentionNanos(config: DucklakeConfig): Long =
            maxOf(TimeUnit.SECONDS.toNanos(config.getReadTimeoutSeconds().toLong()), DEFAULT_IDLE_RETENTION_NANOS)
    }
}

/**
 * Shared thread-safe totals across ALL callbacks/views of one query (or one no-query read).
 *
 * Planned catalog record reservations ([plannedRows]) and worker execution row reads
 * ([executedRows]) are tracked separately so scanning a valid file on a coordinator-worker node
 * does not double-count the same rows against `ducklake.read.max-physical-rows`.
 */
internal class PlanningBudget(
    private val deadlineNanos: Long,
    private val timeoutSeconds: Int,
    private val clock: () -> Long,
) {
    private val lock = Any()
    private var failure: Throwable? = null
    private var pages = 0
    private var nodes = 0
    private var paths = 0
    private var bytes = 0L
    private var work = 0
    private var files = 0
    private var plannedRows = 0L
    private var executedRows = 0L
    private var events = 0L
    private val rowFiles = mutableSetOf<Pair<Long, Long>>()
    @Volatile private var cancelled = false

    fun markCancelled() {
        cancelled = true
    }

    fun isCancelled(): Boolean = cancelled

    fun checkActive() {
        val activeFailure = synchronized(lock) { activeFailureLocked() }
        if (activeFailure != null) throw activeFailure
    }

    fun abort(exception: Throwable): Nothing {
        synchronized(lock) {
            if (failure == null) failure = exception
        }
        throw exception
    }

    private fun activeFailureLocked(): Throwable? {
        if (cancelled) return CancellationException("DuckLake read query was cancelled")
        if (clock() - deadlineNanos >= 0L) {
            if (failure == null) failure = deadlineFailure(timeoutSeconds)
        }
        return failure
    }

    private fun checkActiveLocked() {
        activeFailureLocked()?.let { throw it }
    }

    private fun refuseLocked(reason: String): Nothing {
        val exception = planningFailure(reason)
        if (failure == null) failure = exception
        throw exception
    }

    fun rows(file: DucklakeDataFile, maximum: Long) {
        synchronized(lock) {
            checkActiveLocked()
            if (file.recordCount < 0) refuseLocked("negative file row count")
            if (rowFiles.add(file.tableId to file.dataFileId)) {
                plannedRows = addBoundedLocked(plannedRows, file.recordCount, maximum, "total physical rows budget")
            }
        }
    }

    fun plannedPhysical(amount: Long, maximum: Long) {
        synchronized(lock) {
            checkActiveLocked()
            plannedRows = addBoundedLocked(plannedRows, amount, maximum, "total physical rows budget")
        }
    }

    fun executedPhysical(amount: Long, maximum: Long) {
        synchronized(lock) {
            checkActiveLocked()
            executedRows = addBoundedLocked(executedRows, amount, maximum, "total physical rows budget")
        }
    }

    fun logicalRow(maximum: Long) = executedPhysical(1, maximum)

    private fun addBoundedLocked(current: Long, amount: Long, maximum: Long, reason: String): Long {
        if (amount < 0 || amount > maximum - current) refuseLocked(reason)
        return current + amount
    }

    fun page() {
        synchronized(lock) {
            checkActiveLocked()
            if (++pages > 1024) refuseLocked("total planning page budget")
            workLocked(1)
        }
    }

    fun node() {
        synchronized(lock) {
            checkActiveLocked()
            // Sized for default read.max-files (10,000) data files plus per-file partition values and schema nodes.
            if (++nodes > 32768) refuseLocked("total planning node budget")
            workLocked(1)
        }
    }

    fun work(amount: Int = 1) {
        synchronized(lock) {
            checkActiveLocked()
            workLocked(amount)
        }
    }

    private fun workLocked(amount: Int) {
        if (amount < 0 || amount > 131072 - work) refuseLocked("total planning work budget")
        work += amount
    }

    fun events(amount: Long, maximum: Long) {
        synchronized(lock) {
            checkActiveLocked()
            events = addBoundedLocked(events, amount, maximum, "total CDC events budget")
        }
    }

    fun value(value: Any?, depth: Int = 0) {
        if (depth > 64) abort(planningFailure("decoded value depth budget"))
        node()
        when (value) {
            is String -> text(value)
            is ByteArray -> byteCount(value.size.toLong())
            is List<*> -> value.forEach { value(it, depth + 1) }
            is Map<*, *> -> value.forEach { (key, item) -> value(key, depth + 1); value(item, depth + 1) }
            else -> byteCount(32)
        }
    }

    private fun byteCount(amount: Long) {
        synchronized(lock) {
            checkActiveLocked()
            bytes = addBoundedLocked(bytes, amount, MAX_PLANNING_BYTES, "total planning byte budget")
        }
    }

    fun file(maximum: Int) {
        synchronized(lock) {
            checkActiveLocked()
            if (++files > maximum) refuseLocked("total file descriptor budget")
        }
    }

    fun path(vararg values: String?) {
        synchronized(lock) {
            checkActiveLocked()
            for (value in values) {
                if (value == null) continue
                if (++paths > 20000) refuseLocked("total planning path budget")
                bytes = addBoundedLocked(bytes, value.length.toLong() * 3, MAX_PLANNING_BYTES, "total planning byte budget")
            }
        }
    }

    fun text(vararg values: String?) {
        synchronized(lock) {
            checkActiveLocked()
            for (value in values) {
                if (value == null) continue
                // UTF-8 upper bound, checked before allocating a second encoded copy.
                bytes = addBoundedLocked(bytes, value.length.toLong() * 3, MAX_PLANNING_BYTES, "total planning byte budget")
            }
        }
    }

    private companion object {
        const val MAX_PLANNING_BYTES = 16L * 1024 * 1024
    }
}

internal fun planningFailure(reason: String) =
    TrinoException(NOT_SUPPORTED, "DuckLake read budget exceeded or metadata invalid: $reason; incomplete plan")

internal fun deadlineFailure(timeoutSeconds: Int) =
    TrinoException(
        GENERIC_INTERNAL_ERROR,
        "DuckLake read query deadline expired (${timeoutSeconds}s)",
        SQLTimeoutException("DuckLake read query deadline expired"),
    )
