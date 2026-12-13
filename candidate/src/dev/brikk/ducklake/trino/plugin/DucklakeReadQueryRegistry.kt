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
 * statement cancellation controls, scoped page-source cancellation, and bounded idle retention.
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
    }

    private val owned = ThreadLocal<View>()
    private val queries = ConcurrentHashMap<String, QueryState>()
    private val detachedControls: MutableSet<DucklakeReadSessionControl> = ConcurrentHashMap.newKeySet()
    private val scopedControls = ConcurrentHashMap<Any, MutableSet<DucklakeReadSessionControl>>()
    private val closed = AtomicBoolean(false)

    fun currentView(): View? = owned.get()

    fun retainedQueryCount(): Int = queries.size

    fun beginQuery(queryId: String) {
        requireOpen()
        requireQueryId(queryId)
        val now = clock()
        queries.compute(queryId) { _, existing ->
            if (isRetained(existing, now)) {
                existing!!.lastTouchedNanos = now
                existing
            } else {
                existing?.retired = true
                newQueryState(now)
            }
        }
        evictIdleQueries(now)
    }

    fun <T> queryRead(queryId: String?, scope: Any?, action: Supplier<T>): T {
        if (queryId != null) requireQueryId(queryId)
        val current = owned.get()
        if (current != null) {
            if (queryId != null && current.queryId != queryId) {
                throw IllegalStateException(
                    "Nested DuckLake read query ID mismatch: active=${current.queryId}, requested=$queryId")
            }
            if (scope != null && current.scope != scope) {
                throw IllegalStateException("Nested DuckLake read cancellation scope mismatch")
            }
            current.budget.checkActive()
            return jdbc.readSession(action)
        }
        requireOpen()
        return if (queryId == null) runDetached(scope, action) else runForQuery(queryId, scope, action)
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
        var controls = emptyList<DucklakeReadSessionControl>()
        scopedControls.computeIfPresent(scope) { _, registered ->
            controls = registered.toList()
            null
        }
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
        controls.addAll(detachedControls)
        detachedControls.clear()
        for (scope in scopedControls.keys.toList()) {
            scopedControls.computeIfPresent(scope) { _, registered ->
                controls.addAll(registered)
                null
            }
        }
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
        registerScope(scope, control)
        if (closed.get()) {
            deregisterScope(scope, control)
            detachedControls.remove(control)
            cancelControls(listOf(control))
            requireOpen()
        }
        return try {
            executeView(View(null, control, budget, scope), action)
        } finally {
            deregisterScope(scope, control)
            detachedControls.remove(control)
        }
    }

    private fun <T> runForQuery(queryId: String, scope: Any?, action: Supplier<T>): T {
        val now = clock()
        lateinit var state: QueryState
        var control: DucklakeReadSessionControl? = null
        var expiredBeforeStart = false
        queries.compute(queryId) { _, existing ->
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
                expiredBeforeStart = true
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
        if (expiredBeforeStart) {
            evictIdleQueries(now)
            state.budget.abort(deadlineFailure(config.getReadTimeoutSeconds()))
        }
        val activeControl = checkNotNull(control)
        registerScope(scope, activeControl)
        try {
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
        evictIdleQueries(finishNow)
    }

    private fun <T> executeView(view: View, action: Supplier<T>): T {
        owned.set(view)
        return try {
            jdbc.readSession(view.control, Supplier {
                val result = action.get()
                view.budget.checkComplete()
                result
            })
        } finally {
            owned.remove()
        }
    }

    private fun retireAndCancelQuery(queryId: String) {
        var controls = emptyList<DucklakeReadSessionControl>()
        queries.computeIfPresent(queryId) { _, state ->
            state.retired = true
            state.budget.markCancelled()
            controls = state.controls.toList()
            null
        }
        // Snapshot atomically with registration/removal, then invoke drivers without a registry lock.
        // A blocking driver may still delay this caller; no executor, kill or late-worker guarantee.
        cancelControls(controls)
    }

    private fun registerScope(scope: Any?, control: DucklakeReadSessionControl) {
        if (scope == null) return
        scopedControls.compute(scope) { _, registered ->
            (registered ?: ConcurrentHashMap.newKeySet()).apply { add(control) }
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

    private fun newQueryState(now: Long): QueryState {
        val timeoutSeconds = config.getReadTimeoutSeconds()
        val deadlineNanos = now + TimeUnit.SECONDS.toNanos(timeoutSeconds.toLong())
        return QueryState(PlanningBudget(deadlineNanos, timeoutSeconds, clock), deadlineNanos, now)
    }

    private fun evictIdleQueries(now: Long) {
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

/** Shared thread-safe totals across ALL callbacks/views of one query (or one no-query read). */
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
    private var rows = 0L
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

    fun checkComplete() = checkActive()

    fun abort(exception: Throwable): Nothing {
        synchronized(lock) {
            if (failure == null) failure = exception
        }
        throw exception
    }

    // A failed page/call cannot be swallowed into a successful incomplete drain, regardless of
    // which supported driver/library exception type supplied the original diagnostic.
    @Suppress("TooGenericExceptionCaught")
    fun <T> attempt(action: () -> T): T {
        checkActive()
        return try {
            action()
        } catch (e: Exception) {
            abort(e)
        }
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
                physicalLocked(file.recordCount, maximum)
            }
        }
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
            if (++nodes > 16384) refuseLocked("total planning node budget")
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

    fun physical(amount: Long, maximum: Long) {
        synchronized(lock) {
            checkActiveLocked()
            physicalLocked(amount, maximum)
        }
    }

    private fun physicalLocked(amount: Long, maximum: Long) {
        if (amount < 0 || amount > maximum - rows) refuseLocked("total physical rows budget")
        rows += amount
    }

    fun logicalRow(maximum: Long) = physical(1, maximum)

    fun events(amount: Long, maximum: Long) {
        synchronized(lock) {
            checkActiveLocked()
            if (amount < 0 || amount > maximum - events) refuseLocked("total CDC events budget")
            events += amount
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
            byteCountLocked(amount)
        }
    }

    private fun byteCountLocked(amount: Long) {
        if (amount < 0 || amount > MAX_PLANNING_BYTES - bytes) refuseLocked("total planning byte budget")
        bytes += amount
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
                byteCountLocked(value.length.toLong() * 3)
            }
        }
    }

    fun text(vararg values: String?) {
        synchronized(lock) {
            checkActiveLocked()
            for (value in values) {
                if (value == null) continue
                // UTF-8 upper bound, checked before allocating a second encoded copy.
                byteCountLocked(value.length.toLong() * 3)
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
