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

import dev.brikk.ducklake.catalog.DucklakeCommitOutcomeUnknownException
import dev.brikk.ducklake.catalog.DucklakeException
import dev.brikk.ducklake.catalog.DucklakeExpiryCleanupIncompleteException
import dev.brikk.ducklake.catalog.DucklakePostCommitException
import io.airlift.log.Logger
import io.trino.filesystem.Location
import java.io.OutputStream

/**
 * Wraps an output stream to enforce at-most-once terminal completion (`close()` OR `abort()`) and
 * guarantee that on Trino 484 [DucklakeTrinoApi.abortOutputStream] (`TrinoOutputStream.abort()`)
 * runs BEFORE any higher-level writer (such as `ParquetWriter`) can flush a footer and call
 * `close()` to publish/overwrite an unfinished object.
 *
 * On Trino 483 (`TrinoOutputStream.abort()` unavailable), [abort] closes the underlying stream to
 * release resources without deleting storage objects (explicit fail-closed behavior; partial 483
 * outputs are left for operator reconciliation).
 */
@Suppress("TooGenericExceptionCaught") // Observes and immediately rethrows any Throwable from write/flush so subsequent close() aborts instead of publishing.
internal class AbortableOutputStream(
        private val delegate: OutputStream,
) : OutputStream() {
    var terminated: Boolean = false
        private set
    private var writeFailed: Boolean = false

    override fun write(b: Int) {
        if (terminated) {
            return
        }
        try {
            delegate.write(b)
        }
        catch (t: Throwable) {
            writeFailed = true
            throw t
        }
    }

    override fun write(b: ByteArray, off: Int, len: Int) {
        if (terminated) {
            return
        }
        try {
            delegate.write(b, off, len)
        }
        catch (t: Throwable) {
            writeFailed = true
            throw t
        }
    }

    override fun flush() {
        if (terminated) {
            return
        }
        try {
            delegate.flush()
        }
        catch (t: Throwable) {
            writeFailed = true
            throw t
        }
    }

    override fun close() {
        if (terminated) {
            return
        }
        terminated = true
        // If write() or flush() threw (for example inside ParquetWriter.close() ->
        // OutputStreamSliceOutput.close()), abort the stream rather than calling delegate.close()
        // and accidentally publishing/overwriting a partial upload.
        if (writeFailed) {
            DucklakeTrinoApi.abortOutputStream(delegate)
        }
        else {
            delegate.close()
        }
    }

    /**
     * Aborts the underlying output stream BEFORE any higher-level writer finalizer can call
     * `close()`. Idempotent: once terminated by either `close()` or `abort()`, subsequent calls
     * are no-ops.
     */
    fun abort(): Boolean {
        if (terminated) {
            return false
        }
        terminated = true
        return DucklakeTrinoApi.abortOutputStream(delegate)
    }
}

/**
 * Shared output lifecycle helpers for partial RV-24 hardening.
 *
 * Scope (intentionally PARTIAL — RV-24 remains OPEN):
 * - Unfinished outputs (before `close()`) abort via [AbortableOutputStream.abort]: on Trino 484
 *   this calls `TrinoOutputStream.abort()` through unmodified `FileSystemModule` stacks
 *   (`Tracking`/`Cache`/`Tracing`/`Switching` -> native Local/S3/Memory) BEFORE `ParquetWriter`
 *   can finalize; on Trino 483 this closes the stream fail-closed without storage deletion.
 * - Closed/finished outputs (coordinator commit rejection, prior completed rollovers/groups/
 *   versions/delete files) are NOT deleted automatically because fragments do not carry verified
 *   worker-side ownership evidence matched to the same route; they remain OPEN for
 *   operator reconciliation.
 * - MERGE upstream cancellation between `storeMergedRows()` pages remains OPEN because Trino's
 *   `MergeWriterOperator.close()` does not invoke `ConnectorMergeSink.abort()`.
 */
internal object DucklakeOutputLifecycle {
    /**
     * Returns true ONLY when [failure] is a typed catalog exception that proves the catalog
     * transaction was rejected / rolled back before commit.
     */
    fun isDefiniteUnpublishedCatalogFailure(failure: Throwable): Boolean =
        failure is DucklakeException &&
            failure !is DucklakeCommitOutcomeUnknownException &&
            failure !is DucklakePostCommitException &&
            failure !is DucklakeExpiryCleanupIncompleteException

    /**
     * Best-effort abort for an unfinished non-Parquet output stream (e.g. Puffin). On Trino 484
     * calls `TrinoOutputStream.abort()`; on Trino 483 closes the stream fail-closed. Never masks
     * primary failures.
     */
    fun abortUnfinishedStreamOutput(
            trackedStream: AbortableOutputStream?,
            location: Location,
            log: Logger,
    ) {
        if (trackedStream == null) {
            return
        }
        runCatching { trackedStream.abort() }.onFailure { failure ->
            log.warn(failure, "Failed to abort output stream for %s", location)
        }
    }
}
