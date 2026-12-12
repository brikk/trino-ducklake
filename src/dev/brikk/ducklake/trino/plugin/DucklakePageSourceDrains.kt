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

import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorPageSource
import io.trino.spi.connector.ConnectorPageSource.NOT_BLOCKED
import io.trino.spi.connector.SourcePage
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException

/**
 * SPI-compliant synchronous drain for [ConnectorPageSource]s. Respects
 * [ConnectorPageSource.isBlocked] instead of spinning on null pages, checks thread interruption
 * for cooperative cancellation, always closes the source, and preserves [TrinoException] identity
 * when a blocked future completes exceptionally.
 */
internal object DucklakePageSourceDrains {
    fun drain(pageSource: ConnectorPageSource, onPage: (SourcePage) -> Unit) {
        pageSource.use { source ->
            while (!source.isFinished) {
                if (Thread.currentThread().isInterrupted) {
                    throw CancellationException("Page source drain interrupted")
                }
                val blocked = source.isBlocked()
                if (blocked !== NOT_BLOCKED && (!blocked.isDone || blocked.isCompletedExceptionally)) {
                    awaitUnblocked(blocked)
                    continue
                }
                val page = source.nextSourcePage
                if (page != null) {
                    onPage(page)
                }
            }
        }
    }

    fun awaitUnblocked(blocked: CompletableFuture<*>) {
        val failure: Throwable = try {
            blocked.get()
            return
        }
        catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            CancellationException("Page source drain interrupted").apply { initCause(e) }
        }
        catch (e: ExecutionException) {
            e.cause ?: e
        }
        throw unwrapBlockedFailure(failure)
    }

    private fun unwrapBlockedFailure(failure: Throwable): Throwable = when (failure) {
        is TrinoException, is Error, is RuntimeException -> failure
        else -> TrinoException(GENERIC_INTERNAL_ERROR, "Page source failed while blocked", failure)
    }
}
