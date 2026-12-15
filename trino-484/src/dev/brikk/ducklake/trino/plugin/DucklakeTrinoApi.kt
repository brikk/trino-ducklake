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

import io.airlift.slice.Slice
import io.trino.filesystem.TrinoOutputStream
import io.trino.parquet.ParquetTypeUtils
import io.trino.spi.block.BitArrayBlockEncoding
import io.trino.spi.block.BlockEncoding
import io.trino.spi.connector.ConnectorMergeSink
import io.trino.spi.connector.ConnectorMergeTableHandle
import io.trino.spi.connector.ConnectorMetadata
import io.trino.spi.connector.ConnectorOutputMetadata
import io.trino.spi.connector.ConnectorPageSinkId
import io.trino.spi.connector.ConnectorPageSinkProvider
import io.trino.spi.connector.ConnectorPageSourceProviderFactory
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.ConnectorTableCredentials
import io.trino.spi.connector.ConnectorTableHandle
import io.trino.spi.connector.ConnectorTransactionHandle
import io.trino.spi.connector.MemoryContext
import io.trino.spi.statistics.ComputedStatistics
import io.trino.spi.type.Type
import org.apache.parquet.format.Statistics
import org.apache.parquet.io.ColumnIO
import java.io.IOException
import java.io.OutputStream
import java.util.Optional

/** Compile-time adapters: no reflection, relaxed SPI checks, or cross-version jar mixing. */
abstract class DucklakeMetadataSpi : ConnectorMetadata {
    protected abstract fun finishDucklakeMerge(
        session: ConnectorSession,
        mergeTableHandle: ConnectorMergeTableHandle,
        fragments: Collection<Slice>)

    override fun finishMerge(session: ConnectorSession, mergeTableHandle: ConnectorMergeTableHandle,
        sourceTableHandles: List<ConnectorTableHandle>, fragments: Collection<Slice>,
        computedStatistics: Collection<ComputedStatistics>): Optional<ConnectorOutputMetadata> {
        finishDucklakeMerge(session, mergeTableHandle, fragments)
        return Optional.empty()
    }
}

abstract class DucklakePageSinkProviderSpi : ConnectorPageSinkProvider {
    protected abstract fun createDucklakeMergeSink(session: ConnectorSession, mergeHandle: ConnectorMergeTableHandle,
        reportMemory: (Long) -> Unit): ConnectorMergeSink

    override fun createMergeSink(transactionHandle: ConnectorTransactionHandle, session: ConnectorSession,
        mergeHandle: ConnectorMergeTableHandle, tableCredentials: Optional<ConnectorTableCredentials>, pageSinkId: ConnectorPageSinkId,
        memoryContext: MemoryContext): ConnectorMergeSink =
        createDucklakeMergeSink(session, mergeHandle, memoryContext::setBytes)
}

abstract class DucklakePageSourceProviderFactorySpi : ConnectorPageSourceProviderFactory {
    protected abstract fun createDucklakePageSourceProvider(reportMemory: (Long) -> Unit): DucklakePageSourceProvider

    override fun createPageSourceProvider(memoryContext: MemoryContext): DucklakePageSourceProvider =
        createDucklakePageSourceProvider(memoryContext::setBytes)

    // Maintenance CALLs are not table scans and do not receive a scan memory context.
    fun createPageSourceProvider(): DucklakePageSourceProvider = createDucklakePageSourceProvider { }
}

internal object DucklakeTrinoApi {
    // BOOLEAN uses bit-packed blocks on 484.
    val additionalSpillBlockEncodings: List<BlockEncoding> = listOf(BitArrayBlockEncoding())

    fun arrayElementColumn(elementType: Type, column: ColumnIO): ColumnIO = ParquetTypeUtils.getArrayElementColumn(elementType, column)

    /** Parquet format 1.18.1 (Trino 484 BOM) exposes Statistics.nan_count. */
    const val supportsParquetStatNanCount: Boolean = true

    /**
     * Trino 484 provides [TrinoOutputStream.abort], which forwards through `TrackingOutputStream`
     * and `CacheOutputStream` to the concrete stream (`LocalOutputStream` closes and deletes;
     * `S3OutputStream` discards buffered/multipart uploads without PUTting or overwriting
     * preexisting objects; `MemoryOutputStream` discards its buffer without committing).
     */
    const val supportsOutputStreamAbort: Boolean = true

    @Throws(IOException::class)
    fun abortOutputStream(stream: OutputStream): Boolean {
        if (stream is TrinoOutputStream) {
            stream.abort()
            return true
        }
        stream.close()
        return false
    }

    fun parquetStatNanCount(statistics: Statistics): Long? =
        if (statistics.isSetNan_count()) statistics.nan_count else null

    @Suppress("UnusedParameter", "FunctionOnlyReturningConstant") // 483 scans raw footer bytes for field 9.
    fun readFooterNanCounts(footerBytes: ByteArray): List<List<Long?>>? = null
}
