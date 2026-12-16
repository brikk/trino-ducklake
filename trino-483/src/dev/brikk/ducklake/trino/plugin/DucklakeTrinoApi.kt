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
import io.trino.parquet.ParquetTypeUtils
import io.trino.spi.block.BlockEncoding
import io.trino.spi.connector.ConnectorMergeSink
import io.trino.spi.connector.ConnectorMergeTableHandle
import io.trino.spi.connector.ConnectorMetadata
import io.trino.spi.connector.ConnectorPageSinkId
import io.trino.spi.connector.ConnectorPageSinkProvider
import io.trino.spi.connector.ConnectorPageSourceProviderFactory
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.ConnectorTableCredentials
import io.trino.spi.connector.ConnectorTableHandle
import io.trino.spi.connector.ConnectorTransactionHandle
import io.trino.spi.statistics.ComputedStatistics
import io.trino.spi.type.Type
import org.apache.parquet.format.Statistics
import org.apache.parquet.io.ColumnIO
import shaded.parquet.org.apache.thrift.TException
import shaded.parquet.org.apache.thrift.protocol.TCompactProtocol
import shaded.parquet.org.apache.thrift.protocol.TProtocolUtil
import shaded.parquet.org.apache.thrift.transport.TIOStreamTransport
import java.io.ByteArrayInputStream
import java.io.IOException
import java.io.OutputStream
import java.util.Optional

/** Compile-time adapters: only the selected server's SPI is present in the plugin. */
abstract class DucklakeMetadataSpi : ConnectorMetadata {
    protected abstract fun finishDucklakeMerge(
        session: ConnectorSession,
        mergeTableHandle: ConnectorMergeTableHandle,
        fragments: Collection<Slice>)

    override fun finishMerge(session: ConnectorSession, mergeTableHandle: ConnectorMergeTableHandle,
        sourceTableHandles: List<ConnectorTableHandle>, fragments: Collection<Slice>,
        computedStatistics: Collection<ComputedStatistics>) =
        finishDucklakeMerge(session, mergeTableHandle, fragments)
}

abstract class DucklakePageSinkProviderSpi : ConnectorPageSinkProvider {
    protected abstract fun createDucklakeMergeSink(session: ConnectorSession, mergeHandle: ConnectorMergeTableHandle,
        reportMemory: (Long) -> Unit): ConnectorMergeSink

    override fun createMergeSink(transactionHandle: ConnectorTransactionHandle, session: ConnectorSession,
        mergeHandle: ConnectorMergeTableHandle, tableCredentials: Optional<ConnectorTableCredentials>,
        pageSinkId: ConnectorPageSinkId): ConnectorMergeSink =
        createDucklakeMergeSink(session, mergeHandle) { }
}

abstract class DucklakePageSourceProviderFactorySpi : ConnectorPageSourceProviderFactory {
    protected abstract fun createDucklakePageSourceProvider(reportMemory: (Long) -> Unit): DucklakePageSourceProvider

    override fun createPageSourceProvider(): DucklakePageSourceProvider = createDucklakePageSourceProvider { }
}

internal object DucklakeTrinoApi {
    // BOOLEAN uses the shared ByteArrayBlockEncoding on 483.
    val additionalSpillBlockEncodings: List<BlockEncoding> = emptyList()

    @Suppress("UnusedParameter") // 484's equivalent helper needs the logical element type.
    fun arrayElementColumn(elementType: Type, column: ColumnIO): ColumnIO = ParquetTypeUtils.getArrayElementColumn(column)

    /** Parquet format 1.17.1 (Trino 483 BOM) does not expose Statistics.nan_count. */
    const val supportsParquetStatNanCount: Boolean = false

    /**
     * Trino 483 returns plain [OutputStream] with no `abort()` API. Unfinished output aborts close
     * the stream to release descriptors/memory and fail closed without deleting storage objects
     * (leaving partial 483 outputs to operator reconciliation).
     */
    const val supportsOutputStreamAbort: Boolean = false

    @Throws(IOException::class)
    fun abortOutputStream(stream: OutputStream): Boolean {
        stream.close()
        return false
    }

    @Suppress("UnusedParameter", "FunctionOnlyReturningConstant") // 484 reads Statistics.nan_count (1.18+).
    fun parquetStatNanCount(statistics: Statistics): Long? = null

    private const val THRIFT_STOP: Byte = 0
    private const val THRIFT_I64: Byte = 10
    private const val THRIFT_STRUCT: Byte = 12
    private const val THRIFT_LIST: Byte = 15
    private const val FILE_METADATA_ROW_GROUPS_FIELD_ID: Short = 4
    private const val ROW_GROUP_COLUMNS_FIELD_ID: Short = 1
    private const val COLUMN_CHUNK_META_DATA_FIELD_ID: Short = 3
    private const val COLUMN_META_DATA_STATISTICS_FIELD_ID: Short = 12
    private const val STATISTICS_NAN_COUNT_FIELD_ID: Short = 9
    private const val DEFAULT_THRIFT_MAX_MESSAGE_SIZE: Int = 104_857_600

    /**
     * Parquet format 1.17.1 drops `Statistics.nan_count` (Thrift field 9) when deserializing
     * `FileMetaData`. Walk the raw Thrift Compact footer bytes to extract `nan_count` per
     * `[rowGroupIndex][columnIndex]` so `add_files` validates and extracts Parquet 1.18+
     * `nan_count` identically to Trino 484.
     */
    @Throws(IOException::class)
    fun readFooterNanCounts(footerBytes: ByteArray): List<List<Long?>>? {
        try {
            val transport = TIOStreamTransport(ByteArrayInputStream(footerBytes))
            transport.configuration.maxMessageSize = maxOf(footerBytes.size, DEFAULT_THRIFT_MAX_MESSAGE_SIZE)
            transport.updateKnownMessageSize(0L)
            return readFileMetaDataNanCounts(TCompactProtocol(transport))
        }
        catch (e: TException) {
            throw IOException("Failed to decode parquet footer nan_count metadata", e)
        }
    }

    private fun readFileMetaDataNanCounts(protocol: TCompactProtocol): List<List<Long?>> {
        var rowGroups: List<List<Long?>> = emptyList()
        protocol.readStructBegin()
        while (true) {
            val field = protocol.readFieldBegin()
            if (field.type == THRIFT_STOP) {
                break
            }
            if (field.id == FILE_METADATA_ROW_GROUPS_FIELD_ID && field.type == THRIFT_LIST) {
                rowGroups = readRowGroupsNanCounts(protocol)
            }
            else {
                TProtocolUtil.skip(protocol, field.type)
            }
            protocol.readFieldEnd()
        }
        protocol.readStructEnd()
        return rowGroups
    }

    private fun readRowGroupsNanCounts(protocol: TCompactProtocol): List<List<Long?>> {
        val list = protocol.readListBegin()
        val result = if (list.elemType == THRIFT_STRUCT) {
            List(list.size) { readRowGroupNanCounts(protocol) }
        }
        else {
            repeat(list.size) { TProtocolUtil.skip(protocol, list.elemType) }
            emptyList()
        }
        protocol.readListEnd()
        return result
    }

    private fun readRowGroupNanCounts(protocol: TCompactProtocol): List<Long?> {
        var columns: List<Long?> = emptyList()
        protocol.readStructBegin()
        while (true) {
            val field = protocol.readFieldBegin()
            if (field.type == THRIFT_STOP) {
                break
            }
            if (field.id == ROW_GROUP_COLUMNS_FIELD_ID && field.type == THRIFT_LIST) {
                columns = readColumnsNanCounts(protocol)
            }
            else {
                TProtocolUtil.skip(protocol, field.type)
            }
            protocol.readFieldEnd()
        }
        protocol.readStructEnd()
        return columns
    }

    private fun readColumnsNanCounts(protocol: TCompactProtocol): List<Long?> {
        val list = protocol.readListBegin()
        val result = if (list.elemType == THRIFT_STRUCT) {
            List(list.size) { readColumnChunkNanCount(protocol) }
        }
        else {
            repeat(list.size) { TProtocolUtil.skip(protocol, list.elemType) }
            emptyList()
        }
        protocol.readListEnd()
        return result
    }

    private fun readColumnChunkNanCount(protocol: TCompactProtocol): Long? {
        var nanCount: Long? = null
        protocol.readStructBegin()
        while (true) {
            val field = protocol.readFieldBegin()
            if (field.type == THRIFT_STOP) {
                break
            }
            if (field.id == COLUMN_CHUNK_META_DATA_FIELD_ID && field.type == THRIFT_STRUCT) {
                nanCount = readColumnMetaDataNanCount(protocol)
            }
            else {
                TProtocolUtil.skip(protocol, field.type)
            }
            protocol.readFieldEnd()
        }
        protocol.readStructEnd()
        return nanCount
    }

    private fun readColumnMetaDataNanCount(protocol: TCompactProtocol): Long? {
        var nanCount: Long? = null
        protocol.readStructBegin()
        while (true) {
            val field = protocol.readFieldBegin()
            if (field.type == THRIFT_STOP) {
                break
            }
            if (field.id == COLUMN_META_DATA_STATISTICS_FIELD_ID && field.type == THRIFT_STRUCT) {
                nanCount = readStatisticsNanCount(protocol)
            }
            else {
                TProtocolUtil.skip(protocol, field.type)
            }
            protocol.readFieldEnd()
        }
        protocol.readStructEnd()
        return nanCount
    }

    private fun readStatisticsNanCount(protocol: TCompactProtocol): Long? {
        var nanCount: Long? = null
        protocol.readStructBegin()
        while (true) {
            val field = protocol.readFieldBegin()
            if (field.type == THRIFT_STOP) {
                break
            }
            if (field.id == STATISTICS_NAN_COUNT_FIELD_ID && field.type == THRIFT_I64) {
                nanCount = protocol.readI64()
            }
            else {
                TProtocolUtil.skip(protocol, field.type)
            }
            protocol.readFieldEnd()
        }
        protocol.readStructEnd()
        return nanCount
    }
}
