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
import dev.brikk.ducklake.catalog.DucklakeDeleteFragment
import dev.brikk.ducklake.catalog.DucklakeWriteFragment
import io.airlift.json.JsonCodec
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.plugin.hive.parquet.ParquetWriterConfig
import io.trino.spi.NodeVersion
import io.trino.spi.PageIndexerFactory
import io.trino.spi.PageSorter
import io.trino.spi.connector.ConnectorInsertTableHandle
import io.trino.spi.connector.ConnectorMergeSink
import io.trino.spi.connector.ConnectorMergeTableHandle
import io.trino.spi.connector.ConnectorOutputTableHandle
import io.trino.spi.connector.ConnectorPageSink
import io.trino.spi.connector.ConnectorPageSinkId
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.ConnectorTableCredentials
import io.trino.spi.connector.ConnectorTransactionHandle
import java.util.Optional

class DucklakePageSinkProvider @Inject constructor(
    private val fileSystemFactory: DucklakeFileSystemFactory,
    private val fragmentCodec: JsonCodec<DucklakeWriteFragment>,
    private val deleteFragmentCodec: JsonCodec<DucklakeDeleteFragment>,
    private val parquetWriterConfig: ParquetWriterConfig,
    parquetReaderConfig: ParquetReaderConfig,
    private val fileFormatDataSourceStats: FileFormatDataSourceStats,
    nodeVersion: NodeVersion,
    private val pageIndexerFactory: PageIndexerFactory,
    private val pageSorter: PageSorter,
    private val config: DucklakeConfig
)
        : DucklakePageSinkProviderSpi() {
    private val parquetReaderOptions: ParquetReaderOptions = parquetReaderConfig.toParquetReaderOptions()
    private val trinoVersion: String = nodeVersion.toString()

    override fun createPageSink(
            transactionHandle: ConnectorTransactionHandle,
            session: ConnectorSession,
            outputTableHandle: ConnectorOutputTableHandle,
            tableCredentials: Optional<ConnectorTableCredentials>,
            pageSinkId: ConnectorPageSinkId): ConnectorPageSink =
            createPageSink(outputTableHandle as DucklakeWritableTableHandle, session)

    override fun createPageSink(
            transactionHandle: ConnectorTransactionHandle,
            session: ConnectorSession,
            insertTableHandle: ConnectorInsertTableHandle,
            tableCredentials: Optional<ConnectorTableCredentials>,
            pageSinkId: ConnectorPageSinkId): ConnectorPageSink =
            createPageSink(insertTableHandle as DucklakeWritableTableHandle, session)

    override fun createDucklakeMergeSink(
            session: ConnectorSession,
            mergeHandle: ConnectorMergeTableHandle,
            reportMemory: (Long) -> Unit): ConnectorMergeSink {
        requireWritesAllowed(session)
        val ducklakeMergeHandle = mergeHandle as DucklakeMergeTableHandle
        DucklakeSnapshotResolver.requireUnpinnedTableHandle(ducklakeMergeHandle.tableHandle)

        val writerOptions = ParquetWriterOptions.builder()
                .setMaxBlockSize(parquetWriterConfig.rowGroupSize)
                .setMaxPageSize(parquetWriterConfig.pageSize)
                .setMaxPageValueCount(parquetWriterConfig.pageValueCount)
                .setBatchSize(parquetWriterConfig.batchSize)
                .build()

        // Defer insert-sink construction until the first actual inserted row so pure DELETE and
        // delete-only MERGE do not build Parquet write schemas or write-side validators (RV-18b).
        val insertSinkFactory: () -> ConnectorPageSink = {
            createPageSink(ducklakeMergeHandle.insertHandle, session)
        }

        // Lineage-preserving rewrites (session write_row_lineage): a SECOND lazy insert
        // sink embeds the original rowid column into UPDATE-rewritten rows.
        val lineageSinkFactory: (() -> ConnectorPageSink)? =
                if (DucklakeSessionProperties.isWriteRowLineage(session) &&
                        DucklakeSessionProperties.FORMAT_PARQUET.equals(
                                ducklakeMergeHandle.insertHandle.fileFormat, ignoreCase = true)) {
                    { createPageSink(ducklakeMergeHandle.insertHandle, session, writeRowLineage = true) }
                } else {
                    null
                }

        return DucklakeMergeSink(
                ducklakeMergeHandle,
                fileSystemFactory.create(session),
                deleteFragmentCodec,
                writerOptions,
                parquetReaderOptions,
                fileFormatDataSourceStats,
                trinoVersion,
                DucklakeSessionProperties.isWriteDeletionVectors(session),
                insertSinkFactory,
                lineageSinkFactory,
                reportMemory)
    }

    private fun createPageSink(
            handle: DucklakeWritableTableHandle,
            session: ConnectorSession,
            writeRowLineage: Boolean = false): DucklakePageSink {
        requireWritesAllowed(session)
        return DucklakePageSink(
                    handle,
                    fileSystemFactory.create(session),
                    fragmentCodec,
                    parquetWriterConfig,
                    trinoVersion,
                    pageIndexerFactory,
                    pageSorter,
                    writeRowLineage,
                    config.getWriteMaxOpenPartitionWriters())
    }

    private fun requireWritesAllowed(session: ConnectorSession) {
        if (config.isEnableFinal11Reads()) throw io.trino.spi.TrinoException(
            io.trino.spi.StandardErrorCode.NOT_SUPPORTED, "Experimental final-1.1 consumer is read-only")
        DucklakeSnapshotResolver.requireWritable(config, session)
    }
}
