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

import java.util.concurrent.ConcurrentHashMap

/**
 * Holds one [DucklakeMetadata] per open Trino transaction.
 *
 * Catalog writes are not deferred to [commit]: the catalog library has no transaction spanning
 * several calls, so every metadata write publishes its own catalog snapshot when it runs. Trino
 * only runs writes in autocommit transactions here ([DucklakeConnector.isSingleStatementWritesOnly]),
 * so [commit] just releases the transaction and its write lease. [rollback] undoes the one thing a failed statement
 * can leave half done: a CTAS table whose data never published.
 */
open class DucklakeTransactionManager @Inject constructor(private val metadataFactory: DucklakeMetadataFactory)
{
    private val transactions: MutableMap<DucklakeTransactionHandle, TransactionState> = ConcurrentHashMap()

    open fun begin(transaction: DucklakeTransactionHandle)
    {
        transactions[transaction] = TransactionState(metadataFactory.create())
    }

    open fun getMetadata(transaction: io.trino.spi.connector.ConnectorTransactionHandle): DucklakeMetadata
    {
        @Suppress("UNCHECKED_CAST")
        val state = (transactions as Map<Any, TransactionState>)[transaction]
            ?: throw IllegalArgumentException("Unknown transaction: $transaction")
        return state.metadata
    }

    internal fun resolveSnapshotId(
            transaction: io.trino.spi.connector.ConnectorTransactionHandle,
            session: io.trino.spi.connector.ConnectorSession): Long =
        getMetadata(transaction).resolveSnapshotId(session)

    internal fun resolvePinnedSnapshotId(
            transaction: io.trino.spi.connector.ConnectorTransactionHandle,
            session: io.trino.spi.connector.ConnectorSession): Long? {
        @Suppress("UNCHECKED_CAST")
        val state = (transactions as Map<Any, TransactionState>)[transaction]
        return state?.metadata?.resolvePinnedSnapshotId(session)
    }

    internal fun catalogStatsGuardBudget(
            transaction: io.trino.spi.connector.ConnectorTransactionHandle?,
            queryId: String?,
            maxFiles: Int,
            maxBytes: Long): DucklakeCatalogStatsGuard.SharedBudget
    {
        @Suppress("UNCHECKED_CAST")
        val state = transaction?.let { (transactions as Map<Any, TransactionState>)[it] }
                ?: return DucklakeCatalogStatsGuard.SharedBudget(maxFiles, maxBytes)
        return state.catalogStatsGuardBudget(queryId, maxFiles, maxBytes)
    }

    internal fun activeTransactionCount(): Int = transactions.size

    open fun commit(transaction: DucklakeTransactionHandle)
    {
        release(transaction).closeWriteActivity()
    }

    open fun rollback(transaction: DucklakeTransactionHandle)
    {
        val metadata = release(transaction)
        try {
            metadata.dropUnpublishedCreatedTables()
        }
        finally {
            metadata.closeWriteActivity()
        }
    }

    private fun release(transaction: DucklakeTransactionHandle): DucklakeMetadata =
        transactions.remove(transaction)?.metadata ?: throw IllegalArgumentException("Unknown transaction: $transaction")

    private class TransactionState(val metadata: DucklakeMetadata) {
        private val statsGuardBudgets: MutableMap<String, DucklakeCatalogStatsGuard.SharedBudget> = ConcurrentHashMap()

        fun catalogStatsGuardBudget(
                queryId: String?,
                maxFiles: Int,
                maxBytes: Long): DucklakeCatalogStatsGuard.SharedBudget =
            statsGuardBudgets.computeIfAbsent(queryId ?: TRANSACTION_SCOPE_KEY) {
                DucklakeCatalogStatsGuard.SharedBudget(maxFiles, maxBytes)
            }
    }

    private companion object {
        const val TRANSACTION_SCOPE_KEY: String = ""
    }
}
