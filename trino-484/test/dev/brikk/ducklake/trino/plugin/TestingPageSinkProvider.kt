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

import io.trino.spi.connector.ConnectorMergeSink
import io.trino.spi.connector.ConnectorMergeTableHandle
import io.trino.spi.connector.ConnectorPageSinkId
import io.trino.spi.connector.ConnectorPageSinkProvider
import io.trino.spi.connector.ConnectorSession
import io.trino.spi.connector.ConnectorTransactionHandle
import io.trino.spi.connector.MemoryContext
import java.util.Optional

internal fun testingCreateMergeSink(
        provider: ConnectorPageSinkProvider,
        transactionHandle: ConnectorTransactionHandle,
        session: ConnectorSession,
        mergeHandle: ConnectorMergeTableHandle,
        pageSinkId: ConnectorPageSinkId): ConnectorMergeSink =
        provider.createMergeSink(transactionHandle, session, mergeHandle, Optional.empty(), pageSinkId, MemoryContext.NO_LIMIT)
