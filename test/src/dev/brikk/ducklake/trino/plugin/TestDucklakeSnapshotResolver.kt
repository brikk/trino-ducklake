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

import com.google.common.collect.ImmutableMap
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.JdbcDucklakeCatalog
import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.READ_SNAPSHOT_ID
import dev.brikk.ducklake.trino.plugin.DucklakeSessionProperties.Companion.READ_SNAPSHOT_TIMESTAMP
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorSession
import io.trino.testing.TestingConnectorSession
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.Optional

class TestDucklakeSnapshotResolver {
    private var catalog: DucklakeCatalog? = null
    private var sessionProperties: DucklakeSessionProperties? = null

    @BeforeEach
    @Throws(Exception::class)
    fun setUp() {
        catalog = JdbcDucklakeCatalog(DucklakeTestCatalogEnvironment.createDucklakeConfig().toCatalogConfig())
        sessionProperties = DucklakeSessionProperties()
    }

    @AfterEach
    fun tearDown() {
        if (catalog != null) {
            catalog!!.close()
        }
    }

    @Test
    fun testQuerySnapshotOverridesSessionAndCatalog() {
        val currentSnapshotId = catalog!!.currentSnapshotId
        val resolver = DucklakeSnapshotResolver(catalog!!, currentSnapshotId + 1_000_000, null)
        val session: ConnectorSession = createSession(ImmutableMap.of(READ_SNAPSHOT_ID, currentSnapshotId + 2_000_000))

        val resolvedSnapshotId = resolver.resolveSnapshotId(session, currentSnapshotId, null)

        assertThat(resolvedSnapshotId).isEqualTo(currentSnapshotId)
    }

    @Test
    fun testSessionSnapshotOverridesCatalogDefault() {
        val currentSnapshotId = catalog!!.currentSnapshotId
        val resolver = DucklakeSnapshotResolver(catalog!!, currentSnapshotId + 1_000_000, null)
        val session: ConnectorSession = createSession(ImmutableMap.of(READ_SNAPSHOT_ID, currentSnapshotId))

        assertThat(resolver.resolveSnapshotId(session)).isEqualTo(currentSnapshotId)
    }

    @Test
    fun testSessionTimestampSnapshotResolution() {
        val currentSnapshot: DucklakeSnapshot = catalog!!.getSnapshot(catalog!!.currentSnapshotId)!!
        val sessionTimestamp: Instant = currentSnapshot.snapshotTime.plusMillis(1)
        val expectedSnapshotId = catalog!!.getSnapshotAtOrBefore(sessionTimestamp)!!.snapshotId
        val resolver = DucklakeSnapshotResolver(catalog!!, null, null)
        val session: ConnectorSession = createSession(ImmutableMap.of(
                READ_SNAPSHOT_TIMESTAMP,
                sessionTimestamp.toString()))

        assertThat(resolver.resolveSnapshotId(session)).isEqualTo(expectedSnapshotId)
    }

    @Test
    fun testCatalogDefaultSnapshotUsedWhenSessionUnset() {
        val currentSnapshotId = catalog!!.currentSnapshotId
        val resolver = DucklakeSnapshotResolver(catalog!!, currentSnapshotId, null)

        assertThat(resolver.resolveSnapshotId(createSession(ImmutableMap.of()))).isEqualTo(currentSnapshotId)
    }

    @Test
    fun testCatalogDefaultSnapshotTimestampUsedWhenSessionUnset() {
        val currentSnapshot: DucklakeSnapshot = catalog!!.getSnapshot(catalog!!.currentSnapshotId)!!
        val catalogDefaultTimestamp: Instant = currentSnapshot.snapshotTime.plusMillis(1)
        val expectedSnapshotId = catalog!!.getSnapshotAtOrBefore(catalogDefaultTimestamp)!!.snapshotId
        val resolver = DucklakeSnapshotResolver(catalog!!, null, catalogDefaultTimestamp)

        assertThat(resolver.resolveSnapshotId(createSession(ImmutableMap.of()))).isEqualTo(expectedSnapshotId)
    }

    @Test
    fun testFallsBackToCurrentSnapshotWhenNoOverrides() {
        val resolver = DucklakeSnapshotResolver(catalog!!, null, null)

        assertThat(resolver.resolveSnapshotId(createSession(ImmutableMap.of()))).isEqualTo(catalog!!.currentSnapshotId)
    }

    @Test
    fun testSessionSnapshotPropertiesAreMutuallyExclusive() {
        val currentSnapshotId = catalog!!.currentSnapshotId
        val currentSnapshot: DucklakeSnapshot = catalog!!.getSnapshot(currentSnapshotId)!!
        val resolver = DucklakeSnapshotResolver(catalog!!, null, null)
        val session: ConnectorSession = createSession(ImmutableMap.of(
                READ_SNAPSHOT_ID, currentSnapshotId,
                READ_SNAPSHOT_TIMESTAMP, currentSnapshot.snapshotTime.toString()))

        assertThatThrownBy { resolver.resolveSnapshotId(session) }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("mutually exclusive")
    }

    @Test
    fun testQuerySnapshotReferenceMustBeExclusive() {
        val currentSnapshotId = catalog!!.currentSnapshotId
        val currentSnapshotTime: Instant = catalog!!.getSnapshot(currentSnapshotId)!!.snapshotTime
        val resolver = DucklakeSnapshotResolver(catalog!!, null, null)

        assertThatThrownBy { resolver.resolveSnapshotId(createSession(ImmutableMap.of()), currentSnapshotId, currentSnapshotTime) }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("cannot set both snapshot ID and snapshot timestamp")
    }

    @Test
    fun testResolveSnapshotAtOrBeforeTimestamp() {
        val currentSnapshotId = catalog!!.currentSnapshotId
        val currentSnapshotTime: Instant = catalog!!.getSnapshot(currentSnapshotId)!!.snapshotTime
        val resolver = DucklakeSnapshotResolver(catalog!!, null, null)

        assertThat(resolver.resolveSnapshotIdAtOrBefore(currentSnapshotTime)).isEqualTo(currentSnapshotId)
        assertThatThrownBy { resolver.resolveSnapshotIdAtOrBefore(Instant.EPOCH) }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("No DuckLake snapshot exists at or before timestamp")
    }

    @Test
    fun testRequireWritableRefusesSessionAndCatalogPinsEvenWhenEqualToCurrent() {
        val currentSnapshotId = catalog!!.currentSnapshotId
        val currentSnapshotTime: Instant = catalog!!.getSnapshot(currentSnapshotId)!!.snapshotTime
        val unpinnedSession = createSession(ImmutableMap.of())
        val unpinnedResolver = DucklakeSnapshotResolver(catalog!!, null, null)

        assertThat(unpinnedResolver.isUserReadPinned(unpinnedSession)).isFalse()
        unpinnedResolver.requireWritable(unpinnedSession)

        // Internal format-1.1 per-transaction snapshot pin is distinct from a user read pin.
        val internal11Resolver = DucklakeSnapshotResolver(catalog!!, null, null, pinCurrentSnapshot = true)
        assertThat(internal11Resolver.isUserReadPinned(unpinnedSession)).isFalse()
        internal11Resolver.requireWritable(unpinnedSession)

        val sessionIdPin = createSession(ImmutableMap.of(READ_SNAPSHOT_ID, currentSnapshotId))
        assertThat(unpinnedResolver.isUserReadPinned(sessionIdPin)).isTrue()
        assertThat(internal11Resolver.isUserReadPinned(sessionIdPin)).isTrue()
        assertRefusedWithNotSupported({ unpinnedResolver.requireWritable(sessionIdPin) }, READ_SNAPSHOT_ID, "reset")

        val sessionTsPin = createSession(ImmutableMap.of(READ_SNAPSHOT_TIMESTAMP, currentSnapshotTime.toString()))
        assertThat(unpinnedResolver.isUserReadPinned(sessionTsPin)).isTrue()
        assertRefusedWithNotSupported({ unpinnedResolver.requireWritable(sessionTsPin) }, READ_SNAPSHOT_TIMESTAMP, "reset")

        val bothSessionPins = createSession(ImmutableMap.of(
                READ_SNAPSHOT_ID, currentSnapshotId,
                READ_SNAPSHOT_TIMESTAMP, currentSnapshotTime.toString()))
        assertRefusedWithNotSupported({ unpinnedResolver.requireWritable(bothSessionPins) }, READ_SNAPSHOT_ID, READ_SNAPSHOT_TIMESTAMP)

        val catalogIdResolver = DucklakeSnapshotResolver(catalog!!, currentSnapshotId, null)
        assertThat(catalogIdResolver.isUserReadPinned(unpinnedSession)).isTrue()
        assertRefusedWithNotSupported({ catalogIdResolver.requireWritable(unpinnedSession) }, "default-snapshot-id", "unpinned catalog")

        val catalogTsResolver = DucklakeSnapshotResolver(catalog!!, null, currentSnapshotTime)
        assertThat(catalogTsResolver.isUserReadPinned(unpinnedSession)).isTrue()
        assertRefusedWithNotSupported({ catalogTsResolver.requireWritable(unpinnedSession) }, "default-snapshot-timestamp", "unpinned catalog")
    }

    private fun assertRefusedWithNotSupported(action: () -> Unit, vararg expectedSubstrings: String) {
        assertThatThrownBy(action)
                .isInstanceOf(TrinoException::class.java)
                .satisfies({ error ->
                    val trinoError = error as TrinoException
                    assertThat(trinoError.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                    for (substring in expectedSubstrings) {
                        assertThat(trinoError.message).contains(substring)
                    }
                })
    }

    private fun createSession(propertyValues: Map<String, Any>): ConnectorSession {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(sessionProperties!!.getSessionProperties())
                .setPropertyValues(propertyValues)
                .build()
    }
}
