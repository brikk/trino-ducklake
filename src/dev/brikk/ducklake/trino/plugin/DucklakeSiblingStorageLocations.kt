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

import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeCleanupLimits.MAX_PATH_LENGTH
import dev.brikk.ducklake.catalog.DucklakeFileKind
import dev.brikk.ducklake.catalog.DucklakeScheduledFileReference
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.resolveCleanupFilePath
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.resolveCleanupReference
import dev.brikk.ducklake.trino.plugin.DucklakeProcedureSupport.resolveCleanupScope
import dev.brikk.ducklake.trino.plugin.DucklakeStorageRootRegistry.Companion.failIsolation
import java.sql.Connection
import java.sql.DriverManager
import java.sql.ResultSet
import java.util.Properties

/**
 * Reads retained data/delete files and the deletion queue through the sibling's pinned catalog
 * session. Catalog 0.20.0 has no public format 1.0 pages for storage scope history, so page that
 * history through direct JDBC against the same warehouse and head snapshot.
 */
internal class DucklakeSiblingStorageLocations(
        private val catalog: DucklakeCatalog,
        config: DucklakeConfig,
) {
    private val url = config.getCatalogDatabaseUrl()
    private val user = config.getCatalogDatabaseUser()
    private val password = config.getCatalogDatabasePassword()
    private val configuredRoot = config.getDataPath()
    private val format = config.getCatalogFormatVersion()

    fun visitRoots(budget: Budget, visit: (String) -> Unit) {
        budget.checkActive()
        configuredRoot?.takeIf { it.isNotBlank() }?.let(visit)
        val jdbcUrl = checkNotNull(url) { "Missing sibling catalog JDBC URL" }
        val usesJdbcIsolation = jdbcUrl.startsWith("jdbc:postgresql:") || jdbcUrl.startsWith("jdbc:mysql:")
        // A separate connection must reach the same database. In-memory DuckDB and the catalog
        // library's wrapped Quack URLs do not have that guarantee.
        val fileDuckDb = jdbcUrl.startsWith("jdbc:duckdb:/")
        check(format == "1.0" && (usesJdbcIsolation || fileDuckDb)) {
            "Sibling catalog does not have a supported format 1.0 direct JDBC metadata route"
        }
        val properties = Properties()
        user?.let { properties.setProperty("user", it) }
        password?.let { properties.setProperty("password", it) }
        DriverManager.getConnection(jdbcUrl, properties).use { connection ->
            if (usesJdbcIsolation) {
                connection.transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ
                connection.isReadOnly = true
            }
            connection.autoCommit = false
            check(readGlobalMetadata(connection, "version") == format) {
                "Sibling catalog metadata format does not match the mounted format"
            }
            val root = checkNotNull(readGlobalMetadata(connection, "data_path") ?: configuredRoot) {
                "No discoverable sibling data_path"
            }
            visit(root)
            val snapshot = readHead(connection)
            budget.checkActive()
            catalog.queryReadSession(null) {
                check(catalog.currentSnapshotId == snapshot && (catalog.getCleanupDataPath() ?: configuredRoot) == root) {
                    "Sibling catalog changed while reading storage ownership"
                }
                visitRetainedFiles(root, budget, visit)
                visitScheduledFiles(root, budget, visit)
            }
            visitPages(connection, SCHEMA_PAGE, snapshot, budget) { row ->
                visit(resolveScope(root, row, 3))
            }
            visitPages(connection, TABLE_PAGE, snapshot, budget) { row ->
                check(row.getObject(5) != null) { "Sibling table version has no discoverable schema" }
                val schemaRoot = resolveScope(root, row, 6)
                visit(resolveScope(schemaRoot, row, 3))
            }
            connection.rollback()
        }
    }

    private fun visitRetainedFiles(root: String, budget: Budget, visit: (String) -> Unit) {
        for (kind in DucklakeFileKind.entries) {
            var afterId: Long? = null
            while (true) {
                val limit = budget.nextPageLimit()
                val page = catalog.listRetainedFileReferencePage(kind, afterId, limit)
                check(page.size <= limit) { "Oversized sibling retained-file reference page" }
                for (file in page) {
                    budget.consumeItem()
                    check(file.fileId > (afterId ?: -1)) { "Sibling retained-file cursor did not advance" }
                    visit(checkNotNull(resolveCleanupReference(file.pathRef, root)) {
                        "Cannot resolve sibling retained-file path"
                    })
                    afterId = file.fileId
                }
                if (page.size < limit) break
            }
        }
    }

    private fun visitScheduledFiles(root: String, budget: Budget, visit: (String) -> Unit) {
        var after: DucklakeScheduledFileReference? = null
        while (true) {
            val limit = budget.nextPageLimit()
            val page = catalog.listScheduledFileReferencePage(after, limit)
            check(page.size <= limit) { "Oversized sibling scheduled-file reference page" }
            for (file in page) {
                budget.consumeItem()
                check(file.dataFileId >= (after?.dataFileId ?: 0) && file != after) {
                    "Sibling scheduled-file cursor did not advance"
                }
                visit(checkNotNull(resolveCleanupFilePath(file.path, file.pathIsRelative, root)) {
                    "Cannot resolve sibling scheduled-file path"
                })
                after = file
            }
            if (page.size < limit) return
        }
    }

    private fun readGlobalMetadata(connection: Connection, key: String): String? =
        connection.prepareStatement(
                "SELECT substr(m.value, 1, $PATH_PROBE_LENGTH) FROM ducklake_metadata m " +
                        "WHERE m.key = ? AND m.scope IS NULL LIMIT 2").use { statement ->
            statement.setString(1, key)
            statement.executeQuery().use { rows ->
                val value = if (rows.next()) rows.getString(1) else null
                check(!rows.next()) { "Duplicate sibling catalog metadata key: $key" }
                value
            }
        }

    private fun readHead(connection: Connection): Long =
        connection.prepareStatement("SELECT snapshot_id FROM ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1").use { statement ->
            statement.executeQuery().use { rows ->
                check(rows.next())
                val snapshot = rows.getLong(1)
                check(!rows.wasNull() && snapshot >= 0) { "Missing sibling catalog head snapshot" }
                snapshot
            }
        }

    private fun visitPages(
            connection: Connection,
            sql: String,
            snapshot: Long,
            budget: Budget,
            visitRow: (ResultSet) -> Unit,
    ) {
        connection.prepareStatement(sql).use { statement ->
            statement.setLong(1, snapshot)
            var cursor = ScopeVersion(-1, -1)
            var previousLocation: ScopeLocation? = null
            while (true) {
                val limit = budget.nextPageLimit()
                statement.setLong(2, cursor.id)
                statement.setLong(3, cursor.id)
                statement.setLong(4, cursor.beginSnapshot)
                // Inspect one extra key so duplicate versions cannot hide across page boundaries.
                statement.setInt(5, limit + 1)
                statement.executeQuery().use { rows ->
                    repeat(limit) {
                        if (!rows.next()) return
                        budget.consumeItem()
                        val version = ScopeVersion(rows.getLong(1), rows.getLong(2))
                        check(version > cursor) { "Sibling storage location cursor did not advance" }
                        val relative = rows.getBoolean(4).takeUnless { rows.wasNull() }
                        val schemaId = rows.getLong(5).takeUnless { rows.wasNull() }
                        val location = ScopeLocation(rows.getString(3), relative, schemaId)
                        // Relative file references use the last owner row in catalog 0.20.0.
                        // Refuse ambiguous history instead of assuming older files used that row.
                        check(version.id != cursor.id || location == previousLocation) {
                            "Sibling storage location changed across retained owner versions"
                        }
                        visitRow(rows)
                        cursor = version
                        previousLocation = location
                    }
                    if (!rows.next()) return
                    check(ScopeVersion(rows.getLong(1), rows.getLong(2)) > cursor) {
                        "Duplicate sibling storage location version"
                    }
                }
            }
        }
    }

    private fun resolveScope(parent: String, row: ResultSet, pathColumn: Int): String {
        val path = row.getString(pathColumn)
        val relative = row.getBoolean(pathColumn + 1)
        val relativeFlag = if (row.wasNull()) null else relative
        return checkNotNull(resolveCleanupScope(path, relativeFlag, parent)) {
            "Cannot resolve bounded sibling scope path"
        }
    }

    private data class ScopeVersion(val id: Long, val beginSnapshot: Long) : Comparable<ScopeVersion> {
        override fun compareTo(other: ScopeVersion): Int =
            if (id == other.id) beginSnapshot.compareTo(other.beginSnapshot) else id.compareTo(other.id)
    }

    private data class ScopeLocation(val path: String?, val relative: Boolean?, val schemaId: Long?)

    internal class Budget(
            private val batchSize: Int,
            private var remainingItems: Long,
            private var remainingPathChars: Long,
            private val checkNotCancelled: () -> Unit,
    ) {
        private var remainingPages = MAX_LOCATION_PAGES

        fun checkActive() = checkNotCancelled()

        fun nextPageLimit(): Int {
            checkNotCancelled()
            if (remainingPages == 0) failIsolation("sibling storage location page budget exhausted")
            remainingPages--
            return minOf(batchSize.toLong(), remainingItems + 1).toInt()
        }

        fun consumeItem() {
            checkNotCancelled()
            if (remainingItems == 0L) failIsolation("sibling storage location item budget exhausted")
            remainingItems--
        }

        fun chargePath(path: String) {
            if (path.length > remainingPathChars) failIsolation("sibling storage location path-size budget exhausted")
            remainingPathChars -= path.length
        }
    }

    private companion object {
        const val MAX_LOCATION_PAGES = 10_000
        const val PATH_PROBE_LENGTH = MAX_PATH_LENGTH + 1
        const val SCHEMA_PAGE = """
            WITH head(id) AS (SELECT CAST(? AS DECIMAL(19, 0)))
            SELECT s.schema_id, s.begin_snapshot, substr(s.path, 1, $PATH_PROBE_LENGTH), s.path_is_relative, NULL
            FROM ducklake_schema s CROSS JOIN head
            WHERE s.begin_snapshot <= head.id
              AND (s.schema_id > ? OR (s.schema_id = ? AND s.begin_snapshot > ?))
            ORDER BY s.schema_id, s.begin_snapshot LIMIT ?
        """
        const val TABLE_PAGE = """
            WITH head(id) AS (SELECT CAST(? AS DECIMAL(19, 0)))
            SELECT t.table_id, t.begin_snapshot, substr(t.path, 1, $PATH_PROBE_LENGTH), t.path_is_relative,
                   s.schema_id, substr(s.path, 1, $PATH_PROBE_LENGTH), s.path_is_relative
            FROM ducklake_table t CROSS JOIN head
            LEFT JOIN ducklake_schema s ON s.schema_id = t.schema_id AND s.begin_snapshot = (
                SELECT max(sv.begin_snapshot) FROM ducklake_schema sv
                WHERE sv.schema_id = t.schema_id AND sv.begin_snapshot <= head.id
            )
            WHERE t.begin_snapshot <= head.id
              AND (t.table_id > ? OR (t.table_id = ? AND t.begin_snapshot > ?))
            ORDER BY t.table_id, t.begin_snapshot LIMIT ?
        """
    }
}
