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
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import io.trino.spi.connector.ColumnHandle
import io.trino.spi.connector.ConnectorTableHandle
import io.trino.spi.connector.Constraint
import io.trino.spi.connector.ConstraintApplicationResult
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.TimestampType.TIMESTAMP_MICROS
import io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS
import io.trino.spi.type.Type
import java.util.Optional

/** `applyFilter`: splits a constraint into partition-enforced and residual (unenforced) domains. */
internal class DucklakeFilterPushdown(private val catalog: DucklakeCatalog)
{
    fun applyFilter(handle: ConnectorTableHandle, constraint: Constraint): Optional<ConstraintApplicationResult<ConnectorTableHandle>>
    {
        if (isFilterExemptHandle(handle)) {
            return Optional.empty()
        }

        val table = handle as DucklakeTableHandle

        val summary: TupleDomain<ColumnHandle> = constraint.summary

        val newEnforced: TupleDomain<DucklakeColumnHandle>
        val newUnenforced: TupleDomain<DucklakeColumnHandle>
        if (summary.isAll) {
            newEnforced = TupleDomain.all()
            newUnenforced = TupleDomain.all()
        }
        else {
            val newPredicate: TupleDomain<DucklakeColumnHandle> = extractDucklakePredicate(summary)

            val partitionSpecs: List<DucklakePartitionSpec> = catalog.getPartitionSpecs(
                    table.tableId, table.snapshotId)

            val enforced: ImmutableMap.Builder<DucklakeColumnHandle, Domain> = ImmutableMap.builder()
            val unenforced: ImmutableMap.Builder<DucklakeColumnHandle, Domain> = ImmutableMap.builder()

            if (!newPredicate.isNone) {
                for (entry in newPredicate.getDomains().orElse(emptyMap()).entries) {
                    if (isPartitionPrunable(partitionSpecs, entry.key)) {
                        // Keep in both predicates: connector can use safe partition transforms for
                        // file pruning, while Trino still evaluates the residual predicate.
                        enforced.put(entry.key, entry.value)
                    }
                    unenforced.put(entry.key, entry.value)
                }
            }

            newEnforced = if (newPredicate.isNone)
                TupleDomain.none()
            else
                toTupleDomain(enforced.buildOrThrow())
            newUnenforced = if (newPredicate.isNone)
                TupleDomain.all()
            else
                toTupleDomain(unenforced.buildOrThrow())
        }

        val combinedEnforced: TupleDomain<DucklakeColumnHandle> = table.enforcedPredicate.intersect(newEnforced)
        val combinedUnenforced: TupleDomain<DucklakeColumnHandle> = table.unenforcedPredicate.intersect(newUnenforced)

        if (combinedEnforced == table.enforcedPredicate
                && combinedUnenforced == table.unenforcedPredicate) {
            return Optional.empty()
        }

        val newHandle = table.copy(
                unenforcedPredicate = combinedUnenforced,
                enforcedPredicate = combinedEnforced)

        val remainingFilter: TupleDomain<ColumnHandle> = newUnenforced.transformKeys(ColumnHandle::class.java::cast)

        return Optional.of(ConstraintApplicationResult(
                newHandle,
                remainingFilter,
                constraint.expression,
                false))
    }

    internal companion object {
        private val TEMPORAL_PARTITION_TYPES: Set<Type> = setOf(DATE, TIMESTAMP_MILLIS, TIMESTAMP_MICROS, TIMESTAMP_TZ_MILLIS, TIMESTAMP_TZ_MICROS)

        /**
         * Single source of truth for which (transform, columnType) pairs may prune data files.
         * Both filter pushdown and split pruning consult this rule so mixed-transform specs (such
         * as `(x, bucket(8, x))` or `(year(ts), bucket(8, ts))`) keep safe identity/temporal
         * pruning without letting an unverified transform exclude matching files.
         */
        fun supportsPartitionPruning(transform: DucklakePartitionTransform, columnType: Type): Boolean =
                transform.isIdentity() || (transform.isTemporal() && columnType in TEMPORAL_PARTITION_TYPES)

        /** Table handles with no TupleDomain pushdown surface (predicates stay in the engine filter). */
        private fun isFilterExemptHandle(handle: ConnectorTableHandle): Boolean =
                handle is DucklakeMetadataTableHandle || handle is ChangeFeedTableHandle

        private fun isPartitionPrunable(
                specs: List<DucklakePartitionSpec>,
                column: DucklakeColumnHandle): Boolean
        {
            if (specs.isEmpty()) {
                return false
            }

            // A predicate can only prune files if EVERY active spec's first partition field on the
            // column uses a safely prunable transform (preserving baseline first-field admission so
            // bucket-first specs such as `(bucket(N, c), c)` or `(bucket(N, c), year(c))` are not
            // admitted to partition pruning). Residuals always remain in Trino because
            // pre-partition files, retired-spec files, imported files without partition values,
            // and inlined rows cannot be proved by active-spec partition values.
            return specs.all { spec ->
                val firstField = spec.fields.firstOrNull { it.columnId == column.columnId }
                firstField != null && supportsPartitionPruning(firstField.transform, column.columnType)
            }
        }

        fun extractDucklakePredicate(summary: TupleDomain<ColumnHandle>): TupleDomain<DucklakeColumnHandle>
        {
            if (summary.isNone) {
                return TupleDomain.none()
            }

            val domains: Map<ColumnHandle, Domain> = summary.getDomains().orElse(null)
                    ?: return TupleDomain.all()

            val ducklakeDomains: ImmutableMap.Builder<DucklakeColumnHandle, Domain> = ImmutableMap.builder()
            for ((columnHandle, domain) in domains) {
                // Only push down primitive types (arrays/complex types can't be pruned)
                if (columnHandle is DucklakeColumnHandle && columnHandle.columnType.typeParameters.isEmpty()) {
                    ducklakeDomains.put(columnHandle, domain)
                }
            }

            val result: Map<DucklakeColumnHandle, Domain> = ducklakeDomains.buildOrThrow()
            if (result.isEmpty()) {
                return TupleDomain.all()
            }
            return TupleDomain.withColumnDomains(result)
        }

        fun toTupleDomain(domains: Map<DucklakeColumnHandle, Domain>): TupleDomain<DucklakeColumnHandle>
        {
            if (domains.isEmpty()) {
                return TupleDomain.all()
            }
            return TupleDomain.withColumnDomains(domains)
        }
    }
}
