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
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.DucklakePartitionField
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import dev.brikk.ducklake.catalog.DucklakeTable
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.Constraint
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.IntegerType.INTEGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.entry
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.util.Optional
import java.util.UUID
import java.util.function.Supplier

/**
 * Regression for the partition-evolution mis-fill: identity partition constant-fill must
 * key the stored {@code partition_key_index -> partition_value} pairs through the spec the
 * file was actually WRITTEN under, never the table's currently-active spec. Each spec
 * numbers its keys from 0, and {@code ducklake_file_partition_value} carries no
 * partition_id, so mapping an old-spec file's values through the active spec would surface
 * the wrong column's value as data.
 */
class TestDucklakeIdentityPartitionSpecMismatch {

    private val dataFileId = 7L

    // Active spec (partition_id = 200): identity partition, key index 0 -> column 10.
    private val activeSpec = DucklakePartitionSpec(
        200L,
        1L,
        listOf(DucklakePartitionField(0, 10L, DucklakePartitionTransform.IDENTITY)),
    )

    // The file's stored value: key index 0 -> "OLD". Under the active spec key 0 is column
    // 10, but this file was written under a different (retired) spec where key 0 meant a
    // different column.
    private val partitionValuesByFile = mapOf(
        dataFileId to listOf(DucklakeFilePartitionValue(dataFileId, 0, "OLD")),
    )

    @Test
    fun fileFromForeignSpecIsNotConstantFilled() {
        val result = DucklakeSplitManager.buildIdentityPartitionValues(
            dataFileId,
            100L, // written under retired spec 100, not the active 200
            Optional.of(activeSpec),
            partitionValuesByFile,
        )

        // Must decline to fill rather than map "OLD" into column 10 (the wrong column).
        assertThat(result).isEmpty()
    }

    @Test
    fun fileFromActiveSpecIsConstantFilled() {
        val result = DucklakeSplitManager.buildIdentityPartitionValues(
            dataFileId,
            200L, // same spec as the active one
            Optional.of(activeSpec),
            partitionValuesByFile,
        )

        assertThat(result).containsExactly(entry(10L, "OLD"))
    }

    @Test
    fun fileWithNoPartitionIdTrustsActiveSpec() {
        // Backward-compat: an absent partition_id keeps the prior behavior (trust the
        // active spec). Such files carry no foreign-spec values to mis-map.
        val result = DucklakeSplitManager.buildIdentityPartitionValues(
            dataFileId,
            null,
            Optional.of(activeSpec),
            partitionValuesByFile,
        )

        assertThat(result).containsExactly(entry(10L, "OLD"))
    }

    @Test
    fun explicitNullPartitionValueIsPreservedAndNeverSubstitutesInitialDefault() {
        val nullPartitionValues = mapOf(
                dataFileId to listOf(DucklakeFilePartitionValue(dataFileId, 0, null)))
        val built = DucklakeSplitManager.buildIdentityPartitionValues(
                dataFileId,
                200L,
                Optional.of(activeSpec),
                nullPartitionValues)
        assertThat(built).containsKey(10L)
        assertThat(built[10L]).isNull()

        val hiveNull = DucklakeSplitManager.parseHivePartitionColumnValues(
                "/warehouse/p=__HIVE_DEFAULT_PARTITION__/file.parquet",
                mapOf(10L to "p"))
        assertThat(hiveNull).containsKey(10L)
        assertThat(hiveNull[10L]).isNull()

        val colWithDefault = DucklakeColumnHandle(10L, "p", INTEGER, true, initialDefault = "42")
        val splitWithExplicitNull = DucklakeSplit(
                "memory:///f.parquet",
                emptyList(),
                0L,
                1L,
                100L,
                "parquet",
                TupleDomain.all(),
                0L,
                emptyMap(),
                mapOf(10L to null),
                emptyMap(),
                emptySet(),
                Optional.empty(),
                1L,
                null,
                emptyMap(),
                dataFileId,
                false,
                emptySet())
        assertThat(10L in splitWithExplicitNull.partitionValuesByColumnId).isTrue()
        assertThat(DucklakeReadStrategy.Format10.missingColumnBlock(colWithDefault, splitWithExplicitNull).isNull(0)).isTrue()
        assertThat(DucklakeReadStrategy.Final11(DucklakeReadWorkLimits(DucklakeConfig()))
                .missingColumnBlock(colWithDefault, splitWithExplicitNull).isNull(0)).isTrue()

        // Control: truly absent partition metadata still applies initialDefault on Format10.
        val splitWithoutPartition = splitWithExplicitNull.copy(partitionValuesByColumnId = emptyMap())
        assertThat(10L in splitWithoutPartition.partitionValuesByColumnId).isFalse()
        val defaultBlock = DucklakeReadStrategy.Format10.missingColumnBlock(colWithDefault, splitWithoutPartition)
        assertThat(defaultBlock.isNull(0)).isFalse()
        assertThat(INTEGER.getInt(defaultBlock, 0)).isEqualTo(42)
    }

    @Test
    fun ordinaryScanOf8193PartitionedFilesUsesConfiguredReadWorkLimitsWhileCdcKeepsStrictCap() {
        val fileCount = 8193
        val spec = DucklakePartitionSpec(
                1L, 10L, listOf(DucklakePartitionField(0, 2L, DucklakePartitionTransform.IDENTITY)))
        val files = (1L..fileCount.toLong()).map { id ->
            DucklakeDataFile(
                    id, 10L, 1L, null, id, "memory:///f_$id.parquet", false, "parquet",
                    1L, 100L, 0L, id, 1L, null, null, null, null, null, null, null)
        }
        val valueBatches = mutableListOf<Int>()
        val catalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "readSession" -> (args[0] as Supplier<*>).get()
                "getCurrentSnapshotId" -> 1L
                "getSnapshot" -> DucklakeSnapshot(args[0] as Long, java.time.Instant.EPOCH, 0L, 0L, 0L)
                "getDataPath" -> "memory:///"
                "getSchema" -> DucklakeSchema(1L, UUID(0, 1), 1L, null, "test_schema", "memory:///", false)
                "getTableById" -> DucklakeTable(10L, UUID(0, 2), 1L, null, 1L, "wide_part", "memory:///", false)
                "getDataFiles" -> files
                "getInlinedDataInfos" -> emptyList<Any>()
                "hasInlinedDeletes", "hasPartialDeleteFilesRequiringSnapshotFilter" -> false
                "getPartitionSpecs" -> listOf(spec)
                "getFilePartitionValues" -> files.associate { f ->
                    f.dataFileId to listOf(DucklakeFilePartitionValue(f.dataFileId, 0, "p_${f.dataFileId}"))
                }
                "getPartitionSpecsByIds" -> listOf(spec)
                "getFilePartitionValuesByFileIds" -> {
                    @Suppress("UNCHECKED_CAST")
                    val ids = args[1] as Collection<Long>
                    valueBatches.add(ids.size)
                    ids.associateWith { fid -> listOf(DucklakeFilePartitionValue(fid, 0, "p_$fid")) }
                }
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        val handle = DucklakeTableHandle("test_schema", "wide_part", 10L, 1L)

        // 1. Ordinary format-1.0 scan of 8,193 partitioned files succeeds; table-scan metadata loader
        //    batches in <= 256-ID chunks.
        val format10Config = DucklakeConfig().setDataPath("memory:///")
        val splitManager10 = DucklakeSplitManager(
                catalog, format10Config, DucklakePathResolver(catalog, format10Config), NoopSplitAffinityProvider())
        val splits10 = allConnectorSplits(splitManager10, handle, Constraint.alwaysTrue())
        assertThat(splits10).hasSize(fileCount)
        assertThat((splits10.first() as DucklakeSplit).partitionValuesByColumnId).containsExactly(entry(2L, "p_1"))
        assertThat((splits10.last() as DucklakeSplit).partitionValuesByColumnId).containsExactly(entry(2L, "p_8193"))

        val tableScanMeta = DucklakeFileReadMetadata.load(
                catalog, 10L, files, FileReadMetadataBudget.forTableScan(DucklakeReadWorkLimits(format10Config)))
        assertThat(tableScanMeta.partitionValuesByColumnId(files.first(), files.first().path)).containsExactly(entry(2L, "p_1"))
        assertThat(tableScanMeta.partitionValuesByColumnId(files.last(), files.last().path)).containsExactly(entry(2L, "p_8193"))
        assertThat(valueBatches).hasSize(33)
        assertThat(valueBatches).allSatisfy { assertThat(it).isLessThanOrEqualTo(DucklakeFileReadMetadata.ID_LOOKUP_BATCH_SIZE) }

        // 2. Ordinary final-1.1 scan with default read.max-files (10,000) succeeds for 8,193 files.
        valueBatches.clear()
        val final11DefaultConfig = DucklakeConfig().setDataPath("memory:///").setEnableFinal11Reads(true)
        val splitManager11 = DucklakeSplitManager(
                catalog, final11DefaultConfig, DucklakePathResolver(catalog, final11DefaultConfig), NoopSplitAffinityProvider())
        val splits11 = allConnectorSplits(splitManager11, handle, Constraint.alwaysTrue())
        assertThat(splits11).hasSize(fileCount)

        // 3. Configured lower read.max-files (8,000) still refuses ordinary scan and loader.
        val lowerConfig = DucklakeConfig().setDataPath("memory:///").setEnableFinal11Reads(true).setReadMaxFiles(8000)
        val lowerLimits = DucklakeReadWorkLimits(lowerConfig)
        val lowerSplitManager = DucklakeSplitManager(
                catalog, lowerConfig, DucklakePathResolver(catalog, lowerConfig), NoopSplitAffinityProvider())
        assertThatThrownBy { allConnectorSplits(lowerSplitManager, handle, Constraint.alwaysTrue()) }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("DuckLake read budget exceeded")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())

        assertThatThrownBy {
            DucklakeFileReadMetadata.load(catalog, 10L, files, FileReadMetadataBudget.forTableScan(lowerLimits))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("DuckLake read budget exceeded")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())

        // 4. CDC keeps the strict shared 8,192-file cap even under format-1.0 or default final-1.1 config.
        assertThatThrownBy {
            DucklakeFileReadMetadata.load(
                    catalog, 10L, files, FileReadMetadataBudget.forChangeFeed(DucklakeReadWorkLimits(format10Config)))
        }
                .isInstanceOf(TrinoException::class.java)
                .hasMessageContaining("exceeded file budget (8192)")
                .extracting { (it as TrinoException).errorCode }
                .isEqualTo(NOT_SUPPORTED.toErrorCode())
    }
}
