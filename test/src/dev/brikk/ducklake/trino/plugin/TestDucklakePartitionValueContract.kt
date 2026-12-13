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

import com.fasterxml.jackson.databind.JsonDeserializer
import com.fasterxml.jackson.databind.node.ObjectNode
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.DucklakePartitionField
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import dev.brikk.ducklake.catalog.DucklakeSnapshot
import io.airlift.json.ObjectMapperProvider
import io.airlift.slice.Slices
import io.airlift.units.DataSize
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystemFactory
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.parquet.ParquetReaderOptions
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.DynamicFilter
import io.trino.spi.predicate.Domain
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.Type
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import io.trino.type.TypeDeserializer
import org.apache.parquet.format.CompressionCodec
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.time.Instant
import java.time.LocalDate
import java.util.Optional
import java.util.function.Supplier

/**
 * Unit contracts for RV-16a-e: Hive path decoding, three-state partition values
 * (absent / explicit NULL / empty string), split wire serialization, projection
 * with `initialDefault`, typed value validation, and conservative identity/bucket handling.
 */
internal class TestDucklakePartitionValueContract {

    private val mapper = ObjectMapperProvider().apply {
        setJsonDeserializers(mapOf<Class<*>, JsonDeserializer<*>>(Type::class.java to TypeDeserializer(TESTING_TYPE_MANAGER)))
    }.get()

    @Test
    fun buildIdentityPartitionValuesPreservesExplicitNullEmptyAndAbsentDistinctly() {
        val spec = DucklakePartitionSpec(
            10L,
            1L,
            listOf(
                DucklakePartitionField(0, 100L, DucklakePartitionTransform.IDENTITY),
                DucklakePartitionField(1, 200L, DucklakePartitionTransform.IDENTITY),
                DucklakePartitionField(2, 300L, DucklakePartitionTransform.IDENTITY),
            ),
        )
        val valuesByFile = mapOf(
            7L to listOf(
                DucklakeFilePartitionValue(7L, 0, null), // explicit SQL NULL
                DucklakeFilePartitionValue(7L, 1, ""),   // explicit empty string
                // key 2 intentionally absent
            ),
        )

        val resolved: Map<Long, String?> = DucklakeSplitManager.buildIdentityPartitionValues(
            7L,
            10L,
            Optional.of(spec),
            valuesByFile,
        )

        assertThat(resolved).containsKey(100L)
        assertThat(resolved[100L]).isNull()
        assertThat(resolved).containsEntry(200L, "")
        assertThat(resolved).doesNotContainKey(300L)
    }

    @Test
    fun buildIdentityPartitionValuesHandlesIdentityAndBucketConservatively() {
        val bucketFirstSpec = DucklakePartitionSpec(
            20L,
            1L,
            listOf(
                DucklakePartitionField(0, 100L, DucklakePartitionTransform.BUCKET, 4),
                DucklakePartitionField(1, 100L, DucklakePartitionTransform.IDENTITY),
            ),
        )
        // Explicit NULL on identity field must remain explicit NULL (not absent, not bucket value).
        val withNullIdentity: Map<Long, String?> = DucklakeSplitManager.buildIdentityPartitionValues(
            1L,
            20L,
            Optional.of(bucketFirstSpec),
            mapOf(
                1L to listOf(
                    DucklakeFilePartitionValue(1L, 0, null),
                    DucklakeFilePartitionValue(1L, 1, null),
                ),
            ),
        )
        assertThat(withNullIdentity).containsKey(100L)
        assertThat(withNullIdentity[100L]).isNull()

        // Bucket present but identity absent must keep column absent (never project bucket id as value).
        val withBucketOnly: Map<Long, String?> = DucklakeSplitManager.buildIdentityPartitionValues(
            2L,
            20L,
            Optional.of(bucketFirstSpec),
            mapOf(2L to listOf(DucklakeFilePartitionValue(2L, 0, "3"))),
        )
        assertThat(withBucketOnly).doesNotContainKey(100L)

        // Empty string identity alongside bucket preserves empty string.
        val withEmptyIdentity: Map<Long, String?> = DucklakeSplitManager.buildIdentityPartitionValues(
            3L,
            20L,
            Optional.of(bucketFirstSpec),
            mapOf(
                3L to listOf(
                    DucklakeFilePartitionValue(3L, 0, "2"),
                    DucklakeFilePartitionValue(3L, 1, ""),
                ),
            ),
        )
        assertThat(withEmptyIdentity).containsEntry(100L, "")
    }

    @Test
    fun parseHivePartitionColumnValuesPreservesNullEmptyEscapedAndAbsent() {
        val path = "/warehouse/my%20region=us%20east/empty_col=/null_col=__HIVE_DEFAULT_PARTITION__/a%3Db=c%3Dd/file=ignored.parquet"
        val keysByColumnId = mapOf(
            1L to "my region",
            2L to "empty_col",
            3L to "null_col",
            4L to "a%3Db",
            5L to "absent_col",
        )

        val resolved: Map<Long, String?> = DucklakeSplitManager.parseHivePartitionColumnValues(path, keysByColumnId)

        assertThat(resolved).containsEntry(1L, "us east")
        assertThat(resolved).containsEntry(2L, "")
        assertThat(resolved).containsKey(3L)
        assertThat(resolved[3L]).isNull()
        assertThat(resolved).containsEntry(4L, "c=d")
        assertThat(resolved).doesNotContainKey(5L)
    }

    @Test
    fun splitWireFormatDistinguishesAbsentExplicitNullEmptyAndDecodedValues() {
        val partitionValues: Map<Long, String?> = linkedMapOf(
            2L to null,
            3L to "",
            4L to "us east",
        )
        val split = testingDucklakeSplit(
            dataFilePath = "file:///data.parquet",
            deleteFilePaths = emptyList(),
            rowIdStart = 0L,
            recordCount = 10L,
            fileSizeBytes = 100L,
            fileFormat = "parquet",
            fileStatisticsDomain = TupleDomain.all(),
            partitionValuesByColumnId = partitionValues,
        )

        val decoded = mapper.readValue(mapper.writeValueAsBytes(split), DucklakeSplit::class.java)

        assertThat(decoded).isEqualTo(split)
        assertThat(decoded.partitionValuesByColumnId).doesNotContainKey(1L)
        assertThat(decoded.partitionValuesByColumnId).containsKey(2L)
        assertThat(decoded.partitionValuesByColumnId[2L]).isNull()
        assertThat(decoded.partitionValuesByColumnId).containsEntry(3L, "")
        assertThat(decoded.partitionValuesByColumnId).containsEntry(4L, "us east")
        assertThat(decoded.retainedSizeInBytes).isGreaterThan(0L)
    }

    @Test
    fun missingColumnProjectionNeverSubstitutesInitialDefaultForExplicitNullOrEmpty() {
        val varcharCol = DucklakeColumnHandle(2L, "tag", VARCHAR, true, "fallback")
        val intCol = DucklakeColumnHandle(3L, "code", INTEGER, true, "42")

        val explicitNullSplit = testingDucklakeSplit(
            "file:///data.parquet", emptyList(), 0L, 1L, 10L, "parquet", TupleDomain.all(),
            partitionValuesByColumnId = mapOf(2L to null, 3L to null),
        )
        val emptySplit = testingDucklakeSplit(
            "file:///data.parquet", emptyList(), 0L, 1L, 10L, "parquet", TupleDomain.all(),
            partitionValuesByColumnId = mapOf(2L to "", 3L to ""),
        )
        val absentSplit = testingDucklakeSplit(
            "file:///data.parquet", emptyList(), 0L, 1L, 10L, "parquet", TupleDomain.all(),
            partitionValuesByColumnId = emptyMap(),
        )

        val format10 = DucklakeReadStrategy.Format10
        // Explicit NULL stays NULL (never falls back to initialDefault).
        assertThat(format10.missingColumnBlock(varcharCol, explicitNullSplit).isNull(0)).isTrue()
        assertThat(format10.missingColumnBlock(intCol, explicitNullSplit).isNull(0)).isTrue()

        // Empty string stays "" for VARCHAR and fails loudly for INTEGER.
        val emptyVarcharBlock = format10.missingColumnBlock(varcharCol, emptySplit)
        assertThat(emptyVarcharBlock.isNull(0)).isFalse()
        assertThat(VARCHAR.getSlice(emptyVarcharBlock, 0).toStringUtf8()).isEqualTo("")
        assertThatThrownBy { format10.missingColumnBlock(intCol, emptySplit) }
            .isInstanceOfSatisfying(TrinoException::class.java) {
                assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
            }
            .hasMessageContaining("partition value")

        val malformedSplit = testingDucklakeSplit(
            "file:///data.parquet", emptyList(), 0L, 1L, 10L, "parquet", TupleDomain.all(),
            partitionValuesByColumnId = mapOf(3L to "not-an-int"),
        )
        assertThatThrownBy { format10.missingColumnBlock(intCol, malformedSplit) }
            .isInstanceOfSatisfying(TrinoException::class.java) {
                assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
            }
            .hasMessageContaining("partition value")

        // Truly absent uses initialDefault.
        val defaultVarcharBlock = format10.missingColumnBlock(varcharCol, absentSplit)
        assertThat(VARCHAR.getSlice(defaultVarcharBlock, 0).toStringUtf8()).isEqualTo("fallback")
        val defaultIntBlock = format10.missingColumnBlock(intCol, absentSplit)
        assertThat(INTEGER.getInt(defaultIntBlock, 0)).isEqualTo(42)

        // Final11 also projects explicit NULL without triggering unqualified initialDefault refusal.
        val final11 = DucklakeReadStrategy.Final11(DucklakeReadWorkLimits(DucklakeConfig()))
        assertThat(final11.missingColumnBlock(varcharCol, explicitNullSplit).isNull(0)).isTrue()
        assertThat(final11.missingColumnBlock(intCol, explicitNullSplit).isNull(0)).isTrue()
        assertThat(VARCHAR.getSlice(final11.missingColumnBlock(varcharCol, emptySplit), 0).toStringUtf8()).isEqualTo("")
        assertThatThrownBy { final11.missingColumnBlock(varcharCol, absentSplit) }
            .isInstanceOfSatisfying(TrinoException::class.java) {
                assertThat(it.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
            }
    }

    @Test
    fun parseIdentityRejectsDecimalPrecisionOverflowAndEmptyForNonVarchar() {
        assertThat(DucklakePartitionValueParser.parseIdentity(VARCHAR, "")).isEqualTo(Slices.EMPTY_SLICE)

        assertThatThrownBy {
            DucklakePartitionValueParser.parseIdentity(DecimalType.createDecimalType(5, 2), "123456.78")
        }.isInstanceOf(ArithmeticException::class.java)

        assertThatThrownBy {
            DucklakePartitionValueParser.parseIdentity(DecimalType.createDecimalType(20, 2), "123456789012345678901.23")
        }.isInstanceOf(ArithmeticException::class.java)

        val nonVarcharTypes = listOf(
            TINYINT,
            SMALLINT,
            INTEGER,
            BIGINT,
            REAL,
            DOUBLE,
            BOOLEAN,
            DATE,
            DecimalType.createDecimalType(10, 2),
            TimestampType.createTimestampType(6),
            TimestampWithTimeZoneType.createTimestampWithTimeZoneType(6),
        )
        for (type in nonVarcharTypes) {
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(type, "") }
                .`as`("empty string must be rejected for %s", type)
                .isInstanceOf(RuntimeException::class.java)
        }
    }

    @Test
    fun hivePathAgreesWithCatalogAcceptsDecodedLegacyRawAndTypedEquivalentAndRejectsConflict() {
        val escapedEntry = DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "us%20east", "us east")
        assertThat(DucklakeSplitManager.hivePathAgreesWithCatalog(VARCHAR, escapedEntry, "us east")).isTrue()
        assertThat(DucklakeSplitManager.hivePathAgreesWithCatalog(VARCHAR, escapedEntry, "us%20east")).isTrue()
        assertThat(DucklakeSplitManager.hivePathAgreesWithCatalog(VARCHAR, escapedEntry, "eu")).isFalse()
        assertThat(DucklakeSplitManager.hivePathAgreesWithCatalog(VARCHAR, escapedEntry, null)).isFalse()

        val sentinelEntry = DucklakeHivePartitionCodec.HivePartitionEntry(
            "p", "p", DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION, null,
        )
        assertThat(DucklakeSplitManager.hivePathAgreesWithCatalog(VARCHAR, sentinelEntry, null)).isTrue()
        assertThat(
            DucklakeSplitManager.hivePathAgreesWithCatalog(
                VARCHAR, sentinelEntry, DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION,
            ),
        ).isTrue()
        assertThat(DucklakeSplitManager.hivePathAgreesWithCatalog(VARCHAR, sentinelEntry, "fallback")).isFalse()

        val decimalEntry = DucklakeHivePartitionCodec.HivePartitionEntry("amt", "amt", "12.5", "12.5")
        val decType = DecimalType.createDecimalType(10, 2)
        assertThat(DucklakeSplitManager.hivePathAgreesWithCatalog(decType, decimalEntry, "12.50")).isTrue()
        assertThat(DucklakeSplitManager.hivePathAgreesWithCatalog(decType, decimalEntry, "12.51")).isFalse()
        assertThat(DucklakeSplitManager.hivePathAgreesWithCatalog(decType, decimalEntry, "not-a-decimal")).isFalse()
    }

    @Test
    fun resolvePartitionValuesPrefersDecodedHivePathAndPreservesNonHiveActiveSpecStates() {
        val dummyCatalog = Proxy.newProxyInstance(
            DucklakeCatalog::class.java.classLoader,
            arrayOf(DucklakeCatalog::class.java),
        ) { _, method, _ -> error("Unexpected catalog call ${method.name}") } as DucklakeCatalog
        val config = DucklakeConfig()
        val splitManager = DucklakeSplitManager(
            dummyCatalog,
            config,
            DucklakePathResolver(dummyCatalog, config),
            NoopSplitAffinityProvider(),
        )

        val spec = DucklakePartitionSpec(
            50L,
            1L,
            listOf(
                DucklakePartitionField(0, 10L, DucklakePartitionTransform.IDENTITY), // Hive-mapped escaped
                DucklakePartitionField(1, 20L, DucklakePartitionTransform.IDENTITY), // Hive-mapped NULL sentinel
                DucklakePartitionField(2, 30L, DucklakePartitionTransform.IDENTITY), // Non-Hive explicit NULL
                DucklakePartitionField(3, 40L, DucklakePartitionTransform.IDENTITY), // Non-Hive empty string
                DucklakePartitionField(4, 50L, DucklakePartitionTransform.IDENTITY), // Non-Hive absent
            ),
        )
        val dataFile = DucklakeDataFile(
            dataFileId = 7L,
            tableId = 1L,
            beginSnapshot = 2L,
            endSnapshot = null,
            fileOrder = 0L,
            path = "/warehouse/p=us%20east/q=__HIVE_DEFAULT_PARTITION__/part.parquet",
            pathIsRelative = false,
            fileFormat = "parquet",
            recordCount = 1L,
            fileSizeBytes = 100L,
            footerSize = 0L,
            rowIdStart = 0L,
            partitionId = 50L,
            deleteFilePath = null,
            deleteFilePathIsRelative = null,
            deleteFileFooterSize = null,
            deleteFileFormat = null,
            mappingId = 99L,
            partialMax = null,
            deleteFilePartialMax = null,
        )
        val catalogValues = mapOf(
            7L to listOf(
                DucklakeFilePartitionValue(7L, 0, "us%20east"),                    // legacy raw escaped
                DucklakeFilePartitionValue(7L, 1, "__HIVE_DEFAULT_PARTITION__"),   // legacy raw sentinel
                DucklakeFilePartitionValue(7L, 2, null),                           // non-Hive explicit NULL
                DucklakeFilePartitionValue(7L, 3, ""),                             // non-Hive empty string
                // key 4 intentionally absent
            ),
        )
        val hiveNameMaps = mapOf(99L to mapOf(10L to "p", 20L to "q"))

        val resolved = splitManager.resolvePartitionValuesByColumnId(
            dataFile,
            dataFile.path,
            Optional.of(spec),
            catalogValues,
            hiveNameMaps,
        )

        assertThat(resolved).containsEntry(10L, "us east")
        assertThat(resolved).containsKey(20L)
        assertThat(resolved[20L]).isNull()
        assertThat(resolved).containsKey(30L)
        assertThat(resolved[30L]).isNull()
        assertThat(resolved).containsEntry(40L, "")
        assertThat(resolved).doesNotContainKey(50L)
    }

    @Test
    fun splitWireFormatDistinguishesMissingMappingRegisteredEmptyAndHiveOnly() {
        val unmapped = testingDucklakeSplit(
            "file:///unmapped.parquet", emptyList(), 0L, 1L, 10L, "parquet", TupleDomain.all(),
            fieldIdToParquetSourceName = emptyMap(),
            hasNameMap = false,
            hivePartitionColumnIds = emptySet(),
        )
        val registeredEmpty = testingDucklakeSplit(
            "file:///empty.parquet", emptyList(), 0L, 1L, 10L, "parquet", TupleDomain.all(),
            fieldIdToParquetSourceName = emptyMap(),
            hasNameMap = true,
            hivePartitionColumnIds = emptySet(),
        )
        val hiveOnly = testingDucklakeSplit(
            "file:///region=us%20east/hive.parquet", emptyList(), 0L, 1L, 10L, "parquet", TupleDomain.all(),
            partitionValuesByColumnId = mapOf(1L to "us east"),
            fieldIdToParquetSourceName = emptyMap(),
            hasNameMap = true,
            hivePartitionColumnIds = setOf(1L),
        )
        val mappedPhysical = testingDucklakeSplit(
            "file:///mapped.parquet", emptyList(), 0L, 1L, 10L, "parquet", TupleDomain.all(),
            fieldIdToParquetSourceName = mapOf(1L to "SRC_REGION"),
            hasNameMap = true,
            hivePartitionColumnIds = setOf(2L),
        )

        for (split in listOf(unmapped, registeredEmpty, hiveOnly, mappedPhysical)) {
            val decoded = mapper.readValue(mapper.writeValueAsBytes(split), DucklakeSplit::class.java)
            assertThat(decoded).isEqualTo(split)
            assertThat(decoded.hasAuthoritativeNameMap()).isEqualTo(split.hasAuthoritativeNameMap())
            assertThat(decoded.isHivePartitionColumn(1L)).isEqualTo(split.isHivePartitionColumn(1L))
            assertThat(decoded.isHivePartitionColumn(2L)).isEqualTo(split.isHivePartitionColumn(2L))
            assertThat(decoded.retainedSizeInBytes).isGreaterThan(0L)
        }

        // Legacy wire payloads omitting hasNameMap / hivePartitionColumnIds stay backward-compatible.
        val legacyMappedJson = mapper.valueToTree<ObjectNode>(mappedPhysical).apply {
            remove("hasNameMap")
            remove("hivePartitionColumnIds")
        }
        val legacyMapped = mapper.treeToValue(legacyMappedJson, DucklakeSplit::class.java)
        assertThat(legacyMapped.hasAuthoritativeNameMap()).isTrue()
        assertThat(legacyMapped.isHivePartitionColumn(2L)).isFalse()

        val legacyUnmappedJson = mapper.valueToTree<ObjectNode>(unmapped).apply {
            remove("hasNameMap")
            remove("hivePartitionColumnIds")
        }
        val legacyUnmapped = mapper.treeToValue(legacyUnmappedJson, DucklakeSplit::class.java)
        assertThat(legacyUnmapped.hasAuthoritativeNameMap()).isFalse()
        assertThat(legacyUnmapped.isHivePartitionColumn(1L)).isFalse()
    }

    @Test
    fun workerDistinguishesUnmappedRegisteredEmptyAndHiveOnlyWithFieldIdsAndConflictingStats() {
        val fs = MemoryFileSystem()
        val location = Location.of("memory:///region=us%20east/id_and_name_conflict.parquet")
        // Write a 1-column Parquet file with BOTH matching column name ("region") AND matching
        // Parquet field_id (1) whose physical body and row-group min/max stats are "body".
        val fieldWithId = Types.optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .`as`(LogicalTypeAnnotation.stringType())
            .id(1)
            .named("region")
        val schema = MessageType("root", fieldWithId)
        val primitiveTypes = ParquetSchemaConverter(listOf(VARCHAR), listOf("region"), false, false).primitiveTypes
        ParquetWriter(
            fs.newOutputFile(location).create(),
            schema,
            primitiveTypes,
            ParquetWriterOptions.builder().build(),
            CompressionCodec.UNCOMPRESSED,
            "test",
            Optional.empty(),
            Optional.empty(),
        ).use { writer ->
            writer.write(Page(writeNativeValue(VARCHAR, Slices.utf8Slice("body"))))
        }
        val fileLength = fs.newInputFile(location).length()

        val regionCol = DucklakeColumnHandle(1L, "region", VARCHAR, true, "fallback")
        val catalog = Proxy.newProxyInstance(
            DucklakeCatalog::class.java.classLoader,
            arrayOf(DucklakeCatalog::class.java),
        ) { _, method, args ->
            when (method.name) {
                "readSession" -> (args[0] as Supplier<*>).get()
                "getSnapshot" -> DucklakeSnapshot(args[0] as Long, Instant.EPOCH, 1L, 10L, 10L)
                "getSpecVersion" -> "1.0"
                "getAllColumnsWithParentage" -> listOf(DucklakeColumn(1L, 1L, null, 1, 1, "region", "VARCHAR", true, null))
                else -> error("Unexpected catalog call ${method.name}")
            }
        } as DucklakeCatalog
        val provider = DucklakePageSourceProvider(
            TrinoFileSystemFactory { fs },
            FileFormatDataSourceStats(),
            ParquetReaderOptions.builder().withSmallFileThreshold(DataSize.ofBytes(0)).build(),
            catalog,
            DucklakeConfig(),
            DucklakeTypeConverter(TESTING_TYPE_MANAGER),
        )

        fun readRegion(split: DucklakeSplit): List<String?> =
            provider.createPageSource(
                null,
                SESSION,
                split,
                DucklakeTableHandle("main", "t", 1L, 2L),
                Optional.empty(),
                listOf(regionCol),
                DynamicFilter.EMPTY,
            ).use { source ->
                buildList {
                    while (!source.isFinished) {
                        val block = source.nextSourcePage?.getBlock(0) ?: continue
                        for (pos in 0 until block.positionCount) {
                            add(if (block.isNull(pos)) null else VARCHAR.getSlice(block, pos).toStringUtf8())
                        }
                    }
                }
            }

        val usEastPredicate = TupleDomain.withColumnDomains(
            mapOf(regionCol to Domain.singleValue(VARCHAR, Slices.utf8Slice("us east"))),
        )

        // 1) Unmapped control (hasNameMap = false): binds body by field_id/name and prunes on body stats.
        val unmappedSplit = testingDucklakeSplit(
            location.toString(), emptyList(), 0L, 1L, fileLength, "parquet", TupleDomain.all(),
            hasNameMap = false,
            hivePartitionColumnIds = emptySet(),
        )
        assertThat(readRegion(unmappedSplit)).containsExactly("body")
        assertThat(readRegion(unmappedSplit.copy(fileStatisticsDomain = usEastPredicate))).isEmpty()

        // 2) Registered empty name map (hasNameMap = true, empty physical map): never binds body
        //    by field_id or name, projects initialDefault, and ignores conflicting body row-group stats.
        val registeredEmptySplit = testingDucklakeSplit(
            location.toString(), emptyList(), 0L, 1L, fileLength, "parquet", usEastPredicate,
            fieldIdToParquetSourceName = emptyMap(),
            hasNameMap = true,
            hivePartitionColumnIds = emptySet(),
        )
        assertThat(readRegion(registeredEmptySplit)).containsExactly("fallback")

        // 3) Hive-only mapping (hasNameMap = true, empty physical map, hivePartitionColumnIds = {1L}):
        //    never binds body or body stats; projects decoded "us east" even under region='us east' stats predicate.
        val hiveOnlySplit = testingDucklakeSplit(
            location.toString(), emptyList(), 0L, 1L, fileLength, "parquet", usEastPredicate,
            partitionValuesByColumnId = mapOf(1L to "us east"),
            fieldIdToParquetSourceName = emptyMap(),
            hasNameMap = true,
            hivePartitionColumnIds = setOf(1L),
        )
        assertThat(readRegion(hiveOnlySplit)).containsExactly("us east")

        // 4) Explicit Hive guard blocks body binding even if a conflicting physical entry is present.
        val hiveGuardSplit = hiveOnlySplit.copy(fieldIdToParquetSourceName = mapOf(1L to "region"))
        assertThat(readRegion(hiveGuardSplit)).containsExactly("us east")
    }

    @Test
    fun parseDateEnforcesDuckdbCalendarRangeAndGrammarBounds() {
        // DuckDB 2.0.1 finite DATE bounds (date.hpp): -5877641-06-25 (-2^31+2) .. 5881580-07-10 (2^31-2).
        val minEpochDay = LocalDate.of(-5877641, 6, 25).toEpochDay()
        val maxEpochDay = LocalDate.of(5881580, 7, 10).toEpochDay()
        assertThat(minEpochDay).isEqualTo(Int.MIN_VALUE.toLong() + 2L)
        assertThat(maxEpochDay).isEqualTo(Int.MAX_VALUE.toLong() - 1L)

        val parsedMinIso = DucklakePartitionValueParser.parseIdentity(DATE, "-5877641-06-25")
        val parsedMinBc = DucklakePartitionValueParser.parseIdentity(DATE, "5877642-06-25 (BC)")
        val parsedMax = DucklakePartitionValueParser.parseIdentity(DATE, "5881580-07-10")
        assertThat(parsedMinIso).isEqualTo(minEpochDay)
        assertThat(parsedMinBc).isEqualTo(minEpochDay)
        assertThat(parsedMax).isEqualTo(maxEpochDay)
        assertThat(DucklakePartitionValueParser.parseIdentity(DATE, "10000-01-01"))
            .isEqualTo(LocalDate.of(10000, 1, 1).toEpochDay())
        // Both DuckDB boundary values must serialize into Trino DATE blocks without throwing.
        assertThat(DATE.getInt(writeNativeValue(DATE, parsedMinIso), 0)).isEqualTo(minEpochDay.toInt())
        assertThat(DATE.getInt(writeNativeValue(DATE, parsedMax), 0)).isEqualTo(maxEpochDay.toInt())

        // Just-outside DuckDB bounds (including Trino's extreme Int endpoints) must fail loudly.
        val outOfRangeDates = listOf(
            "5881580-07-11",
            "-5877641-06-24",
            "-5877641-06-23",
            "5877642-06-24 (BC)",
            "999999999-01-01",
            "-999999999-01-01",
        )
        for (badDate in outOfRangeDates) {
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(DATE, badDate) }
                .`as`("DATE DuckDB calendar range overflow must fail for %s", badDate)
                .isInstanceOf(ArithmeticException::class.java)
        }
        // Leading '+' extended years and infinity sentinels must fail loudly.
        for (badFormat in listOf("+10000-01-01", "+2024-01-15", "+5881580-07-10", "+999999999-01-01", "infinity", "-infinity")) {
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(DATE, badFormat) }
                .`as`("DATE DuckDB grammar must reject %s", badFormat)
                .isInstanceOf(java.time.DateTimeException::class.java)
        }
    }

    @Test
    fun parseTimestampWithTimeZoneEnforcesTrino52BitPackedMillisBounds() {
        val tzType = io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS
        val minPackedMillis = -(1L shl 51)
        val maxPackedMillis = (1L shl 51) - 1L

        val minParsed = DucklakePartitionValueParser.parseIdentity(tzType, "69388-04-22 (BC) 03:45:14.752000+00")
        val maxParsed = DucklakePartitionValueParser.parseIdentity(tzType, "73326-09-11 20:14:45.247999+00")
        assertThat(tzType.getObject(writeNativeValue(tzType, minParsed), 0))
            .isEqualTo(io.trino.spi.type.LongTimestampWithTimeZone.fromEpochMillisAndFraction(minPackedMillis, 0, io.trino.spi.type.TimeZoneKey.UTC_KEY))
        assertThat(tzType.getObject(writeNativeValue(tzType, maxParsed), 0))
            .isEqualTo(io.trino.spi.type.LongTimestampWithTimeZone.fromEpochMillisAndFraction(maxPackedMillis, 999_000_000, io.trino.spi.type.TimeZoneKey.UTC_KEY))

        for (outOfRange in listOf(
            "69388-04-22 (BC) 03:45:14.751999+00",
            "73326-09-11 20:14:45.248000+00",
            "294247-01-10 04:00:54.775806+00",
            "290309-12-21 (BC) 19:59:05.224192+00",
        )) {
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(tzType, outOfRange) }
                .`as`("TIMESTAMPTZ outside Trino 52-bit packed millis must fail loudly for %s", outOfRange)
                .isInstanceOf(ArithmeticException::class.java)
        }
    }
}
