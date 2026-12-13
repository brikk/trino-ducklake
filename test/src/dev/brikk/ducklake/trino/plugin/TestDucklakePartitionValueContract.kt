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
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeDataFile
import dev.brikk.ducklake.catalog.DucklakeFilePartitionValue
import dev.brikk.ducklake.catalog.DucklakePartitionField
import dev.brikk.ducklake.catalog.DucklakePartitionSpec
import dev.brikk.ducklake.catalog.DucklakePartitionTransform
import io.airlift.json.ObjectMapperProvider
import io.airlift.slice.Slices
import io.trino.filesystem.cache.NoopSplitAffinityProvider
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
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
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import io.trino.type.TypeDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.util.Optional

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
    fun parsePathUnescapesKeysAndValuesPreservesEmptyAndMapsSentinelToNull() {
        val path = "/root/=ignored/Region=outer/region=us%20east/my%20col=a%2Fb/empty=/sentinel=__HIVE_DEFAULT_PARTITION__/a%3Db=c%3Dd/caf%C3%A9=na%C3%AFve/plus=a+b/file=not_a_part.parquet"
        val parsed = DucklakeHivePartitionCodec.parsePath(path)

        assertThat(parsed.keys).containsExactly("region", "my col", "empty", "sentinel", "a=b", "café", "plus")
        assertThat(parsed["region"]).isEqualTo(DucklakeHivePartitionCodec.HivePartitionEntry("region", "region", "us%20east", "us east"))
        assertThat(parsed["my col"]).isEqualTo(DucklakeHivePartitionCodec.HivePartitionEntry("my%20col", "my col", "a%2Fb", "a/b"))
        assertThat(parsed["empty"]).isEqualTo(DucklakeHivePartitionCodec.HivePartitionEntry("empty", "empty", "", ""))
        assertThat(parsed["sentinel"]).isEqualTo(
            DucklakeHivePartitionCodec.HivePartitionEntry("sentinel", "sentinel", "__HIVE_DEFAULT_PARTITION__", null),
        )
        assertThat(parsed["a=b"]).isEqualTo(DucklakeHivePartitionCodec.HivePartitionEntry("a%3Db", "a=b", "c%3Dd", "c=d"))
        assertThat(parsed["café"]).isEqualTo(DucklakeHivePartitionCodec.HivePartitionEntry("caf%C3%A9", "café", "na%C3%AFve", "naïve"))
        assertThat(parsed["plus"]).isEqualTo(DucklakeHivePartitionCodec.HivePartitionEntry("plus", "plus", "a+b", "a+b"))
    }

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
}
