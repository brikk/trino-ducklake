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
import dev.brikk.ducklake.catalog.DucklakeColumn
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.TrinoFileSystemFactory
import io.trino.filesystem.TrinoInputFile
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.parquet.writer.ParquetSchemaConverter
import io.trino.parquet.writer.ParquetWriter
import io.trino.parquet.writer.ParquetWriterOptions
import io.trino.parquet.ParquetReaderOptions
import io.airlift.units.DataSize
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.connector.ConnectorSplit
import io.trino.spi.connector.DynamicFilter
import io.trino.spi.predicate.TupleDomain
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.RowType
import io.trino.spi.type.TimeType.TIME_MICROS
import io.trino.spi.type.TypeUtils.writeNativeValue
import io.trino.spi.type.UuidType.UUID
import io.trino.spi.type.VarbinaryType.VARBINARY
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.apache.parquet.format.CompressionCodec
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.io.IOException
import java.lang.reflect.Proxy
import java.util.Optional
import java.util.function.Supplier

class TestDucklakeProjectionFailures {
    @Test
    fun decimalPrecisionOverflowFailsLoudlyAcrossPartitionDefaultAndInlinedDecoders() {
        val dec42 = DecimalType.createDecimalType(4, 2)
        val dec202 = DecimalType.createDecimalType(20, 2)

        assertThat(DucklakePartitionValueParser.parseIdentity(dec42, "99.99")).isEqualTo(9999L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec42, "-99.99")).isEqualTo(-9999L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec42, "0.00")).isEqualTo(0L)
        assertThat(DucklakePartitionValueParser.parseIdentity(dec42, "00099.99")).isEqualTo(9999L)
        assertThat(DucklakeInlinedValueConverter.convertJdbcValue(java.math.BigDecimal("99.99"), dec42)).isEqualTo(9999L)

        for ((type, raw) in listOf(
            dec42 to "100.00",
            dec42 to "-100.00",
            dec202 to "1000000000000000000.00",
            dec202 to "-1000000000000000000.00")) {
            assertThatThrownBy { DucklakePartitionValueParser.parseIdentity(type, raw) }
                .isInstanceOf(ArithmeticException::class.java)
                .hasMessageContaining("overflows")
            assertThatThrownBy { DucklakeInlinedValueConverter.convertJdbcValue(raw, type) }
                .isInstanceOf(IllegalArgumentException::class.java)
                .hasMessageContaining("precision")
            assertThatThrownBy { DucklakeInlinedValueConverter.convertJdbcValue(java.math.BigDecimal(raw), type) }
                .isInstanceOf(IllegalArgumentException::class.java)
                .hasMessageContaining("precision")

            val fixture = Fixture()
            assertThatThrownBy { fixture.read(fixture.split, fixture.column.copy(columnType = type, initialDefault = raw)) }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                    assertThat(it.cause).isInstanceOf(ArithmeticException::class.java)
                }
                .hasMessageContaining("initial_default")
        }
    }

    @Test
    fun malformedInlinedNestedInitialDefaultFailsLoudly() {
        val malformedCases = listOf(
            BIGINT to "not-a-number",
            UUID to "1-2-3-4-5",
            VARBINARY to "\\xZZ",
            TIME_MICROS to "25:00:00",
            TIME_MICROS to "12:34:56.123456789")
        for ((fieldType, badDefault) in malformedCases) {
            val structType = RowType.from(listOf(RowType.field("a", BIGINT), RowType.field("added", fieldType)))
            val currentTree = listOf(
                DucklakeColumn(1L, 1L, null, 1L, 0L, "s", "struct", true, null, null),
                DucklakeColumn(2L, 1L, null, 1L, 0L, "a", "int64", true, 1L, null),
                DucklakeColumn(3L, 2L, null, 1L, 1L, "added", "varchar", true, 1L, badDefault))
            val eraTree = currentTree.take(2)

            assertThatThrownBy {
                InlinedNestedFieldMapper.build(listOf(1L to structType), currentTree, eraTree)
            }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                    assertThat(it.cause).isNotNull()
                }
                .hasMessageContaining("inlined nested initial_default")
                .hasMessageContaining("added")

            val catalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader, arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
                when (method.name) {
                    "readSession" -> (args[0] as Supplier<*>).get()
                    "getSnapshot" -> dev.brikk.ducklake.catalog.DucklakeSnapshot(args[0] as Long, java.time.Instant.EPOCH, 1L, 10L, 10L)
                    "getSpecVersion" -> "1.0"
                    "getAllColumnsWithParentage" -> if ((args[1] as Long) <= 1L) eraTree else currentTree
                    "getTableColumns" -> listOf(currentTree.first())
                    "readInlinedDataDecoded" -> listOf(listOf(mapOf("a" to 10L)))
                    "resolveSchemaVersionSnapshot" -> 1L
                    else -> error("Unexpected catalog call ${method.name}")
                }
            } as DucklakeCatalog
            val provider = DucklakePageSourceProvider(TrinoFileSystemFactory { MemoryFileSystem() }, FileFormatDataSourceStats(),
                ParquetReaderOptions.builder().withSmallFileThreshold(DataSize.ofBytes(0)).build(),
                catalog, DucklakeConfig(), DucklakeTypeConverter(TESTING_TYPE_MANAGER))
            val handle = DucklakeColumnHandle(1L, "s", structType, true)
            assertThatThrownBy {
                provider.createPageSource(null, SESSION, DucklakeInlinedSplit(1L, 1L, 2L), DucklakeTableHandle("main", "t", 1L, 2L),
                    Optional.empty(), listOf(handle), DynamicFilter.EMPTY).use { source ->
                    while (!source.isFinished) {
                        source.nextSourcePage
                    }
                }
            }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                    assertThat(it.cause).isNotNull()
                }
                .hasMessageContaining("inlined nested initial_default")
                .hasMessageContaining("added")
        }

        // A field already present in the inlined era must not parse its unused initial_default.
        val structType = RowType.from(listOf(RowType.field("a", BIGINT), RowType.field("added", UUID)))
        val fullTree = listOf(
            DucklakeColumn(1L, 1L, null, 1L, 0L, "s", "struct", true, null, null),
            DucklakeColumn(2L, 1L, null, 1L, 0L, "a", "int64", true, 1L, null),
            DucklakeColumn(3L, 1L, null, 1L, 1L, "added", "uuid", true, 1L, "invalid-but-present-in-era"))
        val mapping = InlinedNestedFieldMapper.build(listOf(1L to structType), fullTree, fullTree)[1L] as InlinedTextFieldMapping.Struct
        assertThat(mapping.defaults).containsExactly(null, null)
    }

    @Test
    fun uuidBlobAndTimeInitialDefaultsDecodeAndMalformedValuesFailLoudly() {
        val uuidVal = "550e8400-e29b-41d4-a716-446655440000"
        assertThat(DucklakeReadSupport.parseInitialDefault(1L, "u", UUID, uuidVal, "initial_default"))
            .isEqualTo(UUID.let { io.trino.spi.type.UuidType.javaUuidToTrinoUuid(java.util.UUID.fromString(uuidVal)) })
        assertThat((DucklakeReadSupport.parseInitialDefault(2L, "b", VARBINARY, "\\x00\\x5C\\xFF", "initial_default") as io.airlift.slice.Slice).bytes)
            .containsExactly(0x00, 0x5C, 0xFF.toByte())
        assertThat((DucklakeReadSupport.parseInitialDefault(2L, "b_empty", VARBINARY, "", "initial_default") as io.airlift.slice.Slice).bytes)
            .isEmpty()
        assertThat(DucklakeReadSupport.parseInitialDefault(3L, "t", TIME_MICROS, "12:34:56.123456", "initial_default"))
            .isEqualTo(java.time.LocalTime.of(12, 34, 56, 123_456_000).toNanoOfDay() * 1_000L)
        assertThat(DucklakeInlinedValueConverter.convertJdbcValue("23:59:59.000001", TIME_MICROS))
            .isEqualTo(java.time.LocalTime.of(23, 59, 59, 1_000).toNanoOfDay() * 1_000L)
        assertThat(DucklakeInlinedValueConverter.convertJdbcValue(java.time.LocalTime.of(7, 8, 9, 654_321_000), TIME_MICROS))
            .isEqualTo(java.time.LocalTime.of(7, 8, 9, 654_321_000).toNanoOfDay() * 1_000L)
        assertThat(DucklakeInlinedValueConverter.convertJdbcValue(1_000_002L, TIME_MICROS))
            .isEqualTo(1_000_002L * 1_000_000L)

        val fixture = Fixture()
        val malformedCases = listOf(
            UUID to "not-a-uuid",
            UUID to "1-2-3-4-5",
            VARBINARY to "\\xZZ",
            VARBINARY to "\\x0",
            VARBINARY to "\\",
            TIME_MICROS to "25:00:00",
            TIME_MICROS to "12:34:56.123456789",
            TIME_MICROS to "not-a-time")
        for ((type, raw) in malformedCases) {
            assertThatThrownBy { fixture.read(fixture.split, fixture.column.copy(columnType = type, initialDefault = raw)) }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                    assertThat(it.cause).isNotNull()
                }
                .hasMessageContaining("initial_default")

            val nestedDefaults = DucklakeFileDefaults.forFormat10(listOf(
                DucklakeColumn(1L, 1L, null, 1L, 0L, "s", "struct", true, null, null),
                DucklakeColumn(2L, 2L, null, 1L, 0L, "nested_bad", "varchar", true, 1L, raw)))
            val nestedCol = DucklakeColumn(2L, 2L, null, 1L, 0L, "nested_bad", "varchar", true, 1L, raw)
            assertThatThrownBy { nestedDefaults.missing(nestedCol, type) }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                    assertThat(it.cause).isNotNull()
                }
                .hasMessageContaining("nested initial_default")
        }
    }

    @Test
    fun malformedNestedMissingFieldDefaultFailsLoudly() {
        val fileSystem = MemoryFileSystem()
        val location = Location.of("memory:///nested.parquet")
        val oldRowType = RowType.from(listOf(RowType.field("a", BIGINT)))
        val newRowType = RowType.from(listOf(RowType.field("a", BIGINT), RowType.field("b", BIGINT)))
        val schema = ParquetSchemaConverter(listOf(oldRowType), listOf("s"), false, false)
        val rowBuilder = oldRowType.createBlockBuilder(null, 1) as io.trino.spi.block.RowBlockBuilder
        rowBuilder.buildEntry<RuntimeException> { fields -> writeNativeValue(BIGINT, fields[0], 10L) }
        ParquetWriter(fileSystem.newOutputFile(location).create(), schema.messageType, schema.primitiveTypes,
            ParquetWriterOptions.builder().build(), CompressionCodec.UNCOMPRESSED, "test", Optional.empty(), Optional.empty()).use {
            it.write(Page(rowBuilder.build()))
        }
        val split = testingDucklakeSplit(location.toString(), emptyList(), 0L, 1L, fileSystem.newInputFile(location).length(),
            "parquet", TupleDomain.all(), 1L, emptyMap(), emptyMap(), emptyMap(), emptySet(), Optional.empty())
        val currentTree = listOf(
            DucklakeColumn(1L, 1L, null, 1L, 0L, "s", "struct", true, null, null),
            DucklakeColumn(2L, 1L, null, 1L, 0L, "a", "int64", true, 1L, null),
            DucklakeColumn(3L, 2L, null, 1L, 1L, "b", "int64", true, 1L, "not-a-number"))
        val eraTree = currentTree.take(2)
        val catalog = Proxy.newProxyInstance(
            DucklakeCatalog::class.java.classLoader, arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "readSession" -> (args[0] as Supplier<*>).get()
                "getSnapshot" -> dev.brikk.ducklake.catalog.DucklakeSnapshot(args[0] as Long, java.time.Instant.EPOCH, 1L, 10L, 10L)
                "getSpecVersion" -> "1.0"
                "getAllColumnsWithParentage" -> if ((args[1] as Long) <= 1L) eraTree else currentTree
                else -> error("Unexpected catalog call ${method.name}")
            }
        } as DucklakeCatalog
        val provider = DucklakePageSourceProvider(TrinoFileSystemFactory { fileSystem }, FileFormatDataSourceStats(),
            ParquetReaderOptions.builder().withSmallFileThreshold(DataSize.ofBytes(0)).build(),
            catalog, DucklakeConfig(), DucklakeTypeConverter(TESTING_TYPE_MANAGER))
        val column = DucklakeColumnHandle(1L, "s", newRowType, true)
        assertThatThrownBy {
            provider.createPageSource(null, SESSION, split, DucklakeTableHandle("main", "t", 1L, 2L),
                Optional.empty(), listOf(column), DynamicFilter.EMPTY).use { source ->
                while (!source.isFinished) {
                    source.nextSourcePage
                }
            }
        }
            .isInstanceOfSatisfying(TrinoException::class.java) {
                assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                assertThat(it.cause).isInstanceOf(NumberFormatException::class.java)
            }
            .hasMessageContaining("nested initial_default")
            .hasMessageContaining("b")
    }

    @Test
    fun malformedMissingColumnDefaultFails() {
        val fixture = Fixture()
        assertThatThrownBy { fixture.read(fixture.split, fixture.column.copy(initialDefault = "not-a-number")) }
            .isInstanceOfSatisfying(TrinoException::class.java) {
                assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                assertThat(it.cause).isInstanceOf(NumberFormatException::class.java)
            }
            .hasMessageContaining("initial_default").hasMessageContaining("added")
    }

    @Test
    fun malformedMissingColumnPartitionFails() {
        val fixture = Fixture()
        assertThatThrownBy { fixture.read(fixture.split.copy(partitionValuesByColumnId = mapOf(2L to "bad")), fixture.column) }
            .isInstanceOfSatisfying(TrinoException::class.java) {
                assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                assertThat(it.cause).isInstanceOf(NumberFormatException::class.java)
            }
            .hasMessageContaining("partition value").hasMessageContaining("added")
    }

    @Test
    fun malformedInlinedEraDefaultFails() {
        val fixture = Fixture()
        assertThatThrownBy { fixture.read(DucklakeInlinedSplit(1, 1, 2), fixture.column.copy(initialDefault = "bad")) }
            .isInstanceOfSatisfying(TrinoException::class.java) {
                assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                assertThat(it.cause).isInstanceOf(NumberFormatException::class.java)
            }
            .hasMessageContaining("inlined initial_default").hasMessageContaining("added")
    }

    @Test
    fun temporalDecimalAndBooleanParseFailuresHaveAnErrorCode() {
        val fixture = Fixture()
        for ((type, value) in listOf(DATE to "invalid-date", DecimalType.createDecimalType(10, 2) to "100000000.00", BOOLEAN to "unknown")) {
            assertThatThrownBy { fixture.read(fixture.split, fixture.column.copy(columnType = type, initialDefault = value)) }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                    assertThat(it.cause).isNotNull()
                }
                .hasMessageContaining("initial_default")
        }
    }

    @Test
    fun absentValuesRemainNullAndPartitionStillOverridesDefault() {
        val fixture = Fixture()
        assertThat(fixture.read(fixture.split, fixture.column)).containsExactly(null)
        assertThat(fixture.read(fixture.split, fixture.column.copy(initialDefault = "42"))).containsExactly(42L)
        assertThat(fixture.read(fixture.split.copy(partitionValuesByColumnId = mapOf(2L to "7")),
            fixture.column.copy(initialDefault = "invalid-but-overridden"))).containsExactly(7L)
        assertThat(fixture.read(fixture.split.copy(partitionValuesByColumnId = mapOf(2L to null)),
            fixture.column.copy(initialDefault = "42"))).containsExactly(null)
        assertThat(fixture.read(fixture.split.copy(partitionValuesByColumnId = mapOf(2L to null)),
            fixture.column.copy(initialDefault = "invalid-but-overridden"))).containsExactly(null)
        assertThat(fixture.read(DucklakeInlinedSplit(1, 1, 2), fixture.column.copy(initialDefault = "42"))).containsExactly(42L)
    }

    @Test
    fun presentInlinedColumnKeepsStoredNullInsteadOfApplyingDefault() {
        val fixture = Fixture()
        fixture.eraContainsColumn = true
        assertThat(fixture.read(DucklakeInlinedSplit(1, 1, 2), fixture.column.copy(initialDefault = "invalid-but-unused"))).containsExactly(null)
    }

    @Test
    fun pageSourceRuntimeAndIoFailuresHaveAnErrorCodeAndOriginalCause() {
        val fixture = Fixture()
        for (failure in listOf(IllegalStateException("read failed"), IOException("read failed"))) {
            assertThatThrownBy { fixture.read(fixture.split, fixture.column, fixture.failingFileSystem(failure)) }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                }
                .hasCause(failure).hasMessageContaining(fixture.split.dataFilePath)
        }
    }

    @Test
    fun pageSourcePreservesTrinoFailure() {
        val fixture = Fixture()
        val failure = TrinoException(NOT_SUPPORTED, "physical field unsupported")
        assertThatThrownBy { fixture.read(fixture.split, fixture.column, fixture.failingFileSystem(failure)) }.isSameAs(failure)
    }

    @Test
    fun constructionClosesOpenedSourcesAndPreservesDiagnostics() {
        val fixture = Fixture()
        for (failure in listOf(IOException("footer read failed"), IllegalStateException("invalid reader state"),
            IllegalArgumentException("invalid schema"), org.apache.parquet.io.ParquetDecodingException("invalid encoding"),
            ArithmeticException("row count overflow"), TrinoException(NOT_SUPPORTED, "physical field unsupported"))) {
            val fs = fixture.trackingFileSystem().apply { readFailure = failure }
            val closeFailure = IOException("close failed")
            fs.inputCloseFailure = closeFailure
            val assertion = assertThatThrownBy { fixture.read(fixture.split, fixture.column, fs) }
            if (failure is TrinoException) assertion.isSameAs(failure)
            else assertion.isInstanceOfSatisfying(TrinoException::class.java) {
                assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
                assertThat(it.cause).isSameAs(failure)
            }
            assertThat(failure.suppressed).contains(closeFailure)
            fs.assertInputsClosed()
        }
    }

    @Test
    fun constructionClosesOnUnexpectedErrorsAndLateProjectionFailures() {
        val fixture = Fixture()
        val error = AssertionError("reader invariant")
        val fs = fixture.trackingFileSystem().apply { readFailure = error }
        assertThatThrownBy { fixture.read(fixture.split, fixture.column, fs) }.isSameAs(error)
        fs.assertInputsClosed()

        val projectionFs = fixture.trackingFileSystem()
        assertThatThrownBy { fixture.read(fixture.split, fixture.column.copy(initialDefault = "invalid"), projectionFs) }
            .isInstanceOfSatisfying(TrinoException::class.java) {
                assertThat(it.errorCode).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode())
            }.hasMessageContaining("initial_default")
        projectionFs.assertInputsClosed()
    }

    private class Fixture {
        var eraContainsColumn = false
        val column = DucklakeColumnHandle(2, "added", BIGINT, true)
        private val fileSystem = MemoryFileSystem()
        private val location = Location.of("memory:///data.parquet")
        private val schema = ParquetSchemaConverter(listOf(BIGINT), listOf("stored"), false, false)
        init {
            ParquetWriter(fileSystem.newOutputFile(location).create(), schema.messageType, schema.primitiveTypes,
                ParquetWriterOptions.builder().build(), CompressionCodec.UNCOMPRESSED, "test", Optional.empty(), Optional.empty()).use {
                it.write(Page(writeNativeValue(BIGINT, 1L)))
            }
        }
        val split = testingDucklakeSplit(location.toString(), emptyList(), 0L, 1L, fileSystem.newInputFile(location).length(),
            "parquet", TupleDomain.all(), 0L, emptyMap(), emptyMap(), emptyMap(), emptySet(), Optional.empty())
        private val catalog = Proxy.newProxyInstance(
            DucklakeCatalog::class.java.classLoader, arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "readSession" -> (args[0] as Supplier<*>).get()
                "getSnapshot" -> dev.brikk.ducklake.catalog.DucklakeSnapshot(args[0] as Long, java.time.Instant.EPOCH, 1L, 10L, 10L)
                "getSpecVersion" -> "1.0"
                "getAllColumnsWithParentage" -> if (eraContainsColumn)
                    listOf(DucklakeColumn(2, 2, null, 1, 1, "added", "BIGINT", true, null)) else emptyList<DucklakeColumn>()
                "getTableColumns" -> listOf(DucklakeColumn(2, 2, null, 1, 1, "added", "BIGINT", true, null))
                "readInlinedDataDecoded" -> listOf(listOf(null))
                "resolveSchemaVersionSnapshot" -> 1L
                else -> error("Unexpected catalog call ${method.name}")
            }
        } as DucklakeCatalog

        fun failingFileSystem(failure: Exception): TrinoFileSystem = object : TrinoFileSystem by fileSystem {
            override fun newInputFile(location: Location): TrinoInputFile {
                val input = fileSystem.newInputFile(location)
                return object : TrinoInputFile by input {
                    override fun newInput(): io.trino.filesystem.TrinoInput = throw failure
                }
            }
        }

        fun trackingFileSystem(): FailureTrackingFileSystem = FailureTrackingFileSystem(fileSystem)

        fun read(split: ConnectorSplit, column: DucklakeColumnHandle, fs: TrinoFileSystem = fileSystem): List<Long?> {
            val provider = DucklakePageSourceProvider(TrinoFileSystemFactory { fs }, FileFormatDataSourceStats(),
                ParquetReaderOptions.builder().withSmallFileThreshold(DataSize.ofBytes(0)).build(),
                catalog, DucklakeConfig(), DucklakeTypeConverter(TESTING_TYPE_MANAGER))
            return provider.createPageSource(null, SESSION, split, DucklakeTableHandle("main", "t", 1, 2),
                Optional.empty(), listOf(column), DynamicFilter.EMPTY).use { source ->
                buildList {
                    while (!source.isFinished) {
                        val block = source.nextSourcePage?.getBlock(0) ?: continue
                        for (position in 0 until block.positionCount) {
                            add(if (block.isNull(position)) null else BIGINT.getLong(block, position))
                        }
                    }
                }
            }
        }
    }
}
