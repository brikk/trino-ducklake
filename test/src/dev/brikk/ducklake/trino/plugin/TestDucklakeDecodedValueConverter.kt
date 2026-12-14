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
import dev.brikk.ducklake.catalog.DucklakeInlinedChangeRow
import dev.brikk.ducklake.catalog.DucklakeInlinedDataTableRegistration
import dev.brikk.ducklake.catalog.DucklakeInterval
import dev.brikk.ducklake.catalog.DucklakeSchema
import dev.brikk.ducklake.catalog.DucklakeTable
import io.airlift.slice.Slice
import io.trino.filesystem.memory.MemoryFileSystem
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.base.security.AllowAllAccessControl
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.NodeVersion
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.RowType
import io.trino.spi.type.TimeType.TIME_MICROS
import io.trino.spi.type.TimeWithTimeZoneType.TIME_TZ_MICROS
import io.trino.spi.type.VarbinaryType.VARBINARY
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.time.LocalTime
import java.time.OffsetTime
import java.util.function.Supplier

class TestDucklakeDecodedValueConverter {
    @Test
    fun decimal38DoesNotSilentlyAcceptTheLargerSignedInt128Domain() {
        val type = io.trino.spi.type.DecimalType.createDecimalType(38, 0)
        val huge = java.math.BigInteger.ONE.shiftLeft(127).subtract(java.math.BigInteger.ONE)
        assertThatThrownBy { DucklakeDecodedValueConverter.convert(huge, type) }.hasMessageContaining("exceeds Trino precision")
        assertThat(DucklakeDecodedValueConverter.convert(java.math.BigInteger.valueOf(42), type).toString()).isEqualTo("42")
    }
    @Test
    fun decodedContainersKeepNullLiteralNullAndOpaqueBytes() {
        val type = RowType.from(listOf(RowType.field("s", VARCHAR), RowType.field("b", VARBINARY), RowType.field("a", ArrayType(BIGINT))))
        val bytes = byteArrayOf(0, 0x5c, 0xff.toByte())
        val row = DucklakeDecodedValueConverter.convert(mapOf("s" to "NULL", "b" to bytes, "a" to listOf(4L, null)), type)
        val builder = type.createBlockBuilder(null, 1)
        type.writeObject(builder, row)
        val actual = type.getObjectValue(builder.build(), 0) as List<*>
        assertThat(actual[0]).isEqualTo("NULL")
        assertThat((actual[1] as io.trino.spi.type.SqlVarbinary).bytes).containsExactly(*bytes)
        assertThat(actual[2]).isEqualTo(listOf(4L, null))
        assertThat(DucklakeDecodedValueConverter.convert(null, type)).isNull()
        assertThatThrownBy { DucklakeDecodedValueConverter.convert(mapOf("old" to "NULL"), type) }
            .hasMessageContaining("target schema")
    }

    @Test
    fun intervalTextKeepsIndependentComponents() {
        val value = DucklakeDecodedValueConverter.convert(DucklakeInterval(2, -3, 360000123456L), VARCHAR) as Slice
        assertThat(value.toStringUtf8()).isEqualTo("2 months -3 days 360000123456 microseconds")
    }

    @Test
    fun timeIsPicosecondsAndUnrepresentableTimetzRejects() {
        assertThat(DucklakeDecodedValueConverter.convert(LocalTime.of(0, 0, 0, 123456000), TIME_MICROS))
            .isEqualTo(123456000000L)
        assertThatThrownBy { DucklakeDecodedValueConverter.convert(OffsetTime.parse("01:02:03+05:30:15"), TIME_TZ_MICROS) }
            .hasMessageContaining("cannot be represented losslessly")
    }

    @Test
    fun format10CodecAndFlushUseDecodedCatalogApisOnly() {
        val calls = mutableListOf<String>()
        val schema = DucklakeSchema(1L, java.util.UUID.randomUUID(), 0L, null, "main", "main/", true)
        val table = DucklakeTable(10L, java.util.UUID.randomUUID(), 0L, null, 1L, "t", "t/", true)
        val col = DucklakeColumn(1L, 0L, null, 10L, 0L, "t", "time", true, null, null)
        val catalog = Proxy.newProxyInstance(
            DucklakeCatalog::class.java.classLoader,
            arrayOf(DucklakeCatalog::class.java, DucklakeInlineRegistrationSource::class.java),
        ) { _, method, args ->
            calls += method.name
            when (method.name) {
                "readSession" -> (args[0] as Supplier<*>).get()
                "getSpecVersion" -> "1.0"
                "isEncrypted" -> false
                "getCurrentSnapshotId" -> 2L
                "getSchema" -> schema
                "getTable" -> table
                "getTableColumns", "getAllColumnsWithParentage" -> listOf(col)
                "resolveSchemaVersionSnapshot" -> 1L
                "listInlinedDataTableRegistrationsPage" -> listOf(
                    DucklakeInlinedDataTableRegistration(10L, "ducklake_inlined_data_10_1", 1L),
                )
                "countInlinedRows" -> 1L
                "getInlinedFileDeletesBetween", "getPartitionSpecs" -> emptyList<Any>()
                "getDataPath" -> "memory:///warehouse"
                "readInlinedDataDecoded" -> listOf(listOf(LocalTime.of(12, 34, 56, 123_456_000)))
                "getInlinedChangesBetweenDecoded" -> listOf(
                    DucklakeInlinedChangeRow(0L, 1L, null, listOf(LocalTime.of(12, 34, 56, 123_456_000))),
                )
                "flushInlinedDataWithSnapshots" -> Unit
                "readInlinedData", "getInlinedChangesBetween" ->
                    throw AssertionError("Legacy raw JDBC inline API must not be called: ${method.name}")
                else -> error("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        val selector = DucklakeInlinedRowCodec.Selector(catalog, DucklakeColumnTreeCache(catalog) {})
        val split = DucklakeInlinedSplit(10L, 1L, 2L)
        val rows = selector.codec().readRows(split, listOf(col))
        val handle = DucklakeColumnHandle(1L, "t", TIME_MICROS, true)
        assertThat(selector.codec().convertRows(split, listOf(handle), listOf(TIME_MICROS), rows))
            .containsExactly(listOf(LocalTime.of(12, 34, 56, 123_456_000).toNanoOfDay() * 1_000L))
        assertThat(selector.codec().changesBetween(10L, 1L, 0L, 2L, listOf(1L))).hasSize(1)

        val config = DucklakeConfig().setDataPath("memory:///warehouse")
        val fs = MemoryFileSystem()
        val fsFactory = object : DucklakeFileSystemFactory {
            override fun create(identity: io.trino.spi.security.ConnectorIdentity) = fs
        }
        val procedure = DucklakeFlushInlinedDataProcedure(
            catalog,
            fsFactory,
            DucklakeTypeConverter(TESTING_TYPE_MANAGER),
            DucklakePathResolver(catalog, config),
            ParquetReaderConfig(),
            FileFormatDataSourceStats(),
            NodeVersion.UNKNOWN,
            config,
        )
        procedure.flushInlinedData(SESSION, AllowAllAccessControl(), "main", "t")
        assertThat(calls).contains("readInlinedDataDecoded", "getInlinedChangesBetweenDecoded")
        assertThat(calls).doesNotContain("readInlinedData", "getInlinedChangesBetween")
    }

    @Test
    fun decodedStructIdentityMappingAndStrictValidationFailLoud() {
        val targetType = RowType.from(listOf(
            RowType.field("renamed", VARCHAR),
            RowType.field("readded", VARCHAR),
            RowType.field("added_default", BIGINT),
        ))
        val mapping = InlinedTextFieldMapping.Struct(
            eraNames = listOf("old_name", null, null),
            children = listOf(null, null, null),
            defaults = listOf(null, null, 77L),
            sourceNames = listOf("old_name", "readded"),
        )
        val decoded = DucklakeDecodedValueConverter.convert(
            mapOf("old_name" to "keep", "readded" to "dead-secret"),
            targetType,
            mapping,
        )
        val builder = targetType.createBlockBuilder(null, 1)
        targetType.writeObject(builder, decoded)
        assertThat(targetType.getObjectValue(builder.build(), 0) as List<*>)
            .containsExactly("keep", null, 77L)

        // Missing source field fails loud.
        assertThatThrownBy {
            DucklakeDecodedValueConverter.convert(mapOf("old_name" to "keep"), targetType, mapping)
        }.isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("source metadata")

        // Wrong decoded Java types & integer overflow fail loud instead of silently coercing.
        assertThatThrownBy { DucklakeDecodedValueConverter.convert("not-a-bool", io.trino.spi.type.BooleanType.BOOLEAN) }
            .isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { DucklakeDecodedValueConverter.convert("raw-blob-text", VARBINARY) }
            .isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { DucklakeDecodedValueConverter.convert(200L, io.trino.spi.type.TinyintType.TINYINT) }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("overflows")
        assertThatThrownBy { DucklakeDecodedValueConverter.convert(mapOf(null to 1L), io.trino.spi.type.MapType(VARCHAR, BIGINT, io.trino.spi.type.TypeOperators())) }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("NULL")
    }
}
