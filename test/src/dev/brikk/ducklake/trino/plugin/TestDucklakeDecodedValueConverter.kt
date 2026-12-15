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
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.spi.TrinoException
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.LongTimestamp
import io.trino.spi.type.RowType
import io.trino.spi.type.TimeType.TIME_MICROS
import io.trino.spi.type.TimeWithTimeZoneType.TIME_TZ_MICROS
import io.trino.spi.type.TimestampType.TIMESTAMP_NANOS
import io.trino.spi.type.VarbinaryType.VARBINARY
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.sql.Timestamp
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.OffsetTime
import java.util.function.Supplier

class TestDucklakeDecodedValueConverter {
    @Test
    fun timestampNanosChecksDecodedMicrosAndPreservesFractionAtEachBoundary() {
        val lower = LocalDateTime.parse("1677-09-21T00:12:43.145224194")
        val upper = LocalDateTime.parse("2262-04-11T23:47:16.854775806")
        assertThat(DucklakeDecodedValueConverter.convert(lower, TIMESTAMP_NANOS))
            .isEqualTo(LongTimestamp(-9_223_372_036_854_776L, 194_000))
        assertThat(DucklakeDecodedValueConverter.convert(Timestamp.valueOf(upper), TIMESTAMP_NANOS))
            .isEqualTo(LongTimestamp(9_223_372_036_854_775L, 806_000))
        for (micros in listOf(-9_223_372_036_854_775L, 9_223_372_036_854_775L)) {
            assertThat(DucklakeDecodedValueConverter.convert(micros, TIMESTAMP_NANOS)).isEqualTo(LongTimestamp(micros, 0))
        }
        val invalid = listOf(
            -9_223_372_036_854_776L, 9_223_372_036_854_776L,
            lower.minusNanos(3), Timestamp.valueOf(upper.plusNanos(2)), LocalDateTime.parse("2500-01-01T00:00:00"),
        )
        for (value in invalid) {
            assertThatThrownBy { DucklakeDecodedValueConverter.convert(value, TIMESTAMP_NANOS) }
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())
                }
        }
    }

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
    fun intervalTextMatchesDuckDbGrammarWithIndependentComponents() {
        assertThat((DucklakeDecodedValueConverter.convert(DucklakeInterval(0, 1, 0), VARCHAR) as Slice).toStringUtf8())
            .isEqualTo("1 day")
        assertThat((DucklakeDecodedValueConverter.convert(DucklakeInterval(3, 0, 0), VARCHAR) as Slice).toStringUtf8())
            .isEqualTo("3 months")
        assertThat((DucklakeDecodedValueConverter.convert(DucklakeInterval(0, 0, 0), VARCHAR) as Slice).toStringUtf8())
            .isEqualTo("00:00:00")
        assertThat((DucklakeDecodedValueConverter.convert(DucklakeInterval(2, -3, 360000123456L), VARCHAR) as Slice).toStringUtf8())
            .isEqualTo("2 months -3 days 100:00:00.123456")
        assertThat((DucklakeDecodedValueConverter.convert(DucklakeInterval(-3, 1, -500_000L), VARCHAR) as Slice).toStringUtf8())
            .isEqualTo("-3 months 1 day -00:00:00.5")
        assertThat((DucklakeDecodedValueConverter.convert(DucklakeInterval(0, 0, -1L), VARCHAR) as Slice).toStringUtf8())
            .isEqualTo("-00:00:00.000001")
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

    @Test
    fun decodedBigIntegerAndBigDecimalFloatingPromotionsUseExactIeeeRoundingAndRejectOverflow() {
        val realType = io.trino.spi.type.RealType.REAL
        val doubleType = io.trino.spi.type.DoubleType.DOUBLE
        val maxFiniteFloatInt = java.math.BigInteger("340282356779733661637539395458142568447")
        val uhugeintInfThreshold = java.math.BigInteger("340282356779733661637539395458142568448")
        val uhugeintMax = java.math.BigInteger.ONE.shiftLeft(128).subtract(java.math.BigInteger.ONE)
        val aboveUhugeintMax = java.math.BigInteger.ONE.shiftLeft(128)
        val u64Max = java.math.BigInteger("18446744073709551615")
        val hugeMax = java.math.BigInteger.ONE.shiftLeft(127).subtract(java.math.BigInteger.ONE)
        val hugeMin = java.math.BigInteger.ONE.shiftLeft(127).negate()

        // Exact IEEE-754 round-to-nearest-even for BigInteger -> REAL and DOUBLE (ties to even).
        assertThat(java.lang.Float.intBitsToFloat((DucklakeDecodedValueConverter.convert(java.math.BigInteger.valueOf(16_777_217L), realType) as Long).toInt()))
            .isEqualTo(16_777_216.0f)
        assertThat(java.lang.Float.intBitsToFloat((DucklakeDecodedValueConverter.convert(java.math.BigInteger.valueOf(16_777_219L), realType) as Long).toInt()))
            .isEqualTo(16_777_220.0f)
        assertThat(java.lang.Float.intBitsToFloat((DucklakeDecodedValueConverter.convert(u64Max, realType) as Long).toInt()))
            .isEqualTo(DucklakeParquetPromotedCoercion.unsignedLongToFloat(-1L))
        assertThat(DucklakeDecodedValueConverter.convert(u64Max, doubleType))
            .isEqualTo(DucklakeParquetPromotedCoercion.unsignedLongToDouble(-1L))
        assertThat(DucklakeDecodedValueConverter.convert(hugeMax, doubleType)).isEqualTo(hugeMax.toDouble())
        assertThat(DucklakeDecodedValueConverter.convert(hugeMin, doubleType)).isEqualTo(hugeMin.toDouble())
        assertThat(DucklakeDecodedValueConverter.convert(uhugeintMax, doubleType)).isEqualTo(uhugeintMax.toDouble())
        assertThat(java.lang.Float.intBitsToFloat((DucklakeDecodedValueConverter.convert(maxFiniteFloatInt, realType) as Long).toInt()))
            .isEqualTo(Float.MAX_VALUE)
        // DuckDB UHUGEINT -> FLOAT promotion returns +Infinity at and above (2 - 2^-24) * 2^127.
        assertThat(java.lang.Float.intBitsToFloat((DucklakeDecodedValueConverter.convert(uhugeintInfThreshold, realType) as Long).toInt()))
            .isEqualTo(Float.POSITIVE_INFINITY)
        assertThat(java.lang.Float.intBitsToFloat((DucklakeDecodedValueConverter.convert(uhugeintMax, realType) as Long).toInt()))
            .isEqualTo(Float.POSITIVE_INFINITY)

        // Exact IEEE-754 round-to-nearest-even for BigDecimal -> REAL and DOUBLE.
        assertThat(java.lang.Float.intBitsToFloat((DucklakeDecodedValueConverter.convert(java.math.BigDecimal("0.100000"), realType) as Long).toInt()))
            .isEqualTo(0.1f)
        assertThat(java.lang.Float.intBitsToFloat((DucklakeDecodedValueConverter.convert(java.math.BigDecimal("16777217.000"), realType) as Long).toInt()))
            .isEqualTo(16_777_216.0f)
        assertThat(java.lang.Float.intBitsToFloat((DucklakeDecodedValueConverter.convert(java.math.BigDecimal("16777219.000"), realType) as Long).toInt()))
            .isEqualTo(16_777_220.0f)
        assertThat(DucklakeDecodedValueConverter.convert(java.math.BigDecimal("9007199254740993.000000"), doubleType))
            .isEqualTo(9007199254740992.0)

        // Out-of-domain overflows (outside UHUGEINT for REAL, any BigDecimal REAL overflow, and any
        // DOUBLE overflow) must still fail loudly with NUMERIC_VALUE_OUT_OF_RANGE.
        for (badReal in listOf<Any>(
            aboveUhugeintMax,
            uhugeintInfThreshold.negate(),
            java.math.BigDecimal(uhugeintInfThreshold),
            java.math.BigDecimal(uhugeintInfThreshold.negate()),
        )) {
            assertThatThrownBy { DucklakeDecodedValueConverter.convert(badReal, realType) }
                .isInstanceOfSatisfying(io.trino.spi.TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())
                }
        }
        for (badDouble in listOf<Any>(
            java.math.BigInteger.TEN.pow(309),
            java.math.BigInteger.TEN.pow(309).negate(),
            java.math.BigDecimal("1e309"),
            java.math.BigDecimal("-1e309"),
        )) {
            assertThatThrownBy { DucklakeDecodedValueConverter.convert(badDouble, doubleType) }
                .isInstanceOfSatisfying(io.trino.spi.TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())
                }
        }

        // Non-finite Float/Double values are preserved; narrowing Double -> REAL stays rejected.
        assertThat(java.lang.Float.intBitsToFloat((DucklakeDecodedValueConverter.convert(Float.POSITIVE_INFINITY, realType) as Long).toInt()))
            .isEqualTo(Float.POSITIVE_INFINITY)
        assertThat(DucklakeDecodedValueConverter.convert(Float.NEGATIVE_INFINITY, doubleType))
            .isEqualTo(Double.NEGATIVE_INFINITY)
        assertThat(DucklakeDecodedValueConverter.convert(Double.POSITIVE_INFINITY, doubleType))
            .isEqualTo(Double.POSITIVE_INFINITY)
        assertThatThrownBy { DucklakeDecodedValueConverter.convert(1.5, realType) }
            .isInstanceOf(IllegalArgumentException::class.java)

        // Shared Parquet DECIMAL -> REAL / DOUBLE coercion (used for post-flush promoted Parquet reads).
        val shortDecLeaf = org.apache.parquet.schema.Types.optional(
            org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64,
        ).`as`(org.apache.parquet.schema.LogicalTypeAnnotation.decimalType(3, 18)).named("d_short")
        val longDecLeaf = org.apache.parquet.schema.Types.optional(
            org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
        ).length(16).`as`(org.apache.parquet.schema.LogicalTypeAnnotation.decimalType(6, 38)).named("d_long")

        val shortToReal = DucklakeParquetPromotedCoercion.primitiveCoercion(realType, shortDecLeaf)!!
        val shortType = shortToReal.readType as io.trino.spi.type.DecimalType
        val shortBlock = shortType.createBlockBuilder(null, 3).also {
            shortType.writeLong(it, 16_777_217_000L)
            shortType.writeLong(it, 16_777_219_000L)
            it.appendNull()
        }.build()
        val coercedShort = shortToReal.coerce(shortBlock)
        assertThat(realType.getFloat(coercedShort, 0)).isEqualTo(16_777_216.0f)
        assertThat(realType.getFloat(coercedShort, 1)).isEqualTo(16_777_220.0f)
        assertThat(coercedShort.isNull(2)).isTrue()

        val longToDouble = DucklakeParquetPromotedCoercion.primitiveCoercion(doubleType, longDecLeaf)!!
        val longType = longToDouble.readType as io.trino.spi.type.DecimalType
        val longBlock = longType.createBlockBuilder(null, 2).also {
            longType.writeObject(it, io.trino.spi.type.Int128.valueOf(java.math.BigInteger("9007199254740993000000")))
            longType.writeObject(it, io.trino.spi.type.Int128.valueOf(java.math.BigInteger("9007199254740995000000")))
        }.build()
        val coercedLong = longToDouble.coerce(longBlock)
        assertThat(doubleType.getDouble(coercedLong, 0)).isEqualTo(9007199254740992.0)
        assertThat(doubleType.getDouble(coercedLong, 1)).isEqualTo(9007199254740996.0)
    }

    @Test
    fun decodedMapRejectsDuplicateKeysAfterCoercionIncludingNestedMaps() {
        val typeOperators = io.trino.spi.type.TypeOperators()
        val realMap = io.trino.spi.type.MapType(io.trino.spi.type.RealType.REAL, VARCHAR, typeOperators)
        val collidingDecimals = linkedMapOf(
            java.math.BigDecimal("16777216") to "a",
            java.math.BigDecimal("16777217") to "b",
        )
        val uhugeMax = java.math.BigInteger.ONE.shiftLeft(128).subtract(java.math.BigInteger.ONE)
        val collidingUhugeInf = linkedMapOf(
            uhugeMax to "max",
            uhugeMax.subtract(java.math.BigInteger.ONE) to "max-1",
        )
        val collidingZeroSign = linkedMapOf(-0.0f to "neg", 0.0f to "pos")
        val collidingNan = java.util.IdentityHashMap<Any, Any>().apply {
            put(java.lang.Float.valueOf(Float.NaN), "n1")
            put(java.lang.Float.valueOf(Float.NaN), "n2")
        }

        for (bad in listOf(collidingDecimals, collidingUhugeInf, collidingZeroSign, collidingNan)) {
            assertThatThrownBy { DucklakeDecodedValueConverter.convert(bad, realMap) }
                .isInstanceOf(io.trino.spi.block.DuplicateMapKeyException::class.java)
                .hasMessageContaining("Duplicate map keys")
        }

        // Nested maps inside ROW, ARRAY, and outer MAP must also fail loudly before returning.
        val rowOfMap = RowType.from(listOf(RowType.field("m", realMap)))
        val arrayOfMap = ArrayType(realMap)
        val mapOfMap = io.trino.spi.type.MapType(VARCHAR, realMap, typeOperators)
        assertThatThrownBy { DucklakeDecodedValueConverter.convert(mapOf("m" to collidingDecimals), rowOfMap) }
            .isInstanceOf(io.trino.spi.block.DuplicateMapKeyException::class.java)
        assertThatThrownBy { DucklakeDecodedValueConverter.convert(listOf(collidingDecimals), arrayOfMap) }
            .isInstanceOf(io.trino.spi.block.DuplicateMapKeyException::class.java)
        assertThatThrownBy { DucklakeDecodedValueConverter.convert(mapOf("outer" to collidingDecimals), mapOfMap) }
            .isInstanceOf(io.trino.spi.block.DuplicateMapKeyException::class.java)

        // Distinct coerced keys succeed.
        val distinct = linkedMapOf(
            java.math.BigDecimal("16777216") to "a",
            java.math.BigDecimal("16777218") to "b",
        )
        assertThat(DucklakeDecodedValueConverter.convert(distinct, realMap)).isNotNull()
    }

    @Test
    fun flushSchemaPlannerAcceptsReadableHistoricalTypesAndRefusesLossyFlushes() {
        val converter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
        fun col(id: Long, name: String, type: String, parent: Long? = null) =
            DucklakeColumn(id, 0L, null, 1L, id, name, type, true, parent, null)

        // Historical VARCHAR is readable as both floating targets.
        val uHist = listOf(col(1, "id", "int32"), col(2, "u_d", "uint128"), col(3, "u_f", "uint128"))
        val uCurr = listOf(col(1, "id", "int32"), col(2, "u_d", "float64"), col(3, "u_f", "float32"))
        DucklakeFlushSchemaPlanner.validateWriteColumns(
            uHist,
            uHist,
            uCurr,
            listOf(DucklakeInlinedChangeRow(0L, 1L, null, listOf(1, java.math.BigInteger.TEN, java.math.BigInteger.ONE))),
            converter,
        )
        // Historical DECIMAL(38, 0) is exact only for values with at most 38 digits.
        val hHist = listOf(col(1, "id", "int32"), col(2, "h", "int128"))
        val hCurr = listOf(col(1, "id", "int32"), col(2, "h", "float64"))
        DucklakeFlushSchemaPlanner.validateWriteColumns(
            hHist,
            hHist,
            hCurr,
            listOf(DucklakeInlinedChangeRow(0L, 1L, null, listOf(1, java.math.BigInteger("99999999999999999999999999999999999999")))),
            converter,
        )
        val maxHugeint = java.math.BigInteger.ONE.shiftLeft(127).subtract(java.math.BigInteger.ONE)
        assertThatThrownBy {
            DucklakeFlushSchemaPlanner.validateWriteColumns(
                hHist,
                hHist,
                hCurr,
                listOf(DucklakeInlinedChangeRow(0L, 1L, null, listOf(1, maxHugeint))),
                converter,
            )
        }.hasMessageContaining("exceeds historical Trino DECIMAL(38, 0) precision")

        // A signed INT32 file is readable as HUGEINT, but not as a decimal with too few integer digits.
        val intHist = listOf(col(1, "id", "int32"), col(2, "v", "int32"))
        val wideCurr = listOf(col(1, "id", "int32"), col(2, "v", "int128"))
        val narrowCurr = listOf(col(1, "id", "int32"), col(2, "v", "decimal(11,2)"))
        val intRows = listOf(DucklakeInlinedChangeRow(0L, 1L, null, listOf(1, 42)))
        DucklakeFlushSchemaPlanner.validateWriteColumns(intHist, intHist, wideCurr, intRows, converter)
        assertThatThrownBy {
            DucklakeFlushSchemaPlanner.validateWriteColumns(intHist, intHist, narrowCurr, intRows, converter)
        }.isInstanceOfSatisfying(io.trino.spi.TrinoException::class.java) {
            assertThat(it.errorCode).isEqualTo(io.trino.spi.StandardErrorCode.NOT_SUPPORTED.toErrorCode())
        }
    }
}
