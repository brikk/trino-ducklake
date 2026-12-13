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

import dev.brikk.ducklake.catalog.DucklakeColumn
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DecimalType
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.MapType
import io.trino.spi.type.RowType
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.Type
import io.trino.spi.type.TypeOperators
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.apache.parquet.io.ColumnIOFactory
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.util.Optional

/**
 * Unit tests for unsigned integer `add_files` admission and reader-coercion refusal on narrow
 * targets (Sol blocker 2):
 *  - `UINT64` requires `precision - scale >= 20` on `DECIMAL` targets,
 *  - `UINT32` requires `precision - scale >= 10` on `DECIMAL` targets (and `BIGINT` on integer),
 *  - `UINT16` / `UINT8` require `precision - scale >= 5` / `>= 3` on `DECIMAL` targets,
 *  - narrow `DECIMAL` and narrow signed-integer targets throw `NOT_SUPPORTED` explicitly in
 *    coercion rather than returning `null` and falling back to signed `trino-parquet` decoders.
 */
class TestDucklakeUnsignedAdmissionAndCoercion {
    private val typeConverter = DucklakeTypeConverter(TESTING_TYPE_MANAGER)
    private val typeOperators = TypeOperators()

    @Test
    fun narrowUnsignedDecimalAndIntegerTargetsFailLoudlyInCoercion() {
        val uint8Leaf = unsignedLeaf("u8", PrimitiveTypeName.INT32, 8)
        val uint16Leaf = unsignedLeaf("u16", PrimitiveTypeName.INT32, 16)
        val uint32Leaf = unsignedLeaf("u32", PrimitiveTypeName.INT32, 32)
        val uint64Leaf = unsignedLeaf("u64", PrimitiveTypeName.INT64, 64)

        // Narrow DECIMAL targets must throw NOT_SUPPORTED (never return null to signed short decimal reader).
        for (narrowU32 in listOf(
                DecimalType.createDecimalType(9, 0),
                DecimalType.createDecimalType(10, 2),
                DecimalType.createDecimalType(18, 9),
                DecimalType.createDecimalType(19, 10))) {
            assertUnsupportedCoercion(narrowU32, uint32Leaf)
        }
        for (narrowU64 in listOf(
                DecimalType.createDecimalType(18, 0),
                DecimalType.createDecimalType(19, 0),
                DecimalType.createDecimalType(20, 2),
                DecimalType.createDecimalType(21, 2),
                DecimalType.createDecimalType(38, 19))) {
            assertUnsupportedCoercion(narrowU64, uint64Leaf)
        }
        assertUnsupportedCoercion(DecimalType.createDecimalType(2, 0), uint8Leaf)
        assertUnsupportedCoercion(DecimalType.createDecimalType(3, 1), uint8Leaf)
        assertUnsupportedCoercion(DecimalType.createDecimalType(4, 0), uint16Leaf)
        assertUnsupportedCoercion(DecimalType.createDecimalType(5, 1), uint16Leaf)

        // Narrow signed integer targets must also throw NOT_SUPPORTED instead of silently wrapping.
        assertUnsupportedCoercion(TINYINT, uint8Leaf)
        assertUnsupportedCoercion(TINYINT, uint16Leaf)
        assertUnsupportedCoercion(SMALLINT, uint16Leaf)
        assertUnsupportedCoercion(TINYINT, uint32Leaf)
        assertUnsupportedCoercion(SMALLINT, uint32Leaf)
        assertUnsupportedCoercion(INTEGER, uint32Leaf)
        assertUnsupportedCoercion(TINYINT, uint64Leaf)
        assertUnsupportedCoercion(SMALLINT, uint64Leaf)
        assertUnsupportedCoercion(INTEGER, uint64Leaf)
        assertUnsupportedCoercion(BIGINT, uint64Leaf)

        // Exact-width and wider targets remain accepted.
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(DecimalType.createDecimalType(10, 0), uint32Leaf))
                .isNotNull()
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(DecimalType.createDecimalType(12, 2), uint32Leaf))
                .isNotNull()
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(DecimalType.createDecimalType(20, 0), uint64Leaf))
                .isNotNull()
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(DecimalType.createDecimalType(22, 2), uint64Leaf))
                .isNotNull()
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(DecimalType.createDecimalType(3, 0), uint8Leaf))
                .isNotNull()
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(DecimalType.createDecimalType(5, 0), uint16Leaf))
                .isNotNull()
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(SMALLINT, uint8Leaf)).isNull()
        assertThat(DucklakeParquetPromotedCoercion.primitiveCoercion(INTEGER, uint16Leaf)).isNull()

        // Nested containers (ROW / ARRAY / MAP) propagate explicit NOT_SUPPORTED on narrow decimal leaves.
        val nestedSchema = Types.buildMessage()
                .addField(Types.optionalGroup().addField(uint32Leaf).named("r"))
                .addField(Types.repeated(PrimitiveTypeName.INT32)
                        .`as`(LogicalTypeAnnotation.intType(32, false)).named("a"))
                .addField(Types.optionalGroup()
                        .`as`(LogicalTypeAnnotation.mapType())
                        .addField(Types.repeatedGroup()
                                .addField(Types.required(PrimitiveTypeName.INT64)
                                        .`as`(LogicalTypeAnnotation.intType(64, false)).named("key"))
                                .addField(Types.optional(PrimitiveTypeName.INT32)
                                        .`as`(LogicalTypeAnnotation.intType(32, false)).named("value"))
                                .named("key_value"))
                        .named("m"))
                .named("root")
        val io = ColumnIOFactory().getColumnIO(nestedSchema)
        val mapFactory: (Type, Type) -> MapType = { k, v -> MapType(k, v, typeOperators) }
        val narrowU32Dec = DecimalType.createDecimalType(10, 2)
        val narrowU64Dec = DecimalType.createDecimalType(20, 2)

        assertThatThrownBy {
            DucklakeParquetTypeUtils.constructFieldPlan(
                    RowType.from(listOf(RowType.Field(Optional.of("u32"), narrowU32Dec))),
                    io.getChild(0),
                    mapFactory)
        }.isInstanceOfSatisfying(TrinoException::class.java) {
            assertThat(it.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
        }
        assertThatThrownBy {
            DucklakeParquetTypeUtils.constructFieldPlan(ArrayType(narrowU32Dec), io.getChild(1), mapFactory)
        }.isInstanceOfSatisfying(TrinoException::class.java) {
            assertThat(it.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
        }
        assertThatThrownBy {
            DucklakeParquetTypeUtils.constructFieldPlan(
                    MapType(narrowU64Dec, BIGINT, typeOperators), io.getChild(2), mapFactory)
        }.isInstanceOfSatisfying(TrinoException::class.java) {
            assertThat(it.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
        }
    }

    @Test
    fun addFilesMapperEnforcesUnsignedIntegerDigitRulesForDecimalTargets() {
        val u64Schema = Types.buildMessage()
                .addField(unsignedLeaf("v", PrimitiveTypeName.INT64, 64))
                .named("root")
        val u32Schema = Types.buildMessage()
                .addField(unsignedLeaf("v", PrimitiveTypeName.INT32, 32))
                .named("root")
        val u16Schema = Types.buildMessage()
                .addField(unsignedLeaf("v", PrimitiveTypeName.INT32, 16))
                .named("root")
        val u8Schema = Types.buildMessage()
                .addField(unsignedLeaf("v", PrimitiveTypeName.INT32, 8))
                .named("root")

        // UINT64 -> DECIMAL requires precision - scale >= 20.
        for (accepted in listOf("uint64", "decimal(20,0)", "decimal(22,2)", "decimal(38,0)", "decimal(38,18)")) {
            assertAddFilesAccepted(u64Schema, accepted)
        }
        for (rejected in listOf("int64", "decimal(18,0)", "decimal(19,0)", "decimal(20,2)", "decimal(21,2)", "decimal(38,19)")) {
            assertAddFilesRejected(u64Schema, rejected)
        }

        // UINT32 -> BIGINT or DECIMAL with precision - scale >= 10.
        for (accepted in listOf("uint32", "int64", "uint64", "decimal(10,0)", "decimal(12,2)", "decimal(18,8)", "decimal(20,0)")) {
            assertAddFilesAccepted(u32Schema, accepted)
        }
        for (rejected in listOf("int32", "decimal(9,0)", "decimal(10,2)", "decimal(18,9)", "decimal(19,10)")) {
            assertAddFilesRejected(u32Schema, rejected)
        }

        // UINT16 -> DECIMAL requires precision - scale >= 5; UINT8 requires >= 3.
        assertAddFilesAccepted(u16Schema, "decimal(5,0)")
        assertAddFilesAccepted(u16Schema, "decimal(7,2)")
        assertAddFilesRejected(u16Schema, "decimal(4,0)")
        assertAddFilesRejected(u16Schema, "decimal(5,1)")

        assertAddFilesAccepted(u8Schema, "decimal(3,0)")
        assertAddFilesAccepted(u8Schema, "decimal(5,2)")
        assertAddFilesRejected(u8Schema, "decimal(2,0)")
        assertAddFilesRejected(u8Schema, "decimal(3,1)")

        // Direct DecimalType -> DecimalType compatibility also checks integer digits (not just precision).
        assertThatThrownBy {
            DucklakeAddFilesTypeChecker.checkCompatible(
                    DecimalType.createDecimalType(20, 2),
                    DecimalType.createDecimalType(20, 0),
                    "v",
                    "f.parquet",
                    "t")
        }.isInstanceOf(DucklakeAddFilesException::class.java)
    }

    private fun unsignedLeaf(name: String, physical: PrimitiveTypeName, bits: Int): PrimitiveType =
        Types.optional(physical).`as`(LogicalTypeAnnotation.intType(bits, false)).named(name)

    private fun assertUnsupportedCoercion(targetType: Type, physicalType: PrimitiveType) {
        assertThatThrownBy {
            DucklakeParquetPromotedCoercion.primitiveCoercion(targetType, physicalType)
        }.`as`("coercion %s -> %s", physicalType, targetType)
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(NOT_SUPPORTED.toErrorCode())
                }
    }

    private fun assertAddFilesAccepted(schema: org.apache.parquet.schema.MessageType, ducklakeColumnType: String) {
        val column = DucklakeColumn(1L, 1L, null, 1L, 0L, "v", ducklakeColumnType, true, null)
        val mapper = DucklakeAddFilesNameMapper(
                typeConverter,
                allowMissing = false,
                ignoreExtraColumns = false,
                hivePartitionValues = emptyMap(),
                fileName = "test.parquet",
                tableName = "test_schema.t")
        val result = mapper.map(schema, listOf(column), listOf(column))
        assertThat(result.leafStatsTargets).hasSize(1)
    }

    private fun assertAddFilesRejected(schema: org.apache.parquet.schema.MessageType, ducklakeColumnType: String) {
        val column = DucklakeColumn(1L, 1L, null, 1L, 0L, "v", ducklakeColumnType, true, null)
        val mapper = DucklakeAddFilesNameMapper(
                typeConverter,
                allowMissing = false,
                ignoreExtraColumns = false,
                hivePartitionValues = emptyMap(),
                fileName = "test.parquet",
                tableName = "test_schema.t")
        assertThatThrownBy { mapper.map(schema, listOf(column), listOf(column)) }
                .`as`("add_files %s -> %s", schema, ducklakeColumnType)
                .isInstanceOf(DucklakeAddFilesException::class.java)
    }
}
