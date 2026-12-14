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

import dev.brikk.ducklake.catalog.ColumnRangePredicate
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeColumn
import dev.brikk.ducklake.catalog.DucklakeDataFile
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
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
import io.trino.testing.connector.TestingConnectorSession.SESSION
import io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER
import org.apache.parquet.io.ColumnIOFactory
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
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

        // General DecimalType -> DecimalType admission requires both source.scale <= target.scale
        // and (source.precision - source.scale) <= (target.precision - target.scale).
        DucklakeAddFilesTypeChecker.checkCompatible(
                DecimalType.createDecimalType(12, 4),
                DecimalType.createDecimalType(10, 2),
                "v",
                "f.parquet",
                "t")
        DucklakeAddFilesTypeChecker.checkCompatible(
                DecimalType.createDecimalType(12, 4),
                DecimalType.createDecimalType(8, 0),
                "v",
                "f.parquet",
                "t")
        for ((target, source) in listOf(
                DecimalType.createDecimalType(11, 4) to DecimalType.createDecimalType(10, 2),
                DecimalType.createDecimalType(12, 4) to DecimalType.createDecimalType(10, 0),
                DecimalType.createDecimalType(20, 2) to DecimalType.createDecimalType(20, 0),
                DecimalType.createDecimalType(12, 2) to DecimalType.createDecimalType(10, 4))) {
            assertThatThrownBy {
                DucklakeAddFilesTypeChecker.checkCompatible(target, source, "v", "f.parquet", "t")
            }.`as`("add_files decimal %s -> %s", source, target)
                    .isInstanceOf(DucklakeAddFilesException::class.java)
        }

        // Unsigned decimal admission helper directly rejects narrow integer-digit targets.
        assertThatThrownBy {
            DucklakeAddFilesTypeChecker.checkUnsignedDecimalCompatible(
                    DecimalType.createDecimalType(20, 2),
                    20,
                    "v",
                    "f.parquet",
                    "t")
        }.isInstanceOf(DucklakeAddFilesException::class.java)
    }

    @Test
    fun addFilesMapperPreservesPhysicalUnsignedAndCatalogUnsignedConstraintsTopLevelAndNested() {
        val u8Leaf = unsignedLeaf("v", PrimitiveTypeName.INT32, 8)
        val u16Leaf = unsignedLeaf("v", PrimitiveTypeName.INT32, 16)
        val u32Leaf = unsignedLeaf("v", PrimitiveTypeName.INT32, 32)
        val u64Leaf = unsignedLeaf("v", PrimitiveTypeName.INT64, 64)
        val i8Leaf = Types.optional(PrimitiveTypeName.INT32).`as`(LogicalTypeAnnotation.intType(8, true)).named("v")
        val i16Leaf = Types.optional(PrimitiveTypeName.INT32).`as`(LogicalTypeAnnotation.intType(16, true)).named("v")
        val i32Leaf = Types.optional(PrimitiveTypeName.INT32).`as`(LogicalTypeAnnotation.intType(32, true)).named("v")
        val rawI32Leaf = Types.optional(PrimitiveTypeName.INT32).named("v")
        val i64Leaf = Types.optional(PrimitiveTypeName.INT64).`as`(LogicalTypeAnnotation.intType(64, true)).named("v")
        val rawI64Leaf = Types.optional(PrimitiveTypeName.INT64).named("v")
        val dec20Leaf = Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(9)
                .`as`(LogicalTypeAnnotation.decimalType(0, 20)).named("v")
        val dec5Leaf = Types.optional(PrimitiveTypeName.INT32)
                .`as`(LogicalTypeAnnotation.decimalType(0, 5)).named("v")
        val strLeaf = Types.optional(PrimitiveTypeName.BINARY).`as`(LogicalTypeAnnotation.stringType()).named("v")
        val dblLeaf = Types.optional(PrimitiveTypeName.DOUBLE).named("v")

        fun msg(leaf: PrimitiveType) = Types.buildMessage().addField(leaf).named("root")

        // 1) Signed Parquet sources must NEVER be admitted into unsigned DuckLake columns (even when widened Trino types match).
        for (signedLeaf in listOf(i8Leaf, i16Leaf, i32Leaf, rawI32Leaf, i64Leaf, rawI64Leaf, dec5Leaf, dec20Leaf)) {
            for (unsignedTarget in listOf("uint8", "uint16", "uint32", "uint64", "uint128")) {
                assertAddFilesRejected(msg(signedLeaf), unsignedTarget)
            }
        }
        for (leaf in listOf(strLeaf, dblLeaf, u8Leaf, u16Leaf, u32Leaf, u64Leaf)) {
            assertAddFilesRejected(msg(leaf), "uint128")
        }

        // 2) Unsigned Parquet sources must ONLY be admitted when every value is exactly representable in target.
        for (accepted in listOf("uint8", "uint16", "uint32", "uint64", "int16", "int32", "int64", "int128", "decimal(3,0)", "decimal(5,2)")) {
            assertAddFilesAccepted(msg(u8Leaf), accepted)
        }
        for (rejected in listOf("int8", "decimal(2,0)", "decimal(3,1)", "float32", "float64", "varchar")) {
            assertAddFilesRejected(msg(u8Leaf), rejected)
        }

        for (accepted in listOf("uint16", "uint32", "uint64", "int32", "int64", "int128", "decimal(5,0)", "decimal(7,2)")) {
            assertAddFilesAccepted(msg(u16Leaf), accepted)
        }
        for (rejected in listOf("uint8", "int8", "int16", "decimal(4,0)", "decimal(5,1)", "float32", "float64")) {
            assertAddFilesRejected(msg(u16Leaf), rejected)
        }

        for (accepted in listOf("uint32", "uint64", "int64", "int128", "decimal(10,0)", "decimal(12,2)")) {
            assertAddFilesAccepted(msg(u32Leaf), accepted)
        }
        for (rejected in listOf("uint8", "uint16", "int8", "int16", "int32", "decimal(9,0)", "decimal(10,2)", "float32", "float64")) {
            assertAddFilesRejected(msg(u32Leaf), rejected)
        }

        for (accepted in listOf("uint64", "int128", "decimal(20,0)", "decimal(22,2)")) {
            assertAddFilesAccepted(msg(u64Leaf), accepted)
        }
        for (rejected in listOf("uint8", "uint16", "uint32", "int8", "int16", "int32", "int64", "decimal(19,0)", "decimal(20,2)", "float32", "float64")) {
            assertAddFilesRejected(msg(u64Leaf), rejected)
        }

        // 3) Nested ROW / ARRAY / MAP: signed Parquet into nested unsigned target must fail; valid unsigned widening & signed controls succeed.
        fun structSchema(fieldLeaf: PrimitiveType) = Types.buildMessage()
                .addField(Types.optionalGroup().addField(fieldLeaf).named("s"))
                .named("root")
        fun listSchema(elemLeaf: PrimitiveType) = Types.buildMessage()
                .addField(Types.optionalList().element(elemLeaf).named("a"))
                .named("root")
        fun mapSchema(keyLeaf: PrimitiveType, valLeaf: PrimitiveType) = Types.buildMessage()
                .addField(Types.optionalMap().key(keyLeaf).value(valLeaf).named("m"))
                .named("root")

        val structU8Target = listOf(
                DucklakeColumn(1L, 1L, null, 0L, 1L, "s", "struct", true, null),
                DucklakeColumn(2L, 1L, null, 0L, 1L, "u", "uint8", true, 1L))
        val structI16Target = listOf(
                DucklakeColumn(1L, 1L, null, 0L, 1L, "s", "struct", true, null),
                DucklakeColumn(2L, 1L, null, 0L, 1L, "u", "int16", true, 1L))
        val listU16Target = listOf(
                DucklakeColumn(1L, 1L, null, 0L, 1L, "a", "list", true, null),
                DucklakeColumn(2L, 1L, null, 0L, 1L, "element", "uint16", true, 1L))
        val mapU8U64Target = listOf(
                DucklakeColumn(1L, 1L, null, 0L, 1L, "m", "map", true, null),
                DucklakeColumn(2L, 1L, null, 0L, 1L, "key", "uint8", false, 1L),
                DucklakeColumn(3L, 1L, null, 1L, 1L, "value", "uint64", true, 1L))

        // STRUCT(u INT16) -> STRUCT(u UTINYINT) rejected; STRUCT(u UINT8) -> STRUCT(u UTINYINT/INT16) accepted;
        // STRUCT(u UINT16) -> STRUCT(u INT16) rejected; STRUCT(u INT16) -> STRUCT(u INT16) signed control accepted.
        assertAddFilesTreeRejected(
                structSchema(Types.optional(PrimitiveTypeName.INT32).`as`(LogicalTypeAnnotation.intType(16, true)).named("u")),
                structU8Target)
        assertAddFilesTreeAccepted(structSchema(unsignedLeaf("u", PrimitiveTypeName.INT32, 8)), structU8Target)
        assertAddFilesTreeAccepted(structSchema(unsignedLeaf("u", PrimitiveTypeName.INT32, 8)), structI16Target)
        assertAddFilesTreeRejected(structSchema(unsignedLeaf("u", PrimitiveTypeName.INT32, 16)), structI16Target)
        assertAddFilesTreeAccepted(
                structSchema(Types.optional(PrimitiveTypeName.INT32).`as`(LogicalTypeAnnotation.intType(16, true)).named("u")),
                structI16Target)

        // ARRAY(INT32) -> ARRAY(USMALLINT) rejected; ARRAY(UINT8/UINT16) -> ARRAY(USMALLINT) accepted; ARRAY(UINT32) rejected.
        assertAddFilesTreeRejected(
                listSchema(Types.optional(PrimitiveTypeName.INT32).`as`(LogicalTypeAnnotation.intType(32, true)).named("element")),
                listU16Target)
        assertAddFilesTreeAccepted(listSchema(unsignedLeaf("element", PrimitiveTypeName.INT32, 8)), listU16Target)
        assertAddFilesTreeAccepted(listSchema(unsignedLeaf("element", PrimitiveTypeName.INT32, 16)), listU16Target)
        assertAddFilesTreeRejected(listSchema(unsignedLeaf("element", PrimitiveTypeName.INT32, 32)), listU16Target)

        // MAP(INT16, UINT64) and MAP(UINT8, DECIMAL(20,0)) -> MAP(UTINYINT, UBIGINT) both rejected; MAP(UINT8, UINT32/UINT64) accepted.
        assertAddFilesTreeRejected(
                mapSchema(
                        Types.required(PrimitiveTypeName.INT32).`as`(LogicalTypeAnnotation.intType(16, true)).named("key"),
                        unsignedLeaf("value", PrimitiveTypeName.INT64, 64)),
                mapU8U64Target)
        assertAddFilesTreeRejected(
                mapSchema(
                        Types.required(PrimitiveTypeName.INT32).`as`(LogicalTypeAnnotation.intType(8, false)).named("key"),
                        Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(9)
                                .`as`(LogicalTypeAnnotation.decimalType(0, 20)).named("value")),
                mapU8U64Target)
        assertAddFilesTreeAccepted(
                mapSchema(
                        Types.required(PrimitiveTypeName.INT32).`as`(LogicalTypeAnnotation.intType(8, false)).named("key"),
                        unsignedLeaf("value", PrimitiveTypeName.INT32, 32)),
                mapU8U64Target)
        assertAddFilesTreeAccepted(
                mapSchema(
                        Types.required(PrimitiveTypeName.INT32).`as`(LogicalTypeAnnotation.intType(8, false)).named("key"),
                        unsignedLeaf("value", PrimitiveTypeName.INT64, 64)),
                mapU8U64Target)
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
                hivePartitionPath = DucklakeHivePartitionCodec.ParsedHivePath.EMPTY,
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
                hivePartitionPath = DucklakeHivePartitionCodec.ParsedHivePath.EMPTY,
                fileName = "test.parquet",
                tableName = "test_schema.t")
        assertThatThrownBy { mapper.map(schema, listOf(column), listOf(column)) }
                .`as`("add_files %s -> %s", schema, ducklakeColumnType)
                .isInstanceOf(DucklakeAddFilesException::class.java)
    }

    private fun assertAddFilesTreeAccepted(
            schema: org.apache.parquet.schema.MessageType,
            allColumns: List<DucklakeColumn>) {
        val topLevel = allColumns.filter { it.parentColumn == null }
        val mapper = DucklakeAddFilesNameMapper(
                typeConverter,
                allowMissing = false,
                ignoreExtraColumns = false,
                hivePartitionPath = DucklakeHivePartitionCodec.ParsedHivePath.EMPTY,
                fileName = "test.parquet",
                tableName = "test_schema.t")
        val result = mapper.map(schema, allColumns, topLevel)
        assertThat(result.leafStatsTargets).isNotEmpty()
    }

    private fun assertAddFilesTreeRejected(
            schema: org.apache.parquet.schema.MessageType,
            allColumns: List<DucklakeColumn>) {
        val topLevel = allColumns.filter { it.parentColumn == null }
        val mapper = DucklakeAddFilesNameMapper(
                typeConverter,
                allowMissing = false,
                ignoreExtraColumns = false,
                hivePartitionPath = DucklakeHivePartitionCodec.ParsedHivePath.EMPTY,
                fileName = "test.parquet",
                tableName = "test_schema.t")
        assertThatThrownBy { mapper.map(schema, allColumns, topLevel) }
                .`as`("add_files nested %s -> %s", schema, allColumns.map { "${it.columnName}:${it.columnType}" })
                .isInstanceOf(DucklakeAddFilesException::class.java)
    }

    @Test
    fun catalogStatsGuardRetainsImportedUnsignedLeavesAndPrunesDisjointSignedImports(@TempDir tempDir: Path) {
        val u64File = writeDuckdbParquet(
                tempDir.resolve("u64.parquet"),
                "SELECT 18446744073709551614::UBIGINT AS v UNION ALL SELECT 18446744073709551615::UBIGINT")
        val decControl = writeDuckdbParquet(
                tempDir.resolve("dec.parquet"),
                "SELECT 10::DECIMAL(20, 0) AS v UNION ALL SELECT 20::DECIMAL(20, 0)")
        val u32File = writeDuckdbParquet(
                tempDir.resolve("u32.parquet"),
                "SELECT 3000000000::UINTEGER AS v UNION ALL SELECT 4294967295::UINTEGER")
        val u16File = writeDuckdbParquet(
                tempDir.resolve("u16.parquet"),
                "SELECT 40000::USMALLINT AS v UNION ALL SELECT 65535::USMALLINT")
        val u8File = writeDuckdbParquet(
                tempDir.resolve("u8.parquet"),
                "SELECT 200::UTINYINT AS v UNION ALL SELECT 255::UTINYINT")
        val i64Control = writeDuckdbParquet(
                tempDir.resolve("i64.parquet"),
                "SELECT 10::BIGINT AS v UNION ALL SELECT 20::BIGINT")
        val i32Control = writeDuckdbParquet(
                tempDir.resolve("i32.parquet"),
                "SELECT 100::INTEGER AS v UNION ALL SELECT 200::INTEGER")
        val i16Control = writeDuckdbParquet(
                tempDir.resolve("i16.parquet"),
                "SELECT 10::SMALLINT AS v UNION ALL SELECT 20::SMALLINT")

        val decCol = DucklakeColumnHandle(1L, "v", DecimalType.createDecimalType(20, 0), true)
        val bigintCol = DucklakeColumnHandle(1L, "v", BIGINT, true)
        val intCol = DucklakeColumnHandle(1L, "v", INTEGER, true)
        val smallintCol = DucklakeColumnHandle(1L, "v", SMALLINT, true)
        val tinyintCol = DucklakeColumnHandle(1L, "v", TINYINT, true)

        // Native (mappingId == null) integer files bypass the footer guard completely.
        val nativeFile = dataFile(1L, i64Control, mappingId = null)
        assertThat(DucklakeCatalogStatsGuard.requiresFooterCheck(nativeFile, bigintCol)).isFalse()
        assertThat(DucklakeCatalogStatsGuard.requiresFooterCheck(nativeFile, intCol)).isFalse()
        assertThat(DucklakeCatalogStatsGuard.requiresFooterCheck(nativeFile, smallintCol)).isFalse()
        assertThat(DucklakeCatalogStatsGuard.requiresGuard(tinyintCol)).isFalse()

        val guard = newStatsGuard(footerInspectionEnabled = true)
        val nameMaps = mapOf(10L to mapOf(1L to "v"))

        // DECIMAL(20,0): retain imported UINT64/UINT32, prune disjoint genuine DECIMAL(20,0).
        val decSession = guard.newSession(SESSION, tempDir.toString(), listOf(decCol), nameMaps)
        val u64Pred = ColumnRangePredicate(1L, "18446744073709551615", "18446744073709551615")
        assertThat(decSession.canSafelyExclude(dataFile(10L, u64File, 10L), decCol, u64Pred)).isFalse()
        assertThat(decSession.canSafelyExclude(dataFile(11L, u32File, 10L), decCol, u64Pred)).isFalse()
        assertThat(decSession.canSafelyExclude(dataFile(12L, decControl, 10L), decCol, u64Pred)).isTrue()
        assertThat(decSession.canSafelyExclude(dataFile(12L, decControl, 10L), decCol, ColumnRangePredicate(1L, "15", "15")))
                .isFalse()

        // BIGINT: retain imported UINT32/UINT16/UINT8, prune disjoint signed INT64 and widened INT32.
        val bigintSession = guard.newSession(SESSION, tempDir.toString(), listOf(bigintCol), nameMaps)
        val u32Pred = ColumnRangePredicate(1L, "4294967295", "4294967295")
        assertThat(bigintSession.canSafelyExclude(dataFile(20L, u32File, 10L), bigintCol, u32Pred)).isFalse()
        assertThat(bigintSession.canSafelyExclude(dataFile(21L, u16File, 10L), bigintCol, u32Pred)).isFalse()
        assertThat(bigintSession.canSafelyExclude(dataFile(22L, u8File, 10L), bigintCol, u32Pred)).isFalse()
        assertThat(bigintSession.canSafelyExclude(dataFile(23L, i64Control, 10L), bigintCol, u32Pred)).isTrue()
        assertThat(bigintSession.canSafelyExclude(dataFile(24L, i32Control, 10L), bigintCol, u32Pred)).isTrue()
        assertThat(bigintSession.canSafelyExclude(dataFile(23L, i64Control, 10L), bigintCol, ColumnRangePredicate(1L, "15", "15")))
                .isFalse()

        // INTEGER: retain imported UINT16/UINT8, prune disjoint signed INT32/INT16.
        val intSession = guard.newSession(SESSION, tempDir.toString(), listOf(intCol), nameMaps)
        val intPred = ColumnRangePredicate(1L, "50000", "50000")
        assertThat(intSession.canSafelyExclude(dataFile(30L, u16File, 10L), intCol, intPred)).isFalse()
        assertThat(intSession.canSafelyExclude(dataFile(31L, u8File, 10L), intCol, intPred)).isFalse()
        assertThat(intSession.canSafelyExclude(dataFile(32L, i32Control, 10L), intCol, intPred)).isTrue()

        // SMALLINT: retain imported UINT8 and unannotated INT32, prune disjoint signed INT16.
        val smallSession = guard.newSession(SESSION, tempDir.toString(), listOf(smallintCol), nameMaps)
        val smallPred = ColumnRangePredicate(1L, "250", "250")
        assertThat(smallSession.canSafelyExclude(dataFile(40L, u8File, 10L), smallintCol, smallPred)).isFalse()
        assertThat(smallSession.canSafelyExclude(dataFile(41L, i32Control, 10L), smallintCol, smallPred)).isFalse()
        assertThat(smallSession.canSafelyExclude(dataFile(42L, i16Control, 10L), smallintCol, smallPred)).isTrue()

        // Cache-safe policy (footerInspectionEnabled = false) retains imported BIGINT exclusion with zero I/O.
        val disabledGuard = newStatsGuard(footerInspectionEnabled = false)
        val disabledSession = disabledGuard.newSession(SESSION, tempDir.toString(), listOf(bigintCol), nameMaps)
        assertThat(disabledSession.canSafelyExclude(dataFile(50L, i64Control, 10L), bigintCol, u32Pred)).isFalse()

        // Physical DECIMAL(10, 2) under DECIMAL(11, 4) (8 > 7 integer digits) retains conservatively in guard,
        // while DECIMAL(10, 2) under DECIMAL(12, 4) (8 <= 8) prunes disjoint ranges safely.
        val dec10Scale2File = writeDuckdbParquet(
                tempDir.resolve("dec10_2.parquet"),
                "SELECT CAST(10.00 AS DECIMAL(10, 2)) AS v UNION ALL SELECT CAST(20.00 AS DECIMAL(10, 2))")
        val dec11Scale4Col = DucklakeColumnHandle(1L, "v", DecimalType.createDecimalType(11, 4), true)
        val dec12Scale4Col = DucklakeColumnHandle(1L, "v", DecimalType.createDecimalType(12, 4), true)
        val decDisjointPred = ColumnRangePredicate(1L, "500.0000", "500.0000")
        assertThat(guard.newSession(SESSION, tempDir.toString(), listOf(dec11Scale4Col), nameMaps)
                .canSafelyExclude(dataFile(60L, dec10Scale2File, 10L), dec11Scale4Col, decDisjointPred))
                .isFalse()
        assertThat(guard.newSession(SESSION, tempDir.toString(), listOf(dec12Scale4Col), nameMaps)
                .canSafelyExclude(dataFile(61L, dec10Scale2File, 10L), dec12Scale4Col, decDisjointPred))
                .isTrue()
    }

    private fun newStatsGuard(footerInspectionEnabled: Boolean): DucklakeCatalogStatsGuard {
        val config = DucklakeConfig().setDataPath("/tmp")
        val catalog = Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, _, _ -> null } as DucklakeCatalog
        return DucklakeCatalogStatsGuard(
                DefaultDucklakeFileSystemFactory(LocalFileSystemFactory(Path.of("/"))),
                DucklakePathResolver(catalog, config),
                ParquetReaderConfig().toParquetReaderOptions(),
                FileFormatDataSourceStats(),
                footerInspectionEnabled = footerInspectionEnabled)
    }

    private fun dataFile(id: Long, path: Path, mappingId: Long?): DucklakeDataFile =
        DucklakeDataFile(
                id, 1L, 1L, null, 0L, path.toAbsolutePath().toString(), false, "parquet",
                2L, Files.size(path), 0L, 0L, null, null, null, null, null, mappingId)

    private fun writeDuckdbParquet(path: Path, query: String): Path {
        val absolute = path.toAbsolutePath()
        DriverManager.getConnection("jdbc:duckdb:").use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("COPY ($query) TO '$absolute' (FORMAT PARQUET)")
            }
        }
        return absolute
    }
}
