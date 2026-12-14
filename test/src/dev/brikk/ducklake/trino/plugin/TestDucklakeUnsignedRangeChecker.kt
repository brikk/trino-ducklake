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

import com.google.common.collect.ImmutableList
import dev.brikk.ducklake.catalog.DucklakeColumn
import io.airlift.slice.Slices
import io.trino.spi.Page
import io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE
import io.trino.spi.TrinoException
import io.trino.spi.block.ArrayBlockBuilder
import io.trino.spi.block.Block
import io.trino.spi.block.MapBlockBuilder
import io.trino.spi.block.RowBlockBuilder
import io.trino.spi.block.RunLengthEncodedBlock
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.DecimalType
import io.trino.spi.type.Int128
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.MapType
import io.trino.spi.type.RowType
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.Type
import io.trino.spi.type.TypeOperators
import io.trino.spi.type.VarcharType.VARCHAR
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.math.BigInteger
import java.util.Optional

class TestDucklakeUnsignedRangeChecker {
    @Test
    fun testNoUnsignedColumnsProducesNoOpChecker() {
        val checker = DucklakeUnsignedRangeChecker.build(
            ImmutableList.of(
                DucklakeColumnHandle(1, "a", BIGINT, true),
                DucklakeColumnHandle(2, "b", INTEGER, true)),
            mapOf(1L to "int64", 2L to "int32"))
        assertThat(checker.isNoOp()).isTrue()
        checker.validate(Page(1, smallintBlock((-1).toShort())))
    }

    @Test
    fun testUint8InRangeAccepted() {
        val checker = uint8Checker()
        val block = smallintBlock(0.toShort(), 100.toShort(), 255.toShort())
        checker.validate(Page(block.positionCount, block))
    }

    @Test
    fun testUint8NegativeRejected() {
        val checker = uint8Checker()
        val block = smallintBlock((-1).toShort())
        assertOverflow(checker, block, "uint8", "-1", "255")
    }

    @Test
    fun testUint8AboveMaxRejected() {
        val checker = uint8Checker()
        val block = smallintBlock(256.toShort())
        assertOverflow(checker, block, "uint8", "256", "255")
    }

    @Test
    fun testUint8WrapValue300Rejected() {
        // 300 survives SMALLINT encoding but would wrap to 44 when read as uint8.
        val checker = uint8Checker()
        val block = smallintBlock(300.toShort())
        assertOverflow(checker, block, "uint8", "300", "255")
    }

    @Test
    fun testUint8NullsSkipped() {
        val checker = uint8Checker()
        val builder = SMALLINT.createBlockBuilder(null, 3)
        builder.appendNull()
        SMALLINT.writeLong(builder, 42)
        builder.appendNull()
        checker.validate(Page(3, builder.build()))
    }

    @Test
    fun testUint16InRangeAccepted() {
        val checker = uint16Checker()
        val block = intBlock(0, 65_535, 12_345)
        checker.validate(Page(block.positionCount, block))
    }

    @Test
    fun testUint16NegativeRejected() {
        val checker = uint16Checker()
        assertOverflow(checker, intBlock(-1), "uint16", "-1", "65535")
    }

    @Test
    fun testUint16AboveMaxRejected() {
        val checker = uint16Checker()
        assertOverflow(checker, intBlock(65_536), "uint16", "65536", "65535")
    }

    @Test
    fun testUint32InRangeAccepted() {
        val checker = uint32Checker()
        val block = bigintBlock(0L, (1L shl 32) - 1, 1_000_000_000L)
        checker.validate(Page(block.positionCount, block))
    }

    @Test
    fun testUint32NegativeRejected() {
        val checker = uint32Checker()
        assertOverflow(checker, bigintBlock(-1L), "uint32", "-1", "4294967295")
    }

    @Test
    fun testUint32AboveMaxRejected() {
        val checker = uint32Checker()
        assertOverflow(checker, bigintBlock(1L shl 32), "uint32", "4294967296", "4294967295")
    }

    @Test
    fun testUint64ZeroAccepted() {
        val checker = uint64Checker()
        val block = longDecimalBlock(BigInteger.ZERO)
        checker.validate(Page(block.positionCount, block))
    }

    @Test
    fun testUint64MaxAccepted() {
        val checker = uint64Checker()
        val block = longDecimalBlock(BigInteger("18446744073709551615"))
        checker.validate(Page(block.positionCount, block))
    }

    @Test
    fun testUint64NegativeRejected() {
        val checker = uint64Checker()
        val block = longDecimalBlock(BigInteger.ONE.negate())
        assertOverflow(checker, block, "uint64", "-1", "18446744073709551615")
    }

    @Test
    fun testUint64AboveMaxRejected() {
        val checker = uint64Checker()
        val block = longDecimalBlock(BigInteger("18446744073709551616"))
        assertOverflow(checker, block, "uint64", "18446744073709551616", "18446744073709551615")
    }

    @Test
    fun testNestedStructUint8ValidNullsAndRejects300AndNegative() {
        val rowType = RowType.from(listOf(
            RowType.Field(Optional.of("u"), SMALLINT),
            RowType.Field(Optional.of("signed_ctrl"), SMALLINT)))
        val allCols = listOf(
            catalogCol(1L, null, 0L, "s", "struct"),
            catalogCol(2L, 1L, 0L, "u", "uint8"),
            catalogCol(3L, 1L, 1L, "signed_ctrl", "int16"))
        val checker = DucklakeUnsignedRangeChecker.build(
            listOf(DucklakeColumnHandle(1L, "s", rowType, true)),
            allCols)
        assertThat(checker.isNoOp()).isFalse()

        // Valid boundaries, NULL field, NULL row, negative/large signed sibling control.
        val valid = buildRowBlock(rowType, listOf(
            listOf(0.toShort(), (-32768).toShort()),
            listOf(255.toShort(), 300.toShort()),
            listOf(null, (-1).toShort()),
            null))
        checker.validate(Page(valid.positionCount, valid))

        // Out-of-range 300 and -1 inside ROW(u UTINYINT).
        val overflow300 = buildRowBlock(rowType, listOf(listOf(300.toShort(), 1.toShort())))
        assertOverflow(checker, overflow300, "uint8", "300", "255")

        val negative = buildRowBlock(rowType, listOf(listOf((-1).toShort(), 1.toShort())))
        assertOverflow(checker, negative, "uint8", "-1", "255")

        // RLE-encoded ROW block still validated.
        val rle = RunLengthEncodedBlock.create(overflow300, 3)
        assertOverflow(checker, rle, "uint8", "300", "255")
    }

    @Test
    fun testNestedArrayAndMapUnsignedRangesAndNulls() {
        val arrayType = ArrayType(SMALLINT)
        val mapType = MapType(SMALLINT, UINT64_DECIMAL, TYPE_OPERATORS)
        val allCols = listOf(
            catalogCol(1L, null, 0L, "a", "list"),
            catalogCol(2L, 1L, 0L, "element", "uint8"),
            catalogCol(3L, null, 1L, "m", "map"),
            catalogCol(4L, 3L, 0L, "key", "uint8"),
            catalogCol(5L, 3L, 1L, "value", "uint64"))
        val handles = listOf(
            DucklakeColumnHandle(1L, "a", arrayType, true),
            DucklakeColumnHandle(3L, "m", mapType, true))
        val checker = DucklakeUnsignedRangeChecker.build(handles, allCols)
        assertThat(checker.isNoOp()).isFalse()

        val validArray = buildArrayBlock(arrayType, listOf(
            listOf(0.toShort(), null, 255.toShort()),
            emptyList(),
            null))
        val validMap = buildMapBlock(mapType, listOf(
            listOf(0.toShort() to BigInteger.ZERO, 255.toShort() to BigInteger("18446744073709551615")),
            listOf(42.toShort() to null),
            null))
        checker.validate(Page(3, validArray, validMap))

        val badArray = buildArrayBlock(arrayType, listOf(listOf(0.toShort(), 256.toShort())))
        val okMapOne = buildMapBlock(mapType, listOf(emptyList()))
        assertThatThrownBy { checker.validate(Page(1, badArray, okMapOne)) }
            .isInstanceOfSatisfying(TrinoException::class.java) { ex ->
                assertThat(ex.errorCode).isEqualTo(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())
            }
            .hasMessageContaining("uint8")
            .hasMessageContaining("Value 256")

        val okArrayOne = buildArrayBlock(arrayType, listOf(emptyList()))
        val badMapKey = buildMapBlock(mapType, listOf(listOf(300.toShort() to BigInteger.ONE)))
        assertThatThrownBy { checker.validate(Page(1, okArrayOne, badMapKey)) }
            .isInstanceOfSatisfying(TrinoException::class.java) { ex ->
                assertThat(ex.errorCode).isEqualTo(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())
            }
            .hasMessageContaining("uint8")
            .hasMessageContaining("Value 300")

        val badMapVal = buildMapBlock(mapType, listOf(listOf(1.toShort() to BigInteger.ONE.negate())))
        assertThatThrownBy { checker.validate(Page(1, okArrayOne, badMapVal)) }
            .isInstanceOfSatisfying(TrinoException::class.java) { ex ->
                assertThat(ex.errorCode).isEqualTo(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())
            }
            .hasMessageContaining("uint64")
            .hasMessageContaining("Value -1")
    }

    @Test
    fun testDeeplyNestedContainersAndSignedControlNoOp() {
        val innerRowType = RowType.from(listOf(RowType.Field(Optional.of("u32"), BIGINT)))
        val deepMapType = MapType(VARCHAR, ArrayType(innerRowType), TYPE_OPERATORS)
        val outerRowType = RowType.from(listOf(RowType.Field(Optional.of("m"), deepMapType)))
        val unsignedCols = listOf(
            catalogCol(1L, null, 0L, "root", "struct"),
            catalogCol(2L, 1L, 0L, "m", "map"),
            catalogCol(3L, 2L, 0L, "key", "varchar"),
            catalogCol(4L, 2L, 1L, "value", "list"),
            catalogCol(5L, 4L, 0L, "element", "struct"),
            catalogCol(6L, 5L, 0L, "u32", "uint32"))
        val checker = DucklakeUnsignedRangeChecker.build(
            listOf(DucklakeColumnHandle(1L, "root", outerRowType, true)),
            unsignedCols)
        assertThat(checker.isNoOp()).isFalse()

        val validBlock = buildRowBlock(outerRowType, listOf(
            listOf(listOf("ok" to listOf(listOf(0L), listOf(4_294_967_295L), listOf(null), null)))))
        checker.validate(Page(1, validBlock))

        val badBlock = buildRowBlock(outerRowType, listOf(
            listOf(listOf("bad" to listOf(listOf(4_294_967_296L))))))
        assertOverflow(checker, badBlock, "uint32", "4294967296", "4294967295")

        // Signed control with identical Trino types must be a no-op and accept negative/large values.
        val signedCols = unsignedCols.map { if (it.columnId == 6L) it.copy(columnType = "int64") else it }
        val signedChecker = DucklakeUnsignedRangeChecker.build(
            listOf(DucklakeColumnHandle(1L, "root", outerRowType, true)),
            signedCols)
        assertThat(signedChecker.isNoOp()).isTrue()
        signedChecker.validate(Page(1, badBlock))
    }

    @Test
    fun testUint128TopLevelAndNestedRangeValidation() {
        val rowType = RowType.from(listOf(RowType.Field(Optional.of("u128"), VARCHAR)))
        val allCols = listOf(
            catalogCol(1L, null, 0L, "s", "struct"),
            catalogCol(2L, 1L, 0L, "u128", "uint128"))
        val checker = DucklakeUnsignedRangeChecker.build(
            listOf(DucklakeColumnHandle(1L, "s", rowType, true)),
            allCols)
        assertThat(checker.isNoOp()).isFalse()

        val valid = buildRowBlock(rowType, listOf(
            listOf("0"),
            listOf("001"),
            listOf("340282366920938463463374607431768211455"),
            listOf(null),
            null))
        checker.validate(Page(valid.positionCount, valid))

        for (bad in listOf("-1", "340282366920938463463374607431768211456", "abc", "")) {
            val block = buildRowBlock(rowType, listOf(listOf(bad)))
            assertOverflow(checker, block, "uint128", bad, "340282366920938463463374607431768211455")
        }
    }

    companion object {
        // Trino read-side widenings for DuckLake unsigned types (see DucklakeTypeConverter).
        private val UINT64_DECIMAL: DecimalType = DecimalType.createDecimalType(20, 0)
        private val TYPE_OPERATORS: TypeOperators = TypeOperators()

        private fun catalogCol(
                id: Long,
                parentId: Long?,
                order: Long,
                name: String,
                type: String): DucklakeColumn =
            DucklakeColumn(id, 1L, null, order, 1L, name, type, true, parentId)

        private fun writeValue(type: Type, builder: io.trino.spi.block.BlockBuilder, value: Any?) {
            if (value == null) {
                builder.appendNull()
                return
            }
            when (type) {
                SMALLINT -> SMALLINT.writeLong(builder, (value as Number).toLong())
                INTEGER -> INTEGER.writeLong(builder, (value as Number).toLong())
                BIGINT -> BIGINT.writeLong(builder, (value as Number).toLong())
                is DecimalType -> type.writeObject(builder, Int128.valueOf(value as BigInteger))
                VARCHAR -> VARCHAR.writeSlice(builder, Slices.utf8Slice(value as String))
                is RowType -> {
                    @Suppress("UNCHECKED_CAST")
                    val fields = value as List<Any?>
                    (builder as RowBlockBuilder).buildEntry<RuntimeException> { fieldBuilders ->
                        type.fields.forEachIndexed { idx, field ->
                            writeValue(field.type, fieldBuilders[idx], fields[idx])
                        }
                    }
                }
                is ArrayType -> {
                    @Suppress("UNCHECKED_CAST")
                    val elements = value as List<Any?>
                    (builder as ArrayBlockBuilder).buildEntry<RuntimeException> { elemBuilder ->
                        for (element in elements) {
                            writeValue(type.elementType, elemBuilder, element)
                        }
                    }
                }
                is MapType -> {
                    @Suppress("UNCHECKED_CAST")
                    val entries = value as List<Pair<Any?, Any?>>
                    (builder as MapBlockBuilder).buildEntry<RuntimeException> { keyBuilder, valueBuilder ->
                        for ((k, v) in entries) {
                            writeValue(type.keyType, keyBuilder, k)
                            writeValue(type.valueType, valueBuilder, v)
                        }
                    }
                }
                else -> error("Unsupported test type: $type")
            }
        }

        private fun buildRowBlock(rowType: RowType, rows: List<List<Any?>?>): Block {
            val builder = rowType.createBlockBuilder(null, rows.size)
            for (row in rows) {
                writeValue(rowType, builder, row)
            }
            return builder.build()
        }

        private fun buildArrayBlock(arrayType: ArrayType, arrays: List<List<Any?>?>): Block {
            val builder = arrayType.createBlockBuilder(null, arrays.size)
            for (arr in arrays) {
                writeValue(arrayType, builder, arr)
            }
            return builder.build()
        }

        private fun buildMapBlock(mapType: MapType, maps: List<List<Pair<Any?, Any?>>?>): Block {
            val builder = mapType.createBlockBuilder(null, maps.size)
            for (map in maps) {
                writeValue(mapType, builder, map)
            }
            return builder.build()
        }

        private fun uint8Checker(): DucklakeUnsignedRangeChecker {
            return DucklakeUnsignedRangeChecker.build(
                ImmutableList.of(DucklakeColumnHandle(1, "u8col", SMALLINT, true)),
                mapOf(1L to "uint8"))
        }

        private fun uint16Checker(): DucklakeUnsignedRangeChecker {
            return DucklakeUnsignedRangeChecker.build(
                ImmutableList.of(DucklakeColumnHandle(1, "u16col", INTEGER, true)),
                mapOf(1L to "uint16"))
        }

        private fun uint32Checker(): DucklakeUnsignedRangeChecker {
            return DucklakeUnsignedRangeChecker.build(
                ImmutableList.of(DucklakeColumnHandle(1, "u32col", BIGINT, true)),
                mapOf(1L to "uint32"))
        }

        private fun uint64Checker(): DucklakeUnsignedRangeChecker {
            return DucklakeUnsignedRangeChecker.build(
                ImmutableList.of(DucklakeColumnHandle(1, "u64col", UINT64_DECIMAL, true)),
                mapOf(1L to "uint64"))
        }

        private fun smallintBlock(vararg values: Short): Block {
            val builder = SMALLINT.createBlockBuilder(null, values.size)
            for (value in values) {
                SMALLINT.writeLong(builder, value.toLong())
            }
            return builder.build()
        }

        private fun intBlock(vararg values: Int): Block {
            val builder = INTEGER.createBlockBuilder(null, values.size)
            for (value in values) {
                INTEGER.writeLong(builder, value.toLong())
            }
            return builder.build()
        }

        private fun bigintBlock(vararg values: Long): Block {
            val builder = BIGINT.createBlockBuilder(null, values.size)
            for (value in values) {
                BIGINT.writeLong(builder, value)
            }
            return builder.build()
        }

        private fun longDecimalBlock(vararg values: BigInteger): Block {
            val builder = UINT64_DECIMAL.createBlockBuilder(null, values.size)
            for (value in values) {
                UINT64_DECIMAL.writeObject(builder, Int128.valueOf(value))
            }
            return builder.build()
        }

        private fun assertOverflow(checker: DucklakeUnsignedRangeChecker, block: Block, type: String, value: String, max: String) {
            assertThatThrownBy { checker.validate(Page(block.positionCount, block)) }
                .isInstanceOfSatisfying(TrinoException::class.java) { ex ->
                    assertThat(ex.errorCode).isEqualTo(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode())
                }
                .hasMessageContaining(type)
                .hasMessageContaining("0..$max")
                .hasMessageContaining("Value $value")
        }
    }
}
