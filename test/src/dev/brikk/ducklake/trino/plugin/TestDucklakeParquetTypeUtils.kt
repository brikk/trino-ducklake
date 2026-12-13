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
import io.trino.parquet.GroupField
import io.trino.parquet.PrimitiveField
import io.trino.spi.ErrorCodeSupplier
import io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import io.trino.spi.block.Bitmap
import io.trino.spi.block.RowBlock
import io.trino.spi.block.RunLengthEncodedBlock
import io.trino.spi.type.ArrayType
import io.trino.spi.type.IntegerType
import io.trino.spi.type.RowType
import io.trino.spi.type.VarcharType.VARCHAR
import org.apache.parquet.io.ColumnIOFactory
import org.apache.parquet.io.MessageColumnIO
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.MessageTypeParser
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.util.Optional

/**
 * Unit tests for [DucklakeParquetTypeUtils.constructField], focused on the parquet LIST
 * backward-compatibility encodings that `add_files` may encounter in files written by other
 * engines (Spark, legacy Hive).
 */
class TestDucklakeParquetTypeUtils {
    private val arrayOfInt = ArrayType(IntegerType.INTEGER)

    @Test
    fun testTwoLevelRepeatedPrimitiveListBuildsGroupField() {
        // Legacy 2-level list: `repeated int32 element` directly under the message, no LIST group.
        val columnIO = columnIO("message m { repeated int32 my_list; }")

        val field = DucklakeParquetTypeUtils.constructField(arrayOfInt, columnIO.getChild(0))

        assertThat(field).isPresent
        val groupField = field.get() as GroupField
        assertThat(groupField.type).isEqualTo(arrayOfInt)
        // Levels are adjusted down one and the repeated primitive becomes the single element.
        assertThat(groupField.children).hasSize(1)
        assertThat(groupField.children[0]).isPresent
        assertThat(groupField.children[0].get()).isInstanceOf(PrimitiveField::class.java)
    }

    @Test
    fun testThreeLevelListStillBuildsGroupField() {
        val columnIO = columnIO(
                "message m { optional group my_list (LIST) { repeated group list { optional int32 element; } } }")

        val field = DucklakeParquetTypeUtils.constructField(arrayOfInt, columnIO.getChild(0))

        assertThat(field).isPresent
        assertThat(field.get()).isInstanceOf(GroupField::class.java)
        assertThat((field.get() as GroupField).type).isEqualTo(arrayOfInt)
    }

    @Test
    fun testVariantGroupReadAsVarcharIsAnExplicitUnsupportedRead() {
        val columnIO = columnIO("message m { optional group v { required binary metadata; required binary value; } }")
        val variant = DucklakeColumn(1, 1, null, 1, 1, "v", "VARIANT", true, null, null)

        assertErrorCode(NOT_SUPPORTED) {
            DucklakeParquetTypeUtils.constructField(VARCHAR, columnIO.getChild(0), 1, listOf(variant), listOf(variant), emptyMap(), false)
        }
    }

    @Test
    fun testGroupWhereCatalogHasScalarIsAnInternalError() {
        val columnIO = columnIO("message m { optional group v { required int32 x; } }")
        val scalar = DucklakeColumn(1, 1, null, 1, 1, "v", "VARCHAR", true, null, null)

        assertErrorCode(GENERIC_INTERNAL_ERROR) {
            DucklakeParquetTypeUtils.constructField(VARCHAR, columnIO.getChild(0), 1, listOf(scalar), listOf(scalar), emptyMap(), false)
        }
    }

    @Test
    fun testNonRepeatedPrimitiveWhereCatalogHasArrayIsAnInternalError() {
        val columnIO = columnIO("message m { required int32 my_list; }")

        assertErrorCode(GENERIC_INTERNAL_ERROR) { DucklakeParquetTypeUtils.constructField(arrayOfInt, columnIO.getChild(0)) }
    }

    @Test
    fun testStructAllTargetChildrenMissingBuildsWitnessAndComposesInitialDefault() {
        val columnIO = columnIO("message m { optional group s { optional int32 a = 2; } }")
        val targetType = RowType.from(listOf(RowType.field("b", IntegerType.INTEGER)))
        val parentCol = DucklakeColumn(1L, 1L, null, 1L, 0L, "s", "struct", true, null, null)
        val childB = DucklakeColumn(3L, 2L, null, 1L, 0L, "b", "int32", true, 1L, "42")
        val currentTree = listOf(parentCol, childB)
        val eraTree = listOf(parentCol, DucklakeColumn(2L, 1L, 2L, 1L, 0L, "a", "int32", true, 1L, null))
        val defaults = DucklakeFileDefaults.forFormat10(currentTree)

        val fieldPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetType,
                columnIO.getChild(0),
                1L,
                currentTree,
                eraTree,
                emptyMap(),
                hasNameMap = false,
                missingField = defaults::missing,
                authoritativeIds = false)

        assertThat(fieldPlan).isPresent
        val plan = fieldPlan.get()
        assertThat(plan.coercion).isNotNull
        assertThat(defaults.needsRewrite(1L)).isTrue()
        val witnessGroup = plan.field as GroupField
        assertThat(witnessGroup.children).hasSize(1)
        assertThat(witnessGroup.children[0]).isPresent
        assertThat(witnessGroup.children[0].get()).isInstanceOf(PrimitiveField::class.java)

        // Simulate 3 rows from Parquet: non-null parent, SQL NULL parent, non-null parent.
        val validBits = LongArray(Bitmap.wordsForBits(3))
        Bitmap.set(validBits, 0, 0)
        Bitmap.set(validBits, 0, 2)
        val rawWitness = RowBlock.fromNotNullSuppressedFieldBlocks(
                3,
                Optional.of(validBits),
                arrayOf(RunLengthEncodedBlock.create(IntegerType.INTEGER, null, 3)))
        val handle = DucklakeColumnHandle(1L, "s", targetType, true)
        val rewritten = defaults.rewrite(handle, plan.coercion!!.coerce(rawWitness)) as RowBlock

        assertThat(rewritten.positionCount).isEqualTo(3)
        assertThat(rewritten.isNull(0)).isFalse()
        assertThat(rewritten.isNull(1)).isTrue()
        assertThat(rewritten.isNull(2)).isFalse()
        assertThat(IntegerType.INTEGER.getInt(rewritten.getFieldBlock(0), 0)).isEqualTo(42)
        assertThat(IntegerType.INTEGER.getInt(rewritten.getFieldBlock(0), 2)).isEqualTo(42)
    }

    @Test
    fun testStructAllTargetChildrenMissingWithEmptyParquetGroupFailsExplicitly() {
        val columnIO = columnIO("message m { optional group s { } }")
        val targetType = RowType.from(listOf(RowType.field("b", IntegerType.INTEGER)))
        val parentCol = DucklakeColumn(1L, 1L, null, 1L, 0L, "s", "struct", true, null, null)
        val childB = DucklakeColumn(3L, 2L, null, 1L, 0L, "b", "int32", true, 1L, "42")

        assertErrorCode(NOT_SUPPORTED) {
            DucklakeParquetTypeUtils.constructFieldPlan(
                    targetType,
                    columnIO.getChild(0),
                    1L,
                    listOf(parentCol, childB),
                    listOf(parentCol),
                    emptyMap(),
                    hasNameMap = false)
        }
    }

    @Test
    fun testMappedStructDropAndReaddSameNameMissTreatsChildAbsentAndRunsWitnessDefault() {
        val columnIO = columnIO("message m { optional group s { optional int32 x; } }")
        val targetType = RowType.from(listOf(RowType.field("x", IntegerType.INTEGER)))
        val parentCol = DucklakeColumn(1L, 1L, null, 1L, 0L, "s", "struct", true, null, null)
        val newChildX = DucklakeColumn(3L, 2L, null, 1L, 0L, "x", "int32", true, 1L, "42")
        val oldChildX = DucklakeColumn(2L, 1L, 2L, 1L, 0L, "x", "int32", true, 1L, null)
        val currentTree = listOf(parentCol, newChildX)
        val defaults = DucklakeFileDefaults.forFormat10(currentTree)

        val fieldPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetType,
                columnIO.getChild(0),
                1L,
                currentTree,
                listOf(parentCol, oldChildX),
                mapOf(1L to "s", 2L to "x"),
                hasNameMap = true,
                missingField = defaults::missing,
                authoritativeIds = false)

        assertThat(fieldPlan).isPresent
        val plan = fieldPlan.get()
        assertThat(plan.coercion).isNotNull
        assertThat(defaults.needsRewrite(1L)).isTrue()

        val validBits = LongArray(Bitmap.wordsForBits(2))
        Bitmap.set(validBits, 0, 0)
        val witnessFieldBuilder = IntegerType.INTEGER.createBlockBuilder(null, 2)
        IntegerType.INTEGER.writeInt(witnessFieldBuilder, 999)
        witnessFieldBuilder.appendNull()
        val rawWitness = RowBlock.fromNotNullSuppressedFieldBlocks(
                2,
                Optional.of(validBits),
                arrayOf(witnessFieldBuilder.build()))
        val handle = DucklakeColumnHandle(1L, "s", targetType, true)
        val rewritten = defaults.rewrite(handle, plan.coercion!!.coerce(rawWitness)) as RowBlock

        assertThat(rewritten.isNull(0)).isFalse()
        assertThat(rewritten.isNull(1)).isTrue()
        assertThat(IntegerType.INTEGER.getInt(rewritten.getFieldBlock(0), 0)).isEqualTo(42)
    }

    @Test
    fun testUnmappedNestedNameFallbackRejectsEraSiblingCollisionAndEmbeddedIdMismatch() {
        val parentCol = DucklakeColumn(1L, 1L, null, 1L, 0L, "s", "struct", true, null, null)
        // Era had s.secret (id=2) and s.public (id=3); later s.secret was dropped and s.public renamed to s.secret.
        val eraTree = listOf(
                parentCol,
                DucklakeColumn(2L, 1L, 2L, 1L, 0L, "secret", "varchar", true, 1L, null),
                DucklakeColumn(3L, 1L, 2L, 1L, 1L, "public", "varchar", true, 1L, null))
        val currentTree = listOf(
                parentCol,
                DucklakeColumn(3L, 2L, null, 1L, 1L, "secret", "varchar", true, 1L, null))
        val targetType = RowType.from(listOf(RowType.field("secret", VARCHAR)))

        // 1. Field-id-less file has only old `secret`, missing `public`: must NOT bind id=3 to era sibling `secret`.
        val siblingCollisionIO = columnIO("message m { optional group s { optional binary secret (STRING); } }")
        val missingCalled = mutableListOf<Long>()
        val collisionPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetType,
                siblingCollisionIO.getChild(0),
                1L,
                currentTree,
                eraTree,
                emptyMap(),
                hasNameMap = false,
                missingField = { col, _ -> missingCalled.add(col.columnId) })
        assertThat(collisionPlan).isPresent
        assertThat(collisionPlan.get().coercion).isNotNull
        assertThat(missingCalled).containsExactly(3L)

        // 2. Embedded field-id mismatch: file carries `public = 99` (different embedded ID than 3): must NOT bind by name.
        val embeddedMismatchIO = columnIO("message m { optional group s { optional binary public (STRING) = 99; } }")
        missingCalled.clear()
        val mismatchPlan = DucklakeParquetTypeUtils.constructFieldPlan(
                targetType,
                embeddedMismatchIO.getChild(0),
                1L,
                currentTree,
                eraTree,
                emptyMap(),
                hasNameMap = false,
                missingField = { col, _ -> missingCalled.add(col.columnId) })
        assertThat(mismatchPlan).isPresent
        assertThat(mismatchPlan.get().coercion).isNotNull
        assertThat(missingCalled).containsExactly(3L)
    }

    private fun assertErrorCode(expected: ErrorCodeSupplier, action: () -> Unit) {
        assertThatThrownBy(action)
                .isInstanceOfSatisfying(TrinoException::class.java) {
                    assertThat(it.errorCode).isEqualTo(expected.toErrorCode())
                }
    }

    private fun columnIO(schemaText: String): MessageColumnIO {
        val schema: MessageType = MessageTypeParser.parseMessageType(schemaText)
        return ColumnIOFactory().getColumnIO(schema)
    }
}
