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

import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode

/**
 * `ALTER TABLE … ALTER COLUMN <struct>.<field> SET DATA TYPE …` (nested struct-FIELD widening type
 * promotion). The nested generalization of [TestDucklakeSetColumnType]: DuckLake permits only
 * widening changes, so a struct field written under the old physical type must still read correctly
 * under the new type. Covers the write-side validation (widening accepted, narrowing / incompatible
 * rejected) and the read side across both generations of Parquet data files (pre- and post-promotion).
 */
@Execution(ExecutionMode.SAME_THREAD)
internal open class TestDucklakeSetFieldType : AbstractDucklakeIntegrationTest() {
    override fun isolatedCatalogName(): String = "set-field-type"

    @Test
    fun nestedFieldWideningReadsAcrossFileGenerationsParquet() {
        assertNestedFieldWideningAcrossGenerations("parquet")
    }

    private fun assertNestedFieldWideningAcrossGenerations(format: String) {
        val table = "test_schema.promote_field_$format"
        try {
            computeActual("CREATE TABLE $table (id INTEGER, s ROW(a INTEGER)) WITH (data_file_format = '$format')")
            computeActual("INSERT INTO $table VALUES (1, CAST(ROW(1) AS ROW(a INTEGER)))")
            computeActual("ALTER TABLE $table ALTER COLUMN s.a SET DATA TYPE BIGINT")
            computeActual("INSERT INTO $table VALUES (2, CAST(ROW(3000000000) AS ROW(a BIGINT)))")

            assertThat(computeScalar("SELECT typeof(s) FROM $table LIMIT 1")).isEqualTo("row(\"a\" bigint)")
            val values = computeActual("SELECT id, s.a FROM $table ORDER BY id").materializedRows
                    .map { (it.getField(1) as Number).toLong() }
            assertThat(values).containsExactly(1L, 3_000_000_000L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun narrowingIsRejected() {
        val table = "test_schema.promote_field_narrow"
        try {
            computeActual("CREATE TABLE $table (id INTEGER, s ROW(a BIGINT))")
            assertThatThrownBy {
                computeActual("ALTER TABLE $table ALTER COLUMN s.a SET DATA TYPE INTEGER")
            }.hasMessageContaining("widening")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun incompatiblePromotionIsRejected() {
        val table = "test_schema.promote_field_incompatible"
        try {
            computeActual("CREATE TABLE $table (id INTEGER, s ROW(a INTEGER))")
            assertThatThrownBy {
                computeActual("ALTER TABLE $table ALTER COLUMN s.a SET DATA TYPE VARCHAR")
            }.hasMessageContaining("widening")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun nestedTimestampPrecisionPromotionContract() {
        val table = "test_schema.promote_field_ts_tz"
        try {
            computeActual("CREATE TABLE $table (id INTEGER, " +
                    "s ROW(ts3 TIMESTAMP(3), ts6 TIMESTAMP(6), ts9 TIMESTAMP(9)))")
            computeActual("INSERT INTO $table VALUES (1, CAST(ROW(" +
                    "TIMESTAMP '2025-01-15 12:30:45.123', " +
                    "TIMESTAMP '2025-01-15 12:30:45.123456', " +
                    "TIMESTAMP '2262-04-11 23:47:16.854775806') AS " +
                    "ROW(ts3 TIMESTAMP(3), ts6 TIMESTAMP(6), ts9 TIMESTAMP(9))))")
            val snapBefore = getCurrentSnapshotIdFromCatalog()

            for (badAlter in listOf(
                    "s.ts9 SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE",
                    "s.ts9 SET DATA TYPE TIMESTAMP(9) WITH TIME ZONE",
                    "s.ts6 SET DATA TYPE TIMESTAMP(3) WITH TIME ZONE",
                    "s.ts6 SET DATA TYPE TIMESTAMP(9) WITH TIME ZONE",
                    "s.ts3 SET DATA TYPE TIMESTAMP(0) WITH TIME ZONE",
                    "s.ts3 SET DATA TYPE TIMESTAMP(9) WITH TIME ZONE")) {
                assertTrinoExceptionThrownBy {
                    computeActual("ALTER TABLE $table ALTER COLUMN $badAlter")
                }.hasErrorCode(NOT_SUPPORTED)
                assertThat(getCurrentSnapshotIdFromCatalog())
                        .`as`("failed nested ALTER %s must not advance snapshot", badAlter)
                        .isEqualTo(snapBefore)
            }

            computeActual("ALTER TABLE $table ALTER COLUMN s.ts3 SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE")
            computeActual("ALTER TABLE $table ALTER COLUMN s.ts6 SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE")
            computeActual("INSERT INTO $table VALUES (2, CAST(ROW(" +
                    "TIMESTAMP '2025-02-01 00:00:00.000001 UTC', " +
                    "TIMESTAMP '2025-02-01 00:00:00.000002 UTC', " +
                    "TIMESTAMP '1969-12-31 23:59:59.999999999') AS " +
                    "ROW(ts3 TIMESTAMP(6) WITH TIME ZONE, ts6 TIMESTAMP(6) WITH TIME ZONE, ts9 TIMESTAMP(9))))")

            val rows = computeActual("SELECT id, CAST(s.ts3 AS VARCHAR), CAST(s.ts6 AS VARCHAR), CAST(s.ts9 AS VARCHAR) " +
                    "FROM $table ORDER BY id").materializedRows
            assertThat(rows.map { listOf(it.getField(1), it.getField(2), it.getField(3)) }).containsExactly(
                    listOf("2025-01-15 12:30:45.123000 UTC", "2025-01-15 12:30:45.123456 UTC", "2262-04-11 23:47:16.854775806"),
                    listOf("2025-02-01 00:00:00.000001 UTC", "2025-02-01 00:00:00.000002 UTC", "1969-12-31 23:59:59.999999999"))
        }
        finally {
            tryDropTable(table)
        }
    }
}
