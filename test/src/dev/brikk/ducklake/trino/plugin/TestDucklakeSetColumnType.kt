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
 * `ALTER TABLE … ALTER COLUMN … SET DATA TYPE` (widening type promotion). DuckLake permits only
 * widening changes; a file written under the old physical type must still read correctly under the
 * new type. Covers the write-side validation (widening accepted, narrowing / incompatible rejected)
 * and the read side across both generations of Parquet data files (pre- and post-promotion).
 */
@Execution(ExecutionMode.SAME_THREAD)
internal open class TestDucklakeSetColumnType : AbstractDucklakeIntegrationTest() {
    override fun isolatedCatalogName(): String = "set-column-type"

    @Test
    fun integerWideningReadsAcrossFileGenerationsParquet() {
        assertIntegerWideningAcrossGenerations("parquet")
    }

    private fun assertIntegerWideningAcrossGenerations(format: String) {
        val table = "test_schema.promote_int_$format"
        try {
            computeActual("CREATE TABLE $table (c INTEGER) WITH (data_file_format = '$format')")
            computeActual("INSERT INTO $table VALUES (1), (2)")
            computeActual("ALTER TABLE $table ALTER COLUMN c SET DATA TYPE BIGINT")
            computeActual("INSERT INTO $table VALUES (3000000000)")

            assertThat(computeScalar("SELECT typeof(c) FROM $table LIMIT 1")).isEqualTo("bigint")
            val values = computeActual("SELECT c FROM $table ORDER BY c").materializedRows
                    .map { (it.getField(0) as Number).toLong() }
            assertThat(values).containsExactly(1L, 2L, 3_000_000_000L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun realToDoubleWideningReadsOldRows() {
        val table = "test_schema.promote_real"
        try {
            computeActual("CREATE TABLE $table (c REAL)")
            computeActual("INSERT INTO $table VALUES (REAL '1.5')")
            computeActual("ALTER TABLE $table ALTER COLUMN c SET DATA TYPE DOUBLE")

            assertThat(computeScalar("SELECT typeof(c) FROM $table LIMIT 1")).isEqualTo("double")
            assertThat((computeScalar("SELECT c FROM $table") as Number).toDouble()).isEqualTo(1.5)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun timestampToTimestampTzWideningReadsOldRows() {
        val table = "test_schema.promote_ts"
        try {
            computeActual("CREATE TABLE $table (c TIMESTAMP(6))")
            computeActual("INSERT INTO $table VALUES (TIMESTAMP '2025-01-15 12:30:45')")
            computeActual("ALTER TABLE $table ALTER COLUMN c SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE")

            assertThat(computeScalar("SELECT typeof(c) FROM $table LIMIT 1"))
                    .isEqualTo("timestamp(6) with time zone")
            // The old (zoneless) row reads back at UTC — the connector's storage zone.
            assertThat(computeScalar("SELECT CAST(c AS VARCHAR) FROM $table").toString())
                    .startsWith("2025-01-15 12:30:45")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun sameTypeIsANoOp() {
        val table = "test_schema.promote_noop"
        try {
            computeActual("CREATE TABLE $table (c INTEGER)")
            computeActual("INSERT INTO $table VALUES (7)")
            computeActual("ALTER TABLE $table ALTER COLUMN c SET DATA TYPE INTEGER")
            assertThat((computeScalar("SELECT c FROM $table") as Number).toLong()).isEqualTo(7L)
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun narrowingIsRejected() {
        val table = "test_schema.promote_narrow"
        try {
            computeActual("CREATE TABLE $table (c BIGINT)")
            assertThatThrownBy {
                computeActual("ALTER TABLE $table ALTER COLUMN c SET DATA TYPE INTEGER")
            }.hasMessageContaining("widening")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun incompatiblePromotionIsRejected() {
        val table = "test_schema.promote_incompatible"
        try {
            computeActual("CREATE TABLE $table (c INTEGER)")
            assertThatThrownBy {
                computeActual("ALTER TABLE $table ALTER COLUMN c SET DATA TYPE VARCHAR")
            }.hasMessageContaining("widening")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun timestampNineToTimestampTzRejectedBeforeCatalogChange() {
        val table = "test_schema.promote_ts9_reject"
        try {
            computeActual("CREATE TABLE $table (id INTEGER, c TIMESTAMP(9))")
            computeActual("INSERT INTO $table VALUES " +
                    "(1, TIMESTAMP '1969-12-31 23:59:59.999999999'), " +
                    "(2, TIMESTAMP '1970-01-01 00:00:00.000000001'), " +
                    "(3, TIMESTAMP '2024-06-15 12:34:56.999999999'), " +
                    "(4, TIMESTAMP '2262-04-11 23:47:16.854775806')")
            val snapshotBefore = getCurrentSnapshotIdFromCatalog()

            for (target in listOf(
                    "TIMESTAMP(0) WITH TIME ZONE",
                    "TIMESTAMP(3) WITH TIME ZONE",
                    "TIMESTAMP(6) WITH TIME ZONE",
                    "TIMESTAMP(9) WITH TIME ZONE")) {
                assertTrinoExceptionThrownBy {
                    computeActual("ALTER TABLE $table ALTER COLUMN c SET DATA TYPE $target")
                }.hasErrorCode(NOT_SUPPORTED)
                        .hasMessageContaining("widening")
                assertThat(getCurrentSnapshotIdFromCatalog())
                        .`as`("failed ALTER to %s must not advance catalog snapshot", target)
                        .isEqualTo(snapshotBefore)
            }

            assertThat(computeScalar("SELECT typeof(c) FROM $table LIMIT 1")).isEqualTo("timestamp(9)")
            val rows = computeActual("SELECT id, CAST(c AS VARCHAR) FROM $table ORDER BY id").materializedRows
                    .map { it.getField(1) }
            assertThat(rows).containsExactly(
                    "1969-12-31 23:59:59.999999999",
                    "1970-01-01 00:00:00.000000001",
                    "2024-06-15 12:34:56.999999999",
                    "2262-04-11 23:47:16.854775806")
        }
        finally {
            tryDropTable(table)
        }
    }

    @Test
    fun timestampToTimestampTzTargetPrecisionContract() {
        val ts0Table = "test_schema.promote_ts0_tz"
        val ts3Table = "test_schema.promote_ts3_tz"
        val ts6Table = "test_schema.promote_ts6_tz"
        try {
            // p0: rejects >6 before catalog change; accepts p6
            computeActual("CREATE TABLE $ts0Table (c TIMESTAMP(0))")
            val ts0Snap = getCurrentSnapshotIdFromCatalog()
            assertTrinoExceptionThrownBy {
                computeActual("ALTER TABLE $ts0Table ALTER COLUMN c SET DATA TYPE TIMESTAMP(9) WITH TIME ZONE")
            }.hasErrorCode(NOT_SUPPORTED)
            assertThat(getCurrentSnapshotIdFromCatalog()).isEqualTo(ts0Snap)
            computeActual("ALTER TABLE $ts0Table ALTER COLUMN c SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE")
            computeActual("INSERT INTO $ts0Table VALUES (TIMESTAMP '2025-01-15 12:30:45.123456 UTC')")
            assertThat(computeScalar("SELECT typeof(c) FROM $ts0Table LIMIT 1"))
                    .isEqualTo("timestamp(6) with time zone")

            // p3: rejects narrowing (<3) and >6 before catalog change; accepts p6 and reads old + new files
            computeActual("CREATE TABLE $ts3Table (id INTEGER, c TIMESTAMP(3))")
            computeActual("INSERT INTO $ts3Table VALUES " +
                    "(1, TIMESTAMP '1969-12-31 23:59:59.999'), " +
                    "(2, TIMESTAMP '2025-01-15 12:30:45.123')")
            val ts3Snap = getCurrentSnapshotIdFromCatalog()
            for (bad in listOf("TIMESTAMP(0) WITH TIME ZONE", "TIMESTAMP(9) WITH TIME ZONE")) {
                assertTrinoExceptionThrownBy {
                    computeActual("ALTER TABLE $ts3Table ALTER COLUMN c SET DATA TYPE $bad")
                }.hasErrorCode(NOT_SUPPORTED)
                assertThat(getCurrentSnapshotIdFromCatalog()).isEqualTo(ts3Snap)
            }
            computeActual("ALTER TABLE $ts3Table ALTER COLUMN c SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE")
            computeActual("INSERT INTO $ts3Table VALUES (3, TIMESTAMP '2025-02-01 00:00:00.123456 UTC')")
            assertThat(computeScalar("SELECT typeof(c) FROM $ts3Table LIMIT 1"))
                    .isEqualTo("timestamp(6) with time zone")
            val ts3Rows = computeActual("SELECT id, CAST(c AS VARCHAR) FROM $ts3Table ORDER BY id").materializedRows
                    .map { it.getField(1) }
            assertThat(ts3Rows).containsExactly(
                    "1969-12-31 23:59:59.999000 UTC",
                    "2025-01-15 12:30:45.123000 UTC",
                    "2025-02-01 00:00:00.123456 UTC")

            // p6: rejects narrowing (<6) and >6 before catalog change; accepts p6
            computeActual("CREATE TABLE $ts6Table (id INTEGER, c TIMESTAMP(6))")
            computeActual("INSERT INTO $ts6Table VALUES (1, TIMESTAMP '2025-01-15 12:30:45.123456')")
            val ts6Snap = getCurrentSnapshotIdFromCatalog()
            for (bad in listOf(
                    "TIMESTAMP(0) WITH TIME ZONE",
                    "TIMESTAMP(3) WITH TIME ZONE",
                    "TIMESTAMP(9) WITH TIME ZONE")) {
                assertTrinoExceptionThrownBy {
                    computeActual("ALTER TABLE $ts6Table ALTER COLUMN c SET DATA TYPE $bad")
                }.hasErrorCode(NOT_SUPPORTED)
                assertThat(getCurrentSnapshotIdFromCatalog()).isEqualTo(ts6Snap)
            }
            computeActual("ALTER TABLE $ts6Table ALTER COLUMN c SET DATA TYPE TIMESTAMP(6) WITH TIME ZONE")
            computeActual("INSERT INTO $ts6Table VALUES (2, TIMESTAMP '2025-02-01 00:00:00.654321 UTC')")
            val ts6Rows = computeActual("SELECT id, CAST(c AS VARCHAR) FROM $ts6Table ORDER BY id").materializedRows
                    .map { it.getField(1) }
            assertThat(ts6Rows).containsExactly(
                    "2025-01-15 12:30:45.123456 UTC",
                    "2025-02-01 00:00:00.654321 UTC")
        }
        finally {
            tryDropTable(ts0Table)
            tryDropTable(ts3Table)
            tryDropTable(ts6Table)
        }
    }
}
