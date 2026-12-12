package dev.brikk.ducklake.trino.plugin

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.sql.DriverManager

@Execution(ExecutionMode.SAME_THREAD)
class TestLeadSignedBce : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName() = "lead-signed-bce"

    // Plain identity-only fixtures exercise BCE partition pruning directly on legacy '+10000-...' metadata.
    @Test fun timestamp() = verify("signed_ts", "TIMESTAMP", "c", "TIMESTAMP '-9999-01-01 00:00:00'", expectedSplits = 1)

    @Test fun timestampWithZone() = verify("signed_tz", "TIMESTAMPTZ", "c", "TIMESTAMP '-9999-01-01 00:00:00 UTC'", expectedSplits = 1)

    // Reversed bucket-first controls confirm bucket-first is not admitted to partition pruning and still returns exact rows.
    @Test fun timestampBucketFirstControl() = verify("signed_ts_rev", "TIMESTAMP", "bucket(4,c),c", "TIMESTAMP '-9999-01-01 00:00:00'", expectedSplits = 2)

    @Test fun timestampWithZoneBucketFirstControl() = verify("signed_tz_rev", "TIMESTAMPTZ", "bucket(4,c),c", "TIMESTAMP '-9999-01-01 00:00:00 UTC'", expectedSplits = 2)

    private fun verify(name: String, type: String, spec: String, literal: String, expectedSplits: Long) {
        val table = "test_schema.$name"
        try {
            createDuckdbConnection().use { c -> c.createStatement().use { s ->
                val t = "ducklake_db.$table"
                s.execute("CREATE TABLE $t(c $type, v INTEGER)")
                s.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => '$name')")
                s.execute("ALTER TABLE $t SET PARTITIONED BY($spec)")
                s.execute("INSERT INTO $t VALUES ($literal,1),(TIMESTAMPTZ '2020-01-01 00:00:00 UTC',2)")
            } }
            val isolated = getIsolatedCatalog()
            DriverManager.getConnection(isolated.jdbcUrl, isolated.user, isolated.password).use { c ->
                c.createStatement().use { s ->
                    assertThat(s.executeUpdate("UPDATE ducklake_file_partition_value SET partition_value = replace(partition_value,'10000-01-01 (BC)','+10000-01-01') WHERE partition_value LIKE '10000-01-01 (BC)%'"))
                        .isEqualTo(1)
                }
            }
            val result = distributedQueryRunner.executeWithPlan(session, "SELECT v FROM $table WHERE c = $literal")
            assertThat(result.result().onlyColumnAsSet).containsExactly(1)
            val scans = distributedQueryRunner.coordinator.queryManager.getFullQueryInfo(result.queryId())
                .queryStats
                .operatorSummaries
                .filter { it.operatorType == "ScanFilterAndProjectOperator" || it.operatorType == "TableScanOperator" }
            val drivers = scans.sumOf { it.totalDrivers }
            val bytesRead = scans.sumOf { it.physicalInputDataSize.toBytes() }
            val scanned = if (drivers == 1L && bytesRead == 0L) 0L else drivers
            assertThat(scanned).`as`("splits scanned for %s (%s)", name, spec).isEqualTo(expectedSplits)
            assertThat(computeScalar("SELECT sum(v) FROM $table")).isEqualTo(3L)
        } finally {
            tryDropTable(table)
        }
    }
}
