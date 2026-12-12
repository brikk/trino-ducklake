package dev.brikk.ducklake.trino.plugin

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

class TestLeadRewritePromotion : AbstractDucklakeCrossEngineTest() {
    override fun isolatedCatalogName() = "lead-rewrite-promotion"

    @Test fun rewrittenMetadata() {
        val table = "test_schema.rewrite_promotion"
        try {
            createDuckdbConnection().use { c -> c.createStatement().use { s ->
                val t = "ducklake_db.$table"
                s.execute("CREATE TABLE $t(c FLOAT, v INTEGER)")
                s.execute("CALL ducklake_db.set_option('data_inlining_row_limit', 0, schema => 'test_schema', table_name => 'rewrite_promotion')")
                s.execute("ALTER TABLE $t SET PARTITIONED BY(bucket(8,c),c)")
                s.execute("INSERT INTO $t VALUES (0.1,1)")
                s.execute("INSERT INTO $t VALUES (0.1,2)")
                s.execute("ALTER TABLE $t ALTER c TYPE DOUBLE")
            } }
            computeActual("CALL system.rewrite_data_files(schema_name=>'test_schema',table_name=>'rewrite_promotion')")
            assertThat(computeScalar("SELECT count(*) FROM test_schema.\"rewrite_promotion\$files\"")).isEqualTo(1L)
            assertThat(computeScalar("SELECT sum(v) FROM $table WHERE c = DOUBLE '0.10000000149011612'")).isEqualTo(3L)
            assertThat(computeScalar("SELECT sum(v) FROM $table")).isEqualTo(3L)
        } finally {
            tryDropTable(table)
        }
    }
}
