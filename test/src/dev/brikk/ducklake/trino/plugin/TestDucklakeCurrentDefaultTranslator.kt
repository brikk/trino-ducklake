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

import com.fasterxml.jackson.databind.JsonDeserializer
import com.fasterxml.jackson.databind.node.ObjectNode
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeColumn
import io.airlift.json.ObjectMapperProvider
import io.trino.spi.type.ArrayType
import io.trino.spi.type.BigintType.BIGINT
import io.trino.spi.type.BooleanType.BOOLEAN
import io.trino.spi.type.DateType.DATE
import io.trino.spi.type.DecimalType
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.IntegerType.INTEGER
import io.trino.spi.type.RealType.REAL
import io.trino.spi.type.RowType
import io.trino.spi.type.SmallintType.SMALLINT
import io.trino.spi.type.TimeType.TIME_MICROS
import io.trino.spi.type.TimeWithTimeZoneType.TIME_TZ_MICROS
import io.trino.spi.type.TimestampType
import io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS
import io.trino.spi.type.TinyintType.TINYINT
import io.trino.spi.type.Type
import io.trino.spi.type.UuidType.UUID
import io.trino.spi.type.VarbinaryType.VARBINARY
import io.trino.spi.type.VarcharType.VARCHAR
import io.trino.sql.parser.SqlParser
import io.trino.sql.tree.FunctionCall
import io.trino.sql.tree.Literal
import io.trino.type.InternalTypeManager
import io.trino.type.TypeDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.util.Optional
import java.util.concurrent.atomic.AtomicLong

/**
 * Unit tests for [DucklakeCurrentDefaultTranslator], verifying:
 * - Supported literal forms and exact safe DuckDB expression forms parse as Trino [Literal]s.
 * - `initialDefault` is never conflated with current `defaultValue`.
 * - Unsupported expressions, dialects, unknown default kinds, malformed/out-of-range literals,
 *   zoneless/region TIMESTAMPTZ, degraded types, and composite defaults return a syntactically
 *   valid non-[Literal] sentinel (`ducklake_unsupported_default(...)`) so schema listing and
 *   `SHOW CREATE TABLE` succeed while `INSERT`/`MERGE` fail loudly.
 */
class TestDucklakeCurrentDefaultTranslator {
    private val sqlParser = SqlParser()
    private val typeConverter = DucklakeTypeConverter(InternalTypeManager.TESTING_TYPE_MANAGER)

    private fun column(
        catalogType: String,
        defaultValue: String? = null,
        defaultValueType: String? = "literal",
        defaultValueDialect: String? = "duckdb",
        initialDefault: String? = null,
    ): DucklakeColumn = DucklakeColumn(
        columnId = 1L,
        beginSnapshot = 1L,
        endSnapshot = null,
        tableId = 10L,
        columnOrder = 1L,
        columnName = "c",
        columnType = catalogType,
        nullsAllowed = true,
        parentColumn = null,
        initialDefault = initialDefault,
        defaultValue = defaultValue,
        defaultValueType = defaultValueType,
        defaultValueDialect = defaultValueDialect,
    )

    private fun assertLiteral(col: DucklakeColumn, trinoType: Type, expectedSql: String) {
        val translated = DucklakeCurrentDefaultTranslator.toTrinoDefault(col, trinoType)
        assertThat(translated).isEqualTo(expectedSql)
        val ast = sqlParser.createExpression(translated!!)
        assertThat(ast)
            .`as`("supported default '%s' must parse as a Trino Literal", translated)
            .isInstanceOf(Literal::class.java)
    }

    private fun assertUnsupported(col: DucklakeColumn, trinoType: Type) {
        val translated = DucklakeCurrentDefaultTranslator.toTrinoDefault(col, trinoType)
        assertThat(translated)
            .isNotNull()
            .startsWith("${DucklakeCurrentDefaultTranslator.UNSUPPORTED_DEFAULT_FUNCTION}(")
        val ast = sqlParser.createExpression(translated!!)
        assertThat(ast)
            .`as`("unsupported default '%s' must parse as valid non-Literal SQL", translated)
            .isInstanceOf(FunctionCall::class.java)
            .isNotInstanceOf(Literal::class.java)
    }

    @Test
    fun noDefaultAndNullSentinelReturnNullEvenWhenInitialDefaultPresent() {
        assertThat(DucklakeCurrentDefaultTranslator.toTrinoDefault(
            column("int32", defaultValue = null, defaultValueType = "literal", initialDefault = "42"),
            INTEGER,
        )).isNull()
        assertThat(DucklakeCurrentDefaultTranslator.toTrinoDefault(
            column("int32", defaultValue = "NULL", defaultValueType = "literal", initialDefault = "42"),
            INTEGER,
        )).isNull()
        assertThat(DucklakeCurrentDefaultTranslator.toTrinoDefault(
            column("varchar", defaultValue = "NULL", defaultValueType = "literal", initialDefault = "old"),
            VARCHAR,
        )).isNull()
        assertThat(DucklakeCurrentDefaultTranslator.toTrinoDefault(
            column("struct", defaultValue = "NULL", defaultValueType = "", initialDefault = null),
            RowType.from(listOf(RowType.Field(Optional.of("x"), INTEGER))),
        )).isNull()
    }

    @Test
    fun nonstandardIntegerAndFixedPointDefaultsAreUnsupported() {
        for (literal in listOf("0x10", "0b11", "1_000", "1e2")) {
            assertUnsupported(column("int32", literal), INTEGER)
            assertUnsupported(column("uint16", literal), INTEGER)
            assertUnsupported(column("decimal(10,2)", literal), DecimalType.createDecimalType(10, 2))
        }
        assertUnsupported(column("int32", "1.5"), INTEGER)
    }

    @Test
    fun translatesSupportedLiteralsAcrossScalarTypes() {
        assertLiteral(column("boolean", "true"), BOOLEAN, "true")
        assertLiteral(column("boolean", "false"), BOOLEAN, "false")
        assertLiteral(column("int8", "-5"), TINYINT, "TINYINT '-5'")
        assertLiteral(column("int16", "123"), SMALLINT, "SMALLINT '123'")
        assertLiteral(column("int32", "-42", initialDefault = "99"), INTEGER, "INTEGER '-42'")
        assertLiteral(column("int64", "-9223372036854775808"), BIGINT, "BIGINT '-9223372036854775808'")
        assertLiteral(column("uint8", "255"), SMALLINT, "SMALLINT '255'")
        assertLiteral(column("uint16", "65535"), INTEGER, "INTEGER '65535'")
        assertLiteral(column("uint32", "4294967295"), BIGINT, "BIGINT '4294967295'")
        assertLiteral(
            column("uint64", "18446744073709551615"),
            DecimalType.createDecimalType(20, 0),
            "DECIMAL '18446744073709551615'",
        )
        assertLiteral(
            column("int128", "123456789012345678901234567890"),
            DecimalType.createDecimalType(38, 0),
            "DECIMAL '123456789012345678901234567890'",
        )
        assertLiteral(column("decimal(10,2)", "12.34"), DecimalType.createDecimalType(10, 2), "DECIMAL '12.34'")
        assertLiteral(column("decimal(10,2)", "-0.05"), DecimalType.createDecimalType(10, 2), "DECIMAL '-0.05'")
        assertLiteral(column("float32", "-1.5"), REAL, "REAL '-1.5'")
        assertLiteral(column("float64", "3.14"), DOUBLE, "DOUBLE '3.14'")

        assertLiteral(column("varchar", "hello"), VARCHAR, "'hello'")
        assertLiteral(column("varchar", "it's ok"), VARCHAR, "'it''s ok'")
        assertLiteral(column("varchar", ""), VARCHAR, "''")
        assertLiteral(column("varchar", "null"), VARCHAR, "'null'")
        assertLiteral(column("varchar", "a\\b\nc"), VARCHAR, "'a\\b\nc'")

        assertLiteral(column("date", "2024-05-06"), DATE, "DATE '2024-05-06'")
        assertLiteral(column("time", "08:09:10"), TIME_MICROS, "TIME '08:09:10.000000'")
        assertLiteral(column("time", "12:34:56.123456"), TIME_MICROS, "TIME '12:34:56.123456'")
        assertLiteral(
            column("timestamp_s", "2024-05-06 12:34:56"),
            TimestampType.createTimestampType(0),
            "TIMESTAMP '2024-05-06 12:34:56'",
        )
        assertLiteral(
            column("timestamp_ms", "2024-05-06 12:34:56.789"),
            TimestampType.createTimestampType(3),
            "TIMESTAMP '2024-05-06 12:34:56.789'",
        )
        assertLiteral(
            column("timestamp", "2024-05-06 12:34:56.123456"),
            TimestampType.TIMESTAMP_MICROS,
            "TIMESTAMP '2024-05-06 12:34:56.123456'",
        )
        assertLiteral(
            column("timestamp_ns", "2024-05-06 12:34:56.123456789"),
            TimestampType.createTimestampType(9),
            "TIMESTAMP '2024-05-06 12:34:56.123456789'",
        )
        assertLiteral(
            column("timestamptz", "2024-05-06 07:34:56.123456-05:00"),
            TIMESTAMP_TZ_MICROS,
            "TIMESTAMP '2024-05-06 12:34:56.123456 UTC'",
        )
        assertLiteral(
            column("uuid", "550E8400-E29B-41D4-A716-446655440000"),
            UUID,
            "UUID '550e8400-e29b-41d4-a716-446655440000'",
        )
        assertLiteral(column("blob", "\\x00\\x5C\\xFF"), VARBINARY, "X'005CFF'")
        assertLiteral(column("blob", "abc"), VARBINARY, "X'616263'")
        assertLiteral(column("blob", ""), VARBINARY, "X''")
        val jsonType = typeConverter.toTrinoType("json")
        assertLiteral(column("json", "{\"a\":1,\"b\":\"x'y\"}"), jsonType, "JSON '{\"a\":1,\"b\":\"x''y\"}'")
    }

    @Test
    fun translatesExactSafeDuckDbExpressionFormsOnly() {
        assertLiteral(
            column("varchar", defaultValue = "'NULL'", defaultValueType = "expression"),
            VARCHAR,
            "'NULL'",
        )
        assertLiteral(
            column("timestamptz", "CAST('2024-05-06 12:34:56+00' AS TIMESTAMPTZ)", "expression"),
            TIMESTAMP_TZ_MICROS,
            "TIMESTAMP '2024-05-06 12:34:56.000000 UTC'",
        )
        assertLiteral(
            column("timestamptz", "CAST('2024-05-06 07:34:56.123456-05:00' AS TIMESTAMPTZ)", "expression"),
            TIMESTAMP_TZ_MICROS,
            "TIMESTAMP '2024-05-06 12:34:56.123456 UTC'",
        )
        assertLiteral(
            column("timestamptz", "CAST('2024-05-06 18:04:56+05:30' AS TIMESTAMP WITH TIME ZONE)", "expression"),
            TIMESTAMP_TZ_MICROS,
            "TIMESTAMP '2024-05-06 12:34:56.000000 UTC'",
        )
        val jsonType = typeConverter.toTrinoType("json")
        assertLiteral(
            column("json", "CAST('{\"a\":1,\"b\":\"x''y\"}' AS \"JSON\")", "expression"),
            jsonType,
            "JSON '{\"a\":1,\"b\":\"x''y\"}'",
        )
        assertLiteral(
            column("json", "CAST('null' AS JSON)", "expression"),
            jsonType,
            "JSON 'null'",
        )
        // Same key across distinct sibling/nested objects is valid and unambiguous.
        assertLiteral(
            column("json", "CAST('[{\"k\":1},{\"k\":2}]' AS \"JSON\")", "expression"),
            jsonType,
            "JSON '[{\"k\":1},{\"k\":2}]'",
        )
        assertLiteral(
            column("json", "CAST('{\"a\":{\"k\":1},\"b\":{\"k\":2}}' AS \"JSON\")", "expression"),
            jsonType,
            "JSON '{\"a\":{\"k\":1},\"b\":{\"k\":2}}'",
        )
    }

    @Test
    fun refusesJsonDefaultsWithDuplicateKeysRecursively() {
        val jsonType = typeConverter.toTrinoType("json")
        val duplicateInputs = listOf(
            "{\"k\":1,\"k\":2}",
            "{\"k\":1,\"\\u006b\":2}",
            "{\"outer\":{\"k\":1,\"k\":2}}",
            "[{\"k\":1,\"k\":2}]",
            "{\"items\":[{\"ok\":1},{\"deep\":{\"dup\":true,\"dup\":false}}]}",
        )
        for (raw in duplicateInputs) {
            assertUnsupported(column("json", raw, "literal"), jsonType)
            val escaped = raw.replace("'", "''")
            assertUnsupported(column("json", "CAST('$escaped' AS \"JSON\")", "expression"), jsonType)
        }
    }

    @Test
    fun refusesNonCanonicalJsonDefaultsAndAcceptsCanonicalSortedControls() {
        val jsonType = typeConverter.toTrinoType("json")

        val nonCanonicalInputs = listOf(
            // Unsorted object keys (top-level, nested, in arrays, and escaped keys)
            "{\"z\":1,\"a\":2}",
            "{\"outer\":{\"z\":1,\"a\":2}}",
            "[{\"z\":1,\"a\":2}]",
            "{\"\\u007a\":1,\"a\":2}",
            "{\"b\":1,\"\\u0061\":2}",
            // Insignificant whitespace stripped by Trino 483/484
            "{\"a\": 1,\"b\":2}",
            "[ 1, 2 ]",
            " {\"a\":1}",
            // Number normalization mismatches across DuckDB / Trino 483 / Trino 484
            "{\"a\":1e2}",
            "{\"a\":1E+2}",
            "{\"a\":1E-7}",
            "{\"a\":0.0000001}",
            "{\"a\":-0}",
            "{\"a\":-0.0}",
            "{\"a\":123456789012345678901234567890123456789}",
            "{\"a\":1.00000000000000000000000000000000000001}",
            // Non-canonical string escapes rewritten by Trino 483/484
            "{\"a\":\"a\\/b\"}",
            "{\"a\":\"\\u0061\"}",
            "{\"a\":\"\\u00e9\"}",
            "{\"a\":\"\\u2028\"}",
            "{\"a\":\"\\u2029\"}",
            // Supplementary Unicode (Trino 483 UTF8JsonGenerator emits surrogate escapes; DuckDB/484 preserve raw)
            "{\"a\":\"\uD83D\uDE00\"}",
            "{\"\uD83D\uDE00\":1}",
            "{\"a\":[{\"b\":\"ok\"},{\"c\":\"\uD83D\uDE80\"}]}",
            "{\"outer\":{\"\uD83D\uDE00\":1}}",
            // Exact surrogate escapes (Trino 484 WriterBasedJsonGenerator unescapes to raw; 483 keeps escapes)
            "{\"a\":\"\\uD83D\\uDE00\"}",
            "{\"\\uD83D\\uDE00\":1}",
            "{\"outer\":{\"\\uD83D\\uDE00\":\"x\"}}",
        )
        for (raw in nonCanonicalInputs) {
            assertUnsupported(column("json", raw, "literal"), jsonType)
            val escaped = raw.replace("'", "''")
            assertUnsupported(column("json", "CAST('$escaped' AS \"JSON\")", "expression"), jsonType)
        }

        val canonicalControls = listOf(
            "null",
            "true",
            "false",
            "0",
            "42",
            "-42",
            "\"hi\"",
            "{}",
            "[]",
            "{\"a\":2,\"z\":1}",
            "{\"a\":{\"x\":1,\"y\":1.50},\"b\":[{\"k\":1,\"m\":\"é\"},{\"k\":2,\"m\":\"x\\ny\"}]}",
            "{\"a\":0.0,\"b\":1.0,\"c\":0.000001}",
            "{\"a\":\"é\",\"b\":\"中\",\"é\":1,\"中\":2}",
            "{\"a\":\"\u2028\",\"b\":\"\u2029\"}",
        )
        for (raw in canonicalControls) {
            val escaped = raw.replace("'", "''")
            assertLiteral(column("json", raw, "literal"), jsonType, "JSON '$escaped'")
            assertLiteral(column("json", "CAST('$escaped' AS \"JSON\")", "expression"), jsonType, "JSON '$escaped'")
        }
    }

    @Test
    fun handlesTenThousandCharAndPathologicalFloatDefaultsWithoutStackOverflow() {
        // Exact 10,001-character valid DOUBLE and REAL literals must not overflow the JVM stack.
        val exact10001One = "1." + "0".repeat(9_999)
        assertThat(exact10001One).hasSize(10_001)
        assertLiteral(column("float64", exact10001One), DOUBLE, "DOUBLE '1.0'")
        assertLiteral(column("float32", exact10001One), REAL, "REAL '1.0'")

        val exact10001LeadingZeros = "0".repeat(10_000) + "1"
        assertThat(exact10001LeadingZeros).hasSize(10_001)
        assertLiteral(column("float64", exact10001LeadingZeros), DOUBLE, "DOUBLE '1.0'")

        val exact10001Tiny = "0." + "0".repeat(9_999)
        assertThat(exact10001Tiny).hasSize(10_001)
        assertLiteral(column("float64", exact10001Tiny), DOUBLE, "DOUBLE '0.0'")

        // 10,001-character magnitude overflows finite DOUBLE -> refused cleanly, no StackOverflowError.
        val exact10001Overflow = "1" + "0".repeat(10_000)
        assertThat(exact10001Overflow).hasSize(10_001)
        assertUnsupported(column("float64", exact10001Overflow), DOUBLE)
        assertUnsupported(column("float32", exact10001Overflow), REAL)

        // Pathological valid underscore and exponent forms.
        assertLiteral(column("float64", "1_000.2_5e+0_2"), DOUBLE, "DOUBLE '100025.0'")
        assertLiteral(column("float64", "1." + "0_".repeat(5_000) + "0"), DOUBLE, "DOUBLE '1.0'")
        assertLiteral(column("float64", "1e" + "0".repeat(10_000) + "2"), DOUBLE, "DOUBLE '100.0'")
        assertLiteral(column("float64", "1" + "_0".repeat(5_000) + "e-10000"), DOUBLE, "DOUBLE '0.0'")
        assertLiteral(column("float64", "+.5"), DOUBLE, "DOUBLE '0.5'")
        assertLiteral(column("float64", "1."), DOUBLE, "DOUBLE '1.0'")
        assertLiteral(column("float64", "1.e2"), DOUBLE, "DOUBLE '100.0'")

        // Pathological invalid underscore, exponent, and non-decimal forms fail closed without stack overflow.
        for (invalid in listOf(
            "1" + "0".repeat(10_000) + "_",
            "1" + "0".repeat(5_000) + "__0",
            "_1",
            "1_.0",
            "1._0",
            "1.0_",
            "1_e2",
            "1e",
            "1e+",
            "1e_2",
            "1e+_2",
            "1e2_",
            "1e2__3",
            ".",
            "+.",
            ".e1",
            "1.5f",
            "1.5d",
            "0x1p2",
            "1.2.3",
            "1e2e3",
        )) {
            assertUnsupported(column("float64", invalid), DOUBLE)
        }
    }

    @Test
    fun failsClosedToNonLiteralSentinelForUnsupportedExpressionsDialectsAndMalformedValues() {
        val jsonType = typeConverter.toTrinoType("json")

        // Arbitrary expressions never silently evaluate or become NULL.
        assertUnsupported(column("timestamp", "CURRENT_TIMESTAMP", "expression"), TimestampType.TIMESTAMP_MICROS)
        assertUnsupported(column("int32", "(1 + 2)", "expression"), INTEGER)
        assertUnsupported(column("int32", "42", "expression"), INTEGER)
        assertUnsupported(column("varchar", "'other'", "expression"), VARCHAR)
        assertUnsupported(
            column("timestamptz", "CAST('2024-05-06 12:34:56' AS TIMESTAMPTZ)", "expression"),
            TIMESTAMP_TZ_MICROS,
        )
        assertUnsupported(
            column("timestamptz", "CAST('2024-05-06 12:34:56 America/New_York' AS TIMESTAMPTZ)", "expression"),
            TIMESTAMP_TZ_MICROS,
        )
        assertUnsupported(
            column("timestamptz", "CAST('2024-05-06 12:34:56+00' AS TIMESTAMPTZ) + INTERVAL '1' DAY", "expression"),
            TIMESTAMP_TZ_MICROS,
        )
        assertUnsupported(column("json", "CAST('{invalid' AS \"JSON\")", "expression"), jsonType)
        assertUnsupported(column("timetz", "CAST('12:34:56+02:00' AS TIMETZ)", "expression"), TIME_TZ_MICROS)

        // Unknown default_value_type or unknown dialect fail closed.
        assertUnsupported(column("int32", "42", defaultValueType = "custom"), INTEGER)
        assertUnsupported(column("int32", null, defaultValueType = "expression"), INTEGER)
        assertUnsupported(column("int32", "42", defaultValueType = "literal", defaultValueDialect = "spark"), INTEGER)
        assertUnsupported(column("varchar", "'NULL'", defaultValueType = "expression", defaultValueDialect = "postgres"), VARCHAR)

        // Non-finite floats, overflow/malformed literals, BCE/out-of-range dates, degraded and composite types.
        assertUnsupported(column("float32", "nan"), REAL)
        assertUnsupported(column("float64", "inf"), DOUBLE)
        assertUnsupported(column("float64", "-inf"), DOUBLE)
        assertUnsupported(column("int32", "not-a-number"), INTEGER)
        assertUnsupported(column("uint8", "300"), SMALLINT)
        assertUnsupported(column("int128", "170141183460469231731687303715884105727"), DecimalType.createDecimalType(38, 0))
        assertUnsupported(column("date", "0001-01-01 (BC)"), DATE)
        assertUnsupported(column("date", "10000-01-01"), DATE)
        assertUnsupported(column("uuid", "not-a-uuid"), UUID)
        assertUnsupported(column("blob", "\\xZZ"), VARBINARY)
        assertUnsupported(column("variant", "42"), VARCHAR)
        assertUnsupported(column("interval", "1 day"), VARCHAR)
        assertUnsupported(column("geometry", "00"), VARBINARY)
        assertUnsupported(column("uint128", "42"), VARCHAR)
        assertUnsupported(column("list", "[1,2]", "literal"), ArrayType(INTEGER))
    }

    @Test
    fun columnHandleRetainedSizeIncludesDefaultFields() {
        val base = DucklakeColumnHandle(1L, "col", INTEGER, true)
        val withDefaults = DucklakeColumnHandle(
            columnId = 1L,
            columnName = "col",
            columnType = INTEGER,
            nullable = true,
            initialDefault = "10",
            catalogColumnType = "uint16",
            defaultValue = "INTEGER '42'",
        )
        assertThat(withDefaults.getRetainedSizeInBytes()).isGreaterThan(base.getRetainedSizeInBytes())
    }

    @Test
    fun columnHandleWireFormatOmitsNullDefaultAndRoundTripsCurrentDefault() {
        val mapper = ObjectMapperProvider().apply {
            setJsonDeserializers(
                mapOf<Class<*>, JsonDeserializer<*>>(Type::class.java to TypeDeserializer(InternalTypeManager.TESTING_TYPE_MANAGER)),
            )
        }.get()

        val withoutDefault = DucklakeColumnHandle(1L, "a", INTEGER, true, initialDefault = "10")
        val withoutJson = mapper.valueToTree<ObjectNode>(withoutDefault)
        assertThat(withoutJson.has("defaultValue")).isFalse()
        assertThat(mapper.readValue(mapper.writeValueAsBytes(withoutDefault), DucklakeColumnHandle::class.java))
            .isEqualTo(withoutDefault)

        val withDefault = DucklakeColumnHandle(
            columnId = 2L,
            columnName = "b",
            columnType = INTEGER,
            nullable = true,
            initialDefault = "10",
            defaultValue = "INTEGER '42'",
        )
        val withJson = mapper.valueToTree<ObjectNode>(withDefault)
        assertThat(withJson.get("defaultValue").asText()).isEqualTo("INTEGER '42'")
        assertThat(withJson.get("initialDefault").asText()).isEqualTo("10")
        assertThat(mapper.readValue(mapper.writeValueAsBytes(withDefault), DucklakeColumnHandle::class.java))
            .isEqualTo(withDefault)
    }

    @Test
    fun columnTreeCacheRetainedAccountingIncludesCurrentDefaultMetadataFields() {
        val baseColumn = DucklakeColumn(1L, 1L, null, 10L, 1L, "col", "varchar", true, null, null)
        val withDefaultFields = baseColumn.copy(
            defaultValue = "v".repeat(100),
            defaultValueType = "expression",
            defaultValueDialect = "duckdb",
        )
        fun stubCatalog(columns: List<DucklakeColumn>): DucklakeCatalog = Proxy.newProxyInstance(
            DucklakeCatalog::class.java.classLoader,
            arrayOf(DucklakeCatalog::class.java),
        ) { _, method, _ ->
            when (method.name) {
                "getAllColumnsWithParentage" -> columns
                else -> throw UnsupportedOperationException("Unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

        val baseBytes = AtomicLong(0L)
        val defaultBytes = AtomicLong(0L)
        DucklakeColumnTreeCache(stubCatalog(listOf(baseColumn))) { baseBytes.set(it) }.get(10L, 1L)
        DucklakeColumnTreeCache(stubCatalog(listOf(withDefaultFields))) { defaultBytes.set(it) }.get(10L, 1L)
        val expectedDelta = 2L * (100 + "expression".length + "duckdb".length)
        assertThat(defaultBytes.get() - baseBytes.get()).isEqualTo(expectedDelta)
    }
}
