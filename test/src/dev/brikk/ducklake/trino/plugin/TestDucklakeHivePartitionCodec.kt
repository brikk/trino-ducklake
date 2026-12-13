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

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

/**
 * Pins [DucklakeHivePartitionCodec] to DuckDB's `StringUtil::URLEncode(encode_slash=true)` /
 * `URLDecode(plus_to_space=false)` — the escaping DuckLake's `HivePartitioning::Escape`/`Unescape`
 * use for `BuildHivePartitionPath`. If these expectations drift, Trino-written partition paths stop
 * round-tripping through our own read side AND stop matching DuckDB cross-engine.
 */
internal class TestDucklakeHivePartitionCodec {

    @Test
    fun unreservedCharsPassThrough() {
        // A-Z a-z 0-9 _ - ~ . are the only bytes DuckDB leaves verbatim.
        val unreserved = "AZaz09_-~."
        assertThat(DucklakeHivePartitionCodec.encode(unreserved)).isEqualTo(unreserved)
    }

    @Test
    fun encodesSlashPercentSpaceAndEquals() {
        // encode_slash=true -> '/' is escaped; uppercase hex.
        assertThat(DucklakeHivePartitionCodec.encode("a/b")).isEqualTo("a%2Fb")
        assertThat(DucklakeHivePartitionCodec.encode("100%")).isEqualTo("100%25")
        assertThat(DucklakeHivePartitionCodec.encode("a b")).isEqualTo("a%20b")
        assertThat(DucklakeHivePartitionCodec.encode("k=v")).isEqualTo("k%3Dv")
        assertThat(DucklakeHivePartitionCodec.encode("+")).isEqualTo("%2B")
    }

    @Test
    fun encodesNonAsciiPerUtf8Byte() {
        // 'é' = U+00E9 -> UTF-8 C3 A9; '€' = U+20AC -> E2 82 AC.
        assertThat(DucklakeHivePartitionCodec.encode("é")).isEqualTo("%C3%A9")
        assertThat(DucklakeHivePartitionCodec.encode("€")).isEqualTo("%E2%82%AC")
    }

    @Test
    fun decodeIsInverseOfEncode() {
        val samples = listOf(
                "plain",
                "a/b/c",
                "50% off",
                "co=lon",
                "spaces here",
                "unicode é € 日本語",
                "mix/of %stuff=and+things",
                "",
                DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION)
        for (s in samples) {
            assertThat(DucklakeHivePartitionCodec.decode(DucklakeHivePartitionCodec.encode(s)))
                    .describedAs("round-trip of %s", s)
                    .isEqualTo(s)
        }
    }

    @Test
    fun decodeLeavesLiteralPlusAndMalformedEscapesAlone() {
        // hive does NOT map '+' to space (unlike form-urlencoding).
        assertThat(DucklakeHivePartitionCodec.decode("a+b")).isEqualTo("a+b")
        // A short/garbage escape passes through verbatim rather than throwing.
        assertThat(DucklakeHivePartitionCodec.decode("%2")).isEqualTo("%2")
        assertThat(DucklakeHivePartitionCodec.decode("%zz")).isEqualTo("%zz")
        // Lowercase hex still decodes (DuckDB accepts either case on decode).
        assertThat(DucklakeHivePartitionCodec.decode("a%2fb")).isEqualTo("a/b")
    }

    @Test
    fun decodePreservesSupplementaryAndMultibyteLiteralsMixedWithPercentEscapes() {
        assertThat(DucklakeHivePartitionCodec.decode("🌍%20east")).isEqualTo("🌍 east")
        assertThat(DucklakeHivePartitionCodec.decode("a%20🌍%2Fb")).isEqualTo("a 🌍/b")
        assertThat(DucklakeHivePartitionCodec.decode("café%20🌍+日本語%25")).isEqualTo("café 🌍+日本語%")
        assertThat(DucklakeHivePartitionCodec.decode("%F0%9F%8C%8D%20east")).isEqualTo("🌍 east")
        assertThat(DucklakeHivePartitionCodec.decode("🌍%2")).isEqualTo("🌍%2")
        assertThat(DucklakeHivePartitionCodec.decode("🌍%zz")).isEqualTo("🌍%zz")
        assertThat(DucklakeHivePartitionCodec.decode("%20+a%2")).isEqualTo(" +a%2")
        assertThat(DucklakeHivePartitionCodec.decode("🌍")).isEqualTo("🌍")
    }

    @Test
    fun sentinelEncodesToItself() {
        // All chars in the NULL sentinel are unreserved, so a genuine value equal to it is
        // byte-identical to the NULL marker on disk (a hive-format ambiguity we match DuckDB on).
        assertThat(DucklakeHivePartitionCodec.encode(DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION))
                .isEqualTo(DucklakeHivePartitionCodec.HIVE_DEFAULT_PARTITION)
    }

    @Test
    fun parsePathUnescapesKeysAndValuesPreservesEmptyAndMapsSentinelToNull() {
        val path = "/root/=ignored/region=us%20east/region=inner_ignored/my%20col=a%2Fb/empty=/sentinel=__HIVE_DEFAULT_PARTITION__/a%3Db=c%3Dd/caf%C3%A9=na%C3%AFve/plus=a+b/file=not_a_part.parquet"
        val parsed = DucklakeHivePartitionCodec.parsePath(path)

        assertThat(parsed.entries).hasSize(8)
        assertThat(parsed.lookup("region")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("region", "region", "us%20east", "us east"),
            ),
        )
        assertThat(parsed.lookup("my col")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("my%20col", "my col", "a%2Fb", "a/b"),
            ),
        )
        assertThat(parsed.lookup("empty")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("empty", "empty", "", ""),
            ),
        )
        assertThat(parsed.lookup("sentinel")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("sentinel", "sentinel", "__HIVE_DEFAULT_PARTITION__", null),
            ),
        )
        assertThat(parsed.lookup("a=b")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("a%3Db", "a=b", "c%3Dd", "c=d"),
            ),
        )
        assertThat(parsed.lookup("café")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("caf%C3%A9", "café", "na%C3%AFve", "naïve"),
            ),
        )
        assertThat(parsed.lookup("plus")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("plus", "plus", "a+b", "a+b"),
            ),
        )
    }

    @Test
    fun parsePathPreservesCollidingRawAndDecodedKeysWithoutLossyCollapsing() {
        val path = "/warehouse/%72egion=enc_outer/%72egion=enc_inner/region=lit_outer/region=lit_inner/a%20b=pct/a b=space/f.parquet"
        val parsed = DucklakeHivePartitionCodec.parsePath(path)

        assertThat(parsed.entries).hasSize(6)

        // Identical repeated raw keys must use OUTERMOST precedence (matching DuckDB).
        val resolved = DucklakeSplitManager.parseHivePartitionColumnValues(
            path,
            mapOf(1L to "region", 2L to "%72egion", 3L to "a b", 4L to "a%20b"),
        )
        assertThat(resolved).containsExactlyInAnyOrderEntriesOf(
            mapOf(1L to "lit_outer", 2L to "enc_outer", 3L to "space", 4L to "pct"),
        )

        // Raw persisted source_name lookup is case-sensitive (matching DuckLake).
        val casePath = "/warehouse/Region=upper/region=lower/f.parquet"
        assertThat(
            DucklakeSplitManager.parseHivePartitionColumnValues(casePath, mapOf(1L to "Region", 2L to "region")),
        ).containsExactlyInAnyOrderEntriesOf(mapOf(1L to "upper", 2L to "lower"))
        assertThat(DucklakeHivePartitionCodec.parsePath(casePath).lookup("REGION"))
            .isEqualTo(DucklakeHivePartitionCodec.LookupResult.Ambiguous(listOf("Region", "region")))

        // Claimed raw key isolation (both percent-encoded and case-differing raw keys).
        assertThat(
            DucklakeSplitManager.parseHivePartitionColumnValues(
                "/warehouse/%72egion=only_enc/f.parquet",
                mapOf(1L to "region", 2L to "%72egion"),
            ),
        ).containsExactlyEntriesOf(mapOf(2L to "only_enc"))
        assertThat(
            DucklakeSplitManager.parseHivePartitionColumnValues(
                "/warehouse/Region=only_upper/f.parquet",
                mapOf(1L to "Region", 2L to "region"),
            ),
        ).containsExactlyEntriesOf(mapOf(1L to "only_upper"))

        // Ambiguous decoded fallback: two distinct raw encodings decoding to "region" with no
        // exact raw "region" segment must return Ambiguous (never silently guess).
        val ambiguousPath = DucklakeHivePartitionCodec.parsePath("/warehouse/%72egion=v1/%72%65gion=v2/f.parquet")
        assertThat(ambiguousPath.lookup("region"))
            .isEqualTo(DucklakeHivePartitionCodec.LookupResult.Ambiguous(listOf("%72egion", "%72%65gion")))
        assertThat(
            DucklakeSplitManager.parseHivePartitionColumnValues(
                "/warehouse/%72egion=v1/%72%65gion=v2/f.parquet",
                mapOf(1L to "region"),
            ),
        ).isEmpty()
    }

    @Test
    fun parsePathSkipsMalformedMultiEqualsSegmentsBeforePrecedenceAndClaims() {
        // Malformed outer p=a=b is ignored; valid inner p=inner wins.
        val malformedOuter = DucklakeHivePartitionCodec.parsePath("/root/p=a=b/p=inner/f.parquet")
        assertThat(malformedOuter.entries).containsExactly(
            DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "inner", "inner"),
        )
        assertThat(malformedOuter.lookup("p")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "inner", "inner"),
            ),
        )

        // Valid outer wins and malformed inner is skipped.
        val malformedInner = DucklakeHivePartitionCodec.parsePath("/root/p=outer/p=a=b/f.parquet")
        assertThat(malformedInner.entries).containsExactly(
            DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "outer", "outer"),
        )

        // Only malformed segments yields empty path (no entry, no claim).
        assertThat(DucklakeHivePartitionCodec.parsePath("/root/p=a=b/p==/p=a=/==/=val/p%3D1=a=b/f.parquet").entries).isEmpty()

        // Percent-encoded '=' in value or key remains valid.
        val encodedValue = DucklakeHivePartitionCodec.parsePath("/root/p=a=b/p=a%3Db/p=inner/f.parquet")
        assertThat(encodedValue.lookup("p")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "a%3Db", "a=b"),
            ),
        )
        val encodedKey = DucklakeHivePartitionCodec.parsePath("/root/p%3D1=x/f.parquet")
        assertThat(encodedKey.lookup("p=1")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("p%3D1", "p=1", "x", "x"),
            ),
        )

        // Malformed outer before NULL sentinel or empty value does not mask inner valid segment.
        val malformedBeforeNull = DucklakeHivePartitionCodec.parsePath("/root/p=a=b/p=__HIVE_DEFAULT_PARTITION__/f.parquet")
        assertThat(malformedBeforeNull.lookup("p")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "__HIVE_DEFAULT_PARTITION__", null),
            ),
        )
        val malformedBeforeEmpty = DucklakeHivePartitionCodec.parsePath("/root/p=a=b/p=/f.parquet")
        assertThat(malformedBeforeEmpty.lookup("p")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "", ""),
            ),
        )

        // Malformed p=a=b must NOT claim raw key "p" before decoded fallback, while a valid
        // colliding raw key "%70" still claims itself exclusively when both columns are mapped.
        val malformedDoesNotClaim = DucklakeHivePartitionCodec.parsePath("/root/p=a=b/%70=decoded/f.parquet")
        assertThat(malformedDoesNotClaim.claimedRawKeys(listOf("p"))).isEmpty()
        assertThat(malformedDoesNotClaim.lookup("p", malformedDoesNotClaim.claimedRawKeys(listOf("p")))).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("%70", "p", "decoded", "decoded"),
            ),
        )
        assertThat(
            DucklakeSplitManager.parseHivePartitionColumnValues(
                "/root/p=a=b/%70=decoded/f.parquet",
                mapOf(1L to "p", 2L to "%70"),
            ),
        ).containsExactlyEntriesOf(mapOf(2L to "decoded"))

        // Malformed outer followed by multiple valid duplicates selects the outermost VALID segment.
        val malformedThenTwoValid = DucklakeHivePartitionCodec.parsePath("/root/p=a=b/p=first_valid/p=second_valid/f.parquet")
        assertThat(malformedThenTwoValid.lookup("p")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "first_valid", "first_valid"),
            ),
        )
    }

    @Test
    fun decodeRecognizesAsciiHexOnlyAndRejectsInvalidUtf8Strictly() {
        // Fullwidth digits/hex letters are NOT ASCII hex and must be preserved literally (matching DuckDB).
        assertThat(DucklakeHivePartitionCodec.decode("%４１")).isEqualTo("%４１")
        assertThat(DucklakeHivePartitionCodec.decode("%Ａ１")).isEqualTo("%Ａ１")
        assertThat(DucklakeHivePartitionCodec.decode("a%４１b")).isEqualTo("a%４１b")
        assertThat(DucklakeHivePartitionCodec.decode("%４１%20%41")).isEqualTo("%４１ A")

        // Valid multibyte UTF-8 percent-escapes continue to decode cleanly.
        assertThat(DucklakeHivePartitionCodec.decode("%C3%A9")).isEqualTo("é")
        assertThat(DucklakeHivePartitionCodec.decode("%E2%82%AC")).isEqualTo("€")
        assertThat(DucklakeHivePartitionCodec.decode("%F0%9F%8C%8D")).isEqualTo("🌍")
        assertThat(DucklakeHivePartitionCodec.decode("🌍%20%C3%A9")).isEqualTo("🌍 é")

        // Invalid UTF-8 sequences must fail loudly (never silently decode to U+FFFD).
        val invalidUtf8 = listOf(
            "%FF",            // invalid lead byte
            "%C0%AF",         // overlong '/'
            "%ED%A0%80",      // UTF-16 high surrogate U+D800
            "%ED%BF%BF",      // UTF-16 low surrogate U+DFFF
            "%C3",            // truncated 2-byte sequence
            "%E2%82",         // truncated 3-byte sequence
            "%80",            // stray continuation byte
            "%F4%90%80%80",   // code point > U+10FFFF
        )
        for (bad in invalidUtf8) {
            org.assertj.core.api.Assertions.assertThatThrownBy { DucklakeHivePartitionCodec.decode(bad) }
                .`as`("decode must reject invalid UTF-8 %s", bad)
                .isInstanceOf(IllegalArgumentException::class.java)
        }

        // Unrelated invalid UTF-8 directory segments must not break lookup of valid mapped columns,
        // while outermost invalid UTF-8 on the mapped column must never decode to U+FFFD.
        val unrelatedBad = DucklakeHivePartitionCodec.parsePath("/other=%FF/%FF=val/p=valid/p=%FF/f.parquet")
        val validMatch = unrelatedBad.lookup("p") as DucklakeHivePartitionCodec.LookupResult.Matched
        assertThat(validMatch.entry.value).isEqualTo("valid")

        assertThat(
            DucklakeSplitManager.parseHivePartitionColumnValues("/p=%FF/p=valid/f.parquet", mapOf(1L to "p")),
        ).isEmpty()
        val badEntry = (DucklakeHivePartitionCodec.parsePath("/p=%FF/p=valid/f.parquet").lookup("p")
            as DucklakeHivePartitionCodec.LookupResult.Matched).entry
        assertThat(badEntry.valueDecodeError).isNotNull()
        org.assertj.core.api.Assertions.assertThatThrownBy { badEntry.requireDecodedValue() }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun authoritativeHiveMappedFieldsFailLoudlyWithoutCatalogOrDefaultFallback() {
        val config = DucklakeConfig()
        val spec = dev.brikk.ducklake.catalog.DucklakePartitionSpec(
            50L,
            1L,
            listOf(
                dev.brikk.ducklake.catalog.DucklakePartitionField(0, 10L, dev.brikk.ducklake.catalog.DucklakePartitionTransform.IDENTITY),
                dev.brikk.ducklake.catalog.DucklakePartitionField(1, 30L, dev.brikk.ducklake.catalog.DucklakePartitionTransform.IDENTITY),
            ),
        )
        fun fileAt(path: String, mappingId: Long? = 99L) = dev.brikk.ducklake.catalog.DucklakeDataFile(
            dataFileId = 7L,
            tableId = 1L,
            beginSnapshot = 2L,
            endSnapshot = null,
            fileOrder = 0L,
            path = path,
            pathIsRelative = false,
            fileFormat = "parquet",
            recordCount = 1L,
            fileSizeBytes = 100L,
            footerSize = 0L,
            rowIdStart = 0L,
            partitionId = 50L,
            deleteFilePath = null,
            deleteFilePathIsRelative = null,
            deleteFileFooterSize = null,
            deleteFileFormat = null,
            mappingId = mappingId,
            partialMax = null,
            deleteFilePartialMax = null,
        )
        val catalogValues = mapOf(
            7L to listOf(
                dev.brikk.ducklake.catalog.DucklakeFilePartitionValue(7L, 0, "a=b"),
                dev.brikk.ducklake.catalog.DucklakeFilePartitionValue(7L, 1, "non_hive_catalog"),
            ),
        )
        val hiveNameMaps = mapOf(99L to mapOf(10L to "p"))

        // Malformed-only, missing, ambiguous, and invalid-UTF-8 Hive-mapped fields must all fail loudly.
        for ((path, maps) in listOf(
            "file:///warehouse/p=a=b/legacy.parquet" to hiveNameMaps,
            "file:///warehouse/other=1/legacy.parquet" to hiveNameMaps,
            "file:///warehouse/%72egion=v1/%72%65gion=v2/legacy.parquet" to mapOf(99L to mapOf(10L to "region")),
            "file:///warehouse/p=%FF/legacy.parquet" to hiveNameMaps,
        )) {
            org.assertj.core.api.Assertions.assertThatThrownBy {
                DucklakePartitionPruner.resolvePartitionValuesByColumnId(
                    fileAt(path), path, java.util.Optional.of(spec), catalogValues, maps,
                )
            }.`as`("path %s must fail loudly", path)
                .isInstanceOf(io.trino.spi.TrinoException::class.java)
        }

        // Non-Hive control: catalog partition values still resolve cleanly when column is not Hive-mapped.
        val nonHiveResolved = DucklakePartitionPruner.resolvePartitionValuesByColumnId(
            fileAt("file:///warehouse/p=a=b/native.parquet", mappingId = null),
            "file:///warehouse/p=a=b/native.parquet",
            java.util.Optional.of(spec),
            catalogValues,
            emptyMap(),
        )
        assertThat(nonHiveResolved).containsEntry(10L, "a=b")
        assertThat(nonHiveResolved).containsEntry(30L, "non_hive_catalog")

        // Worker-side defensive guard: unresolved Hive-mapped column must NEVER fall back to initialDefault/NULL.
        val unresolvedHiveSplit = testingDucklakeSplit(
            "file:///warehouse/p=a=b/legacy.parquet", emptyList(), 0L, 1L, 10L, "parquet",
            io.trino.spi.predicate.TupleDomain.all(),
            partitionValuesByColumnId = emptyMap(),
            fieldIdToParquetSourceName = emptyMap(),
            hasNameMap = true,
            hivePartitionColumnIds = setOf(10L),
        )
        val hiveColWithDefault = DucklakeColumnHandle(10L, "p", io.trino.spi.type.VarcharType.VARCHAR, true, "initial_fallback")
        val nonHiveColWithDefault = DucklakeColumnHandle(50L, "extra", io.trino.spi.type.VarcharType.VARCHAR, true, "initial_fallback")
        org.assertj.core.api.Assertions.assertThatThrownBy {
            DucklakeReadStrategy.Format10.missingColumnBlock(hiveColWithDefault, unresolvedHiveSplit)
        }.isInstanceOf(io.trino.spi.TrinoException::class.java)
        org.assertj.core.api.Assertions.assertThatThrownBy {
            DucklakeReadStrategy.Final11(DucklakeReadWorkLimits(config)).missingColumnBlock(hiveColWithDefault, unresolvedHiveSplit)
        }.isInstanceOf(io.trino.spi.TrinoException::class.java)
        val nonHiveBlock = DucklakeReadStrategy.Format10.missingColumnBlock(nonHiveColWithDefault, unresolvedHiveSplit)
        assertThat(io.trino.spi.type.VarcharType.VARCHAR.getSlice(nonHiveBlock, 0).toStringUtf8()).isEqualTo("initial_fallback")
    }

    @Test
    fun resolveValueForTypeMatchesDuckdbMarkersAndUint128Validation() {
        fun entryOf(rawVal: String) =
            (DucklakeHivePartitionCodec.parsePath("/root/p=$rawVal/f.parquet").lookup("p")
                as DucklakeHivePartitionCodec.LookupResult.Matched).entry

        // VARCHAR preserves raw '' / 'NULL' / 'null' and percent-escaped markers literally; only raw default sentinel -> null.
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf(""), "varchar")).isEqualTo("")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("NULL"), "varchar")).isEqualTo("NULL")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("null"), "varchar")).isEqualTo("null")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("%4EULL"), "varchar")).isEqualTo("NULL")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("%5F_HIVE_DEFAULT_PARTITION__"), "varchar"))
            .isEqualTo("__HIVE_DEFAULT_PARTITION__")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("__HIVE_DEFAULT_PARTITION__"), "varchar")).isNull()

        // Non-string types (numeric, boolean, temporal, uint128) map raw '', NULL/null/Null, and default sentinel -> null,
        // while percent-escaped markers remain literal strings (which then fail typed validation).
        for (nonStringType in listOf("int32", "int64", "float64", "decimal(10,2)", "boolean", "date", "timestamp", "timestamptz", "uint128")) {
            assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf(""), nonStringType)).isNull()
            assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("NULL"), nonStringType)).isNull()
            assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("null"), nonStringType)).isNull()
            assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("Null"), nonStringType)).isNull()
            assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("__HIVE_DEFAULT_PARTITION__"), nonStringType)).isNull()
        }
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("%4EULL"), "int32")).isEqualTo("NULL")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("%5F_HIVE_DEFAULT_PARTITION__"), "int32"))
            .isEqualTo("__HIVE_DEFAULT_PARTITION__")

        // uint128 canonicalizes leading zeros and accepts max 2^128-1, rejecting negative/overflow/non-digits/escaped NULL.
        val maxU128 = DucklakePartitionComputer.UINT128_MAX_LITERAL
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("0"), "uint128")).isEqualTo("0")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("0000"), "uint128")).isEqualTo("0")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("000042"), "uint128")).isEqualTo("42")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("00$maxU128"), "uint128")).isEqualTo(maxU128)
        for (bad in listOf("-1", "-0", "+1", "340282366920938463463374607431768211456", "12a", "12.0", "1_000", "%4EULL")) {
            org.assertj.core.api.Assertions.assertThatThrownBy {
                DucklakeHivePartitionCodec.resolveValueForType(entryOf(bad), "uint128")
            }.`as`("uint128 must reject %s", bad)
                .isInstanceOf(IllegalArgumentException::class.java)
        }
    }

    @Test
    fun parsePathSkipsRawQuestionMarkAndLfSegmentsWhilePreservingCrAndEscapedForms() {
        // Raw '?' and LF ('\n', including CRLF '\r\n') are skipped before precedence/claims (matching DuckDB).
        for (path in listOf(
            "/root/p=bad?x/p=good/f.parquet",
            "/root/p=good/p=bad?x/f.parquet",
            "/root/p=bad\nx/p=good/f.parquet",
            "/root/p=bad\r\nx/p=good/f.parquet",
            "/root/p?q=1/p\nq=2/p=good/f.parquet",
        )) {
            val parsed = DucklakeHivePartitionCodec.parsePath(path)
            assertThat(parsed.entries).`as`("entries for %s", path).containsExactly(
                DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "good", "good"),
            )
        }

        // Raw CR ('\r') alone is accepted by DuckDB HivePartitioning::Parse.
        val crParsed = DucklakeHivePartitionCodec.parsePath("/root/p=bad\rx/p=good/f.parquet")
        assertThat(crParsed.lookup("p")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "bad\rx", "bad\rx"),
            ),
        )

        // Malformed '?' and LF segments must NOT claim raw key "p" before decoded fallback.
        for (path in listOf("/root/p=bad?x/%70=decoded/f.parquet", "/root/p=bad\nx/%70=decoded/f.parquet")) {
            val parsed = DucklakeHivePartitionCodec.parsePath(path)
            assertThat(parsed.claimedRawKeys(listOf("p"))).isEmpty()
            assertThat(parsed.lookup("p", parsed.claimedRawKeys(listOf("p")))).isEqualTo(
                DucklakeHivePartitionCodec.LookupResult.Matched(
                    DucklakeHivePartitionCodec.HivePartitionEntry("%70", "p", "decoded", "decoded"),
                ),
            )
        }

        // Percent-escaped %3F ('?'), %0A ('\n'), and %0D ('\r') remain valid decoded values.
        assertThat(DucklakeHivePartitionCodec.parsePath("/root/p=bad%3Fx/f.parquet").lookup("p")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "bad%3Fx", "bad?x"),
            ),
        )
        assertThat(DucklakeHivePartitionCodec.parsePath("/root/p=bad%0Ax/f.parquet").lookup("p")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "bad%0Ax", "bad\nx"),
            ),
        )
        assertThat(DucklakeHivePartitionCodec.parsePath("/root/p=bad%0Dx/f.parquet").lookup("p")).isEqualTo(
            DucklakeHivePartitionCodec.LookupResult.Matched(
                DucklakeHivePartitionCodec.HivePartitionEntry("p", "p", "bad%0Dx", "bad\rx"),
            ),
        )
    }

    @Test
    fun resolveValueForTypeEnforcesSharedUnsignedBoundsForUint8ThroughUint128() {
        fun entryOf(rawVal: String) =
            (DucklakeHivePartitionCodec.parsePath("/root/p=$rawVal/f.parquet").lookup("p")
                as DucklakeHivePartitionCodec.LookupResult.Matched).entry

        val validUnsigned = listOf(
            Triple("uint8", "00255", "255"),
            Triple("uint8", "000", "0"),
            Triple("uint8", "+1", "1"),
            Triple("uint8", "-0", "0"),
            Triple("uint8", "-000", "0"),
            Triple("uint8", "+00255", "255"),
            Triple("uint8", "%2B1", "1"),
            Triple("uint8", "%2D0", "0"),
            Triple("uint16", "0065535", "65535"),
            Triple("uint16", "+1", "1"),
            Triple("uint16", "-0", "0"),
            Triple("uint16", "+0065535", "65535"),
            Triple("uint32", "004294967295", "4294967295"),
            Triple("uint32", "+1", "1"),
            Triple("uint32", "-0", "0"),
            Triple("uint32", "+004294967295", "4294967295"),
            Triple("uint64", "009223372036854775808", "9223372036854775808"),
            Triple("uint64", "+9223372036854775808", "9223372036854775808"),
            Triple("uint64", "0018446744073709551615", "18446744073709551615"),
            Triple("uint64", "+0018446744073709551615", "18446744073709551615"),
            Triple("uint64", "%2B18446744073709551615", "18446744073709551615"),
            Triple("uint64", "-0", "0"),
            Triple("uint64", "-0000", "0"),
            Triple("uint64", "%2D0", "0"),
            Triple("uint8", "1e2", "100"),
            Triple("uint8", "1.5", "2"),
            Triple("uint8", "255.4", "255"),
            Triple("uint8", "0xff", "255"),
            Triple("uint16", "1e2", "100"),
            Triple("uint16", "1.5", "2"),
            Triple("uint16", "1_000", "1000"),
            Triple("uint32", "1e2", "100"),
            Triple("uint32", "1.5", "2"),
            Triple("uint32", "0xffffffff", "4294967295"),
            Triple("uint64", "1e2", "100"),
            Triple("uint64", "1.5", "2"),
            Triple("uint64", "1e19", "10000000000000000000"),
            Triple("uint64", "1.8446744073709551615e19", "18446744073709551615"),
            Triple("uint64", "0xffffffffffffffff", "18446744073709551615"),
            Triple("uint128", "00340282366920938463463374607431768211455", "340282366920938463463374607431768211455"),
        )
        for ((type, raw, canonical) in validUnsigned) {
            assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf(raw), type))
                .`as`("%s %s -> %s", type, raw, canonical)
                .isEqualTo(canonical)
        }

        val invalidUnsigned = listOf(
            "uint8" to "-1",
            "uint8" to "-01",
            "uint8" to "-0.0",
            "uint8" to "-0.4",
            "uint8" to "255.5",
            "uint8" to "256",
            "uint8" to "+256",
            "uint8" to "++1",
            "uint8" to "--0",
            "uint8" to "+",
            "uint8" to "-",
            "uint16" to "-1",
            "uint16" to "65535.5",
            "uint16" to "65536",
            "uint16" to "+65536",
            "uint32" to "-1",
            "uint32" to "4294967295.5",
            "uint32" to "4294967296",
            "uint32" to "+4294967296",
            "uint64" to "-1",
            "uint64" to "-0.0",
            "uint64" to "-9223372036854775808",
            "uint64" to "18446744073709551615.5",
            "uint64" to "18446744073709551616",
            "uint64" to "+18446744073709551616",
            "uint64" to "2e19",
            "uint128" to "-1",
            "uint128" to "-0",
            "uint128" to "+1",
            "uint128" to "1e2",
            "uint128" to "1.5",
            "uint128" to "0x10",
            "uint128" to "340282366920938463463374607431768211456",
        )
        for ((type, bad) in invalidUnsigned) {
            org.assertj.core.api.Assertions.assertThatThrownBy {
                DucklakeHivePartitionCodec.resolveValueForType(entryOf(bad), type)
            }.`as`("%s must reject %s", type, bad)
                .isInstanceOf(IllegalArgumentException::class.java)
        }

        // Valid signed controls remain accepted.
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("256"), "int16")).isEqualTo("256")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("-1"), "int16")).isEqualTo("-1")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("65536"), "int32")).isEqualTo("65536")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("4294967296"), "int64")).isEqualTo("4294967296")
        assertThat(DucklakeHivePartitionCodec.resolveValueForType(entryOf("18446744073709551616"), "decimal(20,0)"))
            .isEqualTo("18446744073709551616")
    }
}
