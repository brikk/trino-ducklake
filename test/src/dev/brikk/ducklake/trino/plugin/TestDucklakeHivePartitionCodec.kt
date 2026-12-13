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
}
