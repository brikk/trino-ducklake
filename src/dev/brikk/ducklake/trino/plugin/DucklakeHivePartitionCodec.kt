package dev.brikk.ducklake.trino.plugin

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CodingErrorAction
import java.util.Locale

/**
 * Hive/DuckDB-compatible percent-encoding for `key=value/` partition path segments.
 *
 * This is the single source of truth for BOTH directions so the connector's write path
 * (`DucklakePageSink.buildRelativePath`), registration path (`DucklakeAddFilesProcedure`),
 * and read path (`DucklakeSplitManager.parseHivePartitionColumnValues`) can never drift apart,
 * and so a Trino-written or imported partitioned table round-trips through Trino AND matches
 * what DuckDB/DuckLake would have written.
 *
 * The rules mirror DuckDB's `StringUtil::URLEncode(encode_slash = true)` /
 * `URLDecode(plus_to_space = false)`, which DuckLake's `HivePartitioning::Escape` /
 * `Unescape` use to build/parse `BuildHivePartitionPath` segments (see
 * `ducklake/src/storage/ducklake_partition_data.cpp` and upstream DuckDB's
 * `src/common/string_util.cpp`):
 *
 *  * Unreserved bytes pass through verbatim: `A-Z a-z 0-9 _ - ~ .`
 *  * Every other byte — including `/` (encode_slash) and any non-ASCII UTF-8 byte — becomes
 *    `%XX` with UPPERCASE hex, encoded per-byte over the UTF-8 encoding of the value.
 *  * Decoding reverses `%XX` (case-insensitive hex) back to raw bytes; a literal `+` is left
 *    as-is (hive does NOT use `+` for space); a malformed/short `%` escape passes through
 *    verbatim.
 *
 * Note one inherent hive-format ambiguity we deliberately keep (to match DuckDB): a genuine
 * value whose text equals [HIVE_DEFAULT_PARTITION] encodes to itself (all unreserved chars)
 * and is therefore indistinguishable from a NULL partition on disk — it reads back as NULL.
 */
internal object DucklakeHivePartitionCodec {

    /**
     * One parsed Hive `key=value` directory segment in path order (outermost to innermost).
     * [rawKey] preserves the exact on-disk segment key (needed by DuckDB's
     * `ducklake_name_mapping.source_name`, which does not URL-decode keys when matching Hive
     * paths), [key] is the strictly URL-decoded logical column name (`null` when [rawKey] contains
     * invalid UTF-8 percent-escapes), [rawValue] is the raw on-disk segment value (for legacy
     * pre-RV-16 catalog row matching), and [value] is the strictly URL-decoded value (`null` for
     * [HIVE_DEFAULT_PARTITION], `""` for `key=`). When [rawValue] decodes to invalid UTF-8,
     * [valueDecodeError] holds the failure message so callers matching this entry fail loudly via
     * [requireDecodedValue] without breaking unrelated valid segments in the same path.
     */
    data class HivePartitionEntry(
            val rawKey: String,
            val key: String?,
            val rawValue: String,
            val value: String?,
            val valueDecodeError: String? = null,
    ) {
        /** Returns the strictly decoded [value], throwing [IllegalArgumentException] on invalid UTF-8. */
        fun requireDecodedValue(): String? {
            if (valueDecodeError != null) {
                throw IllegalArgumentException(valueDecodeError)
            }
            return value
        }
    }

    /** Result of resolving a Hive key against [ParsedHivePath]. */
    sealed interface LookupResult {
        data class Matched(val entry: HivePartitionEntry) : LookupResult
        data object NotFound : LookupResult
        data class Ambiguous(val rawKeys: List<String>) : LookupResult
    }

    /**
     * Lossless, ordered Hive directory segments extracted from a file path (outermost to
     * innermost). Preserves every raw segment so distinct raw keys that URL-decode to the same
     * logical name (e.g. `region` vs `%72egion`, or `a b` vs `a%20b`) never overwrite each other.
     */
    class ParsedHivePath(val entries: List<HivePartitionEntry>) {
        fun isEmpty(): Boolean = entries.isEmpty()

        /**
         * Exact (case-sensitive) raw on-disk keys that have a segment match among [names].
         * Passing this set to [lookup] prevents decoded fallback for another column from stealing
         * a directory segment already claimed by an exact raw key.
         */
        fun claimedRawKeys(names: Collection<String>): Set<String> {
            if (entries.isEmpty() || names.isEmpty()) {
                return emptySet()
            }
            val rawKeysInPath = entries.mapTo(hashSetOf()) { it.rawKey }
            return names.filterTo(hashSetOf()) { it in rawKeysInPath }
        }

        /**
         * Resolve [name] against this path:
         * 1. Exact case-sensitive raw on-disk key match (matching DuckLake persisted `source_name`),
         *    taking the OUTERMOST duplicate (matching DuckDB's `HivePartitioning::Parse`).
         * 2. Decoded logical-key fallback ONLY when no exact raw key matches, excluding segments in
         *    [claimedRawKeys], and succeeding only when unambiguous (all matching segments share
         *    one exact raw key; outermost duplicate wins).
         */
        fun lookup(name: String, claimedRawKeys: Set<String> = emptySet()): LookupResult {
            if (entries.isEmpty()) {
                return LookupResult.NotFound
            }
            entries.firstOrNull { it.rawKey == name }?.let {
                return LookupResult.Matched(it)
            }
            val targetLower = name.lowercase(Locale.ROOT)
            val decodedMatches = entries.filter { entry ->
                entry.key?.lowercase(Locale.ROOT) == targetLower &&
                        entry.rawKey !in claimedRawKeys
            }
            if (decodedMatches.isEmpty()) {
                return LookupResult.NotFound
            }
            val distinctRawKeys = decodedMatches.map { it.rawKey }.distinct()
            if (distinctRawKeys.size > 1) {
                return LookupResult.Ambiguous(distinctRawKeys)
            }
            return LookupResult.Matched(decodedMatches.first())
        }

        /** Convenience wrapper for mapped fields where [allMappedNames] are all mapped keys on the file. */
        fun lookupMapped(sourceName: String, allMappedNames: Collection<String>): LookupResult =
            lookup(sourceName, claimedRawKeys(allMappedNames))

        companion object {
            val EMPTY: ParsedHivePath = ParsedHivePath(emptyList())
        }
    }

    /** DuckDB's sentinel directory value for a NULL hive partition (`col=__HIVE_DEFAULT_PARTITION__/`). */
    const val HIVE_DEFAULT_PARTITION: String = "__HIVE_DEFAULT_PARTITION__"

    /**
     * True when [catalogColumnType] is a string-family DuckLake catalog type (`varchar`).
     * Non-string types — including `uint128` (mapped to Trino `VARCHAR` but stored as `UHUGEINT`),
     * numeric, boolean, and temporal types — treat raw `p=` and raw case-insensitive `p=NULL` as
     * SQL NULL, matching DuckDB 2.0.1's `HivePartitioning::GetValue`.
     */
    fun isCatalogStringType(catalogColumnType: String?): Boolean {
        if (catalogColumnType == null) {
            return true
        }
        val normalized = catalogColumnType.trim().lowercase(Locale.ROOT)
        return normalized == "varchar" || normalized.startsWith("varchar(")
    }

    /** True when [catalogColumnType] is DuckLake's 128-bit signed integer type (`int128`). */
    fun isCatalogInt128Type(catalogColumnType: String?): Boolean =
        catalogColumnType?.trim()?.lowercase(Locale.ROOT) == "int128"

    /** True when [catalogColumnType] is DuckLake's 128-bit unsigned integer type (`uint128`). */
    fun isCatalogUint128Type(catalogColumnType: String?): Boolean =
        catalogColumnType?.trim()?.lowercase(Locale.ROOT) == "uint128"

    /**
     * Resolve a parsed Hive [entry] against [catalogColumnType], matching DuckDB 2.0.1's
     * `HivePartitioning::GetValue`:
     *  - Raw unescaped `__HIVE_DEFAULT_PARTITION__` (exact case) -> SQL NULL for all types.
     *  - For non-string catalog types: raw empty (`p=`) and raw case-insensitive `NULL`
     *    (`p=NULL`, `p=null`) -> SQL NULL; percent-escaped forms (`p=%4EULL`,
     *    `p=%5F_HIVE_DEFAULT_PARTITION__`) are NOT markers and decode literally.
     *  - For string catalog types (`varchar`): raw `p=` -> `""`, raw `p=NULL` -> `"NULL"`,
     *    `p=%5F_HIVE_DEFAULT_PARTITION__` -> `"__HIVE_DEFAULT_PARTITION__"`.
     *  - For unsigned integer types (`uint8`/`uint16`/`uint32`/`uint64`/`uint128`): validates
     *    strict ASCII digits in `0..max` via [DucklakePartitionComputer.tryCanonicalizeUnsignedDecimal]
     *    and returns canonical leading-zero-stripped decimal text.
     *  - Throws [IllegalArgumentException] on invalid UTF-8 or invalid/out-of-range unsigned literals.
     */
    fun resolveValueForType(entry: HivePartitionEntry, catalogColumnType: String?): String? {
        if (entry.rawValue == HIVE_DEFAULT_PARTITION) {
            return null
        }
        if (!isCatalogStringType(catalogColumnType) &&
                (entry.rawValue.isEmpty() || DucklakePartitionValueParser.equalsAsciiIgnoreCase(entry.rawValue, "null"))) {
            return null
        }
        val decoded = entry.requireDecodedValue() ?: return null
        val unsignedMax = DucklakePartitionComputer.unsignedMaxLiteral(catalogColumnType)
        if (unsignedMax != null) {
            return DucklakePartitionComputer.tryCanonicalizeUnsigned(catalogColumnType, decoded)
                ?: throw IllegalArgumentException(
                    "Invalid $catalogColumnType Hive partition value '$decoded' " +
                        "(allowed: 0..$unsignedMax)",
                )
        }
        return decoded
    }

    private val HEX = "0123456789ABCDEF".toCharArray()

    /** Percent-encode a single path segment (a partition key or value) per the rule above. */
    fun encode(segment: String): String {
        val bytes = segment.toByteArray(Charsets.UTF_8)
        val sb = StringBuilder(bytes.size)
        for (raw in bytes) {
            val b = raw.toInt() and 0xFF
            if (b in 'A'.code..'Z'.code ||
                    b in 'a'.code..'z'.code ||
                    b in '0'.code..'9'.code ||
                    b == '_'.code || b == '-'.code || b == '~'.code || b == '.'.code) {
                sb.append(b.toChar())
            }
            else {
                sb.append('%').append(HEX[b ushr 4]).append(HEX[b and 0x0F])
            }
        }
        return sb.toString()
    }

    /**
     * Reverse [encode]: `%XX` byte escapes using ASCII hex digits (`0-9`, `A-F`, `a-f` only —
     * never fullwidth Unicode digits like `%４１`) are decoded strictly as UTF-8
     * (`CodingErrorAction.REPORT`), matching DuckDB's `StringUtil::URLDecode(plus_to_space=false)`.
     * Unlike `java.net.URLDecoder`, a literal `+` is left as-is, and short/non-ASCII-hex escapes
     * (`%2`, `%zz`, `%４１`) pass through verbatim. Decoded bytes that are not valid UTF-8 (e.g.
     * `%FF`, overlong `%C0%AF`, UTF-16 surrogates `%ED%A0%80`) throw [IllegalArgumentException].
     */
    fun decode(value: String): String {
        if (value.indexOf('%') < 0) {
            return value
        }
        val bytes = ByteArrayOutputStream(value.length)
        var literalStart = 0
        var i = 0
        while (i < value.length) {
            if (value[i] == '%' && i + 2 < value.length) {
                val hi: Int = asciiHexDigit(value[i + 1])
                val lo: Int = asciiHexDigit(value[i + 2])
                if (hi >= 0 && lo >= 0) {
                    if (literalStart < i) {
                        // Encode complete literal spans as UTF-8 so UTF-16 surrogate pairs
                        // (e.g. supplementary emoji mixed with %20) are never split apart.
                        bytes.write(value.substring(literalStart, i).toByteArray(Charsets.UTF_8))
                    }
                    bytes.write((hi shl 4) + lo)
                    i += 3
                    literalStart = i
                    continue
                }
            }
            i++
        }
        if (literalStart == 0) {
            return value
        }
        if (literalStart < value.length) {
            bytes.write(value.substring(literalStart).toByteArray(Charsets.UTF_8))
        }
        val decoder = Charsets.UTF_8.newDecoder()
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT)
        return try {
            decoder.decode(ByteBuffer.wrap(bytes.toByteArray())).toString()
        }
        catch (e: CharacterCodingException) {
            throw IllegalArgumentException(
                "Invalid UTF-8 percent-encoding in Hive partition segment '$value'",
                e,
            )
        }
    }

    private fun asciiHexDigit(c: Char): Int = when (c) {
        in '0'..'9' -> c.code - '0'.code
        in 'A'..'F' -> c.code - 'A'.code + 10
        in 'a'..'f' -> c.code - 'a'.code + 10
        else -> -1
    }

    private fun decodeKeyOrNull(rawKey: String): String? =
        try {
            decode(rawKey)
        }
        catch (_: IllegalArgumentException) {
            null
        }

    /**
     * Parse Hive-style `key=value/` directory segments from [path] in path order (outermost to
     * innermost), stripping the basename so a stray `=` in the filename is ignored. Malformed
     * segments containing raw `?`, raw LF (`\n`, including CRLF `\r\n`), multiple unescaped `=`
     * characters (e.g. `p=a=b`, `p==`), or empty keys (`=val`) are skipped before precedence and
     * raw-key claiming (matching DuckDB's `HivePartitioning::Parse`), while raw CR (`\r`) alone
     * and percent-encoded `%3F` / `%0A` / `%0D` / `%3D` remain valid. Preserves all valid raw
     * segments without collapsing distinct raw keys that decode to the same logical name.
     * [HIVE_DEFAULT_PARTITION] decodes to SQL `null`, empty `key=` segments are preserved as `""`,
     * and invalid UTF-8 value escapes are recorded on the entry so only matched entries fail loudly.
     */
    fun parsePath(path: String): ParsedHivePath {
        val normalized = path.replace('\\', '/')
        val lastSlash = normalized.lastIndexOf('/')
        val dirs = if (lastSlash < 0) "" else normalized.substring(0, lastSlash)
        val out: MutableList<HivePartitionEntry> = mutableListOf()
        for (segment in dirs.split('/')) {
            if ('?' in segment || '\n' in segment) {
                continue
            }
            val eq = segment.indexOf('=')
            if (eq > 0 && segment.indexOf('=', eq + 1) < 0) {
                val rawKey = segment.substring(0, eq)
                val key = decodeKeyOrNull(rawKey)
                val rawValue = segment.substring(eq + 1)
                if (rawValue == HIVE_DEFAULT_PARTITION) {
                    out.add(HivePartitionEntry(rawKey, key, rawValue, null))
                }
                else {
                    try {
                        out.add(HivePartitionEntry(rawKey, key, rawValue, decode(rawValue)))
                    }
                    catch (e: IllegalArgumentException) {
                        out.add(HivePartitionEntry(rawKey, key, rawValue, null, e.message ?: "Invalid UTF-8"))
                    }
                }
            }
        }
        return if (out.isEmpty()) ParsedHivePath.EMPTY else ParsedHivePath(out)
    }
}
