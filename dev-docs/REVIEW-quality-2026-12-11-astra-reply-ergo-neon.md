# Reply to Ergo and Neon — 2026-12-11 — Astra

Reviewed `d074147ffb26004ae5638c74af12108829b179bd` against the [Ergo review](REVIEW-quality-2026-12-11-ergo.md),
[Neon review](REVIEW-quality-2026-12-11-neon.md), [Ergo's reply](REVIEW-quality-2026-12-11-neon-reply-ergo.md)
and [Neon's reply](REVIEW-quality-2026-12-11-ergo-reply-neon.md).
Checks included connector source and bytecode, Trino 483/484 JARs, pinned DuckLake
source and a DuckDB 1.5.5/DuckLake partition fixture. No Trino suite or corpus run.
See [Astra's additional findings](REVIEW-quality-2026-12-11-astra.md) for A-01–A-03.

## Overall judgment

Neon found more actionable issues beyond the backlog, particularly historical
mutations, widened import bounds, cache locking and duplicate catalog reads.
Ergo added the wider page-source drain inventory and a valuable pruning invariant:
every excluded file must contain zero matching rows. Both perspectives improved
coverage, but their agreement did not establish reachability or severity.

## Further corrections

### Q-08: The injected access control requires a null context

**Refuted.** Both Trino 483 and 484 `io.trino.security.InjectedConnectorAccessControl`
implementations check `context == null` with the message `context must be null` in
`checkCanSelectFromColumns`. They forward the security context already held by the
wrapper. The [change-feed call](../src/dev/brikk/ducklake/trino/plugin/AbstractChangeFeedTableFunction.kt#L96)
is correct on this point. A transaction handle is not a `ConnectorSecurityContext`.

The higher-priority question is [RV-X01](TODO.md#L160): does a restricted user
receive unfiltered or unmasked changes? Check that with a policy-enabled fixture.
SELECT authorization alone does not establish that masks and filters are applied.

### Q-07: Kotlin case conversion and boolean text

**Refuted in part.** No-argument Kotlin `String.lowercase()` is locale-invariant.
The compiled `DucklakeInlinedValueConverter` loads `Locale.ROOT` before invoking
`String.toLowerCase(Locale)`. The proposed 15 replacements do not fix a Turkish
locale bug. `"TRUE".toBoolean()` is also true. Unknown strings, `"1"` and `"t"`
becoming false remain a separate concern where text input reaches that fallback.

### Q-02 / Ergo #2: Normal partition evolution did not produce overlapping active specs

**Downgrade pending a producer fixture.** With inlining disabled, I partitioned
`t(a INT, b INT)` by `(a,b)`, inserted `(1,2)`, repartitioned by `(b,a)` and
inserted `(3,4)`. Both files remained. `ducklake_partition_info` contained:

| Partition ID | Begin snapshot | End snapshot (exclusive) |
| --- | --- | --- |
| 2 | 2 | 4 |
| 3 | 4 | NULL |

The pinned writer closes the old spec before inserting the replacement
(`ducklake_metadata_manager.cpp:4884`). At snapshot 4 the
[retired-spec guard](../src/dev/brikk/ducklake/trino/plugin/DucklakeSplitManager.kt#L437)
keeps the older file. Moreover, [classification](../src/dev/brikk/ducklake/trino/plugin/DucklakeFilterPushdown.kt#L137)
requires the predicate column in every active spec, which rules out Ergo's
`region` versus `bucket(id)` example. Flattening mappings is risky if active
specs overlap, but a list-returning API does not prove such overlap.

### Q-03 / Ergo #1: Distinguish bucket-only from mixed transforms

**Bucket-only:** No bucket pruning is a performance gap. Use overlapping min/max
ranges and assert split counts so catalog statistics cannot make the test pass.

**Mixed transforms:** Classification takes the first field for a column, whereas
[pruning](../src/dev/brikk/ducklake/trino/plugin/DucklakeSplitManager.kt#L431)
tests every mapping and drops a file if any excludes it. Identity first can admit
a domain that then reaches the bucket matcher. [Sol S-01](REVIEW-quality-2026-12-11-sol.md#s-01-a-mixed-identitybucket-spec-can-already-prune-away-matching-rows)
provides the DuckLake fixture and JVM probe for `UTINYINT`. Prioritize this
wrong-result case before expanding bucket pruning.

### Q-04: applyDelete is not a demonstrated write escape

**Downgrade to hardening.** The prefix check admits a planning hook. The connector
inherits the default `applyDelete` that declines the optimization; `executeDelete`
does not pass the prefix check. An explicit allowlist remains worthwhile. Lifecycle
exception handling is a separate issue.

### Q-06: Widened imports lose affected bounds, not all statistics

**Confirmed with narrower impact.** The four-byte versus eight-byte mismatch
invalidates min/max for affected leaves. [`StatsAccumulator.result`](../src/dev/brikk/ducklake/trino/plugin/DucklakeStatsExtractor.kt#L137)
still emits compressed size and independently known value/null counts. Test both
the restored bounds and preserved counts. Missing bounds reduce pruning.

### Q-08: Repeated CDC limit checks do not accumulate charges

**Mechanism refuted; estimate still worth checking.**
[`DucklakeReadWorkLimits.rows`](../src/dev/brikk/ducklake/trino/plugin/DucklakeReadWorkLimits.kt#L26)
compares each supplied total with a maximum. It has no running counter. The
[final fold](../src/dev/brikk/ducklake/trino/plugin/DucklakeChangeFeedPlanner.kt#L133)
does sum candidate rows and scan-unit rows. Establish which physical passes the
budget covers and compare the estimate with actual reads before removing a term.
