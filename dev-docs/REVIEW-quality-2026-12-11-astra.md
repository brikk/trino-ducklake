# Code quality review follow-up — 2026-12-11 — Astra

- **Reviewed revision:** `d074147ffb26004ae5638c74af12108829b179bd`
- **Scope:** Three additional findings from reviewing the connector and `ducklake-catalog`
  0.18.0 alongside the Ergo and Neon reviews. See also [Astra's reply](REVIEW-quality-2026-12-11-astra-reply-ergo-neon.md).
- **Evidence:** Source tracing. The proposed concurrency and SQL regressions below have
  not been run. Priorities reflect the potential impact if reproduced.

## A-01: A view comment can undo a concurrent replacement without a snapshot pin

**Priority: High — lost update.** Extends Neon Q-01. Refusing mutations under a historical
pin would still leave this race in ordinary sessions.

[`setViewComment` and `setViewColumnComment`](../src/dev/brikk/ducklake/trino/plugin/DucklakeViewMetadata.kt#L161)
read a definition, copy it with the requested comment and submit the entire definition
to `replaceViewMetadata`. The read happens before the catalog opens its write transaction.

1. Session A reads V1 to comment on the view or one of its columns.
2. Session B commits `CREATE OR REPLACE VIEW` with definition V2.
3. Session A starts its catalog write and submits V1 with the new comment.

In `ducklake-catalog` 0.18.0, `JdbcDucklakeCatalog.replaceViewMetadata` starts a new
`executeWriteTransaction`. `JdbcDucklakeViewChanges.replaceViewMetadata` in
`JdbcDucklakeViews.kt` resolves the active view by name, ends its row and tags, and
inserts the supplied replacements. It receives no expected version from A. B can
finish before A's write transaction begins, so a test of two overlapping catalog
write transactions does not cover this sequence.

**Regression:** Pause A after reading V1, commit V2 in B, then resume A. Verify that
V2's SQL, columns and unrelated tags survive, or that A reports a conflict. Repeat
with a column that B removed. Prefer an atomic comment update or a version check
inside the catalog transaction; a second read before the write leaves another race.

## A-02: CREATE OR REPLACE can target a view hidden by dialect filtering

**Priority: High to verify — cross-engine metadata loss.** The connector hides
DuckDB views from Trino discovery. [`createView`](../src/dev/brikk/ducklake/trino/plugin/DucklakeViewMetadata.kt#L106)
checks only whether a view of that name exists at the current snapshot before
calling `replaceTrinoView`. Unlike `renameView`, it does not check `isViewAccessible`.
The replacement supplies Trino SQL, dialect, aliases and tags. `dropView` also checks
existence without checking dialect.

The connector-side inconsistency is visible in source. Whether Trino dispatches
each SQL operation to these methods for a hidden view needs separate verification.

**Regression:** Create a DuckDB view, confirm that Trino hides it, then issue
`CREATE OR REPLACE VIEW` and `DROP VIEW` against its name in separate fixtures.
Check the original definition, dialect and tags through DuckDB. Distinguish hidden
non-Trino views from listed Trino-family views with unreadable tags, which operators
are intentionally allowed to drop. Enforce the chosen ownership rule at mutation time.

## A-03: Change-feed metadata names can collide with user columns

**Priority: Medium — inconsistent output metadata.**
[`ChangeFeedColumns.outputColumns`](../src/dev/brikk/ducklake/trino/plugin/ChangeFeed.kt#L42)
prepends `snapshot_id`, `rowid` and, for `table_changes`, `change_type`. Its negative
IDs distinguish these from table columns. The
[analysis descriptor](../src/dev/brikk/ducklake/trino/plugin/AbstractChangeFeedTableFunction.kt#L108)
preserves both entries when a table column has the same name, but
[`getColumnHandles`](../src/dev/brikk/ducklake/trino/plugin/DucklakeMetadata.kt#L282)
uses `associateBy { it.columnName }`. The later data column wins and the synthetic
handle disappears from that map.

**Regression:** Use real columns with each conflicting name and distinct values.
Check analysis, `EXPLAIN`, `SELECT *` and named projections across the three feeds.
Determine which paths use the name map before claiming a wrong query result. Define
a collision policy that preserves both identities or rejects ambiguous output clearly.
