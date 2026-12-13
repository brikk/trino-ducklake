# Experimental catalog planning

## Current selection

Both builds consume released catalog **0.20.0**, with DuckDB JDBC
**2.0.1.0** and test-only Java Quack JDBC **0.13.0**. This adopts the library, not
default-on final-1.1 planning. All three modules remain in lockstep:

- `dev.brikk.ducklake:ducklake-catalog`, including its test-fixtures variant;
- `dev.brikk.ducklake:ducklake-test-corpus-replay`;
- `dev.brikk.ducklake:slt-format`.

Repository: Maven Central (`mavenCentral()`). All three have strict pins, including fixture self-dependencies.
All four JARs are checked in both builds against
[the tracked SHA-256 receipt](../gradle/catalog-release.sha256).
No sibling build, copied JAR, other snapshot or `mavenLocal` substitution is used.

```sh
./gradlew verifyCatalogRelease
./gradlew verifyR07Candidate -Pr07CatalogCandidate
./gradlew test -Pr07CatalogCandidate -PtrinoVersion=484 --tests '*TestPublished*'
```

The flag without a value, or with the exact pinned version as its value, selects
`candidate/src` and adds `qualification/src` tests. Other versions and bundle paths fail
explicitly. Outputs carry `-r07`, separate from ordinary plugin outputs. Omitting
the flag selects `released/src` and normal 1.0 planning, with identical dependencies.

Building this lane does **not** automatically enable final-1.1 access. The separate
catalog setting `ducklake.experimental.enable-final-1.1-reads=true` is default-off,
read-only, and disables connector writes and maintenance procedures. It cannot be
enabled using the normal build: its planning adapter still rejects admission.

Use `ducklake.catalog.format-version=1.0` for normal validation and select `1.1`
only for the separately qualified read-only build. The old developer flag above is
a compatibility alias for selecting 1.1; it is not required for 1.0. A contradictory
explicit 1.0 plus the old true flag is rejected. The required stored-format lock is
enforced by the catalog on reads and writes, not merely inferred from the flag.
Normal corpus tests scope execution and mirroring to 1.0, so native 1.1 feature
SQL cannot interfere with the 1.0 release. 1.1 qualification remains a separate task.

With format 1.1 selected, these catalog properties bound each query's shared local planning/read
budget on a node (they have no effect on 1.0 reads, except that `max-physical-rows` also caps
`flush_inlined_data`):
`ducklake.read.page-size` (128, 1–1024), `ducklake.read.timeout-seconds` (30, 1–3600),
`ducklake.read.max-files` (10000, 1–100000), `ducklake.read.max-physical-rows`
(1000000, 1–10000000) and `ducklake.read.max-cdc-events` (100000, 1–1000000).

## Implemented scope

- Owned, controlled read sessions and the typed paged planning/inline/history APIs
  are used in the candidate's final-1.1 path. Thread-safe per-query totals accumulate
  across callbacks on the same JVM (coordinator-local or worker-local), including
  views, view aliases, tags, table/column comments, sort keys, by-ID partition
  lookups, point metadata and worker physical footer/inline rows; planned catalog
  record reservations and worker execution rows are tracked separately so a
  coordinator-worker node does not double-count the same file against
  `ducklake.read.max-physical-rows`. Legacy list APIs are not relabelled as
  SQL-paged. Calls without a query ID fall back to an isolated per-invocation budget
  discarded on exit.
- Coordinator `beginQuery`/`cleanupQuery`, catalog `close()`, and `ChangeFeedPageSource.close()`
  (scoped to that page source on abort, without poisoning sibling callbacks on the
  same query) wire statement cancellation outside registry locks and release query
  state. Cancelled/cleaned-up query IDs and cancelled page-source scopes leave
  bounded tombstones (1,024 entries, TTL `max(timeout-seconds, 5m)`) so late
  callbacks fail rather than recreating a fresh budget/deadline. Idle query states on
  nodes that do not receive `cleanupQuery` (such as workers) share the same bounded
  idle retention policy; active in-flight queries are never evicted.
- `ducklake.read.timeout-seconds` establishes a per-query wall-clock deadline on each
  node, shrinking each `DucklakeReadSessionControl` whole-second statement timeout and
  rejecting expired callbacks before borrowing a JDBC connection. Pool borrow wait is
  bounded separately by `ducklake.catalog.connection-timeout`; TCP/socket timeouts
  remain governed by JDBC URL/driver settings.
- The public bounded type-signature parser preserves quoted field names in **both**
  build lanes since release adoption. Paged
  metadata production uses the public quote encoding too; scalar mappings and type
  refusals stay shared with the normal implementation.
- Native nested JDBC values use source-era identity/order mapping, not `toString()`
  parsing or current-position guesses. Text-backed payloads retain their decoder,
  including distinct SQL NULL, literal `NULL`, quoted text and BLOB escapes.
- Scoped local/PostgreSQL inline/Parquet reads cover nested names, types, values,
  NULL/empty containers and retained IDs after rename, on matched two-worker runners.
- Floating/Boolean replay conformance is checked on JDK 25/26. Positive replay tests
  require actual measured mirrors; wrong hash goldens do not count as engine coverage.

Use `-PtrinoVersion=483` for the other target and `-PtestJavaVersion=26` for that test
VM. The actual runtime is asserted, not inferred from captured stdout. Follow
[the development workflow](DEVELOPMENT.md) for fixture prerequisites and temp-quota recovery.

## Remaining qualification boundaries

Release adoption is not experimental final-1.1 production/default-on approval.
A stable artifact name alone does not close these gates:

- The qualification suite is red: 40 tests fail on the current fixtures, each a catalog
  format-admission refusal caused by the fixture's format selection. See
  [TODO.md](TODO.md#test-ci-and-release-hygiene).
- View, tag, comment and legacy list calls are charged into the shared per-query
  budget after return, but SQL-level paging under those existing APIs and internal
  schema/default-history byte accounting remain catalog-library work. Per-node query
  budgets are not total JVM heap, database execution-time, or cross-node/fleet-wide
  distributed budgets; idle worker eviction under heavy churn resets that worker's
  local totals for an evicted query.
- Actual PostgreSQL cancellation/deadline and recovery have focused checks; worker
  close during synchronous `createPageSource` construction, coordinator-to-worker
  cancellation propagation, pool acquisition/setup/prepare/network stalls, blocking
  driver `Statement.cancel()`, other drivers and arbitrary callback work are not
  certified.
- Physical-file retention/leases and independent-engine cleanup remain uncoordinated.
- Broader legacy fixtures, physical type/encoding combinations, untested backend
  routes, mixed versions and multi-process/multi-host deployment remain separate.
- All connector final-1.1 writes remain disabled. Existing development-format
  read-only restrictions remain; no migration or write admission follows from parsing.

The Trino test client can canonicalize simple mixed-case ROW names when re-parsing
textual types. Exact names are checked at SPI/catalog metadata and DESCRIBE, with
quoted worker reads and an independent native-only control; fields are not renamed.
Local single-process rename fixtures use fresh readers and do not certify concurrent
DDL or cache invalidation.

## Retained evidence

- [Published N03/H15/N19 handoff](archive/catalog-adoptions/HANDOFF-CATALOG-72aae19.md): source/artifact
  identity, exact test selections/counts and plugin hashes at `1187848`.
- [R07 checkpoints](archive/r07/R07-TRINO-CANDIDATE-QUALIFICATION.md): earlier scoped
  session/cancellation/default/CDC work and its unresolved boundaries. Local-bundle
  commands there are historical and no longer select the current build.
- [Restrictions inventory](CRUTCHES-AND-SHORTCUTS.md): active costs, limitations and removal criteria.
