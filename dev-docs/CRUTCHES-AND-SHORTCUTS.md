# Crutches and shortcuts

Every path that is not production-clean: what it is, what it costs, the real fix, when it
can go, and where it lives. Open work without an accepted shortcut is in [TODO.md](TODO.md).

## Path comparison fails closed

- **Shortcut:** orphan and scheduled-file cleanup compare paths only within verified
  namespaces: native-local `file:/`, `file:///`, `local:///` under the configured root
  (`fs.local.enabled`, legacy `fs.native-local.enabled`), and native S3 `s3`/`s3a`/`s3n` by exact
  bucket/key text (`fs.s3.enabled`, legacy `fs.native-s3.enabled`). Other schemes compare
  canonical paths within one scheme/authority (Azure includes the container). Any mixture
  with an unresolved namespace (for example bare Hadoop paths next to file URIs), dot segments,
  repeated separators, backslashes or ambiguous local authorities abort the call before deletion,
  dry runs included. Stored paths and deletion targets are never rewritten.
- **Cost:** legitimate mixed-namespace or noncanonical layouts cannot be cleaned by these
  procedures. Symlink/mount aliases, case-folding filesystems and alternate endpoints are not
  detected.
- **Real fix:** an authoritative, root-aware same-object API from the configured Trino
  filesystem.
- **Removal criterion:** that API exists and real backend tests cover each relaxed guard.
  Lowercasing, an independent Hadoop configuration or filesystem-wrapper reflection do not count.
- **Owner:** `DucklakeFilePathIdentity.kt`.

## Bounded scheduled-file cleanup

- **Shortcut:** `cleanup_old_files` selects at most one batch (default 256, maximum 1024)
  and scans retained data/delete references in pages under a per-call budget (default
  1,000,000, maximum 10,000,000), failing before any deletion or queue change when a bound is
  exceeded. An exact surviving owner keeps the object and cancels only the selected queue
  request. Prefix-only directory overlaps are deferred with a warning. A legacy directory
  request can contain many objects; the batch cap does not count recursive deletions.
- **Cost:** failed or deferred oldest requests stay queued and can occupy later batches; there
  is no retry ledger. Simultaneous import and cleanup, independent cleaners and path
  replacement are not coordinated.
- **Real fix:** a cross-engine ownership/lease protocol (TODO "Upstream waits").
- **Removal criterion:** that protocol exists and is shared with DuckDB's cleaner.
- **Owner:** `DucklakeCleanupOldFilesProcedure.kt`; limits in `DucklakeConfig.kt`; design in
  [DESIGN-shared-file-ownership.md](DESIGN-shared-file-ownership.md).

## External storage-root exclusivity for `remove_orphan_files`

- **Shortcut:** `remove_orphan_files` is disabled by default and requires both a configured
  maintenance admin (`ducklake.maintenance.admin-users` / `admin-groups`) and explicit
  `ducklake.remove-orphan-files.storage-root-ownership=dedicated`. Before scanning or deleting,
  `DucklakeStorageRootRegistry` canonicalizes qualified local/file/S3/GCS/Azure roots
  and refuses overlap with each sibling connector instance's warehouse, schema/table history,
  retained data/delete files, and scheduled-deletion paths. It refuses unverifiable locations
  (including S3 access-point aliases and ARNs)
  or a scan root outside the dedicated root. The
  final check and deletion take exclusive access against connector registration and `add_files`.
  S3 orphan sweeps require the unmapped native S3 factory. Security mapping can choose different
  endpoints for the scan prefix and a candidate object, so it is refused before listing.
  S3 routes default to `unverified`; `ducklake.remove-orphan-files.s3-route-verification=isolated`
  attests an explicit `s3.endpoint` and process isolation from inherited endpoint/proxy overrides.
  Known environment/JVM routing settings and AWS profile files cause refusal, as does inability
  to inspect them. The endpoint must serve a single backing store for both operations; keep
  routing isolation in place from catalog startup until shutdown.
  `add_files` takes shared access before testing file existence and holds it through commit.
  Coordinator-local write leases cover INSERT, CTAS, and MERGE through transaction completion and
  cover rewrite/flush through publication. Orphan sweeps refuse active leases at admission and
  before deletion; a write cannot start while deletion owns exclusive access. An unknown commit
  outcome latches refusal for that coordinator without retaining completed transaction leases.
  Reconcile the outcome before restarting it. External writers and other coordinators are not
  tracked and must be quiescent throughout a sweep.
  Native local ownership and listing checks use filesystem file keys in addition to real paths.
  Missing references use the nearest existing parent's file key and the unresolved suffix.
  Final sibling isolation checks a bounded set of candidate file keys and ancestor directory
  keys so a directory alias cannot hide a retained dataset's ownership.
  Native local sweeps require Linux mount information and refuse mount destinations at or below
  the sweep root. Because mount-table source roots are relative to their filesystem, mounted
  subtrees elsewhere also block sweeps rather than assuming their aliases are unrelated.
  Native ownership and scan locations require verified local backing (ext2/3/4, XFS, or tmpfs).
  Network and other unverified filesystems can expose aliases with different file keys.
  Before deletion, native sweeps revalidate the effective mounts of checked storage paths and
  look for new nested or subtree aliases. Unrelated mount changes do not invalidate those proofs.
  Keep relevant storage mounts stable during the sweep; the two reads cannot see transient changes.
  An unpublished connector remains tracked
  until shutdown. The procedure refuses unqualified paths because Trino routes them through
  Hadoop's default filesystem, which can come from classpath resources. `local:///` and `file:///`
  require a verified native local route: Hadoop's recursive `file:///` listing can follow symlinks.
  The procedure also refuses all HDFS roots: endpoint and path comparisons cannot
  establish namespace and inode identity across aliases and reserved paths. Supporting HDFS
  requires an API that verifies those identities. Trino's connector SPI does not expose
  non-DuckLake Trino catalogs, other Trino clusters, or external engines (DuckDB, Spark, DataFusion, etc.).
- **Cost:** enabling `dedicated` mode on a storage root shared with a non-DuckLake Trino catalog
  or an external engine cannot be detected automatically by the connector; operators must
  maintain external storage-root exclusivity by deployment contract.
- **Real fix:** a storage-layer or cross-engine root ownership/lease marker checked jointly by
  all writers and cleaners sharing a lakehouse storage prefix.
- **Removal criterion:** such a cross-engine ownership/lease protocol exists and is enforced by
  all participating engines.
- **Owner:** `DucklakeStorageRootRegistry.kt`, `DucklakeRemoveOrphanFilesProcedure.kt`,
  `DucklakeConfig.kt`.

The pinned catalog library exposes bounded schema/table location pages only for its opt-in
format 1.1 reader. `DucklakeStorageLocations.kt` pages format 1.0 owner history in a
consistent JDBC transaction and checks that its warehouse and head match the catalog read
session used for retained data/delete references and scheduled-deletion paths. PostgreSQL
uses transaction-local repeatable-read isolation so transaction pooling preserves that view.
It refuses changed resolved owner locations across history because the library resolves relative
references using the latest owner row. This also applies to the sweeping catalog, which
checks owner history both before building its retained file set and before deletion.
Renames that preserve the resolved directories are allowed. Sibling SQL pages and reference
pages share page, item, and path-size budgets; the sweeping catalog has a separate bounded
owner-history budget shared by its two checks. Replace the SQL when the shared catalog publishes bounded
owner history and version-specific path resolution for format 1.0.

## Unbounded maintenance catalog reads

`remove_orphan_files` now pages retained data/delete references and scheduled-deletion queue
references inside a single pinned `readSession` under `ducklake.cleanup.batch-size` and
`ducklake.cleanup.max-reference-files` (bounding aggregate catalog references plus filesystem
entries and resolved path sizes before any deletion, streaming standard native-local roots lazily
rather than calling Trino 483/484's eager `LocalFileIterator`, rechecking catalog head before live
deletion, and checking thread interruption/shutdown), leaving only `flush_inlined_data` without
paged streaming. Residual limits: no cross-engine physical lease across the post-recheck deletion
window, and Trino 483/484 `CallTask` does not propagate `KILL QUERY` into running procedures.

- **Shortcut:** `flush_inlined_data` loads each inlined schema version with
  `getInlinedChangesBetween`, after refusing (`GENERIC_USER_ERROR`, nothing written) a table whose
  live inlined rows at the read snapshot exceed `ducklake.read.max-physical-rows`.
- **Cost:** coordinator memory grows with inlined rows that were deleted but never flushed
  (loaded but not counted). Inlined data is not bounded by construction: every DuckDB insert under
  `data_inlining_row_limit` adds rows until someone flushes.
- **Real fix:** the paged inlined-change read and total inlined row count in TODO
  "Catalog-library asks".
- **Removal criterion:** those APIs ship; then `flush_inlined_data` streams rows into the writer.
- **Owner:** `DucklakeFlushInlinedDataProcedure.kt`.

## Non-atomic CTAS and per-call write transactions

- **Shortcut:** catalog 0.17.0 publishes each write call in its own snapshot; its write
  transaction is internal and `readSession` refuses writes. `DucklakeTransactionManager.commit`
  only releases the transaction and `DucklakeConnector.isSingleStatementWritesOnly` is `true`, so
  Trino rejects writes inside `START TRANSACTION`. INSERT, UPDATE/DELETE/MERGE and DDL make one
  catalog call each and are atomic. CTAS makes two: `beginCreateTable` calls `createTable`
  (the sinks need table id, column ids and data path), `finishCreateTable` calls
  `commitInsert`. On rollback `DucklakeWriteMetadata.dropUnpublishedCreatedTables` drops the
  created table only if the data commit was never attempted or provably rolled back (any
  `DucklakeException` other than `DucklakeCommitOutcomeUnknownException` or
  `DucklakePostCommitException`), the name still resolves to the same table id, and the table
  has no live data files or inlined rows; otherwise it keeps the table and logs a warning.
- **Cost:** other sessions can see the empty table until the query finishes or Trino's
  asynchronous rollback runs; if the coordinator dies first, the table stays. The checks and
  `dropTable(schema, name)` are separate calls, so a concurrent drop/re-create or insert between
  them is not detected. With an unknown commit outcome the table and output are kept for the
  operator. Files from sinks that finished before the failure are unreferenced:
  `remove_orphan_files` reclaims them under the data root, but not under an absolute table
  `location` outside it (the table-scoped form cannot resolve a dropped table); delete those by
  hand.
- **Real fix:** a create-table-with-data call or a public multi-call write transaction.
- **Removal criterion:** either API ships. A conditional `dropTable(tableId,
  expectedSnapshotId)` alone closes the check-then-drop race.
- **Owner:** `DucklakeWriteMetadata.kt`, `DucklakeTransactionManager.kt`.

## Uncertain commit outcomes are not reconciled

- **Shortcut:** `DucklakeCommitOutcomeUnknownException` and post-commit failures keep their
  catalog cause and map to a non-conflict Trino error. Nothing retries or deletes output.
- **Cost:** operators must reconcile registrations on a fresh connection before retrying or
  cleaning up; the attempted snapshot id alone is not proof. Output of failed attempts is left
  for `remove_orphan_files`.
- **Real fix:** a catalog call that reports whether the attempt published (TODO "Catalog-library
  asks"), then RV-24a output tracking.
- **Removal criterion:** that call exists and failure-injection tests cover INSERT, CTAS,
  UPDATE, DELETE and MERGE.
- **Owner:** `DucklakeCatalogExceptions.kt`, `DucklakeWriteMetadata.kt`.

## Catalog-stats file pruning is narrower than the statistics

- **Shortcut:** `DucklakeSplitManager.pruneDataFiles` prunes from the table handle's unenforced
  predicate through `findDataFileIdsInRange`, with bounds rendered by
  `DucklakeStatsPredicateNormalizer`. Only columns whose Trino type is the connector's own mapping
  of the stored type prune (integers, `float32`/`float64`, `decimal(p,s)`, `date`,
  `timestamp[_s|_ms|_ns]`, `timestamptz`, `time`, `uuid`, `varchar`, `boolean`); unsigned/hugeint
  promotions, VARCHAR degradations, binary, `timetz` and nested columns keep every file. A
  domain that admits NULL never prunes. Exclusive bounds are sent as inclusive. A file whose
  `begin_snapshot` precedes the column's current version is never excluded by that column,
  because catalog 0.17.0 keeps bounds verbatim across promotions (REAL-era `0.1` reads as a
  smaller DOUBLE than the widened value). The opt-in 1.1 lane skips catalog-stats pruning on 1.1
  catalogs.
- **Cost:** extra files are scanned, especially after any column-version change (type change,
  rename).
- **Real fix:** the catalog rewrites or clears bounds on promotion, exposes per-file statistics
  type provenance, and its range API accepts exclusive endpoints and NULL-admitting predicates.
- **Removal criterion:** those catalog changes ship (TODO "Catalog-library asks").
- **Owner:** `DucklakeSplitManager.kt`, `DucklakeStatsPredicateNormalizer.kt`.

## Transformed TIMESTAMPTZ partitions never exclude files

- **Shortcut:** temporal transforms on TIMESTAMPTZ partitions never exclude non-NULL
  candidates. Legacy native calendar transforms used the writer's time zone, and migrated or
  mixed catalogs keep those values; no catalog version, query time zone or
  `temporal-partition-encoding-read-leniency` setting proves a file's values are UTC. Exact
  residual predicates stay in Trino. DATE, zoneless TIMESTAMP and identity pruning are unchanged.
- **Cost:** extra files may be scanned.
- **Real fix:** a per-file transform/writer-zone attestation in the catalog.
- **Removal criterion:** that attestation exists. A version check or a future native upgrade
  is not enough.
- **Owner:** `DucklakeTemporalPartitionMatcher.kt`.

## Finished-output cleanup requires ownership evidence

- **Shortcut:** Trino 484 aborts unfinished output streams before Parquet finalization; Trino 483
  closes them without deleting storage. Closed or finished files are not deleted automatically
  after commit rejection, MERGE upstream cancellation, or distributed sibling-worker failure.
  S3/Azure/GCS, Hadoop, wrappers and other routes without proven exclusive creation are preserved.
- **Cost:** partial and unpublished files can remain for operator or `remove_orphan_files`
  reconciliation. Synchronous MERGE failures abort only child sinks already created.
- **Real fix:** carry worker-side exclusive-ownership evidence with fragments, matched to the same
  resolved storage route, and add cancellation/closed-output cleanup without deleting acknowledged
  or foreign objects. Do not infer ownership from a path and a fresh coordinator filesystem.
- **Removal criterion:** finished-output and cancellation tests pass with unmodified production
  filesystem bindings on every supported route, including rejected/unknown commit outcomes.
- **Owner:** `DucklakeOutputLifecycle.kt`, `DucklakeWriteMetadata.kt`, `DucklakeMergeSink.kt`.

## Composite UHUGEINT MAP keys are refused

- **Shortcut:** scalar `uint128` MAP keys must use canonical base-10 text and be unique after
  canonicalization. Any composite MAP key whose key subtree contains `uint128` is rejected before
  publication, rather than comparing only Trino's widened/native values.
- **Cost:** maps with ROW, ARRAY or MAP keys containing `uint128` cannot be written by Trino.
- **Real fix:** canonicalize and compare complete keys under DuckDB's catalog-type equality rules,
  including every possible sibling type, and reject collisions before writing.
- **Removal criterion:** that complete equality contract and cross-engine coverage exist.
- **Owner:** `DucklakeUnsignedRangeChecker.kt`.

## Hive TIMESTAMPTZ paths require a fixed offset

- **Shortcut:** Hive TIMESTAMPTZ imports and projections accept explicit numeric offsets and
  rule-independent UTC/GMT offsets only. Zone-less values depend on DuckDB's query-session zone,
  and named-zone rules can differ between DuckDB's pinned ICU data and the runtime JDK, so both
  forms are rejected instead of being converted to a potentially wrong instant. Pruning retains
  legacy files with unresolved zones and projection fails explicitly.
- **Cost:** zone-less and named-zone Hive TIMESTAMPTZ imports require their paths to be rewritten
  with an explicit fixed offset before Trino can register or read them.
- **Real fix:** carry a catalog-attested instant or DuckDB-compatible pinned ICU rules and session
  semantics through registration, projection and pruning.
- **Removal criterion:** that attestation or pinned rule contract exists and has cross-engine
  coverage; runtime JDK zone rules alone are not sufficient.
- **Owner:** `DucklakeDuckdbTimeZoneResolver.kt`, `DucklakeDuckdbTemporalParser.kt`.

## Row-identity reads are whole-file

- **Shortcut:** mutation locators are `ROW(data_file_id, physical_position)`. Lineage is read
  into a per-file `LongArray`, and when physical positions are needed splits cover whole files
  with predicate/row-group pruning disabled. Logical `$row_id` prefers embedded lineage, then a
  present `row_id_start` plus position; missing or malformed identity fails. The legacy
  global-ID delete-file reader needs a real catalog start for rebasing.
- **Cost:** memory per file for lineage, and no row-group pruning on scans that need positions.
- **Real fix:** a streaming lineage/physical-position read path.
- **Removal criterion:** that path exists. Never enable pruning or row-group splits while a
  zero-seeded cumulative position counter remains.
- **Owner:** `DucklakeParquetPageSourceFactory.kt`, `DucklakeDeleteFileReader.kt`.

## Retained-memory reporting is an estimate

- **Shortcut:** on Trino 484 the merge sink (retained delete positions, lineage cache, insert
  sinks) and the scan provider's shared column-tree cache report retained-state estimates to the
  SPI memory contexts. Delete filters report Roaring64 storage; change feeds report query-local
  footers, identity arrays and bitmaps and release them on close. Trino 484 forwards each page
  source's `getMemoryUsage()` through `MemoryUsageReportingPageSource`. Maintenance CALLs get no
  scan context; Trino 483 has neither context. Native-row sources count shared values more than
  once and measure inline JSON with a temporary block.
- **Cost:** temporary allocations while loading deletes/lineage or serializing output are not
  counted, and there is no query- or node-wide bound. Shared lineage may be counted twice.
- **Real fix:** streaming readers and a retained-state budget (TODO "Bounds and performance").
- **Removal criterion:** allocation-heavy paths are streamed or budgeted and profiled.
- **Owner:** `trino-484/src/.../DucklakeTrinoApi.kt`, `DucklakeMergeSink.kt`,
  `DucklakeColumnTreeCache.kt`, `DucklakeLongSet.kt`, `ChangeFeedPageSource.kt`.

## Legacy JDBC timestamp offsets

- **Shortcut:** `DucklakeTimestampValues` keeps an explicit `jdbcOffsetAsInstant` input. The
  legacy 1.0 JDBC inline converter normalizes offset-bearing zoneless timestamp text to UTC;
  DuckDB and catalog 0.17.0 (`InlinedTemporalValues.localTimestampText`) drop the offset and keep
  the wall clock, as identity-partition and decoded catalog values do here.
- **Cost:** the two paths can disagree on such text. The JDBC compatibility tests require the
  current behaviour.
- **Real fix:** move the 1.0 inline path to decoded catalog values (RV-G08).
- **Removal criterion:** a separately approved change of the legacy JDBC contract, with
  driver/backend qualification and an intentional test change.
- **Owner:** `DucklakeTimestampValues.kt`, `DucklakeInlinedValueConverter.kt`.

## Opt-in 1.1 lane: node-local per-query budgets and transport boundaries

- **Shortcut:** the candidate adapter drains SQL-keyset pages for files, schemas, columns,
  partitions (including by-ID lookups), name maps, inline payloads, deletions and history, and
  charges views, view aliases, tags, table/column comments, sort keys, point metadata and worker
  physical footer rows under thread-safe per-query totals on each node (1,024 page calls, 16,384
  nodes, 20,000 paths, 16 MiB text allowance, 131,072 work units, 64 hierarchy levels, configured
  file/row/CDC-event limits with planned catalog rows tracked separately from executed footer/inline
  rows; page size 128, range 1–1024; calls without a query ID use an isolated per-invocation
  budget; normal 1.0 split planning uses separate generous aggregate coordinator caps of 1,024-row
  pages, 1,000,000 files, 4,096 pages, 2,000,000 paths, 4,000,000 metadata rows and 256 MiB text).
  Each query shares a wall-clock `ducklake.read.timeout-seconds` deadline (30s, range 1–3600) on
  that node, shrinking each `DucklakeReadSessionControl` statement timeout and failing expired
  callbacks before borrowing a connection. Cancellation snapshots registered controls under a
  per-query lock and calls drivers outside it on coordinator `cleanupQuery`, catalog `close()`,
  and `ChangeFeedPageSource.close()` abort (scope-local cancellation isolates sibling callbacks).
  Retired query IDs, cancelled scopes and idle query states on nodes without `cleanupQuery`
  (workers) are bounded by an idle/tombstone retention policy (1,024 entries, TTL
  `max(timeout-seconds, 5m)`). View, tag, comment and legacy list calls still wait on
  catalog-side SQL paging under the existing APIs. Missing-file defaults reload target metadata
  per absent field. Two-worker qualification runs in one JVM.
- **Cost:** not a heap, database-time, or cross-node/fleet-wide distributed budget; evicting an
  idle worker entry under churn resets that worker's local counter; internal schema/default-history
  byte accounting is incomplete. Coordinator `cleanupQuery` does not propagate remotely to
  workers; worker task-close during blocking synchronous `createPageSource` construction, pool
  acquisition (`ducklake.catalog.connection-timeout`), connection setup/prepare/network stalls,
  other drivers' cancellation and physical retention leases remain unqualified; a blocking driver
  `Statement.cancel()` delays the cancelling caller.
- **Real fix:** catalog-side SQL paging under view/tag/comment/list APIs, a catalog accounting
  hook for internal schema/default work, and the gates in TODO "Upstream waits".
- **Removal criterion:** those gates close; until then the lane stays opt-in and read-only.
- **Owner:** `candidate/src/.../DucklakeCandidateAdapter.kt`, `DucklakeReadStrategy.kt`,
  `DucklakeReadOnlyMetadata.kt`, `ChangeFeedPageSource.kt`; contract in
  [CATALOG-CANDIDATE.md](CATALOG-CANDIDATE.md).

## Opt-in qualification suite is red

- **Shortcut:** none in code; recorded so a red `-Pr07CatalogCandidate` run is not mistaken for a
  regression. 40 qualification tests fail on the current fixtures (measured in WP9), each a
  catalog format-admission refusal caused by the fixture's format selection (TODO "Test, CI and
  release hygiene").
- **Cost:** the opt-in lane has no passing qualification run.
- **Real fix:** each fixture selects the format its lake is stored in.
- **Removal criterion:** the suite passes without weakening admission or adding skips.
- **Owner:** `qualification/src/`.

## Corpus replay runs DuckLake 1.0 only

- **Shortcut:** the normal corpus suite scopes mirror and execution to 1.0. A file halts
  either after its stored format is inspected as 1.1 (explicit fixtures) or at DuckDB's own
  unexpected `DuckLake 1.0 does not support <feature> - attach with AUTOMATIC_MIGRATION set to
  TRUE` refusal (implicit fixtures; the replay library records one `format-out-of-scope:` skip
  naming the feature verbatim). Earlier results stand, the rest is not executed, and halted
  files never count as passed. A refusal that a `statement error` record expects still passes
  and continues. Replay uses `ReplaySetupFormat.DUCKLAKE_1_0` without rewriting corpus SQL or
  goldens. The implicit halt currently stops these 16 files: `add_files/{add_file_epoch_partitioned,
  add_files_null_type}`, `alter/promote_null_type`, `data_inlining/{data_inlining_epoch_partitions,
  data_inlining_null_type}`, `geo/null_to_geometry_promotion_stats`, `macros/{null_default_version_gate,
  test_null_default,typed_null_default}`, `partitioning/{epoch_timestamptz,epoch_transforms,
  epoch_version_gate,partition_null_type,update_partition_epoch}`,
  `types/{null_type,null_type_version_gate}` (all `.test`). The bare `COMMENT ON COLUMN for views`
  refusal has no migration suffix and still fails.
- **Cost:** no 1.1 corpus mirrors; the post-refusal content of those 16 files (epoch partition
  transforms, the NULL type) has no Trino coverage in the normal lane. The qualification lane has
  native 1.1/migration fixtures but its replay engine still registers only 1.0 Trino catalogs.
- **Real fix:** explicit 1.1 engine configuration and full-file corpus tests in qualification
  (TODO "Upstream waits").
- **Removal criterion:** 1.1 reads are admitted in the normal build.
- **Owner:** published `ducklake-test-corpus-replay` (`ReplayDriver`),
  `test/src/.../TestTrinoCorpusReplay.kt`, `TestTrinoFormatScopes.kt`, `TrinoReplayEngine.kt`,
  `qualification/src/`.

## Corpus engine-error classification reads some message text

- **Shortcut:** `TrinoReplayEngine.classifyEngineError` turns a mirror error into an engine-skip
  only for connector-thrown `NOT_SUPPORTED`, `FUNCTION_NOT_FOUND` for an unknown function,
  `TYPE_MISMATCH` whose failing operator has a proven quoted VARCHAR literal operand, and
  `TABLE_NOT_FOUND` for a name the lake
  never held as a table (checked across all snapshots in the replay PostgreSQL catalog). Within
  those branches the operator types and relation name are read from the message text. Literal
  identity, side and length are checked in the executed SQL's Trino AST at the structured error
  location; missing locations or unrecognized shapes fail rather than skip.
- **Cost:** Trino's operator diagnostics still require message parsing. Any new production
  `NOT_SUPPORTED` that is not a deliberate capability gate silently becomes a corpus skip.
- **Real fix:** the replay library reports which relations a query reads from the lake, and
  Trino reports unresolved names structurally.
- **Removal criterion:** both exist.
- **Owner:** `test/src/.../TrinoReplayEngine.kt`.

## Corpus `USE` scoping is inferred from oracle SQL

- **Shortcut:** the replay engine seam only sees reads, so `TrinoReplayEngine` watches every
  oracle statement through the oracle-SQL hook and applies DuckDB's rules with the brikk-sql
  AST: `USE x` (a schema of the current lake first, else a database with schema `main`),
  `USE x.s`, `CREATE TEMP TABLE/VIEW` and `DROP`. Under a `USE` of the connected lake, a bare
  name that is not a CTE or temp relation becomes `<catalog>.<schema>.<t>` when the lake's
  current snapshot holds that relation (otherwise DuckDB reads it as a file), and `s.t` binds to
  the lake when the lake holds `s.t`. A mirrored query is paired with its oracle connection by
  matching the SQL the hook last saw. `TestTrinoCorpusReplay` calls `beginFile` before each file.
- **Cost:** the hook runs before execution, so a `USE` that fails in the oracle is still
  applied. Temp relations created another way, and schemas of a non-lake current database, are
  not known. A `USE` statement brikk-sql cannot parse makes the connection's default unknown,
  and a bare-name time-travel read of a since-dropped relation is not mirrored; both only lose
  coverage.
- **Real fix:** the replay library passes the query's connection and the oracle's resolved
  default catalog/schema (or the relations a query reads) to the engine.
- **Removal criterion:** the engine seam carries that information.
- **Owner:** `test/src/.../TrinoReplayEngine.kt`, `TrinoReplayBindings.kt`.

## Test-only MAP access rewriting

- **Shortcut:** DuckDB string-key MAP access such as `s.i` is ROW access in Trino.
  `TrinoMapAccessRewriter` types the query with brikk-sql using `SELECT * ... LIMIT 0` schema
  probes and rewrites proven string-key MAP accesses to `element_at`. Non-text keys and queries
  that see conflicting historical schemas of one table are not rewritten; their SQL runs
  unchanged.
- **Cost:** test-only adapter code to maintain.
- **Real fix:** schema-aware transpilation of MAP access in brikk-sql.
- **Removal criterion:** a released transpiler handles these accesses and their value types.
  A global text replacement of dotted names is not a substitute.
- **Owner:** `test/src/.../TrinoMapAccessRewriter.kt`.

## Test-only PostgreSQL metadata schema binding

- **Shortcut:** PostgreSQL replay binds only the default schema qualifier of known rewritten
  metadata catalogs, through the shared oracle-SQL hook and the brikk-sql AST. Explicit metadata
  schemas, lake schemas, literals and goldens are unchanged.
- **Cost:** test-only; it does not add DuckDB-view dialect support to the connector.
- **Real fix:** the replay library binds backend metadata namespaces itself.
- **Removal criterion:** it does.
- **Owner:** `test/src/.../TrinoReplayEngine.kt`.
