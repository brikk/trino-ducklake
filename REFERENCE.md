# Trino DuckLake reference

This reference describes the normal Trino 483/484 build using catalog library 0.20.0
and DuckLake 1.0 metadata. It is not a blanket physical-type or production-safety
certification. Start with the [installation guide](README.md) and [SQL samples](SAMPLES.md).

## Catalog configuration

Set these in `etc/catalog/<catalog>.properties` on the Trino nodes.

| Property | Default | Meaning |
| --- | --- | --- |
| `connector.name` | Required: `ducklake` | Connector factory |
| `ducklake.catalog.database-url` | Required | JDBC URL for the metadata database |
| `ducklake.catalog.database-user` | Unset | Database username, as required by its authentication |
| `ducklake.catalog.database-password` | Unset | Database password, as required by its authentication |
| `ducklake.data-path` | Required | Base location of data files |
| `ducklake.catalog.max-connections` | `10` | Catalog connection-pool limit |
| `ducklake.catalog.min-idle-connections` | `1` | Idle metadata connections to retain; 0–`max-connections` |
| `ducklake.catalog.connection-idle-timeout` | Unset (Hikari default: `10m`) | Retire idle connections above the minimum; `0s` disables, otherwise at least `10s` |
| `ducklake.catalog.connection-max-lifetime` | Unset (Hikari default: `30m`) | Maximum pooled connection age; `0s` disables, otherwise at least `30s`; keep below the proxy's `server_lifetime` |
| `ducklake.catalog.connection-timeout` | `30s` | Maximum wait to acquire a metadata connection; minimum `250ms` |
| `ducklake.catalog.format-version` | `1.0` | Required stored DuckLake format family: `1.0` (also admits the older 0.4 layout), or separately qualified read-only `1.1`; mismatch refuses reads and writes, never migrates metadata |
| `ducklake.default-snapshot-id` | Unset | Catalog-wide read snapshot pin |
| `ducklake.default-snapshot-timestamp` | Unset | Read pin as an ISO-8601 instant |
| `ducklake.remove-orphan-files.min-retention` | `7d` | Minimum orphan-file age |
| `ducklake.remove-orphan-files.storage-root-ownership` | `disabled` | Ownership mode for `remove_orphan_files`: `disabled` (default, refuses live and dry-run calls) or `dedicated` (operator attests exclusive non-overlapping storage-root ownership; validated against discoverable DuckLake catalogs in the same Trino server) |
| `ducklake.maintenance.min-retention` | `7d` | Retention floor for age-based expiration/cleanup |
| `ducklake.maintenance.admin-users` | Unset (empty) | Comma-separated Trino usernames authorized for catalog-wide maintenance (`expire_snapshots`, `cleanup_old_files`, `remove_orphan_files`) in addition to Trino `EXECUTE`; empty fails closed; wildcards (`*`) are rejected |
| `ducklake.maintenance.admin-groups` | Unset (empty) | Comma-separated Trino groups authorized for catalog-wide maintenance (`expire_snapshots`, `cleanup_old_files`, `remove_orphan_files`) in addition to Trino `EXECUTE`; empty fails closed; wildcards (`*`) are rejected |
| `ducklake.cleanup.batch-size` | `256` | Selected requests per `cleanup_old_files` call and reference page size for `cleanup_old_files` and `remove_orphan_files`; range 1–1024 |
| `ducklake.cleanup.max-reference-files` | `1000000` | Retained-reference work budget per `cleanup_old_files` call and aggregate reference/filesystem traversal budget per `remove_orphan_files` call; range 1–10000000 |
| `ducklake.read.max-physical-rows` | `1000000` | Most live inlined rows `flush_inlined_data` loads for one table; range 1–10000000 |
| `ducklake.write.max-open-partition-writers` | `64` | Maximum active partition writers per page sink; range 1–1024. Evicted partitions roll into new files; completed fragment metadata remains until finish |
| `ducklake.temporal-partition-encoding` | `calendar` | Deprecated compatibility setting; `epoch` is for legacy catalogs |
| `ducklake.temporal-partition-encoding-read-leniency` | `true` | Deprecated legacy-encoding read compatibility |

Set at most one catalog-level snapshot pin. Resolution precedence is query clause,
then session pin, then catalog pin, then the current snapshot. A session or catalog
pin makes that session or catalog read-only: DML, DDL, ANALYZE and maintenance
procedures are rejected even when the pin names the current snapshot. Reset the
session pin or use an unpinned catalog to write. Explicit time travel on a read
source remains valid for an unpinned write target. Do not change temporal
encoding settings as a substitute for verifying the stored partition representation.

For the normal 1.0 release, set `ducklake.catalog.format-version=1.0` explicitly or
use its default. The actual stored version is checked in each owned read view and
before writes, including after a native engine migrates an existing catalog. The
connector does not create, downgrade or migrate the underlying DuckLake metadata.
Choose its format separately when initializing it with DuckDB.

Format 1.1 remains a separate read-only validation/release path, documented with
its work limits in [the developer guide](dev-docs/CATALOG-CANDIDATE.md). Selecting
1.1 in a build that only supports 1.0 fails clearly before opening a connection.

### PostgreSQL

Use `jdbc:postgresql://host:5432/database` and database credentials. The driver is
bundled. The database must already contain a DuckLake schema. PostgreSQL is the
maintained shared-catalog path for concurrent Trino/DuckDB access.

#### PgBouncer transaction pooling

Connector **0.5.3 and later** (catalog 0.16.0 and later) include the transaction-local
read-session isolation fix. Connector 0.5.2 contains catalog 0.15.1: use direct
PostgreSQL or session pooling with that older release.
The prepared-statement setting below does not fix the older catalog's isolation
issue. Do not replace individual JARs in a released plugin directory.

For the fixed catalog behind PgBouncer in **transaction mode**, configure either:

- PgBouncer **1.21 or newer** with `max_prepared_statements > 0` (default `200`
  since 1.22), or
- `prepareThreshold=0` on the PostgreSQL JDBC URL, disabling named server-prepared
  statements for that client.

Without either, operations fail with `prepared statement "S_n" already exists`.
The connector passes JDBC URL parameters through unchanged. For example:

```properties
ducklake.catalog.database-url=jdbc:postgresql://pgbouncer:6432/ducklake?prepareThreshold=0&sslmode=require
```

If the URL already has a query string, append `&prepareThreshold=0`, not another
`?`. Use the pool settings above to size/recycle metadata connections; keep
`connection-max-lifetime` below PgBouncer's `server_lifetime`. Leaving idle timeout
and maximum lifetime unset preserves the catalog/Hikari defaults. These pool
properties configure client connections, not PgBouncer's server pool.

### MySQL

Use `jdbc:mysql://host:3306/database` and database credentials. MySQL Connector/J is
bundled. Initialize the DuckLake schema before connecting Trino, for example with
the DuckDB `mysql` and `ducklake` extensions using `ducklake:mysql:db=... host=...`.
Trino read/write is supported; DuckDB reading the same MySQL-backed lake is not a
tested configuration. Use PostgreSQL when both engines need to share a catalog.

### Local DuckDB

Use `jdbc:duckdb:/absolute/path/to/metadata.db`; username/password are not needed.
Add the compatible `org.duckdb:duckdb_jdbc:2.0.1.0` JAR to the plugin directory:
it is a test dependency, not bundled with the normal plugin. Initialize the file's
DuckLake metadata schema before starting Trino.

With DuckDB 2.0, initialize using `DUCKLAKE_VERSION '1.0', AUTOMATIC_MIGRATION FALSE`.
A 2.0 metadata write/checkpoint can upgrade the local DuckDB storage independently
of the DuckLake format. Rollback requires a consistent backup, not a driver downgrade.

Multiple connections in one JVM can share a DuckDB file. Multiple OS processes
cannot use it concurrently, even on the same host. A separate Trino worker is
another process; use PostgreSQL/MySQL for that deployment.

### File storage

S3 settings belong to each catalog:

```properties
fs.s3.enabled=true
s3.region=us-east-1
# For an S3-compatible service, also configure its endpoint and credentials:
# s3.endpoint=http://object-store:9000
# s3.path-style-access=true
```

For host-local files, configure Trino's local filesystem explicitly, for example
`fs.local.enabled=true` with an appropriate `local.location`, and use paths that
resolve inside that root. Legacy Hadoop-backed filesystem configuration uses
`fs.hadoop.enabled=true`. Native local roots and Hadoop's default filesystem are
not interchangeable: do not rewrite stored bare paths into file URIs blindly.
All scan nodes need real access to the same data; a local path does not create a
shared mount. Filesystem cache configuration is Trino-version-specific.

## Session and table properties

```sql
SET SESSION ducklake.read_snapshot_id = 5;
RESET SESSION ducklake.read_snapshot_id;
SET SESSION ducklake.write_deletion_vectors = true;
```

| Session property | Default | Meaning |
| --- | --- | --- |
| `read_snapshot_id` | Unset | Read a specific snapshot |
| `read_snapshot_timestamp` | Unset | Read at/before an ISO-8601 instant |
| `data_file_format` | Inherited | Only `parquet`; inherits the declared/latest format, or Parquet for an empty table |
| `write_deletion_vectors` | `false` | Write Puffin instead of Parquet positional tombstones |
| `write_row_lineage` | `true` | Preserve logical row IDs on UPDATE/MERGE rewrites |

Snapshot ID and timestamp session pins are mutually exclusive. Writes run only in
autocommit; a write inside `START TRANSACTION` is rejected. Each statement publishes
its own catalog snapshot, except CTAS, which creates the table in one snapshot and
publishes its rows in a second, so other queries can see the empty table meanwhile.
If a CTAS fails before its rows are published, the connector drops the table it
created during rollback; if the coordinator stops first, the empty table remains. It
keeps the table if the commit outcome is unknown, if another writer has added rows,
or if the name now refers to a different table. `CREATE OR REPLACE VIEW` replaces an existing view in a single snapshot.

| Table property | Type | Meaning |
| --- | --- | --- |
| `partitioned_by` | `ARRAY(VARCHAR)` | Columns/transforms, such as `ARRAY['region','year(event_date)','bucket(4,id)']` |
| `data_file_format` | `VARCHAR` | Only `parquet` |
| `location` | `VARCHAR` | Per-table path; URI locations are absolute, other locations are schema-relative; `..` is rejected |

Temporal transforms are `year`, `month`, `day`, and `hour` for supported date/timestamp
inputs; bucket partitioning supports equality-based pruning. Per-file ordering is
not global query ordering. Sorted writes apply only to the supported unpartitioned
Parquet scope, using a catalog sort specification.

## Types

Common mappings used by the supported read/write paths:

| DuckLake | Trino |
| --- | --- |
| `boolean` | `BOOLEAN` |
| `int8`, `int16`, `int32`, `int64` | `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT` |
| `float32`, `float64` | `REAL`, `DOUBLE` |
| `decimal(p,s)` | `DECIMAL(p,s)`, precision at most 38 |
| `varchar`, `blob` | `VARCHAR`, `VARBINARY` |
| `date` | `DATE` |
| `timestamp_s`, `timestamp_ms`, `timestamp`, `timestamp_ns` | `TIMESTAMP(0)`, `(3)`, `(6)`, `(9)` |
| `timestamptz` | `TIMESTAMP(6) WITH TIME ZONE` |
| `time`, `timetz` | `TIME(6)`, `TIME(6) WITH TIME ZONE` |
| `uuid` | `UUID` |
| `list`, `struct`, `map` | `ARRAY`, `ROW`, `MAP` with supported element/field types |
| `json` | Native `JSON`; top-level JSON writes use UTF-8 Parquet storage |

Important physical boundaries:

- `TIME(6)`, `TIMESTAMP(6) WITH TIME ZONE` and `UUID` are written, top-level or inside
  ROW/ARRAY/MAP, with the Parquet encodings DuckDB uses: INT64 `TIME(MICROS)`, INT64
  `TIMESTAMP(MICROS)` adjusted to UTC, and 16-byte `UUID`. Their file statistics and
  bucket partition values, and TIMESTAMP WITH TIME ZONE identity partition values, match
  DuckDB's. DuckLake stores `timestamptz` in microseconds, so CREATE TABLE and CTAS store
  a TIMESTAMP WITH TIME ZONE of lower precision as precision 6; a CTAS of a higher
  precision fails rather than rounding.
  Identity partitions on UUID and TIME columns are not supported.
- Two mapped types cannot be written to Parquet. CREATE TABLE accepts them, but INSERT,
  CTAS and row rewrites fail before writing a file, and DELETE/UPDATE/MERGE can fail the
  same way because they open a writer for the table:
  - `TIME WITH TIME ZONE`: Parquet has no time-with-time-zone type. DuckDB stores
    `timetz` as a UTC-normalized `TIME(MICROS)` without its offset, and Trino's Parquet
    reader cannot read such a column either.
  - `TIMESTAMP(0)`: DuckDB stores `timestamp_s` as `TIMESTAMP(MICROS)`, and the Trino
    Parquet library has no writer for `TIMESTAMP(0)` yet.
- Unsigned mappings widen `uint8/16/32/64` to `SMALLINT/INTEGER/BIGINT/DECIMAL(20,0)`.
  Writes validate the original range recursively through ROW/ARRAY/MAP, and DuckDB-written
  unsigned Parquet values are decoded exactly. Data-file imports into `uint128` are refused.
  Scalar `uint128` MAP keys must be canonical and unique; composite MAP keys containing
  `uint128` are refused because DuckDB key equality cannot be preserved for every sibling type.
- Parquet INTERVAL values are decoded to DuckDB-compatible VARCHAR text, with predicate
  pushdown disabled on those leaves. HUGEINT/UHUGEINT physical encodings and VARIANT file
  reads still have representation limits. Do not infer support from the mapper alone.
- Nested JSON writes and inlined maps with composite keys are not supported.
  Native nested JDBC STRUCT conversion requires source-era field order rather than
  guessing positions from the current schema.
- Geometry-family mappings expose binary values, not spatial operators or spatial
  pruning. No general lossless round-trip promise is made for unqualified encodings.
- ALTER permits a restricted widening set; old-file coercion and timestamp precision
  remain physical qualification boundaries. Narrowing, incompatible changes and
  list-element/map-value type changes are not supported.

## Hidden columns

Hidden columns require explicit quoting; they do not appear in `SELECT *` or `DESCRIBE`.

| Column | Type | Meaning |
| --- | --- | --- |
| `$path` | `VARCHAR` | Backing file path; NULL for inlined rows |
| `$snapshot_id` | `BIGINT` | Data-file begin snapshot; per-row begin snapshot for inline data |
| `$insert_snapshot_id` | `BIGINT` | Native-compatible per-row insertion snapshot; uses embedded file values when present, otherwise the file's begin snapshot |
| `$file_row_number` | `BIGINT` | Zero-based physical file position; NULL for inline data |
| `$row_id` | `BIGINT` | Embedded logical lineage ID, or a present file start plus position; NULL for inline data |
| `$file_size_bytes` | `BIGINT` | Backing file size; NULL for inline data |

If a file has neither embedded lineage nor a valid row-ID start, requesting its
logical `$row_id` fails rather than inventing one. Ordinary value/file-position reads
do not require that logical ID. DuckDB's unprefixed names are not aliases here.

Metadata tables are `<table>$files`, `<table>$snapshots`, `<table>$current_snapshot`
and `<table>$snapshot_changes`. Quote the full table name, for example `"orders$files"`.
Snapshot history is catalog-wide even when accessed through a table name.

## Change feeds and views

```sql
SELECT * FROM TABLE(ducklake.system.table_changes(
    schema_name => 'sales', table_name => 'orders',
    start_snapshot => 3, end_snapshot => 4));
```

`table_insertions` and `table_deletions` return `snapshot_id`, `rowid`, then data
columns. `table_changes` also prepends `change_type` after `rowid`; values are
`insert`, `delete`, `update_preimage`, and `update_postimage`.

Bounds are inclusive. Specify each bound by snapshot ID or by timestamp, never
both forms for one bound. The start is required; the end defaults to the current
snapshot. Data columns use the end-snapshot schema. Retained physical files/history
limit which changes remain readable. Logical row lineage is distinct from the
internal physical mutation locator.

Trino views need this connector's compatible view metadata. DuckDB-dialect views
are not exposed. A Trino-labelled view missing required metadata is refused with
`INVALID_VIEW`; recreate it through this connector rather than guessing its shape.

## Maintenance procedures

Call `CALL <catalog>.system.<procedure>(...)`. Named arguments make scope explicit.

| Procedure | Arguments and scope |
| --- | --- |
| `add_files` | `schema_name`, `table_name`, `files`, optional `allow_missing=false`, `ignore_extra_columns=false`, `hive_partitioning=false`, `file_format='parquet'` |
| `flush_inlined_data` | Optional `schema_name`, `table_name`; both selects one table, schema alone selects that schema, neither selects the catalog |
| `rewrite_data_files` | `schema_name`, `table_name`, optional `file_size_threshold='100MB'` (files below it are compacted), `target_file_size='512MB'`, `reclaim_sources_immediately=false`, `max_compacted_files=0` (source files per call; 0 is unlimited) |
| `remove_orphan_files` | Optional schema/table scope, `retention_threshold='7d'`, `dry_run=false`; at most 10,000 files per call, repeat to continue |
| `expire_snapshots` | Catalog-wide; age-based `retention_threshold='7d'` or explicit `snapshot_ids`, plus `dry_run=false` |
| `cleanup_old_files` | Catalog-wide; `retention_threshold='7d'`, `dry_run=false`; one bounded batch per call |

`ANALYZE <table>` refreshes catalog statistics. These procedures currently log their
outcomes rather than returning structured result tables.

### Operational safety

- Table-scoped procedures (`add_files`, `rewrite_data_files`, `flush_inlined_data`)
  enforce Trino `EXECUTE` plus normalized target table/column write privileges and fail
  closed on active row filters or column masks. Still treat `add_files` as a trusted
  privilege over supplied file paths.
- Catalog-wide maintenance procedures (`expire_snapshots`, `cleanup_old_files`,
  `remove_orphan_files`) require **both** Trino `EXECUTE` permission on the procedure
  **and** membership in this catalog's configured maintenance-admin allowlist
  (`ducklake.maintenance.admin-users` or `ducklake.maintenance.admin-groups`). The
  allowlist is empty by default (fail closed), rejects wildcards, matches exact
  Trino user/group names per catalog, and is never satisfied by per-table grants.
- `remove_orphan_files` is disabled by default (`ducklake.remove-orphan-files.storage-root-ownership=disabled`)
  and requires both maintenance-admin authorization and explicit `dedicated` ownership mode.
  Before listing or deleting (including `dry_run => true`), it validates canonical storage-root
  non-overlap against each registered DuckLake connector's warehouse, stored schema/table
  versions, retained data and delete files, and scheduled-deletion paths on the same Trino server.
  Dropping a table does not release its retained files. Bounded owner-history checks refuse
  storage location changes across retained versions, including in the sweeping catalog.
  The check rejects a scan root outside the
  catalog's dedicated root and fails closed if bounded verification cannot prove isolation.
  S3 and GCS locations sharing a bucket and overlapping key prefixes are treated as
  potentially aliased because an S3 interoperability endpoint can address GCS objects.
  S3 maintenance requires ordinary bucket authorities. Access-point aliases, ARNs, endpoint
  hostnames, and other unverifiable authorities are refused in roots and retained or scheduled paths.
  S3 orphan sweeps default to `ducklake.remove-orphan-files.s3-route-verification=unverified`
  and refuse to list or delete. Set `isolated` only with an explicit, fixed `s3.endpoint` and
  after isolating the Trino process from inherited endpoint, proxy, and AWS profile overrides.
  Known environment and JVM overrides, default AWS profile files, and inaccessible routing
  settings cause refusal. Security mapping, cross-region routing, configured proxies, and
  endpoint path overrides are also refused. Keep the route stable for the catalog lifetime:
  the endpoint must consistently serve one backing store for listing and deletion.
  Sibling metadata checks support direct PostgreSQL, MySQL, and file-backed DuckDB catalogs.
  Use qualified storage URIs for orphan sweeping. Unqualified paths, including absolute paths,
  are refused because Hadoop's effective default filesystem can come from the classpath.
  Local orphan sweeps accept `local:///` and `file:///` only through Trino's verified native
  local filesystem, which the sweep traverses without following symlinks. Hadoop-backed
  `file:///` paths are refused before listing. Native local ownership and listing checks use
  filesystem file keys as well as real paths. A missing reference uses the identity of its
  nearest existing parent directory and the remaining relative path. The final sibling check
  compares the bounded set of candidate file and ancestor directory keys, including the scan
  root, with sibling ownership. The sweep refuses native paths whose identity cannot be verified.
  Native local sweeps require readable Linux `/proc/self/mountinfo`. They refuse mounts at
  or below the sweep root and any mount of a filesystem subtree in the namespace, even when
  its destination is elsewhere. Native catalog roots, retained paths, and sibling locations must
  have verifiable backing on ext2, ext3, ext4, XFS, or tmpfs. Network filesystems, FUSE, overlay,
  unknown filesystem types, and ambiguous stacked mounts are refused for those paths.
  The mount table is checked again before deletion. Changes to unrelated mounts with
  verifiably separate coverage do not block the sweep.
  On the same Trino server, `add_files` holds shared storage access from file validation
  through commit; orphan deletion holds exclusive access across the final isolation check.
  Orphan sweeps refuse active DuckLake writes on the coordinator before listing and again
  before deletion. INSERT, CTAS, and MERGE hold a lease through commit or rollback;
  rewrite and flush hold one from output creation through publication. An unknown write
  outcome blocks sweeps on that coordinator until it is reconciled and the coordinator restarted.
  `remove_orphan_files` refuses any HDFS location found during isolation checks, including
  configured warehouse roots and sibling locations. Supporting HDFS requires an API that
  verifies namespace and inode identity across endpoint aliases and reserved paths.
  Because Trino's connector SPI cannot inspect
  non-DuckLake catalogs or external engines (DuckDB, Spark, other Trino clusters), operators
  must still guarantee exclusive storage ownership before enabling `dedicated` mode.
  Keep external writers and writers on other coordinators quiescent throughout the sweep.
- Flush inlined rows before DELETE/UPDATE/MERGE. Explicit flush of an unsupported
  partitioned table errors; wider flush scopes skip partitioned tables. A table whose
  live inlined rows exceed `ducklake.read.max-physical-rows` is refused before anything
  is written.
- Imported files are registered in place, not copied. Hive partition imports support
  identity partitions; transformed hive partition imports are rejected. Missing
  nested fields and physical type mismatches have additional limits. Hive TIMESTAMPTZ
  paths must carry a fixed numeric offset or a rule-independent UTC/GMT offset: zone-less
  values and named/region zones are rejected because DuckDB's session/ICU interpretation
  cannot be reproduced safely. Use an explicit fixed offset for those imports.
- Snapshot expiration destroys selected history but only schedules newly unowned
  files. `cleanup_old_files` performs the later physical deletion. The latest
  snapshot cannot be expired. Explicit snapshot IDs bypass the age floor.
- Cleanup selects at most one configured batch. Repeat calls for more work. Owner
  reference pages (retained data/delete files and younger/equal/future/undated scheduled
  queue entries under the same cutoff) share the per-call reference budget; exceeding a
  bound fails before deletion/cancellation, and eligible entries matching or overlapping
  a protected scheduled entry are deferred without acknowledging ineligible rows.
- Orphan removal targets old, unreferenced DuckLake-managed residue, not arbitrary
  foreign files (`.lance` dataset detection checks path ancestor segments only, never
  URI bucket/authority). Within one pinned read session it captures the head snapshot
  and pages retained data/delete references plus all scheduled-deletion queue entries
  (including young and undated rows) under `ducklake.cleanup.batch-size`, then bounds
  aggregate catalog-reference and filesystem traversal (`ducklake.cleanup.max-reference-files`)
  plus resolved path sizes before any deletion. Positively identified native-local roots
  stream lazily from `LocalFileSystem.toFilePath` (failing closed on symlinks under root
  and literal backslashes) instead of using Trino's eager `LocalFileIterator`; unknown
  local wrappers fail closed. Enumeration
  continues through bounds past the 10,000-file deletion cap so budget exhaustion or
  late invalid entries abort with zero deletions. Before live deletion, a fresh head
  snapshot check aborts on concurrent catalog commits (`TRANSACTION_CONFLICT`); this
  is not a cross-engine physical lease, so concurrent aged-file imports (`add_files`)
  must still be excluded operationally. Cancellation checks honor thread interruption
  and connector shutdown before effects, though Trino 483/484 `CallTask` does not
  deliver `KILL QUERY` to a running procedure. Empty directories remain. Do not use it
  as a generic directory cleaner.
- Dry runs perform safety checks without mutation. Ambiguous/noncanonical path
  identities fail closed; mixed Hadoop/native namespaces are not silently normalized.
- Retention is a grace period, not a reader lease or cross-engine import/cleanup lock.
  Do not overlap independent cleaners/importers on shared objects. Failed/deferred
  oldest cleanup requests can require operator attention before later batches progress.
