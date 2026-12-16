# Trino DuckLake 0.7.0 — Trino 483 and 484

Use the archive matching your Trino server version. Replace the entire plugin
directory on every coordinator and worker. This release uses catalog library
**0.22.0** and targets DuckLake format **1.0**.

## Before upgrading from 0.6.0

- Remove `system.remove_orphan_files` calls from scheduled jobs and remove
  `ducklake.remove-orphan-files.*` properties from catalog configuration.
  `cleanup_old_files` processes the catalog deletion queue only. It does not
  search storage for unpublished files.
- To run `expire_snapshots` or `cleanup_old_files`, grant Trino `EXECUTE`
  and configure `ducklake.maintenance.admin-users` or
  `ducklake.maintenance.admin-groups`. Both allowlists default to empty.
  Table procedures now check target privileges, row filters and column masks.
- Check Hive paths and defaults for nonstandard numeric literals. Use ASCII
  base-10 integers and fixed-point decimals. Hex, binary, digit separators,
  exponents and fractional integer casts are unsupported for these types.
  Existing paths with unsupported values may fail to read. Use explicit fixed
  offsets for Hive `TIMESTAMPTZ` values.

## Other changes

- Rewrites preserve historical defaults and partition values. Inserts and
  MERGE inserts use supported current column defaults for omitted columns.
- Improved inline value decoding, temporal statistics, change-feed planning
  and unsigned Parquet reads.
- Partition writers are capped. Sorted inserts spill to worker-local storage,
  and MERGE uses less memory for delete positions.

See the [connector reference](../../../REFERENCE.md) for limits and configuration.
