# Trino DuckLake 0.6.0 — Trino 483 and 484

This version uses catalog **0.20.0** and DuckDB **2.0.1** for interoperability.
Use the ZIP or tar.gz matching your Trino version. Replace the entire plugin
directory on every coordinator and worker together. Do not combine JARs from
the two targets. The normal build still targets DuckLake **1.0**.

- Orphan cleanup uses bounded, snapshot-consistent ownership pages. All queued
  paths, including young and undated requests, remain protected. Scheduled
  cleanup defers paths that overlap a protected request. Review the limits
  and path restrictions in [the reference](../../../REFERENCE.md); dry-run
  before deletion and coordinate with other engines. No file lease is acquired.
- Split planning pages active files and partition values. Plans exceeding
  resource limits fail instead of returning a partial result. Closing a change
  feed releases readers even if a concurrent open has not yet returned.
- The experimental final-1.1 reader is not enabled in release archives.
  The catalog's [known JDBC end-of-day limitation](https://github.com/duckdb/duckdb-java/issues/448)
  remains; `24:00:00` is not silently interpreted as midnight.
