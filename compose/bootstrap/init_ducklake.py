"""Bootstrap a DuckLake 1.0 catalog into PostgreSQL via DuckDB's ducklake extension.

Idempotent: re-running against an already-initialized DuckLake 1.0 catalog reuses
the existing metadata tables without migrating them. Fails loudly if the attached
catalog's stored DuckLake version is not 1.0 (preserving the shared Trino/Doris
1.0 storage boundary under DuckDB 2.0.1+).
"""

import os
import sys
import time

import duckdb

DUCKLAKE_FORMAT_VERSION = "1.0"
METADATA_CATALOG = "lake_meta"

TPCH_TABLES = (
    "region",
    "nation",
    "supplier",
    "customer",
    "part",
    "partsupp",
    "orders",
    "lineitem",
)


def build_attach_sql(
    attach_uri: str,
    data_path: str,
    metadata_catalog: str = METADATA_CATALOG,
    ducklake_version: str = DUCKLAKE_FORMAT_VERSION,
) -> str:
    return (
        f"ATTACH '{attach_uri}' AS lake ("
        f"DATA_PATH '{data_path}', "
        f"METADATA_CATALOG '{metadata_catalog}', "
        f"DUCKLAKE_VERSION '{ducklake_version}', "
        f"AUTOMATIC_MIGRATION FALSE)"
    )


def verify_catalog_version(
    con: duckdb.DuckDBPyConnection,
    metadata_catalog: str = METADATA_CATALOG,
    expected_version: str = DUCKLAKE_FORMAT_VERSION,
) -> str:
    row = con.execute(
        f'SELECT value FROM "{metadata_catalog}".ducklake_metadata WHERE key = \'version\''
    ).fetchone()
    actual = row[0] if row else None
    if actual != expected_version:
        raise RuntimeError(
            f"Expected DuckLake catalog version '{expected_version}', found {actual!r}; "
            "refusing to cross the 1.0 storage boundary."
        )
    return actual


def main() -> int:
    pg_host = os.environ["PG_HOST"]
    pg_port = os.environ.get("PG_PORT", "5432")
    pg_db = os.environ["PG_DB"]
    pg_user = os.environ["PG_USER"]
    pg_password = os.environ["PG_PASSWORD"]

    s3_endpoint = os.environ["S3_ENDPOINT"]
    s3_key_id = os.environ["S3_KEY_ID"]
    s3_secret = os.environ["S3_SECRET"]
    s3_bucket = os.environ["S3_BUCKET"]
    s3_data_prefix = os.environ.get("S3_DATA_PREFIX", "data/")
    # These default to the MinIO local-dev profile. Override per-environment for
    # real S3 / S3-compatible providers (OVH, AWS, R2, etc.).
    s3_use_ssl = os.environ.get("S3_USE_SSL", "false").lower() in ("1", "true", "yes")
    s3_url_style = os.environ.get("S3_URL_STYLE", "path")
    s3_region = os.environ.get("S3_REGION", "")

    tpch_scale_factor = float(os.environ.get("TPCH_SCALE_FACTOR", "0") or "0")
    tpch_schema = os.environ.get("TPCH_SCHEMA", "tpch")

    data_path = f"s3://{s3_bucket}/{s3_data_prefix}"
    attach_uri = (
        f"ducklake:postgres:dbname={pg_db} host={pg_host} port={pg_port} "
        f"user={pg_user} password={pg_password}"
    )

    print(f"DuckDB version: {duckdb.__version__}", flush=True)
    print(f"Postgres: {pg_user}@{pg_host}:{pg_port}/{pg_db}", flush=True)
    print(f"S3: endpoint={s3_endpoint} data_path={data_path}", flush=True)

    con = duckdb.connect()
    con.execute("INSTALL ducklake")
    con.execute("LOAD ducklake")
    con.execute("INSTALL postgres")
    con.execute("LOAD postgres")
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")

    secret_sql = f"""
        CREATE SECRET lake_s3 (
            TYPE S3,
            KEY_ID ?,
            SECRET ?,
            ENDPOINT ?,
            URL_STYLE '{s3_url_style}',
            USE_SSL {'true' if s3_use_ssl else 'false'}
            {", REGION '" + s3_region + "'" if s3_region else ""}
        )
    """
    con.execute(secret_sql, [s3_key_id, s3_secret, s3_endpoint])

    attach_sql = build_attach_sql(attach_uri, data_path)
    last_err: Exception | None = None
    for attempt in range(1, 31):
        try:
            con.execute(attach_sql)
            break
        except duckdb.InvalidInputException as exc:
            print(f"ATTACH rejected (non-retryable): {exc}", file=sys.stderr, flush=True)
            return 1
        except Exception as exc:
            last_err = exc
            print(f"ATTACH attempt {attempt} failed: {exc}", flush=True)
            time.sleep(2)
    else:
        print(f"ATTACH never succeeded: {last_err}", file=sys.stderr, flush=True)
        return 1

    try:
        actual_version = verify_catalog_version(con)
    except Exception as exc:
        print(f"DuckLake version verification failed: {exc}", file=sys.stderr, flush=True)
        try:
            con.execute("DETACH lake")
        except Exception:
            pass
        return 1
    print(
        f"Verified DuckLake catalog version: {actual_version} (AUTOMATIC_MIGRATION FALSE).",
        flush=True,
    )

    # `duckdb_tables()` eagerly loads per-table stats through the DuckLake extension.
    # As of DuckDB 1.5.2 the extension errors out on any data file row whose stats are
    # incomplete (e.g. tables written by trino-ducklake's `data_file_format = 'duckdb'`
    # path, which intentionally skips column-stats extraction in Phase 1). Treat this
    # status banner as best-effort so a partially-populated lake doesn't break bootstrap.
    try:
        rows = con.execute(
            "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake'"
        ).fetchone()
        print(f"DuckLake catalog ready ({rows[0]} catalog tables visible).", flush=True)
    except Exception as exc:
        print(
            f"DuckLake catalog attached. Stats query failed (non-fatal): {exc}",
            flush=True,
        )

    if tpch_scale_factor > 0:
        seed_tpch(con, tpch_scale_factor, tpch_schema)
    else:
        print("TPC-H seeding skipped (TPCH_SCALE_FACTOR=0).", flush=True)

    con.execute("DETACH lake")
    return 0


def seed_tpch(
    con: duckdb.DuckDBPyConnection,
    tpch_scale_factor: float,
    tpch_schema: str,
) -> None:
    # See note above on `duckdb_tables()` and incomplete stats in
    # connector-written duckdb-format files. Fall back to information_schema if
    # the function-form query fails — that path uses Postgres metadata directly
    # and doesn't trigger the DuckLake extension's stats path.
    try:
        existing = {
            row[0]
            for row in con.execute(
                "SELECT table_name FROM duckdb_tables() "
                "WHERE database_name = 'lake' AND schema_name = ?",
                [tpch_schema],
            ).fetchall()
        }
    except Exception as exc:
        print(
            f"duckdb_tables() failed ({exc}); falling back to information_schema.",
            flush=True,
        )
        existing = {
            row[0]
            for row in con.execute(
                "SELECT table_name FROM lake.information_schema.tables "
                "WHERE table_schema = ?",
                [tpch_schema],
            ).fetchall()
        }
    missing = [t for t in TPCH_TABLES if t not in existing]
    if not missing:
        print(
            f"TPC-H schema lake.{tpch_schema} already populated "
            f"({len(existing)} tables); skipping dbgen.",
            flush=True,
        )
        return

    print(
        f"Generating TPC-H at sf={tpch_scale_factor} into lake.{tpch_schema} "
        f"(missing: {', '.join(missing)})",
        flush=True,
    )
    con.execute("INSTALL tpch")
    con.execute("LOAD tpch")
    con.execute(f"CALL dbgen(sf = {tpch_scale_factor})")

    con.execute(f'CREATE SCHEMA IF NOT EXISTS lake."{tpch_schema}"')

    for table in missing:
        print(f"  -> lake.{tpch_schema}.{table}", flush=True)
        con.execute(
            f'CREATE TABLE lake."{tpch_schema}"."{table}" AS '
            f'SELECT * FROM memory.main."{table}"'
        )

    counts = con.execute(
        f"""
        SELECT table_name, estimated_size
        FROM duckdb_tables()
        WHERE database_name = 'lake' AND schema_name = ?
        ORDER BY table_name
        """,
        [tpch_schema],
    ).fetchall()
    print("TPC-H seed complete:", flush=True)
    for name, size in counts:
        print(f"  lake.{tpch_schema}.{name}: ~{size} rows", flush=True)


if __name__ == "__main__":
    sys.exit(main())
