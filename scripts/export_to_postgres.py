"""Optional helper: load the pipeline's CSV outputs into PostgreSQL so they
can be browsed and queried with a SQL client such as DBeaver.

Not part of the graded ETL pipeline - purely a convenience for inspecting
results. Requires a running PostgreSQL instance; the easiest way to get one
is the "postgres" service in docker-compose.yml:

    docker compose up -d postgres

Requires extra dependencies (not in the main requirements.txt):

    pip install -r scripts/requirements-dbeaver.txt

Usage:
    python scripts/export_to_postgres.py
    python scripts/export_to_postgres.py --chunksize 50000

Connection settings come from POSTGRES_HOST / POSTGRES_PORT / POSTGRES_DB /
POSTGRES_USER / POSTGRES_PASSWORD (matching docker-compose.yml defaults), or
the equivalent --host/--port/... CLI flags.

Produces three tables: mart, valid, quarantine.
Open them in DBeaver via: New Database Connection -> PostgreSQL ->
host=localhost, port=5432, database=nyc_taxi, user=taxi, password=taxi.
"""

from __future__ import annotations

import argparse
import csv
import os
from io import StringIO
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, types as satypes
from sqlalchemy.exc import OperationalError

PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Columns that are numeric in our schema. Forced to Float on table creation -
# see the comment in _numeric_dtype_overrides for why this matters.
NUMERIC_COLUMNS = {
    "vendor_id", "passenger_count", "trip_distance", "ratecode_id",
    "pu_location_id", "do_location_id", "payment_type",
    "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge",
    "airport_fee", "cbd_congestion_fee", "trip_duration_minutes",
    "pickup_hour",
}
DATE_COLUMNS = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "pickup_date"]


def _env(name: str, default: str) -> str:
    return os.environ.get(name, "").strip() or default


def _numeric_dtype_overrides(columns) -> dict:
    """Force every known numeric column to DOUBLE PRECISION.

    Each CSV chunk has its dtypes inferred independently by pandas, so a
    chunk with no missing values can look like an integer while a later
    chunk with a NaN looks like a float. PostgreSQL's COPY (used by
    psql_insert_copy below) enforces the table's column type strictly, so
    that mismatch would abort the load partway through a multi-minute run.
    Forcing float keeps every chunk compatible with the table created from
    the first one.
    """
    return {c: satypes.Float() for c in columns if c in NUMERIC_COLUMNS}


def psql_insert_copy(table, conn, keys, data_iter):
    """Bulk-insert via PostgreSQL COPY instead of row-by-row INSERT.

    This is the pattern from the pandas docs (io.sql, "Inserting data with a
    custom function") - essential here since the mart has millions of rows
    and plain to_sql INSERTs would take far too long.
    """
    dbapi_conn = conn.connection
    with dbapi_conn.cursor() as cur:
        buf = StringIO()
        writer = csv.writer(buf)
        writer.writerows(data_iter)
        buf.seek(0)

        columns = ", ".join(f'"{k}"' for k in keys)
        table_name = f'"{table.schema}"."{table.name}"' if table.schema else f'"{table.name}"'
        cur.copy_expert(sql=f"COPY {table_name} ({columns}) FROM STDIN WITH CSV", file=buf)


def load_csv_to_table(csv_path: Path, engine, table: str, chunksize: int) -> int:
    if not csv_path.exists():
        print(f"  skip '{table}': {csv_path} not found (run the pipeline first)")
        return 0

    total = 0
    reader = pd.read_csv(
        csv_path, chunksize=chunksize, low_memory=False, parse_dates=DATE_COLUMNS
    )
    for i, chunk in enumerate(reader):
        chunk.to_sql(
            table, engine,
            if_exists="replace" if i == 0 else "append",
            index=False,
            method=psql_insert_copy,
            dtype=_numeric_dtype_overrides(chunk.columns),
        )
        total += len(chunk)
    print(f"  loaded '{table}': {total:,} rows <- {csv_path}")
    return total


def main() -> None:
    parser = argparse.ArgumentParser(description="Load ETL CSV outputs into PostgreSQL for DBeaver.")
    parser.add_argument("--host", default=_env("POSTGRES_HOST", "localhost"))
    parser.add_argument("--port", default=_env("POSTGRES_PORT", "5432"))
    parser.add_argument("--db", default=_env("POSTGRES_DB", "nyc_taxi"))
    parser.add_argument("--user", default=_env("POSTGRES_USER", "taxi"))
    parser.add_argument("--password", default=_env("POSTGRES_PASSWORD", "taxi"))
    parser.add_argument("--chunksize", type=int, default=200_000,
                        help="Rows per chunk while streaming each CSV into PostgreSQL.")
    args = parser.parse_args()

    mart_csvs = sorted((PROJECT_ROOT / "data" / "mart").glob("*.csv"))
    valid_csv = PROJECT_ROOT / "data" / "mart_cleaned" / "valid.csv"
    quarantine_csv = PROJECT_ROOT / "data" / "mart_cleaned" / "quarantine.csv"

    url = f"postgresql+psycopg2://{args.user}:{args.password}@{args.host}:{args.port}/{args.db}"
    print(f"Connecting to postgresql://{args.user}@{args.host}:{args.port}/{args.db} ...")
    engine = create_engine(url)

    try:
        if mart_csvs:
            load_csv_to_table(mart_csvs[0], engine, "mart", args.chunksize)
        else:
            print("  skip 'mart': no CSV found in data/mart/ (run the pipeline first)")
        load_csv_to_table(valid_csv, engine, "valid", args.chunksize)
        load_csv_to_table(quarantine_csv, engine, "quarantine", args.chunksize)
    except OperationalError as exc:
        raise SystemExit(
            "Could not connect to PostgreSQL. Is the container running?\n"
            "  Start it with: docker compose up -d postgres\n"
            f"  Details: {exc}"
        ) from exc
    finally:
        engine.dispose()

    print("\nDone. Open in DBeaver: New Database Connection > PostgreSQL ->")
    print(f"  host={args.host}  port={args.port}  database={args.db}  user={args.user}")


if __name__ == "__main__":
    main()
