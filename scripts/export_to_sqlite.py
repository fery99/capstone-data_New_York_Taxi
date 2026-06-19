"""Optional helper: load the pipeline's CSV outputs into a local SQLite file
so they can be browsed and queried with a SQL client such as DBeaver.

Not part of the graded ETL pipeline - purely a convenience for inspecting
results. Reads each CSV in chunks so memory stays low even for the full
3.7M-row mart.

Usage:
    python scripts/export_to_sqlite.py
    python scripts/export_to_sqlite.py --out ./data/taxi.db --chunksize 200000

Produces ./data/taxi.db with three tables: mart, valid, quarantine.
Open that file in DBeaver via: New Connection -> SQLite -> Path = data/taxi.db
"""

from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def load_csv_to_table(csv_path: Path, conn: sqlite3.Connection, table: str, chunksize: int) -> int:
    if not csv_path.exists():
        print(f"  skip '{table}': {csv_path} not found (run the pipeline first)")
        return 0

    total = 0
    for i, chunk in enumerate(pd.read_csv(csv_path, chunksize=chunksize, low_memory=False)):
        chunk.to_sql(table, conn, if_exists="replace" if i == 0 else "append", index=False)
        total += len(chunk)
    print(f"  loaded '{table}': {total:,} rows <- {csv_path}")
    return total


def main() -> None:
    parser = argparse.ArgumentParser(description="Load ETL CSV outputs into SQLite for DBeaver.")
    parser.add_argument("--out", default=str(PROJECT_ROOT / "data" / "taxi.db"),
                        help="Path to the SQLite file to create.")
    parser.add_argument("--chunksize", type=int, default=200_000,
                        help="Rows per chunk while streaming each CSV into SQLite.")
    args = parser.parse_args()

    mart_csvs = sorted((PROJECT_ROOT / "data" / "mart").glob("*.csv"))
    valid_csv = PROJECT_ROOT / "data" / "mart_cleaned" / "valid.csv"
    quarantine_csv = PROJECT_ROOT / "data" / "mart_cleaned" / "quarantine.csv"

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.unlink(missing_ok=True)

    print(f"Building {out_path} ...")
    conn = sqlite3.connect(str(out_path))
    try:
        if mart_csvs:
            load_csv_to_table(mart_csvs[0], conn, "mart", args.chunksize)
        else:
            print("  skip 'mart': no CSV found in data/mart/ (run the pipeline first)")
        load_csv_to_table(valid_csv, conn, "valid", args.chunksize)
        load_csv_to_table(quarantine_csv, conn, "quarantine", args.chunksize)
        conn.commit()
    finally:
        conn.close()

    print(f"\nDone -> {out_path}")
    print("Open in DBeaver: New Database Connection > SQLite > Path = the file above.")


if __name__ == "__main__":
    main()
