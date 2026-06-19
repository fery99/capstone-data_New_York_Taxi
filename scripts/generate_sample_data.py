"""Generate a tiny synthetic dataset for offline testing.

This is a developer convenience only - the real pipeline downloads the actual
NYC data from ``DATA_URL``. It creates a small parquet that mimics the yellow
taxi schema (including some intentionally invalid rows) plus a matching
``taxi_zone_lookup.csv`` so you can exercise the full pipeline without network
access::

    python scripts/generate_sample_data.py --rows 2000 --out ./_sandbox

Then run, e.g.::

    python -m app.main all \
        --data-url ./_sandbox/yellow_tripdata_2026-01.parquet \
        --zone-url ./_sandbox/taxi_zone_lookup.csv
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd


def build_trips(rows: int, seed: int = 42) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    start = pd.Timestamp("2026-01-01")
    pickup = start + pd.to_timedelta(rng.integers(0, 31 * 24 * 60, rows), unit="m")
    duration = rng.integers(1, 60, rows)  # minutes
    dropoff = pickup + pd.to_timedelta(duration, unit="m")

    df = pd.DataFrame(
        {
            "VendorID": rng.integers(1, 3, rows),
            "tpep_pickup_datetime": pickup,
            "tpep_dropoff_datetime": dropoff,
            "passenger_count": rng.integers(1, 5, rows),
            "trip_distance": rng.uniform(0.5, 20, rows).round(2),
            "RatecodeID": rng.integers(1, 7, rows),
            "store_and_fwd_flag": rng.choice(["Y", "N"], rows, p=[0.02, 0.98]),
            "PULocationID": rng.integers(1, 266, rows),
            "DOLocationID": rng.integers(1, 266, rows),
            "payment_type": rng.integers(0, 5, rows),
            "fare_amount": rng.uniform(3, 80, rows).round(2),
            "extra": rng.uniform(0, 5, rows).round(2),
            "mta_tax": np.full(rows, 0.5),
            "tip_amount": rng.uniform(0, 20, rows).round(2),
            "tolls_amount": rng.uniform(0, 10, rows).round(2),
            "improvement_surcharge": np.full(rows, 1.0),
            "total_amount": rng.uniform(5, 120, rows).round(2),
            "congestion_surcharge": rng.choice([0.0, 2.5], rows),
            "Airport_fee": rng.choice([0.0, 1.75], rows),
            "cbd_congestion_fee": rng.choice([0.0, 0.75], rows),
        }
    )

    # Inject invalid rows so the data quality stage has something to quarantine.
    n_bad = max(5, rows // 50)
    bad_dur = rng.choice(rows, n_bad, replace=False)
    df.loc[bad_dur, "tpep_dropoff_datetime"] = df.loc[bad_dur, "tpep_pickup_datetime"]
    bad_dist = rng.choice(rows, n_bad, replace=False)
    df.loc[bad_dist, "trip_distance"] = 0.0
    return df


def build_zone_lookup() -> pd.DataFrame:
    boroughs = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR"]
    services = ["Yellow Zone", "Boro Zone", "Airports"]
    ids = list(range(1, 266))
    return pd.DataFrame(
        {
            "LocationID": ids,
            "Borough": [boroughs[i % len(boroughs)] for i in ids],
            "Zone": [f"Sample Zone {i}" for i in ids],
            "service_zone": [services[i % len(services)] for i in ids],
        }
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic taxi data for testing.")
    parser.add_argument("--rows", type=int, default=2000, help="Number of trip rows.")
    parser.add_argument("--out", default="./_sandbox", help="Output directory.")
    parser.add_argument("--row-group-size", type=int, default=500,
                        help="Parquet row group size (small => multiple groups => parallelism).")
    args = parser.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    trips = build_trips(args.rows)
    parquet_path = out / "yellow_tripdata_2026-01.parquet"
    trips.to_parquet(parquet_path, index=False, row_group_size=args.row_group_size)

    zones = build_zone_lookup()
    zone_path = out / "taxi_zone_lookup.csv"
    zones.to_csv(zone_path, index=False)

    print(f"Wrote {len(trips)} trips -> {parquet_path}")
    print(f"Wrote {len(zones)} zones -> {zone_path}")


if __name__ == "__main__":
    main()
