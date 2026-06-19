"""Transform stage: clean, enrich and standardise the raw taxi data.

What it does (per the specification):
  * standardise column names to ``snake_case``;
  * parse datetime columns and coerce fee columns to ``float``;
  * derive ``trip_duration_minutes``, ``pickup_date``, ``pickup_hour``,
    ``pickup_day_name``, ``is_weekend`` and ``time_period``;
  * map ``payment_type`` and ``store_and_fwd_flag`` codes to readable labels;
  * join ``PULocationID`` / ``DOLocationID`` to the taxi-zone lookup table.

Because the file has ~3.7M rows, the work is split across **multiple
processes** (``ProcessPoolExecutor``). When the parquet file exposes several
row groups, each worker reads its own row groups straight from disk (minimal
inter-process traffic); otherwise the frame is split into chunks. Either way
each worker writes one ``part-XXX.parquet`` into ``data/transformed``.
"""

from __future__ import annotations

import re
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from app.config import Config
from app.logger import get_logger

# --- Standardisation rules ---------------------------------------------------
_SNAKE_RE_1 = re.compile(r"(.)([A-Z][a-z]+)")
_SNAKE_RE_2 = re.compile(r"([a-z0-9])([A-Z])")

# Standardised datetime column names (already snake_case in the source).
PICKUP_COL = "tpep_pickup_datetime"
DROPOFF_COL = "tpep_dropoff_datetime"

# Columns that must be numeric/float so they can be aggregated.
FEE_COLUMNS = [
    "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge",
    "airport_fee", "cbd_congestion_fee",
]

# Categorical code -> human readable label.
PAYMENT_TYPE_MAP = {
    0: "Unknown",
    1: "Credit Card",
    2: "Cash",
    3: "No Charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided Trip",
}
STORE_FWD_MAP = {"Y": "Store and Forward", "N": "Normal"}

# time_period bins on the pickup hour (0-23).
TIME_PERIOD_BINS = [-1, 5, 10, 15, 19, 23]
TIME_PERIOD_LABELS = ["Late Night", "Morning", "Afternoon", "Evening Rush", "Night"]

PART_PREFIX = "part-"


def split_frame(df: pd.DataFrame, n_parts: int) -> list[pd.DataFrame]:
    """Split a DataFrame into up to ``n_parts`` row-wise chunks (keeps dtypes)."""
    n = len(df)
    bounds = [round(i * n / n_parts) for i in range(n_parts + 1)]
    return [
        df.iloc[bounds[i]:bounds[i + 1]]
        for i in range(n_parts)
        if bounds[i + 1] > bounds[i]
    ]


def to_snake_case(name: str) -> str:
    """Convert an arbitrary column name to ``snake_case``.

    ``VendorID`` -> ``vendor_id``, ``RatecodeID`` -> ``ratecode_id``,
    ``Airport_fee`` -> ``airport_fee``, ``PULocationID`` -> ``pu_location_id``.
    """
    s = _SNAKE_RE_1.sub(r"\1_\2", str(name).strip())
    s = _SNAKE_RE_2.sub(r"\1_\2", s)
    s = re.sub(r"__+", "_", s)
    return s.lower()


# =============================================================================
# Pure transformation helpers (operate on a DataFrame, no I/O)
# =============================================================================
def standardize_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Rename to snake_case, parse datetimes and coerce fee columns to float."""
    df = df.rename(columns={c: to_snake_case(c) for c in df.columns})

    for col in (PICKUP_COL, DROPOFF_COL):
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

    for col in FEE_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")

    if "trip_distance" in df.columns:
        df["trip_distance"] = pd.to_numeric(df["trip_distance"], errors="coerce").astype("float64")

    return df


def add_datetime_features(df: pd.DataFrame) -> pd.DataFrame:
    """Derive the date/time enrichment columns from the pickup/dropoff times."""
    pickup = df[PICKUP_COL]
    dropoff = df[DROPOFF_COL]

    df["trip_duration_minutes"] = (
        (dropoff - pickup).dt.total_seconds() / 60.0
    ).round(2)
    df["pickup_date"] = pickup.dt.date
    df["pickup_hour"] = pickup.dt.hour.astype("Int64")
    df["pickup_day_name"] = pickup.dt.day_name()
    df["is_weekend"] = pickup.dt.dayofweek >= 5

    # Cast to float so a missing pickup time (NaT -> <NA>) is handled by cut.
    df["time_period"] = pd.cut(
        df["pickup_hour"].astype("float64"),
        bins=TIME_PERIOD_BINS,
        labels=TIME_PERIOD_LABELS,
        right=True,
        include_lowest=True,
    ).astype("object")
    return df


def map_categoricals(df: pd.DataFrame) -> pd.DataFrame:
    """Add readable labels for ``payment_type`` and ``store_and_fwd_flag``."""
    if "payment_type" in df.columns:
        codes = pd.to_numeric(df["payment_type"], errors="coerce").astype("Int64")
        df["payment_type_desc"] = codes.map(PAYMENT_TYPE_MAP).astype("object").fillna("Unknown")

    if "store_and_fwd_flag" in df.columns:
        flag = df["store_and_fwd_flag"].astype("object").str.strip().str.upper()
        df["store_and_fwd_flag_desc"] = flag.map(STORE_FWD_MAP).fillna("Unknown")

    return df


def join_zones(df: pd.DataFrame, zone_maps: dict[str, dict[int, str]]) -> pd.DataFrame:
    """Attach borough/zone/service-zone for pickup and dropoff locations."""
    pairs = [("pu_location_id", "pickup"), ("do_location_id", "dropoff")]
    for id_col, prefix in pairs:
        if id_col not in df.columns:
            continue
        ids = pd.to_numeric(df[id_col], errors="coerce").astype("Int64")
        df[f"{prefix}_borough"] = ids.map(zone_maps["borough"]).fillna("Unknown")
        df[f"{prefix}_zone"] = ids.map(zone_maps["zone"]).fillna("Unknown")
        df[f"{prefix}_service_zone"] = ids.map(zone_maps["service_zone"]).fillna("Unknown")
    return df


def transform_frame(df: pd.DataFrame, zone_maps: dict[str, dict[int, str]]) -> pd.DataFrame:
    """Apply the full transformation chain to a single DataFrame."""
    df = standardize_columns(df)
    df = add_datetime_features(df)
    df = map_categoricals(df)
    df = join_zones(df, zone_maps)
    return df


# =============================================================================
# Process-pool workers (must be importable, module-level functions)
# =============================================================================
def _worker_from_row_groups(
    parquet_path: str,
    row_groups: list[int],
    zone_maps: dict[str, dict[int, str]],
    out_path: str,
) -> tuple[str, int]:
    """Read assigned row groups from disk, transform, and write one part file."""
    table = pq.ParquetFile(parquet_path).read_row_groups(row_groups)
    df = transform_frame(table.to_pandas(), zone_maps)
    df.to_parquet(out_path, index=False)
    return out_path, len(df)


def _worker_from_frame(
    df: pd.DataFrame,
    zone_maps: dict[str, dict[int, str]],
    out_path: str,
) -> tuple[str, int]:
    """Transform an in-memory chunk and write one part file."""
    df = transform_frame(df, zone_maps)
    df.to_parquet(out_path, index=False)
    return out_path, len(df)


# =============================================================================
# Orchestrator
# =============================================================================
class Transformer:
    """Run the transform stage and write parts to ``data/transformed``."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.log = get_logger(config.log_file)

    def run(self) -> list[Path]:
        self.config.ensure_dirs()
        src = self.config.raw_parquet_path
        if not src.exists():
            raise FileNotFoundError(
                f"Raw parquet not found: {src}. Run the extract stage first."
            )

        zone_maps = self._load_zone_maps()
        self._clear_existing_parts()

        workers = max(1, self.config.max_workers)
        num_row_groups = pq.ParquetFile(src).num_row_groups
        self.log.info(
            "[transform] Source has %d row group(s); using up to %d worker(s)",
            num_row_groups, workers,
        )

        if self.config.sample_rows > 0:
            parts = self._run_sample()
        elif workers > 1 and num_row_groups >= 2:
            parts = self._run_by_row_groups(src, zone_maps, workers, num_row_groups)
        elif workers > 1:
            parts = self._run_by_frame_chunks(src, zone_maps, workers)
        else:
            parts = self._run_single(src, zone_maps)

        total = sum(rows for _, rows in parts)
        self.log.info(
            "[transform] Wrote %d part file(s), %d rows total -> %s",
            len(parts), total, self.config.transformed_dir,
        )
        return [Path(p) for p, _ in parts]

    # --- execution strategies -----------------------------------------------
    def _run_by_row_groups(self, src, zone_maps, workers, num_row_groups):
        """Efficient path: each worker reads its own row groups from disk."""
        n_workers = min(workers, num_row_groups)
        assignments: list[list[int]] = [[] for _ in range(n_workers)]
        for rg in range(num_row_groups):
            assignments[rg % n_workers].append(rg)

        self.log.info("[transform] Parallel by row groups across %d processes", n_workers)
        parts: list[tuple[str, int]] = []
        with ProcessPoolExecutor(max_workers=n_workers) as pool:
            futures = {
                pool.submit(
                    _worker_from_row_groups,
                    str(src), groups, zone_maps, str(self._part_path(i)),
                ): i
                for i, groups in enumerate(assignments)
            }
            for fut in as_completed(futures):
                out_path, rows = fut.result()
                parts.append((out_path, rows))
                self.log.info("[transform] Part done: %s (%d rows)", Path(out_path).name, rows)
        return parts

    def _run_by_frame_chunks(self, src, zone_maps, workers):
        """Fallback parallel path: read once, split the frame across processes."""
        self.log.info("[transform] Reading full frame for chunked parallel transform")
        df = pd.read_parquet(src)
        chunks = split_frame(df, workers)
        self.log.info("[transform] Parallel by %d frame chunks", len(chunks))
        parts: list[tuple[str, int]] = []
        with ProcessPoolExecutor(max_workers=len(chunks)) as pool:
            futures = {
                pool.submit(_worker_from_frame, chunk, zone_maps, str(self._part_path(i))): i
                for i, chunk in enumerate(chunks)
            }
            for fut in as_completed(futures):
                out_path, rows = fut.result()
                parts.append((out_path, rows))
                self.log.info("[transform] Part done: %s (%d rows)", Path(out_path).name, rows)
        return parts

    def _run_single(self, src, zone_maps):
        """Single-process path (workers == 1)."""
        self.log.info("[transform] Single-process transform")
        df = transform_frame(pd.read_parquet(src), zone_maps)
        out = self._part_path(0)
        df.to_parquet(out, index=False)
        self.log.info("[transform] Part done: %s (%d rows)", out.name, len(df))
        return [(str(out), len(df))]

    def _run_sample(self):
        """Limited run for quick testing (SAMPLE_ROWS > 0)."""
        n = self.config.sample_rows
        self.log.info("[transform] SAMPLE mode: processing first %d rows only", n)
        df = pd.read_parquet(self.config.raw_parquet_path).head(n)
        df = transform_frame(df, self._load_zone_maps())
        out = self._part_path(0)
        df.to_parquet(out, index=False)
        self.log.info("[transform] Part done: %s (%d rows)", out.name, len(df))
        return [(str(out), len(df))]

    # --- helpers -------------------------------------------------------------
    def _load_zone_maps(self) -> dict[str, dict[int, str]]:
        """Read the taxi-zone lookup CSV into id->label dictionaries."""
        path = self.config.zone_lookup_path
        if not path.exists():
            raise FileNotFoundError(
                f"Zone lookup not found: {path}. Run the extract stage first."
            )
        zones = pd.read_csv(path)
        zones = zones.rename(columns={c: to_snake_case(c) for c in zones.columns})
        zones["location_id"] = pd.to_numeric(zones["location_id"], errors="coerce").astype("Int64")
        zones = zones.dropna(subset=["location_id"])
        idx = zones.set_index(zones["location_id"].astype(int))
        return {
            "borough": idx["borough"].to_dict(),
            "zone": idx["zone"].to_dict(),
            "service_zone": idx["service_zone"].to_dict(),
        }

    def _part_path(self, index: int) -> Path:
        return self.config.transformed_dir / f"{PART_PREFIX}{index:03d}.parquet"

    def _clear_existing_parts(self) -> None:
        for old in self.config.transformed_dir.glob(f"{PART_PREFIX}*.parquet"):
            old.unlink()
