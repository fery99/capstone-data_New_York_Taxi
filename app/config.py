"""Central configuration for the ETL pipeline.

Every tunable value is read from an environment variable (with a sensible
default) so the exact same code runs locally and inside Docker. The most
important variable is ``DATA_URL`` which points to the taxi parquet file.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

# --- Default data sources (from the project specification) -------------------
DEFAULT_DATA_URL = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-01.parquet"
)
DEFAULT_ZONE_LOOKUP_URL = (
    "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
)

# Project root = parent folder of this ``app`` package. Using it makes the
# data/ and logs/ paths independent of the current working directory.
PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _env_str(name: str, default: str) -> str:
    value = os.environ.get(name, "").strip()
    return value or default


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    try:
        return int(raw) if raw else default
    except ValueError:
        return default


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name, "").strip().lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes", "y", "on"}


@dataclass
class Config:
    """Resolved settings for a single pipeline run."""

    # Data sources
    data_url: str = field(default_factory=lambda: _env_str("DATA_URL", DEFAULT_DATA_URL))
    zone_lookup_url: str = field(
        default_factory=lambda: _env_str("ZONE_LOOKUP_URL", DEFAULT_ZONE_LOOKUP_URL)
    )

    # Base directories (overridable, default to <project>/data and <project>/logs)
    data_dir: Path = field(
        default_factory=lambda: Path(
            _env_str("DATA_DIR", str(PROJECT_ROOT / "data"))
        ).resolve()
    )
    logs_dir: Path = field(
        default_factory=lambda: Path(
            _env_str("LOGS_DIR", str(PROJECT_ROOT / "logs"))
        ).resolve()
    )

    # Parallelism & sizing
    max_workers: int = field(default_factory=lambda: _env_int("MAX_WORKERS", min(4, os.cpu_count() or 1)))
    sample_rows: int = field(default_factory=lambda: _env_int("SAMPLE_ROWS", 0))
    dq_chunksize: int = field(default_factory=lambda: _env_int("DQ_CHUNKSIZE", 500_000))

    # Download behaviour
    force_download: bool = field(default_factory=lambda: _env_bool("FORCE_DOWNLOAD", False))
    download_timeout: int = field(default_factory=lambda: _env_int("DOWNLOAD_TIMEOUT", 120))
    download_retries: int = field(default_factory=lambda: _env_int("DOWNLOAD_RETRIES", 3))

    # --- Derived sub-directories --------------------------------------------
    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def transformed_dir(self) -> Path:
        return self.data_dir / "transformed"

    @property
    def mart_dir(self) -> Path:
        return self.data_dir / "mart"

    @property
    def mart_cleaned_dir(self) -> Path:
        return self.data_dir / "mart_cleaned"

    @property
    def log_file(self) -> Path:
        return self.logs_dir / "pipeline.log"

    # --- Derived file names --------------------------------------------------
    @property
    def dataset_name(self) -> str:
        """Base name of the dataset, e.g. ``yellow_tripdata_2026-01``."""
        stem = Path(self.data_url.split("?")[0]).stem
        return stem or "taxi_trips"

    @property
    def raw_parquet_path(self) -> Path:
        name = Path(self.data_url.split("?")[0]).name or "data.parquet"
        return self.raw_dir / name

    @property
    def zone_lookup_path(self) -> Path:
        name = Path(self.zone_lookup_url.split("?")[0]).name or "taxi_zone_lookup.csv"
        return self.raw_dir / name

    @property
    def mart_csv_path(self) -> Path:
        return self.mart_dir / f"{self.dataset_name}.csv"

    @property
    def valid_csv_path(self) -> Path:
        return self.mart_cleaned_dir / "valid.csv"

    @property
    def quarantine_csv_path(self) -> Path:
        return self.mart_cleaned_dir / "quarantine.csv"

    @property
    def report_txt_path(self) -> Path:
        return self.mart_cleaned_dir / "quality_report.txt"

    @property
    def report_json_path(self) -> Path:
        return self.mart_cleaned_dir / "quality_report.json"

    # --- Helpers -------------------------------------------------------------
    def ensure_dirs(self) -> None:
        """Create every directory the pipeline writes to."""
        for path in (
            self.data_dir,
            self.logs_dir,
            self.raw_dir,
            self.transformed_dir,
            self.mart_dir,
            self.mart_cleaned_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)

    def summary(self) -> str:
        return (
            f"data_url={self.data_url} | workers={self.max_workers} | "
            f"sample_rows={self.sample_rows or 'ALL'} | data_dir={self.data_dir}"
        )
