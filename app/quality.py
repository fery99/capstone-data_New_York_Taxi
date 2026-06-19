"""Data quality stage: validate the mart and quarantine bad rows.

Rules from the specification:
  * duration must be > 0  (pickup >= dropoff  -> ``duration invalid``)
  * trip_distance must be > 0  (trip_distance <= 0 -> ``distance invalid``)

Invalid rows are **not deleted**. They are written to a separate quarantine
file with an extra ``error_type`` column describing why they failed, while the
clean rows go to ``valid.csv``. A small human/machine readable report is also
produced. All outputs land in ``data/mart_cleaned``.

The mart CSV is read in chunks so the check stays memory-friendly.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

from app.config import Config
from app.logger import get_logger

DURATION_ERROR = "duration invalid"
DISTANCE_ERROR = "distance invalid"


@dataclass
class QualityStats:
    total_rows: int = 0
    valid_rows: int = 0
    quarantined_rows: int = 0
    duration_invalid: int = 0
    distance_invalid: int = 0
    both_invalid: int = 0

    def as_report_dict(self, source: str) -> dict:
        def pct(n: int) -> float:
            return round(100.0 * n / self.total_rows, 4) if self.total_rows else 0.0

        return {
            "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "source_file": source,
            "total_rows": self.total_rows,
            "valid_rows": self.valid_rows,
            "quarantined_rows": self.quarantined_rows,
            "valid_pct": pct(self.valid_rows),
            "quarantined_pct": pct(self.quarantined_rows),
            "breakdown": {
                DURATION_ERROR: self.duration_invalid,
                DISTANCE_ERROR: self.distance_invalid,
                "both_invalid": self.both_invalid,
            },
        }


class DataQualityChecker:
    """Validate the mart CSV and split it into valid / quarantine outputs."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.log = get_logger(config.log_file)

    def run(self) -> QualityStats:
        self.config.ensure_dirs()
        source = self.config.mart_csv_path
        if not source.exists():
            raise FileNotFoundError(
                f"Mart CSV not found: {source}. Run the load stage first."
            )

        valid_path = self.config.valid_csv_path
        quarantine_path = self.config.quarantine_csv_path
        for path in (valid_path, quarantine_path):
            if path.exists():
                path.unlink()

        stats = QualityStats()
        valid_written = quarantine_written = 0

        reader = pd.read_csv(source, chunksize=self.config.dq_chunksize, low_memory=False)
        for chunk in reader:
            valid_df, quarantine_df, counts = self._validate_chunk(chunk)

            stats.total_rows += len(chunk)
            stats.valid_rows += len(valid_df)
            stats.quarantined_rows += len(quarantine_df)
            stats.duration_invalid += counts["duration"]
            stats.distance_invalid += counts["distance"]
            stats.both_invalid += counts["both"]

            valid_df.to_csv(
                valid_path, mode="a", header=(valid_written == 0), index=False
            )
            quarantine_df.to_csv(
                quarantine_path, mode="a", header=(quarantine_written == 0), index=False
            )
            valid_written += len(valid_df)
            quarantine_written += len(quarantine_df)

        self._write_report(stats, str(source))
        self.log.info(
            "[quality] total=%d valid=%d quarantined=%d (duration=%d, distance=%d, both=%d)",
            stats.total_rows, stats.valid_rows, stats.quarantined_rows,
            stats.duration_invalid, stats.distance_invalid, stats.both_invalid,
        )
        self.log.info("[quality] Clean data -> %s", valid_path)
        self.log.info("[quality] Quarantine -> %s", quarantine_path)
        return stats

    # --- internals -----------------------------------------------------------
    def _validate_chunk(self, chunk: pd.DataFrame):
        duration = pd.to_numeric(chunk.get("trip_duration_minutes"), errors="coerce")
        distance = pd.to_numeric(chunk.get("trip_distance"), errors="coerce")

        dur_invalid = (duration <= 0) | duration.isna()
        dist_invalid = (distance <= 0) | distance.isna()

        error_type = np.select(
            [dur_invalid & dist_invalid, dur_invalid, dist_invalid],
            [f"{DURATION_ERROR}; {DISTANCE_ERROR}", DURATION_ERROR, DISTANCE_ERROR],
            default="",
        )
        invalid_mask = dur_invalid | dist_invalid

        valid_df = chunk.loc[~invalid_mask].copy()
        quarantine_df = chunk.loc[invalid_mask].copy()
        quarantine_df["error_type"] = error_type[invalid_mask.to_numpy()]

        counts = {
            "duration": int(dur_invalid.sum()),
            "distance": int(dist_invalid.sum()),
            "both": int((dur_invalid & dist_invalid).sum()),
        }
        return valid_df, quarantine_df, counts

    def _write_report(self, stats: QualityStats, source: str) -> None:
        report = stats.as_report_dict(source)

        self.config.report_json_path.write_text(
            json.dumps(report, indent=2), encoding="utf-8"
        )

        lines = [
            "=" * 60,
            "  NEW YORK TAXI - DATA QUALITY REPORT",
            "=" * 60,
            f"Generated at      : {report['generated_at']}",
            f"Source file       : {report['source_file']}",
            "-" * 60,
            f"Total rows        : {report['total_rows']:,}",
            f"Valid rows        : {report['valid_rows']:,} ({report['valid_pct']}%)",
            f"Quarantined rows  : {report['quarantined_rows']:,} ({report['quarantined_pct']}%)",
            "-" * 60,
            "Quarantine breakdown (rows failing each rule):",
            f"  duration invalid (pickup >= dropoff) : {stats.duration_invalid:,}",
            f"  distance invalid (trip_distance <= 0): {stats.distance_invalid:,}",
            f"  failing both rules                   : {stats.both_invalid:,}",
            "=" * 60,
        ]
        self.config.report_txt_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        self.log.info("[quality] Report -> %s", self.config.report_txt_path)
