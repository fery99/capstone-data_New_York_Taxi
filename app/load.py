"""Load stage: write the transformed data as a single CSV into ``data/mart``.

The transform stage produces one or more ``part-XXX.parquet`` files. The
loader streams them into a single CSV one part at a time, so memory stays low
even for millions of rows.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from app.config import Config
from app.logger import get_logger
from app.transform import PART_PREFIX


class Loader:
    """Concatenate transformed parquet parts into one analytics-ready CSV."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.log = get_logger(config.log_file)

    def run(self) -> Path:
        self.config.ensure_dirs()
        parts = sorted(self.config.transformed_dir.glob(f"{PART_PREFIX}*.parquet"))
        if not parts:
            raise FileNotFoundError(
                f"No transformed parts in {self.config.transformed_dir}. "
                "Run the transform stage first."
            )

        out = self.config.mart_csv_path
        if out.exists():
            out.unlink()

        total_rows = 0
        for i, part in enumerate(parts):
            df = pd.read_parquet(part)
            df.to_csv(
                out,
                mode="w" if i == 0 else "a",
                header=(i == 0),
                index=False,
            )
            total_rows += len(df)
            self.log.info("[load] Appended %s (%d rows)", part.name, len(df))

        size_mb = out.stat().st_size / 1e6
        self.log.info(
            "[load] Wrote %d rows to %s (%.1f MB)", total_rows, out, size_mb
        )
        return out
