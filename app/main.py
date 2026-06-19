"""Command line entry point.

Usage::

    python -m app.main extract     # download source files
    python -m app.main transform   # clean + enrich
    python -m app.main load        # write the CSV mart
    python -m app.main quality     # data quality check
    python -m app.main all         # run the full pipeline in order

Common options (override the environment variables) work on every command::

    python -m app.main all --data-url <URL> --workers 8 --sample-rows 100000
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from app.config import Config
from app.extract import Extractor
from app.load import Loader
from app.logger import get_logger
from app.pipeline import Pipeline
from app.quality import DataQualityChecker
from app.transform import Transformer


def build_config(args: argparse.Namespace) -> Config:
    """Create a Config from the environment, then apply CLI overrides."""
    cfg = Config()
    if args.data_url:
        cfg.data_url = args.data_url
    if args.zone_url:
        cfg.zone_lookup_url = args.zone_url
    if args.workers is not None:
        cfg.max_workers = args.workers
    if args.sample_rows is not None:
        cfg.sample_rows = args.sample_rows
    if args.data_dir:
        cfg.data_dir = Path(args.data_dir).resolve()
    if args.logs_dir:
        cfg.logs_dir = Path(args.logs_dir).resolve()
    if args.force:
        cfg.force_download = True
    cfg.ensure_dirs()
    return cfg


def make_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.main",
        description="New York Taxi ETL pipeline (extract -> transform -> load -> quality).",
    )
    parser.add_argument(
        "stage",
        choices=["extract", "transform", "load", "quality", "all"],
        help="Pipeline stage to run.",
    )
    parser.add_argument("--data-url", help="Override DATA_URL (taxi parquet source).")
    parser.add_argument("--zone-url", help="Override ZONE_LOOKUP_URL (taxi zone CSV).")
    parser.add_argument("--workers", type=int, help="Number of transform worker processes.")
    parser.add_argument("--sample-rows", type=int, help="Process only the first N rows (0 = all).")
    parser.add_argument("--data-dir", help="Override the base data directory.")
    parser.add_argument("--logs-dir", help="Override the base logs directory.")
    parser.add_argument("--force", action="store_true", help="Re-download even if files exist.")
    return parser


STAGES = {
    "extract": lambda cfg: Extractor(cfg).run(),
    "transform": lambda cfg: Transformer(cfg).run(),
    "load": lambda cfg: Loader(cfg).run(),
    "quality": lambda cfg: DataQualityChecker(cfg).run(),
    "all": lambda cfg: Pipeline(cfg).run_all(),
}


def main(argv: list[str] | None = None) -> int:
    args = make_parser().parse_args(argv)
    cfg = build_config(args)
    log = get_logger(cfg.log_file)
    try:
        STAGES[args.stage](cfg)
        return 0
    except Exception as exc:  # noqa: BLE001 - log full context then fail the stage
        log.exception("Stage '%s' failed: %s", args.stage, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
