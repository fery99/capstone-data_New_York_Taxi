"""Pipeline orchestrator.

Runs the whole flow in order and logs a timestamped status line at the start
and end of every stage so the elapsed time of each step is visible in
``logs/pipeline.log``::

    extract -> transform -> load -> data quality check
"""

from __future__ import annotations

import time

from app.config import Config
from app.extract import Extractor
from app.load import Loader
from app.logger import get_logger
from app.quality import DataQualityChecker
from app.transform import Transformer


class Pipeline:
    """Execute every ETL stage followed by the data quality check."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.log = get_logger(config.log_file)

    def _run_stage(self, name: str, func) -> None:
        self.log.info("%s started", name)
        start = time.perf_counter()
        func()
        elapsed = time.perf_counter() - start
        self.log.info("%s completed (%.1fs)", name, elapsed)

    def run_all(self) -> None:
        self.log.info("Starting pipeline | %s", self.config.summary())
        overall = time.perf_counter()

        self._run_stage("Extract", Extractor(self.config).run)
        self._run_stage("Transform", Transformer(self.config).run)
        self._run_stage("Load", Loader(self.config).run)
        self._run_stage("Data quality check", DataQualityChecker(self.config).run)

        total = time.perf_counter() - overall
        self.log.info("Pipeline completed successfully (%.1fs total)", total)
