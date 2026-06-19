"""Logging setup shared by every stage.

Log lines are written to both the console and ``logs/pipeline.log`` using the
exact timestamp format requested in the specification::

    2026-06-08 09:00:01 - Extract completed
"""

from __future__ import annotations

import logging
from pathlib import Path

LOG_FORMAT = "%(asctime)s - %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"
_LOGGER_NAME = "pipeline"


def get_logger(log_file: Path | str | None = None) -> logging.Logger:
    """Return the shared pipeline logger.

    The logger writes to stdout and, when ``log_file`` is given, appends to
    that file as well. Handlers are configured only once even if this function
    is called from several stages.
    """
    logger = logging.getLogger(_LOGGER_NAME)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    formatter = logging.Formatter(LOG_FORMAT, datefmt=DATE_FORMAT)

    # Console handler (added once).
    if not any(isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler)
               for h in logger.handlers):
        stream = logging.StreamHandler()
        stream.setFormatter(formatter)
        logger.addHandler(stream)

    # File handler (added once per resolved path).
    if log_file is not None:
        log_path = Path(log_file)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        target = str(log_path.resolve())
        already = any(
            isinstance(h, logging.FileHandler)
            and Path(h.baseFilename).resolve() == log_path.resolve()
            for h in logger.handlers
        )
        if not already:
            file_handler = logging.FileHandler(target, mode="a", encoding="utf-8")
            file_handler.setFormatter(formatter)
            logger.addHandler(file_handler)

    return logger
