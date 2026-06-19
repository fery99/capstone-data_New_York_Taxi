"""Extract stage: download the source files to the local working folder.

The two source files (the taxi parquet and the taxi-zone lookup CSV) are
downloaded **concurrently** with a thread pool because the work is I/O bound
(network), which is exactly where multithreading helps.

For convenience and offline testing, ``DATA_URL`` / ``ZONE_LOOKUP_URL`` may
also point to a local file path or a ``file://`` URL — those are copied
instead of fetched over HTTP.
"""

from __future__ import annotations

import shutil
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import urlparse

import requests

from app.config import Config
from app.logger import get_logger


class Extractor:
    """Download the raw source files into ``data/raw``."""

    CHUNK_SIZE = 1 << 20  # 1 MiB streaming chunks

    def __init__(self, config: Config) -> None:
        self.config = config
        self.log = get_logger(config.log_file)

    # --- public API ----------------------------------------------------------
    def run(self) -> dict[str, Path]:
        """Download both source files concurrently and return their paths."""
        self.config.ensure_dirs()
        jobs = {
            "taxi_data": (self.config.data_url, self.config.raw_parquet_path),
            "zone_lookup": (self.config.zone_lookup_url, self.config.zone_lookup_path),
        }

        results: dict[str, Path] = {}
        # Two files -> two worker threads is plenty (I/O bound downloads).
        with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
            future_to_key = {
                pool.submit(self._fetch, url, dest): key
                for key, (url, dest) in jobs.items()
            }
            for future in as_completed(future_to_key):
                key = future_to_key[future]
                results[key] = future.result()  # re-raises on failure

        self.log.info("[extract] All source files are available in %s", self.config.raw_dir)
        return results

    # --- internals -----------------------------------------------------------
    def _fetch(self, url: str, dest: Path) -> Path:
        """Fetch a single file, skipping the download when it already exists."""
        if dest.exists() and dest.stat().st_size > 0 and not self.config.force_download:
            self.log.info(
                "[extract] Already present, skipping: %s (%.1f MB)",
                dest.name, dest.stat().st_size / 1e6,
            )
            return dest

        dest.parent.mkdir(parents=True, exist_ok=True)
        if self._is_local(url):
            return self._copy_local(url, dest)
        return self._download_http(url, dest)

    @staticmethod
    def _is_local(url: str) -> bool:
        scheme = urlparse(url).scheme.lower()
        return scheme in ("", "file") or (len(scheme) == 1)  # "" or "file" or Windows drive "c:"

    def _copy_local(self, url: str, dest: Path) -> Path:
        parsed = urlparse(url)
        src = Path(parsed.path if parsed.scheme == "file" else url)
        if not src.exists():
            raise FileNotFoundError(f"Local source not found: {src}")
        self.log.info("[extract] Copying local file %s -> %s", src, dest)
        shutil.copyfile(src, dest)
        self.log.info("[extract] Saved %s (%.1f MB)", dest.name, dest.stat().st_size / 1e6)
        return dest

    def _download_http(self, url: str, dest: Path) -> Path:
        tmp = dest.with_suffix(dest.suffix + ".part")
        last_error: Exception | None = None

        for attempt in range(1, self.config.download_retries + 1):
            try:
                self.log.info("[extract] Downloading (try %d) %s", attempt, url)
                start = time.perf_counter()
                with requests.get(url, stream=True, timeout=self.config.download_timeout) as resp:
                    resp.raise_for_status()
                    with open(tmp, "wb") as fh:
                        for chunk in resp.iter_content(chunk_size=self.CHUNK_SIZE):
                            if chunk:
                                fh.write(chunk)
                tmp.replace(dest)
                elapsed = time.perf_counter() - start
                self.log.info(
                    "[extract] Saved %s (%.1f MB in %.1fs)",
                    dest.name, dest.stat().st_size / 1e6, elapsed,
                )
                return dest
            except Exception as exc:  # noqa: BLE001 - retry on any network error
                last_error = exc
                self.log.warning("[extract] Download failed (try %d): %s", attempt, exc)
                tmp.unlink(missing_ok=True)
                if attempt < self.config.download_retries:
                    time.sleep(2 * attempt)  # simple backoff

        raise RuntimeError(f"Failed to download {url} after "
                           f"{self.config.download_retries} attempts") from last_error
