"""Download the Backblaze Drive Stats quarter and extract the configured days.

Backblaze publishes one CSV per day (every drive in service, its SMART attributes and a
``failure`` flag) bundled in a quarterly zip: https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data
"""

from __future__ import annotations

import argparse
import logging
import zipfile
from datetime import date, timedelta
from pathlib import Path

import requests

from rackwatch.config import get_settings, load_pipeline_config

log = logging.getLogger(__name__)

BASE_URL = "https://f001.backblazeb2.com/file/Backblaze-Hard-Drive-Data"


def date_range(start: str, days: int) -> list[str]:
    """``days`` consecutive ISO dates starting at ``start``."""
    first = date.fromisoformat(start)
    return [(first + timedelta(days=i)).isoformat() for i in range(days)]


def download(url: str, dest: Path, chunk: int = 8 << 20) -> Path:
    """Stream ``url`` to ``dest`` (skipped if it is already complete)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    with requests.get(url, stream=True, timeout=60) as resp:
        resp.raise_for_status()
        size = int(resp.headers.get("Content-Length", 0))
        if dest.exists() and size and dest.stat().st_size == size:
            log.info("%s already downloaded (%.1f GB)", dest.name, size / 1e9)
            return dest
        tmp = dest.with_suffix(dest.suffix + ".part")
        with tmp.open("wb") as fh:
            for block in resp.iter_content(chunk):
                fh.write(block)
        tmp.rename(dest)
    log.info("downloaded %s", dest)
    return dest


def extract_days(archive: Path, days: list[str], out_dir: Path) -> list[Path]:
    """Extract ``<day>.csv`` members from the quarterly zip into ``out_dir``."""
    out_dir.mkdir(parents=True, exist_ok=True)
    written = []
    with zipfile.ZipFile(archive) as zf:
        members = {Path(n).name: n for n in zf.namelist() if n.endswith(".csv")}
        for day in days:
            name = f"{day}.csv"
            if name not in members:
                raise FileNotFoundError(f"{name} is not in {archive.name}")
            target = out_dir / name
            if not target.exists():
                with zf.open(members[name]) as src, target.open("wb") as dst:
                    while block := src.read(8 << 20):
                        dst.write(block)
            written.append(target)
    log.info("extracted %d daily files into %s", len(written), out_dir)
    return written


def main(argv: list[str] | None = None) -> None:
    """CLI: ``python -m rackwatch.ingest.download [--days N]``."""
    cfg = load_pipeline_config()["backblaze"]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quarter", default=cfg["quarter"])
    parser.add_argument("--start", default=str(cfg["start_date"]))
    parser.add_argument("--days", type=int, default=cfg["days"])
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    downloads = Path(get_settings().downloads_dir)
    archive = download(
        f"{BASE_URL}/data_{args.quarter}.zip", downloads / f"data_{args.quarter}.zip"
    )
    extract_days(archive, date_range(args.start, args.days), downloads / "backblaze")


if __name__ == "__main__":
    main()
