"""Land the day's Backblaze export in the raw zone, byte-for-byte."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from rackwatch import lake
from rackwatch.config import Settings, get_settings

log = logging.getLogger(__name__)


def land_backblaze(dt: str, settings: Settings | None = None) -> str:
    """Upload ``<downloads>/backblaze/<dt>.csv`` to ``raw/backblaze/dt=<dt>/``."""
    s = settings or get_settings()
    src = Path(s.downloads_dir) / "backblaze" / f"{dt}.csv"
    if not src.exists():
        raise FileNotFoundError(f"{src} not found; run `make data` first")
    prefix = f"{lake.RAW}/backblaze/dt={dt}/"
    lake.delete_prefix(prefix, s)  # re-landing a day replaces it, never duplicates it
    uri = lake.put_file(src, f"{prefix}drive_stats_{dt}.csv", s)
    log.info("landed %s (%.0f MB) at %s", src.name, src.stat().st_size / 1e6, uri)
    return uri


def main(argv: list[str] | None = None) -> None:
    """CLI: ``python -m rackwatch.ingest.land --dt YYYY-MM-DD``."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dt", required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    land_backblaze(args.dt)


if __name__ == "__main__":
    main()
