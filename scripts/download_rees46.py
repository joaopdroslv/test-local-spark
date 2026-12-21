"""Download the REES46 e-commerce events (Oct-Dec 2019) into data/source/rees46/.

    uv run python scripts/download_rees46.py                   # all 3 months (~7.6 GB)
    uv run python scripts/download_rees46.py 2019-Oct.csv.gz   # only one (~1.7 GB)

Idempotent: a file already there with the expected size is skipped. A download is written
to `<file>.part` and renamed only after its size and SHA-256 match, so an interrupted or
corrupted download never leaves a file that looks complete. Plain standard library, no Spark.
The files stay gzipped: Spark reads .csv.gz directly (one task per file: gzip can't be split).
"""

import argparse
import hashlib
import logging
import urllib.request
from pathlib import Path

from sales_pipeline.config import load_settings
from sales_pipeline.logging_setup import configure_logging

logger = logging.getLogger("scripts.download_rees46")

# The publisher's own host, linked from the Kaggle page (Kaggle caps datasets at 20 GB).
BASE_URL = "https://data.rees46.com/datasets/marketplace"

# file -> (size in bytes, SHA-256). The publisher gives no checksums: these were measured on
# 2026-12-10, so a changed upstream file or a corrupted download is noticed.
FILES = {
    "2019-Oct.csv.gz": (
        1_741_928_540,
        "8ebca1ad741295297368f2cf0315e3f36853a1a11768fb16babf8c9b83838147",
    ),
    "2019-Nov.csv.gz": (
        2_890_421_023,
        "7d9932fdf2667f3d800655f55a623d7f71b22ff8d606da55bf93cfc307ebf213",
    ),
    "2019-Dec.csv.gz": (
        2_951_549_375,
        "da6710fe2ee8a5034ae3d442c6da1b1c5c0b355505eb3a9af14b60774b376dc2",
    ),
}

CHUNK_BYTES = 8 * 1024 * 1024


def download(name: str, dest_dir: Path) -> None:

    size, sha256 = FILES[name]
    target = dest_dir / name
    if target.exists() and target.stat().st_size == size:
        # Size only: hashing GBs takes a while, and the hash was checked when it was written
        logger.info("%s is already there, skipped", target)
        return

    url = f"{BASE_URL}/{name}"
    part = target.with_name(name + ".part")
    logger.info("Downloading %s (%.2f GB) to %s", url, size / 1e9, target)
    digest = hashlib.sha256()
    done, next_report = 0, size // 10
    with urllib.request.urlopen(url, timeout=60) as response, part.open("wb") as out:
        while chunk := response.read(CHUNK_BYTES):
            out.write(chunk)
            digest.update(chunk)
            done += len(chunk)
            if done >= next_report:
                logger.info("%s: %d%%", name, done * 100 // size)
                next_report += size // 10

    if done != size or digest.hexdigest() != sha256:
        part.unlink()
        raise RuntimeError(
            f"{name}: got {done} bytes, SHA-256 {digest.hexdigest()}; "
            f"expected {size} bytes, SHA-256 {sha256}"
        )
    part.replace(target)  # atomic rename: the final name only ever holds a verified file
    logger.info("%s verified (size + SHA-256)", target)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("files", nargs="*", help=f"any of {', '.join(FILES)} (default: all)")
    parser.add_argument("--dest", help="target folder (default: <data_dir>/source/rees46)")
    args = parser.parse_args(argv)
    if unknown := set(args.files) - FILES.keys():
        parser.error(f"unknown files: {', '.join(sorted(unknown))}")
    return args


def main(argv: list[str] | None = None) -> None:

    args = parse_args(argv)
    configure_logging()
    settings = load_settings()

    dest_dir = Path(args.dest or settings.rees46_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    for name in args.files or FILES:
        download(name=name, dest_dir=dest_dir)


if __name__ == "__main__":
    main()
