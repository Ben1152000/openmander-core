"""Dave's Redistricting block data (demographics and elections).

Spec options:
    dataset   "demographic" or "election"
    version   release tag, default "v06"
    include   optional list of columns to keep
"""

from __future__ import annotations

from pathlib import Path

from .fetch import csv_from, download, sha256_file

BASE_URL = "https://data.dra2020.net/file/dra-block-data"
DATASETS = {"demographic": "Demographic_Data_Block", "election": "Election_Data_Block"}


def apply(mp, state: str, *, spec_dir: Path, verbose: bool = False,
          dataset: str, version: str = "v06", include: list[str] | None = None) -> dict:
    if dataset not in DATASETS:
        raise ValueError(f"dra: dataset must be one of {list(DATASETS)}, got {dataset!r}")
    stem = DATASETS[dataset]
    url = f"{BASE_URL}/{stem}_{state}.{version}.zip"
    zip_path = download(url, f"dra/{version}", verbose=verbose)
    csv_path = csv_from(zip_path)
    return mp.add_block_csv(
        str(csv_path),
        id_col="GEOID",
        include=include,
        source={
            "name": f"dra/{dataset}",
            "version": version,
            "url": url,
            "sha256": sha256_file(zip_path),
        },
    )
