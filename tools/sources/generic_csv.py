"""Any block-level CSV whose columns are already in openmander naming.

Spec options:
    path      local CSV or zip (relative to the spec file, ~ allowed)  -- or --
    url       file to download (cached)
    member    CSV inside a zip, if it has several
    id_col    block GEOID column, default "GEOID"
    rename    table of old -> new column names
    include   optional list of columns to keep (names after renaming)
    name      source name recorded in the manifest (required)
    version, note   optional provenance
"""

from __future__ import annotations

from pathlib import Path

from .fetch import csv_from, download, resolve_path, sha256_file


def apply(mp, state: str, *, spec_dir: Path, verbose: bool = False,
          name: str, path: str | None = None, url: str | None = None, member: str | None = None,
          id_col: str = "GEOID", rename: dict | None = None, include: list[str] | None = None,
          version: str | None = None, note: str | None = None) -> dict:
    if (path is None) == (url is None):
        raise ValueError("csv: give exactly one of 'path' or 'url'")
    raw = resolve_path(path, spec_dir) if path else download(url, f"csv/{state}", verbose=verbose)
    return mp.add_block_csv(
        str(csv_from(raw, member)),
        id_col=id_col,
        rename=rename,
        include=include,
        source={"name": name, "version": version, "url": url, "sha256": sha256_file(raw), "note": note},
    )
