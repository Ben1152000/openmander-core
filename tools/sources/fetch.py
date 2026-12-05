"""Download / locate source files, with a local cache."""

from __future__ import annotations

import hashlib
import os
import shutil
import zipfile
from pathlib import Path

CACHE_DIR = Path(os.environ.get("OPENMANDER_CACHE", Path.home() / ".cache" / "openmander" / "sources"))


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def download(url: str, subdir: str, *, verbose: bool = False) -> Path:
    """Download `url` into the cache (once) and return the local path."""
    dest = CACHE_DIR / subdir / url.rsplit("/", 1)[-1]
    if dest.exists():
        if verbose:
            print(f"    cached: {dest}")
        return dest
    import openmander  # Rust downloader: bundled TLS roots, atomic write

    dest.parent.mkdir(parents=True, exist_ok=True)
    print(f"    downloading {url}")
    openmander.download_file(url, str(dest))
    return dest


def resolve_path(path: str, spec_dir: Path) -> Path:
    """Expand ~ and resolve a spec-relative path; it must exist."""
    p = Path(path).expanduser()
    if not p.is_absolute():
        p = spec_dir / p
    if not p.exists():
        raise FileNotFoundError(f"source file not found: {p}")
    return p


def csv_from(path: Path, member: str | None = None) -> Path:
    """Return a CSV path; if `path` is a zip, extract the (single, or named) CSV member
    next to it and return that."""
    if path.suffix.lower() != ".zip":
        return path
    with zipfile.ZipFile(path) as zf:
        csvs = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if member is not None:
            if member not in csvs:
                raise ValueError(f"{path} has no member {member!r} (CSV members: {csvs})")
            name = member
        elif len(csvs) == 1:
            name = csvs[0]
        else:
            raise ValueError(f"{path} has {len(csvs)} CSV members; set 'member' to pick one: {csvs}")
        out_dir = path.with_suffix("")
        out = out_dir / Path(name).name
        if not out.exists():
            out_dir.mkdir(parents=True, exist_ok=True)
            with zf.open(name) as src, open(out, "wb") as dst:
                shutil.copyfileobj(src, dst)
        return out
