"""
Block-data sources for state packs.

A pack's geometry is built once (``openmander.build_pack(..., include_data=False)``).
Everything else -- demographics, elections -- is added afterwards by applying the
state's *source spec*: an ordered list of adapters, each of which loads one block-level
table and hands it to ``Map.add_block_csv`` / ``Map.add_block_data``. Later sources
replace same-named series from earlier ones, and every source is recorded in the pack
manifest under ``sources``.

Specs live next to this file:

    sources/default.toml        applied to every state that has no file of its own
    sources/states/<ST>.toml    per-state spec; ``extends = "default"`` applies the
                                default sources first, then this file's

Each ``[[source]]`` table names an ``adapter`` (see ADAPTERS) plus that adapter's
options. Relative ``path`` values resolve against the spec file's directory.
"""

from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Callable

from . import dra, generic_csv, rdh

SPEC_DIR = Path(__file__).parent

ADAPTERS: dict[str, Callable[..., dict]] = {
    "dra": dra.apply,
    "rdh_block": rdh.apply,
    "csv": generic_csv.apply,
}


def _read_spec(path: Path, seen: set[Path]) -> list[dict]:
    if path in seen:
        raise ValueError(f"source spec {path} extends itself")
    seen.add(path)
    with open(path, "rb") as f:
        spec = tomllib.load(f)
    unknown = set(spec) - {"extends", "source"}
    if unknown:
        raise ValueError(f"{path}: unknown keys {sorted(unknown)} (expected 'extends', 'source')")

    sources: list[dict] = []
    if "extends" in spec:
        sources += _read_spec(SPEC_DIR / f"{spec['extends']}.toml", seen)
    for entry in spec.get("source", []):
        entry = dict(entry)
        entry["_spec_dir"] = path.parent
        sources.append(entry)
    return sources


def spec_path(state: str) -> Path:
    """The spec file that applies to `state`."""
    state_file = SPEC_DIR / "states" / f"{state.upper()}.toml"
    return state_file if state_file.exists() else SPEC_DIR / "default.toml"


def load_spec(state: str) -> list[dict]:
    """Ordered list of source entries for `state`."""
    sources = _read_spec(spec_path(state), set())
    for entry in sources:
        if entry.get("adapter") not in ADAPTERS:
            raise ValueError(
                f"{state}: unknown adapter {entry.get('adapter')!r} (known: {', '.join(ADAPTERS)})"
            )
    return sources


def apply_sources(mp, state: str, *, reset: bool = False, verbose: bool = False) -> None:
    """Apply `state`'s source spec to an ``openmander.Map`` in place.

    With ``reset=True`` every non-geometry series is dropped first, so the result
    depends only on the spec (use this when refreshing an existing pack).
    """
    state = state.upper()
    if reset:
        dropped = mp.drop_series(prefixes=[""])
        print(f"  Dropped {len(dropped)} existing data series")

    for entry in load_spec(state):
        options = {k: v for k, v in entry.items() if k not in ("adapter", "_spec_dir")}
        adapter = entry["adapter"]
        print(f"  Applying source '{adapter}' {options}")
        report = ADAPTERS[adapter](mp, state, spec_dir=entry["_spec_dir"], verbose=verbose, **options)
        print(
            f"    +{len(report['added'])} new, {len(report['replaced'])} replaced series; "
            f"{report['matched_rows']} rows matched, {report['unmatched_rows']} unmatched, "
            f"{report['blocks_without_data']} blocks without data"
        )
