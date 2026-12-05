#!/usr/bin/env python3
"""
Rebuild the block data (demographics, elections) of existing state packs from their
source specs in tools/sources/, without touching geometry or PMTiles.

For each state this loads <ST>_2020_pack, drops every non-geometry series, applies the
state's sources in order, then rewrites only the data tables and manifest of both
<ST>_2020_pack and <ST>_2020_webpack (re-splitting large webpack files).

Usage:
    python refresh_data.py ST [ST ...] [--verbose] [--no-split] [--split-size=MB] [--dry-run]
                           [--packs-root=DIR] [--refresh]

    --dry-run         apply the sources and print the resulting series, but write nothing
    --packs-root=DIR  packs directory (default: packs/ next to tools/)
    --refresh         re-download cached source files whose server copy has changed
"""

import sys
import traceback
from pathlib import Path

import openmander

from build_pack import DATA_DIR, apply_state_sources, spec_path, split_large_files


def refresh_state(state: str, *, packs_root: Path, verbose: bool, do_split: bool,
                  split_size_mb: int, dry_run: bool, refresh: bool = False) -> None:
    state_dir = packs_root / state
    pack_dir = state_dir / f"{state}_2020_pack"
    webpack_dir = state_dir / f"{state}_2020_webpack"
    if not pack_dir.exists():
        raise FileNotFoundError(f"{pack_dir} not found; build it first with build_pack.py {state}")

    print(f"[{state}] spec: {spec_path(state)}")
    mp = openmander.Map(str(pack_dir))
    before = set(mp.series("block"))

    apply_state_sources(mp, state, reset=True, refresh=refresh, verbose=verbose)

    after = set(mp.series("block"))
    print(f"[{state}] series: {len(before)} -> {len(after)} "
          f"(+{len(after - before)} new, -{len(before - after)} removed)")
    if verbose:
        for name in sorted(after - before):
            print(f"    + {name}")
        for name in sorted(before - after):
            print(f"    - {name}")
    if dry_run:
        print(f"[{state}] dry run: nothing written")
        return

    mp.write_data(str(pack_dir))
    print(f"[{state}] wrote data tables to {pack_dir.name}")

    if webpack_dir.exists():
        mp.write_data(str(webpack_dir), format="pmtiles")
        print(f"[{state}] wrote data tables to {webpack_dir.name}")
        if do_split:
            split_large_files(webpack_dir, split_size_mb * 1024 * 1024)
    else:
        print(f"[{state}] no webpack at {webpack_dir.name}; run build_pack.py {state} to create it")


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("-")]
    flags = [a for a in sys.argv[1:] if a.startswith("-")]
    if not args or "--help" in flags or "-h" in flags:
        print(__doc__)
        sys.exit(0)

    packs_root = next((Path(f.split("=", 1)[1]) for f in flags if f.startswith("--packs-root=")),
                      DATA_DIR / "packs")
    split_size_mb = next((int(f.split("=", 1)[1]) for f in flags if f.startswith("--split-size=")), 50)
    failed = []
    for state in (a.upper() for a in args):
        try:
            refresh_state(
                state,
                packs_root=packs_root,
                verbose="--verbose" in flags or "-v" in flags,
                do_split="--no-split" not in flags,
                split_size_mb=split_size_mb,
                dry_run="--dry-run" in flags,
                refresh="--refresh" in flags,
            )
        except Exception as e:
            print(f"[{state}] ERROR: {e}")
            traceback.print_exc()
            failed.append(state)
    if failed:
        print(f"Failed: {', '.join(failed)}")
        sys.exit(1)


if __name__ == "__main__":
    main()
