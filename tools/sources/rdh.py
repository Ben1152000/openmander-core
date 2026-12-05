"""Redistricting Data Hub election results disaggregated to 2020 Census blocks.

RDH publishes per-state "<YEAR> General Election Results Disaggregated to the 2020
Block" files (votes split from precincts to blocks by voting-age population). Downloads
need a free RDH account, so this adapter reads a file you downloaded yourself.

Candidate columns are summed into openmander's ``E_<YY>_<OFFICE>_{Dem,Rep,Total}``
series: Dem/Rep are the D/R candidates' votes, Total is every candidate in the contest.
US House contests in all districts are combined into one ``CONG`` series. State
legislative and non-partisan contests are skipped unless listed in ``offices``.

Two RDH column styles are recognized:
    G24PREDHAR   G + year + office(3) + party(1) + candidate(3)     (TX, OH, VA, ...)
    GCON02DFIL   G + CON + district + party(1) + candidate(3)       (US House; year from `year`)
    PREDEM24     office(3) + party(3) + year                         (WI)

Spec options:
    path      local CSV or zip (relative to the spec file, ~ allowed)
    member    CSV inside the zip, if it has several
    id_col    block GEOID column, default "GEOID20"
    year      two-digit election year (default: inferred from the columns)
    offices   extra/overriding RDH office code -> openmander office name
    version, note   provenance recorded in the manifest
"""

from __future__ import annotations

import csv
import re
from collections import defaultdict
from pathlib import Path

from .fetch import csv_from, resolve_path, sha256_file

# RDH office code -> openmander office name (as used in E_<YY>_<OFFICE>_*).
OFFICES = {
    "PRE": "PRES", "USS": "SEN", "CON": "CONG", "USH": "CONG",
    "GOV": "GOV", "LTG": "LTG", "ATG": "AG", "SOS": "SOS",
    "TRE": "TREAS", "AUD": "AUD", "CMP": "CMPTR", "COM": "CMPTR",
}

STYLE_A = re.compile(r"^G(\d\d)([A-Z]{3})([A-Z])([A-Z0-9]{3})$")
STYLE_A_HOUSE = re.compile(r"^G(CON)(\d\d)([A-Z])([A-Z0-9]{3})$")
STYLE_B = re.compile(r"^([A-Z]{3})([A-Z]{3})(\d\d)$")

PARTY_1 = {"D": "Dem", "R": "Rep"}
PARTY_3 = {"DEM": "Dem", "REP": "Rep"}


def parse_columns(headers: list[str], year: str | None = None,
                  offices: dict[str, str] | None = None) -> dict[str, list[tuple[int, str | None]]]:
    """Map each openmander contest ``E_<YY>_<OFFICE>`` to its candidate columns as
    ``(column index, "Dem" | "Rep" | None)``. Unrecognized columns are ignored."""
    office_names = {**OFFICES, **(offices or {})}
    parsed: list[tuple[int, str | None, str, str | None]] = []  # (idx, yy, office, party)

    for i, h in enumerate(headers):
        h = h.strip()
        if m := STYLE_A_HOUSE.match(h):
            parsed.append((i, None, "CON", PARTY_1.get(m.group(3))))
        elif m := STYLE_A.match(h):
            parsed.append((i, m.group(1), m.group(2), PARTY_1.get(m.group(3))))
        elif m := STYLE_B.match(h):
            parsed.append((i, m.group(3), m.group(1), PARTY_3.get(m.group(2))))

    # US House columns carry no year: use `year`, or the one year the other columns use.
    years = {yy for _, yy, office, _ in parsed if yy is not None and office in office_names}
    needs_year = any(yy is None for _, yy, _, _ in parsed)
    if year is None and needs_year:
        if len(years) != 1:
            raise ValueError(
                f"rdh: can't tell the election year of US House columns (other columns: "
                f"{sorted(years) or 'none'}); set 'year'"
            )
        year = next(iter(years))
    if year is not None:
        year = f"{int(year) % 100:02d}"

    contests: dict[str, list[tuple[int, str | None]]] = defaultdict(list)
    for idx, yy, office, party in parsed:
        if office not in office_names:
            continue
        yy = yy or year
        contests[f"E_{yy}_{office_names[office]}"].append((idx, party))
    return dict(contests)


def apply(mp, state: str, *, spec_dir: Path, verbose: bool = False,
          path: str, member: str | None = None, id_col: str = "GEOID20",
          year: str | int | None = None, offices: dict[str, str] | None = None,
          version: str | None = None, note: str | None = None) -> dict:
    raw = resolve_path(path, spec_dir)
    csv_path = csv_from(raw, member)

    with open(csv_path, newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        headers = next(reader)
        if id_col not in headers:
            raise ValueError(f"rdh: {csv_path} has no id column {id_col!r}")
        id_idx = headers.index(id_col)
        contests = parse_columns(headers, None if year is None else str(year), offices)
        if not contests:
            raise ValueError(f"rdh: no recognized statewide/US House contest columns in {csv_path}")
        if verbose:
            for name, cols in sorted(contests.items()):
                print(f"    {name}: {[headers[i] for i, _ in cols]}")

        geo_ids: list[str] = []
        sums: dict[str, list[float]] = {
            f"{c}_{part}": [] for c in contests for part in ("Dem", "Rep", "Total")
        }
        for row in reader:
            geo_ids.append(row[id_idx])
            for contest, cols in contests.items():
                dem = rep = total = 0.0
                for i, party in cols:
                    v = row[i].strip()
                    x = float(v) if v else 0.0
                    total += x
                    if party == "Dem":
                        dem += x
                    elif party == "Rep":
                        rep += x
                sums[f"{contest}_Dem"].append(dem)
                sums[f"{contest}_Rep"].append(rep)
                sums[f"{contest}_Total"].append(total)

    # Drop Dem/Rep series for contests without such a candidate; store votes as counts.
    columns = {}
    for name, values in sums.items():
        contest, part = name.rsplit("_", 1)
        if part != "Total" and not any(p == part for _, p in contests[contest]):
            continue
        columns[name] = [round(v) for v in values]

    print(f"    {len(contests)} contests from {csv_path.name}: {', '.join(sorted(contests))}")
    return mp.add_block_data(
        geo_ids,
        columns,
        source={
            "name": "rdh/block-election",
            "version": version,
            "url": None,
            "sha256": sha256_file(raw),
            "note": note or f"Redistricting Data Hub file {raw.name}",
        },
    )
