# Per-state source specs

A file `<ST>.toml` here replaces `../default.toml` for that state. Start it with
`extends = "default"` to keep the default sources and add more after them:

```toml
extends = "default"

# 2024 general results from the Redistricting Data Hub, disaggregated to 2020 blocks.
# RDH downloads need a (free) account: download the file and point `path` at it.
[[source]]
adapter = "rdh_block"
path = "~/Downloads/tx_2024_gen_2020_blocks.zip"
year = 24
version = "2024-general"
```

Adapters are implemented in the library (`openmander::sources::BlockSource`); a
`[[source]]` table has the same keys as the Python dicts accepted by `Map.apply_sources`:

| adapter     | keys |
|-------------|------|
| `dra`       | `dataset` (`"demographic"` / `"election"`), `version` (default `"v06"`) |
| `rdh_block` (alias `rdh`) | `path`, optional `year`, `offices`, `id_col` (default `"GEOID20"`), `member`, `version`, `note`, `split` |
| `csv`       | `name`, `path` or `url`, optional `member`, `id_col` (default `"GEOID"`), `rename`, `include`, `version`, `note`, `split` |

Relative paths resolve against the spec file. `extends = "<name>"` looks for `<name>.toml`
next to the spec, then in its parent. Downloads are cached in `~/.cache/openmander/sources`
(or `$OPENMANDER_CACHE`); `refresh_data.py --refresh` re-downloads files that changed.

After editing a spec, run `python tools/refresh_data.py <ST>` to rebuild that state's
data tables without touching geometry.

## Data reported for precincts, VTDs or counties

Add a `split` table to an `rdh_block` or `csv` source whose rows are larger units; `id_col`
then names the unit id column. Each block gets `value × w_block / w_unit`; counts are rounded
so every unit total is kept exactly.

```toml
[[source]]
adapter = "rdh"
path = "de_2026_gen_prec_csv.zip"
id_col = "UNIQUE_ID"
split = { level = "precinct", unmatched = "drop", crosswalk = { path = "de_2024_gen_2020_blocks_csv.zip", unit_col = "PRECINCTID" } }
```

| key | meaning |
|-----|---------|
| `level` | `"county"`, `"tract"`, `"group"`, `"vtd"` (the map's own layers, matched by GEOID) or `"precinct"` (units from `crosswalk`) |
| `crosswalk` | for `"precinct"`: `{ path, unit_col, block_col = "GEOID20", member }`, a CSV/zip giving each block's unit |
| `weight` | block series (default `"V_20_VAP_Total"`), `"uniform"`, `"area"`, or `{ series = coefficient, ... }` |
| `remap` | `{ "data unit id" = "crosswalk unit id" }` for renamed units |
| `unmatched` | `"error"` (default) or `"drop"` for units with no blocks; dropped units are listed in the manifest note |
| `rounding` | `"hamilton"` (default) or `"none"` |

The weight series must already be in the map, so list the demographic source first.
