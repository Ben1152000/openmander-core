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
| `rdh_block` | `path`, optional `year`, `offices`, `id_col` (default `"GEOID20"`), `member`, `version`, `note` |
| `csv`       | `name`, `path` or `url`, optional `member`, `id_col` (default `"GEOID"`), `rename`, `include`, `version`, `note` |

Relative paths resolve against the spec file. `extends = "<name>"` looks for `<name>.toml`
next to the spec, then in its parent. Downloads are cached in `~/.cache/openmander/sources`
(or `$OPENMANDER_CACHE`); `refresh_data.py --refresh` re-downloads files that changed.

After editing a spec, run `python tools/refresh_data.py <ST>` to rebuild that state's
data tables without touching geometry.
