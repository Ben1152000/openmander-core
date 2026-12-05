# Per-state source specs

A file `<ST>.toml` here replaces `../default.toml` for that state. Start it with
`extends = "default"` to keep the default sources and add more after them:

```toml
extends = "default"

# 2024 general results from the Redistricting Data Hub, disaggregated to 2020 blocks,
# fetched by file name through the RDH API (see "RDH login" below).
[[source]]
adapter = "rdh_block"
rdh_file = "tx_2024_gen_2020_blocks_csv.zip"
version = "2024-general"

# Or a file you downloaded yourself:
# path = "~/Downloads/tx_2024_gen_2020_blocks.zip"
```

Adapters are implemented in the library (`openmander::sources::BlockSource`); a
`[[source]]` table has the same keys as the Python dicts accepted by `Map.apply_sources`:

| adapter     | keys |
|-------------|------|
| `dra`       | `dataset` (`"demographic"` / `"election"`), `version` (default `"v06"`) |
| `rdh_block` | `path` or `rdh_file`, optional `year`, `offices`, `id_col` (default `"GEOID20"`), `member`, `version`, `note` |
| `csv`       | `name`, `path` or `url`, optional `member`, `id_col` (default `"GEOID"`), `rename`, `include`, `version`, `note` |

Relative paths resolve against the spec file. `extends = "<name>"` looks for `<name>.toml`
next to the spec, then in its parent. Downloads are cached in `~/.cache/openmander/sources`
(or `$OPENMANDER_CACHE`); `refresh_data.py --refresh` re-downloads files that changed.

After editing a spec, run `python tools/refresh_data.py <ST>` to rebuild that state's
data tables without touching geometry.

## RDH login

`rdh_file` sources download through the Redistricting Data Hub API, which needs an RDH
account approved for API access (request it from RDH). Put the login in a `.env` file (start from `.env.example`) in
`openmander-core/` (gitignored; `build_pack.py` / `refresh_data.py` load it, and variables
already set in the environment win):

```
RDH_USERNAME=you@example.com
RDH_PASSWORD=...
```

The library reads only the environment, never prints the login, and does not put it in the
cache or the pack manifest. Downloaded files are cached in `<cache>/rdh/<file>`, so later runs
need no login. Without a login, the error names the exact path at which to place a file you
downloaded from the RDH website by hand.
