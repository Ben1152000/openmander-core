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

Adapters (see `tools/sources/*.py` for every option):

| adapter     | what it reads |
|-------------|---------------|
| `dra`       | Dave's Redistricting block demographics / elections (`dataset`, `version`) |
| `rdh_block` | Redistricting Data Hub block-disaggregated election results (`path`, `year`) |
| `csv`       | any block CSV already in openmander column naming (`path` or `url`, `name`, `rename`, `include`) |

After editing a spec, run `python tools/refresh_data.py <ST>` to rebuild that state's
data tables without touching geometry.
