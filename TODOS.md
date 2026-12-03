# 1) Speed up region initialization in wasm

  **Problem:** Loading the block-level `Region` in WASM takes ~8–10s for Illinois (~14M half-edges,
  ~370k units). Profiling shows two bottlenecks:

  - **I/O (~7–8s):** `geograph::io::read` reads field-by-field through a `GzDecoder`, causing
    millions of tiny decompressor invocations (one per 4-byte `read_u32` call). Bulk-reading each
    binary section into a `Vec<u8>` + `Cursor` (option 2) or wrapping in a `BufReader` both reduce
    this to ~2s, but introduce a ~2x regression in the post-read computation steps — likely a WASM
    JIT/GC interaction rather than heap fragmentation (BufReader, which has no large temporary
    allocs, shows the same regression).

  - **Computation (~1–3s):** After reading, several fields are recomputed from the DCEL that could
    instead be stored in the `.region.gz` file and read directly:
    - `exterior_boundary_length` — one pass over all half-edges
    - `centroid` — one pass over all half-edges
    - `bounds` / `bounds_all` — one pass over all half-edges
    - `is_exterior` — one pass over all half-edges
    - `adjacent` (rook adjacency with weights) — currently rebuilt from scratch; stored CSR is
      already read but only used to recover island-bridge pairs
    - `face_inner_cycles` — topology traversal (~0.3–0.5s)

  **Approach:** Store all recomputed fields in the binary file format (bump the version byte) so
  `io::read` can deserialize them directly instead of recomputing. This eliminates the post-read
  computation entirely and also means the I/O bottleneck becomes the only remaining problem to solve.

# 2) Fix randomization/equalization to use mst based approaches

# 3) Implement exact equalization algorithm

# 4) Implement mutation object

  Mutations should:
  - Keep track of the changes to the district assignments
  - Be able to give the updated map score
  - Efficiently copy the changes to the base map

  Essentially a mutation should store
  - the type and details of the change to the map (maybe block assign?)
  - the metrics that were affected by the change
  - a reference to the underlying map
  - an interface that allows it to act like the changed map without actually making the changes
  - a way to quickly apply the changes to the base map

  maybe: a chain of mutations on top of each other

# 5) Add contiguity mapmode

  **District colors (district view):**

  | Priority | Color | Condition |
  |----------|-------|-----------|
  | 1 | 🔴 Red | Non-contiguous — multiple disconnected components |
  | 2 | 🟠 Orange | Fully embedded — district has no exterior boundary (donut hole) |
  | 3 | 🟡 Yellow | Contains embedded district — encloses another district in a hole (outer ring of donut) |
  | 4 | ⬜ Grey | Empty — zero blocks assigned, not visible on map |
  | 5 | 🔵 Blue | Fully contiguous — no issues |

  **Unit colors (map view):**

  | Priority | Color | Condition |
  |----------|-------|-----------|
  | 1 | 🔴 Red | Unassigned — no blocks in this unit are assigned |
  | 2 | 🟠 Orange | Partially assigned — some blocks assigned, some not |
  | 3 | 🟡 Yellow | Split — blocks belong to 2+ districts |
  | 4 | ⬜ Light grey | Fully assigned — no issues |

  At the block layer, split never appears (blocks are atomic). At coarser layers (VTD, tract, county) all four states are possible.

  **General rules:**
  - Each condition is mutually exclusive per the priority ordering — the highest-priority condition wins
  - A non-contiguous district may also be embedded or contain embedded districts, but red always takes precedence
  - Orange takes precedence over yellow for districts (being a donut hole is worse than being the outer ring)
  - Empty districts appear in the sidebar table but are invisible on the map (grey is effectively transparent)
  - This mode applies independently to whichever view is active — district colors show in district view, unit colors show in map view





- Revamp automation tab design

- URL compressed map sharing

- 


  "AK": {
    "fips": "02",
    "name": "Alaska",
    "bounds": [
      [-179.13657211802118, 51.229087747767466],
      [-130.0, 71.352561]
    ],
    "districts": [
      "congress": 1
      "upper": 20
      "lower": 40
    ]
    "packs": [
      {
        "path": "AK/AK_2020_pack.zip",
        "webpack": "AK/AK_2020_webpack",
        "sha256": "66133bf81a0c2e0809b4b46e3d364e0a30dc95e39980016df1c7d5425f32fde2",
        "size": 104766141
      },
      {
        "webpack": "AK/AK_2020_webpack",
        "sha256": "66133bf81a0c2e0809b4b46e3d364e0a30dc95e39980016df1c7d5425f32fde2",
        "size": ???
      }
    ]
  }
