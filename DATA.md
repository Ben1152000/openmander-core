# Openmander Data Structures & Storage Formats

A reference for understanding how `openmander-core` (and the `geograph` crate) represent
redistricting data, both **in memory** and **on disk**, with the explicit goal of
diagnosing two problems:

1. **Size** — how large the on-disk packs are and why.
2. **Load speed** — how long it takes to turn those bytes into the in-memory structures the
   engine operates on.

The report is organized to mirror the code. For each structure it describes the layout, the
reasoning behind the design, and — where relevant — alternative designs worth considering.
The last two sections (“Where the bytes and milliseconds go” and “Alternative designs”)
collect the analysis into actionable form.

> **Note on stale docs.** `CLAUDE.md`/memory still describe a `WeightedGraph` /
> `UnitGraph` enum (`Legacy | Region`). That has been removed. `UnitGraph` is now a thin
> `Arc<Region>` wrapper (`graph/unit_graph.rs`), and the district-level structure is
> `PartGraph` (`partition/structures/part_graph.rs`), a dense `WeightMatrix` + perimeter
> matrix. This report reflects the code as it actually stands.

---

## 0. The shape of the problem

A pack is built per state and contains six geographic levels (`state`, `county`, `tract`,
`group`, `vtd`, `block`), ordered largest→smallest (`map/geo_ty.rs`). Almost everything that
matters for size and load time is the **block layer** — it has three to four orders of
magnitude more units than any other level. Concrete examples from the built packs:

| State | blocks | webpack total | `block.region.gz` | `geometries.pmtiles` | `block.csv` |
|-------|-------:|--------------:|------------------:|---------------------:|------------:|
| Maine (ME) | 47,138 | 159 MB | 79 MB | 50 MB | 17 MB |
| Texas (TX) | 668,757 | 1.3 GB | ~500 MB (10×50 MB) | ~340 MB (7×50 MB) | 305 MB (6×50 MB) |

Three artifacts dominate, in order: the **region graph** (`*.region.gz`), the **render
tiles** (`geometries.pmtiles`), and the **tabular data** (`*.csv`). They are produced and
consumed by three different subsystems, so the report treats them separately and then ties
them together.

The block region's internal scale (from the ME header, decoded directly from the file):

```
ME block.region:  3,170,000 vertices   6,431,984 half-edges   47,459 faces   47,138 units
```

That is ~67 boundary coordinates per block and ~136 half-edges per block. **The geometry,
not the demographic data, is the bulk of the problem.**

---

## 1. The `geograph` crate — geometry & topology

`geograph` is a standalone crate that owns all block-level geometry. It is built around a
**DCEL** (doubly-connected edge list): a half-edge representation of the planar map that lets
the engine answer adjacency, boundary-walk, area/perimeter, and contiguity queries without a
separate geometry library at runtime.

### 1.1 `Dcel` (`crates/geograph/src/dcel.rs`)

The DCEL is three flat `Vec`s addressed by strongly-typed `u32` indices:

```rust
struct Dcel<C> {
    vertices:   Vec<Vertex<C>>,   // Vertex { coords: C, half_edge: Option<HalfEdgeId> }
    half_edges: Vec<HalfEdge>,    // { origin, next, prev, face }   (twin is implicit)
    faces:      Vec<Face>,        // Face  { half_edge: Option<HalfEdgeId> }
}
```

In-memory record sizes (`C = geo::Coord<f64>`):

| Record | Fields | Bytes |
|--------|--------|------:|
| `Vertex<Coord<f64>>` | `coords` (2×f64 = 16) + `Option<HalfEdgeId>` (8, no niche) | **24** |
| `HalfEdge` | `origin` + `next` + `prev` + `face` (4× `u32`) | **16** |
| `Face` | `Option<HalfEdgeId>` | **8** |

**Design reasoning.**

- **Half-edges over an adjacency list.** A half-edge structure encodes orientation and face
  membership, which is exactly what district boundary walks (`walk_boundary`,
  `union_of`, `boundary_of`) and compactness need. A plain adjacency list could answer
  “who is adjacent” but not “trace the boundary ring of this district,” which is required for
  rendering district outlines and for perimeter-based compactness.
- **Twin is implicit (`id ^ 1`).** Half-edges are always added in pairs, so the twin of edge
  `h` is `h ^ 1`. Storing it would add 4 bytes × 6.4M = ~26 MB in memory (and on disk) for
  zero information. This is a clean, free win and is exploited in both the in-memory layout
  and the file format.
- **Flat `Vec`s + `u32` indices instead of pointers/`Rc`.** Cache-friendly, trivially
  serializable, and half the size of 64-bit pointers. `u32` caps the structure at ~4 B
  elements, which is far beyond any state (TX is 38 M half-edges).
- **`next`/`prev` both stored.** `prev` is derivable by walking `next` around a face, but
  boundary operations step both directions; storing `prev` trades 4 bytes/half-edge for O(1)
  traversal. This is a deliberate size-for-speed choice and a candidate for revisiting (§7).

**Alternative designs.**

- A **CSR-only** model (no half-edges, just the adjacency matrix described in §1.3) would be
  far smaller but cannot do oriented boundary walks. The codebase needs both, which is why
  the adjacency matrices are *derived from* the DCEL rather than replacing it.
- **16-bit local indices within a unit** are not viable (a single block can have hundreds of
  vertices and blocks reference shared vertices), so `u32` is the right width.

### 1.2 `Region` (`crates/geograph/src/region.rs`)

`Region` wraps the DCEL with everything the partition engine needs. Its fields split cleanly
into **topology**, **pre-computed caches**, and **indices**:

```rust
struct Region {
    dcel:          Dcel<Coord<f64>>,         // topology + coordinates
    face_to_unit:  Vec<UnitId>,              // every face → owning unit (EXTERIOR = gap)
    num_units:     usize,

    geometries:    OnceLock<Vec<MultiPolygon<f64>>>,  // lazily reconstructed (see below)

    // ---- pre-cached scalars, one per unit ----
    area:                     Vec<f64>,
    perimeter:                Vec<f64>,
    exterior_boundary_length: Vec<f64>,
    centroid:                 Vec<Coord<f64>>,
    bounds:                   Vec<Rect<f64>>,         // 4×f64 = 32 B each
    bounds_all:               Rect<f64>,
    is_exterior:              Vec<bool>,
    edge_length:              Vec<f64>,               // one per undirected edge

    // ---- adjacency ----
    adjacent:  AdjacencyMatrix,   // Rook (shared edge), weighted by shared length
    touching:  AdjacencyMatrix,   // Queen (shared point), unweighted

    // ---- spatial & structural indices ----
    rtree:                  SpatialIndex,             // R-tree over unit bounds
    unit_to_faces_offsets:  Vec<u32>,                 // CSR: unit → its faces
    unit_to_faces_data:     Vec<FaceId>,
    face_inner_cycles:      AHashMap<u32, Vec<HalfEdgeId>>,  // sparse: donut faces only
}
```

**Design reasoning.**

- **Geometry is reconstructed, not stored twice.** The exact polygon rings already live in
  the DCEL vertices. `geometries` is an `OnceLock` that is filled *eagerly* when building from
  source polygons (`Region::new`) but left **empty when deserializing** (`io::read`).
  Reconstructing it for a large state duplicates all coordinates (the comment estimates
  ~600 MB for a big state), so the read path defers it until the first `geometry()` call.
  This is the single most important load-time decision in the crate: **the engine can run
  adjacency/metrics/painting without ever materializing `geometries`.** Only operations that
  literally need polygon objects (PMTiles generation, `union`, SVG export) pay for it.
- **Caches are per-unit `f64`/`Rect` arrays.** `area`, `perimeter`, `centroid`, `bounds`,
  `is_exterior`, `exterior_boundary_length` are small (a few `Vec`s of length `num_units`) and
  are read constantly by the optimizer, so they are precomputed once. For ME block this is
  ~1.6 MB total — negligible next to the DCEL.
- **`edge_length` is per *undirected* edge** (indexed by `half_edge_id / 2`), not per
  half-edge, halving its footprint. It feeds both perimeter sums and Rook adjacency weights.
- **`face_inner_cycles` is a sparse map**, not a dense `Vec`, because only donut-shaped faces
  (a block surrounding an enclave) have non-primary boundary cycles. Most states have a
  handful. A dense `Vec<Vec<_>>` of length `num_faces` would waste an allocation header per
  face.
- **Two adjacency matrices.** Rook (shared edge) drives contiguity and perimeter; Queen
  (shared point) is needed for some adjacency semantics. Queen is a strict superset of Rook.

`Region::heap_bytes_breakdown()` exists specifically to measure this in production — a good
hook for empirical profiling.

### 1.3 `AdjacencyMatrix` (`crates/geograph/src/adj.rs`)

A read-only **CSR** (compressed sparse row) matrix over units:

```rust
struct AdjacencyMatrix {
    offsets:   Vec<u32>,          // len = num_units + 1
    neighbors: Vec<UnitId>,       // flattened, sorted within each row
    weights:   Option<Vec<f64>>,  // aligned to neighbors; Some for Rook, None for Queen
}
```

`offsets[u]..offsets[u+1]` slices `neighbors` to give unit `u`’s sorted neighbor list;
membership is `O(log deg)` binary search. Edges are addressable by flat index
(`offset(u) + i`), which is how `FrontierEdgeList` keys boundary half-edges.

**Design reasoning.**

- **CSR is the canonical sparse-graph layout**: contiguous, cache-friendly, no per-node
  allocation. `UnitId` (a `u32` newtype) is stored rather than raw `u32` to avoid unsafe
  casts; same width either way.
- **Weights are `Option`al** so the Queen matrix (which has no meaningful shared-length
  weight) doesn’t pay 8 bytes/edge. Rook carries shared-boundary length so perimeter deltas on
  a node move are O(degree) without touching geometry.

**Alternative designs.**

- Rook weights are `f64` (8 B). Shared-boundary lengths in metres rarely need double
  precision; `f32` would halve the weight array. Likewise, weights could be *omitted from disk
  and recomputed* (they already are — see §1.6).
- The Queen matrix could be **derived on load** from the DCEL vertex stars rather than stored,
  trading a one-time O(V·deg) pass for ~1–2 MB of disk per state (§7).

### 1.4 `SpatialIndex` (`crates/geograph/src/rtree.rs`)

A thin wrapper over `rstar::RTree<UnitBBox>`, bulk-loaded from per-unit bounding boxes. Used
for point location (`unit_at`) and envelope queries. **It is never serialized** — it is always
rebuilt via `RTree::bulk_load` on construction and on read. Bulk-loading is O(n log n) but
fast; for ME’s 47 k units it’s sub-100 ms, for TX’s 669 k it is the largest single
non-DCEL cost on the read path.

### 1.5 Caches & reconstruction (`region/cache.rs`, `region/build.rs`)

`region/cache.rs` computes the per-unit scalar caches with a small number of linear passes
over the half-edge array (one for areas via shoelace + `cos(φ)` correction, one combined pass
for perimeter/exterior/`is_exterior`, one for centroid/bounds). `region/build.rs` holds the
expensive constructors:

- `reconstruct_geometries` — traces every half-edge cycle, classifies each as outer ring
  (CCW) or hole (CW), and assembles `MultiPolygon`s. O(half-edges). This is what `geometry()`
  triggers lazily.
- `compute_unit_to_faces` — CSR inversion of `face_to_unit`.
- `compute_face_inner_cycles` — marks primary cycles, collects the leftovers (donut holes).

These three are shared between `Region::new` (build-from-polygons) and `io::read`
(deserialize), which is why the read path can rebuild derived state cheaply and consistently.

### 1.6 On-disk format: the `.region.gz` file (`crates/geograph/src/io/`)

This is the heart of the size/load question. The format is a compact little-endian binary blob
(magic `OMRP`, version 1), gzip-compressed at `Compression::best()` when written into a pack.
Layout (`io.rs` doc comment, confirmed against `write.rs`):

```
[Header]   magic(4) version(1) reserved(3) num_vertices(u32) num_half_edges(u32)
           num_faces(u32) num_units(u32)
[Vertices]              num_vertices       × (i32 lon, i32 lat)   8 B   ← quantized 1e-7°
[HalfEdges]             num_half_edges     × (origin,next,prev,face u32) 16 B
[Faces]                 num_faces          × u32 half_edge        4 B
[FaceToUnit]            num_faces          × u32                  4 B   (0xFFFFFFFF=EXTERIOR)
[UnitCache]             num_units          × (f64 area, f64 perim) 16 B
[EdgeLengths]           num_half_edges/2   × f64                  8 B
[Rook offsets]          num_units+1        × u32                  4 B
[Rook neighbors]        num_rook_edges     × u32                  4 B
[Queen offsets]         num_units+1        × u32                  4 B
[Queen neighbors]       num_queen_edges    × u32                  4 B
```

**What is stored vs. recomputed on read.** This split *is* the load-time cost model:

| Field | On disk? | On read |
|-------|:--------:|---------|
| DCEL vertices (coords) | ✅ stored | read directly |
| DCEL half-edges (origin/next/prev/face) | ✅ stored | read directly (no re-linking) |
| DCEL faces, `face_to_unit` | ✅ stored | read directly |
| `area`, `perimeter` | ✅ stored | read directly |
| `edge_length` | ✅ stored | read directly |
| Rook + Queen **neighbor topology** | ✅ stored | read, then **rebuilt** through `from_directed_pairs` (sort+dedup) |
| Rook **weights** | ❌ | **recomputed** from DCEL (`build_adjacent`) |
| `exterior_boundary_length` | ❌ | recomputed (1 pass) |
| `centroid`, `bounds`, `bounds_all` | ❌ | recomputed (1 pass) |
| `is_exterior` | ❌ | recomputed (1 pass) |
| `rtree` | ❌ | rebuilt (`bulk_load`) |
| `unit_to_faces`, `face_inner_cycles` | ❌ | recomputed |
| `geometries` | ❌ | **deferred** (lazy `OnceLock`) |

Concrete byte accounting for **ME block** (uncompressed ≈ 157.7 MB, gzips to 79 MB ≈ 47 %):

| Section | Count | Bytes | Share |
|---------|------:|------:|------:|
| HalfEdges | 6,431,984 × 16 | **98.1 MB** | **62 %** |
| Vertices | 3,170,000 × 8 | 24.2 MB | 15 % |
| EdgeLengths | 3,215,992 × 8 | 24.5 MB | 16 % |
| Rook + Queen CSR | ~0.6 M edges | ~2.5 MB | 2 % |
| UnitCache / Faces / FaceToUnit | — | ~1.1 MB | <1 % |

**Three sections (half-edges, vertices, edge-lengths) are ~93 % of the file.** Everything
else is rounding error. Any serious size reduction must target these.

**Design reasoning behind the format.**

- **Store the linked DCEL rather than raw polygons.** Building a DCEL from polygons
  (`build_dcel`) is the most expensive operation in the crate: vertex dedup via hash map, edge
  matching, CCW rotation sort per vertex, gap detection. Persisting the already-linked
  half-edges lets `io::read` skip all of that. This is a deliberate **size-for-load-speed**
  trade: the file is bigger than a raw-geometry file would be, but it loads without re-linking.
- **Coordinates quantized to `i32` at 1e-7°** (~1 cm) halves coordinate size vs `f64` and is
  well within Census precision. This is lossy but harmless.
- **Caches that are cheap to recompute are dropped** (centroid/bounds/is_exterior/ext-length),
  while caches that are read-heavy *and* stored compactly (area/perimeter) are kept. The line
  is drawn at “is a single linear pass over half-edges acceptable on load?”
- **Adjacency is stored as topology but re-canonicalized on read.** `read_csr` reads the
  stored neighbor lists, then runs them back through `from_directed_pairs` (sort+dedup) so the
  in-memory CSR is normalized regardless of write order. Rook **weights are not stored at
  all** — they’re recomputed from edge lengths via `build_adjacent`, and any island-bridge
  “forced” pairs absent from the DCEL are re-added with weight 0. Storing the topology but not
  the weights is a middle-ground choice.
- **gzip `best`** maximizes ratio at the cost of *write* time (pack build is offline, so this
  is free) — but note it also affects *decompress* time on load (see §7).

**Why it compresses to ~47 %.** The half-edge fields are highly regular (`next`/`prev` are
often near-sequential, `face` values cluster), and coordinates within a region share high
bits, so DEFLATE finds a lot of redundancy. But DEFLATE cannot exploit the *structural*
redundancy (e.g. that `next`/`prev`/`face` are reconstructible) — only a format change can.

---

## 2. The `openmander-core` library — tabular & runtime structures

### 2.1 `WeightMatrix` (`src/graph/weights.rs`)

Per-unit demographic/election data, stored **type-separated and column-major**:

```rust
struct WeightMatrix {
    series: HashMap<String, (WeightType, usize)>,  // name → (Int|F64, column index)
    int:    Array2<i32>,   // (n_units, k_int)   census/election counts
    f64:    Array2<f64>,   // (n_units, k_f64)   areas, perimeters, centroids…
}
```

**Design reasoning.**

- **Integers as `i32`, not `i64`.** Census counts and vote totals comfortably fit in `i32`,
  halving the integer block. The CSV/Parquet readers down-cast wider source types.
- **Type separation (`int` vs `f64`).** Most columns are integer counts; keeping them in a
  dense `i32` matrix avoids storing them as `f64` (which would double their size and lose the
  ability to do exact integer aggregation). The `ndarray::Array2` layout makes the
  whole-column and whole-row vector operations (`set_row_to_sum_of`, `add_rows_from`) that the
  optimizer relies on cheap and SIMD-friendly.
- **`series` is a name→column map**, so columns are addressed by string once and by index
  thereafter. Row ops (`add_row_from`, `subtract_rows_from`) operate on the raw matrices and
  require matching column layouts, which is enforced by `copy_of_size`.

For ME block there are ~120 numeric series × 47 k rows. In memory that is
≈ 47 k × 120 × 4 B ≈ 23 MB (mostly `int`). The `from_dataframe` / `from_arrays` constructors
fill the `Array2` **directly**, avoiding intermediate per-column `Vec`s (the comment cites
~800 MB of peak allocation avoided on large states).

### 2.2 `UnitGraph` (`src/graph/unit_graph.rs`)

A zero-cost `Arc<Region>` wrapper exposing the block graph to partition algorithms (node
count, degree, CSR offset, neighbor iteration with weights, `is_exterior`). It holds no data
of its own — all queries delegate to the `Region`’s Rook `AdjacencyMatrix`. The zero-allocation
neighbor/weight iterators (`UnitGraphEdgeIter`, `UnitGraphEdgeWeightIter`) are slice iterators,
so the inner loop of the optimizer never allocates.

### 2.3 `MapLayer` and `Map` (`src/map/layer.rs`, `src/map/map.rs`)

A `MapLayer` is one geographic level:

```rust
struct MapLayer {
    ty:           GeoType,
    geo_ids:      Vec<GeoId>,             // stable Census GEOIDs
    index:        HashMap<GeoId, u32>,    // GeoId → contiguous unit index
    parents:      Vec<ParentRefs>,        // up-references to enclosing levels
    unit_names:   Vec<String>,
    unit_weights: Arc<WeightMatrix>,      // the tabular data (§2.1)
    region:       Arc<Region>,            // the geometry/topology (§1.2)
}
```

`Map` is just `[Option<MapLayer>; 6]` keyed by `GeoType` plus a state abbreviation. The two
heavyweight members are `Arc`-shared so a `Plan` can reference a layer’s graph and weights
without copying.

**Cost observations.**

- `index: HashMap<GeoId, u32>` is built on load by hashing every GEOID. For TX block that is
  669 k string-keyed hash inserts — a measurable, if secondary, load cost. `GeoId` stores the
  id as a `Box<str>` (15 chars for a block), so the map plus the `geo_ids` vector hold ~2
  copies of every 15-byte GEOID (≈ 20 MB for TX).
- `unit_names` is one `String` per unit. In the built packs the “name” column is typically
  empty, so this is mostly a `Vec` of empty strings (24 B header each) — cheap but not free.

### 2.4 `Partition` & `PartGraph` (`src/partition/`)

These are **purely in-memory, runtime** structures — never serialized — but they shape the
load story because they are allocated when a `Plan` is created from a `Map`:

- `PartitionSet` (union-find-ish assignment), `MultiSet` (frontier nodes per district),
  `FrontierEdgeList` (directed boundary half-edges, keyed by CSR edge index), plus several
  `Vec`s of scratch space sized to `node_count` (`scratch_a/b/component`).
- `PartGraph` is a **dense** district-level structure: a `WeightMatrix` of size `num_parts`
  plus a `num_parts × num_parts` `Array2<f64>` of pairwise perimeters. Dense is fine because
  the number of districts is tiny.

The takeaway: creating a partition allocates several `O(num_blocks)` scratch vectors. For TX
that is a handful of ~3–5 MB allocations — not a bottleneck, but worth knowing when profiling
end-to-end “time to first interactive plan.”

---

## 3. The on-disk pack (`src/map/pack/`, `src/map/io/`)

A pack is a directory (or any `PackSource`/`PackSink`) with this shape
(`map/pack/pack.rs`, `map/io/{read,write}.rs`):

```
<STATE>_2020_webpack/
  manifest.json
  data/   block.csv  county.csv  tract.csv  group.csv  vtd.csv  state.csv
  geom/   block.region.gz  …  county.region.gz  …  state.region.gz
          geometries.pmtiles                       ← all levels, render-only
```

### 3.1 `manifest.json` (`map/pack/manifest.rs`)

A small JSON index: `pack_id`, name/FIPS, version, CRS (`EPSG:4269`), `formats.data`
(`"csv"` or `"parquet"`), bounding box, level list, per-level **counts**, and a
**SHA-256 per file**. The hashes support integrity checking and cache validation; the bounds
let the frontend `fitBounds` before any geometry loads. It is the only file that must be read
first; everything else is discovered from it.

`sources` (optional) records where the data series came from, in the order they were applied:
`name`, `version`, `url`, `sha256` of the input file, `note`, and the `series` that source
still provides. It is read into `Map::sources` and written back on every write, so a
read → write round trip keeps it.

### 3.1a Block data is added after the geometry build (`src/map/data.rs`)

`Map::build_pack` builds geometry only: shapes, parent refs, island bridges and the
geometric columns (`centroid_lon/lat`, `area_m2`, `land_m2`, `water_m2`,
`outer_perimeter_m`, listed in `GEOMETRY_SERIES`). Demographic and election series are
added afterwards by `Map::add_block_data(&BlockData, Option<DataSource>)`: a table of numeric
columns keyed by 15-digit 2020 block GEOID is scattered onto the block layer (unmatched rows
skipped, missing blocks = 0) and summed into every other layer through the block → parent
index. Same-named series are replaced; `Map::drop_series` removes series. Geometry series can
be neither replaced nor dropped. `Map::write_data_to_pack` then rewrites only `data/*` and the
manifest of an existing pack, so swapping data never rebuilds region files or PMTiles.

Built-in sources live in `src/map/sources/` (`download` feature, native only):
`BlockSource::{Dra, RdhBlock, Csv}` load Dave's Redistricting block CSVs (downloaded into a
cache, `~/.cache/openmander/sources` or `$OPENMANDER_CACHE`; `refresh` re-downloads when the
server's `Last-Modified`/`ETag` changes), Redistricting Data Hub block-disaggregated election
files (local; candidate columns summed into `E_<YY>_<OFFICE>_{Dem,Rep,Total}`), and generic
CSVs. `Map::add_source` / `Map::apply_sources` feed them to `add_block_data`;
`BlockSource::load_spec` reads the TOML specs in `tools/sources/` (`extends` + `[[source]]`).
`build_pack(state, path, has_vtd, sources, verbose)` applies `sources` after the geometry
build (`BlockSource::defaults()` = Dave's Redistricting v06). `tools/refresh_data.py <ST>`
re-applies a state's spec to an existing pack.

Data reported for larger units (precincts, VTDs, counties) is split down to blocks first
with `Map::disaggregate(&UnitData, &Disaggregation)` (`src/map/disaggregate.rs`, not gated, so
WASM has it too). A `Crosswalk` puts each block in a unit: `Layer(GeoType)` uses the map's own
parent refs, `Table` is an explicit block → unit id table (e.g. RDH's `PRECINCTID` column,
read with `Crosswalk::read_csv_from`). Each block gets `value × w_block / w_unit`, with weight
`V_20_VAP_Total` by default (or another series, a linear combination, uniform, or land area);
a unit whose blocks all weigh 0 is split equally. Integer columns use largest-remainder
(Hamilton) rounding per unit and column, so unit totals are exact. Units with no blocks are an
error unless `remap`ped or dropped (`Unmatched::Drop`, listed with their totals in the
`DisaggregateReport`). Read unit tables with `BlockData::read_unit_csv_from`, which does not
pad ids. In sources, a `split` table (`sources::SplitSpec`: `level`, `crosswalk`, `weight`,
`remap`, `unmatched`, `rounding`) on `rdh_block`/`csv` does this before `add_block_data`; RDH
files split each candidate column first and sum contests afterwards, so Dem + Rep never
exceeds Total in a block. Python: `Map.disaggregate(unit_ids, columns, split)`, and `split=` on
`add_rdh_data` / `add_block_csv`.

### 3.2 Tabular data — CSV (`src/io/csv/pack.rs`)

The webpacks use **CSV** for the demographic tables. The reader is a tuned two-pass parser:
pass 1 counts `\n` to get an exact row count (so the `Array2`s are pre-allocated, no
re-allocation), pass 2 parses each cell directly into its final matrix slot. Column types are
**sniffed from the first data row** (presence of `.`/`e` ⇒ f64, else i64); a fixed set of
columns are known strings (`geo_id`, `name`, `parent_*`) or skipped (`idx`).

**Design reasoning.**

- **CSV is the lowest-common-denominator format that the WASM build can parse** without
  pulling in Polars/Arrow (a heavy dependency that bloats the WASM binary). The two-pass,
  zero-intermediate-`Vec` design makes it about as fast as text parsing can be.
- It is human-inspectable and trivially diffable, which matters during data-pipeline
  development.

**Costs.** CSV is **text**: every integer is re-encoded as ASCII digits and re-parsed on load.
For ME block the table is 17 MB; for TX, **305 MB**. Measured sparsity on ME block:
**~65 % of numeric cells are `0`/empty** (block-level census data is mostly zeros — most
blocks have no population in most categories). CSV stores each of those as a literal `0` byte
plus a comma, and the parser still visits each one. This is the worst-case input for a text
format and the strongest argument for a binary columnar alternative (§7).

### 3.3 Tabular data — Parquet (`src/io/parquet.rs`)

The same `ParsedPackCsv` interface is implemented over Parquet via Polars, gated behind the
`parquet` feature (native only — **not WASM**). Native tooling (`build_pack`, experiments)
can read/write Parquet; the browser cannot, which is why the shipped webpacks fall back to
CSV. Parquet would be dramatically smaller (columnar + dictionary + RLE over those 65 % zeros)
but is unavailable on the exact platform that most needs the size win.

### 3.4 Geometry — `*.region.gz`

Covered in §1.6. One file per level; the block file dominates. Written with
`flate2 GzEncoder::best`, read by streaming through `geograph::io::read`.

### 3.5 Render tiles — `geometries.pmtiles` (`src/io/pmtiles.rs`)

A single PMTiles archive containing **Mapbox Vector Tiles** for *all* levels at level-specific
zoom ranges (e.g. state z4–14, block z10–14). Built by:

1. **Topology-preserving simplification** (`region/simplify.rs`): geometry is simplified along
   *arcs* (maximal chains of degree-2 vertices between junctions), so adjacent units share the
   identical simplified boundary and no gaps appear. Tolerance scales with zoom.
2. **Tiling**: each polygon is bucketed into the tiles its bbox spans, clipped
   (Sutherland-Hodgman with a 256/4096 buffer), quantized to the 4096 tile grid, MVT-encoded,
   and gzipped per tile.
3. **`MAX_TILE_SPREAD` guard**: polygons whose bbox spans >64 tiles (huge open-water/tundra
   blocks) are skipped at that zoom to bound memory.

**Design reasoning & the key redundancy.** The region file and the PMTiles file **both encode
the full block geometry**, because they serve different access patterns: the region is the
*exact, queryable topology* for the engine; the PMTiles is *simplified, pre-tiled pixels* for
MapLibre. The browser cannot cheaply derive one from the other at runtime (tiles are lossy and
tile-organized; the region is exact and unit-organized). For ME that is 79 MB + 50 MB of
overlapping coordinate data. This duplication is somewhat fundamental to the
“fast engine + fast map” split, but it is the second-largest line item and worth scrutinizing
(§7).

### 3.6 Chunking — `.partNNN` (data pipeline)

Any file over 50 MiB is split into `.part000`, `.part001`, … (visible in the TX listing: the
block region is 10 parts, PMTiles 7, CSV 6). This is purely a transport concern: it keeps
individual files under host/CDN limits and lets the frontend fetch chunks in parallel and
reassemble. It does not change the logical formats above.

---

## 4. End-to-end: what happens on load (`Map::read_from_pack`)

For each present level (`map/io/read.rs`):

1. Read `manifest.json`, decide format (CSV vs Parquet).
2. Read `data/<level>.<ext>` → `read_pack_csv` / `read_parquet_bytes` → `WeightMatrix`
   (+ `geo_ids`, `parents`, `unit_names`).
3. Build `geo_ids` vector and the `GeoId → index` `HashMap`.
4. Open `geom/<level>.region.gz`, **gunzip + `geograph::io::read`**, which:
   allocate+fill DCEL → rebuild Rook adjacency (natural + forced) → recompute
   ext-boundary/centroids/bounds/`is_exterior` → `bulk_load` R-tree → `unit_to_faces` →
   `face_inner_cycles`. (`geometries` deferred.)
5. `MapLayer::new`, insert into `Map`.

So the load cost per state is roughly:

```
 gunzip(region)  +  parse_DCEL  +  rebuild_adjacency  +  recompute_caches  +  rtree_bulk_load
 + parse_CSV(text→i32 matrix)  +  hash all GEOIDs
```

The region steps run several **O(half-edges)** passes (ME block: 6.4 M; TX block: 38 M). The
CSV step is **O(cells)** of text parsing (TX: 669 k × ~120). These two are the load-time
budget; the lazy `geometries` deferral is what keeps it from being far worse.

`io/read.rs` also emits a `println!` per phase (“Reading vertices…”, etc.). Harmless natively;
in WASM these cross into the JS console and are a (tiny) avoidable cost.

---

## 5. In-memory footprint summary (ME block layer)

| Structure | Approx. bytes | Notes |
|-----------|--------------:|-------|
| DCEL half-edges | ~103 MB | 6.43 M × 16 |
| DCEL vertices | ~76 MB | 3.17 M × 24 (`Coord` 16 + `Option` 8) |
| `edge_length` + scalar caches | ~30 MB | edge lengths dominate |
| Rook + Queen adjacency | ~5–8 MB | CSR + Rook weights |
| R-tree | ~2–3 MB | `num_units × ~48` |
| `WeightMatrix` | ~23 MB | 47 k × ~120 × 4 |
| `geometries` (if materialized) | **+~80–150 MB** | only if `geometry()` is called |

Loaded resident set for a single ME block layer is on the order of **~250 MB before**
geometry materialization. The in-memory `Vertex` is *larger* than its on-disk form (24 B vs
8 B) because of the `Option<HalfEdgeId>` back-pointer and full-precision `f64` coords —
something to keep in mind: shrinking the file does not automatically shrink RAM, and vice
versa.

---

## 6. Where the bytes and milliseconds go (diagnosis)

**Bytes (disk):**

1. `block.region.gz` — half-edges (62 %), vertices (15 %), edge-lengths (16 %). The
   `next`/`prev`/`face` half-edge fields and `edge_length` are **reconstructible** but stored.
2. `geometries.pmtiles` — a second, simplified copy of the same block coordinates.
3. `block.csv` — text encoding of a ~65 %-zero integer table.

**Milliseconds (load):**

1. `geograph::io::read` — gunzip + DCEL parse + adjacency rebuild + cache recompute +
   R-tree bulk-load, all O(half-edges)/O(units).
2. CSV parse — O(cells) text→`i32`.
3. GEOID hashing for the `index` map.

The good news: the architecture already makes the two biggest *potential* costs free or
deferred — the DCEL is stored pre-linked (so no re-linking on load) and `geometries` is lazy.
The remaining costs are concentrated and well-localized.

---

## 7. Alternative designs

Organized by the artifact each targets, with the size/speed trade made explicit. None of these
are recommendations to adopt blindly; they are the design space.

### 7.1 Shrink `*.region.gz`

**(a) Drop reconstructible half-edge fields.** `next`, `prev`, and `face` (12 of 16 bytes per
half-edge) can be rebuilt on load by the same CCW-rotation linking that `build_dcel` already
performs (step 2e). Storing only `origin` per half-edge (or storing per-unit rings of vertex
indices instead of half-edges at all) would cut the dominant section by ~75 %.
*Trade:* load does the O(V·deg) vertex-rotation sort that the current format was specifically
designed to avoid. This is the **central tension**: the format today optimizes load speed at
the cost of size; (a) inverts that. A middle path is to drop `prev` only (derivable from
`next` by one face-cycle walk) and `face` (derivable during the same gap-detection pass),
keeping `next` — modest size win, modest load cost.

**(b) Drop `edge_length` (16 % of the file).** It is already recomputed-equivalent: `cache.rs`
has `edge_length_m`, and the read path *recomputes* Rook weights from it anyway. Recomputing
`edge_length` from vertex coordinates on load is one extra O(E) pass — cheap relative to what
read already does — and removes ~24 MB uncompressed per state.

**(c) Delta + varint coordinates.** Boundary vertices along an arc are spatially adjacent, so
storing coordinate *deltas* as variable-length integers (zigzag varint) instead of absolute
`i32` would shrink the vertex section substantially and compress better. *Caveat:* the DCEL
vertex array is in dedup-insertion order, not spatial/ring order, so this needs a reordering
pass at write time (and a permutation, or acceptance that vertex IDs change).

**(d) Derive the Queen matrix on load** from vertex stars rather than storing it; saves the
Queen CSR (~half of the adjacency bytes). One O(V·deg) pass on read.

**(e) `f32` for stored `f64` scalars.** `area`/`perimeter` (and Rook weights, if ever stored)
in `f32` halve those sections; precision is far beyond what redistricting needs. Small absolute
win (those sections are <1 % today) but free.

**(f) Better compression.** `flate2 best` is DEFLATE. **zstd** (or even brotli) typically gets
10–30 % better ratio *and* decompresses several× faster than zlib — a rare win on both axes.
The constraint is the browser: it must decompress in JS/WASM. zstd has mature WASM builds; this
is probably the **highest value-to-effort change** for both size and load.

### 7.2 Shrink the tabular data

**(g) Ship a binary columnar table the WASM build can read.** A purpose-built format —
per-column `i32`/`f32` arrays with a tiny header (names, types, offsets) — would (i) eliminate
text encode/parse entirely, (ii) be directly `memcpy`-able into the `Array2` (the reader
already pre-allocates and fills column-by-column), and (iii) compress far better than CSV over
the 65 % zeros. This is essentially “Parquet-lite without the dependency.” It is likely the
single biggest combined size **and** load win for the data tables, and it fits the existing
`ParsedPackCsv` dispatch.

**(h) Sparse/bitset encoding for zero-heavy columns.** Given ~65 % zeros, a presence bitmask +
packed non-zero values per column would shrink integer columns dramatically. More complex than
(g); only worth it if (g) alone isn’t enough.

**(i) Make Parquet work in WASM.** Possible (arrow2/parquet2 have lighter footprints than full
Polars) but adds binary size and complexity; (g) achieves most of the benefit with full
control.

### 7.3 Address the geometry duplication (region vs PMTiles)

**(j) Generate render tiles in the browser from the region.** Since the region already holds
exact topology, the frontend *could* tile-and-simplify on demand instead of shipping
`geometries.pmtiles`, removing the second copy entirely. *Trade:* moves significant CPU to the
client and to first-paint latency; PMTiles exists precisely so the browser doesn’t do this.
Likely not worth it for the block level, but plausibly worth it for the *higher* levels (few
units), letting the pack ship PMTiles only for blocks.

**(k) Reconstruct adjacency from PMTiles + a thin topology sidecar.** The inverse of (j): keep
the lossy tiles for rendering and ship only the *non-coordinate* topology (adjacency + caches)
separately, reconstructing exact geometry only when needed. Risky — the engine needs exact
shared-boundary lengths that simplified tiles don’t preserve — but bounds the coordinate copies
to one.

### 7.4 Load-time-only changes (no format change)

**(l) Parallelize the read.** Levels are independent; the region passes (adjacency, caches,
R-tree) are embarrassingly parallel over units/edges. Native uses threads trivially; WASM needs
workers but the frontend already runs the plan in a worker.

**(m) Memory-map / zero-copy the region.** If the file format were made `repr(C)`-compatible
and uncompressed (or block-compressed), the DCEL `Vec`s could be borrowed directly from a
mapped buffer instead of parsed element-by-element, eliminating the parse pass. This pairs
poorly with gzip (whole-file) but well with a chunked/zstd-framed or uncompressed-on-disk
design, and is the logical endpoint if load latency dominates.

**(n) Stream/progressively load levels.** Load `state`/`county` first for an interactive map,
then `block` in the background. The manifest already lists per-level files and counts, so the
frontend can prioritize. This improves *perceived* load without shrinking anything.

### 7.5 Summary of trade directions

| Change | Size | Load CPU | Risk/effort |
|--------|:----:|:--------:|-------------|
| (f) zstd instead of gzip | ↓↓ | ↓ (faster decompress) | low — needs WASM zstd |
| (g) binary columnar data table | ↓↓↓ | ↓↓ | medium |
| (b) drop `edge_length` | ↓ | ↑ (one pass) | low |
| (d) derive Queen on load | ↓ | ↑ | low |
| (a) drop `next`/`prev`/`face` | ↓↓↓ | ↑↑ (re-link) | high — reverses current trade |
| (c) delta+varint coords | ↓↓ | ~ | medium — needs vertex reordering |
| (e) `f32` scalars / weights | ↓ | ~ | low |
| (j/k) de-duplicate geometry | ↓↓ | ↑↑ (client work) | high |
| (l/m) parallel / mmap read | ~ | ↓↓ | medium |
| (n) progressive level loading | ~ | perceived ↓ | low |

The cleanest combined wins with the least architectural risk are **(f) zstd**, **(g) a binary
data table**, and the small derive-on-load reclaims **(b)/(d)/(e)**. The largest *possible*
size reduction — **(a) drop reconstructible half-edge fields** — directly reverses the
size-for-speed bargain the current format makes, so it should be evaluated against (l/m)
load-parallelization rather than adopted in isolation.

---

## Appendix: file/structure index

| Concept | In-memory | On-disk |
|---------|-----------|---------|
| Planar topology + coords | `Dcel`, `Region` (`crates/geograph/src/{dcel,region}.rs`) | `*.region.gz` (`crates/geograph/src/io/`) |
| Adjacency | `AdjacencyMatrix` (`adj.rs`) | Rook/Queen CSR inside `*.region.gz` |
| Per-unit scalars | `Region` cache `Vec`s (`region/cache.rs`) | partially in `*.region.gz`; rest recomputed |
| Spatial index | `SpatialIndex` (`rtree.rs`) | never stored (rebuilt) |
| Demographic table | `WeightMatrix` (`src/graph/weights.rs`) | `data/<level>.csv` (or `.parquet`) |
| Block graph view | `UnitGraph` (`src/graph/unit_graph.rs`) | — (wraps `Region`) |
| Geographic level | `MapLayer` (`src/map/layer.rs`) | one CSV + one region file |
| Whole map | `Map` (`src/map/map.rs`) | pack directory + `manifest.json` |
| District state | `Partition`, `PartGraph` (`src/partition/`) | never stored (runtime only) |
| Render geometry | (built from `Region`) | `geometries.pmtiles` (`src/io/pmtiles.rs`) |
