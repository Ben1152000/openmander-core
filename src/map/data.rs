//! Block-level data (demographics, elections, ...) attached to a map after its geometry
//! is built.
//!
//! A pack is built from geometry alone (TIGER shapes, parent refs, island bridges,
//! area and perimeter columns). Everything else arrives through one standard step,
//! [`Map::add_block_data`]: a table of numeric columns keyed by 2020 block GEOID is
//! joined onto the block layer and summed up to every higher layer. Each call can
//! record a [`DataSource`] that is written to the pack manifest, so a pack says where
//! each of its series came from.

use std::{collections::{HashMap, HashSet}, io::Read, path::Path, sync::Arc};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::map::{GeoId, GeoType, Map};

/// Columns computed from geometry at build time. They cannot be replaced or dropped
/// through the block-data step, because the engine and app rely on them matching
/// the pack's geometry.
pub const GEOMETRY_SERIES: [&str; 6] = [
    "centroid_lon", "centroid_lat", "area_m2", "land_m2", "water_m2", "outer_perimeter_m",
];

/// Where a group of data series came from. Stored in `manifest.json` under `sources`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DataSource {
    /// Short identifier, e.g. `"dra/election"` or `"rdh/2024-general-blocks"`.
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// SHA-256 of the downloaded input file, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// Free-form note (license, retrieval date, method).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Series this source currently provides in the pack. Filled in by `add_block_data`;
    /// trimmed when a later source replaces a series or a series is dropped.
    #[serde(default)]
    pub series: Vec<String>,
}

/// A table of numeric block-level columns keyed by 2020 block GEOID (15 digits).
#[derive(Debug, Clone, Default)]
pub struct BlockData {
    geo_ids:  Vec<String>,
    int_cols: Vec<(String, Vec<i32>)>,
    f64_cols: Vec<(String, Vec<f64>)>,
}

/// What `add_block_data` did, for logging.
#[derive(Debug, Clone, Default)]
pub struct AddBlockDataReport {
    /// Input rows joined to a block.
    pub matched_rows: usize,
    /// Input rows whose GEOID is not a block in this map (skipped).
    pub unmatched_rows: usize,
    /// Blocks with no input row (their values are 0).
    pub blocks_without_data: usize,
    /// Series added for the first time.
    pub added: Vec<String>,
    /// Series that already existed and were overwritten.
    pub replaced: Vec<String>,
    /// For sources split down from larger units, what the split did.
    pub split: Option<crate::map::DisaggregateReport>,
}

/// Zero-pad an all-digit GEOID shorter than 15 characters (CSV readers often drop
/// leading zeros).
pub(crate) fn normalize_block_geoid(s: &str) -> String {
    let s = s.trim();
    if s.len() < 15 && !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
        format!("{s:0>15}")
    } else {
        s.to_string()
    }
}

impl BlockData {
    /// Start a table with the given block GEOIDs (one row each).
    pub fn new(geo_ids: Vec<String>) -> Self {
        Self { geo_ids, int_cols: Vec::new(), f64_cols: Vec::new() }
    }

    #[inline] pub fn len(&self) -> usize { self.geo_ids.len() }
    #[inline] pub fn is_empty(&self) -> bool { self.geo_ids.is_empty() }

    /// Block GEOIDs, one per row.
    #[inline] pub fn geo_ids(&self) -> &[String] { &self.geo_ids }

    /// Values of an integer column.
    pub fn int_column(&self, name: &str) -> Option<&[i32]> {
        self.int_cols.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_slice())
    }

    /// Values of a float column.
    pub fn f64_column(&self, name: &str) -> Option<&[f64]> {
        self.f64_cols.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_slice())
    }

    /// Names of all columns, integer columns first.
    pub fn series_names(&self) -> Vec<String> {
        self.int_cols.iter().map(|(n, _)| n.clone())
            .chain(self.f64_cols.iter().map(|(n, _)| n.clone()))
            .collect()
    }

    fn check_new_column(&self, name: &str, len: usize) -> Result<()> {
        ensure!(!name.is_empty(), "column name must not be empty");
        ensure!(len == self.len(), "column {name} has {len} values, expected {}", self.len());
        ensure!(
            !self.int_cols.iter().any(|(n, _)| n == name) && !self.f64_cols.iter().any(|(n, _)| n == name),
            "duplicate column {name}"
        );
        Ok(())
    }

    /// Add an integer (count) column.
    pub fn add_int(&mut self, name: impl Into<String>, values: Vec<i32>) -> Result<()> {
        let name = name.into();
        self.check_new_column(&name, values.len())?;
        self.int_cols.push((name, values));
        Ok(())
    }

    /// Add a floating-point column.
    pub fn add_f64(&mut self, name: impl Into<String>, values: Vec<f64>) -> Result<()> {
        let name = name.into();
        self.check_new_column(&name, values.len())?;
        self.f64_cols.push((name, values));
        Ok(())
    }

    /// Rename columns (`old → new`); names not in the map are kept.
    pub fn rename(&mut self, renames: &HashMap<String, String>) -> Result<()> {
        for (name, _) in self.int_cols.iter_mut() {
            if let Some(new) = renames.get(name) { *name = new.clone(); }
        }
        for (name, _) in self.f64_cols.iter_mut() {
            if let Some(new) = renames.get(name) { *name = new.clone(); }
        }
        let names = self.series_names();
        let unique: HashSet<&String> = names.iter().collect();
        ensure!(unique.len() == names.len(), "renaming produced duplicate column names");
        Ok(())
    }

    /// Keep only the named columns (in their current order).
    pub fn select(&mut self, keep: &HashSet<String>) {
        self.int_cols.retain(|(n, _)| keep.contains(n));
        self.f64_cols.retain(|(n, _)| keep.contains(n));
    }

    /// Read a CSV with a header row, an id column and numeric columns. Each column's type
    /// is sniffed from its first non-empty value: integers become count columns, anything
    /// with a decimal point or exponent becomes a float column, and non-numeric columns are
    /// skipped. Empty or unparsable cells read as 0.
    pub fn read_csv(path: &Path, id_col: &str) -> Result<Self> {
        let file = std::fs::File::open(path)
            .with_context(|| format!("Failed to open CSV: {}", path.display()))?;
        Self::read_csv_from(file, id_col)
            .with_context(|| format!("Failed to read block data CSV: {}", path.display()))
    }

    /// Like [`Self::read_csv`], from any reader.
    pub fn read_csv_from<R: Read>(reader: R, id_col: &str) -> Result<Self> {
        Self::read_csv_impl(reader, id_col, true)
    }

    /// Like [`Self::read_csv_from`], for unit-level data (precincts, VTDs, ...): ids are
    /// only trimmed, never padded to block GEOID length.
    pub fn read_unit_csv_from<R: Read>(reader: R, id_col: &str) -> Result<Self> {
        Self::read_csv_impl(reader, id_col, false)
    }

    fn read_csv_impl<R: Read>(reader: R, id_col: &str, pad_geoids: bool) -> Result<Self> {
        let mut rdr = csv::ReaderBuilder::new().has_headers(true).from_reader(reader);
        let headers: Vec<String> = rdr.headers().context("failed to read CSV headers")?
            .iter().map(|s| s.trim().trim_start_matches('\u{feff}').to_string()).collect();
        let id_idx = headers.iter().position(|h| h == id_col)
            .ok_or_else(|| anyhow!("CSV has no id column '{id_col}' (columns: {})", headers.join(", ")))?;

        let records: Vec<csv::StringRecord> = rdr.records()
            .collect::<std::result::Result<_, _>>()
            .context("failed to read CSV record")?;

        #[derive(Clone, Copy)]
        enum Kind { Int, Float, Skip }
        let kinds: Vec<Kind> = (0..headers.len()).map(|ci| {
            if ci == id_idx { return Kind::Skip; }
            let first = records.iter()
                .map(|r| r.get(ci).unwrap_or("").trim())
                .find(|v| !v.is_empty());
            match first {
                None => Kind::Int,
                Some(v) if v.parse::<i64>().is_ok() => Kind::Int,
                Some(v) if v.parse::<f64>().is_ok() => Kind::Float,
                Some(_) => Kind::Skip,
            }
        }).collect();

        let mut data = Self::new(records.iter()
            .map(|r| {
                let id = r.get(id_idx).unwrap_or("");
                if pad_geoids { normalize_block_geoid(id) } else { id.trim().to_string() }
            })
            .collect());
        for (ci, kind) in kinds.iter().enumerate() {
            match kind {
                Kind::Int => data.add_int(headers[ci].clone(), records.iter()
                    .map(|r| {
                        let v = r.get(ci).unwrap_or("").trim();
                        // Tolerate "12.0"-style integers.
                        v.parse::<i64>().map(|x| x as i32)
                            .or_else(|_| v.parse::<f64>().map(|x| x.round() as i32))
                            .unwrap_or(0)
                    })
                    .collect())?,
                Kind::Float => data.add_f64(headers[ci].clone(), records.iter()
                    .map(|r| r.get(ci).unwrap_or("").trim().parse::<f64>().unwrap_or(0.0))
                    .collect())?,
                Kind::Skip => {}
            }
        }
        Ok(data)
    }
}

impl Map {
    /// Data sources recorded for this map (from the manifest, plus any added since).
    #[inline]
    pub fn data_sources(&self) -> &[DataSource] { &self.sources }

    /// Join block-level columns onto the block layer and sum them into every higher
    /// layer. Columns that already exist are replaced; others are appended. Input rows
    /// whose GEOID is not a block of this map are skipped, and blocks with no row get 0.
    ///
    /// If `source` is given it is recorded (with its `series` set to the columns added
    /// here), and earlier sources stop claiming any series this call replaced.
    pub fn add_block_data(&mut self, data: &BlockData, source: Option<DataSource>) -> Result<AddBlockDataReport> {
        let series = data.series_names();
        ensure!(!series.is_empty(), "block data has no numeric columns");
        if let Some(name) = series.iter().find(|n| GEOMETRY_SERIES.contains(&n.as_str())) {
            bail!("'{name}' is computed from the pack geometry and cannot be replaced");
        }

        let block = self.layer(GeoType::Block)
            .ok_or_else(|| anyhow!("map has no block layer"))?;
        let n_blocks = block.len();

        // Input row → block index.
        let mut report = AddBlockDataReport::default();
        let rows: Vec<Option<usize>> = data.geo_ids.iter()
            .map(|id| block.index.get(&GeoId::new(GeoType::Block, &normalize_block_geoid(id))).map(|&i| i as usize))
            .collect();
        let mut has_data = vec![false; n_blocks];
        for b in rows.iter().flatten() { has_data[*b] = true; }
        report.matched_rows = rows.iter().filter(|r| r.is_some()).count();
        report.unmatched_rows = rows.len() - report.matched_rows;
        report.blocks_without_data = has_data.iter().filter(|&&h| !h).count();
        ensure!(report.matched_rows > 0,
            "none of the {} input GEOIDs match a block in this map (expected 15-digit 2020 block GEOIDs)",
            rows.len());

        // Scatter to block order (duplicate rows for one block are summed).
        let block_ints: Vec<(String, Vec<i32>)> = data.int_cols.iter().map(|(name, vals)| {
            let mut col = vec![0i32; n_blocks];
            for (r, b) in rows.iter().enumerate() {
                if let Some(b) = b { col[*b] = col[*b].saturating_add(vals[r]); }
            }
            (name.clone(), col)
        }).collect();
        let block_f64s: Vec<(String, Vec<f64>)> = data.f64_cols.iter().map(|(name, vals)| {
            let mut col = vec![0.0f64; n_blocks];
            for (r, b) in rows.iter().enumerate() {
                if let Some(b) = b { col[*b] += vals[r]; }
            }
            (name.clone(), col)
        }).collect();

        let existing: HashSet<String> = block.unit_weights.series();
        for name in &series {
            if existing.contains(name) { report.replaced.push(name.clone()) } else { report.added.push(name.clone()) }
        }

        // Sum block columns into each other layer through the block → parent index.
        for ty in GeoType::ALL {
            let Some(layer) = self.layer(ty) else { continue };
            let (ints, f64s) = if ty == GeoType::Block {
                (block_ints.clone(), block_f64s.clone())
            } else {
                let parent = self.parent_indices(GeoType::Block, ty)?;
                let n = layer.len();
                let sum_i = |vals: &Vec<i32>| {
                    let mut out = vec![0i32; n];
                    for (b, &p) in parent.iter().enumerate() {
                        if p != u32::MAX { out[p as usize] = out[p as usize].saturating_add(vals[b]); }
                    }
                    out
                };
                let sum_f = |vals: &Vec<f64>| {
                    let mut out = vec![0.0f64; n];
                    for (b, &p) in parent.iter().enumerate() {
                        if p != u32::MAX { out[p as usize] += vals[b]; }
                    }
                    out
                };
                (
                    block_ints.iter().map(|(name, v)| (name.clone(), sum_i(v))).collect(),
                    block_f64s.iter().map(|(name, v)| (name.clone(), sum_f(v))).collect(),
                )
            };
            let new_weights = layer.unit_weights.with_columns(ints, f64s);
            self.layer_mut(ty).expect("layer exists").unit_weights = Arc::new(new_weights);
        }

        // Provenance: earlier sources give up replaced series; record the new one.
        let replaced: HashSet<&String> = series.iter().collect();
        self.trim_sources(|s| replaced.contains(&s.to_string()));
        if let Some(mut source) = source {
            source.series = series;
            self.sources.push(source);
        }

        Ok(report)
    }

    /// Remove every series for which `drop` returns true from all layers (geometry series
    /// are never removed). Returns the removed names, sorted.
    pub fn drop_series(&mut self, drop: impl Fn(&str) -> bool) -> Vec<String> {
        let should_drop = |name: &str| !GEOMETRY_SERIES.contains(&name) && drop(name);
        let mut removed: HashSet<String> = HashSet::new();
        for ty in GeoType::ALL {
            let Some(layer) = self.layer_mut(ty) else { continue };
            removed.extend(layer.unit_weights.series().into_iter().filter(|n| should_drop(n)));
            layer.unit_weights = Arc::new(layer.unit_weights.without_series(should_drop));
        }
        self.trim_sources(|s| removed.contains(s));
        let mut removed: Vec<String> = removed.into_iter().collect();
        removed.sort();
        removed
    }

    /// Drop `series` from every recorded source; forget sources left with none.
    fn trim_sources(&mut self, gone: impl Fn(&str) -> bool) {
        self.sources.retain_mut(|source| {
            let had_series = !source.series.is_empty();
            source.series.retain(|s| !gone(s));
            !(had_series && source.series.is_empty())
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_csv_sniffs_types_and_pads_geoids() {
        let csv = "GEOID,name,E_20_PRES_Dem,share\n10010201001000,x,5,0.5\n010010201001001,y,,1e-1\n";
        let data = BlockData::read_csv_from(csv.as_bytes(), "GEOID").unwrap();
        assert_eq!(data.geo_ids, vec!["010010201001000", "010010201001001"]);
        assert_eq!(data.int_cols, vec![("E_20_PRES_Dem".to_string(), vec![5, 0])]);
        assert_eq!(data.f64_cols, vec![("share".to_string(), vec![0.5, 0.1])]);
    }

    #[test]
    fn rename_rejects_duplicates() {
        let mut data = BlockData::new(vec!["a".into()]);
        data.add_int("x", vec![1]).unwrap();
        data.add_int("y", vec![2]).unwrap();
        let renames = HashMap::from([("x".to_string(), "y".to_string())]);
        assert!(data.rename(&renames).is_err());
    }

    #[test]
    fn add_rejects_wrong_length_and_duplicates() {
        let mut data = BlockData::new(vec!["a".into(), "b".into()]);
        assert!(data.add_int("x", vec![1]).is_err());
        data.add_int("x", vec![1, 2]).unwrap();
        assert!(data.add_f64("x", vec![1.0, 2.0]).is_err());
    }

    #[test]
    fn trim_sources_forgets_emptied_sources() {
        let mut map = Map::default();
        map.sources = vec![
            DataSource { name: "a".into(), series: vec!["x".into(), "y".into()], ..Default::default() },
            DataSource { name: "b".into(), series: vec!["z".into()], ..Default::default() },
            DataSource { name: "c".into(), ..Default::default() },
        ];
        map.trim_sources(|s| s == "y" || s == "z");
        let names: Vec<_> = map.sources.iter().map(|s| (s.name.as_str(), s.series.clone())).collect();
        assert_eq!(names, vec![("a", vec!["x".to_string()]), ("c", vec![])]);
    }
}
