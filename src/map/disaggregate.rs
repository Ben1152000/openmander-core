//! Split data reported for larger units (precincts, VTDs, counties) down to blocks.
//!
//! [`Map::disaggregate`] takes a table keyed by unit id ([`UnitData`]), a [`Crosswalk`]
//! that puts every block in at most one unit, and a block [`Weight`]. Each block gets
//! `value × w_block / w_unit` of its unit's value. A unit whose blocks all have zero weight
//! splits its value equally among them. Integer columns are rounded with the largest
//! remainder (Hamilton) method, per unit and per column, so every unit total is kept
//! exactly. The result is a [`BlockData`] that goes into [`Map::add_block_data`].
//!
//! This follows the Redistricting Data Hub method (block weight = voting-age population),
//! except that units the crosswalk doesn't cover are never guessed: they are an error, or
//! dropped and reported, unless `remap` points them at another unit.

use std::collections::{HashMap, HashSet};
use std::io::Read;

use anyhow::{Context, Result, anyhow, bail, ensure};

use crate::map::{BlockData, GeoType, Map, data::normalize_block_geoid};

/// A table of numeric columns keyed by unit id (precinct, VTD GEOID, county FIPS, ...).
/// Same shape as [`BlockData`]; read it with [`BlockData::read_unit_csv_from`], which
/// leaves ids as they are (no padding to block GEOID length).
pub type UnitData = BlockData;

/// Which unit each block belongs to.
#[derive(Debug, Clone)]
pub enum Crosswalk {
    /// The units are a layer of this map (VTD, county, tract, ...), matched by GEOID
    /// through the blocks' parent references.
    Layer(GeoType),
    /// An explicit block GEOID → unit id table, e.g. the `PRECINCTID` column of an RDH
    /// block file. Blocks not in the table belong to no unit.
    Table(HashMap<String, String>),
}

impl Crosswalk {
    /// Read a block → unit table from a CSV with a header row.
    pub fn read_csv_from<R: Read>(reader: R, block_col: &str, unit_col: &str) -> Result<Self> {
        let mut rdr = csv::ReaderBuilder::new().has_headers(true).from_reader(reader);
        let headers: Vec<String> = rdr.headers().context("failed to read CSV headers")?
            .iter().map(|s| s.trim().trim_start_matches('\u{feff}').to_string()).collect();
        let col = |name: &str| headers.iter().position(|h| h == name)
            .ok_or_else(|| anyhow!("crosswalk CSV has no column '{name}'"));
        let (bi, ui) = (col(block_col)?, col(unit_col)?);
        let mut table = HashMap::new();
        let mut record = csv::StringRecord::new();
        while rdr.read_record(&mut record).context("failed to read CSV record")? {
            let block = normalize_block_geoid(record.get(bi).unwrap_or(""));
            let unit = record.get(ui).unwrap_or("").trim();
            if block.is_empty() || unit.is_empty() { continue }
            if let Some(prev) = table.insert(block.clone(), unit.to_string())
                && prev != unit
            {
                bail!("crosswalk puts block {block} in both '{prev}' and '{unit}'");
            }
        }
        Ok(Self::Table(table))
    }
}

/// How much of a unit's value each of its blocks gets, in proportion.
#[derive(Debug, Clone)]
pub enum Weight {
    /// A block series, e.g. `V_20_VAP_Total`.
    Series(String),
    /// A linear combination of block series, e.g. VAP minus prison population
    /// `[("V_20_VAP_Total", 1.0), ("GQ_20_Prison", -1.0)]`. Negative results count as 0.
    Linear(Vec<(String, f64)>),
    /// Every block the same.
    Uniform,
    /// Block land area (`land_m2`).
    Area,
}

impl Default for Weight {
    fn default() -> Self { Self::Series("V_20_VAP_Total".to_string()) }
}

/// What to do with data rows whose unit has no blocks in the crosswalk.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Unmatched {
    /// Fail, listing the units (default).
    #[default]
    Error,
    /// Leave their values out and list them in the report.
    Drop,
}

/// Integer rounding of the split values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Rounding {
    /// Largest remainder per unit and column: integer columns stay integers and every
    /// unit total is kept exactly (default).
    #[default]
    Hamilton,
    /// No rounding: integer columns come out as float columns.
    None,
}

/// Options for [`Map::disaggregate`].
#[derive(Debug, Clone)]
pub struct Disaggregation {
    pub crosswalk: Crosswalk,
    pub weight: Weight,
    /// Data unit id → crosswalk unit id, applied before matching (renamed precincts).
    pub remap: HashMap<String, String>,
    pub unmatched: Unmatched,
    pub rounding: Rounding,
}

impl Disaggregation {
    /// Defaults: VAP weight, unmatched units are an error, Hamilton rounding.
    pub fn new(crosswalk: Crosswalk) -> Self {
        Self {
            crosswalk,
            weight: Weight::default(),
            remap: HashMap::new(),
            unmatched: Unmatched::default(),
            rounding: Rounding::default(),
        }
    }
}

/// What [`Map::disaggregate`] did.
#[derive(Debug, Clone, Default)]
pub struct DisaggregateReport {
    /// Distinct units in the data.
    pub data_units: usize,
    /// Data units split onto blocks.
    pub matched_units: usize,
    /// Data units whose id was changed through `remap`.
    pub remapped_units: usize,
    /// Data units with no blocks (dropped with [`Unmatched::Drop`]), sorted.
    pub dropped_units: Vec<String>,
    /// Per column, the total left out with the dropped units.
    pub dropped_totals: Vec<(String, f64)>,
    /// Units whose blocks all had zero weight, so their values were split equally, sorted.
    pub uniform_units: Vec<String>,
    /// Crosswalk units that have blocks but no data row (their blocks get 0).
    pub units_without_data: usize,
    /// Blocks that belong to no unit (they get 0).
    pub blocks_without_unit: usize,
}

/// Split `total` over `weights` (summing to `wsum > 0`) with the largest remainder method.
fn hamilton(total: i64, weights: &[f64], wsum: f64) -> Vec<i64> {
    let sign = if total < 0 { -1 } else { 1 };
    let total = total.abs();
    let exact: Vec<f64> = weights.iter().map(|w| total as f64 * w / wsum).collect();
    let mut out: Vec<i64> = exact.iter().map(|x| x.floor() as i64).collect();
    let short = total - out.iter().sum::<i64>();
    if short > 0 {
        let mut order: Vec<usize> = (0..weights.len()).collect();
        // Largest fractional part first; ties go to the larger weight, then the lower index.
        order.sort_by(|&a, &b| {
            let (fa, fb) = (exact[a] - out[a] as f64, exact[b] - out[b] as f64);
            fb.total_cmp(&fa).then(weights[b].total_cmp(&weights[a])).then(a.cmp(&b))
        });
        for &i in order.iter().cycle().take(short as usize) { out[i] += 1; }
    }
    out.iter_mut().for_each(|v| *v *= sign);
    out
}

impl Map {
    /// Split unit-level `data` down to this map's blocks. See the [module docs](self).
    pub fn disaggregate(&self, data: &UnitData, how: &Disaggregation) -> Result<(BlockData, DisaggregateReport)> {
        let block = self.layer(GeoType::Block).ok_or_else(|| anyhow!("map has no block layer"))?;
        let n_blocks = block.len();
        let series = data.series_names();
        ensure!(!series.is_empty(), "unit data has no numeric columns");

        // Block → unit (index into `unit_ids`).
        let (unit_ids, block_unit): (Vec<String>, Vec<Option<usize>>) = match &how.crosswalk {
            Crosswalk::Layer(ty) => {
                ensure!(*ty != GeoType::Block, "a block crosswalk needs no disaggregation");
                let layer = self.layer(*ty).ok_or_else(|| anyhow!("map has no {ty:?} layer"))?;
                let parent = self.parent_indices(GeoType::Block, *ty)?;
                (
                    layer.geo_ids().iter().map(|g| g.id().to_string()).collect(),
                    parent.iter().map(|&p| (p != u32::MAX).then_some(p as usize)).collect(),
                )
            }
            Crosswalk::Table(table) => {
                let mut ids: Vec<String> = table.values().cloned().collect::<HashSet<_>>().into_iter().collect();
                ids.sort();
                let index: HashMap<&str, usize> = ids.iter().enumerate().map(|(i, s)| (s.as_str(), i)).collect();
                let block_unit = block.geo_ids().iter()
                    .map(|g| table.get(g.id()).map(|u| index[u.as_str()]))
                    .collect();
                (ids, block_unit)
            }
        };
        let unit_index: HashMap<&str, usize> = unit_ids.iter().enumerate().map(|(i, s)| (s.as_str(), i)).collect();
        let mut unit_blocks: Vec<Vec<usize>> = vec![Vec::new(); unit_ids.len()];
        for (b, u) in block_unit.iter().enumerate() {
            if let Some(u) = u { unit_blocks[*u].push(b) }
        }

        let mut report = DisaggregateReport {
            blocks_without_unit: block_unit.iter().filter(|u| u.is_none()).count(),
            ..Default::default()
        };

        // Data row → unit, after remapping. Rows of one unit are summed below.
        let mut row_unit: Vec<Option<usize>> = Vec::with_capacity(data.len());
        let mut seen: HashSet<&str> = HashSet::new();
        let mut unmatched: Vec<(String, Vec<usize>)> = Vec::new();
        for (r, raw) in data.geo_ids().iter().enumerate() {
            let raw = raw.trim();
            let id = match how.remap.get(raw) {
                Some(to) => { if seen.insert(raw) { report.remapped_units += 1 } to.as_str() }
                None => { seen.insert(raw); raw }
            };
            let unit = unit_index.get(id).copied().filter(|&u| !unit_blocks[u].is_empty());
            if unit.is_none() {
                match unmatched.iter_mut().find(|(u, _)| u == raw) {
                    Some((_, rows)) => rows.push(r),
                    None => unmatched.push((raw.to_string(), vec![r])),
                }
            }
            row_unit.push(unit);
        }
        report.data_units = seen.len();

        let column = |name: &str| -> Vec<f64> {
            data.int_column(name).map(|v| v.iter().map(|&x| x as f64).collect())
                .or_else(|| data.f64_column(name).map(<[f64]>::to_vec))
                .expect("column listed by series_names")
        };
        if !unmatched.is_empty() {
            unmatched.sort_by(|a, b| a.0.cmp(&b.0));
            if how.unmatched == Unmatched::Error {
                let list: Vec<String> = unmatched.iter().take(10).map(|(u, rows)| {
                    let total: f64 = series.iter().map(|s| { let c = column(s); rows.iter().map(|&r| c[r]).sum::<f64>() }).sum();
                    format!("'{u}' (values sum to {total})")
                }).collect();
                bail!(
                    "{} unit(s) in the data have no blocks in the crosswalk: {}{}. Map them with `remap`, \
                     or drop them with `unmatched = drop`.",
                    unmatched.len(), list.join(", "), if unmatched.len() > 10 { ", ..." } else { "" }
                );
            }
            report.dropped_units = unmatched.iter().map(|(u, _)| u.clone()).collect();
            report.dropped_totals = series.iter().map(|s| {
                let c = column(s);
                (s.clone(), unmatched.iter().flat_map(|(_, rows)| rows).map(|&r| c[r]).sum())
            }).collect();
        }

        // Block weights.
        let series_col = |name: &str| block.weights().column_as_f64(name)
            .ok_or_else(|| anyhow!("weight series '{name}' is not in the block layer"));
        let mut weights: Vec<f64> = match &how.weight {
            Weight::Series(name) => series_col(name)?,
            Weight::Linear(terms) => {
                let mut w = vec![0.0; n_blocks];
                for (name, coef) in terms {
                    for (wi, v) in w.iter_mut().zip(series_col(name)?) { *wi += coef * v }
                }
                w
            }
            Weight::Uniform => vec![1.0; n_blocks],
            Weight::Area => series_col("land_m2")?,
        };
        weights.iter_mut().for_each(|w| if !w.is_finite() || *w < 0.0 { *w = 0.0 });

        // Units with data, and whether their blocks have any weight.
        let has_data: HashSet<usize> = row_unit.iter().flatten().copied().collect();
        report.matched_units = has_data.len();
        report.units_without_data = (0..unit_ids.len())
            .filter(|u| !unit_blocks[*u].is_empty() && !has_data.contains(u)).count();
        let mut unit_wsum = vec![0.0; unit_ids.len()];
        for &u in &has_data {
            unit_wsum[u] = unit_blocks[u].iter().map(|&b| weights[b]).sum();
            if unit_wsum[u] <= 0.0 {
                report.uniform_units.push(unit_ids[u].clone());
                for &b in &unit_blocks[u] { weights[b] = 1.0 }
                unit_wsum[u] = unit_blocks[u].len() as f64;
            }
        }
        report.uniform_units.sort();

        let mut out = BlockData::new(block.geo_ids().iter().map(|g| g.id().to_string()).collect());
        for name in &series {
            // Unit totals.
            let mut totals_i = vec![0i64; unit_ids.len()];
            let mut totals_f = vec![0.0f64; unit_ids.len()];
            let ints = data.int_column(name);
            for (r, u) in row_unit.iter().enumerate() {
                let Some(u) = *u else { continue };
                match ints {
                    Some(v) => totals_i[u] += v[r] as i64,
                    None => totals_f[u] += data.f64_column(name).expect("float column")[r],
                }
            }

            if ints.is_some() && how.rounding == Rounding::Hamilton {
                let mut col = vec![0i32; n_blocks];
                for &u in &has_data {
                    let blocks = &unit_blocks[u];
                    let w: Vec<f64> = blocks.iter().map(|&b| weights[b]).collect();
                    for (&b, v) in blocks.iter().zip(hamilton(totals_i[u], &w, unit_wsum[u])) {
                        col[b] = i32::try_from(v).map_err(|_| anyhow!("{name}: value {v} overflows i32"))?;
                    }
                }
                let kept: i64 = col.iter().map(|&v| v as i64).sum();
                ensure!(kept == totals_i.iter().sum::<i64>(), "{name}: split changed the total (bug)");
                out.add_int(name.clone(), col)?;
            } else {
                if ints.is_some() { for u in 0..unit_ids.len() { totals_f[u] = totals_i[u] as f64 } }
                let mut col = vec![0.0f64; n_blocks];
                for &u in &has_data {
                    for &b in &unit_blocks[u] { col[b] = totals_f[u] * weights[b] / unit_wsum[u] }
                }
                out.add_f64(name.clone(), col)?;
            }
        }
        Ok((out, report))
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use geo::{LineString, MultiPolygon, Polygon};
    use geograph::Region;

    use super::*;
    use crate::{graph::WeightMatrix, map::{GeoId, MapLayer, ParentRefs}};

    fn squares(n: usize) -> Arc<Region> {
        let polys = (0..n).map(|i| {
            let x = i as f64 * 0.01;
            MultiPolygon(vec![Polygon::new(
                LineString::from(vec![(x, 0.0), (x + 0.01, 0.0), (x + 0.01, 0.01), (x, 0.01), (x, 0.0)]),
                vec![],
            )])
        }).collect();
        match Region::new(polys, None) {
            Ok(r) => Arc::new(r),
            Err(e) => panic!("region: {e:?}"),
        }
    }

    fn layer(ty: GeoType, ids: &[&str], parents: Vec<ParentRefs>, ints: Vec<(&str, Vec<i64>)>) -> MapLayer {
        let geo_ids: Vec<GeoId> = ids.iter().map(|id| GeoId::new(ty, id)).collect();
        let index = geo_ids.iter().enumerate().map(|(i, g)| (g.clone(), i as u32)).collect();
        let weights = WeightMatrix::new(
            ids.len(),
            ints.into_iter().map(|(n, v)| (n.to_string(), v)).collect(),
            HashMap::new(),
        );
        MapLayer::new(ty, geo_ids, index, parents, vec![String::new(); ids.len()],
            Arc::new(weights), squares(ids.len()))
    }

    const BLOCKS: [&str; 5] = [
        "100010001001000", "100010001001001", "100010001001002", "100010002001000", "100010002001001",
    ];

    const A: &str = "10001000001";
    const B: &str = "10001000002";

    /// Five blocks: three in VTD A (VAP 1, 2, 3), two in VTD B (VAP 0, 0).
    fn map() -> Map {
        let vtd_of = [A, A, A, B, B];
        let parents = vtd_of.iter().map(|v| {
            let mut p = ParentRefs::default();
            p.set(GeoType::VTD, Some(GeoId::new(GeoType::VTD, v)));
            p
        }).collect();
        let mut map = Map::default();
        map.insert(layer(GeoType::Block, &BLOCKS, parents,
            vec![("V_20_VAP_Total", vec![1, 2, 3, 0, 0]), ("land_m2", vec![1, 1, 1, 1, 3])]));
        map.insert(layer(GeoType::VTD, &[A, B], vec![ParentRefs::default(); 2], vec![]));
        map
    }

    fn units(ids: &[&str], cols: Vec<(&str, Vec<i32>)>) -> UnitData {
        let mut d = UnitData::new(ids.iter().map(|s| s.to_string()).collect());
        for (n, v) in cols { d.add_int(n, v).unwrap() }
        d
    }

    #[test]
    fn hamilton_keeps_totals() {
        assert_eq!(hamilton(10, &[1.0, 1.0, 1.0], 3.0), vec![4, 3, 3]);
        assert_eq!(hamilton(7, &[1.0, 2.0, 3.0], 6.0), vec![1, 2, 4]);
        assert_eq!(hamilton(-5, &[1.0, 1.0], 2.0), vec![-3, -2]);
        assert_eq!(hamilton(0, &[1.0, 2.0], 3.0), vec![0, 0]);
    }

    #[test]
    fn layer_crosswalk_splits_by_vap_and_uniform_on_zero_weight() {
        let data = units(&[A, B], vec![("votes", vec![60, 5])]);
        let (out, report) = map().disaggregate(&data, &Disaggregation::new(Crosswalk::Layer(GeoType::VTD))).unwrap();
        assert_eq!(out.int_column("votes").unwrap(), &[10, 20, 30, 3, 2]);
        assert_eq!(report.matched_units, 2);
        assert_eq!(report.uniform_units, vec![B]);
        assert_eq!(report.blocks_without_unit, 0);
    }

    #[test]
    fn table_crosswalk_remap_and_unmatched() {
        let table = HashMap::from([
            (BLOCKS[0].to_string(), "P1".to_string()),
            (BLOCKS[1].to_string(), "P1".to_string()),
            (BLOCKS[2].to_string(), "P2".to_string()),
        ]);
        let mut how = Disaggregation::new(Crosswalk::Table(table));
        let data = units(&["P1", "P2", "P9", "OLD"], vec![("votes", vec![9, 4, 7, 1])]);

        let err = map().disaggregate(&data, &how).unwrap_err().to_string();
        assert!(err.contains("'OLD'") && err.contains("'P9'"), "{err}");

        how.remap.insert("OLD".into(), "P2".into());
        how.unmatched = Unmatched::Drop;
        let (out, report) = map().disaggregate(&data, &how).unwrap();
        assert_eq!(out.int_column("votes").unwrap(), &[3, 6, 5, 0, 0]);
        assert_eq!(report.dropped_units, vec!["P9"]);
        assert_eq!(report.dropped_totals, vec![("votes".to_string(), 7.0)]);
        assert_eq!(report.remapped_units, 1);
        assert_eq!(report.blocks_without_unit, 2);
    }

    #[test]
    fn weights_and_float_columns() {
        let mut how = Disaggregation::new(Crosswalk::Layer(GeoType::VTD));
        how.weight = Weight::Area;
        how.rounding = Rounding::None;
        let data = units(&[B], vec![("votes", vec![8])]);
        let (out, report) = map().disaggregate(&data, &how).unwrap();
        assert_eq!(out.f64_column("votes").unwrap(), &[0.0, 0.0, 0.0, 2.0, 6.0]);
        assert_eq!(report.units_without_data, 1);

        how.weight = Weight::Linear(vec![("V_20_VAP_Total".into(), 1.0), ("land_m2".into(), -2.0)]);
        how.rounding = Rounding::Hamilton;
        let data = units(&[A], vec![("votes", vec![4])]);
        let (out, _) = map().disaggregate(&data, &how).unwrap();
        // Weights 1-2<0→0, 2-2=0, 3-2=1: all of A goes to the third block.
        assert_eq!(out.int_column("votes").unwrap(), &[0, 0, 4, 0, 0]);

        how.weight = Weight::Series("missing".into());
        assert!(map().disaggregate(&data, &how).is_err());
    }

    #[test]
    fn unit_csv_keeps_ids() {
        let d = UnitData::read_unit_csv_from("VTD,votes\n10001000001,3\n".as_bytes(), "VTD").unwrap();
        assert_eq!(d.geo_ids(), &["10001000001".to_string()]);
        let (out, _) = map().disaggregate(&d, &Disaggregation::new(Crosswalk::Layer(GeoType::VTD))).unwrap();
        // 3 votes over VAP 1, 2, 3: exact 0.5, 1, 1.5; the tied remainder goes to the larger weight.
        assert_eq!(out.int_column("votes").unwrap(), &[0, 1, 2, 0, 0]);
    }

    #[test]
    fn crosswalk_from_csv() {
        let csv = "GEOID20,PRECINCTID\n10001000100100,Kent-:-1\n100010001001001,Kent-:-2\n";
        let Crosswalk::Table(t) = Crosswalk::read_csv_from(csv.as_bytes(), "GEOID20", "PRECINCTID").unwrap()
            else { panic!("table") };
        assert_eq!(t["010001000100100"], "Kent-:-1");
        assert_eq!(t.len(), 2);
        let bad = "b,u\n1,x\n1,y\n";
        assert!(Crosswalk::read_csv_from(bad.as_bytes(), "b", "u").is_err());
    }
}
