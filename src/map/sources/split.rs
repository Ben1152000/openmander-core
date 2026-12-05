//! The `split` table of a source: data reported for larger units, split down to blocks
//! with [`Map::disaggregate`].
//!
//! ```toml
//! [[source]]
//! adapter = "rdh_block"
//! path = "de_2026_gen_prec_csv.zip"
//! id_col = "UNIQUE_ID"
//! split = { level = "precinct", unmatched = "drop", crosswalk = { path = "de_2024_gen_2020_blocks_csv.zip", unit_col = "PRECINCTID" } }
//! ```

use std::{collections::BTreeMap, path::{Path, PathBuf}};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::map::{BlockData, Crosswalk, DisaggregateReport, Disaggregation, GeoType, Map, Rounding, UnitData, Unmatched, Weight};

use super::cache;

/// The units the data is reported for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SplitLevel {
    County,
    Tract,
    Group,
    Vtd,
    /// Any units given by a `crosswalk` table (precincts, wards, ...).
    Precinct,
}

fn default_block_col() -> String { "GEOID20".to_string() }

/// A block → unit table in a CSV (or a CSV in a zip).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrosswalkSpec {
    pub path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member: Option<String>,
    #[serde(default = "default_block_col")]
    pub block_col: String,
    pub unit_col: String,
}

/// Block weight: a series name, `"uniform"`, `"area"`, or a table of series → coefficient
/// (e.g. `{ V_20_VAP_Total = 1, GQ_20_Prison = -1 }`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum WeightSpec {
    Name(String),
    Linear(BTreeMap<String, f64>),
}

impl Default for WeightSpec {
    fn default() -> Self { Self::Name("V_20_VAP_Total".to_string()) }
}

impl WeightSpec {
    fn to_weight(&self) -> Weight {
        match self {
            Self::Name(n) if n == "uniform" => Weight::Uniform,
            Self::Name(n) if n == "area" => Weight::Area,
            Self::Name(n) => Weight::Series(n.clone()),
            Self::Linear(terms) => Weight::Linear(terms.iter().map(|(k, &v)| (k.clone(), v)).collect()),
        }
    }

    fn describe(&self) -> String {
        match self {
            Self::Name(n) => n.clone(),
            Self::Linear(terms) => terms.iter().map(|(k, v)| format!("{v}×{k}")).collect::<Vec<_>>().join(" + "),
        }
    }
}

/// How to split a source's unit-level data down to blocks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SplitSpec {
    pub level: SplitLevel,
    /// Required for `level = "precinct"`; not allowed for map layers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crosswalk: Option<CrosswalkSpec>,
    #[serde(default)]
    pub weight: WeightSpec,
    /// Data unit id → crosswalk unit id (renamed precincts).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub remap: BTreeMap<String, String>,
    #[serde(default)]
    pub unmatched: Unmatched,
    #[serde(default)]
    pub rounding: Rounding,
}

impl SplitSpec {
    /// Resolve the crosswalk path against `base`.
    pub fn resolve_paths(mut self, base: &Path) -> Self {
        if let Some(cw) = &mut self.crosswalk { cw.path = cache::resolve_path(&cw.path, Some(base)) }
        self
    }

    /// The core options (reads the crosswalk file, if any).
    pub fn to_disaggregation(&self) -> Result<Disaggregation> {
        let crosswalk = match (self.level, &self.crosswalk) {
            (SplitLevel::Precinct, Some(cw)) => {
                let path = cache::resolve_path(&cw.path, None);
                cache::with_csv_reader(&path, cw.member.as_deref(), None, |r| {
                    Crosswalk::read_csv_from(r, &cw.block_col, &cw.unit_col)
                }).with_context(|| format!("read crosswalk {}", path.display()))?
            }
            (SplitLevel::Precinct, None) => bail!("split level \"precinct\" needs a `crosswalk`"),
            (_, Some(_)) => bail!("a `crosswalk` is only used with split level \"precinct\""),
            (SplitLevel::County, None) => Crosswalk::Layer(GeoType::County),
            (SplitLevel::Tract, None) => Crosswalk::Layer(GeoType::Tract),
            (SplitLevel::Group, None) => Crosswalk::Layer(GeoType::Group),
            (SplitLevel::Vtd, None) => Crosswalk::Layer(GeoType::VTD),
        };
        Ok(Disaggregation {
            crosswalk,
            weight: self.weight.to_weight(),
            remap: self.remap.clone().into_iter().collect(),
            unmatched: self.unmatched,
            rounding: self.rounding,
        })
    }

    /// Split `data` onto `map`'s blocks.
    pub fn apply(&self, map: &Map, data: &UnitData) -> Result<(BlockData, DisaggregateReport)> {
        map.disaggregate(data, &self.to_disaggregation()?)
    }

    /// One line for the provenance note.
    pub fn describe(&self, report: &DisaggregateReport) -> String {
        let level = serde_json::to_value(self.level).ok()
            .and_then(|v| v.as_str().map(str::to_string)).unwrap_or_default();
        let via = match &self.crosswalk {
            Some(cw) => format!(" (crosswalk {} column {})",
                cw.path.file_name().unwrap_or_default().to_string_lossy(), cw.unit_col),
            None => String::new(),
        };
        let mut s = format!("split from {level} level{via} by {}", self.weight.describe());
        if !report.dropped_units.is_empty() {
            s += &format!("; dropped {} unmatched unit(s): {}", report.dropped_units.len(), report.dropped_units.join(", "));
        }
        s
    }
}
