//! Built-in block-data sources.
//!
//! A [`BlockSource`] knows how to fetch or read one block-level table (Dave's
//! Redistricting, Redistricting Data Hub, or any CSV) and turn it into openmander series.
//! [`Map::add_source`] loads it and hands it to [`Map::add_block_data`], so same-named
//! series are replaced and the source is recorded in the pack manifest.
//!
//! Sources can also be listed in TOML spec files ([`BlockSource::load_spec`]):
//!
//! ```toml
//! extends = "default"          # apply default.toml (same dir, or its parent) first
//!
//! [[source]]
//! adapter = "rdh_block"
//! path = "~/Downloads/tx_2024_gen_2020_blocks.zip"
//! year = 24
//! ```

mod cache;
mod rdh;

use std::{collections::BTreeMap, path::{Path, PathBuf}};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::map::{AddBlockDataReport, BlockData, DataSource, Map};

pub use rdh::OFFICES as RDH_OFFICES;

/// Default Dave's Redistricting block-data release.
pub const DRA_DEFAULT_VERSION: &str = "v06";
const DRA_BASE_URL: &str = "https://data.dra2020.net/file/dra-block-data";

/// The two Dave's Redistricting block datasets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DraDataset { Demographic, Election }

impl DraDataset {
    /// Both datasets, demographics first.
    pub const ALL: [DraDataset; 2] = [DraDataset::Demographic, DraDataset::Election];

    #[inline] fn stem(self) -> &'static str {
        match self { Self::Demographic => "Demographic_Data_Block", Self::Election => "Election_Data_Block" }
    }
    #[inline] fn label(self) -> &'static str {
        match self { Self::Demographic => "demographic", Self::Election => "election" }
    }
}

impl std::str::FromStr for DraDataset {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        match s.to_ascii_lowercase().as_str() {
            "demographic" | "demographics" => Ok(Self::Demographic),
            "election" | "elections" => Ok(Self::Election),
            _ => bail!("unknown Dave's Redistricting dataset {s:?} (expected 'demographic' or 'election')"),
        }
    }
}

fn default_dra_version() -> String { DRA_DEFAULT_VERSION.to_string() }
fn default_rdh_id_col() -> String { "GEOID20".to_string() }
fn default_csv_id_col() -> String { "GEOID".to_string() }

/// One block-level data source. The serialized form (tagged by `adapter`) is what the
/// TOML spec files and the Python `apply_sources` dicts use.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "adapter", rename_all = "snake_case", deny_unknown_fields)]
pub enum BlockSource {
    /// Dave's Redistricting block CSVs, downloaded (and cached) for the map's state.
    Dra {
        dataset: DraDataset,
        #[serde(default = "default_dra_version")]
        version: String,
    },
    /// Redistricting Data Hub election results disaggregated to 2020 blocks. Give either
    /// `path` (a CSV/zip you downloaded) or `rdh_file` (the file name on RDH, e.g.
    /// `"de_2024_gen_2020_blocks_csv.zip"`), which is fetched through the RDH API with
    /// `RDH_USERNAME` / `RDH_PASSWORD` from the environment (needs RDH API access).
    RdhBlock {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        path: Option<PathBuf>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rdh_file: Option<String>,
        /// CSV inside a zip, if it has several.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        member: Option<String>,
        #[serde(default = "default_rdh_id_col")]
        id_col: String,
        /// Election year (2 or 4 digits); needed only if the file's columns don't settle it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        year: Option<u16>,
        /// Extra/overriding RDH office code → openmander office name.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        offices: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        version: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    },
    /// Any block CSV whose columns are (after `rename`) already in openmander naming.
    /// Give exactly one of `path` (local CSV or zip) or `url` (downloaded and cached).
    Csv {
        /// Source name recorded in the manifest.
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        path: Option<PathBuf>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        url: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        member: Option<String>,
        #[serde(default = "default_csv_id_col")]
        id_col: String,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        rename: BTreeMap<String, String>,
        /// Keep only these columns (names after renaming).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        include: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        version: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    },
}

/// Options for loading sources.
#[derive(Debug, Clone, Default)]
pub struct SourceOptions {
    /// Download cache root (default: `$OPENMANDER_CACHE`, else `~/.cache/openmander/sources`).
    pub cache_dir: Option<PathBuf>,
    /// Re-download a cached file when the server's copy has changed.
    pub refresh: bool,
    pub verbose: u8,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SpecFile {
    extends: Option<String>,
    #[serde(default)]
    source: Vec<toml::Value>,
}

impl BlockSource {
    /// A Dave's Redistricting dataset at the default version.
    pub fn dra(dataset: DraDataset) -> Self {
        Self::Dra { dataset, version: DRA_DEFAULT_VERSION.to_string() }
    }

    /// A local Redistricting Data Hub block file with default options.
    pub fn rdh_block(path: impl Into<PathBuf>) -> Self {
        Self::RdhBlock {
            path: Some(path.into()), rdh_file: None, member: None, id_col: default_rdh_id_col(),
            year: None, offices: BTreeMap::new(), version: None, note: None,
        }
    }

    /// A Redistricting Data Hub block file fetched by name through the RDH API.
    pub fn rdh_file(file: impl Into<String>) -> Self {
        Self::RdhBlock {
            path: None, rdh_file: Some(file.into()), member: None, id_col: default_rdh_id_col(),
            year: None, offices: BTreeMap::new(), version: None, note: None,
        }
    }

    /// The default data for a pack: Dave's Redistricting demographics and elections.
    pub fn defaults() -> Vec<Self> {
        DraDataset::ALL.into_iter().map(Self::dra).collect()
    }

    /// Read a TOML spec file: an optional `extends = "<name>"` (resolved to `<name>.toml` in
    /// the spec's directory, then its parent) whose sources come first, then `[[source]]`
    /// tables. Relative paths in sources resolve against the spec file's directory.
    pub fn load_spec(path: &Path) -> Result<Vec<Self>> {
        Self::load_spec_inner(path, &mut Vec::new())
    }

    fn load_spec_inner(path: &Path, seen: &mut Vec<PathBuf>) -> Result<Vec<Self>> {
        let canonical = path.canonicalize()
            .with_context(|| format!("source spec not found: {}", path.display()))?;
        ensure!(!seen.contains(&canonical), "source spec {} extends itself", path.display());
        seen.push(canonical);

        let text = std::fs::read_to_string(path)
            .with_context(|| format!("read {}", path.display()))?;
        let spec: SpecFile = toml::from_str(&text)
            .with_context(|| format!("parse source spec {}", path.display()))?;
        let dir = path.parent().unwrap_or(Path::new("."));

        let mut sources = match &spec.extends {
            Some(name) => {
                let file = format!("{name}.toml");
                let base = [dir.join(&file), dir.parent().unwrap_or(dir).join(&file)]
                    .into_iter().find(|p| p.exists())
                    .ok_or_else(|| anyhow!("{}: extends {name:?}, but no {file} next to it or in its parent", path.display()))?;
                Self::load_spec_inner(&base, seen)?
            }
            None => Vec::new(),
        };
        for (i, value) in spec.source.into_iter().enumerate() {
            let source: Self = value.try_into()
                .with_context(|| format!("{}: source #{}", path.display(), i + 1))?;
            sources.push(source.resolve_paths(dir));
        }
        Ok(sources)
    }

    /// Expand `~` and resolve relative local paths against `base`.
    pub fn resolve_paths(self, base: &Path) -> Self {
        match self {
            Self::RdhBlock { path, rdh_file, member, id_col, year, offices, version, note } => Self::RdhBlock {
                path: path.map(|p| cache::resolve_path(&p, Some(base))),
                rdh_file, member, id_col, year, offices, version, note,
            },
            Self::Csv { name, path, url, member, id_col, rename, include, version, note } => Self::Csv {
                name, path: path.map(|p| cache::resolve_path(&p, Some(base))), url, member, id_col,
                rename, include, version, note,
            },
            other => other,
        }
    }

    /// Fetch/read the table and its provenance. `state` is the two-letter code (needed by
    /// sources that download per-state files).
    pub fn load(&self, state: Option<&str>, opts: &SourceOptions) -> Result<(BlockData, DataSource)> {
        match self {
            Self::Dra { dataset, version } => {
                let state = state.ok_or_else(|| anyhow!(
                    "Dave's Redistricting data needs the map's state, but this map has none \
                     (read it from a pack with name/FIPS in its manifest, or build it with build_pack)"
                ))?.to_ascii_uppercase();
                let stem = dataset.stem();
                let url = format!("{DRA_BASE_URL}/{stem}_{state}.{version}.zip");
                let zip = cache::fetch(&url, &format!("dra/{version}"), opts)?;
                let preferred = format!("{}_{state}.{version}.csv", stem.to_ascii_lowercase());
                let data = cache::with_csv_reader(&zip, None, Some(&preferred), |r| {
                    BlockData::read_csv_from(r, "GEOID")
                }).with_context(|| format!("read {}", zip.display()))?;
                Ok((data, DataSource {
                    name: format!("dra/{}", dataset.label()),
                    version: Some(version.clone()),
                    url: Some(url),
                    sha256: Some(cache::sha256_file(&zip)?),
                    ..Default::default()
                }))
            }
            Self::RdhBlock { path, rdh_file, member, id_col, year, offices, version, note } => {
                let path = match (path, rdh_file) {
                    (Some(p), None) => cache::resolve_path(p, None),
                    (None, Some(f)) => cache::fetch_rdh(f, opts)?,
                    _ => bail!("rdh_block source: give exactly one of `path` or `rdh_file`"),
                };
                let data = cache::with_csv_reader(&path, member.as_deref(), None, |r| {
                    rdh::read_rdh_block_csv(r, id_col, *year, offices)
                }).with_context(|| format!("read RDH file {}", path.display()))?;
                if opts.verbose > 0 {
                    eprintln!("[sources] {}: {:?}", path.display(), data.series_names());
                }
                let file_name = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
                Ok((data, DataSource {
                    name: "rdh/block-election".to_string(),
                    version: version.clone(),
                    url: None,
                    sha256: Some(cache::sha256_file(&path)?),
                    note: Some(note.clone().unwrap_or_else(|| format!("Redistricting Data Hub file {file_name}"))),
                    series: Vec::new(),
                }))
            }
            Self::Csv { name, path, url, member, id_col, rename, include, version, note } => {
                let file = match (path, url) {
                    (Some(p), None) => cache::resolve_path(p, None),
                    (None, Some(u)) => cache::fetch(u, &format!("csv/{}", state.unwrap_or("any")), opts)?,
                    _ => bail!("csv source {name:?}: give exactly one of `path` or `url`"),
                };
                let mut data = cache::with_csv_reader(&file, member.as_deref(), None, |r| {
                    BlockData::read_csv_from(r, id_col)
                }).with_context(|| format!("read {}", file.display()))?;
                if !rename.is_empty() {
                    data.rename(&rename.clone().into_iter().collect())?;
                }
                if let Some(keep) = include {
                    let present = data.series_names();
                    let missing: Vec<&String> = keep.iter().filter(|k| !present.contains(k)).collect();
                    ensure!(missing.is_empty(), "csv source {name:?}: include lists columns not in the file: {missing:?}");
                    data.select(&keep.iter().cloned().collect());
                }
                Ok((data, DataSource {
                    name: name.clone(),
                    version: version.clone(),
                    url: url.clone(),
                    sha256: Some(cache::sha256_file(&file)?),
                    note: note.clone(),
                    series: Vec::new(),
                }))
            }
        }
    }
}

impl Map {
    /// Load `source` and add it with [`Map::add_block_data`] (replacing same-named series
    /// and recording the source in the manifest).
    pub fn add_source(&mut self, source: &BlockSource, opts: &SourceOptions) -> Result<AddBlockDataReport> {
        let (data, provenance) = source.load(self.state_abbr.as_deref(), opts)?;
        self.add_block_data(&data, Some(provenance))
    }

    /// Add `sources` in order. With `reset`, every non-geometry series (and the recorded
    /// sources) is dropped first, so the result depends only on `sources`.
    pub fn apply_sources(
        &mut self,
        sources: &[BlockSource],
        reset: bool,
        opts: &SourceOptions,
    ) -> Result<Vec<AddBlockDataReport>> {
        if reset {
            let dropped = self.drop_series(|_| true);
            if opts.verbose > 0 { eprintln!("[sources] dropped {} existing series", dropped.len()) }
        }
        sources.iter().enumerate().map(|(i, source)| {
            let report = self.add_source(source, opts)
                .with_context(|| format!("source #{} ({})", i + 1, source.describe()))?;
            if opts.verbose > 0 {
                eprintln!(
                    "[sources] {}: +{} new, {} replaced; {} rows matched, {} unmatched",
                    source.describe(), report.added.len(), report.replaced.len(),
                    report.matched_rows, report.unmatched_rows,
                );
            }
            Ok(report)
        }).collect()
    }
}

impl BlockSource {
    /// Short human-readable label.
    pub fn describe(&self) -> String {
        match self {
            Self::Dra { dataset, version } => format!("dra {} {version}", dataset.label()),
            Self::RdhBlock { path: Some(p), .. } => format!("rdh_block {}", p.display()),
            Self::RdhBlock { rdh_file, .. } => format!("rdh_block {}", rdh_file.as_deref().unwrap_or("?")),
            Self::Csv { name, .. } => format!("csv {name}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spec_extends_and_resolves_paths() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("states")).unwrap();
        std::fs::write(dir.path().join("default.toml"), r#"
            [[source]]
            adapter = "dra"
            dataset = "demographic"

            [[source]]
            adapter = "dra"
            dataset = "election"
            version = "v07"
        "#).unwrap();
        std::fs::write(dir.path().join("states/TX.toml"), r#"
            extends = "default"

            [[source]]
            adapter = "rdh_block"
            path = "tx.zip"
            year = 2024

            [[source]]
            adapter = "csv"
            name = "mine"
            path = "/abs/mine.csv"
            rename = { A = "E_24_PRES_Dem" }
        "#).unwrap();

        let sources = BlockSource::load_spec(&dir.path().join("states/TX.toml")).unwrap();
        assert_eq!(sources[0], BlockSource::dra(DraDataset::Demographic));
        assert_eq!(sources[1], BlockSource::Dra { dataset: DraDataset::Election, version: "v07".into() });
        match &sources[2] {
            BlockSource::RdhBlock { path, year, id_col, .. } => {
                assert_eq!(path.as_deref(), Some(dir.path().join("states/tx.zip").as_path()));
                assert_eq!(*year, Some(2024));
                assert_eq!(id_col, "GEOID20");
            }
            other => panic!("unexpected {other:?}"),
        }
        match &sources[3] {
            BlockSource::Csv { path, rename, id_col, .. } => {
                assert_eq!(path.as_deref(), Some(Path::new("/abs/mine.csv")));
                assert_eq!(rename.get("A").map(String::as_str), Some("E_24_PRES_Dem"));
                assert_eq!(id_col, "GEOID");
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn spec_rejects_unknown_keys_and_adapters() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("x.toml");
        std::fs::write(&p, "[[source]]\nadapter = \"dra\"\ndataset = \"election\"\nverison = \"v06\"\n").unwrap();
        assert!(BlockSource::load_spec(&p).is_err());
        std::fs::write(&p, "[[source]]\nadapter = \"nope\"\n").unwrap();
        assert!(BlockSource::load_spec(&p).is_err());
        std::fs::write(&p, "extend = \"default\"\n").unwrap();
        assert!(BlockSource::load_spec(&p).is_err());
    }

    #[test]
    fn json_round_trip() {
        let src = BlockSource::rdh_block("/tmp/x.zip");
        let json = serde_json::to_string(&src).unwrap();
        assert_eq!(json, r#"{"adapter":"rdh_block","path":"/tmp/x.zip","id_col":"GEOID20"}"#);
        assert_eq!(serde_json::from_str::<BlockSource>(&json).unwrap(), src);
    }

    #[test]
    fn csv_source_reads_zip_with_rename_and_include() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let zip_path = dir.path().join("d.zip");
        {
            let mut zw = zip::ZipWriter::new(std::fs::File::create(&zip_path).unwrap());
            zw.start_file("inner/data.csv", zip::write::SimpleFileOptions::default()).unwrap();
            zw.write_all(b"GEOID,A,B,C\n010010201001000,1,2,3\n").unwrap();
            zw.finish().unwrap();
        }
        let src = BlockSource::Csv {
            name: "mine".into(), path: Some(zip_path), url: None, member: None, id_col: "GEOID".into(),
            rename: BTreeMap::from([("A".into(), "X".into())]), include: Some(vec!["X".into(), "C".into()]),
            version: None, note: None,
        };
        let (data, prov) = src.load(None, &SourceOptions::default()).unwrap();
        assert_eq!(data.series_names(), vec!["X", "C"]);
        assert_eq!(data.int_column("X"), Some(&[1][..]));
        assert_eq!(prov.name, "mine");
        assert!(prov.sha256.is_some());
    }

    #[test]
    fn rdh_file_without_credentials_says_what_to_do() {
        let dir = tempfile::tempdir().unwrap();
        let opts = SourceOptions { cache_dir: Some(dir.path().to_path_buf()), ..Default::default() };
        // Only meaningful when the test environment has no RDH login configured.
        if std::env::var_os("RDH_USERNAME").is_some() { return }
        let err = BlockSource::rdh_file("de_2024_gen_2020_blocks_csv.zip")
            .load(None, &opts).unwrap_err().to_string();
        assert!(err.contains("RDH_USERNAME"), "{err}");
        assert!(err.contains(&dir.path().join("rdh").display().to_string()), "{err}");
    }

    #[test]
    fn rdh_file_uses_cached_copy() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("rdh")).unwrap();
        std::fs::write(dir.path().join("rdh/x.csv"), "GEOID20,G24PREDHAR\n010010201001000,4\n").unwrap();
        let opts = SourceOptions { cache_dir: Some(dir.path().to_path_buf()), ..Default::default() };
        let (data, prov) = BlockSource::rdh_file("x.csv").load(None, &opts).unwrap();
        assert_eq!(data.int_column("E_24_PRES_Dem"), Some(&[4][..]));
        assert_eq!(prov.url, None);
    }

    #[test]
    fn dra_needs_state() {
        let err = BlockSource::dra(DraDataset::Election).load(None, &SourceOptions::default()).unwrap_err();
        assert!(err.to_string().contains("state"));
    }
}
