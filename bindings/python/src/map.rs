#![allow(unsafe_op_in_unsafe_fn)]
use std::{str::FromStr, sync::Arc};

use pyo3::{pyclass, pymethods, Bound, PyAny, PyResult, Python};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::types::{PyAnyMethods, PyDict, PyDictMethods};

/// Python-facing Map wrapper.
#[pyclass]
pub struct Map {
    inner: Arc<openmander_core::Map>,
}

impl Map {
    #[inline] pub(crate) fn inner_arc(&self) -> Arc<openmander_core::Map> { self.inner.clone() }

    fn run_sources<'py>(
        &mut self,
        py: Python<'py>,
        sources: &[openmander_core::BlockSource],
        reset: bool,
        cache_dir: Option<&str>,
        refresh: bool,
        verbose: u8,
    ) -> PyResult<Bound<'py, pyo3::types::PyList>> {
        let opts = crate::sources::options(cache_dir, refresh, verbose);
        let map = self.inner_mut()?;
        let reports = py.allow_threads(|| map.apply_sources(sources, reset, &opts))
            .map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
        let out = pyo3::types::PyList::empty_bound(py);
        for r in &reports {
            use pyo3::types::PyListMethods;
            out.append(report_to_dict(py, r)?)?;
        }
        Ok(out)
    }

    /// Mutable access to the map; fails while a Plan still holds it.
    fn inner_mut(&mut self) -> PyResult<&mut openmander_core::Map> {
        Arc::get_mut(&mut self.inner).ok_or_else(|| PyRuntimeError::new_err(
            "this Map is in use by a Plan; edit its data before creating plans (or reload it)"
        ))
    }
}

/// Build a DataSource from a Python dict with keys name, version, url, sha256, note.
fn source_from_dict(source: Option<&Bound<'_, PyDict>>) -> PyResult<Option<openmander_core::DataSource>> {
    let Some(d) = source else { return Ok(None) };
    let get = |key: &str| -> PyResult<Option<String>> {
        match d.get_item(key)? {
            Some(v) if !v.is_none() => Ok(Some(v.str()?.to_string())),
            _ => Ok(None),
        }
    };
    let name = get("name")?.ok_or_else(|| PyValueError::new_err("source dict needs a 'name'"))?;
    for key in d.keys() {
        let key: String = key.extract()?;
        if !["name", "version", "url", "sha256", "note"].contains(&key.as_str()) {
            return Err(PyValueError::new_err(format!(
                "unknown source key '{key}' (expected name, version, url, sha256, note)"
            )));
        }
    }
    Ok(Some(openmander_core::DataSource {
        name,
        version: get("version")?,
        url: get("url")?,
        sha256: get("sha256")?,
        note: get("note")?,
        series: Vec::new(),
    }))
}

pub(crate) fn report_to_dict<'py>(py: Python<'py>, r: &openmander_core::AddBlockDataReport) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new_bound(py);
    d.set_item("matched_rows", r.matched_rows)?;
    d.set_item("unmatched_rows", r.unmatched_rows)?;
    d.set_item("blocks_without_data", r.blocks_without_data)?;
    d.set_item("added", r.added.clone())?;
    d.set_item("replaced", r.replaced.clone())?;
    if let Some(split) = &r.split { d.set_item("split", split_report_to_dict(py, split)?)?; }
    Ok(d)
}

fn split_report_to_dict<'py>(py: Python<'py>, r: &openmander_core::DisaggregateReport) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new_bound(py);
    d.set_item("data_units", r.data_units)?;
    d.set_item("matched_units", r.matched_units)?;
    d.set_item("remapped_units", r.remapped_units)?;
    d.set_item("dropped_units", r.dropped_units.clone())?;
    d.set_item("dropped_totals", r.dropped_totals.iter().cloned().collect::<std::collections::HashMap<_, _>>())?;
    d.set_item("uniform_units", r.uniform_units.clone())?;
    d.set_item("units_without_data", r.units_without_data)?;
    d.set_item("blocks_without_unit", r.blocks_without_unit)?;
    Ok(d)
}

/// Build a table from ids and a dict of columns (ints → count columns, else floats).
fn columns_to_data<'py>(ids: Vec<String>, columns: &Bound<'py, PyDict>) -> PyResult<openmander_core::BlockData> {
    let mut data = openmander_core::BlockData::new(ids);
    for (name, values) in columns.iter() {
        let name: String = name.extract()?;
        let values: &Bound<'py, PyAny> = &values;
        // Prefer integers; fall back to floats (e.g. a float NumPy array).
        let added = match values.extract::<Vec<i64>>() {
            Ok(ints) => {
                let ints = ints.into_iter()
                    .map(|v| i32::try_from(v).map_err(|_| PyValueError::new_err(format!(
                        "column {name}: value {v} does not fit in a 32-bit integer"))))
                    .collect::<PyResult<Vec<i32>>>()?;
                data.add_int(name, ints)
            }
            Err(_) => data.add_f64(name.clone(), values.extract::<Vec<f64>>().map_err(|_| PyValueError::new_err(
                format!("column {name} must be a sequence of numbers")))?),
        };
        added.map_err(|e| PyValueError::new_err(e.to_string()))?;
    }
    Ok(data)
}

#[pymethods]
impl Map {
    #[new]
    pub fn new(pack_dir: &str) -> PyResult<Self> {
        let map = openmander_core::Map::read_from_pack(&std::path::PathBuf::from(pack_dir))
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(Self { inner: Arc::new(map) })
    }

    /// Read a map from a pack directory, optionally specifying format.
    ///
    /// Parameters
    /// ----------
    /// pack_dir : str
    ///     Path to the pack directory.
    /// format : str, optional
    ///     Pack format: "parquet" or "json". If None, auto-detects from files.
    #[pyo3(signature = (pack_dir, format=None))]
    #[classmethod]
    pub fn from_pack(_cls: &Bound<'_, pyo3::types::PyType>, pack_dir: &str, format: Option<&str>) -> PyResult<Self> {
        use std::str::FromStr;
        let path = std::path::PathBuf::from(pack_dir);
        let map = if let Some(fmt_str) = format {
            let fmt = openmander_core::PackFormat::from_str(fmt_str)
                .map_err(|e| PyValueError::new_err(format!("Invalid format: {}. Expected 'parquet' or 'pmtiles'", e)))?;
            let src = openmander_core::DiskPack::new(&path);
            openmander_core::Map::read_from_pack_source(&src, fmt)
                .map_err(|e| PyValueError::new_err(e.to_string()))?
        } else {
            openmander_core::Map::read_from_pack(&path)
                .map_err(|e| PyValueError::new_err(e.to_string()))?
        };
        Ok(Self { inner: Arc::new(map) })
    }

    /// Write the map to a pack directory.
    ///
    /// Parameters
    /// ----------
    /// pack_dir : str
    ///     Path to the output pack directory.
    /// format : str, optional
    ///     Pack format: "parquet" or "json". Defaults to parquet if available, otherwise json.
    #[pyo3(signature = (pack_dir, format=None))]
    pub fn to_pack(&self, pack_dir: &str, format: Option<&str>) -> PyResult<()> {
        use std::str::FromStr;
        let path = std::path::PathBuf::from(pack_dir);
        if let Some(fmt_str) = format {
            let fmt = openmander_core::PackFormat::from_str(fmt_str)
                .map_err(|e| PyValueError::new_err(format!("Invalid format: {}. Expected 'parquet' or 'pmtiles'", e)))?;
            self.inner.write_to_pack_with_format(&path, fmt)
                .map_err(|e| PyValueError::new_err(e.to_string()))?;
        } else {
            self.inner.write_to_pack(&path)
                .map_err(|e| PyValueError::new_err(e.to_string()))?;
        }
        Ok(())
    }

    /// Return per-unit geometry statistics for a given layer.
    ///
    /// Returns a list of dicts with keys:
    ///   - ``geo_id``: unit identifier string
    ///   - ``idx``: 0-based unit index within the layer
    ///   - ``num_polygons``: number of polygons in the MultiPolygon
    ///   - ``holes_per_polygon``: list[int] — interior-ring count for each polygon
    ///   - ``is_exterior``: bool — touches the region boundary
    ///
    /// Parameters
    /// ----------
    /// layer : str, default="block"
    ///     One of: "state", "county", "tract", "group", "vtd", "block".
    #[pyo3(text_signature = "(self, layer='block')")]
    pub fn geometry_stats<'py>(&self, py: Python<'py>, layer: Option<&str>) -> PyResult<Bound<'py, pyo3::types::PyList>> {
        use pyo3::types::{PyDict, PyList};

        let layer_name = layer.unwrap_or("block");
        let ty = openmander_core::GeoType::from_str(layer_name)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;

        let stats = self.inner.geometry_stats(ty)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;

        use pyo3::types::{PyDictMethods, PyListMethods};
        let out = PyList::empty_bound(py);
        for s in stats {
            let num_polygons = s.holes.len();
            let d = PyDict::new_bound(py);
            d.set_item("geo_id", &s.geo_id)?;
            d.set_item("idx", s.unit_idx)?;
            d.set_item("num_polygons", num_polygons)?;
            d.set_item("holes_per_polygon", s.holes)?;
            d.set_item("is_exterior", s.is_exterior)?;
            out.append(d)?;
        }
        Ok(out)
    }

    /// Write an SVG for a given layer.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     Output SVG path.
    /// layer : str, default="block"
    ///     One of: "state", "county", "tract", "group", "vtd", "block".
    /// series : Optional[str]
    ///     Optional column name in the layer's dataframe to use for coloring.
    #[pyo3(text_signature = "(self, path, layer='block', series=None)")]
    pub fn to_svg(&self, path: &str, layer: Option<&str>, series: Option<&str>) -> PyResult<()> {
        // Determine which layer to use (default = "block")
        let layer = layer.unwrap_or("block");
        let ty = openmander_core::GeoType::from_str(layer)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;

        self.inner.as_ref().layer(ty)
            .ok_or_else(|| PyValueError::new_err(format!("Layer {:?} is not present in this map/pack.", layer)))?
            .to_svg(&std::path::PathBuf::from(path), series)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// Names of the numeric data series on a layer (sorted).
    #[pyo3(signature = (layer="block"))]
    pub fn series(&self, layer: &str) -> PyResult<Vec<String>> {
        let ty = openmander_core::GeoType::from_str(layer)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        Ok(self.inner.layer(ty)
            .ok_or_else(|| PyValueError::new_err(format!("Layer {layer:?} is not present in this map.")))?
            .series_names())
    }

    /// Data sources recorded for this map, as a list of dicts
    /// (name, version, url, sha256, note, series).
    pub fn data_sources<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyDict>>> {
        self.inner.data_sources().iter().map(|s| {
            let d = PyDict::new_bound(py);
            d.set_item("name", &s.name)?;
            d.set_item("version", s.version.clone())?;
            d.set_item("url", s.url.clone())?;
            d.set_item("sha256", s.sha256.clone())?;
            d.set_item("note", s.note.clone())?;
            d.set_item("series", s.series.clone())?;
            Ok(d)
        }).collect()
    }

    /// Add block-level columns from a CSV keyed by 2020 block GEOID, summing them into
    /// every higher layer. Existing columns with the same name are replaced.
    ///
    /// Parameters
    /// ----------
    /// path : str
    ///     CSV with a header row.
    /// id_col : str, default "GEOID"
    ///     Column holding the 15-digit block GEOID.
    /// rename : dict[str, str], optional
    ///     Rename columns before adding (old → new).
    /// include : list[str], optional
    ///     Keep only these columns (names after renaming).
    /// source : dict, optional
    ///     Provenance to record in the manifest: name (required), version, url, sha256, note.
    /// split : dict, optional
    ///     The CSV is reported for larger units (``id_col`` holds unit ids): split it down
    ///     to blocks first. Same keys as :meth:`disaggregate`'s ``split``.
    ///
    /// Returns a dict: matched_rows, unmatched_rows, blocks_without_data, added, replaced
    /// (and ``split``, the split report, with ``split``).
    #[pyo3(signature = (path, id_col="GEOID", rename=None, include=None, source=None, split=None))]
    #[allow(clippy::too_many_arguments)]
    pub fn add_block_csv<'py>(
        &mut self,
        py: Python<'py>,
        path: &str,
        id_col: &str,
        rename: Option<std::collections::HashMap<String, String>>,
        include: Option<Vec<String>>,
        source: Option<&Bound<'py, PyDict>>,
        split: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let mut source = source_from_dict(source)?;
        let split = split.map(crate::sources::split_from_py).transpose()?;
        let path = std::path::PathBuf::from(path);
        let file = std::fs::File::open(&path)
            .map_err(|e| PyValueError::new_err(format!("open {}: {e}", path.display())))?;
        let mut data = py.allow_threads(|| if split.is_some() {
            openmander_core::BlockData::read_unit_csv_from(file, id_col)
        } else {
            openmander_core::BlockData::read_csv_from(file, id_col)
        }).map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
        if let Some(renames) = rename {
            data.rename(&renames).map_err(|e| PyValueError::new_err(e.to_string()))?;
        }
        if let Some(keep) = include {
            let keep: std::collections::HashSet<String> = keep.into_iter().collect();
            let missing: Vec<&String> = keep.iter().filter(|k| !data.series_names().contains(k)).collect();
            if !missing.is_empty() {
                return Err(PyValueError::new_err(format!("include lists columns not in the CSV: {missing:?}")));
            }
            data.select(&keep);
        }
        let map = self.inner_mut()?;
        let mut split_report = None;
        if let Some(split) = &split {
            let (blocks, report) = py.allow_threads(|| split.apply(map, &data))
                .map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
            if let Some(src) = &mut source {
                let line = split.describe(&report);
                src.note = Some(match src.note.take() { Some(n) => format!("{n}; {line}"), None => line });
            }
            data = blocks;
            split_report = Some(report);
        }
        let mut report = map.add_block_data(&data, source)
            .map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
        report.split = split_report;
        report_to_dict(py, &report)
    }

    /// Split unit-level data (precincts, VTDs, counties, ...) down to this map's blocks
    /// without adding it. Each block gets ``value * w_block / w_unit`` of its unit's value;
    /// integer columns are rounded so every unit total is kept exactly.
    ///
    /// Parameters
    /// ----------
    /// unit_ids : list[str]
    ///     One unit id per row (VTD GEOIDs, county FIPS, or crosswalk unit ids).
    /// columns : dict[str, sequence]
    ///     Column name → values, one per row.
    /// split : dict
    ///     ``level``: "county", "tract", "group", "vtd" (the map's own layers) or
    ///     "precinct" (units from ``crosswalk``); ``crosswalk``: {"path", "unit_col",
    ///     "block_col" (default "GEOID20"), "member"} for "precinct"; ``weight``: a block
    ///     series (default "V_20_VAP_Total"), "uniform", "area", or {series: coefficient};
    ///     ``remap``: {data unit id: crosswalk unit id}; ``unmatched``: "error" (default) or
    ///     "drop"; ``rounding``: "hamilton" (default) or "none".
    ///
    /// Returns a dict: ``geo_ids`` (block GEOIDs), ``columns`` (name → list), ``report``.
    pub fn disaggregate<'py>(
        &self,
        py: Python<'py>,
        unit_ids: Vec<String>,
        columns: &Bound<'py, PyDict>,
        split: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let data = columns_to_data(unit_ids, columns)?;
        let split = crate::sources::split_from_py(split)?;
        let map = &self.inner;
        let (blocks, report) = py.allow_threads(|| split.apply(map, &data))
            .map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
        let cols = PyDict::new_bound(py);
        for name in blocks.series_names() {
            match blocks.int_column(&name) {
                Some(v) => cols.set_item(&name, v.to_vec())?,
                None => cols.set_item(&name, blocks.f64_column(&name).expect("column").to_vec())?,
            }
        }
        let out = PyDict::new_bound(py);
        out.set_item("geo_ids", blocks.geo_ids().to_vec())?;
        out.set_item("columns", cols)?;
        out.set_item("report", split_report_to_dict(py, &report)?)?;
        Ok(out)
    }

    /// Add block-level columns given in memory, summing them into every higher layer.
    /// Existing columns with the same name are replaced.
    ///
    /// Parameters
    /// ----------
    /// geo_ids : list[str]
    ///     15-digit 2020 block GEOIDs, one per row.
    /// columns : dict[str, sequence]
    ///     Column name → values (one per row). Sequences of ints become count columns;
    ///     anything containing floats becomes a float column. NumPy arrays work.
    /// source : dict, optional
    ///     Provenance to record: name (required), version, url, sha256, note.
    ///
    /// Returns a dict: matched_rows, unmatched_rows, blocks_without_data, added, replaced.
    #[pyo3(signature = (geo_ids, columns, source=None))]
    pub fn add_block_data<'py>(
        &mut self,
        py: Python<'py>,
        geo_ids: Vec<String>,
        columns: &Bound<'py, PyDict>,
        source: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let source = source_from_dict(source)?;
        let data = columns_to_data(geo_ids, columns)?;
        let map = self.inner_mut()?;
        let report = map.add_block_data(&data, source)
            .map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
        report_to_dict(py, &report)
    }

    /// Add Dave's Redistricting block data for this map's state (downloaded once into
    /// the source cache).
    ///
    /// Parameters
    /// ----------
    /// dataset : str, optional
    ///     "demographic" or "election"; None adds both (demographics first).
    /// version : str, default "v06"
    /// refresh : bool, default False
    ///     Re-download a cached file if the server's copy has changed.
    /// cache_dir : str, optional
    ///     Cache root (default ``$OPENMANDER_CACHE`` or ``~/.cache/openmander/sources``).
    ///
    /// Returns a report dict (one dataset) or a list of them (``dataset=None``).
    #[pyo3(signature = (dataset=None, version="v06", refresh=false, cache_dir=None, verbose=0))]
    pub fn add_dra_data<'py>(
        &mut self,
        py: Python<'py>,
        dataset: Option<&str>,
        version: &str,
        refresh: bool,
        cache_dir: Option<&str>,
        verbose: u8,
    ) -> PyResult<Bound<'py, PyAny>> {
        use openmander_core::{BlockSource, DraDataset};
        let datasets: Vec<DraDataset> = match dataset {
            Some(d) => vec![d.parse::<DraDataset>().map_err(|e| PyValueError::new_err(e.to_string()))?],
            None => DraDataset::ALL.to_vec(),
        };
        let sources: Vec<BlockSource> = datasets.iter()
            .map(|&dataset| BlockSource::Dra { dataset, version: version.to_string() })
            .collect();
        let reports = self.run_sources(py, &sources, false, cache_dir, refresh, verbose)?;
        if dataset.is_some() { Ok(reports.get_item(0)?) } else { Ok(reports.into_any()) }
    }

    /// Add Redistricting Data Hub election results disaggregated to 2020 blocks, from a
    /// downloaded CSV or zip. Candidates become ``E_<YY>_<OFFICE>_{Dem,Rep,Total}``;
    /// all US House districts combine into ``CONG``.
    ///
    /// Parameters
    /// ----------
    /// path : str
    /// year : int, optional
    ///     Election year; needed only if the file's columns don't settle it.
    /// offices : dict[str, str], optional
    ///     Extra RDH office code -> openmander office name (e.g. {"JUS": "SCJ"}).
    /// id_col : str, default "GEOID20"
    /// member : str, optional
    ///     CSV inside the zip, if it has several.
    /// version, note : str, optional
    ///     Provenance recorded in the manifest.
    /// split : dict, optional
    ///     For files reported for precincts or other units (not blocks): how to split them
    ///     down to blocks. Same keys as :meth:`disaggregate`'s ``split``; set ``id_col`` to
    ///     the unit id column (e.g. "UNIQUE_ID").
    #[pyo3(signature = (path, year=None, offices=None, id_col="GEOID20", member=None, version=None, note=None, split=None, verbose=0))]
    #[allow(clippy::too_many_arguments)]
    pub fn add_rdh_data<'py>(
        &mut self,
        py: Python<'py>,
        path: &str,
        year: Option<u16>,
        offices: Option<std::collections::BTreeMap<String, String>>,
        id_col: &str,
        member: Option<String>,
        version: Option<String>,
        note: Option<String>,
        split: Option<&Bound<'py, PyAny>>,
        verbose: u8,
    ) -> PyResult<Bound<'py, PyAny>> {
        let split = split.map(crate::sources::split_from_py).transpose()?;
        let source = openmander_core::BlockSource::RdhBlock {
            path: path.into(), member, id_col: id_col.to_string(), year,
            offices: offices.unwrap_or_default(), version, note, split,
        };
        let reports = self.run_sources(py, &[source], false, None, false, verbose)?;
        reports.get_item(0)
    }

    /// Add sources given as dicts (the keys of the TOML spec files, e.g.
    /// ``{"adapter": "dra", "dataset": "election"}``), in order.
    ///
    /// Parameters
    /// ----------
    /// sources : list[dict] | dict
    /// reset : bool, default False
    ///     Drop every non-geometry series first, so the result depends only on ``sources``.
    /// refresh : bool, default False
    ///     Re-download cached files whose server copy has changed.
    /// cache_dir : str, optional
    ///
    /// Returns a list of report dicts, one per source.
    #[pyo3(signature = (sources, reset=false, refresh=false, cache_dir=None, verbose=0))]
    pub fn apply_sources<'py>(
        &mut self,
        py: Python<'py>,
        sources: &Bound<'py, PyAny>,
        reset: bool,
        refresh: bool,
        cache_dir: Option<&str>,
        verbose: u8,
    ) -> PyResult<Bound<'py, pyo3::types::PyList>> {
        let sources = crate::sources::sources_from_py(sources)?;
        self.run_sources(py, &sources, reset, cache_dir, refresh, verbose)
    }

    /// Remove data series from every layer, by exact name and/or name prefix.
    /// Geometry columns (area, centroids, perimeters) are never removed.
    /// Returns the removed names.
    #[pyo3(signature = (names=None, prefixes=None))]
    pub fn drop_series(&mut self, names: Option<Vec<String>>, prefixes: Option<Vec<String>>) -> PyResult<Vec<String>> {
        let names = names.unwrap_or_default();
        let prefixes = prefixes.unwrap_or_default();
        let map = self.inner_mut()?;
        Ok(map.drop_series(|s| names.iter().any(|n| n == s) || prefixes.iter().any(|p| s.starts_with(p.as_str()))))
    }

    /// Rewrite only the data tables and manifest of an existing pack directory, leaving its
    /// geometry files untouched. The pack must have the same geometry as this map.
    ///
    /// Parameters
    /// ----------
    /// pack_dir : str
    ///     Existing pack directory (with manifest.json).
    /// format : str, optional
    ///     "parquet" or "pmtiles" (CSV data). Defaults to the pack's current format.
    #[pyo3(signature = (pack_dir, format=None))]
    pub fn write_data(&self, py: Python<'_>, pack_dir: &str, format: Option<&str>) -> PyResult<()> {
        let path = std::path::PathBuf::from(pack_dir);
        let fmt = match format {
            Some(f) => openmander_core::PackFormat::from_str(f)
                .map_err(|e| PyValueError::new_err(format!("Invalid format: {e}. Expected 'parquet' or 'pmtiles'")))?,
            None => openmander_core::Map::detect_pack_format(&openmander_core::DiskPack::new(&path))
                .map_err(|e| PyValueError::new_err(e.to_string()))?,
        };
        let map = self.inner.clone();
        py.allow_threads(|| map.write_data_to_pack(&path, fmt))
            .map_err(|e| PyValueError::new_err(format!("{e:#}")))
    }
}
