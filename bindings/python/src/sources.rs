//! Conversions between Python dicts and core `BlockSource`s.
//!
//! Sources cross the boundary as plain dicts with the same keys as the TOML spec files
//! (`{"adapter": "dra", "dataset": "election", "version": "v06"}`), converted through JSON
//! so the Rust serde definitions stay the single source of truth.
#![allow(unsafe_op_in_unsafe_fn)]

use std::path::PathBuf;

use pyo3::exceptions::PyValueError;
use pyo3::types::{PyAnyMethods, PyList, PyModule};
use pyo3::{pyfunction, Bound, PyAny, PyResult, Python};

use openmander_core::{BlockSource, SourceOptions};

/// Convert a dict, or a list of dicts, into sources.
pub(crate) fn sources_from_py(obj: &Bound<'_, PyAny>) -> PyResult<Vec<BlockSource>> {
    let py = obj.py();
    let json = PyModule::import_bound(py, "json")?;
    let items: Vec<Bound<'_, PyAny>> = if obj.is_instance_of::<pyo3::types::PyDict>() {
        vec![obj.clone()]
    } else {
        obj.iter()?.collect::<PyResult<_>>()?
    };
    items.iter().enumerate().map(|(i, item)| {
        // Accept Path objects for path-like values by stringifying unknown types.
        let text: String = json.call_method1("dumps", (item,))
            .or_else(|_| {
                let kwargs = pyo3::types::PyDict::new_bound(py);
                kwargs.set_item("default", py.eval_bound("str", None, None)?)?;
                json.call_method("dumps", (item,), Some(&kwargs))
            })?
            .extract()?;
        serde_json::from_str::<BlockSource>(&text)
            .map_err(|e| PyValueError::new_err(format!("source #{}: {e}", i + 1)))
    }).collect()
}

/// Convert a `split` dict (same keys as the spec's `split` table) into a SplitSpec.
pub(crate) fn split_from_py(obj: &Bound<'_, PyAny>) -> PyResult<openmander_core::sources::SplitSpec> {
    let json = PyModule::import_bound(obj.py(), "json")?;
    let kwargs = pyo3::types::PyDict::new_bound(obj.py());
    kwargs.set_item("default", obj.py().eval_bound("str", None, None)?)?;
    let text: String = json.call_method("dumps", (obj,), Some(&kwargs))?.extract()?;
    serde_json::from_str(&text).map_err(|e| PyValueError::new_err(format!("split: {e}")))
}

/// Convert sources into a list of dicts.
pub(crate) fn sources_to_py<'py>(py: Python<'py>, sources: &[BlockSource]) -> PyResult<Bound<'py, PyList>> {
    let text = serde_json::to_string(sources)
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    let json = PyModule::import_bound(py, "json")?;
    Ok(json.call_method1("loads", (text,))?.downcast_into::<PyList>()?)
}

pub(crate) fn options(cache_dir: Option<&str>, refresh: bool, verbose: u8) -> SourceOptions {
    SourceOptions { cache_dir: cache_dir.map(PathBuf::from), refresh, verbose }
}

/// Read a TOML source spec (``extends`` + ``[[source]]`` tables) into a list of source
/// dicts, with relative paths resolved against the spec file. Pass the result to
/// ``Map.apply_sources`` or ``build_pack(sources=...)``.
#[pyfunction]
#[pyo3(text_signature = "(path)")]
pub fn load_source_spec<'py>(py: Python<'py>, path: &str) -> PyResult<Bound<'py, PyList>> {
    let sources = BlockSource::load_spec(&PathBuf::from(path))
        .map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
    sources_to_py(py, &sources)
}

/// The default sources (Dave's Redistricting v06 demographics and elections), as dicts.
#[pyfunction]
pub fn default_sources<'py>(py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
    sources_to_py(py, &BlockSource::defaults())
}
