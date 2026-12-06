#![allow(unsafe_op_in_unsafe_fn)]
use std::path::PathBuf;

use pyo3::{pyfunction, Bound, PyAny, PyResult, Python};
use pyo3::exceptions::PyRuntimeError;

#[pyfunction]
#[pyo3(text_signature = "(state_code, path='.', has_vtd=True, sources=None, verbose=0)")]
#[pyo3(signature = (state_code, path=".", has_vtd=true, sources=None, verbose=0))]
/// Build a state pack from Census TIGER geometry, then add ``sources`` in order.
///
/// ``sources=None`` adds the defaults (Dave's Redistricting v06 demographics and
/// elections); ``sources=[]`` gives a geometry-only pack. Otherwise pass source dicts
/// (see ``load_source_spec`` / ``Map.apply_sources``).
pub fn build_pack(
    py: Python<'_>,
    state_code: &str,
    path: &str,
    has_vtd: bool,
    sources: Option<&Bound<'_, PyAny>>,
    verbose: u8,
) -> PyResult<String> {
    let sources = match sources {
        None => openmander_core::BlockSource::defaults(),
        Some(obj) => crate::sources::sources_from_py(obj)?,
    };
    let pathbuf = PathBuf::from(path);
    let p = py.allow_threads(|| openmander_core::build_pack(state_code, &pathbuf, has_vtd, &sources, verbose))
        .map_err(|e| PyRuntimeError::new_err(format!("{e:#}")))?;
    Ok(p.to_string_lossy().into_owned())
}

#[pyfunction]
#[pyo3(text_signature = "(url, path)")]
/// Download ``url`` to ``path`` (atomic write, replaces an existing file).
pub fn download_file(py: Python<'_>, url: &str, path: &str) -> PyResult<()> {
    let pathbuf = PathBuf::from(path);
    py.allow_threads(|| openmander_core::download_file(url, &pathbuf))
        .map_err(|e| PyRuntimeError::new_err(format!("{e:#}")))
}

#[pyfunction]
#[pyo3(text_signature = "(state_code, path='.', verbose=0)")]
#[pyo3(signature = (state_code, path=".", verbose=0))]
pub fn download_pack(py: Python<'_>, state_code: &str, path: &str, verbose: u8) -> PyResult<String> {
    let pathbuf = PathBuf::from(path);
    let p = py.allow_threads(|| openmander_core::download_pack(state_code, &pathbuf, verbose))
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    Ok(p.to_string_lossy().into_owned())
}

#[pyfunction]
#[pyo3(text_signature = "(pack_path, verbose=0)")]
#[pyo3(signature = (pack_path, verbose=0))]
pub fn validate_pack(py: Python<'_>, pack_path: &str, verbose: u8) -> PyResult<()> {
    let pathbuf = PathBuf::from(pack_path);
    py.allow_threads(|| openmander_core::validate_pack(&pathbuf, verbose))
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))
}
