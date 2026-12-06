mod map;
mod metric;
mod objective;
mod plan;
mod pack;
mod sources;

pub use map::Map;
pub use metric::Metric;
pub use objective::Objective;
pub use plan::Plan;
pub use pack::*;
pub use sources::{default_sources, load_source_spec};

use pyo3::{pymodule, Bound, PyResult, Python, types::PyModule};

#[pymodule]
fn openmander(_py: Python, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Map>()?;
    m.add_class::<Metric>()?;
    m.add_class::<Objective>()?;
    m.add_class::<Plan>()?;

    m.add_function(pyo3::wrap_pyfunction!(build_pack, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(download_pack, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(download_file, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(validate_pack, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(load_source_spec, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(default_sources, m)?)?;

    Ok(())
}
