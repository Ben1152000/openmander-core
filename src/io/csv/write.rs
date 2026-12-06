//! CSV writing operations using the `csv` crate.

use std::{fs::File, path::Path};

use anyhow::{Context, Result};

use crate::map::GeoId;

/// Header for block-assignment CSVs (one row per assigned block).
const BLOCK_HEADER: [&str; 2] = ["geo_id", "district"];

/// Header for prefix-compressed CSVs (see [`super::compress_assignments`]).
const PREFIX_HEADER: [&str; 2] = ["geo_id_prefix", "district"];

/// Write `(key, district)` rows under `header` to any writer.
fn write_rows<'a, W: std::io::Write>(
    writer: W,
    header: [&str; 2],
    rows: impl Iterator<Item = (&'a str, u32)>,
) -> Result<()> {
    let mut wtr = csv::Writer::from_writer(writer);
    wtr.write_record(header)?;
    for (key, district) in rows {
        wtr.write_record([key, &district.to_string()])?;
    }
    wtr.flush()?;
    Ok(())
}

fn create_file(path: &Path) -> Result<File> {
    File::create(path)
        .with_context(|| format!("[io::csv::write] Failed to create CSV file: {}", path.display()))
}

fn rows_to_string<'a>(header: [&str; 2], rows: impl Iterator<Item = (&'a str, u32)>) -> Result<String> {
    let mut out = Vec::new();
    write_rows(&mut out, header, rows)?;
    String::from_utf8(out).context("[io::csv::write] CSV output is not valid UTF-8")
}

/// Non-zero block assignments as `(geo_id, district)` rows.
fn assigned_blocks(assignments: &[(GeoId, u32)]) -> impl Iterator<Item = (&str, u32)> {
    assignments.iter().filter(|(_, d)| *d != 0).map(|(geo_id, d)| (geo_id.id(), *d))
}

/// Write plan assignments to a CSV file.
///
/// Only non-zero districts are written.
pub(crate) fn write_plan_assignments(assignments: &[(GeoId, u32)], path: &Path) -> Result<()> {
    write_rows(create_file(path)?, BLOCK_HEADER, assigned_blocks(assignments))
}

/// Write plan assignments to a CSV string (for WASM/browser use).
pub(crate) fn write_plan_assignments_string(assignments: &[(GeoId, u32)]) -> Result<String> {
    rows_to_string(BLOCK_HEADER, assigned_blocks(assignments))
}

/// Write prefix-compressed plan rows to a CSV file.
pub(crate) fn write_plan_prefixes(rows: &[(String, u32)], path: &Path) -> Result<()> {
    write_rows(create_file(path)?, PREFIX_HEADER, rows.iter().map(|(p, d)| (p.as_str(), *d)))
}

/// Write prefix-compressed plan rows to a CSV string (for WASM/browser use).
pub(crate) fn write_plan_prefixes_string(rows: &[(String, u32)]) -> Result<String> {
    rows_to_string(PREFIX_HEADER, rows.iter().map(|(p, d)| (p.as_str(), *d)))
}
