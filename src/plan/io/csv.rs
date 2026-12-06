use std::path::Path;

use anyhow::Result;

use crate::{map::GeoId, plan::Plan};

impl Plan {
    /// Load a plan from a CSV block assignment file.
    ///
    /// Accepts both full block assignments and prefix-compressed files (see
    /// [`Plan::write_to_csv_compressed`]). Blocks not covered by any row are unassigned.
    pub fn read_from_csv(&mut self, csv_path: &Path) -> Result<()> {
        let table = crate::io::csv::read_csv(csv_path)?;
        let assignments = crate::io::csv::read_plan_assignments(table, self.map().base()?)?;
        self.set_assignments_vec(assignments)
    }

    /// Load a plan from CSV text (for browser/WASM use). Accepts the same formats as
    /// [`Plan::read_from_csv`].
    pub fn load_csv(&mut self, csv: &str) -> Result<()> {
        let table = crate::io::csv::read_csv_string(csv)?;
        let assignments = crate::io::csv::read_plan_assignments(table, self.map().base()?)?;
        self.set_assignments_vec(assignments)
    }

    /// Generate a CSV block assignment file.
    pub fn write_to_csv(&self, path: &Path) -> Result<()> {
        let assignments_map = self.get_assignments()?;
        let assignments: Vec<(GeoId, u32)> = assignments_map.into_iter().collect();
        crate::io::csv::write_plan_assignments(&assignments, path)
    }

    /// Generate a CSV block assignment as a string (for browser/WASM use).
    pub fn to_csv(&self) -> Result<String> {
        let assignments_map = self.get_assignments()?;
        let assignments: Vec<(GeoId, u32)> = assignments_map.into_iter().collect();
        crate::io::csv::write_plan_assignments_string(&assignments)
    }

    /// Generate a prefix-compressed CSV file.
    ///
    /// Rows are `(geo_id_prefix, district)`: whenever every block whose geo_id starts
    /// with a prefix belongs to the same district, the prefix is written instead of
    /// its blocks. Fully unassigned prefixes are omitted. The file reconstructs the
    /// plan exactly when read back with [`Plan::read_from_csv`].
    pub fn write_to_csv_compressed(&self, path: &Path) -> Result<()> {
        crate::io::csv::write_plan_prefixes(&self.compressed_assignments()?, path)
    }

    /// Generate a prefix-compressed CSV as a string (for browser/WASM use).
    pub fn to_csv_compressed(&self) -> Result<String> {
        crate::io::csv::write_plan_prefixes_string(&self.compressed_assignments()?)
    }

    /// Prefix-compressed `(geo_id_prefix, district)` rows for the current assignments.
    fn compressed_assignments(&self) -> Result<Vec<(String, u32)>> {
        let geo_ids = self.map().base()?.geo_ids();
        let assignments = self.get_assignments_vec()?;
        let pairs: Vec<(&str, u32)> = geo_ids.iter().map(|g| g.id()).zip(assignments).collect();
        crate::io::csv::compress_assignments(&pairs)
    }
}
