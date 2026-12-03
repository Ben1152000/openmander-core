use super::Region;

impl Region {
    /// Merge block-level units into a coarser `Region` by grouping them
    /// according to `unit_to_group`.
    ///
    /// `unit_to_group[unit.0]` gives the group index (0-based) for each unit.
    /// All indices must be in `0..num_groups`.  The returned `Region` has
    /// `num_groups` units — one per distinct group — whose geometry is the
    /// dissolved union of all constituent block geometries.
    ///
    /// Uses a DCEL boundary walk (the same approach as [`Region::union_of`]):
    /// half-edges whose two faces map to different groups become boundary
    /// edges of the coarser region; interior edges (same group on both sides)
    /// are elided.  No external geometry library is required.
    pub fn dissolve(&self, unit_to_group: &[usize], num_groups: usize) -> Region {
        let _ = (unit_to_group, num_groups);
        unimplemented!("Region::dissolve — DCEL boundary-walk implementation pending")
    }
}
