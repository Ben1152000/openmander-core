//! Prefix-compressed plan assignments.
//!
//! A plan is stored as `(geo_id prefix, district)` rows. Each block takes the
//! district of the one row whose prefix matches it; blocks matched by no row are
//! unassigned (0). Rows may not overlap (no row's prefix may start another row's
//! prefix), so every block's district is unambiguous. A full block geo_id is a
//! valid prefix, so an ordinary block-assignment file is a valid (uncompressed)
//! prefix file.
//!
//! Compression replaces every subtree of the geo_id prefix trie whose blocks all
//! share one district with that subtree's prefix. Census geo_ids are
//! hierarchical (state, county, tract, block group, block), so districts that
//! follow county or tract lines collapse to a handful of rows.

use std::collections::HashMap;

use anyhow::{Result, bail, ensure};

/// Compress a complete block assignment into prefix rows.
///
/// `assignments` must contain every block in the map exactly once (including
/// unassigned blocks with district 0), since a prefix is only emitted when *all*
/// blocks beneath it share a district. Subtrees that are entirely unassigned are
/// omitted. Rows are returned in geo_id order.
pub(crate) fn compress_assignments(assignments: &[(&str, u32)]) -> Result<Vec<(String, u32)>> {
    if assignments.is_empty() { return Ok(Vec::new()) }

    let mut sorted = assignments.to_vec();
    sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));

    let len = sorted[0].0.len();
    ensure!(sorted.iter().all(|(id, _)| id.len() == len),
        "[io::csv::prefix] geo_ids must all have the same length to be prefix-compressed");
    ensure!(sorted.windows(2).all(|w| w[0].0 != w[1].0),
        "[io::csv::prefix] duplicate geo_id in assignments");

    // Start from the longest common prefix so the coarsest row is never shorter
    // than it (e.g. an at-large state emits its state FIPS, not an empty prefix).
    let (first, last) = (sorted[0].0.as_bytes(), sorted[sorted.len() - 1].0.as_bytes());
    let common = first.iter().zip(last).take_while(|(a, b)| a == b).count();

    let mut rows = Vec::new();
    compress_range(&sorted, common, &mut rows);
    Ok(rows)
}

/// Emit rows for `ids` (sorted, all sharing their first `depth` bytes).
fn compress_range(ids: &[(&str, u32)], depth: usize, rows: &mut Vec<(String, u32)>) {
    let district = ids[0].1;
    if ids.iter().all(|&(_, d)| d == district) {
        if district != 0 { rows.push((ids[0].0[..depth].to_string(), district)) }
        return;
    }

    // Mixed: split into runs sharing the next byte (contiguous because sorted).
    // Equal-length unique ids guarantee depth < len here.
    let mut start = 0;
    while start < ids.len() {
        let byte = ids[start].0.as_bytes()[depth];
        let end = start + ids[start..].iter().take_while(|(id, _)| id.as_bytes()[depth] == byte).count();
        compress_range(&ids[start..end], depth + 1, rows);
        start = end;
    }
}

/// Expand prefix rows into a district per block, in the order of `geo_ids`.
///
/// Each block takes the district of the row whose prefix matches it (0 if none).
/// Errors if two rows overlap (one prefix starts with another, so a block would
/// match both), if a prefix matches no block, or if the same prefix is listed with
/// two different districts. Identical duplicate rows are tolerated.
pub(crate) fn expand_assignments<'a>(
    rows: &[(&str, u32)],
    geo_ids: impl ExactSizeIterator<Item = &'a str>,
) -> Result<Vec<u32>> {
    // prefix → (district, row index); identical duplicate rows are tolerated.
    let mut by_prefix: HashMap<&str, (u32, usize)> = HashMap::with_capacity(rows.len());
    for (row, &(prefix, district)) in rows.iter().enumerate() {
        match by_prefix.get(prefix) {
            Some(&(existing, _)) if existing != district => bail!(
                "[io::csv::prefix] geo_id prefix {:?} is assigned to both district {} and {}",
                prefix, existing, district),
            Some(_) => {}
            None => { by_prefix.insert(prefix, (district, row)); }
        }
    }
    // Reject overlapping rows: each block must match at most one row.
    for &prefix in by_prefix.keys() {
        if let Some(shorter) = (1..prefix.len()).filter_map(|len| prefix.get(..len))
            .find(|shorter| by_prefix.contains_key(shorter))
        {
            bail!("[io::csv::prefix] geo_id prefixes {:?} and {:?} overlap; \
                each block must be covered by at most one row", shorter, prefix);
        }
    }
    let max_len = by_prefix.keys().map(|p| p.len()).max().unwrap_or(0);

    let mut used = vec![false; rows.len()];
    let assignments = geo_ids.map(|id| {
        (1..=max_len.min(id.len())).rev()
            .find_map(|len| id.get(..len).and_then(|prefix| by_prefix.get(prefix)))
            .map_or(0, |&(district, row)| { used[row] = true; district })
    }).collect();

    // Report the first row (in file order) whose prefix matched no block.
    if let Some((prefix, _)) = rows.iter().find(|(prefix, _)| !used[by_prefix[prefix].1]) {
        bail!("[io::csv::prefix] geo_id (prefix) {:?} in CSV matches no block in map", prefix);
    }
    Ok(assignments)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The 12-block sample from the feature request, treated as the full map.
    const SAMPLE: &[(&str, u32)] = &[
        ("050510117021003", 3), ("050510120011005", 3), ("050990902001031", 3),
        ("050510108002011", 3), ("050510110021007", 3), ("050990902003109", 3),
        ("051174603001023", 1), ("051174602002021", 1), ("051174602003028", 1),
        ("051174602002022", 1), ("050510120014041", 3), ("050399702002149", 3),
    ];

    fn round_trip(assignments: &[(&str, u32)]) -> Vec<(String, u32)> {
        let rows = compress_assignments(assignments).unwrap();
        let row_refs: Vec<(&str, u32)> = rows.iter().map(|(p, d)| (p.as_str(), *d)).collect();
        let expanded = expand_assignments(&row_refs, assignments.iter().map(|(id, _)| *id)).unwrap();
        let original: Vec<u32> = assignments.iter().map(|&(_, d)| d).collect();
        assert_eq!(expanded, original, "round trip changed assignments (rows: {rows:?})");
        rows
    }

    #[test]
    fn compresses_sample_to_county_prefixes() {
        assert_eq!(round_trip(SAMPLE), vec![("050".to_string(), 3), ("051".to_string(), 1)]);
    }

    #[test]
    fn at_large_state_uses_common_prefix() {
        let all_one: Vec<_> = SAMPLE.iter().map(|&(id, _)| (id, 1)).collect();
        assert_eq!(round_trip(&all_one), vec![("05".to_string(), 1)]);
    }

    #[test]
    fn unassigned_subtrees_are_omitted() {
        let mut partial = SAMPLE.to_vec();
        for entry in partial.iter_mut().filter(|(_, d)| *d == 1) { entry.1 = 0; }
        assert_eq!(round_trip(&partial), vec![("050".to_string(), 3)]);
    }

    #[test]
    fn mixed_subtree_splits_down_to_blocks() {
        let mut mixed = SAMPLE.to_vec();
        mixed[0].1 = 2; // 050510117021003 differs from its county neighbors
        mixed[6].1 = 0; // one unassigned block inside the district-1 county
        let rows = round_trip(&mixed);
        assert!(rows.contains(&("050510117".to_string(), 2)), "{rows:?}");
        assert!(rows.iter().all(|(p, _)| !"051174603001023".starts_with(p.as_str())), "{rows:?}");
    }

    #[test]
    fn full_block_ids_expand_unchanged() {
        let ids = SAMPLE.iter().map(|(id, _)| *id);
        let expanded = expand_assignments(SAMPLE, ids).unwrap();
        assert_eq!(expanded, SAMPLE.iter().map(|&(_, d)| d).collect::<Vec<_>>());
    }

    #[test]
    fn overlapping_prefixes_are_an_error() {
        // Even when the districts agree, a block covered by two rows is rejected.
        for rows in [[("050", 3), ("050510117021003", 2)], [("050", 3), ("05051", 3)]] {
            assert!(expand_assignments(&rows, SAMPLE.iter().map(|(id, _)| *id)).is_err(), "{rows:?}");
        }
    }

    #[test]
    fn disjoint_prefixes_expand() {
        let rows = [("05051", 3), ("050990902001031", 2)];
        let expanded = expand_assignments(&rows, SAMPLE.iter().map(|(id, _)| *id)).unwrap();
        assert_eq!(expanded[0], 3);
        assert_eq!(expanded[2], 2);
        assert_eq!(expanded[5], 0);
        assert_eq!(expanded[6], 0);
    }

    #[test]
    fn unknown_prefix_is_an_error() {
        let rows = [("050", 3), ("06", 1)];
        assert!(expand_assignments(&rows, SAMPLE.iter().map(|(id, _)| *id)).is_err());
    }

    #[test]
    fn conflicting_duplicate_prefix_is_an_error() {
        let rows = [("050", 3), ("050", 2)];
        assert!(expand_assignments(&rows, SAMPLE.iter().map(|(id, _)| *id)).is_err());
    }
}
