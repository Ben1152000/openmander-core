use crate::partition::Partition;

impl Partition {
    /// Move a single node to a different part, updating caches.
    /// `check` toggles whether to check contiguity constraints.
    /// Returns `false` (and does nothing) if the node is already in `part` or if the
    /// source or destination part is locked.
    pub(crate) fn move_node(&mut self, node: usize, part: u32, check: bool) -> bool {
        assert!(node < self.num_nodes(), "node {} out of range", node);
        assert!(part < self.num_parts(), "part {} out of range [0, {})", part, self.num_parts());

        let prev = self.assignment(node);
        if prev == part || !self.can_move(node, part) { return false }

        // Ensure move will not break contiguity.
        if check { assert!(self.check_node_contiguity(node, part), "moving node {} would break contiguity of part {}", node, prev); }

        // Commit assignment.
        self.parts.move_to(node, part as usize);

        // Recompute frontier sets for `node` and its neighbors.
        if self.is_frontier_node(node) {
            self.frontiers.insert(node, self.assignment(node) as usize);
        } else {
            self.frontiers.remove(node);
        }

        for u in self.graph().edges(node).collect::<Vec<_>>() {
            if self.is_frontier_node(u) {
                self.frontiers.insert(u, self.assignment(u) as usize);
            } else {
                self.frontiers.remove(u);
            }
        }

        // Update frontier edges for `node` and its neighbors.
        // Collect edge info first to avoid borrow conflicts.
        let node_offset = self.graph().offset(node);
        let edges_info: Vec<(usize, usize, usize, u32)> = self.graph().edges(node)
            .enumerate()
            .map(|(local_idx, v)| {
                let part_v = self.assignment(v);
                let v_offset = self.graph().offset(v);
                // Find reverse edge index
                let reverse_idx = self.graph().edges(v)
                    .enumerate()
                    .find(|(_, u)| *u == node)
                    .map(|(idx, _)| v_offset + idx)
                    .unwrap_or(0);
                (node_offset + local_idx, v, reverse_idx, part_v)
            })
            .collect();

        for (edge_node_to_v, _v, edge_v_to_node, part_v) in edges_info {
            if part != part_v {
                // Edge node→v is now on node's frontier
                self.frontier_edges.insert(edge_node_to_v, part as usize);
                // Edge v→node is now on v's frontier
                self.frontier_edges.insert(edge_v_to_node, part_v as usize);
            } else {
                // Edges no longer on frontier
                self.frontier_edges.remove(edge_node_to_v);
                self.frontier_edges.remove(edge_v_to_node);
            }
        }

        // Update aggregated integer totals (subtract from old, add to new).
        self.update_on_node_move(node, prev, part);
        true
    }

    /// Move a connected subgraph to a different part, updating caches.
    /// `check` toggles whether to check contiguity constraints.
    /// Returns `false` (and does nothing) if the subgraph is empty or if the source or
    /// destination part is locked.
    pub(crate) fn move_subgraph(&mut self, nodes: &[usize], part: u32, check: bool) -> bool {
        assert!(part < self.num_parts(), "part {} out of range [0, {})", part, self.num_parts());
        if nodes.is_empty() || self.is_locked(part) { return false }

        // Deduplicate and validate indices.
        let mut subgraph = Vec::with_capacity(nodes.len());
        let mut in_subgraph = vec![false; self.graph().node_count()];
        for &u in nodes {
            assert!(u < self.graph().node_count(), "node {} out of range", u);
            if !in_subgraph[u] { in_subgraph[u] = true; subgraph.push(u); }
        }
        if subgraph.iter().any(|&u| self.is_locked(self.assignment(u))) { return false }

        // Single node case: use move_node for efficiency and simplicity.
        if subgraph.len() == 1 { return self.move_node(subgraph[0], part, check);}

        // Check subgraph is connected AND removing it won't disconnect any source part.
        if check { assert!(self.check_subgraph_contiguity(&subgraph, part), "moving subgraph would break contiguity"); }

        let prev = self.assignment(subgraph[0]);
        assert!(subgraph.iter().all(|&u| self.assignment(u) == prev), "all nodes in subgraph must be in the same part");

        // Commit assignment.
        for &u in &subgraph {
            self.parts.move_to(u, part as usize);
        }

        let mut boundary = Vec::with_capacity(subgraph.len() * 2);
        let mut in_boundary = vec![false; self.graph().node_count()];
        for &u in &subgraph {
            if !in_boundary[u] { in_boundary[u] = true; boundary.push(u); }
            self.graph().edges(u).for_each(|v| {
                if !in_boundary[v] { in_boundary[v] = true; boundary.push(v); }
            });
        }

        // Recompute boundary flags and frontier sets only where necessary.
        for &u in &boundary {
            if self.is_frontier_node(u) {
                self.frontiers.insert(u, self.assignment(u) as usize);
            } else {
                self.frontiers.remove(u);
            }
        }

        // Update frontier edges for all boundary nodes.
        // Collect edge updates first to avoid borrow conflicts.
        let mut edge_updates: Vec<(usize, Option<usize>)> = Vec::new();
        for &u in &boundary {
            let part_u = self.assignment(u);
            let u_offset = self.graph().offset(u);
            for (local_idx, v) in self.graph().edges(u).enumerate() {
                let edge_idx = u_offset + local_idx;
                let part_v = self.assignment(v);
                if part_u != part_v {
                    edge_updates.push((edge_idx, Some(part_u as usize)));
                } else {
                    edge_updates.push((edge_idx, None));
                }
            }
        }

        for (edge_idx, part_opt) in edge_updates {
            if let Some(part_u) = part_opt {
                self.frontier_edges.insert(edge_idx, part_u);
            } else {
                self.frontier_edges.remove(edge_idx);
            }
        }

        // Batch-update per-part totals.
        self.update_on_subgraph_move(&subgraph, prev, part);
        true
    }

    /// Articulation-aware move: move `u` and (if needed) the minimal "dangling" component
    /// that would be cut off by removing `u`, so the source stays contiguous.
    pub(crate) fn move_node_with_articulation(&mut self, node: usize, part: u32) {
        assert!(part < self.num_parts(), "part must be in range [0, {})", self.num_parts());
        if self.assignment(node) == part { return }

        // Ensure that `node` is adjacent to the new part, if it exists.
        if !(self.part_is_empty(part) || self.graph().edges(node).any(|v| self.assignment(v) == part)) { return }

        // Find subgraph of all but largest "dangling" piece if removing `node` splits the district.
        let mut subgraph = self.cut_subgraph_within_part(node);
        if subgraph.is_empty() {
            self.move_node(node, part, true);
        } else {
            subgraph.push(node);
            self.move_subgraph(&subgraph, part, true);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::partition::partition::test_helpers::{SIDE, assign_columns, assign_with_unassigned_column, make_grid_partition};

    #[test]
    fn move_node_respects_locks() {
        let mut p = make_grid_partition(3);
        assign_columns(&mut p);
        p.set_locked(1, true);

        // Node 1 (column 1, district 2) borders node 0 (column 0, locked district 1).
        assert!(!p.move_node(0, 2, false), "moving out of a locked district must be refused");
        assert!(!p.move_node(1, 1, false), "moving into a locked district must be refused");
        assert_eq!(p.assignment(0), 1);
        assert_eq!(p.assignment(1), 2);

        assert!(p.move_node(2, 3, false), "moves between unlocked districts are allowed");
        assert_eq!(p.assignment(2), 3);

        p.set_locked(1, false);
        assert!(p.move_node(1, 1, false), "unlocking re-enables moves");
    }

    #[test]
    fn move_subgraph_respects_locks() {
        let mut p = make_grid_partition(3);
        assign_columns(&mut p);
        p.set_locked(2, true);

        let column1: Vec<usize> = (0..SIDE).map(|r| r * SIDE + 1).collect();
        assert!(!p.move_subgraph(&column1, 1, false), "moving out of a locked district must be refused");
        assert!(column1.iter().all(|&u| p.assignment(u) == 2));

        let column0: Vec<usize> = (0..SIDE).map(|r| r * SIDE).collect();
        assert!(!p.move_subgraph(&column0, 2, false), "moving into a locked district must be refused");
        assert!(column0.iter().all(|&u| p.assignment(u) == 1));
    }

    #[test]
    fn locked_unassigned_part_keeps_unassigned_nodes() {
        let mut p = make_grid_partition(2);
        assign_with_unassigned_column(&mut p);
        p.set_locked(0, true);

        assert!(!p.move_node(0, 1, false), "an unassigned node can't be assigned while part 0 is locked");
        assert!(!p.move_node(1, 0, false), "a node can't be unassigned while part 0 is locked");
        assert!(p.move_node(2, 2, false), "moves between unlocked districts are allowed");
    }
}
