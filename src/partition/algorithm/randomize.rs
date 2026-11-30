use rand::{distributions::{weighted::WeightedIndex, Distribution}, seq::{SliceRandom, IteratorRandom}, Rng};

use crate::partition::Partition;

#[allow(unused)]
impl Partition {
    /// Select a random node from the map.
    pub(crate) fn random_node<R: Rng + ?Sized>(&self, rng: &mut R) -> usize {
        rng.gen_range(0..self.graph().node_count())
    }

    /// Select a random node from a given part.
    /// Tries a few random probes first, then falls back to full O(n) scan.
    pub(crate) fn random_node_from_part<R: Rng + ?Sized>(&self, part: u32, rng: &mut R) -> Option<usize> {
        self.parts.get(part as usize).choose(rng).copied()
    }

    /// Select a random unassigned node from the map.
    /// Tries a few random probes first, then falls back to full O(n) scan.
    pub(crate) fn random_unassigned_node<R: Rng + ?Sized>(&self, rng: &mut R) -> Option<usize> {
        self.random_node_from_part(0, rng)
    }

    /// Select a random unassigned node from the map that is on a part boundary.
    pub(crate) fn random_unassigned_boundary_node<R: Rng + ?Sized>(&self, rng: &mut R) -> Option<usize> {
        let set = self.frontiers.get(0);
        if set.is_empty() { None } else { Some(set[rng.gen_range(0..set.len())]) }
    }

    /// Select a random neighbor of a given node.
    pub(crate) fn random_edge<R: Rng + ?Sized>(&self, node: usize, rng: &mut R) -> Option<usize> {
        assert!(node < self.graph().node_count(), "node {} out of range", node);
        if self.graph().degree(node) == 0 { return None }
        Some(self.graph().edge(node, rng.gen_range(0..self.graph().degree(node))).unwrap())
    }

    /// Select a random neighbor of a given node that is in the same part.
    pub(crate) fn random_same_part_edge<R: Rng + ?Sized>(&self, node: usize, rng: &mut R) -> Option<usize> {
        assert!(node < self.graph().node_count(), "node {} out of range", node);
        let part = self.assignment(node);
        let same_part_neighbors = self.graph().edges(node)
            .filter(|&v| self.assignment(v) == part)
            .collect::<Vec<_>>();
        if same_part_neighbors.is_empty() { None }
        else { same_part_neighbors.choose(rng).copied() }
    }

    /// Select a random neighboring part of a given node, excluding locked parts.
    pub(crate) fn random_neighboring_part<R: Rng + ?Sized>(&self, node: usize, rng: &mut R) -> Option<u32> {
        assert!(node < self.graph().node_count(), "node {} out of range", node);
        if self.graph().degree(node) == 0 { return None }
        self.graph().edges(node)
            .map(|v| self.assignment(v))
            .filter(|&p| p != self.assignment(node) && !self.is_locked(p))
            .choose(rng)
    }

    /// Select a random unlocked part, weighted by frontier size.
    pub(crate) fn random_part_weighted_by_frontier<R: Rng + ?Sized>(&self, rng: &mut R) -> Option<u32> {
        let weights = self.frontiers.iter().enumerate()
            .map(|(part, set)| if self.is_locked(part as u32) { 0 } else { set.len().saturating_sub(1) })
            .collect::<Vec<_>>();
        let dist = WeightedIndex::new(&weights).ok()?; // None if all weights are zero
        Some(dist.sample(rng) as u32)
    }

    /// Clear every node outside locked parts back to unassigned (0), keeping locked parts intact.
    fn clear_unlocked_assignments(&mut self) {
        if !self.any_locked() { return self.clear_assignments() }
        let assignments = self.assignments().into_iter()
            .map(|p| if self.is_locked(p) { p } else { 0 })
            .collect();
        self.set_assignments(assignments);
    }

    /// Randomly assign all nodes outside locked parts to contiguous unlocked parts.
    ///
    /// Each unlocked part is seeded with a random unassigned node, then parts grow by
    /// repeatedly assigning a random unassigned node that borders an unlocked part.
    /// Nodes reachable only through locked parts remain unassigned.
    ///
    /// Known limitation: this assumes the unlocked nodes form one connected region. If locked
    /// parts cut them into several regions and no seed lands in one of them, that region stays
    /// unassigned (part 0), and the anneal/tabu optimizers (which require part 0 to be empty)
    /// will panic on the result.
    pub(crate) fn random_seed_fill(&mut self) {
        let mut rng = rand::thread_rng();
        self.clear_unlocked_assignments();

        // Unassigned nodes adjacent to a growing (unlocked) part, sampled uniformly.
        let mut growable = Vec::new();
        let mut in_growable = vec![false; self.num_nodes()];
        let mut push_neighbors = |partition: &Self, node: usize, growable: &mut Vec<usize>| {
            for v in partition.graph().edges(node) {
                if partition.assignment(v) == 0 && !in_growable[v] {
                    in_growable[v] = true;
                    growable.push(v);
                }
            }
        };

        // Seed parts with random starting nodes.
        for part in self.unlocked_parts() {
            let Some(seed) = self.random_unassigned_node(&mut rng) else { break };
            self.move_node(seed, part, false);
            push_neighbors(self, seed, &mut growable);
        }

        // Expand parts until no unassigned node borders an unlocked part.
        while !growable.is_empty() {
            let u = growable.swap_remove(rng.gen_range(0..growable.len()));
            if self.assignment(u) != 0 { continue } // claimed as a seed after being queued
            let part = self.graph().edges(u)
                .map(|v| self.assignment(v))
                .filter(|&p| p != 0 && !self.is_locked(p))
                .choose(&mut rng)
                .expect("growable nodes border an unlocked part");
            self.move_node(u, part, false);
            push_neighbors(self, u, &mut growable);
        }
    }

    /// Assign all nodes outside locked parts to unlocked districts by building a minimum
    /// spanning tree weighted to prefer intra-county edges, then greedily cutting subtrees
    /// from the leaves inward. Locked parts keep their nodes.
    ///
    /// Known limitation: this assumes the unlocked nodes form one connected region. The spanning
    /// tree only reaches the region containing the first free node; any region cut off by locked
    /// parts is never cut and is lumped into the last district (non-contiguous and overweight).
    ///
    /// `series`     — weight series used to size districts (e.g. `"T_20_CENS_Total"`).
    /// `county_ids` — per-node county index (dense, 0-based). Edges crossing county boundaries
    ///                receive a weight penalty of 1.0, making them less likely to appear in the MST.
    pub(crate) fn random_minimize_county_splits(&mut self, series: &str, vtd_ids: &[u32], county_ids: &[u32]) {
        use crate::partition::structures::SpanningTree;

        self.clear_unlocked_assignments();

        let n = self.num_nodes();
        let districts = self.unlocked_parts();
        let num_districts = districts.len();
        if num_districts == 0 { return }
        let mut rng = rand::thread_rng();

        // Only nodes outside locked parts are redistributed.
        let free_nodes: Vec<usize> = (0..n).filter(|&u| self.assignment(u) == 0).collect();
        if free_nodes.is_empty() { return }

        // Steps 1 & 2: random edge weights with penalties for boundary-crossing edges.
        // +1 for precinct (VTD) crossings, +2 for county crossings (cumulative).
        let mut weighted_adj = vec![Vec::new(); n];
        for &u in &free_nodes {
            for v in self.graph().edges(u) {
                let vtd_penalty    = if vtd_ids[u]    != vtd_ids[v]    { 1.0 } else { 0.0 };
                let county_penalty = if county_ids[u]  != county_ids[v] { 2.0 } else { 0.0 };
                weighted_adj[u].push((v, rng.gen_range(0.0..1.0) + vtd_penalty + county_penalty));
            }
        }

        // Step 3: build MST over the free nodes (edges into locked parts are ignored by
        // `minimum_spanning_tree`, which only uses edges between nodes in its node set).
        let tree = SpanningTree::minimum_spanning_tree(free_nodes.clone(), n, &weighted_adj);

        let total  = self.part_total(series, 0); // population outside locked parts
        let target = total / num_districts as f64;

        // Step 4a: bottom-up accumulation — compute subtree populations once.
        let mut subtree_pop: Vec<f64> = (0..n)
            .map(|u| self.unit_weights().get_as_f64(series, u).unwrap_or(0.0))
            .collect();
        for u in tree.non_root_nodes_bottom_up() {
            let p = tree.parent_of(u).unwrap();
            subtree_pop[p] += subtree_pop[u];
        }

        let mut assignments = self.assignments(); // locked parts keep their nodes; free nodes are 0

        // Step 4b: cut one district at a time.
        // Each iteration finds the subtree whose population is closest to `target` without
        // exceeding it, assigns it, then walks up the tree subtracting the cut population
        // from each ancestor — O(depth) work per cut instead of a full re-traversal.
        for &district in &districts[..num_districts - 1] {
            // Best candidate: unassigned non-root node with subtree_pop ≤ target, maximised.
            let best = tree.non_root_nodes_bottom_up()
                .filter(|&u| assignments[u] == 0 && subtree_pop[u] <= target)
                .max_by(|&a, &b| {
                    subtree_pop[a].partial_cmp(&subtree_pop[b]).unwrap_or(std::cmp::Ordering::Equal)
                });

            let u = match best {
                Some(u) => u,
                None => break, // remaining population fits in one district
            };

            // Assign the subtree; skip nodes already assigned by earlier cuts.
            for &node in tree.subtree_nodes(u).unwrap() {
                if assignments[node] == 0 { assignments[node] = district; }
            }

            // Propagate the cut upward: subtract `target` (not the actual subtree population)
            // from every ancestor so that underapproximations do not compound across cuts.
            let mut cur = u;
            while let Some(p) = tree.parent_of(cur) {
                subtree_pop[p] -= target;
                cur = p;
            }
        }

        // Step 5: everything still unassigned belongs to the final district.
        let last = districts[num_districts - 1];
        for &u in &free_nodes {
            if assignments[u] == 0 { assignments[u] = last; }
        }

        self.set_assignments(assignments);
    }
}

#[cfg(test)]
mod tests {
    use crate::partition::partition::test_helpers::{POP, SIDE, assign_columns, make_grid_partition, nodes_of};

    #[test]
    fn random_seed_fill_keeps_locked_district() {
        let mut p = make_grid_partition(3);
        assign_columns(&mut p);
        p.set_locked(1, true);
        let locked_before = nodes_of(&p, 1);

        p.random_seed_fill();
        assert_eq!(nodes_of(&p, 1), locked_before);
        assert!(p.part_nodes(0).is_empty(), "every unlocked block should be reassigned");
        assert!(!p.part_nodes(2).is_empty() && !p.part_nodes(3).is_empty());
    }

    #[test]
    fn random_minimize_county_splits_keeps_locked_district() {
        let mut p = make_grid_partition(3);
        assign_columns(&mut p);
        p.set_locked(1, true);
        let locked_before = nodes_of(&p, 1);

        let zeros = vec![0u32; SIDE * SIDE];
        p.random_minimize_county_splits(POP, &zeros, &zeros);
        assert_eq!(nodes_of(&p, 1), locked_before);
        assert!(p.part_nodes(0).is_empty());
        assert!(!p.part_nodes(2).is_empty() && !p.part_nodes(3).is_empty());
    }
}
