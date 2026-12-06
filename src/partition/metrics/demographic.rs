use crate::partition::Partition;

impl Partition {
    /// Total of `series` that districts are expected to share: the region total, minus
    /// anything locked out of every district (a locked part 0).
    pub(crate) fn districted_total(&self, series: &str) -> f64 {
        let total = self.region_total(series);
        if self.is_locked(0) { total - self.part_total(series, 0) } else { total }
    }

    /// Compute the population deviation for a given partition.
    pub(crate) fn population_deviation(&self, part: u32, pop_series: &str) -> f64 {
        let average = self.districted_total(pop_series) / (self.num_parts() - 1) as f64;
        self.part_total(pop_series, part) / average - 1.0
    }

    /// Compute the absolute population deviation for a given partition.
    pub(crate) fn absolute_population_deviation(&self, part: u32, pop_series: &str) -> f64 {
        let average = self.districted_total(pop_series) / (self.num_parts() - 1) as f64;
        (self.part_total(pop_series, part) / average - 1.0).abs()
    }

    /// Compute a smooth population deviation metric for a given partition.
    pub(crate) fn smooth_population_deviation(&self, part: u32, pop_series: &str) -> f64 {
        let deviation = self.population_deviation(part, pop_series);
        let limit = if deviation <= 0.0 { 1 } else { self.num_parts() - 2 };
        (1.0 - deviation.powi(2) / limit.pow(2) as f64) / (1.0 + deviation.powi(2))
    }

    /// Compute a sharp (linear) population deviation metric for a given partition.
    /// Scores on a linear scale:
    /// - Score 0 for an empty district (pop = 0)
    /// - Score 1 for a district at target population (pop = target)
    /// - Score 0 for anything above double the target (pop >= 2 * target)
    /// - Linear interpolation between these points
    pub(crate) fn sharp_population_deviation(&self, part: u32, pop_series: &str) -> f64 {
        (1.0 - self.absolute_population_deviation(part, pop_series)).min(1.0)
    }

    #[allow(unused)]
    pub(crate) fn minority_opportunity(&self, part: u32, pop_series: &str, min_series: &str) -> f64 {
        let total = self.part_total(pop_series, part);
        if total == 0.0 { 0.0 } else { self.part_total(min_series, part) / total }
    }
}

#[cfg(test)]
mod tests {
    use crate::partition::partition::test_helpers::{POP, assign_with_unassigned_column, make_grid_partition};

    #[test]
    fn deviation_ignores_locked_unassigned_population() {
        let mut p = make_grid_partition(2);
        assign_with_unassigned_column(&mut p); // 6 unassigned blocks (pop 60), districts of 120 and 180
        assert_eq!(p.population_deviation(1, POP), 120.0 / 180.0 - 1.0, "unlocked: target is the region total / 2");

        p.set_locked(0, true);
        assert_eq!(p.population_deviation(1, POP), 120.0 / 150.0 - 1.0, "locked: target excludes part 0");
        assert_eq!(p.population_deviation(2, POP), 180.0 / 150.0 - 1.0);
    }
}
