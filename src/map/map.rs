use crate::map::{DataSource, GeoType, MapLayer};

use anyhow::{anyhow, Result};

/// Per-unit geometry statistics returned by [`Map::geometry_stats`].
pub struct GeometryStats {
    pub geo_id:      String,
    pub unit_idx:    usize,
    /// Number of interior holes per polygon in the unit's MultiPolygon.
    pub holes:       Vec<usize>,
    pub is_exterior: bool,
}

/// Map struct that contains geographic data and geometries for redistricting.
#[derive(Debug, Default)]
pub struct Map {
    layers: [Option<MapLayer>; GeoType::COUNT],
    pub(crate) state_abbr: Option<String>,
    /// Where the map's data series came from (persisted in the manifest).
    pub(crate) sources: Vec<DataSource>,
}

impl Map {
    /// Get a reference to a specific map layer by geographic type.
    #[inline]
    pub fn layer(&self, ty: GeoType) -> Option<&MapLayer> {
        self.layers[ty as usize].as_ref()
    }

    /// Get a reference to the lowest-level (basic unit) layer in the map.
    #[inline]
    pub fn base(&self) -> Result<&MapLayer> {
        self.layer(GeoType::BOTTOM)
            .ok_or_else(|| anyhow!("[Map] Missing base layer {:?}", GeoType::BOTTOM))
    }

    /// Get a reference to the highest-level (region) layer in the map.
    #[inline]
    pub fn region(&self) -> Result<&MapLayer> {
        self.layer(GeoType::TOP)
            .ok_or_else(|| anyhow!("[Map] Missing region layer {:?}", GeoType::TOP))
    }

    /// Get a mutable reference to a specific map layer by geographic type.
    #[inline]
    pub(crate) fn layer_mut(&mut self, ty: GeoType) -> Option<&mut MapLayer> {
        self.layers[ty as usize].as_mut()
    }

    /// Get all non-null map layers as an iterator.
    #[inline]
    pub fn layers_iter(&self) -> impl Iterator<Item = &MapLayer> {
        self.layers.iter().filter_map(|layer| layer.as_ref())
    }

    /// Get all non-null map layers as an iterator.
    #[inline]
    pub fn layers_iter_mut(&mut self) -> impl Iterator<Item = &mut MapLayer> {
        self.layers.iter_mut().filter_map(|layer| layer.as_mut())
    }

    /// Set a specific map layer, replacing any existing data for that geographic type.
    pub(crate) fn insert(&mut self, layer: MapLayer) {
        let ty = layer.ty();
        self.layers[ty as usize] = Some(layer);
    }

    /// For each unit in layer `child`, the index of its parent unit in layer `parent`,
    /// or `u32::MAX` if the unit has no parent reference at that level.
    pub fn parent_indices(&self, child: GeoType, parent: GeoType) -> Result<Vec<u32>> {
        let child_layer = self.layer(child)
            .ok_or_else(|| anyhow!("Layer {:?} not present in this map.", child))?;
        let parent_layer = self.layer(parent)
            .ok_or_else(|| anyhow!("Layer {:?} not present in this map.", parent))?;

        Ok(child_layer.parents().iter()
            .map(|refs| refs.get(parent)
                .and_then(|geo_id| parent_layer.index().get(geo_id).copied())
                .unwrap_or(u32::MAX))
            .collect())
    }

    /// Return per-unit geometry statistics for a given layer.
    ///
    /// Each entry is `(geo_id, idx, num_polygons, holes_per_polygon, is_exterior)`.
    pub fn geometry_stats(&self, ty: GeoType) -> Result<Vec<GeometryStats>> {
        let map_layer = self.layer(ty)
            .ok_or_else(|| anyhow!("Layer {:?} not present in this map.", ty))?;
        let region = map_layer.region();
        let geo_ids = map_layer.geo_ids();

        let stats = region.unit_ids().map(|uid| {
            let geom = region.geometry(uid);
            let idx = uid.0 as usize;
            GeometryStats {
                geo_id:      geo_ids.get(idx).map(|g| g.id().to_string()).unwrap_or_default(),
                unit_idx:    idx,
                holes:       geom.0.iter().map(|poly| poly.interiors().len()).collect(),
                is_exterior: region.is_exterior(uid),
            }
        }).collect();

        Ok(stats)
    }
}
