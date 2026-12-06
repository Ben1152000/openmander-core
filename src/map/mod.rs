mod data;
mod disaggregate;
mod geo_id;
mod geo_ty;
mod io;
mod layer;
#[allow(clippy::module_inception)]
mod map;
mod parent;
mod util;
pub mod pack;
#[cfg(feature = "download")]
pub mod sources;

pub use data::{AddBlockDataReport, BlockData, DataSource, GEOMETRY_SERIES};
pub use disaggregate::{Crosswalk, DisaggregateReport, Disaggregation, Rounding, UnitData, Unmatched, Weight};
pub use geo_id::GeoId;
pub use geo_ty::GeoType;
pub use map::Map;
pub use layer::MapLayer;
pub use parent::ParentRefs;

pub use pack::{PackFormat, PackSink, PackSource, DiskPack, MemPack, validate_pack};

#[cfg(feature = "download")]
pub use pack::{build_pack, download_file, download_pack};
