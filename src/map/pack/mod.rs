#[cfg(feature = "download")]
mod download;
mod format;
mod manifest;
#[allow(clippy::module_inception)]
mod pack;
mod source;

pub use format::PackFormat;
pub(crate) use manifest::{Bounds, FileHash, Manifest, PackFormats};
pub use pack::validate_pack;
pub use source::{PackSource, PackSink, DiskPack, MemPack};

#[cfg(feature = "download")]
pub use pack::{build_pack, download_file, download_pack};
