//! Metadata - manifest and version management
//!
//! Tracks SST files, levels, and version history

pub mod accounted_fs;
pub mod accounting;
mod edit;
pub mod files;
pub mod frontiers;
pub mod intent;
mod key_bounds;
pub mod manifest;

pub use edit::ManifestEdit;
pub use frontiers::FamilyFrontier;
pub use manifest::{ColumnFamilyMeta, FileMeta, Manifest};
