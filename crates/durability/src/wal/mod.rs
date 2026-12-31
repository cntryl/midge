//! Write-ahead log pieces shared by the writer, replay and the runtime.
//!
//! The selected history itself (segments, their links and the atomically
//! replaced root) lives in `crate::selection`. This module holds the record
//! and frame encoding, the writer contract, sequence allocation and the
//! authority held around each storage effect.

pub mod append_completion;
mod config;
pub mod encoding;
pub mod format;
pub mod frame;
pub mod policy;
pub mod publish;
pub mod recovery;
pub mod sequence;
pub mod sequenced;
pub mod spill;
pub mod syncs;
pub mod traits;
pub mod types;
pub mod writer_authority;
pub mod writer_effect;

/// The WAL directory below the database root.
pub const WAL_DIR: &str = "wal";

// Re-export main WAL types
pub use config::WalBatchingConfig;
pub use types::{WalOpKind, WalRecord};

// Re-export traits
pub use traits::WalWriter;

// Re-export policy types
pub use policy::DurabilityPolicy;
