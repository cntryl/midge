//! Engine API - canonical public interfaces
//!
//! IMPORTANT: This module intentionally exposes a *minimal* surface.
//! All data operations happen on `Transaction`. The `Engine` must not provide
//! alternate entry points, helpers, or convenience APIs.

// Canonical modules
mod commit_handle;
mod kv;
mod options;
mod transaction;
mod write_options;

// Scan API - required public types
pub mod iterator;
pub mod query;

pub use cntryl_midge_core::types::ConflictPolicy;
pub use commit_handle::CommitHandle;
pub(crate) use commit_handle::{CommitRelease, CommitSpan, ExpectedCommit};
pub use iterator::{Direction, Iterator as ScanIterator, IteratorState};
pub use kv::{Key, Value};
#[cfg(feature = "internal-testing")]
pub use options::CloudWritePolicy;
pub use options::{
    Goal, MemoryBudget, OpenOptions, OpenOptionsBuilder, SharedMemoryBudget, Storage,
    WorkloadProfile,
};
pub use query::Query;
pub(crate) use transaction::TransactionInit;
pub use transaction::{Transaction, TransactionMode};
pub use write_options::WriteOptions;
