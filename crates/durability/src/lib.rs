//! Write-ahead logging, writer fencing, and persisted metadata for Midge.

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

#[doc(hidden)]
pub mod lease;
#[doc(hidden)]
pub mod metadata;
#[doc(hidden)]
pub mod selection;
#[doc(hidden)]
pub mod wal;
