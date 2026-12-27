//! Immutable, read-driven strips. A writer publishes a complete directory
//! at a time. Readers pin the directory, its files and their read timestamp.

mod engine;
mod field;
mod gold;
mod read;
mod storage;

pub use engine::{Config, Engine, Layout, Mutation, Snapshot};
pub use field::{Learning, Trainer};
pub use read::{Query, Router};
pub use storage::{Fault, Metrics};

pub type Key = Vec<u8>;
pub type Row = (Key, Vec<u8>);
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid argument: {0}")]
    Invalid(&'static str),
    #[error("storage identity, checksum or record mismatch")]
    Corrupt,
    #[error("injected failure: {0}")]
    Injected(&'static str),
    #[error("memory budget exceeded")]
    Budget,
    #[error("sequence or size overflow")]
    Overflow,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Encode(#[from] rmp_serde::encode::Error),
    #[error(transparent)]
    Decode(#[from] rmp_serde::decode::Error),
}
