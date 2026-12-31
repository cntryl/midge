//! Sorted string tables.
//!
//! SST V12 is the only table format. Writers stream sorted rows into pages and
//! a partitioned index; readers work from any positioned-read object, local
//! or remote, and charge every retained page to the caller's read budget.
//!
//! - **v12**: the file format, writer and reader
//! - **`page`** / **`rows`**: the data page grammar, written and read
//! - **encoding**: restart-compressed row encoding
//! - **types**: block handles and range tombstone encoding
//! - **traits**: writer and factory contracts used by compaction
//! - **`read_memory`**: where a read finds memory when its own share is full
//! - **fs**: where tables live below the database root

pub mod bloom;
pub mod cache;
pub(crate) mod data_block;
pub mod encoding;
pub mod fs;
pub(crate) mod key_buffer;
pub(crate) mod page;
pub mod read_amp_metrics;
pub mod read_memory;
pub mod read_path_metrics;
pub(crate) mod rows;
pub mod traits;
pub mod types;
pub mod v12;

pub use read_amp_metrics::ReadAmpMetrics;

pub use traits::{SstFactory, SstStateReader};
