//! Bloom filter module for fast negative lookups in SST files
//!
//! A bloom filter is a space-efficient probabilistic data structure that can quickly determine
//! if a key is definitely not in the SST (with no false negatives) or might be in it (with a
//! configurable false positive rate, typically 1%).
//!
//! This implementation uses double hashing to reduce false positives and supports both
//! serialization beside each data page and in-memory queries.
//!
//! A V12 point index keeps one filter per data page next to that page's fence.

pub mod reader;
pub mod writer;

pub use reader::BloomReader;
pub use writer::BloomWriter;
