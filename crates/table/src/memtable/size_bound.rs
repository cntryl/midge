//! Conservative encoded bounds owned by memtable admission and shared with SST writers.

pub const FIXED_SST_BYTES: usize = 16 * 1024;

#[must_use]
pub fn point_bytes(key_len: usize, value_len: usize) -> usize {
    256usize
        .saturating_add(key_len.saturating_mul(8))
        .saturating_add(value_len.saturating_mul(2))
}

#[must_use]
pub fn range_bytes(start_len: usize, end_len: usize) -> usize {
    ranges_bytes(1, start_len.saturating_add(end_len))
}

#[must_use]
pub fn ranges_bytes(count: usize, key_bytes: usize) -> usize {
    count
        .saturating_mul(128)
        .saturating_add(key_bytes.saturating_mul(6))
}

/// Streaming scratch can coexist with a completed SST; legacy publishers
/// may instead retain a verification copy alongside that output.
#[must_use]
pub fn flush_staging_bytes(encoded_bytes: usize) -> u64 {
    u64::try_from(encoded_bytes)
        .unwrap_or(u64::MAX)
        .saturating_mul(2)
}
