//! The record counts of the active WAL segment.

use std::collections::BTreeMap;

/// Bytes of the selected segment header, which holds no records.
pub const HEADER_LEN: usize = 128;

/// The records a segment holds so far, as its writer counts them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SegmentTail {
    pub record_count: u64,
    pub first_seq: Option<u64>,
    pub last_seq: Option<u64>,
    pub(crate) max_seq_per_cf: BTreeMap<u32, u64>,
}

impl SegmentTail {
    /// Count one appended record.
    pub(crate) fn count(&mut self, seq: u64, cf: u32) {
        self.record_count = self.record_count.saturating_add(1);
        self.first_seq.get_or_insert(seq);
        self.last_seq = Some(self.last_seq.map_or(seq, |last| last.max(seq)));
        let max = self.max_seq_per_cf.entry(cf).or_insert(seq);
        *max = (*max).max(seq);
    }
}
