//! What a writer still owes the selected cloud history.

/// A sealed segment its writer has not yet seen selected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwedSegment {
    pub segment_id: u64,
    /// The last sequence the writer sealed into it.
    pub max_sequence: u64,
}
