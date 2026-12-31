//! Summaries of sealed segments that this writer's flush checks have scanned
//! in full. A segment is immutable, so a later check reads it again only if it
//! may hold a row that the check has to compare.

use crate::selection::wal::{Link, Summary};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use std::collections::BTreeMap;

/// Retained summaries beyond this are dropped, and their segments read again.
const RETAINED_BYTES: usize = 128 * 1024;

pub(in crate::selection) struct VerifiedSegments {
    entries: BTreeMap<u64, (Summary, ResourceReservation)>,
    memory: ResourceBudget,
}

impl VerifiedSegments {
    /// An empty set, so that every segment is read once after a reopen.
    pub(in crate::selection) fn new(memory: &ResourceBudget) -> Self {
        Self {
            entries: BTreeMap::new(),
            memory: memory.child(RETAINED_BYTES),
        }
    }

    /// The summary of exactly this segment, if nothing in it for `family`
    /// lies above `frontier`.
    pub(super) fn covered(&self, link: Link, family: u32, frontier: u64) -> Option<&Summary> {
        let (summary, _) = self.entries.get(&link.segment)?;
        (summary.link == link
            && summary
                .maxima
                .get(&family)
                .is_none_or(|&last| last <= frontier))
        .then_some(summary)
    }

    pub(super) fn retain(&mut self, summary: &Summary) {
        let bytes = 2 * size_of::<(u64, Summary, ResourceReservation)>()
            + 4 * summary.maxima.len() * size_of::<(u32, u64)>();
        if let Ok(charge) = self.memory.reserve(bytes, "verified WAL segment") {
            self.entries
                .insert(summary.link.segment, (summary.clone(), charge));
        }
    }

    /// Forget segments that the selection no longer names.
    pub(super) fn retire(&mut self, retired: u64) {
        self.entries.retain(|&segment, _| segment > retired);
    }
}
