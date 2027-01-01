//! Summaries of sealed segments that this writer's flush checks have scanned
//! in full. A segment is immutable, so a later check reads it again only if it
//! may hold a row that the check has to compare.

use crate::selection::wal::{Link, Summary};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use std::collections::BTreeMap;

/// Room for the summary of each segment that an idle family can retain before
/// history pressure flushes it. Without room, every later flush reads the
/// segment again. Only retained summaries are charged.
const RETAINED_BYTES: usize = 2 * 1024 * 1024;
/// A small WAL budget keeps its memory for appends and reads segments again.
const SMALL_RETAINED_BYTES: usize = 128 * 1024;
const WAL_SHARE: usize = 32;

pub(in crate::selection) struct VerifiedSegments {
    entries: BTreeMap<u64, (Summary, ResourceReservation)>,
    memory: ResourceBudget,
}

impl VerifiedSegments {
    /// An empty set, so that every segment is read once after a reopen.
    pub(in crate::selection) fn new(memory: &ResourceBudget) -> Self {
        Self {
            entries: BTreeMap::new(),
            memory: memory
                .child((memory.limit() / WAL_SHARE).clamp(SMALL_RETAINED_BYTES, RETAINED_BYTES)),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::selection::history::{Sealed, PRESSURE_PAGES};
    use crate::selection::MAX_ROOT_BYTES;

    fn summary(segment: u64) -> Summary {
        Summary {
            link: Link {
                segment,
                last_sequence: 3 * segment,
                digest: crate::selection::digest(&segment.to_be_bytes()),
            },
            maxima: BTreeMap::from([(0, 3 * segment - 1), (1, 3 * segment)]),
        }
    }

    #[test]
    fn should_remember_every_segment_when_history_pressure_has_not_started() {
        // Arrange: an idle family keeps every segment of a busy one.
        let entry = |segment| Sealed {
            end: 1 << 20,
            link: summary(segment).link,
            version: None,
        };
        let mut pages = usize::from(PRESSURE_PAGES) * MAX_ROOT_BYTES;
        let segments: Vec<u64> = (1..=10_000)
            .take_while(|&segment| {
                let length = rmp_serde::to_vec(&entry(segment)).unwrap().len();
                pages = pages.saturating_sub(length);
                pages > 0
            })
            .collect();
        let mut verified = VerifiedSegments::new(&ResourceBudget::new(64 * 1024 * 1024));

        // Act
        for &segment in &segments {
            verified.retain(&summary(segment));
        }

        // Assert
        let read_again = segments
            .iter()
            .filter(|&&segment| {
                verified
                    .covered(summary(segment).link, 0, u64::MAX)
                    .is_none()
            })
            .count();
        assert_eq!(read_again, 0, "of {} segments", segments.len());
    }
    #[test]
    fn should_leave_the_wal_its_memory_when_the_budget_is_small() {
        // Arrange
        let memory = ResourceBudget::new(8 * 1024 * 1024);
        let mut verified = VerifiedSegments::new(&memory);

        // Act
        for segment in 1..=5_000 {
            verified.retain(&summary(segment));
        }

        // Assert
        assert!(memory.used() <= memory.limit() / WAL_SHARE);
    }
}
