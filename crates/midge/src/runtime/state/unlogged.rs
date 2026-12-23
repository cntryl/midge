//! Commits that skipped the WAL and that no published flush covers yet.
//!
//! The cloud frontier counts WAL records. A `best_effort()` commit has none, so
//! the frontier can pass its sequence although the commit is only in memory.
//! Such a commit reaches the cloud with the flush of its memtable, and this
//! record says which commits still wait for that.

use super::RuntimeState;
use cntryl_midge_core::types::ColumnFamilyId;
use std::collections::VecDeque;
use std::ops::RangeInclusive;

/// Sequence ranges of the commits without a WAL record in one memtable.
///
/// The record belongs to the memtable: a freeze hands it to the flush, and it
/// goes away with the memtable once that flush is published. A dropped family
/// takes its records along. Nothing is persisted, because a restart loses these
/// commits together with their memtable.
#[derive(Debug, Clone, Default)]
pub(crate) struct UnloggedCommits {
    /// Disjoint and ascending.
    ranges: VecDeque<RangeInclusive<u64>>,
}

impl UnloggedCommits {
    /// More ranges than this are joined, oldest first. A joined range also
    /// covers the logged commits in between, which then count as not durable
    /// until the flush. That is the safe direction.
    const MAX_RANGES: usize = 4096;

    fn record(&mut self, commit: RangeInclusive<u64>) {
        if let Some(last) = self.ranges.back_mut() {
            if *commit.start() <= last.end().saturating_add(1) {
                let end = *commit.end().max(last.end());
                *last = *last.start()..=end;
                return;
            }
        }
        self.ranges.push_back(commit);
        if self.ranges.len() > Self::MAX_RANGES {
            if let (Some(first), Some(second)) = (self.ranges.pop_front(), self.ranges.front_mut())
            {
                *second = *first.start()..=*second.end();
            }
        }
    }

    fn contains(&self, sequence: u64) -> bool {
        let index = self.ranges.partition_point(|range| *range.end() < sequence);
        self.ranges
            .get(index)
            .is_some_and(|range| range.contains(&sequence))
    }

    fn any_through(&self, sequence: u64) -> bool {
        self.ranges
            .front()
            .is_some_and(|range| *range.start() <= sequence)
    }
}

impl RuntimeState {
    /// Record a commit that is about to reach the active memtable of `cf_id`
    /// without a WAL record.
    pub(crate) fn record_unlogged_commit(
        &mut self,
        cf_id: ColumnFamilyId,
        commit: RangeInclusive<u64>,
    ) {
        if let Some(family) = self.column_families.get_mut(&cf_id) {
            family.unlogged.record(commit);
        }
    }

    /// Whether `sequence` belongs to a commit of any family that skipped the
    /// WAL and that no published flush covers yet.
    pub(crate) fn awaits_flush_for_durability(&self, sequence: u64) -> bool {
        self.column_families.keys().any(|cf_id| {
            self.unflushed_unlogged(*cf_id)
                .any(|it| it.contains(sequence))
        })
    }

    /// Whether `cf_id` holds a commit at or below `sequence` that skipped the
    /// WAL and that no published flush covers yet.
    pub(crate) fn family_awaits_flush_for_durability(
        &self,
        cf_id: ColumnFamilyId,
        sequence: u64,
    ) -> bool {
        self.unflushed_unlogged(cf_id)
            .any(|commits| commits.any_through(sequence))
    }

    fn unflushed_unlogged(&self, cf_id: ColumnFamilyId) -> impl Iterator<Item = &UnloggedCommits> {
        self.column_families
            .get(&cf_id)
            .into_iter()
            .flat_map(|family| {
                family
                    .immutable_flushes
                    .iter()
                    .map(|flush| flush.unlogged.as_ref())
                    .chain(std::iter::once(&family.unlogged))
            })
    }
}

#[cfg(test)]
mod tests {
    use super::{RuntimeState, UnloggedCommits};
    use std::sync::Arc;

    #[test]
    fn should_report_only_unlogged_sequences_when_logged_commits_lie_between() {
        // Arrange
        let mut commits = UnloggedCommits::default();

        // Act: 1 to 3 and 4 to 6 follow each other, 7 to 9 is logged.
        commits.record(1..=3);
        commits.record(4..=6);
        commits.record(10..=12);

        // Assert
        assert_eq!(commits.ranges.len(), 2, "adjacent commits share a range");
        let held = (0..=13).filter(|sequence| commits.contains(*sequence));
        assert_eq!(held.collect::<Vec<_>>(), [1, 2, 3, 4, 5, 6, 10, 11, 12]);
        assert!(!commits.any_through(0));
        assert!(commits.any_through(1) && commits.any_through(8));
    }

    #[test]
    fn should_keep_every_unlogged_sequence_when_the_record_is_full() {
        // Arrange
        let mut commits = UnloggedCommits::default();
        let count = u64::try_from(UnloggedCommits::MAX_RANGES).expect("small") + 100;

        // Act: every second commit is logged.
        for index in 0..count {
            commits.record(index * 10..=index * 10 + 2);
        }

        // Assert
        assert_eq!(commits.ranges.len(), UnloggedCommits::MAX_RANGES);
        assert!((0..count).all(|index| commits.contains(index * 10 + 1)));
        assert!(
            !commits.contains((count - 1) * 10 - 5),
            "only the oldest ranges are joined"
        );
    }

    #[test]
    fn should_keep_unlogged_commits_until_their_own_memtable_is_flushed() {
        // Arrange: one frozen memtable, then one more commit.
        let mut state = RuntimeState::new("/tmp/unlogged-commits".into(), true);
        state.record_unlogged_commit(0, 1..=3);
        let frozen = Arc::clone(&state.get_cf(0).expect("default family").memtable);
        state
            .track_new_immutable_flush(0, Arc::clone(&frozen), 3)
            .expect("track the frozen memtable");
        state.record_unlogged_commit(0, 4..=6);

        // Act
        let while_frozen = (
            state.awaits_flush_for_durability(2),
            state.awaits_flush_for_durability(5),
        );
        state.complete_immutable_flush(0, &frozen);

        // Assert
        assert_eq!(while_frozen, (true, true));
        assert!(!state.awaits_flush_for_durability(2), "the flush covers it");
        assert!(state.awaits_flush_for_durability(5), "a later memtable");
        assert!(!state.family_awaits_flush_for_durability(0, 3));
        assert!(state.family_awaits_flush_for_durability(0, 4));
        assert!(!state.family_awaits_flush_for_durability(9, 4));
    }
}
