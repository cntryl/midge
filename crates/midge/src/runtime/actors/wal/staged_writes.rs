//! Sequenced writes admitted before their memtable publication.
//!
//! This is the shared validation view for a coalesced group and, when enabled,
//! earlier in-flight groups. It retains Bytes handles, never copies key/value
//! payloads, and records only successfully prepared units in sequence order.

use super::covering_writes::{CoveringWrites, Latest};
use super::{PreparedTransactionAppend, TransactionApplyOp};
use bytes::Bytes;

enum StagedPoint {
    Put { expiration: Option<u64> },
    Delete,
}

#[derive(Default)]
pub(crate) struct StagedWriteOverlay {
    writes: CoveringWrites<Bytes, StagedPoint>,
    /// How many of the group's prepared units are in `mutations`.
    recorded: usize,
}

impl StagedWriteOverlay {
    /// Take in the earlier members of a group, before the next one validates
    /// against them. A member that checks nothing needs none of this, so a
    /// group of blind writes never builds it.
    pub(crate) fn cover(&mut self, earlier: &[PreparedTransactionAppend]) {
        for prepared in &earlier[self.recorded..] {
            self.record_ops(&prepared.apply_ops);
        }
        self.recorded = earlier.len();
    }

    fn record_ops(&mut self, apply_ops: &[TransactionApplyOp]) {
        for op in apply_ops {
            match op {
                TransactionApplyOp::Put {
                    cf_id,
                    key,
                    sequence,
                    expiration,
                    ..
                } => self.writes.point(
                    *cf_id,
                    key.clone(),
                    *sequence,
                    StagedPoint::Put {
                        expiration: *expiration,
                    },
                ),
                TransactionApplyOp::Delete {
                    cf_id,
                    key,
                    sequence,
                } => self
                    .writes
                    .point(*cf_id, key.clone(), *sequence, StagedPoint::Delete),
                TransactionApplyOp::DeleteRange {
                    cf_id,
                    start_key,
                    end_key,
                    sequence,
                } => self
                    .writes
                    .range(*cf_id, start_key.clone(), end_key.clone(), *sequence),
            }
        }
    }

    pub(super) fn latest_key_sequence(&self, cf_id: u32, key: &[u8]) -> Option<u64> {
        self.writes.latest(cf_id, key).map(|latest| latest.order())
    }

    pub(super) fn latest_range_sequence(
        &self,
        cf_id: u32,
        start: &[u8],
        end: &[u8],
    ) -> Option<u64> {
        self.writes.latest_in_range(cf_id, start, end)
    }

    pub(super) fn key_exists(&self, cf_id: u32, key: &[u8], read_time_millis: u64) -> Option<bool> {
        Some(match self.writes.latest(cf_id, key)? {
            Latest::Point {
                value: StagedPoint::Put { expiration },
                ..
            } => !cntryl_midge_core::common::time::is_expired_at(*expiration, read_time_millis),
            Latest::Point {
                value: StagedPoint::Delete,
                ..
            }
            | Latest::Range { .. } => false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::covering_writes::visits;
    use super::*;
    use bytes::Bytes;
    use cntryl_midge_core::common::MidgeResult;
    use proptest::prelude::*;

    fn generated_ops(encoded: &[(u8, u32, u8, u8, u8)]) -> Vec<TransactionApplyOp> {
        encoded
            .iter()
            .enumerate()
            .map(|(index, (kind, cf_id, first, second, ttl))| {
                let sequence = u64::try_from(index).unwrap() + 2;
                let key = Bytes::copy_from_slice(&[*first]);
                match kind {
                    0 => TransactionApplyOp::Put {
                        op: cntryl_midge_durability::wal::WalOpKind::Put,
                        cf_id: *cf_id,
                        key,
                        value: Bytes::copy_from_slice(&[u8::try_from(index).unwrap_or(u8::MAX)]),
                        expiration: match ttl {
                            0 => None,
                            1 => Some(10),
                            2 => Some(20),
                            _ => Some(30),
                        },
                        sequence,
                    },
                    1 => TransactionApplyOp::Delete {
                        cf_id: *cf_id,
                        key,
                        sequence,
                    },
                    _ => {
                        let start = (*first).min(*second);
                        let end = (*first).max(*second).max(start.saturating_add(1));
                        TransactionApplyOp::DeleteRange {
                            cf_id: *cf_id,
                            start_key: Bytes::copy_from_slice(&[start]),
                            end_key: Bytes::copy_from_slice(&[end]),
                            sequence,
                        }
                    }
                }
            })
            .collect()
    }

    fn apply_to_memtables(
        memtables: &[cntryl_midge_table::memtable::SkipListMemtable; 2],
        ops: &[TransactionApplyOp],
    ) -> MidgeResult<()> {
        for op in ops {
            match op {
                TransactionApplyOp::Put {
                    cf_id,
                    key,
                    value,
                    expiration,
                    sequence,
                    ..
                } => memtables[*cf_id as usize].put_bytes_with_seq(
                    key.clone(),
                    value.clone(),
                    *sequence,
                    *expiration,
                )?,
                TransactionApplyOp::Delete {
                    cf_id,
                    key,
                    sequence,
                } => memtables[*cf_id as usize].delete_bytes_with_seq(key.clone(), *sequence)?,
                TransactionApplyOp::DeleteRange {
                    cf_id,
                    start_key,
                    end_key,
                    sequence,
                } => memtables[*cf_id as usize]
                    .delete_range_with_seq(start_key, end_key, *sequence)?,
            }
        }
        Ok(())
    }

    fn state_sequence(state: &cntryl_midge_core::types::KeyState) -> Option<u64> {
        match state {
            cntryl_midge_core::types::KeyState::Absent => None,
            cntryl_midge_core::types::KeyState::Tombstone(sequence)
            | cntryl_midge_core::types::KeyState::Value(_, sequence, _, _) => Some(*sequence),
        }
    }

    fn assert_overlay_matches_memtables(
        overlay: &StagedWriteOverlay,
        memtables: &[cntryl_midge_table::memtable::SkipListMemtable; 2],
    ) -> MidgeResult<()> {
        for (cf_id, memtable) in (0u32..).zip(memtables.iter()) {
            let ranges = memtable.range_tombstones_at(u64::MAX);
            for key in 0u8..=8 {
                let key = [key];
                let point = memtable.get_key_state_at_with_time(&key, u64::MAX, 25)?;
                let range_sequence = ranges
                    .iter()
                    .filter(|range| range.covers(&key))
                    .map(|range| range.seq)
                    .max();
                let expected_sequence = state_sequence(&point)
                    .into_iter()
                    .chain(range_sequence)
                    .max();
                assert_eq!(overlay.latest_key_sequence(cf_id, &key), expected_sequence);
                for read_time in [0, 10, 25, 100] {
                    let point = memtable.get_key_state_at_with_time(&key, u64::MAX, read_time)?;
                    let covered = ranges
                        .iter()
                        .filter(|range| range.covers(&key))
                        .map(|range| range.seq)
                        .max();
                    let exists = match (point, covered) {
                        (
                            cntryl_midge_core::types::KeyState::Value(_, sequence, _, _),
                            Some(range_seq),
                        ) => sequence > range_seq,
                        (cntryl_midge_core::types::KeyState::Value(_, _, _, _), None) => true,
                        _ => false,
                    };
                    assert_eq!(
                        overlay.key_exists(cf_id, &key, read_time).unwrap_or(false),
                        exists
                    );
                }
            }
            for start in 0u8..8 {
                for end in start + 1..=8 {
                    let point_sequence = memtable
                        .range_state_at_with_time(Some(&[start]), Some(&[end]), u64::MAX, 25)
                        .into_iter()
                        .filter_map(|(_, state)| state_sequence(&state))
                        .max();
                    let range_sequence = ranges
                        .iter()
                        .filter(|range| {
                            [start].as_slice() < range.end.as_slice()
                                && range.start.as_slice() < [end].as_slice()
                        })
                        .map(|range| range.seq)
                        .max();
                    assert_eq!(
                        overlay.latest_range_sequence(cf_id, &[start], &[end]),
                        point_sequence.into_iter().chain(range_sequence).max()
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn should_visit_few_staged_writes_when_looking_up_a_key_behind_many_points() {
        // Arrange
        let ops = (0..512_u64)
            .map(|row| TransactionApplyOp::Delete {
                cf_id: 0,
                key: Bytes::from(format!("point-{row:04}")),
                sequence: row + 1,
            })
            .collect::<Vec<_>>();
        let mut overlay = StagedWriteOverlay::default();
        overlay.record_ops(&ops);
        visits::take();

        // Act
        let sequence = overlay.latest_key_sequence(0, b"point-0000");

        // Assert
        let visited = visits::take();
        assert_eq!(sequence, Some(1));
        assert!(visited <= 2, "{visited} staged writes visited");
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

        #[test]
        fn should_match_memtable_after_apply_given_generated_point_and_range_mutations(
            encoded in prop::collection::vec((0u8..3, 0u32..2, 0u8..8, 0u8..8, 0u8..4), 1..32)
        ) {
            // Arrange
            let ops = generated_ops(&encoded);
            let mut overlay = StagedWriteOverlay::default();
            overlay.record_ops(&ops);
            let memtables = [
                cntryl_midge_table::memtable::SkipListMemtable::new(),
                cntryl_midge_table::memtable::SkipListMemtable::new(),
            ];

            // Act
            apply_to_memtables(&memtables, &ops).unwrap();

            // Assert
            assert_overlay_matches_memtables(&overlay, &memtables).unwrap();
        }
    }
}
