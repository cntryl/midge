//! Rebuild a memory-mode table without its dead keys (#1588).

use super::skiplist::rebuild::{DeadRows, Survey};
use super::SkipListMemtable;
use cntryl_midge_core::types::RangeTombstone;
use std::sync::atomic::Ordering;

/// A copy is worth its cost when it frees this fraction of the table.
const WORTHWHILE_DIVISOR: usize = 4;
/// Expiry alone starts at most one walk in this long.
const EXPIRY_RETRY_MILLIS: u64 = 1_000;

/// What the last walk found, so that a refused commit does not walk again
/// until something changed.
pub(super) struct LastWalk {
    size: usize,
    live_bytes: usize,
    horizon: u64,
    at_millis: u64,
    tombstone_bytes: usize,
    ranges: usize,
    dead_bytes: usize,
    pending_bytes: usize,
    expiring_bytes: usize,
    next_expiry: Option<u64>,
}

/// A walk that found enough to free: how large the copy will be.
pub struct RebuildPlan {
    horizon: u64,
    now_millis: u64,
    live_bytes: usize,
}

impl RebuildPlan {
    /// Bytes the copy occupies while the old table is still alive.
    #[must_use]
    pub fn live_bytes(&self) -> usize {
        self.live_bytes
    }
}

impl SkipListMemtable {
    /// Whether a copy without dead keys would free a worthwhile share of this
    /// table. Walks the table only when that may have changed since the last
    /// walk.
    ///
    /// `horizon` must not be newer than the start of any transaction that can
    /// still check for a conflict against this table.
    #[must_use]
    pub fn plan_rebuild(&self, horizon: u64, now_millis: u64) -> Option<RebuildPlan> {
        let size = self.size_bytes();
        let share = (size / WORTHWHILE_DIVISOR).max(1);
        let tombstone_bytes = self.skiplist.tombstone_bytes();
        let ranges = self.range_tombstone_count.load(Ordering::Acquire);
        let expiring_bytes = self.skiplist.expiring_bytes();
        let mut last = self.last_walk.lock();
        let may_pay = match last.as_ref() {
            None => {
                tombstone_bytes >= share
                    || ranges != 0
                    || self.skiplist.earliest_expiry() <= now_millis
            }
            Some(walk) => {
                let released = if horizon > walk.horizon {
                    walk.pending_bytes
                } else {
                    0
                };
                let added = tombstone_bytes.saturating_sub(walk.tombstone_bytes);
                let expired = walk.next_expiry.is_some_and(|expiry| expiry <= now_millis)
                    || expiring_bytes.saturating_sub(walk.expiring_bytes) >= share;
                ranges != walk.ranges
                    || walk
                        .dead_bytes
                        .saturating_add(released)
                        .saturating_add(added)
                        >= share
                    || (expired && now_millis >= walk.at_millis.saturating_add(EXPIRY_RETRY_MILLIS))
            }
        };
        if !may_pay {
            return None;
        }
        // The copy may have been refused for lack of memory. Until something
        // changes, the same copy is still the right one.
        if let Some(walk) = last.as_ref().filter(|walk| {
            walk.dead_bytes >= share
                && walk.size == size
                && walk.ranges == ranges
                && (walk.pending_bytes == 0 || walk.horizon == horizon)
                && walk.next_expiry.is_none_or(|expiry| expiry > now_millis)
        }) {
            return Some(RebuildPlan {
                horizon: walk.horizon,
                now_millis: walk.at_millis,
                live_bytes: walk.live_bytes,
            });
        }

        let covering = |key: &[u8]| self.max_covering_tombstone_seq(key, horizon);
        let Survey {
            mut live_bytes,
            mut pending_bytes,
            next_expiry,
        } = self.skiplist.survey(&DeadRows {
            horizon,
            now_millis,
            covering: &covering,
        });
        let mut newer_range = false;
        for range in self.range_tombstones.read().iter() {
            if range.seq > horizon {
                newer_range = true;
                live_bytes = live_bytes.saturating_add(retained_range_bytes(range));
            }
        }
        if newer_range {
            // It may cover any number of keys.
            pending_bytes = size;
        }
        let dead_bytes = size.saturating_sub(live_bytes);
        *last = Some(LastWalk {
            size,
            live_bytes,
            horizon,
            at_millis: now_millis,
            tombstone_bytes,
            ranges,
            dead_bytes,
            pending_bytes,
            expiring_bytes,
            next_expiry,
        });
        (dead_bytes >= share).then_some(RebuildPlan {
            horizon,
            now_millis,
            live_bytes,
        })
    }

    /// Copy every version a new reader or a conflict check can still need
    /// into a new table. This table is not changed, so a reader that holds it
    /// sees what it saw before.
    ///
    /// The table must be the only source of its keys, and must not have been
    /// written since `plan` was made.
    #[must_use]
    pub fn rebuild(&self, plan: &RebuildPlan) -> SkipListMemtable {
        let covering = |key: &[u8]| self.max_covering_tombstone_seq(key, plan.horizon);
        let dead = DeadRows {
            horizon: plan.horizon,
            now_millis: plan.now_millis,
            covering: &covering,
        };
        let mut encoded = crate::memtable::size_bound::FIXED_SST_BYTES;
        let skiplist = self.skiplist.rebuilt(&dead, |key, version| {
            encoded = encoded.saturating_add(crate::memtable::size_bound::point_bytes(
                key.len(),
                version.value_len(),
            ));
        });
        let kept: Vec<RangeTombstone> = {
            let ranges = self.range_tombstones.read();
            let mut kept = Vec::with_capacity(
                ranges
                    .iter()
                    .filter(|range| range.seq > plan.horizon)
                    .count(),
            );
            kept.extend(
                ranges
                    .iter()
                    .filter(|range| range.seq > plan.horizon)
                    .cloned(),
            );
            kept
        };
        let mut range_bytes = 0_usize;
        for range in &kept {
            range_bytes = range_bytes.saturating_add(retained_range_bytes(range));
            encoded = encoded.saturating_add(crate::memtable::size_bound::range_bytes(
                range.start.len(),
                range.end.len(),
            ));
        }
        let table = Self::with_skiplist(skiplist);
        table.size_bytes.store(range_bytes, Ordering::Relaxed);
        table.encoded_size_bound.store(encoded, Ordering::Release);
        table
            .range_tombstone_count
            .store(kept.len(), Ordering::Release);
        *table.range_tombstones.write() = kept;
        table
    }
}

fn retained_range_bytes(range: &RangeTombstone) -> usize {
    std::mem::size_of::<RangeTombstone>()
        .saturating_add(range.start.len())
        .saturating_add(range.end.len())
}

#[cfg(test)]
mod tests {
    use super::SkipListMemtable;
    use bytes::Bytes;

    fn put(table: &SkipListMemtable, key: &str, sequence: u64, expiration: Option<u64>) {
        table
            .put_bytes_with_seq(
                Bytes::copy_from_slice(key.as_bytes()),
                Bytes::from_static(b"value"),
                sequence,
                expiration,
            )
            .unwrap();
    }

    fn delete(table: &SkipListMemtable, key: &str, sequence: u64) {
        table
            .delete_bytes_with_seq(Bytes::copy_from_slice(key.as_bytes()), sequence)
            .unwrap();
    }

    fn versions(table: &SkipListMemtable) -> Vec<(Vec<u8>, u64)> {
        table
            .iter_all_with_meta()
            .into_iter()
            .map(|(key, _, sequence, _, _)| (key, sequence))
            .collect()
    }

    #[test]
    fn should_keep_only_needed_versions_when_a_table_is_rebuilt() {
        // Arrange: at a horizon above every write a delete, a covered row, an expired row and a
        // shadowed version are dead.
        let table = SkipListMemtable::with_version_reclamation();
        put(&table, "deleted", 1, None);
        delete(&table, "deleted", 2);
        put(&table, "covered", 3, None);
        table.delete_range_with_seq(b"cov", b"cow", 4).unwrap();
        put(&table, "expired", 5, Some(100));
        put(&table, "live", 6, Some(900));
        put(&table, "live", 7, None);
        put(&table, "newer", 8, None);
        for index in 0..200_u64 {
            delete(&table, &format!("gone-{index:03}"), 1_000 + index);
        }
        let before = table.size_bytes();

        // Act
        let plan = table.plan_rebuild(2_000, 500).expect("mostly dead");
        let rebuilt = table.rebuild(&plan);

        // Assert
        assert_eq!(rebuilt.size_bytes(), plan.live_bytes());
        assert!(rebuilt.size_bytes() < before);
        assert_eq!(table.size_bytes(), before, "the source is not changed");
        assert_eq!(
            versions(&rebuilt),
            vec![(b"live".to_vec(), 7), (b"newer".to_vec(), 8)]
        );
    }

    #[test]
    fn should_keep_versions_above_the_horizon_when_a_table_is_rebuilt() {
        // Arrange
        let table = SkipListMemtable::with_version_reclamation();
        for index in 0..100_u64 {
            delete(&table, &format!("gone-{index:03}"), index + 1);
        }
        put(&table, "key", 101, None);
        delete(&table, "key", 102);
        table.delete_range_with_seq(b"a", b"b", 103).unwrap();

        // Act
        let plan = table.plan_rebuild(101, 0).expect("mostly dead");
        let rebuilt = table.rebuild(&plan);

        // Assert
        assert_eq!(
            versions(&rebuilt),
            vec![(b"key".to_vec(), 102), (b"key".to_vec(), 101)]
        );
        assert_eq!(
            rebuilt.max_covering_tombstone_seq(b"a", u64::MAX),
            Some(103)
        );
        assert_eq!(rebuilt.size_bytes(), plan.live_bytes());
    }

    #[test]
    fn should_rebuild_again_when_a_row_kept_above_the_horizon_expires_later() {
        // Arrange: a reader holds the horizon below every expiring row.
        let table = SkipListMemtable::with_version_reclamation();
        delete(&table, &"d".repeat(4_096), 1);
        for index in 0..100_u64 {
            put(&table, &format!("ttl-{index:03}"), index + 2, Some(5_000));
        }
        let held = table.plan_rebuild(1, 0);

        // Act
        let after = table.plan_rebuild(200, 10_000);

        // Assert
        assert!(held.is_none());
        assert!(after.is_some());
    }

    #[test]
    fn should_reuse_the_plan_when_nothing_changed_since_its_copy_was_refused() {
        // Arrange: a mostly dead table whose first plan is never used.
        let table = SkipListMemtable::with_version_reclamation();
        for index in 0..100_u64 {
            delete(&table, &format!("gone-{index:03}"), index + 1);
        }
        put(&table, "live", 101, None);
        let first = table.plan_rebuild(101, 0).expect("mostly dead");
        let walked = table.scan_nodes_visited();

        // Act
        let again = table.plan_rebuild(200, 10).expect("still mostly dead");
        let walked_again = table.scan_nodes_visited();
        put(&table, "newer", 201, None);
        let after_a_write = table.plan_rebuild(201, 10).expect("still mostly dead");

        // Assert: a write makes the old plan useless.
        assert_eq!(again.live_bytes(), first.live_bytes());
        assert_eq!(walked_again, walked);
        assert!(after_a_write.live_bytes() > first.live_bytes());
        assert_eq!(
            table.rebuild(&after_a_write).size_bytes(),
            after_a_write.live_bytes()
        );
    }

    #[test]
    fn should_not_walk_again_when_nothing_changed_since_a_fruitless_walk() {
        // Arrange: one range delete of nothing among live rows.
        let table = SkipListMemtable::with_version_reclamation();
        for index in 0..100_u64 {
            put(&table, &format!("live-{index:03}"), index + 1, None);
        }
        table.delete_range_with_seq(b"x", b"y", 101).unwrap();
        assert!(table.plan_rebuild(101, 0).is_none());
        let walked = table.scan_nodes_visited();

        // Act
        let again = table.plan_rebuild(101, 0);
        let later = table.plan_rebuild(200, 10_000);

        // Assert
        assert!(again.is_none() && later.is_none());
        assert_eq!(table.scan_nodes_visited(), walked);
    }
}
