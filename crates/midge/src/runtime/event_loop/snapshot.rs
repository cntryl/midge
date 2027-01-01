use super::{EventLoop, HandleOutcome};
use crate::runtime::RuntimeResponse;
use std::sync::Arc;

pub(super) struct SnapshotCoordinator;

impl EventLoop {
    /// Give back memtable memory that an in-memory database, which never
    /// flushes, would otherwise keep: first superseded versions in place, then,
    /// if that was not enough, dead keys by rebuilding the memtable.
    pub(super) fn reclaim_in_memory_versions(&mut self) {
        // A group in flight holds the memtable that it will apply into.
        if !self.memtable_memory_short() || self.wal_group_in_flight() {
            return;
        }
        let published = self
            .authority
            .snapshot_cache
            .as_ref()
            .map_or(self.state.applied_sequence, |cache| {
                cache.applied_sequence()
            });
        let Some(horizon) = self.state.snapshot_pins.try_reclamation_horizon(published) else {
            return;
        };
        let freed = self
            .state
            .column_families
            .values()
            .map(|family| family.memtable.reclaim_versions(horizon))
            .sum::<usize>();
        self.state.total_memtable_bytes = self.state.total_memtable_bytes.saturating_sub(freed);
        let rebuilt = self.memtable_memory_short() && self.rebuild_memtables(horizon);
        if freed != 0 || rebuilt {
            self.state.memtable_admission_blocked = false;
            for &family in self.state.column_families.keys() {
                self.publish_write_pressure(family);
            }
            self.wake_write_stall_waiters();
        }
    }

    fn memtable_memory_short(&self) -> bool {
        self.state.total_memtable_bytes >= self.state.total_memtable_hard_limit()
            || self.state.memtable_admission_blocked
    }

    /// Replace each memtable that is worth it with a copy of the rows that a
    /// new reader or a conflict check can still need. Readers that hold the old
    /// one keep it unchanged, charged as a retired generation.
    fn rebuild_memtables(&mut self, horizon: u64) -> bool {
        let families: Vec<u32> = self.state.column_families.keys().copied().collect();
        let mut rebuilt = false;
        for cf_id in families {
            rebuilt |= self.rebuild_memtable(cf_id, horizon);
        }
        rebuilt
    }

    fn rebuild_memtable(&mut self, cf_id: u32, horizon: u64) -> bool {
        let now_millis = self.state.observed_time_millis();
        let memory = self.state.memory.clone();
        let Some(family) = self.state.column_families.get_mut(&cf_id) else {
            return false;
        };
        // A dropped key must have no older version in another source.
        if !family.immutable_memtables.is_empty() || family.partially_applied_commit().is_some() {
            return false;
        }
        let started = std::time::Instant::now();
        let Some(plan) = family.memtable.plan_rebuild(horizon, now_millis) else {
            return false;
        };
        // The copy and the table it replaces are both alive, so charge the copy
        // before building it.
        let charge = match memory
            .as_ref()
            .map(|memory| memory.reserve_rebuilt_memtable(plan.live_bytes()))
            .transpose()
        {
            Ok(charge) => charge,
            Err(error) => {
                // Retried on every pass while memory is short, so not a warning.
                tracing::debug!(cf_id, %error, "no memory to rebuild the memtable");
                return false;
            }
        };
        let copy = family.memtable.rebuild(&plan);
        if let Some(charge) = charge {
            copy.retain_applied_memory(charge);
        }
        let copied = copy.size_bytes();
        let old = std::mem::replace(&mut family.memtable, Arc::new(copy));
        family.reclaimed_floor = horizon;
        let replaced = old.size_bytes();
        self.state.total_memtable_bytes = self
            .state
            .total_memtable_bytes
            .saturating_sub(replaced)
            .saturating_add(copied);
        // Publish first: only readers still holding the old table count.
        self.publish_snapshots_for(&[cf_id]);
        self.state.charge_retired_memtable(&old);
        tracing::debug!(
            cf_id,
            replaced,
            copied,
            elapsed = ?started.elapsed(),
            "rebuilt the memtable without dead keys"
        );
        true
    }
}

impl SnapshotCoordinator {
    #[cfg(test)]
    pub(super) fn capture(
        event_loop: &mut EventLoop,
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        _sequence: u64,
    ) -> HandleOutcome {
        if let Some(snapshot) = event_loop.create_read_snapshot(cf_id) {
            event_loop.respond(
                request_id,
                RuntimeResponse::ReadSnapshot {
                    request_id,
                    snapshot: Arc::new(snapshot),
                },
            );
        } else {
            event_loop.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: cntryl_midge_core::common::MidgeError::Internal(format!(
                        "Column family {cf_id} not found"
                    )),
                },
            );
        }
        HandleOutcome::Continue
    }

    pub(super) fn begin_transaction(
        event_loop: &mut EventLoop,
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> HandleOutcome {
        let start_sequence = event_loop.state.applied_sequence;
        let snapshot = event_loop.create_read_snapshot(cf_id).map(Arc::new);
        event_loop.respond(
            request_id,
            RuntimeResponse::BeginTransactionResult {
                request_id,
                start_sequence,
                snapshot,
            },
        );
        HandleOutcome::Continue
    }

    #[cfg(test)]
    pub(super) fn register(
        event_loop: &mut EventLoop,
        request_id: u64,
        snapshot_id: u64,
        sequence: u64,
        pinned_sst_names: Vec<String>,
    ) -> HandleOutcome {
        let inserted = event_loop
            .state
            .register_snapshot(snapshot_id, sequence, pinned_sst_names);
        if inserted {
            event_loop.respond(request_id, RuntimeResponse::Ok { request_id });
        } else {
            event_loop.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: cntryl_midge_core::common::MidgeError::InvalidArgument(format!(
                        "snapshot {snapshot_id} is already registered"
                    )),
                },
            );
        }
        HandleOutcome::Continue
    }

    #[cfg(test)]
    pub(super) fn unregister(event_loop: &mut EventLoop, snapshot_id: u64) -> HandleOutcome {
        event_loop.state.unregister_snapshot(snapshot_id);
        HandleOutcome::Continue
    }
}
