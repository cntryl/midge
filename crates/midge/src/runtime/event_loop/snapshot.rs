use super::{EventLoop, HandleOutcome};
use crate::runtime::RuntimeResponse;
use std::sync::Arc;

pub(super) struct SnapshotCoordinator;

impl EventLoop {
    pub(super) fn reclaim_in_memory_versions(&mut self) {
        if self.state.total_memtable_bytes < self.state.total_memtable_hard_limit()
            && !self.state.memtable_admission_blocked
        {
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
        if freed != 0 {
            self.state.memtable_admission_blocked = false;
            self.state.total_memtable_bytes = self.state.total_memtable_bytes.saturating_sub(freed);
            for &family in self.state.column_families.keys() {
                self.publish_write_pressure(family);
            }
            self.wake_write_stall_waiters();
        }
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
