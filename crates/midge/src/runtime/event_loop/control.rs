use super::EventLoop;
#[cfg(test)]
use super::HandleOutcome;
use crate::runtime::RuntimeResponse;

#[cfg(test)]
pub(super) struct RuntimeConfigUpdate {
    pub request_id: u64,
    pub memtable_size_limit: Option<usize>,
    pub memtable_flush_threshold: Option<usize>,
    pub enable_compaction: Option<bool>,
    pub l0_compaction_trigger: Option<usize>,
    pub wal_durability_policy: Option<cntryl_midge_durability::wal::DurabilityPolicy>,
    pub wal_batch_config: Option<cntryl_midge_durability::wal::policy::BatchConfig>,
}

impl EventLoop {
    #[cfg(test)]
    pub(super) fn handle_noop(&self, request_id: u64) {
        self.respond(request_id, RuntimeResponse::Ok { request_id });
    }

    #[cfg(test)]
    pub(super) fn handle_startup_ping(&self, request_id: u64) {
        self.respond(request_id, RuntimeResponse::Ok { request_id });
    }

    /// The write pressure that refuses writes to `cf_id` before they are
    /// submitted, after giving back what can be given back now.
    pub(super) fn ingest_pressure(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> cntryl_midge_core::common::MidgeResult<u8> {
        if self.state.is_memory_mode() && !self.wal_group_in_flight() {
            self.reclaim_in_memory_versions();
        }
        let mut pressure_mask = self.write_pressure_mask(cf_id);
        // Ingest probes can arrive before the next background pass. Settle
        // already delivered receipts through the ordinary ownership checks
        // before rejecting a write for a generation that may have retired.
        if pressure_mask & crate::runtime::write_admission::PRESSURE_MEMORY != 0
            && self.state.wal.cloud_owner().is_some()
            && !self.wal_group_in_flight()
            && !self.publication.verification_barrier.is_active()
            && (!self.pipeline.flush_worker_result_rx.is_empty()
                || !self.pipeline.deferred_flush_results.is_empty())
        {
            self.drain_flush_worker_results();
            self.check_lease_health()?;
            pressure_mask = self.write_pressure_mask(cf_id);
        }
        Ok(pressure_mask)
    }

    pub(super) fn handle_check_write_stall(
        &mut self,
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) {
        if let Err(error) = self.check_lease_health() {
            self.respond(request_id, RuntimeResponse::Error { request_id, error });
            return;
        }
        let pressure_mask = match self.ingest_pressure(cf_id) {
            Ok(pressure_mask) => pressure_mask,
            Err(error) => {
                self.respond(request_id, RuntimeResponse::Error { request_id, error });
                return;
            }
        };
        self.respond(
            request_id,
            RuntimeResponse::WriteStallStatus {
                request_id,
                pressure_mask,
            },
        );
    }

    pub(super) fn handle_wait_for_write_stall_clear(
        &mut self,
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) {
        if let Err(error) = self.check_lease_health() {
            self.respond(request_id, RuntimeResponse::Error { request_id, error });
            return;
        }
        if self.should_stall_writes(cf_id) {
            self.pipeline
                .write_stall_waiters
                .register(request_id, cf_id);
        } else {
            self.respond(request_id, RuntimeResponse::Ok { request_id });
        }

        self.drain_auto_flush_memtables();
    }

    pub(super) fn handle_cancel_wait_for_write_stall_clear(&mut self, wait_request_id: u64) {
        self.pipeline.write_stall_waiters.cancel(wait_request_id);
    }

    pub(super) fn handle_get_read_amp_metrics(&self, request_id: u64) {
        let metrics = self.state.diagnostics.read_amp_metrics();
        self.respond(
            request_id,
            RuntimeResponse::ReadAmpMetricsSnapshot {
                request_id,
                snapshot: cntryl_midge_core::types::ReadAmpMetricsSnapshot {
                    reads_total: metrics.reads_total(),
                    ssts_touched_total: metrics.ssts_touched_total(),
                    l0_ssts_touched_total: metrics.l0_ssts_touched_total(),
                    blocks_read_total: metrics.blocks_read_total(),
                    avg_ssts_per_read: metrics.avg_ssts_per_read(),
                    avg_l0_ssts_per_read: metrics.avg_l0_ssts_per_read(),
                    avg_blocks_per_read: metrics.avg_blocks_per_read(),
                    l0_overlap_rate: metrics.l0_overlap_rate(),
                    sst_budget_violation_rate: metrics.sst_budget_violation_rate(),
                    block_budget_violation_rate: metrics.block_budget_violation_rate(),
                },
            },
        );
    }

    pub(super) fn handle_get_recovery_metrics(&self, request_id: u64) {
        self.respond(
            request_id,
            RuntimeResponse::RecoveryMetricsSnapshot {
                request_id,
                snapshot: cntryl_midge_core::types::RecoveryMetricsSnapshot {
                    wal_recovery_records_replayed: self
                        .state
                        .recovery_stats
                        .wal_recovery_records_replayed,
                    wal_recovery_bytes_replayed: self
                        .state
                        .recovery_stats
                        .wal_recovery_bytes_replayed,
                    intent_log_replay_runs: self.state.recovery_stats.intent_log_replay_runs,
                    intent_log_entries_replayed: self
                        .state
                        .recovery_stats
                        .intent_log_entries_replayed,
                },
            },
        );
    }

    pub(super) fn handle_get_runtime_metrics(&self, request_id: u64) {
        cntryl_midge_core::failpoints::fail_point!(
            "midge::runtime::before_get_runtime_metrics_response"
        );
        let mut snapshot = self.state.runtime_metrics_snapshot();
        let read_path = self.state.diagnostics.snapshot();
        snapshot.pending_cloud_uploads = self.pipeline.durability.inflight_segments();
        // Admission keeps this estimate only while a limit needs it.
        snapshot.estimated_pending_compaction_bytes = self.estimated_pending_compaction_bytes();
        snapshot.durability_waiters_fanned_out_total =
            self.pipeline.durability.waiters_fanned_out();
        snapshot.abandoned_runtime_requests_total = self.routing.router.abandoned_requests_total();
        snapshot.late_runtime_responses_total = self.routing.router.late_responses_total();
        snapshot.sst_bloom_rejects_total = read_path.bloom_rejects;
        snapshot.sst_bloom_checks_total = read_path.bloom_checks;
        snapshot.sst_data_blocks_read_total = read_path.data_blocks_read;
        snapshot.remote_range_requests_total = read_path.remote_range_requests_total;
        snapshot.remote_range_bytes_total = read_path.remote_range_bytes_total;
        snapshot.remote_range_failures_total = read_path.remote_range_failures_total;
        snapshot.remote_range_latency_ns_total = read_path.remote_range_latency_ns_total;
        snapshot.remote_range_latency_ns_max = read_path.remote_range_latency_ns_max;
        let budget = self
            .actors
            .wal_actor
            .storage_budget()
            .map(cntryl_midge_storage::LocalStorageBudget::budget_snapshot);
        if let Some(budget) = budget {
            snapshot.hybrid_max_local_bytes = budget.max_local_bytes;
            snapshot.hybrid_total_committed_bytes = budget.total_committed_bytes;
            snapshot.hybrid_free_bytes = budget.free_bytes;
            snapshot.hybrid_usage_percent = budget.usage_percent;
            snapshot.hybrid_pending_evictions = budget.pending_evictions;
            snapshot.local_storage = Some(budget);
        }
        self.respond(
            request_id,
            RuntimeResponse::RuntimeMetricsSnapshot {
                request_id,
                snapshot: Box::new(snapshot),
            },
        );
    }

    pub(super) fn handle_get_storage_layout(&self, request_id: u64) {
        self.respond(
            request_id,
            RuntimeResponse::StorageLayoutSnapshot {
                request_id,
                snapshot: self.state.storage_layout_snapshot(),
            },
        );
    }

    #[cfg(test)]
    pub(super) fn handle_set_runtime_config(
        &mut self,
        update: &RuntimeConfigUpdate,
    ) -> HandleOutcome {
        let candidate_memtable_size_limit = update
            .memtable_size_limit
            .unwrap_or(self.state.limits.memtable_size_limit);
        let candidate_memtable_flush_threshold = update
            .memtable_flush_threshold
            .unwrap_or(self.state.limits.memtable_flush_threshold);
        if let Err(error) = crate::config::validate_memtable_limits(
            candidate_memtable_size_limit,
            candidate_memtable_flush_threshold,
        ) {
            self.respond(
                update.request_id,
                RuntimeResponse::Error {
                    request_id: update.request_id,
                    error,
                },
            );
            return HandleOutcome::Continue;
        }

        let candidate_wal_policy = update
            .wal_durability_policy
            .unwrap_or(self.actors.wal_actor.durability_policy());
        // The durability coordinator keys waiters by generation in local
        // modes and by segment id in `CloudAsync`. Switching between the two
        // at runtime would let the actor and coordinator disagree about what
        // a generation means. Reject the complete update before mutating any
        // runtime field so `SetRuntimeConfig` remains atomic.
        let switches_cloud_mode = matches!(
            candidate_wal_policy,
            cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync
        ) != self.actors.wal_actor.is_cloud_async();
        if switches_cloud_mode {
            self.respond(
                update.request_id,
                RuntimeResponse::Error {
                    request_id: update.request_id,
                    error: cntryl_midge_core::common::MidgeError::InvalidArgument(format!(
                        "cannot switch WAL durability policy to {candidate_wal_policy:?} at runtime; cloud-backed and local modes key durability generations differently"
                    )),
                },
            );
            return HandleOutcome::Continue;
        }

        if let Some(ms) = update.memtable_size_limit {
            self.state.limits.memtable_size_limit = ms;
        }
        if let Some(th) = update.memtable_flush_threshold {
            self.state.limits.memtable_flush_threshold = th;
        }
        if let Some(ec) = update.enable_compaction {
            self.state.set_compaction_enabled(ec);
        }
        if let Some(trigger) = update.l0_compaction_trigger {
            let trigger = trigger.max(1);
            self.state.limits.l0_compaction_trigger = trigger;
            self.actors
                .compaction_actor
                .set_l0_file_count_threshold(trigger);
        }

        self.wake_write_stall_waiters();

        if update.wal_durability_policy.is_some() || update.wal_batch_config.is_some() {
            let batch_cfg = update
                .wal_batch_config
                .as_ref()
                .copied()
                .unwrap_or(self.actors.wal_actor.batch_config());
            self.actors
                .wal_actor
                .set_durability(candidate_wal_policy, batch_cfg);
        }

        self.respond(
            update.request_id,
            RuntimeResponse::Ok {
                request_id: update.request_id,
            },
        );
        HandleOutcome::Continue
    }

    #[cfg(test)]
    pub(super) fn handle_get_runtime_config(&self, request_id: u64) {
        self.respond(
            request_id,
            RuntimeResponse::RuntimeConfigSnapshot {
                request_id,
                memtable_size_limit: self.state.limits.memtable_size_limit,
                memtable_flush_threshold: self.state.limits.memtable_flush_threshold,
                enable_compaction: self.state.compaction_enabled(),
                l0_compaction_trigger: self.actors.compaction_actor.l0_file_count_threshold(),
                wal_durability_policy: self.actors.wal_actor.durability_policy(),
                wal_batch_config: self.actors.wal_actor.batch_config(),
            },
        );
    }

    #[cfg(test)]
    pub(super) fn handle_get_current_sequence(&self, request_id: u64) {
        self.respond(
            request_id,
            RuntimeResponse::CurrentSequence {
                request_id,
                sequence: self.state.sequence,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{create_test_cloud_event_loop, create_test_local_event_loop};
    use super::RuntimeConfigUpdate;
    use crate::runtime::RuntimeResponse;

    fn policy_update(
        request_id: u64,
        policy: cntryl_midge_durability::wal::DurabilityPolicy,
    ) -> RuntimeConfigUpdate {
        RuntimeConfigUpdate {
            request_id,
            memtable_size_limit: None,
            memtable_flush_threshold: None,
            enable_compaction: None,
            l0_compaction_trigger: None,
            wal_durability_policy: Some(policy),
            wal_batch_config: None,
        }
    }

    #[test]
    fn should_reject_cross_mode_wal_policy_switches_when_runtime_config_changes(
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        // Arrange
        let mut local = create_test_local_event_loop()?;
        let mut cloud = create_test_cloud_event_loop()?;
        let local_response = local.routing.router.register(1, "SetRuntimeConfig");
        let cloud_response = cloud.routing.router.register(2, "SetRuntimeConfig");
        let same_mode_response = local.routing.router.register(3, "SetRuntimeConfig");

        // Act
        local.handle_set_runtime_config(&policy_update(
            1,
            cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync,
        ));
        cloud.handle_set_runtime_config(&policy_update(
            2,
            cntryl_midge_durability::wal::DurabilityPolicy::Batched,
        ));
        local.handle_set_runtime_config(&policy_update(
            3,
            cntryl_midge_durability::wal::DurabilityPolicy::Strict,
        ));

        // Assert
        assert!(matches!(
            local_response.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(RuntimeResponse::Error {
                error: cntryl_midge_core::common::MidgeError::InvalidArgument(_),
                ..
            })
        ));
        assert!(matches!(
            cloud_response.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(RuntimeResponse::Error {
                error: cntryl_midge_core::common::MidgeError::InvalidArgument(_),
                ..
            })
        ));
        assert!(matches!(
            same_mode_response.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(RuntimeResponse::Ok { request_id: 3 })
        ));
        assert!(!local.actors.wal_actor.is_cloud_async());
        assert!(cloud.actors.wal_actor.is_cloud_async());
        assert_eq!(
            local.actors.wal_actor.durability_policy(),
            cntryl_midge_durability::wal::DurabilityPolicy::Strict
        );
        Ok(())
    }
}
