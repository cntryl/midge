//! Durability synchronization — WAL sync, group commit, durability waiter completion
//!
//! Contains the ack policy logic, WAL sync triggers, and the shared
//! `complete_durability_waiters` helper that deduplicates the waiter-completion
//! pattern used by cloud ack, WAL sync, and forced sync code paths.

use super::super::durability::{DurabilityWaiter, FlushDurabilityWait, TestDurabilityWaiter};
use super::super::RuntimeResponse;
use super::super::{CloudWaitScope, RuntimeMsg};
use super::EventLoop;
use crate::runtime::wal_transition_boundary::WalTransitionBoundary;
use cntryl_midge_core::common::{ResourceLimitReason, WriteStallReason};
use crossbeam::channel::Receiver;

/// Describes the source of a durability completion: a cloud acknowledgement
/// does not end the local pending-transaction timing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompletionSource {
    /// Cloud upload acknowledged — uses cloud frontier for confirm.
    CloudAck,
    /// Local WAL sync completed (group commit).
    WalSync,
    /// Sealed generation completed (forced sync / DDL barrier).
    SealedGeneration,
}

/// Post-append state of a transaction the WAL accepted, as handed to the
/// shared acknowledgement path.
pub(super) struct AppliedTransaction<'a> {
    pub(super) last_sequence: u64,
    pub(super) op_count: usize,
    /// The append has not reached durable storage yet, so the ack runs ahead
    /// of the fsync and a confirm-only waiter has to close the gap.
    pub(super) deferred: bool,
    pub(super) touched_cfs: &'a [cntryl_midge_core::types::ColumnFamilyId],
}

impl EventLoop {
    /// Acknowledge a transaction the WAL accepted.
    ///
    /// Ack policy: runtime write-path acks are immediate in every mode.
    /// `Batched`/`Strict` durability is enforced by explicit sync/flush barriers
    /// and read-path durability frontiers, `CloudStrict` blocking is enforced by
    /// the engine commit path via `SealWalForCloud(wait_for_ack=true)` before
    /// commit returns, and `CloudAsync` must never block a commit on upload.
    /// Deferring the ack until fsync would serialize callers and defeat group
    /// commit, so `deferred` only decides whether a confirm-only waiter is
    /// queued, never whether the caller is answered now.
    pub(super) fn ack_applied_transaction(
        &mut self,
        request_id: u64,
        result: &AppliedTransaction<'_>,
    ) {
        self.settle_applied_write(request_id, result.deferred);

        self.respond(
            request_id,
            RuntimeResponse::TransactionApplied {
                request_id,
                last_sequence: result.last_sequence,
                op_count: result.op_count,
                write_stall_hint: self.write_stall_hint_for_cfs(result.touched_cfs),
            },
        );
    }

    /// A write the caller has already been told about: time its durability
    /// when it waits for a later sync, or finish the timing now.
    pub(super) fn settle_applied_write(&mut self, request_id: u64, deferred: bool) {
        if deferred {
            self.pipeline
                .durability
                .queue_waiter(DurabilityWaiter::ConfirmTransactionApply { request_id });
        } else {
            self.state.clear_pending_transaction_barrier();
        }
    }

    /// Shared helper: complete a batch of durability waiters.
    ///
    /// Shared by cloud ack handling, WAL sync completion and forced syncs. A
    /// cloud ack does not end the local pending-transaction timing.
    pub(super) fn complete_durability_waiters(
        &mut self,
        waiters: Vec<DurabilityWaiter>,
        source: CompletionSource,
    ) {
        for w in waiters {
            match w {
                DurabilityWaiter::Test(waiter) => {
                    self.complete_test_durability_waiter(&waiter, source);
                }
                DurabilityWaiter::ConfirmTransactionApply { .. } => {
                    if source != CompletionSource::CloudAck {
                        self.state.clear_pending_transaction_barrier();
                    }
                }
                DurabilityWaiter::CloudDurability { request_id } => {
                    self.respond(request_id, RuntimeResponse::Ok { request_id });
                }
            }
        }
    }

    /// The last sequence that has a WAL record, or `None` when that is unknown.
    /// A fenced writer may already have given up its open segment.
    pub(super) fn last_logged_sequence(&self) -> Option<u64> {
        if self.actors.wal_actor.is_fenced() || self.pipeline.wal_transition.is_fenced() {
            return None;
        }
        self.actors.wal_actor.open_tail().last_seq.or_else(|| {
            self.state
                .wal
                .selected
                .filter(|_| self.state.wal.pending_writes == 0)
                .map(|prefix| prefix.through)
        })
    }

    /// Whether a caller that waited for a flush can go on, or can only fail
    /// because this writer lost its authority.
    pub(super) fn has_flushed_cloud_wait(&self) -> bool {
        let waits = self.pipeline.durability.flush_waits();
        !waits.is_empty()
            && (self.check_accepted_work_authority().is_err()
                || waits
                    .iter()
                    .any(|wait| !self.state.awaits_flush_for_durability(wait.sequence)))
    }

    /// Continue every wait whose flush is published or whose family is gone.
    /// Records of the commits before it may still have to reach the cloud.
    pub(super) fn resume_flushed_cloud_waits(&mut self) {
        if !self.has_flushed_cloud_wait() {
            return;
        }
        let authority_lost = self.check_accepted_work_authority().is_err();
        let state = &self.state;
        let ready = self.pipeline.durability.take_flush_waits(|sequence| {
            authority_lost || !state.awaits_flush_for_durability(sequence)
        });
        for FlushDurabilityWait {
            request_id,
            sequence,
        } in ready
        {
            if self.routing.router.registered_at(request_id).is_none() {
                continue;
            }
            // The wait before this one may have started a seal. This one then
            // has to follow the seal, as a new request would.
            let message = RuntimeMsg::WaitCloudDurable {
                request_id,
                sequence,
                scope: CloudWaitScope::Every,
            };
            if self.gate_message_for_wal_pipeline(message).is_some() {
                super::wal::WalCoordinator::wait_cloud_durable(
                    self,
                    request_id,
                    sequence,
                    CloudWaitScope::Every,
                );
            }
        }
    }

    pub(in crate::runtime::event_loop) fn fail_durability_waiters_after_generation_drift(
        &mut self,
        next_generation: u64,
        error: &cntryl_midge_core::common::MidgeError,
    ) {
        self.state.mark_persistence_anomaly();
        let waiters = self
            .pipeline
            .durability
            .drain_all_waiters_and_reset(next_generation);
        self.fail_durability_waiters(waiters, error);
    }

    pub(in crate::runtime::event_loop) fn fail_durability_waiters(
        &mut self,
        waiters: Vec<DurabilityWaiter>,
        error: &cntryl_midge_core::common::MidgeError,
    ) {
        for waiter in waiters {
            let (request_id, clears_transaction_barrier, already_acknowledged) = match waiter {
                DurabilityWaiter::ConfirmTransactionApply { request_id } => {
                    (request_id, true, true)
                }
                DurabilityWaiter::CloudDurability { request_id } => (request_id, false, false),
                DurabilityWaiter::Test(waiter) => {
                    Self::test_durability_waiter_failure_state(&waiter)
                }
            };
            if clears_transaction_barrier {
                self.state.clear_pending_transaction_barrier();
            }
            if already_acknowledged {
                continue;
            }
            self.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: error.replay(),
                },
            );
        }
    }

    /// Fsync the WAL and advance its local generation together with the
    /// generation-keyed durability coordinator.
    ///
    /// The actor remains non-operational after fsync until this method commits
    /// both its sync receipt and the coordinator generation. No caller can
    /// observe or bypass only half of the transition: the actor's sync entry
    /// points require the `WalSyncTicket` minted here.
    ///
    /// Failure outcomes:
    /// - before fsync: nothing moved, the protocol returns to `Ready`, and the
    ///   waiters stay queued for a retry;
    /// - lost writer authority: the actor and protocol fence together and every
    ///   waiter fails, because no retry can succeed;
    /// - after fsync: the actor and protocol fence together, every waiter of
    ///   the sealed generation fails exactly once, and the coordinator key is
    ///   realigned to the generation the actor can still prove.
    pub(super) fn sync_wal_generation(
        &mut self,
        source: CompletionSource,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.settle_buffered_sync()?;
        let sealed_generation = self.pipeline.durability.current_key();
        let next_generation = self.next_wal_generation(sealed_generation)?;
        self.pipeline.wal_transition.ensure_ready()?;
        if self.actors.wal_actor.is_cloud_async()
            && sealed_generation != self.state.wal.open_segment()
        {
            let error = cntryl_midge_core::common::MidgeError::Internal(format!(
                "cloud WAL generation drift: coordinator {sealed_generation}, active segment {}",
                self.state.wal.open_segment()
            ));
            self.fence_wal_transition(&error, None);
            return Err(error);
        }
        let ticket = self.pipeline.wal_transition.begin_sync(sealed_generation)?;
        let receipt = match self
            .actors
            .wal_actor
            .begin_sync_transition(&mut self.state, &ticket)
        {
            Ok(receipt) => receipt,
            Err(error) => {
                // Lost authority never comes back, so a retry cannot succeed.
                let authority_lost =
                    error.severity() == cntryl_midge_core::common::Severity::Fenced;
                if self.actors.wal_actor.is_fenced() || authority_lost {
                    self.fence_sync_transition(&error, sealed_generation);
                } else if let Err(finish_error) = self.pipeline.wal_transition.finish_sync(ticket) {
                    self.fence_sync_transition(&finish_error, sealed_generation);
                }
                return Err(error);
            }
        };
        self.commit_synced_generation(source, sealed_generation, next_generation, ticket, receipt)
    }

    pub(super) fn commit_synced_generation(
        &mut self,
        source: CompletionSource,
        sealed_generation: u64,
        next_generation: Option<u64>,
        ticket: crate::runtime::wal_transition::WalSyncTicket,
        receipt: crate::runtime::actors::wal::WalSyncReceipt,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        if self.actors.wal_actor.is_cloud_async() {
            if let Err(error) =
                self.actors
                    .wal_actor
                    .commit_sync_transition(&mut self.state, receipt, &ticket)
            {
                self.fence_sync_transition(&error, sealed_generation);
                return Err(error);
            }
            if let Err(error) = self.pipeline.wal_transition.finish_sync(ticket) {
                self.fence_sync_transition(&error, sealed_generation);
                return Err(error);
            }
            return Ok(());
        }

        let next_generation = next_generation.expect("local generation preflighted");
        if let Err(error) = WalTransitionBoundary::BeforeCoordinatorCommit.check() {
            self.fence_sync_transition(&error, sealed_generation);
            return Err(error);
        }
        if let Err(error) = self
            .pipeline
            .durability
            .rotate_from_to(sealed_generation, next_generation)
        {
            tracing::error!(%error, "durability generation drift after WAL sync");
            self.fence_sync_transition(&error, next_generation);
            return Err(error);
        }
        if let Err(error) = WalTransitionBoundary::AfterCoordinatorCommit.check() {
            self.fence_sync_transition(&error, next_generation);
            return Err(error);
        }

        if let Err(error) =
            self.actors
                .wal_actor
                .commit_sync_transition(&mut self.state, receipt, &ticket)
        {
            self.fence_sync_transition(&error, next_generation);
            return Err(error);
        }

        if let Err(error) = WalTransitionBoundary::BeforeWaiterCompletion.check() {
            self.fence_sync_transition(&error, next_generation);
            return Err(error);
        }
        let completed = self
            .pipeline
            .durability
            .complete_waiters_at(sealed_generation);
        self.complete_durability_waiters(completed, source);
        if let Err(error) = self.pipeline.wal_transition.finish_sync(ticket) {
            self.fence_sync_transition(&error, next_generation);
            return Err(error);
        }
        WalTransitionBoundary::AfterCommitBeforeReturn.check()
    }

    /// Terminal outcome for a sync that failed after an irreversible step:
    /// fence both views, fail every queued waiter exactly once, and leave the
    /// coordinator at the generation the actor can still prove.
    fn fence_sync_transition(
        &mut self,
        error: &cntryl_midge_core::common::MidgeError,
        realigned_generation: u64,
    ) {
        self.fence_wal_transition(error, None);
        if self.pipeline.durability.current_key() != realigned_generation {
            let _ = self
                .pipeline
                .durability
                .drain_all_waiters_and_reset(realigned_generation);
        }
    }

    pub(super) fn next_wal_generation(
        &self,
        current: u64,
    ) -> cntryl_midge_core::common::MidgeResult<Option<u64>> {
        if self.actors.wal_actor.is_cloud_async() {
            return Ok(None);
        }
        current.checked_add(1).map(Some).ok_or_else(|| {
            cntryl_midge_core::common::MidgeError::resource_limit(
                ResourceLimitReason::Exhausted,
                "WAL durability generation space exhausted".to_string(),
            )
        })
    }

    /// Whether the batched WAL sync is due.
    ///
    /// A fenced WAL never syncs again. The fence already failed every waiter,
    /// and the unsynced records stay counted for shutdown to report, so a sync
    /// that stayed due would only keep the idle loop spinning. A fence that only
    /// the actor holds keeps the sync due: that attempt fences the transition
    /// and fails the waiters.
    pub(super) fn batched_sync_due(&self) -> bool {
        // The bytes of a sync in flight stay counted until it commits.
        !self.pipeline.wal_transition.is_fenced()
            && !self.buffered_sync_in_flight()
            && self.actors.wal_actor.should_sync_batch()
    }

    /// How long the loop can sleep before the batched WAL sync is due.
    pub(super) fn batched_sync_deadline_timeout(&self) -> Option<std::time::Duration> {
        if self.pipeline.wal_transition.is_fenced() || self.buffered_sync_in_flight() {
            return None;
        }
        self.actors.wal_actor.sync_deadline_timeout()
    }

    /// Sync batched WAL if threshold exceeded or if there are pending writes.
    /// In group commit mode, this completes all waiters for the sealed generation.
    pub(super) fn sync_batched_wal_if_needed(&mut self, msg_rx: &Receiver<RuntimeMsg>) {
        self.sync_batched_wal(Some(msg_rx));
    }

    /// Batched sync that leaves queued writes in the channel, for use while
    /// the storage verification barrier defers mutations.
    pub(super) fn sync_batched_wal_without_draining(&mut self) {
        self.sync_batched_wal(None);
    }

    fn sync_batched_wal(&mut self, msg_rx: Option<&Receiver<RuntimeMsg>>) {
        const MAX_DRAIN_WRITES_BEFORE_SYNC: usize = 4096;
        if self.wal_group_in_flight() {
            return;
        }

        if self.actors.wal_actor.is_cloud_async() {
            return; // CloudAsync has separate logic
        }

        // Sync if any of these conditions are true:
        // 1. Byte threshold exceeded
        // 2. Time threshold exceeded
        // NOTE: Do NOT unconditionally sync just because there are pending writes; that
        // defeats group commit—let the batch window (time/bytes) determine when to sync.
        // Durable waiters will be satisfied when the batch window elapses.
        let has_pending_waiters = self.pipeline.durability.has_pending_waiters();

        let should_sync = self.batched_sync_due();

        if !should_sync {
            return;
        }

        // Skip no-op syncs when truly idle: no buffered data and no waiters.
        // This prevents the WAL actor from spinning at ~12 Hz doing empty fsyncs
        // when the engine has no work. Reset the sync timer so the time-based
        // threshold doesn't immediately re-trigger.
        if !self.actors.wal_actor.has_pending_data() && !has_pending_waiters {
            self.actors.wal_actor.reset_sync_timer();
            return;
        }

        // 🔑 CRITICAL INVARIANT: If we have pending waiters, we MUST seal a generation.
        // Even with zero bytes, the durability guarantee requires advancing the generation.
        // Drain any available writes to maximize group commit.
        if let Some(msg_rx) = msg_rx {
            let _ = self.drain_pending_writes(msg_rx, MAX_DRAIN_WRITES_BEFORE_SYNC);
        }

        // Always sync: the paired operation advances the generation even with
        // zero bytes and completes every waiter sealed into the old generation.
        // Appended records sync beside the writes that follow them.
        let synced = self.start_buffered_sync().and_then(|overlapped| {
            if overlapped {
                Ok(())
            } else {
                self.sync_wal_generation(CompletionSource::WalSync)
            }
        });
        if let Err(error) = synced {
            tracing::warn!(%error, "failed to sync batched WAL");
        }
    }

    /// Force WAL sync even if no pending writes (for DDL durability barriers).
    /// Required before CF metadata mutations to guarantee durability fences.
    /// CRITICAL: Must drain pending writes first so they are included in the sync.
    pub(super) fn force_wal_sync(
        &mut self,
        msg_rx: &Receiver<RuntimeMsg>,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        const MAX_DRAIN: usize = 4096;

        // 🔑 Drain any pending writes so they are included in this sync. The
        // drain refuses while the runtime is fenced (including an unresolved
        // remote DDL decision), leaving those writes to dispatch in order.
        let _ = self.drain_pending_writes(msg_rx, MAX_DRAIN);

        if self.wal_group_in_flight() && !self.pipeline.wal_transition.is_fenced() {
            return Err(cntryl_midge_core::common::MidgeError::write_stall(
                WriteStallReason::Deferred,
                "WAL durability barrier is deferred while WAL work is in flight".into(),
            ));
        }

        self.sync_current_wal()
    }

    /// Establish a WAL barrier without consuming messages ordered after the
    /// current operation. DDL drop uses this so a later write cannot be
    /// coalesced ahead of the drop and then silently discarded by it.
    pub(super) fn sync_current_wal(&mut self) -> cntryl_midge_core::common::MidgeResult<()> {
        if self.actors.wal_actor.is_cloud_async() {
            return Ok(()); // CloudAsync has separate logic
        }

        // Always sync to establish the durability barrier, even when there are
        // no pending writes or waiters.
        self.sync_wal_generation(CompletionSource::SealedGeneration)
    }
}

#[cfg(test)]
impl EventLoop {
    fn complete_test_durability_waiter(
        &mut self,
        waiter: &TestDurabilityWaiter,
        _source: CompletionSource,
    ) {
        match waiter {
            TestDurabilityWaiter::WalAppend {
                request_id,
                sequence,
            } => {
                self.respond(
                    *request_id,
                    RuntimeResponse::WalAppended {
                        request_id: *request_id,
                        sequence: *sequence,
                    },
                );
            }
            TestDurabilityWaiter::Read {
                request_id,
                cf_id,
                key,
                sequence,
            } => {
                let value = self.handle_read(*cf_id, key, *sequence);
                self.respond(
                    *request_id,
                    RuntimeResponse::ReadValue {
                        request_id: *request_id,
                        value,
                    },
                );
            }
            TestDurabilityWaiter::RangeScan {
                request_id,
                cf_id,
                start,
                end,
                sequence,
            } => {
                let results = self.handle_range_scan(*cf_id, start, end, *sequence);
                self.respond(
                    *request_id,
                    RuntimeResponse::RangeScanResults {
                        request_id: *request_id,
                        results,
                    },
                );
            }
        }
    }

    fn test_durability_waiter_failure_state(waiter: &TestDurabilityWaiter) -> (u64, bool, bool) {
        match waiter {
            TestDurabilityWaiter::WalAppend { request_id, .. }
            | TestDurabilityWaiter::Read { request_id, .. }
            | TestDurabilityWaiter::RangeScan { request_id, .. } => (*request_id, false, false),
        }
    }
}

#[cfg(not(test))]
impl EventLoop {
    fn complete_test_durability_waiter(
        &mut self,
        waiter: &TestDurabilityWaiter,
        _source: CompletionSource,
    ) {
        let _ = self;
        match *waiter {}
    }

    fn test_durability_waiter_failure_state(waiter: &TestDurabilityWaiter) -> (u64, bool, bool) {
        match *waiter {}
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::create_test_state;
    use super::*;
    use crate::runtime::{ResponseRouter, RuntimeConfig};
    use cntryl_midge_durability::wal::policy::BatchConfig;
    use std::sync::Arc;

    struct PanickingSyncWriter(std::sync::atomic::AtomicBool);

    struct StaleWriterLeaderStore(std::sync::Arc<std::sync::atomic::AtomicBool>);

    impl cntryl_midge_durability::lease::LeaderStore for StaleWriterLeaderStore {
        fn acquire_leadership(
            &self,
            _holder_id: &str,
        ) -> Result<
            cntryl_midge_durability::lease::LeaderRecord,
            cntryl_midge_durability::lease::LeaseError,
        > {
            Err(cntryl_midge_durability::lease::LeaseError::Internal(
                "test leader store does not acquire leadership".to_string(),
            ))
        }

        fn read_current(
            &self,
        ) -> Result<
            Option<cntryl_midge_durability::lease::LeaderRecord>,
            cntryl_midge_durability::lease::LeaseError,
        > {
            let stale = self.0.load(std::sync::atomic::Ordering::SeqCst);
            Ok(Some(cntryl_midge_durability::lease::LeaderRecord {
                epoch: if stale { 2 } else { 1 },
                holder_id: if stale { "new-writer" } else { "old-writer" }.to_string(),
                acquired_at: "test".to_string(),
            }))
        }
    }

    /// A leader store that cannot be reached, so writer authority cannot be
    /// proven either way.
    struct UnreachableLeaderStore(std::sync::Arc<std::sync::atomic::AtomicBool>);

    impl cntryl_midge_durability::lease::LeaderStore for UnreachableLeaderStore {
        fn acquire_leadership(
            &self,
            _holder_id: &str,
        ) -> Result<
            cntryl_midge_durability::lease::LeaderRecord,
            cntryl_midge_durability::lease::LeaseError,
        > {
            Err(cntryl_midge_durability::lease::LeaseError::Internal(
                "test leader store does not acquire leadership".to_string(),
            ))
        }

        fn read_current(
            &self,
        ) -> Result<
            Option<cntryl_midge_durability::lease::LeaderRecord>,
            cntryl_midge_durability::lease::LeaseError,
        > {
            if self.0.load(std::sync::atomic::Ordering::SeqCst) {
                Ok(Some(cntryl_midge_durability::lease::LeaderRecord {
                    epoch: 1,
                    holder_id: "writer".to_string(),
                    acquired_at: "test".to_string(),
                }))
            } else {
                Err(cntryl_midge_durability::lease::LeaseError::IoError(
                    "leader store unreachable".to_string(),
                ))
            }
        }
    }

    impl cntryl_midge_durability::wal::WalWriter for PanickingSyncWriter {
        fn append_record_accounted(
            &self,
            _record: &cntryl_midge_durability::wal::WalRecord,
        ) -> Result<u64, cntryl_midge_durability::wal::traits::WalAppendError> {
            Ok(0)
        }

        fn append_batch_accounted(
            &self,
            _records: &[cntryl_midge_durability::wal::WalRecord],
        ) -> Result<u64, cntryl_midge_durability::wal::traits::WalAppendError> {
            Ok(0)
        }

        fn sync_with_timeout(
            &self,
            _timeout: std::time::Duration,
        ) -> cntryl_midge_core::common::MidgeResult<()> {
            assert!(
                !self.0.swap(false, std::sync::atomic::Ordering::SeqCst),
                "injected sync panic"
            );
            Ok(())
        }

        fn current_pos(&self) -> u64 {
            0
        }

        fn tail(&self) -> cntryl_midge_durability::wal::format::SegmentTail {
            cntryl_midge_durability::wal::traits::unsealable::tail()
        }
    }

    fn create_event_loop_with_policy(
        policy: cntryl_midge_durability::wal::DurabilityPolicy,
    ) -> cntryl_midge_core::common::MidgeResult<EventLoop> {
        let state = create_test_state();
        let router = Arc::new(ResponseRouter::new());
        let config = RuntimeConfig {
            wal_durability_policy: policy,
            ..RuntimeConfig::default()
        };
        EventLoop::new(
            state,
            false,
            router,
            &config,
            crate::runtime::event_loop::FlushWorkerMode::Inline,
        )
    }

    #[test]
    fn should_produce_single_terminal_failure_when_wal_fsync_panics() {
        // Arrange
        let mut event_loop =
            create_event_loop_with_policy(cntryl_midge_durability::wal::DurabilityPolicy::Batched)
                .expect("create event loop");
        event_loop
            .actors
            .wal_actor
            .replace_writer_for_test(Box::new(PanickingSyncWriter(
                std::sync::atomic::AtomicBool::new(true),
            )));
        let response = event_loop.routing.router.register(77, "CloudDurability");
        event_loop
            .pipeline
            .durability
            .queue_waiter(DurabilityWaiter::CloudDurability { request_id: 77 });
        event_loop.state.wal.pending_writes = 1;
        let generation = event_loop.pipeline.durability.current_key();

        // Act
        let result = event_loop.sync_wal_generation(CompletionSource::WalSync);

        // Assert
        assert!(matches!(
            result,
            Err(cntryl_midge_core::common::MidgeError::Internal(_))
        ));
        assert_eq!(event_loop.pipeline.durability.current_key(), generation);
        assert!(!event_loop.pipeline.durability.has_pending_waiters());
        assert!(event_loop.actors.wal_actor.is_fenced());
        assert!(event_loop.pipeline.wal_transition.is_fenced());
        assert!(event_loop.state.persistence_anomaly_detected());
        assert!(matches!(
            response.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(RuntimeResponse::Error {
                request_id: 77,
                error: cntryl_midge_core::common::MidgeError::Internal(message),
            }) if message.contains("WAL fsync panicked")
        ));
        assert!(
            response.try_recv().is_err(),
            "waiter must terminate exactly once"
        );
        assert!(matches!(
            event_loop
                .sync_wal_generation(CompletionSource::WalSync)
                .expect_err("fenced WAL must reject a later sync"),
            cntryl_midge_core::common::MidgeError::RecoveryFailed(_)
        ));
    }

    #[test]
    fn should_report_one_fence_cause_when_sync_cannot_prove_writer_authority(
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        // Arrange: the leader store becomes unreachable after one valid WAL
        // append. The protocol must report that same cause, not a local poison.
        let directory = tempfile::tempdir()?;
        let state = crate::runtime::state::RuntimeState::new(directory.path().to_path_buf(), false);
        let authority_available = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let leader_store: Arc<dyn cntryl_midge_durability::lease::LeaderStore> =
            Arc::new(UnreachableLeaderStore(Arc::clone(&authority_available)));
        let config = RuntimeConfig {
            wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::Batched,
            writer_epoch: 1,
            leader_store: Some(leader_store),
            leader_holder_id: Some("writer".to_string()),
            ..RuntimeConfig::default()
        };
        let mut event_loop = EventLoop::new(
            state,
            false,
            Arc::new(ResponseRouter::new()),
            &config,
            crate::runtime::event_loop::FlushWorkerMode::Inline,
        )?;
        event_loop.actors.wal_actor.append_single_op(
            &mut event_loop.state,
            crate::runtime::actors::wal::AppendParams {
                request_id: 1,
                cf_id: 0,
                key: bytes::Bytes::from_static(b"unproven"),
                value: Some(bytes::Bytes::from_static(b"value")),
                insert_only: false,
                ttl_seconds: None,
            },
        )?;
        authority_available.store(false, std::sync::atomic::Ordering::SeqCst);
        let _ = event_loop.sync_wal_generation(CompletionSource::WalSync);

        // Act
        let next_write = event_loop.actors.wal_actor.append_single_op(
            &mut event_loop.state,
            crate::runtime::actors::wal::AppendParams {
                request_id: 2,
                cf_id: 0,
                key: bytes::Bytes::from_static(b"after"),
                value: Some(bytes::Bytes::from_static(b"value")),
                insert_only: false,
                ttl_seconds: None,
            },
        );
        let next_sync = event_loop.pipeline.wal_transition.ensure_ready();

        // Assert
        assert!(
            matches!(
                next_write,
                Err(cntryl_midge_core::common::MidgeError::Fenced(_))
            ),
            "{next_write:?}"
        );
        assert!(
            matches!(
                next_sync,
                Err(cntryl_midge_core::common::MidgeError::Fenced(_))
            ),
            "{next_sync:?}"
        );
        Ok(())
    }

    #[test]
    fn should_fence_durable_work_when_sync_detects_stale_writer_authority(
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        // Arrange
        let directory = tempfile::tempdir()?;
        let state = crate::runtime::state::RuntimeState::new(directory.path().to_path_buf(), false);
        let router = Arc::new(ResponseRouter::new());
        let stale_authority = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let leader_store: Arc<dyn cntryl_midge_durability::lease::LeaderStore> =
            Arc::new(StaleWriterLeaderStore(Arc::clone(&stale_authority)));
        let config = RuntimeConfig {
            wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::Batched,
            writer_epoch: 1,
            leader_store: Some(leader_store),
            leader_holder_id: Some("old-writer".to_string()),
            ..RuntimeConfig::default()
        };
        let mut event_loop = EventLoop::new(
            state,
            false,
            Arc::clone(&router),
            &config,
            crate::runtime::event_loop::FlushWorkerMode::Inline,
        )?;
        event_loop.actors.wal_actor.append_transaction(
            &mut event_loop.state,
            crate::runtime::actors::wal::TransactionAppendParams {
                request_id: 78,
                ops: vec![crate::runtime::TransactionOp::Put {
                    cf_id: 0,
                    key: bytes::Bytes::from_static(b"stale-writer"),
                    value: bytes::Bytes::from_static(b"must-stop"),
                    ttl_seconds: None,
                    insert_only: false,
                }],
                assertions: Vec::new(),
                durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::Batched),
                start_sequence: None,
                conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
            },
        )?;
        stale_authority.store(true, std::sync::atomic::Ordering::SeqCst);
        let request_id = 79;
        let response = router.register(request_id, "CloudDurability");
        event_loop
            .pipeline
            .durability
            .queue_waiter(DurabilityWaiter::CloudDurability { request_id });

        // Act
        let error = event_loop
            .sync_wal_generation(CompletionSource::WalSync)
            .expect_err("stale writer authority must reject the sync");
        let sequence_before_rejected = event_loop.state.sequence;
        let rejected = event_loop.actors.wal_actor.append_transaction(
            &mut event_loop.state,
            crate::runtime::actors::wal::TransactionAppendParams {
                request_id: 80,
                ops: vec![crate::runtime::TransactionOp::Put {
                    cf_id: 0,
                    key: bytes::Bytes::from_static(b"after-stale-writer"),
                    value: bytes::Bytes::from_static(b"must-not-append"),
                    ttl_seconds: None,
                    insert_only: false,
                }],
                assertions: Vec::new(),
                durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::Batched),
                start_sequence: None,
                conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
            },
        );

        // Assert
        assert!(matches!(
            error,
            cntryl_midge_core::common::MidgeError::Fenced(_)
        ));
        assert!(event_loop.actors.wal_actor.is_fenced());
        assert!(event_loop.pipeline.wal_transition.is_fenced());
        assert!(event_loop.state.persistence_anomaly_detected());
        assert!(matches!(
            rejected,
            Err(cntryl_midge_core::common::MidgeError::Fenced(_))
        ));
        assert_eq!(event_loop.state.sequence, sequence_before_rejected);
        assert!(matches!(
            response.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(RuntimeResponse::Error {
                request_id: actual,
                error: cntryl_midge_core::common::MidgeError::Fenced(_),
            }) if actual == request_id
        ));
        assert!(
            response.try_recv().is_err(),
            "waiter must fail exactly once"
        );
        Ok(())
    }

    #[cfg(feature = "failpoints")]
    struct LocalSyncExpectation {
        generation: u64,
        frontier: u64,
        fenced: bool,
        succeeded: bool,
    }

    #[cfg(feature = "failpoints")]
    fn local_sync_expectation(
        boundary: WalTransitionBoundary,
        buffered_sequence: u64,
    ) -> LocalSyncExpectation {
        match boundary {
            WalTransitionBoundary::BeforeFsync => LocalSyncExpectation {
                generation: 1,
                frontier: 0,
                fenced: false,
                succeeded: false,
            },
            WalTransitionBoundary::AfterFsync | WalTransitionBoundary::BeforeCoordinatorCommit => {
                LocalSyncExpectation {
                    generation: 1,
                    frontier: 0,
                    fenced: true,
                    succeeded: false,
                }
            }
            WalTransitionBoundary::AfterCoordinatorCommit => LocalSyncExpectation {
                generation: 2,
                frontier: 0,
                fenced: true,
                succeeded: false,
            },
            WalTransitionBoundary::BeforeWaiterCompletion => LocalSyncExpectation {
                generation: 2,
                frontier: buffered_sequence,
                fenced: true,
                succeeded: false,
            },
            WalTransitionBoundary::AfterCommitBeforeReturn => LocalSyncExpectation {
                generation: 2,
                frontier: buffered_sequence,
                fenced: false,
                succeeded: true,
            },
            other => panic!("local sync matrix has no expectation for {other:?}"),
        }
    }

    #[cfg(feature = "failpoints")]
    fn assert_local_sync_state(
        event_loop: &EventLoop,
        boundary: WalTransitionBoundary,
        expected: &LocalSyncExpectation,
    ) {
        assert_eq!(
            event_loop.pipeline.durability.current_key(),
            expected.generation,
            "{boundary:?}"
        );
        assert_eq!(
            event_loop.state.wal.frontiers.local_durable(),
            expected.frontier,
            "{boundary:?}"
        );
        assert_eq!(
            event_loop.state.wal.frontiers.last_synced(),
            expected.frontier,
            "{boundary:?}"
        );
        assert_eq!(
            event_loop.actors.wal_actor.is_fenced(),
            expected.fenced,
            "{boundary:?}"
        );
        assert_eq!(
            event_loop.pipeline.wal_transition.is_fenced(),
            expected.fenced,
            "{boundary:?}"
        );
        assert_eq!(
            event_loop.state.persistence_anomaly_detected(),
            expected.fenced,
            "{boundary:?}"
        );
        assert!(
            event_loop.actors.wal_actor.is_open() || event_loop.actors.wal_actor.is_fenced(),
            "{boundary:?}: actor must never rest mid-transition"
        );
    }

    #[cfg(feature = "failpoints")]
    fn buffered_local_sync_fixture() -> (EventLoop, u64) {
        let mut event_loop = super::super::tests::create_test_local_event_loop()
            .expect("create an event loop with a selected WAL");
        let (buffered_sequence, _, deferred) = event_loop
            .actors
            .wal_actor
            .append_transaction(
                &mut event_loop.state,
                crate::runtime::actors::wal::TransactionAppendParams {
                    request_id: 90_000,
                    ops: vec![crate::runtime::TransactionOp::Put {
                        cf_id: 0,
                        key: bytes::Bytes::from_static(b"buffered"),
                        value: bytes::Bytes::from_static(b"value"),
                        ttl_seconds: None,
                        insert_only: false,
                    }],
                    assertions: Vec::new(),
                    durability_policy: Some(
                        cntryl_midge_durability::wal::DurabilityPolicy::Batched,
                    ),
                    start_sequence: None,
                    conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
                },
            )
            .expect("buffer a WAL transaction before testing the sync boundary");
        assert!(deferred);
        assert_eq!(event_loop.state.wal.frontiers.local_durable(), 0);
        (event_loop, buffered_sequence)
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_resolve_every_local_sync_boundary_without_partial_operational_state() {
        // Arrange
        let _test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
        let scenario = fail::FailScenario::setup();

        for boundary in WalTransitionBoundary::LOCAL_SYNC_BOUNDARIES {
            let (mut event_loop, buffered_sequence) = buffered_local_sync_fixture();
            let expected = local_sync_expectation(boundary, buffered_sequence);
            let request_id = 91_000 + expected.generation + expected.frontier;
            let response = event_loop
                .routing
                .router
                .register(request_id, "CloudDurability");
            event_loop
                .pipeline
                .durability
                .queue_waiter(DurabilityWaiter::CloudDurability { request_id });
            fail::cfg(boundary.failpoint_name(), "return")
                .expect("configure local WAL transition boundary");

            // Act
            let error = event_loop
                .sync_wal_generation(CompletionSource::WalSync)
                .expect_err("configured transition boundary must interrupt sync");
            fail::remove(boundary.failpoint_name());

            // Assert
            assert!(
                matches!(
                    &error,
                    cntryl_midge_core::common::MidgeError::Internal(message)
                        if message == &format!("failpoint: WAL transition stopped at {boundary:?}")
                ),
                "{boundary:?} returned {error:?}"
            );
            assert_local_sync_state(&event_loop, boundary, &expected);

            if boundary == WalTransitionBoundary::BeforeFsync {
                assert!(event_loop.pipeline.durability.has_pending_waiters());
                assert!(response.try_recv().is_err());
                event_loop
                    .sync_wal_generation(CompletionSource::WalSync)
                    .expect("pre-fsync failure must be retryable");
                assert_eq!(event_loop.pipeline.durability.current_key(), 2);
                assert_eq!(
                    event_loop.state.wal.frontiers.local_durable(),
                    buffered_sequence
                );
                assert!(matches!(
                    response.recv_timeout(std::time::Duration::from_secs(1)),
                    Ok(RuntimeResponse::Ok { request_id: actual }) if actual == request_id
                ));
            } else {
                assert!(!event_loop.pipeline.durability.has_pending_waiters());
                let terminal = response
                    .recv_timeout(std::time::Duration::from_secs(1))
                    .expect("durability waiter terminal outcome");
                if expected.succeeded {
                    assert!(matches!(
                        terminal,
                        RuntimeResponse::Ok { request_id: actual } if actual == request_id
                    ));
                } else {
                    assert!(matches!(
                        terminal,
                        RuntimeResponse::Error { request_id: actual, .. }
                            if actual == request_id
                    ));
                    assert!(matches!(
                        event_loop.sync_wal_generation(CompletionSource::WalSync),
                        Err(cntryl_midge_core::common::MidgeError::RecoveryFailed(_))
                    ));
                }
            }
            assert!(
                response.try_recv().is_err(),
                "waiter must terminate exactly once"
            );
        }

        scenario.teardown();
    }

    #[test]
    fn should_reject_exhausted_local_generation_before_fsync_or_state_change() {
        // Arrange
        let mut event_loop =
            create_event_loop_with_policy(cntryl_midge_durability::wal::DurabilityPolicy::Batched)
                .expect("create event loop");
        let _ = event_loop
            .pipeline
            .durability
            .drain_all_waiters_and_reset(u64::MAX);
        event_loop.state.sequence = 9;
        event_loop.state.wal.pending_writes = 1;

        // Act
        let error = event_loop
            .sync_wal_generation(CompletionSource::WalSync)
            .expect_err("exhausted generation must reject sync");

        // Assert
        assert!(matches!(
            error,
            cntryl_midge_core::common::MidgeError::ResourceLimit(limit)
                if limit.reason() == cntryl_midge_core::common::ResourceLimitReason::Exhausted && limit.message().contains("generation space exhausted")
        ));
        assert_eq!(event_loop.pipeline.durability.current_key(), u64::MAX);
        assert_eq!(event_loop.state.wal.frontiers.local_durable(), 0);
        assert_eq!(event_loop.state.wal.pending_writes, 1);
        assert!(!event_loop.actors.wal_actor.is_fenced());
        assert!(!event_loop.pipeline.wal_transition.is_fenced());
        assert!(!event_loop.state.persistence_anomaly_detected());
    }

    #[test]
    fn should_complete_sealed_waiter_before_explicit_wal_barrier_acknowledgement() {
        // Arrange
        let mut event_loop =
            create_event_loop_with_policy(cntryl_midge_durability::wal::DurabilityPolicy::Batched)
                .expect("create event loop");
        event_loop
            .pipeline
            .durability
            .queue_waiter(DurabilityWaiter::ConfirmTransactionApply { request_id: 77 });
        let barrier_request_id = 78;
        let barrier_response = event_loop
            .routing
            .router
            .register(barrier_request_id, "WalSync");

        // Act
        super::super::wal::WalCoordinator::sync(&mut event_loop, barrier_request_id);
        let response = barrier_response
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("explicit WAL barrier response");

        // Assert
        assert!(matches!(
            response,
            RuntimeResponse::Ok { request_id } if request_id == barrier_request_id
        ));
        assert_eq!(event_loop.pipeline.durability.waiters_fanned_out(), 1);
        assert!(!event_loop.pipeline.durability.has_pending_waiters());
        assert_eq!(event_loop.pipeline.durability.current_key(), 1);
        assert!(!event_loop.state.persistence_anomaly_detected());
    }

    #[test]
    fn should_advance_the_coordinator_as_the_single_local_generation_owner() {
        // Arrange
        let state = create_test_state();
        let router = Arc::new(ResponseRouter::new());
        let config = RuntimeConfig {
            wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::Batched,
            wal_batch_config: BatchConfig {
                max_delay_ms: 0,
                max_bytes: usize::MAX,
            },
            ..RuntimeConfig::default()
        };
        let mut event_loop = EventLoop::new(
            state,
            false,
            router,
            &config,
            crate::runtime::event_loop::FlushWorkerMode::Inline,
        )
        .expect("create event loop");
        let first_request = 88;
        let first_response = event_loop
            .routing
            .router
            .register(first_request, "TestRequest");
        event_loop
            .pipeline
            .durability
            .queue_waiter(DurabilityWaiter::CloudDurability {
                request_id: first_request,
            });
        event_loop
            .actors
            .wal_actor
            .append_single_op(
                &mut event_loop.state,
                crate::runtime::actors::wal::AppendParams {
                    request_id: first_request,
                    cf_id: 0,
                    key: bytes::Bytes::from_static(b"drift-first"),
                    value: Some(bytes::Bytes::from_static(b"value")),
                    insert_only: false,
                    ttl_seconds: None,
                },
            )
            .expect("append first record");
        let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();

        // Act
        event_loop.sync_batched_wal_if_needed(&msg_rx);
        let first = first_response
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("generation drift response");
        // Assert
        assert!(matches!(
            first,
            RuntimeResponse::Ok {
                request_id,
            } if request_id == first_request
        ));
        assert_eq!(event_loop.pipeline.durability.current_key(), 1);
        assert!(!event_loop.state.persistence_anomaly_detected());
        assert!(!event_loop.pipeline.durability.has_pending_waiters());
    }

    #[test]
    fn should_report_recovery_required_when_cloud_wal_generation_drifts() {
        // Arrange: a local bookkeeping drift, not a lost lease (#537).
        let mut event_loop =
            super::super::tests::create_test_cloud_event_loop().expect("create cloud event loop");
        event_loop
            .state
            .wal
            .selected
            .as_mut()
            .expect("cloud WAL prefix")
            .segment_id += 1;

        // Act
        let drift = event_loop
            .sync_wal_generation(CompletionSource::WalSync)
            .expect_err("generation drift must fail the sync");
        let next_write = event_loop.actors.wal_actor.append_single_op(
            &mut event_loop.state,
            crate::runtime::actors::wal::AppendParams {
                request_id: 1,
                cf_id: 0,
                key: bytes::Bytes::from_static(b"after-drift"),
                value: Some(bytes::Bytes::from_static(b"value")),
                insert_only: false,
                ttl_seconds: None,
            },
        );
        let next_sync = event_loop.pipeline.wal_transition.ensure_ready();

        // Assert
        assert!(
            matches!(drift, cntryl_midge_core::common::MidgeError::Internal(_)),
            "{drift:?}"
        );
        assert!(
            matches!(
                next_write,
                Err(cntryl_midge_core::common::MidgeError::RecoveryFailed(_))
            ),
            "{next_write:?}"
        );
        assert!(
            matches!(
                next_sync,
                Err(cntryl_midge_core::common::MidgeError::RecoveryFailed(_))
            ),
            "{next_sync:?}"
        );
    }

    #[test]
    fn should_queue_confirm_waiter_after_deferred_transaction_acknowledgement() {
        // Arrange
        let mut event_loop =
            create_event_loop_with_policy(cntryl_midge_durability::wal::DurabilityPolicy::Batched)
                .expect("create event loop");
        let response = event_loop.routing.router.register(51, "ApplyTransaction");
        event_loop
            .state
            .wal
            .frontiers
            .set_local_durable_for_test(40);
        event_loop.state.begin_pending_transaction();

        // Act
        event_loop.ack_applied_transaction(
            51,
            &AppliedTransaction {
                last_sequence: 4,
                op_count: 2,
                deferred: true,
                touched_cfs: &[0],
            },
        );

        // Assert
        assert!(matches!(
            response.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(RuntimeResponse::TransactionApplied {
                request_id: 51,
                last_sequence: 4,
                op_count: 2,
                ..
            })
        ));
        let waiters = event_loop.pipeline.durability.drain_all_waiters();
        assert!(matches!(
            waiters.as_slice(),
            [DurabilityWaiter::ConfirmTransactionApply { request_id: 51 }]
        ));
        // The append is not durable yet, so its durability timing keeps
        // running until the confirm-only waiter settles.
        assert!(
            event_loop.state.pending_transaction_started(),
            "deferred ack must keep timing the pending transaction"
        );
    }

    #[test]
    fn should_ack_without_confirm_waiter_when_applied_transaction_is_already_durable() {
        // Arrange
        let mut event_loop =
            create_event_loop_with_policy(cntryl_midge_durability::wal::DurabilityPolicy::Batched)
                .expect("create event loop");
        let response = event_loop.routing.router.register(52, "ApplyTransaction");
        event_loop
            .state
            .wal
            .frontiers
            .set_local_durable_for_test(40);
        event_loop.state.begin_pending_transaction();

        // Act
        event_loop.ack_applied_transaction(
            52,
            &AppliedTransaction {
                last_sequence: 9,
                op_count: 1,
                deferred: false,
                touched_cfs: &[0],
            },
        );

        // Assert
        assert!(matches!(
            response.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(RuntimeResponse::TransactionApplied {
                request_id: 52,
                last_sequence: 9,
                op_count: 1,
                ..
            })
        ));
        assert!(!event_loop.pipeline.durability.has_pending_waiters());
        // The append is already durable, so the ack itself ends the timing.
        assert!(
            !event_loop.state.pending_transaction_started(),
            "durable ack must finish timing the pending transaction"
        );
    }

    #[test]
    fn should_complete_test_wal_append_waiter_through_unconditional_boundary() {
        // Arrange
        let mut event_loop =
            create_event_loop_with_policy(cntryl_midge_durability::wal::DurabilityPolicy::Batched)
                .expect("create event loop");
        let response = event_loop.routing.router.register(73, "WalAppend");
        let waiter = DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
            request_id: 73,
            sequence: 19,
        });

        // Act
        event_loop.complete_durability_waiters(vec![waiter], CompletionSource::WalSync);

        // Assert
        assert!(matches!(
            response.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(RuntimeResponse::WalAppended {
                request_id: 73,
                sequence: 19,
            })
        ));
    }

    #[test]
    fn should_complete_test_read_waiter_through_unconditional_boundary() {
        // Arrange
        let mut event_loop =
            create_event_loop_with_policy(cntryl_midge_durability::wal::DurabilityPolicy::Batched)
                .expect("create event loop");
        let response = event_loop.routing.router.register(75, "Read");
        let waiter = DurabilityWaiter::Test(TestDurabilityWaiter::Read {
            request_id: 75,
            cf_id: 0,
            key: b"missing".to_vec(),
            sequence: 0,
        });

        // Act
        event_loop.complete_durability_waiters(vec![waiter], CompletionSource::WalSync);

        // Assert
        assert!(matches!(
            response.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(RuntimeResponse::ReadValue {
                request_id: 75,
                value: None,
            })
        ));
    }

    #[test]
    fn should_complete_test_range_scan_waiter_through_unconditional_boundary() {
        // Arrange
        let mut event_loop =
            create_event_loop_with_policy(cntryl_midge_durability::wal::DurabilityPolicy::Batched)
                .expect("create event loop");
        let response = event_loop.routing.router.register(76, "RangeScan");
        let waiter = DurabilityWaiter::Test(TestDurabilityWaiter::RangeScan {
            request_id: 76,
            cf_id: 0,
            start: b"a".to_vec(),
            end: b"z".to_vec(),
            sequence: 0,
        });

        // Act
        event_loop.complete_durability_waiters(vec![waiter], CompletionSource::WalSync);

        // Assert
        assert!(matches!(
            response.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(RuntimeResponse::RangeScanResults {
                request_id: 76,
                results,
            }) if results.is_empty()
        ));
    }

    #[test]
    fn should_preserve_transaction_barrier_when_test_waiter_fails() {
        // Arrange
        let mut event_loop =
            create_event_loop_with_policy(cntryl_midge_durability::wal::DurabilityPolicy::Batched)
                .expect("create event loop");
        event_loop.state.begin_pending_transaction();
        let response = event_loop.routing.router.register(74, "WalAppend");
        let waiter = DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
            request_id: 74,
            sequence: 41,
        });
        let error =
            cntryl_midge_core::common::MidgeError::Internal("injected waiter failure".to_string());

        // Act
        event_loop.fail_durability_waiters(vec![waiter], &error);

        // Assert
        assert!(event_loop.state.pending_transaction_started());
        assert!(matches!(
            response.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(RuntimeResponse::Error {
                request_id: 74,
                error: cntryl_midge_core::common::MidgeError::Internal(message),
            }) if message == "injected waiter failure"
        ));
    }
}
