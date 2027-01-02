use super::compaction::CompactionCoordinator;
use super::dispatch::RuntimeDispatcher;
use super::{EventLoop, HandleOutcome};
use crate::runtime::RuntimeMsg;
use crossbeam::channel::{Receiver, Select, TryRecvError};
use std::time::Duration;

pub(super) enum EventLoopWait {
    Message(RuntimeMsg),
    Continue,
    Closed,
}

impl EventLoopWait {
    fn receive_ready_message(rx: &Receiver<RuntimeMsg>) -> Self {
        match rx.try_recv() {
            Ok(message) => Self::Message(message),
            Err(TryRecvError::Empty) => Self::Continue,
            Err(TryRecvError::Disconnected) => Self::Closed,
        }
    }
}

impl EventLoop {
    pub(super) fn has_actionable_work(&self) -> bool {
        if self.wal_group_in_flight() {
            return self.pipeline.memtable_apply.is_ready()
                || (self.routing.pending_msg.is_some() && !self.pending_message_waits_for_wal());
        }
        if CompactionCoordinator::manual_compaction_wait_timeout(self) == Some(Duration::ZERO) {
            return true;
        }
        if self.routing.pending_msg.is_some() {
            return true;
        }

        if self.parked_commit_timeout() == Some(Duration::ZERO) {
            return true;
        }

        if self.publication.verification_barrier.token.is_some() {
            // Verification freezes layout maintenance, but group-commit fsync
            // does not change the layout being verified.
            return self.has_actionable_batched_sync();
        }

        if CompactionCoordinator::publication_retry_timeout(self) == Some(Duration::ZERO)
            || CompactionCoordinator::manual_compaction_ready_to_resume(self)
        {
            return true;
        }

        if !self.pipeline.flush_worker_result_rx.is_empty() {
            return true;
        }
        if !self.publication.publication_gate.is_active()
            && (!self.pipeline.deferred_flush_results.is_empty()
                || self.publication.deferred_compaction_result.is_some())
        {
            return true;
        }
        if self.pipeline.validation.has_ready_result() {
            return true;
        }

        if !self.publication.compaction_publish_result_rx.is_empty() {
            return true;
        }
        if !self.publication.publication_gate.is_active()
            && !self.publication.compaction_publication.is_active()
            && self.actors.compaction_actor.has_ready_compute()
        {
            return true;
        }

        if self.has_actionable_batched_sync() || self.has_flushed_cloud_wait() {
            return true;
        }
        if self.pipeline.durability.cloud_seal_retry_due()
            && self.state.wal.pending_writes > 0
            && self.background_cloud_seal_can_start()
        {
            return true;
        }

        if self.background_maintenance_timeout() == Duration::ZERO {
            return true;
        }

        if self
            .state
            .has_due_immutable_flush_matching(|cf, id| self.flush_can_start_or_resume(cf, id))
            && !self.flush_start_blocked(false)
        {
            return true;
        }

        false
    }

    fn has_actionable_batched_sync(&self) -> bool {
        // An expired timer alone leaves the loop idle. Buffered WAL or a
        // durability waiter requires a sync once the batch window expires.
        self.batched_sync_due()
            && (self.actors.wal_actor.has_pending_data()
                || self.pipeline.durability.has_pending_waiters())
    }

    pub(super) fn idle_progress_timeout(&self) -> Option<Duration> {
        if self.pipeline.wal_commits.has_pending_group()
            || self.pipeline.memtable_apply.is_pending()
        {
            return [
                self.pipeline.wal_commits.receipt_wait_timeout(),
                self.pipeline.memtable_apply.deadline_timeout(),
                self.admission_expiry_timeout(),
                CompactionCoordinator::manual_compaction_wait_timeout(self),
            ]
            .into_iter()
            .flatten()
            .min();
        }
        if self.wal_group_in_flight() {
            return Some(Duration::from_millis(1));
        }
        // Lease loss can occur without a storage completion or pressure
        // change. Keep pending admission and flush barrier waiters observing
        // terminal authority even when no worker completion can arrive.
        let authority_poll = (!self.pipeline.write_stall_waiters.is_empty()
            || self.settle.has_waiters()
            || !self.parked.is_empty()
            || !self.publication.flush_barrier_waiters.is_empty()
            || !self.pipeline.durability.flush_waits().is_empty())
        .then_some(Duration::from_millis(100));
        if self.publication.verification_barrier.is_active() {
            // Verification deliberately freezes maintenance. Ignoring due
            // retry deadlines here makes the run loop block for the release
            // message instead of repeatedly timing out at zero duration. The
            // batched WAL sync deadline still applies.
            return [
                self.batched_sync_deadline_timeout(),
                self.buffered_sync_timeout(),
                authority_poll,
                self.publication_submit_timeout(),
                self.parked_commit_timeout(),
                CompactionCoordinator::manual_compaction_wait_timeout(self),
            ]
            .into_iter()
            .flatten()
            .min();
        }

        [
            self.batched_sync_deadline_timeout(),
            self.buffered_sync_timeout(),
            self.retry_deadlines().min(),
            authority_poll,
            self.publication_submit_timeout(),
            self.parked_commit_timeout(),
            CompactionCoordinator::manual_compaction_wait_timeout(self),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// All runtime-owned retry schedules observed by the idle run loop.
    fn retry_deadlines(&self) -> impl Iterator<Item = Duration> + '_ {
        [
            self.background_cloud_seal_can_start()
                .then(|| {
                    self.pipeline
                        .durability
                        .cloud_seal_deadline_timeout(self.state.wal.pending_writes)
                })
                .flatten(),
            self.flush_retry_timeout(false),
            CompactionCoordinator::publication_retry_timeout(self),
            Some(self.background_maintenance_timeout()),
        ]
        .into_iter()
        .flatten()
    }

    pub(super) fn flush_retry_timeout(&self, allow_during_shutdown: bool) -> Option<Duration> {
        if self.flush_start_blocked(allow_during_shutdown) {
            return None;
        }
        self.state
            .flush_retry_deadline_timeout(|cf, id| self.flush_can_start_or_resume(cf, id))
    }

    pub(super) fn progress_pass(&mut self, msg_rx: &Receiver<RuntimeMsg>) {
        CompactionCoordinator::expire_manual_compaction_waiters(self);
        if self.publication.verification_barrier.token.is_some() {
            self.progress_selected_publication();
            self.wake_write_stall_waiters();
            self.wake_flush_waiters_for_terminal_fencing();
            // Mutations stay deferred behind the barrier, so sync only what
            // is already in the WAL; do not drain queued writes into it.
            // Cloud acknowledgements still complete their waiters.
            self.sync_batched_wal_without_draining();
            return;
        }
        self.background_progress(Some(msg_rx));
    }

    /// The one list of background progress steps. The idle pass and the
    /// request fairness slot both run it, so a busy queue cannot starve a
    /// step the idle pass would have run. The idle pass may drain queued
    /// writes into its batched sync; the fairness slot runs after dispatch
    /// and leaves the queue in order.
    pub(super) fn background_progress(&mut self, drain_writes_from: Option<&Receiver<RuntimeMsg>>) {
        self.progress_cloud_seal();
        self.observe_upload_retries();
        self.progress_wal_pipeline();
        self.progress_selected_publication();
        if self.wal_group_in_flight() {
            self.refuse_expired_admissions();
            return;
        }
        self.idle_wal_progress(drain_writes_from);
    }

    /// Learn whether the provider refuses uploads, and say if a caller waits
    /// for them. A caller that gave up no longer counts.
    pub(super) fn observe_upload_retries(&mut self) {
        let Some(owner) = self.state.wal.cloud_owner() else {
            return;
        };
        let retrying = owner.retrying_upload();
        owner.set_awaited(retrying && self.uploads_are_awaited());
        self.state.note_upload_retries(retrying);
    }

    pub(super) fn uploads_are_awaited(&self) -> bool {
        let is_live = |request_id| self.routing.router.registered_at(request_id).is_some();
        let mut flushes = self.publication.flush_barrier_waiters.values().flatten();
        self.shutdown.shutting_down
            || !self.parked.is_empty()
            || !self.pipeline.write_stall_waiters.is_empty()
            || self.pipeline.durability.is_awaited(is_live)
            || flushes.any(|waiter| is_live(waiter.request_id))
    }

    /// The steps that need every admitted WAL group to be settled.
    pub(super) fn idle_wal_progress(&mut self, drain_writes_from: Option<&Receiver<RuntimeMsg>>) {
        CompactionCoordinator::expire_manual_compaction_waiters(self);
        self.wake_write_stall_waiters();
        // Let a caller's completed local build claim a free publication
        // turn before polling another compute ticket. Never wait for a build.
        if !self.publication.flush_barrier_waiters.is_empty()
            && self.state.wal.cloud_owner().is_none()
            && !self.publication.publication_gate.is_active()
        {
            self.drain_flush_worker_results();
        }
        self.reap_compaction_compute_results();
        self.wake_flush_waiters_for_terminal_fencing();
        CompactionCoordinator::drain_publish_results(self);
        self.drain_flush_worker_results();
        if let Some(msg_rx) = drain_writes_from {
            self.drain_validation_results(msg_rx);
        } else {
            self.drain_validation_results(&crossbeam::channel::never());
        }
        match drain_writes_from {
            Some(msg_rx) => self.sync_batched_wal_if_needed(msg_rx),
            None => self.sync_batched_wal_without_draining(),
        }
        self.resume_flushed_cloud_waits();
        self.maybe_flush_cloud_async_wal();
        self.drain_auto_flush_memtables();
        CompactionCoordinator::resume_manual_compaction_if_ready(self);
        self.run_background_compaction_maintenance_if_due();
    }

    /// Whether work that no caller waits for must stay out of the way of a
    /// control request, a publication, or a drop that waits for one.
    pub(super) fn optional_metadata_work_blocked(&self) -> bool {
        self.routing.pending_msg.is_some()
            || self.publication.publication_gate.is_active()
            || self.publication.verification_barrier.is_active()
            || !self
                .publication
                .publication_gate
                .deferred_messages_is_empty()
    }

    pub(super) fn compaction_compute_owned(&self) -> bool {
        self.state
            .active_compactions
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
            || !self.state.compaction.compacting_ssts.is_empty()
    }

    pub(super) fn record_wake_batch(&mut self, batch: usize) {
        self.state.diagnostics.record(|m| {
            m.record_event_loop_wake();
            m.record_event_loop_batch(batch as u64);
        });

        self.diagnostics.record_wake_batch(batch);
    }

    pub(super) fn process_one(
        &mut self,
        msg: RuntimeMsg,
        msg_rx: &Receiver<RuntimeMsg>,
    ) -> HandleOutcome {
        if self.publication.verification_barrier.token.is_none()
            && !self.wal_group_in_flight()
            && msg.is_mutation()
        {
            CompactionCoordinator::drain_publish_results(self);
            self.drain_flush_worker_results();
            self.maybe_flush_cloud_async_wal();
            self.run_background_compaction_maintenance_if_due();
        }
        let outcome = self.handle_runtime_msg(msg, msg_rx);
        if outcome == HandleOutcome::Continue {
            self.run_request_fairness_slot();
        }
        outcome
    }

    pub(super) fn process_restored_one(
        &mut self,
        msg: RuntimeMsg,
        msg_rx: &Receiver<RuntimeMsg>,
    ) -> HandleOutcome {
        // A restored message owns the publication turn that just became
        // available. Running maintenance before dispatch can start another
        // flush and re-defer the same request forever under steady flush debt.
        let outcome = self.handle_runtime_msg(msg, msg_rx);
        if outcome == HandleOutcome::Continue {
            self.run_request_fairness_slot();
        }
        outcome
    }

    pub(super) fn process_pending_message(
        &mut self,
        msg_rx: &Receiver<RuntimeMsg>,
    ) -> Option<HandleOutcome> {
        if self.pending_message_waits_for_wal() {
            return None;
        }
        let message = self.routing.pending_msg.take()?;
        Some(self.process_restored_one(message, msg_rx))
    }

    /// One turn for a test that owns the loop, in the order of `run`: worker
    /// messages, a restored message, then background progress. While a restored
    /// message waits, no flush or other maintenance may start.
    #[cfg(test)]
    pub(super) fn run_turn_for_test(
        &mut self,
        worker_msg_rx: &Receiver<RuntimeMsg>,
        msg_rx: &Receiver<RuntimeMsg>,
    ) {
        while let Ok(message) = worker_msg_rx.try_recv() {
            self.process_one(message, msg_rx);
        }
        self.restore_publication_deferred_message();
        self.process_pending_message(msg_rx);
        self.release_submission_turns();
        self.background_progress(Some(msg_rx));
    }

    pub(super) fn run_request_fairness_slot(&mut self) {
        CompactionCoordinator::expire_manual_compaction_waiters(self);
        if self.publication.verification_barrier.token.is_some() {
            // Allowed control traffic can keep the idle timer from firing.
            // Admission waiters still observe fencing while layout is frozen.
            self.wake_write_stall_waiters();
            self.wake_flush_waiters_for_terminal_fencing();
            return;
        }
        // A continuously non-empty request queue must not starve background
        // durability and storage progress. Run this bounded slot only after
        // dispatch so a restored control request keeps the publication turn
        // that made it eligible.
        self.background_progress(None);
    }

    pub(super) fn handle_runtime_msg(
        &mut self,
        msg: RuntimeMsg,
        msg_rx: &Receiver<RuntimeMsg>,
    ) -> HandleOutcome {
        RuntimeDispatcher::handle(self, msg, msg_rx)
    }

    pub(super) fn process_wake_msg(
        &mut self,
        msg: RuntimeMsg,
        msg_rx: &Receiver<RuntimeMsg>,
        max_drain: usize,
    ) -> HandleOutcome {
        let mut batch = 1usize;
        let outcome = self.process_one(msg, msg_rx);

        if outcome == HandleOutcome::Break {
            self.record_wake_batch(batch);
            return outcome;
        }

        let drained = if self.publication.verification_barrier.token.is_some()
            || self.routing.pending_msg.is_some()
        {
            0
        } else {
            self.drain_pending_writes(msg_rx, max_drain)
        };
        batch += drained;
        self.record_wake_batch(batch);
        outcome
    }

    /// The request deferred behind publication that can run as soon as the
    /// gate is free. A drop whose family still has work in flight cannot.
    pub(super) fn next_restorable_deferred_message(&self) -> Option<usize> {
        self.publication
            .publication_gate
            .next_restorable_index(|cf_id| self.column_family_publication_pipeline_active(cf_id))
    }

    pub(super) fn restore_publication_deferred_message(&mut self) {
        if !self.shutdown.shutting_down
            && !self.publication.publication_gate.is_active()
            && self.publication.verification_barrier.token.is_none()
            && self.routing.pending_msg.is_none()
        {
            if let Some(index) = self.next_restorable_deferred_message() {
                self.routing.pending_msg = self.publication.publication_gate.finish_at(index);
            }
        }
    }

    pub(super) fn run_actionable_pass(
        &mut self,
        msg_rx: &Receiver<RuntimeMsg>,
        max_drain_writes: usize,
    ) -> Option<HandleOutcome> {
        if !self.has_actionable_work() {
            return None;
        }
        match msg_rx.try_recv() {
            Ok(msg) => return Some(self.process_wake_msg(msg, msg_rx, max_drain_writes)),
            Err(TryRecvError::Disconnected) => return Some(HandleOutcome::Break),
            Err(TryRecvError::Empty) => {}
        }
        self.progress_pass(msg_rx);
        std::thread::sleep(Duration::from_micros(50));
        Some(HandleOutcome::Continue)
    }

    pub(super) fn wait_for_runtime_event(
        &mut self,
        msg_rx: &Receiver<RuntimeMsg>,
        worker_msg_rx: &Receiver<RuntimeMsg>,
    ) -> EventLoopWait {
        let timeout = self.idle_progress_timeout();
        let validation_rx = self.validation_completion_receiver();
        let wal_in_flight = self.wal_group_in_flight();
        let mut select = Select::new();
        let request = select.recv(msg_rx);
        let worker = select.recv(worker_msg_rx);
        let validation = validation_rx.as_ref().map(|rx| select.recv(rx));
        let wal = self.pipeline.wal_commits.register_receipt(&mut select);
        self.register_selected_receipt(&mut select);
        self.register_buffered_sync(&mut select);
        self.pipeline
            .memtable_apply
            .register_completion(&mut select);
        if !wal_in_flight && !self.publication.verification_barrier.is_active() {
            self.register_maintenance_completions(&mut select);
        }
        // Observe readiness without removing owned maintenance and WAL receipts.
        let ready = match timeout {
            Some(timeout) => select.ready_timeout(timeout).ok(),
            None => Some(select.ready()),
        };
        drop(select);
        let Some(index) = ready else {
            self.progress_pass(msg_rx);
            return EventLoopWait::Continue;
        };
        if index == request {
            return EventLoopWait::receive_ready_message(msg_rx);
        }
        if index == worker {
            return EventLoopWait::receive_ready_message(worker_msg_rx);
        }
        if Some(index) == validation {
            if let Some(completion) = validation_rx.and_then(|rx| rx.try_recv().ok()) {
                self.handle_validation_completion(completion, msg_rx);
            }
        } else if Some(index) != wal {
            self.progress_pass(msg_rx);
        }
        EventLoopWait::Continue
    }

    fn register_maintenance_completions<'a>(&'a self, select: &mut Select<'a>) {
        if self.actors.flush_actor.is_inflight() {
            select.recv(&self.pipeline.flush_worker_result_rx);
        }
        if self.actors.compaction_publisher.is_inflight() {
            select.recv(&self.publication.compaction_publish_result_rx);
        }
        if !self.publication.publication_gate.is_active()
            && !self.publication.compaction_publication.is_active()
        {
            self.actors
                .compaction_actor
                .register_compute_completions(select);
        }
    }

    /// Main event loop — runs until Shutdown message or channel close.
    pub fn run(&mut self, msg_rx: &Receiver<RuntimeMsg>, worker_msg_rx: &Receiver<RuntimeMsg>) {
        // Bound write coalescing by a fairness quantum. Thousands of local
        // writes are cheap, but the same wake on cloud durability can consume
        // an entire control-request deadline before yielding.
        const MAX_DRAIN_WRITES_ON_WAKE: usize = 64;

        loop {
            // Worker completions can remain continuously ready. Settle the
            // ordered WAL prefix before admitting another worker message so
            // a receipt or its deadline cannot be starved by that traffic.
            self.progress_wal_pipeline();
            self.publish_progress_snapshots(false);
            if let Ok(message) = worker_msg_rx.try_recv() {
                if RuntimeDispatcher::handle(self, message, msg_rx) == HandleOutcome::Break {
                    break;
                }
                continue;
            }
            self.restore_verification_deferred_message();
            self.restore_publication_deferred_message();
            if let Some(outcome) = self.process_pending_message(msg_rx) {
                if outcome == HandleOutcome::Break {
                    break;
                }
                continue;
            }

            // Before anything can block: what an answer or an admission made
            // due.
            self.release_submission_turns();
            if let Some(message) = self.next_due_confirmation() {
                if RuntimeDispatcher::handle(self, message, msg_rx) == HandleOutcome::Break {
                    break;
                }
                continue;
            }

            if let Some(outcome) = self.run_actionable_pass(msg_rx, MAX_DRAIN_WRITES_ON_WAKE) {
                if outcome == HandleOutcome::Break {
                    break;
                }
                continue;
            }

            let msg = match self.wait_for_runtime_event(msg_rx, worker_msg_rx) {
                EventLoopWait::Message(msg) => msg,
                EventLoopWait::Continue => continue,
                EventLoopWait::Closed => break,
            };

            let outcome = self.process_wake_msg(msg, msg_rx, MAX_DRAIN_WRITES_ON_WAKE);
            if outcome == HandleOutcome::Break {
                break;
            }
        }

        tracing::debug!("Runtime message channel closed — exiting event loop");
    }
}
