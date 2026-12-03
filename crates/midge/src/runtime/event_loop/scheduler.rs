use super::compaction::CompactionCoordinator;
use super::dispatch::RuntimeDispatcher;
use super::{EventLoop, HandleOutcome, HYBRID_STORAGE_POLL_INTERVAL};
use crate::runtime::RuntimeMsg;
use crossbeam::channel::{Receiver, Select, TryRecvError};
use std::time::Duration;

enum EventLoopWait {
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

        if self.publication.verification_barrier.token.is_some() {
            // Verification freezes layout maintenance, but group-commit fsync
            // does not change the layout being verified.
            return self.has_actionable_verification_work();
        }

        if self.has_ready_reserved_compaction() || self.committed_ddl_mirror_is_ready() {
            return true;
        }
        if self.flush_mirror_retry_timeout() == Some(Duration::ZERO) {
            return true;
        }
        if CompactionCoordinator::capture_retry_timeout(self) == Some(Duration::ZERO) {
            return true;
        }

        if self
            .actors
            .cloud_coordinator
            .cloud_wal_prune_worker
            .as_ref()
            .is_some_and(std::thread::JoinHandle::is_finished)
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
        if self
            .actors
            .cloud_coordinator
            .metadata_mirror
            .has_ready_result()
        {
            return true;
        }
        if !self
            .publication
            .publication_gate
            .blocks_validation_completion()
            && self.pipeline.validation.has_ready_result()
        {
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

        if self.actors.wal_actor.should_sync_batch() {
            return true;
        }
        if self.floor_deadline_timeout() == Some(Duration::ZERO) {
            return true;
        }

        if self.pipeline.durability.cloud_seal_retry_due() && self.state.wal.pending_writes > 0 {
            return true;
        }

        if self.actors.cloud_coordinator.cloud_wal.backlog().ready() {
            return true;
        }

        if self.background_maintenance_timeout() == Duration::ZERO {
            return true;
        }
        if self.metadata_retention_timeout() == Some(Duration::ZERO) {
            return true;
        }

        if self.state.has_due_immutable_flush_matching(|cf, id| {
            self.actors.flush_actor.can_start_or_resume(cf, id)
        }) && !self.flush_start_blocked(false)
        {
            return true;
        }

        if let Some(rx) = &self.actors.cloud_coordinator.hybrid_storage_events {
            if !rx.is_empty() {
                return true;
            }
        }

        false
    }

    fn has_actionable_verification_work(&self) -> bool {
        let due_sync = self.actors.wal_actor.should_sync_batch()
            && (self.actors.wal_actor.has_pending_data()
                || self.pipeline.durability.has_pending_waiters());
        due_sync
            || self.floor_deadline_timeout() == Some(Duration::ZERO)
            || self
                .actors
                .cloud_coordinator
                .hybrid_storage_events
                .as_ref()
                .is_some_and(|rx| !rx.is_empty())
    }

    pub(super) fn idle_progress_timeout(&self) -> Option<Duration> {
        if self.pipeline.wal_commits.has_pending_group() {
            return [
                self.pipeline.wal_commits.receipt_wait_timeout(),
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
            || !self.publication.flush_barrier_waiters.is_empty())
        .then_some(Duration::from_millis(100));
        if self.publication.verification_barrier.is_active() {
            // Verification deliberately freezes maintenance. Ignoring due
            // retry deadlines here makes the run loop block for the release
            // message instead of repeatedly timing out at zero duration. The
            // batched WAL sync deadline still applies.
            return [
                self.actors.wal_actor.sync_deadline_timeout(),
                self.floor_deadline_timeout(),
                authority_poll,
                CompactionCoordinator::manual_compaction_wait_timeout(self),
            ]
            .into_iter()
            .flatten()
            .min();
        }

        [
            self.actors.wal_actor.sync_deadline_timeout(),
            self.floor_deadline_timeout(),
            self.retry_deadlines().min(),
            self.flush_mirror_retry_timeout(),
            self.actors
                .cloud_coordinator
                .hybrid_storage
                .as_ref()
                .and_then(|storage| storage.next_upload_turn(HYBRID_STORAGE_POLL_INTERVAL)),
            // Terminal storage events can arrive before the prune thread
            // exits. Keep observing the handle after its last event so the
            // publication gate and queued manual requests cannot lose a wake.
            self.actors
                .cloud_coordinator
                .cloud_wal_prune_worker
                .as_ref()
                .map(|_| HYBRID_STORAGE_POLL_INTERVAL),
            self.actors
                .flush_actor
                .is_inflight()
                .then_some(Duration::from_millis(1)),
            self.actors
                .cloud_coordinator
                .metadata_mirror
                .is_running()
                .then_some(Duration::from_millis(1)),
            self.pipeline
                .validation
                .is_pending()
                .then_some(Duration::from_millis(1)),
            self.actors
                .compaction_publish_actor
                .is_inflight()
                .then_some(Duration::from_millis(1)),
            self.actors
                .compaction_actor
                .has_pending_compute()
                .then_some(Duration::from_millis(1)),
            authority_poll,
            self.metadata_retention_timeout(),
            CompactionCoordinator::manual_compaction_wait_timeout(self),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// All runtime-owned retry schedules observed by the idle run loop.
    fn retry_deadlines(&self) -> impl Iterator<Item = Duration> + '_ {
        [
            self.pipeline
                .durability
                .cloud_seal_deadline_timeout(self.state.wal.pending_writes),
            self.actors.gc_actor.retry_deadline_timeout(),
            self.actors
                .cloud_coordinator
                .cloud_wal
                .backlog()
                .retry_timeout(),
            self.state.flush_retry_deadline_timeout(),
            CompactionCoordinator::capture_retry_timeout(self),
            Some(self.background_maintenance_timeout()),
        ]
        .into_iter()
        .flatten()
    }

    pub(super) fn progress_pass(&mut self, msg_rx: &Receiver<RuntimeMsg>) {
        CompactionCoordinator::expire_manual_compaction_waiters(self);
        if self.publication.verification_barrier.token.is_some() {
            self.wake_write_stall_waiters();
            self.wake_flush_waiters_for_terminal_fencing();
            // Mutations stay deferred behind the barrier, so sync only what
            // is already in the WAL; do not drain queued writes into it.
            // Cloud acknowledgements still complete their waiters.
            self.record_due_sync_floor();
            self.sync_batched_wal_without_draining();
            self.drain_hybrid_storage_events();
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
        self.progress_wal_pipeline();
        if self.wal_group_in_flight() {
            self.drain_validation_results(&crossbeam::channel::never());
            return;
        }
        self.record_due_sync_floor();
        CompactionCoordinator::expire_manual_compaction_waiters(self);
        self.wake_write_stall_waiters();
        self.reap_compaction_compute_results();
        self.wake_flush_waiters_for_terminal_fencing();
        CompactionCoordinator::drain_publish_results(self);
        self.drain_flush_worker_results();
        self.retry_flush_mirrors_if_due();
        if let Some(msg_rx) = drain_writes_from {
            self.drain_validation_results(msg_rx);
        } else {
            self.drain_validation_results(&crossbeam::channel::never());
        }
        match drain_writes_from {
            Some(msg_rx) => self.sync_batched_wal_if_needed(msg_rx),
            None => self.sync_batched_wal_without_draining(),
        }
        self.maybe_flush_cloud_async_wal();
        self.drain_cloud_wal_upload_backlog();
        self.tick_hybrid_storage();
        self.drain_hybrid_storage_events();
        self.progress_committed_ddl_mirror();
        self.resume_reserved_compaction_if_ready();
        self.drain_cloud_wal_upload_backlog();
        let hybrid_storage = self.actors.cloud_coordinator.hybrid_storage.clone();
        self.actors
            .gc_actor
            .retry_failed_cloud_deletes_if_due(&mut self.state, hybrid_storage);
        self.retry_manifest_reclamation_if_due();
        self.drain_auto_flush_memtables();
        self.run_background_compaction_maintenance_if_due();
        self.schedule_metadata_retention_if_due();
        self.prefetch_flush_sst_names_if_due();
    }

    /// Whether the loop owns the WAL still enough to write a floor edit: no
    /// strict group in flight and the transition protocol `Ready`.
    fn sync_floor_writable(&self) -> bool {
        !self.wal_group_in_flight() && self.pipeline.wal_transition.ensure_ready().is_ok()
    }

    /// The floor's delay deadline, only while `record_due_sync_floor` would
    /// actually write. Counting it otherwise would spin the idle loop.
    pub(super) fn floor_deadline_timeout(&self) -> Option<Duration> {
        self.sync_floor_writable()
            .then(|| self.actors.wal_actor.floor_deadline_timeout())
            .flatten()
    }

    /// Record the amortized sync floor once its delay bound has passed.
    ///
    /// Safe only while the loop owns the WAL still (constraint C3): a strict
    /// group in flight holds the thread-bound writer root, and a sync or seal
    /// ticket means a transition is mid-flight. Either way the group's own
    /// completion or the transition's exact sync settles the floor, so the
    /// timer abstains and the next idle pass retries.
    pub(super) fn record_due_sync_floor(&mut self) {
        if !self.sync_floor_writable() {
            return;
        }
        if let Err(error) = self
            .actors
            .wal_actor
            .record_deferred_floor(&mut self.state, false)
        {
            tracing::error!(%error, "failed to record the amortized WAL sync floor");
            self.fence_wal_transition(&error, None);
        }
    }

    /// Make a deferred floor exact before a barrier that reads the ledger.
    /// With no deferred floor, including whenever the option is off, nothing
    /// happens.
    pub(super) fn record_deferred_sync_floor(
        &mut self,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        if !self.actors.wal_actor.has_unrecorded_floor() {
            return Ok(());
        }
        if self.wal_group_in_flight() {
            return Err(cntryl_midge_core::common::MidgeError::WriteStall(
                "WAL floor barrier is deferred while WAL work is in flight".into(),
            ));
        }
        self.pipeline.wal_transition.ensure_ready()?;
        let recorded = self
            .actors
            .wal_actor
            .record_deferred_floor(&mut self.state, true);
        if let Err(error) = &recorded {
            self.fence_wal_transition(error, None);
        }
        recorded
    }

    pub(super) fn retry_manifest_reclamation_if_due(&mut self) {
        if !self.actors.gc_actor.manifest_reclamation_retry_due() {
            return;
        }

        // Do not interleave with a flush/prune publication snapshot. Deferring
        // re-arms the idle wakeup instead of turning a busy publication gate
        // into a spin loop.
        if self.publication.publication_gate.is_active() {
            self.actors.gc_actor.defer_manifest_reclamation_retry();
            return;
        }

        let deadline = cntryl_midge_core::common::OperationDeadline::from_budget(
            self.routing.runtime_response_timeout,
        );
        let _ = self.retry_gc_within(&deadline);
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
            self.tick_hybrid_storage();
            self.drain_hybrid_storage_events();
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

    pub(super) fn restore_publication_deferred_message(&mut self) {
        if !self.shutdown.shutting_down
            && !self.publication.publication_gate.is_active()
            && self.publication.verification_barrier.token.is_none()
            && self.routing.pending_msg.is_none()
        {
            if let Some(index) = self
                .publication
                .publication_gate
                .next_restorable_index(|cf_id| {
                    self.column_family_publication_pipeline_active(cf_id)
                })
            {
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
        if !self.wal_group_in_flight() {
            if let Some(storage_rx) = &self.actors.cloud_coordinator.hybrid_storage_events {
                if let Ok(event) = storage_rx.try_recv() {
                    self.handle_storage_event(event);
                    return Some(HandleOutcome::Continue);
                }
            }
        }
        self.progress_pass(msg_rx);
        std::thread::sleep(Duration::from_micros(50));
        Some(HandleOutcome::Continue)
    }

    fn wait_for_runtime_event(
        &mut self,
        msg_rx: &Receiver<RuntimeMsg>,
        worker_msg_rx: &Receiver<RuntimeMsg>,
    ) -> EventLoopWait {
        let timeout = self.idle_progress_timeout();
        let validation_rx = self
            .validation_completion_receiver()
            .unwrap_or_else(crossbeam::channel::never);
        if self.pipeline.wal_commits.has_pending_group() {
            return self.wait_for_strict_wal_event(msg_rx, worker_msg_rx, &validation_rx, timeout);
        }
        let storage_rx = (!self.wal_group_in_flight())
            .then(|| self.actors.cloud_coordinator.hybrid_storage_events.clone())
            .flatten();
        if let Some(storage_rx) = storage_rx {
            if let Some(timeout) = timeout {
                crossbeam::channel::select! {
                    recv(validation_rx) -> completion => {
                        if let Ok(completion) = completion {
                            self.handle_validation_completion(completion, msg_rx);
                        }
                        EventLoopWait::Continue
                    }
                    recv(worker_msg_rx) -> msg => {
                        msg.map_or(EventLoopWait::Closed, EventLoopWait::Message)
                    }
                    recv(msg_rx) -> msg => {
                        msg.map_or(EventLoopWait::Closed, EventLoopWait::Message)
                    }
                    recv(storage_rx) -> event => {
                        self.handle_selected_storage_event(event);
                        EventLoopWait::Continue
                    }
                    default(timeout) => {
                        self.progress_pass(msg_rx);
                        EventLoopWait::Continue
                    }
                }
            } else {
                crossbeam::channel::select! {
                    recv(validation_rx) -> completion => {
                        if let Ok(completion) = completion {
                            self.handle_validation_completion(completion, msg_rx);
                        }
                        EventLoopWait::Continue
                    }
                    recv(worker_msg_rx) -> msg => {
                        msg.map_or(EventLoopWait::Closed, EventLoopWait::Message)
                    }
                    recv(msg_rx) -> msg => {
                        msg.map_or(EventLoopWait::Closed, EventLoopWait::Message)
                    }
                    recv(storage_rx) -> event => {
                        self.handle_selected_storage_event(event);
                        EventLoopWait::Continue
                    }
                }
            }
        } else if let Some(timeout) = timeout {
            crossbeam::channel::select! {
                recv(validation_rx) -> completion => {
                    if let Ok(completion) = completion {
                        self.handle_validation_completion(completion, msg_rx);
                    }
                    EventLoopWait::Continue
                }
                recv(worker_msg_rx) -> msg => {
                    msg.map_or(EventLoopWait::Closed, EventLoopWait::Message)
                }
                recv(msg_rx) -> msg => {
                    msg.map_or(EventLoopWait::Closed, EventLoopWait::Message)
                }
                default(timeout) => {
                    self.progress_pass(msg_rx);
                    EventLoopWait::Continue
                }
            }
        } else {
            crossbeam::channel::select! {
                recv(validation_rx) -> completion => {
                    if let Ok(completion) = completion {
                        self.handle_validation_completion(completion, msg_rx);
                    }
                    EventLoopWait::Continue
                }
                recv(worker_msg_rx) -> msg => {
                    msg.map_or(EventLoopWait::Closed, EventLoopWait::Message)
                }
                recv(msg_rx) -> msg => {
                    msg.map_or(EventLoopWait::Closed, EventLoopWait::Message)
                }
            }
        }
    }

    fn wait_for_strict_wal_event(
        &mut self,
        msg_rx: &Receiver<RuntimeMsg>,
        worker_msg_rx: &Receiver<RuntimeMsg>,
        validation_rx: &Receiver<super::validation::ValidationCompletion>,
        timeout: Option<Duration>,
    ) -> EventLoopWait {
        let mut select = Select::new();
        let receipt = self
            .pipeline
            .wal_commits
            .register_receipt(&mut select)
            .expect("pending WAL stage");
        let validation = select.recv(validation_rx);
        let worker = select.recv(worker_msg_rx);
        let request = select.recv(msg_rx);
        // Readiness includes disconnect and leaves the receipt for progress_wal_pipeline.
        let ready = match timeout {
            Some(timeout) => select.ready_timeout(timeout),
            None => Ok(select.ready()),
        };
        drop(select);
        match ready {
            Ok(index) if index == receipt => EventLoopWait::Continue,
            Ok(index) if index == validation => {
                if let Ok(completion) = validation_rx.try_recv() {
                    self.handle_validation_completion(completion, msg_rx);
                }
                EventLoopWait::Continue
            }
            Ok(index) if index == worker => EventLoopWait::receive_ready_message(worker_msg_rx),
            Ok(index) if index == request => EventLoopWait::receive_ready_message(msg_rx),
            Ok(_) => unreachable!("unregistered runtime event"),
            Err(_) => {
                self.progress_pass(msg_rx);
                EventLoopWait::Continue
            }
        }
    }

    fn handle_selected_storage_event(
        &mut self,
        event: Result<cntryl_midge_storage::StorageEvent, crossbeam::channel::RecvError>,
    ) {
        match event {
            Ok(event) => self.handle_storage_event(event),
            Err(_) => self.actors.cloud_coordinator.disconnect_storage_events(),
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

            if let Some(outcome) = self.run_actionable_pass(msg_rx, MAX_DRAIN_WRITES_ON_WAKE) {
                if outcome == HandleOutcome::Break {
                    break;
                }
                continue;
            }

            // Storage events are selected under the barrier too: their handler
            // takes only work that cannot change the verified layout.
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
