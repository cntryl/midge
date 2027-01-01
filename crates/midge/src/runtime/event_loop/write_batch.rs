//! Write batching and backpressure — group commit drain and write stall management
//!
//! Contains `drain_pending_writes` (opportunistic write coalescing for group commit)
//! and `wake_write_stall_waiters` (backpressure release).

use super::super::{ConflictPolicy, RuntimeMsg, RuntimeResponse, TransactionOp};
use super::durability_sync::AppliedTransaction;
use super::wal::ApplyTransactionRequest;
use super::EventLoop;
use crate::runtime::actors::wal::StagedWriteOverlay;
use crate::runtime::transaction_spill::TransactionMemoryCharge;
use cntryl_midge_core::common::MidgeError;
use cntryl_midge_core::common::WriteStallReason;
use crossbeam::channel::{Receiver, TryRecvError};
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::time::{Duration, Instant};

const EXPLICIT_TRANSACTION_COALESCE_TARGET: usize = 8;
const EXPLICIT_TRANSACTION_COALESCE_BUSY_WINDOW: Duration = Duration::from_micros(100);
const EXPLICIT_TRANSACTION_COALESCE_IDLE_WAIT: Duration = Duration::from_micros(5);
const LOCAL_STRICT_GROUP_COMMIT_CANDIDATE_WINDOWS_US: [u64; 5] = [0, 10, 25, 50, 100];
const LOCAL_STRICT_GROUP_COMMIT_SELECTED_WINDOW_INDEX: usize = 4;
const LOCAL_STRICT_GROUP_COMMIT_WINDOW: Duration = Duration::from_micros(
    LOCAL_STRICT_GROUP_COMMIT_CANDIDATE_WINDOWS_US[LOCAL_STRICT_GROUP_COMMIT_SELECTED_WINDOW_INDEX],
);

/// Outcome of one applied transaction, owned by the drain path until it is
/// acknowledged.
///
/// The drain path handles exactly one kind of message — `ApplyTransaction` — so
/// this is a struct rather than a message-shaped enum: there is no second,
/// test-only production write to model.
struct WriteResult {
    last_sequence: u64,
    op_count: usize,
    deferred: bool,
    touched_cfs: Vec<cntryl_midge_core::types::ColumnFamilyId>,
}

impl EventLoop {
    pub(super) fn transaction_cf_ids(
        ops: &[TransactionOp],
    ) -> Vec<cntryl_midge_core::types::ColumnFamilyId> {
        let mut seen = HashSet::new();
        ops.iter()
            .filter_map(|op| {
                let cf_id = match op {
                    TransactionOp::Put { cf_id, .. }
                    | TransactionOp::Delete { cf_id, .. }
                    | TransactionOp::DeleteRange { cf_id, .. } => *cf_id,
                };
                seen.insert(cf_id).then_some(cf_id)
            })
            .collect()
    }

    pub(super) fn write_stall_hint_for_cfs(
        &self,
        cf_ids: &[cntryl_midge_core::types::ColumnFamilyId],
    ) -> bool {
        cf_ids.iter().any(|cf_id| self.should_stall_writes(*cf_id))
    }

    pub(super) fn should_stall_writes(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> bool {
        self.visit_write_pressure(cf_id, |_| ControlFlow::Break(()))
            .is_break()
    }

    fn visit_write_pressure(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        mut visit: impl FnMut(u8) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        use crate::runtime::write_admission::{PRESSURE_CLOUD_CAPACITY, PRESSURE_CLOUD_WAL};
        self.state.visit_write_pressure(cf_id, &mut visit)?;
        if self.cloud_wal_backlogged() {
            visit(PRESSURE_CLOUD_WAL)?;
        }
        if self.cloud_capacity_stalled() {
            visit(PRESSURE_CLOUD_CAPACITY)?;
        }
        ControlFlow::Continue(())
    }

    /// Whether the local disk budget of a cloud database refuses new writes.
    pub(super) fn cloud_capacity_stalled(&self) -> bool {
        self.actors
            .wal_actor
            .storage_budget()
            .is_some_and(|storage| {
                storage.write_capacity_stalled(|| {
                    (!self.wal_group_in_flight()).then(|| {
                        self.actors
                            .wal_actor
                            .reclaimable_cloud_wal_bytes(&self.state)
                    })
                })
            })
    }

    pub(super) fn write_pressure_mask(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> u8 {
        let mut mask = 0;
        let _ = self.visit_write_pressure(cf_id, |cause| {
            mask |= cause;
            ControlFlow::Continue(())
        });
        mask
    }

    /// A spill may have to wait for a family hold before its resource checks.
    /// Check authority first, before inspecting the staged source.
    pub(super) fn check_transaction_authority(&self) -> Result<(), MidgeError> {
        self.check_lease_health()?;
        self.check_cloud_wal_admission().inspect_err(|error| {
            if matches!(error, MidgeError::WriteStall(_)) {
                self.state.diagnostics.record_write_admission_rejection(
                    crate::diagnostics::WriteAdmissionRejection::CloudWal,
                );
            }
        })
    }

    pub(super) fn ensure_l0_write_admission(
        &self,
        cf_ids: &[cntryl_midge_core::types::ColumnFamilyId],
    ) -> Result<(), MidgeError> {
        if !cf_ids.is_empty() && self.state.write_pressure.admission.hard_pending_limit() {
            self.state.diagnostics.record(
                cntryl_midge_core::telemetry::metrics::Metrics::record_write_stall_compaction,
            );
            return Err(MidgeError::write_stall(
                WriteStallReason::CompactionDebt,
                format!(
                    "pending compaction debt reached its configured hard limit ({} bytes)",
                    self.state.write_pressure.admission.pending_bytes()
                ),
            ));
        }
        for cf_id in cf_ids {
            if self.state.retired_memtables.used() != 0
                && self.state.is_total_memtable_hard_limit_exceeded()
            {
                return Err(MidgeError::from(
                    cntryl_midge_core::common::WriteStall::new(
                        WriteStallReason::MemtableMemory,
                        "memtable memory is held by retired generations".into(),
                    )
                    .with_family(*cf_id),
                ));
            }
            if self.state.l0_write_slot_unavailable(*cf_id) {
                self.state.diagnostics.record_write_admission_rejection(
                    crate::diagnostics::WriteAdmissionRejection::L0,
                );
                self.state.diagnostics.record(|m| {
                    m.record_write_stall_compaction();
                });
                return Err(MidgeError::from(
                    cntryl_midge_core::common::WriteStall::new(
                        WriteStallReason::L0Slots,
                        format!(
                            "column family {cf_id} has no free L0 slot ({}/{})",
                            self.state.l0_slot_usage(*cf_id),
                            self.state.l0_hard_ceiling()
                        ),
                    )
                    .with_family(*cf_id),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn wake_write_stall_waiters(&mut self) {
        // Avoid borrowing issues by snapshotting keys.
        let cf_ids: Vec<cntryl_midge_core::types::ColumnFamilyId> =
            self.pipeline.write_stall_waiters.column_families();

        self.wake_settle_waiters_for_terminal_fencing();
        self.progress_parked_commits();
        for cf_id in cf_ids {
            if self.check_lease_health().is_ok() && self.should_stall_writes(cf_id) {
                continue;
            }

            for wait_request_id in self.pipeline.write_stall_waiters.take_column_family(cf_id) {
                let response = match self.check_lease_health() {
                    Ok(()) => RuntimeResponse::Ok {
                        request_id: wait_request_id,
                    },
                    Err(error) => RuntimeResponse::Error {
                        request_id: wait_request_id,
                        error,
                    },
                };
                self.respond(wait_request_id, response);
            }
        }
    }

    /// Opportunistically drain pending *write* messages from the channel.
    ///
    /// This improves group commit by coalescing bursts of concurrent writers into a single WAL sync.
    /// If a non-write message is encountered, it is stashed in `self.routing.pending_msg` to preserve FIFO
    /// semantics (since we cannot "un-recv" with crossbeam channels).
    pub(super) fn drain_pending_writes(
        &mut self,
        msg_rx: &Receiver<RuntimeMsg>,
        max: usize,
    ) -> usize {
        if self.wal_group_in_flight() {
            return 0;
        }
        if self.actors.wal_actor.is_cloud_async() {
            return 0;
        }
        // A fenced runtime must not pull writes around dispatch, which is the
        // only place a rejected write is answered in queue order.
        if self.check_lease_health().is_err() {
            return 0;
        }

        // IMPORTANT: If we already have a buffered non-write message, do not `try_recv()`.
        // Otherwise we could consume another non-write message and have nowhere to stash it.
        // The stashed message is always consumed on the next main-loop recv (see event_loop mod).
        if self.routing.pending_msg.is_some() {
            return 0;
        }

        let mut drained = 0usize;

        while drained < max {
            if self.wal_group_in_flight() {
                break;
            }
            if self.routing.pending_msg.is_some() {
                break;
            }

            match self.drain_one_pending_write(msg_rx, max - drained) {
                DrainOutcome::WritesHandled(count) => drained += count,
                DrainOutcome::StashedNonWrite | DrainOutcome::ChannelEmpty => break,
            }
        }

        if drained > 0 && self.diagnostics.trace_enabled {
            tracing::trace!(drained, "drained pending writes");
        }

        if drained > 0 {
            self.drain_auto_flush_memtables();
        }

        drained
    }

    fn drain_one_pending_write(
        &mut self,
        msg_rx: &Receiver<RuntimeMsg>,
        max: usize,
    ) -> DrainOutcome {
        if self.routing.pending_msg.is_some() {
            return DrainOutcome::StashedNonWrite;
        }

        match msg_rx
            .try_recv()
            .inspect(|msg| self.note_commit_received(msg))
        {
            Ok(RuntimeMsg::ApplyTransaction {
                request_id,
                ops,
                charge,
                assertions,
                durability_policy,
                start_sequence,
                conflict_policy,
                response_tx,
                caller_span,
            }) => {
                let caller = self.note_commit_caller(caller_span);
                if let Some(response_tx) = response_tx {
                    self.register_inline_response(request_id, response_tx);
                }

                let handled = self.apply_transaction_with_coalescing(
                    msg_rx,
                    ApplyTransactionRequest {
                        request_id,
                        ops,
                        charge,
                        assertions,
                        durability_policy,
                        start_sequence,
                        conflict_policy,
                        validation: None,
                        caller,
                    },
                    max,
                );
                DrainOutcome::WritesHandled(handled)
            }
            Ok(other) => {
                if self.routing.pending_msg.is_none() {
                    self.routing.pending_msg = Some(other);
                }
                DrainOutcome::StashedNonWrite
            }
            Err(TryRecvError::Empty | TryRecvError::Disconnected) => DrainOutcome::ChannelEmpty,
        }
    }

    pub(super) fn apply_transaction_with_coalescing(
        &mut self,
        msg_rx: &Receiver<RuntimeMsg>,
        initial: ApplyTransactionRequest,
        max: usize,
    ) -> usize {
        let started = Instant::now();
        let handled = self.apply_transaction_with_coalescing_inner(msg_rx, initial, max);
        self.state.diagnostics.record(|metrics| {
            metrics.record_event_loop_write_service(
                u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            );
        });
        handled
    }

    fn apply_transaction_with_coalescing_inner(
        &mut self,
        msg_rx: &Receiver<RuntimeMsg>,
        initial: ApplyTransactionRequest,
        max: usize,
    ) -> usize {
        if max == 0 {
            return 0;
        }
        let Some(initial) = self.defer_transaction_behind_wal(initial) else {
            return 1;
        };
        let Some(initial) = self.prepare_detached_validation(initial) else {
            return 1;
        };
        self.settle_buffered_sync_before_append(initial.durability_policy);

        let Some(coalescing_key) = self.transaction_coalescing_key(&initial) else {
            self.apply_single_transaction_request(initial);
            return 1;
        };

        let mut batch = CoalescedTransactionBatch::new(coalescing_key);

        match self.prepare_transaction_for_coalescing(
            initial,
            batch.coalescing_key,
            &batch.prepared,
            &mut batch.staged_writes,
            &mut batch.staged_growth,
        ) {
            PrepareOutcome::Prepared {
                request_id,
                prepared_transaction,
                touched_cfs,
                charge,
                caller,
            } => {
                batch.push_prepared(
                    request_id,
                    *prepared_transaction,
                    touched_cfs,
                    charge,
                    caller,
                );
            }
            PrepareOutcome::Fallback(request) => {
                self.apply_single_transaction_request(request);
                return 1;
            }
            PrepareOutcome::Error { request_id, error } => {
                self.finish_drained_write(request_id, Err(error));
                return 1;
            }
            PrepareOutcome::Parked => return 1,
        }

        let collect_window = coalescing_key.collect_window(msg_rx.is_empty());
        if matches!(
            coalescing_key.durability_policy,
            cntryl_midge_durability::wal::DurabilityPolicy::Strict
        ) {
            cntryl_midge_core::failpoints::fail_point!(
                "midge::runtime::strict_group_before_collect"
            );
        }
        let limit = if self.actors.wal_actor.is_cloud_async() {
            max.min(EXPLICIT_TRANSACTION_COALESCE_TARGET)
        } else {
            max
        };
        self.collect_coalesced_transaction_batch(msg_rx, limit, &mut batch, collect_window);
        self.finish_coalesced_transaction_batch(batch)
    }

    fn transaction_coalescing_key(
        &self,
        request: &ApplyTransactionRequest,
    ) -> Option<TransactionCoalescingKey> {
        self.actors
            .wal_actor
            .coalesced_transaction_durability(request.durability_policy)
            .map(|durability_policy| TransactionCoalescingKey {
                durability_policy,
                has_start_sequence: request.start_sequence.is_some(),
                conflict_policy: request.conflict_policy,
            })
    }

    fn collect_coalesced_transaction_batch(
        &mut self,
        msg_rx: &Receiver<RuntimeMsg>,
        max: usize,
        batch: &mut CoalescedTransactionBatch,
        explicit_collect_window: Option<Duration>,
    ) {
        let collect_until = explicit_collect_window.map(|window| Instant::now() + window);

        while batch.handled < max
            && self.has_buffered_sync_room(batch.wal_bytes)
            && self.has_segment_room(batch.wal_bytes)
        {
            // A prior progress pass may have filled the single FIFO lookahead
            // slot before dispatching the current transaction. Do not consume
            // another message until the run loop restores that request.
            if self.routing.pending_msg.is_some() {
                break;
            }
            let next = if self.has_deferred_wal_messages() {
                let Some(message) = self.take_deferred_transaction_for_wal_group() else {
                    break;
                };
                Ok(message)
            } else {
                msg_rx.try_recv()
            };
            match next {
                Ok(msg) => {
                    if !self.collect_coalesced_transaction_msg(msg, batch) {
                        break;
                    }
                }
                Err(TryRecvError::Disconnected) => break,
                Err(TryRecvError::Empty) => {
                    if collect_until.is_none()
                        || batch.handled >= EXPLICIT_TRANSACTION_COALESCE_TARGET
                    {
                        break;
                    }

                    let Some(collect_until) = collect_until else {
                        break;
                    };
                    let now = Instant::now();
                    if now >= collect_until {
                        break;
                    }

                    let wait_for = collect_until
                        .saturating_duration_since(now)
                        .min(EXPLICIT_TRANSACTION_COALESCE_IDLE_WAIT);
                    match msg_rx.recv_timeout(wait_for) {
                        Ok(msg) => {
                            if !self.collect_coalesced_transaction_msg(msg, batch) {
                                break;
                            }
                        }
                        Err(crossbeam::channel::RecvTimeoutError::Timeout) => {}
                        Err(crossbeam::channel::RecvTimeoutError::Disconnected) => break,
                    }
                }
            }
        }
    }

    /// A group goes into one segment. Without this, many callers at once
    /// could make one that its upload has no memory for.
    fn has_segment_room(&self, staged: usize) -> bool {
        let open = self.actors.wal_actor.bytes_since_sync();
        self.pipeline
            .durability
            .segment_has_room(open.saturating_add(staged))
    }

    fn collect_coalesced_transaction_msg(
        &mut self,
        msg: RuntimeMsg,
        batch: &mut CoalescedTransactionBatch,
    ) -> bool {
        // Finish the current prefix before changing its grant. The next
        // dispatch reserves for this request in FIFO order.
        self.note_commit_received(&msg);
        if self.cache_grant_needed(&msg).is_some() {
            self.routing.pending_msg = Some(msg);
            return false;
        }
        match msg {
            RuntimeMsg::ApplyTransaction {
                request_id,
                ops,
                charge,
                assertions,
                durability_policy,
                start_sequence,
                conflict_policy,
                response_tx,
                caller_span,
            } => {
                let caller = self.note_commit_caller(caller_span);
                if let Some(response_tx) = response_tx {
                    self.register_inline_response(request_id, response_tx);
                }

                let request = ApplyTransactionRequest {
                    request_id,
                    ops,
                    charge,
                    assertions,
                    durability_policy,
                    start_sequence,
                    conflict_policy,
                    validation: None,
                    caller,
                };
                match self.prepare_transaction_for_coalescing(
                    request,
                    batch.coalescing_key,
                    &batch.prepared,
                    &mut batch.staged_writes,
                    &mut batch.staged_growth,
                ) {
                    PrepareOutcome::Prepared {
                        request_id,
                        prepared_transaction,
                        touched_cfs,
                        charge,
                        caller,
                    } => {
                        batch.push_prepared(
                            request_id,
                            *prepared_transaction,
                            touched_cfs,
                            charge,
                            caller,
                        );
                        true
                    }
                    PrepareOutcome::Fallback(request) => {
                        batch.fallback_request = Some(request);
                        false
                    }
                    PrepareOutcome::Error { request_id, error } => {
                        batch.deferred_error = Some((request_id, error));
                        false
                    }
                    PrepareOutcome::Parked => true,
                }
            }
            // Anything that is not another coalescable `ApplyTransaction` ends the
            // batch: it is stashed for the main loop, which runs it through
            // `RuntimeDispatcher::handle` and therefore through both runtime gates.
            other => {
                if self.routing.pending_msg.is_none() {
                    self.routing.pending_msg = Some(other);
                }
                false
            }
        }
    }

    fn finish_coalesced_transaction_batch(
        &mut self,
        mut batch: CoalescedTransactionBatch,
    ) -> usize {
        let retained = crate::runtime::actors::wal::WalActor::prepared_retained_bytes(
            &batch.prepared,
            self.state.wal.selected.is_some(),
        );
        let policy = batch.coalescing_key.durability_policy;
        if self.supports_detached_commit(policy)
            && retained <= super::wal_pipeline::MAX_INFLIGHT_GROUP_BYTES
        {
            return self.start_wal_pipeline_batch(batch, retained, policy);
        }
        let prepared = std::mem::take(&mut batch.prepared);
        let outcome = self
            .actors
            .wal_actor
            .append_prepared_transaction_group(&mut self.state, prepared);
        self.finish_coalesced_transaction_outcome(batch, outcome, None)
    }

    pub(super) fn finish_coalesced_transaction_outcome(
        &mut self,
        batch: CoalescedTransactionBatch,
        outcome: cntryl_midge_core::common::MidgeResult<
            crate::runtime::actors::wal::PreparedGroupOutcome,
        >,
        retained: Option<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    ) -> usize {
        let CoalescedTransactionBatch {
            coalescing_key,
            staged_writes: _,
            staged_growth: _,
            prepared: _,
            charges,
            mut touched_cfs,
            request_ids,
            mut handled,
            fallback_request,
            deferred_error,
            mut callers,
            wal_bytes: _,
        } = batch;
        // The raw prepared bytes have either moved into apply or were dropped
        // with the batch. Release their admission charge before a fallback
        // starts another group; it must not contend with a settled prefix.
        drop(retained);
        drop(charges);
        self.pipeline.wal_commits.release_admitting();

        let (applied, failure) = match outcome {
            Ok(outcome) => (outcome.applied, outcome.failure),
            Err(error) => (Vec::new(), Some(error)),
        };

        // Units applied before a failure are visible. A synced one is durable
        // and replay keeps it whole, so it is acknowledged like any other. A
        // deferred (`Batched`) one is written but not synced when the failure
        // fences the WAL, and no later sync will run, so its durability is
        // unknown and its caller gets `Timeout`, not an acknowledgement.
        if !applied.is_empty() {
            let families = applied
                .iter()
                .filter_map(|result| touched_cfs.get(&result.request_id))
                .flatten()
                .copied()
                .collect::<std::collections::HashSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            self.publish_snapshots_for(&families);
        }
        let applied_ids = applied
            .iter()
            .map(|result| result.request_id)
            .collect::<std::collections::HashSet<_>>();
        for result in applied {
            if failure.is_some() && result.deferred {
                self.settle_applied_write(result.request_id, true);
                self.handle_write_error(
                    result.request_id,
                    MidgeError::OutcomeUnknown(
                        "the transaction is applied but the WAL was fenced before its \
                         frame was synced; it may be lost in a crash"
                            .to_string(),
                    ),
                );
                continue;
            }
            let touched_cfs = touched_cfs.remove(&result.request_id).unwrap_or_default();
            let caller = take_caller(&mut callers, result.request_id);
            let policy = Some(coalescing_key.durability_policy);
            self.note_logged_commit(caller, policy, result.op_count);
            self.finish_drained_write_after_publish(
                result.request_id,
                Ok(WriteResult {
                    last_sequence: result.last_sequence,
                    op_count: result.op_count,
                    deferred: result.deferred,
                    touched_cfs,
                }),
            );
        }

        if self.actors.wal_actor.is_cloud_async() && failure.is_none() {
            // A continuously queued writer must still yield at a cloud seal boundary.
            self.drain_auto_flush_memtables();
            self.maybe_flush_cloud_async_wal();
        }

        match failure {
            None => {
                if let Some((request_id, error)) = deferred_error {
                    self.finish_drained_write(request_id, Err(error));
                    handled += 1;
                }

                if let Some(request) = fallback_request {
                    self.apply_single_transaction_request(request);
                    handled += 1;
                }
            }
            Some(error) => {
                for request_id in request_ids {
                    if !applied_ids.contains(&request_id) {
                        self.finish_drained_write(request_id, Err(error.replay()));
                    }
                }

                if let Some((request_id, error)) = deferred_error {
                    self.finish_drained_write(request_id, Err(error));
                    handled += 1;
                }

                if let Some(request) = fallback_request {
                    self.finish_drained_write(request.request_id, Err(not_attempted(error)));
                    handled += 1;
                }
            }
        }

        handled
    }

    pub(super) fn fail_coalesced_transaction_responses(
        &self,
        batch: &CoalescedTransactionBatch,
        error: &MidgeError,
    ) {
        for &request_id in &batch.request_ids {
            self.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: error.replay(),
                },
            );
        }
        if let Some((request_id, deferred)) = &batch.deferred_error {
            self.respond(
                *request_id,
                RuntimeResponse::Error {
                    request_id: *request_id,
                    error: deferred.replay(),
                },
            );
        }
        if let Some(request) = &batch.fallback_request {
            self.respond(
                request.request_id,
                RuntimeResponse::Error {
                    request_id: request.request_id,
                    error: not_attempted(error.replay()),
                },
            );
        }
    }

    fn prepare_transaction_for_coalescing(
        &mut self,
        request: ApplyTransactionRequest,
        coalescing_key: TransactionCoalescingKey,
        earlier: &[crate::runtime::actors::wal::PreparedTransactionAppend],
        staged_writes: &mut StagedWriteOverlay,
        staged_growth: &mut HashMap<u32, usize>,
    ) -> PrepareOutcome {
        if request.ops.is_empty()
            || self.transaction_coalescing_key(&request) != Some(coalescing_key)
            || self.validation_would_defer(&request)
        {
            return PrepareOutcome::Fallback(request);
        }

        let request_id = request.request_id;
        let touched_cfs = Self::transaction_cf_ids(&request.ops);
        if let Err(error) = self
            .admit_transaction(&touched_cfs)
            .and_then(|()| self.admit_waiting_commit(request_id, &touched_cfs, &request.ops))
        {
            return self.park_or_fail(request, error);
        }
        let waits_for_log = self.waits_for_log(request_id, request.durability_policy);
        match self.prepare_coalesced_cloud_memtables(
            &request.ops,
            waits_for_log,
            !earlier.is_empty(),
            staged_growth,
        ) {
            Ok(true) => {}
            Ok(false) => return PrepareOutcome::Fallback(request),
            Err(error) => return self.park_or_fail(request, error),
        }
        if self.validation_would_defer(&request) {
            return PrepareOutcome::Fallback(request);
        }
        self.commit_admitted(request_id);
        if Self::validates_against_earlier_writes(&request) {
            staged_writes.cover(earlier);
        }
        let result = self.actors.wal_actor.prepare_transaction_append_with_proof(
            &mut self.state,
            crate::runtime::actors::wal::TransactionAppendParams {
                request_id,
                ops: request.ops,
                assertions: request.assertions,
                durability_policy: request.durability_policy,
                start_sequence: request.start_sequence,
                conflict_policy: request.conflict_policy,
            },
            staged_writes,
            request.validation.as_deref(),
        );

        match result {
            Ok(prepared_transaction) => PrepareOutcome::Prepared {
                request_id,
                prepared_transaction: Box::new(prepared_transaction),
                touched_cfs,
                charge: request.charge,
                caller: request.caller,
            },
            Err(error) => PrepareOutcome::Error { request_id, error },
        }
    }

    /// A refusal that cannot wait ends the group, as any failed member does.
    fn park_or_fail(
        &mut self,
        request: ApplyTransactionRequest,
        error: MidgeError,
    ) -> PrepareOutcome {
        let request_id = request.request_id;
        if self.waits_until(request_id, &error).is_none() {
            return PrepareOutcome::Error { request_id, error };
        }
        self.park_or_refuse(request.into_message(), error);
        PrepareOutcome::Parked
    }

    /// Whether commit validation reads what the rest of the group wrote.
    fn validates_against_earlier_writes(request: &ApplyTransactionRequest) -> bool {
        !request.assertions.is_empty()
            || request.conflict_policy == ConflictPolicy::AbortOnWriteConflict
            || request.ops.iter().any(|op| {
                matches!(
                    op,
                    crate::runtime::TransactionOp::Put {
                        insert_only: true,
                        ..
                    }
                )
            })
    }

    /// A commit that may wait for room is not refused on the pressure hint
    /// before it is submitted, so admission asks the same question. It also
    /// asks for the memtable memory of an in-memory database, which otherwise
    /// refuses inside the append, after the request is consumed.
    pub(super) fn admit_waiting_commit(
        &mut self,
        request_id: u64,
        touched_cfs: &[cntryl_midge_core::types::ColumnFamilyId],
        ops: &[crate::runtime::TransactionOp],
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        if self.routing.router.admission_deadline(request_id).is_none() {
            return Ok(());
        }
        for &cf_id in touched_cfs {
            let pressure = self.ingest_pressure(cf_id)?;
            if pressure != 0 {
                return Err(crate::runtime::ingest_stall_error(cf_id, pressure));
            }
        }
        if !self.state.is_memory_mode() {
            return Ok(());
        }
        let mut families = std::collections::BTreeMap::new();
        for op in ops {
            families
                .entry(crate::runtime::transaction_spill::op_cf_id(op))
                .or_insert_with(crate::runtime::memory::MemtableGrowthBound::default)
                .add(op);
        }
        // Held together until all of them fit.
        let held = families
            .iter()
            .map(|(&family, growth)| growth.probe(&self.state, family))
            .collect::<cntryl_midge_core::common::MidgeResult<Vec<_>>>();
        match held {
            Ok(_) => Ok(()),
            Err(error) => {
                self.state.memtable_admission_blocked = true;
                Err(error)
            }
        }
    }

    /// Dispatch and drain share the same checks. A drained write must still
    /// recheck authority because the lease can lapse while the batch forms.
    pub(super) fn admit_transaction(
        &self,
        touched_cfs: &[cntryl_midge_core::types::ColumnFamilyId],
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.check_transaction_authority()?;
        self.ensure_l0_write_admission(touched_cfs)
    }

    /// Every check of a transaction outside a group, made before it is consumed.
    pub(super) fn admit_whole_transaction(
        &mut self,
        request: &ApplyTransactionRequest,
        touched_cfs: &[cntryl_midge_core::types::ColumnFamilyId],
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.admit_transaction(touched_cfs)?;
        self.admit_waiting_commit(request.request_id, touched_cfs, &request.ops)?;
        let waits_for_log = self.waits_for_log(request.request_id, request.durability_policy);
        self.prepare_cloud_transaction_memtables(&request.ops, waits_for_log)
    }

    fn supports_detached_commit(
        &self,
        policy: cntryl_midge_durability::wal::DurabilityPolicy,
    ) -> bool {
        use cntryl_midge_durability::wal::DurabilityPolicy;
        match policy {
            DurabilityPolicy::Strict => self.actors.wal_actor.supports_sync_submission(),
            DurabilityPolicy::CloudAsync => self.actors.wal_actor.supports_sequenced_submission(),
            _ => false,
        }
    }

    fn apply_single_transaction_request(&mut self, request: ApplyTransactionRequest) {
        // A fallback after a buffered group may be strict.
        self.settle_buffered_sync_before_append(request.durability_policy);
        let Some(request) = self.defer_transaction_behind_wal(request) else {
            return;
        };
        let Some(request) = self.prepare_detached_validation(request) else {
            return;
        };
        let touched_cfs = Self::transaction_cf_ids(&request.ops);
        if let Err(error) = self.admit_whole_transaction(&request, &touched_cfs) {
            if self.waits_until(request.request_id, &error).is_some() {
                self.park_or_refuse(request.into_message(), error);
            } else {
                self.finish_drained_write(request.request_id, Err(error));
            }
            return;
        }
        let Some(request) = self.prepare_detached_validation(request) else {
            return;
        };
        self.commit_admitted(request.request_id);
        if !request.ops.is_empty() {
            if let Some(key) = self.transaction_coalescing_key(&request) {
                if self.supports_detached_commit(key.durability_policy) {
                    self.prepare_single_pipeline_request(request, touched_cfs, key);
                    return;
                }
            }
        }
        let ApplyTransactionRequest {
            request_id,
            ops,
            charge,
            assertions,
            durability_policy,
            start_sequence,
            conflict_policy,
            validation,
            caller,
        } = request;
        let result = self
            .actors
            .wal_actor
            .append_transaction_with_proof(
                &mut self.state,
                crate::runtime::actors::wal::TransactionAppendParams {
                    request_id,
                    ops,
                    assertions,
                    durability_policy,
                    start_sequence,
                    conflict_policy,
                },
                validation.as_deref(),
            )
            .map(|(last_sequence, op_count, deferred)| WriteResult {
                last_sequence,
                op_count,
                deferred,
                touched_cfs,
            });
        drop(charge);
        if let Ok(result) = &result {
            self.note_logged_commit(caller, durability_policy, result.op_count);
        }
        self.finish_drained_write(request_id, result);
    }

    fn prepare_single_pipeline_request(
        &mut self,
        request: ApplyTransactionRequest,
        touched_cfs: Vec<cntryl_midge_core::types::ColumnFamilyId>,
        key: TransactionCoalescingKey,
    ) {
        let request_id = request.request_id;
        let prepared = self.actors.wal_actor.prepare_transaction_append_with_proof(
            &mut self.state,
            crate::runtime::actors::wal::TransactionAppendParams {
                request_id,
                ops: request.ops,
                assertions: request.assertions,
                durability_policy: request.durability_policy,
                start_sequence: request.start_sequence,
                conflict_policy: request.conflict_policy,
            },
            &StagedWriteOverlay::default(),
            request.validation.as_deref(),
        );
        match prepared {
            Ok(prepared) => {
                let mut batch = CoalescedTransactionBatch::new(key);
                batch.push_prepared(
                    request_id,
                    prepared,
                    touched_cfs,
                    request.charge,
                    request.caller,
                );
                self.finish_coalesced_transaction_batch(batch);
            }
            Err(error) => {
                // A retry needs the memory of the refused commit.
                drop(request.charge);
                self.finish_drained_write(request_id, Err(error));
            }
        }
    }

    fn finish_drained_write(
        &mut self,
        request_id: u64,
        result: Result<WriteResult, cntryl_midge_core::common::MidgeError>,
    ) {
        if let Ok(result) = &result {
            self.publish_snapshots_for(&result.touched_cfs);
        }
        self.finish_drained_write_after_publish(request_id, result);
    }

    fn finish_drained_write_after_publish(
        &mut self,
        request_id: u64,
        result: Result<WriteResult, cntryl_midge_core::common::MidgeError>,
    ) {
        match result {
            Ok(result) => self.handle_write_success(request_id, &result),
            Err(error) => self.handle_write_error(request_id, error),
        }
    }

    fn handle_write_success(&mut self, request_id: u64, result: &WriteResult) {
        let WriteResult {
            last_sequence,
            op_count,
            deferred,
            touched_cfs,
        } = result;
        self.ack_applied_transaction(
            request_id,
            &AppliedTransaction {
                last_sequence: *last_sequence,
                op_count: *op_count,
                deferred: *deferred,
                touched_cfs,
            },
        );
    }

    fn handle_write_error(
        &mut self,
        request_id: u64,
        error: cntryl_midge_core::common::MidgeError,
    ) {
        // A WAL append failure fences the actor itself, so ask it rather than
        // looking for "wal writer" in the message: a NoSpace raised elsewhere
        // (storage admission) is backpressure, not lost durability.
        let must_fence = matches!(
            error,
            cntryl_midge_core::common::MidgeError::Timeout(_)
                | cntryl_midge_core::common::MidgeError::OutcomeUnknown(_)
        ) || self.actors.wal_actor.is_fenced();
        if must_fence {
            self.state.mark_persistence_anomaly();
            // WAL persistence ambiguity is tracked by the WAL actor fence.
            // Keep lease health independent so already-applied data can still
            // be flushed and recovered; true lease failures remain lease-owned.
            if !self.actors.wal_actor.is_fenced() {
                if let Some(healthy) = &self.authority.fencing.lease_healthy {
                    healthy.store(false, std::sync::atomic::Ordering::Release);
                }
            }
            tracing::error!(
                request_id,
                error = %error,
                "storage persistence became ambiguous; runtime fenced from further writes"
            );
        }
        self.respond(request_id, RuntimeResponse::Error { request_id, error });
    }
}

fn take_caller(
    callers: &mut Vec<(u64, cntryl_midge_core::telemetry::CallerSpan)>,
    request_id: u64,
) -> cntryl_midge_core::telemetry::CallerSpan {
    callers
        .iter()
        .position(|(id, _)| *id == request_id)
        .map(|index| callers.swap_remove(index).1)
        .unwrap_or_default()
}

/// The error for a request a failed group never prepared: it was neither
/// logged nor applied. The group's `OutcomeUnknown` speaks only for logged units,
/// so it becomes `Fenced`, which says the request is not applied; any other
/// group error already makes no claim that it was.
fn not_attempted(group_error: MidgeError) -> MidgeError {
    match group_error {
        MidgeError::OutcomeUnknown(reason) => MidgeError::Fenced(format!(
            "the transaction was not logged or applied because an earlier \
             transaction in its batch failed: {reason}"
        )),
        other => other,
    }
}

enum DrainOutcome {
    WritesHandled(usize),
    StashedNonWrite,
    ChannelEmpty,
}

enum PrepareOutcome {
    Prepared {
        request_id: u64,
        prepared_transaction: Box<crate::runtime::actors::wal::PreparedTransactionAppend>,
        touched_cfs: Vec<cntryl_midge_core::types::ColumnFamilyId>,
        charge: Option<Box<TransactionMemoryCharge>>,
        caller: cntryl_midge_core::telemetry::CallerSpan,
    },
    Fallback(ApplyTransactionRequest),
    /// Refused at admission, and kept until there is room.
    Parked,
    Error {
        request_id: u64,
        error: MidgeError,
    },
}

pub(super) struct CoalescedTransactionBatch {
    coalescing_key: TransactionCoalescingKey,
    staged_writes: StagedWriteOverlay,
    staged_growth: HashMap<u32, usize>,
    pub(super) prepared: Vec<crate::runtime::actors::wal::PreparedTransactionAppend>,
    charges: Vec<TransactionMemoryCharge>,
    touched_cfs: HashMap<u64, Vec<cntryl_midge_core::types::ColumnFamilyId>>,
    request_ids: Vec<u64>,
    handled: usize,
    /// Payload bytes staged for one WAL append.
    wal_bytes: usize,
    fallback_request: Option<ApplyTransactionRequest>,
    deferred_error: Option<(u64, MidgeError)>,
    /// Upload origins by request, noted only if the request succeeds. A
    /// cloud group is small, so a scan finds one.
    callers: Vec<(u64, cntryl_midge_core::telemetry::CallerSpan)>,
}

impl CoalescedTransactionBatch {
    pub(super) fn accepted_request_count(&self) -> usize {
        self.handled
            + usize::from(self.fallback_request.is_some())
            + usize::from(self.deferred_error.is_some())
    }
    fn new(coalescing_key: TransactionCoalescingKey) -> Self {
        Self {
            coalescing_key,
            staged_writes: StagedWriteOverlay::default(),
            staged_growth: HashMap::new(),
            prepared: Vec::new(),
            charges: Vec::new(),
            touched_cfs: HashMap::new(),
            request_ids: Vec::new(),
            handled: 0,
            wal_bytes: 0,
            fallback_request: None,
            deferred_error: None,
            callers: Vec::new(),
        }
    }

    pub(super) fn spilled_pipeline_placeholder(
        request_id: u64,
        touched_cfs: Vec<cntryl_midge_core::types::ColumnFamilyId>,
    ) -> Self {
        let mut batch = Self::new(TransactionCoalescingKey {
            durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::Strict,
            has_start_sequence: false,
            conflict_policy: ConflictPolicy::LastWriteWins,
        });
        batch.request_ids.push(request_id);
        batch.touched_cfs.insert(request_id, touched_cfs);
        batch.handled = 1;
        batch
    }

    fn push_prepared(
        &mut self,
        request_id: u64,
        prepared_transaction: crate::runtime::actors::wal::PreparedTransactionAppend,
        touched_cfs: Vec<cntryl_midge_core::types::ColumnFamilyId>,
        charge: Option<Box<TransactionMemoryCharge>>,
        caller: cntryl_midge_core::telemetry::CallerSpan,
    ) {
        self.wal_bytes = self
            .wal_bytes
            .saturating_add(prepared_transaction.wal_bytes());
        if caller.is_upload_origin() {
            self.callers.push((request_id, caller));
        }
        self.request_ids.push(request_id);
        self.touched_cfs.insert(request_id, touched_cfs);
        self.prepared.push(prepared_transaction);
        self.charges.extend(charge.map(|charge| *charge));
        self.handled += 1;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct TransactionCoalescingKey {
    durability_policy: cntryl_midge_durability::wal::DurabilityPolicy,
    has_start_sequence: bool,
    conflict_policy: ConflictPolicy,
}

impl TransactionCoalescingKey {
    fn collect_window(self, queue_is_empty: bool) -> Option<Duration> {
        // Always drain available writes, but only wait for more after seeing a backlog.
        if queue_is_empty {
            return None;
        }
        match self.durability_policy {
            cntryl_midge_durability::wal::DurabilityPolicy::Strict => {
                Some(LOCAL_STRICT_GROUP_COMMIT_WINDOW)
            }
            cntryl_midge_durability::wal::DurabilityPolicy::Batched if self.has_start_sequence => {
                Some(EXPLICIT_TRANSACTION_COALESCE_BUSY_WINDOW)
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests;
