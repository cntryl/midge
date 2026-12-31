//! Ordered WAL append and strict synchronization. A later write never publishes across an
//! unapplied earlier group, including an explicitly `BestEffort` write.

use super::durability_sync::CompletionSource;
use super::write_batch::CoalescedTransactionBatch;
use super::EventLoop;
use crate::runtime::actors::wal::{PendingStrictIo, StrictIoCompletion};
use crate::runtime::wal_transition::{WalAppendTicket, WalSyncTicket};
use crate::runtime::{RuntimeMsg, RuntimeResponse, TransactionOp};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_durability::wal::DurabilityPolicy;
use crossbeam::channel::Select;
use std::collections::VecDeque;
use std::time::Duration;

mod buffered;
mod family;
mod reservation;

pub(super) const MAX_INFLIGHT_GROUP_BYTES: usize = 16 * 1024 * 1024;
pub(super) const MAX_DEFERRED_CALLERS: usize = 128;

struct PendingGroup {
    batch: CoalescedTransactionBatch,
    spill: Option<PendingSpilledCommit>,
    io: Option<PendingStrictIo>,
    transition: GroupTransition,
    failed: bool,
    reservation: ResourceReservation,
}

struct PendingSpilledCommit {
    source: crate::runtime::transaction_spill::TransactionOpSource,
    prepared: crate::runtime::actors::wal::PreparedSpilledAppend,
    workspace: ResourceBudget,
}

struct StartedGroup {
    io: PendingStrictIo,
    transition: GroupTransition,
    reservation: ResourceReservation,
}

enum GroupTransition {
    Strict {
        ticket: WalSyncTicket,
        generation: u64,
        next_generation: Option<u64>,
    },
    CloudAppend(WalAppendTicket),
}

struct DeferredMutation {
    message: RuntimeMsg,
    reservation: Option<ResourceReservation>,
}

pub(super) struct WalCommitPipeline {
    pending: Option<PendingGroup>,
    buffered_sync: Option<buffered::PendingBufferedSync>,
    grant: Option<reservation::PendingGrant>,
    family: Option<Box<family::PendingFamily>>,
    deferred: VecDeque<DeferredMutation>,
    memory: ResourceBudget,
    queued_memory: ResourceBudget,
    admitting: Vec<ResourceReservation>,
    /// Bytes of the queued writes that the next group already took.
    admitting_bytes: usize,
}

impl Default for WalCommitPipeline {
    fn default() -> Self {
        Self::with_budgets(
            ResourceBudget::new(MAX_INFLIGHT_GROUP_BYTES),
            ResourceBudget::new(MAX_INFLIGHT_GROUP_BYTES),
        )
    }
}

impl WalCommitPipeline {
    pub(super) fn with_budgets(memory: ResourceBudget, queued_memory: ResourceBudget) -> Self {
        Self {
            pending: None,
            buffered_sync: None,
            grant: None,
            family: None,
            deferred: VecDeque::new(),
            memory,
            queued_memory,
            admitting: Vec::new(),
            admitting_bytes: 0,
        }
    }

    pub(super) fn has_pending_group(&self) -> bool {
        self.pending.is_some()
            || self.buffered_sync.is_some()
            || self.grant.is_some()
            || self.family.is_some()
    }

    pub(super) fn awaiting_family_drain(&self) -> bool {
        self.family
            .as_ref()
            .is_some_and(|family| family.receipt.is_none())
    }

    pub(super) fn register_receipt<'a>(&'a self, select: &mut Select<'a>) -> Option<usize> {
        if let Some(family) = &self.family {
            return family.receipt.as_ref().map(|receipt| select.recv(receipt));
        }
        if let Some(grant) = &self.grant {
            return Some(select.recv(&grant.receipt));
        }
        if let Some(buffered) = &self.buffered_sync {
            return Some(buffered.io.register_receipt(select));
        }
        let io = self.pending.as_ref()?.io.as_ref()?;
        Some(io.register_receipt(select))
    }

    pub(super) fn receipt_wait_timeout(&self) -> Option<Duration> {
        if let Some(family) = &self.family {
            return family
                .receipt
                .is_none()
                .then(|| family.deadline.remaining());
        }
        if let Some(buffered) = &self.buffered_sync {
            return (!buffered.failed).then(|| buffered.io.deadline().remaining());
        }
        let group = self.pending.as_ref()?;
        // After fencing, the group still owns its writer until terminal completion.
        (!group.failed).then(|| {
            group
                .io
                .as_ref()
                .expect("pending WAL stage")
                .deadline()
                .remaining()
        })
    }

    pub(super) fn release_admitting(&mut self) {
        self.admitting.clear();
        self.admitting_bytes = 0;
    }
}

fn mutation_bytes(message: &RuntimeMsg) -> usize {
    let base = std::mem::size_of::<RuntimeMsg>();
    match message {
        RuntimeMsg::ApplyTransaction {
            ops, assertions, ..
        } => ops
            .iter()
            .fold(base, |total, op| {
                let payload = match op {
                    TransactionOp::Put { key, value, .. } => key.len().saturating_add(value.len()),
                    TransactionOp::Delete { key, .. } => key.len(),
                    TransactionOp::DeleteRange {
                        start_key, end_key, ..
                    } => start_key.len().saturating_add(end_key.len()),
                };
                total
                    .saturating_add(std::mem::size_of::<TransactionOp>())
                    .saturating_add(payload)
            })
            .saturating_add(assertions.iter().fold(0usize, |total, assertion| {
                total
                    .saturating_add(std::mem::size_of_val(assertion))
                    .saturating_add(assertion.key.len())
            })),
        RuntimeMsg::ApplySpilledTransaction { assertions, .. } => {
            assertions.iter().fold(base, |total, assertion| {
                total
                    .saturating_add(std::mem::size_of_val(assertion))
                    .saturating_add(assertion.key.len())
            })
        }
        _ => base,
    }
}

/// What a waiting message costs the queue. A commit that carries the charge of
/// its transaction pool has paid for its payload, so it may be larger than the
/// queue's own budget.
fn queued_bytes(message: &RuntimeMsg) -> usize {
    let paid = match message {
        RuntimeMsg::ApplyTransaction { charge, .. } => charge.is_some(),
        RuntimeMsg::ApplySpilledTransaction { source, .. } => source.owns_assertion_charge(),
        _ => false,
    };
    if paid {
        std::mem::size_of::<RuntimeMsg>()
    } else {
        mutation_bytes(message)
    }
}

fn requires_applied_prefix(message: &RuntimeMsg) -> bool {
    !matches!(
        message.verification_barrier_action(),
        crate::runtime::protocol::VerificationBarrierAction::Allow
    ) || matches!(
        message,
        RuntimeMsg::Shutdown
            | RuntimeMsg::ShutdownWithResponse { .. }
            | RuntimeMsg::BeginStorageVerification { .. }
            | RuntimeMsg::BeginBackupCapture { .. }
            | RuntimeMsg::FreezeWriter { .. }
    )
}

impl EventLoop {
    pub(super) fn wal_group_in_flight(&self) -> bool {
        self.pipeline.wal_commits.has_pending_group()
            || self.pipeline.memtable_apply.is_pending()
            || self.pipeline.pending_cloud_seal.is_some()
    }

    pub(super) fn pending_message_waits_for_wal(&self) -> bool {
        self.wal_group_in_flight()
            && self
                .routing
                .pending_msg
                .as_ref()
                .is_some_and(requires_applied_prefix)
    }

    pub(super) fn has_deferred_wal_messages(&self) -> bool {
        !self.pipeline.wal_commits.deferred.is_empty()
    }

    #[cfg(all(test, feature = "failpoints"))]
    pub(crate) fn deferred_wal_request_ids(&self) -> Vec<u64> {
        self.pipeline
            .wal_commits
            .deferred
            .iter()
            .filter_map(|pending| pending.message.request_id())
            .collect()
    }

    /// Take only leading resident transactions. A spill or layout/control
    /// barrier stays in place and prevents collection from the newer inbox.
    /// So does a write that would make the group larger than its byte limit.
    pub(super) fn take_deferred_transaction_for_wal_group(&mut self) -> Option<RuntimeMsg> {
        let commits = &self.pipeline.wal_commits;
        let next = &commits.deferred.front()?.message;
        if !matches!(next, RuntimeMsg::ApplyTransaction { .. })
            || commits.admitting_bytes.saturating_add(mutation_bytes(next))
                > MAX_INFLIGHT_GROUP_BYTES
        {
            return None;
        }
        self.take_deferred_wal_message()
    }

    /// Other requests may wait for the publication turn maintenance would take.
    fn next_deferred_is_a_write(&self) -> bool {
        self.pipeline
            .wal_commits
            .deferred
            .front()
            .is_some_and(|next| {
                matches!(
                    next.message,
                    RuntimeMsg::ApplyTransaction { .. }
                        | RuntimeMsg::ApplySpilledTransaction { .. }
                )
            })
    }

    fn take_deferred_wal_message(&mut self) -> Option<RuntimeMsg> {
        let commits = &mut self.pipeline.wal_commits;
        let pending = commits.deferred.pop_front()?;
        commits.admitting_bytes = commits
            .admitting_bytes
            .saturating_add(mutation_bytes(&pending.message));
        commits.admitting.extend(pending.reservation);
        Some(pending.message)
    }

    pub(super) fn defer_transaction_behind_wal(
        &mut self,
        request: super::wal::ApplyTransactionRequest,
    ) -> Option<super::wal::ApplyTransactionRequest> {
        if !self.wal_group_in_flight() {
            return Some(request);
        }
        self.defer_wal_pipeline_message(RuntimeMsg::ApplyTransaction {
            request_id: request.request_id,
            ops: request.ops,
            charge: request.charge,
            assertions: request.assertions,
            durability_policy: request.durability_policy,
            start_sequence: request.start_sequence,
            conflict_policy: request.conflict_policy,
            response_tx: None,
            caller_span: request.caller,
        });
        None
    }

    pub(super) fn gate_message_for_wal_pipeline(
        &mut self,
        message: RuntimeMsg,
    ) -> Option<RuntimeMsg> {
        if !self.wal_group_in_flight() || !requires_applied_prefix(&message) {
            return Some(message);
        }
        self.defer_wal_pipeline_message(message);
        None
    }

    fn defer_wal_pipeline_message(&mut self, message: RuntimeMsg) {
        if (self
            .pipeline
            .wal_commits
            .pending
            .as_ref()
            .is_some_and(|group| group.failed)
            || self
                .pipeline
                .wal_commits
                .buffered_sync
                .as_ref()
                .is_some_and(|sync| sync.failed)
            || self.pipeline.memtable_apply.terminal_prefix()
            || self.state.partial_apply_prefix)
            && message.is_mutation()
        {
            self.reject_pipeline_message(
                &message,
                MidgeError::Fenced(
                    "strict WAL prefix failed before this write was admitted".into(),
                ),
            );
            return;
        }
        if matches!(message, RuntimeMsg::Shutdown)
            && self
                .pipeline
                .wal_commits
                .deferred
                .iter()
                .any(|pending| matches!(pending.message, RuntimeMsg::Shutdown))
        {
            return;
        }
        let request_id = message.request_id();
        let shutdown = matches!(
            message,
            RuntimeMsg::Shutdown | RuntimeMsg::ShutdownWithResponse { .. }
        );
        if request_id.is_some() && !shutdown && self.deferred_callers_at_limit() {
            self.reject_pipeline_message(
                &message,
                MidgeError::WriteStall("ordered WAL admission queue is full".into()),
            );
            return;
        }
        let reservation = if message.is_mutation() || (request_id.is_some() && !shutdown) {
            if let Ok(reservation) = self
                .pipeline
                .wal_commits
                .queued_memory
                .reserve(queued_bytes(&message), "ordered WAL deferred writes")
            {
                Some(reservation)
            } else {
                self.reject_pipeline_message(
                    &message,
                    MidgeError::WriteStall("ordered WAL admission byte limit is full".into()),
                );
                return;
            }
        } else {
            None
        };
        self.prepare_deferred_buffered_transaction(&message);
        self.pipeline
            .wal_commits
            .deferred
            .push_back(DeferredMutation {
                message,
                reservation,
            });
    }

    /// Queue writes that waited outside the pipeline, in order, for their own
    /// dispatch turn. Their number is bounded where they waited, and each
    /// still carries the transaction charge for its payload.
    pub(super) fn queue_released_writes(&mut self, writes: impl Iterator<Item = RuntimeMsg>) {
        self.pipeline
            .wal_commits
            .deferred
            .extend(writes.map(|message| DeferredMutation {
                message,
                reservation: None,
            }));
    }

    /// Whether the deferred queue has no room for another caller.
    ///
    /// Nobody needs a queued durability wait whose caller has gone, so a full
    /// queue drops those before it refuses anyone. Running one could at most
    /// prompt an earlier seal; the segment's own triggers still seal it.
    fn deferred_callers_at_limit(&mut self) -> bool {
        let deferred = &mut self.pipeline.wal_commits.deferred;
        let at_limit = |deferred: &VecDeque<DeferredMutation>| {
            deferred
                .iter()
                .filter(|pending| pending.message.request_id().is_some())
                .count()
                >= MAX_DEFERRED_CALLERS
        };
        if !at_limit(deferred) {
            return false;
        }
        let router = &self.routing.router;
        deferred.retain(|pending| match pending.message {
            RuntimeMsg::SealWalForCloud { request_id, .. }
            | RuntimeMsg::WaitCloudDurable { request_id, .. } => {
                router.registered_at(request_id).is_some()
            }
            _ => true,
        });
        at_limit(deferred)
    }

    fn reject_pipeline_message(&self, message: &RuntimeMsg, error: MidgeError) {
        let response = RuntimeResponse::Error {
            request_id: message.request_id().unwrap_or_default(),
            error,
        };
        match message {
            RuntimeMsg::ApplyTransaction {
                response_tx: Some(sender),
                ..
            }
            | RuntimeMsg::ApplySpilledTransaction {
                response_tx: Some(sender),
                ..
            } => {
                let _ = sender.send(response);
            }
            _ => {
                if let Some(request_id) = message.request_id() {
                    self.respond(request_id, response);
                }
            }
        }
    }

    pub(super) fn start_wal_pipeline_batch(
        &mut self,
        batch: CoalescedTransactionBatch,
        retained: usize,
        policy: DurabilityPolicy,
    ) -> usize {
        let handled = batch.accepted_request_count();
        let result = self.start_wal_pipeline_io(&batch, retained, policy);
        match result {
            Ok(StartedGroup {
                io,
                transition,
                reservation,
            }) => {
                self.pipeline.wal_commits.pending = Some(PendingGroup {
                    batch,
                    spill: None,
                    io: Some(io),
                    transition,
                    failed: false,
                    reservation,
                });
                if self.pipeline.inline_flush_worker {
                    // Deterministic fixtures execute the same receipt protocol
                    // inline, rather than bypassing its transitions.
                    self.finish_inline_wal_group();
                }
            }
            Err(error) => {
                self.finish_coalesced_transaction_outcome(batch, Err(error), None);
            }
        }
        handled
    }

    /// Drive an inline fixture in the scheduler's order. A group can start a
    /// seal, and only `progress_cloud_seal` completes one.
    fn finish_inline_wal_group(&mut self) {
        while self.wal_group_in_flight() {
            self.progress_cloud_seal();
            self.progress_wal_pipeline();
            if self.wal_group_in_flight() {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }

    pub(super) fn start_spilled_strict_pipeline(
        &mut self,
        request_id: u64,
        source: crate::runtime::transaction_spill::TransactionOpSource,
        params: &crate::runtime::actors::wal::SpilledTransactionAppendParams,
        proof: Option<&std::sync::Arc<crate::runtime::actors::wal::SpilledValidationProof>>,
        touched_cfs: Vec<cntryl_midge_core::types::ColumnFamilyId>,
    ) {
        let workspace = match source.streaming_memory_bound() {
            Ok(bound) => self.state.memory.as_ref().map_or_else(
                || ResourceBudget::new(bound),
                |memory| memory.wal.child(bound),
            ),
            Err(error) => {
                let batch = CoalescedTransactionBatch::spilled_pipeline_placeholder(
                    request_id,
                    touched_cfs,
                );
                self.finish_coalesced_transaction_outcome(batch, Err(error), None);
                return;
            }
        };
        // The source continues to own its original transaction reservation
        // through the receipt and apply. Reserve only incremental ownership.
        let retained = std::mem::size_of::<PendingSpilledCommit>();
        let batch =
            CoalescedTransactionBatch::spilled_pipeline_placeholder(request_id, touched_cfs);
        let reservation = match self
            .pipeline
            .wal_commits
            .memory
            .reserve(retained, "strict spilled WAL in-flight group")
        {
            Ok(reservation) => reservation,
            Err(error) => {
                self.finish_coalesced_transaction_outcome(batch, Err(error), None);
                return;
            }
        };
        let generation = self.pipeline.durability.current_key();
        let next_generation = match self.next_wal_generation(generation) {
            Ok(next_generation) => next_generation,
            Err(error) => {
                self.finish_coalesced_transaction_outcome(batch, Err(error), None);
                return;
            }
        };
        let ticket = match self.pipeline.wal_transition.begin_sync(generation) {
            Ok(ticket) => ticket,
            Err(error) => {
                self.finish_coalesced_transaction_outcome(batch, Err(error), None);
                return;
            }
        };
        let submission = self.actors.wal_actor.begin_spilled_strict_group_submission(
            &mut self.state,
            &source,
            params,
            proof.map(AsRef::as_ref),
            &ticket,
            &workspace,
        );
        let (sync, prepared) = match submission {
            Ok(result) => result,
            Err(error) => {
                if self.actors.wal_actor.is_fenced() {
                    self.fence_wal_transition(&error, None);
                } else if let Err(finish) = self.pipeline.wal_transition.finish_sync(ticket) {
                    self.fence_wal_transition(&finish, None);
                }
                // A retry needs the memory of the refused commit.
                drop(source);
                self.finish_coalesced_transaction_outcome(batch, Err(error), None);
                return;
            }
        };
        self.pipeline.wal_commits.pending = Some(PendingGroup {
            batch,
            spill: Some(PendingSpilledCommit {
                source,
                prepared,
                workspace,
            }),
            io: Some(PendingStrictIo::Sync(sync)),
            transition: GroupTransition::Strict {
                ticket,
                generation,
                next_generation,
            },
            failed: false,
            reservation,
        });
        if self.pipeline.inline_flush_worker {
            self.finish_inline_wal_group();
        }
    }

    fn start_wal_pipeline_io(
        &mut self,
        batch: &CoalescedTransactionBatch,
        retained: usize,
        policy: DurabilityPolicy,
    ) -> MidgeResult<StartedGroup> {
        let reservation = self
            .pipeline
            .wal_commits
            .memory
            .reserve(retained, "in-flight WAL commit group")?;
        if policy == DurabilityPolicy::CloudAsync {
            let ticket = self
                .pipeline
                .wal_transition
                .begin_append(self.state.wal.open_segment())?;
            return match self.actors.wal_actor.begin_cloud_group_append(
                &mut self.state,
                &batch.prepared,
                &ticket,
            ) {
                Ok(append) => Ok(StartedGroup {
                    io: PendingStrictIo::Append(append),
                    transition: GroupTransition::CloudAppend(ticket),
                    reservation,
                }),
                Err(error) => {
                    if self.actors.wal_actor.is_fenced() {
                        self.fence_wal_transition(&error, None);
                    } else if let Err(finish) = self.pipeline.wal_transition.finish_append(ticket) {
                        self.fence_wal_transition(&finish, None);
                    }
                    Err(error)
                }
            };
        }
        let generation = self.pipeline.durability.current_key();
        let next_generation = self.next_wal_generation(generation)?;
        let ticket = self.pipeline.wal_transition.begin_sync(generation)?;
        match self.actors.wal_actor.begin_strict_group_submission(
            &mut self.state,
            &batch.prepared,
            &ticket,
        ) {
            Ok(io) => Ok(StartedGroup {
                io,
                transition: GroupTransition::Strict {
                    ticket,
                    generation,
                    next_generation,
                },
                reservation,
            }),
            Err(error) => {
                if self.actors.wal_actor.is_fenced() {
                    self.fence_wal_transition(&error, None);
                } else if let Err(finish) = self.pipeline.wal_transition.finish_sync(ticket) {
                    self.fence_wal_transition(&finish, None);
                }
                Err(error)
            }
        }
    }

    pub(super) fn progress_wal_pipeline(&mut self) {
        self.progress_cache_grant();
        self.progress_cloud_family();
        self.progress_memtable_apply_group();
        if self.pipeline.memtable_apply.is_pending() {
            return;
        }
        if self.progress_buffered_sync() {
            self.restore_wal_pipeline_message();
            return;
        }
        let Some(mut group) = self.pipeline.wal_commits.pending.take() else {
            self.restore_wal_pipeline_message();
            return;
        };
        let io = group.io.as_ref().expect("pending WAL stage");
        let completion = io.poll();
        if !group.failed && io.deadline().is_expired() {
            let stage = match group.transition {
                GroupTransition::Strict { .. } => "strict WAL synchronization",
                GroupTransition::CloudAppend(_) => "CloudAsync WAL append receipt",
            };
            let error = MidgeError::OutcomeUnknown(format!(
                "{stage} expired; admitted storage effects remain owned until completion"
            ));
            self.fence_wal_transition(&error, None);
            self.fail_coalesced_transaction_responses(&group.batch, &error);
            self.reject_deferred_wal_writes();
            group.failed = true;
        }
        let Some(completion) = completion else {
            self.pipeline.wal_commits.pending = Some(group);
            return;
        };
        if group.failed {
            self.actors
                .wal_actor
                .release_fenced_writer_after_completion();
            drop(group);
            self.restore_wal_pipeline_message();
            return;
        }
        if matches!(group.transition, GroupTransition::CloudAppend(_)) {
            self.complete_cloud_append_group(group, completion);
            return;
        }
        let GroupTransition::Strict { ticket, .. } = &group.transition else {
            unreachable!()
        };
        let receipt = match completion {
            StrictIoCompletion::Append(completion) => {
                let Some(PendingStrictIo::Append(append)) = group.io.take() else {
                    unreachable!("append receipt belongs to the parked append stage");
                };
                match self.actors.wal_actor.finish_sequenced_group_append(
                    &mut self.state,
                    append,
                    ticket,
                    completion,
                ) {
                    Ok(sync) => {
                        group.io = Some(PendingStrictIo::Sync(sync));
                        self.pipeline.wal_commits.pending = Some(group);
                        return;
                    }
                    Err(error) => Err(error),
                }
            }
            StrictIoCompletion::Sync(completion) => {
                let Some(PendingStrictIo::Sync(sync)) = group.io.as_ref() else {
                    unreachable!("sync receipt belongs to the parked sync stage");
                };
                self.actors.wal_actor.finish_strict_group_submission(
                    &mut self.state,
                    sync,
                    ticket,
                    completion,
                )
            }
        };
        self.complete_wal_pipeline_group(group, receipt);
    }

    fn reject_deferred_wal_writes(&mut self) {
        let deferred = std::mem::take(&mut self.pipeline.wal_commits.deferred);
        for pending in deferred {
            if pending.message.is_mutation() {
                self.reject_pipeline_message(
                    &pending.message,
                    MidgeError::Fenced("WAL prefix failed before this write was admitted".into()),
                );
            } else {
                self.pipeline.wal_commits.deferred.push_back(pending);
            }
        }
    }

    fn complete_cloud_append_group(&mut self, group: PendingGroup, completion: StrictIoCompletion) {
        let PendingGroup {
            batch,
            io: Some(PendingStrictIo::Append(append)),
            transition: GroupTransition::CloudAppend(ticket),
            reservation,
            ..
        } = group
        else {
            unreachable!("cloud commit owns an append receipt")
        };
        let StrictIoCompletion::Append(completion) = completion else {
            unreachable!("cloud append cannot produce a sync receipt")
        };
        let applied = self
            .actors
            .wal_actor
            .finish_cloud_group_append(&mut self.state, &append, &ticket, completion)
            .and_then(|()| {
                self.pipeline
                    .wal_transition
                    .finish_append(ticket)
                    .map_err(|error| {
                        cntryl_midge_core::common::error::classify_commit_error(error, false)
                    })
            });
        drop(append);
        match applied {
            Ok(()) => self.begin_memtable_apply_group(batch, reservation),
            Err(error) => self.fence_finished_commit_group(batch, error, reservation),
        }
    }

    fn complete_wal_pipeline_group(
        &mut self,
        group: PendingGroup,
        receipt: MidgeResult<crate::runtime::actors::wal::WalSyncReceipt>,
    ) {
        let PendingGroup {
            batch,
            spill,
            io,
            reservation,
            transition,
            ..
        } = group;
        let GroupTransition::Strict {
            ticket,
            generation,
            next_generation,
        } = transition
        else {
            unreachable!()
        };
        let completed = receipt.and_then(|receipt| {
            self.commit_synced_generation(
                CompletionSource::WalSync,
                generation,
                next_generation,
                ticket,
                receipt,
            )
            .map_err(|error| cntryl_midge_core::common::error::classify_commit_error(error, false))
        });
        drop(io); // release lexical native root before apply/transitions
        if let Some(spill) = spill {
            let request_id = spill.prepared.request_id;
            let applied = completed.and_then(|()| {
                self.actors
                    .wal_actor
                    .apply_spilled_strict_after_pipeline_sync(
                        &mut self.state,
                        &spill.source,
                        spill.prepared,
                        &spill.workspace,
                    )
            });
            // The caller may start its next transaction as soon as it has the
            // answer, and that one needs the memory of this one.
            drop(spill.source);
            match applied {
                Ok((last_sequence, op_count, touched_cfs)) => {
                    self.publish_snapshots_for(&touched_cfs);
                    self.ack_applied_transaction(
                        request_id,
                        &super::durability_sync::AppliedTransaction {
                            last_sequence,
                            op_count,
                            deferred: false,
                            touched_cfs: &touched_cfs,
                        },
                    );
                    drop(reservation);
                    self.pipeline.wal_commits.release_admitting();
                    self.restore_wal_pipeline_message();
                }
                Err(error) => {
                    self.fence_wal_transition(&error, None);
                    self.actors
                        .wal_actor
                        .release_fenced_writer_after_completion();
                    self.finish_coalesced_transaction_outcome(batch, Err(error), Some(reservation));
                    self.restore_wal_pipeline_message();
                }
            }
            return;
        }
        match completed {
            Ok(()) => self.begin_memtable_apply_group(batch, reservation),
            Err(error) => self.fence_finished_commit_group(batch, error, reservation),
        }
    }

    fn fence_finished_commit_group(
        &mut self,
        batch: CoalescedTransactionBatch,
        error: MidgeError,
        reservation: ResourceReservation,
    ) {
        self.fence_wal_transition(&error, None);
        self.actors
            .wal_actor
            .release_fenced_writer_after_completion();
        self.finish_coalesced_transaction_outcome(batch, Err(error), Some(reservation));
        self.restore_wal_pipeline_message();
    }

    fn restore_wal_pipeline_message(&mut self) {
        if self.wal_group_in_flight() || self.routing.pending_msg.is_some() {
            return;
        }
        self.pipeline.wal_commits.release_admitting();
        if self.next_deferred_is_a_write() && self.has_actionable_work() {
            // Under steady load the next group starts as soon as this write
            // is restored. Due maintenance needs the WAL idle, so it goes
            // first. It gets one bounded pass, then the write has its turn.
            self.idle_wal_progress(None);
            if self.wal_group_in_flight() || self.routing.pending_msg.is_some() {
                return;
            }
        }
        self.routing.pending_msg = self.take_deferred_wal_message();
    }
}

#[cfg(all(test, feature = "failpoints"))]
pub(super) mod tests;

#[cfg(all(test, feature = "failpoints"))]
mod floor_tests;
