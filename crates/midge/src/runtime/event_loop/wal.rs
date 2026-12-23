use super::super::durability::{DurabilityWaiter, FlushDurabilityWait};
use super::durability_sync::{AppliedTransaction, CompletionSource};
use super::{EventLoop, HandleOutcome};
use crate::runtime::{ConflictPolicy, KeyAssertion, RuntimeMsg, RuntimeResponse, TransactionOp};
use cntryl_midge_durability::wal::DurabilityPolicy;
use crossbeam::channel::{Receiver, Sender};

pub(super) struct WalCoordinator;

pub(super) struct ApplyTransactionRequest {
    pub request_id: u64,
    pub ops: Vec<TransactionOp>,
    pub charge: Option<Box<crate::runtime::transaction_spill::TransactionMemoryCharge>>,
    pub assertions: Vec<KeyAssertion>,
    pub durability_policy: Option<DurabilityPolicy>,
    pub start_sequence: Option<u64>,
    pub conflict_policy: ConflictPolicy,
    pub validation: Option<std::sync::Arc<crate::runtime::actors::wal::CommitValidationProof>>,
    /// The commit's upload origin, set only in cloud mode.
    pub caller: cntryl_midge_core::telemetry::CallerSpan,
}

pub(super) struct SpilledTransactionRequest {
    pub request_id: u64,
    pub source: crate::runtime::transaction_spill::TransactionOpSource,
    pub assertions: Vec<KeyAssertion>,
    pub durability_policy: Option<DurabilityPolicy>,
    pub start_sequence: u64,
    pub conflict_policy: ConflictPolicy,
    pub validation: Option<std::sync::Arc<crate::runtime::actors::wal::SpilledValidationProof>>,
    /// The commit's upload origin, set only in cloud mode.
    pub caller: cntryl_midge_core::telemetry::CallerSpan,
}

impl SpilledTransactionRequest {
    /// Whether the outcome depends on what the family already holds. Plain
    /// writes under `LastWriteWins` without assertions have nothing to check.
    pub(super) fn needs_check(&self) -> bool {
        self.conflict_policy == ConflictPolicy::AbortOnWriteConflict
            || !self.assertions.is_empty()
            || self.source.has_insert_only()
    }
}

impl EventLoop {
    /// Note a commit request's caller for the next flush, and return what its
    /// WAL segment's upload will link to: nothing outside cloud mode.
    pub(super) fn note_commit_caller(
        &mut self,
        caller: cntryl_midge_core::telemetry::CallerSpan,
    ) -> cntryl_midge_core::telemetry::CallerSpan {
        let upload_caller = if self.actors.wal_actor.is_cloud_async() {
            caller.upload_origin()
        } else {
            cntryl_midge_core::telemetry::CallerSpan::default()
        };
        #[cfg(feature = "otel")]
        self.state.note_flush_caller(caller);
        #[cfg(not(feature = "otel"))]
        let _ = caller;
        upload_caller
    }

    /// Note a commit that succeeded and logged `op_count` operations. Call it
    /// before the open segment can seal, which is before the runtime takes
    /// its next turn.
    pub(super) fn note_logged_commit(
        &mut self,
        caller: cntryl_midge_core::telemetry::CallerSpan,
        durability_policy: Option<DurabilityPolicy>,
        op_count: usize,
    ) {
        let policy = durability_policy.unwrap_or_else(|| self.actors.wal_actor.durability_policy());
        if !caller.is_upload_origin() || op_count == 0 || policy == DurabilityPolicy::BestEffort {
            return;
        }
        let segment_id = self.state.wal.open_segment();
        self.actors
            .cloud_coordinator
            .cloud_wal
            .record_commit(segment_id, caller);
    }
}

#[cfg(test)]
pub(super) struct AppendRequest {
    pub request_id: u64,
    pub cf_id: cntryl_midge_core::types::ColumnFamilyId,
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
    pub ttl_seconds: Option<u64>,
    pub insert_only: bool,
}

impl WalCoordinator {
    pub(super) fn apply_spilled_transaction(
        event_loop: &mut EventLoop,
        msg_rx: &Receiver<RuntimeMsg>,
        request: SpilledTransactionRequest,
        response_tx: Option<Sender<RuntimeResponse>>,
    ) -> HandleOutcome {
        if event_loop.wal_group_in_flight() {
            let SpilledTransactionRequest {
                request_id,
                source,
                assertions,
                durability_policy,
                start_sequence,
                conflict_policy,
                validation: _,
                caller,
            } = request;
            event_loop.gate_message_for_wal_pipeline(RuntimeMsg::ApplySpilledTransaction {
                request_id,
                source,
                assertions,
                durability_policy,
                start_sequence,
                conflict_policy,
                response_tx,
                caller_span: caller,
            });
            return HandleOutcome::Continue;
        }
        let request_id = request.request_id;
        if let Some(response_tx) = response_tx {
            event_loop.register_inline_response(request_id, response_tx);
        }
        if !Self::accept_write(event_loop, request_id) {
            return HandleOutcome::Continue;
        }

        let prepared = Self::prepare_spilled_transaction(event_loop, request);
        let (request, touched_cfs) = match prepared {
            Ok(Some(prepared)) => prepared,
            Ok(None) => return HandleOutcome::Continue,
            Err(error) => {
                event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
                return HandleOutcome::Continue;
            }
        };
        let SpilledTransactionRequest {
            source,
            assertions,
            durability_policy,
            start_sequence,
            conflict_policy,
            validation,
            caller,
            ..
        } = request;
        let params = crate::runtime::actors::wal::SpilledTransactionAppendParams {
            request_id,
            assertions,
            durability_policy,
            start_sequence,
            conflict_policy,
        };
        let is_strict = durability_policy
            .unwrap_or_else(|| event_loop.actors.wal_actor.durability_policy())
            == DurabilityPolicy::Strict;
        if is_strict && !source.is_empty() && event_loop.actors.wal_actor.supports_sync_submission()
        {
            event_loop.start_spilled_strict_pipeline(
                request_id,
                source,
                &params,
                validation.as_ref(),
                touched_cfs,
            );
        } else {
            let appended = event_loop
                .actors
                .wal_actor
                .append_spilled_transaction_with_proof(
                    &mut event_loop.state,
                    &source,
                    &params,
                    validation.as_deref(),
                );
            // The caller's next transaction needs the memory of this one.
            drop(source);
            match appended {
                Ok((last_sequence, op_count, deferred)) => {
                    event_loop.note_logged_commit(caller, durability_policy, op_count);
                    event_loop.publish_snapshots_for(&touched_cfs);
                    event_loop.ack_applied_transaction(
                        request_id,
                        &AppliedTransaction {
                            last_sequence,
                            op_count,
                            deferred,
                            touched_cfs: &touched_cfs,
                        },
                    );
                }
                Err(error) => {
                    event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
                }
            }
        }

        Self::finish_spilled_transaction_turn(event_loop, msg_rx);
        HandleOutcome::Continue
    }

    fn finish_spilled_transaction_turn(event_loop: &mut EventLoop, msg_rx: &Receiver<RuntimeMsg>) {
        if !event_loop.actors.wal_actor.is_cloud_async() {
            const MAX_DRAIN_WRITES_AFTER_BATCH: usize = 1024;
            let _ = event_loop.drain_pending_writes(msg_rx, MAX_DRAIN_WRITES_AFTER_BATCH);
            event_loop.sync_batched_wal_if_needed(msg_rx);
        }
        event_loop.maybe_flush_cloud_async_wal();
        event_loop.drain_auto_flush_memtables();
    }

    fn prepare_spilled_transaction(
        event_loop: &mut EventLoop,
        request: SpilledTransactionRequest,
    ) -> cntryl_midge_core::common::MidgeResult<
        Option<(
            SpilledTransactionRequest,
            Vec<cntryl_midge_core::types::ColumnFamilyId>,
        )>,
    > {
        let touched_cfs = request.source.touched_cf_ids()?;
        let Some(request) = event_loop.wait_for_spilled_family_hold(request, &touched_cfs) else {
            return Ok(None);
        };
        event_loop.ensure_l0_write_admission(&touched_cfs)?;
        event_loop.prepare_cloud_spilled_transaction_memtables(&request.source)?;
        Ok(event_loop
            .prepare_detached_spilled_validation(request, &touched_cfs)
            .map(|request| (request, touched_cfs)))
    }

    pub(super) fn apply_transaction(
        event_loop: &mut EventLoop,
        msg_rx: &Receiver<RuntimeMsg>,
        request: ApplyTransactionRequest,
        response_tx: Option<Sender<RuntimeResponse>>,
    ) -> HandleOutcome {
        if let Some(response_tx) = response_tx {
            event_loop.register_inline_response(request.request_id, response_tx);
        }
        let Some(request) = event_loop.defer_transaction_behind_wal(request) else {
            return HandleOutcome::Continue;
        };
        let Some(request) = event_loop.prepare_detached_validation(request) else {
            return HandleOutcome::Continue;
        };
        let request_id = request.request_id;
        let touched_cfs = EventLoop::transaction_cf_ids(&request.ops);

        if !Self::accept_write(event_loop, request_id) {
            return HandleOutcome::Continue;
        }

        // Admission first: memtable preparation reserves flush headroom and
        // may freeze memtables, which a rejected write must not trigger.
        if let Err(error) = event_loop.ensure_l0_write_admission(&touched_cfs) {
            event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
            return HandleOutcome::Continue;
        }
        if let Err(error) = event_loop.prepare_cloud_transaction_memtables(&request.ops) {
            event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
            return HandleOutcome::Continue;
        }

        let Some(request) = event_loop.prepare_detached_validation(request) else {
            return HandleOutcome::Continue;
        };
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

        if event_loop
            .actors
            .wal_actor
            .can_coalesce_transaction_append(durability_policy)
        {
            const MAX_COALESCED_TRANSACTIONS_AFTER_WAKE: usize = 1024;
            let _ = event_loop.apply_transaction_with_coalescing(
                msg_rx,
                ApplyTransactionRequest {
                    request_id,
                    ops,
                    charge,
                    assertions,
                    durability_policy,
                    start_sequence,
                    conflict_policy,
                    validation,
                    caller,
                },
                MAX_COALESCED_TRANSACTIONS_AFTER_WAKE,
            );
        } else {
            let appended = event_loop.actors.wal_actor.append_transaction_with_proof(
                &mut event_loop.state,
                crate::runtime::actors::wal::TransactionAppendParams {
                    request_id,
                    ops,
                    assertions,
                    durability_policy,
                    start_sequence,
                    conflict_policy,
                },
                validation.as_deref(),
            );
            // The caller's next transaction needs the memory of this one.
            drop(charge);
            match appended {
                Ok((last_sequence, op_count, deferred)) => {
                    event_loop.note_logged_commit(caller, durability_policy, op_count);
                    event_loop.publish_snapshots_for(&touched_cfs);

                    event_loop.ack_applied_transaction(
                        request_id,
                        &AppliedTransaction {
                            last_sequence,
                            op_count,
                            deferred,
                            touched_cfs: &touched_cfs,
                        },
                    );
                }
                Err(error) => {
                    event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
                }
            }
        }

        if !event_loop.actors.wal_actor.is_cloud_async() {
            const MAX_DRAIN_WRITES_AFTER_BATCH: usize = 1024;
            let _ = event_loop.drain_pending_writes(msg_rx, MAX_DRAIN_WRITES_AFTER_BATCH);
            event_loop.sync_batched_wal_if_needed(msg_rx);
        }

        event_loop.maybe_flush_cloud_async_wal();
        event_loop.drain_auto_flush_memtables();
        HandleOutcome::Continue
    }

    #[cfg(test)]
    pub(super) fn append(
        event_loop: &mut EventLoop,
        msg_rx: &Receiver<RuntimeMsg>,
        request: AppendRequest,
    ) -> HandleOutcome {
        let AppendRequest {
            request_id,
            cf_id,
            key,
            value,
            ttl_seconds,
            insert_only,
        } = request;
        if !Self::accept_write(event_loop, request_id) {
            return HandleOutcome::Continue;
        }
        if let Err(error) = event_loop.ensure_l0_write_admission(&[cf_id]) {
            event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
            return HandleOutcome::Continue;
        }

        let result = event_loop.actors.wal_actor.append_single_op(
            &mut event_loop.state,
            crate::runtime::actors::wal::AppendParams {
                request_id,
                cf_id,
                key: bytes::Bytes::from(key),
                value: value.map(bytes::Bytes::from),
                insert_only,
                ttl_seconds,
            },
        );
        match result {
            Ok((sequence, deferred)) => {
                Self::handle_append_success(event_loop, request_id, sequence, deferred);
            }
            Err(error) => {
                event_loop.respond(
                    request_id,
                    RuntimeResponse::Error {
                        request_id,
                        error: cntryl_midge_core::common::MidgeError::Internal(error.to_string()),
                    },
                );
            }
        }

        event_loop.sync_batched_wal_if_needed(msg_rx);
        event_loop.maybe_flush_cloud_async_wal();
        event_loop.drain_auto_flush_memtables();
        HandleOutcome::Continue
    }

    #[cfg(test)]
    pub(super) fn append_delete_range(
        event_loop: &mut EventLoop,
        msg_rx: &Receiver<RuntimeMsg>,
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        durability_policy: Option<DurabilityPolicy>,
    ) -> HandleOutcome {
        if !Self::accept_write(event_loop, request_id) {
            return HandleOutcome::Continue;
        }
        if let Err(error) = event_loop.ensure_l0_write_admission(&[cf_id]) {
            event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
            return HandleOutcome::Continue;
        }

        let result = event_loop.actors.wal_actor.append_single_range_delete(
            &mut event_loop.state,
            request_id,
            cf_id,
            bytes::Bytes::from(start_key),
            bytes::Bytes::from(end_key),
            durability_policy,
        );
        match result {
            Ok((sequence, deferred)) => {
                Self::handle_append_success(event_loop, request_id, sequence, deferred);
            }
            Err(error) => {
                event_loop.respond(
                    request_id,
                    RuntimeResponse::Error {
                        request_id,
                        error: cntryl_midge_core::common::MidgeError::Internal(error.to_string()),
                    },
                );
            }
        }

        event_loop.sync_batched_wal_if_needed(msg_rx);
        event_loop.maybe_flush_cloud_async_wal();
        event_loop.drain_auto_flush_memtables();
        HandleOutcome::Continue
    }

    pub(super) fn sync(event_loop: &mut EventLoop, request_id: u64) -> HandleOutcome {
        let result = event_loop.sync_wal_generation(CompletionSource::SealedGeneration);
        let resp = result.map_or_else(
            |error| RuntimeResponse::Error { request_id, error },
            |()| RuntimeResponse::Ok { request_id },
        );
        event_loop.respond(request_id, resp);
        HandleOutcome::Continue
    }

    #[cfg(test)]
    pub(super) fn rotate(event_loop: &mut EventLoop, request_id: u64) -> HandleOutcome {
        let result = event_loop.rotate_local_wal_transition();
        let resp = result.map_or_else(
            |error| RuntimeResponse::Error {
                request_id,
                error: cntryl_midge_core::common::MidgeError::Internal(error.to_string()),
            },
            |_| RuntimeResponse::Ok { request_id },
        );
        event_loop.respond(request_id, resp);
        HandleOutcome::Continue
    }

    /// Answer once the cloud holds what [`RuntimeMsg::WaitCloudDurable`] asks
    /// for.
    ///
    /// The cloud frontier counts WAL records only. It can pass a commit that
    /// has none, and it never reaches one that no logged commit follows, so
    /// such a commit is looked up in the record of unflushed ones instead.
    pub(super) fn wait_cloud_durable(
        event_loop: &mut EventLoop,
        request_id: u64,
        sequence: u64,
        asserted_family: Option<cntryl_midge_core::types::ColumnFamilyId>,
    ) -> HandleOutcome {
        let not_yet = |message: String| RuntimeResponse::Error {
            request_id,
            error: cntryl_midge_core::common::MidgeError::Busy(message),
        };
        if sequence > event_loop.state.sequence {
            event_loop.respond(
                request_id,
                not_yet(format!("no commit has reached sequence {sequence} yet")),
            );
            return HandleOutcome::Continue;
        }
        if let Some(cf_id) = asserted_family {
            if event_loop
                .state
                .family_awaits_flush_for_durability(cf_id, sequence)
            {
                event_loop.respond(
                    request_id,
                    not_yet(format!(
                        "column family {cf_id} holds commits that skipped the WAL and that no \
                         published flush covers yet; flush the family, then retry"
                    )),
                );
                return HandleOutcome::Continue;
            }
        } else if event_loop.state.awaits_flush_for_durability(sequence) {
            // A fenced or shut down writer publishes no flush any more.
            let still_open = event_loop
                .check_accepted_work_authority()
                .and_then(|()| event_loop.pipeline.wal_transition.ensure_ready());
            if let Err(error) = still_open {
                event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
                return HandleOutcome::Continue;
            }
            let router = &event_loop.routing.router;
            event_loop.pipeline.durability.queue_flush_wait(
                FlushDurabilityWait {
                    request_id,
                    sequence,
                },
                |queued| router.registered_at(queued).is_some(),
            );
            return HandleOutcome::Continue;
        }
        // The frontier proves every WAL record at or below it, so the last
        // record at or below `sequence` is all there is to wait for.
        let logged = event_loop
            .last_logged_sequence()
            .map_or(sequence, |last| sequence.min(last));
        Self::seal_for_cloud(event_loop, request_id, logged, true)
    }

    pub(super) fn seal_for_cloud(
        event_loop: &mut EventLoop,
        request_id: u64,
        sequence: u64,
        wait_for_ack: bool,
    ) -> HandleOutcome {
        if !event_loop.actors.wal_actor.is_cloud_async() {
            let resp = if event_loop.state.wal.frontiers.local_durable() >= sequence {
                RuntimeResponse::Ok { request_id }
            } else {
                RuntimeResponse::Error {
                    request_id,
                    error: cntryl_midge_core::common::MidgeError::InvalidArgument(
                        "cloud durability requested outside cloud-backed mode".to_string(),
                    ),
                }
            };
            event_loop.respond(request_id, resp);
            return HandleOutcome::Continue;
        }

        if let Err(error) = event_loop.check_accepted_work_authority() {
            event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
            return HandleOutcome::Continue;
        }

        if event_loop.state.wal.frontiers.cloud_durable() >= sequence {
            event_loop.respond(request_id, RuntimeResponse::Ok { request_id });
            return HandleOutcome::Continue;
        }
        // A fenced runtime can no longer prove cloud durability for anything
        // beyond the committed frontier. Refuse now instead of queueing a
        // waiter whose only possible outcome is a later failure.
        if let Err(error) = event_loop.pipeline.wal_transition.ensure_ready() {
            event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
            return HandleOutcome::Continue;
        }

        let mut inflight_segment = event_loop
            .pipeline
            .durability
            .inflight_segment_for_sequence(sequence);
        if inflight_segment.is_none()
            && (event_loop.state.wal.pending_writes > 0
                || event_loop.state.wal.frontiers.local_durable() < sequence)
        {
            // A missing route means the caller abandoned the request, which
            // is a zero budget, not an unbounded one. It bounds admission
            // only: a seal that starts outlives the caller.
            let admission = event_loop.registered_request_deadline(request_id);
            match event_loop.start_cloud_seal_for_request(
                &admission,
                request_id,
                sequence,
                wait_for_ack,
            ) {
                Ok(true) => return HandleOutcome::Continue,
                Ok(false) => {}
                Err(error) => {
                    event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
                    return HandleOutcome::Continue;
                }
            }
        }

        // No record holds a sequence below the open segment's first that
        // no segment holds, such as one an earlier process reserved (#843):
        // the cloud holds it once every segment before the open one is
        // durable, which the newest inflight segment's acknowledgement
        // proves.
        let open_first_seq = event_loop
            .state
            .wal
            .history
            .ledger()
            .open_member()
            .open
            .first_seq;
        if inflight_segment.is_none() && sequence < open_first_seq {
            inflight_segment = event_loop.pipeline.durability.newest_inflight_segment();
        }
        if !wait_for_ack || event_loop.state.wal.frontiers.cloud_durable() >= sequence {
            event_loop.drain_auto_flush_memtables();
            event_loop.respond(request_id, RuntimeResponse::Ok { request_id });
        } else if let Some(segment_id) = inflight_segment {
            event_loop.drain_auto_flush_memtables();
            event_loop
                .pipeline
                .durability
                .queue_waiter_for_key(segment_id, DurabilityWaiter::CloudDurability { request_id });
        } else {
            event_loop.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: cntryl_midge_core::common::MidgeError::Internal(format!(
                        "no inflight cloud upload covers sequence {sequence}"
                    )),
                },
            );
        }
        HandleOutcome::Continue
    }

    fn accept_write(event_loop: &mut EventLoop, request_id: u64) -> bool {
        if let Err(error) = event_loop.check_lease_health() {
            event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
            return false;
        }
        if let Err(error) = event_loop.check_cloud_wal_admission() {
            if matches!(error, cntryl_midge_core::common::MidgeError::WriteStall(_)) {
                event_loop
                    .state
                    .diagnostics
                    .record_write_admission_rejection(
                        crate::diagnostics::WriteAdmissionRejection::CloudWal,
                    );
            }
            event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
            return false;
        }
        true
    }

    #[cfg(test)]
    fn handle_append_success(
        event_loop: &mut EventLoop,
        request_id: u64,
        sequence: u64,
        deferred: bool,
    ) {
        event_loop.publish_snapshot();

        event_loop.settle_applied_write(request_id, deferred);

        event_loop.respond(
            request_id,
            RuntimeResponse::WalAppended {
                request_id,
                sequence,
            },
        );
    }
}
