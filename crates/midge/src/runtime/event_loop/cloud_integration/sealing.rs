//! Cloud WAL segment sealing and flush scheduling.

use super::super::EventLoop;
use crate::runtime::wal_transition_boundary::WalTransitionBoundary;
use cntryl_midge_core::common::WriteStallReason;
use std::time::Instant;

mod selected;
pub(in crate::runtime::event_loop) use selected::{SealedBehind, SelectedPublication};

struct CloudSealPlan {
    segment_id: u64,
    next_segment_id: u64,
    expected_max_sequence: u64,
    bytes_buffered: u64,
}

pub(in crate::runtime::event_loop) struct PendingCloudSeal {
    ticket: crate::runtime::wal_transition::WalSealTicket,
    stage: Option<CloudSealStage>,
    plan: CloudSealPlan,
    /// The runtime's budget for the seal, not that of a caller waiting on it.
    deadline: cntryl_midge_core::common::OperationDeadline,
    started: Instant,
    failed: bool,
    waiters: Vec<CloudSealWaiter>,
}

enum CloudSealStage {
    AwaitingControl,
    Selected(selected::SealReceipt),
    /// Sealed in the private log alone, behind a pending publication.
    Private(cntryl_midge_durability::selection::remote::PrivateCutReceipt),
}

#[derive(Clone, Copy)]
pub(in crate::runtime::event_loop) enum CloudDrain {
    Handoff,
    Shutdown,
}

struct CloudSealWaiter {
    request_id: u64,
    sequence: u64,
    wait_for_ack: bool,
}

impl EventLoop {
    /// Start sealing the open segment, unless a seal is already running.
    ///
    /// `admission` bounds the checks made before any WAL work is submitted.
    /// Its expiry leaves the segment open for a retry. A submitted seal gets
    /// the runtime's own budget instead, because an expiry then fences the
    /// writer, and a caller that stops waiting must not decide that (#1280).
    pub(in crate::runtime::event_loop) fn start_cloud_seal_within(
        &mut self,
        admission: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<bool> {
        let result = self.try_start_cloud_seal_within(admission);
        if result.is_err() && self.pipeline.durability.cloud_seal_retry_needed() {
            self.pipeline.durability.defer_cloud_seal_retry();
        }
        result
    }

    fn try_start_cloud_seal_within(
        &mut self,
        admission: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<bool> {
        if self.pipeline.pending_cloud_seal.is_some() {
            return Ok(true);
        }
        let Some(plan) = self.prepare_cloud_seal(admission)? else {
            return Ok(false);
        };
        if self.pipeline.selected_publication.is_some()
            || self.pipeline.durability.newest_inflight_segment().is_some()
        {
            return Err(cntryl_midge_core::common::MidgeError::write_stall(
                WriteStallReason::Deferred,
                "private WAL publication in progress".into(),
            ));
        }
        self.submit_cloud_seal(plan, Self::try_submit_selected_seal)?;
        Ok(true)
    }

    fn submit_cloud_seal(
        &mut self,
        plan: CloudSealPlan,
        submit: impl FnOnce(
            &mut Self,
            &crate::runtime::wal_transition::WalSealTicket,
        ) -> cntryl_midge_core::common::MidgeResult<CloudSealStage>,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        let deadline = self.event_loop_cloud_deadline();
        let ticket = self.pipeline.wal_transition.begin_seal(
            plan.segment_id,
            plan.next_segment_id,
            plan.expected_max_sequence,
        )?;
        let stage = match submit(self, &ticket) {
            Ok(stage) => stage,
            Err(error) => {
                self.settle_failed_seal_step(ticket, &error);
                return Err(error);
            }
        };
        self.pipeline.pending_cloud_seal = Some(PendingCloudSeal {
            ticket,
            stage: Some(stage),
            plan,
            deadline,
            started: Instant::now(),
            failed: false,
            waiters: Vec::new(),
        });
        Ok(())
    }

    pub(in crate::runtime::event_loop) fn start_cloud_seal_for_request(
        &mut self,
        admission: &cntryl_midge_core::common::OperationDeadline,
        request_id: u64,
        sequence: u64,
        wait_for_ack: bool,
    ) -> cntryl_midge_core::common::MidgeResult<bool> {
        let waiter = CloudSealWaiter {
            request_id,
            sequence,
            wait_for_ack,
        };
        if let Some(publication) = self.pipeline.selected_publication.as_mut() {
            use crate::runtime::event_loop::wal_pipeline::MAX_DEFERRED_CALLERS;
            if admission.is_expired() {
                return Err(cntryl_midge_core::common::MidgeError::Timeout(
                    "cloud seal admission expired".into(),
                ));
            }
            if publication.following.len() >= MAX_DEFERRED_CALLERS {
                let router = &self.routing.router;
                publication
                    .following
                    .retain(|queued| router.registered_at(queued.request_id).is_some());
                if publication.following.len() >= MAX_DEFERRED_CALLERS {
                    return Err(cntryl_midge_core::common::MidgeError::write_stall(
                        WriteStallReason::QueueFull,
                        "deferred cloud seal queue full".into(),
                    ));
                }
            }
            publication.following.push(waiter);
            return Ok(true);
        }
        let started = self.start_cloud_seal_within(admission)?;
        if started {
            if let Some(pending) = self.pipeline.pending_cloud_seal.as_mut() {
                pending.waiters.push(waiter);
            }
        }
        Ok(started)
    }

    #[cfg(all(test, feature = "failpoints"))]
    pub(crate) fn pending_cloud_seal_waiter_request_ids(&self) -> Vec<u64> {
        self.pipeline
            .pending_cloud_seal
            .as_ref()
            .map(|pending| {
                pending
                    .waiters
                    .iter()
                    .map(|waiter| waiter.request_id)
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(in crate::runtime::event_loop) fn progress_cloud_seal(&mut self) {
        let Some(mut pending) = self.pipeline.pending_cloud_seal.take() else {
            return;
        };
        if !pending.failed
            && pending.deadline.is_expired()
            && !matches!(pending.stage, Some(CloudSealStage::AwaitingControl))
        {
            let error = cntryl_midge_core::common::MidgeError::OutcomeUnknown(
                "CloudAsync WAL seal deadline expired; admitted sync remains owned until completion".into(),
            );
            self.fence_wal_transition(&error, None);
            self.fail_started_cloud_seal(std::mem::take(&mut pending.waiters), &error);
            pending.failed = true;
        }
        if pending.failed {
            self.progress_failed_cloud_seal(pending);
            return;
        }
        let Some(stage) = pending.stage.take() else {
            return;
        };
        match stage {
            CloudSealStage::AwaitingControl => self.retry_selected_seal(pending),
            CloudSealStage::Selected(receipt) => self.progress_selected_seal(pending, receipt),
            CloudSealStage::Private(receipt) => self.progress_private_seal(pending, receipt),
        }
    }

    fn progress_failed_cloud_seal(&mut self, mut pending: PendingCloudSeal) {
        let Some(stage) = pending.stage.take() else {
            return;
        };
        let terminal = match &stage {
            CloudSealStage::AwaitingControl => true,
            CloudSealStage::Selected(receipt) => !matches!(
                receipt.try_recv(),
                Err(crossbeam::channel::TryRecvError::Empty)
            ),
            CloudSealStage::Private(receipt) => !matches!(
                receipt.try_recv(),
                Err(crossbeam::channel::TryRecvError::Empty)
            ),
        };
        if terminal {
            drop(stage);
            self.actors
                .wal_actor
                .release_fenced_writer_after_completion();
        } else {
            pending.stage = Some(stage);
            self.pipeline.pending_cloud_seal = Some(pending);
        }
    }

    /// Report a started seal that failed before its segment was sealed.
    ///
    /// The segment stays open and keeps its records. Nobody else sees the
    /// result of a background seal, so the failure is logged here, and the next
    /// attempt waits for the retry delay as it does when a seal cannot start.
    fn fail_started_cloud_seal(
        &mut self,
        waiters: Vec<CloudSealWaiter>,
        error: &cntryl_midge_core::common::MidgeError,
    ) {
        tracing::error!(%error, "CloudAsync: WAL seal failed after it started");
        self.pipeline.durability.defer_cloud_seal_retry();
        self.fail_cloud_seal_waiters(waiters, error);
    }

    fn fail_cloud_seal_waiters(
        &mut self,
        waiters: Vec<CloudSealWaiter>,
        error: &cntryl_midge_core::common::MidgeError,
    ) {
        for waiter in waiters {
            self.respond(
                waiter.request_id,
                crate::runtime::RuntimeResponse::Error {
                    request_id: waiter.request_id,
                    error: error.replay(),
                },
            );
        }
    }

    fn route_cloud_seal_waiters(
        &mut self,
        plan: &CloudSealPlan,
        started: Instant,
        waiters: Vec<CloudSealWaiter>,
    ) {
        self.state.diagnostics.record(|metrics| {
            metrics.record_cloud_async_wal_segment_sealed(
                plan.bytes_buffered,
                Self::elapsed_micros_to_u64(started.elapsed()),
            );
        });
        for waiter in waiters {
            // A caller that only asked for the seal has it. Its sequence can lie
            // above the sealed prefix when the newest commits have no WAL record.
            if waiter.wait_for_ack && waiter.sequence > plan.expected_max_sequence {
                self.respond(
                    waiter.request_id,
                    crate::runtime::RuntimeResponse::Error {
                        request_id: waiter.request_id,
                        error: cntryl_midge_core::common::MidgeError::Internal(format!(
                        "sealed WAL segment through sequence {}, requested cloud durability for {}",
                        plan.expected_max_sequence, waiter.sequence
                    )),
                    },
                );
            } else if !waiter.wait_for_ack
                || self.state.wal.frontiers.cloud_durable() >= waiter.sequence
            {
                self.drain_auto_flush_memtables();
                self.respond(
                    waiter.request_id,
                    crate::runtime::RuntimeResponse::Ok {
                        request_id: waiter.request_id,
                    },
                );
            } else {
                self.drain_auto_flush_memtables();
                self.pipeline.durability.queue_waiter_for_key(
                    plan.segment_id,
                    crate::runtime::durability::DurabilityWaiter::CloudDurability {
                        request_id: waiter.request_id,
                    },
                );
            }
        }
    }

    /// Seal the active cloud WAL segment on the event loop thread.
    ///
    /// Everything queued behind this call - reads, writes, acks, shutdown -
    /// waits for it, so it gets the budget the runtime promises its callers
    /// instead of waiting on the provider indefinitely. A timeout is a normal
    /// failure: the caller logs it and the seal is attempted again later.
    #[cfg(all(test, feature = "failpoints"))]
    pub(crate) fn seal_current_cloud_segment(
        &mut self,
    ) -> cntryl_midge_core::common::MidgeResult<Option<(u64, u64)>> {
        let deadline = self.event_loop_cloud_deadline();
        self.seal_current_cloud_segment_within(&deadline, CloudDrain::Shutdown)
    }

    /// Seal the open segment and wait for its publication. A submitted seal
    /// runs under the runtime's own budget, not under `deadline` (#1280).
    pub(in crate::runtime::event_loop) fn seal_current_cloud_segment_within(
        &mut self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
        drain: CloudDrain,
    ) -> cntryl_midge_core::common::MidgeResult<Option<(u64, u64)>> {
        let result = self.try_seal_current_cloud_segment(deadline, drain);
        if result.is_err() && self.pipeline.durability.cloud_seal_retry_needed() {
            self.pipeline.durability.defer_cloud_seal_retry();
        }
        result
    }

    fn try_seal_current_cloud_segment(
        &mut self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
        drain: CloudDrain,
    ) -> cntryl_midge_core::common::MidgeResult<Option<(u64, u64)>> {
        self.drain_selected_cloud_within(deadline, drain)?;
        let cut = (
            self.state.wal.open_segment(),
            self.actors.wal_actor.open_segment_max_sequence(),
        );
        if !self.start_cloud_seal_within(deadline)? {
            return Ok(None);
        }
        self.drain_selected_cloud_within(deadline, drain)?;
        Ok(Some(cut))
    }

    fn prepare_cloud_seal(
        &mut self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<Option<CloudSealPlan>> {
        if !self.actors.wal_actor.is_cloud_async() {
            return Ok(None);
        }
        if self.wal_group_in_flight() && !self.pipeline.wal_transition.is_fenced() {
            self.pipeline.durability.mark_cloud_seal_retry_needed();
            return Err(cntryl_midge_core::common::MidgeError::write_stall(
                WriteStallReason::Deferred,
                "CloudAsync WAL sealing is deferred while WAL work is in flight".into(),
            ));
        }
        // A fenced protocol refuses before reading the ledger, which may
        // already have recorded the rotation that fenced it.
        self.pipeline.wal_transition.ensure_ready()?;
        if self.state.is_memory_mode() || self.state.wal.pending_writes == 0 {
            return Ok(None);
        }
        self.pipeline.durability.mark_cloud_seal_retry_needed();
        self.validate_accepted_wal_authority_within(deadline)?;

        let segment_id = self.state.wal.open_segment();
        let next_segment_id = self.state.wal.next_segment_id();
        let expected_max_sequence = self.actors.wal_actor.open_segment_max_sequence();
        if self.pipeline.durability.current_key() != segment_id {
            let error = cntryl_midge_core::common::MidgeError::Internal(format!(
                "durability generation drift: expected current key {segment_id}"
            ));
            self.fence_wal_transition(&error, None);
            self.fail_durability_waiters_after_generation_drift(segment_id, &error);
            return Err(error);
        }
        let bytes_buffered = self.actors.wal_actor.bytes_since_sync() as u64;
        Ok(Some(CloudSealPlan {
            segment_id,
            next_segment_id,
            expected_max_sequence,
            bytes_buffered,
        }))
    }

    /// Register the rotation receipt with every component that observes it.
    ///
    /// The receipt proves the active file was renamed, so from here every
    /// failure is post-irreversible and resolves through
    /// `finish_failed_cloud_seal_transition`: the sealed segment keeps a
    /// runtime owner, accounting is transferred, and the runtime fences.
    fn commit_rotated_cloud_seal(
        &mut self,
        ticket: crate::runtime::wal_transition::WalSealTicket,
        receipt: crate::runtime::actors::wal::WalRotationReceipt,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        if let Err(error) = self.try_commit_rotated_cloud_seal(&ticket, receipt) {
            self.finish_failed_cloud_seal_transition(receipt, &error);
            return Err(error);
        }
        if let Err(error) = self.pipeline.wal_transition.finish_seal(ticket, receipt) {
            self.finish_failed_cloud_seal_transition(receipt, &error);
            return Err(error);
        }
        Ok(())
    }

    fn try_commit_rotated_cloud_seal(
        &mut self,
        ticket: &crate::runtime::wal_transition::WalSealTicket,
        receipt: crate::runtime::actors::wal::WalRotationReceipt,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        let segment_id = receipt.sealed_segment();
        let max_sequence = receipt.max_sequence();
        self.pipeline.wal_transition.note_sealed(ticket, receipt)?;
        WalTransitionBoundary::BeforeCoordinatorCommit.check()?;
        #[cfg(feature = "failpoints")]
        if cntryl_midge_core::failpoints::is_active(
            "midge::cloud::inject_coordinator_drift_after_wal_rotation",
        ) {
            let Some(drifted_generation) = receipt.next_segment().checked_add(100) else {
                return Err(cntryl_midge_core::common::MidgeError::resource_limit(
                    cntryl_midge_core::common::ResourceLimitReason::Exhausted,
                    "injected WAL coordinator generation overflow".to_string(),
                ));
            };
            self.pipeline
                .durability
                .rotate_from_to(segment_id, drifted_generation)?;
        }
        self.pipeline
            .durability
            .rotate_from_to(segment_id, receipt.next_segment())?;
        WalTransitionBoundary::AfterCoordinatorCommit.check()?;
        WalTransitionBoundary::BeforeSegmentRegistration.check()?;
        self.pipeline
            .durability
            .record_cloud_segment_inflight(segment_id, max_sequence);
        self.pipeline.wal_transition.note_queued(segment_id)?;
        WalTransitionBoundary::AfterSegmentRegistration.check()?;
        WalTransitionBoundary::BeforeAccountingTransfer.check()?;
        self.actors
            .wal_actor
            .complete_cloud_upload_seal(&mut self.state, receipt);
        self.pipeline.durability.record_cloud_flush();
        self.pipeline.durability.clear_cloud_seal_retry_needed();
        WalTransitionBoundary::AfterAccountingTransfer.check()
    }

    /// Deterministic terminal state for a cloud seal that failed after the
    /// active file was renamed.
    ///
    /// Idempotent: every step either overwrites with the same value or is a
    /// no-op once applied, so it is safe whether the failure happened before
    /// or after any individual registration step.
    pub(in crate::runtime::event_loop) fn finish_failed_cloud_seal_transition(
        &mut self,
        receipt: crate::runtime::actors::wal::WalRotationReceipt,
        error: &cntryl_midge_core::common::MidgeError,
    ) {
        let segment_id = receipt.sealed_segment();
        let max_sequence = receipt.max_sequence();
        self.pipeline
            .durability
            .record_cloud_segment_inflight(segment_id, max_sequence);
        if let Err(registration_error) = self.pipeline.wal_transition.note_queued(segment_id) {
            tracing::error!(%registration_error, segment_id, "failed to retain sealed WAL transition obligation");
        }
        self.actors
            .wal_actor
            .complete_cloud_upload_seal(&mut self.state, receipt);
        self.pipeline.durability.record_cloud_flush();
        self.pipeline.durability.clear_cloud_seal_retry_needed();
        self.fence_wal_transition(error, Some(segment_id));
        self.fail_durability_waiters_after_generation_drift(receipt.next_segment(), error);
        tracing::error!(
            %error,
            segment_id,
            next_segment_id = receipt.next_segment(),
            "CloudAsync WAL seal fenced after irreversible rotation"
        );
    }

    /// Whether a new `CloudAsync` write may enter the WAL.
    pub(in crate::runtime::event_loop) fn check_cloud_wal_admission(
        &self,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        if !self.actors.wal_actor.is_cloud_async() {
            return Ok(());
        }
        self.pipeline.wal_transition.ensure_ready()?;
        if self.cloud_wal_backlogged() {
            return Err(cntryl_midge_core::common::MidgeError::write_stall(
                WriteStallReason::CloudWal,
                "the cloud WAL upload must catch up".into(),
            ));
        }
        Ok(())
    }
}

impl EventLoop {
    /// Whether a due background seal of the open segment may start.
    ///
    /// A fenced WAL never seals again, and a publication in progress holds
    /// the next seal back. A deadline or a retry for a seal that cannot start
    /// would keep the idle loop spinning.
    pub(in crate::runtime::event_loop) fn background_cloud_seal_can_start(&self) -> bool {
        !self.pipeline.wal_transition.is_fenced() && self.pipeline.selected_publication.is_none()
    }

    pub(crate) fn maybe_flush_cloud_async_wal(&mut self) {
        if !self.actors.wal_actor.is_cloud_async() || self.wal_group_in_flight() {
            return;
        }
        if self.pipeline.selected_publication.is_some() {
            self.maybe_seal_behind_publication();
            return;
        }
        if !self.background_cloud_seal_can_start() {
            return;
        }
        if self.state.is_memory_mode() {
            return;
        }

        // No pending local records to ship.
        if self.state.wal.pending_writes == 0 {
            return;
        }

        let pending_writes = self.state.wal.pending_writes;
        let bytes_buffered = self.actors.wal_actor.bytes_since_sync();

        if !self
            .pipeline
            .durability
            .should_flush_cloud_async(pending_writes, bytes_buffered)
        {
            return;
        }

        let deadline = self.event_loop_cloud_deadline();
        if let Err(error) = self.start_cloud_seal_within(&deadline) {
            tracing::error!(error = %error, "CloudAsync: forced WAL seal failed");
        }
    }
}
