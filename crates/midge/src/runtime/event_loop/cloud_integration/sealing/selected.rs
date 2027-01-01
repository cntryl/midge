//! A private seal frees the next segment for writes. Its publication is an
//! independent obligation and cannot install a second local position.
use super::{CloudDrain, CloudSealStage, CloudSealWaiter, EventLoop, PendingCloudSeal};
use cntryl_midge_core::common::WriteStallReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::selection::remote::{CacheBarrier, PrivateSeal};
use cntryl_midge_durability::wal::{publish::OwedSegment, traits::SelectedWalPrefix};
use crossbeam::channel::{Receiver, Select, TryRecvError};

pub(super) type SealReceipt = Receiver<MidgeResult<PrivateSeal>>;

pub(in crate::runtime::event_loop) struct SelectedPublication {
    sealed: OwedSegment,
    next: SelectedWalPrefix,
    receipt: Receiver<MidgeResult<CacheBarrier>>,
    seal_deadline: OperationDeadline,
    // A request for a newer sequence must wait for its own cut. Keeping
    // these waiters separate lets the old ack commit on a ready protocol.
    pub(super) following: Vec<CloudSealWaiter>,
}

fn awaiting_receipt<T>(deadline: OperationDeadline, receipt: &Receiver<T>) -> bool {
    let mut select = Select::new();
    select.recv(receipt);
    !deadline.is_expired() && select.try_ready().is_err()
}

impl EventLoop {
    fn can_accept_selected_publication(&self) -> bool {
        !self.wal_group_in_flight()
            && self
                .pipeline
                .selected_publication
                .as_ref()
                .is_some_and(|publication| {
                    // A verification barrier permits an ack, but a follow-up
                    // rotation would change the very layout being inspected.
                    publication.following.is_empty()
                        || !self.publication.verification_barrier.is_active()
                })
    }

    pub(in crate::runtime::event_loop) fn register_selected_receipt<'a>(
        &'a self,
        select: &mut Select<'a>,
    ) {
        if let Some(CloudSealStage::Selected(receipt)) = self
            .pipeline
            .pending_cloud_seal
            .as_ref()
            .and_then(|pending| pending.stage.as_ref())
        {
            select.recv(receipt);
        } else if self.can_accept_selected_publication()
            || self.pipeline.wal_commits.awaiting_family_drain()
        {
            if let Some(publication) = &self.pipeline.selected_publication {
                select.recv(&publication.receipt);
            }
        }
    }

    // A full mailbox rejected the command before taking ownership. Keep
    // this cut and its waiters together until the owner accepts it. Once
    // submitted, only the original receipt may settle the transition.
    pub(super) fn try_submit_selected_seal(
        &mut self,
        ticket: &crate::runtime::wal_transition::WalSealTicket,
    ) -> MidgeResult<CloudSealStage> {
        let commits = self.pipeline.commit_links.get(ticket.segment_id());
        match self
            .actors
            .wal_actor
            .submit_selected_seal(&mut self.state, ticket, commits)
        {
            Ok(reply) => Ok(CloudSealStage::Selected(reply)),
            Err(MidgeError::Busy(_)) => Ok(CloudSealStage::AwaitingControl),
            Err(error) => Err(error),
        }
    }

    pub(super) fn retry_selected_seal(&mut self, mut pending: PendingCloudSeal) {
        let attempt = if pending.deadline.is_expired() {
            Err(MidgeError::Timeout(
                "private WAL seal admission expired".into(),
            ))
        } else {
            self.try_submit_selected_seal(&pending.ticket)
        };
        match attempt {
            Ok(stage) => {
                pending.stage = Some(stage);
                self.pipeline.pending_cloud_seal = Some(pending);
            }
            Err(error) => {
                self.settle_failed_seal_step(pending.ticket, &error);
                self.fail_started_cloud_seal(pending.waiters, &error);
            }
        }
    }

    pub(super) fn progress_selected_seal(
        &mut self,
        mut pending: PendingCloudSeal,
        receipt: SealReceipt,
    ) {
        let result = match receipt.try_recv() {
            Ok(result) => result,
            Err(TryRecvError::Empty) => {
                pending.stage = Some(CloudSealStage::Selected(receipt));
                self.pipeline.pending_cloud_seal = Some(pending);
                return;
            }
            Err(TryRecvError::Disconnected) => Err(MidgeError::OutcomeUnknown(
                "private WAL seal receipt lost".into(),
            )),
        };
        let completed = result.and_then(|seal| {
            self.validate_accepted_wal_authority_within(&pending.deadline)?;
            let rotation = self.actors.wal_actor.finish_selected_seal(
                &mut self.state,
                &pending.ticket,
                seal.next,
            )?;
            Ok((rotation, seal))
        });
        let (rotation, seal) = match completed {
            Ok(completed) => completed,
            Err(error) => {
                self.fence_wal_transition(&error, Some(pending.plan.segment_id));
                self.actors
                    .wal_actor
                    .release_fenced_writer_after_completion();
                self.fail_started_cloud_seal(pending.waiters, &error);
                return;
            }
        };
        self.pipeline.selected_publication = Some(SelectedPublication {
            sealed: OwedSegment {
                segment_id: rotation.sealed_segment(),
                max_sequence: rotation.max_sequence(),
            },
            next: seal.next,
            receipt: seal.publication,
            seal_deadline: pending.deadline,
            following: Vec::new(),
        });
        if let Err(error) = self.commit_rotated_cloud_seal(pending.ticket, rotation) {
            self.fail_started_cloud_seal(pending.waiters, &error);
            return;
        }
        self.route_cloud_seal_waiters(&pending.plan, pending.started, pending.waiters);
    }

    pub(in crate::runtime::event_loop) fn progress_selected_publication(&mut self) {
        // Acknowledgement uses the same protocol as an append or local sync.
        // Leave the receipt in its bounded mailbox until the actor is free.
        if !self.can_accept_selected_publication() {
            return;
        }
        let Some(mut publication) = self.pipeline.selected_publication.take() else {
            return;
        };
        let result = match publication.receipt.try_recv() {
            Ok(result) => result,
            Err(TryRecvError::Empty) => {
                if let Err(error) = self.pipeline.wal_transition.ensure_ready() {
                    self.fail_cloud_seal_waiters(
                        std::mem::take(&mut publication.following),
                        &error,
                    );
                }
                self.pipeline.selected_publication = Some(publication);
                return;
            }
            Err(TryRecvError::Disconnected) => Err(MidgeError::OutcomeUnknown(
                "private WAL publication receipt unavailable".into(),
            )),
        };
        let completed =
            result.and_then(|barrier| self.accept_selected_publication(&publication, &barrier));
        if let Err(error) = completed {
            self.fence_wal_transition(&error, Some(publication.sealed.segment_id));
            self.fail_cloud_seal_waiters(publication.following, &error);
            return;
        }
        if !publication.following.is_empty() {
            let deadline = self.event_loop_cloud_deadline();
            let started = self.start_cloud_seal_within(&deadline);
            match (started, self.pipeline.pending_cloud_seal.as_mut()) {
                (Ok(true), Some(pending)) => pending.waiters.extend(publication.following),
                (Err(error), _) => self.fail_cloud_seal_waiters(publication.following, &error),
                _ => self.fail_cloud_seal_waiters(
                    publication.following,
                    &MidgeError::Internal("missing successor seal".into()),
                ),
            }
        }
    }

    fn accept_selected_publication(
        &mut self,
        publication: &SelectedPublication,
        barrier: &CacheBarrier,
    ) -> MidgeResult<()> {
        self.pipeline.wal_transition.ensure_ready()?;
        self.check_accepted_work_authority()?;
        let sealed = publication.sealed;
        let durability = &self.pipeline.durability;
        if barrier.next != publication.next
            || barrier.selected.epoch != publication.next.writer_epoch
            || barrier.selected.wal.is_none()
            || !barrier.tip.is_some_and(|link| {
                link.segment == sealed.segment_id && link.last_sequence == sealed.max_sequence
            })
            || durability.cloud_segment_max_sequence(sealed.segment_id) != Some(sealed.max_sequence)
            || durability.inflight_segment_for_sequence(0) != Some(sealed.segment_id)
            || durability.newest_inflight_segment() != Some(sealed.segment_id)
        {
            return Err(MidgeError::Fenced(
                "noncontiguous private WAL acknowledgement".into(),
            ));
        }
        self.pipeline
            .wal_transition
            .note_acknowledged(sealed.segment_id)?;
        self.pipeline
            .commit_links
            .release_through(sealed.segment_id);
        self.commit_contiguous_cloud_ack(&[sealed], sealed);
        self.pipeline.wal_transition.ensure_ready()
    }

    /// Shutdown and handoff wait for the same receipts as the running loop.
    /// An expired drain leaves either receipt owned by the runtime.
    pub(in crate::runtime::event_loop) fn drain_selected_cloud_within(
        &mut self,
        deadline: &OperationDeadline,
        drain: CloudDrain,
    ) -> MidgeResult<()> {
        while self.pipeline.pending_cloud_seal.is_some()
            || self.pipeline.selected_publication.is_some()
        {
            if self.pipeline.wal_commits.has_pending_group()
                || self.pipeline.memtable_apply.is_pending()
                || self.publication.verification_barrier.is_active()
            {
                return Err(MidgeError::write_stall(
                    WriteStallReason::Deferred,
                    "private WAL drain awaits an active commit or verification".into(),
                ));
            }
            if deadline.is_expired() {
                if matches!(drain, CloudDrain::Handoff) && self.awaiting_live_cloud_receipt() {
                    self.check_lease_health()?;
                    return Err(MidgeError::Timeout(
                        "handoff deadline expired while the runtime still owns the WAL seal".into(),
                    ));
                }
                if self.state.wal.cloud_owner().is_some_and(
                    cntryl_midge_durability::selection::remote::CacheOwner::retrying_upload,
                ) {
                    return Err(MidgeError::Timeout(
                        "drain deadline expired with runtime-owned cloud uploads pending".into(),
                    ));
                }
                return Err(MidgeError::OutcomeUnknown(
                    "private WAL drain deadline expired".into(),
                ));
            }
            self.progress_cloud_seal();
            self.progress_selected_publication();
            if self.pipeline.wal_transition.is_fenced() {
                return self.pipeline.wal_transition.ensure_ready();
            }
            let mut select = Select::new();
            self.register_selected_receipt(&mut select);
            if self.pipeline.pending_cloud_seal.is_some()
                || self.pipeline.selected_publication.is_some()
            {
                let remaining = self.pipeline.pending_cloud_seal.as_ref().map_or_else(
                    || deadline.remaining(),
                    |pending| deadline.remaining().min(pending.deadline.remaining()),
                );
                let _ = select.ready_timeout(remaining);
            }
        }
        self.pipeline.wal_transition.ensure_ready()
    }

    fn awaiting_live_cloud_receipt(&self) -> bool {
        if self.pipeline.wal_transition.is_fenced() || self.actors.wal_actor.is_fenced() {
            return false;
        }
        if let Some(pending) = &self.pipeline.pending_cloud_seal {
            return !pending.failed
                && match &pending.stage {
                    Some(CloudSealStage::Selected(receipt)) => {
                        awaiting_receipt(pending.deadline, receipt)
                    }
                    _ => false,
                };
        }
        self.pipeline
            .selected_publication
            .as_ref()
            .is_some_and(|publication| {
                awaiting_receipt(publication.seal_deadline, &publication.receipt)
            })
    }
}
