//! A private seal frees the next segment for writes. Its publication is an
//! independent obligation and cannot install a second local position.
use super::{CloudDrain, CloudSealStage, CloudSealWaiter, EventLoop, PendingCloudSeal};
use cntryl_midge_core::common::WriteStallReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::selection::remote::{
    CacheBarrier, PrivateCut, PrivateCutReceipt, PrivateSeal,
};
use cntryl_midge_durability::wal::{publish::OwedSegment, traits::SelectedWalPrefix};
use crossbeam::channel::{Receiver, Select, TryRecvError};

pub(super) type SealReceipt = Receiver<MidgeResult<PrivateSeal>>;

/// Segments that the next publication owes: everything through `sealed`.
pub(in crate::runtime::event_loop) struct SealedBehind {
    cut: PrivateCut,
    sealed: OwedSegment,
}

/// A full control mailbox leaves the cut here until the owner accepts it.
enum PublicationStage {
    Queued(Box<PrivateCut>),
    Submitted(Receiver<MidgeResult<CacheBarrier>>),
}

pub(in crate::runtime::event_loop) struct SelectedPublication {
    // The newest segment of this publication. It covers every older one.
    sealed: OwedSegment,
    next: SelectedWalPrefix,
    stage: PublicationStage,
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
        // A private seal made behind this publication is a WAL group too. Its
        // change of layout has to end before this one's result is taken in.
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
        } else if let Some(CloudSealStage::Private(receipt)) = self
            .pipeline
            .pending_cloud_seal
            .as_ref()
            .and_then(|pending| pending.stage.as_ref())
        {
            receipt.register(select);
        } else if self.can_accept_selected_publication()
            || self.pipeline.wal_commits.awaiting_family_drain()
        {
            if let Some(PublicationStage::Submitted(receipt)) = self
                .pipeline
                .selected_publication
                .as_ref()
                .map(|publication| &publication.stage)
            {
                select.recv(receipt);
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
            stage: PublicationStage::Submitted(seal.publication),
            seal_deadline: pending.deadline,
            following: Vec::new(),
        });
        if let Err(error) = self.commit_rotated_cloud_seal(pending.ticket, rotation) {
            self.fail_started_cloud_seal(pending.waiters, &error);
            return;
        }
        self.note_oversized_segment(&pending.plan);
        self.route_cloud_seal_waiters(&pending.plan, pending.started, pending.waiters);
    }

    pub(in crate::runtime::event_loop) fn progress_selected_publication(&mut self) {
        // Acknowledgement uses the same protocol as an append or local sync.
        // Leave the receipt in its bounded mailbox until the actor is free.
        if !self.can_accept_selected_publication() {
            return;
        }
        self.submit_queued_publication();
        let Some(mut publication) = self.pipeline.selected_publication.take() else {
            return;
        };
        let PublicationStage::Submitted(receipt) = &publication.stage else {
            self.pipeline.selected_publication = Some(publication);
            return;
        };
        let result = match receipt.try_recv() {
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
        if let Some(behind) = self.pipeline.private_cut.take() {
            // Install the successor in the same step. Everything that waits
            // for the WAL to be published must not see a gap.
            self.pipeline.selected_publication = Some(SelectedPublication {
                sealed: behind.sealed,
                next: behind.cut.next(),
                stage: PublicationStage::Queued(Box::new(behind.cut)),
                seal_deadline: self.event_loop_cloud_deadline(),
                following: publication.following,
            });
            self.submit_queued_publication();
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
        let acknowledged = durability.inflight_through(sealed.segment_id);
        if barrier.next != publication.next
            || barrier.selected.epoch != publication.next.writer_epoch
            || barrier.selected.wal.is_none()
            || !barrier.tip.is_some_and(|link| {
                link.segment == sealed.segment_id && link.last_sequence == sealed.max_sequence
            })
            || durability.cloud_segment_max_sequence(sealed.segment_id) != Some(sealed.max_sequence)
            || acknowledged.last() != Some(&sealed)
            || durability.newest_inflight_segment()
                != Some(
                    self.pipeline
                        .private_cut
                        .as_ref()
                        .map_or(sealed, |behind| behind.sealed)
                        .segment_id,
                )
        {
            return Err(MidgeError::Fenced(
                "noncontiguous private WAL acknowledgement".into(),
            ));
        }
        for segment in &acknowledged {
            self.pipeline
                .wal_transition
                .note_acknowledged(segment.segment_id)?;
        }
        self.pipeline
            .commit_links
            .release_through(sealed.segment_id);
        self.commit_contiguous_cloud_ack(&acknowledged, sealed);
        self.pipeline
            .oversized_segment
            .take_if(|segment| *segment <= sealed.segment_id);
        self.pipeline.wal_transition.ensure_ready()
    }

    /// Shutdown and handoff wait for the same receipts as the running loop.
    /// An expired drain leaves either receipt owned by the runtime.
    pub(in crate::runtime::event_loop) fn drain_selected_cloud_within(
        &mut self,
        deadline: &OperationDeadline,
        drain: CloudDrain,
    ) -> MidgeResult<()> {
        // This caller waits without running the background pass, which
        // otherwise says so.
        if let Some(owner) = self.state.wal.cloud_owner() {
            owner.set_awaited(true);
        }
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
                let poll = self.publication_submit_timeout().unwrap_or(remaining);
                let _ = select.ready_timeout(remaining.min(poll));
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
            .is_some_and(|publication| match &publication.stage {
                PublicationStage::Queued(_) => !publication.seal_deadline.is_expired(),
                PublicationStage::Submitted(receipt) => {
                    awaiting_receipt(publication.seal_deadline, receipt)
                }
            })
    }
}

/// Seals in the private log alone, while an earlier publication is pending.
impl EventLoop {
    /// Keep the open segment small enough to upload later. Without this it
    /// grows for as long as the pending upload takes, until its own upload
    /// needs the memory of the rows that wait for it (#1601).
    pub(super) fn maybe_seal_behind_publication(&mut self) {
        let bytes = self.actors.wal_actor.bytes_since_sync();
        if self.pipeline.wal_transition.is_fenced()
            || self.state.is_memory_mode()
            || self.state.wal.pending_writes == 0
            || !self
                .pipeline
                .durability
                .should_seal_behind_publication(bytes)
            || self.actors.wal_actor.history_pressure().full
        {
            return;
        }
        let deadline = self.event_loop_cloud_deadline();
        let started = self.prepare_cloud_seal(&deadline).and_then(|plan| {
            let Some(plan) = plan else {
                return Ok(());
            };
            self.submit_cloud_seal(plan, |event_loop, ticket| {
                event_loop
                    .actors
                    .wal_actor
                    .submit_private_seal(&mut event_loop.state, ticket, deadline.remaining())
                    .map(CloudSealStage::Private)
            })
        });
        if let Err(error) = started {
            self.pipeline.durability.defer_cloud_seal_retry();
            tracing::debug!(%error, "CloudAsync: the open segment stays unsealed");
        }
    }

    pub(super) fn progress_private_seal(
        &mut self,
        mut pending: PendingCloudSeal,
        receipt: PrivateCutReceipt,
    ) {
        let result = match receipt.try_recv() {
            Ok(result) => result,
            Err(TryRecvError::Empty) => {
                pending.stage = Some(CloudSealStage::Private(receipt));
                self.pipeline.pending_cloud_seal = Some(pending);
                return;
            }
            Err(TryRecvError::Disconnected) => Err(MidgeError::OutcomeUnknown(
                "private WAL seal receipt lost".into(),
            )),
        };
        if let Err(error @ MidgeError::Busy(_)) = &result {
            // The journal refused before it changed anything.
            let cancelled = self
                .actors
                .wal_actor
                .cancel_reversible_cloud_flush(&pending.ticket);
            if cancelled.is_ok() {
                tracing::debug!(%error, "CloudAsync: the open segment stays unsealed");
                self.pipeline
                    .wal_transition
                    .abandon_prepared_seal(pending.ticket);
                self.pipeline.durability.defer_cloud_seal_retry();
                return;
            }
        }
        let completed = result.and_then(|cut| {
            self.validate_accepted_wal_authority_within(&pending.deadline)?;
            let rotation = self.actors.wal_actor.finish_selected_seal(
                &mut self.state,
                &pending.ticket,
                cut.next(),
            )?;
            Ok((rotation, cut))
        });
        let (rotation, cut) = match completed {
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
        self.pipeline.private_cut = Some(SealedBehind {
            cut,
            sealed: OwedSegment {
                segment_id: rotation.sealed_segment(),
                max_sequence: rotation.max_sequence(),
            },
        });
        // Callers that waited for a cut of their own have it now.
        if let Some(publication) = self.pipeline.selected_publication.as_mut() {
            pending.waiters.append(&mut publication.following);
        }
        if let Err(error) = self.commit_rotated_cloud_seal(pending.ticket, rotation) {
            self.fail_started_cloud_seal(pending.waiters, &error);
            return;
        }
        self.note_oversized_segment(&pending.plan);
        self.route_cloud_seal_waiters(&pending.plan, pending.started, pending.waiters);
    }

    fn submit_queued_publication(&mut self) {
        let Some(publication) = self.pipeline.selected_publication.as_mut() else {
            return;
        };
        let PublicationStage::Queued(cut) = &publication.stage else {
            return;
        };
        let commits = self
            .pipeline
            .durability
            .inflight_through(publication.sealed.segment_id)
            .iter()
            .filter_map(|owed| {
                let links = self.pipeline.commit_links.get(owed.segment_id)?;
                Some((owed.segment_id, links))
            })
            .collect();
        let submitted = self
            .state
            .wal
            .cloud_owner()
            .ok_or_else(|| MidgeError::Fenced("missing cloud owner".into()))
            .and_then(|owner| owner.publish(PrivateCut::clone(cut), commits));
        match submitted {
            Ok(receipt) => publication.stage = PublicationStage::Submitted(receipt),
            Err(MidgeError::Busy(_)) => {}
            Err(error) => {
                let segment = publication.sealed.segment_id;
                let following = std::mem::take(&mut publication.following);
                self.fence_wal_transition(&error, Some(segment));
                self.fail_cloud_seal_waiters(following, &error);
            }
        }
    }

    /// How soon to offer a queued publication to the owner again.
    pub(in crate::runtime::event_loop) fn publication_submit_timeout(
        &self,
    ) -> Option<std::time::Duration> {
        self.pipeline
            .selected_publication
            .as_ref()
            .filter(|publication| matches!(publication.stage, PublicationStage::Queued(_)))
            .filter(|_| !self.pipeline.wal_transition.is_fenced())
            .map(|_| std::time::Duration::from_millis(1))
    }

    fn uploadable_segment_bytes(&self) -> usize {
        self.state
            .memory
            .as_ref()
            .map_or(usize::MAX, |memory| memory.wal_segment_limit)
    }

    fn note_oversized_segment(&mut self, plan: &super::CloudSealPlan) {
        if usize::try_from(plan.bytes_buffered).unwrap_or(usize::MAX)
            > self.uploadable_segment_bytes()
        {
            self.pipeline.oversized_segment = Some(plan.segment_id);
        }
    }

    /// Whether more rows could take the memory that a pending upload needs.
    /// One large transaction can make a segment that only idle memory can
    /// upload. A journal that refuses to seal leaves one growing.
    pub(in crate::runtime::event_loop) fn cloud_wal_backlogged(&self) -> bool {
        self.pipeline.oversized_segment.is_some()
            || (self.pipeline.selected_publication.is_some()
                && self.actors.wal_actor.bytes_since_sync() > self.uploadable_segment_bytes())
    }
}
