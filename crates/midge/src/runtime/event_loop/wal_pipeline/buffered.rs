//! Keep the buffered generation and its exact physical receipt paired.

use super::{CompletionSource, EventLoop, RuntimeMsg, WalSyncTicket};
use crate::runtime::actors::wal::PendingStrictSync;
use cntryl_midge_core::common::{MidgeError, MidgeResult, Severity};

pub(super) struct PendingBufferedSync {
    pub(super) io: PendingStrictSync,
    pub(super) failed: bool,
    ticket: WalSyncTicket,
    next_generation: Option<u64>,
}

impl EventLoop {
    pub(in crate::runtime::event_loop) fn can_pipeline_buffered_sync(&self) -> bool {
        self.state.wal.cloud_owner().is_none()
            && !self.pipeline.inline_flush_worker
            && !self.publication.verification_barrier.is_active()
            && !self.shutdown.shutting_down
            && self.actors.wal_actor.has_unselected_wal_tail()
    }

    pub(in crate::runtime::event_loop) fn start_buffered_sync(&mut self) -> MidgeResult<()> {
        let generation = self.pipeline.durability.current_key();
        let next_generation = self.next_wal_generation(generation)?;
        let ticket = self.pipeline.wal_transition.begin_sync(generation)?;
        match self
            .actors
            .wal_actor
            .submit_buffered_sync(&mut self.state, &ticket)
        {
            Ok(io) => {
                self.pipeline.wal_commits.buffered_sync = Some(PendingBufferedSync {
                    io,
                    failed: false,
                    ticket,
                    next_generation,
                });
                Ok(())
            }
            Err(error) => {
                if self.actors.wal_actor.is_fenced() || error.severity() == Severity::Fenced {
                    self.fence_wal_transition(&error, None);
                } else if let Err(finish_error) = self.pipeline.wal_transition.finish_sync(ticket) {
                    self.fence_wal_transition(&finish_error, None);
                }
                Err(error)
            }
        }
    }

    pub(super) fn prepare_deferred_buffered_transaction(&mut self, message: &RuntimeMsg) {
        if !self
            .pipeline
            .wal_commits
            .buffered_sync
            .as_ref()
            .is_some_and(|sync| !sync.failed)
            || self.routing.pending_msg.is_some()
            || !self.pipeline.wal_commits.deferred.is_empty()
        {
            return;
        }
        if let RuntimeMsg::ApplyTransaction {
            request_id,
            ops,
            durability_policy,
            ..
        } = message
        {
            self.actors.wal_actor.prepare_buffered_transaction(
                *request_id,
                ops,
                *durability_policy,
            );
        }
    }

    /// A timed-out operation can still be in the journal. Keep its receipt and
    /// writer owned until the effect settles, even though callers already failed.
    pub(super) fn progress_buffered_sync(&mut self) -> bool {
        let Some(mut buffered) = self.pipeline.wal_commits.buffered_sync.take() else {
            return false;
        };
        let completion = buffered.io.poll();
        if !buffered.failed && buffered.io.deadline().is_expired() {
            let error = MidgeError::OutcomeUnknown("buffered WAL sync expired".into());
            self.fence_wal_transition(&error, None);
            self.reject_deferred_wal_writes();
            buffered.failed = true;
        }
        let Some(completion) = completion else {
            self.pipeline.wal_commits.buffered_sync = Some(buffered);
            return true;
        };
        if !buffered.failed && !self.pipeline.wal_transition.is_fenced() {
            let receipt = self.actors.wal_actor.finish_exact_sync(
                &mut self.state,
                &buffered.io,
                &buffered.ticket,
                completion,
            );
            let result = receipt.and_then(|receipt| {
                self.commit_synced_generation(
                    CompletionSource::WalSync,
                    buffered.ticket.generation(),
                    buffered.next_generation,
                    buffered.ticket,
                    receipt,
                )
            });
            if let Err(error) = result {
                tracing::warn!(%error, "failed to finish buffered WAL sync");
                if self.pipeline.wal_transition.is_fenced() || self.actors.wal_actor.is_fenced() {
                    self.fence_wal_transition(&error, None);
                    self.reject_deferred_wal_writes();
                }
            }
        }
        drop(buffered.io);
        self.actors
            .wal_actor
            .release_fenced_writer_after_completion();
        true
    }
}
