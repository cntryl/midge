//! The batched sync of buffered commits, which runs beside further appends
//! (#1554). It is not WAL work that later writes queue behind, so it stays out
//! of `wal_group_in_flight`. Every other sync, rotation and spill settles it
//! first.

use super::super::durability_sync::CompletionSource;
use super::super::EventLoop;
use crate::runtime::actors::wal::WalSyncReceipt;
use crate::runtime::wal_transition_boundary::WalTransitionBoundary;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::wal::traits::{WalPendingSync, WalSyncCompletion};
use cntryl_midge_durability::wal::DurabilityPolicy;
use crossbeam::channel::Select;
use std::time::Duration;

/// Most unsynced WAL bytes accepted beyond the sync in flight.
const MAX_UNSYNCED_BEHIND_SYNC: u64 = 4 * 1024 * 1024;

pub(super) struct BufferedSync {
    pending: WalPendingSync,
    receipt: WalSyncReceipt,
    /// The durability generation this sync covers. Waiters that joined after
    /// its submission belong to the next one.
    generation: u64,
    deadline: OperationDeadline,
}

impl EventLoop {
    pub(in crate::runtime::event_loop) fn buffered_sync_in_flight(&self) -> bool {
        self.pipeline.wal_commits.buffered_sync.is_some()
    }

    pub(in crate::runtime::event_loop) fn register_buffered_sync<'a>(
        &'a self,
        select: &mut Select<'a>,
    ) {
        if let Some(sync) = &self.pipeline.wal_commits.buffered_sync {
            sync.pending.register_receipt(select);
        }
    }

    pub(in crate::runtime::event_loop) fn buffered_sync_timeout(&self) -> Option<Duration> {
        let sync = self.pipeline.wal_commits.buffered_sync.as_ref()?;
        Some(sync.deadline.remaining())
    }

    /// Submit the appended prefix for syncing without waiting for it. False
    /// when this writer cannot overlap, and the caller must sync inline.
    pub(in crate::runtime::event_loop) fn start_buffered_sync(&mut self) -> MidgeResult<bool> {
        self.settle_buffered_sync()?;
        let generation = self.pipeline.durability.current_key();
        let Some(next_generation) = self.next_wal_generation(generation)? else {
            return Ok(false);
        };
        self.pipeline.wal_transition.ensure_ready()?;
        let (pending, receipt) = match self.actors.wal_actor.submit_batched_sync(&mut self.state) {
            Ok(Some(submitted)) => submitted,
            Ok(None) => return Ok(false),
            Err(error) => {
                if self.actors.wal_actor.is_fenced()
                    || error.severity() == cntryl_midge_core::common::Severity::Fenced
                {
                    self.fence_wal_transition(&error, None);
                }
                return Err(error);
            }
        };
        self.pipeline.wal_commits.buffered_sync = Some(BufferedSync {
            pending,
            receipt,
            generation,
            deadline: OperationDeadline::from_budget(self.pipeline.storage_io_timeout),
        });
        // Rotate now: the sync does not cover what is appended from here on.
        if let Err(error) = WalTransitionBoundary::BeforeCoordinatorCommit
            .check()
            .and_then(|()| {
                self.pipeline
                    .durability
                    .rotate_from_to(generation, next_generation)
            })
            .and_then(|()| WalTransitionBoundary::AfterCoordinatorCommit.check())
        {
            self.fence_wal_transition(&error, None);
            return Err(error);
        }
        if self.pipeline.inline_flush_worker {
            // Deterministic fixtures execute the same receipt protocol inline.
            self.settle_buffered_sync()?;
        }
        Ok(true)
    }

    /// Commit the sync in flight if it has finished, or fence when it is late.
    pub(in crate::runtime::event_loop) fn progress_buffered_sync(&mut self) {
        let Some(sync) = &self.pipeline.wal_commits.buffered_sync else {
            return;
        };
        let completion = match sync.pending.try_complete() {
            Some(completion) => completion,
            None if sync.deadline.is_expired() => Err(MidgeError::OutcomeUnknown(
                "batched WAL sync expired".into(),
            )),
            None => return,
        };
        if let Err(error) = self.finish_buffered_sync(completion) {
            tracing::warn!(%error, "failed to sync batched WAL");
        }
    }

    /// Wait for the sync in flight and commit it.
    pub(in crate::runtime::event_loop) fn settle_buffered_sync(&mut self) -> MidgeResult<()> {
        let Some(sync) = &self.pipeline.wal_commits.buffered_sync else {
            return Ok(());
        };
        let completion = sync
            .pending
            .wait_with_timeout(sync.deadline.remaining())
            .map_err(|error| cntryl_midge_core::common::error::classify_commit_error(error, false));
        self.finish_buffered_sync(completion)
    }

    /// Before an append: a strict one needs the writer to itself, and a
    /// buffered one must stay within the unsynced cap. A failed sync fences
    /// the writer, which then refuses the append.
    pub(in crate::runtime::event_loop) fn settle_buffered_sync_before_append(
        &mut self,
        policy: Option<DurabilityPolicy>,
    ) {
        let policy = policy.unwrap_or_else(|| self.actors.wal_actor.durability_policy());
        if policy != DurabilityPolicy::Strict && self.has_buffered_sync_room(0) {
            return;
        }
        if let Err(error) = self.settle_buffered_sync() {
            tracing::warn!(%error, "failed to sync batched WAL");
        }
    }

    /// Whether `staged` more bytes stay within the unsynced cap.
    pub(in crate::runtime::event_loop) fn has_buffered_sync_room(&self, staged: usize) -> bool {
        self.pipeline
            .wal_commits
            .buffered_sync
            .as_ref()
            .is_none_or(|sync| {
                self.actors
                    .wal_actor
                    .bytes_appended_after(&sync.receipt)
                    .saturating_add(u64::try_from(staged).unwrap_or(u64::MAX))
                    < MAX_UNSYNCED_BEHIND_SYNC
            })
    }

    fn finish_buffered_sync(
        &mut self,
        completion: MidgeResult<WalSyncCompletion>,
    ) -> MidgeResult<()> {
        let Some(sync) = self.pipeline.wal_commits.buffered_sync.take() else {
            return Ok(());
        };
        // Refused when another failure has fenced the writer already. Any
        // other refusal would strand this generation's waiters, so fence.
        let ticket = match self.pipeline.wal_transition.begin_sync(sync.generation) {
            Ok(ticket) => ticket,
            Err(error) => {
                if !self.pipeline.wal_transition.is_fenced() {
                    self.fence_wal_transition(&error, None);
                }
                return Err(error);
            }
        };
        let committed = self
            .actors
            .wal_actor
            .finish_batched_sync(&mut self.state, sync.receipt, completion, &ticket)
            .and_then(|()| WalTransitionBoundary::BeforeWaiterCompletion.check());
        if let Err(error) = committed {
            self.fence_wal_transition(&error, None);
            return Err(error);
        }
        let completed = self
            .pipeline
            .durability
            .complete_waiters_at(sync.generation);
        self.complete_durability_waiters(completed, CompletionSource::WalSync);
        if let Err(error) = self.pipeline.wal_transition.finish_sync(ticket) {
            self.fence_wal_transition(&error, None);
            return Err(error);
        }
        WalTransitionBoundary::AfterCommitBeforeReturn.check()
    }
}
