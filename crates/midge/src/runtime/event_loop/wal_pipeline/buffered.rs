//! The batched sync of buffered commits, which runs beside further appends
//! (#1554). It is not WAL work that later writes queue behind, so it stays out
//! of `wal_group_in_flight`. Every other sync, seal and spill settles it
//! first. A flush's seal takes the same path (#1566): it is a sync that also
//! moves later appends to the next segment.

use super::super::durability_sync::CompletionSource;
use super::super::EventLoop;
use crate::runtime::actors::wal::{PendingSeal, WalSyncReceipt};
use crate::runtime::wal_transition_boundary::WalTransitionBoundary;
use cntryl_midge_core::common::WriteStallReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::wal::traits::{SelectedWalPrefix, WalPendingSync, WalSyncCompletion};
use cntryl_midge_durability::wal::DurabilityPolicy;
use crossbeam::channel::{Select, TryRecvError};
use std::time::{Duration, Instant};

/// Most unsynced WAL bytes accepted beyond the sync in flight.
const MAX_UNSYNCED_BEHIND_SYNC: u64 = 4 * 1024 * 1024;

enum Pending {
    Sync(WalPendingSync),
    Seal(PendingSeal),
}

enum Outcome {
    Synced(WalSyncCompletion),
    Sealed(SelectedWalPrefix),
}

impl Pending {
    fn try_complete(&self) -> Option<MidgeResult<Outcome>> {
        match self {
            Self::Sync(sync) => sync
                .try_complete()
                .map(|completion| completion.map(Outcome::Synced)),
            Self::Seal(seal) => match seal.try_recv() {
                Ok(next) => Some(next.map(Outcome::Sealed)),
                Err(TryRecvError::Empty) => None,
                Err(TryRecvError::Disconnected) => Some(Err(lost_seal())),
            },
        }
    }

    fn wait(&self, timeout: Duration) -> MidgeResult<Outcome> {
        match self {
            Self::Sync(sync) => sync.wait_with_timeout(timeout).map(Outcome::Synced),
            Self::Seal(seal) => seal
                .recv_timeout(timeout)
                .map_err(|_| lost_seal())
                .and_then(|next| next.map(Outcome::Sealed)),
        }
    }
}

fn lost_seal() -> MidgeError {
    MidgeError::OutcomeUnknown("WAL seal receipt did not arrive".into())
}

pub(super) struct BufferedSync {
    pending: Pending,
    receipt: WalSyncReceipt,
    /// The flush that holds the publication turn for this seal.
    flush: Option<u64>,
    /// Bytes this process had appended when the work was submitted.
    appended: u64,
    started: Instant,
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
            match &sync.pending {
                Pending::Sync(sync) => sync.register_receipt(select),
                Pending::Seal(seal) => select.recv(seal),
            };
        }
    }

    pub(in crate::runtime::event_loop) fn buffered_sync_timeout(&self) -> Option<Duration> {
        let sync = self.pipeline.wal_commits.buffered_sync.as_ref()?;
        Some(sync.deadline.remaining())
    }

    /// Submit the appended prefix for syncing without waiting for it. False
    /// when this writer cannot overlap, and the caller must sync inline.
    ///
    /// A built flush waits for a moment without WAL work in flight, so it goes
    /// first. Under steady writes the next sync would otherwise always win.
    pub(in crate::runtime::event_loop) fn start_buffered_sync(&mut self) -> MidgeResult<bool> {
        self.settle_buffered_sync()?;
        self.schedule_next_flush_worker();
        if self.buffered_sync_in_flight() {
            // The flush started its seal, which covers these appends too.
            return Ok(true);
        }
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
        self.track_buffered_work(
            Pending::Sync(pending),
            receipt,
            None,
            (generation, next_generation),
        )?;
        Ok(true)
    }

    /// Seal the open segment without waiting for it. Later appends go to the
    /// next segment, and every other kind of WAL work waits for the seal.
    pub(in crate::runtime::event_loop) fn start_buffered_seal(
        &mut self,
        flush_id: u64,
    ) -> MidgeResult<()> {
        if self.wal_group_in_flight() && !self.pipeline.wal_transition.is_fenced() {
            return Err(MidgeError::write_stall(
                WriteStallReason::Deferred,
                "local WAL rotation is deferred while WAL work is in flight".into(),
            ));
        }
        self.settle_buffered_sync()?;
        self.pipeline.wal_transition.ensure_ready()?;
        let generation = self.pipeline.durability.current_key();
        let next_generation = self
            .next_wal_generation(generation)?
            .ok_or_else(|| MidgeError::Internal("a cloud WAL seals through its owner".into()))?;
        let sealed = self.state.wal.open_segment();
        let (pending, receipt) = match self.actors.wal_actor.submit_batched_seal(&mut self.state) {
            Ok(submitted) => submitted,
            Err(error) => {
                if self.actors.wal_actor.is_fenced()
                    || error.severity() == cntryl_midge_core::common::Severity::Fenced
                {
                    self.fence_wal_transition(&error, Some(sealed));
                }
                return Err(error);
            }
        };
        self.track_buffered_work(
            Pending::Seal(pending),
            receipt,
            Some(flush_id),
            (generation, next_generation),
        )
    }

    /// Own submitted work until its receipt, and give later commits the next
    /// durability generation.
    fn track_buffered_work(
        &mut self,
        pending: Pending,
        receipt: WalSyncReceipt,
        flush: Option<u64>,
        (generation, next_generation): (u64, u64),
    ) -> MidgeResult<()> {
        self.pipeline.wal_commits.buffered_sync = Some(BufferedSync {
            pending,
            receipt,
            flush,
            appended: self.state.wal.appended_bytes,
            started: Instant::now(),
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
        Ok(())
    }

    /// Wait for a seal in flight before using the selection it publishes.
    pub(in crate::runtime::event_loop) fn settle_buffered_seal(&mut self) -> MidgeResult<()> {
        match &self.pipeline.wal_commits.buffered_sync {
            Some(BufferedSync {
                pending: Pending::Seal(_),
                ..
            }) => self.settle_buffered_sync(),
            _ => Ok(()),
        }
    }

    /// Commit the work in flight if it has finished, or fence when it is late.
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
            .wait(sync.deadline.remaining())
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
                self.state
                    .wal
                    .appended_bytes
                    .saturating_sub(sync.appended)
                    .saturating_add(u64::try_from(staged).unwrap_or(u64::MAX))
                    < MAX_UNSYNCED_BEHIND_SYNC
            })
    }

    fn finish_buffered_sync(&mut self, completion: MidgeResult<Outcome>) -> MidgeResult<()> {
        let Some(sync) = self.pipeline.wal_commits.buffered_sync.take() else {
            return Ok(());
        };
        let flush = sync.flush;
        self.commit_buffered_work(&sync, completion)
            .inspect_err(|error| {
                // The flush reports its seal's own error and gives up the
                // publication turn.
                if let Some(flush_id) = flush {
                    self.fail_flush_pipeline(flush_id, error);
                }
            })
    }

    fn commit_buffered_work(
        &mut self,
        sync: &BufferedSync,
        completion: MidgeResult<Outcome>,
    ) -> MidgeResult<()> {
        let sealed = match sync.pending {
            Pending::Sync(_) => None,
            Pending::Seal(_) => self.state.wal.selected.map(|prefix| prefix.segment_id),
        };
        // Refused when another failure has fenced the writer already. Any
        // other refusal would strand this generation's waiters, so fence.
        let ticket = match self.pipeline.wal_transition.begin_sync(sync.generation) {
            Ok(ticket) => ticket,
            Err(error) => {
                if !self.pipeline.wal_transition.is_fenced() {
                    self.fence_wal_transition(&error, sealed);
                }
                return Err(error);
            }
        };
        let (actor, state) = (&mut self.actors.wal_actor, &mut self.state);
        let committed = match completion {
            Ok(Outcome::Sealed(next)) => {
                actor.finish_batched_seal(state, sync.receipt, next, sync.started.elapsed())
            }
            Ok(Outcome::Synced(synced)) => {
                actor.finish_batched_sync(state, sync.receipt, Ok(synced), &ticket)
            }
            Err(error) => actor.finish_batched_sync(state, sync.receipt, Err(error), &ticket),
        }
        .and_then(|()| WalTransitionBoundary::BeforeWaiterCompletion.check());
        if let Err(error) = committed {
            self.fence_wal_transition(&error, sealed);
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
