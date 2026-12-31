//! Batched syncs run on a helper thread so that the worker keeps appending.
//! One is in flight at a time, and the worker settles it before any request
//! other than an append.
use super::{
    bounded, invalid, with_effect, Duration, Journal, JournalWriter, Log, MidgeError, MidgeResult,
    PendingWriterEffect, Receiver, Request, SelectedWalPrefix, Sender, WalPendingSync,
    WalSyncCompletion, WalSyncPrefix, Worker,
};
use crate::selection::local::journal::OverlappedSync;
use crossbeam::channel::RecvError;
use std::time::Instant;

type Job = (OverlappedSync, PendingWriterEffect);
type Done = (OverlappedSync, MidgeResult<()>);

struct InFlight {
    prefix: WalSyncPrefix,
    response: Sender<MidgeResult<WalSyncCompletion>>,
    started: Instant,
}

pub(super) struct Overlap {
    jobs: Option<Sender<Job>>,
    done: Receiver<Done>,
    thread: Option<std::thread::JoinHandle<()>>,
    in_flight: Option<InFlight>,
}

impl Overlap {
    pub(super) fn start() -> MidgeResult<Self> {
        let (jobs, queued) = bounded::<Job>(1);
        let (finished, done) = bounded::<Done>(1);
        let gate = cntryl_midge_core::failpoints::worker_gate();
        let thread = std::thread::Builder::new()
            .name("midge-journal-sync".into())
            .spawn(move || {
                gate.run(|| {
                    for (mut sync, effect) in queued {
                        let outcome = with_effect(effect, || sync.run());
                        if finished.send((sync, outcome)).is_err() {
                            break;
                        }
                    }
                });
            })
            .map_err(MidgeError::Io)?;
        Ok(Self {
            jobs: Some(jobs),
            done,
            thread: Some(thread),
            in_flight: None,
        })
    }

    /// Where the outcome of the sync in flight will arrive.
    pub(super) fn pending(&self) -> Option<&Receiver<Done>> {
        self.in_flight.as_ref().map(|_| &self.done)
    }
}

impl Drop for Overlap {
    fn drop(&mut self) {
        self.jobs = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Worker {
    pub(super) fn overlapping(&self) -> bool {
        self.overlap
            .as_ref()
            .is_some_and(|overlap| overlap.in_flight.is_some())
    }

    /// Submit the appended prefix to the helper. The caller settled any
    /// earlier sync. Returns whether the worker must stop.
    pub(super) fn sync_overlapped(
        &mut self,
        effect: PendingWriterEffect,
        prefix: WalSyncPrefix,
        response: Sender<MidgeResult<WalSyncCompletion>>,
    ) -> bool {
        let started = Instant::now();
        if let Err(error) = self.submit_overlapped(effect, prefix) {
            self.progress.lock().stopped = true;
            let _ = response.send(Err(error));
            return true;
        }
        if let Some(overlap) = &mut self.overlap {
            overlap.in_flight = Some(InFlight {
                prefix,
                response,
                started,
            });
        }
        false
    }

    fn submit_overlapped(
        &mut self,
        effect: PendingWriterEffect,
        prefix: WalSyncPrefix,
    ) -> MidgeResult<()> {
        let (Log::Local(journal), Some(overlap)) = (&mut self.log, &self.overlap) else {
            return Err(invalid("overlapped sync requires a local journal"));
        };
        // Appends from here on belong to the next sync.
        let buffered = self
            .buffered
            .take()
            .ok_or_else(|| invalid("sync without an append"))?;
        let sync =
            journal.begin_sync(&buffered.latest, prefix, *uuid::Uuid::new_v4().as_bytes())?;
        overlap
            .jobs
            .as_ref()
            .and_then(|jobs| jobs.send((sync, effect)).ok())
            .ok_or_else(|| MidgeError::Fenced("WAL sync helper stopped".into()))
    }

    /// Wait for the sync in flight, if any. Returns whether it failed.
    pub(super) fn settle(&mut self) -> bool {
        let Some(outcome) = self
            .overlap
            .as_ref()
            .and_then(Overlap::pending)
            .map(Receiver::recv)
        else {
            return false;
        };
        self.finish_overlapped(outcome)
    }

    /// Publish a helper outcome. Returns whether the worker must stop.
    pub(super) fn finish_overlapped(&mut self, outcome: Result<Done, RecvError>) -> bool {
        let (Log::Local(journal), Some(overlap)) = (&mut self.log, &mut self.overlap) else {
            return false;
        };
        let Some(in_flight) = overlap.in_flight.take() else {
            return false;
        };
        let result = if let Ok((sync, outcome)) = outcome {
            journal.finish_overlap(sync, outcome)
        } else {
            journal.abandon_overlap();
            Err(MidgeError::Fenced("WAL sync helper stopped".into()))
        }
        .map(|()| Self::completion(journal, &in_flight));
        let failed = result.is_err();
        let mut progress = self.progress.lock();
        match &result {
            Ok((selected, _)) => progress.unclaimed = Some(*selected),
            Err(_) => progress.stopped = true,
        }
        drop(progress);
        let _ = in_flight
            .response
            .send(result.map(|(_, completion)| completion));
        failed
    }

    fn completion(
        journal: &Journal,
        in_flight: &InFlight,
    ) -> (SelectedWalPrefix, WalSyncCompletion) {
        let prefix = in_flight.prefix;
        let selected = SelectedWalPrefix {
            writer_epoch: prefix.writer_epoch,
            segment_id: prefix.segment_id,
            end_offset: prefix.end_offset,
            through: prefix.last_sequence,
            sequence_limit: journal.selector.selected.sequence_limit,
        };
        let completed_at = Instant::now();
        let completion = WalSyncCompletion {
            prefix,
            elapsed: completed_at.saturating_duration_since(in_flight.started),
            completed_at,
        };
        (selected, completion)
    }
}

impl JournalWriter {
    pub(super) fn overlapped_sync(
        &self,
        prefix: WalSyncPrefix,
        timeout: Duration,
    ) -> MidgeResult<WalPendingSync> {
        let (effect, root) =
            PendingWriterEffect::admit(self.authority.read().clone(), None, timeout)?;
        // The journal's authority has no writer groups. A root owned by this
        // thread until the receipt is collected would make its next append
        // a nested root, which the lease refuses and the writer fences on.
        debug_assert!(
            root.is_none(),
            "an overlapped sync must not leave a caller root"
        );
        let (response, receiver) = bounded(1);
        self.enqueue(Request::OverlappedSync {
            prefix,
            effect,
            response,
        })?;
        Ok(WalPendingSync::new(
            receiver,
            std::sync::Arc::new(|| None),
            root,
        ))
    }
}
