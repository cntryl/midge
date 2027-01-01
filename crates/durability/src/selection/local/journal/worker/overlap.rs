//! Batched syncs and seals run on a helper thread so that the worker keeps
//! appending. One is in flight at a time, and the worker settles it before any
//! request other than an append.
use super::{
    bounded, invalid, with_effect, Duration, Journal, JournalWriter, Log, MidgeError, MidgeResult,
    PendingWriterEffect, Receiver, Request, SegmentTail, SelectedWalPrefix, Sender, WalPendingSync,
    WalSyncCompletion, WalSyncPrefix, Worker,
};
use crate::selection::local::journal::{OverlappedSeal, OverlappedSync};
use crate::selection::Root;
use crossbeam::channel::RecvError;
use std::time::Instant;

pub(super) enum Work {
    Sync(OverlappedSync),
    Seal(OverlappedSeal),
}

impl Work {
    fn run(&mut self) -> MidgeResult<()> {
        match self {
            Self::Sync(sync) => sync.run(),
            Self::Seal(seal) => seal.run(),
        }
    }
}

type Job = (Box<Work>, PendingWriterEffect);
pub(super) type Done = (Box<Work>, MidgeResult<()>);

struct PendingSync {
    prefix: WalSyncPrefix,
    response: Sender<MidgeResult<WalSyncCompletion>>,
    started: Instant,
}

/// The caller that waits for the helper.
enum InFlight {
    Sync(PendingSync),
    Seal {
        /// Names metadata that only the replaced ROOT needs.
        previous: Box<Root>,
        response: Sender<MidgeResult<SelectedWalPrefix>>,
    },
}

impl InFlight {
    fn fail(self, error: MidgeError) {
        match self {
            Self::Sync(sync) => drop(sync.response.send(Err(error))),
            Self::Seal { response, .. } => drop(response.send(Err(error))),
        }
    }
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
                    for (mut work, effect) in queued {
                        let outcome = with_effect(effect, || work.run());
                        if finished.send((work, outcome)).is_err() {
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

    fn submit(&self, work: Work, effect: PendingWriterEffect) -> MidgeResult<()> {
        self.jobs
            .as_ref()
            .and_then(|jobs| jobs.send((Box::new(work), effect)).ok())
            .ok_or_else(|| MidgeError::Fenced("WAL sync helper stopped".into()))
    }

    /// Where the outcome of the work in flight will arrive.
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
            overlap.in_flight = Some(InFlight::Sync(PendingSync {
                prefix,
                response,
                started,
            }));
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
        overlap.submit(Work::Sync(sync), effect)
    }

    /// Move appends to the next segment and submit the seal of the current one
    /// to the helper. It covers every append so far, synced or not. The caller
    /// settled any earlier work. Returns whether the worker must stop.
    pub(super) fn seal_overlapped(
        &mut self,
        effect: PendingWriterEffect,
        expected: SelectedWalPrefix,
        switched: &Sender<MidgeResult<()>>,
        response: Sender<MidgeResult<SelectedWalPrefix>>,
    ) -> bool {
        match self.submit_seal(effect, expected) {
            Ok(previous) => {
                if let Some(overlap) = &mut self.overlap {
                    overlap.in_flight = Some(InFlight::Seal { previous, response });
                }
                let _ = switched.send(Ok(()));
                false
            }
            // Nothing changed yet: the open segment stays writable.
            Err(error @ MidgeError::Busy(_)) => {
                let _ = switched.send(Err(error));
                false
            }
            Err(error) => {
                self.progress.lock().stopped = true;
                let _ = switched.send(Err(error));
                true
            }
        }
    }

    fn submit_seal(
        &mut self,
        effect: PendingWriterEffect,
        expected: SelectedWalPrefix,
    ) -> MidgeResult<Box<Root>> {
        let (Log::Local(journal), Some(overlap)) = (&mut self.log, &self.overlap) else {
            return Err(invalid("overlapped seal requires a local journal"));
        };
        if self.progress.lock().selected != expected {
            return Err(invalid("seal requires the current selection"));
        }
        let previous = Box::new(journal.selector.selected.clone());
        let seal = journal.begin_seal(*uuid::Uuid::new_v4().as_bytes())?;
        self.buffered = None;
        let mut progress = self.progress.lock();
        progress.tail = SegmentTail::default();
        progress.position = journal.log.prefix()?.end;
        drop(progress);
        overlap.submit(Work::Seal(seal), effect)?;
        Ok(previous)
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
        let result = match outcome {
            Ok((work, outcome)) => match *work {
                Work::Sync(sync) => journal.finish_overlap(sync, outcome),
                Work::Seal(seal) => journal.finish_seal(seal, outcome),
            },
            Err(RecvError) => {
                journal.abandon_overlap();
                Err(MidgeError::Fenced("WAL sync helper stopped".into()))
            }
        };
        if let Err(error) = result {
            self.progress.lock().stopped = true;
            in_flight.fail(error);
            return true;
        }
        match in_flight {
            InFlight::Sync(sync) => {
                let (selected, completion) = Self::completion(journal, &sync);
                self.progress.lock().unclaimed = Some(selected);
                let _ = sync.response.send(Ok(completion));
                false
            }
            InFlight::Seal { previous, response } => {
                self.retirement.defer_metadata(journal, &previous);
                let sealed = Self::sealed(journal);
                let mut progress = self.progress.lock();
                match &sealed {
                    Ok((selected, pressure)) => {
                        progress.unclaimed = Some(*selected);
                        progress.pressure = *pressure;
                    }
                    Err(_) => progress.stopped = true,
                }
                drop(progress);
                let failed = sealed.is_err();
                let _ = response.send(sealed.map(|(selected, _)| selected));
                failed
            }
        }
    }

    /// The selection that a finished seal published, and its history pressure.
    fn sealed(
        journal: &Journal,
    ) -> MidgeResult<(SelectedWalPrefix, crate::wal::traits::HistoryPressure)> {
        let root = &journal.selector.selected;
        let active = root.active.ok_or_else(|| invalid("missing rotated WAL"))?;
        let selected = SelectedWalPrefix {
            writer_epoch: root.epoch,
            segment_id: active.segment,
            end_offset: active.end,
            through: journal.selected_through,
            sequence_limit: root.sequence_limit,
        };
        Ok((selected, journal.history_pressure()?))
    }

    fn completion(
        journal: &Journal,
        in_flight: &PendingSync,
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

    /// Seal the open segment beside later appends. Returns once appends go to
    /// the next segment, because the caller checks each append against this
    /// writer's position. The receipt arrives once ROOT names that segment.
    pub(super) fn overlapped_seal(
        &self,
        expected: SelectedWalPrefix,
        timeout: Duration,
    ) -> MidgeResult<Receiver<MidgeResult<SelectedWalPrefix>>> {
        let (effect, root) =
            PendingWriterEffect::admit(self.authority.read().clone(), None, timeout)?;
        debug_assert!(
            root.is_none(),
            "an overlapped seal must not leave a caller root"
        );
        let (switched, switch) = bounded(1);
        let (response, receiver) = bounded(1);
        self.enqueue(Request::OverlappedSeal {
            expected,
            effect,
            switched,
            response,
        })?;
        switch.recv_timeout(timeout).map_err(|_| {
            MidgeError::OutcomeUnknown("WAL segment switch did not finish".into())
        })??;
        Ok(receiver)
    }
}
