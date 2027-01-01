//! One worker owns the active journal. The actor observes the append tail
//! and durable selection only after the corresponding operation succeeds.
use super::{invalid, AppendedGroup, CacheJournal, Journal, MidgeError, MidgeResult};
use crate::lease::WriterEffectGroup;
use crate::wal::{
    append_completion::{AppendResult, WalAppendPrefix, WalPendingAppend},
    format::SegmentTail,
    sequenced::SequencedWalUnit,
    spill::{Chunks, PendingSpill, SpillGroup},
    traits::{
        HistoryPressure, SelectedWalPrefix, WalAppendError, WalPendingSync, WalSyncCompletion,
        WalSyncPrefix, WalWriter, WriteAuthority,
    },
    writer_authority::PendingWriterEffect,
    WalRecord,
};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::WriteStallReason;
use crossbeam::channel::{bounded, Receiver, Sender, TrySendError};
use parking_lot::{Mutex, RwLock};
use std::sync::Arc;
use std::time::Duration;

mod cache;
pub(in crate::selection) use cache::CacheHandle;
mod catalog;
mod overlap;
pub use catalog::{CatalogEdit, CatalogHandle, CatalogOutcome, LocalSelection, ViewProtector};

impl Journal {
    /// Attach this writer's physical WAL syncs to its engine's counters.
    #[must_use]
    pub fn wal_counters(&self) -> super::CounterSink {
        self.counters.clone()
    }

    /// Observe physical ROOT syncs after transferring ownership to the worker.
    #[must_use]
    pub fn root_syncs(&self) -> crate::wal::syncs::PublicationSyncs {
        self.selector.syncs.clone()
    }

    /// Transfer a fresh active segment to the WAL actor's worker.
    ///
    /// # Errors
    /// Rejects an interrupted or already populated active file and thread creation failures.
    pub fn into_writer(self, memory: ResourceBudget) -> MidgeResult<Box<dyn WalWriter>> {
        start_worker(Log::Local(self), memory)
    }
}

impl CacheJournal {
    /// The private WAL belongs to the engine using this cache.
    #[must_use]
    pub fn wal_counters(&self) -> super::CounterSink {
        self.journal.wal_counters()
    }

    /// Observe private ROOT syncs independently of provider publication.
    #[must_use]
    pub fn root_syncs(&self) -> crate::wal::syncs::PublicationSyncs {
        self.journal.root_syncs()
    }

    /// Run the same worker under the private cache's cloud authority.
    ///
    /// # Errors
    /// Rejects stale authority, a populated active file and thread creation failures.
    pub fn into_writer(self, memory: ResourceBudget) -> MidgeResult<Box<dyn WalWriter>> {
        self.selected()?;
        let authority = self
            .authority
            .upgrade()
            .ok_or_else(|| MidgeError::Fenced("cloud writer closed".into()))?;
        let writer = start_journal_worker(Log::Cache(self), memory)?;
        authority
            .worker
            .set(CacheHandle::new(&writer))
            .map_err(|_| invalid("duplicate cache worker"))?;
        Ok(Box::new(writer))
    }
}

enum Log {
    Local(Journal),
    Cache(CacheJournal),
}

impl Log {
    fn journal(&self) -> &Journal {
        match self {
            Self::Local(journal) => journal,
            Self::Cache(cache) => &cache.journal,
        }
    }

    fn journal_mut(&mut self) -> &mut Journal {
        match self {
            Self::Local(journal) => journal,
            Self::Cache(cache) => &mut cache.journal,
        }
    }

    fn write<T>(
        &mut self,
        writes: impl Iterator<Item = (u32, u64)>,
        operation: impl FnOnce(&mut Journal) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        match self {
            Self::Local(journal) => operation(journal),
            Self::Cache(cache) => cache.write(writes, operation),
        }
    }

    #[cfg(test)]
    fn rotate(&mut self) -> MidgeResult<()> {
        let publication = *uuid::Uuid::new_v4().as_bytes();
        match self {
            Self::Local(journal) => journal.rotate(publication).map(drop),
            Self::Cache(cache) => cache.rotate(publication).map(drop),
        }
    }
}

fn with_effect<T>(
    effect: PendingWriterEffect,
    operation: impl FnOnce() -> MidgeResult<T>,
) -> MidgeResult<T> {
    // The journal acquires the filesystem effect lock. Validate the grant
    // outside that lock to avoid taking it recursively.
    let active = effect.activate()?;
    active.run(|| ()).map_err(|e| e.error)?;
    let result = operation();
    if result.is_ok() || matches!(result, Err(MidgeError::NoSpace(_))) {
        // A rollback can prove a failed append unchanged only while this
        // writer remains authoritative through the receipt.
        active
            .run(|| ())
            .map_err(|e| MidgeError::OutcomeUnknown(e.error.to_string()))?;
    }
    result
}

struct Progress {
    tail: SegmentTail,
    position: u64,
    selected: SelectedWalPrefix,
    /// The selection of a finished overlapped sync that the caller, who still
    /// compares against `selected`, has not claimed.
    unclaimed: Option<SelectedWalPrefix>,
    pressure: HistoryPressure,
    stopped: bool,
}

enum Edit {
    Reserve(u64),
    #[cfg(test)]
    Rotate(SelectedWalPrefix),
    Barrier(SelectedWalPrefix),
}

enum Request {
    Stop,
    Catalog(catalog::CatalogRequest),
    Spill {
        group: SpillGroup,
        chunks: Chunks,
        effect: PendingWriterEffect,
        response: Sender<AppendResult>,
    },
    SealCache(cache::SealRequest),
    ExtendCache(cache::ExtendRequest),
    Edit {
        edit: Edit,
        effect: PendingWriterEffect,
        response: Sender<MidgeResult<SelectedWalPrefix>>,
    },
    Append {
        prefix: WalAppendPrefix,
        units: Vec<SequencedWalUnit>,
        charge: ResourceReservation,
        effect: PendingWriterEffect,
        response: Sender<AppendResult>,
    },
    Sync {
        prefix: WalSyncPrefix,
        effect: PendingWriterEffect,
        response: Sender<MidgeResult<WalSyncCompletion>>,
    },
    OverlappedSync {
        prefix: WalSyncPrefix,
        effect: PendingWriterEffect,
        response: Sender<MidgeResult<WalSyncCompletion>>,
    },
    OverlappedSeal {
        expected: SelectedWalPrefix,
        effect: PendingWriterEffect,
        switched: Sender<MidgeResult<()>>,
        response: Sender<MidgeResult<SelectedWalPrefix>>,
    },
}

struct BufferedAppends {
    first_sequence: u64,
    latest: AppendedGroup,
}

struct Worker {
    log: Log,
    retirement: super::retirement::Retirement,
    buffered: Option<BufferedAppends>,
    flush_check: std::sync::Weak<catalog::FlushCheck>,
    progress: Arc<Mutex<Progress>>,
    /// Absent for a cloud cache, which syncs on this thread.
    overlap: Option<overlap::Overlap>,
}

impl Worker {
    fn record_append(&mut self, group: AppendedGroup) {
        if let Some(check) = self.flush_check.upgrade() {
            check.observe_append(group.completion().prefix.first_sequence);
        }
        let first_sequence = self.buffered.as_ref().map_or_else(
            || group.completion().prefix.first_sequence,
            |pending| pending.first_sequence,
        );
        self.buffered = Some(BufferedAppends {
            first_sequence,
            latest: group,
        });
    }

    fn append_spill(
        &mut self,
        effect: PendingWriterEffect,
        spill: SpillGroup,
        chunks: Chunks,
    ) -> AppendResult {
        let group = with_effect(effect, || {
            self.log.write(
                std::iter::once((spill.family, spill.prefix.first_sequence)),
                |journal| journal.append_spill(spill, chunks),
            )
        })
        .map_err(WalAppendError::unknown)?;
        let completion = group.completion();
        let mut progress = self.progress.lock();
        progress
            .tail
            .count(spill.prefix.last_sequence, spill.family);
        progress.position = completion.end_offset;
        drop(progress);
        self.record_append(group);
        Ok(completion)
    }

    fn append(
        &mut self,
        effect: PendingWriterEffect,
        prefix: WalAppendPrefix,
        units: &[SequencedWalUnit],
    ) -> AppendResult {
        let group = with_effect(effect, || {
            let writes = units.iter().map(|unit| (unit.cf_id, unit.begin_sequence));
            self.log
                .write(writes, |journal| journal.append_sequenced(prefix, units))
        })
        .map_err(|error| match error {
            // The segment returns the original error only after durably
            // truncating the failed append. A failed rollback or a lost
            // writer-effect acknowledgement carries its own error.
            MidgeError::NoSpace(_) => WalAppendError::unchanged(error),
            error => WalAppendError::unknown(error),
        })?;
        let completion = group.completion();
        let mut progress = self.progress.lock();
        for unit in units {
            progress.tail.count(unit.commit_sequence, unit.cf_id);
        }
        progress.position = completion.end_offset;
        drop(progress);
        self.record_append(group);
        Ok(completion)
    }

    fn sync(
        &mut self,
        effect: PendingWriterEffect,
        prefix: WalSyncPrefix,
    ) -> MidgeResult<WalSyncCompletion> {
        let buffered = self
            .buffered
            .as_ref()
            .ok_or_else(|| invalid("sync without an append"))?;
        let receipt = with_effect(effect, || {
            self.log.write(std::iter::empty(), |journal| {
                journal.sync_sequenced(&buffered.latest, prefix, *uuid::Uuid::new_v4().as_bytes())
            })
        })?;
        self.progress.lock().selected = SelectedWalPrefix {
            writer_epoch: prefix.writer_epoch,
            segment_id: prefix.segment_id,
            end_offset: prefix.end_offset,
            through: prefix.last_sequence,
            sequence_limit: self.log.journal().selector.selected.sequence_limit,
        };
        self.buffered = None;
        Ok(receipt)
    }

    fn reserve(
        &mut self,
        through: u64,
        effect: PendingWriterEffect,
    ) -> MidgeResult<SelectedWalPrefix> {
        let Log::Local(journal) = &mut self.log else {
            return Err(MidgeError::Busy(
                "reserve cloud IDs before extending the cache".into(),
            ));
        };
        let old = journal.selector.selected.sequence_limit;
        if through > old {
            with_effect(effect, || {
                journal.reserve(*uuid::Uuid::new_v4().as_bytes(), through - old, 0)
            })?;
        }
        let mut progress = self.progress.lock();
        let limit = journal.selector.selected.sequence_limit;
        progress.selected.sequence_limit = limit;
        if let Some(unclaimed) = &mut progress.unclaimed {
            unclaimed.sequence_limit = limit;
        }
        Ok(progress.selected)
    }

    // An explicit empty Sync still owes a WAL barrier. It cannot publish
    // a new ROOT or cover an append queued after its captured prefix.
    fn idle_barrier(
        &mut self,
        expected: SelectedWalPrefix,
        effect: PendingWriterEffect,
    ) -> MidgeResult<SelectedWalPrefix> {
        if self.buffered.is_some() || self.progress.lock().selected != expected {
            return Err(invalid("idle barrier requires the current durable prefix"));
        }
        with_effect(effect, || {
            self.log.write(std::iter::empty(), |journal| {
                journal.ready()?;
                super::sync_wal(&mut journal.log, &journal.counters)?;
                Ok(expected)
            })
        })
    }

    #[cfg(test)]
    fn rotate(
        &mut self,
        expected: SelectedWalPrefix,
        effect: PendingWriterEffect,
    ) -> MidgeResult<SelectedWalPrefix> {
        if self.buffered.is_some() || self.progress.lock().selected != expected {
            return Err(invalid("rotation requires the current durable prefix"));
        }
        let previous = self.log.journal().selector.selected.clone();
        with_effect(effect, || self.log.rotate())?;
        if let Log::Local(journal) = &self.log {
            self.retirement.defer_metadata(journal, &previous);
        }
        let next = self
            .log
            .journal()
            .selector
            .selected
            .active
            .ok_or_else(|| invalid("missing rotated WAL"))?;
        let selected = SelectedWalPrefix {
            segment_id: next.segment,
            end_offset: next.end,
            ..expected
        };
        let pressure = self.log.journal().history_pressure()?;
        let mut progress = self.progress.lock();
        progress.pressure = pressure;
        progress.tail = SegmentTail::default();
        progress.position = next.end;
        progress.selected = selected;
        Ok(selected)
    }

    fn receive(&mut self, requests: &Receiver<Request>) -> Option<Request> {
        while let Some(done) = self.overlap.as_ref().and_then(overlap::Overlap::pending) {
            let outcome = crossbeam::channel::select_biased! {
                recv(done) -> outcome => outcome,
                recv(requests) -> request => return request.ok(),
            };
            if self.finish_overlapped(outcome) {
                return None;
            }
        }
        if let Log::Cache(cache) = &mut self.log {
            while cache.retry_retirement() {
                if let Some(request) = cache.next_request(requests).transpose() {
                    return request.ok();
                }
            }
        }
        if let Log::Local(journal) = &self.log {
            while self.retirement.pending() {
                self.retirement.reclaim(journal);
                if !self.retirement.pending() {
                    break;
                }
                if let Some(request) = self.retirement.next_request(requests).transpose() {
                    return request.ok();
                }
            }
        }
        requests.recv().ok()
    }

    fn finish_retirement(&mut self) {
        match &mut self.log {
            Log::Local(journal) => self.retirement.finish(journal),
            Log::Cache(cache) => cache.finish_retirement(),
        }
    }

    fn run(mut self, requests: &Receiver<Request>) {
        while let Some(request) = self.receive(requests) {
            // Only an append may run beside an overlapped sync. Everything
            // else reads or replaces ROOT, or needs the barrier to itself.
            if !matches!(request, Request::Append { .. }) && self.settle() {
                break;
            }
            if let Log::Local(journal) = &self.log {
                if !self.overlapping() {
                    self.retirement.reclaim(journal);
                }
            }
            if self.handle(request) {
                break;
            }
        }
        // Never leave a ROOT replacement running past the writer's lease.
        self.settle();
        // A queued request owns its completion sender and possibly a lease
        // ticket. Close admission before dropping these requests so callers
        // can observe the failure immediately, even with the writer alive.
        self.progress.lock().stopped = true;
        for request in requests.try_iter() {
            drop(request);
        }
    }

    /// Whether the worker must stop after this request.
    fn handle(&mut self, request: Request) -> bool {
        match request {
            Request::Stop => {
                self.finish_retirement();
                true
            }
            Request::Catalog(request) => self.catalog(request),
            Request::Spill {
                group,
                chunks,
                effect,
                response,
            } => {
                let result = self.append_spill(effect, group, chunks);
                let failed = result.is_err();
                let _ = response.send(result);
                failed
            }
            Request::SealCache(request) => self.seal_cache(request),
            Request::ExtendCache(request) => self.extend_cache(request),
            Request::Edit {
                edit,
                effect,
                response,
            } => {
                let result = match edit {
                    Edit::Reserve(through) => self.reserve(through, effect),
                    #[cfg(test)]
                    Edit::Rotate(expected) => self.rotate(expected, effect),
                    Edit::Barrier(expected) => self.idle_barrier(expected, effect),
                };
                let failed = result
                    .as_ref()
                    .is_err_and(|err| !matches!(err, MidgeError::Busy(_)));
                let _ = response.send(result);
                failed
            }
            Request::Append {
                prefix,
                units,
                charge,
                effect,
                response,
            } => {
                let result = self.append(effect, prefix, &units);
                cntryl_midge_core::failpoints::fail_point!("midge::wal::before_append_receipt");
                drop(units);
                drop(charge);
                let failed = result.is_err();
                let _ = response.send(result);
                failed
            }
            Request::Sync {
                prefix,
                effect,
                response,
            } => {
                let result = self.sync(effect, prefix);
                let failed = result.is_err();
                let _ = response.send(result);
                failed
            }
            Request::OverlappedSync {
                prefix,
                effect,
                response,
            } => self.sync_overlapped(effect, prefix, response),
            Request::OverlappedSeal {
                expected,
                effect,
                switched,
                response,
            } => self.seal_overlapped(effect, expected, &switched, response),
        }
    }
}

struct JournalWriter {
    requests: Sender<Request>,
    overlaps: bool,
    thread: Option<std::thread::JoinHandle<()>>,
    progress: Arc<Mutex<Progress>>,
    memory: ResourceBudget,
    authority: Arc<RwLock<Option<WriteAuthority>>>,
}

fn enqueue(
    requests: &Sender<Request>,
    progress: &Mutex<Progress>,
    request: Request,
) -> MidgeResult<()> {
    let progress = progress.lock();
    if progress.stopped {
        return Err(MidgeError::Fenced("journal worker stopped".into()));
    }
    requests.try_send(request).map_err(|error| match error {
        TrySendError::Full(_) => {
            MidgeError::write_stall(WriteStallReason::QueueFull, "journal worker is busy".into())
        }
        TrySendError::Disconnected(_) => MidgeError::Fenced("journal worker stopped".into()),
    })
}

impl Drop for JournalWriter {
    fn drop(&mut self) {
        // Keep the worker and its lease alive until admitted work is terminal.
        self.progress.lock().stopped = true;
        let _ = self.requests.send(Request::Stop);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn start_worker(log: Log, memory: ResourceBudget) -> MidgeResult<Box<dyn WalWriter>> {
    Ok(Box::new(start_journal_worker(log, memory)?))
}

fn start_journal_worker(mut log: Log, memory: ResourceBudget) -> MidgeResult<JournalWriter> {
    let journal = log.journal();
    journal.ready()?;
    let root = &journal.selector.selected;
    let active = journal.log.prefix()?;
    if root.active != Some(active) || !journal.log.is_empty() {
        return Err(invalid("worker requires a fresh active segment"));
    }
    let progress = Arc::new(Mutex::new(Progress {
        tail: SegmentTail::default(),
        position: active.end,
        pressure: journal.history_pressure()?,
        stopped: false,
        unclaimed: None,
        selected: SelectedWalPrefix {
            writer_epoch: root.epoch,
            segment_id: active.segment,
            end_offset: active.end,
            through: journal.selected_through,
            sequence_limit: root.sequence_limit,
        },
    }));
    let retirement = super::retirement::Retirement::new(log.journal_mut());
    let overlap = match &log {
        Log::Local(_) => Some(overlap::Overlap::start()?),
        Log::Cache(_) => None,
    };
    let overlaps = overlap.is_some();
    let worker = Worker {
        overlap,
        log,
        retirement,
        buffered: None,
        flush_check: std::sync::Weak::new(),
        progress: progress.clone(),
    };
    // The WAL actor awaits an append while its overlapped sync is queued, and
    // the catalog (or private-cache owner) awaits one receipt. Allow all three
    // to arrive before the worker wakes, in one FIFO order.
    let (requests, receiver) = bounded(3);
    let gate = cntryl_midge_core::failpoints::worker_gate();
    let thread = std::thread::Builder::new()
        .name("midge-journal".into())
        .spawn(move || gate.run(|| worker.run(&receiver)))
        .map_err(MidgeError::Io)?;
    Ok(JournalWriter {
        requests,
        overlaps,
        thread: Some(thread),
        progress,
        memory,
        authority: Arc::new(RwLock::new(None)),
    })
}

impl JournalWriter {
    fn edit(&self, edit: Edit, timeout: Duration) -> MidgeResult<SelectedWalPrefix> {
        let started = std::time::Instant::now();
        let (effect, _root) =
            PendingWriterEffect::admit(self.authority.read().clone(), None, timeout)?;
        let (response, receiver) = bounded(1);
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err(MidgeError::Timeout("journal edit admission expired".into()));
        }
        self.enqueue(Request::Edit {
            edit,
            effect,
            response,
        })?;
        receiver.recv_timeout(remaining).map_err(|err| {
            MidgeError::OutcomeUnknown(format!("journal edit receipt unavailable: {err}"))
        })?
    }

    fn enqueue(&self, request: Request) -> MidgeResult<()> {
        enqueue(&self.requests, &self.progress, request)
    }

    fn enqueue_append(
        &self,
        request: Request,
        elapsed: Duration,
        timeout: Duration,
    ) -> Result<(), WalAppendError> {
        let expired = || {
            WalAppendError::not_queued(MidgeError::Timeout(
                "journal append admission expired".into(),
            ))
        };
        cntryl_midge_core::failpoints::fail_point!("midge::wal::timeout_before_enqueue", |_| Err(
            expired()
        ));
        if elapsed >= timeout {
            return Err(expired());
        }
        self.enqueue(request).map_err(WalAppendError::unchanged)
    }

    fn append(
        &self,
        prefix: WalAppendPrefix,
        units: Vec<SequencedWalUnit>,
        timeout: Duration,
        group: Option<&WriterEffectGroup>,
    ) -> Result<WalPendingAppend, WalAppendError> {
        let start = std::time::Instant::now();
        let bytes =
            crate::selection::wal::append_memory(&units).map_err(WalAppendError::unchanged)?;
        let charge = self
            .memory
            .reserve(bytes, "journal append")
            .map_err(WalAppendError::unchanged)?;
        let (effect, root) =
            PendingWriterEffect::admit(self.authority.read().clone(), group, timeout)
                .map_err(WalAppendError::not_queued)?;
        let (response, receiver) = bounded(1);
        self.enqueue_append(
            Request::Append {
                prefix,
                units,
                charge,
                effect,
                response,
            },
            start.elapsed(),
            timeout,
        )?;
        Ok(WalPendingAppend::new(
            receiver,
            Arc::new(|| None),
            root,
            Box::new(|_| Ok(())),
        ))
    }

    fn sync(
        &self,
        prefix: WalSyncPrefix,
        timeout: Duration,
        group: Option<&WriterEffectGroup>,
    ) -> MidgeResult<WalPendingSync> {
        let start = std::time::Instant::now();
        let (effect, root) =
            PendingWriterEffect::admit(self.authority.read().clone(), group, timeout)?;
        let (response, receiver) = bounded(1);
        if start.elapsed() >= timeout {
            return Err(MidgeError::Timeout("journal sync admission expired".into()));
        }
        self.enqueue(Request::Sync {
            prefix,
            effect,
            response,
        })?;
        Ok(WalPendingSync::new(receiver, Arc::new(|| None), root))
    }
}

impl WalWriter for JournalWriter {
    fn set_write_authority(&self, authority: Option<WriteAuthority>) {
        // The journal owns the filesystem effect for every append and ROOT
        // replacement. Forward the caller's checks before and after the job
        // without holding a second group while the journal takes that lock.
        // A queued ticket can otherwise outlive its creator and block itself.
        *self.authority.write() = authority.map(|guard| {
            Arc::new(move |check: &mut dyn FnMut()| guard.run(check)) as WriteAuthority
        });
    }

    fn supports_sequenced_submission(&self) -> bool {
        true
    }

    fn submit_spill(
        &self,
        spill: SpillGroup,
        timeout: Duration,
        root: Option<&WriterEffectGroup>,
        workspace: Option<ResourceReservation>,
    ) -> Option<Result<PendingSpill, WalAppendError>> {
        let started = std::time::Instant::now();
        let admission = PendingWriterEffect::admit(self.authority.read().clone(), root, timeout)
            .map_err(WalAppendError::not_queued);
        Some(admission.and_then(|(effect, root)| {
            let (pending, chunks, response) =
                PendingSpill::channel(self.memory.clone(), timeout, root, workspace);
            self.enqueue_append(
                Request::Spill {
                    group: spill,
                    chunks,
                    effect,
                    response,
                },
                started.elapsed(),
                timeout,
            )?;
            Ok(pending)
        }))
    }

    fn supports_sync_submission(&self) -> bool {
        true
    }

    fn submit_sequenced_batch(
        &self,
        prefix: WalAppendPrefix,
        units: Vec<SequencedWalUnit>,
        timeout: Duration,
        group: Option<&WriterEffectGroup>,
    ) -> Option<Result<WalPendingAppend, WalAppendError>> {
        Some(self.append(prefix, units, timeout, group))
    }

    fn submit_sync_prefix(
        &self,
        prefix: WalSyncPrefix,
        timeout: Duration,
        group: Option<&WriterEffectGroup>,
    ) -> Option<MidgeResult<WalPendingSync>> {
        Some(self.sync(prefix, timeout, group))
    }

    fn overlaps_sync(&self) -> bool {
        self.overlaps
    }

    fn submit_overlapped_sync(
        &self,
        prefix: WalSyncPrefix,
        timeout: Duration,
    ) -> MidgeResult<WalPendingSync> {
        self.overlapped_sync(prefix, timeout)
    }

    fn submit_overlapped_seal(
        &self,
        expected: SelectedWalPrefix,
        timeout: Duration,
    ) -> MidgeResult<Receiver<MidgeResult<SelectedWalPrefix>>> {
        self.overlapped_seal(expected, timeout)
    }

    fn claim_overlapped_sync(&self) {
        let mut progress = self.progress.lock();
        if let Some(selected) = progress.unclaimed.take() {
            progress.selected = selected;
        }
    }

    fn current_pos(&self) -> u64 {
        self.progress.lock().position
    }

    fn tail(&self) -> SegmentTail {
        self.progress.lock().tail.clone()
    }

    fn selected_prefix(&self) -> Option<SelectedWalPrefix> {
        Some(self.progress.lock().selected)
    }

    fn history_pressure(&self) -> HistoryPressure {
        self.progress.lock().pressure
    }

    fn reserve_sequences(
        &self,
        through: u64,
        timeout: Duration,
    ) -> Option<MidgeResult<SelectedWalPrefix>> {
        Some(self.edit(Edit::Reserve(through), timeout))
    }

    #[cfg(test)]
    fn rotate_selected(
        &self,
        expected: SelectedWalPrefix,
        timeout: Duration,
    ) -> Option<MidgeResult<SelectedWalPrefix>> {
        Some(self.edit(Edit::Rotate(expected), timeout))
    }

    fn sync_with_timeout(&self, timeout: Duration) -> MidgeResult<()> {
        let progress = self.progress.lock();
        if progress.stopped {
            return Err(MidgeError::Fenced("journal worker stopped".into()));
        }
        let selected = progress.selected;
        if selected.end_offset == progress.position {
            drop(progress);
            return self.edit(Edit::Barrier(selected), timeout).map(drop);
        }
        let prefix = WalSyncPrefix {
            barrier_id: 1,
            writer_epoch: selected.writer_epoch,
            segment_id: selected.segment_id,
            first_sequence: selected.through.saturating_add(1),
            last_sequence: progress
                .tail
                .last_seq
                .ok_or_else(|| invalid("missing WAL tail"))?,
            end_offset: progress.position,
        };
        drop(progress);
        self.sync(prefix, timeout, None)?
            .wait_with_timeout(timeout)
            .map(drop)
    }

    fn append_record_accounted(&self, record: &WalRecord) -> Result<u64, WalAppendError> {
        self.append_batch_accounted(std::slice::from_ref(record))
    }

    fn append_batch_accounted(&self, records: &[WalRecord]) -> Result<u64, WalAppendError> {
        if records.is_empty() {
            return Ok(self.current_pos());
        }
        Err(WalAppendError::unchanged(invalid(
            "journal requires sequenced transactions",
        )))
    }
}
