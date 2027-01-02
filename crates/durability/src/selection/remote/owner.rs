//! The coordinator is the sole holder of the control writer. A seal returns
//! the new private position first. Only its second receipt proves cloud
//! durability. Upload work has no authority to select or renew a root.

use super::{
    BackupCapture, CacheBarrier, CacheUpload, CloudBackupCut, CloudInspection, CloudSelection,
    Identity, MidgeError, MidgeResult, OperationDeadline, RemoteStores, ResourceBudget, Root,
    StagedCacheWal, Writer,
};
use crate::selection::{cache_authority::CacheAuthority, local::CacheJournal};
use crate::wal::traits::SelectedWalPrefix;
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT;
use cntryl_midge_core::io::Fs;
use cntryl_midge_core::telemetry::{CommitLinks, CounterSink};
use crossbeam::channel::{bounded, Receiver, RecvTimeoutError, Sender, TryRecvError, TrySendError};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, OnceLock, Weak,
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

mod checkpoint;
mod compaction;
mod family;
mod flush;
mod tables;
#[cfg(test)]
mod tests;
mod tracing;
pub use checkpoint::CloudCheckpoint;
pub use compaction::{CloudCompaction, CloudCompactionHandle, CompactionPartitions};
pub use family::{FamilyChange, FamilyEdit};
pub use flush::{CloudFlush, CloudFlushHandle};

/// The private position can be installed while the upload is still pending.
/// Never install the old position again when the cloud reply arrives.
pub struct PrivateSeal {
    pub next: SelectedWalPrefix,
    pub publication: Receiver<MidgeResult<CacheBarrier>>,
}

/// Segments sealed in the private log while an earlier publication was still
/// pending. The cut stays publishable after later appends and seals, and the
/// newest one covers every older one.
#[derive(Clone)]
pub struct PrivateCut(super::CacheCut);

impl PrivateCut {
    #[must_use]
    pub fn next(&self) -> SelectedWalPrefix {
        self.0.next()
    }
}

/// The receipt of [`CacheOwner::seal_private`].
pub struct PrivateCutReceipt(Receiver<MidgeResult<super::CacheCut>>);

impl PrivateCutReceipt {
    /// # Errors
    /// Reports a receipt that is not there yet or can never arrive.
    pub fn try_recv(&self) -> Result<MidgeResult<PrivateCut>, TryRecvError> {
        self.0.try_recv().map(|cut| cut.map(PrivateCut))
    }

    /// Wake `select` when the receipt arrives.
    pub fn register<'a>(&'a self, select: &mut crossbeam::channel::Select<'a>) {
        select.recv(&self.0);
    }
}

/// The traced commits of each sealed segment.
pub type SegmentCommits = Vec<(u64, Arc<CommitLinks>)>;

enum Command {
    Publish(
        Box<PrivateCut>,
        SegmentCommits,
        Sender<MidgeResult<CacheBarrier>>,
    ),
    Seal(Option<Arc<CommitLinks>>, Sender<MidgeResult<PrivateSeal>>),
    Inspect(
        Box<CloudCheckpoint>,
        ResourceBudget,
        Sender<MidgeResult<CloudInspection>>,
    ),
    Backup(Box<BackupCapture>, Sender<MidgeResult<CloudBackupCut>>),
    Family(FamilyEdit, Sender<MidgeResult<Arc<CloudSelection>>>),
    ReadFlush(Box<flush::ReadRequest>, Sender<MidgeResult<flush::Read>>),
    Flush(
        Box<flush::Checked>,
        tables::Turn,
        Sender<MidgeResult<flush::Receipt>>,
    ),
    Compact(
        Box<compaction::Staged>,
        tables::Turn,
        Sender<MidgeResult<Arc<CloudSelection>>>,
    ),
    Reserve {
        sequence: u64,
        segment: u64,
        reply: Sender<MidgeResult<SelectedWalPrefix>>,
    },
    Offer {
        target: Identity,
        checkpoint: CloudCheckpoint,
        reply: Sender<MidgeResult<Root>>,
    },
    Reclaim(OperationDeadline, Sender<MidgeResult<()>>),
    Release(Sender<MidgeResult<()>>),
}

/// One bounded mailbox per selected cloud writer. Shutdown must drain, close
/// the private WAL worker, then release or offer a directed handoff. Drop
/// alone never releases.
pub struct CacheOwner {
    mailbox: Option<Arc<Mailbox>>,
    threads: Vec<JoinHandle<()>>,
    retrying: Arc<AtomicBool>,
    awaited: Arc<AtomicBool>,
}

/// A read can observe the live grant without keeping the control worker
/// alive, issuing a renewal or acquiring a second writer lease.
#[derive(Clone)]
pub struct CloudReadLease(Weak<Mailbox>);

impl CloudReadLease {
    /// # Errors
    /// Refuses a stopped owner and an expired or fenced cache grant.
    pub fn check(&self) -> MidgeResult<()> {
        let owner = self.0.upgrade().ok_or_else(stopped)?;
        owner
            .authority
            .upgrade()
            .ok_or_else(|| owner.stopped())?
            .check()
    }
}

struct Mailbox {
    authority: Weak<CacheAuthority>,
    epoch: u64,
    stores: RemoteStores,
    namespace: Identity,
    database: Identity,
    requests: Sender<Command>,
    /// Why the control worker ended, once it lost its authority.
    lost: Arc<OnceLock<String>>,
}

impl Drop for CacheOwner {
    fn drop(&mut self) {
        self.mailbox.take();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

impl CacheOwner {
    /// All workers staging private files, including recovery before engine
    /// admission, share the inventory attached to this exact cache.
    #[must_use]
    pub fn storage_budget(&self) -> Option<cntryl_midge_storage::LocalStorageBudget> {
        self.mailbox
            .as_ref()?
            .authority
            .upgrade()?
            .storage
            .get()
            .cloned()
    }

    /// A previously accepted WAL is waiting for its immutable upload to recover.
    #[must_use]
    pub fn retrying_upload(&self) -> bool {
        self.retrying.load(Ordering::Acquire)
    }

    /// Tell the worker whether a caller waits for uploads now. A refused one is
    /// then retried sooner, at the cost of more requests.
    pub fn set_awaited(&self, awaited: bool) {
        self.awaited.store(awaited, Ordering::Release);
    }

    /// Bind snapshot admission to the same cache and epoch as the writer.
    ///
    /// # Errors
    /// Rejects an unavailable, stale or mismatched private WAL worker.
    pub fn read_lease(&self, fs: &Arc<dyn Fs>, epoch: u64) -> MidgeResult<CloudReadLease> {
        let owner = self.mailbox.as_ref().ok_or_else(stopped)?;
        owner.check(fs, epoch)?;
        Ok(CloudReadLease(Arc::downgrade(owner)))
    }

    /// # Errors
    /// Rejects stale ownership or a private writer for another filesystem.
    pub fn check(&self, fs: &Arc<dyn Fs>, epoch: u64) -> MidgeResult<()> {
        self.mailbox.as_ref().ok_or_else(stopped)?.check(fs, epoch)
    }

    /// Seal the open segment. Every upload attempt of that segment links to
    /// `commits`, the traced commits it holds.
    ///
    /// # Errors
    /// Refuses a closed owner or a full control queue before admission.
    pub fn seal(
        &self,
        commits: Option<Arc<CommitLinks>>,
    ) -> MidgeResult<Receiver<MidgeResult<PrivateSeal>>> {
        self.submit(|reply| Command::Seal(commits, reply))
    }

    /// Seal the open segment in the private log alone, so that it cannot grow
    /// while an earlier publication is pending. [`Self::publish`] the newest
    /// cut when that publication is complete.
    ///
    /// # Errors
    /// Refuses a stopped owner or a busy journal before admission. The
    /// receipt reports `Busy` if the segment stayed open and can be sealed
    /// later.
    pub fn seal_private(&self, timeout: Duration) -> MidgeResult<PrivateCutReceipt> {
        let owner = self.mailbox.as_ref().ok_or_else(stopped)?;
        let cache = owner.authority.upgrade().ok_or_else(stopped)?;
        cache.check()?;
        let worker = cache.worker.get().ok_or_else(stopped)?;
        worker.submit_seal(timeout).map(PrivateCutReceipt)
    }

    /// Publish every segment through `cut` in order. Each upload links to its
    /// own entry of `commits`.
    ///
    /// # Errors
    /// Refuses a closed owner or a full control queue before admission.
    pub fn publish(
        &self,
        cut: PrivateCut,
        commits: SegmentCommits,
    ) -> MidgeResult<Receiver<MidgeResult<CacheBarrier>>> {
        self.submit(|reply| Command::Publish(Box::new(cut), commits, reply))
    }

    /// Where uploads of the control, WAL and table stores are counted.
    #[must_use]
    pub fn upload_counters(&self) -> Vec<CounterSink> {
        self.mailbox.as_ref().map_or_else(Vec::new, |owner| {
            let stores = &owner.stores;
            [&stores.control, &stores.wal, &stores.sst]
                .map(|store| store.direct_upload_counters().clone())
                .into()
        })
    }

    /// Bind a read-only inspection to the active provider and private cache.
    ///
    /// # Errors
    /// Refuses a closed owner or a saturated queue.
    pub fn capture_inspection(
        &self,
        checkpoint: CloudCheckpoint,
        memory: ResourceBudget,
    ) -> MidgeResult<Receiver<MidgeResult<CloudInspection>>> {
        self.submit(|reply| Command::Inspect(Box::new(checkpoint), memory, reply))
    }

    /// Order a read-only backup capture after outstanding control edits.
    ///
    /// # Errors
    /// Rejects a closed owner or a saturated queue.
    pub fn capture_backup(
        &self,
        request: BackupCapture,
    ) -> MidgeResult<Receiver<MidgeResult<CloudBackupCut>>> {
        self.submit(|reply| Command::Backup(Box::new(request), reply))
    }

    /// # Errors
    /// Refuses to queue a reservation on a saturated or closed owner.
    pub fn reserve(
        &self,
        sequence: u64,
        segment: u64,
    ) -> MidgeResult<Receiver<MidgeResult<SelectedWalPrefix>>> {
        self.submit(|reply| Command::Reserve {
            sequence,
            segment,
            reply,
        })
    }

    /// Give idle reclamation a final turn before the private journal closes.
    /// It may need the journal to move its durable ancestor past an object.
    /// A busy owner or a short deadline leaves the objects in place.
    pub fn reclaim_before_close(&self, deadline: &OperationDeadline) {
        let remaining = deadline.remaining();
        if remaining < Duration::from_millis(100) {
            return;
        }
        // Leave time for the mandatory journal close and lease release.
        let limit = OperationDeadline::from_budget(remaining / 2);
        if let Ok(receipt) = self.submit(|reply| Command::Reclaim(limit, reply)) {
            let _ = receipt.recv_timeout(limit.remaining());
        }
    }

    /// # Errors
    /// Requires closure at the exact shared tip. A missing reply is uncertain.
    pub fn release(self, deadline: &OperationDeadline) -> MidgeResult<()> {
        self.finish(deadline, "release", Command::Release)
    }

    fn finish<T>(
        self,
        deadline: &OperationDeadline,
        operation: &str,
        command: impl FnOnce(Sender<MidgeResult<T>>) -> Command,
    ) -> MidgeResult<T> {
        if deadline.is_expired() {
            return Err(MidgeError::Timeout(format!("cloud {operation} expired")));
        }
        let reply = self.submit(command)?;
        reply.recv_timeout(deadline.remaining()).map_err(|_| {
            MidgeError::OutcomeUnknown(format!("cloud {operation} receipt unavailable"))
        })?
    }

    fn submit<T>(
        &self,
        command: impl FnOnce(Sender<MidgeResult<T>>) -> Command,
    ) -> MidgeResult<Receiver<MidgeResult<T>>> {
        self.mailbox.as_ref().ok_or_else(stopped)?.submit(command)
    }
}

fn stopped() -> MidgeError {
    MidgeError::Fenced("cloud control worker stopped".into())
}

impl Mailbox {
    fn stopped(&self) -> MidgeError {
        match self.lost.get() {
            Some(reason) => MidgeError::Fenced(format!("cloud control worker stopped: {reason}")),
            None => stopped(),
        }
    }

    fn check(&self, fs: &Arc<dyn Fs>, epoch: u64) -> MidgeResult<()> {
        let cache = self.authority.upgrade().ok_or_else(|| self.stopped())?;
        let cache = Some(cache)
            .filter(|cache| epoch == self.epoch && Arc::ptr_eq(&cache.fs, fs))
            .ok_or_else(|| MidgeError::Fenced("foreign private cache".into()))?;
        cache.check()?;
        cache
            .worker
            .get()
            .ok_or_else(|| MidgeError::Fenced("private WAL worker unavailable".into()))?
            .ensure_running()
    }

    fn submit<T>(
        &self,
        command: impl FnOnce(Sender<MidgeResult<T>>) -> Command,
    ) -> MidgeResult<Receiver<MidgeResult<T>>> {
        let (response, receipt) = bounded(1);
        self.requests
            .try_send(command(response))
            .map_err(|error| match error {
                TrySendError::Full(_) => MidgeError::Busy("cloud control queue full".into()),
                TrySendError::Disconnected(_) => self.stopped(),
            })?;
        Ok(receipt)
    }
}

impl Writer {
    /// Notify the engine if its active control worker loses the writer grant.
    #[must_use]
    pub fn with_lease_loss_hook(mut self, hook: Option<Arc<dyn Fn() + Send + Sync>>) -> Self {
        self.loss_hook = hook;
        self
    }

    /// Check the private claim against this exact reservation before handing
    /// its append worker to the runtime.
    ///
    /// # Errors
    /// Rejects a foreign filesystem, stale grant or unrelated cache worker.
    pub fn check_cache_binding(&self, journal: &CacheJournal, fs: &Arc<dyn Fs>) -> MidgeResult<()> {
        self.bound_cache(journal, fs).map(|_| ())
    }

    fn bound_cache(
        &self,
        journal: &CacheJournal,
        fs: &Arc<dyn Fs>,
    ) -> MidgeResult<&CacheAuthority> {
        self.check()?;
        let root = journal.selected()?;
        let cache = self
            .cache
            .as_ref()
            .filter(|cache| journal.bound_to(cache) && Arc::ptr_eq(fs, &cache.fs))
            .ok_or_else(|| MidgeError::Fenced("mismatched private cache binding".into()))?;
        if root.remote_ancestor != Some(self.selected.identity()?) {
            return Err(MidgeError::Fenced(
                "private cache belongs to a different reservation".into(),
            ));
        }
        Ok(cache)
    }

    /// Keep the bound cache exclusive while the engine drains its workers.
    ///
    /// # Errors
    /// Refuses stale writers and mismatched journals or cache filesystems.
    pub fn cache_guard(
        &self,
        journal: &CacheJournal,
        fs: &Arc<dyn Fs>,
    ) -> MidgeResult<crate::lease::LeaseGuard> {
        Ok(self.bound_cache(journal, fs)?.lock.retain())
    }

    /// Account for existing cache files and retry cleanup of scratch copies
    /// only when this writer still selects their exact remote generation.
    ///
    /// # Errors
    /// Refuses stale bindings and unreadable or over-budget inventories.
    pub fn attach_storage_budget(
        &self,
        journal: &mut CacheJournal,
        fs: &Arc<dyn Fs>,
        limit: u64,
        deadline: &OperationDeadline,
    ) -> MidgeResult<cntryl_midge_storage::LocalStorageBudget> {
        self.bound_cache(journal, fs)?;
        let io = cntryl_midge_storage::cloud::BlockingCloud::new(&self.store.stores.sst, deadline);
        journal.attach_storage_budget(limit, |name| {
            let table = self.catalog.live_table_named(name)?;
            table.check_remote(&io).ok()?;
            self.check().ok()?;
            Some(table)
        })
    }

    /// Transfer the unique writer after binding its ordered private WAL worker.
    ///
    /// # Errors
    /// Refuses a missing worker, an expired claim or failure to start the owner.
    pub fn into_cache_owner(
        self,
        memory: ResourceBudget,
        timeout: Duration,
    ) -> MidgeResult<CacheOwner> {
        self.cache_worker(&OperationDeadline::from_budget(timeout))?;
        let epoch = self.current.epoch;
        let authority = Arc::downgrade(
            self.cache
                .as_ref()
                .ok_or_else(|| MidgeError::Fenced("no private WAL cache".into()))?,
        );
        let (requests, receiver) = bounded(1);
        let lost = Arc::new(OnceLock::new());
        let mailbox = Arc::new(Mailbox {
            authority,
            epoch,
            stores: self.store.stores.clone(),
            namespace: self.current.namespace,
            database: self.selected.database,
            requests,
            lost: lost.clone(),
        });
        let (uploads, work) = bounded::<Body>(1);
        let gate = cntryl_midge_core::failpoints::worker_gate();
        let counters = self.store.stores.wal.direct_upload_counters().clone();
        let body = thread::Builder::new()
            .name("midge-cache-upload".into())
            .spawn(move || {
                gate.run(|| {
                    for job in work {
                        let result = job.stage(&memory, &counters);
                        let _ = job.reply.send(result);
                    }
                });
            })?;
        let retrying = Arc::new(AtomicBool::new(false));
        let status = retrying.clone();
        let awaited = Arc::new(AtomicBool::new(false));
        let wanted = awaited.clone();
        let control = thread::Builder::new()
            .name("midge-cloud-control".into())
            .spawn(move || {
                gate.run(|| {
                    Coordinator {
                        writer: self,
                        uploads,
                        timeout,
                        retrying: status,
                        awaited: wanted,
                        lost,
                    }
                    .run(&receiver);
                });
            })?;
        Ok(CacheOwner {
            mailbox: Some(mailbox),
            threads: vec![control, body],
            retrying,
            awaited,
        })
    }
}

struct Body {
    upload: CacheUpload,
    deadline: OperationDeadline,
    commits: Option<Arc<CommitLinks>>,
    reply: Sender<MidgeResult<StagedCacheWal>>,
}

/// The coordinator keeps sole ownership of a sealed cut across staging retries.
/// Only the matching positive control receipt may complete its publication.
struct PendingCut {
    cut: super::CacheCut,
    // Telemetry only. Kept with the cut so a retry links to the same commits.
    commits: SegmentCommits,
    completed: Sender<MidgeResult<CacheBarrier>>,
    failures: u32,
    pressure_failures: u32,
    due: Instant,
    /// When to try again instead while a caller waits.
    prompt_due: Instant,
    /// A segment was just published and more are owed. One waiting request
    /// goes first, so neither side can starve the other.
    yielding: bool,
}

impl PendingCut {
    fn new(
        cut: super::CacheCut,
        commits: SegmentCommits,
        completed: Sender<MidgeResult<CacheBarrier>>,
    ) -> Self {
        Self {
            cut,
            commits,
            completed,
            failures: 0,
            pressure_failures: 0,
            due: Instant::now(),
            prompt_due: Instant::now(),
            yielding: false,
        }
    }

    fn due(&self, awaited: bool) -> Instant {
        if awaited {
            self.prompt_due
        } else {
            self.due
        }
    }
}

/// Every attempt repeats the whole publication, some thirty requests, for as
/// long as the provider refuses it. Waits double, so an outage delays the WAL
/// by about its own length again, up to these limits.
const MAX_REFUSED_DELAY: Duration = Duration::from_secs(30);
const MAX_AWAITED_DELAY: Duration = Duration::from_secs(5);
/// How soon a waiting cut notices that a caller began to wait.
const AWAITED_POLL: Duration = Duration::from_millis(500);

impl Command {
    // Only work that checks its own inputs and leaves the pending WAL intact
    // may pass a stalled upload. An unrelated table can still be flushed.
    fn during_retry(self) -> Option<Self> {
        let busy = MidgeError::Busy("waiting for a private WAL upload".into());
        match self {
            work @ (Self::ReadFlush(..)
            | Self::Flush(..)
            | Self::Compact(..)
            | Self::Reserve { .. }) => return Some(work),
            Self::Seal(_, reply) => {
                let _ = reply.send(Err(busy));
            }
            Self::Publish(_, _, reply) => {
                let _ = reply.send(Err(busy));
            }
            Self::Inspect(_, _, reply) => {
                let _ = reply.send(Err(busy));
            }
            Self::Backup(_, reply) => {
                let _ = reply.send(Err(busy));
            }
            Self::Family(_, reply) => {
                let _ = reply.send(Err(busy));
            }
            Self::Offer { reply, .. } => {
                let _ = reply.send(Err(busy));
            }
            Self::Reclaim(_, reply) | Self::Release(reply) => {
                let _ = reply.send(Err(busy));
            }
        }
        None
    }
}

struct Coordinator {
    writer: Writer,
    uploads: Sender<Body>,
    timeout: Duration,
    retrying: Arc<AtomicBool>,
    awaited: Arc<AtomicBool>,
    lost: Arc<OnceLock<String>>,
}

impl Coordinator {
    fn run(mut self, requests: &Receiver<Command>) {
        let mut pending: Option<PendingCut> = None;
        let ended = loop {
            let request = match self.next_request(requests, pending.as_mut()) {
                Ok(request) => request,
                Err(error) => break error,
            };
            let deadline = OperationDeadline::from_budget(self.timeout);
            let Some(request) = request else {
                // A long wait is polled, in case a caller began to wait.
                let awaited = self.is_awaited();
                match pending.take_if(|cut| cut.due(awaited) <= Instant::now()) {
                    Some(cut) => pending = self.attempt(cut),
                    // Refused attempts leave files, so an outage must not keep
                    // them from being deleted.
                    None => self.writer.reclaim_due(&deadline),
                }
                continue;
            };
            let request = if pending.is_some() {
                let Some(request) = request.during_retry() else {
                    continue;
                };
                request
            } else {
                request
            };
            match request {
                Command::Seal(commits, reply) => {
                    pending = self.seal(commits, &reply, &deadline);
                }
                Command::Publish(cut, commits, completed) => {
                    pending = self.attempt(PendingCut::new(cut.0, commits, completed));
                }
                Command::Inspect(checkpoint, memory, reply) => {
                    let deadline = deadline.earlier(checkpoint.deadline);
                    let _ = reply.send(self.writer.capture_inspection(
                        &checkpoint,
                        memory,
                        deadline,
                    ));
                }
                Command::Backup(request, reply) => {
                    let deadline = deadline.earlier(request.checkpoint.deadline);
                    let _ = reply.send(self.writer.capture_backup(&request, &deadline));
                }
                Command::Family(edit, reply) => {
                    let deadline = deadline.earlier(edit.deadline);
                    let result = self.writer.edit_family(&edit, &deadline);
                    let _ = reply.send(result);
                }
                Command::ReadFlush(request, reply) => {
                    let result = self.writer.read_flush(&request, deadline);
                    let _ = reply.send(result);
                }
                Command::Flush(_, turn, _) if !turn.start() => {}
                Command::Flush(staged, turn, reply) => {
                    let result = self.writer.publish_flush(*staged, deadline);
                    self.writer.settle_turn(&turn, &result);
                    let _ = reply.send(result);
                }
                Command::Compact(_, turn, _) if !turn.start() => {}
                Command::Compact(staged, turn, reply) => {
                    let result = self.writer.publish_compaction(&staged, deadline);
                    self.writer.settle_turn(&turn, &result);
                    drop(staged);
                    let _ = reply.send(result);
                }
                Command::Reserve {
                    sequence,
                    segment,
                    reply,
                } => {
                    let _ = reply.send(self.writer.reserve_cache(sequence, segment, &deadline));
                }
                Command::Offer {
                    target,
                    checkpoint,
                    reply,
                } => {
                    let deadline = deadline.earlier(checkpoint.deadline);
                    let result = self.writer.offer_checkpoint(target, &checkpoint, &deadline);
                    let _ = reply.send(result);
                    return;
                }
                Command::Reclaim(limit, reply) => {
                    self.writer.reclaim_before_close(&deadline.earlier(limit));
                    let _ = reply.send(Ok(()));
                }
                Command::Release(reply) => {
                    let _ = reply.send(self.writer.release(&deadline));
                    return;
                }
            }
        };
        self.report_loss(&ended);
    }

    /// The next request, or `None` when the pending cut or a retirement is due.
    fn next_request(
        &mut self,
        requests: &Receiver<Command>,
        pending: Option<&mut PendingCut>,
    ) -> MidgeResult<Option<Command>> {
        let due = match pending {
            Some(cut) => {
                if std::mem::take(&mut cut.yielding) {
                    return self.writer.receive_ready(requests);
                }
                let due = cut
                    .due(self.awaited.load(Ordering::Acquire))
                    .min(Instant::now() + AWAITED_POLL);
                Some(
                    self.writer
                        .retirement
                        .wake()
                        .map_or(due, |wake| due.min(wake)),
                )
            }
            None => self.writer.retirement.wake(),
        };
        self.writer.receive_until(requests, self.timeout, due)
    }

    fn is_awaited(&self) -> bool {
        self.awaited.load(Ordering::Acquire)
    }

    fn report_loss(&mut self, ended: &MidgeError) {
        // A deliberate release or handoff never gets here. A disconnected
        // owner with a healthy lease needs no notification. Fence all cache
        // users before invoking the single notification for a lost grant.
        if self.writer.check().is_err() {
            let reason = self.writer.loss.take().unwrap_or_else(|| ended.to_string());
            ::tracing::error!(%reason, "the cloud writer lost its authority");
            let _ = self.lost.set(reason);
            if let Some(cache) = &self.writer.cache {
                cache.fence();
            }
            if let Some(hook) = self.writer.loss_hook.take() {
                hook();
            }
        }
    }

    fn seal(
        &mut self,
        commits: Option<Arc<CommitLinks>>,
        reply: &Sender<MidgeResult<PrivateSeal>>,
        deadline: &OperationDeadline,
    ) -> Option<PendingCut> {
        let cut = match self.writer.seal_with_grant(deadline) {
            Ok(cut) => cut,
            Err(error) => {
                let _ = reply.send(Err(error));
                return None;
            }
        };
        let (completed, publication) = bounded(1);
        let _ = reply.send(Ok(PrivateSeal {
            next: cut.next(),
            publication,
        }));
        let commits = cut.sealed_segment().zip(commits).into_iter().collect();
        // Even a departed waiter cannot cancel the already admitted cut.
        self.attempt(PendingCut::new(cut, commits, completed))
    }

    fn attempt(&mut self, mut pending: PendingCut) -> Option<PendingCut> {
        let mut retryable_upload = false;
        let mut retryable_pressure = false;
        let timeout = self.timeout;
        let step_deadline = || OperationDeadline::from_budget(timeout);
        let result =
            self.writer
                .publish_next(&pending.cut, step_deadline, |writer, upload, deadline| {
                    // The cut can also owe older segments, recovered from a
                    // previous process. No traced commit is in those.
                    let commits = pending
                        .commits
                        .iter()
                        .find(|(segment, _)| *segment == upload.segment())
                        .map(|(_, commits)| commits.clone());
                    let (reply, receipt) = bounded(1);
                    self.uploads
                        .send(Body {
                            upload,
                            deadline: *deadline,
                            commits,
                            reply,
                        })
                        .map_err(|_| MidgeError::Fenced("cloud upload worker stopped".into()))?;
                    // This closure only writes immutable bytes. Every later
                    // attempt rechecks the exact predecessor, digest and pin.
                    // Control submission and lost authority never enter retry.
                    let staged = writer
                        .receive_until(&receipt, self.timeout, None)?
                        .ok_or_else(stopped)?;
                    // After successful staging the writer may submit a control
                    // mutation. A deadline there has an uncertain outcome.
                    if staged.is_ok() {
                        pending.pressure_failures = 0;
                        self.retrying.store(false, Ordering::Release);
                    }
                    retryable_upload = matches!(
                        staged,
                        Err(MidgeError::OutcomeUnknown(_) | MidgeError::Timeout(_))
                    );
                    retryable_pressure = staged.as_ref().is_err_and(|error| {
                        // Back off for a staging refusal that can fit when other
                        // work releases memory, for as long as that takes: giving
                        // up would stop the WAL until a restart. Writers wait or
                        // are refused meanwhile, as in a provider outage. A body
                        // that can never fit still surfaces.
                        matches!(error, MidgeError::ResourceLimit(_))
                            && !ResourceBudget::is_capacity_refusal(error)
                    });
                    staged
                });
        // An unresolved control change fences the writer. Otherwise nothing
        // uncertain was submitted, and the same cut can be published later.
        retryable_upload |=
            self.writer.check().is_ok() && result.as_ref().err().is_some_and(super::is_temporary);
        let retrying = retryable_upload || retryable_pressure;
        self.retrying.store(retrying, Ordering::Release);
        if retrying {
            let mut policy = cntryl_midge_storage::cloud::WalUploadRetryPolicy::default();
            // Memory pressure sends no request, so it keeps the short waits.
            let failures = if retryable_pressure {
                &mut pending.pressure_failures
            } else {
                policy.max_delay = MAX_REFUSED_DELAY;
                &mut pending.failures
            };
            *failures = failures.saturating_add(1);
            // 1, 2, 4, 8 and so on: a refusal that never clears stays visible.
            if let (true, Err(error)) = (failures.is_power_of_two(), &result) {
                ::tracing::warn!(%error, attempts = *failures, "the cloud WAL upload is delayed");
            }
            let (now, delay) = (Instant::now(), policy.delay_after(*failures));
            pending.due = now + delay;
            pending.prompt_due = now + delay.min(MAX_AWAITED_DELAY);
            return Some(pending);
        }
        let result = match result {
            Ok(None) => {
                pending.failures = 0;
                pending.due = Instant::now();
                pending.yielding = true;
                return Some(pending);
            }
            Ok(Some(barrier)) => Ok(barrier),
            Err(error) => Err(error),
        };
        let _ = pending.completed.send(result);
        None
    }
}

impl Writer {
    // Only an actual rotation at the end of the grant needs another
    // reservation. An idle barrier must not allocate a segment.
    fn seal_with_grant(&mut self, deadline: &OperationDeadline) -> MidgeResult<super::CacheCut> {
        let limit = self.selected.segment_limit;
        if self.cache_worker(deadline)?.needs_segment_after(limit) {
            let next = limit.checked_add(1024).ok_or_else(|| {
                MidgeError::resource_limit(
                    ResourceLimitReason::Exhausted,
                    "cloud WAL segment space exhausted".into(),
                )
            })?;
            self.reserve_cache(self.selected.sequence_limit, next, deadline)?;
        }
        self.seal_cache(deadline)
    }

    /// Read retained history on a scoped worker, because this thread also
    /// renews the lease and such work grows with the history. The selection
    /// cannot change meanwhile: only this writer edits it, and it waits here.
    pub(super) fn while_renewing<T: Send>(
        &mut self,
        work: impl FnOnce() -> MidgeResult<T> + Send,
    ) -> MidgeResult<T> {
        let (reply, receipt) = bounded(1);
        thread::scope(|scope| {
            let worker = thread::Builder::new()
                .name("midge-cloud-proof".into())
                .spawn_scoped(scope, move || {
                    let _ = reply.send(work());
                })
                .map_err(MidgeError::Io)?;
            let result = self.receive_until(&receipt, DEFAULT_STORAGE_IO_TIMEOUT, None);
            // A panic has already failed the receipt.
            let _ = worker.join();
            result?.ok_or_else(stopped)?
        })
    }

    /// A request that is already waiting, without waiting for one.
    fn receive_ready<T>(&mut self, source: &Receiver<T>) -> MidgeResult<Option<T>> {
        self.check()?;
        match source.try_recv() {
            Ok(value) => Ok(Some(value)),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => {
                Err(MidgeError::Fenced("cloud worker disconnected".into()))
            }
        }
    }

    // Apply the same heartbeat policy while idle and while a body is in flight.
    // Check before each dequeue so a permanently ready queue cannot starve it.
    /// Renew a lease with at most half its time left, and return how long it
    /// then needs no renewal.
    pub(super) fn renew_if_due(&mut self, timeout: Duration) -> MidgeResult<Duration> {
        let margin = Duration::from_millis(self.store.ttl) / 2;
        loop {
            self.check()?;
            let left = self.valid_until.saturating_duration_since(Instant::now());
            if left > margin {
                return Ok(left.saturating_sub(margin));
            }
            self.renew(&OperationDeadline::from_budget(timeout.min(left)))?;
        }
    }

    fn receive_until<T>(
        &mut self,
        source: &Receiver<T>,
        timeout: Duration,
        due: Option<Instant>,
    ) -> MidgeResult<Option<T>> {
        loop {
            let mut wait = self.renew_if_due(timeout)?;
            if let Some(due) = due {
                wait = wait.min(due.saturating_duration_since(Instant::now()));
                if wait.is_zero() {
                    return Ok(None);
                }
            }
            match source.recv_timeout(wait) {
                Ok(value) => return Ok(Some(value)),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(MidgeError::Fenced("cloud worker disconnected".into()));
                }
            }
        }
    }
}
