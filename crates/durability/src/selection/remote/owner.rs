//! The coordinator is the sole holder of the control writer. A seal returns
//! the new private position first. Only its second receipt proves cloud
//! durability. Upload work has no authority to select or renew a root.

use super::{
    BackupCapture, CacheBarrier, CacheUpload, CloudBackupCut, CloudInspection, CloudSelection,
    CloudStorage, Identity, MidgeError, MidgeResult, OperationDeadline, ResourceBudget, Root,
    StagedCacheWal, Writer,
};
use crate::selection::{cache_authority::CacheAuthority, local::CacheJournal};
use crate::wal::traits::SelectedWalPrefix;
use cntryl_midge_core::io::Fs;
use crossbeam::channel::{bounded, Receiver, RecvTimeoutError, Sender, TrySendError};
use std::sync::{Arc, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

mod checkpoint;
mod compaction;
mod family;
mod flush;
mod tables;
pub use checkpoint::CloudCheckpoint;
pub use compaction::{CloudCompaction, CloudCompactionHandle};
pub use family::{FamilyChange, FamilyEdit};
pub use flush::{CloudFlush, CloudFlushHandle};

/// The private position can be installed while the upload is still pending.
/// Never install the old position again when the cloud reply arrives.
pub struct PrivateSeal {
    pub next: SelectedWalPrefix,
    pub publication: Receiver<MidgeResult<CacheBarrier>>,
}

enum Command {
    Seal(Sender<MidgeResult<PrivateSeal>>),
    Inspect(
        Box<CloudCheckpoint>,
        ResourceBudget,
        Sender<MidgeResult<CloudInspection>>,
    ),
    Backup(Box<BackupCapture>, Sender<MidgeResult<CloudBackupCut>>),
    Family(FamilyEdit, Sender<MidgeResult<Arc<CloudSelection>>>),
    Flush(Box<flush::Staged>, Sender<MidgeResult<flush::Receipt>>),
    Compact(
        Box<compaction::Staged>,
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
    Release(Sender<MidgeResult<()>>),
}

/// One bounded mailbox per selected cloud writer. Shutdown must drain, close
/// the private WAL worker, then release or offer a directed handoff. Drop
/// alone never releases.
pub struct CacheOwner {
    mailbox: Option<Arc<Mailbox>>,
    threads: Vec<JoinHandle<()>>,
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
        owner.authority.upgrade().ok_or_else(stopped)?.check()
    }
}

struct Mailbox {
    authority: Weak<CacheAuthority>,
    epoch: u64,
    cloud: Weak<CloudStorage>,
    database: Identity,
    requests: Sender<Command>,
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

    /// # Errors
    /// Refuses a closed owner or a full control queue before admission.
    pub fn seal(&self) -> MidgeResult<Receiver<MidgeResult<PrivateSeal>>> {
        self.submit(Command::Seal)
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
    fn check(&self, fs: &Arc<dyn Fs>, epoch: u64) -> MidgeResult<()> {
        let cache = self
            .authority
            .upgrade()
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
                TrySendError::Disconnected(_) => stopped(),
            })?;
        Ok(receipt)
    }
}

impl Writer {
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
        let mailbox = Arc::new(Mailbox {
            authority,
            epoch,
            cloud: Arc::downgrade(&self.store.cloud),
            database: self.selected.database,
            requests,
        });
        let (uploads, work) = bounded::<Body>(1);
        let body = thread::Builder::new()
            .name("midge-cache-upload".into())
            .spawn(move || {
                for job in work {
                    let result = job.upload.stage(&memory, &job.deadline);
                    let _ = job.reply.send(result);
                }
            })?;
        let control = thread::Builder::new()
            .name("midge-cloud-control".into())
            .spawn(move || {
                Coordinator {
                    writer: self,
                    uploads,
                    timeout,
                }
                .run(&receiver);
            })?;
        Ok(CacheOwner {
            mailbox: Some(mailbox),
            threads: vec![control, body],
        })
    }
}

struct Body {
    upload: CacheUpload,
    deadline: OperationDeadline,
    reply: Sender<MidgeResult<StagedCacheWal>>,
}

struct Coordinator {
    writer: Writer,
    uploads: Sender<Body>,
    timeout: Duration,
}

impl Coordinator {
    fn run(mut self, requests: &Receiver<Command>) {
        while let Ok(request) = self.writer.receive(requests, self.timeout) {
            let deadline = OperationDeadline::from_budget(self.timeout);
            match request {
                Command::Seal(reply) => self.seal(&reply, &deadline),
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
                Command::Flush(staged, reply) => {
                    let result = self.writer.publish_flush(*staged, deadline);
                    let _ = reply.send(result);
                }
                Command::Compact(staged, reply) => {
                    let result = self.writer.publish_compaction(&staged, deadline);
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
                Command::Release(reply) => {
                    let _ = reply.send(self.writer.release(&deadline));
                    return;
                }
            }
        }
    }

    fn seal(&mut self, reply: &Sender<MidgeResult<PrivateSeal>>, deadline: &OperationDeadline) {
        let cut = match self.writer.seal_with_grant(deadline) {
            Ok(cut) => cut,
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        };
        let (completed, publication) = bounded(1);
        let _ = reply.send(Ok(PrivateSeal {
            next: cut.next(),
            publication,
        }));
        // Even a departed waiter cannot cancel the already admitted cut.
        let result = self
            .writer
            .drive_publication(&cut, deadline, |writer, upload| {
                let (reply, receipt) = bounded(1);
                self.uploads
                    .send(Body {
                        upload,
                        deadline: *deadline,
                        reply,
                    })
                    .map_err(|_| MidgeError::Fenced("cloud upload worker stopped".into()))?;
                // A late provider effect stays owned until its terminal result.
                // The original operation deadline still bounds the following CAS.
                writer.receive(&receipt, self.timeout)?
            });
        let _ = completed.send(result);
    }
}

impl Writer {
    // Only an actual rotation at the end of the grant needs another
    // reservation. An idle barrier must not allocate a segment.
    fn seal_with_grant(&mut self, deadline: &OperationDeadline) -> MidgeResult<super::CacheCut> {
        let limit = self.selected.segment_limit;
        if self.cache_worker(deadline)?.needs_segment_after(limit) {
            let next = limit.checked_add(1024).ok_or_else(|| {
                MidgeError::ResourceLimit("cloud WAL segment space exhausted".into())
            })?;
            self.reserve_cache(self.selected.sequence_limit, next, deadline)?;
        }
        self.seal_cache(deadline)
    }

    // Apply the same heartbeat policy while idle and while a body is in flight.
    // Check before each dequeue so a permanently ready queue cannot starve it.
    fn receive<T>(&mut self, source: &Receiver<T>, timeout: Duration) -> MidgeResult<T> {
        let margin = Duration::from_millis(self.store.ttl) / 2;
        loop {
            self.check()?;
            let left = self.valid_until.saturating_duration_since(Instant::now());
            if left <= margin {
                let renewal = OperationDeadline::from_budget(timeout.min(left));
                self.renew(&renewal)?;
                continue;
            }
            match source.recv_timeout(left.saturating_sub(margin)) {
                Ok(value) => return Ok(value),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(MidgeError::Fenced("cloud worker disconnected".into()));
                }
            }
        }
    }
}
