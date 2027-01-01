//! A cache worker can check cloud authority without waiting on remote I/O.
//! Both wall-clock expiry and monotonic validity bound the same lease.
use crate::lease::{LeaseGuard, LeaseValidity};
use crate::selection::{local::CacheHandle, wal::Link, Catalog, Fingerprint, Identity, Root};
use crate::wal::traits::SelectedWalPrefix;
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::common::{time::ObservedClock, MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_core::io::{Fs, FsError, FsLock, FsPath};
use parking_lot::{Mutex, MutexGuard};
use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, OnceLock, Weak,
};
use std::time::{Duration, Instant};

/// Process lifetime exclusion is independent of the shorter locks used to
/// serialize individual WAL effects and the cloud ownership transition.
pub const PRIVATE_CACHE_LOCK: &str = ".midge_private_cache.v1.lock";

pub(super) struct CacheLock(Arc<dyn FsLock>);

impl CacheLock {
    pub fn acquire(fs: &dyn Fs) -> MidgeResult<Self> {
        let lock = fs
            .try_lock_exclusive(&FsPath::new(PRIVATE_CACHE_LOCK))
            .map_err(|err| match err {
                FsError::AlreadyExists(_) => {
                    MidgeError::LeaseHeld("private cloud cache is still in use".into())
                }
                other => other.into_midge(),
            })?;
        Ok(Self(Arc::from(lock)))
    }

    pub fn check(&self) -> MidgeResult<()> {
        self.0
            .validate_held()
            .map_err(|err| MidgeError::Fenced(format!("lost private cloud cache lock: {err}")))
    }

    // Keep only the descriptor alive during deferred cleanup. A strong
    // authority reference here could admit new work after the owner stops.
    pub fn retain(&self) -> LeaseGuard {
        let lock = self.0.clone();
        LeaseGuard::new(move || drop(lock))
    }
}

pub(super) struct CacheAuthority {
    pub lock: CacheLock,
    clock: Arc<ObservedClock>,
    epoch: u64,
    expires: AtomicU64,
    validity: LeaseValidity,
    closed: Mutex<Option<ClosedCache>>,
    pub fs: Arc<dyn Fs>,
    pub worker: OnceLock<CacheHandle>,
    pub storage: OnceLock<cntryl_midge_storage::LocalStorageBudget>,
    progress: Arc<Mutex<Progress>>,
}

/// Immutable private selection from one ordered worker barrier. This receipt
/// permits local appends on the successor. Remote coverage is still pending.
#[derive(Clone)]
pub(super) struct CacheCut {
    pub(super) source: Weak<CacheAuthority>,
    pub(super) root: Root,
    pub(super) tip: Option<Link>,
    pub(super) next: SelectedWalPrefix,
}

impl CacheCut {
    /// The selected local position when the worker completed this barrier.
    #[must_use]
    pub fn next(&self) -> SelectedWalPrefix {
        self.next
    }

    /// The final sealed link to select remotely, if any.
    #[cfg(test)]
    #[must_use]
    pub fn tip(&self) -> Option<Link> {
        self.tip
    }
}

/// Sent only by the bound cloud writer after its conditional update succeeds.
pub(super) struct CacheGrant {
    pub database: Identity,
    pub owner: Identity,
    pub epoch: u64,
    pub ancestor: Fingerprint,
    pub tip: Option<Link>,
    pub sequence_limit: u64,
    pub segment_limit: u64,
}

/// Short enough for the control worker to renew its lease on time.
const LOCAL_WRITE_WAIT: Duration = Duration::from_secs(1);

#[derive(Default)]
pub(super) struct Progress {
    // Minimum transaction begin in the not-yet-selected suffix. Neither a
    // row sequence nor a commit can prove a cut lies before a whole group.
    pub buffered_from: Option<u64>,
    pub pending_families: Option<(Catalog, ResourceReservation)>,
    floors: BTreeMap<u32, u64>,
    preparing: Option<(u32, u64)>,
}

pub(super) struct FamilyPin {
    progress: Arc<Mutex<Progress>>,
    active: bool,
}

impl FamilyPin {
    pub fn commit(mut self) {
        let mut progress = self.progress.lock();
        if let Some((family, through)) = progress.preparing.take() {
            let limit = progress.floors.entry(family).or_default();
            *limit = (*limit).max(through);
        }
        self.active = false;
    }
}

impl Drop for FamilyPin {
    fn drop(&mut self) {
        if self.active {
            self.progress.lock().preparing = None;
        }
    }
}

struct ClosedCache {
    tip: Option<Link>,
}

impl CacheAuthority {
    pub fn new(
        fs: Arc<dyn Fs>,
        lock: CacheLock,
        clock: Arc<ObservedClock>,
        epoch: u64,
        expires: u64,
        until: Instant,
    ) -> MidgeResult<Self> {
        let validity = LeaseValidity::new();
        validity
            .activate(epoch, until)
            .map_err(|e| MidgeError::Fenced(e.to_string()))?;
        Ok(Self {
            fs,
            lock,
            clock,
            epoch,
            expires: AtomicU64::new(expires),
            validity,
            closed: Mutex::new(None),
            worker: OnceLock::new(),
            storage: OnceLock::new(),
            progress: Arc::default(),
        })
    }

    pub fn admit(
        &self,
        writes: impl Iterator<Item = (u32, u64)>,
    ) -> MidgeResult<MutexGuard<'_, Progress>> {
        let mut progress = self.progress.lock();
        self.check()?;
        let mut first = progress.buffered_from;
        for (family, begin) in writes {
            if progress
                .floors
                .get(&family)
                .is_some_and(|&cut| begin <= cut)
                || progress
                    .preparing
                    .is_some_and(|(id, cut)| id == family && begin <= cut)
            {
                return Err(MidgeError::Busy(
                    "transaction overlaps a cloud family change".into(),
                ));
            }
            first = Some(first.map_or(begin, |previous| previous.min(begin)));
        }
        progress.buffered_from = first;
        Ok(progress)
    }

    /// The next direct or queued write consumes the latest confirmed family
    /// catalog. Multiple edits between writes need only one pending copy.
    pub fn install_families(&self, families: (Catalog, ResourceReservation)) {
        self.progress.lock().pending_families = Some(families);
    }

    /// Exclude writes through a proposed flush cut, or all writes to a
    /// retiring family, without holding a lock across provider calls.
    /// An append holds the lock only for its own local write, so wait for it.
    pub fn pin_family(
        &self,
        family: u32,
        through: u64,
        deadline: &OperationDeadline,
    ) -> MidgeResult<FamilyPin> {
        self.check()?;
        let mut progress = self
            .progress
            .try_lock_for(deadline.remaining().min(LOCAL_WRITE_WAIT))
            .ok_or_else(|| MidgeError::Busy("private cache has a write in progress".into()))?;
        if progress.buffered_from.is_some_and(|begin| begin <= through)
            || progress.preparing.is_some()
        {
            return Err(MidgeError::Busy(
                "finish the private cache barrier before changing the family".into(),
            ));
        }
        progress.preparing = Some((family, through));
        Ok(FamilyPin {
            progress: self.progress.clone(),
            active: true,
        })
    }

    pub fn close(&self, tip: Option<Link>) {
        *self.closed.lock() = Some(ClosedCache { tip });
    }

    pub fn require_drained(&self, remote: Option<Link>) -> MidgeResult<()> {
        if self
            .closed
            .lock()
            .as_ref()
            .is_some_and(|closed| closed.tip == remote)
        {
            return Ok(());
        }
        Err(MidgeError::Busy(
            "private cache must close at the published WAL tip".into(),
        ))
    }

    pub fn fence(&self) {
        self.validity.fence(self.epoch);
    }

    pub fn check(&self) -> MidgeResult<()> {
        self.lock.check().inspect_err(|_| self.fence())?;
        if self.clock.now_millis() >= self.expires.load(Ordering::Acquire) {
            self.fence();
        }
        self.validity
            .remaining(self.epoch)
            .map(drop)
            .map_err(|e| MidgeError::Fenced(e.to_string()))
    }

    pub fn renew(&self, expires: u64, until: Instant) -> MidgeResult<()> {
        self.check()?;
        self.validity
            .advance(self.epoch, until)
            .map_err(|e| MidgeError::Fenced(e.to_string()))?;
        self.expires.store(expires, Ordering::Release);
        Ok(())
    }
}
