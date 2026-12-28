//! A cache worker can check cloud authority without waiting on remote I/O.
//! Both wall-clock expiry and monotonic validity bound the same lease.
use crate::lease::LeaseValidity;
use crate::selection::wal::Link;
use cntryl_midge_core::common::{time::ObservedClock, MidgeError, MidgeResult};
use parking_lot::Mutex;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::Instant;

pub(super) struct CacheAuthority {
    clock: Arc<ObservedClock>,
    epoch: u64,
    expires: AtomicU64,
    validity: LeaseValidity,
    closed: Mutex<Option<ClosedCache>>,
}

struct ClosedCache {
    tip: Option<Link>,
}

impl CacheAuthority {
    pub fn new(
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
            clock,
            epoch,
            expires: AtomicU64::new(expires),
            validity,
            closed: Mutex::new(None),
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
