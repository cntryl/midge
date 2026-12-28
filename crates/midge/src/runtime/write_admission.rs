//! Advisory caller slowdown. Runtime hard admission remains authoritative.

use crate::config::WriteBackpressureConfig;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

// A preflight reports every active cause. The hot-path hint may stop at the
// first one. Keep the bits with the admission policy, independent of telemetry.
pub(crate) const PRESSURE_RUNTIME: u8 = 1;
pub(crate) const PRESSURE_L0: u8 = 2;
pub(crate) const PRESSURE_MEMORY: u8 = 4;
pub(crate) const PRESSURE_CLOUD_PENDING: u8 = 8;
pub(crate) const PRESSURE_UPLOAD_STALLED: u8 = 16;
pub(crate) const PRESSURE_COMPACTION_DEBT: u8 = 32;
pub(crate) const PRESSURE_CLOUD_CAPACITY: u8 = 64;

#[derive(Default)]
pub(crate) struct WriteAdmission {
    config: OnceLock<WriteBackpressureConfig>,
    l0_slots: dashmap::DashMap<u32, usize>,
    hard_families: dashmap::DashMap<u32, ()>,
    draining: AtomicBool,
    memory_bytes: AtomicUsize,
    pending_bytes: AtomicU64,
    pub(crate) urgent: Arc<AtomicBool>,
    pub(crate) slowdown_ns: AtomicU64,
    pub(crate) slowdown_count: AtomicU64,
    pub(crate) limited_bytes: Arc<AtomicU64>,
    limiter: OnceLock<Arc<cntryl_midge_core::common::write_rate::BackgroundWriteLimiter>>,
    /// The engine's level targets, so the debt gauge can compute its value
    /// when the host collects.
    #[cfg(feature = "otel")]
    level_config: OnceLock<crate::compaction::LeveledCompactionConfig>,
}

impl WriteAdmission {
    pub(crate) fn configure(&self, config: &WriteBackpressureConfig) {
        if let Some(rate) = config.background_write_bytes_per_second {
            let _ = self.limiter.set(Arc::new(
                cntryl_midge_core::common::write_rate::BackgroundWriteLimiter::new(
                    rate,
                    self.urgent.clone(),
                    self.limited_bytes.clone(),
                ),
            ));
        }
        let _ = self.config.set(config.clone());
    }

    pub(crate) fn limiter(
        &self,
    ) -> Option<Arc<cntryl_midge_core::common::write_rate::BackgroundWriteLimiter>> {
        self.limiter.get().cloned()
    }

    pub(crate) fn enabled(&self) -> bool {
        self.config
            .get()
            .is_some_and(WriteBackpressureConfig::has_soft_limits)
    }

    pub(crate) fn tracks_pending_bytes(&self) -> bool {
        self.config.get().is_some_and(|config| {
            config.pending_compaction_soft_limit.is_some()
                || config.pending_compaction_hard_limit.is_some()
        })
    }

    pub(crate) fn tracks_background_io(&self) -> bool {
        self.config
            .get()
            .is_some_and(|config| config.background_write_bytes_per_second.is_some())
    }

    pub(crate) fn update_family(&self, cf: u32, l0_slots: usize, memory: usize) {
        if self.enabled() {
            self.l0_slots.insert(cf, l0_slots);
            self.memory_bytes.store(memory, Ordering::Release);
        }
    }

    #[cfg(feature = "otel")]
    pub(crate) fn set_level_config(&self, config: &crate::compaction::LeveledCompactionConfig) {
        let _ = self.level_config.set(config.clone());
    }

    /// Bytes that wait for a compaction in the published SST catalogs. Unlike
    /// [`Self::pending_bytes`] it does not depend on a configured limit, and
    /// it costs the write path nothing.
    #[cfg(feature = "otel")]
    pub(crate) fn published_pending_bytes(
        &self,
        published: &crate::runtime::snapshot_cache::SnapshotCache,
    ) -> Option<u64> {
        let views = published.sst_views();
        self.level_config.get().map(|config| {
            config.estimated_pending_bytes(views.iter().flat_map(|view| view.files()))
        })
    }

    pub(crate) fn update_manifest(&self, pending_bytes: u64) {
        self.pending_bytes.store(pending_bytes, Ordering::Release);
    }

    pub(crate) fn update_urgent(&self, cf: u32, hard: bool) {
        if !self.tracks_background_io() || self.draining.load(Ordering::Acquire) {
            return;
        }
        if hard {
            self.hard_families.insert(cf, ());
        } else {
            self.hard_families.remove(&cf);
        }
        self.urgent
            .store(!self.hard_families.is_empty(), Ordering::Release);
    }

    pub(crate) fn begin_drain(&self) {
        self.draining.store(true, Ordering::Release);
        self.urgent.store(true, Ordering::Release);
    }

    pub(crate) fn retain_families(&self, mut exists: impl FnMut(u32) -> bool) {
        self.l0_slots.retain(|cf, _| exists(*cf));
        self.hard_families.retain(|cf, ()| exists(*cf));
        if !self.draining.load(Ordering::Acquire) {
            self.urgent
                .store(!self.hard_families.is_empty(), Ordering::Release);
        }
    }

    pub(crate) fn pending_bytes(&self) -> u64 {
        self.pending_bytes.load(Ordering::Acquire)
    }

    pub(crate) fn hard_pending_limit(&self) -> bool {
        self.config.get().is_some_and(|config| {
            config
                .pending_compaction_hard_limit
                .is_some_and(|limit| self.pending_bytes() >= limit)
        })
    }

    pub(crate) fn delay(&self, cf: u32, queue_soft: bool) -> Duration {
        let Some(config) = self.config.get().filter(|_| self.enabled()) else {
            return Duration::ZERO;
        };
        let l0_soft = config
            .l0_soft_limit
            .is_some_and(|limit| self.l0_slots.get(&cf).is_some_and(|slots| *slots >= limit));
        let memory_soft = config
            .memory_soft_limit
            .is_some_and(|limit| self.memory_bytes.load(Ordering::Acquire) >= limit);
        let pending_soft = config
            .pending_compaction_soft_limit
            .is_some_and(|limit| self.pending_bytes() >= limit);
        if queue_soft || l0_soft || memory_soft || pending_soft {
            config.max_admission_delay
        } else {
            Duration::ZERO
        }
    }

    pub(crate) fn record_delay(&self, elapsed: Duration) {
        self.slowdown_count.fetch_add(1, Ordering::Relaxed);
        self.slowdown_ns.fetch_add(
            u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
}
