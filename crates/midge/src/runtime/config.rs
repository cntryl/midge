//! Runtime and cloud durability policy configuration.

use cntryl_midge_durability::wal::policy::BatchConfig;
use cntryl_midge_durability::wal::DurabilityPolicy;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone)]
pub(crate) struct CloudWalSealPolicy {
    pub min_segment_bytes: usize,
    pub max_flush_delay: Duration,
    pub max_pending_writes: usize,
}

impl Default for CloudWalSealPolicy {
    fn default() -> Self {
        Self {
            min_segment_bytes: 16 * 1024 * 1024,
            max_flush_delay: Duration::from_millis(500),
            max_pending_writes: 10_000,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CloudRuntimePolicy {
    pub eventual_flush_segment_gap: u64,
    pub wal_seal: CloudWalSealPolicy,
}

impl Default for CloudRuntimePolicy {
    fn default() -> Self {
        Self {
            eventual_flush_segment_gap: 128,
            wal_seal: CloudWalSealPolicy::default(),
        }
    }
}

/// Delays for cloud retry schedules owned by the runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RuntimeRetryPolicy {
    pub cloud_seal: Duration,
}

impl RuntimeRetryPolicy {
    #[cfg(any(test, feature = "failpoints"))]
    pub(crate) fn fast_for_testing() -> Self {
        Self {
            cloud_seal: Duration::from_millis(10),
        }
    }
}

impl Default for RuntimeRetryPolicy {
    fn default() -> Self {
        Self {
            cloud_seal: Duration::from_secs(1),
        }
    }
}

/// Runtime configuration for wiring durability/storage behavior.
#[derive(Clone)]
pub struct RuntimeConfig {
    pub(crate) compaction_concurrency: usize,
    pub(crate) flush_concurrency: usize,
    pub(crate) memtable_apply_workers: usize,
    pub(crate) write_backpressure: crate::config::WriteBackpressureConfig,
    pub(crate) compaction_levels: crate::config::CompactionLevelConfig,
    pub(crate) ttl_clock: Arc<cntryl_midge_core::common::time::ObservedClock>,
    pub wal_durability_policy: DurabilityPolicy,
    pub wal_batch_config: BatchConfig,
    pub storage_io_timeout: Duration,
    /// Whether an unadmitted runtime released its cloud lease.
    pub(crate) aborted_release: Arc<std::sync::OnceLock<bool>>,
    pub(crate) runtime_response_timeout: Duration,
    /// Maximum time shutdown waits for `CloudAsync` uploads to drain before it
    /// reports an incomplete durability outcome. Production callers keep the
    /// default; deterministic shutdown tests inject a shorter budget.
    pub(crate) shutdown_cloud_drain_timeout: Duration,
    pub cloud_runtime_policy: CloudRuntimePolicy,
    pub(crate) retry_policy: RuntimeRetryPolicy,
    pub local_storage: Option<cntryl_midge_storage::LocalStorageBudget>,
    pub compression_policy: cntryl_midge_core::codec::CompressionPolicy,
    // Both cache settings are carried from `OpenOptions` but read by no
    // production path: table readers size themselves from the read pool and
    // always use LRU. The policy warning stays until the option is decided.
    #[allow(dead_code)]
    pub block_cache_size: usize,
    pub block_cache_policy: cntryl_midge_table::sst::cache::CachePolicyType,
    pub(crate) target_sst_size: usize,
    pub(crate) compaction_memory_limit: usize,
    pub(crate) flush_memory_limit: usize,
    pub l0_compaction_trigger: usize,
    pub background_compaction: bool,
    /// Fencing epoch from leader election.  Stamped on every WAL record.
    pub writer_epoch: u64,
    /// Shared lease-health flag.  Set to `false` by the heartbeat thread when
    /// renewal fails.  The event loop checks this before accepting writes.
    pub lease_healthy: Option<Arc<std::sync::atomic::AtomicBool>>,
    pub(crate) lease_validity: Option<Arc<cntryl_midge_durability::lease::LeaseValidity>>,
    /// Leader store for epoch validation at WAL sync boundaries.
    /// Injected into the WAL actor so it can verify the epoch is still
    /// valid before flushing to durable storage.
    pub leader_store: Option<Arc<dyn cntryl_midge_durability::lease::LeaderStore>>,
    /// This instance's own lease holder identity, paired with
    /// `leader_store` for fencing checks that must verify `holder_id` as
    /// well as epoch (lsm-spec format/lease.md §5.1, §6 item 1).
    pub leader_holder_id: Option<String>,
    /// Largest transaction WAL footprint recovery can replay. Cloud mode sets
    /// this from its streaming replay limits; commits above it are rejected
    /// so an acknowledged transaction can never block recovery.
    pub(crate) max_replayable_txn_bytes: Option<usize>,
    /// Explicit owner of startup transition observations for internal tests.
    pub(crate) startup_observer: Option<Arc<dyn super::StartupObserver>>,
    /// Mandatory runtime initialization shares the original open budget.
    pub(crate) startup_scope: Option<cntryl_midge_core::common::DeadlineScope>,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            compaction_concurrency: 1,
            flush_concurrency: 1,
            memtable_apply_workers: 2,
            write_backpressure: crate::config::WriteBackpressureConfig::default(),
            compaction_levels: crate::config::CompactionLevelConfig::default(),
            ttl_clock: Arc::new(cntryl_midge_core::common::time::ObservedClock::default()),
            wal_durability_policy: DurabilityPolicy::Batched,
            wal_batch_config: BatchConfig::default(),
            storage_io_timeout: cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
            aborted_release: Arc::default(),
            runtime_response_timeout: crate::config::DEFAULT_RUNTIME_RESPONSE_TIMEOUT,
            shutdown_cloud_drain_timeout: crate::config::DEFAULT_CLOUD_SHUTDOWN_DRAIN_TIMEOUT,
            cloud_runtime_policy: CloudRuntimePolicy::default(),
            retry_policy: RuntimeRetryPolicy::default(),
            local_storage: None,
            compression_policy: cntryl_midge_core::codec::CompressionPolicy::default(),
            block_cache_size: 128 * 1024 * 1024,
            block_cache_policy: cntryl_midge_table::sst::cache::CachePolicyType::Lru,
            target_sst_size: crate::compaction::DEFAULT_TARGET_SST_SIZE,
            compaction_memory_limit: crate::compaction::DEFAULT_COMPACTION_MEMORY_LIMIT,
            flush_memory_limit: 256 * 1024 * 1024,
            l0_compaction_trigger: 4,
            background_compaction: true,
            writer_epoch: 0,
            lease_healthy: None,
            lease_validity: None,
            leader_store: None,
            leader_holder_id: None,
            max_replayable_txn_bytes: None,
            startup_observer: None,
            startup_scope: None,
        }
    }
}
