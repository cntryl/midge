//! Runtime and cloud durability policy configuration.

use cntryl_midge_durability::wal::policy::BatchConfig;
use cntryl_midge_durability::wal::DurabilityPolicy;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RecoveredCloudWalSegment {
    pub max_sequence: u64,
    pub writer_epoch: u64,
}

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
    pub cloud_wal: Duration,
    pub cloud_delete: Duration,
    pub manifest_reclamation: Duration,
}

impl RuntimeRetryPolicy {
    #[cfg(any(test, feature = "failpoints"))]
    pub(crate) fn fast_for_testing() -> Self {
        Self {
            cloud_seal: Duration::from_millis(10),
            cloud_wal: Duration::from_millis(10),
            cloud_delete: Duration::from_millis(10),
            manifest_reclamation: Duration::from_millis(10),
        }
    }
}

impl Default for RuntimeRetryPolicy {
    fn default() -> Self {
        Self {
            cloud_seal: Duration::from_secs(1),
            cloud_wal: Duration::from_secs(1),
            cloud_delete: Duration::from_secs(1),
            manifest_reclamation: Duration::from_secs(1),
        }
    }
}

/// Runtime configuration for wiring durability/storage behavior.
#[derive(Clone)]
pub struct RuntimeConfig {
    pub(crate) compaction_concurrency: usize,
    pub(crate) flush_concurrency: usize,
    pub(crate) memtable_apply_workers: usize,
    pub(crate) startup_sst_probes: usize,
    pub(crate) write_backpressure: crate::config::WriteBackpressureConfig,
    pub(crate) compaction_levels: crate::config::CompactionLevelConfig,
    /// Opt-in amortized WAL sync floor (#904); `None` records every strict
    /// sync's floor exactly.
    pub(crate) wal_sync_floor: Option<crate::config::AmortizedSyncFloor>,
    pub(crate) ttl_clock: Arc<cntryl_midge_core::common::time::ObservedClock>,
    pub wal_durability_policy: DurabilityPolicy,
    pub wal_batch_config: BatchConfig,
    pub storage_io_timeout: Duration,
    pub(crate) runtime_response_timeout: Duration,
    /// Maximum time shutdown waits for `CloudAsync` uploads to drain before it
    /// reports an incomplete durability outcome. Production callers keep the
    /// default; deterministic shutdown tests inject a shorter budget.
    pub(crate) shutdown_cloud_drain_timeout: Duration,
    pub cloud_runtime_policy: CloudRuntimePolicy,
    pub(crate) retry_policy: RuntimeRetryPolicy,
    pub hybrid_storage: Option<Arc<cntryl_midge_storage::HybridStorage>>,
    pub hybrid_storage_events:
        Option<crossbeam::channel::Receiver<cntryl_midge_storage::StorageEvent>>,
    pub cloud_metadata_storage: Option<Arc<cntryl_midge_storage::cloud::CloudStorage>>,
    /// Provider-backed cloud requires a lease-epoch-fenced V2 DDL registry.
    /// Simulated cloud fixtures may attach metadata storage for mirror tests
    /// without enabling the provider DDL protocol.
    pub(crate) provider_ddl_fencing: bool,
    /// Runtime-owned mutual exclusion for control-location metadata authority.
    /// It is deliberately independent of a cloud dispatcher so separately
    /// constructed dispatchers still serialize the same runtime's publication.
    pub(crate) metadata_publication_lock: crate::runtime::MetadataPublicationLock,
    /// Immutable SST reads, including compaction inputs, may be backed by
    /// version-pinned cloud range requests instead of resident local files.
    pub(crate) sst_read_fs: Option<Arc<dyn cntryl_midge_core::io::Fs>>,
    /// Remote WAL segments replayed during startup and still eligible for
    /// manifest-covered cleanup.
    pub(crate) recovered_cloud_wal_entries:
        BTreeMap<u64, cntryl_midge_durability::wal::cloud_catalog::CatalogEntry>,
    pub(crate) recovered_cloud_wal_anchor_sequence: u64,
    pub recovered_cloud_wal_segments: BTreeMap<u64, u64>,
    /// Writer epochs paired with `recovered_cloud_wal_segments` by segment id.
    /// Kept crate-private so the existing public runtime configuration remains
    /// source-compatible while engine startup retains recovery fencing proof.
    pub(crate) recovered_cloud_wal_segment_epochs: BTreeMap<u64, u64>,
    /// Locally recovered sealed WAL segments that were not present in remote
    /// storage and must resume upload before later segments advance the cloud
    /// durability frontier.
    pub(crate) recovered_local_wal_segments: BTreeMap<u64, u64>,
    /// Writer epochs paired with `recovered_local_wal_segments` by segment id.
    pub(crate) recovered_local_wal_segment_epochs: BTreeMap<u64, u64>,
    pub compression_policy: cntryl_midge_core::codec::CompressionPolicy,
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
            startup_sst_probes: 32,
            write_backpressure: crate::config::WriteBackpressureConfig::default(),
            compaction_levels: crate::config::CompactionLevelConfig::default(),
            wal_sync_floor: None,
            ttl_clock: Arc::new(cntryl_midge_core::common::time::ObservedClock::default()),
            wal_durability_policy: DurabilityPolicy::Batched,
            wal_batch_config: BatchConfig::default(),
            storage_io_timeout: cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
            runtime_response_timeout: crate::config::DEFAULT_RUNTIME_RESPONSE_TIMEOUT,
            shutdown_cloud_drain_timeout: crate::config::DEFAULT_CLOUD_SHUTDOWN_DRAIN_TIMEOUT,
            cloud_runtime_policy: CloudRuntimePolicy::default(),
            retry_policy: RuntimeRetryPolicy::default(),
            hybrid_storage: None,
            hybrid_storage_events: None,
            cloud_metadata_storage: None,
            provider_ddl_fencing: false,
            metadata_publication_lock: crate::runtime::MetadataPublicationLock::default(),
            sst_read_fs: None,
            recovered_cloud_wal_entries: BTreeMap::new(),
            recovered_cloud_wal_anchor_sequence: 0,
            recovered_cloud_wal_segments: BTreeMap::new(),
            recovered_cloud_wal_segment_epochs: BTreeMap::new(),
            recovered_local_wal_segments: BTreeMap::new(),
            recovered_local_wal_segment_epochs: BTreeMap::new(),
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
