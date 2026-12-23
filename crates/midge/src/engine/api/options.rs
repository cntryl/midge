//! Database Configuration Options
//!
//! Smart configuration system with **automatic parameter derivation**.
//!
//! # Design Philosophy
//!
//! Instead of exposing hundreds of low-level tuning knobs, Midge asks **two core questions**:
//!
//! 1. **What's the performance goal?** (`Goal::Latency` | `Goal::Throughput` | `Goal::Economy`)
//! 2. **How much memory?** (`MemoryBudget::Auto` | `MemoryBudget::Bytes(n)`)
//!
//! All other parameters (block sizes, buffer sizes, compaction triggers, cache allocation, etc.)
//! are **derived automatically** from these three inputs plus optional workload hints.
//! Advanced callers can also override runtime memtable sizing explicitly while
//! leaving `MemoryBudget` semantics unchanged.
//!
//! # Example
//!
//! ```rust,no_run
//! use cntryl_midge::{Engine, OpenOptions};
//!
//! // Open a database with default options
//! let opts = OpenOptions::local("./my_db").build()?;
//! let engine = Engine::open(opts)?;
//! # Ok::<(), cntryl_midge::MidgeError>(())
//! ```

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

pub use crate::config::Storage;
use cntryl_midge_core::codec::{CompressionAlgo, CompressionPolicy};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_durability::lease::{LeaseConfig, LeaseLossHook, LeaseStorageKind};
pub use cntryl_midge_durability::RecoveryPolicy;
pub use cntryl_midge_storage::cloud::CloudWritePolicy;
use cntryl_midge_storage::cloud::CloudWritePolicyConfig;
#[cfg(test)]
use cntryl_midge_storage::config::{
    AzureCredentialSource, CloudProviderConfig, GcsApiStyle, GcsCredentialSource,
    S3CredentialSource,
};
use cntryl_midge_table::memtable::{MemtableConfig, MemtableConfigInput};
pub use cntryl_midge_table::sst::cache::BlockCachePolicy;
use cntryl_midge_table::sst::cache::{CachePolicyConfig, CachePolicyType};

/// Performance optimization goal.
///
/// Determines the primary optimization target for derived parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Goal {
    /// Optimize for low latency (p99 < 10ms for point queries).
    ///
    /// - Smaller block sizes (16 KiB)
    /// - More aggressive bloom filters
    /// - Lower compaction trigger thresholds
    /// - Higher cache allocation
    #[default]
    Latency,

    /// Optimize for high throughput (MB/s for bulk operations).
    ///
    /// - Larger block sizes (64 KiB)
    /// - Larger memtables (256 MB)
    /// - Higher compaction concurrency
    /// - Larger SST files
    Throughput,

    /// Optimize for cost (minimize memory/CPU usage).
    ///
    /// - Minimal cache allocation
    /// - Lower compaction concurrency
    /// - Smaller bloom filters
    /// - Higher compression
    Economy,
}

/// Memory budget specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MemoryBudget {
    /// Automatically determine memory budget from available system memory.
    ///
    /// Uses ~50% of the effective memory limit (cgroup-aware when possible).
    #[default]
    Auto,

    /// Explicit memory budget in bytes.
    ///
    /// All allocations (cache + memtables + overhead) must fit within this budget.
    Bytes(usize),
}

/// An application-owned ceiling shared by the engines that opt into it.
#[derive(Debug, Clone)]
pub struct SharedMemoryBudget {
    pub(crate) pool: cntryl_midge_core::common::resource_budget::ResourceBudget,
}

impl SharedMemoryBudget {
    /// Create a shared ceiling in bytes.
    #[must_use]
    pub fn new(bytes: usize) -> Self {
        Self {
            pool: cntryl_midge_core::common::resource_budget::ResourceBudget::new(bytes),
        }
    }

    /// The application's configured ceiling in bytes.
    #[must_use]
    pub fn limit_bytes(&self) -> usize {
        self.pool.limit()
    }

    /// The bytes currently charged by attached engines.
    #[must_use]
    pub fn used_bytes(&self) -> usize {
        self.pool.used()
    }

    /// The high-water mark of admitted reservations since this handle was created.
    #[must_use]
    pub fn peak_bytes(&self) -> usize {
        self.pool.peak()
    }
}

/// Workload profile for optimizing derived parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WorkloadProfile {
    /// Balanced read/write workload (default).
    #[default]
    Mixed,

    /// Write-heavy workload (>70% writes).
    ///
    /// - Larger memtables
    /// - More aggressive compaction
    /// - Lower bloom filter priority
    WriteHeavy,

    /// Read-mostly workload (>70% reads).
    ///
    /// - More aggressive bloom filters
    /// - Higher cache allocation
    /// - Lower compaction priority
    ReadMostly,

    /// Range scan workload.
    ///
    /// - Larger block sizes
    /// - Sequential access optimization
    /// - Lower bloom filter priority (not useful for ranges)
    RangeScan,

    /// TTL-heavy workload with frequent expirations.
    ///
    /// - More aggressive compaction
    /// - Higher tombstone cleanup priority
    TtlHeavy,
}

#[derive(Debug, Clone)]
struct IoTimeouts<T> {
    storage: Duration,
    runtime_response: T,
}

/// A test-supplied database root. `OpenOptions` stays `Debug` without
/// requiring every filesystem adapter to be.
#[cfg(feature = "internal-testing")]
#[derive(Clone)]
struct InjectedFilesystem(Arc<dyn cntryl_midge_core::io::Fs>);

#[cfg(feature = "internal-testing")]
impl std::fmt::Debug for InjectedFilesystem {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("InjectedFilesystem")
    }
}

/// A test-supplied object store standing in for every cloud object store.
#[cfg(feature = "internal-testing")]
#[derive(Clone)]
struct InjectedObjectStore(Arc<dyn cntryl_midge_storage::cloud::CloudBackend>);

#[cfg(feature = "internal-testing")]
impl std::fmt::Debug for InjectedObjectStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("InjectedObjectStore")
    }
}

/// Immutable, validated database open options.
///
/// Values of this type can only be produced by [`OpenOptionsBuilder::build`].
/// All fields are private so derived values cannot become stale after
/// finalization.
///
/// ```compile_fail
/// use cntryl_midge::{Goal, OpenOptions};
/// let mut options = OpenOptions::in_memory().build().unwrap();
/// options.goal = Goal::Economy;
/// ```
#[derive(Debug, Clone)]
pub struct OpenOptions {
    pub(crate) handoff: Option<crate::WriterHandoffConfig>,
    pub(crate) handoff_cache: Option<crate::engine::handoff::PrivateCache>,
    pub(in crate::engine) handoff_cloud: Option<Arc<crate::engine::handoff::recovery::CloudStores>>,
    pub(crate) prepared: Option<Arc<crate::runtime::prepared_recovery::PreparedRecovery>>,
    pub(in crate::engine) handoff_point: Option<crate::engine::handoff::recovery::RecoveryPoint>,
    pub(crate) assigned_writer: Option<(String, u64)>,
    cpu_budget: cpu::CpuBudget,
    compaction_concurrency: usize,
    flush_concurrency: usize,
    write_backpressure: crate::config::WriteBackpressureConfig,
    compaction_levels: crate::config::CompactionLevelConfig,
    amortized_sync_floor: Option<crate::config::AmortizedSyncFloor>,
    drop_transaction_wait_timeout: Duration,
    storage: Storage,
    goal: Goal,
    memory_budget: MemoryBudget,
    cloud_wal_recovery_memory_budget: Option<usize>,
    shared_memory_budget: Option<SharedMemoryBudget>,
    workload: WorkloadProfile,
    recovery_policy: RecoveryPolicy,
    derived_memory_budget: usize,
    memtable: MemtableConfig,
    cache: CachePolicyConfig,
    compaction: crate::compaction::OpenCompactionConfig,
    cloud: CloudWritePolicyConfig,
    retry_policy: crate::runtime::RuntimeRetryPolicy,
    io_timeouts: IoTimeouts<Duration>,
    open_timeout: Option<Duration>,
    startup_observer: Option<Arc<dyn crate::runtime::StartupObserver>>,
    #[cfg(feature = "otel")]
    otel_meter: Option<opentelemetry::metrics::Meter>,
    #[cfg(feature = "internal-testing")]
    filesystem: Option<InjectedFilesystem>,
    #[cfg(feature = "internal-testing")]
    object_store: Option<InjectedObjectStore>,
    wal: cntryl_midge_durability::wal::WalBatchingConfig,
    lease: LeaseConfig,
    ttl_clock: cntryl_midge_core::common::time::ClockHandle,
}

/// Mutable input state for constructing [`OpenOptions`].
///
/// Setters only record caller intent. Memory derivation and validation happen
/// once, in [`Self::build`], so setter order cannot stale a derived value.
#[derive(Debug, Clone)]
pub struct OpenOptionsBuilder {
    handoff: Option<crate::WriterHandoffConfig>,
    cpu_budget_millicores: Option<u32>,
    compaction_concurrency: Option<usize>,
    flush_concurrency: Option<usize>,
    write_backpressure: crate::config::WriteBackpressureConfig,
    compaction_levels: crate::config::CompactionLevelConfig,
    amortized_sync_floor: Option<crate::config::AmortizedSyncFloor>,
    drop_transaction_wait_timeout: Duration,
    storage: Storage,
    goal: Goal,
    memory_budget: MemoryBudget,
    cloud_wal_recovery_memory_budget: Option<usize>,
    shared_memory_budget: Option<SharedMemoryBudget>,
    workload: WorkloadProfile,
    recovery_policy: RecoveryPolicy,
    memtable: MemtableConfigInput,
    cache: CachePolicyConfig,
    compaction: crate::compaction::OpenCompactionConfig,
    cloud: CloudWritePolicyConfig,
    retry_policy: crate::runtime::RuntimeRetryPolicy,
    io_timeouts: IoTimeouts<Option<Duration>>,
    open_timeout: Option<Duration>,
    startup_observer: Option<Arc<dyn crate::runtime::StartupObserver>>,
    #[cfg(feature = "otel")]
    otel_meter: Option<opentelemetry::metrics::Meter>,
    #[cfg(feature = "internal-testing")]
    filesystem: Option<InjectedFilesystem>,
    #[cfg(feature = "internal-testing")]
    object_store: Option<InjectedObjectStore>,
    wal: cntryl_midge_durability::wal::WalBatchingConfig,
    lease: LeaseConfig,
    ttl_clock: cntryl_midge_core::common::time::ClockHandle,
}

struct DerivedMemoryPools {
    memtable_size_limit: usize,
    memtable_flush_threshold: usize,
    block_cache_size: usize,
    transaction_memory_pool_size: usize,
    compaction_memory_pool_size: usize,
}

impl OpenOptions {
    pub(crate) fn for_assigned_writer(
        mut self,
        holder: String,
        epoch: u64,
        timeout: Duration,
    ) -> Self {
        self.assigned_writer = Some((holder, epoch));
        self.recovery_policy = RecoveryPolicy::Strict;
        self.open_timeout = Some(timeout);
        self
    }
    /// Maximum independent compaction owners; memory and range admission may
    /// reduce the number which can run together. Defaults to one.
    #[must_use]
    pub fn compaction_concurrency(&self) -> usize {
        self.compaction_concurrency
    }

    /// Maximum flush pipelines, with at most one active pipeline per family.
    #[must_use]
    pub fn flush_concurrency(&self) -> usize {
        self.flush_concurrency
    }
    /// Optional caller admission and background output limits.
    #[must_use]
    pub fn write_backpressure(&self) -> &crate::config::WriteBackpressureConfig {
        &self.write_backpressure
    }
    /// Leveled-compaction level sizing.
    #[must_use]
    pub fn compaction_levels(&self) -> &crate::config::CompactionLevelConfig {
        &self.compaction_levels
    }
    /// Opt-in amortized WAL sync floor; `None` (the default) records the
    /// exact floor after every strict sync.
    #[must_use]
    pub fn amortized_sync_floor(&self) -> Option<crate::config::AmortizedSyncFloor> {
        self.amortized_sync_floor
    }
    /// Maximum Drop-reaper wait for client-owned transactions (default 30s).
    #[must_use]
    pub fn drop_transaction_wait_timeout(&self) -> Duration {
        self.drop_transaction_wait_timeout
    }
    /// Create an in-memory database builder.
    #[must_use]
    pub fn in_memory() -> OpenOptionsBuilder {
        OpenOptionsBuilder::new(Storage::InMemory)
    }

    /// Create a local filesystem database builder.
    #[must_use]
    pub fn local<P: Into<PathBuf>>(path: P) -> OpenOptionsBuilder {
        OpenOptionsBuilder::new(Storage::Local { path: path.into() })
    }

    /// Create a real cloud-backed database using one shared location.
    #[must_use]
    pub fn cloud<P: Into<PathBuf>>(
        local_cache_path: P,
        location: cntryl_midge_storage::config::CloudStorageLocation,
    ) -> OpenOptionsBuilder {
        Self::cloud_multi(
            local_cache_path,
            cntryl_midge_storage::config::CloudStorageTopology::new(location),
        )
    }

    /// Create a real cloud-backed database with per-class location overrides.
    #[must_use]
    pub fn cloud_multi<P: Into<PathBuf>>(
        local_cache_path: P,
        topology: cntryl_midge_storage::config::CloudStorageTopology,
    ) -> OpenOptionsBuilder {
        OpenOptionsBuilder::new(Storage::Cloud {
            local_cache_path: local_cache_path.into(),
            topology: Box::new(topology),
        })
    }

    /// Create a filesystem-backed cloud simulation builder.
    #[must_use]
    pub fn cloud_simulated<P: Into<PathBuf>, S: Into<String>>(
        local_cache_path: P,
        bucket: S,
        prefix: S,
    ) -> OpenOptionsBuilder {
        OpenOptionsBuilder::new(Storage::CloudSimulated {
            local_cache_path: local_cache_path.into(),
            bucket: bucket.into(),
            prefix: prefix.into(),
        })
    }

    /// Return the configured storage backend.
    #[must_use]
    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    /// Return the configured WAL, SST, and control stores for cloud mode.
    #[must_use]
    pub fn cloud_storage_topology(
        &self,
    ) -> Option<&cntryl_midge_storage::config::CloudStorageTopology> {
        match &self.storage {
            Storage::Cloud { topology, .. } => Some(topology),
            _ => None,
        }
    }

    /// Return the configured optimization goal.
    #[must_use]
    pub fn goal(&self) -> Goal {
        self.goal
    }

    /// Return the caller-facing memory-budget selection.
    #[must_use]
    pub fn memory_budget(&self) -> MemoryBudget {
        self.memory_budget
    }

    /// Return the resolved total memory budget in bytes.
    #[must_use]
    pub fn memory_budget_bytes(&self) -> usize {
        self.derived_memory_budget
    }

    /// Return the resolved startup WAL allowance for cloud-backed storage.
    /// The default derives the allowance from the runtime memory budget.
    #[must_use]
    pub fn cloud_wal_recovery_memory_budget_bytes(&self) -> Option<usize> {
        match self.storage {
            Storage::Cloud { .. } | Storage::CloudSimulated { .. } => Some(
                self.cloud_wal_recovery_memory_budget
                    .unwrap_or(self.derived_memory_budget),
            ),
            Storage::Local { .. } | Storage::InMemory => None,
        }
    }

    pub(crate) fn has_explicit_cloud_wal_recovery_memory(&self) -> bool {
        self.cloud_wal_recovery_memory_budget.is_some()
    }

    pub(crate) fn memory_budget_bytes_for_wal_recovery(&self) -> usize {
        self.cloud_wal_recovery_memory_budget
            .unwrap_or(self.derived_memory_budget)
    }

    /// Return the resolved CPU allocation, where 1,000 millicores means one CPU.
    #[must_use]
    pub fn cpu_budget_millicores(&self) -> u32 {
        self.cpu_budget.millicores()
    }

    pub(crate) fn memtable_apply_workers(&self) -> usize {
        self.cpu_budget.apply_workers()
    }

    pub(crate) fn provider_workers(&self) -> usize {
        self.cpu_budget.provider_workers()
    }

    pub(crate) fn startup_sst_probes(&self) -> usize {
        self.cpu_budget.startup_probes()
    }

    pub(crate) fn engine_memory_pool(
        &self,
    ) -> cntryl_midge_core::common::resource_budget::ResourceBudget {
        self.phase_memory_pool(self.derived_memory_budget)
    }

    pub(crate) fn phase_memory_pool(
        &self,
        limit: usize,
    ) -> cntryl_midge_core::common::resource_budget::ResourceBudget {
        use cntryl_midge_core::common::resource_budget::ResourceBudget;
        self.shared_memory_budget.as_ref().map_or_else(
            || ResourceBudget::new(limit),
            |shared| shared.pool.child(limit),
        )
    }

    // A flush target is not an atomic transaction limit. Match the existing
    // replay memory ceiling as well, so a legal standalone replay generation
    // can still be constructed when the configured flush target is small.
    pub(crate) fn flush_memory_limit(&self) -> usize {
        self.memtable
            .size_limit
            .max(self.derived_memory_budget / 8)
            .saturating_mul(4)
            .saturating_add(1024 * 1024)
    }

    /// Return the configured workload profile.
    #[must_use]
    pub fn workload(&self) -> WorkloadProfile {
        self.workload
    }

    /// Return the configured recovery policy.
    #[must_use]
    pub fn recovery_policy(&self) -> RecoveryPolicy {
        self.recovery_policy
    }

    /// Return the derived block size.
    #[must_use]
    pub fn block_size(&self) -> usize {
        self.cache.block_size
    }

    /// Return the derived memtable size limit.
    #[must_use]
    pub fn memtable_size_limit(&self) -> usize {
        self.memtable.size_limit
    }

    /// Return the memtable flush threshold.
    #[must_use]
    pub fn memtable_flush_threshold(&self) -> usize {
        self.memtable.flush_threshold
    }

    /// Return the target SST size.
    #[must_use]
    pub fn target_sst_size(&self) -> usize {
        self.compaction.target_sst_size
    }

    pub(crate) fn compaction_memory_pool_size(&self) -> usize {
        self.compaction.memory_pool_size
    }

    #[cfg(test)]
    pub(crate) fn set_compaction_target_sst_size_for_test(&mut self, bytes: usize) {
        self.compaction.target_sst_size = bytes.max(1);
    }

    /// Return the block-cache allocation.
    #[must_use]
    pub fn block_cache_size(&self) -> usize {
        self.cache.capacity_bytes
    }

    /// Return the shared transaction-memory-pool allocation.
    #[must_use]
    pub fn transaction_memory_pool_size(&self) -> usize {
        self.memtable.transaction_pool_size
    }

    /// Return the configured block-cache eviction policy.
    #[must_use]
    pub fn block_cache_policy_value(&self) -> BlockCachePolicy {
        self.cache.policy
    }

    /// Return the configured cloud write policy.
    #[must_use]
    pub fn cloud_write_policy_value(&self) -> &CloudWritePolicy {
        &self.cloud.policy
    }

    /// Return the maximum wait for a storage I/O acknowledgement.
    #[must_use]
    pub fn storage_io_timeout(&self) -> Duration {
        self.io_timeouts.storage
    }

    /// Return the maximum wait for an enclosing runtime response.
    #[must_use]
    pub fn runtime_response_timeout(&self) -> Duration {
        self.io_timeouts.runtime_response
    }

    /// The optional aggregate budget for opening and recovering the engine.
    #[must_use]
    pub fn open_timeout(&self) -> Option<Duration> {
        self.open_timeout
    }

    /// The meter the engine records OpenTelemetry metrics into, when the host
    /// supplied one. Without it the engine uses the host's global meter.
    #[cfg(feature = "otel")]
    #[must_use]
    pub fn otel_meter(&self) -> Option<&opentelemetry::metrics::Meter> {
        self.otel_meter.as_ref()
    }

    pub(crate) fn startup_observer(&self) -> Option<Arc<dyn crate::runtime::StartupObserver>> {
        self.startup_observer.clone()
    }

    /// Return the derived WAL buffer size.
    #[must_use]
    pub fn wal_buffer_size(&self) -> usize {
        self.wal.buffer_size
    }

    /// Return the derived L0 compaction trigger.
    #[must_use]
    pub fn l0_compaction_trigger(&self) -> usize {
        self.compaction.l0_trigger
    }

    /// Return the derived compression policy.
    #[must_use]
    pub(crate) fn compression_policy(&self) -> &CompressionPolicy {
        &self.compaction.compression
    }

    pub(crate) fn runtime_memtable_size_limit(&self) -> usize {
        self.memtable.size_limit
    }

    pub(crate) fn runtime_memtable_flush_threshold(&self) -> usize {
        self.memtable.flush_threshold
    }

    pub(crate) fn block_cache_policy_type(&self) -> CachePolicyType {
        self.cache.policy.into()
    }

    pub(crate) fn cloud_runtime_policy(&self) -> crate::runtime::CloudRuntimePolicy {
        crate::runtime::CloudRuntimePolicy {
            eventual_flush_segment_gap: self.cloud.policy.eventual_flush_segment_gap,
            wal_seal: crate::runtime::CloudWalSealPolicy {
                min_segment_bytes: self.cloud.policy.wal_seal_min_segment_bytes,
                max_flush_delay: self.cloud.policy.wal_seal_max_flush_delay,
                max_pending_writes: self.cloud.policy.wal_seal_max_pending_writes,
            },
        }
    }

    pub(crate) fn retry_policy(&self) -> crate::runtime::RuntimeRetryPolicy {
        self.retry_policy
    }

    pub(crate) fn background_compaction_enabled(&self) -> bool {
        self.compaction.background_enabled
    }

    pub(crate) fn shutdown_cloud_drain_timeout(&self) -> Duration {
        self.cloud.shutdown_drain_timeout
    }

    pub(crate) fn wal_batch_config(
        &self,
    ) -> Option<cntryl_midge_durability::wal::policy::BatchConfig> {
        self.wal.batch
    }

    pub(crate) fn simulated_cloud_local_storage_budget_bytes(&self) -> Option<u64> {
        self.cloud.local_storage_budget_bytes
    }

    /// Maximum local working storage for cloud persistence or local transaction spill, in bytes.
    #[must_use]
    pub fn local_storage_budget_bytes(&self) -> u64 {
        self.cloud.local_storage_budget_bytes.unwrap_or_else(|| {
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default().max_local_bytes
        })
    }

    pub(in crate::engine) fn set_lease_loss_hook(&mut self, hook: Arc<dyn Fn() + Send + Sync>) {
        self.lease.loss_hook = Some(LeaseLossHook(hook));
    }

    pub(crate) fn lease_loss_hook(&self) -> Option<std::sync::Arc<dyn Fn() + Send + Sync>> {
        self.lease
            .loss_hook
            .as_ref()
            .map(|hook| std::sync::Arc::clone(&hook.0))
    }

    pub(crate) fn lease_clock_skew_tolerance(&self) -> Duration {
        self.lease.resolved_clock_skew_tolerance()
    }

    pub(crate) fn lease_ttl(&self) -> Duration {
        self.lease.ttl
    }

    pub(crate) fn lease_clock(&self) -> cntryl_midge_durability::lease::LeaseClock {
        self.lease.clock.clone()
    }

    /// The filesystem a test injected in place of the host root, if any.
    pub(crate) fn injected_filesystem(&self) -> Option<Arc<dyn cntryl_midge_core::io::Fs>> {
        #[cfg(feature = "internal-testing")]
        {
            self.filesystem
                .as_ref()
                .map(|injected| Arc::clone(&injected.0))
        }
        #[cfg(not(feature = "internal-testing"))]
        {
            None
        }
    }

    /// The object store a test injected in place of every cloud object store,
    /// if any.
    pub(crate) fn injected_object_store(
        &self,
    ) -> Option<Arc<dyn cntryl_midge_storage::cloud::CloudBackend>> {
        #[cfg(feature = "internal-testing")]
        {
            self.object_store
                .as_ref()
                .map(|injected| Arc::clone(&injected.0))
        }
        #[cfg(not(feature = "internal-testing"))]
        {
            None
        }
    }

    pub(crate) fn ttl_clock(&self) -> Arc<cntryl_midge_core::common::time::ObservedClock> {
        Arc::clone(&self.ttl_clock.0)
    }
}

impl OpenOptionsBuilder {
    /// Allocate a share of the available CPU to this engine. The resolved share
    /// is bounded by process affinity and visible Linux CPU quotas.
    /// Omitting the override uses the available CPU allocation.
    #[must_use]
    pub fn cpu_budget_millicores(mut self, millicores: u32) -> Self {
        self.cpu_budget_millicores = Some(millicores);
        self
    }

    /// Enable generation-ordered replacement of a live primary writer.
    #[must_use]
    pub fn writer_handoff(mut self, config: crate::WriterHandoffConfig) -> Self {
        self.handoff = Some(config);
        self
    }

    /// Bound concurrent compaction owners and reusable compute workers.
    #[must_use]
    pub fn compaction_concurrency(mut self, workers: usize) -> Self {
        self.compaction_concurrency = Some(workers);
        self
    }

    /// Bound concurrent flush pipelines across distinct column families.
    #[must_use]
    pub fn flush_concurrency(mut self, workers: usize) -> Self {
        self.flush_concurrency = Some(workers);
        self
    }
    /// Configure caller-side slowdown and shared background output throttling.
    #[must_use]
    pub fn write_backpressure(mut self, config: crate::config::WriteBackpressureConfig) -> Self {
        self.write_backpressure = config;
        self
    }
    /// Configure leveled-compaction level sizing. A store already holding SSTs at
    /// level `max_levels` or deeper refuses to open.
    #[must_use]
    pub fn compaction_levels(mut self, config: crate::config::CompactionLevelConfig) -> Self {
        self.compaction_levels = config;
        self
    }
    /// Opt in to an amortized WAL sync floor for local storage. The default,
    /// `None`, records an exact floor after every strict sync. With a floor
    /// configured, a strict commit skips that ledger edit while both bounds
    /// hold: an intact tail past the recorded floor is still replayed, but
    /// damage or loss inside the window is truncated as a torn tail instead
    /// of failing a strict open. See [`crate::AmortizedSyncFloor`]. Cloud and
    /// simulated-cloud storage reject the option at [`Self::build`]; in-memory
    /// storage accepts it and ignores it.
    #[must_use]
    pub fn amortized_sync_floor(mut self, config: crate::config::AmortizedSyncFloor) -> Self {
        self.amortized_sync_floor = Some(config);
        self
    }
    /// Bound how long dropping an Engine retains client-owned transactions.
    /// After this window they return Fenced. Admitted workers still drain
    /// before lease release, which can take longer for blocked storage I/O.
    #[must_use]
    pub fn drop_transaction_wait_timeout(mut self, timeout: Duration) -> Self {
        self.drop_transaction_wait_timeout = timeout;
        self
    }

    fn new(storage: Storage) -> Self {
        Self {
            cpu_budget_millicores: None,
            compaction_concurrency: None,
            flush_concurrency: None,
            write_backpressure: crate::config::WriteBackpressureConfig::default(),
            compaction_levels: crate::config::CompactionLevelConfig::default(),
            amortized_sync_floor: None,
            drop_transaction_wait_timeout: Duration::from_secs(30),
            storage,
            goal: Goal::default(),
            memory_budget: MemoryBudget::default(),
            cloud_wal_recovery_memory_budget: None,
            shared_memory_budget: None,
            workload: WorkloadProfile::default(),
            recovery_policy: RecoveryPolicy::default(),
            memtable: MemtableConfigInput::default(),
            cache: CachePolicyConfig::new(0, 0, BlockCachePolicy::default()),
            compaction: crate::compaction::OpenCompactionConfig::new(
                0,
                0,
                0,
                true,
                Self::derive_compression_policy(Goal::default()),
            ),
            cloud: CloudWritePolicyConfig::default(),
            retry_policy: crate::runtime::RuntimeRetryPolicy::default(),
            io_timeouts: IoTimeouts {
                storage: cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
                runtime_response: None,
            },
            handoff: None,
            open_timeout: None,
            startup_observer: None,
            #[cfg(feature = "otel")]
            otel_meter: None,
            #[cfg(feature = "internal-testing")]
            filesystem: None,
            #[cfg(feature = "internal-testing")]
            object_store: None,
            wal: cntryl_midge_durability::wal::WalBatchingConfig::new(0, None),
            lease: LeaseConfig::new(Duration::from_secs(30), None, None),
            ttl_clock: cntryl_midge_core::common::time::ClockHandle(Arc::new(
                cntryl_midge_core::common::time::ObservedClock::default(),
            )),
        }
    }

    /// Set the performance goal.
    #[must_use]
    pub fn goal(mut self, goal: Goal) -> Self {
        self.goal = goal;
        self
    }

    /// Set the total memory budget.
    #[must_use]
    pub fn memory_budget(mut self, budget: MemoryBudget) -> Self {
        self.memory_budget = budget;
        self
    }

    /// Set the startup WAL recovery memory allowance for a cloud-backed engine.
    ///
    /// A successful open with this allowance checkpoints the replayed tail
    /// before admitting runtime work. The runtime budget still sets the write
    /// and read pools. Both phases charge a configured shared host ceiling.
    #[must_use]
    pub fn cloud_wal_recovery_memory_budget(mut self, bytes: usize) -> Self {
        self.cloud_wal_recovery_memory_budget = Some(bytes);
        self
    }

    /// Opt into an application-wide ceiling while keeping this engine's own cap.
    #[must_use]
    pub fn shared_memory_budget(mut self, budget: SharedMemoryBudget) -> Self {
        self.shared_memory_budget = Some(budget);
        self
    }

    /// Override the derived memtable size limit in bytes.
    #[must_use]
    pub fn with_memtable_size_limit(mut self, bytes: usize) -> Self {
        self.memtable.size_limit = Some(bytes);
        self
    }

    /// Override the runtime memtable flush threshold in bytes.
    #[must_use]
    pub fn with_memtable_flush_threshold(mut self, bytes: usize) -> Self {
        self.memtable.flush_threshold = Some(bytes);
        self
    }

    /// Override the shared transaction-memory-pool allocation.
    #[must_use]
    pub fn transaction_memory_pool_size(mut self, bytes: usize) -> Self {
        self.memtable.transaction_pool_size = Some(bytes);
        self
    }

    /// Set the workload profile hint.
    #[must_use]
    pub fn workload(mut self, profile: WorkloadProfile) -> Self {
        self.workload = profile;
        self
    }

    /// Set the block-cache eviction policy.
    #[must_use]
    pub fn block_cache_policy(mut self, policy: BlockCachePolicy) -> Self {
        self.cache.policy = policy;
        self
    }

    /// Set the cloud write policy.
    #[must_use]
    pub fn cloud_write_policy(mut self, policy: CloudWritePolicy) -> Self {
        self.cloud.set_policy(policy);
        self
    }

    /// Enable or disable automatic background compaction scheduling.
    /// Critical L0 pressure still triggers compaction to restore write admission,
    /// including while the engine is running. Ingest mode retains its explicit
    /// prohibition on concurrent compaction.
    #[must_use]
    pub fn background_compaction(mut self, enabled: bool) -> Self {
        self.compaction.set_background_enabled(enabled);
        self
    }

    /// Override the internal compaction output target for deterministic fault tests.
    ///
    /// This is intentionally available only with the non-production `failpoints`
    /// feature and is not a supported tuning surface.
    #[cfg(feature = "failpoints")]
    #[doc(hidden)]
    #[must_use]
    pub fn target_sst_size_for_testing(mut self, bytes: usize) -> Self {
        self.compaction.target_sst_size = bytes.max(1);
        self
    }

    /// Shorten cloud retry delays for deterministic campaign and integration tests.
    #[cfg(feature = "failpoints")]
    #[doc(hidden)]
    #[must_use]
    pub fn fast_cloud_retries_for_testing(mut self) -> Self {
        self.retry_policy = crate::runtime::RuntimeRetryPolicy::fast_for_testing();
        self
    }

    /// Set the recovery policy.
    #[must_use]
    pub fn recovery_policy(mut self, policy: RecoveryPolicy) -> Self {
        self.recovery_policy = policy;
        self
    }

    /// Set the maximum wait for append, flush, and sync acknowledgements.
    ///
    /// Allowed are 1 millisecond to `u64::MAX` milliseconds, the longest
    /// deadline a provider request can carry.
    #[must_use]
    pub fn storage_io_timeout(mut self, timeout: Duration) -> Self {
        self.io_timeouts.storage = timeout;
        self
    }

    /// Set the maximum wait for a synchronous runtime response.
    ///
    /// This enclosing deadline must be greater than [`Self::storage_io_timeout`]
    /// so a provider callback can exhaust its own budget before the runtime
    /// response wait expires.
    #[must_use]
    pub fn runtime_response_timeout(mut self, timeout: Duration) -> Self {
        self.io_timeouts.runtime_response = Some(timeout);
        self
    }

    /// Bound opening and recovery by one monotonic budget.
    ///
    /// The budget includes preparation, lease acquisition, recovery and runtime
    /// initialization. Each native storage request uses the smaller of its
    /// ordinary I/O cap and this remaining budget. Accepted work retains its
    /// fencing resources during cleanup after timeout. The default is unbounded.
    #[must_use]
    pub fn open_timeout(mut self, timeout: Duration) -> Self {
        self.open_timeout = Some(timeout);
        self
    }

    /// Record this engine's OpenTelemetry metrics into `meter`.
    ///
    /// The engine never installs a meter provider: the host owns the provider
    /// and its exporters. Without this setting the engine records into the
    /// host's global meter, scoped to `cntryl-midge` and this crate's version.
    /// Several engines in one process share instrument names, so give each
    /// engine its own meter (for example with distinguishing scope
    /// attributes) when their metrics must stay apart.
    #[cfg(feature = "otel")]
    #[must_use]
    pub fn otel_meter(mut self, meter: opentelemetry::metrics::Meter) -> Self {
        self.otel_meter = Some(meter);
        self
    }

    #[cfg(feature = "internal-testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn startup_observer_for_testing(
        mut self,
        observer: Arc<dyn crate::runtime::StartupObserver>,
    ) -> Self {
        self.startup_observer = Some(observer);
        self
    }

    /// Serve the database from `filesystem` instead of the host directory, so
    /// tests can fault or crash its storage effects. The filesystem is the
    /// database root; the configured path names it only. Metadata, WAL,
    /// lease, SST, transaction spill and cloud working files are served from
    /// it. A simulated cloud lives under the root's host directory, so a root
    /// without one needs [`Self::object_store_for_testing`]. The filesystem
    /// must expose [`cntryl_midge_core::io::PersistentHandleFs`], which SST
    /// builds use for scratch.
    #[cfg(feature = "internal-testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn filesystem_for_testing(
        mut self,
        filesystem: Arc<dyn cntryl_midge_core::io::Fs>,
    ) -> Self {
        self.filesystem = Some(InjectedFilesystem(filesystem));
        self
    }

    /// Serve every cloud object store, and in provider mode the lease
    /// document, from `store` instead of the configured provider or the
    /// simulated cloud directory. The configured provider and prefixes only
    /// name the objects. Cloud and simulated-cloud storage only.
    #[cfg(feature = "internal-testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn object_store_for_testing(
        mut self,
        store: Arc<dyn cntryl_midge_storage::cloud::CloudBackend>,
    ) -> Self {
        self.object_store = Some(InjectedObjectStore(store));
        self
    }

    fn validate_storage(&self) -> MidgeResult<()> {
        if self.handoff.is_some() && matches!(self.storage, Storage::InMemory) {
            return Err(MidgeError::NotSupported(
                "writer handoff requires shared storage".into(),
            ));
        }
        #[cfg(feature = "internal-testing")]
        self.validate_injected_storage()?;
        if self.cloud.local_storage_budget_bytes == Some(0) {
            return Err(MidgeError::InvalidArgument(
                "local storage budget must be greater than zero".to_string(),
            ));
        }
        if let Storage::Cloud { topology, .. } = &self.storage {
            let report = topology.validate();
            if !report.is_valid {
                let summaries = report
                    .findings
                    .iter()
                    .filter(|finding| {
                        finding.outcome == cntryl_midge_storage::config::CloudCheckOutcome::Failed
                    })
                    .map(|finding| format!("{:?}: {}", finding.roles, finding.message))
                    .collect::<Vec<_>>();
                return Err(MidgeError::InvalidArgument(format!(
                    "invalid cloud storage topology: {}",
                    summaries.join("; ")
                )));
            }
        }
        Ok(())
    }

    /// Injected stores must leave nothing on the configured host path.
    #[cfg(feature = "internal-testing")]
    fn validate_injected_storage(&self) -> MidgeResult<()> {
        let cloud = matches!(
            self.storage,
            Storage::Cloud { .. } | Storage::CloudSimulated { .. }
        );
        if self.object_store.is_some() && !cloud {
            return Err(MidgeError::InvalidArgument(
                "an injected object store serves cloud databases only".to_string(),
            ));
        }
        if self.filesystem.is_some() && matches!(self.storage, Storage::InMemory) {
            return Err(MidgeError::InvalidArgument(
                "an in-memory database has no root to inject".to_string(),
            ));
        }
        let hostless_root = self
            .filesystem
            .as_ref()
            .is_some_and(|root| root.0.host_addressing().is_none());
        if matches!(self.storage, Storage::CloudSimulated { .. })
            && hostless_root
            && self.object_store.is_none()
        {
            return Err(MidgeError::InvalidArgument(
                "a simulated cloud lives under the root's host directory; a root without \
                 one needs an injected object store"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Override the CloudAsync drain budget used by deterministic shutdown
    /// fault-injection tests.
    #[cfg(feature = "failpoints")]
    #[doc(hidden)]
    #[must_use]
    pub fn shutdown_cloud_drain_timeout_for_testing(mut self, timeout: Duration) -> Self {
        self.cloud.shutdown_drain_timeout = timeout;
        self
    }

    /// Register a process-local notification invoked exactly once when the
    /// primary lease transitions to fenced. The engine remains open for reads
    /// and rejects writes; embedders should begin orderly shutdown from the
    /// notification without blocking the callback.
    #[must_use]
    pub fn on_lease_loss(mut self, hook: impl Fn() + Send + Sync + 'static) -> Self {
        self.lease.loss_hook = Some(LeaseLossHook(std::sync::Arc::new(hook)));
        self
    }

    /// Set the wall-clock skew allowance used before a persisted lease may be
    /// taken over. Values are bounded by the configured lease TTL. When unset
    /// it is half the lease TTL, which tolerates ordinary NTP or VM clock
    /// correction.
    #[must_use]
    pub fn lease_clock_skew_tolerance(mut self, tolerance: Duration) -> Self {
        self.lease.clock_skew_tolerance = Some(tolerance);
        self
    }

    /// Set the primary lease TTL used by local and cloud coordination.
    ///
    /// After a crash, the next open has to wait for this time plus the
    /// clock-skew tolerance. A writer that cannot renew within this time is
    /// fenced, so allow for slow storage. [`Self::build`] rejects a TTL that
    /// leaves no time to renew: less than 250 milliseconds for local and
    /// in-memory storage, and 16.5 seconds or less for cloud storage.
    #[must_use]
    pub fn lease_ttl(mut self, ttl: Duration) -> Self {
        self.lease.ttl = ttl;
        self
    }

    /// Read the wall time the lease stamps its records with, and judges
    /// expiry by, from `clock` instead of the system clock. A test advances
    /// the clock a new process reads to take a lease over without waiting out
    /// the TTL. The holder's local validity stays monotonic, but a provider
    /// lease also checks its own document's expiry by this clock when it
    /// renews or publishes, so advancing a live holder's clock fences it.
    #[cfg(feature = "internal-testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn lease_clock_for_testing(mut self, clock: Arc<dyn crate::Clock>) -> Self {
        self.lease.clock = cntryl_midge_durability::lease::LeaseClock::injected(clock);
        self
    }

    /// Override the engine TTL wall clock, primarily for deterministic hosts
    /// and tests. Midge applies a process-local nondecreasing floor to it.
    #[must_use]
    pub fn ttl_clock(mut self, clock: Arc<dyn crate::Clock>) -> Self {
        self.ttl_clock = cntryl_midge_core::common::time::ClockHandle(Arc::new(
            cntryl_midge_core::common::time::ObservedClock::new(clock),
        ));
        self
    }

    /// Bound the local working storage for cloud persistence or local
    /// transaction spill. Published cloud SSTs do not need a permanent copy.
    #[must_use]
    pub fn local_storage_budget(mut self, bytes: u64) -> Self {
        self.cloud.local_storage_budget_bytes = Some(bytes);
        self
    }

    /// Override the cloud local storage budget for compatibility with older
    /// simulation tests. Prefer [`Self::local_storage_budget`].
    #[cfg(feature = "internal-testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn with_simulated_cloud_local_storage_budget(self, bytes: u64) -> Self {
        self.local_storage_budget(bytes)
    }

    fn validate_amortized_sync_floor(&self) -> MidgeResult<()> {
        let Some(floor) = &self.amortized_sync_floor else {
            return Ok(());
        };
        if matches!(
            self.storage,
            Storage::Cloud { .. } | Storage::CloudSimulated { .. }
        ) {
            return Err(MidgeError::InvalidArgument(
                "amortized sync floor applies to local storage only; cloud storage keeps its own WAL durability".into(),
            ));
        }
        floor.validate()
    }

    fn validate_open_timeout(&self) -> MidgeResult<()> {
        if let Some(timeout) = self.open_timeout {
            if timeout < Duration::from_millis(1)
                || std::time::Instant::now().checked_add(timeout).is_none()
            {
                return Err(MidgeError::InvalidArgument(
                    "open timeout must be at least 1 millisecond and representable by a monotonic instant".into(),
                ));
            }
        }
        Ok(())
    }

    /// Build immutable options and derive every dependent value once.
    ///
    /// # Errors
    ///
    /// Returns [`MidgeError::InvalidArgument`] for invalid required limits and
    /// [`MidgeError::ResourceLimit`] when an override cannot fit inside the
    /// total memory budget. Storage I/O timeouts must be representable by the
    /// providers' millisecond-granularity deadlines, and the enclosing runtime
    /// response timeout must be greater than the storage I/O timeout.
    pub fn build(self) -> MidgeResult<OpenOptions> {
        self.validate_concurrency()?;
        self.validate_storage()?;
        let io_timeouts = self.resolve_io_timeouts()?;
        if self.cloud.shutdown_drain_timeout.is_zero() {
            return Err(MidgeError::InvalidArgument(
                "cloud shutdown drain timeout must be greater than zero".to_string(),
            ));
        }
        self.validate_durability_policies()?;
        self.validate_cloud_wal_recovery_memory()?;

        let total_memory = self.resolve_total_memory()?;
        let pools = self.derive_memory_pools(total_memory)?;
        let cpu_budget = cpu::CpuBudget::resolve(self.cpu_budget_millicores);
        let (flush_workers, compaction_workers) =
            cpu_budget.maintenance_workers(&pools, total_memory);

        let block_size = match (self.goal, self.workload) {
            (Goal::Latency, _) => 16 * 1024,
            (Goal::Economy, _) => 32 * 1024,
            (Goal::Throughput, WorkloadProfile::RangeScan) => 128 * 1024,
            (Goal::Throughput, _) => 64 * 1024,
        };
        let target_sst_size = self.derive_target_sst_size();
        let wal_buffer_size = match self.goal {
            Goal::Latency => 128 * 1024,
            Goal::Throughput => 1024 * 1024,
            Goal::Economy => 256 * 1024,
        }
        .min(total_memory)
        .max(1);
        let l0_compaction_trigger = match (self.goal, self.workload) {
            (Goal::Latency, _) => 3,
            (_, WorkloadProfile::WriteHeavy) => 8,
            (Goal::Throughput, _) => 6,
            _ => 4,
        };
        let compression_policy = Self::derive_compression_policy(self.goal);

        self.compaction_levels.validate()?;
        self.validate_amortized_sync_floor()?;
        self.write_backpressure.validate(
            l0_compaction_trigger + crate::config::DEFAULT_MAX_IMMUTABLE_MEMTABLES + 1,
            pools.memtable_flush_threshold.saturating_mul(2),
        )?;

        Ok(OpenOptions {
            handoff: self.handoff,
            handoff_cache: None,
            handoff_cloud: None,
            prepared: None,
            handoff_point: None,
            assigned_writer: None,
            cpu_budget,
            compaction_concurrency: self.compaction_concurrency.unwrap_or(compaction_workers),
            flush_concurrency: self.flush_concurrency.unwrap_or(flush_workers),
            write_backpressure: self.write_backpressure,
            compaction_levels: self.compaction_levels,
            amortized_sync_floor: self.amortized_sync_floor,
            storage: self.storage,
            goal: self.goal,
            memory_budget: self.memory_budget,
            cloud_wal_recovery_memory_budget: self.cloud_wal_recovery_memory_budget,
            shared_memory_budget: self.shared_memory_budget,
            workload: self.workload,
            recovery_policy: self.recovery_policy,
            derived_memory_budget: total_memory,
            memtable: MemtableConfig {
                size_limit: pools.memtable_size_limit,
                flush_threshold: pools.memtable_flush_threshold,
                transaction_pool_size: pools.transaction_memory_pool_size,
            },
            cache: CachePolicyConfig::new(block_size, pools.block_cache_size, self.cache.policy),
            compaction: crate::compaction::OpenCompactionConfig::new(
                target_sst_size,
                pools.compaction_memory_pool_size,
                l0_compaction_trigger,
                self.compaction.background_enabled,
                compression_policy,
            ),
            cloud: self.cloud,
            retry_policy: self.retry_policy,
            io_timeouts,
            open_timeout: self.open_timeout,
            startup_observer: self.startup_observer,
            #[cfg(feature = "otel")]
            otel_meter: self.otel_meter,
            #[cfg(feature = "internal-testing")]
            filesystem: self.filesystem,
            #[cfg(feature = "internal-testing")]
            object_store: self.object_store,
            wal: cntryl_midge_durability::wal::WalBatchingConfig::new(
                wal_buffer_size,
                self.wal.batch,
            ),
            lease: self.lease,
            ttl_clock: self.ttl_clock,
            drop_transaction_wait_timeout: self.drop_transaction_wait_timeout,
        })
    }

    fn validate_concurrency(&self) -> MidgeResult<()> {
        if self.cpu_budget_millicores == Some(0) {
            return Err(MidgeError::InvalidArgument(
                "CPU allocation must be positive".into(),
            ));
        }
        if [self.compaction_concurrency, self.flush_concurrency]
            .into_iter()
            .flatten()
            .any(|workers| !(1..=64).contains(&workers))
        {
            return Err(MidgeError::InvalidArgument(
                "compaction and flush concurrency must be in 1..=64".into(),
            ));
        }
        Ok(())
    }

    fn validate_durability_policies(&self) -> MidgeResult<()> {
        let lease_kind = match self.storage {
            Storage::Cloud { .. } | Storage::CloudSimulated { .. } => LeaseStorageKind::Cloud,
            Storage::Local { .. } | Storage::InMemory => LeaseStorageKind::Local,
        };
        self.lease.validate(lease_kind)?;
        self.cloud.policy.validate()
    }

    fn validate_cloud_wal_recovery_memory(&self) -> MidgeResult<()> {
        let Some(bytes) = self.cloud_wal_recovery_memory_budget else {
            return Ok(());
        };
        if bytes == 0
            || !matches!(
                self.storage,
                Storage::Cloud { .. } | Storage::CloudSimulated { .. }
            )
        {
            return Err(MidgeError::InvalidArgument(
                "cloud WAL recovery memory must be positive and requires cloud-backed storage"
                    .into(),
            ));
        }
        // A quarter of the allowance backs checkpoint encoding and upload.
        // Leave at least 1 MiB there for the writer's fixed workspace.
        if bytes < 4 * 1024 * 1024 {
            return Err(MidgeError::ResourceLimit(
                "cloud WAL recovery memory requires at least 4 MiB".into(),
            ));
        }
        if let Some(shared) = &self.shared_memory_budget {
            if bytes > shared.limit_bytes() {
                return Err(MidgeError::ResourceLimit(format!(
                    "cloud WAL recovery allowance ({bytes} bytes) exceeds shared memory limit ({} bytes)",
                    shared.limit_bytes()
                )));
            }
        }
        Ok(())
    }

    fn resolve_io_timeouts(&self) -> MidgeResult<IoTimeouts<Duration>> {
        // Provider requests carry their timeout as whole milliseconds, rounded
        // up, in 64 bits.
        const LONGEST: Duration = Duration::from_millis(u64::MAX);
        let storage = self.io_timeouts.storage;
        if !(Duration::from_millis(1)..=LONGEST).contains(&storage) {
            return Err(MidgeError::InvalidArgument(format!(
                "storage I/O timeout (storage_io_timeout) must be at least 1 millisecond and at most {} milliseconds, got {storage:?}",
                u64::MAX
            )));
        }
        self.validate_open_timeout()?;
        Ok(IoTimeouts {
            storage,
            runtime_response: self.resolve_runtime_response_timeout()?,
        })
    }

    fn resolve_runtime_response_timeout(&self) -> MidgeResult<Duration> {
        let timeout = self.io_timeouts.runtime_response.unwrap_or_else(|| {
            crate::config::default_runtime_response_timeout(self.io_timeouts.storage)
        });
        if timeout <= self.io_timeouts.storage {
            return Err(MidgeError::InvalidArgument(
                "runtime response timeout must be greater than storage I/O timeout".to_string(),
            ));
        }
        Ok(timeout)
    }

    fn resolve_total_memory(&self) -> MidgeResult<usize> {
        let total_memory = match self.memory_budget {
            MemoryBudget::Auto => {
                let detected = memory::auto_memory_budget_bytes().unwrap_or(512 * 1024 * 1024);
                self.shared_memory_budget
                    .as_ref()
                    .map_or(detected, |shared| detected.min(shared.limit_bytes()))
            }
            MemoryBudget::Bytes(bytes) => bytes,
        };
        if total_memory < 3 {
            return Err(MidgeError::ResourceLimit(
                "memory budget must hold two memtable generations and a transaction pool"
                    .to_string(),
            ));
        }
        Ok(total_memory)
    }

    fn derive_memory_pools(&self, total_memory: usize) -> MidgeResult<DerivedMemoryPools> {
        let transaction_memory_pool_size = self
            .memtable
            .transaction_pool_size
            .unwrap_or_else(|| (total_memory / 10).max(1));
        if transaction_memory_pool_size == 0 {
            return Err(MidgeError::InvalidArgument(
                "transaction memory pool size must be greater than zero".to_string(),
            ));
        }
        if transaction_memory_pool_size > total_memory {
            return Err(MidgeError::ResourceLimit(format!(
                "transaction memory pool ({transaction_memory_pool_size} bytes) exceeds total budget ({total_memory} bytes)"
            )));
        }

        // Compaction keeps several input blocks live while an immutable output
        // partition is encoded, uploaded, and read back. Ten percent allowed
        // the default four-file L0 fan-in to consume nearly the whole pool,
        // leaving no room for the bounded publication envelope and causing
        // permanent write stalls after transient cloud-upload failures.
        let desired_compaction_pool = (total_memory / 5).min(256 * 1024 * 1024);
        let compaction_memory_pool_size = desired_compaction_pool.min(
            total_memory
                .saturating_sub(transaction_memory_pool_size)
                .saturating_sub(2),
        );
        if compaction_memory_pool_size == 0 {
            return Err(MidgeError::ResourceLimit(
                "memory budget leaves no capacity for bounded compaction".to_string(),
            ));
        }
        let read_and_memtable_bytes = total_memory
            .saturating_sub(transaction_memory_pool_size)
            .saturating_sub(compaction_memory_pool_size);
        // Persistent automatic memtables leave working memory for SST metadata and
        // cached blocks, even when the total is smaller than the desired table
        // size. Explicit table sizes retain their full available allowance.
        let automatic_read_share =
            if self.memtable.size_limit.is_none() && !matches!(self.storage, Storage::InMemory) {
                read_and_memtable_bytes / 4
            } else {
                0
            };
        let max_memtable_size = read_and_memtable_bytes.saturating_sub(automatic_read_share) / 2;
        if max_memtable_size == 0 {
            return Err(MidgeError::ResourceLimit(
                "memory budget leaves no capacity for memtables".to_string(),
            ));
        }

        let memtable_size_limit = self.derive_memtable_size(total_memory, max_memtable_size)?;
        let memtable_flush_threshold = self.derive_flush_threshold(memtable_size_limit)?;
        crate::config::validate_memtable_limits(memtable_size_limit, memtable_flush_threshold)?;
        let mut block_cache_size = total_memory
            .saturating_sub(transaction_memory_pool_size)
            .saturating_sub(compaction_memory_pool_size)
            .saturating_sub(memtable_size_limit.saturating_mul(2));
        if self.goal == Goal::Economy {
            block_cache_size = block_cache_size.min(256 * 1024 * 1024);
        }
        if block_cache_size == 0 && !matches!(self.storage, Storage::InMemory) {
            return Err(MidgeError::ResourceLimit(
                "memory budget leaves no capacity for SST reads after the configured memtables and worker pools"
                    .to_string(),
            ));
        }

        Ok(DerivedMemoryPools {
            memtable_size_limit,
            memtable_flush_threshold,
            block_cache_size,
            transaction_memory_pool_size,
            compaction_memory_pool_size,
        })
    }

    fn derive_memtable_size(
        &self,
        total_memory: usize,
        max_memtable_size: usize,
    ) -> MidgeResult<usize> {
        let base_memtable: usize = match self.goal {
            Goal::Latency => 64 * 1024 * 1024,
            Goal::Throughput => 256 * 1024 * 1024,
            Goal::Economy => 32 * 1024 * 1024,
        };
        let desired_memtable = match self.workload {
            WorkloadProfile::WriteHeavy => base_memtable.saturating_mul(2),
            WorkloadProfile::ReadMostly => base_memtable / 2,
            _ => base_memtable,
        };
        match self.memtable.size_limit {
            Some(0) => Err(MidgeError::InvalidArgument(
                "memtable size limit must be greater than zero".to_string(),
            )),
            Some(bytes) if bytes > max_memtable_size => Err(MidgeError::ResourceLimit(format!(
                "two {bytes}-byte memtables plus transaction and compaction memory exceed the {total_memory}-byte budget"
            ))),
            Some(bytes) => Ok(bytes),
            None => Ok(desired_memtable.min(max_memtable_size).max(1)),
        }
    }

    fn derive_target_sst_size(&self) -> usize {
        if self.compaction.target_sst_size != 0 {
            return self.compaction.target_sst_size;
        }
        match self.goal {
            Goal::Latency => 128 * 1024 * 1024,
            Goal::Throughput => 512 * 1024 * 1024,
            Goal::Economy => 256 * 1024 * 1024,
        }
    }

    fn derive_flush_threshold(&self, memtable_size_limit: usize) -> MidgeResult<usize> {
        match self.memtable.flush_threshold {
            Some(0) => Err(MidgeError::InvalidArgument(
                "memtable flush threshold must be greater than zero".to_string(),
            )),
            Some(bytes) if bytes > memtable_size_limit => Err(MidgeError::InvalidArgument(
                format!(
                    "memtable flush threshold ({bytes} bytes) exceeds size limit ({memtable_size_limit} bytes)"
                ),
            )),
            Some(bytes) => Ok(bytes),
            None => Ok(memtable_size_limit),
        }
    }

    fn derive_compression_policy(goal: Goal) -> CompressionPolicy {
        match goal {
            Goal::Latency => CompressionPolicy::Fixed(CompressionAlgo::Lz4),
            Goal::Throughput => CompressionPolicy::Adaptive {
                min_savings_bytes: 256,
                min_ratio: 0.95,
                check_algorithms: vec![CompressionAlgo::Lz4, CompressionAlgo::Zstd3],
            },
            Goal::Economy => CompressionPolicy::Fixed(CompressionAlgo::Zstd9),
        }
    }
}

mod cpu;
mod memory;

#[cfg(test)]
#[path = "options/tests.rs"]
mod tests;
