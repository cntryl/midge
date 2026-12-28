//! Internal diagnostics hooks used by tests and benchmarks.

use crossbeam::queue::SegQueue;
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// Per-transaction counters are readable only through the `internal-testing`
/// diagnostics snapshot, so other builds skip their shared atomic updates.
const COUNT_TRANSACTION_DIAGNOSTICS: bool = cfg!(any(test, feature = "internal-testing"));

static TRANSACTION_COMMIT_TIMING_ENABLED: AtomicBool = AtomicBool::new(false);
static TRANSACTION_COMMIT_TIMINGS: OnceLock<SegQueue<TransactionCommitTimingSample>> =
    OnceLock::new();

/// Read-path counters captured for benchmark diagnostics.
///
/// This is an internal, doc-hidden API. Consumers should capture two snapshots
/// and subtract them to report one measured window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct ReadPathDiagnosticsSnapshot {
    pub read_only_begin_tx_count: u64,
    pub read_only_snapshot_cache_hits: u64,
    pub read_only_snapshot_cache_misses: u64,
    pub snapshot_register_count: u64,
    pub snapshot_unregister_count: u64,
    pub sst_reader_cache_hits: u64,
    pub sst_reader_cache_misses: u64,
    pub sst_block_cache_hits: u64,
    pub sst_block_cache_misses: u64,
    pub candidate_sst_files_checked: u64,
    pub candidate_blocks_checked: u64,
    pub data_blocks_read: u64,
    pub bloom_checks: u64,
    pub bloom_rejects: u64,
    pub range_tombstone_scans: u64,
    pub remote_range_requests_total: u64,
    pub remote_range_bytes_total: u64,
    pub remote_range_failures_total: u64,
    pub remote_range_latency_ns_total: u64,
    pub remote_range_latency_ns_max: u64,
}

/// Transaction rejection counts, distinct from runtime stall transitions.
#[cfg(any(test, feature = "internal-testing"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct WriteAdmissionSnapshot {
    pub commit_write_stall_total: u64,
    pub queue_total: u64,
    pub l0_total: u64,
    pub cloud_generation_total: u64,
    pub cloud_wal_total: u64,
    pub ingest_hint_total: u64,
    pub hint_runtime_total: u64,
    pub hint_l0_total: u64,
    pub hint_memory_total: u64,
    pub hint_cloud_pending_total: u64,
    pub hint_upload_stalled_total: u64,
    pub hint_unknown_total: u64,
}

#[cfg(any(test, feature = "internal-testing"))]
#[derive(Debug, Default)]
struct WriteAdmissionCounters {
    commit_write_stall: AtomicU64,
    queue: AtomicU64,
    l0: AtomicU64,
    cloud_generation: AtomicU64,
    cloud_wal: AtomicU64,
    ingest_hint: AtomicU64,
    hint_runtime: AtomicU64,
    hint_l0: AtomicU64,
    hint_memory: AtomicU64,
    hint_cloud_pending: AtomicU64,
    hint_upload_stalled: AtomicU64,
    hint_unknown: AtomicU64,
}

#[derive(Clone, Copy)]
pub(crate) enum WriteAdmissionRejection {
    Commit,
    Queue,
    L0,
    CloudGeneration,
    CloudWal,
    IngestHint,
    HintRuntime,
    HintL0,
    HintMemory,
    HintCloudPending,
    HintUploadStalled,
    HintUnknown,
}

pub(crate) const PRESSURE_RUNTIME: u8 = 1;
pub(crate) const PRESSURE_L0: u8 = 2;
pub(crate) const PRESSURE_MEMORY: u8 = 4;
pub(crate) const PRESSURE_CLOUD_PENDING: u8 = 8;
pub(crate) const PRESSURE_UPLOAD_STALLED: u8 = 16;
pub(crate) const PRESSURE_COMPACTION_DEBT: u8 = 32;
pub(crate) const PRESSURE_CLOUD_CAPACITY: u8 = 64;

/// Read-path counters owned by one runtime.
///
/// A runtime owns its cache and snapshot state, so the counters must follow
/// that same ownership boundary. This keeps concurrent engines in one process
/// from leaking work into each other's benchmark windows.
#[derive(Debug, Default)]
pub(crate) struct RuntimeDiagnostics {
    #[cfg(any(test, feature = "internal-testing"))]
    admission: WriteAdmissionCounters,
    #[cfg(any(test, feature = "internal-testing"))]
    read_snapshot_builds: AtomicU64,
    counters: EngineCounters,
    grandparent_overlap_rolls: Arc<AtomicU64>,
    read_only_begin_tx_count: AtomicU64,
    read_only_snapshot_cache_hits: AtomicU64,
    read_only_snapshot_cache_misses: AtomicU64,
    snapshot_register_count: AtomicU64,
    snapshot_unregister_count: AtomicU64,
    sst: cntryl_midge_table::sst::read_path_metrics::SstReadMetrics,
    read_amp: cntryl_midge_table::sst::ReadAmpMetrics,
    #[cfg(feature = "otel")]
    memory: MemoryPools,
}

/// Memory pools the `midge.memory.*` gauges read. The runtime publishes the
/// memtable figures; the block cache and the transaction write buffer are
/// registered where they are built and read through weak references, so the
/// gauges never keep a pool alive.
#[cfg(feature = "otel")]
#[derive(Debug, Default)]
pub(crate) struct MemoryPools {
    memtable_usage: AtomicU64,
    memtable_limit: AtomicU64,
    block_cache: OnceLock<(
        std::sync::Weak<cntryl_midge_table::sst::cache::BlockCache>,
        u64,
    )>,
    write_buffer:
        OnceLock<std::sync::Weak<crate::runtime::transaction_spill::TransactionMemoryPool>>,
}

/// One memory pool's usage and limit in bytes.
#[cfg(feature = "otel")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PoolReading {
    pub(crate) usage: u64,
    pub(crate) limit: u64,
}

#[cfg(feature = "otel")]
impl MemoryPools {
    pub(crate) fn publish_memtable(&self, usage: usize, limit: usize) {
        self.memtable_usage
            .store(u64::try_from(usage).unwrap_or(u64::MAX), Ordering::Relaxed);
        self.memtable_limit
            .store(u64::try_from(limit).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    pub(crate) fn register_block_cache(
        &self,
        cache: &Arc<cntryl_midge_table::sst::cache::BlockCache>,
        limit: u64,
    ) {
        let _ = self.block_cache.set((Arc::downgrade(cache), limit));
    }

    pub(crate) fn register_write_buffer(
        &self,
        pool: &Arc<crate::runtime::transaction_spill::TransactionMemoryPool>,
    ) {
        let _ = self.write_buffer.set(Arc::downgrade(pool));
    }

    pub(crate) fn memtable(&self) -> PoolReading {
        PoolReading {
            usage: self.memtable_usage.load(Ordering::Relaxed),
            limit: self.memtable_limit.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn block_cache(&self) -> Option<PoolReading> {
        let (cache, limit) = self.block_cache.get()?;
        let cache = cache.upgrade()?;
        Some(PoolReading {
            usage: cache.size_bytes(),
            limit: *limit,
        })
    }

    pub(crate) fn write_buffer(&self) -> Option<PoolReading> {
        let pool = self.write_buffer.get()?.upgrade()?;
        Some(PoolReading {
            usage: u64::try_from(pool.resident_bytes()).unwrap_or(u64::MAX),
            limit: u64::try_from(pool.capacity_bytes()).unwrap_or(u64::MAX),
        })
    }
}

impl cntryl_midge_table::sst::read_path_metrics::SstReadObserver for RuntimeDiagnostics {
    fn sst_metrics(&self) -> &cntryl_midge_table::sst::read_path_metrics::SstReadMetrics {
        &self.sst
    }

    fn record_block_cache_lookup(&self, hit: bool) {
        // The per-engine read-path counters already counted this lookup. Only
        // the optional process-wide exporter needs a second observation.
        if let Some(telemetry) = cntryl_midge_core::telemetry::Telemetry::global() {
            let metrics = telemetry.metrics();
            if hit {
                metrics.record_cache_hit();
            } else {
                metrics.record_cache_miss();
            }
        }
    }
}

/// Operational counters owned by one engine: WAL, compaction, stalls,
/// conflicts, cache and cloud WAL activity. Always on, so the runtime metrics
/// snapshot works without any telemetry setup and never mixes engines.
#[derive(Debug)]
struct EngineCounters(Arc<cntryl_midge_core::telemetry::Metrics>);

impl Default for EngineCounters {
    fn default() -> Self {
        Self(Arc::new(cntryl_midge_core::telemetry::Metrics::new(
            &cntryl_midge_core::telemetry::TelemetryConfig::default().with_enabled(true),
        )))
    }
}

impl RuntimeDiagnostics {
    pub(crate) fn grandparent_overlap_roll_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.grandparent_overlap_rolls)
    }

    #[cfg(feature = "internal-testing")]
    pub(crate) fn grandparent_overlap_roll_count(&self) -> u64 {
        self.grandparent_overlap_rolls.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "internal-testing"))]
    pub(crate) fn record_read_snapshot_build(&self) {
        self.read_snapshot_builds.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn reset_read_snapshot_builds(&self) {
        self.read_snapshot_builds.store(0, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn read_snapshot_builds(&self) -> u64 {
        self.read_snapshot_builds.load(Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "internal-testing"))]
    pub(crate) fn write_admission_snapshot(&self) -> WriteAdmissionSnapshot {
        WriteAdmissionSnapshot {
            commit_write_stall_total: self.admission.commit_write_stall.load(Ordering::Relaxed),
            queue_total: self.admission.queue.load(Ordering::Relaxed),
            l0_total: self.admission.l0.load(Ordering::Relaxed),
            cloud_generation_total: self.admission.cloud_generation.load(Ordering::Relaxed),
            cloud_wal_total: self.admission.cloud_wal.load(Ordering::Relaxed),
            ingest_hint_total: self.admission.ingest_hint.load(Ordering::Relaxed),
            hint_runtime_total: self.admission.hint_runtime.load(Ordering::Relaxed),
            hint_l0_total: self.admission.hint_l0.load(Ordering::Relaxed),
            hint_memory_total: self.admission.hint_memory.load(Ordering::Relaxed),
            hint_cloud_pending_total: self.admission.hint_cloud_pending.load(Ordering::Relaxed),
            hint_upload_stalled_total: self.admission.hint_upload_stalled.load(Ordering::Relaxed),
            hint_unknown_total: self.admission.hint_unknown.load(Ordering::Relaxed),
        }
    }

    #[cfg(any(test, feature = "internal-testing"))]
    pub(crate) fn record_write_admission_rejection(&self, reason: WriteAdmissionRejection) {
        let counter = match reason {
            WriteAdmissionRejection::Commit => &self.admission.commit_write_stall,
            WriteAdmissionRejection::Queue => &self.admission.queue,
            WriteAdmissionRejection::L0 => &self.admission.l0,
            WriteAdmissionRejection::CloudGeneration => &self.admission.cloud_generation,
            WriteAdmissionRejection::CloudWal => &self.admission.cloud_wal,
            WriteAdmissionRejection::IngestHint => &self.admission.ingest_hint,
            WriteAdmissionRejection::HintRuntime => &self.admission.hint_runtime,
            WriteAdmissionRejection::HintL0 => &self.admission.hint_l0,
            WriteAdmissionRejection::HintMemory => &self.admission.hint_memory,
            WriteAdmissionRejection::HintCloudPending => &self.admission.hint_cloud_pending,
            WriteAdmissionRejection::HintUploadStalled => &self.admission.hint_upload_stalled,
            WriteAdmissionRejection::HintUnknown => &self.admission.hint_unknown,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(not(any(test, feature = "internal-testing")))]
    pub(crate) fn record_write_admission_rejection(&self, _: WriteAdmissionRejection) {}

    pub(crate) fn record_ingest_hint_pressure(&self, mask: u8) {
        self.record_write_admission_rejection(WriteAdmissionRejection::IngestHint);
        if mask == 0 {
            self.record_write_admission_rejection(WriteAdmissionRejection::HintUnknown);
        }
        for (bit, reason) in [
            (
                PRESSURE_RUNTIME | PRESSURE_COMPACTION_DEBT,
                WriteAdmissionRejection::HintRuntime,
            ),
            (PRESSURE_L0, WriteAdmissionRejection::HintL0),
            (PRESSURE_MEMORY, WriteAdmissionRejection::HintMemory),
            (
                PRESSURE_CLOUD_PENDING,
                WriteAdmissionRejection::HintCloudPending,
            ),
            (
                PRESSURE_UPLOAD_STALLED | PRESSURE_CLOUD_CAPACITY,
                WriteAdmissionRejection::HintUploadStalled,
            ),
        ] {
            if mask & bit != 0 {
                self.record_write_admission_rejection(reason);
            }
        }
    }

    /// Record an operational event for this engine, and mirror it to process
    /// global telemetry when an exporter has been set up.
    pub(crate) fn record(&self, event: impl Fn(&cntryl_midge_core::telemetry::Metrics)) {
        event(&self.counters.0);
        if let Some(telemetry) = cntryl_midge_core::telemetry::Telemetry::global() {
            event(telemetry.metrics());
        }
    }

    /// This engine's operational counters.
    pub(crate) fn counters(&self) -> cntryl_midge_core::telemetry::metrics::MetricsSnapshot {
        self.counters.0.snapshot()
    }

    /// Point a component's sink at this engine's counters.
    pub(crate) fn attach(&self, sink: &cntryl_midge_core::telemetry::CounterSink) {
        sink.attach(Arc::clone(&self.counters.0));
    }

    /// This engine's operational counters, for registering OpenTelemetry
    /// instruments over them.
    #[cfg(feature = "otel")]
    pub(crate) fn engine_counters(&self) -> &Arc<cntryl_midge_core::telemetry::Metrics> {
        &self.counters.0
    }

    #[cfg(feature = "otel")]
    pub(crate) fn memory_pools(&self) -> &MemoryPools {
        &self.memory
    }

    pub(crate) fn snapshot(&self) -> ReadPathDiagnosticsSnapshot {
        ReadPathDiagnosticsSnapshot {
            read_only_begin_tx_count: self.read_only_begin_tx_count.load(Ordering::Relaxed),
            read_only_snapshot_cache_hits: self
                .read_only_snapshot_cache_hits
                .load(Ordering::Relaxed),
            read_only_snapshot_cache_misses: self
                .read_only_snapshot_cache_misses
                .load(Ordering::Relaxed),
            snapshot_register_count: self.snapshot_register_count.load(Ordering::Relaxed),
            snapshot_unregister_count: self.snapshot_unregister_count.load(Ordering::Relaxed),
            sst_reader_cache_hits: self.sst.reader_cache_hits(),
            sst_reader_cache_misses: self.sst.reader_cache_misses(),
            sst_block_cache_hits: self.sst.block_cache_hits(),
            sst_block_cache_misses: self.sst.block_cache_misses(),
            candidate_sst_files_checked: self.sst.candidate_sst_files_checked(),
            candidate_blocks_checked: self.sst.candidate_blocks_checked(),
            data_blocks_read: self.sst.data_blocks_read(),
            bloom_checks: self.sst.bloom_checks(),
            bloom_rejects: self.sst.bloom_rejects(),
            range_tombstone_scans: self.sst.range_tombstone_scans(),
            remote_range_requests_total: self.sst.remote_range_requests_total(),
            remote_range_bytes_total: self.sst.remote_range_bytes_total(),
            remote_range_failures_total: self.sst.remote_range_failures_total(),
            remote_range_latency_ns_total: self.sst.remote_range_latency_ns_total(),
            remote_range_latency_ns_max: self.sst.remote_range_latency_ns_max(),
        }
    }

    pub(crate) fn read_amp_metrics(&self) -> &cntryl_midge_table::sst::ReadAmpMetrics {
        &self.read_amp
    }

    pub(crate) fn record_read_only_begin_tx(&self) {
        if COUNT_TRANSACTION_DIAGNOSTICS {
            self.read_only_begin_tx_count
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_read_only_snapshot_cache_hit(&self) {
        if COUNT_TRANSACTION_DIAGNOSTICS {
            self.read_only_snapshot_cache_hits
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_read_only_snapshot_cache_miss(&self) {
        if COUNT_TRANSACTION_DIAGNOSTICS {
            self.read_only_snapshot_cache_misses
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_snapshot_register(&self) {
        if COUNT_TRANSACTION_DIAGNOSTICS {
            self.snapshot_register_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_snapshot_unregister(&self) {
        if COUNT_TRANSACTION_DIAGNOSTICS {
            self.snapshot_unregister_count
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl cntryl_midge_core::io::traits::ReadObserver for RuntimeDiagnostics {
    fn remote_range_started(&self) {
        self.sst.record_remote_range_started();
    }

    fn remote_range_completed(&self, returned_bytes: u64, elapsed: Duration, failed: bool) {
        self.sst
            .record_remote_range_completed(returned_bytes, elapsed, failed);
    }
}

/// One internal timing sample for `Transaction::commit`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TransactionCommitTimingSample {
    pub commit_total_ns: u64,
    pub submit_apply_transaction_ns: u64,
    pub runtime_apply_ns: u64,
    pub durability_finalize_ns: u64,
    pub unregister_snapshot_ns: u64,
    pub succeeded: bool,
}

/// Internal per-thread submit timing accumulated while one transaction commits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct TransactionSubmitTimingSample {
    pub(crate) runtime_apply: u64,
}

impl TransactionSubmitTimingSample {
    const ZERO: Self = Self { runtime_apply: 0 };
}

thread_local! {
    static CURRENT_TRANSACTION_SUBMIT_TIMING: Cell<TransactionSubmitTimingSample> =
        const { Cell::new(TransactionSubmitTimingSample::ZERO) };
}

#[must_use]
pub(crate) fn transaction_commit_timing_enabled() -> bool {
    TRANSACTION_COMMIT_TIMING_ENABLED.load(Ordering::Acquire)
}

pub(crate) fn record_transaction_commit_timing(sample: TransactionCommitTimingSample) {
    transaction_commit_timing_queue().push(sample);
}

/// Enable internal transaction commit timing collection for benchmark crates.
///
/// This is not part of the stable user API; benchmarks use it to keep latency
/// breakdown rows tied to real commit phase timings instead of synthetic totals.
#[cfg(any(test, feature = "internal-testing"))]
#[doc(hidden)]
pub fn enable_transaction_commit_timing_for_benchmarks() {
    let _ = drain_transaction_commit_timings_for_benchmarks();
    clear_current_transaction_submit_timing();
    TRANSACTION_COMMIT_TIMING_ENABLED.store(true, Ordering::Release);
}

/// Disable internal transaction commit timing collection for benchmark crates.
#[cfg(any(test, feature = "internal-testing"))]
#[doc(hidden)]
pub fn disable_transaction_commit_timing_for_benchmarks() {
    TRANSACTION_COMMIT_TIMING_ENABLED.store(false, Ordering::Release);
    clear_current_transaction_submit_timing();
}

/// Drain collected transaction commit timing samples for benchmark crates.
#[cfg(any(test, feature = "internal-testing"))]
#[must_use]
#[doc(hidden)]
pub fn drain_transaction_commit_timings_for_benchmarks() -> Vec<TransactionCommitTimingSample> {
    let queue = transaction_commit_timing_queue();
    let mut samples = Vec::new();
    while let Some(sample) = queue.pop() {
        samples.push(sample);
    }
    samples
}

pub(crate) fn clear_current_transaction_submit_timing() {
    if transaction_commit_timing_enabled() {
        CURRENT_TRANSACTION_SUBMIT_TIMING
            .with(|timing| timing.set(TransactionSubmitTimingSample::ZERO));
    }
}

#[must_use]
pub(crate) fn take_current_transaction_submit_timing() -> TransactionSubmitTimingSample {
    if !transaction_commit_timing_enabled() {
        return TransactionSubmitTimingSample::ZERO;
    }

    CURRENT_TRANSACTION_SUBMIT_TIMING.with(|timing| {
        let sample = timing.get();
        timing.set(TransactionSubmitTimingSample::ZERO);
        sample
    })
}

pub(crate) fn record_transaction_submit_runtime_apply(duration: Duration) {
    record_current_transaction_submit_timing(|sample| {
        sample.runtime_apply = sample
            .runtime_apply
            .saturating_add(duration_as_nanos(duration));
    });
}

fn transaction_commit_timing_queue() -> &'static SegQueue<TransactionCommitTimingSample> {
    TRANSACTION_COMMIT_TIMINGS.get_or_init(SegQueue::new)
}

fn record_current_transaction_submit_timing(
    update: impl FnOnce(&mut TransactionSubmitTimingSample),
) {
    if !transaction_commit_timing_enabled() {
        return;
    }

    CURRENT_TRANSACTION_SUBMIT_TIMING.with(|timing| {
        let mut sample = timing.get();
        update(&mut sample);
        timing.set(sample);
    });
}

fn duration_as_nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
