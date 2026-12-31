//! Shared runtime and public DTO types owned below the engine facade.
//!
//! Runtime, storage, and metadata code can depend on these types without
//! depending on the public `Engine` facade.

use crate::common::MidgeError;
use bytes::Bytes;
use std::fmt;

/// High-level engine health state for operators and diagnostics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub enum EngineHealth {
    Healthy,
    /// Conservative value for an unpopulated observation.
    #[default]
    Degraded,
    SalvageMode,
    WriteStalled,
    Corrupt,
}

/// Column family identifier.
pub type ColumnFamilyId = u32;

/// The latest event-loop-published sequence and WAL durability frontiers.
///
/// This snapshot is safe to read without a runtime request. It may briefly lag
/// the event loop's current state while that loop is processing a message.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DurabilityFrontiersSnapshot {
    /// Highest sequence currently committed in the runtime.
    pub current_sequence: u64,
    /// Highest sequence known durable in the local WAL.
    pub wal_local_durable_seq: u64,
    /// Highest sequence confirmed durable in cloud storage.
    pub wal_cloud_durable_seq: u64,
}

/// Order of committed shared metadata publications, independent of WAL and journal ids.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct SharedGenerationId(u64);

impl SharedGenerationId {
    /// No shared generation has authorized retirement yet.
    pub const NONE: Self = Self(0);
    /// The first committed metadata publication.
    pub const FIRST: Self = Self(1);

    /// A nonzero committed publication ordinal.
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub const fn new(value: u64) -> Option<Self> {
        if value == 0 {
            None
        } else {
            Some(Self(value))
        }
    }

    /// Encoded ordinal.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The next ordinal, refusing exhaustion instead of wrapping.
    #[must_use]
    pub const fn checked_next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }
}

/// Logical operation associated with a versioned key.
///
/// The discriminants are part of the persisted SST and WAL-compatible state
/// representation, so this shared type owns them below either codec.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryType {
    Put = 0,
    Insert = 1,
    Delete = 2,
    // Reserved on-disk discriminant. Writers and readers reject it (#404), so
    // only tests construct it.
    #[cfg_attr(not(feature = "internal-testing"), allow(dead_code))]
    Merge = 3,
}

impl fmt::Display for EntryType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", *self as u8)
    }
}

impl TryFrom<u8> for EntryType {
    type Error = MidgeError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Put),
            1 => Ok(Self::Insert),
            2 => Ok(Self::Delete),
            // Writers never emit Merge (lsm-spec sst.md 3.2) and no read path
            // knows how to resolve an operand, so surfacing it as a value would
            // silently return a merge operand as a complete Put. Fail closed.
            3 => Err(MidgeError::CompatibilityError(
                "SST entry type 3 (Merge) is not supported".to_string(),
            )),
            _ => Err(MidgeError::Corruption(format!(
                "Invalid entry_type: {value}"
            ))),
        }
    }
}

/// Range tombstone for covering key ranges.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeTombstone {
    pub start: Vec<u8>,
    pub end: Vec<u8>,
    pub seq: u64,
}

impl RangeTombstone {
    #[must_use]
    pub fn new(start: Vec<u8>, end: Vec<u8>, seq: u64) -> Self {
        Self { start, end, seq }
    }

    /// Whether this tombstone is visible at `snapshot_seq` (`u64::MAX` reads
    /// the latest state).
    #[must_use]
    pub fn visible_at(&self, snapshot_seq: u64) -> bool {
        snapshot_seq == u64::MAX || self.seq <= snapshot_seq
    }

    /// Check whether a key lies in the half-open tombstone range.
    #[must_use]
    pub fn covers(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice() && key < self.end.as_slice()
    }
}

/// Snapshot-visible state for one versioned key.
#[derive(Debug, Clone, PartialEq)]
pub enum KeyState {
    Absent,
    Tombstone(u64),
    Value(Bytes, u64, Option<u64>, EntryType),
}

/// Persisted content at one sequence, independent of its source. Put and
/// Insert have the same logical value identity; TTL metadata is part of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionContent<'a> {
    pub is_tombstone: bool,
    pub value: Option<&'a [u8]>,
    pub expiration: Option<u64>,
}

impl<'a> VersionContent<'a> {
    pub fn from_state(state: &'a KeyState) -> Option<Self> {
        match state {
            KeyState::Absent => None,
            KeyState::Tombstone(_) => Some(Self {
                is_tombstone: true,
                value: None,
                expiration: None,
            }),
            KeyState::Value(value, _, expiration, _) => Some(Self {
                is_tombstone: false,
                value: Some(value.as_ref()),
                expiration: *expiration,
            }),
        }
    }
}

/// Conflicting contents for the same sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SequenceConflict;

/// Identical copies are valid; differing content at one sequence is corrupt.
pub fn resolve_same_sequence(
    existing: VersionContent<'_>,
    candidate: VersionContent<'_>,
) -> Result<(), SequenceConflict> {
    if existing == candidate {
        Ok(())
    } else {
        Err(SequenceConflict)
    }
}

impl fmt::Display for KeyState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Absent => write!(f, "Absent"),
            Self::Tombstone(seq) => write!(f, "Tombstone(seq={seq})"),
            Self::Value(_, seq, expiration, operation) => {
                write!(f, "Value(seq={seq}, exp={expiration:?}, op={operation})")
            }
        }
    }
}

/// Borrowed manifest proof fields for one persisted SST.
///
/// Metadata and runtime messages both construct this view while the SST
/// identity checker consumes it, so it belongs below either owner.
#[derive(Debug, Clone, Copy)]
pub struct ExpectedSst<'a> {
    pub name: &'a str,
    pub size_bytes: u64,
    pub content_crc32c: Option<u32>,
    pub smallest_key: Option<&'a [u8]>,
    pub largest_key: Option<&'a [u8]>,
    pub smallest_seq: Option<u64>,
    pub largest_seq: Option<u64>,
}

/// Conflict handling policy for read-write transaction commits.
///
/// This type is shared by the public API and the runtime so the engine does not
/// maintain a parallel internal conflict enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictPolicy {
    /// Preserve current behavior: overlapping writers resolve by commit order.
    LastWriteWins,
    /// Abort when a write-set key or covered range changed after the start snapshot.
    AbortOnWriteConflict,
}

/// Durability level for read-path frontier checks.
///
/// This enum is for internal runtime durability tracking. Write-time
/// durability decisions use `WriteOptions::DurabilityPolicy` instead.
#[cfg(any(test, feature = "internal-testing"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadDurability {
    /// Strict - fsync on every write.
    Strict,
}

/// Snapshot of read amplification metrics.
///
/// Provides visibility into read performance characteristics:
/// - How many SSTs are being touched per read
/// - L0 overlap patterns
/// - Budget violation rates
#[derive(Debug, Clone)]
pub struct ReadAmpMetricsSnapshot {
    /// Total point-read operations that completed without an error.
    ///
    /// Failed reads are excluded because their physical-work sample may be
    /// incomplete at the failure boundary.
    pub reads_total: u64,
    /// Total SSTs touched across successfully completed reads.
    pub ssts_touched_total: u64,
    /// Total L0 SSTs touched across successfully completed reads.
    pub l0_ssts_touched_total: u64,
    /// Total blocks read across successfully completed reads.
    pub blocks_read_total: u64,
    /// Average SSTs touched per successfully completed read.
    pub avg_ssts_per_read: f64,
    /// Average L0 SSTs touched per successfully completed read.
    pub avg_l0_ssts_per_read: f64,
    /// Average blocks read per successfully completed read.
    pub avg_blocks_per_read: f64,
    /// L0 overlap rate.
    pub l0_overlap_rate: f64,
    /// SST budget violation rate.
    pub sst_budget_violation_rate: f64,
    /// Block budget violation rate.
    pub block_budget_violation_rate: f64,
}

/// Snapshot of startup recovery metrics.
#[derive(Debug, Clone)]
pub struct RecoveryMetricsSnapshot {
    pub wal_recovery_records_replayed: u64,
    pub wal_recovery_bytes_replayed: u64,
    pub intent_log_replay_runs: u64,
    pub intent_log_entries_replayed: u64,
}

/// Limits and peak memory reservations for an open engine's cloud WAL recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct CloudWalRecoveryMemorySnapshot {
    pub allowance_bytes: usize,
    pub read_window_bytes: usize,
    pub max_frame_bytes: usize,
    pub max_pending_transaction_bytes: usize,
    /// Bytes reserved for buffering a transaction until its commit is verified.
    pub pending_transaction_buffer_bytes: usize,
    pub max_memtable_encoded_bytes: usize,
    pub target_memtable_encoded_bytes: usize,
    pub checkpoint_workspace_bytes: usize,
    pub peak_accounted_bytes: usize,
}

/// Exact phase accounting for successful pipelined local Strict WAL syncs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct WalSyncPhaseMetricsSnapshot {
    /// Number of barriers measured from submission until physical fsync
    /// service begins, excluding the physical fsync duration.
    pub writer_queue_count: u64,
    pub writer_queue_ns_total: u64,
    /// Number and total duration from physical completion until runtime
    /// receipt handling begins.
    pub receipt_delivery_count: u64,
    pub receipt_delivery_ns_total: u64,
    /// Number and total duration spent persisting strict sync ledger proofs.
    pub ledger_proof_count: u64,
    pub ledger_proof_ns_total: u64,
}

/// Per-operation latency distributions of one engine, as bucketed
/// percentiles. Every histogram is always on; each costs one relaxed atomic
/// increment per record.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct RuntimeLatencySummaries {
    /// `WriteOptions::sync()` commits, from `commit()` entry to return.
    pub commit_sync: crate::common::LatencySummary,
    /// `WriteOptions::buffered()` and `WriteOptions::cloud_buffered()` commits.
    pub commit_buffered: crate::common::LatencySummary,
    /// `WriteOptions::best_effort()` commits.
    pub commit_best_effort: crate::common::LatencySummary,
    /// `WriteOptions::cloud_async()` commits.
    pub commit_cloud_async: crate::common::LatencySummary,
    /// `WriteOptions::cloud_strict()` commits.
    pub commit_cloud_strict: crate::common::LatencySummary,
    /// `Transaction::get`, write set and snapshot included. Sampled: one read
    /// in sixteen per thread is timed, so `count` is the sample count, not the
    /// read count; the percentiles describe the whole population.
    pub point_read: crate::common::LatencySummary,
    /// Whole scans, from `Transaction::scan` to the iterator's drop.
    pub scan: crate::common::LatencySummary,
    /// Flushes, from memtable freeze to local manifest publication.
    pub flush: crate::common::LatencySummary,
    /// Compactions, from worker start to manifest publication.
    pub compaction: crate::common::LatencySummary,
    /// Logical WAL sync waits as seen by the runtime, one per barrier.
    pub wal_fsync: crate::common::LatencySummary,
    /// Cloud WAL segment uploads that completed.
    pub cloud_wal_upload: crate::common::LatencySummary,
    /// Cloud metadata mirrors against a provider, successful or not.
    pub cloud_metadata_mirror: crate::common::LatencySummary,
}

/// Stable operator-facing snapshot of runtime metrics.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct RuntimeMetricsSnapshot {
    /// Staged local or private cache ROOT file sync attempts, including failures.
    pub wal_root_file_sync_attempts: u64,
    /// Successful ROOT file syncs for all selections, including catalog changes.
    pub wal_root_file_syncs: u64,
    /// Parent directory sync attempts following ROOT replacement.
    pub wal_root_directory_sync_attempts: u64,
    /// Successful directory syncs following ROOT replacement.
    pub wal_root_directory_syncs: u64,
    /// Completed writer barriers plus successful ROOT file and directory
    /// syncs. Excludes segment initialization and other filesystem syncs.
    pub wal_accounted_syncs: u64,
    /// Caller time spent in admission slowdown before submission.
    pub write_slowdown_ns_total: u64,
    /// Submissions which entered caller-side slowdown.
    pub write_slowdown_count: u64,
    /// Encoded background bytes admitted through the shared rate limiter.
    pub background_rate_limited_bytes: u64,
    /// Estimated excess bytes assigned to compactable levels.
    pub estimated_pending_compaction_bytes: u64,
    pub health: EngineHealth,
    pub current_sequence: u64,
    pub active_memtables: usize,
    pub immutable_memtables: usize,
    pub total_memtable_bytes: usize,
    /// Flushed or dropped generations still held by runtime readers.
    pub retired_memtable_bytes: usize,
    /// Current and peak engine-owned reservations under the configured ceiling.
    pub memory_budget: Option<EngineMemorySnapshot>,
    pub memtable_size_limit: usize,
    pub memtable_flush_threshold: usize,
    pub max_memtable_wal_segment_gap: u64,
    pub write_stalled: bool,
    pub wal_current_segment_id: u64,
    pub wal_pending_writes: usize,
    pub wal_last_synced_seq: u64,
    pub wal_local_durable_seq: u64,
    pub wal_cloud_durable_seq: u64,
    pub compacting_ssts: usize,
    pub active_compactions: usize,
    pub pending_cloud_uploads: usize,
    pub active_snapshots: usize,
    pub pinned_ssts: usize,
    pub oldest_snapshot_age_seconds: u64,
    /// Durable local flush boundary per family; `None` identifies a dropped family.
    /// This is not shared cloud publication or WAL acknowledgement progress.
    pub manifest_flush_frontiers: std::collections::BTreeMap<ColumnFamilyId, Option<u64>>,
    pub sst_count: usize,
    pub sst_bytes: u64,
    pub salvage_mode_opens: u64,
    pub no_space_events: u64,
    pub compactions_run: u64,
    pub compaction_bytes_rewritten: u64,
    pub compaction_failures: u64,
    pub obsolete_file_backlog: usize,
    pub write_stalls_total: u64,
    pub write_stalls_memory_total: u64,
    pub write_stalls_compaction_total: u64,
    pub write_stalls_cloud_total: u64,
    pub write_stalls_no_space_total: u64,
    pub write_conflicts_total: u64,
    pub write_conflicts_point_total: u64,
    pub write_conflicts_range_total: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub wal_append_count: u64,
    pub wal_flush_count: u64,
    pub wal_fsync_count: u64,
    pub wal_append_ns_total: u64,
    /// WAL nested encoding and frame construction time across this engine.
    pub wal_encode_ns_total: u64,
    /// Writer append service time, including file-handle checks and segment digest updates.
    pub wal_write_syscall_ns_total: u64,
    /// Event-loop wall service time spent in write coalescing/admission handlers.
    pub event_loop_write_service_ns_total: u64,
    pub wal_fsync_ns_total: u64,
    /// Maximum latency of one physical WAL fsync.
    pub wal_fsync_ns_max: u64,
    /// Exact phase accounting for successful pipelined local Strict WAL syncs.
    pub wal_sync_phases: WalSyncPhaseMetricsSnapshot,
    /// Per-operation latency distributions for this engine.
    pub latency: RuntimeLatencySummaries,
    /// Durability waiters completed through keyed fan-out events.
    pub durability_waiters_fanned_out_total: u64,
    /// Runtime requests whose caller stopped waiting before a response arrived.
    ///
    /// Pairs with `late_runtime_responses_total` for aggregate diagnosis of
    /// ambiguous `MidgeError::Timeout` behavior. The process-wide totals cannot
    /// identify the outcome of an individual request.
    pub abandoned_runtime_requests_total: u64,
    /// Runtime responses that arrived with no caller waiting for them.
    ///
    /// Includes successful and error responses for every request kind, so this
    /// process-wide total cannot identify whether one timed-out mutation took
    /// effect.
    pub late_runtime_responses_total: u64,
    /// SST data blocks skipped after a definite bloom-filter rejection.
    pub sst_bloom_rejects_total: u64,
    /// Persisted SST block bloom filters consulted by point reads.
    pub sst_bloom_checks_total: u64,
    /// Checksummed SST data blocks read through the point/range read path.
    pub sst_data_blocks_read_total: u64,
    /// Immutable flushes waiting for an available worker. Gauge.
    pub flush_queue_depth: usize,
    /// Whether any immutable flush is building, built, or publishing. Gauge (zero or one).
    pub flush_inflight: usize,
    /// Immutable memtable generations enqueued since runtime startup. Counter.
    pub flush_enqueued_total: u64,
    pub flush_build_count: u64,
    pub flush_build_ns_total: u64,
    pub flush_build_ns_max: u64,
    pub flush_publish_count: u64,
    pub flush_publish_ns_total: u64,
    pub flush_publish_ns_max: u64,
    /// Verified flush publication phases first parked behind another local
    /// publication owner. Re-polls and capture-memory waits are excluded.
    pub flush_publication_deferred_by_gate: u64,
    pub flush_failures_total: u64,
    pub flush_retries_total: u64,
    pub write_stall_ns_total: u64,
    pub write_stall_ns_max: u64,
    /// Elapsed nanoseconds in the currently active stall, or zero. Gauge.
    pub write_stall_active_ns: u64,
    pub cloud_async_wal_segments_sealed: u64,
    /// Bounded remote orphan discovery attempts, including deferred work.
    pub cloud_orphan_list_attempts: u64,
    pub cloud_orphan_probes: u64,
    pub cloud_orphan_delete_attempts: u64,
    pub cloud_orphan_retained: u64,
    pub cloud_orphan_inventory_unavailable: u64,
    pub cloud_async_wal_bytes_sealed: u64,
    pub cloud_async_wal_seal_latency_us: u64,
    pub cloud_async_wal_uploads_started: u64,
    pub cloud_async_wal_uploads_completed: u64,
    pub cloud_async_wal_uploads_failed: u64,
    pub cloud_async_wal_upload_latency_us: u64,
    pub cloud_async_wal_ack_latency_us: u64,
    pub hybrid_max_local_bytes: u64,
    pub hybrid_total_committed_bytes: u64,
    pub hybrid_free_bytes: u64,
    pub hybrid_usage_percent: u32,
    pub hybrid_pending_evictions: usize,
    /// Local disk charges and observed admission blocks; absent outside hybrid storage.
    pub local_storage: Option<HybridStorageBudgetSnapshot>,
    /// Submitted range requests from this engine's runtime SST readers.
    /// Excludes HEAD requests, startup recovery, and WAL maintenance.
    pub remote_range_requests_total: u64,
    /// Provider payload bytes returned to runtime SST readers, including short
    /// responses subsequently rejected during validation.
    pub remote_range_bytes_total: u64,
    /// Failed runtime SST range requests, including caller-observed timeouts.
    pub remote_range_failures_total: u64,
    /// Aggregate caller-observed runtime SST range latency in nanoseconds.
    pub remote_range_latency_ns_total: u64,
    /// Maximum caller-observed runtime SST range latency in nanoseconds.
    pub remote_range_latency_ns_max: u64,
    pub wal_recovery_records_replayed: u64,
    pub wal_recovery_bytes_replayed: u64,
    pub intent_log_replay_runs: u64,
    pub intent_log_entries_replayed: u64,
}

/// Byte reservations observed by an engine's memory ledger.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct EngineMemorySnapshot {
    pub limit_bytes: usize,
    pub used_bytes: usize,
    pub peak_bytes: usize,
    pub foreground_bytes: usize,
    pub transaction_bytes: usize,
    pub compaction_bytes: usize,
    pub read_bytes: usize,
    pub wal_bytes: usize,
    pub flush_bytes: usize,
    pub memtable_bytes: usize,
}

/// Active snapshot pin observed by the runtime.
#[derive(Debug, Clone, serde::Serialize)]
pub struct SnapshotPinSnapshot {
    pub snapshot_id: u64,
    pub sequence: u64,
    pub age_seconds: u64,
    pub ref_count: usize,
}

/// Single SST entry in a storage layout report.
#[derive(Debug, Clone, serde::Serialize)]
pub struct StorageFileLayout {
    pub name: String,
    pub level: u32,
    pub cf_id: ColumnFamilyId,
    pub size_bytes: u64,
    pub smallest_key: Option<Vec<u8>>,
    pub largest_key: Option<Vec<u8>>,
    pub smallest_seq: Option<u64>,
    pub largest_seq: Option<u64>,
}

/// Per-level storage layout summary.
#[derive(Debug, Clone, serde::Serialize)]
pub struct StorageLayoutLevel {
    pub level: u32,
    pub file_count: usize,
    pub total_bytes: u64,
    pub files: Vec<StorageFileLayout>,
}

/// Stable operator-facing snapshot of on-disk layout and pinned state.
#[derive(Debug, Clone, serde::Serialize)]
pub struct StorageLayoutSnapshot {
    pub health: EngineHealth,
    pub levels: Vec<StorageLayoutLevel>,
    pub active_snapshots: Vec<SnapshotPinSnapshot>,
    pub compacting_ssts: Vec<String>,
    pub obsolete_files: Vec<String>,
}

/// Non-mutating verification report for a storage directory.
#[derive(Debug, Clone, serde::Serialize)]
pub struct StorageVerificationReport {
    /// Highest durable manifest edit represented by the verified layout.
    pub manifest_epoch: u64,
    pub manifest_files_verified: usize,
    pub sst_files_verified: usize,
    /// Physical SST bytes plus decoded WAL payload bytes verified.
    pub bytes_verified: u64,
    /// Checksummed SST data blocks read and decoded.
    pub data_blocks_verified: u64,
    /// Highest sequence observed in the verified WAL, if it contained records.
    pub wal_boundary: Option<u64>,
    pub wal_recovery_records_replayed: u64,
    pub wal_recovery_bytes_replayed: u64,
    pub intent_entries_loaded: usize,
    /// Whether the storage covered by this pass is configured as authoritative
    /// rather than a cloud cache. Path-only CLI verification has no provider
    /// configuration and assumes the supplied path is a local-mode database;
    /// it cannot detect a cloud cache or establish remote-object authority.
    pub authoritative: bool,
    pub health: EngineHealth,
}

// ---------------------------------------------------------------------------
// Local storage budget DTOs (filled by storage::hybrid)
// ---------------------------------------------------------------------------

/// The local operation whose admission most recently failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(usize)]
pub enum StorageAdmissionKind {
    Wal,
    TransactionSpill,
    Flush,
    Compaction,
    FlushHeadroom,
    StartupResidue,
}

/// Why a local operation could not reserve its working space.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageAdmissionReason {
    LocalCapacity,
    CloudUpload,
    Compaction,
}

/// Oldest rejected admission class that has not subsequently succeeded.
///
/// This records observed admission failures, not a queue of caller requests.
/// A caller can retry or abandon its operation; successful admission of the
/// same class clears its observation without hiding failures of other classes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct StorageAdmissionBlock {
    pub operation: StorageAdmissionKind,
    pub reason: StorageAdmissionReason,
    pub requested_bytes: u64,
    pub free_bytes_at_rejection: u64,
    pub age_millis: u64,
    pub attempts: u64,
}

/// Non-overlapping charges in the local disk reservation ledger.
#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub struct LocalStorageUsage {
    pub wal_bytes: u64,
    pub transaction_spill_bytes: u64,
    pub resident_sst_bytes: u64,
    pub startup_residue_bytes: u64,
    pub flush_staging_reserved_bytes: u64,
    pub flush_headroom_reserved_bytes: u64,
    pub compaction_staging_reserved_bytes: u64,
    pub wal_headroom_reserved_bytes: u64,
    /// Outstanding flush/compaction reservations, excluding reusable headroom.
    /// Includes retained allowances whose scratch cleanup remains unverified.
    pub reservations: usize,
}

/// Local working-storage budget of a hybrid (cloud-backed) engine.
#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub struct HybridStorageBudgetSnapshot {
    pub max_local_bytes: u64,
    pub total_committed_bytes: u64,
    pub free_bytes: u64,
    pub usage_percent: u32,
    pub pending_evictions: usize,
    pub usage: LocalStorageUsage,
    pub blocked_admission: Option<StorageAdmissionBlock>,
    pub admission_rejections_total: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_preserve_entry_type_wire_tags_given_unsupported_merge() {
        // Arrange
        let unsupported_merge_tag = 3;

        // Act
        let decoded_put = EntryType::try_from(0);
        let decoded_insert = EntryType::try_from(1);
        let decoded_delete = EntryType::try_from(2);
        let rejected_merge = EntryType::try_from(unsupported_merge_tag);

        // Assert
        assert_eq!(EntryType::Put as u8, 0);
        assert_eq!(EntryType::Insert as u8, 1);
        assert_eq!(EntryType::Delete as u8, 2);
        assert_eq!(EntryType::Merge as u8, 3);
        assert!(matches!(decoded_put, Ok(EntryType::Put)));
        assert!(matches!(decoded_insert, Ok(EntryType::Insert)));
        assert!(matches!(decoded_delete, Ok(EntryType::Delete)));
        assert!(matches!(
            rejected_merge,
            Err(MidgeError::CompatibilityError(message))
                if message == "SST entry type 3 (Merge) is not supported"
        ));
    }

    #[test]
    fn should_preserve_half_open_ranges_when_rendering_snapshot_state() {
        // Arrange
        let tombstone = RangeTombstone::new(b"alpha".to_vec(), b"omega".to_vec(), 7);
        let state = KeyState::Value(Bytes::from_static(b"value"), 9, Some(11), EntryType::Insert);

        // Act
        let rendered = state.to_string();

        // Assert
        assert!(tombstone.covers(b"alpha"));
        assert!(tombstone.covers(b"middle"));
        assert!(!tombstone.covers(b"omega"));
        assert_eq!(rendered, "Value(seq=9, exp=Some(11), op=1)");
    }
}
