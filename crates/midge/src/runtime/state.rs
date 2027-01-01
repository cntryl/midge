//! Runtime state - centralized mutable state owned by the runtime
//!
//! All engine state that can change at runtime lives here.
//! Actors read from and propose updates to this state.

use crate::diagnostics::RuntimeDiagnostics;
use crate::runtime::snapshot_pins::SnapshotPinRegistry;
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_durability::metadata::Manifest;
use cntryl_midge_table::memtable::SkipListMemtable;

use std::collections::{HashMap, HashSet};
#[cfg(test)]
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cntryl_midge_core::io::traits::Fs;

mod accounting;
mod flush;
mod manifest;
mod recovery;
mod selected_startup;
mod selected_wal;
mod snapshots;
mod unlogged;

pub(crate) use accounting::FlushPublicationAccounting;

/// Local recovery owns its filesystem and derives its epoch from the claim.
pub(crate) struct LocalStartup<'a> {
    pub db_path: &'a std::path::Path,
    pub fs: Arc<dyn Fs>,
    pub owner: [u8; 16],
    pub memory: &'a cntryl_midge_core::common::resource_budget::ResourceBudget,
    pub timeout: Duration,
}

pub(crate) struct CloudStartup<'a> {
    pub db_path: &'a std::path::Path,
    pub fs: Arc<dyn Fs>,
    pub writer: cntryl_midge_durability::selection::remote::Writer,
    pub cache: cntryl_midge_durability::selection::local::CacheJournal,
    pub replay: cntryl_midge_durability::selection::RecoveredWal,
    pub memory: &'a super::memory::EngineMemory,
    pub timeout: Duration,
    pub deadline: cntryl_midge_core::common::OperationDeadline,
}

const MAX_RECENT_DELETE_RANGES: usize = 4096;
#[derive(Debug, Clone)]
pub struct RecentDeleteRange {
    pub cf_id: cntryl_midge_core::types::ColumnFamilyId,
    pub start_key: Vec<u8>,
    pub end_key: Vec<u8>,
    pub sequence: u64,
}

const INITIAL_FLUSH_RETRY_BACKOFF: Duration = Duration::from_millis(10);
/// Most time between attempts of a cloud flush that keeps failing. Each attempt
/// uploads its files again and can leave them in the bucket.
const MAX_FLUSH_RETRY_BACKOFF: Duration = Duration::from_secs(30);
/// Most time between attempts of a local flush, or while a caller waits.
const PROMPT_FLUSH_RETRY_BACKOFF: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ImmutableFlushPhase {
    Queued,
    Building,
    Publishing,
    RetryPending,
    Failed,
}

#[derive(Clone)]
pub(crate) struct ImmutableFlush {
    pub flush_id: u64,
    /// When the memtable was frozen; the flush latency histogram measures
    /// from here to local manifest publication.
    pub started_at: Instant,
    pub(crate) accounting: FlushPublicationAccounting,
    /// The `midge.flush` span: opened at freeze, closed when the flush is
    /// retired, linked to the caller whose work triggered it.
    pub span: tracing::Span,
    pub writer_epoch: u64,
    /// Earliest WAL segment that can contain this generation's records.
    /// Missing provenance must veto retirement until the generation publishes.
    pub memtable: Arc<SkipListMemtable>,
    /// A completed local candidate, still owned by this frozen generation
    /// after a definite failure to publish its prepare record.
    pub local_output: Option<Arc<cntryl_midge_durability::selection::table::BuiltFlush>>,
    pub sequence: u64,
    /// Commits in `memtable` that only this flush can make durable.
    unlogged: Arc<unlogged::UnloggedCommits>,
    pub phase: ImmutableFlushPhase,
    pub permanent_error: Option<Arc<MidgeError>>,
    pub waiting_for_staging: Option<u64>,
    pub failures: u32,
    pub retry: crate::runtime::retry_schedule::RetrySchedule,
}

/// A selected worker starts publishing immediately after staging. Expose the
/// finished build even while its publication is blocked on storage.
#[derive(Clone, Debug, Default)]
pub(crate) struct FlushBuildMetrics(Arc<parking_lot::Mutex<BuildTotals>>);

#[derive(Clone, Copy, Debug, Default)]
struct BuildTotals {
    count: u64,
    total_ns: u64,
    max_ns: u64,
}

impl FlushBuildMetrics {
    pub(crate) fn record(&self, elapsed_ns: u64) {
        let mut totals = self.0.lock();
        totals.count = totals.count.saturating_add(1);
        totals.total_ns = totals.total_ns.saturating_add(elapsed_ns);
        totals.max_ns = totals.max_ns.max(elapsed_ns);
    }
}

#[derive(Debug, Default)]
pub(crate) struct FlushRuntimeMetrics {
    pub enqueued_total: u64,
    pub builds: FlushBuildMetrics,
    pub publish_count: u64,
    pub publish_ns_total: u64,
    pub publish_ns_max: u64,
    pub publication_deferred_by_gate: u64,
    pub failures_total: u64,
    pub retries_total: u64,
    pub write_stall_ns_total: u64,
    pub write_stall_ns_max: u64,
    pub write_stall_started_at: Option<Instant>,
    /// Most recent operation that can trigger a flush of each active family,
    /// kept without its span so that the span still closes.
    #[cfg(feature = "otel")]
    callers: HashMap<u32, cntryl_midge_core::telemetry::CallerSpan>,
    /// The open `midge.write.stall` span and its reason, while stalled.
    pub write_stall_span: Option<(
        tracing::Span,
        cntryl_midge_core::telemetry::names::StallReason,
    )>,
}

impl FlushRuntimeMetrics {
    pub(crate) fn record_publish(&mut self, elapsed_ns: u64) {
        self.publish_count = self.publish_count.saturating_add(1);
        self.publish_ns_total = self.publish_ns_total.saturating_add(elapsed_ns);
        self.publish_ns_max = self.publish_ns_max.max(elapsed_ns);
    }

    #[cfg(feature = "otel")]
    fn note_caller(&mut self, caller: cntryl_midge_core::telemetry::CallerSpan) {
        if let Some(cf_id) = caller.family() {
            if caller.is_captured() {
                self.callers.insert(cf_id, caller.upload_origin());
            } else {
                self.callers.remove(&cf_id);
            }
        }
        // Release the span now, so that it closes.
        drop(caller);
    }

    #[cfg(feature = "otel")]
    pub(crate) fn clear_caller(&mut self, cf_id: u32) {
        self.callers.remove(&cf_id);
    }
}

impl RuntimeState {
    #[cfg(feature = "otel")]
    pub(crate) fn note_flush_caller(&mut self, caller: cntryl_midge_core::telemetry::CallerSpan) {
        if !self.is_memory_mode() {
            self.flush_metrics.note_caller(caller);
        }
    }
}

/// Column family state
pub struct ColumnFamilyState {
    pub memtable: Arc<SkipListMemtable>,
    /// Last mutation visible to this runtime. Validation receipts never survive a restart.
    pub(crate) applied_revision: u64,
    /// History at or below this sequence was dropped from the memtable, so a
    /// transaction that started before it can no longer be checked.
    pub(crate) reclaimed_floor: u64,
    /// Immutable memtables waiting to be flushed
    pub immutable_memtables: Vec<Arc<SkipListMemtable>>,
    /// Publication state for each immutable created by the flush actor.
    ///
    /// `immutable_memtables` remains the read-path view; this queue owns the
    /// stable flush identity and retry lifecycle for those same `Arc`s.
    pub(crate) immutable_flushes: Vec<ImmutableFlush>,
    /// Segment baseline for flush aging. Recovery discounts unused grants,
    /// so this is not a physical segment reference.
    pub active_memtable_started_in_segment: u64,
    /// `WalState::appended_bytes` when the active memtable first became
    /// non-empty; set with `active_memtable_started_in_segment`.
    pub(crate) active_memtable_started_at_wal_bytes: u64,
    /// Commit sequence of a durably logged unit that reached the active
    /// memtable only in part. Freezing that memtable would publish a flush
    /// frontier at or past the commit, and restart would then skip the unit
    /// as flushed, so the family refuses to freeze until restart replays it.
    partially_applied_commit: Option<u64>,
    /// Commits in the active memtable that skipped the WAL.
    unlogged: unlogged::UnloggedCommits,
}

impl ColumnFamilyState {
    pub fn new(_id: u32, _name: String) -> Self {
        Self::with_memtable(SkipListMemtable::new())
    }

    pub(crate) fn in_memory() -> Self {
        Self::with_memtable(SkipListMemtable::with_version_reclamation())
    }

    fn with_memtable(memtable: SkipListMemtable) -> Self {
        Self {
            memtable: Arc::new(memtable),
            applied_revision: 0,
            reclaimed_floor: 0,
            immutable_memtables: Vec::new(),
            immutable_flushes: Vec::new(),
            active_memtable_started_in_segment: 1,
            active_memtable_started_at_wal_bytes: 0,
            partially_applied_commit: None,
            unlogged: unlogged::UnloggedCommits::default(),
        }
    }

    /// Record that the unit committed at `commit_seq` reached the active
    /// memtable only in part.
    pub(crate) fn mark_partially_applied(&mut self, commit_seq: u64) {
        self.partially_applied_commit.get_or_insert(commit_seq);
    }

    /// Commit sequence of a unit the active memtable holds only in part.
    pub(crate) fn partially_applied_commit(&self) -> Option<u64> {
        self.partially_applied_commit
    }
}

/// WAL state
#[derive(Default)]
pub struct WalState {
    /// Pending writes waiting for sync
    pub pending_writes: usize,
    /// Synced, locally durable and cloud durable sequences; they only move
    /// forward outside recovery.
    pub frontiers: crate::runtime::frontiers::WalFrontiers,
    /// WAL bytes appended by this process, across segments. In memory only:
    /// it measures how much local WAL a family's memtable pins (#552).
    pub(crate) appended_bytes: u64,
    /// Active prefix confirmed by the journal worker. Memory mode has none.
    pub(crate) selected: Option<cntryl_midge_durability::wal::traits::SelectedWalPrefix>,
    /// The next segment while a seal is in flight. Appends already go there,
    /// and `selected` still names the segment being sealed.
    appending: Option<u64>,
    /// The cloud upload was failing when the loop last looked.
    uploads_retrying: bool,
    journal: Option<Box<selected_wal::SelectedJournal>>,
}

impl WalState {
    /// The segment the WAL writer appends to. An in-memory WAL has one.
    pub(crate) fn open_segment(&self) -> u64 {
        self.appending
            .or(self.selected.map(|prefix| prefix.segment_id))
            .unwrap_or(1)
    }

    /// Send appends to the next segment before its seal is selected.
    pub(crate) fn begin_segment_switch(&mut self) {
        self.appending = Some(self.next_segment_id());
    }

    /// The selection names the segment that appends go to again.
    pub(crate) fn finish_segment_switch(&mut self) {
        self.appending = None;
    }

    pub(crate) fn next_segment_id(&self) -> u64 {
        self.open_segment().saturating_add(1)
    }
}

/// Compaction state
#[derive(Default)]
pub struct CompactionState {
    /// SSTs currently being compacted (locked from other compactions)
    pub compacting_ssts: Vec<String>,
}

/// Snapshot pinning state
///
/// Tracks active snapshots to prevent SST garbage collection
/// while snapshots are reading from those SSTs.
#[derive(Default)]
pub struct SnapshotState {
    /// Maximum time to hold a snapshot (1 hour by default)
    pub max_snapshot_lifetime: std::time::Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FlushReason {
    PendingImmutable,
    SizeThreshold,
    /// An active memtable started too many WAL segments ago (cloud).
    WalSegmentGap,
    /// An active memtable pins too many local WAL bytes (local).
    WalBytesGap,
}

/// Which rule, if any, flushes an active memtable that no size threshold
/// will flush soon.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EventualFlush {
    /// Only size thresholds and pending retries (tests).
    #[cfg(test)]
    Disabled,
    /// Cloud: bounds the WAL catalog by segment count.
    SegmentGap,
    /// Local: bounds retained WAL by bytes. Local segments are sealed only
    /// when a flush publishes, so a segment rule would let eventual flushes
    /// trigger one another; flushes append no WAL bytes (#552).
    WalBytes,
}

/// Local eventual flush: a family is flushed once this many memtable flush
/// triggers' worth of WAL has been appended since its memtable started.
pub(crate) const LOCAL_EVENTUAL_FLUSH_TRIGGER_MULTIPLE: u64 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FlushCandidate {
    pub cf_id: cntryl_midge_core::types::ColumnFamilyId,
    pub reason: FlushReason,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimePersistence {
    Memory,
    Durable,
}

impl RuntimePersistence {
    const fn is_memory(self) -> bool {
        matches!(self, Self::Memory)
    }

    const fn compaction_enabled(self) -> bool {
        matches!(self, Self::Durable)
    }
}

pub struct RuntimeMode {
    #[cfg(test)]
    pub read_only: bool,
    persistence: RuntimePersistence,
}

#[derive(Default)]
pub struct RecoveryStatus {
    pub persistence_anomaly_detected: bool,
    /// A local edit may have committed without a corresponding view.
    /// The event loop fences further writes until recovery selects it.
    pub ddl_authority_ambiguous: bool,
    /// A publication may have committed without its read view. Memory is then
    /// behind disk, and every later publication is refused until a reopen.
    pub metadata_behind: bool,
}

pub struct CompactionConfig {
    pub enabled: bool,
}

/// Runtime limits and policies observed by admission, flush, and compaction.
pub struct RuntimeLimits {
    pub memtable_size_limit: usize,
    pub memtable_flush_threshold: usize,
    /// Resident range tombstone bytes that make a memtable due for a flush.
    /// They become one block that a reader has to hold completely, so it must
    /// stay small beside the read memory for file metadata.
    pub(crate) range_tombstone_flush_threshold: usize,
    pub eventual_flush_segment_gap: u64,
    pub max_immutable_memtables: usize,
    pub(crate) l0_compaction_trigger: usize,
    pub compaction_config: CompactionConfig,
}

impl RuntimeLimits {
    fn for_persistence(persistence: RuntimePersistence) -> Self {
        Self {
            memtable_size_limit: 64 * 1024 * 1024,
            memtable_flush_threshold: 64 * 1024 * 1024,
            range_tombstone_flush_threshold: usize::MAX,
            eventual_flush_segment_gap: crate::runtime::CloudRuntimePolicy::default()
                .eventual_flush_segment_gap,
            max_immutable_memtables: crate::config::DEFAULT_MAX_IMMUTABLE_MEMTABLES,
            l0_compaction_trigger: crate::compaction::LeveledCompactionConfig::default()
                .l0_file_count_threshold,
            compaction_config: CompactionConfig {
                enabled: persistence.compaction_enabled(),
            },
        }
    }
}

/// Counters populated during startup recovery and intent replay.
#[derive(Default)]
pub struct RecoveryStats {
    pub wal_recovery_records_replayed: u64,
    pub wal_recovery_bytes_replayed: u64,
    pub intent_log_replay_runs: u64,
    pub intent_log_entries_replayed: u64,
}

/// The manifest and its derived SST read view share one invalidation owner.
pub struct ManifestRuntimeState {
    manifest: Manifest,
    selected_views: Option<snapshots::SelectedViews>,
    read_views: std::cell::RefCell<crate::runtime::sst_read_view::SstReadViewCache>,
}

pub(crate) struct PreparedRuntimeManifestEdit<'a> {
    prepared: cntryl_midge_durability::metadata::manifest::PreparedManifestEdit<'a>,
    read_views: &'a mut crate::runtime::sst_read_view::SstReadViewCache,
    changes_files: bool,
}

impl PreparedRuntimeManifestEdit<'_> {
    pub(crate) fn commit(self) {
        self.prepared.commit();
        if self.changes_files {
            self.read_views.invalidate();
        }
    }
}

impl ManifestRuntimeState {
    pub(crate) fn is_selected(&self) -> bool {
        self.selected_views.is_some()
    }

    pub fn new(manifest: Manifest) -> Self {
        Self {
            manifest,
            selected_views: None,
            read_views: std::cell::RefCell::new(
                crate::runtime::sst_read_view::SstReadViewCache::new(),
            ),
        }
    }

    #[cfg(test)]
    pub(crate) fn add_file(&mut self, file: cntryl_midge_durability::metadata::FileMeta) {
        assert!(
            self.selected_views.is_none(),
            "add selected files through the catalog"
        );
        self.read_views.get_mut().invalidate();
        self.manifest.add_file(file);
    }

    pub(crate) fn prepare_edit<'a>(
        &'a mut self,
        edit: &cntryl_midge_durability::metadata::ManifestEdit,
    ) -> MidgeResult<PreparedRuntimeManifestEdit<'a>> {
        fn changes_files(edit: &cntryl_midge_durability::metadata::ManifestEdit) -> bool {
            use cntryl_midge_durability::metadata::ManifestEdit;
            match edit {
                ManifestEdit::AddSst(_)
                | ManifestEdit::RemoveSst { .. }
                | ManifestEdit::ReclaimColumnFamily { .. } => true,
                ManifestEdit::Batch(edits) => edits.iter().any(changes_files),
                _ => false,
            }
        }
        if self.is_selected() {
            return Err(MidgeError::Fenced(
                "selected catalog requires an ordered edit".into(),
            ));
        }
        let changes_files = changes_files(edit);
        let prepared = self.manifest.prepare_edit(edit)?;
        Ok(PreparedRuntimeManifestEdit {
            prepared,
            read_views: self.read_views.get_mut(),
            changes_files,
        })
    }

    #[cfg(test)]
    pub(crate) fn apply_edit(
        &mut self,
        edit: &cntryl_midge_durability::metadata::ManifestEdit,
    ) -> MidgeResult<()> {
        self.prepare_edit(edit)?.commit();
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn test_mut(&mut self) -> &mut Manifest {
        self.read_views.get_mut().invalidate();
        &mut self.manifest
    }

    pub(crate) fn read_view_for(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> std::sync::Arc<crate::runtime::sst_read_view::SstReadView> {
        if let Some(views) = &self.selected_views {
            return views.view_for(cf_id);
        }
        self.read_views.borrow_mut().view_for(&self.manifest, cf_id)
    }
}

impl std::ops::Deref for ManifestRuntimeState {
    type Target = Manifest;

    fn deref(&self) -> &Self::Target {
        &self.manifest
    }
}

#[derive(Default)]
pub struct WritePressureState {
    pub(crate) admission: Arc<crate::runtime::write_admission::WriteAdmission>,
}

struct TransactionCoordination {
    next_id: u64,
    pending_started_at: Option<std::time::Instant>,
}

struct WalRecoveryState {
    column_families: HashMap<u32, ColumnFamilyState>,
    recovered_sequence: u64,
    records_replayed: u64,
    bytes_replayed: u64,
}

/// Centralized runtime state
///
/// This is the single source of truth for all mutable engine state.
/// The runtime owns this and actors propose updates via messages.
///
/// Important:
/// - This type does NOT handle per-request routing.
/// - Response routing is handled exclusively by `ResponseRouter`
///   (shared between `RuntimeHandle` and `EventLoop`).
pub struct RuntimeState {
    /// The configured database path. The runtime reaches storage only
    /// through `fs`; tests use this to place or inspect host files.
    #[cfg(test)]
    pub db_path: PathBuf,

    // === Sequence Numbers ===
    /// Highest allocated sequence, including prepared but unapplied units.
    pub sequence: u64,
    /// Highest completely applied transaction cut. Snapshot visibility never
    /// follows allocation ahead of this boundary.
    pub(crate) applied_sequence: u64,
    /// A failed effect left entries above the published cut. No family may
    /// advance that global cut until restart reconstructs whole WAL units.
    pub(crate) partial_apply_prefix: bool,
    transaction: TransactionCoordination,

    // === Column Families ===
    pub column_families: HashMap<u32, ColumnFamilyState>,

    // === Metadata ===
    pub manifest: ManifestRuntimeState,

    // Filesystem abstraction for all IO (never call std::fs directly)
    pub fs: std::sync::Arc<dyn Fs>,
    accounting: cntryl_midge_durability::metadata::accounting::Owner,
    accounting_medium: cntryl_midge_durability::metadata::accounting::Medium,
    /// Engine-scoped TTL clock with a process-local nondecreasing floor.
    pub(crate) ttl_clock: Arc<cntryl_midge_core::common::time::ObservedClock>,

    // === Subsystem State ===
    pub wal: WalState,
    pub compaction: CompactionState,
    pub snapshots: SnapshotState,
    pub snapshot_pins: Arc<SnapshotPinRegistry>,
    /// Per-runtime read-path counters. This follows the same ownership
    /// boundary as the snapshots, readers, and block cache it measures.
    pub diagnostics: Arc<RuntimeDiagnostics>,
    /// Recently committed range deletes for strict write-conflict checks.
    pub recent_delete_ranges: Vec<RecentDeleteRange>,

    // === Configuration ===
    pub limits: RuntimeLimits,
    pub mode: RuntimeMode,
    pub recovery: RecoveryStatus,

    pub write_pressure: WritePressureState,
    /// Total size of runtime-owned active and immutable memtables.
    pub total_memtable_bytes: usize,
    pub(crate) retired_memtables: cntryl_midge_core::common::resource_budget::ResourceBudget,
    pub(crate) memory: Option<super::memory::EngineMemory>,
    pub(crate) memtable_admission_blocked: bool,
    /// Next process-local flush identity. Flush identities are stable for the
    /// lifetime of an immutable and are never inferred from SST sequence state.
    pub(crate) next_flush_id: u64,
    pub(crate) writer_epoch: u64,
    pub(crate) flush_metrics: FlushRuntimeMetrics,

    pub recovery_stats: RecoveryStats,

    /// Number of active compaction jobs.
    pub active_compactions: std::sync::Arc<std::sync::atomic::AtomicUsize>,

    /// Manual compaction requests awaiting a completed worker or cloud turn.
    pub pending_compaction_waits:
        std::collections::BTreeMap<u64, cntryl_midge_core::common::OperationDeadline>,
}

struct RuntimeMetricsGauges {
    active_memtables: usize,
    immutable_memtables: usize,
    pinned_ssts: usize,
    oldest_snapshot_age_seconds: u64,
    sst_count: usize,
    sst_bytes: u64,
    obsolete_file_backlog: usize,
    flush_queue_depth: usize,
    flush_inflight: usize,
    write_stall_ns_total: u64,
    write_stall_ns_max: u64,
    write_stall_active_ns: u64,
}

impl RuntimeState {
    pub(crate) fn observed_time_millis(&self) -> u64 {
        self.ttl_clock.now_millis()
    }

    pub(crate) fn install_ttl_clock(
        &mut self,
        clock: Arc<cntryl_midge_core::common::time::ObservedClock>,
    ) {
        self.ttl_clock = clock;
    }
}

impl RuntimeState {
    pub fn health(&self) -> cntryl_midge_core::types::EngineHealth {
        let residue = self.storage_residue_assessment();
        crate::runtime::storage_residue::classify_engine_health(
            crate::runtime::storage_residue::HealthInputs {
                write_stalled: self.has_any_hard_write_stall(),
                persistence_anomaly_detected: self.persistence_anomaly_detected()
                    || self.wal.cloud_owner().is_some_and(
                        cntryl_midge_durability::selection::remote::CacheOwner::retrying_upload,
                    ),
                orphan_ssts: residue.unaccounted_ssts,
            },
        )
    }

    fn snapshot_retention_metrics(&self, now: Instant) -> (usize, u64) {
        let pinned_ssts = self.snapshot_pins.observed_pinned_sst_count();
        let oldest_snapshot_age_seconds = self.snapshot_pins.oldest_age_seconds(now).unwrap_or(0);
        (pinned_ssts, oldest_snapshot_age_seconds)
    }

    fn memtable_counts(&self) -> (usize, usize) {
        let active_memtables = self.column_families.len();
        let immutable_memtables = self
            .column_families
            .values()
            .map(|cf| cf.immutable_memtables.len())
            .sum();
        (active_memtables, immutable_memtables)
    }

    fn sst_totals(&self) -> (usize, u64) {
        (
            self.manifest.files.len(),
            self.manifest.files.iter().map(|file| file.size_bytes).sum(),
        )
    }

    pub fn runtime_metrics_snapshot(&self) -> cntryl_midge_core::types::RuntimeMetricsSnapshot {
        let now = Instant::now();
        let (pinned_ssts, oldest_snapshot_age_seconds) = self.snapshot_retention_metrics(now);
        let (active_memtables, immutable_memtables) = self.memtable_counts();
        let (sst_count, sst_bytes) = self.sst_totals();
        let residue = self.storage_residue_assessment();
        let read_path = self.diagnostics.snapshot();
        // This engine's own counters: no telemetry setup needed, and another
        // engine in the process never shows up here.
        let telemetry = self.diagnostics.counters();
        let (flush_queue_depth, flush_inflight) = self.flush_metrics_gauges();
        let write_stall_active_ns = self
            .flush_metrics
            .write_stall_started_at
            .map_or(0, |started| {
                u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
            });
        let gauges = RuntimeMetricsGauges {
            active_memtables,
            immutable_memtables,
            pinned_ssts,
            oldest_snapshot_age_seconds,
            sst_count,
            sst_bytes,
            obsolete_file_backlog: residue.orphan_ssts.len(),
            flush_queue_depth,
            flush_inflight,
            write_stall_ns_total: self
                .flush_metrics
                .write_stall_ns_total
                .saturating_add(write_stall_active_ns),
            write_stall_ns_max: self
                .flush_metrics
                .write_stall_ns_max
                .max(write_stall_active_ns),
            write_stall_active_ns,
        };

        self.assemble_runtime_metrics(&gauges, &telemetry, &read_path)
    }

    fn flush_metrics_gauges(&self) -> (usize, usize) {
        let flush_queue_depth = self
            .column_families
            .values()
            .flat_map(|cf| &cf.immutable_flushes)
            .filter(|flush| {
                matches!(
                    flush.phase,
                    ImmutableFlushPhase::Queued | ImmutableFlushPhase::RetryPending
                )
            })
            .count();
        let flush_inflight = usize::from(self.column_families.values().any(|cf| {
            cf.immutable_flushes.iter().any(|flush| {
                matches!(
                    flush.phase,
                    ImmutableFlushPhase::Building | ImmutableFlushPhase::Publishing
                )
            })
        }));
        (flush_queue_depth, flush_inflight)
    }

    fn assemble_runtime_metrics(
        &self,
        gauges: &RuntimeMetricsGauges,
        telemetry: &cntryl_midge_core::telemetry::metrics::MetricsSnapshot,
        read_path: &crate::diagnostics::ReadPathDiagnosticsSnapshot,
    ) -> cntryl_midge_core::types::RuntimeMetricsSnapshot {
        let root_syncs = self.wal.root_sync_counts();
        let admission = &self.write_pressure.admission;
        let builds = *self.flush_metrics.builds.0.lock();
        cntryl_midge_core::types::RuntimeMetricsSnapshot {
            wal_root_file_sync_attempts: root_syncs.file_attempts,
            wal_root_file_syncs: root_syncs.file_completed,
            wal_root_directory_sync_attempts: root_syncs.directory_attempts,
            wal_root_directory_syncs: root_syncs.directory_completed,
            wal_accounted_syncs: telemetry
                .wal_fsync_count
                .saturating_add(root_syncs.file_completed)
                .saturating_add(root_syncs.directory_completed),
            write_slowdown_ns_total: admission.slowdown_ns.load(Ordering::Relaxed),
            write_slowdown_count: admission.slowdown_count.load(Ordering::Relaxed),
            background_rate_limited_bytes: admission.limited_bytes.load(Ordering::Relaxed),
            estimated_pending_compaction_bytes: self.write_pressure.admission.pending_bytes(),
            health: self.health(),
            current_sequence: self.sequence,
            active_memtables: gauges.active_memtables,
            immutable_memtables: gauges.immutable_memtables,
            total_memtable_bytes: self.total_memtable_bytes,
            retired_memtable_bytes: self.retired_memtables.used(),
            memory_budget: self
                .memory
                .as_ref()
                .map(super::memory::EngineMemory::snapshot),
            memtable_size_limit: self.limits.memtable_size_limit,
            memtable_flush_threshold: self.limits.memtable_flush_threshold,
            max_memtable_wal_segment_gap: self.max_memtable_wal_segment_gap(),
            write_stalled: self.has_any_hard_write_stall(),
            wal_current_segment_id: self.wal.open_segment(),
            wal_pending_writes: self.wal.pending_writes,
            wal_last_synced_seq: self.wal.frontiers.last_synced(),
            wal_local_durable_seq: self.wal.frontiers.local_durable(),
            wal_cloud_durable_seq: self.wal.frontiers.cloud_durable(),
            compacting_ssts: self.compaction.compacting_ssts.len(),
            active_compactions: self.active_compactions.load(Ordering::SeqCst),
            active_snapshots: self.snapshot_pins.active_count(),
            pinned_ssts: gauges.pinned_ssts,
            oldest_snapshot_age_seconds: gauges.oldest_snapshot_age_seconds,
            sst_count: gauges.sst_count,
            sst_bytes: gauges.sst_bytes,
            manifest_flush_frontiers: self.manifest_flush_frontier_metrics(),
            no_space_events: telemetry.no_space_events,
            compactions_run: telemetry.compactions_run,
            compaction_bytes_rewritten: telemetry.compaction_bytes_rewritten,
            compaction_failures: telemetry.compaction_failures,
            obsolete_file_backlog: gauges.obsolete_file_backlog,
            write_stalls_total: telemetry.write_stalls,
            write_stalls_memory_total: telemetry.write_stalls_memory,
            write_stalls_compaction_total: telemetry.write_stalls_compaction,
            write_stalls_cloud_total: telemetry.write_stalls_cloud,
            write_stalls_no_space_total: telemetry.write_stalls_no_space,
            write_conflicts_total: telemetry.write_conflicts,
            write_conflicts_point_total: telemetry.write_conflicts_point,
            write_conflicts_range_total: telemetry.write_conflicts_range,
            flush_queue_depth: gauges.flush_queue_depth,
            flush_inflight: gauges.flush_inflight,
            flush_enqueued_total: self.flush_metrics.enqueued_total,
            flush_build_count: builds.count,
            flush_build_ns_total: builds.total_ns,
            flush_build_ns_max: builds.max_ns,
            flush_publish_count: self.flush_metrics.publish_count,
            flush_publish_ns_total: self.flush_metrics.publish_ns_total,
            flush_publish_ns_max: self.flush_metrics.publish_ns_max,
            flush_publication_deferred_by_gate: self.flush_metrics.publication_deferred_by_gate,
            flush_failures_total: self.flush_metrics.failures_total,
            flush_retries_total: self.flush_metrics.retries_total,
            write_stall_ns_total: gauges.write_stall_ns_total,
            write_stall_ns_max: gauges.write_stall_ns_max,
            write_stall_active_ns: gauges.write_stall_active_ns,
            cloud_async_wal_segments_sealed: telemetry.cloud_async_wal_segments_sealed,
            cloud_orphan_list_attempts: telemetry.cloud_orphan_list_attempts,
            cloud_orphan_probes: telemetry.cloud_orphan_probes,
            cloud_orphan_delete_attempts: telemetry.cloud_orphan_delete_attempts,
            cloud_orphan_retained: telemetry.cloud_orphan_retained,
            cloud_orphan_inventory_unavailable: telemetry.cloud_orphan_inventory_unavailable,
            cloud_async_wal_bytes_sealed: telemetry.cloud_async_wal_bytes_sealed,
            cloud_async_wal_seal_latency_us: telemetry.cloud_async_wal_seal_latency_us,
            cloud_async_wal_uploads_started: telemetry.cloud_async_wal_uploads_started,
            cloud_async_wal_uploads_completed: telemetry.cloud_async_wal_uploads_completed,
            cloud_async_wal_uploads_failed: telemetry.cloud_async_wal_uploads_failed,
            cloud_async_wal_upload_latency_us: telemetry.cloud_async_wal_upload_latency_us,
            cloud_async_wal_ack_latency_us: telemetry.cloud_async_wal_ack_latency_us,
            wal_recovery_records_replayed: self.recovery_stats.wal_recovery_records_replayed,
            wal_recovery_bytes_replayed: self.recovery_stats.wal_recovery_bytes_replayed,
            intent_log_replay_runs: self.recovery_stats.intent_log_replay_runs,
            intent_log_entries_replayed: self.recovery_stats.intent_log_entries_replayed,
            ..Self::io_runtime_metrics(telemetry, read_path)
        }
    }

    fn io_runtime_metrics(
        telemetry: &cntryl_midge_core::telemetry::metrics::MetricsSnapshot,
        read_path: &crate::diagnostics::ReadPathDiagnosticsSnapshot,
    ) -> cntryl_midge_core::types::RuntimeMetricsSnapshot {
        cntryl_midge_core::types::RuntimeMetricsSnapshot {
            cache_hits: read_path.sst_block_cache_hits,
            cache_misses: read_path.sst_block_cache_misses,
            wal_append_count: telemetry.wal_append_count,
            wal_flush_count: telemetry.wal_flush_count,
            wal_fsync_count: telemetry.wal_fsync_count,
            wal_append_ns_total: telemetry.wal_append_ns_total,
            wal_encode_ns_total: telemetry.wal_encode_ns_total,
            wal_write_syscall_ns_total: telemetry.wal_write_syscall_ns_total,
            event_loop_write_service_ns_total: telemetry.event_loop_write_service_ns_total,
            wal_fsync_ns_total: telemetry.wal_fsync_ns_total,
            wal_fsync_ns_max: telemetry.wal_fsync_ns_max,
            wal_sync_phases: telemetry.wal_sync_phases,
            latency: telemetry.latency,
            sst_bloom_rejects_total: read_path.bloom_rejects,
            sst_bloom_checks_total: read_path.bloom_checks,
            sst_data_blocks_read_total: read_path.data_blocks_read,
            ..Default::default()
        }
    }

    fn manifest_flush_frontier_metrics(
        &self,
    ) -> std::collections::BTreeMap<cntryl_midge_core::types::ColumnFamilyId, Option<u64>> {
        self.manifest
            .flush_frontiers()
            .iter()
            .map(|(id, frontier)| {
                let through = match frontier {
                    cntryl_midge_durability::metadata::FamilyFrontier::Live {
                        through_sequence,
                    } => Some(through_sequence),
                    cntryl_midge_durability::metadata::FamilyFrontier::Dropped => None,
                };
                (id, through)
            })
            .collect()
    }

    pub fn storage_layout_snapshot(&self) -> cntryl_midge_core::types::StorageLayoutSnapshot {
        let mut levels = std::collections::BTreeMap::<
            u32,
            Vec<cntryl_midge_core::types::StorageFileLayout>,
        >::new();
        for file in &self.manifest.files {
            levels.entry(file.level).or_default().push(
                cntryl_midge_core::types::StorageFileLayout {
                    name: file.name.clone(),
                    level: file.level,
                    cf_id: file.cf_id,
                    size_bytes: file.size_bytes,
                    smallest_key: file.smallest_key.clone(),
                    largest_key: file.largest_key.clone(),
                    smallest_seq: file.smallest_seq,
                    largest_seq: file.largest_seq,
                },
            );
        }

        let levels = levels
            .into_iter()
            .map(|(level, mut files)| {
                files.sort_by(|a, b| a.name.cmp(&b.name));
                let total_bytes = files.iter().map(|file| file.size_bytes).sum();
                cntryl_midge_core::types::StorageLayoutLevel {
                    level,
                    file_count: files.len(),
                    total_bytes,
                    files,
                }
            })
            .collect();

        let active_snapshots = self.snapshot_pins.snapshots(Instant::now());
        let residue = self.storage_residue_assessment();

        cntryl_midge_core::types::StorageLayoutSnapshot {
            health: self.health(),
            levels,
            active_snapshots,
            compacting_ssts: self.compaction.compacting_ssts.clone(),
            obsolete_files: residue.orphan_ssts,
        }
    }

    fn storage_residue_assessment(
        &self,
    ) -> crate::runtime::storage_residue::StorageResidueAssessment {
        use crate::runtime::storage_residue::StorageResidueAssessment;
        if let Ok(selection) = self.local_selection() {
            let residue = selection
                .catalog()
                .table_residue(self.fs.as_ref())
                .unwrap_or_default();
            return StorageResidueAssessment {
                orphan_ssts: residue.obsolete,
                unaccounted_ssts: residue.unaccounted,
            };
        }
        StorageResidueAssessment::default()
    }

    /// Allocate the next sequence number, through the reservation.
    #[cfg(test)]
    pub fn next_sequence(&mut self) -> u64 {
        *self
            .allocate_sequences(1)
            .expect("a test sequence fits the reservation")
            .end()
    }

    /// Allocate `count` consecutive sequences, the only way a sequence is
    /// handed out (#843). Every one lies at or below the reservation the WAL
    /// ledger made durable, raised first when less than half a block would
    /// remain. A failed raise is tolerated while the old reservation still
    /// covers the allocation; otherwise the error returns before any WAL
    /// byte names a sequence.
    ///
    /// # Errors
    ///
    /// The ledger error when the reservation cannot cover the allocation,
    /// or `ResourceLimit` when the sequence space is exhausted.
    pub(crate) fn allocate_sequences(
        &mut self,
        count: u64,
    ) -> MidgeResult<std::ops::RangeInclusive<u64>> {
        use cntryl_midge_durability::wal::sequence::{allocate, Allocation};
        let last = self.sequence;
        if let Some(prefix) = self.wal.selected {
            return match allocate(last, prefix.sequence_limit, count) {
                Some(Allocation::Ready(range)) => {
                    self.sequence = *range.end();
                    Ok(range)
                }
                Some(Allocation::NeedsReservation { .. }) => Err(MidgeError::Busy(
                    "extend the journal sequence reservation before allocating".into(),
                )),
                None => Err(MidgeError::resource_limit(
                    ResourceLimitReason::Exhausted,
                    "sequence space exhausted".into(),
                )),
            };
        }
        // Memory mode keeps no reservation: nothing outlives the process.
        match allocate(last, u64::MAX, count) {
            Some(Allocation::Ready(range)) => {
                self.sequence = *range.end();
                Ok(range)
            }
            _ => Err(MidgeError::resource_limit(
                ResourceLimitReason::Exhausted,
                "sequence space exhausted".into(),
            )),
        }
    }

    /// Give back `range`, the latest allocation, before any WAL byte named
    /// one of its sequences, so the durable frontier never skips an unwritten
    /// range.
    pub(crate) fn release_sequences(&mut self, range: &std::ops::RangeInclusive<u64>) {
        if self.sequence == *range.end() {
            self.sequence = range.start().saturating_sub(1);
        }
    }

    /// Continue the journal in this process's epoch `epoch`, before it admits
    /// work. Selection already sealed the old tail and reserved the next range
    /// under the new lease, so every sequence that an earlier process may have
    /// handed out counts as used (#843).
    ///
    /// # Errors
    ///
    /// Refuses a journal of another epoch, or one that recovery exceeds.
    pub(crate) fn begin_wal_epoch(&mut self, epoch: u64) -> MidgeResult<()> {
        let Some(prefix) = self.wal.selected else {
            return Ok(());
        };
        self.wal.check_journal_epoch(epoch)?;
        if self.sequence > prefix.through {
            return Err(MidgeError::Fenced("recovery exceeds journal floor".into()));
        }
        self.sequence = prefix.through;
        self.wal.frontiers.advance_local_to(prefix.through);
        Ok(())
    }

    /// Get the next transaction ID
    pub fn next_txn_id(&mut self) -> MidgeResult<u64> {
        let next = self.transaction.next_id.checked_add(1).ok_or_else(|| {
            MidgeError::resource_limit(
                ResourceLimitReason::Exhausted,
                "transaction ID space exhausted".to_string(),
            )
        })?;
        self.transaction.next_id = next;
        Ok(next)
    }

    /// Start timing the oldest transaction still waiting for durability.
    pub(crate) fn begin_pending_transaction(&mut self) {
        self.transaction
            .pending_started_at
            .get_or_insert_with(std::time::Instant::now);
    }

    #[cfg(test)]
    pub(crate) fn pending_transaction_started(&self) -> bool {
        self.transaction.pending_started_at.is_some()
    }

    #[cfg(test)]
    pub(crate) fn transaction_id_cursor_for_test(&self) -> u64 {
        self.transaction.next_id
    }

    #[cfg(test)]
    pub(crate) fn set_transaction_id_cursor_for_test(&mut self, next_id: u64) {
        self.transaction.next_id = next_id;
    }

    /// Record how long pending transactions waited for durability, and stop
    /// timing.
    pub fn clear_pending_transaction_barrier(&mut self) {
        if let Some(start_time) = self.transaction.pending_started_at {
            let duration_ms = u64::try_from(start_time.elapsed().as_millis()).unwrap_or(u64::MAX);
            self.diagnostics.record(|m| {
                m.record_pending_txn_duration_ms(duration_ms);
            });
        }
        self.transaction.pending_started_at = None;
    }

    /// Record one durable publication intent for a stable flush identity.
    ///
    /// A retry replaces any earlier intent for the same SST in a proposed copy
    /// and installs that copy only after persistence succeeds. This prevents a
    /// failed retry from accumulating duplicate intents or mutating live state.
    pub fn get_cf(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> Option<&ColumnFamilyState> {
        self.column_families.get(&cf_id)
    }

    pub fn get_cf_mut(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> Option<&mut ColumnFamilyState> {
        self.column_families.get_mut(&cf_id)
    }

    /// Refuse a conflict check that needs dropped history. The runtime holds a
    /// commit's snapshot registration until it has answered the commit, even
    /// when its caller gave up or dropped its handle, so no commit should be
    /// that old. This keeps a mistake there from passing a conflict.
    pub(crate) fn ensure_conflict_history(
        &self,
        cf_id: u32,
        start_sequence: u64,
    ) -> MidgeResult<()> {
        match self.get_cf(cf_id) {
            Some(family) if start_sequence < family.reclaimed_floor => {
                Err(MidgeError::WriteConflict(format!(
                    "cannot check cf {cf_id} for conflicts: tx start {start_sequence} precedes reclaimed history at {}",
                    family.reclaimed_floor
                )))
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn record_applied_transaction(&mut self, cf_id: u32, sequence: u64) {
        self.get_cf_mut(cf_id)
            .expect("applied transaction family exists")
            .applied_revision = sequence;
        self.applied_sequence = sequence;
    }

    #[cfg(test)]
    pub fn create_cf(&mut self, name: String) -> MidgeResult<u32> {
        if self.manifest.is_selected() {
            use cntryl_midge_core::common::{OperationDeadline, DEFAULT_STORAGE_IO_TIMEOUT};
            let edit = crate::runtime::ddl::create_edit(self, &name)?;
            crate::runtime::ddl::execute_within(
                self,
                &edit,
                &OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT),
            )?;
            return Ok(self
                .manifest
                .get_column_family_by_name(&name)
                .expect("published family")
                .id);
        }
        let id = self.manifest.next_cf_id()?;
        self.manifest.apply_edit(
            &cntryl_midge_durability::metadata::ManifestEdit::CreateColumnFamily {
                id,
                name: name.clone(),
                created_at: 0,
            },
        )?;
        self.column_families
            .insert(id, ColumnFamilyState::new(id, name));
        Ok(id)
    }

    #[cfg(test)]
    pub fn needs_flush(&self) -> Option<u32> {
        self.next_flush_candidate(EventualFlush::Disabled)
            .map(|candidate| candidate.cf_id)
    }
}

#[cfg(test)]
mod tests;
