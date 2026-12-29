//! Runtime state - centralized mutable state owned by the runtime
//!
//! All engine state that can change at runtime lives here.
//! Actors read from and propose updates to this state.

use crate::diagnostics::RuntimeDiagnostics;
use crate::runtime::snapshot_pins::SnapshotPinRegistry;
use crate::runtime::{IntentLogEntry, PublicationPhase};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_durability::metadata::Manifest;
use cntryl_midge_table::memtable::SkipListMemtable;

use std::collections::{BTreeSet, HashMap, HashSet};
#[cfg(test)]
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cntryl_midge_core::io::traits::{Fs, FsError, FsPath};

mod accounting;
mod flush;
mod manifest;
mod recovery;
mod selected_startup;
mod selected_wal;
mod snapshots;
mod unlogged;

pub(crate) use accounting::FlushPublicationAccounting;
pub(crate) use manifest::FlushManifestPublication;
pub(crate) use recovery::RecoveryWal;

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
const MAX_FLUSH_RETRY_BACKOFF: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ImmutableFlushPhase {
    Queued,
    Building,
    Built,
    Publishing,
    RetryPending,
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
    pub sst_name: Option<String>,
    pub sst_seq: Option<u64>,
    pub sequence: u64,
    /// Commits in `memtable` that only this flush can make durable.
    unlogged: Arc<unlogged::UnloggedCommits>,
    pub phase: ImmutableFlushPhase,
    pub built: Option<crate::runtime::actors::flush::FlushBuildOutput>,
    pub mirror_phase: Option<crate::runtime::actors::flush::FlushMirrorPhase>,
    pub waiting_for_staging: Option<u64>,
    pub failures: u32,
    pub retry: crate::runtime::retry_schedule::RetrySchedule,
}

#[derive(Debug, Default)]
pub(crate) struct FlushRuntimeMetrics {
    pub enqueued_total: u64,
    pub build_count: u64,
    pub build_ns_total: u64,
    pub build_ns_max: u64,
    pub publish_count: u64,
    pub publish_ns_total: u64,
    pub publish_ns_max: u64,
    pub publication_deferred_by_gate: u64,
    pub failures_total: u64,
    pub retries_total: u64,
    pub write_stall_ns_total: u64,
    pub write_stall_ns_max: u64,
    pub write_stall_started_at: Option<Instant>,
    /// Most recent operation that can trigger a flush of each active family.
    #[cfg(feature = "otel")]
    callers: HashMap<u32, cntryl_midge_core::telemetry::CallerSpan>,
    /// The open `midge.write.stall` span and its reason, while stalled.
    pub write_stall_span: Option<(
        tracing::Span,
        cntryl_midge_core::telemetry::names::StallReason,
    )>,
}

impl FlushRuntimeMetrics {
    #[cfg(feature = "otel")]
    fn note_caller(&mut self, caller: cntryl_midge_core::telemetry::CallerSpan) {
        if let Some(cf_id) = caller.family() {
            if caller.is_captured() {
                self.callers.insert(cf_id, caller);
            } else {
                self.callers.remove(&cf_id);
            }
        }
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

/// Root directory for SSTs a salvage open kept but could not prove
/// referenced. Startup cleanup never deletes anything under it.
pub(crate) const SALVAGE_RETAINED_DIR: &str = "salvage-retained";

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

/// How flush outputs get SST names in hybrid mode, per column family.
///
/// Names come from `cursor` inside a block that `manifest.next_sst_seqs`
/// reserves durably. A name is safe to upload only below `reserved_through`:
/// the reservation covering it was journaled and mirrored to cloud metadata
/// by this session. Both start empty, so each session's first reservation
/// journals and mirrors, and its cursor starts at the durable reservation,
/// past every name an earlier session handed out.
pub(crate) struct SstNameAllocation {
    pub(crate) cursor: HashMap<cntryl_midge_core::types::ColumnFamilyId, u64>,
    /// Names consumed for outputs that never admitted remote work. They remain
    /// inside a durable block and may be claimed again by flush or compaction.
    pub(crate) reusable: HashMap<cntryl_midge_core::types::ColumnFamilyId, BTreeSet<u64>>,
    pub(crate) reserved_through: HashMap<cntryl_midge_core::types::ColumnFamilyId, u64>,
    /// Spaces out reservations while they fail; a success resets it.
    pub(crate) reservation_retry: crate::runtime::retry_schedule::RetrySchedule,
    /// Captured from recovered authority before this session reserves any
    /// output name. Never derive orphan eligibility from the moving counter.
    pub(crate) startup_floor: HashMap<cntryl_midge_core::types::ColumnFamilyId, u64>,
    pub(crate) startup_floor_epoch: Option<u64>,
}

impl SstNameAllocation {
    const FIRST_RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(1);
    const LONGEST_RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(30);
    /// A flush frees memory that writers may be waiting for, so it does not
    /// wait as long as an idle engine does.
    const LONGEST_FLUSH_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

    /// A failed attempt can leave an unreferenced metadata object behind, so
    /// the wait doubles with each one.
    pub(crate) fn reservation_failed(&mut self) {
        self.reservation_retry.back_off(Self::LONGEST_RETRY_DELAY);
    }

    pub(crate) fn reservation_succeeded(&mut self) {
        self.reservation_retry.reset(Self::FIRST_RETRY_DELAY);
    }

    /// Whether the family's next name is already covered by a reservation.
    pub(crate) fn has_reserved_name(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> bool {
        self.next_name(cf_id)
            .zip(self.reserved_through.get(&cf_id))
            .is_some_and(|(next, bound)| next < *bound)
    }

    pub(crate) fn next_name(&self, cf_id: cntryl_midge_core::types::ColumnFamilyId) -> Option<u64> {
        self.reusable
            .get(&cf_id)
            .and_then(BTreeSet::first)
            .copied()
            .or_else(|| self.cursor.get(&cf_id).copied())
    }

    /// How long a flush without a caller still waits before it reserves again.
    pub(crate) fn flush_wait(&self) -> std::time::Duration {
        let left = self.reservation_retry.remaining().unwrap_or_default();
        let waited = self.reservation_retry.delay().saturating_sub(left);
        left.min(Self::LONGEST_FLUSH_WAIT.saturating_sub(waited))
    }

    fn recovered(manifest: &Manifest) -> Self {
        Self {
            cursor: HashMap::new(),
            reusable: HashMap::new(),
            reserved_through: HashMap::new(),
            reservation_retry: crate::runtime::retry_schedule::RetrySchedule::new(
                Self::FIRST_RETRY_DELAY,
            ),
            startup_floor: manifest.next_sst_seqs.clone(),
            startup_floor_epoch: None,
        }
    }
}

/// WAL state
pub struct WalState {
    /// Pending writes waiting for sync
    pub pending_writes: usize,
    /// Synced, locally durable and cloud durable sequences; they only move
    /// forward outside recovery.
    pub frontiers: crate::runtime::frontiers::WalFrontiers,
    /// WAL bytes appended by this process, across segments. In memory only:
    /// it measures how much local WAL a family's memtable pins (#552).
    pub(crate) appended_bytes: u64,
    /// Active prefix confirmed by the journal worker. A ledger-backed writer
    /// derives its segment from the ledger instead.
    pub(crate) selected: Option<cntryl_midge_durability::wal::traits::SelectedWalPrefix>,
    journal: Option<Box<selected_wal::SelectedJournal>>,
    /// The segment ledger for ledger-backed and in-memory writers.
    pub(crate) history: crate::runtime::wal_history::WalHistory,
}

impl WalState {
    /// The WAL state of a recovery that continues `history`.
    pub(crate) fn new(history: crate::runtime::wal_history::WalHistory) -> Self {
        Self {
            pending_writes: 0,
            frontiers: crate::runtime::frontiers::WalFrontiers::default(),
            appended_bytes: 0,
            selected: None,
            journal: None,
            history,
        }
    }

    /// Record cloud durability through `sequence`, and over the sequences
    /// no record holds below the open segment (#843).
    pub(crate) fn advance_cloud_through(&mut self, sequence: u64) {
        if self.cloud_owner().is_some() {
            self.frontiers.advance_cloud_to(sequence);
            return;
        }
        let open = self.history.ledger().open_member().open;
        self.frontiers
            .advance_cloud_over(sequence, open.prev.last_seq, open.first_seq);
    }

    /// The segment the WAL writer appends to.
    pub(crate) fn open_segment(&self) -> cntryl_midge_durability::wal::ledger::SegmentId {
        self.selected.map_or_else(
            || self.history.ledger().open_segment(),
            |prefix| prefix.segment_id,
        )
    }

    pub(crate) fn next_segment_id(&self) -> u64 {
        self.selected.map_or_else(
            || self.history.ledger().next_segment_id(),
            |prefix| prefix.segment_id.saturating_add(1),
        )
    }
}

/// Compaction state
#[derive(Default)]
pub struct CompactionState {
    /// SSTs currently being compacted (locked from other compactions)
    pub compacting_ssts: Vec<String>,
}

/// Cloud sync state
#[derive(Default)]
pub struct CloudState {
    /// WAL objects queued for upload
    pub pending_uploads: Vec<String>,
}

impl CloudState {
    /// Stop tracking `segment_id`'s WAL object as queued for upload.
    pub fn forget_pending_upload(&mut self, segment_id: u64) {
        self.pending_uploads.retain(|item| {
            cntryl_midge_durability::wal::parse_segment_object_key(item)
                .is_none_or(|(_, pending)| pending != segment_id)
        });
    }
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
    const fn from_memory_mode(memory_mode: bool) -> Self {
        if memory_mode {
            Self::Memory
        } else {
            Self::Durable
        }
    }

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

pub struct RecoveryStatus {
    pub policy: cntryl_midge_durability::RecoveryPolicy,
    pub opened_in_salvage_mode: bool,
    pub persistence_anomaly_detected: bool,
    /// Set by the DDL path when a remote authority switch could not be
    /// resolved. The event loop reads this instead of matching the phrase
    /// "DDL authority is ambiguous" in an error message.
    pub ddl_authority_ambiguous: bool,
    /// A committed column-family change that memory shows but the local journal
    /// lacks. Replay rejects any later edit about the family, so the change is
    /// journaled first. There is never a second one: the next change settles
    /// this one before it starts.
    pub unjournaled_family_change: Option<cntryl_midge_durability::metadata::ManifestEdit>,
    pub metadata: MetadataSync,
}

impl RecoveryStatus {
    fn new(policy: cntryl_midge_durability::RecoveryPolicy, opened_in_salvage_mode: bool) -> Self {
        Self {
            policy,
            opened_in_salvage_mode,
            persistence_anomaly_detected: false,
            ddl_authority_ambiguous: false,
            unjournaled_family_change: None,
            metadata: MetadataSync::Current,
        }
    }
}

/// Whether the in-memory manifest and intent log match disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataSync {
    Current,
    /// The manifest and intent log could not be re-read after another writer
    /// advanced them on disk. Memory is behind disk, so every publication
    /// from memory is refused until a reload succeeds (#500).
    ReloadRequired,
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

    pub(crate) fn replace(&mut self, manifest: Manifest) {
        assert!(
            self.selected_views.is_none(),
            "replace selected files through the catalog"
        );
        self.read_views.get_mut().invalidate();
        self.manifest = manifest;
    }

    pub(crate) fn replace_files(
        &mut self,
        files: Vec<cntryl_midge_durability::metadata::FileMeta>,
    ) {
        assert!(
            self.selected_views.is_none(),
            "replace selected files through the catalog"
        );
        self.read_views.get_mut().invalidate();
        self.manifest.files = files;
    }

    pub(crate) fn add_file(&mut self, file: cntryl_midge_durability::metadata::FileMeta) {
        assert!(
            self.selected_views.is_none(),
            "add selected files through the catalog"
        );
        self.read_views.get_mut().invalidate();
        self.manifest.add_file(file);
    }

    pub(crate) fn retain_files(
        &mut self,
        mut keep: impl FnMut(&cntryl_midge_durability::metadata::FileMeta) -> bool,
    ) {
        assert!(
            self.selected_views.is_none(),
            "retire selected files through the catalog"
        );
        self.read_views.get_mut().invalidate();
        self.manifest.files.retain(|file| keep(file));
    }

    pub(crate) fn note_applied_journal_edit(&mut self, edit_id: u64) -> bool {
        self.manifest.note_applied_journal_edit(edit_id)
    }

    pub(crate) fn set_next_sst_seq(&mut self, cf_id: u32, sequence: u64) {
        self.manifest.next_sst_seqs.insert(cf_id, sequence);
    }

    pub(crate) fn advance_next_sst_seq(&mut self, cf_id: u32, sequence: u64) {
        let next = self.manifest.next_sst_seqs.entry(cf_id).or_default();
        *next = (*next).max(sequence);
    }

    pub(crate) fn adopt_checkpoint(
        &mut self,
        checkpoint: cntryl_midge_durability::metadata::persistence::WrittenCheckpoint,
    ) {
        checkpoint.adopt_into(&mut self.manifest);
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

    pub(crate) fn take_rebuilt_live_names(&self) -> Option<std::sync::Arc<HashSet<String>>> {
        if self.selected_views.is_some() {
            return None;
        }
        self.read_views
            .borrow_mut()
            .take_rebuilt_live_names(&self.manifest)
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
    pub stalled: bool,
    pub(crate) admission: Arc<crate::runtime::write_admission::WriteAdmission>,
}

struct TransactionCoordination {
    next_id: u64,
    pending_started_at: Option<std::time::Instant>,
}

struct RecoveryLoadState {
    opened_in_salvage_mode: bool,
    manifest: Manifest,
    intent_log: Vec<IntentLogEntry>,
}

struct WalRecoveryState {
    column_families: HashMap<u32, ColumnFamilyState>,
    recovered_sequence: u64,
    history: crate::runtime::wal_history::WalHistory,
    records_replayed: u64,
    bytes_replayed: u64,
    opened_in_salvage_mode: bool,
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
    /// Highest compaction output generation observed or allocated. This is
    /// recovered from canonical output names without advancing WAL authority.
    pub(crate) compaction_output_generation: u64,
    transaction: TransactionCoordination,

    // === Column Families ===
    pub column_families: HashMap<u32, ColumnFamilyState>,

    // === Metadata ===
    pub manifest: ManifestRuntimeState,

    // Filesystem abstraction for all IO (never call std::fs directly)
    pub fs: std::sync::Arc<dyn Fs>,
    pub(crate) startup_scope: Option<cntryl_midge_core::common::DeadlineScope>,
    /// The only runtime writer of the manifest journal and snapshot (#494).
    pub(crate) manifest_store: Arc<cntryl_midge_durability::metadata::store::ManifestStore>,
    /// Flush SST name allocation in hybrid mode (#491).
    pub(crate) sst_names: SstNameAllocation,
    /// Authoritative SST views used during cloud intent replay. Local SST
    /// staging is disposable and is not a prerequisite for recovery.
    pub(crate) recovery_sst_fs: Option<Arc<dyn Fs>>,
    /// Locally verified recovery copies retained only when explicit salvage
    /// cannot use the authoritative cloud object.
    pub(crate) salvaged_local_ssts: HashSet<String>,
    /// Engine-scoped TTL clock with a process-local nondecreasing floor.
    pub(crate) ttl_clock: Arc<cntryl_midge_core::common::time::ObservedClock>,

    // === Subsystem State ===
    pub wal: WalState,
    pub compaction: CompactionState,
    pub cloud: CloudState,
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

    // === Intent Log & Determinism ===
    /// Deterministic intent log for recovery and replay
    pub intent_log: Vec<IntentLogEntry>,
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
    /// The host directory behind the root's `wal/`, for tests that place or
    /// inspect WAL files directly. The runtime itself addresses them only by
    /// root-relative keys through `fs`.
    #[cfg(test)]
    pub(crate) fn host_wal_dir(&self) -> PathBuf {
        self.db_path.join(cntryl_midge_durability::wal::WAL_DIR)
    }

    /// The host directory behind the root's `sst/`, for tests that place or
    /// inspect SST files directly.
    #[cfg(test)]
    pub(crate) fn host_sst_dir(&self) -> PathBuf {
        self.db_path.join(cntryl_midge_table::sst::fs::SST_DIR)
    }

    pub fn health(&self) -> cntryl_midge_core::types::EngineHealth {
        let residue = self.storage_residue_assessment();
        crate::runtime::storage_residue::classify_engine_health(
            crate::runtime::storage_residue::HealthInputs {
                opened_in_salvage_mode: self.opened_in_salvage_mode(),
                write_stalled: self.has_any_hard_write_stall(),
                persistence_anomaly_detected: self.persistence_anomaly_detected(),
                pending_intents: self.intent_log.len(),
                orphan_ssts: residue.unaccounted_sst_count(&self.manifest),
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
                    ImmutableFlushPhase::Building
                        | ImmutableFlushPhase::Built
                        | ImmutableFlushPhase::Publishing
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
        let ledger_syncs = self.wal.history.ledger_sync_counts();
        let admission = &self.write_pressure.admission;
        cntryl_midge_core::types::RuntimeMetricsSnapshot {
            wal_ledger_file_sync_attempts: ledger_syncs.file_attempts,
            wal_ledger_file_syncs: ledger_syncs.file_completed,
            wal_ledger_directory_sync_attempts: ledger_syncs.directory_attempts,
            wal_ledger_directory_syncs: ledger_syncs.directory_completed,
            wal_accounted_syncs: telemetry
                .wal_fsync_count
                .saturating_add(ledger_syncs.file_completed)
                .saturating_add(ledger_syncs.directory_completed),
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
            pending_cloud_uploads: self.cloud.pending_uploads.len(),
            active_snapshots: self.snapshot_pins.active_count(),
            pinned_ssts: gauges.pinned_ssts,
            oldest_snapshot_age_seconds: gauges.oldest_snapshot_age_seconds,
            sst_count: gauges.sst_count,
            sst_bytes: gauges.sst_bytes,
            manifest_flush_frontiers: self.manifest_flush_frontier_metrics(),
            salvage_mode_opens: u64::from(self.opened_in_salvage_mode()),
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
            flush_build_count: self.flush_metrics.build_count,
            flush_build_ns_total: self.flush_metrics.build_ns_total,
            flush_build_ns_max: self.flush_metrics.build_ns_max,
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
        if self.is_memory_mode() {
            return crate::runtime::storage_residue::StorageResidueAssessment::default();
        }

        crate::runtime::storage_residue::StorageResidueAssessment::scan(
            self.fs.as_ref(),
            &self.manifest,
            |_| Ok(()),
        )
        .unwrap_or_default()
    }

    #[cfg(test)]
    pub fn cleanup_storage_residue(&mut self) {
        if let Err(error) = self.cleanup_storage_residue_within() {
            tracing::warn!(%error, "startup residue cleanup stopped");
        }
    }

    fn storage_residue_assessment_within(
        &self,
    ) -> MidgeResult<crate::runtime::storage_residue::StorageResidueAssessment> {
        self.check_startup_scope("storage residue inventory")?;
        let residue = crate::runtime::storage_residue::StorageResidueAssessment::scan(
            self.fs.as_ref(),
            &self.manifest,
            |context| self.check_startup_scope(context),
        )?;
        self.check_startup_scope("storage residue inventory completion")?;
        Ok(residue)
    }

    pub(crate) fn cleanup_storage_residue_within(&mut self) -> MidgeResult<()> {
        self.check_startup_scope("storage residue cleanup")?;
        if self.is_memory_mode() {
            return Ok(());
        }

        self.cleanup_flush_staging_residue()?;
        self.cleanup_repair_scratch_residue()?;

        let residue = self.storage_residue_assessment_within()?;

        for temp_name in residue.sst_temp_files {
            self.check_startup_scope("startup residue entry")?;
            let path = FsPath::new(cntryl_midge_core::cloud_layout::object_key(&temp_name));
            match self.fs.remove_file(&path) {
                Ok(()) => {
                    tracing::info!(path = %path.0.as_str(), "deleted non-authoritative SST temp residue");
                }
                Err(FsError::NotFound(_)) => {}
                Err(error @ FsError::Timeout(_)) => return Err(error.into_midge()),
                Err(error) => {
                    tracing::warn!(
                        path = %path.0.as_str(),
                        error = %error,
                        "failed to delete non-authoritative SST temp residue"
                    );
                }
            }
        }

        if self.opened_in_salvage_mode() && !residue.orphan_ssts.is_empty() {
            // A salvaged manifest may be a fallback or a truncated replay, so
            // "not in the manifest" does not prove an SST is garbage. Move
            // every candidate out of the SST directory for operator-controlled
            // recovery: left in place, the next strict open would see a
            // readable manifest without them and delete them.
            self.quarantine_salvage_retained_ssts(&residue.orphan_ssts)?;
            self.cleanup_root_staging_residue()?;
            return Ok(());
        }

        for orphan_name in residue.orphan_ssts {
            self.check_startup_scope("startup residue entry")?;
            let path = FsPath::new(cntryl_midge_core::cloud_layout::object_key(&orphan_name));
            let injected_delete_failure = cntryl_midge_core::failpoints::is_active(
                "midge::recovery::inject_orphan_sst_delete_failure",
            );
            if injected_delete_failure {
                self.mark_persistence_anomaly();
                tracing::warn!(
                    path = %path.0.as_str(),
                    "failed to delete orphan SST residue during startup cleanup"
                );
                continue;
            }
            match self.fs.remove_file(&path) {
                Ok(()) => {
                    tracing::info!(path = %path.0.as_str(), "deleted orphan SST residue during startup cleanup");
                }
                Err(FsError::NotFound(_)) => {}
                Err(error @ FsError::Timeout(_)) => return Err(error.into_midge()),
                Err(error) => {
                    self.mark_persistence_anomaly();
                    tracing::warn!(
                        path = %path.0.as_str(),
                        error = %error,
                        "failed to delete orphan SST residue during startup cleanup"
                    );
                }
            }
        }

        self.cleanup_root_staging_residue()?;
        self.check_startup_scope("startup residue completion")
    }

    fn cleanup_flush_staging_residue(&mut self) -> MidgeResult<()> {
        self.check_startup_scope("flush staging residue")?;
        let staging_dir = cntryl_midge_table::sst::fs::FLUSH_STAGING_DIR;
        match self.fs.remove_dir_all(&FsPath::new(staging_dir)) {
            Ok(()) => {
                tracing::info!(
                    path = staging_dir,
                    "deleted non-authoritative flush staging residue during startup"
                );
            }
            Err(FsError::NotFound(_)) => {}
            Err(error @ FsError::Timeout(_)) => return Err(error.into_midge()),
            Err(error) => {
                self.mark_persistence_anomaly();
                tracing::warn!(
                    path = staging_dir,
                    error = %error,
                    "failed to delete non-authoritative flush staging residue"
                );
            }
        }
        self.check_startup_scope("startup residue completion")
    }

    /// Repair runs never enter the manifest. Cleanup runs only during startup
    /// after the writer lease is acquired, before a new worker may use the
    /// directory.
    fn cleanup_repair_scratch_residue(&mut self) -> MidgeResult<()> {
        self.check_startup_scope("repair scratch residue")?;
        let directory = cntryl_midge_table::sst::fs::REPAIR_SCRATCH_DIR;
        match self.fs.remove_dir_all(&FsPath::new(directory)) {
            Ok(()) => {
                tracing::info!(path = directory, "deleted stale overlap-repair scratch");
            }
            Err(FsError::NotFound(_)) => {}
            Err(error @ FsError::Timeout(_)) => return Err(error.into_midge()),
            Err(error) => {
                self.mark_persistence_anomaly();
                tracing::warn!(path = directory, error = %error, "retaining unclean overlap-repair scratch");
            }
        }
        self.check_startup_scope("startup residue completion")
    }

    /// Move SSTs a salvage open could not prove unreferenced into
    /// `salvage-retained/<millis>/`, which startup cleanup never deletes.
    /// A file that cannot be moved stays in place and marks an anomaly.
    fn quarantine_salvage_retained_ssts(&mut self, sst_names: &[String]) -> MidgeResult<()> {
        self.check_startup_scope("salvage SST quarantine")?;
        let millis = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_millis());
        let quarantine = FsPath::new(format!("{SALVAGE_RETAINED_DIR}/{millis}"));
        if let Err(error) = self.fs.create_dir_all(&quarantine) {
            if matches!(error, FsError::Timeout(_)) {
                return Err(error.into_midge());
            }
            self.mark_persistence_anomaly();
            tracing::warn!(
                error = %error,
                retained = sst_names.len(),
                "salvage mode could not create its SST quarantine; SSTs stay in place"
            );
            return Ok(());
        }
        let mut moved = 0usize;
        for name in sst_names {
            self.check_startup_scope("startup residue entry")?;
            let from = FsPath::new(cntryl_midge_core::cloud_layout::object_key(name));
            let to = FsPath::new(format!("{}/{name}", quarantine.0));
            match self.fs.rename_atomic(&from, &to) {
                Ok(()) => moved += 1,
                Err(FsError::NotFound(_)) => {}
                Err(error @ FsError::Timeout(_)) => return Err(error.into_midge()),
                Err(error) => {
                    self.mark_persistence_anomaly();
                    tracing::warn!(
                        path = %from.0.as_str(),
                        error = %error,
                        "salvage mode could not quarantine an unlisted SST; it stays in place"
                    );
                }
            }
        }
        for dir in [
            FsPath::new(cntryl_midge_core::cloud_layout::object_key("")),
            quarantine.clone(),
            FsPath::new(SALVAGE_RETAINED_DIR),
            FsPath::new(""),
        ] {
            self.check_startup_scope("salvage SST quarantine directory")?;
            let dir = FsPath::new(dir.0.trim_end_matches('/'));
            if let Err(error) = self
                .fs
                .sync_dir(&dir, cntryl_midge_core::io::Durability::Durable)
            {
                if matches!(error, FsError::Timeout(_)) {
                    return Err(error.into_midge());
                }
                self.mark_persistence_anomaly();
                tracing::warn!(dir = %dir.0.as_str(), error = %error, "failed to sync salvage quarantine directory");
            }
        }
        tracing::warn!(
            retained = sst_names.len(),
            moved,
            quarantine = %quarantine.0.as_str(),
            orphan_ssts = ?sst_names,
            "salvage mode quarantined SSTs missing from the recovered manifest"
        );
        self.check_startup_scope("startup residue completion")
    }

    /// Delete the temporary files an interrupted run left in the database
    /// root, by the names midge gives them and no others (#1357).
    fn cleanup_root_staging_residue(&mut self) -> MidgeResult<()> {
        use crate::runtime::storage_residue::{
            is_root_staging_file, RETIRED_STAGING_PARENT, RETIRED_WAL_STAGING_DIR,
        };

        self.check_startup_scope("root staging residue")?;
        let root = FsPath::new("");
        let mut temp_files = Vec::new();
        let mut staging_dirs = Vec::new();

        match self.fs.list_dir(&root) {
            Ok(entries) => {
                for entry in entries {
                    self.check_startup_scope("startup residue entry")?;
                    if entry.is_dir {
                        if entry.name == RETIRED_STAGING_PARENT {
                            staging_dirs.push(RETIRED_WAL_STAGING_DIR);
                        }
                    } else if is_root_staging_file(&entry.name) {
                        temp_files.push(entry.name);
                    }
                }
            }
            Err(error @ FsError::Timeout(_)) => return Err(error.into_midge()),
            Err(error) => {
                tracing::debug!(error = %error, "skipping root residue cleanup because root listing failed");
                return Ok(());
            }
        }

        temp_files.sort();
        staging_dirs.sort_unstable();

        for temp_name in temp_files {
            self.check_startup_scope("startup residue entry")?;
            let path = FsPath::new(temp_name);
            match self.fs.remove_file(&path) {
                Ok(()) => {
                    tracing::info!(path = %path.0.as_str(), "deleted root staging temp residue");
                }
                Err(FsError::NotFound(_)) => {}
                Err(error @ FsError::Timeout(_)) => return Err(error.into_midge()),
                Err(error) => {
                    self.mark_persistence_anomaly();
                    tracing::warn!(
                        path = %path.0.as_str(),
                        error = %error,
                        "failed to delete root staging temp residue"
                    );
                }
            }
        }

        for dir_name in staging_dirs {
            self.check_startup_scope("startup residue entry")?;
            let path = FsPath::new(dir_name);
            let result = if cntryl_midge_core::failpoints::is_active(
                "midge::recovery::inject_root_staging_delete_failure",
            ) {
                Err(FsError::Io("injected root staging cleanup failure".into()))
            } else {
                crate::runtime::storage_residue::cleanup_staged_wal(self.fs.as_ref(), &path)
            };
            match result {
                Ok(()) => {
                    tracing::info!(path = %path.0.as_str(), "cleaned staged WAL files");
                }
                Err(FsError::NotFound(_)) => {}
                Err(error @ FsError::Timeout(_)) => return Err(error.into_midge()),
                Err(error) => {
                    self.mark_persistence_anomaly();
                    tracing::warn!(
                        path = %path.0.as_str(),
                        error = %error,
                        "failed to delete stale staging directory"
                    );
                }
            }
        }
        self.check_startup_scope("startup residue completion")
    }

    /// Physical scratch left after startup cleanup. Nested SST/WAL staging
    /// remains in their own resident-byte totals and must not be counted twice.
    pub(crate) fn retained_startup_scratch_bytes(&self) -> MidgeResult<u64> {
        use crate::runtime::storage_residue::{
            is_root_staging_file, RETIRED_STAGING_PARENT, RETIRED_WAL_STAGING_DIR,
        };

        if self.mode.persistence.is_memory() {
            return Ok(0);
        }
        let root = FsPath::new("");
        let mut directories = vec![root.clone()];
        let mut bytes = 0_u64;
        while let Some(directory) = directories.pop() {
            self.check_startup_scope("startup scratch directory")?;
            for entry in self.fs.list_dir(&directory).map_err(FsError::into_midge)? {
                self.check_startup_scope("startup scratch entry")?;
                let path = if directory == root {
                    FsPath::new(entry.name)
                } else {
                    FsPath::new(format!("{}/{}", directory.0, entry.name))
                };
                let is_scratch = if directory == root {
                    if entry.is_dir {
                        matches!(path.0.as_str(), RETIRED_STAGING_PARENT | "txn")
                    } else {
                        is_root_staging_file(&path.0)
                    }
                } else {
                    directory.0 != RETIRED_STAGING_PARENT || path.0 == RETIRED_WAL_STAGING_DIR
                };
                if !is_scratch {
                    continue;
                }
                if entry.is_dir {
                    directories.push(path);
                } else {
                    bytes = bytes
                        .checked_add(self.fs.metadata(&path).map_err(FsError::into_midge)?.len)
                        .ok_or_else(|| {
                            MidgeError::NoSpace("startup scratch byte accounting overflow".into())
                        })?;
                }
            }
        }
        Ok(bytes)
    }

    /// Create the WAL and SST directories below `root`. `Fs::create_dir_all`
    /// is durable: each new entry survives a crash before the first
    /// acknowledged write, whatever else syncs the database root (#519).
    fn ensure_directories(root: &dyn Fs, memory_mode: bool) -> MidgeResult<()> {
        if !memory_mode {
            for directory in ["wal", cntryl_midge_table::sst::fs::SST_DIR] {
                root.create_dir_all(&FsPath::new(directory))
                    .map_err(FsError::into_midge)?;
            }
        }
        Ok(())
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
        use cntryl_midge_durability::wal::sequence::{allocate, refill_due, Allocation};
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
                None => Err(MidgeError::ResourceLimit("sequence space exhausted".into())),
            };
        }
        let reserved = self.wal.history.ledger().seq_reserved_through();
        if allocate(last, reserved, count).is_none() {
            return Err(MidgeError::ResourceLimit(
                "sequence space exhausted".to_string(),
            ));
        }
        if let Some(through) = refill_due(last, reserved, count) {
            if let Err(error) = self.wal.history.reserve(through) {
                if !matches!(allocate(last, reserved, count), Some(Allocation::Ready(_))) {
                    return Err(error);
                }
                tracing::warn!(
                    %error,
                    through,
                    reserved,
                    "could not raise the WAL sequence reservation; the current one still covers this allocation"
                );
            }
        }
        let reserved = self.wal.history.ledger().seq_reserved_through();
        match allocate(last, reserved, count) {
            Some(Allocation::Ready(range)) => {
                self.sequence = *range.end();
                Ok(range)
            }
            Some(Allocation::NeedsReservation { through }) => Err(MidgeError::Internal(format!(
                "sequence allocation through {through} exceeds the WAL reservation {reserved}"
            ))),
            None => Err(MidgeError::ResourceLimit(
                "sequence space exhausted".to_string(),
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

    /// Raise the sequence to at least `floor`: recovered state proves every
    /// sequence up to it was handed out.
    pub(crate) fn raise_sequence_to(&mut self, floor: u64) {
        self.sequence = self.sequence.max(floor);
    }

    /// Start this process's WAL epoch `epoch`, before it admits work (#843).
    ///
    /// Every sequence an earlier process may have handed out, which is
    /// everything it reserved, counts as used. The open segment recovery
    /// left is sealed durably when it holds records, so nothing served from
    /// it can be lost to a later power loss, and a new open segment starts
    /// past every used sequence; an open segment holding no record is kept
    /// or replaced instead. Then a new reservation is made durable past the
    /// used sequences, and the local durable frontier covers them. Returns
    /// the segment sealed, if any.
    ///
    /// # Errors
    ///
    /// Returns the segment or ledger error, or `ResourceLimit` when the
    /// sequence space is exhausted.
    pub(crate) fn begin_wal_epoch(
        &mut self,
        epoch: u64,
    ) -> MidgeResult<Option<crate::runtime::wal_history::SealedSegment>> {
        if let Some(prefix) = self.wal.selected {
            // Selection already sealed the old tail and reserved the next
            // range under the new lease. Never start a second ledger.
            self.wal.check_journal_epoch(epoch)?;
            if self.sequence > prefix.through {
                return Err(MidgeError::Fenced("recovery exceeds journal floor".into()));
            }
            self.sequence = prefix.through;
            self.wal.frontiers.advance_local_to(prefix.through);
            return Ok(None);
        }
        let last = cntryl_midge_durability::wal::sequence::opening_last(
            self.sequence,
            self.compaction_output_generation,
            self.wal.history.ledger().seq_reserved_through(),
        );
        let exhausted = || MidgeError::ResourceLimit("sequence space exhausted".to_string());
        let first_seq = last.checked_add(1).ok_or_else(exhausted)?;
        let through = last
            .checked_add(cntryl_midge_durability::wal::sequence::RESERVATION_BLOCK)
            .ok_or_else(exhausted)?;
        let sealed = self.wal.history.start_epoch(epoch, first_seq)?;
        self.wal.history.reserve(through)?;
        self.sequence = last;
        self.wal.frontiers.advance_local_to(last);
        Ok(sealed)
    }

    pub fn restore_sequence_floor_from_manifest(&mut self) {
        let sequence_floor = Self::manifest_visible_sequence_floor(&self.manifest);
        if self.sequence < sequence_floor {
            self.sequence = sequence_floor;
        }
        self.wal.frontiers.advance_local_to(sequence_floor);
        self.compaction_output_generation =
            self.compaction_output_generation.max(self.sequence).max(
                Self::manifest_compaction_output_generation_floor(&self.manifest),
            );
    }

    /// Seed cloud acknowledgement from the hydrated catalog's retired anchor.
    pub(crate) fn reset_cloud_durable_sequence_for_recovery(&mut self, anchor_sequence: u64) {
        self.wal.frontiers.reset_cloud_for_recovery(anchor_sequence);
    }

    /// Get the next transaction ID
    pub fn next_txn_id(&mut self) -> MidgeResult<u64> {
        let next = self.transaction.next_id.checked_add(1).ok_or_else(|| {
            MidgeError::ResourceLimit("transaction ID space exhausted".to_string())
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

    pub(crate) fn record_applied_transaction(&mut self, cf_id: u32, sequence: u64) {
        self.get_cf_mut(cf_id)
            .expect("applied transaction family exists")
            .applied_revision = sequence;
        self.applied_sequence = sequence;
    }

    #[cfg(test)]
    pub fn create_cf(&mut self, name: String) -> MidgeResult<u32> {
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
