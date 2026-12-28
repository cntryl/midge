//! GC Actor - handles garbage collection
//!
//! Responsible for:
//! - Identifying obsolete SST files
//! - Deleting files that are no longer referenced
//! - Coordinating with snapshots to avoid deleting live data

use super::super::state::RuntimeState;
use crate::runtime::actors::compaction::CompactionStorage as _;
use crate::runtime::hybrid_persistence::{CloudPersistence, RetiredSstReadBack};
use crate::runtime::RuntimeMsg;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use std::collections::VecDeque;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use std::time::Duration;

const MAX_SST_DELETE_WORKERS: usize = 2;
const MAX_SSTS_PER_DELETE_WORKER: usize = 8;

struct SstDeleteWorker {
    worker: JoinHandle<()>,
    names: Vec<String>,
    read_back_limit: ReadBackLimit,
}

/// When set, the time at which a worker stops reading files back. A read-back
/// has no limit of its own, but shutdown and handoff wait for the worker.
type ReadBackLimit = Arc<OnceLock<OperationDeadline>>;

/// Unfinished read-backs by file name, for the next attempt.
type ReadBacks = Arc<parking_lot::Mutex<HashMap<String, RetiredSstReadBack>>>;

#[derive(Default)]
struct SstDeleteWorkerState {
    #[cfg(test)]
    hold: Option<crossbeam::channel::Receiver<()>>,
    #[cfg(test)]
    hold_after_failure: Option<crossbeam::channel::Receiver<()>>,
    failed: Arc<parking_lot::Mutex<VecDeque<String>>>,
    completed: Arc<parking_lot::Mutex<VecDeque<cntryl_midge_durability::metadata::FileMeta>>>,
    inflight: Arc<parking_lot::Mutex<HashSet<String>>>,
    notifier: Option<crossbeam::channel::Sender<RuntimeMsg>>,
    publication_lock: crate::runtime::MetadataPublicationLock,
    read_backs: ReadBacks,
    read_back_limit: ReadBackLimit,
}

/// Actor handling garbage collection
pub struct GcActor {
    #[cfg(test)]
    pub(in crate::runtime) hold_before_sst_delete: Option<crossbeam::channel::Receiver<()>>,
    /// Holds the next worker right after it reports a failed delete.
    #[cfg(test)]
    hold_after_failed_delete: Option<crossbeam::channel::Receiver<()>>,
    publication_lock: crate::runtime::MetadataPublicationLock,
    /// Last GC run timestamp
    last_gc_run: Option<std::time::Instant>,
    /// Obsolete files that were retained because a transaction still pins them.
    pending_obsolete: VecDeque<String>,
    /// Files below the durable WAL log start, with their accounted byte size.
    pending_retired_wal: VecDeque<(u64, u64)>,
    retired_wal_retry: crate::runtime::retry_schedule::RetrySchedule,
    /// SSTs removed from the local manifest but waiting for the updated
    /// manifest to be published to the remote authority before deletion.
    pending_manifest_reclamation: VecDeque<String>,
    /// Earliest time at which a failed authoritative-manifest publication may
    /// be retried. Reclamation is a database obligation after it is queued;
    /// it must not depend on another caller submitting unrelated work.
    manifest_reclamation_retry: crate::runtime::retry_schedule::RetrySchedule,
    /// Consecutive retries deferred behind another publication owner. Reset
    /// when a reclamation attempt actually starts.
    manifest_reclamation_contention_deferrals: u32,
    /// Failed asynchronous cloud deletes. The worker owns this queue until the
    /// event loop imports it for a delayed retry, so a failed provider request
    /// cannot be lost when the worker exits.
    failed_cloud_deletes: Arc<parking_lot::Mutex<VecDeque<String>>>,
    completed_sst_deletes:
        Arc<parking_lot::Mutex<VecDeque<cntryl_midge_durability::metadata::FileMeta>>>,
    inflight_sst_deletes: Arc<parking_lot::Mutex<HashSet<String>>>,
    sst_read_backs: ReadBacks,
    durable_reclamation_restored: bool,
    /// Earliest time at which the failed cloud-delete queue may be retried.
    failed_delete_retry: crate::runtime::retry_schedule::RetrySchedule,
    /// Wakes the event loop when an asynchronous worker adds a failed delete.
    /// The event loop then owns retry scheduling and never lets a detached
    /// worker mutate runtime state directly.
    retry_notifier: Option<crossbeam::channel::Sender<RuntimeMsg>>,
    /// Cloud delete workers that must finish before runtime shutdown releases
    /// its lease.
    cloud_delete_workers: Vec<SstDeleteWorker>,
}

impl GcActor {
    pub fn new() -> Self {
        Self::with_retry_policy(crate::runtime::RuntimeRetryPolicy::default())
    }

    pub(crate) fn with_retry_policy(retry_policy: crate::runtime::RuntimeRetryPolicy) -> Self {
        Self {
            publication_lock: crate::runtime::MetadataPublicationLock::default(),
            #[cfg(test)]
            hold_before_sst_delete: None,
            #[cfg(test)]
            hold_after_failed_delete: None,
            last_gc_run: None,
            pending_obsolete: VecDeque::new(),
            pending_retired_wal: VecDeque::new(),
            retired_wal_retry: crate::runtime::retry_schedule::RetrySchedule::new(
                retry_policy.cloud_delete,
            ),
            pending_manifest_reclamation: VecDeque::new(),
            manifest_reclamation_retry: crate::runtime::retry_schedule::RetrySchedule::new(
                retry_policy.manifest_reclamation,
            ),
            manifest_reclamation_contention_deferrals: 0,
            failed_cloud_deletes: Arc::new(parking_lot::Mutex::new(VecDeque::new())),
            completed_sst_deletes: Arc::new(parking_lot::Mutex::new(VecDeque::new())),
            inflight_sst_deletes: Arc::new(parking_lot::Mutex::new(HashSet::new())),
            sst_read_backs: ReadBacks::default(),
            durable_reclamation_restored: false,
            failed_delete_retry: crate::runtime::retry_schedule::RetrySchedule::new(
                retry_policy.cloud_delete,
            ),
            retry_notifier: None,
            cloud_delete_workers: Vec::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn retry_delays(&self) -> (Duration, Duration, Duration) {
        (
            self.retired_wal_retry.delay(),
            self.manifest_reclamation_retry.delay(),
            self.failed_delete_retry.delay(),
        )
    }

    /// Configure the event-loop wakeup channel used by cloud delete workers.
    pub fn set_retry_notifier(&mut self, notifier: Option<crossbeam::channel::Sender<RuntimeMsg>>) {
        self.retry_notifier = notifier;
    }

    pub(crate) fn set_metadata_publication_lock(
        &mut self,
        lock: crate::runtime::MetadataPublicationLock,
    ) {
        self.publication_lock = lock;
    }

    /// Check for garbage collection opportunities
    #[cfg(test)]
    pub fn check(state: &RuntimeState) {
        // Find SST files that are still referenced in the manifest
        let manifest_ssts: HashSet<String> = state
            .manifest
            .files
            .iter()
            .map(|f| f.name.clone())
            .collect();

        // List actual files on disk
        let listed = state.fs.list_dir(&cntryl_midge_core::io::FsPath::new(
            cntryl_midge_table::sst::fs::SST_DIR,
        ));
        let disk_ssts = match listed {
            Ok(entries) => entries
                .into_iter()
                .map(|entry| entry.name)
                .filter(|name| {
                    std::path::Path::new(name)
                        .extension()
                        .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
                        || name.ends_with(".sst.tmp")
                })
                .collect::<HashSet<_>>(),
            Err(e) => {
                tracing::warn!(error = %e, "Failed to read SST directory for GC check");
                return;
            }
        };

        // Files on disk but not in manifest are candidates for deletion
        let orphaned: Vec<_> = disk_ssts
            .iter()
            .filter(|name| !manifest_ssts.contains(*name))
            .cloned()
            .collect();

        tracing::debug!(
            manifest_sst_count = manifest_ssts.len(),
            disk_sst_count = disk_ssts.len(),
            orphaned_count = orphaned.len(),
            "GC check complete"
        );

        if !orphaned.is_empty() {
            tracing::info!(
                orphaned_files = ?orphaned,
                "Found orphaned SST files eligible for deletion"
            );
        }
    }

    /// Delete obsolete SST files
    ///
    /// Before deleting an SST, checks:
    /// 1. File is not active in manifest
    /// 2. File is not being compacted
    /// 3. File is not pinned by active snapshot (BLOCKER #8)
    pub fn delete_ssts(
        &mut self,
        state: &mut RuntimeState,
        sst_names: &[String],
        hybrid_storage: Option<Arc<cntryl_midge_storage::HybridStorage>>,
    ) {
        if hybrid_storage.is_some()
            && state.manifest_store.uses_format_10()
            && state.ensure_metadata_current().is_err()
        {
            self.defer_ssts_for_metadata(sst_names);
            return;
        }
        let publication_lock = self.publication_lock.clone();
        let Some(_turn) = publication_lock.lock_for(Duration::ZERO) else {
            self.defer_ssts_for_metadata(sst_names);
            return;
        };
        if publication_lock.pending_captures() != 0 {
            self.defer_ssts_for_metadata(sst_names);
            return;
        }
        self.delete_ssts_under_local_turn(state, sst_names, hybrid_storage);
    }

    fn defer_ssts_for_metadata(&mut self, names: &[String]) {
        for name in names {
            self.retain_protected_sst_delete(name);
        }
    }

    fn delete_ssts_under_local_turn(
        &mut self,
        state: &mut RuntimeState,
        sst_names: &[String],
        hybrid_storage: Option<Arc<cntryl_midge_storage::HybridStorage>>,
    ) {
        self.reap_finished_cloud_delete_workers();

        // Get set of SSTs pinned by active snapshots. GC runs on the event
        // loop, and a thread acquiring a snapshot may hold the acquisition
        // guard while it waits on that loop, so never block here: defer the
        // whole batch until that acquisition ends.
        let Some(pinned_ssts) = state.try_get_pinned_sst_names() else {
            self.defer_until_snapshot_acquisition_ends(sst_names);
            return;
        };

        let mut deleted_count = 0;
        let mut skipped_count = 0;
        let mut cloud_sst_deletes = Vec::new();
        let mut local_confirmed = Vec::new();

        for sst_name in sst_names {
            // Check that file is not in active manifest
            let is_active = state.manifest.files.iter().any(|f| f.name == *sst_name);
            if is_active {
                tracing::warn!(sst_name, "Skipping delete of active SST file");
                skipped_count += 1;
                continue;
            }

            // Check that file is not being compacted
            if state.compaction.compacting_ssts.contains(sst_name) {
                tracing::warn!(sst_name, "Skipping delete of SST being compacted");
                self.retain_protected_sst_delete(sst_name);
                skipped_count += 1;
                continue;
            }

            // === BLOCKER #8 FIX: Check that file is not pinned by a snapshot ===
            if pinned_ssts.contains(sst_name) {
                tracing::warn!(sst_name, "Skipping delete of SST pinned by active snapshot");
                self.retain_protected_sst_delete(sst_name);
                skipped_count += 1;
                continue;
            }

            if hybrid_storage.is_some() {
                let Some(original) = state.manifest.retired_ssts.get(sst_name) else {
                    tracing::warn!(
                        sst_name,
                        "retaining remote SST without durable original identity"
                    );
                    continue;
                };
                if cloud_sst_deletes.len() >= MAX_SSTS_PER_DELETE_WORKER
                    || self.cloud_delete_workers.len() >= MAX_SST_DELETE_WORKERS
                {
                    self.retain_protected_sst_delete(sst_name);
                    skipped_count += 1;
                    continue;
                }
                if self.inflight_sst_deletes.lock().insert(sst_name.clone()) {
                    cloud_sst_deletes.push(original.clone());
                }
                continue;
            }

            if self.try_delete_local_sst(state, sst_name) {
                deleted_count += 1;
                if let Some(original) = state.manifest.retired_ssts.get(sst_name) {
                    local_confirmed.push(original.clone());
                }
            } else {
                skipped_count += 1;
            }
        }

        let (scheduled_count, failed) = hybrid_storage.map_or((0, 0), |storage| {
            self.schedule_cloud_sst_deletes(storage, Arc::clone(&state.fs), cloud_sst_deletes)
        });
        skipped_count += failed;

        self.completed_sst_deletes.lock().extend(local_confirmed);
        self.confirm_completed_sst_deletes(state);

        self.last_gc_run = Some(std::time::Instant::now());

        if deleted_count > 0 || scheduled_count > 0 || skipped_count > 0 {
            tracing::info!(
                deleted = deleted_count,
                scheduled = scheduled_count,
                skipped = skipped_count,
                "GC deletion batch complete"
            );
        }
    }

    /// Delete uploaded compaction outputs that no intent or manifest names.
    /// The local copies go first, so the caller can settle the job's disk
    /// reservation next. A worker then deletes exactly the objects that the
    /// job uploaded. What it cannot delete stays until the next open.
    pub(crate) fn delete_unpublished_outputs(
        &mut self,
        state: &RuntimeState,
        storage: Arc<cntryl_midge_storage::HybridStorage>,
        mut outputs: crate::runtime::actors::compaction::PreparedOutputsByName,
    ) {
        outputs.retain(|name, _| !state.manifest.files.iter().any(|file| file.name == *name));
        if outputs.is_empty() {
            return;
        }
        for name in outputs.keys() {
            let path = cntryl_midge_table::sst::fs::sst_key(name);
            match state.fs.remove_file(&path) {
                Ok(()) | Err(cntryl_midge_core::io::FsError::NotFound(_)) => {}
                Err(error) => {
                    tracing::warn!(name, %error, "retaining local copy of unpublished output");
                }
            }
        }
        self.reap_finished_cloud_delete_workers();
        let failpoint_gate = cntryl_midge_core::failpoints::worker_gate();
        let worker = std::thread::Builder::new()
            .name("midge-sst-gc".to_string())
            .spawn(move || {
                failpoint_gate.run(|| storage.cleanup_failed_outputs(&mut outputs));
            });
        match worker {
            // A name without a recorded identity cannot be retried.
            Ok(worker) => self.cloud_delete_workers.push(SstDeleteWorker {
                worker,
                names: Vec::new(),
                read_back_limit: ReadBackLimit::default(),
            }),
            Err(error) => tracing::warn!(%error, "retaining unpublished compaction outputs"),
        }
    }

    fn try_delete_local_sst(&mut self, state: &RuntimeState, name: &str) -> bool {
        let path = cntryl_midge_table::sst::fs::sst_key(name);
        match state.fs.remove_file(&path) {
            Ok(()) | Err(cntryl_midge_core::io::FsError::NotFound(_)) => true,
            Err(error) => {
                tracing::warn!(name, %error, "failed to delete obsolete local SST");
                self.queue_failed_cloud_deletes(std::iter::once(name.to_owned()));
                false
            }
        }
    }

    fn retain_protected_sst_delete(&mut self, name: &str) {
        if !self.pending_obsolete.iter().any(|pending| pending == name) {
            self.pending_obsolete.push_back(name.to_owned());
        }
        self.failed_delete_retry.defer();
    }

    fn schedule_cloud_sst_deletes(
        &mut self,
        storage: Arc<cntryl_midge_storage::HybridStorage>,
        fs: Arc<dyn cntryl_midge_core::io::Fs>,
        files: Vec<cntryl_midge_durability::metadata::FileMeta>,
    ) -> (usize, usize) {
        let scheduled = files.len();
        if files.is_empty() {
            return (0, 0);
        }
        let names = files
            .iter()
            .map(|file| file.name.clone())
            .collect::<Vec<_>>();
        let read_back_limit = ReadBackLimit::default();
        match Self::spawn_cloud_sst_delete_worker(
            storage,
            fs,
            files,
            SstDeleteWorkerState {
                #[cfg(test)]
                hold: self.hold_before_sst_delete.take(),
                #[cfg(test)]
                hold_after_failure: self.hold_after_failed_delete.take(),
                failed: Arc::clone(&self.failed_cloud_deletes),
                completed: Arc::clone(&self.completed_sst_deletes),
                inflight: Arc::clone(&self.inflight_sst_deletes),
                notifier: self.retry_notifier.clone(),
                publication_lock: self.publication_lock.clone(),
                read_backs: Arc::clone(&self.sst_read_backs),
                read_back_limit: Arc::clone(&read_back_limit),
            },
        ) {
            Ok(worker) => {
                self.cloud_delete_workers.push(SstDeleteWorker {
                    worker,
                    names,
                    read_back_limit,
                });
                (scheduled, 0)
            }
            Err(error) => {
                for name in &names {
                    self.inflight_sst_deletes.lock().remove(name);
                }
                tracing::warn!(%error, scheduled, "failed to schedule obsolete cloud SST deletion");
                self.queue_failed_cloud_deletes(names);
                (0, scheduled)
            }
        }
    }

    /// Get timestamp of last GC run
    #[cfg(test)]
    pub fn last_gc_run(&self) -> Option<std::time::Instant> {
        self.last_gc_run
    }

    fn defer_until_snapshot_acquisition_ends(&mut self, sst_names: &[String]) {
        for sst_name in sst_names {
            if !self
                .pending_obsolete
                .iter()
                .any(|pending| pending == sst_name)
            {
                self.pending_obsolete.push_back(sst_name.clone());
            }
        }
        tracing::debug!(
            deferred = sst_names.len(),
            "deferring SST GC while a snapshot acquisition is in progress"
        );
        // No retry is queued here: the worker channel is drained ahead of API
        // requests, so an immediate RetryGc would spin the event loop while
        // the acquiring caller waits on it. The acquisition requests the
        // retry on the API queue when it ends.
    }

    /// What still holds back deletion of retired SSTs.
    #[cfg(test)]
    pub(crate) fn describe_pending_deletes(&self) -> String {
        format!(
            "queued={:?}, failed={:?}, inflight={:?}, unconfirmed={}, manifest_reclamation={}, captures={}",
            self.pending_obsolete,
            self.failed_cloud_deletes.lock(),
            self.inflight_sst_deletes.lock(),
            self.completed_sst_deletes.lock().len(),
            self.has_manifest_reclamation(),
            self.publication_lock.pending_captures(),
        )
    }

    /// Retry files retained by a previous GC pass. A still-pinned file is
    /// requeued by `delete_ssts`; no restart is required after the last pin is
    /// released.
    pub fn retry_pending(
        &mut self,
        state: &mut RuntimeState,
        hybrid_storage: Option<Arc<cntryl_midge_storage::HybridStorage>>,
    ) {
        self.confirm_completed_sst_deletes(state);
        self.retry_retired_wal(state, hybrid_storage.as_deref());
        self.schedule_failed_cloud_delete_retry();
        if self.pending_obsolete.is_empty() {
            return;
        }
        let pending = self.pending_obsolete.drain(..).collect::<Vec<_>>();
        self.delete_ssts(state, &pending, hybrid_storage);
    }

    fn restore_durable_sst_deletes(&mut self, state: &RuntimeState, is_cloud: bool) {
        if self.durable_reclamation_restored {
            return;
        }
        self.durable_reclamation_restored = true;
        let names = state
            .manifest
            .retired_ssts
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        if is_cloud {
            // A local publication may have crashed before its cloud mirror.
            // Republish this exact state before releasing remote references.
            self.queue_manifest_reclamation(names);
            if self.has_manifest_reclamation() {
                self.defer_manifest_reclamation_retry();
            }
        } else {
            self.pending_obsolete.extend(names);
        }
    }

    fn confirm_completed_sst_deletes(&mut self, state: &mut RuntimeState) {
        let names = {
            let mut completed = self.completed_sst_deletes.lock();
            let count = completed.len().min(8);
            completed.drain(..count).collect::<Vec<_>>()
        };
        if names.is_empty() {
            return;
        }
        let result = Self::persist_delete_confirmations(state, &names);
        if let Err(error) = result {
            self.completed_sst_deletes.lock().extend(names);
            self.failed_delete_retry.defer();
            tracing::warn!(%error, "retaining durable SST deletion confirmations for retry");
        }
    }

    fn persist_delete_confirmations(
        state: &mut RuntimeState,
        files: &[cntryl_midge_durability::metadata::FileMeta],
    ) -> MidgeResult<()> {
        state.sync_metadata_with_journal()?;
        let edits = files
            .iter()
            .filter(|file| state.manifest.retired_ssts.contains_key(&file.name))
            .map(
                |file| cntryl_midge_durability::metadata::ManifestEdit::CompleteSstDelete {
                    file: file.clone(),
                },
            )
            .collect::<Vec<_>>();
        if edits.is_empty() {
            return Ok(());
        }
        let memory = state.is_memory_mode();
        let edit = cntryl_midge_durability::metadata::ManifestEdit::Batch(edits);
        let prepared = state.manifest.prepare_edit(&edit)?;
        let appended = if memory {
            Ok(None)
        } else {
            state
                .manifest_store
                .append_for(
                    cntryl_midge_durability::metadata::accounting::Origin::Administration,
                    &edit,
                )
                .map(Some)
        };
        match appended {
            Ok(id) => {
                prepared.commit();
                if let Some(id) = id {
                    state.manifest.note_applied_journal_edit(id);
                }
                Ok(())
            }
            Err(error) => {
                drop(prepared);
                let _ = state.reload_persisted_metadata();
                Err(error)
            }
        }
    }

    pub(crate) fn enqueue_retired_wal(
        &mut self,
        retired: &crate::runtime::wal_history::RetiredWal,
    ) {
        self.pending_retired_wal
            .extend(retired.pending.iter().copied());
    }

    pub(crate) fn retry_retired_wal(
        &mut self,
        state: &mut RuntimeState,
        storage: Option<&cntryl_midge_storage::HybridStorage>,
    ) {
        let publication_lock = self.publication_lock.clone();
        let turn = publication_lock.lock_for(Duration::ZERO);
        if turn.is_none() || publication_lock.pending_captures() != 0 {
            if !self.pending_retired_wal.is_empty() {
                self.retired_wal_retry.defer();
            }
            return;
        }
        self.retry_retired_wal_under_local_turn(state, storage);
    }

    fn retry_retired_wal_under_local_turn(
        &mut self,
        state: &mut RuntimeState,
        storage: Option<&cntryl_midge_storage::HybridStorage>,
    ) {
        let Some(wal) = state.wal.history.segment_files() else {
            return;
        };
        self.retired_wal_retry.clear();
        let mut retained = VecDeque::new();
        while let Some((id, bytes)) = self.pending_retired_wal.pop_front() {
            // The durable ledger, not a callback, authorizes every unlink.
            if id >= state.wal.history.ledger().log_start() {
                retained.push_back((id, bytes));
                continue;
            }
            match wal.remove_file(&cntryl_midge_core::io::FsPath::new(
                cntryl_midge_durability::wal::segment_file_name(id),
            )) {
                Ok(()) | Err(cntryl_midge_core::io::FsError::NotFound(_)) => {
                    if let Some(storage) = storage {
                        storage.release_local_wal_bytes(bytes);
                    }
                }
                Err(error) => {
                    state.mark_persistence_anomaly();
                    tracing::warn!(segment_id=id, %error, "retaining ignored WAL file for GC retry");
                    retained.push_back((id, bytes));
                }
            }
        }
        self.pending_retired_wal = retained;
        if !self.pending_retired_wal.is_empty() {
            self.retired_wal_retry.defer();
        }
    }

    pub fn queue_manifest_reclamation(&mut self, names: impl IntoIterator<Item = String>) {
        for name in names {
            if !self
                .pending_manifest_reclamation
                .iter()
                .any(|pending| pending == &name)
            {
                self.pending_manifest_reclamation.push_back(name);
            }
        }
    }

    #[must_use]
    pub fn has_manifest_reclamation(&self) -> bool {
        !self.pending_manifest_reclamation.is_empty()
    }

    /// Names queued now. A mirror job captures its control cut after this
    /// snapshot, so only these names are covered by that job's publication.
    #[must_use]
    pub fn manifest_reclamation_snapshot(&self) -> Vec<String> {
        self.pending_manifest_reclamation.iter().cloned().collect()
    }

    /// Release only the names that a completed publication covered. Names
    /// queued after that publication captured its cut stay queued, and another
    /// attempt is armed so the next mirror can cover and release them.
    pub fn take_covered_manifest_reclamation(&mut self, covered: &[String]) -> Vec<String> {
        let covered = covered.iter().collect::<std::collections::HashSet<_>>();
        let (released, retained): (VecDeque<String>, VecDeque<String>) = self
            .pending_manifest_reclamation
            .drain(..)
            .partition(|name| covered.contains(name));
        self.pending_manifest_reclamation = retained;
        if self.pending_manifest_reclamation.is_empty() {
            self.manifest_reclamation_retry.clear();
        } else {
            self.manifest_reclamation_retry.defer();
        }
        released.into_iter().collect()
    }

    /// Start an explicit or scheduled publication attempt. A failure must arm
    /// a new retry before returning; success drains the queue.
    pub fn begin_manifest_reclamation_attempt(&mut self) {
        self.manifest_reclamation_retry.clear();
        self.manifest_reclamation_contention_deferrals = 0;
    }

    /// Re-arm the retry because another publication owner is active, and
    /// return how many consecutive deferrals this makes.
    pub fn defer_manifest_reclamation_for_contention(&mut self) -> u32 {
        self.manifest_reclamation_retry.defer();
        self.manifest_reclamation_contention_deferrals = self
            .manifest_reclamation_contention_deferrals
            .saturating_add(1);
        self.manifest_reclamation_contention_deferrals
    }

    /// Retain the queued reclamation and arrange another callerless attempt.
    pub fn defer_manifest_reclamation_retry(&mut self) {
        // This also owns discovery failures that occur before any names can be
        // queued (for example, a failed reclamation journal append).
        self.manifest_reclamation_retry.defer();
    }

    #[must_use]
    pub fn manifest_reclamation_retry_due(&self) -> bool {
        self.manifest_reclamation_retry.is_scheduled() && self.manifest_reclamation_retry.is_ready()
    }

    /// Return the duration until the next failed cloud-delete retry, if one is
    /// scheduled. The event loop folds this into its idle wakeup deadline.
    #[must_use]
    pub fn retry_deadline_timeout(&self) -> Option<Duration> {
        [
            self.failed_delete_retry.remaining(),
            self.retired_wal_retry.remaining(),
            self.manifest_reclamation_retry.remaining(),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// Retry only failures that came back from an asynchronous cloud worker.
    /// Pinned files remain on the explicit snapshot-release path above, which
    /// means releasing a pin does not have to wait for unrelated cloud retry
    /// backoff.
    pub fn retry_failed_cloud_deletes_if_due(
        &mut self,
        state: &mut RuntimeState,
        hybrid_storage: Option<Arc<cntryl_midge_storage::HybridStorage>>,
    ) {
        self.restore_durable_sst_deletes(state, hybrid_storage.is_some());
        self.confirm_completed_sst_deletes(state);
        if self.retired_wal_retry.is_scheduled() && self.retired_wal_retry.is_ready() {
            self.retry_retired_wal(state, hybrid_storage.as_deref());
        }
        self.schedule_failed_cloud_delete_retry();

        if !self.failed_delete_retry.is_scheduled() {
            return;
        }
        if !self.failed_delete_retry.is_ready() {
            return;
        }

        let failed = self
            .failed_cloud_deletes
            .lock()
            .drain(..)
            .collect::<Vec<_>>();
        self.failed_delete_retry.clear();
        if !failed.is_empty() {
            self.delete_ssts(state, &failed, hybrid_storage.clone());
        }
        if !self.pending_obsolete.is_empty() {
            self.retry_pending(state, hybrid_storage);
        }
    }

    /// Let the running workers read files back for at most `budget` more.
    ///
    /// A file that is not verified by then stays and is queued again. What was
    /// read is kept, so a handoff that does not happen loses no work.
    pub(crate) fn limit_read_backs(&self, budget: Duration) {
        for owned in &self.cloud_delete_workers {
            let _ = owned
                .read_back_limit
                .set(OperationDeadline::from_budget(budget));
        }
    }

    /// Join every cloud delete worker before runtime shutdown can release the
    /// storage lease. This is intentionally blocking: an in-flight delete is
    /// storage mutation and must finish while the old fencing epoch is valid.
    pub fn shutdown_workers(&mut self) {
        let mut failed = Vec::new();
        for owned in self.cloud_delete_workers.drain(..) {
            if let Ok(()) = owned.worker.join() {
                tracing::debug!("cloud SST GC worker joined");
            } else {
                failed.extend(owned.names);
                tracing::warn!("cloud SST GC worker panicked during join");
            }
        }
        self.retain_panicked_deletes(failed);
    }

    pub(crate) fn cloud_deletes_settled(&mut self) -> bool {
        self.reap_finished_cloud_delete_workers();
        self.cloud_delete_workers.is_empty()
    }

    fn reap_finished_cloud_delete_workers(&mut self) {
        let mut still_running = Vec::new();
        let mut failed = Vec::new();
        for owned in self.cloud_delete_workers.drain(..) {
            if owned.worker.is_finished() {
                if let Ok(()) = owned.worker.join() {
                    tracing::debug!("cloud SST GC worker completed");
                } else {
                    failed.extend(owned.names);
                    tracing::warn!("cloud SST GC worker panicked");
                }
            } else {
                still_running.push(owned);
            }
        }
        self.cloud_delete_workers = still_running;
        self.retain_panicked_deletes(failed);
    }

    fn retain_panicked_deletes(&mut self, names: Vec<String>) {
        for name in &names {
            self.inflight_sst_deletes.lock().remove(name);
        }
        self.queue_failed_cloud_deletes(names);
    }

    /// Import worker failures and arm a bounded retry. The queue is shared
    /// with workers because a worker can fail after the runtime has returned
    /// from the initiating delete request.
    fn schedule_failed_cloud_delete_retry(&mut self) {
        if self.failed_cloud_deletes.lock().is_empty() {
            return;
        }

        if !self.failed_delete_retry.is_scheduled() {
            self.failed_delete_retry.defer();
        }
    }

    /// Queue a failed deletion without mutating manifest state. The next event
    /// loop idle deadline will retry it; retention is safer than deleting on
    /// uncertain failure.
    fn queue_failed_cloud_deletes(&mut self, names: impl IntoIterator<Item = String>) {
        let mut failed = self.failed_cloud_deletes.lock();
        let mut inserted = false;
        for name in names {
            if !failed.iter().any(|pending| pending == &name) {
                failed.push_back(name);
                inserted = true;
            }
        }
        drop(failed);

        if inserted && !self.failed_delete_retry.is_scheduled() {
            self.failed_delete_retry.defer();
        }
    }

    fn spawn_cloud_sst_delete_worker(
        storage: Arc<cntryl_midge_storage::HybridStorage>,
        fs: Arc<dyn cntryl_midge_core::io::Fs>,
        ssts: Vec<cntryl_midge_durability::metadata::FileMeta>,
        completion: SstDeleteWorkerState,
    ) -> MidgeResult<JoinHandle<()>> {
        let failpoint_gate = cntryl_midge_core::failpoints::worker_gate();
        std::thread::Builder::new()
            .name("midge-sst-gc".to_string())
            .spawn(move || failpoint_gate.run(|| {
                let storage = CloudPersistence::new(storage);
                #[cfg(test)]
                if let Some(hold) = &completion.hold {
                    let _ = hold.recv();
                }
                for file in ssts {
                    let sst_name = file.name.clone();
                    if let Err(error) = Self::delete_cloud_and_local_sst(&storage, &fs, &file, &completion) {
                        tracing::warn!(
                            sst_name,
                            %error,
                            "Failed to delete obsolete SST from cloud storage; keeping local orphan for retry"
                        );
                        // Before the name is queued: a retry skips a name that
                        // is in flight, and nothing would queue it again.
                        completion.inflight.lock().remove(&sst_name);
                        Self::queue_worker_failed_delete(
                            &completion.failed,
                            completion.notifier.as_ref(),
                            sst_name,
                        );
                        #[cfg(test)]
                        if let Some(hold) = &completion.hold_after_failure {
                            let _ = hold.recv();
                        }
                        continue;
                    }

                    completion.completed.lock().push_back(file);
                    completion.inflight.lock().remove(&sst_name);
                    if let Some(notifier) = &completion.notifier {
                        let _ = notifier.try_send(RuntimeMsg::RetryGc);
                    }
                }
            }))
            .map_err(|error| cntryl_midge_core::common::MidgeError::Internal(error.to_string()))
    }

    fn delete_cloud_and_local_sst(
        storage: &CloudPersistence,
        fs: &Arc<dyn cntryl_midge_core::io::Fs>,
        file: &cntryl_midge_durability::metadata::FileMeta,
        worker: &SstDeleteWorkerState,
    ) -> MidgeResult<()> {
        let check_pending_captures = || match worker.publication_lock.pending_captures() {
            0 => Ok(()),
            _ => Err(MidgeError::Busy(
                "SST reclamation retains admitted metadata cuts".into(),
            )),
        };
        // This check only saves a read-back. The one that counts comes later.
        check_pending_captures()?;
        // The read-back can take minutes, so it does not hold the lock that
        // each metadata capture needs.
        let mut read_back = worker
            .read_backs
            .lock()
            .remove(&file.name)
            .unwrap_or_default();
        let stop = || {
            worker
                .read_back_limit
                .get()
                .is_some_and(OperationDeadline::is_expired)
        };
        let verified = storage.verify_retired_sst_object(file, &mut read_back, stop);
        let deleted = verified.and_then(|verified| {
            let _turn = worker
                .publication_lock
                .lock_after_captures(storage.storage_io_timeout())
                .ok_or_else(|| {
                    MidgeError::Timeout("SST reclamation waits for metadata capture".into())
                })?;
            check_pending_captures()?;
            // Admission cannot begin between the final pending-cut check and
            // either physical effect. An already admitted cut retains both
            // copies. The provider refuses to delete any other version than
            // the verified one.
            if let Some(verified) = &verified {
                storage.delete_verified_retired_sst(verified)?;
            }
            Self::remove_local_sst(storage, fs, &file.name)
        });
        if deleted.is_err() {
            worker
                .read_backs
                .lock()
                .insert(file.name.clone(), read_back);
        }
        deleted
    }

    fn remove_local_sst(
        storage: &CloudPersistence,
        fs: &Arc<dyn cntryl_midge_core::io::Fs>,
        name: &str,
    ) -> MidgeResult<()> {
        let path = cntryl_midge_table::sst::fs::sst_key(name);
        let resident = fs.metadata(&path).ok().map_or(0, |metadata| metadata.len);
        match fs.remove_file(&path) {
            Ok(()) => storage.release_local_sst_bytes(resident),
            Err(cntryl_midge_core::io::FsError::NotFound(_)) => {}
            Err(error) => return Err(error.into_midge()),
        }
        Ok(())
    }

    fn queue_worker_failed_delete(
        failed_cloud_deletes: &parking_lot::Mutex<VecDeque<String>>,
        retry_notifier: Option<&crossbeam::channel::Sender<RuntimeMsg>>,
        sst_name: String,
    ) {
        let inserted = {
            let mut failed = failed_cloud_deletes.lock();
            if failed.iter().any(|pending| pending == &sst_name) {
                false
            } else {
                failed.push_back(sst_name);
                true
            }
        };

        if let (true, Some(notifier)) = (inserted, retry_notifier) {
            let _ = notifier.try_send(RuntimeMsg::RetryGc);
        }
    }
}

impl Default for GcActor {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for GcActor {
    fn drop(&mut self) {
        self.limit_read_backs(Duration::ZERO);
        self.shutdown_workers();
    }
}

#[cfg(test)]
mod durable_delete_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge_storage::{cloud::CloudStorage, HybridStorage};
    use std::time::Instant;

    #[test]
    fn should_unlink_wal_only_below_the_durable_ledger_log_start() {
        // Arrange
        let device = cntryl_midge_core::simulation::crash_fs::CrashDevice::new();
        let wal = cntryl_midge_core::io::subdirectory(
            Arc::new(device.fs()),
            cntryl_midge_durability::wal::WAL_DIR,
        );
        let mut state = RuntimeState::new("/tmp/midge-gc-retirement".into(), true);
        state.wal.history =
            crate::runtime::wal_history::WalHistory::open(wal.clone(), 1, 0).unwrap();
        crate::runtime::wal_history::fixture::rotate(&mut state.wal.history).unwrap();
        let name =
            cntryl_midge_core::io::FsPath::new(cntryl_midge_durability::wal::segment_file_name(1));
        let mut actor = GcActor::new();
        actor.enqueue_retired_wal(&crate::runtime::wal_history::RetiredWal {
            pending: vec![(1, 0)],
        });

        // Act
        actor.retry_retired_wal(&mut state, None);

        assert!(wal.exists(&name).unwrap());
        assert_eq!(actor.pending_retired_wal.len(), 1);

        // Retry after the ledger makes the same physical cleanup authoritative.
        state.wal.history.retire_below(2).unwrap();
        actor.retry_retired_wal(&mut state, None);

        // Assert
        assert!(!wal.exists(&name).unwrap());
        assert!(actor.pending_retired_wal.is_empty());
    }

    #[test]
    fn should_release_local_wal_bytes_once_after_a_failed_unlink_is_retried() {
        use cntryl_midge_core::simulation::crash_fs::{
            CrashDevice, Fault, FaultEffect, FaultError, FaultOp,
        };
        // Arrange
        let device = CrashDevice::new();
        let wal = cntryl_midge_core::io::subdirectory(
            Arc::new(device.fs()),
            cntryl_midge_durability::wal::WAL_DIR,
        );
        let mut state = RuntimeState::new("/tmp/midge-gc-accounting".into(), true);
        state.wal.history =
            crate::runtime::wal_history::WalHistory::open(wal.clone(), 1, 0).unwrap();
        crate::runtime::wal_history::fixture::rotate(&mut state.wal.history).unwrap();
        let retired = state.wal.history.retire_below(2).unwrap();
        let bytes = retired.pending[0].1;
        let storage = HybridStorage::with_policy(
            Arc::new(CloudStorage::with_mock()),
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        );
        storage.enable_ephemeral_sst_cache(1024);
        storage.admit_local_wal_bytes(bytes).unwrap();
        assert_eq!(storage.budget_snapshot().usage.wal_bytes, bytes);
        let fault = device.inject(Fault {
            op: FaultOp::RemoveFile,
            path: format!("wal/{}", cntryl_midge_durability::wal::segment_file_name(1)),
            nth: 1,
            effect: FaultEffect::Before,
            error: FaultError::Io,
        });
        let mut actor = GcActor::new();
        actor.enqueue_retired_wal(&retired);

        // Act
        actor.retry_retired_wal(&mut state, Some(&storage));

        assert!(device.fired(fault));
        assert_eq!(storage.budget_snapshot().usage.wal_bytes, bytes);
        assert_eq!(actor.pending_retired_wal.len(), 1);

        // Retry the retained target, then confirm an extra retry cannot release twice.
        actor.retry_retired_wal(&mut state, Some(&storage));
        actor.retry_retired_wal(&mut state, Some(&storage));

        // Assert
        assert_eq!(storage.budget_snapshot().usage.wal_bytes, 0);
        assert!(actor.pending_retired_wal.is_empty());
    }

    #[test]
    fn should_not_block_worker_when_retry_notification_queue_is_full() {
        // Arrange
        let failed = parking_lot::Mutex::new(VecDeque::new());
        let (notifier, receiver) = crossbeam::channel::bounded(1);
        notifier
            .send(RuntimeMsg::RetryGc)
            .expect("fill notifier queue");
        let (completed_tx, completed_rx) = std::sync::mpsc::sync_channel(1);

        // Act
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                GcActor::queue_worker_failed_delete(&failed, Some(&notifier), "orphan.sst".into());
                completed_tx.send(()).expect("report worker completion");
            });

            // Assert
            assert!(
                completed_rx
                    .recv_timeout(Duration::from_millis(100))
                    .is_ok(),
                "a saturated runtime queue must not strand the GC worker"
            );
            drop(receiver);
            worker.join().expect("join notification worker");
        });
    }

    #[test]
    fn should_keep_a_published_file_when_deleting_unpublished_outputs() {
        // Arrange: the manifest names one of the two outputs.
        let temp = tempfile::tempdir().expect("temp dir");
        let mut state = RuntimeState::new(temp.path().to_path_buf(), false);
        std::fs::create_dir_all(state.host_sst_dir()).expect("sst dir");
        let outputs = [1, 2].map(|generation| {
            let name = cntryl_midge_core::cloud_layout::file_name(0, 1, generation);
            std::fs::write(state.host_sst_dir().join(&name), b"output").expect("local output");
            let metadata = cntryl_midge_durability::metadata::FileMeta {
                name: name.clone(),
                level: 1,
                ..Default::default()
            };
            let output = crate::runtime::actors::compaction::PreparedCompactionOutput {
                local: None,
                metadata: (&metadata).into(),
                proof: None,
            };
            (name, output)
        });
        let [published, unpublished] = [0, 1].map(|index: usize| outputs[index].0.clone());
        state.manifest.add_file((&outputs[0].1.metadata).into());
        let storage = Arc::new(HybridStorage::with_policy(
            Arc::new(CloudStorage::with_mock()),
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        ));
        let mut actor = GcActor::new();

        // Act
        actor.delete_unpublished_outputs(&state, storage, outputs.into_iter().collect());
        actor.shutdown_workers();

        // Assert
        assert!(state.host_sst_dir().join(published).exists());
        assert!(!state.host_sst_dir().join(unpublished).exists());
    }

    #[test]
    fn should_defer_gc_instead_of_blocking_when_snapshot_acquisition_is_in_progress() {
        // Arrange: an API thread holds the acquisition guard while it waits on
        // the event loop. GC runs on that same event loop, so blocking here
        // is a deadlock until the response timeout breaks it.
        let temp = tempfile::tempdir().expect("temp dir");
        let mut state = RuntimeState::new(temp.path().to_path_buf(), false);
        std::fs::create_dir_all(state.host_sst_dir()).expect("sst dir");
        let name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
        let path = state.host_sst_dir().join(&name);
        std::fs::write(&path, b"obsolete").expect("obsolete SST");
        let (notifier, notifications) = crossbeam::channel::unbounded();
        let mut actor = GcActor::new();
        actor.set_retry_notifier(Some(notifier));
        let pins = Arc::clone(&state.snapshot_pins);
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _acquisition = pins.begin_acquisition(0);
            held_tx.send(()).expect("report guard held");
            std::thread::sleep(Duration::from_secs(2));
        });
        held_rx.recv().expect("acquisition guard held");

        // Act
        let started = Instant::now();
        actor.delete_ssts(&mut state, std::slice::from_ref(&name), None);
        let elapsed = started.elapsed();

        // Assert
        assert!(
            elapsed < Duration::from_secs(1),
            "GC blocked {elapsed:?} on an in-progress snapshot acquisition"
        );
        assert!(path.exists(), "a deferred GC must retain the file");
        assert!(
            notifications.try_recv().is_err(),
            "GC must not queue a worker retry that preempts the waiting caller"
        );
        holder.join().expect("join acquisition holder");
        assert!(
            state.snapshot_pins.take_gc_deferred(),
            "the ended acquisition must see that GC deferred behind it"
        );
        actor.retry_pending(&mut state, None);
        assert!(
            !path.exists(),
            "the deferred file is deleted once acquisition ends"
        );
    }

    #[test]
    fn should_initialize_gc_actor_with_no_last_run() {
        // Arrange
        // (no setup needed)

        // Act
        let actor = GcActor::new();

        // Assert
        assert!(actor.last_gc_run().is_none());
    }

    #[test]
    fn should_record_gc_run_timestamp_when_delete_ssts_runs() {
        // Arrange
        let mut actor = GcActor::new();
        let mut state = RuntimeState::new("/tmp/test_midge_gc".into(), true);
        assert!(actor.last_gc_run().is_none());

        // Act - the real deletion pass, not a direct field write
        actor.delete_ssts(&mut state, &[], None);

        // Assert
        assert!(actor.last_gc_run().is_some());
    }

    #[test]
    fn should_advance_timestamp_on_successive_gc_runs() {
        // Arrange
        let mut actor = GcActor::new();
        let mut state = RuntimeState::new("/tmp/test_midge_gc".into(), true);

        // Act
        actor.delete_ssts(&mut state, &[], None);
        let first_run = actor.last_gc_run().expect("first run recorded");

        std::thread::sleep(std::time::Duration::from_millis(1));
        actor.delete_ssts(&mut state, &[], None);
        let second_run = actor.last_gc_run().expect("second run recorded");

        // Assert - each real run advances the timestamp monotonically
        assert!(second_run > first_run);
    }
}
