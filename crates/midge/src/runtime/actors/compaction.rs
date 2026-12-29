//! Compaction Actor - handles SST compaction
//!
//! Responsible for:
//! - Detecting when compaction is needed
//! - Planning and executing compaction jobs
//! - Merging SST files across levels

use super::super::state::RuntimeState;
use crate::compaction::{Compactor, LeveledCompactionConfig};
use crate::runtime::{next_request_id, RuntimeMsg};
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_core::io::FsError;
#[cfg(test)]
use cntryl_midge_core::types::EntryType;
use cntryl_midge_table::sst::SstFactory;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// The compaction factory is rooted at the SST directory, so compaction names
/// its inputs, outputs and repair scratch relative to it; outputs land at its
/// top level.
const OUTPUT_DIR: &str = "";
mod local;
mod moves;

#[cfg(test)]
#[path = "compaction/publication_tests.rs"]
mod publication_tests;

#[cfg(test)]
#[path = "compaction/publication_budget_tests.rs"]
mod publication_budget_tests;

#[cfg(test)]
#[path = "compaction/publication_error_tests.rs"]
mod publication_error_tests;

pub(crate) mod publication;

mod concurrent;
#[path = "compaction/jobs.rs"]
mod jobs;
#[path = "compaction/pool.rs"]
mod pool;
pub use concurrent::CompactionActor;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompactionMode {
    Background,
    Critical,
    Manual,
}

/// A finished compaction partition, summarized where it was written.
///
/// Filesystem writers supply the finalized bounds and CRC. Capability fallback
/// verification remains on the worker, as does exact source validation/upload.
#[derive(Clone)]
pub(crate) struct PreparedCompactionOutput {
    pub(crate) scratch: Option<Arc<local::CloudStaging>>,
    pub(crate) metadata: cntryl_midge_durability::metadata::intent::FileMeta,
    /// Proof of the exact V6 candidate read back on the compute worker.
    pub(crate) local: Option<cntryl_midge_durability::selection::table::VerifiedTable>,
    /// Present only for a partition already uploaded to the authoritative
    /// cloud. A local-only partition has nothing to prove remotely.
    pub(crate) proof: Option<cntryl_midge_storage::hybrid::backend::GuardedObjectProof>,
}

pub(crate) type PreparedOutputsByName = std::collections::HashMap<String, PreparedCompactionOutput>;

type PreparedCompactionOutputs = Arc<parking_lot::Mutex<PreparedOutputsByName>>;

fn cleanup_failed_prepared_outputs(
    prepared: &PreparedCompactionOutputs,
    storage: Option<&Arc<dyn CompactionStorage>>,
) {
    let Some(storage) = storage else {
        return;
    };
    // Never hold the registry mutex across provider work: the event loop can
    // still inspect the active job while its owned compute task cleans up.
    let mut outputs = std::mem::take(&mut *prepared.lock());
    storage.cleanup_failed_outputs(&mut outputs);
    prepared.lock().extend(outputs);
}

#[derive(Clone, Copy)]
pub(crate) struct CompactionOutputAdmission<'a> {
    budget: &'a cntryl_midge_core::common::resource_budget::ResourceBudget,
    manual_deadline: Option<OperationDeadline>,
    finalized: Option<&'a cntryl_midge_table::sst::traits::FinalizedSst>,
}

#[derive(Clone, Copy)]
struct CompactionOutputWork<'a> {
    /// Local V6 output staging, with inputs from the selected local or cloud catalog.
    local: Option<&'a local::Compute>,
    prepared: &'a PreparedCompactionOutputs,
    manual_deadline: Option<OperationDeadline>,
    budget: Option<&'a cntryl_midge_core::common::resource_budget::ResourceBudget>,
    grandparent_overlap_rolls: &'a Arc<std::sync::atomic::AtomicU64>,
    staging_token: Option<cntryl_midge_storage::hybrid::actor::StorageReservationToken>,
}

impl CompactionOutputWork<'_> {
    fn record_selected(
        self,
        factory: &cntryl_midge_durability::selection::local::TableFactory<'_>,
        name: &str,
        level: u32,
        budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
    ) -> MidgeResult<()> {
        let mut output = local::verify(factory, name, level, budget)?;
        let private = self.local.and_then(|compute| compute.scratch.as_ref());
        if let (Some(scratch), Some(proof)) = (private, &output.local) {
            scratch.completed(proof);
            output.scratch = Some(scratch.clone());
        }
        self.prepared.lock().insert(name.to_owned(), output);
        cntryl_midge_core::failpoints::fail_point!(
            "midge::compaction::after_private_output_verified"
        );
        Ok(())
    }

    fn resources(
        self,
        plan: &crate::compaction::CompactionPlan,
        source_fan_in: usize,
        storage: Option<&dyn CompactionStorage>,
    ) -> crate::compaction::CompactionResources {
        let target_sst_size = storage.map_or(plan.target_sst_size, |storage| {
            plan.target_sst_size
                .min(storage.immutable_file_partition_target(plan.compaction_memory_limit))
        });
        let budget = self
            .budget
            .cloned()
            .or_else(|| storage.and_then(CompactionStorage::maintenance_memory))
            .unwrap_or_else(|| {
                cntryl_midge_core::common::resource_budget::ResourceBudget::new(
                    plan.compaction_memory_limit,
                )
            });
        crate::compaction::CompactionResources {
            target_sst_size,
            source_fan_in,
            budget,
            grandparent_overlap_rolls: Some(Arc::clone(self.grandparent_overlap_rolls)),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CompactionAbortCause {
    Shutdown,
    ManualDeadline,
}

fn combined_compaction_abort<'a>(
    shutdown: Option<&'a dyn Fn() -> bool>,
    deadline: Option<OperationDeadline>,
    observed: &'a std::cell::Cell<Option<CompactionAbortCause>>,
) -> impl Fn() -> bool + 'a {
    move || {
        if observed.get().is_some() {
            return true;
        }
        let cause = if shutdown.is_some_and(|check| check()) {
            Some(CompactionAbortCause::Shutdown)
        } else if deadline.is_some_and(|deadline| deadline.is_expired()) {
            Some(CompactionAbortCause::ManualDeadline)
        } else {
            None
        };
        observed.set(cause);
        cause.is_some()
    }
}

fn check_manual_deadline(deadline: Option<OperationDeadline>, context: &str) -> MidgeResult<()> {
    if deadline.is_some_and(|deadline| deadline.is_expired()) {
        return Err(MidgeError::Timeout(format!(
            "manual compaction deadline exhausted {context}"
        )));
    }
    Ok(())
}

/// Storage capabilities required by compaction. Keeping this contract beside
/// the consumer prevents the actor from depending on the complete hybrid
/// storage coordinator.
pub(crate) trait CompactionStorage: Send + Sync {
    fn ephemeral_sst_cache_enabled(&self) -> bool;
    fn max_local_bytes(&self) -> u64;
    fn open_staging(
        &self,
    ) -> Result<
        cntryl_midge_storage::hybrid::actor::StorageReservationToken,
        cntryl_midge_storage::hybrid::actor::ReservationResult,
    >;
    fn grow_staging(
        &self,
        token: cntryl_midge_storage::hybrid::actor::StorageReservationToken,
        required: u64,
    ) -> Result<(), cntryl_midge_storage::hybrid::actor::ReservationResult>;
    fn plan(
        &self,
        input_sizes: &[u64],
    ) -> cntryl_midge_storage::hybrid::actor::StorageReservationToken;
    fn retain_inputs(
        &self,
        token: cntryl_midge_storage::hybrid::actor::StorageReservationToken,
        output_sizes: &[u64],
    );
    fn abort(&self, token: cntryl_midge_storage::hybrid::actor::StorageReservationToken);
    /// Keep the charge for staging whose removal is unproven.
    fn retain_staging(&self, token: cntryl_midge_storage::hybrid::actor::StorageReservationToken);
    fn maintenance_memory(
        &self,
    ) -> Option<cntryl_midge_core::common::resource_budget::ResourceBudget>;
    fn immutable_file_partition_target(&self, pool: usize) -> usize;
    fn stage_output_partition(
        &self,
        fs: &Arc<dyn cntryl_midge_core::io::Fs>,
        cf_id: u32,
        level: u32,
        name: &str,
        path: &std::path::Path,
        admission: CompactionOutputAdmission<'_>,
    ) -> MidgeResult<PreparedCompactionOutput>;
    /// Retain any uncertain residue; only the failed compute task's original
    /// immutable identities can authorize cleanup of its unpublished outputs.
    fn cleanup_failed_outputs(
        &self,
        outputs: &mut std::collections::HashMap<String, PreparedCompactionOutput>,
    );
}

impl CompactionStorage for cntryl_midge_storage::HybridStorage {
    fn cleanup_failed_outputs(
        &self,
        outputs: &mut std::collections::HashMap<String, PreparedCompactionOutput>,
    ) {
        // Cleanup is a separate ownership obligation, not an extension of the
        // expired caller/publication deadline. The compute task remains joined
        // before lease release, and every DELETE checks current write authority.
        let deadline = OperationDeadline::from_budget(self.storage_io_timeout());
        outputs.retain(|name, output| {
            let Some(proof) = &output.proof else {
                return true;
            };
            let attempt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.delete_unpublished_object_within(proof, &deadline)
            }));
            match attempt {
                Ok(Ok(())) => false,
                Ok(Err(error)) => {
                    tracing::warn!(name, %error, "retaining uncertain failed compaction output");
                    true
                }
                Err(_) => {
                    tracing::warn!(
                        name,
                        "retaining failed compaction output after cleanup panic"
                    );
                    true
                }
            }
        });
    }

    fn ephemeral_sst_cache_enabled(&self) -> bool {
        self.ephemeral_sst_cache_enabled()
    }

    fn max_local_bytes(&self) -> u64 {
        self.budget_snapshot().max_local_bytes
    }

    fn open_staging(
        &self,
    ) -> Result<
        cntryl_midge_storage::hybrid::actor::StorageReservationToken,
        cntryl_midge_storage::hybrid::actor::ReservationResult,
    > {
        self.reserve_compaction_staging_with_token(0)
    }

    fn grow_staging(
        &self,
        token: cntryl_midge_storage::hybrid::actor::StorageReservationToken,
        required: u64,
    ) -> Result<(), cntryl_midge_storage::hybrid::actor::ReservationResult> {
        self.grow_compaction_staging(token, required)
    }

    fn plan(
        &self,
        input_sizes: &[u64],
    ) -> cntryl_midge_storage::hybrid::actor::StorageReservationToken {
        self.compaction_planned_with_token(input_sizes)
    }

    fn retain_inputs(
        &self,
        token: cntryl_midge_storage::hybrid::actor::StorageReservationToken,
        output_sizes: &[u64],
    ) {
        self.compaction_inputs_retained_with_token(token, output_sizes);
    }

    fn abort(&self, token: cntryl_midge_storage::hybrid::actor::StorageReservationToken) {
        self.compaction_aborted_with_token(token);
    }

    fn retain_staging(&self, token: cntryl_midge_storage::hybrid::actor::StorageReservationToken) {
        self.retain_failed_compaction(token);
    }

    fn maintenance_memory(
        &self,
    ) -> Option<cntryl_midge_core::common::resource_budget::ResourceBudget> {
        self.maintenance_memory()
    }

    fn immutable_file_partition_target(&self, pool: usize) -> usize {
        cntryl_midge_storage::HybridStorage::immutable_file_partition_target(self, pool)
    }

    fn stage_output_partition(
        &self,
        fs: &Arc<dyn cntryl_midge_core::io::Fs>,
        cf_id: u32,
        level: u32,
        name: &str,
        path: &std::path::Path,
        admission: CompactionOutputAdmission<'_>,
    ) -> MidgeResult<PreparedCompactionOutput> {
        let (metadata, size, crc) =
            summarize_output_partition(fs, cf_id, level, name, path, admission)?;
        let key = cntryl_midge_core::cloud_layout::object_key(name);
        let fs_path = cntryl_midge_table::sst::fs::fs_relative_sst_path(fs, path)?;
        let source = cntryl_midge_storage::hybrid::backend::ImmutableFileSource {
            key: &key,
            fs: fs.as_ref(),
            path: &fs_path,
            size,
            checksum: crc,
        };
        let proof = if let Some(deadline) = admission.manual_deadline {
            self.publish_immutable_file_within(source, admission.budget, &deadline)?
        } else {
            self.publish_immutable_file(source, admission.budget)?
        };
        // Input authority has not changed. If the job fails, the completion
        // path deletes this unreferenced object; it cannot lose an input.
        if self.ephemeral_sst_cache_enabled() {
            fs.remove_file(&fs_path).map_err(FsError::into_midge)?;
        }
        Ok(PreparedCompactionOutput {
            scratch: None,
            metadata,
            local: None,
            proof: Some(proof),
        })
    }
}

/// Summarize a finished partition into publishable metadata on the worker.
///
/// The trait implementation below owns remote staging; local-only compaction
/// takes this same worker-side path without creating a remote proof.
fn summarize_output_partition(
    fs: &Arc<dyn cntryl_midge_core::io::Fs>,
    cf_id: u32,
    level: u32,
    name: &str,
    path: &std::path::Path,
    admission: CompactionOutputAdmission<'_>,
) -> MidgeResult<(
    cntryl_midge_durability::metadata::intent::FileMeta,
    u64,
    u32,
)> {
    check_manual_deadline(admission.manual_deadline, "before output summary")?;
    let fs_path = cntryl_midge_table::sst::fs::fs_relative_sst_path(fs, path)?;
    let (summary, size, crc) = if let Some(finalized) = admission.finalized {
        let summary = finalized.summary.clone().ok_or_else(|| {
            MidgeError::Corruption("compaction finalized an empty partition".into())
        })?;
        (summary, finalized.size_bytes, finalized.content_crc32c)
    } else {
        let summary = cntryl_midge_table::sst::fs::SstFileIo::summarize_with_fs_for_compaction(
            &fs_path.0,
            Arc::clone(fs),
            admission.budget.clone(),
        )?;
        let (size, crc) = cntryl_midge_table::sst::fs::file_identity_with_fs(fs, path)?;
        (summary, size, crc)
    };
    check_manual_deadline(admission.manual_deadline, "after output summary")?;
    check_manual_deadline(admission.manual_deadline, "after output checksum")?;
    if size != summary.size_bytes {
        return Err(MidgeError::Corruption(
            "compaction partition changed before upload".into(),
        ));
    }
    Ok((
        cntryl_midge_durability::metadata::intent::FileMeta {
            name: name.to_string(),
            level,
            size_bytes: summary.size_bytes,
            content_crc32c: Some(crc),
            cf_id,
            smallest_key: Some(summary.smallest_key),
            largest_key: Some(summary.largest_key),
            smallest_seq: Some(summary.smallest_seq),
            largest_seq: Some(summary.largest_seq),
            key_bounds_complete: true,
            earliest_expiration_millis: summary.earliest_expiration_millis,
        },
        size,
        crc,
    ))
}

fn stage_local_output_partition(
    fs: &Arc<dyn cntryl_midge_core::io::Fs>,
    cf_id: u32,
    level: u32,
    name: &str,
    path: &std::path::Path,
    admission: CompactionOutputAdmission<'_>,
) -> MidgeResult<PreparedCompactionOutput> {
    let (metadata, _size, _crc) =
        summarize_output_partition(fs, cf_id, level, name, path, admission)?;
    Ok(PreparedCompactionOutput {
        scratch: None,
        metadata,
        local: None,
        proof: None,
    })
}

/// Record a partition that was staged on the compaction worker. The actor owns
/// only the per-job map and the post-record failpoint; remote summarization,
/// upload, and eviction belong to `CompactionStorage`.
#[allow(clippy::too_many_arguments)]
fn record_staged_output_partition(
    storage: Option<&dyn CompactionStorage>,
    fs: &Arc<dyn cntryl_midge_core::io::Fs>,
    prepared: &PreparedCompactionOutputs,
    cf_id: u32,
    level: u32,
    name: &str,
    path: &std::path::Path,
    admission: CompactionOutputAdmission<'_>,
) -> MidgeResult<()> {
    let Some(storage) = storage else {
        let output = stage_local_output_partition(fs, cf_id, level, name, path, admission)?;
        prepared.lock().insert(name.to_string(), output);
        return Ok(());
    };
    let output = storage.stage_output_partition(fs, cf_id, level, name, path, admission)?;
    prepared.lock().insert(name.to_string(), output);
    cntryl_midge_core::failpoints::fail_point!(
        "midge::compaction::after_remote_partition_evicted",
        |_| {
            Err(MidgeError::Internal(
                "failpoint: compaction interrupted after remote partition eviction".into(),
            ))
        }
    );
    Ok(())
}

/// Actor handling SST compaction
#[derive(Clone, Copy)]
enum ActiveCompactionOperation {
    Rewrite,
    Repair,
    Move,
}

pub struct CompactionJobActor {
    active_job_id: Option<u64>,
    completed_outputs: Option<Vec<String>>,
    completion_emitted: bool,
    worker_succeeded: Option<bool>,
    jobs: Arc<jobs::CompactionJobs>,
    active_job_reservation: Option<jobs::CompactionJobGuard>,
    /// Whether a compaction is currently running
    compaction_running: bool,
    /// SST factory for creating readers/writers
    sst_factory: Arc<dyn SstFactory>,
    /// Compaction strategy
    compactor: Compactor,
    target_sst_size: usize,
    compaction_memory_limit: usize,
    memory_budget: Option<cntryl_midge_core::common::resource_budget::ResourceBudget>,
    /// Last column family selected for the global compaction slot. Planning
    /// resumes after this ID so a perpetually eligible low ID cannot starve
    /// unrelated families.
    last_scheduled_cf: Option<cntryl_midge_core::types::ColumnFamilyId>,
    /// Accounting reservation for the one active compaction. The actor
    /// serializes compactions, but the token still prevents a delayed terminal
    /// message from settling a later operation.
    storage_reservation: Option<cntryl_midge_storage::hybrid::actor::StorageReservationToken>,
    /// Exact manifest inputs owned by the active operation.
    active_input_ssts: Vec<String>,
    active_input_metadata: Vec<cntryl_midge_durability::metadata::FileMeta>,
    active_operation: ActiveCompactionOperation,
    active_source_fragmentation: Option<Vec<u8>>,
    /// Kept through completion so failed publication can charge its residue.
    active_output_generation: Option<(u32, u32, u64)>,
    /// When the active worker started; the compaction latency histogram
    /// measures from here to manifest publication.
    active_started_at: Option<std::time::Instant>,
    /// The `midge.compaction` span of the active job, from acceptance to the
    /// terminal publication result.
    active_span: Option<tracing::Span>,
    /// Captured only by the initiating manual generation; joining waiters
    /// never change an accepted worker's origin or callerless ownership.
    active_manual_deadline: Option<OperationDeadline>,
    /// Cooperative cancellation flag for the active background worker.
    worker_cancel: Arc<AtomicBool>,
    /// Active background worker, joined before runtime shutdown completes.
    worker_handle: Option<pool::CompactionTask>,
    #[cfg(test)]
    pub(in crate::runtime) hold_after_notification: Option<crossbeam::channel::Receiver<()>>,
    worker_pool: Option<Arc<pool::CompactionPool>>,
    /// Exact terminal worker error transferred out-of-band so the public
    /// runtime message shape remains unchanged.
    worker_error: Arc<std::sync::Mutex<Option<MidgeError>>>,
    /// Metadata and exact provider identities proved before each remote
    /// partition's local staging file was released.
    prepared_outputs: PreparedCompactionOutputs,
    grandparent_overlap_rolls: Arc<std::sync::atomic::AtomicU64>,
}

impl CompactionJobActor {
    /// The level targets that decide when a compaction is due.
    pub(crate) fn level_config(&self) -> &LeveledCompactionConfig {
        &self.compactor.config
    }

    pub(crate) fn max_grandparent_overlap_bytes(&self) -> u64 {
        self.compactor.config.max_grandparent_overlap_bytes
    }
    pub fn new_with_config(
        sst_factory: Arc<dyn SstFactory>,
        config: LeveledCompactionConfig,
    ) -> Self {
        Self {
            active_job_id: None,
            completed_outputs: None,
            completion_emitted: false,
            worker_succeeded: None,
            jobs: jobs::CompactionJobs::new(1),
            active_job_reservation: None,
            compaction_running: false,
            sst_factory,
            compactor: Compactor::with_config(config),
            target_sst_size: crate::compaction::DEFAULT_TARGET_SST_SIZE,
            compaction_memory_limit: crate::compaction::DEFAULT_COMPACTION_MEMORY_LIMIT,
            memory_budget: None,
            last_scheduled_cf: None,
            storage_reservation: None,
            active_input_ssts: Vec::new(),
            active_input_metadata: Vec::new(),
            active_operation: ActiveCompactionOperation::Rewrite,
            active_source_fragmentation: None,
            active_output_generation: None,
            active_started_at: None,
            active_span: None,
            active_manual_deadline: None,
            worker_cancel: Arc::new(AtomicBool::new(false)),
            worker_handle: None,
            #[cfg(test)]
            hold_after_notification: None,
            worker_pool: None,
            worker_error: Arc::new(std::sync::Mutex::new(None)),
            prepared_outputs: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
            grandparent_overlap_rolls: Arc::new(std::sync::atomic::AtomicU64::default()),
        }
    }

    pub(crate) fn set_grandparent_overlap_roll_counter(
        &mut self,
        counter: Arc<std::sync::atomic::AtomicU64>,
    ) {
        self.grandparent_overlap_rolls = counter;
    }

    #[cfg(test)]
    pub fn set_l0_file_count_threshold(&mut self, threshold: usize) {
        self.compactor.config.l0_file_count_threshold = threshold.max(1);
    }

    pub(crate) fn set_execution_limits(
        &mut self,
        target_sst_size: usize,
        compaction_memory_limit: usize,
    ) {
        self.target_sst_size = target_sst_size.max(1);
        self.compaction_memory_limit = compaction_memory_limit;
    }

    /// Prefer input bytes within four admitted output targets, returning to
    /// the scheduler between publications. An indivisible overlap still uses
    /// the complete conservative input set; this is not a hard work cap.
    pub(crate) fn configure_work_target(&mut self, storage: Option<&dyn CompactionStorage>) {
        let mut partition_target = self
            .target_sst_size
            .min((self.compaction_memory_limit / 2).max(1));
        if let Some(storage) = storage {
            partition_target = partition_target.min(
                storage
                    .immutable_file_partition_target(self.compaction_memory_limit)
                    .max(1),
            );
            if storage.ephemeral_sst_cache_enabled() {
                // Prefer smaller turns so a rewrite can share staging with
                // the WAL, flush, and other rewrites.
                let staging_target =
                    usize::try_from(storage.max_local_bytes() / 8).unwrap_or(usize::MAX);
                partition_target = partition_target.min(staging_target.max(1));
            }
        }
        self.compactor
            .set_work_target_bytes(Some(partition_target.saturating_mul(4)));
    }

    #[cfg(test)]
    pub fn l0_file_count_threshold(&self) -> usize {
        self.compactor.config.l0_file_count_threshold
    }

    /// Open an SST reader using the actor's configured `SstFactory`
    #[cfg(test)]
    pub fn open_sst_reader(
        &self,
        path: &std::path::Path,
    ) -> cntryl_midge_core::common::MidgeResult<
        Box<dyn cntryl_midge_table::sst::traits::SstReaderExt>,
    > {
        self.sst_factory.open(path)
    }

    fn check_compaction_with_mode(
        &mut self,
        state: &RuntimeState,
        cursors: &crate::compaction::strategy::CompactionCursors,
        mode: CompactionMode,
        eligible: impl Fn(u32) -> bool,
    ) -> MidgeResult<Option<crate::compaction::CompactionPlan>> {
        // If compaction is disabled via runtime configuration, skip checks
        if mode == CompactionMode::Background && !state.compaction_enabled() {
            tracing::debug!("compaction disabled in runtime state");
            return Ok(None);
        }

        if self.compaction_running {
            return Ok(None);
        }

        let files = state.compactable_files();
        // Count files per level for logging
        let mut level_counts = [0usize; 7];
        for file in files.iter() {
            let level = file.level as usize;
            if level < level_counts.len() {
                level_counts[level] += 1;
            }
        }

        tracing::debug!(
            l0 = level_counts[0],
            l1 = level_counts[1],
            l2 = level_counts[2],
            "Compaction check"
        );

        let mut cf_ids = self.round_robin_cf_ids(state);
        cf_ids.retain(|&cf_id| eligible(cf_id));

        // Any promotion into or out of a defective level depends on its key
        // order. Heal complete-bound overlap first, even when underfull.
        for cf_id in &cf_ids {
            if let Some(plan) = self.compactor.pick_repair_compaction(&files, *cf_id)? {
                if self.jobs.available(&plan, &files) {
                    return Ok(Some(self.record_scheduled_plan(plan)));
                }
            }
        }

        // Critical recovery still honors the global repair pass above.
        // Ordinary work in noncritical families remains disabled.
        if mode == CompactionMode::Critical {
            cf_ids.retain(|&cf_id| state.has_critical_l0_debt(cf_id));
        }

        // Critical L0 debt always wins the global worker, but rotates across
        // affected families so one hot tenant cannot monopolize recovery.
        for cf_id in &cf_ids {
            if state.has_critical_l0_debt(*cf_id) {
                if let Some(plan) = self.compactor.pick_l0_compaction(&files, *cf_id, true)? {
                    if self.jobs.available(&plan, &files) {
                        return Ok(Some(self.record_scheduled_plan(plan)));
                    }
                }
            }
        }

        // Once no family is critical, pay down the highest-scored overfull level
        // before creating more downstream debt from ordinary L0 work.
        let mut best_plan: Option<(
            crate::compaction::CompactionPlan,
            crate::compaction::strategy::DebtScore,
        )> = None;
        for cf_id in &cf_ids {
            let candidate = self.compactor.pick_available_inner_compaction(
                &files,
                *cf_id,
                cursors,
                |file, target| self.jobs.source_available(file, target),
                |plan| self.jobs.available(plan, &files),
            )?;
            if candidate.as_ref().is_some_and(|(_, score)| {
                best_plan
                    .as_ref()
                    .is_none_or(|(_, current)| score.compare(*current).is_gt())
            }) {
                best_plan = candidate;
            }
        }
        if let Some((plan, _)) = best_plan {
            return Ok(Some(self.record_scheduled_plan(plan)));
        }

        // Manual compaction drains every L0 generation. Background work keeps
        // the configured soft threshold but is still pre-empted by critical
        // debt above.
        let force_l0 = mode != CompactionMode::Background;
        for cf_id in &cf_ids {
            if let Some(plan) = self
                .compactor
                .pick_l0_compaction(&files, *cf_id, force_l0)?
            {
                if self.jobs.available(&plan, &files) {
                    return Ok(Some(self.record_scheduled_plan(plan)));
                }
            }
        }

        if force_l0 {
            if self.jobs.active_count() > 0 {
                return Ok(None);
            }
            for cf_id in cf_ids {
                if self.compactor.compaction_debt_is_clear(&files, cf_id)? {
                    continue;
                }
                return Err(MidgeError::Internal(format!(
                    "compaction debt remains for column family {cf_id}, but no valid plan exists"
                )));
            }
        }

        Ok(None)
    }

    fn round_robin_cf_ids(
        &self,
        state: &RuntimeState,
    ) -> Vec<cntryl_midge_core::types::ColumnFamilyId> {
        let mut cf_ids: Vec<u32> = state.column_families.keys().copied().collect();
        cf_ids.sort_unstable();
        if let Some(last_scheduled) = self.last_scheduled_cf {
            let next_index = cf_ids
                .iter()
                .position(|cf_id| *cf_id > last_scheduled)
                .unwrap_or(0);
            cf_ids.rotate_left(next_index);
        }
        cf_ids
    }

    fn record_scheduled_plan(
        &mut self,
        plan: crate::compaction::CompactionPlan,
    ) -> crate::compaction::CompactionPlan {
        self.last_scheduled_cf = Some(plan.cf_id);
        plan
    }

    /// Execute a compaction plan
    ///
    /// If SBA is available, notifies it before and after compaction for disk accounting.
    pub fn run_compaction(
        &mut self,
        state: &mut RuntimeState,
        plan: &crate::compaction::CompactionPlan,
        sba: Option<&Arc<dyn CompactionStorage>>,
        worker_msg_tx: Option<crossbeam::channel::Sender<RuntimeMsg>>,
        manual_deadline: Option<OperationDeadline>,
        compression: &CompressionPolicy,
    ) -> MidgeResult<Vec<String>> {
        check_manual_deadline(manual_deadline, "before actor preparation")?;
        let local = local::Compute::capture(state, compression, sba.is_some())?;
        let mut plan = plan.clone();
        if let Some(hybrid) = sba.filter(|hybrid| hybrid.ephemeral_sst_cache_enabled()) {
            let target_limit = usize::try_from(hybrid.max_local_bytes() / 8).unwrap_or(usize::MAX);
            if target_limit == 0 {
                return Err(MidgeError::ResourceLimit(
                    "local storage budget cannot hold a compaction partition".into(),
                ));
            }
            plan.target_sst_size = plan.target_sst_size.min(target_limit);
        }
        let trivial_move = moves::eligible(&plan, &state.manifest.files, local.is_some());
        self.prepare_compaction(state, &plan, if trivial_move { None } else { sba })?;
        if trivial_move {
            self.active_operation = ActiveCompactionOperation::Move;
        }
        self.active_manual_deadline = manual_deadline;
        if let Err(error) = check_manual_deadline(manual_deadline, "after actor preparation") {
            self.abort_compaction(state, &plan, sba, Some(&error));
            return Err(error);
        }
        if let Some(tx) = worker_msg_tx {
            let result = self.run_async_compaction(tx, &plan, sba.cloned(), local);
            if result.is_err() {
                self.abort_compaction(state, &plan, sba, result.as_ref().err());
            }
            return result;
        }

        let result = self.run_sync_compaction(&plan, sba, local.as_ref());
        if result.is_err() {
            self.abort_compaction(state, &plan, sba, result.as_ref().err());
        }
        result
    }

    fn abort_compaction(
        &mut self,
        state: &mut RuntimeState,
        plan: &crate::compaction::CompactionPlan,
        sba: Option<&Arc<dyn CompactionStorage>>,
        error: Option<&MidgeError>,
    ) {
        self.finish_active_bookkeeping(state, &plan.input_files);
        if let (Some(hybrid), Some(token)) = (sba, self.storage_reservation.take()) {
            self.settle_compaction_error_reservation(hybrid.as_ref(), token, error);
        }
    }

    pub(crate) fn settle_compaction_error_reservation(
        &self,
        hybrid: &dyn CompactionStorage,
        token: cntryl_midge_storage::hybrid::actor::StorageReservationToken,
        error: Option<&MidgeError>,
    ) {
        if hybrid.ephemeral_sst_cache_enabled()
            && error.is_some()
            && (!self.sst_factory.compaction_scratch_cleanup_verified()
                || !self.repair_scratch_cleanup_verified())
        {
            // Error type cannot prove deletion: cancellation, resource limits
            // and corrupt inputs can all follow partial scratch writes.
            tracing::warn!(
                ?token,
                "retaining compaction staging allowance because scratch cleanup is unverified"
            );
            hybrid.retain_staging(token);
        } else {
            self.settle_failed_compaction_reservation(hybrid, token);
        }
    }

    pub(crate) fn settle_failed_compaction_reservation(
        &self,
        hybrid: &dyn CompactionStorage,
        token: cntryl_midge_storage::hybrid::actor::StorageReservationToken,
    ) {
        if hybrid.ephemeral_sst_cache_enabled() && !self.repair_scratch_cleanup_verified() {
            tracing::warn!(?token, "retaining compaction staging allowance because overlap-repair scratch cleanup is unverified");
            hybrid.retain_staging(token);
            return;
        }
        if !hybrid.ephemeral_sst_cache_enabled() {
            hybrid.abort(token);
            return;
        }
        match self.retained_output_bytes(Path::new(OUTPUT_DIR)) {
            // Verified empty scratch only needs to release its staging token.
            // No new generation is resident alongside the inputs.
            Ok(0) => hybrid.abort(token),
            Ok(bytes) => hybrid.retain_inputs(token, &[bytes]),
            Err(error) => {
                // An unreadable directory cannot prove cleanup. Leaving the
                // token charged is a safe capacity leak until startup readback.
                tracing::warn!(%error, ?token, "retaining compaction staging allowance because residue cannot be measured");
                hybrid.retain_staging(token);
            }
        }
    }

    fn repair_scratch_cleanup_verified(&self) -> bool {
        let fs = self.sst_factory.output_fs();
        let path = Path::new(OUTPUT_DIR).join(cntryl_midge_table::sst::fs::REPAIR_DIR_NAME);
        let key = match cntryl_midge_table::sst::fs::fs_relative_sst_path(&fs, &path) {
            Ok(key) => key,
            Err(error) => {
                tracing::warn!(%error, "cannot verify overlap-repair scratch cleanup");
                return false;
            }
        };
        match fs.exists(&key) {
            Ok(false) => return true,
            Ok(true) => {}
            Err(error) => {
                tracing::warn!(%error, "cannot verify overlap-repair scratch cleanup");
                return false;
            }
        }
        match fs.list_dir(&key) {
            Ok(entries) => entries.is_empty(),
            Err(error) => {
                tracing::warn!(%error, "cannot verify overlap-repair scratch cleanup");
                false
            }
        }
    }

    pub(crate) fn captured_input_metadata(&self) -> &[cntryl_midge_durability::metadata::FileMeta] {
        &self.active_input_metadata
    }

    pub(crate) fn validate_reserved_inputs(
        &self,
        files: &[cntryl_midge_durability::metadata::FileMeta],
    ) -> MidgeResult<()> {
        if let Some(job) = &self.active_job_reservation {
            job.validate_inputs(files)?;
        }
        Ok(())
    }

    pub(crate) fn accepted_output_generation(
        &self,
        cf_id: u32,
        target_level: u32,
    ) -> MidgeResult<u64> {
        match self.active_output_generation {
            Some((cf, level, generation))
                if self.compaction_running && cf == cf_id && level == target_level =>
            {
                Ok(generation)
            }
            _ => Err(MidgeError::Fenced(
                "compaction publication does not match the accepted output owner".into(),
            )),
        }
    }

    pub(crate) fn manual_deadline_for_generation(
        &self,
        cf_id: u32,
        target_level: u32,
        generation: u64,
    ) -> MidgeResult<Option<OperationDeadline>> {
        if self.accepted_output_generation(cf_id, target_level)? != generation {
            return Err(MidgeError::Fenced(
                "compaction deadline does not match the accepted output generation".into(),
            ));
        }
        Ok(self.active_manual_deadline)
    }

    /// When the worker for the accepted output generation started, for the
    /// compaction latency histogram.
    pub(crate) fn started_at_for_generation(
        &self,
        cf_id: u32,
        target_level: u32,
        generation: u64,
    ) -> MidgeResult<Option<std::time::Instant>> {
        if self.accepted_output_generation(cf_id, target_level)? != generation {
            return Err(MidgeError::Fenced(
                "compaction start time does not match the accepted output generation".into(),
            ));
        }
        Ok(self.active_started_at)
    }

    #[cfg(test)]
    pub(crate) fn prepare_publication_generation_for_test(
        &mut self,
        cf_id: u32,
        target_level: u32,
        generation: u64,
    ) -> MidgeResult<()> {
        let accepted = self.accepted_output_generation(cf_id, target_level)?;
        if accepted != 0 && accepted != generation {
            return Err(MidgeError::Fenced(
                "test publication cannot replace a known accepted generation".into(),
            ));
        }
        self.active_output_generation = Some((cf_id, target_level, generation));
        Ok(())
    }

    pub(crate) fn active_same_level_repair(&self) -> bool {
        matches!(self.active_operation, ActiveCompactionOperation::Repair)
    }

    /// Let the caller of the active job time out now.
    #[cfg(test)]
    pub(crate) fn expire_manual_deadline_for_test(&mut self) {
        self.active_manual_deadline =
            Some(OperationDeadline::from_budget(std::time::Duration::ZERO));
    }

    pub(crate) fn active_manual_compaction(&self) -> bool {
        self.active_manual_deadline.is_some()
    }

    pub(crate) fn active_trivial_move(&self) -> bool {
        matches!(self.active_operation, ActiveCompactionOperation::Move)
    }

    pub(crate) fn active_source_fragmentation(&self) -> Option<&[u8]> {
        self.active_source_fragmentation.as_deref()
    }

    fn retained_output_bytes(&self, output_dir: &std::path::Path) -> MidgeResult<u64> {
        let generation = self.active_output_generation.ok_or_else(|| {
            MidgeError::Internal("failed compaction output identity is unavailable".into())
        })?;
        let fs = self.sst_factory.output_fs();
        let sample = cntryl_midge_table::sst::fs::fs_relative_sst_path(
            &fs,
            &output_dir.join("placeholder.sst"),
        )?;
        let directory = cntryl_midge_core::io::FsPath::new(
            std::path::Path::new(&sample.0)
                .parent()
                .unwrap_or(std::path::Path::new(""))
                .to_string_lossy(),
        );
        let entries = match fs.list_dir(&directory) {
            Ok(entries) => entries,
            Err(cntryl_midge_core::io::FsError::NotFound(_)) => return Ok(0),
            Err(error) => return Err(error.into_midge()),
        };
        let mut bytes = 0_u64;
        for entry in entries {
            let name = entry.name.as_str();
            let name = name.strip_suffix(".tmp").unwrap_or(name);
            let Some((cf, level, output_generation, _)) =
                cntryl_midge_core::cloud_layout::parse_compaction_file_name(name)
            else {
                continue;
            };
            if (cf, level, output_generation) != generation {
                continue;
            }
            if entry.is_dir {
                return Err(MidgeError::Internal(
                    "compaction residue is not a regular file".into(),
                ));
            }
            let entry_path = cntryl_midge_table::sst::fs::fs_relative_sst_path(
                &fs,
                &output_dir.join(&entry.name),
            )?;
            bytes = bytes
                .checked_add(fs.metadata(&entry_path).map_err(FsError::into_midge)?.len)
                .ok_or_else(|| {
                    MidgeError::ResourceLimit("compaction residue size overflow".into())
                })?;
        }
        Ok(bytes)
    }

    /// Handle compaction completion
    pub fn handle_complete(
        &mut self,
        state: &mut RuntimeState,
        input_ssts: &[String],
        output_ssts: &[String],
    ) -> Option<cntryl_midge_storage::hybrid::actor::StorageReservationToken> {
        // Invariant: completion only clears in-memory "running" state. The
        // actual authority switch happens when manifest publication removes the
        // old SSTs and adds the replacement set.
        self.join_completed_worker();
        self.finish_publication(state, input_ssts, output_ssts)
    }

    /// Join the compute worker after it posts its terminal message, retaining
    /// the active operation and its admission reservation until publication
    /// has completed. A publication worker may still need to retain inputs if
    /// its authoritative metadata handoff fails.
    pub(crate) fn join_completed_worker(&mut self) {
        let _ = self.join_worker();
    }

    /// Settle the in-memory lifecycle only after every publication phase has
    /// reached a terminal result.
    pub(crate) fn finish_publication(
        &mut self,
        state: &mut RuntimeState,
        input_ssts: &[String],
        output_ssts: &[String],
    ) -> Option<cntryl_midge_storage::hybrid::actor::StorageReservationToken> {
        self.finish_active_bookkeeping(state, input_ssts);

        tracing::info!(
            input_count = input_ssts.len(),
            output_count = output_ssts.len(),
            "Compaction completed"
        );

        self.storage_reservation.take()
    }

    /// Cancel and join any active worker before runtime shutdown releases its
    /// storage lease. The worker checks this flag before and after output
    /// finalization, so it cannot publish or leave a staged replacement after
    /// shutdown has begun.
    pub fn cancel_and_join_worker(
        &mut self,
        state: &mut RuntimeState,
        sba: Option<&Arc<dyn CompactionStorage>>,
    ) {
        self.worker_cancel.store(true, Ordering::Release);
        let mut staged_outputs = self.join_worker();
        if state.manifest.is_selected() || self.active_trivial_move() {
            // A move returned live names. Selected candidates might already
            // be covered by a durable intent. Neither permits blind cleanup.
            staged_outputs.clear();
        }
        if !self.compaction_running {
            return;
        }

        let mut cleanup_failed = false;
        let fs = self.sst_factory.output_fs();
        for output in staged_outputs {
            let path = Path::new(OUTPUT_DIR).join(&output);
            let result = cntryl_midge_table::sst::fs::fs_relative_sst_path(&fs, &path)
                .and_then(|fs_path| fs.remove_file(&fs_path).map_err(FsError::into_midge));
            match result {
                Ok(()) => {
                    tracing::debug!(file = %path.display(), "removed canceled compaction output");
                }
                Err(MidgeError::NotFound) => {}
                Err(error) => {
                    cleanup_failed = true;
                    state.mark_persistence_anomaly();
                    tracing::warn!(file = %path.display(), %error, "retaining canceled compaction output after cleanup failure");
                }
            }
        }

        let active_inputs = self.active_input_ssts.clone();
        self.finish_active_bookkeeping(state, &active_inputs);
        if let (Some(hybrid), Some(token)) = (sba, self.storage_reservation.take()) {
            if cleanup_failed && hybrid.ephemeral_sst_cache_enabled() {
                tracing::warn!(
                    ?token,
                    "retaining canceled compaction staging allowance after cleanup failure"
                );
                hybrid.retain_staging(token);
            } else {
                self.settle_failed_compaction_reservation(hybrid.as_ref(), token);
            }
        }
    }

    fn join_worker(&mut self) -> Vec<String> {
        if let Some(outputs) = self.completed_outputs.take() {
            return outputs;
        }
        let Some(handle) = self.worker_handle.take() else {
            return Vec::new();
        };

        if let Ok(outputs) = handle.join() {
            tracing::debug!("compaction worker joined");
            outputs
        } else {
            tracing::warn!("compaction worker panicked during join");
            Vec::new()
        }
    }

    fn finish_active_bookkeeping(&mut self, state: &mut RuntimeState, fallback_inputs: &[String]) {
        if !self.compaction_running {
            return;
        }
        let inputs = if self.active_input_ssts.is_empty() {
            fallback_inputs
        } else {
            &self.active_input_ssts
        };
        state
            .compaction
            .compacting_ssts
            .retain(|name| !inputs.contains(name));
        if state
            .active_compactions
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |active| active.checked_sub(1),
            )
            .is_err()
        {
            tracing::warn!("active compaction accounting was already settled");
        }
        self.active_input_ssts.clear();
        self.active_input_metadata.clear();
        self.active_job_reservation = None;
        self.active_job_id = None;
        self.active_operation = ActiveCompactionOperation::Rewrite;
        self.active_source_fragmentation = None;
        self.active_manual_deadline = None;
        self.active_started_at = None;
        self.active_span = None;
        self.compaction_running = false;
    }

    /// Open a root span linked to the work that triggered this admission.
    fn open_span(&self, plan: &crate::compaction::CompactionPlan) -> tracing::Span {
        use cntryl_midge_core::telemetry::spans::number;
        let span = cntryl_midge_core::telemetry::CallerSpan::capture().linked_span(|| {
            tracing::info_span!(
                parent: None,
                "midge.compaction",
                midge.compaction.job_id = tracing::field::Empty,
                midge.column_family.id = number(plan.cf_id),
                midge.compaction.target_level = number(plan.target_level),
                midge.compaction.input_files = number(plan.input_files.len()),
                midge.compaction.bytes_read = tracing::field::Empty,
                midge.compaction.bytes_written = tracing::field::Empty,
                midge.compaction.trivial_move = tracing::field::Empty,
                error.type = tracing::field::Empty,
                otel.status_code = tracing::field::Empty,
            )
        });
        if !span.is_disabled() {
            let bytes_read = self
                .active_input_metadata
                .iter()
                .fold(0_u64, |sum, file| sum.saturating_add(file.size_bytes));
            span.record("midge.compaction.bytes_read", number(bytes_read));
        }
        span
    }

    /// The active job's span, for recording its outcome at publication.
    #[cfg(feature = "otel")]
    pub(crate) fn active_span(&self) -> Option<&tracing::Span> {
        self.active_span.as_ref()
    }

    fn prepare_compaction(
        &mut self,
        state: &mut RuntimeState,
        plan: &crate::compaction::CompactionPlan,
        sba: Option<&Arc<dyn CompactionStorage>>,
    ) -> MidgeResult<()> {
        if self.compaction_running {
            return Err(cntryl_midge_core::common::MidgeError::WriteStall(
                "compaction already in progress".to_string(),
            ));
        }

        self.prepared_outputs.lock().clear();
        self.completed_outputs = None;
        self.completion_emitted = false;
        self.worker_succeeded = None;
        let job_reservation = self.jobs.reserve(plan, &state.manifest.files)?;
        self.storage_reservation =
            if let Some(hybrid) = sba.filter(|hybrid| hybrid.ephemeral_sst_cache_enabled()) {
                Some(hybrid.open_staging().map_err(|pressure| {
                    MidgeError::WriteStall(format!(
                        "local compaction staging budget unavailable: {pressure:?}"
                    ))
                })?)
            } else {
                None
            };

        self.compaction_running = true;
        self.active_job_reservation = Some(job_reservation);
        self.active_manual_deadline = None;
        self.active_started_at = Some(std::time::Instant::now());
        self.active_output_generation = Some((plan.cf_id, plan.target_level, plan.output_seq));
        self.active_input_ssts.clone_from(&plan.input_files);
        self.active_input_metadata = state
            .manifest
            .files
            .iter()
            .filter(|file| plan.input_files.contains(&file.name))
            .cloned()
            .collect();
        self.active_span = Some(self.open_span(plan));
        self.active_operation = if matches!(
            plan.purpose,
            crate::compaction::strategy::CompactionPurpose::Repair
        ) {
            ActiveCompactionOperation::Repair
        } else {
            ActiveCompactionOperation::Rewrite
        };
        self.active_source_fragmentation = match &plan.purpose {
            crate::compaction::strategy::CompactionPurpose::Fragment { split_key } => {
                Some(split_key.clone())
            }
            _ => None,
        };

        state
            .compaction
            .compacting_ssts
            .extend(plan.input_files.clone());

        let input_sizes: Vec<u64> = state
            .manifest
            .files
            .iter()
            .filter(|f| plan.input_files.contains(&f.name))
            .map(|f| f.size_bytes)
            .collect();

        if self.storage_reservation.is_none() {
            self.storage_reservation = sba.map(|hybrid| hybrid.plan(&input_sizes));
        }

        tracing::info!(
            input_count = plan.input_files.len(),
            source_level = plan.source_level,
            target_level = plan.target_level,
            cf_id = plan.cf_id,
            "Compaction started"
        );

        state
            .active_compactions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn prepare_for_completion_test(
        &mut self,
        state: &mut RuntimeState,
        input_ssts: &[String],
    ) -> MidgeResult<()> {
        self.prepare_for_completion_with_storage_test(state, input_ssts, None, 0)
    }

    #[cfg(test)]
    pub(crate) fn prepare_repair_for_completion_test(
        &mut self,
        state: &mut RuntimeState,
        input_ssts: &[String],
        level: u32,
    ) -> MidgeResult<()> {
        let mut plan = crate::compaction::CompactionPlan::new(0, level, level);
        plan.source_files = input_ssts.to_vec();
        plan.input_files = input_ssts.to_vec();
        self.prepare_compaction(state, &plan, None)
    }

    #[cfg(test)]
    pub(crate) fn prepare_for_completion_with_storage_test(
        &mut self,
        state: &mut RuntimeState,
        input_ssts: &[String],
        storage: Option<&Arc<dyn CompactionStorage>>,
        staged_bytes: u64,
    ) -> MidgeResult<()> {
        let cf_id = input_ssts
            .first()
            .and_then(|name| {
                cntryl_midge_core::cloud_layout::parse_file_name(name)
                    .map(|(cf, _, _)| cf)
                    .or_else(|| {
                        cntryl_midge_core::cloud_layout::parse_compaction_file_name(name)
                            .map(|(cf, _, _, _)| cf)
                    })
            })
            .unwrap_or(0);
        let mut plan = crate::compaction::CompactionPlan::new(cf_id, 0, 1);
        plan.input_files = input_ssts.to_vec();
        self.prepare_compaction(state, &plan, storage)?;
        if let Some((storage, token)) = storage.zip(self.storage_reservation) {
            storage
                .grow_staging(token, staged_bytes)
                .expect("fixture staging capacity");
        }
        Ok(())
    }

    fn run_sync_compaction(
        &mut self,
        plan: &crate::compaction::CompactionPlan,
        sba: Option<&Arc<dyn CompactionStorage>>,
        local: Option<&local::Compute>,
    ) -> MidgeResult<Vec<String>> {
        if self.active_trivial_move() {
            let mut names = plan.input_files.clone();
            names.sort_unstable();
            return Ok(names);
        }
        let output_ssts = Self::execute_with_storage(
            plan,
            self.compactor.config.max_compaction_input_files,
            self.sst_factory.as_ref(),
            Path::new(OUTPUT_DIR),
            None,
            sba,
            CompactionOutputWork {
                local,
                prepared: &self.prepared_outputs,
                manual_deadline: self.active_manual_deadline,
                budget: self.memory_budget.as_ref(),
                grandparent_overlap_rolls: &self.grandparent_overlap_rolls,
                staging_token: self.storage_reservation,
            },
        )
        .inspect_err(|_| {
            if let Some(compute) = local {
                compute.failed(self.active_manual_deadline);
            }
            cleanup_failed_prepared_outputs(&self.prepared_outputs, sba);
        })?;

        tracing::info!(
            input_count = plan.input_files.len(),
            output_count = output_ssts.len(),
            "Compaction completed"
        );
        Ok(output_ssts)
    }

    fn execute_with_storage(
        plan: &crate::compaction::CompactionPlan,
        source_fan_in: usize,
        factory: &dyn SstFactory,
        output_dir: &std::path::Path,
        abort_check: Option<&dyn Fn() -> bool>,
        storage: Option<&Arc<dyn CompactionStorage>>,
        work: CompactionOutputWork<'_>,
    ) -> MidgeResult<Vec<String>> {
        check_manual_deadline(work.manual_deadline, "before compute")?;
        let selected = work
            .local
            .map(|input| input.factory(plan.cf_id, work.manual_deadline))
            .transpose()?;
        let factory = selected
            .as_ref()
            .map_or(factory, |table| table as &dyn SstFactory);
        let output_fs = factory.output_fs();
        let private = work.local.and_then(|compute| compute.scratch.as_ref());
        let resources = work.resources(plan, source_fan_in, storage.map(Arc::as_ref));
        let budget = resources.budget.clone();
        let sink =
            |name: &str,
             path: &std::path::Path,
             budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
             finalized: Option<&cntryl_midge_table::sst::traits::FinalizedSst>| {
                if let Some(table) = &selected {
                    return work.record_selected(table, name, plan.target_level, budget);
                }
                record_staged_output_partition(
                    storage.map(Arc::as_ref),
                    &output_fs,
                    work.prepared,
                    plan.cf_id,
                    plan.target_level,
                    name,
                    path,
                    CompactionOutputAdmission {
                        budget,
                        manual_deadline: work.manual_deadline,
                        finalized,
                    },
                )
            };
        // Installed even without cloud storage: summarizing on the worker is
        // what keeps a local-only compaction's full-file re-read and CRC off
        // the event loop.
        let output_sink = Some(&sink as &crate::compaction::CompactionOutputSink<'_>);
        let abort_cause = std::cell::Cell::new(None);
        let combined_abort =
            combined_compaction_abort(abort_check, work.manual_deadline, &abort_cause);
        let compute_abort = (abort_check.is_some() || work.manual_deadline.is_some())
            .then_some(&combined_abort as &dyn Fn() -> bool);
        let staging = storage.zip(work.staging_token);
        let capacity = private
            .map(|scratch| scratch.capacity())
            .or_else(|| staging.map(|(storage, _)| storage.max_local_bytes()));
        let claimed = std::cell::Cell::new(0);
        let reserve = |required: usize| {
            if let (Some(compute), Some(scratch)) = (work.local, private) {
                compute.make_room(scratch, &budget, work.manual_deadline)?;
            }
            if required > claimed.get() {
                if let Some(scratch) = private {
                    scratch.reserve(required as u64)?;
                } else if let Some((storage, token)) = staging {
                    Self::grow_output_staging(storage.as_ref(), token, required)?;
                }
                claimed.set(required);
            }
            Ok(())
        };
        let output_ssts = crate::compaction::execute_compaction_at_target(
            plan,
            resources,
            factory,
            output_dir,
            compute_abort,
            output_sink,
            crate::compaction::CompactionStaging {
                output_size_limit: capacity
                    .map(|limit| usize::try_from(limit / 2).unwrap_or(usize::MAX)),
                reserve: capacity.map(|_| &reserve as &dyn Fn(usize) -> MidgeResult<()>),
                resident_scratch: 0,
            },
        )
        .map_err(|error| match error {
            MidgeError::Aborted(_)
                if abort_cause.get() == Some(CompactionAbortCause::ManualDeadline) =>
            {
                MidgeError::Timeout("manual compaction deadline expired during compute".into())
            }
            error => error,
        })?;
        check_manual_deadline(work.manual_deadline, "after compute")?;
        if selected.is_some()
            && output_ssts.is_empty()
            && !plan.point_tombstone_gc_eligible
            && !plan.range_tombstone_gc_eligible
        {
            return Err(MidgeError::Corruption(
                "compaction produced no tables without a tombstone collection proof".into(),
            ));
        }
        Ok(output_ssts)
    }

    fn grow_output_staging(
        storage: &dyn CompactionStorage,
        token: cntryl_midge_storage::hybrid::actor::StorageReservationToken,
        required: usize,
    ) -> MidgeResult<()> {
        let capacity = storage.max_local_bytes();
        if required as u64 > capacity {
            return Err(MidgeError::ResourceLimit(format!(
                "local compaction staging requires {required} bytes, exceeding {capacity}-byte capacity"
            )));
        }
        storage
            .grow_staging(token, required as u64)
            .map_err(|pressure| {
                MidgeError::WriteStall(format!(
                    "local compaction staging requires {required} bytes: {pressure:?}"
                ))
            })
    }

    fn run_async_compaction(
        &mut self,
        tx: crossbeam::channel::Sender<RuntimeMsg>,
        plan: &crate::compaction::CompactionPlan,
        hybrid_storage: Option<Arc<dyn CompactionStorage>>,
        local: Option<local::Compute>,
    ) -> MidgeResult<Vec<String>> {
        let sst_factory = Arc::clone(&self.sst_factory);
        let output_dir = Path::new(OUTPUT_DIR);
        let input_files = plan.input_files.clone();
        let plan_clone = plan.clone();
        self.worker_cancel.store(false, Ordering::Release);
        let worker_cancel = Arc::clone(&self.worker_cancel);
        let worker_error = Arc::clone(&self.worker_error);
        let grandparent_overlap_rolls = Arc::clone(&self.grandparent_overlap_rolls);
        let prepared_outputs = Arc::clone(&self.prepared_outputs);
        let memory_budget = self.memory_budget.clone();
        let trivial_move = self.active_trivial_move();
        let manual_deadline = self.active_manual_deadline;
        let staging_token = self.storage_reservation;
        let source_fan_in = self.compactor.config.max_compaction_input_files;
        store_compaction_worker_error(&worker_error, None);
        let job_id = next_request_id()?;
        self.active_job_id = Some(job_id);
        let job_span = self.active_span.clone().unwrap_or_else(tracing::Span::none);
        job_span.record(
            "midge.compaction.job_id",
            cntryl_midge_core::telemetry::spans::number(job_id),
        );

        let pool = if let Some(pool) = &self.worker_pool {
            Arc::clone(pool)
        } else {
            let pool = pool::CompactionPool::new(1)?;
            self.worker_pool = Some(Arc::clone(&pool));
            pool
        };
        #[cfg(test)]
        let hold = self.hold_after_notification.take();
        let worker = pool.submit(move || {
            let _span = job_span.clone().entered();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                cntryl_midge_core::failpoints::fail_point!("midge::compaction::before_compute");
                // Campaigns can order two disjoint families without binding a
                // logical job to a particular worker thread.
                cntryl_midge_core::failpoints::fail_point!(&format!("midge::compaction::arrive::{}", plan_clone.cf_id));
                cntryl_midge_core::failpoints::fail_point!(&format!("midge::compaction::compute::{}", plan_clone.cf_id));
                let abort_check = || worker_cancel.load(Ordering::Acquire);
                let result = if trivial_move {
                    let mut names = plan_clone.input_files.clone(); names.sort_unstable(); Ok(names)
                } else { Self::execute_with_storage(
                    &plan_clone,
                    source_fan_in,
                    sst_factory.as_ref(),
                    output_dir,
                    Some(&abort_check),
                    hybrid_storage.as_ref(),
                    CompactionOutputWork {
                        local: local.as_ref(),
                        prepared: &prepared_outputs,
                        manual_deadline,
                        budget: memory_budget.as_ref(),
                        grandparent_overlap_rolls: &grandparent_overlap_rolls,
                        staging_token,
                    },
                ) };

                let (output_ssts, error) = match result {
                    Ok(v) => (v, None),
                    Err(e) => {
                        // The loop reports the owned error once, with the
                        // family retry history and current maintenance usage.
                        cntryl_midge_core::telemetry::spans::record_failure(&job_span, &e);
                        (Vec::new(), Some(e))
                    }
                };

                (output_ssts, error)
            }));

            let (output_ssts, error) = match result {
                Ok(result) => result,
                Err(panic_info) => {
                    tracing::error!(
                        component = "compaction",
                        job_id = job_id,
                        input_files = ?input_files,
                        panic_info = ?panic_info,
                        "compaction worker thread panicked; returning empty output to unblock event loop"
                    );
                    (Vec::new(), Some(compaction_worker_panic_error()))
                }
            };
            let succeeded = error.is_none();
            if !succeeded {
                if let Some(compute) = &local {
                    compute.failed(manual_deadline);
                }
                cleanup_failed_prepared_outputs(&prepared_outputs, hybrid_storage.as_ref());
            }
            store_compaction_worker_error(&worker_error, error.as_ref());

            Self::notify_worker_completion(&tx, &plan_clone, input_files, &output_ssts, succeeded, job_id);
            #[cfg(test)]
            if let Some(hold) = hold {
                let _ = hold.recv();
            }
            output_ssts
        })?;
        self.worker_handle = Some(worker);

        Ok(Vec::new())
    }

    fn notify_worker_completion(
        tx: &crossbeam::channel::Sender<RuntimeMsg>,
        plan: &crate::compaction::CompactionPlan,
        input_ssts: Vec<String>,
        output_ssts: &[String],
        succeeded: bool,
        job_id: u64,
    ) {
        let request_id = job_id;
        if tx
            .try_send(RuntimeMsg::CompactionComplete {
                request_id,
                input_ssts,
                output_ssts: output_ssts.to_vec(),
                cf_id: plan.cf_id,
                target_level: plan.target_level,
                succeeded,
            })
            .is_err()
        {
            tracing::warn!(
                component = "compaction",
                job_id,
                "compaction completion receiver closed"
            );
        }
    }

    pub(crate) fn take_worker_error(&mut self) -> Option<MidgeError> {
        self.worker_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// Names of remote partitions uploaded by the current job. Their
    /// generation was reserved durably before upload and is never reused,
    /// and no manifest or intent names them until publication, so after a
    /// failed job they are provably unreferenced.
    pub(crate) fn take_prepared_output_names(&self) -> Vec<String> {
        self.prepared_outputs
            .lock()
            .drain()
            .map(|(name, _)| name)
            .collect()
    }

    /// The outputs of the current job, which owns this list alone: every
    /// admission empties it. Before the job's intent is recorded, nothing
    /// else names them.
    pub(crate) fn take_prepared_outputs(&self) -> PreparedOutputsByName {
        std::mem::take(&mut *self.prepared_outputs.lock())
    }

    /// Clone the exact outputs produced by the active worker. The runtime
    /// must never rediscover this metadata by rereading output SSTs on the
    /// event-loop thread.
    pub(crate) fn prepared_outputs_exact(
        &self,
        output_ssts: &[String],
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        target_level: u32,
    ) -> MidgeResult<Vec<PreparedCompactionOutput>> {
        let prepared = self.prepared_outputs.lock();
        if prepared.len() != output_ssts.len() {
            return Err(MidgeError::Corruption(format!(
                "compaction worker prepared {} outputs for {} completion names",
                prepared.len(),
                output_ssts.len()
            )));
        }

        output_ssts
            .iter()
            .map(|name| {
                let output = prepared.get(name).cloned().ok_or_else(|| {
                    MidgeError::Corruption(format!(
                        "compaction completion is missing prepared output metadata for {name}"
                    ))
                })?;
                if output.metadata.name != *name
                    || output.metadata.cf_id != cf_id
                    || output.metadata.level != target_level
                {
                    return Err(MidgeError::Corruption(format!(
                        "prepared compaction output does not match completion identity: {name}"
                    )));
                }
                Ok(output)
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn prepare_outputs_from_local_files_for_test(
        &self,
        output_ssts: &[String],
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        target_level: u32,
        sst_dir: &std::path::Path,
    ) -> MidgeResult<Vec<PreparedCompactionOutput>> {
        let budget = cntryl_midge_core::common::resource_budget::ResourceBudget::new(
            self.compaction_memory_limit.max(1),
        );
        let mut prepared = self.prepared_outputs.lock();
        for name in output_ssts {
            if prepared.contains_key(name) {
                continue;
            }
            let output = stage_local_output_partition(
                &self.sst_factory.output_fs(),
                cf_id,
                target_level,
                name,
                &sst_dir.join(name),
                CompactionOutputAdmission {
                    budget: &budget,
                    manual_deadline: None,
                    finalized: None,
                },
            )?;
            prepared.insert(name.clone(), output);
        }
        drop(prepared);
        self.prepared_outputs_exact(output_ssts, cf_id, target_level)
    }

    /// Seed an output the worker would have staged, so a publication test can
    /// exercise the prepared-output path without running a real compaction.
    #[cfg(test)]
    pub(crate) fn insert_prepared_output_for_test(
        &self,
        name: &str,
        output: PreparedCompactionOutput,
    ) {
        self.prepared_outputs
            .lock()
            .insert(name.to_string(), output);
    }

    #[cfg(test)]
    pub(crate) fn worker_error_for_test(&self) -> Option<MidgeError> {
        self.worker_error
            .lock()
            .unwrap()
            .as_ref()
            .map(MidgeError::replay)
    }

    #[cfg(test)]
    pub(crate) fn set_worker_error_for_test(&mut self, error: MidgeError) {
        *self
            .worker_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(error);
    }
}

fn compaction_worker_panic_error() -> MidgeError {
    MidgeError::Internal("compaction worker panicked".to_string())
}

fn store_compaction_worker_error(
    slot: &std::sync::Mutex<Option<MidgeError>>,
    error: Option<&MidgeError>,
) {
    *slot
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = error.map(MidgeError::replay);
}

impl Drop for CompactionJobActor {
    fn drop(&mut self) {
        self.worker_cancel.store(true, Ordering::Release);
        let _ = self.join_worker();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_not_block_worker_when_completion_queue_is_full() {
        // Arrange
        let (tx, rx) = crossbeam::channel::bounded(1);
        tx.send(RuntimeMsg::RetryGc).expect("fill completion queue");
        let plan = crate::compaction::CompactionPlan::new(0, 0, 1);
        let (completed_tx, completed_rx) = std::sync::mpsc::sync_channel(1);

        // Act
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                CompactionJobActor::notify_worker_completion(&tx, &plan, Vec::new(), &[], false, 7);
                completed_tx.send(()).expect("report worker completion");
            });

            // Assert
            assert!(
                completed_rx
                    .recv_timeout(std::time::Duration::from_millis(100))
                    .is_ok(),
                "a saturated runtime queue must not strand the compaction worker"
            );
            drop(rx);
            worker.join().expect("join notification worker");
        });
    }

    #[test]
    fn should_keep_failed_output_bytes_charged_when_compaction_residue_remains() -> MidgeResult<()>
    {
        // Arrange
        let temp = tempfile::tempdir()?;
        let mut state = RuntimeState::new(temp.path().to_path_buf(), false);
        let mut actor =
            CompactionActor::new(Arc::new(cntryl_midge_table::sst::FsSstFactoryIo::new(
                cntryl_midge_core::io::subdirectory(
                    Arc::clone(&state.fs),
                    cntryl_midge_table::sst::fs::SST_DIR,
                ),
                4096,
            )));
        let cloud = Arc::new(cntryl_midge_storage::filesystem::FileSystem::new(
            temp.path().join("cloud"),
        )?);
        let hybrid = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
            cloud,
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::new(1_000),
        ));
        hybrid.enable_ephemeral_sst_cache(1_000);
        let compaction_storage: Arc<dyn CompactionStorage> = hybrid.clone();
        let plan = crate::compaction::CompactionPlan::new(0, 0, 1).with_output_seq(42);
        actor.prepare_compaction(&mut state, &plan, Some(&compaction_storage))?;
        let residue =
            state
                .host_sst_dir()
                .join(cntryl_midge_core::cloud_layout::compaction_file_name(
                    0, 1, 42, 0,
                ));
        std::fs::create_dir_all(state.host_sst_dir())?;
        std::fs::write(&residue, [0_u8; 300])?;

        // Act
        actor.abort_compaction(&mut state, &plan, Some(&compaction_storage), None);

        // Assert
        assert!(residue.exists());
        assert_eq!(hybrid.budget_snapshot().total_committed_bytes, 300);
        assert!(hybrid.admit_local_wal_bytes(701).is_err());
        Ok(())
    }

    struct BlockingFinalizeFactory {
        delegate: Arc<dyn cntryl_midge_table::sst::SstFactory>,
        reached_finalize: std::sync::mpsc::SyncSender<()>,
        cancel_probe: Arc<std::sync::Mutex<Option<Arc<AtomicBool>>>>,
    }

    impl cntryl_midge_table::sst::SstFactory for BlockingFinalizeFactory {
        fn output_fs(&self) -> Arc<dyn cntryl_midge_core::io::Fs> {
            self.delegate.output_fs()
        }

        fn compaction_scratch_cleanup_verified(&self) -> bool {
            self.delegate.compaction_scratch_cleanup_verified()
        }

        fn create_for_compaction(
            &self,
            budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
        ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>> {
            Ok(Box::new(BlockingFinalizeWriter {
                inner: self.delegate.create_for_compaction(budget)?,
                reached_finalize: self.reached_finalize.clone(),
                cancel_probe: Arc::clone(&self.cancel_probe),
            }))
        }

        fn open_for_compaction(
            &self,
            path: &std::path::Path,
            budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
        ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::SstReaderExt>> {
            self.delegate.open_for_compaction(path, budget)
        }

        #[cfg(test)]
        fn create(&self) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>> {
            Ok(Box::new(BlockingFinalizeWriter {
                inner: self.delegate.create()?,
                reached_finalize: self.reached_finalize.clone(),
                cancel_probe: Arc::clone(&self.cancel_probe),
            }))
        }

        fn open(
            &self,
            path: &std::path::Path,
        ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::SstReaderExt>> {
            self.delegate.open(path)
        }
    }

    struct BlockingFinalizeWriter {
        inner: Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>,
        reached_finalize: std::sync::mpsc::SyncSender<()>,
        cancel_probe: Arc<std::sync::Mutex<Option<Arc<AtomicBool>>>>,
    }

    impl cntryl_midge_table::sst::traits::DynSstWriter for BlockingFinalizeWriter {
        fn estimated_size_bytes(&self) -> usize {
            self.inner.estimated_size_bytes()
        }

        fn finish_to_path(self: Box<Self>, path: &std::path::Path) -> MidgeResult<()> {
            let Self {
                inner,
                reached_finalize,
                cancel_probe,
            } = *self;
            let result = inner.finish_to_path(path);
            let _ = reached_finalize.try_send(());
            let cancel = cancel_probe
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_ref()
                .cloned()
                .expect("install worker cancellation probe before compaction");
            while !cancel.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            result
        }

        fn encoded_size_upper_bound(&self) -> Option<usize> {
            self.inner.encoded_size_upper_bound()
        }

        fn encoded_size_upper_bound_after_sorted_entry(
            &self,
            key: &[u8],
            value: Option<&[u8]>,
        ) -> Option<usize> {
            self.inner
                .encoded_size_upper_bound_after_sorted_entry(key, value)
        }

        fn additional_range_tombstone_size_upper_bound(
            &self,
            start: &[u8],
            end: &[u8],
        ) -> Option<usize> {
            self.inner
                .additional_range_tombstone_size_upper_bound(start, end)
        }

        #[cfg(test)]
        fn add_with_meta(
            &mut self,
            key: &[u8],
            value: Option<&[u8]>,
            seq: u64,
            op_type: EntryType,
            expiration: Option<u64>,
        ) -> MidgeResult<()> {
            self.inner
                .add_with_meta(key, value, seq, op_type, expiration)
        }

        fn add_sorted_with_meta(
            &mut self,
            key: &[u8],
            value: Option<&[u8]>,
            seq: u64,
            op_type: EntryType,
            expiration: Option<u64>,
        ) -> MidgeResult<()> {
            self.inner
                .add_sorted_with_meta(key, value, seq, op_type, expiration)
        }

        fn add_range_tombstone(&mut self, start: &[u8], end: &[u8], seq: u64) -> MidgeResult<()> {
            self.inner.add_range_tombstone(start, end, seq)
        }

        fn finish_bytes(self: Box<Self>) -> MidgeResult<Vec<u8>> {
            let Self {
                inner,
                reached_finalize,
                cancel_probe,
            } = *self;
            let bytes = inner.finish_bytes()?;
            let _ = reached_finalize.try_send(());
            let cancel = cancel_probe
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_ref()
                .cloned()
                .expect("install worker cancellation probe before compaction");
            while !cancel.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            Ok(bytes)
        }
    }

    fn make_l0_file(
        name: &str,
        cf_id: u32,
        smallest_key: &[u8],
        largest_key: &[u8],
    ) -> cntryl_midge_durability::metadata::FileMeta {
        cntryl_midge_durability::metadata::FileMeta {
            name: name.to_string(),
            level: 0,
            size_bytes: 1,
            cf_id,
            smallest_key: Some(smallest_key.to_vec()),
            largest_key: Some(largest_key.to_vec()),
            ..Default::default()
        }
    }

    fn make_level_file(
        name: &str,
        cf_id: u32,
        level: u32,
        size_bytes: u64,
        smallest_key: &[u8],
        largest_key: &[u8],
    ) -> cntryl_midge_durability::metadata::FileMeta {
        cntryl_midge_durability::metadata::FileMeta {
            name: name.to_string(),
            level,
            size_bytes,
            cf_id,
            smallest_key: Some(smallest_key.to_vec()),
            largest_key: Some(largest_key.to_vec()),
            ..Default::default()
        }
    }

    fn create_test_compaction_actor() -> CompactionActor {
        // Use the modern io::Fs-backed factory
        let fs = Arc::new(cntryl_midge_core::io::MockFs::new());
        let sst_factory = Arc::new(cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 64 * 1024));
        CompactionActor::new(sst_factory)
    }

    fn create_test_compaction_actor_with_config(
        config: LeveledCompactionConfig,
    ) -> CompactionActor {
        let fs = Arc::new(cntryl_midge_core::io::MockFs::new());
        let sst_factory = Arc::new(cntryl_midge_table::sst::FsSstFactoryIo::new(fs, 64 * 1024));
        CompactionActor::new_with_config(sst_factory, config)
    }

    #[test]
    fn should_initialize_compaction_actor_with_no_running_compaction() {
        // Arrange
        // (no setup needed)

        // Act
        let actor = create_test_compaction_actor();

        // Assert
        assert!(!actor.compaction_running);
    }

    #[test]
    fn should_return_none_when_compaction_already_running() {
        // Arrange - a compaction-eligible state, but the actor is already mid-compaction
        let mut actor = create_test_compaction_actor();
        let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
        state.set_compaction_enabled(true);
        state.manifest.test_mut().files.extend([
            make_l0_file("cf0_0001.sst", 0, b"a00", b"a99"),
            make_l0_file("cf0_0002.sst", 0, b"b00", b"b99"),
            make_l0_file("cf0_0003.sst", 0, b"c00", b"c99"),
            make_l0_file("cf0_0004.sst", 0, b"d00", b"d99"),
        ]);
        actor.compaction_running = true;

        // Act - the real check must not schedule a second concurrent compaction
        let plan = actor.check_compaction(&state).expect("compaction check");

        // Assert
        assert!(plan.is_none());
    }

    #[test]
    fn should_set_running_flag_when_compaction_starts() {
        // Arrange
        let mut actor = create_test_compaction_actor();
        let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
        state.set_compaction_enabled(true);
        state.manifest.test_mut().files.extend([
            make_l0_file("cf0_0001.sst", 0, b"a00", b"a99"),
            make_l0_file("cf0_0002.sst", 0, b"b00", b"b99"),
            make_l0_file("cf0_0003.sst", 0, b"c00", b"c99"),
            make_l0_file("cf0_0004.sst", 0, b"d00", b"d99"),
        ]);
        let plan = actor
            .check_compaction(&state)
            .expect("compaction planning")
            .expect("expected compaction plan");
        assert!(!actor.compaction_running);

        // Act - drive the real state transition that guards concurrent compactions
        actor
            .prepare_compaction(&mut state, &plan, None)
            .expect("prepare compaction");

        // Assert
        assert!(actor.compaction_running);
        assert_eq!(actor.active_input_ssts, plan.input_files);
        assert!(actor.prepare_compaction(&mut state, &plan, None).is_err());
    }

    #[test]
    fn should_clear_running_flag_when_compaction_completes() {
        // Arrange
        let mut actor = create_test_compaction_actor();
        let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
        state.set_compaction_enabled(true);
        state.manifest.test_mut().files.extend([
            make_l0_file("cf0_0001.sst", 0, b"a00", b"a99"),
            make_l0_file("cf0_0002.sst", 0, b"b00", b"b99"),
            make_l0_file("cf0_0003.sst", 0, b"c00", b"c99"),
            make_l0_file("cf0_0004.sst", 0, b"d00", b"d99"),
        ]);
        let plan = actor
            .check_compaction(&state)
            .expect("compaction planning")
            .expect("expected compaction plan");
        actor
            .prepare_compaction(&mut state, &plan, None)
            .expect("prepare compaction");
        assert!(actor.compaction_running);

        // Act - the real completion handler, not a direct field write
        let leftover_token = actor.handle_complete(&mut state, &plan.input_files, &[]);

        // Assert
        assert!(!actor.compaction_running);
        assert_eq!(actor.active_input_ssts.len(), 0);
        assert!(leftover_token.is_none());
        assert!(state
            .compaction
            .compacting_ssts
            .iter()
            .all(|name| !plan.input_files.contains(name)));
    }

    #[test]
    fn should_use_configured_l0_file_count_threshold_when_picking_compaction() {
        // Arrange
        let mut actor = create_test_compaction_actor_with_config(LeveledCompactionConfig {
            l0_file_count_threshold: 2,
            ..LeveledCompactionConfig::default()
        });
        let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
        state.set_compaction_enabled(true);
        state.manifest.test_mut().files.extend([
            make_l0_file("cf0_0001.sst", 0, b"a00", b"a99"),
            make_l0_file("cf0_0002.sst", 0, b"b00", b"b99"),
        ]);

        let plan = actor
            .check_compaction(&state)
            .expect("compaction planning")
            .expect("expected compaction plan at configured file-count threshold");

        // Act
        // Assert
        assert_eq!(plan.source_level, 0);
        assert_eq!(plan.target_level, 1);
        assert_eq!(plan.input_files.len(), 2);
    }

    #[test]
    fn should_pick_non_default_column_family_when_default_has_no_candidates() {
        // Arrange
        let mut actor = create_test_compaction_actor();
        let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
        state.set_compaction_enabled(true);
        let cf_id = state
            .create_cf("tenant_cf".to_string())
            .expect("create non-default cf");

        state.manifest.test_mut().files.extend([
            make_l0_file("cf1_0001.sst", cf_id, b"a00", b"a99"),
            make_l0_file("cf1_0002.sst", cf_id, b"b00", b"b99"),
            make_l0_file("cf1_0003.sst", cf_id, b"c00", b"c99"),
            make_l0_file("cf1_0004.sst", cf_id, b"d00", b"d99"),
        ]);

        // Act
        let plan = actor
            .check_compaction(&state)
            .expect("compaction planning")
            .expect("expected compaction plan for non-default cf");

        // Assert
        assert_eq!(plan.cf_id, cf_id);
        assert_eq!(plan.source_level, 0);
        assert_eq!(plan.target_level, 1);
        assert_eq!(plan.input_files.len(), 4);
    }

    #[test]
    fn should_prioritize_underfull_repair_in_one_family_over_l0_debt_in_another() {
        // Arrange
        let mut actor = create_test_compaction_actor();
        let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
        state.set_compaction_enabled(true);
        let repair_cf = state.create_cf("repair_cf".to_string()).expect("create cf");
        let mut left = make_l0_file("repair-left.sst", repair_cf, b"a", b"z");
        let mut right = make_l0_file("repair-right.sst", repair_cf, b"m", b"n");
        left.level = 1;
        right.level = 1;
        left.key_bounds_complete = true;
        right.key_bounds_complete = true;
        state.manifest.test_mut().files.extend([
            make_l0_file("default-1.sst", 0, b"a", b"b"),
            make_l0_file("default-2.sst", 0, b"c", b"d"),
            make_l0_file("default-3.sst", 0, b"e", b"f"),
            make_l0_file("default-4.sst", 0, b"g", b"h"),
            left,
            right,
        ]);

        // Act
        let plan = actor
            .check_compaction(&state)
            .expect("compaction planning")
            .expect("repair debt");

        // Assert
        assert_eq!(plan.cf_id, repair_cf);
        assert_eq!((plan.source_level, plan.target_level), (1, 1));
        assert_eq!(plan.input_files.len(), 2);
    }

    #[test]
    fn should_pick_lowest_column_family_id_when_multiple_non_default_families_need_compaction() {
        // Arrange
        let mut actor = create_test_compaction_actor();
        let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
        state.set_compaction_enabled(true);
        let cf1_id = state.create_cf("cf1".to_string()).expect("create cf1");
        let cf2_id = state.create_cf("cf2".to_string()).expect("create cf2");

        state.manifest.test_mut().files.extend([
            make_l0_file("cf1_0001.sst", cf1_id, b"a00", b"a99"),
            make_l0_file("cf1_0002.sst", cf1_id, b"b00", b"b99"),
            make_l0_file("cf1_0003.sst", cf1_id, b"c00", b"c99"),
            make_l0_file("cf1_0004.sst", cf1_id, b"d00", b"d99"),
            make_l0_file("cf2_0001.sst", cf2_id, b"m00", b"m99"),
            make_l0_file("cf2_0002.sst", cf2_id, b"n00", b"n99"),
            make_l0_file("cf2_0003.sst", cf2_id, b"o00", b"o99"),
            make_l0_file("cf2_0004.sst", cf2_id, b"p00", b"p99"),
        ]);

        // Act
        let plan = actor
            .check_compaction(&state)
            .expect("compaction planning")
            .expect("expected compaction plan when multiple cfs need work");

        // Assert
        assert_eq!(plan.cf_id, cf1_id);
        assert!(plan.input_files.iter().all(|name| name.starts_with("cf1_")));
    }

    #[test]
    fn should_service_next_column_family_across_compaction_completion_cycles() {
        // Arrange
        let mut actor = create_test_compaction_actor();
        let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
        state.set_compaction_enabled(true);
        let first_cf = state
            .create_cf("first".to_string())
            .expect("create first cf");
        let second_cf = state
            .create_cf("second".to_string())
            .expect("create second cf");
        for (cf_id, prefix) in [(first_cf, "first"), (second_cf, "second")] {
            state.manifest.test_mut().files.extend((0..4).map(|index| {
                make_l0_file(
                    &format!("{prefix}_{index}.sst"),
                    cf_id,
                    &[u8::try_from(index).expect("fixture index")],
                    &[u8::try_from(index).expect("fixture index")],
                )
            }));
        }

        // Act
        let first_plan = actor
            .check_compaction(&state)
            .expect("first compaction planning")
            .expect("first eligible compaction plan");
        actor.compaction_running = true;
        let _ = actor.handle_complete(&mut state, &first_plan.input_files, &[]);
        let second_plan = actor
            .check_compaction(&state)
            .expect("second compaction planning")
            .expect("second eligible compaction plan");
        actor.compaction_running = true;
        let _ = actor.handle_complete(&mut state, &second_plan.input_files, &[]);
        let wrapped_plan = actor
            .check_compaction(&state)
            .expect("wrapped compaction planning")
            .expect("first column family remains eligible");

        // Assert
        assert_eq!(first_plan.cf_id, first_cf);
        assert_eq!(second_plan.cf_id, second_cf);
        assert_eq!(wrapped_plan.cf_id, first_cf);
    }

    #[test]
    fn should_prioritize_critical_l0_round_robin_across_column_families() {
        // Arrange
        let config = LeveledCompactionConfig {
            l0_file_count_threshold: 2,
            l1_target_size: 1,
            ..LeveledCompactionConfig::default()
        };
        let mut actor = create_test_compaction_actor_with_config(config);
        let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
        state.set_compaction_enabled(true);
        state.limits.l0_compaction_trigger = 2;
        state.limits.max_immutable_memtables = 0;
        let first_cf = state.create_cf("first".to_string()).expect("create first");
        let second_cf = state
            .create_cf("second".to_string())
            .expect("create second");
        for (cf_id, prefix) in [(first_cf, "first"), (second_cf, "second")] {
            state.manifest.test_mut().files.extend((0..3).map(|index| {
                make_l0_file(
                    &format!("{prefix}-l0-{index}.sst"),
                    cf_id,
                    &[u8::try_from(index).expect("fixture key")],
                    &[u8::try_from(index).expect("fixture key")],
                )
            }));
        }
        state.manifest.test_mut().files.push(make_level_file(
            "deep-overfull.sst",
            0,
            1,
            2,
            b"a",
            b"z",
        ));

        // Act
        let first = actor
            .check_compaction(&state)
            .expect("first planning")
            .expect("first critical plan");
        actor.compaction_running = true;
        let _ = actor.handle_complete(&mut state, &first.input_files, &[]);
        let second = actor
            .check_compaction(&state)
            .expect("second planning")
            .expect("second critical plan");

        // Assert
        assert_eq!(first.cf_id, first_cf);
        assert_eq!(second.cf_id, second_cf);
        assert_eq!(first.source_level, 0);
        assert_eq!(second.source_level, 0);
    }

    #[test]
    fn should_pick_higher_inner_debt_ratio_across_column_families() {
        // Arrange
        let config = LeveledCompactionConfig {
            l1_target_size: 100,
            level_multiplier: 10,
            max_levels: 5,
            ..LeveledCompactionConfig::default()
        };
        let mut actor = create_test_compaction_actor_with_config(config);
        let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
        state.set_compaction_enabled(true);
        let shallow = state.create_cf("shallow".to_string()).unwrap();
        let deep = state.create_cf("deep".to_string()).unwrap();
        state.manifest.test_mut().files.extend([
            make_level_file("shallow.sst", shallow, 1, 300, b"a", b"z"),
            make_level_file("deep.sst", deep, 3, 11_000, b"a", b"z"),
        ]);

        // Act
        let plan = actor.check_compaction(&state).unwrap().unwrap();

        // Assert
        assert_eq!((plan.cf_id, plan.source_level), (shallow, 1));
    }

    #[test]
    fn should_pick_deeper_inner_level_when_debt_ratios_tie_before_soft_l0() {
        // Arrange
        let config = LeveledCompactionConfig {
            l0_file_count_threshold: 2,
            l1_target_size: 1,
            level_multiplier: 1,
            max_levels: 5,
            ..LeveledCompactionConfig::default()
        };
        let mut actor = create_test_compaction_actor_with_config(config);
        let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
        state.set_compaction_enabled(true);
        state.limits.l0_compaction_trigger = 2;
        state.limits.max_immutable_memtables = 10;
        state.manifest.test_mut().files.extend([
            make_l0_file("l0-a.sst", 0, b"a", b"b"),
            make_l0_file("l0-b.sst", 0, b"c", b"d"),
            make_level_file("l1-overfull.sst", 0, 1, 2, b"e", b"f"),
            make_level_file("l3-overfull.sst", 0, 3, 2, b"g", b"h"),
        ]);

        // Act
        let plan = actor
            .check_compaction(&state)
            .expect("compaction planning")
            .expect("deep debt plan");

        // Assert
        assert_eq!(plan.source_level, 3);
        assert_eq!(plan.target_level, 4);
    }

    #[test]
    fn should_force_soft_l0_work_during_manual_debt_drain() {
        // Arrange
        let mut actor = create_test_compaction_actor();
        let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
        state
            .manifest
            .test_mut()
            .files
            .push(make_l0_file("one-soft-l0.sst", 0, b"a", b"z"));
        assert!(actor
            .check_compaction(&state)
            .expect("background planning")
            .is_none());

        // Act
        let plan = actor
            .check_manual_compaction(&state)
            .expect("manual planning")
            .expect("manual L0 plan");

        // Assert
        assert_eq!(plan.source_files, vec!["one-soft-l0.sst".to_string()]);
        assert_eq!(plan.source_level, 0);
    }

    fn write_shutdown_compaction_input(
        state: &mut RuntimeState,
        factory: &dyn SstFactory,
        input_name: &str,
    ) -> Vec<u8> {
        let input_path = state.host_sst_dir().join(input_name);
        let mut input_writer = factory.create().expect("create input SST writer");
        input_writer
            .add_with_meta(
                b"key",
                Some(b"authoritative value"),
                1,
                EntryType::Put,
                None,
            )
            .expect("write input value");
        cntryl_midge_table::sst::fs::finish_writer_to_path(input_writer, &input_path)
            .expect("finalize input SST");
        let input_bytes = std::fs::read(&input_path).expect("read input fixture");
        state
            .manifest
            .test_mut()
            .files
            .push(cntryl_midge_durability::metadata::FileMeta {
                name: input_name.to_string(),
                level: 0,
                size_bytes: u64::try_from(input_bytes.len()).expect("input size fits u64"),
                cf_id: 0,
                smallest_key: Some(b"key".to_vec()),
                largest_key: Some(b"key".to_vec()),
                ..Default::default()
            });
        input_bytes
    }

    #[test]
    fn should_reconcile_compaction_state_given_shutdown_mid_async_compaction() {
        // Arrange
        let temp = tempfile::tempdir().expect("temp dir");
        let mut state = RuntimeState::new(temp.path().to_path_buf(), false);
        std::fs::create_dir_all(state.host_sst_dir()).expect("create SST dir");
        let input_name = "000000_00_00000000000000000001.sst".to_string();
        let output_name = "000000_01_00000000000000000002.sst".to_string();
        let input_path = state.host_sst_dir().join(&input_name);
        let output_path = state.host_sst_dir().join(&output_name);
        let real_fs = Arc::new(
            cntryl_midge_core::io::RealFs::new(state.host_sst_dir()).expect("create real SST fs"),
        );
        let delegate: Arc<dyn cntryl_midge_table::sst::SstFactory> =
            Arc::new(cntryl_midge_table::sst::FsSstFactoryIo::new(real_fs, 4096));
        let input_bytes =
            write_shutdown_compaction_input(&mut state, delegate.as_ref(), &input_name);

        let cloud = Arc::new(
            cntryl_midge_storage::filesystem::FileSystem::new(temp.path().join("hybrid-cloud"))
                .expect("create cloud storage"),
        );
        let hybrid = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
            cloud,
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        ));
        let (reached_tx, reached_rx) = std::sync::mpsc::sync_channel(1);
        let cancel_probe = Arc::new(std::sync::Mutex::new(None));
        let factory = Arc::new(BlockingFinalizeFactory {
            delegate,
            reached_finalize: reached_tx,
            cancel_probe: Arc::clone(&cancel_probe),
        });
        let mut actor = CompactionActor::new(factory);
        let compaction_storage: Arc<dyn CompactionStorage> = hybrid.clone();
        *cancel_probe
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some(Arc::clone(&actor.worker_cancel));
        let mut plan = crate::compaction::CompactionPlan::new(0, 0, 1).with_output_seq(2);
        plan.add_test_source(input_name.clone());
        let (completion_tx, completion_rx) = crossbeam::channel::unbounded();
        actor
            .run_compaction(
                &mut state,
                &plan,
                Some(&compaction_storage),
                Some(completion_tx),
                None,
                &CompressionPolicy::default(),
            )
            .expect("launch actual async compaction");
        assert_eq!(state.active_compactions.load(Ordering::SeqCst), 1);
        assert!(hybrid.budget_snapshot().total_committed_bytes > 0);
        reached_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("real compaction worker must reach output finalization");

        // Act
        actor.cancel_and_join_worker(&mut state, Some(&compaction_storage));
        actor.cancel_and_join_worker(&mut state, Some(&compaction_storage));

        // Assert
        assert!(matches!(
            completion_rx.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(RuntimeMsg::CompactionComplete {
                succeeded: false,
                output_ssts,
                ..
            }) if output_ssts.is_empty()
        ));
        assert!(
            actor.worker_handle.is_none(),
            "shutdown must join the worker"
        );
        assert_eq!(state.active_compactions.load(Ordering::SeqCst), 0);
        assert_eq!(state.compaction.compacting_ssts.len(), 0);
        assert_eq!(
            std::fs::read(&input_path).expect("read retained input"),
            input_bytes,
            "shutdown must retain authoritative inputs byte-for-byte"
        );
        assert!(!output_path.exists(), "shutdown must remove staged output");
        assert_eq!(hybrid.budget_snapshot().total_committed_bytes, 0);
        assert!(actor.storage_reservation.is_none());
    }
}
