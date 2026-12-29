//! Lease-fenced compaction publication worker.
//!
//! The event loop owns the manifest mutation and read-view installation. This
//! worker owns only full-file and provider work, returning a small completion
//! after each durable publication boundary.

pub(crate) use super::local::LocalPublication;
mod cloud;
use super::PreparedCompactionOutput;
use crate::runtime::read_snapshot::PreparedCloudView;
pub(crate) use cloud::CloudPublication;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::selection::local::LocalSelection;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;

const COMPACTION_PUBLISH_CHANNEL_CAPACITY: usize = 1;

/// Exact operation identity carried across asynchronous publication phases.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CompactionPublicationToken {
    pub request_id: u64,
    /// A worker receipt is valid for one submission, including retries
    /// that reuse both the operation identity and phase.
    pub attempt: u64,
    pub writer_epoch: u64,
    pub cf_id: cntryl_midge_core::types::ColumnFamilyId,
    pub target_level: u32,
    pub output_generation: u64,
    pub input_ssts: Vec<String>,
    pub output_ssts: Vec<String>,
    /// Worker start time, recorded into the compaction latency histogram
    /// when the manifest publishes. `None` when the actor had no record.
    pub started_at: Option<std::time::Instant>,
}

impl CompactionPublicationToken {
    pub(crate) fn is_promotion(&self) -> bool {
        !self.input_ssts.is_empty() && self.input_ssts == self.output_ssts
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompactionPublishPhase {
    /// FORMAT 11 atomically selects replacement tables and settles its intent.
    SelectedCommitted,
    /// The `OutputDurable` intent is local; prove outputs and mirror that intent.
    OutputDurable,
    /// The manifest batch is local; mirror its new control state.
    ManifestPublished,
    /// The local intent was cleared after snapshot/GC handoff; mirror that clear.
    IntentCleared,
}

#[derive(Clone)]
pub(crate) struct CompactionPublishTask {
    /// Exact loop-admitted control cut; None only for serialized startup/inline
    /// compatibility and local-only publication.
    pub metadata_cut: Option<Arc<crate::runtime::CapturedMetadataCut>>,
    pub token: CompactionPublicationToken,
    pub phase: CompactionPublishPhase,
    pub outputs: Vec<PreparedCompactionOutput>,
    /// The database root; outputs are read back at root-relative `sst/` keys.
    pub fs: Arc<dyn cntryl_midge_core::io::Fs>,
    pub hybrid_storage: Option<Arc<cntryl_midge_storage::HybridStorage>>,
    pub cloud_metadata_storage: Option<Arc<cntryl_midge_storage::cloud::CloudStorage>>,
    pub metadata_publication_lock: crate::runtime::MetadataPublicationLock,
    pub lease_healthy: Option<Arc<AtomicBool>>,
    pub lease_validity: Option<Arc<cntryl_midge_durability::lease::LeaseValidity>>,
    pub leader_store: Option<Arc<dyn cntryl_midge_durability::lease::LeaderStore>>,
    pub leader_holder_id: Option<String>,
    pub publication_memory_limit: usize,
    pub runtime_response_timeout: std::time::Duration,
    pub manual_deadline: Option<OperationDeadline>,
    /// Immutable contents and exact applied edit cut captured by the loop.
    pub checkpoint: Option<(
        Arc<cntryl_midge_durability::metadata::store::ManifestStore>,
        cntryl_midge_durability::metadata::Manifest,
    )>,
}

pub(crate) struct CompactionPublishCompletion {
    pub token: CompactionPublicationToken,
    pub phase: CompactionPublishPhase,
    pub result: MidgeResult<()>,
    pub selected: Option<SelectedReceipt>,
}

pub(crate) enum SelectedReceipt {
    Local(Arc<LocalSelection>),
    Cloud(PreparedCloudView),
}

impl CompactionPublishCompletion {
    pub(super) fn selected(
        token: CompactionPublicationToken,
        result: MidgeResult<SelectedReceipt>,
    ) -> Self {
        let (selected, result) = match result {
            Ok(receipt) => (Some(receipt), Ok(())),
            Err(error) => (None, Err(error)),
        };
        Self {
            token,
            phase: CompactionPublishPhase::SelectedCommitted,
            result,
            selected,
        }
    }
}

enum Publication {
    Legacy(Box<CompactionPublishTask>),
    Local(Box<LocalPublication>),
    Cloud(Box<CloudPublication>),
}

enum CompactionPublishWorkerTask {
    Publish(Publication, cntryl_midge_core::failpoints::WorkerGate),
    Shutdown,
}

/// One bounded publication worker. It is intentionally distinct from the
/// flush worker: a busy flush build must not make compaction completion block
/// the runtime thread while it waits to enqueue publication I/O.
pub(crate) struct CompactionPublishActor {
    in_progress: bool,
    inline: bool,
    completion_tx: crossbeam::channel::Sender<CompactionPublishCompletion>,
    task_tx: Option<crossbeam::channel::Sender<CompactionPublishWorkerTask>>,
    worker_handle: Option<JoinHandle<()>>,
}

impl CompactionPublishActor {
    pub(crate) fn new(
        completion_tx: crossbeam::channel::Sender<CompactionPublishCompletion>,
        inline: bool,
    ) -> MidgeResult<Self> {
        if inline {
            return Ok(Self {
                in_progress: false,
                inline: true,
                completion_tx,
                task_tx: None,
                worker_handle: None,
            });
        }

        let (task_tx, task_rx) = crossbeam::channel::bounded(COMPACTION_PUBLISH_CHANNEL_CAPACITY);
        let worker_completion_tx = completion_tx.clone();
        let worker_handle = std::thread::Builder::new()
            .name("midge-compaction-publish".to_string())
            .spawn(move || Self::worker_loop(&task_rx, &worker_completion_tx))
            .map_err(|error| {
                MidgeError::Internal(format!("spawn compaction publisher: {error}"))
            })?;

        Ok(Self {
            in_progress: false,
            inline: false,
            completion_tx,
            task_tx: Some(task_tx),
            worker_handle: Some(worker_handle),
        })
    }

    pub(crate) const fn is_inflight(&self) -> bool {
        self.in_progress
    }

    pub(crate) const fn is_inline(&self) -> bool {
        self.inline
    }

    pub(crate) fn submit(&mut self, task: CompactionPublishTask) -> MidgeResult<()> {
        self.enqueue(Publication::Legacy(Box::new(task)))
    }

    pub(crate) fn submit_local(&mut self, task: LocalPublication) -> MidgeResult<()> {
        self.enqueue(Publication::Local(Box::new(task)))
    }

    pub(crate) fn submit_cloud(&mut self, task: CloudPublication) -> MidgeResult<()> {
        self.enqueue(Publication::Cloud(Box::new(task)))
    }

    fn enqueue(&mut self, task: Publication) -> MidgeResult<()> {
        if self.in_progress {
            return Err(MidgeError::Busy(
                "compaction publication worker already has an in-flight task".to_string(),
            ));
        }
        if self.inline {
            self.in_progress = true;
            Self::send_completion(&self.completion_tx, task);
            return Ok(());
        }

        self.task_tx
            .as_ref()
            .ok_or_else(|| {
                MidgeError::Internal("compaction publication worker is unavailable".to_string())
            })?
            .try_send(CompactionPublishWorkerTask::Publish(
                task,
                cntryl_midge_core::failpoints::worker_gate(),
            ))
            .map_err(|error| {
                MidgeError::Busy(format!(
                    "compaction publication worker queue is full: {error}"
                ))
            })?;
        self.in_progress = true;
        Ok(())
    }

    pub(crate) fn finish_task(&mut self) {
        self.in_progress = false;
    }

    pub(crate) fn shutdown_and_join(&mut self) -> MidgeResult<()> {
        if let Some(task_tx) = self.task_tx.take() {
            task_tx
                .send(CompactionPublishWorkerTask::Shutdown)
                .map_err(|error| {
                    MidgeError::Internal(format!("stop compaction publisher: {error}"))
                })?;
        }
        if let Some(handle) = self.worker_handle.take() {
            handle.join().map_err(|_| {
                MidgeError::Internal("compaction publication worker panicked".to_string())
            })?;
        }
        self.in_progress = false;
        Ok(())
    }

    fn worker_loop(
        task_rx: &crossbeam::channel::Receiver<CompactionPublishWorkerTask>,
        completion_tx: &crossbeam::channel::Sender<CompactionPublishCompletion>,
    ) {
        while let Ok(task) = task_rx.recv() {
            match task {
                CompactionPublishWorkerTask::Publish(task, gate) => {
                    gate.run(|| Self::send_completion(completion_tx, task));
                }
                CompactionPublishWorkerTask::Shutdown => break,
            }
        }
    }

    fn send_completion(
        completion_tx: &crossbeam::channel::Sender<CompactionPublishCompletion>,
        publication: Publication,
    ) {
        let task = match publication {
            Publication::Local(task) => {
                let _ = completion_tx.send(task.run());
                return;
            }
            Publication::Cloud(task) => {
                let _ = completion_tx.send(task.run());
                return;
            }
            Publication::Legacy(task) => task,
        };
        let token = task.token.clone();
        let phase = task.phase;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run_task(&task)))
            .unwrap_or_else(|panic| {
                tracing::error!(?panic, "compaction publication task panicked");
                Err(MidgeError::Internal(
                    "compaction publication task panicked".to_string(),
                ))
            });
        let _ = completion_tx.send(CompactionPublishCompletion {
            selected: None,
            token,
            phase,
            result,
        });
    }
}

fn run_task(task: &CompactionPublishTask) -> MidgeResult<()> {
    let deadline = task
        .manual_deadline
        .unwrap_or_else(|| OperationDeadline::from_budget(task.runtime_response_timeout));
    match task.phase {
        CompactionPublishPhase::SelectedCommitted => {
            return Err(MidgeError::Fenced(
                "missing selected publication authority".into(),
            ));
        }
        CompactionPublishPhase::OutputDurable => {
            validate_task_lease(task, &deadline)?;
            mirror_control_metadata(task, &deadline)?;
            validate_task_lease(task, &deadline)?;
            verify_or_stage_outputs(task, &deadline)?;
            cntryl_midge_core::failpoints::fail_point!(&format!(
                "midge::compaction::output::{}",
                task.token.cf_id
            ));
            cntryl_midge_core::failpoints::fail_point!(
                "slice7::after_compaction_output_durable_before_manifest_publish"
            );
        }
        CompactionPublishPhase::ManifestPublished => {
            validate_task_lease(task, &deadline)?;
            if let Some((store, captured)) = &task.checkpoint {
                store.save_captured_snapshot_for(
                    cntryl_midge_durability::metadata::accounting::Origin::CompactionBeforeGc,
                    captured,
                )?;
                validate_task_lease(task, &deadline)?;
            }
            mirror_control_metadata(task, &deadline)?;
            // This is the last provider-authority observation before the
            // event loop may retire inputs. The loop checks only the shared
            // health flag so it does not reintroduce a provider round trip.
            validate_task_lease(task, &deadline)?;
        }
        CompactionPublishPhase::IntentCleared => {
            validate_task_lease(task, &deadline)?;
            mirror_control_metadata(task, &deadline)?;
        }
    }
    if task
        .manual_deadline
        .is_some_and(|deadline| deadline.is_expired())
    {
        return Err(MidgeError::Timeout(
            "manual compaction deadline expired before publication worker completion".into(),
        ));
    }
    Ok(())
}

fn validate_task_lease(
    task: &CompactionPublishTask,
    deadline: &OperationDeadline,
) -> MidgeResult<()> {
    if let Some(healthy) = &task.lease_healthy {
        if !healthy.load(Ordering::Acquire) {
            return Err(MidgeError::Fenced(
                "lease heartbeat reports unhealthy — refusing compaction publication".to_string(),
            ));
        }
    }
    let validate = || {
        if let Some(validity) = &task.lease_validity {
            validity
                .remaining(task.token.writer_epoch)
                .map_err(|error| {
                    error.into_validation_error("compaction monotonic lease validity")
                })?;
        }
        Ok(())
    };
    validate()?;
    if deadline.is_expired() {
        return Err(MidgeError::Timeout(
            "operation deadline exhausted before compaction lease validation".to_string(),
        ));
    }
    let Some(store) = &task.leader_store else {
        return Ok(());
    };
    let holder_id = task.leader_holder_id.as_deref().unwrap_or_default();
    store
        .validate_epoch_with_timeout(holder_id, task.token.writer_epoch, deadline.remaining())
        .map_err(|error| {
            let mapped = error.into_validation_error("compaction lease validation failed");
            let mapped = if matches!(mapped, MidgeError::Fenced(_)) {
                mapped
            } else if deadline.is_expired() {
                MidgeError::Timeout(format!(
                    "compaction lease validation exceeded the operation deadline: {mapped}"
                ))
            } else {
                mapped
            };
            if matches!(mapped, MidgeError::Fenced(_)) {
                if let Some(healthy) = &task.lease_healthy {
                    healthy.store(false, Ordering::Release);
                }
                tracing::error!(%mapped, "compaction publication lease validation failed; runtime fenced");
            }
            mapped
        })?;
    validate()
}

fn verify_or_stage_outputs(
    task: &CompactionPublishTask,
    deadline: &OperationDeadline,
) -> MidgeResult<()> {
    let Some(hybrid) = &task.hybrid_storage else {
        return Ok(());
    };
    let budget = cntryl_midge_core::common::resource_budget::ResourceBudget::new(
        task.publication_memory_limit,
    );
    let mut proofs = Vec::new();
    for output in &task.outputs {
        if let Some(proof) = output.proof.clone() {
            proofs.push(proof);
            continue;
        }
        let checksum = output.metadata.content_crc32c.ok_or_else(|| {
            MidgeError::Corruption(format!(
                "compaction output '{}' lacks a checksum for worker staging",
                output.metadata.name
            ))
        })?;
        validate_task_lease(task, deadline)?;
        let key = cntryl_midge_core::cloud_layout::object_key(&output.metadata.name);
        let path = cntryl_midge_table::sst::fs::sst_key(&output.metadata.name);
        let source = cntryl_midge_storage::hybrid::backend::ImmutableFileSource {
            key: &key,
            fs: task.fs.as_ref(),
            path: &path,
            size: output.metadata.size_bytes,
            checksum,
        };
        if task.manual_deadline.is_some() {
            hybrid.publish_immutable_file_within(source, &budget, deadline)?;
        } else {
            hybrid.publish_immutable_file(source, &budget)?;
        }
    }
    if !proofs.is_empty() {
        hybrid.verify_remote_object_guards_within(&proofs, deadline)?;
    }
    validate_task_lease(task, deadline)
}

fn mirror_control_metadata(
    task: &CompactionPublishTask,
    deadline: &OperationDeadline,
) -> MidgeResult<()> {
    let Some(cloud) = &task.cloud_metadata_storage else {
        return Ok(());
    };
    let leader_store = task.leader_store.as_deref().ok_or_else(|| {
        MidgeError::Fenced("cloud compaction metadata mirror has no leader store".into())
    })?;
    let context = crate::runtime::hybrid_persistence::CloudMetadataMirrorContext {
        cloud,
        fs: task
            .metadata_cut
            .as_ref()
            .map_or(task.fs.as_ref(), |cut| cut.fs().as_ref()),
        publication_lock: &task.metadata_publication_lock,
        lock_wait_budget: cloud.callback_timeout(),
        deadline,
        authority: crate::runtime::hybrid_persistence::CloudMetadataMirrorAuthority {
            store: leader_store,
            holder_id: task.leader_holder_id.as_deref().unwrap_or_default(),
            writer_epoch: task.token.writer_epoch,
        },
    };
    let result = if let Some(cut) = &task.metadata_cut {
        crate::runtime::hybrid_persistence::mirror_captured_control_metadata_within(
            context,
            cut,
            |deadline| validate_task_lease(task, deadline),
        )
    } else {
        crate::runtime::hybrid_persistence::mirror_control_metadata_within(context, |deadline| {
            validate_task_lease(task, deadline)
        })
    };
    result
    .map_err(|error| {
        if matches!(error, MidgeError::Busy(_))
            && task.manual_deadline.is_some_and(|deadline| deadline.is_expired())
        {
            MidgeError::Timeout(format!(
                "manual compaction deadline exhausted with cloud metadata authority still uncertain: {error}"
            ))
        } else {
            error
        }
    })
}

#[cfg(test)]
pub(crate) fn checksummed_file_crc_for_publication_test(
    fs: &Arc<dyn cntryl_midge_core::io::Fs>,
    path: &std::path::Path,
    budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
) -> MidgeResult<u32> {
    const CRC_BUFFER_SIZE: usize = 64 * 1024;
    let _reservation = budget.reserve(CRC_BUFFER_SIZE, "SST checksum buffer")?;
    Ok(cntryl_midge_table::sst::fs::file_identity_with_fs(fs, path)?.1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_reject_compaction_publication_when_validity_expires_without_watchdog() {
        // Arrange
        let validity = Arc::new(cntryl_midge_durability::lease::LeaseValidity::new());
        validity
            .activate(
                7,
                std::time::Instant::now() + std::time::Duration::from_mins(1),
            )
            .unwrap();
        let task = CompactionPublishTask {
            token: CompactionPublicationToken {
                request_id: 1,
                attempt: 1,
                writer_epoch: 7,
                cf_id: 0,
                target_level: 1,
                output_generation: 1,
                input_ssts: Vec::new(),
                output_ssts: Vec::new(),
                started_at: None,
            },
            phase: CompactionPublishPhase::OutputDurable,
            outputs: Vec::new(),
            fs: Arc::new(cntryl_midge_core::io::MockFs::new()),
            hybrid_storage: None,
            cloud_metadata_storage: None,
            metadata_cut: None,
            metadata_publication_lock: crate::runtime::MetadataPublicationLock::default(),
            lease_healthy: Some(Arc::new(AtomicBool::new(true))),
            lease_validity: Some(Arc::clone(&validity)),
            leader_store: None,
            leader_holder_id: None,
            publication_memory_limit: 4096,
            runtime_response_timeout: std::time::Duration::from_secs(5),
            manual_deadline: None,
            checkpoint: None,
        };
        validity.expire_for_test();
        // Act
        let result = run_task(&task);
        // Assert
        assert!(matches!(result, Err(MidgeError::Fenced(_))));
    }
}
