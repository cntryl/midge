//! Lease-fenced compaction publication worker.
//!
//! The event loop owns the manifest mutation and read-view installation. This
//! worker owns only full-file and provider work, returning a small completion
//! after each durable publication boundary.

pub(crate) use super::local::LocalPublication;
mod cloud;
use crate::runtime::read_snapshot::PreparedCloudView;
pub(crate) use cloud::CloudPublication;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::selection::local::LocalSelection;
use std::sync::Arc;
use std::thread::JoinHandle;

const COMPACTION_PUBLISH_CHANNEL_CAPACITY: usize = 1;

/// Exact operation identity carried across asynchronous publication.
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

pub(crate) struct CompactionPublishCompletion {
    pub token: CompactionPublicationToken,
    pub result: MidgeResult<()>,
    pub selected: Option<SelectedReceipt>,
}

pub(crate) enum SelectedReceipt {
    /// The cut and the pins of its new outputs.
    Local(
        Arc<LocalSelection>,
        Vec<(
            cntryl_midge_durability::selection::table::VerifiedTable,
            cntryl_midge_durability::selection::table::PinnedTable,
        )>,
    ),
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
            result,
            selected,
        }
    }
}

enum Publication {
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
        match publication {
            Publication::Local(task) => {
                let _ = completion_tx.send(task.run());
            }
            Publication::Cloud(task) => {
                let _ = completion_tx.send(task.run());
            }
        }
    }
}
