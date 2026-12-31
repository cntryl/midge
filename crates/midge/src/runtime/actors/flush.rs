//! Persistent, lease-fenced memtable flush worker.
//!
//! The runtime thread owns freeze/install decisions. This actor owns one
//! bounded worker thread that performs only immutable build/publication I/O and
//! returns deltas for the runtime to validate and install.

use crate::runtime::state::FlushBuildMetrics;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Instant;

#[cfg(test)]
const DEFAULT_FLUSH_MEMORY_BYTES: usize = 256 * 1024 * 1024;

mod cloud;
mod local;
pub(crate) use cloud::{CloudFlushCompletion, CloudFlushReceipt, CloudFlushTask};
pub(crate) use local::{
    LocalBuildCompletion, LocalBuildTask, LocalFlushCompletion, LocalFlushReceipt, LocalFlushTask,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FlushIdentity {
    pub flush_id: u64,
    pub writer_epoch: u64,
    pub cf_id: cntryl_midge_core::types::ColumnFamilyId,
    pub sequence: u64,
}

pub(crate) enum FlushWorkerResult {
    LocalBuilt(Box<LocalBuildCompletion>),
    Local(Box<LocalFlushCompletion>),
    Cloud(Box<CloudFlushCompletion>),
}

impl FlushWorkerResult {
    pub(crate) fn identity(&self) -> FlushIdentity {
        match self {
            Self::LocalBuilt(result) => result.identity,
            Self::Local(result) => result.identity,
            Self::Cloud(result) => result.identity,
        }
    }
}

enum FlushWorkerTask {
    LocalBuild(Box<LocalBuildTask>),
    Local(Box<local::Submission>),
    Cloud(Box<CloudFlushTask>, OperationDeadline),
    Shutdown,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FlushPhase {
    LocalBuild,
    Local,
    Cloud,
}

struct SubmittedFlushTask {
    task: FlushWorkerTask,
    finished: Arc<AtomicBool>,
    gate: cntryl_midge_core::failpoints::WorkerGate,
}

struct FlushOwner {
    identity: FlushIdentity,
    phase: Option<FlushPhase>,
    finished: Arc<AtomicBool>,
}

// Release the frozen memtable before exposing completion. Only a panic
// before staging is guaranteed to precede any control publication.
fn run_selected<T>(
    finished: &AtomicBool,
    output: &crossbeam::channel::Sender<FlushWorkerResult>,
    builds: Option<&FlushBuildMetrics>,
    execute: impl FnOnce(&mut dyn FnMut()) -> MidgeResult<T>,
    complete: impl FnOnce(MidgeResult<T>, Option<u64>) -> FlushWorkerResult,
) {
    let started = Instant::now();
    let record_build = |ended: Instant| {
        if let Some(builds) = builds {
            builds.record(u64::try_from((ended - started).as_nanos()).unwrap_or(u64::MAX));
        }
    };
    let mut staged = None;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        execute(&mut || {
            let at = Instant::now();
            staged = Some(at);
            record_build(at);
        })
    }))
    .unwrap_or_else(|panic| {
        tracing::error!(?panic, "selected flush worker panicked");
        if staged.is_none() {
            return Err(MidgeError::Internal(
                "interrupted selected flush build".into(),
            ));
        }
        Err(MidgeError::OutcomeUnknown(
            "interrupted selected flush publication".into(),
        ))
    });
    let ended = Instant::now();
    if staged.is_none() {
        record_build(ended);
    }
    let publish_ns = staged.map(|at| u64::try_from((ended - at).as_nanos()).unwrap_or(u64::MAX));
    let completion = complete(result, publish_ns);
    finished.store(true, Ordering::Release);
    let _ = output.send(completion);
}

/// Bounded reusable workers, with one owned pipeline per column family.
pub struct FlushActor {
    fs: Arc<dyn cntryl_midge_core::io::Fs>,
    owners: std::collections::HashMap<u64, FlushOwner>,
    worker_limit: usize,
    submitted: u64,
    memory_mode: bool,
    task_tx: Option<crossbeam::channel::Sender<SubmittedFlushTask>>,
    worker_handles: Vec<JoinHandle<()>>,
}

impl FlushActor {
    #[cfg(test)]
    pub fn new(
        fs: &Arc<dyn cntryl_midge_core::io::Fs>,
        memory_mode: bool,
        completion_tx: &crossbeam::channel::Sender<FlushWorkerResult>,
    ) -> MidgeResult<Self> {
        Self::new_with_memory_limit(fs, memory_mode, completion_tx, DEFAULT_FLUSH_MEMORY_BYTES)
    }

    /// Start the worker. It builds SSTs through `fs`, the database root, so
    /// staging, scratch and final outputs are all root-relative paths in it.
    #[cfg(test)]
    pub(crate) fn new_with_memory_limit(
        fs: &Arc<dyn cntryl_midge_core::io::Fs>,
        memory_mode: bool,
        completion_tx: &crossbeam::channel::Sender<FlushWorkerResult>,
        memory_bytes: usize,
    ) -> MidgeResult<Self> {
        Self::new_with_worker_count(
            fs,
            memory_mode,
            completion_tx,
            &cntryl_midge_core::common::resource_budget::ResourceBudget::new(memory_bytes),
            1,
        )
    }

    pub(crate) fn new_with_worker_count(
        fs: &Arc<dyn cntryl_midge_core::io::Fs>,
        memory_mode: bool,
        completion_tx: &crossbeam::channel::Sender<FlushWorkerResult>,
        budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
        workers: usize,
    ) -> MidgeResult<Self> {
        if !(1..=64).contains(&workers) {
            return Err(MidgeError::InvalidArgument(
                "flush concurrency must be in 1..=64".into(),
            ));
        }
        let mut actor = Self {
            fs: Arc::clone(fs),
            owners: std::collections::HashMap::new(),
            worker_limit: workers,
            submitted: 0,
            memory_mode,
            task_tx: None,
            worker_handles: Vec::new(),
        };
        if memory_mode {
            return Ok(actor);
        }
        let (task_tx, task_rx) = crossbeam::channel::bounded::<SubmittedFlushTask>(workers);
        actor.task_tx = Some(task_tx);
        for index in 0..workers {
            let task_rx = task_rx.clone();
            let completion_tx = completion_tx.clone();
            let budget = budget.clone();
            let worker = std::thread::Builder::new()
                .name(format!("midge-flush-{index}"))
                .spawn(move || Self::worker_loop(&task_rx, &completion_tx, &budget))
                .map_err(|error| MidgeError::Internal(format!("spawn flush worker: {error}")))?;
            actor.worker_handles.push(worker);
        }
        Ok(actor)
    }

    pub(crate) fn is_inflight(&self) -> bool {
        self.owners.values().any(|owner| owner.phase.is_some())
    }

    pub(crate) fn has_capacity(&self) -> bool {
        self.owners.len() < self.worker_limit
    }
    #[cfg(test)]
    pub(crate) fn has_pipeline(&self, id: u64) -> bool {
        self.owners.contains_key(&id)
    }
    pub(crate) fn owns_pipeline(&self, cf_id: u32, flush_id: u64) -> bool {
        self.owners
            .get(&flush_id)
            .is_some_and(|owner| owner.identity.cf_id == cf_id)
    }
    pub(crate) fn can_start_or_resume(&self, cf_id: u32, flush_id: u64) -> bool {
        self.owners
            .get(&flush_id)
            .is_some_and(|owner| owner.identity.cf_id == cf_id && owner.phase.is_none())
            || (self.has_capacity()
                && !self
                    .owners
                    .values()
                    .any(|owner| owner.identity.cf_id == cf_id))
    }

    fn submit_task(
        &mut self,
        identity: FlushIdentity,
        task: FlushWorkerTask,
        resume: bool,
    ) -> MidgeResult<()> {
        if !self.can_start_or_resume(identity.cf_id, identity.flush_id)
            || (!resume && self.owners.contains_key(&identity.flush_id))
        {
            return Err(MidgeError::Busy(
                "flush pipeline capacity or column family is owned".into(),
            ));
        }
        if self
            .owners
            .get(&identity.flush_id)
            .is_some_and(|owner| owner.identity != identity)
        {
            return Err(MidgeError::Fenced(
                "flush task changed its accepted identity".into(),
            ));
        }
        let phase = match &task {
            FlushWorkerTask::LocalBuild(_) => FlushPhase::LocalBuild,
            FlushWorkerTask::Local(_) => FlushPhase::Local,
            FlushWorkerTask::Cloud(..) => FlushPhase::Cloud,
            FlushWorkerTask::Shutdown => {
                return Err(MidgeError::Internal(
                    "shutdown is not a flush pipeline task".into(),
                ))
            }
        };
        let finished = Arc::new(AtomicBool::new(false));
        self.task_tx
            .as_ref()
            .ok_or_else(|| MidgeError::Internal("flush workers are unavailable".into()))?
            .try_send(SubmittedFlushTask {
                task,
                finished: Arc::clone(&finished),
                gate: cntryl_midge_core::failpoints::worker_gate(),
            })
            .map_err(|error| MidgeError::Busy(format!("flush worker queue is full: {error}")))?;
        self.owners.insert(
            identity.flush_id,
            FlushOwner {
                identity,
                phase: Some(phase),
                finished,
            },
        );
        self.submitted = self.submitted.saturating_add(1);
        Ok(())
    }

    /// A generic notification cannot finish an executing task, another phase,
    /// or another immutable generation. The worker owns the terminal flag.
    pub(crate) fn completion_is_ready(&self, completion: &FlushWorkerResult) -> bool {
        let (identity, phase) = match completion {
            FlushWorkerResult::LocalBuilt(result) => (result.identity, FlushPhase::LocalBuild),
            FlushWorkerResult::Local(result) => (result.identity, FlushPhase::Local),
            FlushWorkerResult::Cloud(result) => (result.identity, FlushPhase::Cloud),
        };
        let Some(owner) = self.owners.get(&identity.flush_id) else {
            return false;
        };
        owner.identity == identity
            && owner.phase == Some(phase)
            && owner.finished.load(Ordering::Acquire)
    }

    pub(crate) fn take_completion(&mut self, completion: &FlushWorkerResult) -> bool {
        if !self.completion_is_ready(completion) {
            return false;
        }
        let owner = self
            .owners
            .get_mut(&completion.identity().flush_id)
            .expect("validated completion owner exists");
        owner.phase = None;
        true
    }

    fn selected_deadline(&self, timeout: std::time::Duration) -> MidgeResult<OperationDeadline> {
        if self.memory_mode {
            return Err(MidgeError::Fenced(
                "selected flush requires a durable runtime".into(),
            ));
        }
        if timeout.is_zero() {
            return Err(MidgeError::Timeout(
                "selected flush admission expired".into(),
            ));
        }
        Ok(OperationDeadline::from_budget(timeout))
    }

    pub(crate) fn submit_local_build(&mut self, task: LocalBuildTask) -> MidgeResult<()> {
        if self.memory_mode
            || !task.installed.belongs_to(&self.fs)
            || task.identity.writer_epoch != task.installed.root().epoch
        {
            return Err(MidgeError::Fenced("foreign local build authority".into()));
        }
        self.submit_task(
            task.identity,
            FlushWorkerTask::LocalBuild(Box::new(task)),
            false,
        )
    }

    pub(crate) fn submit_local(&mut self, task: LocalFlushTask) -> MidgeResult<()> {
        let deadline = self.selected_deadline(task.timeout)?;
        self.submit_task(
            task.identity,
            FlushWorkerTask::Local(Box::new(local::Submission::new(
                task,
                Arc::clone(&self.fs),
                deadline,
            ))),
            true,
        )
    }

    pub(crate) fn submit_cloud(&mut self, task: CloudFlushTask) -> MidgeResult<()> {
        let deadline = self.selected_deadline(task.timeout)?;
        if !Arc::ptr_eq(&self.fs, &task.flush.fs)
            || task.identity.writer_epoch != task.flush.installed.writer_epoch()
            || task.identity.cf_id != task.flush.family
            || task.identity.sequence != task.flush.through
        {
            return Err(MidgeError::Fenced("foreign cloud flush task".into()));
        }
        self.submit_task(
            task.identity,
            FlushWorkerTask::Cloud(Box::new(task), deadline),
            false,
        )
    }

    pub(crate) fn finish_pipeline(&mut self, flush_id: u64) {
        if self
            .owners
            .get(&flush_id)
            .is_some_and(|owner| owner.phase.is_some())
        {
            tracing::warn!(
                flush_id,
                "retaining flush owner until its physical completion is consumed"
            );
            return;
        }
        self.owners.remove(&flush_id);
    }

    pub(crate) fn shutdown_and_join(&mut self) -> MidgeResult<()> {
        if self.worker_handles.is_empty() {
            return Ok(());
        }
        if let Some(task_tx) = &self.task_tx {
            for _ in &self.worker_handles {
                let _ = task_tx.send(SubmittedFlushTask {
                    task: FlushWorkerTask::Shutdown,
                    finished: Arc::new(AtomicBool::new(false)),
                    gate: cntryl_midge_core::failpoints::worker_gate(),
                });
            }
        }
        let mut error = None;
        for worker in self.worker_handles.drain(..) {
            if worker.join().is_err() {
                error = Some(MidgeError::Internal(
                    "flush worker panicked during shutdown".into(),
                ));
            }
        }
        self.task_tx = None;
        self.owners.clear();
        error.map_or(Ok(()), Err)
    }

    fn worker_loop(
        task_rx: &crossbeam::channel::Receiver<SubmittedFlushTask>,
        completion_tx: &crossbeam::channel::Sender<FlushWorkerResult>,
        budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
    ) {
        while let Ok(SubmittedFlushTask {
            task,
            finished,
            gate,
        }) = task_rx.recv()
        {
            if matches!(task, FlushWorkerTask::Shutdown) {
                break;
            }
            gate.run(|| Self::run_worker_task(task, &finished, completion_tx, budget));
        }
    }

    fn run_worker_task(
        task: FlushWorkerTask,
        finished: &AtomicBool,
        completion_tx: &crossbeam::channel::Sender<FlushWorkerResult>,
        budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
    ) {
        match task {
            FlushWorkerTask::LocalBuild(task) => task.run(finished, completion_tx, budget),
            FlushWorkerTask::Local(task) => task.run(finished, completion_tx, budget),
            FlushWorkerTask::Cloud(task, deadline) => {
                task.run(finished, completion_tx, budget, &deadline);
            }
            FlushWorkerTask::Shutdown => {}
        }
    }
}
