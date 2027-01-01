//! Bounded detached commit reads and their exact generation handoff.
//!
//! A receipt is current while every family it read retains its applied revision.
//! Writes to those families invalidate both positive and negative results; a
//! commit that keeps losing its receipt holds them back for a while (`hold`).
//! Original transaction pins retain post-start conflict history across flush;
//! these job pins additionally protect the exact sources used during I/O.

use super::wal::{ApplyTransactionRequest, WalCoordinator};
use super::EventLoop;
use crate::runtime::actors::wal::{CommitValidationProof, ValidationCut};
use crate::runtime::snapshot_pins::OwnedSnapshotPin;
use crate::runtime::transaction_spill::op_cf_id;
use crate::runtime::{ConflictPolicy, ReadSnapshot, RuntimeMsg, RuntimeResponse, TransactionOp};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::WriteStallReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use crossbeam::channel::{Receiver, Sender};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::thread::JoinHandle;

const MAX_VALIDATION_JOBS: usize = 16;
/// Bounds what the pending checks hold on top of their transactions' charges.
const VALIDATION_MEMORY_BYTES: usize = 8 * 1024 * 1024;
/// One captured family: its snapshot, source pins and revision.
const FAMILY_CAPTURE_BYTES: usize = 512;

mod hold;
use hold::FamilyHolds;
mod spilled;
use spilled::SpilledValidationJob;

#[cfg(all(test, feature = "failpoints"))]
mod tests;

pub(super) struct ValidationJob {
    request: ApplyTransactionRequest,
    snapshots: HashMap<u32, Arc<ReadSnapshot>>,
    cut: ValidationCut,
    writer_epoch: u64,
    deadline: OperationDeadline,
    _pins: Vec<OwnedSnapshotPin>,
    reservation: ResourceReservation,
}

enum ValidationTask {
    Resident(ValidationJob),
    Spilled(SpilledValidationJob),
}

pub(super) enum ValidationCompletion {
    Resident {
        job: ValidationJob,
        proof: MidgeResult<CommitValidationProof>,
    },
    Spilled {
        job: SpilledValidationJob,
        proof: MidgeResult<crate::runtime::actors::wal::SpilledValidationProof>,
    },
}

impl ValidationCompletion {
    fn request_id(&self) -> u64 {
        match self {
            Self::Resident { job, .. } => job.request.request_id,
            Self::Spilled { job, .. } => job.request.request_id,
        }
    }

    fn requires_worker_acknowledgement(&self) -> bool {
        matches!(self, Self::Spilled { .. })
    }
}

impl ValidationTask {
    fn read(self, cancelled: &std::sync::atomic::AtomicBool) -> ValidationCompletion {
        match self {
            Self::Spilled(job) => job.read(cancelled),
            Self::Resident(job) => {
                let proof = read_resident_validation(&job, cancelled);
                ValidationCompletion::Resident { job, proof }
            }
        }
    }
}

fn read_resident_validation(
    job: &ValidationJob,
    cancelled: &std::sync::atomic::AtomicBool,
) -> MidgeResult<CommitValidationProof> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        cntryl_midge_core::failpoints::fail_point!("midge::validation::before_snapshot_reads");
        if job.deadline.is_expired() || cancelled.load(std::sync::atomic::Ordering::Acquire) {
            return Err(MidgeError::Timeout(
                "transaction validation expired before storage reads".into(),
            ));
        }
        CommitValidationProof::read(
            job.cut.clone(),
            &job.snapshots,
            &job.request.ops,
            &job.request.assertions,
            job.request.conflict_policy,
            job.request.start_sequence,
            job.deadline,
        )
    }))
    .unwrap_or_else(|_| {
        Err(MidgeError::Internal(
            "detached transaction validation panicked".into(),
        ))
    })
}

struct ValidationWorker {
    requests: Option<Sender<ValidationTask>>,
    handles: Vec<JoinHandle<()>>,
    cancelled: Arc<std::sync::atomic::AtomicBool>,
    continue_after_completion: Option<Sender<()>>,
}

impl ValidationWorker {
    fn new(
        completed: &Sender<ValidationCompletion>,
        lanes: usize,
        name: &str,
    ) -> MidgeResult<Self> {
        let (requests, incoming) =
            crossbeam::channel::bounded::<ValidationTask>(MAX_VALIDATION_JOBS);
        let (continue_after_completion, continued) = crossbeam::channel::bounded(1);
        let mut worker = Self {
            requests: Some(requests),
            handles: Vec::with_capacity(lanes),
            cancelled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            continue_after_completion: Some(continue_after_completion),
        };
        for lane in 0..lanes {
            let cancellation = Arc::clone(&worker.cancelled);
            let incoming = incoming.clone();
            let completed = completed.clone();
            let continued = continued.clone();
            let gate = cntryl_midge_core::failpoints::worker_gate();
            let handle = std::thread::Builder::new()
                .name(format!("midge-{name}-validation-{lane}"))
                .spawn(move || {
                    gate.run(|| {
                        for job in incoming {
                            let completion = job.read(&cancellation);
                            let handoff = completion.requires_worker_acknowledgement();
                            if completed.send(completion).is_err()
                                || (handoff && continued.recv().is_err())
                            {
                                break;
                            }
                        }
                    });
                })
                .map_err(MidgeError::Io)?;
            worker.handles.push(handle);
        }
        Ok(worker)
    }
}

impl Drop for ValidationWorker {
    fn drop(&mut self) {
        self.requests.take();
        self.continue_after_completion.take();
        for handle in self.handles.drain(..) {
            // Reads have no mutation effects, but their sources remain pinned
            // in each job until the final provider callback has returned.
            let _ = handle.join();
        }
    }
}

pub(super) struct ValidationCoordinator {
    resident: Option<ValidationWorker>,
    spill: Option<ValidationWorker>,
    completed: Sender<ValidationCompletion>,
    completions: Receiver<ValidationCompletion>,
    pending: usize,
    callers: HashSet<u64>,
    holds: FamilyHolds,
    memory: ResourceBudget,
}

impl Default for ValidationCoordinator {
    fn default() -> Self {
        Self::with_memory(ResourceBudget::new(VALIDATION_MEMORY_BYTES))
    }
}

impl ValidationCoordinator {
    pub(super) fn from_foreground(memory: &ResourceBudget) -> Self {
        Self::with_memory(memory.child(VALIDATION_MEMORY_BYTES))
    }

    fn with_memory(memory: ResourceBudget) -> Self {
        let (completed, completions) = crossbeam::channel::unbounded();
        Self {
            resident: None,
            spill: None,
            completed,
            completions,
            pending: 0,
            callers: HashSet::new(),
            holds: FamilyHolds::default(),
            memory,
        }
    }

    #[cfg(all(test, feature = "failpoints"))]
    pub(super) fn completions_for_test(&self) -> Receiver<ValidationCompletion> {
        self.completions.clone()
    }

    pub(super) fn has_ready_result(&self) -> bool {
        !self.completions.is_empty()
    }

    fn submit(&mut self, request_id: u64, task: ValidationTask) -> MidgeResult<()> {
        let (worker, lanes, name) = match &task {
            ValidationTask::Resident(_) => (&mut self.resident, 2, "commit"),
            // The spill lane waits for the dispatcher to consume each streaming proof.
            ValidationTask::Spilled(_) => (&mut self.spill, 1, "spill"),
        };
        if worker.is_none() {
            *worker = Some(ValidationWorker::new(&self.completed, lanes, name)?);
        }
        worker
            .as_ref()
            .and_then(|worker| worker.requests.as_ref())
            .expect("initialized validation worker")
            .try_send(task)
            .map_err(|_| {
                MidgeError::write_stall(
                    WriteStallReason::QueueFull,
                    "detached transaction validation worker unavailable".into(),
                )
            })?;
        self.pending += 1;
        self.callers.insert(request_id);
        Ok(())
    }

    pub(super) fn is_pending(&self) -> bool {
        self.pending != 0
    }
}

fn validation_families(request: &ApplyTransactionRequest) -> impl Iterator<Item = u32> + '_ {
    let conflict_checked = request.conflict_policy == ConflictPolicy::AbortOnWriteConflict;
    request
        .ops
        .iter()
        .filter_map(move |op| match op {
            TransactionOp::Put {
                cf_id, insert_only, ..
            } if *insert_only || conflict_checked => Some(*cf_id),
            TransactionOp::Delete { cf_id, .. } | TransactionOp::DeleteRange { cf_id, .. }
                if conflict_checked =>
            {
                Some(*cf_id)
            }
            _ => None,
        })
        .chain(request.assertions.iter().map(|assertion| assertion.cf_id))
}

fn distinct_validation_families(request: &ApplyTransactionRequest) -> Vec<u32> {
    let mut families = validation_families(request).collect::<Vec<_>>();
    families.sort_unstable();
    families.dedup();
    families
}

/// Memory a detached check adds to what its transaction already holds.
///
/// The pool charge of an engine transaction moves with the request, so it
/// covers the payload until the job ends, also when the caller has timed out.
/// Its overhead per operation and assertion paid for the intent index, which
/// the commit released, and pays for the proof's entry instead. Charging
/// either again would refuse a commit that the pool admitted.
fn resident_retained_bytes(request: &ApplyTransactionRequest) -> usize {
    let captured = distinct_validation_families(request)
        .len()
        .saturating_mul(FAMILY_CAPTURE_BYTES);
    if request.charge.is_some() {
        return captured;
    }
    let operations = request.ops.iter().fold(captured, |total, op| {
        let payload = match op {
            TransactionOp::Put { key, value, .. } => key.len().saturating_add(value.len()),
            TransactionOp::Delete { key, .. } => key.len(),
            TransactionOp::DeleteRange {
                start_key, end_key, ..
            } => start_key.len().saturating_add(end_key.len()),
        };
        total.saturating_add(512).saturating_add(payload)
    });
    request
        .assertions
        .iter()
        .fold(operations, |total, assertion| {
            total
                .saturating_add(512)
                .saturating_add(assertion.key.len())
        })
}

impl EventLoop {
    fn needs_detached_validation(&self, request: &ApplyTransactionRequest) -> bool {
        validation_families(request).any(|cf_id| {
            self.state
                .manifest
                .files
                .iter()
                .any(|file| file.cf_id == cf_id)
        })
    }

    /// Return a ready request or retain it in the bounded read stage. No
    /// sequence is allocated and no WAL bytes are submitted before readiness.
    pub(super) fn prepare_detached_validation(
        &mut self,
        request: ApplyTransactionRequest,
    ) -> Option<ApplyTransactionRequest> {
        if self.shutdown.shutting_down {
            self.respond(
                request.request_id,
                RuntimeResponse::Error {
                    request_id: request.request_id,
                    error: MidgeError::write_stall(
                        WriteStallReason::ShuttingDown,
                        "runtime is shutting down before transaction validation admission".into(),
                    ),
                },
            );
            return None;
        }
        if let Err(error) = self.check_lease_health() {
            self.respond(
                request.request_id,
                RuntimeResponse::Error {
                    request_id: request.request_id,
                    error,
                },
            );
            return None;
        }
        let asserted = request.assertions.iter().map(|assertion| assertion.cf_id);
        if self.waits_for_earlier_submission(
            request.request_id,
            request.ops.iter().map(op_cf_id).chain(asserted.clone()),
        ) {
            // Behind a parked commit it parks too, so its deadline is watched.
            if let Some(error) = self.waits_behind_parked(
                request.request_id,
                request.ops.iter().map(op_cf_id).chain(asserted),
            ) {
                self.park_or_refuse(request.into_message(), error);
            } else {
                self.wait_for_submission_turn(request.into_message());
            }
            return None;
        }
        let mut request = self.wait_for_family_hold(request)?;
        let asserted = request.assertions.iter().map(|assertion| assertion.cf_id);
        if let Some(error) = self.waits_behind_parked(
            request.request_id,
            request.ops.iter().map(op_cf_id).chain(asserted),
        ) {
            self.park_or_refuse(request.into_message(), error);
            return None;
        }
        if request
            .validation
            .as_ref()
            .is_some_and(|proof| proof.is_current(&self.state))
        {
            return Some(request);
        }
        request.validation = None;
        if !self.needs_detached_validation(&request) {
            return Some(request);
        }
        let request_id = request.request_id;
        let reservation = match self.reserve_validation(&request) {
            Ok(reservation) => reservation,
            Err(error) => {
                self.park_or_refuse(request.into_message(), error);
                return None;
            }
        };
        if let Err(error) = self.enqueue_validation(request, reservation) {
            self.respond(request_id, RuntimeResponse::Error { request_id, error });
        }
        None
    }

    pub(super) fn validation_would_defer(&self, request: &ApplyTransactionRequest) -> bool {
        let asserted = request.assertions.iter().map(|assertion| assertion.cf_id);
        let families = request.ops.iter().map(op_cf_id).chain(asserted.clone());
        self.write_waits_for_hold(request)
            || self.waits_for_earlier_submission(request.request_id, families)
            || self
                .waits_behind_parked(
                    request.request_id,
                    request.ops.iter().map(op_cf_id).chain(asserted),
                )
                .is_some()
            || (self.needs_detached_validation(request)
                && request
                    .validation
                    .as_ref()
                    .is_none_or(|proof| !proof.is_current(&self.state)))
    }

    pub(super) fn validation_queue_is_full(&self) -> bool {
        self.pipeline.validation.pending >= MAX_VALIDATION_JOBS
    }

    /// Room for one more check, taken before the request moves into it.
    fn reserve_validation(
        &self,
        request: &ApplyTransactionRequest,
    ) -> MidgeResult<ResourceReservation> {
        if self.validation_queue_is_full() {
            return Err(MidgeError::write_stall(
                WriteStallReason::QueueFull,
                "detached transaction validation queue is full".into(),
            ));
        }
        self.pipeline.validation.memory.reserve(
            resident_retained_bytes(request),
            "detached transaction validation",
        )
    }

    fn enqueue_validation(
        &mut self,
        request: ApplyTransactionRequest,
        reservation: ResourceReservation,
    ) -> MidgeResult<()> {
        let request_id = request.request_id;
        let job = self.capture_validation_job(request, reservation)?;
        let families = Arc::clone(&job.cut.revisions);
        self.pipeline
            .validation
            .submit(request_id, ValidationTask::Resident(job))?;
        self.parked.checking(request_id);
        self.note_validation_pass(request_id, families.iter().map(|(family, _)| *family));
        Ok(())
    }

    fn capture_validation_job(
        &self,
        request: ApplyTransactionRequest,
        reservation: ResourceReservation,
    ) -> MidgeResult<ValidationJob> {
        let applied_sequence = self.state.applied_sequence;
        let registry = Arc::clone(&self.state.snapshot_pins);
        let acquisition = registry.begin_acquisition(applied_sequence);
        let families = distinct_validation_families(&request);
        let mut snapshots = HashMap::with_capacity(families.len());
        let mut pins = Vec::with_capacity(families.len());
        let mut revisions = Vec::with_capacity(families.len());
        for cf_id in families {
            let snapshot = self.create_read_snapshot(cf_id).ok_or_else(|| {
                MidgeError::InvalidArgument(format!("column family {cf_id} does not exist"))
            })?;
            pins.push(registry.pin_sources_while_acquiring(
                applied_sequence,
                snapshot.pinned_sst_names(),
                &acquisition,
            )?);
            snapshots.insert(cf_id, Arc::new(snapshot));
            let family = self
                .state
                .get_cf(cf_id)
                .expect("captured snapshot family exists");
            revisions.push((cf_id, family.applied_revision));
        }
        let deadline = self.registered_request_deadline(request.request_id);
        Ok(ValidationJob {
            request,
            snapshots,
            cut: ValidationCut {
                applied_sequence,
                revisions: revisions.into(),
            },
            writer_epoch: self.state.writer_epoch,
            deadline,
            _pins: pins,
            reservation,
        })
    }

    pub(super) fn drain_validation_results(&mut self, msg_rx: &Receiver<RuntimeMsg>) {
        if self.validation_completion_blocked() {
            return;
        }
        while !self.validation_completion_blocked() {
            let Ok(completion) = self.pipeline.validation.completions.try_recv() else {
                break;
            };
            self.handle_validation_completion(completion, msg_rx);
        }
    }

    pub(super) fn validation_completion_receiver(&self) -> Option<Receiver<ValidationCompletion>> {
        if self.validation_completion_blocked() {
            return None;
        }
        self.pipeline
            .validation
            .is_pending()
            .then(|| self.pipeline.validation.completions.clone())
    }

    /// A publication does not block: flush and compaction change where rows
    /// are kept, not what a family holds, so a check's cut stays valid. A
    /// resident proof carries what it read, and a streamed one is read again
    /// once the new sources are installed. DDL waits behind the gate.
    fn validation_completion_blocked(&self) -> bool {
        self.wal_group_in_flight() || self.publication.verification_barrier.is_active()
    }

    pub(super) fn handle_validation_completion(
        &mut self,
        completion: ValidationCompletion,
        msg_rx: &Receiver<RuntimeMsg>,
    ) {
        let requires_worker_acknowledgement = completion.requires_worker_acknowledgement();
        self.pipeline.validation.pending = self.pipeline.validation.pending.saturating_sub(1);
        let request_id = completion.request_id();
        if !self.pipeline.validation.callers.remove(&request_id) {
            drop(completion);
            if requires_worker_acknowledgement {
                self.release_validation_worker();
            }
            return;
        }
        match completion {
            ValidationCompletion::Resident { job, proof } => {
                self.complete_validation(job, proof, msg_rx);
            }
            ValidationCompletion::Spilled { job, proof } => {
                self.complete_spilled_validation(job, proof, msg_rx);
            }
        }
        self.release_family_holds(request_id);
        if requires_worker_acknowledgement {
            self.release_validation_worker();
        }
    }

    fn release_validation_worker(&self) {
        if let Some(continued) = self
            .pipeline
            .validation
            .spill
            .as_ref()
            .and_then(|worker| worker.continue_after_completion.as_ref())
        {
            let _ = continued.try_send(());
        }
    }

    fn complete_validation(
        &mut self,
        job: ValidationJob,
        proof: MidgeResult<CommitValidationProof>,
        msg_rx: &Receiver<RuntimeMsg>,
    ) {
        let mut job = job;
        let request_id = job.request.request_id;
        let result = self.check_lease_health().and_then(|()| {
            if job.writer_epoch != self.state.writer_epoch {
                Err(MidgeError::Fenced(
                    "writer epoch changed during detached transaction validation".into(),
                ))
            } else if self.shutdown.shutting_down {
                Err(MidgeError::write_stall(
                    WriteStallReason::ShuttingDown,
                    "runtime is shutting down before transaction validation admission".into(),
                ))
            } else if job.deadline.is_expired() {
                Err(MidgeError::Timeout(
                    "transaction validation expired before WAL admission".into(),
                ))
            } else {
                Ok(())
            }
        });
        if let Err(error) = result {
            self.respond(request_id, RuntimeResponse::Error { request_id, error });
            return;
        }
        // An SST read, including a negative/error result, has no authority over
        // writes applied after its captured cut. Re-enter admission without the
        // proof then, so requests that no longer need detached reads also settle.
        if job.cut.is_current(&self.state) {
            match proof {
                Ok(proof) => job.request.validation = Some(Arc::new(proof)),
                Err(error) => {
                    // A retry needs the memory of the refused commit.
                    drop(job);
                    self.respond(request_id, RuntimeResponse::Error { request_id, error });
                    return;
                }
            }
        }
        // This pass is over, and admission may start the next one.
        drop(job.reservation);
        WalCoordinator::apply_transaction(self, msg_rx, job.request, None);
    }

    pub(super) fn fail_validation_requests_on_shutdown(&mut self) {
        let validation = &self.pipeline.validation;
        for worker in [&validation.resident, &validation.spill]
            .into_iter()
            .flatten()
        {
            worker
                .cancelled
                .store(true, std::sync::atomic::Ordering::Release);
        }
        let callers = std::mem::take(&mut self.pipeline.validation.callers);
        let waiting = self.pipeline.validation.holds.abandon();
        for request_id in callers.into_iter().chain(waiting) {
            self.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: MidgeError::write_stall(
                        WriteStallReason::ShuttingDown,
                        "runtime shut down before transaction validation admission".into(),
                    ),
                },
            );
        }
    }
}
