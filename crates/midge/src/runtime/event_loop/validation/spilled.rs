//! Owned spill-source reads on the existing bounded validation worker.

use super::{ValidationCompletion, ValidationTask, FAMILY_CAPTURE_BYTES};
use crate::runtime::actors::wal::{
    SpilledValidationInput, SpilledValidationProof, SpilledValidationSources, ValidationCut,
};
use crate::runtime::event_loop::wal::{SpilledTransactionRequest, WalCoordinator};
use crate::runtime::event_loop::EventLoop;
use crate::runtime::snapshot_pins::OwnedSnapshotPin;
use crate::runtime::state::RecentDeleteRange;
use crate::runtime::{RuntimeMsg, RuntimeResponse};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_core::common::{ResourceLimitReason, WriteStallReason};
use crossbeam::channel::Receiver;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub(in crate::runtime::event_loop) struct SpilledValidationJob {
    pub(super) request: SpilledTransactionRequest,
    sources: SpilledValidationSources,
    recent_ranges: Vec<RecentDeleteRange>,
    writer_epoch: u64,
    deadline: OperationDeadline,
    memory: ResourceBudget,
    _pins: Vec<OwnedSnapshotPin>,
    reservation: ResourceReservation,
}

impl SpilledValidationJob {
    pub(super) fn read(self, cancelled: &std::sync::atomic::AtomicBool) -> ValidationCompletion {
        let proof = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            cntryl_midge_core::failpoints::fail_point!(
                "midge::validation::before_spill_snapshot_reads"
            );
            if self.deadline.is_expired() || cancelled.load(std::sync::atomic::Ordering::Acquire) {
                return Err(MidgeError::Timeout(
                    "spilled validation expired before storage reads".into(),
                ));
            }
            let proof = SpilledValidationProof::read(SpilledValidationInput {
                source: &self.request.source,
                sources: &self.sources,
                recent_ranges: &self.recent_ranges,
                assertions: &self.request.assertions,
                start_sequence: self.request.start_sequence,
                conflict_policy: self.request.conflict_policy,
                deadline: self.deadline,
                cancelled,
                memory: &self.memory,
            });
            cntryl_midge_core::failpoints::fail_point!(
                "midge::validation::after_spill_snapshot_reads"
            );
            proof
        }))
        .unwrap_or_else(|_| {
            Err(MidgeError::Internal(
                "detached spilled validation panicked".into(),
            ))
        });
        ValidationCompletion::Spilled { job: self, proof }
    }
}

impl EventLoop {
    pub(in crate::runtime::event_loop) fn prepare_detached_spilled_validation(
        &mut self,
        mut request: SpilledTransactionRequest,
        touched_cfs: &[u32],
    ) -> Option<SpilledTransactionRequest> {
        let request_id = request.request_id;
        if let Err(error) = self.check_lease_health() {
            self.respond(request_id, RuntimeResponse::Error { request_id, error });
            return None;
        }
        if !request.needs_check()
            || request
                .validation
                .as_ref()
                .is_some_and(|proof| proof.is_current(&self.state))
        {
            return Some(request);
        }
        request.validation = None;
        let families = touched_cfs
            .iter()
            .copied()
            .chain(request.assertions.iter().map(|assertion| assertion.cf_id))
            .collect::<HashSet<_>>();
        if !families.iter().any(|cf_id| {
            self.state
                .manifest
                .files
                .iter()
                .any(|file| file.cf_id == *cf_id)
        }) {
            return Some(request);
        }
        let reservation = match self.reserve_spilled_validation(&request, &families) {
            Ok(reservation) => reservation,
            Err(error) => {
                self.park_or_refuse(request.into_message(), error);
                return None;
            }
        };
        if let Err(error) = self.enqueue_spilled_validation(request, &families, reservation) {
            self.respond(request_id, RuntimeResponse::Error { request_id, error });
        }
        None
    }

    fn reserve_spilled_validation(
        &self,
        request: &SpilledTransactionRequest,
        families: &HashSet<u32>,
    ) -> MidgeResult<ResourceReservation> {
        if self.validation_queue_is_full() {
            return Err(MidgeError::write_stall(
                WriteStallReason::QueueFull,
                "detached transaction validation queue is full".into(),
            ));
        }
        let bytes = spill_retained_bytes(request, &self.state.recent_delete_ranges, families)?;
        self.pipeline
            .validation
            .memory
            .reserve(bytes, "detached spill validation metadata")
    }

    fn enqueue_spilled_validation(
        &mut self,
        request: SpilledTransactionRequest,
        families: &HashSet<u32>,
        reservation: ResourceReservation,
    ) -> MidgeResult<()> {
        let request_id = request.request_id;
        let job = self.capture_spilled_validation_job(request, families, reservation)?;
        self.pipeline
            .validation
            .submit(request_id, ValidationTask::Spilled(job))?;
        self.parked.checking(request_id);
        self.note_validation_pass(request_id, families.iter().copied());
        Ok(())
    }

    fn capture_spilled_validation_job(
        &self,
        request: SpilledTransactionRequest,
        families: &HashSet<u32>,
        reservation: ResourceReservation,
    ) -> MidgeResult<SpilledValidationJob> {
        let applied_sequence = self.state.applied_sequence;
        let registry = Arc::clone(&self.state.snapshot_pins);
        let acquisition = registry.begin_acquisition(applied_sequence);
        let mut snapshots = HashMap::new();
        let mut pins = Vec::new();
        let mut revisions = Vec::with_capacity(families.len());
        for &cf_id in families {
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
        let bound = request.source.streaming_memory_bound()?;
        let memory = self.state.memory.as_ref().map_or_else(
            || ResourceBudget::new(bound),
            |memory| memory.foreground.child(bound),
        );
        let deadline = self.registered_request_deadline(request.request_id);
        Ok(SpilledValidationJob {
            request,
            sources: SpilledValidationSources {
                cut: ValidationCut {
                    applied_sequence,
                    revisions: revisions.into(),
                },
                snapshots,
            },
            recent_ranges: ranges_of(&self.state.recent_delete_ranges, families)
                .cloned()
                .collect(),
            writer_epoch: self.state.writer_epoch,
            deadline,
            memory,
            _pins: pins,
            reservation,
        })
    }

    pub(super) fn complete_spilled_validation(
        &mut self,
        mut job: SpilledValidationJob,
        proof: MidgeResult<SpilledValidationProof>,
        msg_rx: &Receiver<RuntimeMsg>,
    ) {
        let request_id = job.request.request_id;
        let ready = self.check_lease_health().and_then(|()| {
            if job.writer_epoch != self.state.writer_epoch {
                Err(MidgeError::Fenced(
                    "writer epoch changed during spilled validation".into(),
                ))
            } else if self.shutdown.shutting_down {
                Err(MidgeError::write_stall(
                    WriteStallReason::ShuttingDown,
                    "runtime is shutting down before spilled validation admission".into(),
                ))
            } else if job.deadline.is_expired() {
                Err(MidgeError::Timeout(
                    "spilled validation expired before WAL admission".into(),
                ))
            } else {
                Ok(())
            }
        });
        if let Err(error) = ready {
            self.respond(request_id, RuntimeResponse::Error { request_id, error });
            return;
        }
        // The coordinator's existing drained spill barrier discards the old
        // proof while a group is pending; otherwise stale sources are captured
        // afresh before another bounded streaming read.
        if !self.wal_group_in_flight() && job.sources.is_current(&self.state) {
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
        WalCoordinator::apply_spilled_transaction(self, msg_rx, job.request, None);
    }
}

/// The recent range deletes a check of `families` can meet. A later one in
/// these families changes the revision, so the check starts again.
fn ranges_of<'a>(
    ranges: &'a [RecentDeleteRange],
    families: &'a HashSet<u32>,
) -> impl Iterator<Item = &'a RecentDeleteRange> {
    ranges
        .iter()
        .filter(|range| families.contains(&range.cf_id))
}

fn spill_retained_bytes(
    request: &SpilledTransactionRequest,
    ranges: &[RecentDeleteRange],
    families: &HashSet<u32>,
) -> MidgeResult<usize> {
    // The source is moved, never cloned, and retains its transaction-pool
    // and scratch-disk ownership, including the pool charge for the
    // assertions of an engine transaction. Charge the new capture rather than
    // placing a second, smaller admission ceiling on an already supported spill.
    let mut bytes = families
        .len()
        .checked_mul(FAMILY_CAPTURE_BYTES)
        .ok_or_else(spill_metadata_overflow)?;
    if !request.source.owns_assertion_charge() {
        for assertion in &request.assertions {
            bytes = bytes
                .checked_add(512)
                .and_then(|bytes| bytes.checked_add(assertion.key.len()))
                .ok_or_else(spill_metadata_overflow)?;
        }
    }
    for range in ranges_of(ranges, families) {
        bytes = bytes
            .checked_add(size_of::<RecentDeleteRange>())
            .and_then(|bytes| bytes.checked_add(range.start_key.len()))
            .and_then(|bytes| bytes.checked_add(range.end_key.len()))
            .ok_or_else(spill_metadata_overflow)?;
    }
    Ok(bytes)
}

fn spill_metadata_overflow() -> MidgeError {
    MidgeError::resource_limit(
        ResourceLimitReason::OverCapacity,
        "spilled validation metadata overflow".into(),
    )
}
