use super::EventLoop;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};

mod orphans;
mod retention;
#[cfg(all(test, feature = "failpoints"))]
mod tests;
mod worker;

#[derive(Clone)]
pub(super) enum MirrorContinuation {
    #[cfg(test)]
    Request {
        request_id: u64,
    },
    Auxiliary {
        context: String,
    },
    SstReservation {
        cf_id: u32,
        next_seq: u64,
        origin: cntryl_midge_durability::metadata::accounting::Origin,
    },
    Reclamation {
        covered: Vec<String>,
    },
    Retention,
    OrphanSweep(orphans::OrphanSweepTask),
}

pub(super) struct MetadataMirrorJob {
    id: u64,
    epoch: u64,
    continuation: MirrorContinuation,
    result: crossbeam::channel::Receiver<MidgeResult<()>>,
    worker: std::thread::JoinHandle<()>,
    started: std::time::Instant,
}

/// An accepted mirror whose capture found the publication lock taken. Its
/// capture runs on a later turn, so the event loop never waits for the lock.
struct WaitingMirror {
    continuation: MirrorContinuation,
    deadline: OperationDeadline,
    retry_at: std::time::Instant,
}

const CAPTURE_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(10);

pub(super) struct MetadataMirrorPipeline {
    next_operation: u64,
    running: Option<MetadataMirrorJob>,
    waiting: Option<WaitingMirror>,
    pub(super) pending_compactions:
        std::collections::VecDeque<(crate::compaction::CompactionPlan, Option<OperationDeadline>)>,
    /// The flush that started the running name reservation. It fails with the
    /// reservation. A flush that only waits for the mirror to end is not here.
    pub(super) pending_flush: Option<u64>,
    /// A file-name prefetch found this pipeline running. The run loop takes
    /// one more pass when the running mirror ends, so that it can start then.
    pub(super) prefetch_waiting: bool,
    committed_ddl_pending: bool,
    retention_due: std::time::Instant,
    retention_interval: std::time::Duration,
    /// Wait before an abandoned cut is published again. Doubles with each
    /// attempt, since one can leave an unreferenced object behind.
    settle_delay: std::time::Duration,
    orphan_cursor: crate::runtime::hybrid_persistence::InventoryCursor,
    wal_orphan_cursor: crate::runtime::hybrid_persistence::InventoryCursor,
}

impl Default for MetadataMirrorPipeline {
    fn default() -> Self {
        let retention_interval = crate::runtime::hybrid_persistence::METADATA_RETENTION_INTERVAL;
        Self {
            next_operation: 0,
            running: None,
            waiting: None,
            pending_compactions: std::collections::VecDeque::default(),
            pending_flush: None,
            prefetch_waiting: false,
            committed_ddl_pending: false,
            retention_due: std::time::Instant::now() + retention_interval,
            retention_interval,
            settle_delay: retention::RECHECK_DELAY,
            orphan_cursor: crate::runtime::hybrid_persistence::InventoryCursor::default(),
            wal_orphan_cursor: crate::runtime::hybrid_persistence::InventoryCursor::default(),
        }
    }
}

impl MetadataMirrorPipeline {
    /// Whether a mirror is accepted and has no result yet.
    pub(super) fn is_running(&self) -> bool {
        self.running.is_some() || self.is_waiting()
    }
    /// Whether the accepted mirror has not captured its cut yet.
    pub(super) fn is_waiting(&self) -> bool {
        self.waiting.is_some()
    }
    pub(super) fn has_ready_prefetch(&self) -> bool {
        self.prefetch_waiting && !self.is_running()
    }
    pub(super) fn has_ready_result(&self) -> bool {
        self.running
            .as_ref()
            .is_some_and(|job| !job.result.is_empty() || job.worker.is_finished())
    }

    pub(super) fn register_completion<'a>(&'a self, select: &mut crossbeam::channel::Select<'a>) {
        if let Some(job) = &self.running {
            select.recv(&job.result);
        }
    }
}

impl Drop for MetadataMirrorPipeline {
    fn drop(&mut self) {
        // A caller timeout does not cancel an admitted CAS. Keep its immutable
        // source and authority alive until the provider operation terminates.
        if let Some(job) = self.running.take() {
            let _ = job.worker.join();
        }
    }
}

impl EventLoop {
    fn metadata_mirror_has_owner(&self) -> bool {
        self.publication.publication_gate.is_active()
            || self.actors.cloud_coordinator.metadata_mirror.is_running()
    }

    pub(super) fn mirror_committed_ddl_within(
        &mut self,
        context: &str,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        if self
            .actors
            .cloud_coordinator
            .cloud_metadata_storage
            .is_none()
        {
            return Ok(());
        }
        if self.metadata_mirror_has_owner() {
            self.actors
                .cloud_coordinator
                .metadata_mirror
                .committed_ddl_pending = true;
            return Ok(());
        }
        self.mirror_metadata_after_local_commit_within(context, deadline)?;
        self.actors
            .cloud_coordinator
            .metadata_mirror
            .committed_ddl_pending = false;
        Ok(())
    }

    pub(super) fn committed_ddl_mirror_is_ready(&self) -> bool {
        self.actors
            .cloud_coordinator
            .metadata_mirror
            .committed_ddl_pending
            && !self.metadata_mirror_has_owner()
    }

    pub(super) fn progress_committed_ddl_mirror(&mut self) {
        if self.committed_ddl_mirror_is_ready() {
            let deadline = self.event_loop_cloud_deadline();
            if let Err(error) = self.start_deferred_ddl_mirror(&deadline) {
                self.state.mark_persistence_anomaly();
                self.publish_snapshot();
                tracing::warn!(%error, "deferred metadata mirror failed after committed column-family change");
            }
        }
    }

    fn start_deferred_ddl_mirror(&mut self, deadline: &OperationDeadline) -> MidgeResult<()> {
        // Consume before starting the new cut. A DDL committed after this
        // capture re-arms independently of this job's completion.
        self.actors
            .cloud_coordinator
            .metadata_mirror
            .committed_ddl_pending = false;
        self.mirror_metadata_after_local_commit_within("deferred column-family changes", deadline)
    }

    pub(super) fn drain_committed_ddl_mirror_within(
        &mut self,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        if !self
            .actors
            .cloud_coordinator
            .metadata_mirror
            .committed_ddl_pending
        {
            return Ok(());
        }
        self.drain_metadata_mirror_within(deadline)?;
        if self.metadata_mirror_has_owner() {
            return Err(MidgeError::Busy(
                "deferred DDL mirror waits for publication owner".into(),
            ));
        }
        self.start_deferred_ddl_mirror(deadline)?;
        self.drain_metadata_mirror_within(deadline)
    }

    #[cfg(test)]
    pub(super) fn mirror_metadata_to_authoritative_cloud(
        &self,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.mirror_metadata_to_authoritative_cloud_within(&self.event_loop_cloud_deadline())
    }

    pub(super) fn mirror_metadata_to_authoritative_cloud_within(
        &self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        let started = std::time::Instant::now();
        let result = self.mirror_metadata_within(deadline);
        // Local-only engines take this path as a no-op; only a real provider
        // round trip belongs in the histogram.
        if self.actors.cloud_coordinator.hybrid_storage.is_some() {
            self.state
                .diagnostics
                .record(|m| m.record_cloud_metadata_mirror_latency(started.elapsed()));
        }
        result
    }

    fn mirror_metadata_within(
        &self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.actors.cloud_coordinator.mirror_metadata_within(
            self.state.fs.as_ref(),
            &self.publication.metadata_publication_lock,
            deadline,
            self.authority.fencing.leader_store.as_deref().map(|store| {
                crate::runtime::hybrid_persistence::CloudMetadataMirrorAuthority {
                    store,
                    holder_id: self
                        .authority
                        .fencing
                        .leader_holder_id
                        .as_deref()
                        .unwrap_or_default(),
                    writer_epoch: self.authority.fencing.writer_epoch,
                }
            }),
            |deadline| self.validate_runtime_writer_lease_within(deadline),
        )
    }

    pub(super) fn mirror_metadata_after_local_commit_within(
        &mut self,
        context: &str,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        let result = self
            .start_metadata_mirror(
                MirrorContinuation::Auxiliary {
                    context: context.into(),
                },
                *deadline,
            )
            .map(|_| ());
        self.accept_metadata_mirror_result(result, context)
    }

    pub(super) fn accept_metadata_mirror_result(
        &mut self,
        result: MidgeResult<()>,
        context: &str,
    ) -> MidgeResult<()> {
        match result {
            Ok(()) => Ok(()),
            Err(error)
                if self.state.recovery_policy()
                    == cntryl_midge_durability::RecoveryPolicy::Salvage =>
            {
                self.state.mark_persistence_anomaly();
                tracing::warn!(%error, context, "cloud metadata mirror failed during salvage-capable operation");
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    pub(super) fn complete_metadata_mirror(&mut self, id: u64, epoch: u64) {
        let pipeline = &mut self.actors.cloud_coordinator.metadata_mirror;
        if !pipeline
            .running
            .as_ref()
            .is_some_and(|job| job.id == id && job.epoch == epoch)
            || !pipeline.has_ready_result()
        {
            return;
        }
        let job = pipeline.running.take().expect("matched metadata mirror");
        let result = job.result.try_recv().unwrap_or_else(|_| {
            Err(MidgeError::Internal(
                "metadata mirror worker ended without completion".into(),
            ))
        });
        let _ = job.worker.join();
        self.state
            .diagnostics
            .record(|m| m.record_cloud_metadata_mirror_latency(job.started.elapsed()));
        let result = if epoch == self.state.writer_epoch {
            self.check_lease_health().and(result)
        } else {
            Err(MidgeError::Fenced("stale metadata mirror epoch".into()))
        };
        self.publication.publication_gate.release(
            &super::coordination::ManifestPublicationOwner::MetadataMirror { operation_id: id },
        );
        self.finish_metadata_mirror(job.continuation, result);
    }

    fn finish_metadata_mirror(
        &mut self,
        continuation: MirrorContinuation,
        result: MidgeResult<()>,
    ) {
        match continuation {
            #[cfg(test)]
            MirrorContinuation::Request { request_id } => {
                let result = self.accept_metadata_mirror_result(result, "manifest persist");
                if result.is_err() {
                    self.state.mark_persistence_anomaly();
                }
                self.respond(
                    request_id,
                    result.map_or_else(
                        |error| crate::runtime::RuntimeResponse::Error { request_id, error },
                        |()| crate::runtime::RuntimeResponse::Ok { request_id },
                    ),
                );
            }
            MirrorContinuation::Auxiliary { context } => {
                if let Err(error) = result {
                    self.state.mark_persistence_anomaly();
                    tracing::warn!(%error, context, "committed metadata mirror remains degraded");
                    self.publish_snapshot();
                }
            }
            MirrorContinuation::SstReservation {
                cf_id, next_seq, ..
            } => {
                if result.is_ok() {
                    self.state.sst_names.reservation_succeeded();
                    self.state
                        .sst_names
                        .reserved_through
                        .entry(cf_id)
                        .and_modify(|old| *old = (*old).max(next_seq))
                        .or_insert(next_seq);
                } else {
                    self.state.sst_names.reservation_failed();
                    self.state.mark_persistence_anomaly();
                }
                if let Some(flush_id) = self
                    .actors
                    .cloud_coordinator
                    .metadata_mirror
                    .pending_flush
                    .take()
                {
                    if let Err(error) = &result {
                        // Preserve failure/backoff and the original waiter
                        // contract; provider failure is not an endless Busy.
                        self.fail_flush_pipeline(flush_id, None, error);
                    }
                }
                let pending = std::mem::take(
                    &mut self
                        .actors
                        .cloud_coordinator
                        .metadata_mirror
                        .pending_compactions,
                );
                for (plan, deadline) in pending {
                    if plan.cf_id == cf_id && plan.output_seq < next_seq {
                        let outcome = result.as_ref().copied().map_err(MidgeError::replay);
                        self.resume_compaction_after_metadata_mirror(plan, deadline, outcome);
                    } else {
                        self.actors
                            .cloud_coordinator
                            .metadata_mirror
                            .pending_compactions
                            .push_back((plan, deadline));
                    }
                }
            }
            MirrorContinuation::Reclamation { covered } => {
                super::gc::GcCoordinator::finish_manifest_reclamation(self, result, &covered);
            }
            MirrorContinuation::Retention => {
                if let Err(error) = result {
                    tracing::debug!(%error, "metadata retention kept uncertain history");
                }
            }
            MirrorContinuation::OrphanSweep(task) => {
                if let Err(error) = result {
                    tracing::debug!(%error, "orphan sweep retained uncertain work");
                } else if let Some(progress) = task.take_progress() {
                    tracing::debug!(
                        pages = progress.pages,
                        probes = progress.probes,
                        deleted = progress.deleted,
                        retained = progress.retained,
                        unavailable = progress.unavailable,
                        "bounded remote orphan sweep complete"
                    );
                    let pipeline = &mut self.actors.cloud_coordinator.metadata_mirror;
                    pipeline.orphan_cursor = progress.cursor;
                    if let Some(cursor) = progress.wal_cursor {
                        pipeline.wal_orphan_cursor = cursor;
                    }
                }
            }
        }
    }

    /// When the event loop has to look at the waiting mirror again.
    pub(super) fn waiting_mirror_timeout(&self) -> Option<std::time::Duration> {
        let waiting = self
            .actors
            .cloud_coordinator
            .metadata_mirror
            .waiting
            .as_ref()?;
        let expires = waiting.deadline.remaining();
        if self.publication.publication_gate.is_active() {
            return Some(expires);
        }
        let retry = waiting
            .retry_at
            .saturating_duration_since(std::time::Instant::now());
        Some(retry.min(expires))
    }

    fn retry_waiting_mirror_if_due(&mut self) {
        if self.waiting_mirror_timeout() != Some(std::time::Duration::ZERO) {
            return;
        }
        let pipeline = &mut self.actors.cloud_coordinator.metadata_mirror;
        let WaitingMirror {
            continuation,
            deadline,
            ..
        } = pipeline.waiting.take().expect("due metadata mirror");
        let started = if deadline.is_expired() {
            Err(MidgeError::Timeout(
                "metadata cut capture waits for local turn".into(),
            ))
        } else {
            self.start_metadata_mirror(continuation.clone(), deadline)
        };
        match started {
            Ok(true) => {}
            Ok(false) => self.finish_metadata_mirror(continuation, Ok(())),
            Err(error) => self.finish_metadata_mirror(continuation, Err(error)),
        }
    }

    pub(super) fn reap_metadata_mirror(&mut self) {
        self.retry_waiting_mirror_if_due();
        let identity = self
            .actors
            .cloud_coordinator
            .metadata_mirror
            .running
            .as_ref()
            .filter(|_| {
                self.actors
                    .cloud_coordinator
                    .metadata_mirror
                    .has_ready_result()
            })
            .map(|job| (job.id, job.epoch));
        if let Some((id, epoch)) = identity {
            self.complete_metadata_mirror(id, epoch);
        }
    }

    pub(super) fn drain_metadata_mirror_within(
        &mut self,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        while self.actors.cloud_coordinator.metadata_mirror.is_running() {
            if self.actors.cloud_coordinator.metadata_mirror.is_waiting() {
                // Its capture needs the gate, which a finished prune worker
                // holds until it is reaped.
                self.reap_cloud_wal_prune_worker();
            }
            self.reap_metadata_mirror();
            if !self.actors.cloud_coordinator.metadata_mirror.is_running() {
                break;
            }
            if deadline.is_expired() {
                return Err(MidgeError::Timeout(
                    "metadata mirror drain deadline exhausted; operation remains owned".into(),
                ));
            }
            std::thread::sleep(
                deadline
                    .remaining()
                    .min(std::time::Duration::from_millis(1)),
            );
        }
        Ok(())
    }
}
