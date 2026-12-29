use super::{EventLoop, HandleOutcome};
use crate::runtime::durability::{DurabilityWaiter, TestDurabilityWaiter};
use crate::runtime::{CloudHandoff, RuntimeMsg, RuntimeResponse};
use cntryl_midge_core::common::MidgeError;

impl EventLoop {
    pub(super) fn freeze_writer(
        &mut self,
        request_id: u64,
        deadline: &cntryl_midge_core::common::OperationDeadline,
        resume: &crossbeam::channel::Receiver<CloudHandoff>,
        submitted: &crate::runtime::WriterFreezeGate,
        unlogged: &[u32],
    ) -> HandleOutcome {
        // An abandoned caller can leave validation in flight after its transaction
        // guard drops. Recheck the memtables inside the event loop at the final cut.
        if unlogged
            .iter()
            .filter_map(|id| self.state.get_cf(*id))
            .any(|family| {
                family.memtable.size_bytes() != 0 || !family.immutable_memtables.is_empty()
            })
        {
            self.respond(
                request_id,
                RuntimeResponse::HandoffFlushRequired { request_id },
            );
            return HandleOutcome::Continue;
        }
        if let Err(error) = self.settle_writer_handoff(deadline) {
            self.respond(request_id, RuntimeResponse::Error { request_id, error });
            return HandleOutcome::Continue;
        }
        self.respond(
            request_id,
            RuntimeResponse::StorageVerificationBarrier {
                request_id,
                token: request_id,
                health: self.state.health(),
                sequence: self.state.applied_sequence,
            },
        );
        // Only this event loop schedules storage work. It stays parked until
        // the incumbent either abandons preparation or fences itself for CAS.
        if let Ok(decision) = resume.recv_timeout(deadline.remaining()) {
            let result = self.offer_cloud_handoff(&decision, submitted, deadline);
            let _ = decision.receipt.send_timeout(result, deadline.remaining());
        }
        if submitted.close() {
            HandleOutcome::Break
        } else {
            HandleOutcome::Continue
        }
    }

    fn offer_cloud_handoff(
        &mut self,
        decision: &CloudHandoff,
        submitted: &crate::runtime::WriterFreezeGate,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<cntryl_midge_durability::selection::Root> {
        self.check_lease_health()?;
        let checkpoint = self.state.cloud_checkpoint(*deadline)?;
        if decision.through != checkpoint.applied
            || decision.target == [0; 16]
            || decision.target == checkpoint.installed.root().owner
        {
            return Err(MidgeError::InvalidArgument(
                "invalid cloud handoff cut or target".into(),
            ));
        }
        // Win the incumbent deadline before closing the private writer.
        // Once this succeeds even an uncertain reply retires this runtime.
        if deadline.is_expired() || !submitted.try_submit().map_err(MidgeError::from)? {
            return Err(MidgeError::Fenced("cloud handoff is no longer open".into()));
        }
        self.actors.wal_actor.close_private_wal(&self.state)?;
        self.state
            .wal
            .take_cloud_owner()?
            .offer_handoff(decision.target, checkpoint)
    }

    pub(super) fn settle_writer_handoff(
        &mut self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.authority.fencing.check_health()?;
        if self.actors.wal_actor.is_fenced() || self.pipeline.wal_transition.is_fenced() {
            return Err(MidgeError::Fenced("WAL requires recovery".into()));
        }
        // The deletes must settle before the handoff, and reading a large file
        // back could take longer than the handoff has.
        self.actors
            .gc_actor
            .limit_read_backs(std::time::Duration::ZERO);
        if self.handoff_work_pending() {
            return Err(MidgeError::Busy(
                "writer handoff is waiting for admitted work".into(),
            ));
        }
        self.sync_current_wal()?;
        if self.actors.wal_actor.is_cloud_async() {
            self.seal_current_cloud_segment_for_handoff(deadline)?;
            if let Some(error) = self.drain_shutdown_cloud_uploads_within(deadline) {
                return Err(error);
            }
            self.drain_cloud_publication_within(deadline)?;
            self.drain_committed_ddl_mirror_within(deadline)?;
        }
        // Upload and publication completions can admit further housekeeping.
        // Leave the loop runnable until those admitted effects have settled.
        if self.handoff_work_pending() {
            return Err(MidgeError::Busy(
                "writer checkpoint is settling storage work".into(),
            ));
        }
        if deadline.is_expired() {
            return Err(MidgeError::Timeout(
                "writer checkpoint exceeded handoff deadline".into(),
            ));
        }
        Ok(())
    }

    fn handoff_work_pending(&mut self) -> bool {
        self.wal_group_in_flight()
            || self.publication.verification_barrier.is_active()
            || self.pipeline.validation.is_pending()
            || self.publication.publication_gate.is_active()
            || self.actors.flush_actor.is_inflight()
            || self
                .state
                .active_compactions
                .load(std::sync::atomic::Ordering::Acquire)
                != 0
            || !self.state.compaction.compacting_ssts.is_empty()
            || self.actors.compaction_publish_actor.is_inflight()
            || self.has_deferred_wal_messages()
            || !self.publication.flush_barrier_waiters.is_empty()
            || !self.actors.gc_actor.cloud_deletes_settled()
            || self
                .actors
                .cloud_coordinator
                .cloud_wal_prune_worker
                .is_some()
            || self
                .actors
                .cloud_coordinator
                .hybrid_storage
                .as_ref()
                .is_some_and(|s| !s.prune_workers_settled())
    }

    pub(super) fn handle_shutdown_request(&mut self, request_id: Option<u64>) -> HandleOutcome {
        if self.publication.verification_barrier.token.is_some() {
            let message = request_id.map_or(RuntimeMsg::Shutdown, |request_id| {
                RuntimeMsg::ShutdownWithResponse { request_id }
            });
            self.defer_verification_message(message);
            return HandleOutcome::Continue;
        }
        self.handle_shutdown(request_id)
    }

    pub(super) fn handle_shutdown(&mut self, request_id: Option<u64>) -> HandleOutcome {
        let shutdown_started = std::time::Instant::now();
        self.trace_shutdown_start();
        let mut shutdown_error = None;
        self.shutdown.shutting_down = true;
        // Accepted maintenance must drain without inheriting a configured
        // low background rate once shutdown has closed foreground admission.
        self.state.write_pressure.admission.begin_drain();
        self.fail_validation_requests_on_shutdown();

        // Local mode does not checkpoint memtables on shutdown, so the WAL
        // tail is the only copy of buffered commits from the last batch
        // window. Make it durable, and complete the waiters it covers, before
        // held work is rejected below. CloudAsync seals its segment later.
        trace_shutdown_phase("strict-wal-pipeline-drain", None, || {
            self.drain_shutdown_wal_pipeline();
        });
        if let Err(error) =
            trace_shutdown_phase("sync-current-wal", None, || self.sync_current_wal())
        {
            tracing::error!(error = %error, "Failed to sync local WAL during shutdown");
            shutdown_error = Some(error);
        }

        // Caller-bearing work held outside the runtime queue cannot make
        // progress once terminal shutdown owns the event loop. Reject it
        // before joining potentially stalled storage workers so those callers
        // observe shutdown promptly instead of inheriting the worker budget.
        self.fail_shutdown_held_work();

        // A compaction publisher may be between its durable intent, manifest
        // installation, and mirrored clear, holding the publication gate that
        // parks finished flushes. Settle it first so the flush drain below can
        // publish them, and so it completes while this lease epoch is valid.
        if let Err(error) = trace_shutdown_phase("compaction-publication-drain", None, || {
            self.drain_shutdown_compaction_publication()
        }) {
            if shutdown_error.is_none() {
                shutdown_error = Some(error);
            }
        }

        let cloud_async = self.actors.wal_actor.is_cloud_async();
        let cloud_shutdown_deadline = cntryl_midge_core::common::OperationDeadline::from_budget(
            self.shutdown.shutdown_cloud_drain_timeout,
        );

        // Finish work already admitted to the flush pipeline before sealing
        // the final WAL generation. Cloud shutdown uses the same bounded
        // durability budget as upload drain; local shutdown retains its
        // existing behavior.
        if cloud_async {
            if let Err(error) = trace_shutdown_phase(
                "cloud-flush-pipeline-drain",
                Some(&cloud_shutdown_deadline),
                || self.drain_shutdown_flush_pipeline_within(&cloud_shutdown_deadline),
            ) {
                shutdown_error = Some(error);
            }
        } else {
            trace_shutdown_phase("local-flush-pipeline-drain", None, || {
                self.drain_local_shutdown_flush_pipeline();
            });
        }

        let cloud_uploads_ready_for_final_seal = self.drain_cloud_uploads_before_final_seal(
            cloud_async,
            &cloud_shutdown_deadline,
            &mut shutdown_error,
        );

        // Establish authoritative remote WAL durability before replacing that
        // recovery authority with an SST/manifest checkpoint.
        // Shutdown has stopped admitting requests and no longer services the
        // event loop for ordinary reads or controls. Keep this final seal as a
        // bounded synchronous drain under `cloud_shutdown_deadline`. Older
        // segments must leave the runtime backlog first because a seal cannot
        // rotate behind them. Active CloudAsync seals use the pending
        // writer-runner path instead.
        if cloud_uploads_ready_for_final_seal && self.state.wal.pending_writes > 0 {
            match trace_shutdown_phase(
                "final-cloud-wal-seal",
                Some(&cloud_shutdown_deadline),
                || self.seal_current_cloud_segment_within(&cloud_shutdown_deadline),
            ) {
                Ok(Some((segment_id, _max_sequence))) => {
                    tracing::info!(segment_id, "Enqueued final CloudAsync segment on shutdown");
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::error!(
                        error = %error,
                        "Failed to seal CloudAsync segment during shutdown"
                    );
                    if shutdown_error.is_none() {
                        shutdown_error = Some(error);
                    }
                }
            }
        }

        self.drain_final_cloud_uploads(cloud_async, &cloud_shutdown_deadline, &mut shutdown_error);

        // Short-lived cloud writers can remain below the normal memtable
        // threshold forever. Checkpoint their active memtables during a clean
        // shutdown so reopen does not have to replay an ever-growing catalog
        // of otherwise uncovered WAL segments. If remote WAL durability or an
        // earlier flush failed, retain WAL authority and report the shutdown
        // failure instead of attempting the authority switch.
        if cloud_async && shutdown_error.is_none() {
            if let Err(error) = trace_shutdown_phase(
                "active-cloud-memtable-checkpoint",
                Some(&cloud_shutdown_deadline),
                || self.checkpoint_active_cloud_memtables_within(&cloud_shutdown_deadline),
            ) {
                shutdown_error = Some(error);
            }
        }

        self.join_shutdown_storage_workers(
            cloud_async,
            &cloud_shutdown_deadline,
            &mut shutdown_error,
        );
        self.state.invalidate_unsettled_flush_accounting();
        if self.state.wal.cloud_owner().is_some() && shutdown_error.is_none() {
            shutdown_error = self.release_selected_cloud(&cloud_shutdown_deadline).err();
        }

        // Flush completion and other worker progress can restore a deferred
        // caller into `pending_msg` while shutdown drains. The run loop exits
        // immediately after this method, so explicitly reject every held
        // caller before acknowledging shutdown rather than silently dropping
        // its response channel.
        self.fail_shutdown_held_work();

        self.trace_shutdown_completion(shutdown_started, shutdown_error.is_none());
        if let Some(request_id) = request_id {
            let response = match shutdown_error {
                Some(error) => RuntimeResponse::Error { request_id, error },
                None => RuntimeResponse::Ok { request_id },
            };
            self.respond(request_id, response);
        }

        HandleOutcome::Break
    }

    /// Give up the lease of a runtime that never accepted a write. Recovery
    /// already shared every private row, or closing the WAL refuses.
    pub(crate) fn release_unadmitted_cloud(
        &mut self,
        timeout: std::time::Duration,
    ) -> Option<cntryl_midge_core::common::MidgeResult<()>> {
        self.state.wal.cloud_owner()?;
        let deadline = cntryl_midge_core::common::OperationDeadline::from_budget(timeout);
        let result = self
            .actors
            .wal_actor
            .close_private_wal(&self.state)
            .and_then(|()| self.state.wal.take_cloud_owner()?.release(&deadline));
        if let Err(error) = &result {
            tracing::warn!(%error, "cloud lease of an aborted open stays until it expires");
        }
        Some(result)
    }

    fn release_selected_cloud(
        &mut self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        // A committed edit may have failed to install its readers, even
        // when there are no outstanding immutable memtables to drain.
        self.state.ensure_metadata_current()?;
        if self.state.column_families.keys().any(|&family| {
            self.state
                .family_awaits_flush_for_durability(family, self.state.applied_sequence)
        }) {
            return Err(MidgeError::WriteStall(
                "unlogged cloud writes require a flush".into(),
            ));
        }
        if let Some(owner) = self.state.wal.cloud_owner() {
            owner.reclaim_before_close(deadline);
        }
        self.actors.wal_actor.close_private_wal(&self.state)?;
        self.state.wal.take_cloud_owner()?.release(deadline)
    }

    fn drain_cloud_uploads_before_final_seal(
        &mut self,
        cloud_async: bool,
        deadline: &cntryl_midge_core::common::OperationDeadline,
        shutdown_error: &mut Option<MidgeError>,
    ) -> bool {
        if !cloud_async {
            return false;
        }
        if let Some(error) =
            trace_shutdown_phase("pre-final-cloud-upload-drain", Some(deadline), || {
                self.drain_shutdown_cloud_uploads_within(deadline)
            })
        {
            if shutdown_error.is_none() {
                *shutdown_error = Some(error);
            }
            return false;
        }
        true
    }

    fn drain_final_cloud_uploads(
        &mut self,
        cloud_async: bool,
        deadline: &cntryl_midge_core::common::OperationDeadline,
        shutdown_error: &mut Option<MidgeError>,
    ) {
        if !cloud_async {
            return;
        }
        let result = trace_shutdown_phase("cloud-upload-drain", Some(deadline), || {
            self.drain_shutdown_cloud_uploads_within(deadline)
        });
        if let Some(error) = result {
            if shutdown_error.is_none() {
                *shutdown_error = Some(error);
            }
        }
    }

    fn drain_shutdown_wal_pipeline(&mut self) {
        while self.pipeline.wal_commits.has_pending_group()
            || self.pipeline.memtable_apply.is_pending()
        {
            self.progress_wal_pipeline();
            if self.pipeline.wal_commits.has_pending_group()
                || self.pipeline.memtable_apply.is_pending()
            {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
    }

    fn drain_local_shutdown_flush_pipeline(&mut self) {
        loop {
            self.reap_cloud_wal_prune_worker();
            self.drain_flush_worker_results();
            self.retry_flush_mirrors_if_due();
            if self.state.manifest.is_selected() && self.state.wal.cloud_owner().is_none() {
                self.schedule_next_flush_worker_during_shutdown();
            }
            if !self.actors.flush_actor.is_inflight()
                && self.pipeline.pending_flush_mirrors.is_empty()
            {
                break;
            }
            match self
                .pipeline
                .flush_worker_result_rx
                .recv_timeout(std::time::Duration::from_millis(25))
            {
                Ok(result) => self.handle_flush_worker_result(result),
                Err(crossbeam::channel::RecvTimeoutError::Timeout) => {}
                Err(crossbeam::channel::RecvTimeoutError::Disconnected) => break,
            }
        }
    }

    fn trace_shutdown_start(&self) {
        tracing::info!(
            writer_epoch = self.state.writer_epoch,
            cloud_async = self.actors.wal_actor.is_cloud_async(),
            immutable_flushes_pending = self
                .state
                .column_families
                .values()
                .map(|cf| cf.immutable_flushes.len())
                .sum::<usize>(),
            flush_worker_inflight = self.actors.flush_actor.is_inflight(),
            compaction_publisher_inflight = self.actors.compaction_publish_actor.is_inflight(),
            wal_pending_writes = self.state.wal.pending_writes,
            runtime_uploads_pending = self.actors.cloud_coordinator.cloud_wal.backlog().len(),
            storage_uploads_pending = self
                .actors
                .cloud_coordinator
                .hybrid_storage
                .as_ref()
                .map_or(0, |storage| storage.pending_upload_count()),
            wal_segments_acked = self.actors.cloud_coordinator.cloud_wal.acks().len(),
            wal_prunes_inflight = self.actors.cloud_coordinator.cloud_wal.prunes().len(),
            wal_preflight_worker_owned = self
                .actors
                .cloud_coordinator
                .cloud_wal_prune_worker
                .is_some(),
            "Runtime shutdown started"
        );
    }

    fn trace_shutdown_completion(&self, started: std::time::Instant, successful: bool) {
        tracing::info!(
            writer_epoch = self.state.writer_epoch,
            elapsed_ms = started.elapsed().as_millis(),
            successful,
            "Runtime shutdown completed"
        );
    }

    fn join_shutdown_storage_workers(
        &mut self,
        cloud_async: bool,
        cloud_shutdown_deadline: &cntryl_midge_core::common::OperationDeadline,
        shutdown_error: &mut Option<MidgeError>,
    ) {
        let join_deadline = cloud_async.then_some(cloud_shutdown_deadline);
        if let Err(error) =
            trace_shutdown_phase("cloud-catalog-publication-drain", join_deadline, || {
                self.drain_cloud_publication_within(cloud_shutdown_deadline)
            })
        {
            if shutdown_error.is_none() {
                *shutdown_error = Some(error);
            }
        }
        if let Err(error) = trace_shutdown_phase("flush-worker-join", join_deadline, || {
            self.actors.flush_actor.shutdown_and_join()
        }) {
            if shutdown_error.is_none() {
                *shutdown_error = Some(error);
            }
        } else if !cloud_async && shutdown_error.is_none() {
            self.discard_unpublished_local_flushes();
        }

        // Stop compaction only after the final checkpoint has settled. Its
        // worker owns staged SST output and must finish while this lease epoch
        // is still valid.
        let compaction_storage =
            self.actors
                .cloud_coordinator
                .hybrid_storage
                .as_ref()
                .map(|storage| {
                    std::sync::Arc::clone(storage)
                        as std::sync::Arc<dyn crate::runtime::actors::compaction::CompactionStorage>
                });
        trace_shutdown_phase("compaction-worker-join", join_deadline, || {
            self.actors
                .compaction_actor
                .cancel_and_join_worker(&mut self.state, compaction_storage.as_ref());
        });

        // GC and remote WAL-prune workers can mutate local/cloud storage.
        // Join them before the event loop exits; Engine releases its lease
        // only after this runtime has quiesced.
        trace_shutdown_phase("sst-gc-worker-join", join_deadline, || {
            if let Some(storage) = &self.actors.cloud_coordinator.hybrid_storage {
                let budget = storage.storage_io_timeout();
                self.actors.gc_actor.limit_read_backs(budget);
            }
            self.actors.gc_actor.shutdown_workers();
        });
        trace_shutdown_phase("wal-preflight-worker-join", join_deadline, || {
            self.join_cloud_wal_prune_worker();
        });
        if let Err(error) =
            trace_shutdown_phase("committed-ddl-mirror-drain", join_deadline, || {
                self.drain_committed_ddl_mirror_within(cloud_shutdown_deadline)
            })
        {
            if shutdown_error.is_none() {
                *shutdown_error = Some(error);
            }
        }
        if cloud_async {
            self.drain_hybrid_storage_events_within(cloud_shutdown_deadline);
        }
        if let Some(storage) = &self.actors.cloud_coordinator.hybrid_storage {
            trace_shutdown_phase("storage-prune-worker-join", join_deadline, || {
                storage.shutdown_background_workers();
            });
        }
    }

    fn drain_shutdown_cloud_uploads_within(
        &mut self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> Option<MidgeError> {
        if self.state.wal.cloud_owner().is_some() {
            let result = self.drain_selected_cloud_within(deadline);
            if result.is_err() && deadline.is_expired() {
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::shutdown::after_cloud_upload_drain_timeout"
                );
            }
            return result.err();
        }
        let storage = self
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()?
            .clone();
        while (storage.pending_upload_count() > 0
            || !self.actors.cloud_coordinator.cloud_wal.backlog().is_empty()
            || !self.actors.cloud_coordinator.cloud_publication.is_idle())
            && !deadline.is_expired()
        {
            // UploadQueue, publication workers, and the runtime backlog are
            // ownership domains for the same accepted WAL obligation. A
            // failed readback or publication transfers work between them, so
            // shutdown must drive each until durability closes or the
            // configured drain deadline expires.
            self.drain_cloud_wal_upload_backlog_within(deadline);
            self.tick_hybrid_storage_within(deadline);
            self.drain_hybrid_storage_events_within(deadline);
            if let Err(error) = self.drain_cloud_publication_within(deadline) {
                return Some(error);
            }
            if !deadline.is_expired() {
                self.drain_cloud_wal_upload_backlog_within(deadline);
            }

            let sleep_for = deadline
                .remaining()
                .min(std::time::Duration::from_millis(10));
            if !sleep_for.is_zero() {
                std::thread::sleep(sleep_for);
            }
        }

        let storage_pending = storage.pending_upload_count();
        let runtime_pending = self.actors.cloud_coordinator.cloud_wal.backlog().len();
        let publication_pending = !self.actors.cloud_coordinator.cloud_publication.is_idle();
        if storage_pending > 0 || runtime_pending > 0 || publication_pending {
            cntryl_midge_core::failpoints::fail_point!(
                "midge::shutdown::after_cloud_upload_drain_timeout"
            );
            tracing::warn!(
                storage_pending,
                runtime_pending,
                publication_pending,
                "Shutdown timeout: CloudAsync uploads remain owned"
            );
            Some(MidgeError::Timeout(format!(
                "shutdown timed out with {storage_pending} storage-owned, {runtime_pending} runtime-owned, and publication_pending={publication_pending} cloud uploads"
            )))
        } else {
            tracing::info!("All CloudAsync uploads completed on shutdown");
            None
        }
    }

    fn drain_shutdown_compaction_publication(
        &mut self,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        crate::runtime::event_loop::compaction::CompactionCoordinator::abandon_waiting_phase(self);
        while self.actors.compaction_publish_actor.is_inflight()
            || crate::runtime::event_loop::compaction::CompactionCoordinator::has_pending_capture(
                self,
            )
        {
            self.reap_cloud_wal_prune_worker();
            crate::runtime::event_loop::compaction::CompactionCoordinator::drain_publish_results(
                self,
            );
            if !self.actors.compaction_publish_actor.is_inflight()
                && !crate::runtime::event_loop::compaction::CompactionCoordinator::has_pending_capture(self)
            {
                break;
            }
            match self
                .publication
                .compaction_publish_result_rx
                .recv_timeout(std::time::Duration::from_millis(25))
            {
                Ok(completion) => {
                    crate::runtime::event_loop::compaction::CompactionCoordinator::handle_publication_completion(
                        self,
                        completion,
                    );
                }
                Err(crossbeam::channel::RecvTimeoutError::Timeout) => {}
                Err(crossbeam::channel::RecvTimeoutError::Disconnected) => {
                    return Err(MidgeError::Internal(
                        "compaction publication worker disconnected during shutdown".to_string(),
                    ));
                }
            }
        }
        if self.publication.compaction_publication.is_active() {
            return Err(MidgeError::Internal(
                "compaction publication was left without a worker completion during shutdown"
                    .to_string(),
            ));
        }
        self.actors.compaction_publish_actor.shutdown_and_join()
    }

    fn checkpoint_active_cloud_memtables_within(
        &mut self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        let mut cf_ids: Vec<_> = self.state.column_families.keys().copied().collect();
        if self.state.wal.cloud_owner().is_some() {
            self.state.ensure_metadata_current()?;
        }
        cf_ids.sort_unstable();
        for cf_id in cf_ids {
            if deadline.is_expired() {
                return Err(MidgeError::Timeout(
                    "cloud shutdown checkpoint exceeded the durability deadline".to_string(),
                ));
            }
            self.freeze_active_memtable_for(
                cf_id,
                cntryl_midge_durability::metadata::accounting::Origin::Shutdown,
            )?;
        }
        self.drain_shutdown_flush_pipeline_within(deadline)
    }

    pub(super) fn drain_shutdown_flush_pipeline_within(
        &mut self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        loop {
            self.reap_cloud_wal_prune_worker();
            self.reap_metadata_mirror();
            self.drain_flush_worker_results();
            self.retry_flush_mirrors_if_due();
            let pending = self
                .state
                .column_families
                .values()
                .map(|cf| cf.immutable_flushes.len())
                .sum::<usize>();
            if pending == 0 && !self.actors.flush_actor.is_inflight() {
                return Ok(());
            }
            // A selected cloud flush cannot retry against stale metadata.
            // Leave the immutable and cache for recovery without releasing
            // the shared claim or waiting out an unusable retry deadline.
            if self.state.wal.cloud_owner().is_some() && !self.actors.flush_actor.is_inflight() {
                self.state.ensure_metadata_current()?;
            }
            if deadline.is_expired() {
                return Err(MidgeError::Timeout(format!(
                    "cloud shutdown checkpoint timed out with {pending} immutable memtable(s) pending"
                )));
            }

            self.schedule_next_flush_worker_during_shutdown();
            if self.state.wal.cloud_owner().is_some()
                && (self.pipeline.pending_cloud_seal.is_some()
                    || self.pipeline.selected_publication.is_some())
            {
                self.drain_selected_cloud_within(deadline)?;
                continue;
            }
            if self.actors.flush_actor.is_inflight() {
                let wait_for = deadline
                    .remaining()
                    .min(std::time::Duration::from_millis(25));
                match self.pipeline.flush_worker_result_rx.recv_timeout(wait_for) {
                    Ok(result) => self.handle_flush_worker_result(result),
                    Err(crossbeam::channel::RecvTimeoutError::Timeout) => {}
                    Err(crossbeam::channel::RecvTimeoutError::Disconnected) => {
                        return Err(MidgeError::Internal(
                            "cloud shutdown checkpoint flush worker disconnected".to_string(),
                        ));
                    }
                }
                continue;
            }

            // First-use SST names can be waiting on an admitted immutable
            // reservation cut while no flush task or long gate is owned.
            // Its exact completion resumes the queued flush on the next turn.
            if self.actors.cloud_coordinator.metadata_mirror.is_running() {
                self.drain_metadata_mirror_within(deadline)?;
                continue;
            }

            if self.publication.publication_gate.is_active() {
                self.reap_cloud_wal_prune_worker();
                let sleep_for = deadline
                    .remaining()
                    .min(std::time::Duration::from_millis(10));
                if !sleep_for.is_zero() {
                    std::thread::sleep(sleep_for);
                }
                continue;
            }

            // A flush waiting for metadata capture owns its immutable but
            // has no worker in flight. Honor its separate retry timer (#1394).
            let retry = self
                .flush_retry_timeout(true)
                .into_iter()
                .chain(self.flush_mirror_retry_timeout())
                .min();
            if let Some(retry_after) = retry {
                let sleep_for = deadline.remaining().min(retry_after);
                if !sleep_for.is_zero() {
                    std::thread::sleep(sleep_for);
                }
                continue;
            }

            return Err(MidgeError::Internal(format!(
                "cloud shutdown checkpoint stalled with {pending} immutable memtable(s) pending"
            )));
        }
    }

    pub(super) fn fail_shutdown_held_work(&mut self) {
        let mut messages = Vec::new();
        if let Some(message) = self.routing.pending_msg.take() {
            messages.push(message);
        }
        messages.extend(
            self.publication
                .verification_barrier
                .deferred_messages
                .drain(..),
        );
        messages.extend(self.publication.publication_gate.take_deferred());
        for message in messages {
            self.fail_shutdown_message(message);
        }

        let mut routed_request_ids = std::collections::BTreeSet::new();
        routed_request_ids.extend(
            self.publication
                .flush_barrier_waiters
                .drain()
                .flat_map(|(_, waiters)| waiters)
                .map(|waiter| waiter.request_id),
        );
        routed_request_ids
            .extend(std::mem::take(&mut self.state.pending_compaction_waits).into_keys());
        routed_request_ids.extend(self.pipeline.write_stall_waiters.drain());
        let durability_waiters = self.pipeline.durability.drain_all_waiters();
        routed_request_ids.extend(
            durability_waiters
                .iter()
                .filter_map(shutdown_waiter_request_id),
        );
        routed_request_ids.extend(self.routing.inline_responses.borrow().keys().copied());

        for request_id in routed_request_ids {
            self.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: shutdown_error(),
                },
            );
        }
    }

    fn fail_shutdown_message(&self, message: RuntimeMsg) {
        let Some(request_id) = message.request_id() else {
            return;
        };
        let inline_response = match message {
            RuntimeMsg::ApplyTransaction { response_tx, .. }
            | RuntimeMsg::ApplySpilledTransaction { response_tx, .. } => response_tx,
            _ => None,
        };
        let response = RuntimeResponse::Error {
            request_id,
            error: shutdown_error(),
        };
        if let Some(response_tx) = inline_response {
            let _ = response_tx.send(response);
        } else {
            self.respond(request_id, response);
        }
    }
}

// This records the inherited budget without starting a new deadline or
// changing the requirement to join accepted workers before releasing fencing.
fn trace_shutdown_phase<T>(
    phase: &'static str,
    deadline: Option<&cntryl_midge_core::common::OperationDeadline>,
    operation: impl FnOnce() -> T,
) -> T {
    let started = std::time::Instant::now();
    tracing::info!(
        phase,
        cloud_deadline_remaining_ms = ?deadline.map(|deadline| deadline.remaining().as_millis()),
        "Runtime shutdown phase started"
    );
    let result = operation();
    tracing::info!(
        phase,
        elapsed_ms = started.elapsed().as_millis(),
        cloud_deadline_remaining_ms = ?deadline.map(|deadline| deadline.remaining().as_millis()),
        "Runtime shutdown phase completed"
    );
    result
}

fn shutdown_waiter_request_id(waiter: &DurabilityWaiter) -> Option<u64> {
    match waiter {
        DurabilityWaiter::Test(waiter) => Some(shutdown_test_waiter_request_id(waiter)),
        DurabilityWaiter::CloudDurability { request_id } => Some(*request_id),
        DurabilityWaiter::ConfirmTransactionApply { .. } => None,
    }
}

#[cfg(test)]
fn shutdown_test_waiter_request_id(waiter: &TestDurabilityWaiter) -> u64 {
    match waiter {
        TestDurabilityWaiter::WalAppend { request_id, .. }
        | TestDurabilityWaiter::Read { request_id, .. }
        | TestDurabilityWaiter::RangeScan { request_id, .. } => *request_id,
    }
}

#[cfg(not(test))]
fn shutdown_test_waiter_request_id(waiter: &TestDurabilityWaiter) -> u64 {
    match *waiter {}
}

fn shutdown_error() -> MidgeError {
    MidgeError::Busy("runtime is shutting down".to_string())
}

#[cfg(test)]
mod tests {
    use super::super::tests::create_test_state;
    use super::*;
    use crate::runtime::{ResponseRouter, RuntimeConfig};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    struct CountingSyncWriter(Arc<AtomicUsize>);

    impl cntryl_midge_durability::wal::WalWriter for CountingSyncWriter {
        fn append_record_accounted(
            &self,
            _record: &cntryl_midge_durability::wal::WalRecord,
        ) -> Result<u64, cntryl_midge_durability::wal::traits::WalAppendError> {
            Ok(0)
        }

        fn append_batch_accounted(
            &self,
            _records: &[cntryl_midge_durability::wal::WalRecord],
        ) -> Result<u64, cntryl_midge_durability::wal::traits::WalAppendError> {
            Ok(0)
        }

        fn sync_with_timeout(
            &self,
            _timeout: Duration,
        ) -> cntryl_midge_core::common::MidgeResult<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn current_pos(&self) -> u64 {
            0
        }

        fn tail(&self) -> cntryl_midge_durability::wal::format::SegmentTail {
            cntryl_midge_durability::wal::traits::unsealable::tail()
        }

        fn seal_facts(
            &self,
            _timeout: std::time::Duration,
        ) -> cntryl_midge_core::common::MidgeResult<cntryl_midge_durability::wal::format::SealedFacts>
        {
            cntryl_midge_durability::wal::traits::unsealable::seal()
        }

        fn write_footer(
            &self,
            _facts: &cntryl_midge_durability::wal::format::SealedFacts,
            _timeout: std::time::Duration,
        ) -> cntryl_midge_core::common::MidgeResult<()> {
            cntryl_midge_durability::wal::traits::unsealable::write_footer()
        }
    }

    fn local_event_loop_with_counting_writer() -> (EventLoop, Arc<AtomicUsize>) {
        let router = Arc::new(ResponseRouter::new());
        let config = RuntimeConfig {
            wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::Batched,
            ..RuntimeConfig::default()
        };
        let mut event_loop = EventLoop::new(
            create_test_state(),
            false,
            router,
            config,
            crate::runtime::event_loop::FlushWorkerMode::Inline,
        )
        .expect("create event loop");
        let syncs = Arc::new(AtomicUsize::new(0));
        event_loop
            .actors
            .wal_actor
            .replace_writer_for_test(Box::new(CountingSyncWriter(Arc::clone(&syncs))));
        (event_loop, syncs)
    }

    #[test]
    fn should_fsync_wal_on_clean_shutdown_when_buffered_commits_are_pending() {
        // Arrange
        let (mut event_loop, syncs) = local_event_loop_with_counting_writer();
        event_loop.state.wal.pending_writes = 1;
        let response = event_loop.routing.router.register(1, "Shutdown");

        // Act
        let outcome = event_loop.handle_shutdown(Some(1));

        // Assert
        assert!(matches!(outcome, HandleOutcome::Break));
        assert!(
            syncs.load(Ordering::SeqCst) >= 1,
            "shutdown must fsync the WAL tail"
        );
        assert!(matches!(
            response.recv_timeout(Duration::from_secs(1)),
            Ok(RuntimeResponse::Ok { request_id: 1 })
        ));
    }

    #[test]
    fn should_complete_wal_durability_waiters_when_local_shutdown_syncs() {
        // Arrange
        let (mut event_loop, _syncs) = local_event_loop_with_counting_writer();
        event_loop.state.wal.pending_writes = 1;
        let waiter = event_loop.routing.router.register(7, "WalAppend");
        event_loop
            .pipeline
            .durability
            .queue_waiter(DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
                request_id: 7,
                sequence: 1,
            }));

        // Act
        event_loop.handle_shutdown(None);

        // Assert
        assert!(matches!(
            waiter.recv_timeout(Duration::from_secs(1)),
            Ok(RuntimeResponse::WalAppended {
                request_id: 7,
                sequence: 1,
            })
        ));
    }

    #[test]
    fn should_extract_request_ids_from_test_durability_waiters_during_shutdown() {
        // Arrange
        let waiters = [
            DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
                request_id: 8,
                sequence: 1,
            }),
            DurabilityWaiter::Test(TestDurabilityWaiter::Read {
                request_id: 9,
                cf_id: 0,
                key: b"key".to_vec(),
                sequence: 1,
            }),
            DurabilityWaiter::Test(TestDurabilityWaiter::RangeScan {
                request_id: 10,
                cf_id: 0,
                start: b"a".to_vec(),
                end: b"z".to_vec(),
                sequence: 1,
            }),
        ];

        // Act
        let request_ids = waiters
            .iter()
            .map(shutdown_waiter_request_id)
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(request_ids, vec![Some(8), Some(9), Some(10)]);
    }
}
