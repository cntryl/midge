use super::{
    Arc, EventLoop, FlushBuildCompletion, FlushBuildOutput, FlushIdentity, FlushPublishTask,
    FlushWorkerResult, ImmutableFlush, ImmutableFlushPhase, Origin,
};
use crate::runtime::actors::flush::FlushActor;
use crate::runtime::event_loop::coordination::PublicationTurn;
use cntryl_midge_core::common::MidgeError;
use cntryl_midge_table::memtable::size_bound::flush_staging_bytes;

impl EventLoop {
    pub(in crate::runtime::event_loop) fn column_family_flush_pipeline_active(
        &self,
        cf_id: u32,
    ) -> bool {
        self.state
            .get_cf(cf_id)
            .is_some_and(|cf| !cf.immutable_flushes.is_empty())
    }

    pub(in crate::runtime::event_loop) fn column_family_publication_pipeline_active(
        &self,
        cf_id: u32,
    ) -> bool {
        if self.column_family_flush_pipeline_active(cf_id) {
            return true;
        }

        // Compactions use one global worker slot. Until its completion message
        // has performed the manifest authority switch, a CF drop cannot know
        // whether the worker's replacement belongs in its reclamation set.
        // Deferring all drops during that bounded window is conservative and
        // avoids relying on mutable input metadata for CF attribution.
        self.state
            .active_compactions
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
            || !self.state.compaction.compacting_ssts.is_empty()
    }

    pub(in crate::runtime::event_loop) fn ordinary_flush_origin(&self) -> Origin {
        if self.actors.cloud_coordinator.hybrid_storage.is_some() {
            Origin::CloudFlush
        } else {
            Origin::OrdinaryLocalFlush
        }
    }

    pub(in crate::runtime::event_loop) fn freeze_active_memtable(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> cntryl_midge_core::common::MidgeResult<Option<u64>> {
        let origin = self.ordinary_flush_origin();
        self.freeze_active_memtable_for(cf_id, origin)
    }

    pub(in crate::runtime::event_loop) fn freeze_active_memtable_for(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        origin: Origin,
    ) -> cntryl_midge_core::common::MidgeResult<Option<u64>> {
        let cf = self.state.get_cf(cf_id).ok_or_else(|| {
            cntryl_midge_core::common::MidgeError::InvalidArgument(format!(
                "column family {cf_id} does not exist"
            ))
        })?;
        if cf.memtable.size_bytes() == 0 {
            return Ok(None);
        }
        // A flush frontier at or past a partly applied unit's commit would
        // make restart skip the unit; only replay can apply it whole.
        if let Some(commit_seq) = cf.partially_applied_commit() {
            return Err(cntryl_midge_core::common::MidgeError::RecoveryFailed(
                format!(
                    "column family {cf_id} holds a partly applied transaction committed at \
                 sequence {commit_seq}; restart before flushing it"
                ),
            ));
        }
        if self.state.is_immutable_memtable_queue_full(cf_id) {
            self.state.diagnostics.record(|m| {
                m.record_write_stall_memory();
            });
            self.refresh_write_stall_timing();
            return Err(cntryl_midge_core::common::MidgeError::WriteStall(format!(
                "immutable memtable queue is full for column family {cf_id}"
            )));
        }

        let open_segment = self.state.wal.open_segment();

        let appended_bytes = self.state.wal.appended_bytes;
        // On takeover the allocator skips all unused reserved IDs. These
        // holes prove nothing about the contents of a frozen memtable.
        let sequence = if self.state.manifest.is_selected() {
            self.state.applied_sequence
        } else {
            self.state.sequence
        };
        let frozen = {
            let cf = self.state.get_cf(cf_id).ok_or_else(|| {
                cntryl_midge_core::common::MidgeError::Internal(format!(
                    "column family {cf_id} disappeared during freeze"
                ))
            })?;
            Arc::clone(&cf.memtable)
        };
        let flush = self
            .state
            .track_new_immutable_flush_for(cf_id, Arc::clone(&frozen), sequence, origin)
            .ok_or_else(|| {
                cntryl_midge_core::common::MidgeError::ResourceLimit(
                    "flush identity space exhausted".to_string(),
                )
            })?;
        // Publish immutable ownership before replacing the active generation.
        // Exhausted flush identities must leave accepted writes readable.
        let cf = self
            .state
            .get_cf_mut(cf_id)
            .expect("tracked flush family exists");
        cf.memtable = Arc::new(cntryl_midge_table::memtable::SkipListMemtable::new());
        cf.active_memtable_started_in_segment = open_segment;
        cf.active_memtable_started_at_wal_bytes = appended_bytes;
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::after_freeze");
        if let Some(storage) = self.actors.wal_actor.storage_budget() {
            let bytes = flush_staging_bytes(frozen.encoded_size_upper_bound());
            if !storage.check_flush_capacity(bytes) {
                self.state
                    .defer_flush_until_staging_available(flush.flush_id, bytes);
            }
        }
        self.publish_snapshot();
        Ok(Some(flush.flush_id))
    }

    pub(in crate::runtime::event_loop) fn schedule_next_flush_worker(&mut self) {
        self.schedule_next_flush_worker_with_shutdown(false);
    }

    pub(in crate::runtime::event_loop) fn schedule_next_flush_worker_during_shutdown(&mut self) {
        self.schedule_next_flush_worker_with_shutdown(true);
    }

    /// Whether a queued flush cannot start right now. The run loop uses the
    /// same condition, so a queued flush it cannot start does not count as
    /// actionable work and spin the loop.
    pub(in crate::runtime::event_loop) fn flush_start_blocked(
        &self,
        allow_during_shutdown: bool,
    ) -> bool {
        (self.shutdown.shutting_down && !allow_during_shutdown)
            || self.state.is_memory_mode()
            || (self.state.manifest.is_selected()
                && (self.wal_group_in_flight()
                    || self.publication.publication_gate.is_active()
                    || self.state.ensure_metadata_current().is_err()))
            || (self.pipeline.inline_flush_worker && self.publication.publication_gate.is_active())
            || (!allow_during_shutdown && self.routing.pending_msg.is_some())
            || (!allow_during_shutdown
                && self.cloud_maintenance_enabled()
                && self.cloud_maintenance_control_blocked())
    }

    /// Whether this queued flush can use a worker now. The scheduler, the run
    /// loop and the idle timer all ask here, so none of them counts a flush
    /// that has to wait as due work.
    pub(in crate::runtime::event_loop) fn flush_can_start_or_resume(
        &self,
        cf: u32,
        id: u64,
    ) -> bool {
        // Unlogged loads can only become durable by flushing. A sealed
        // WAL from another family may still be uploading. The owner pins
        // and checks the private suffix before advancing this frontier.
        if self.pipeline.selected_publication.is_some()
            && !self
                .state
                .immutable_flush_by_id(id)
                .is_some_and(|(_, flush)| {
                    self.state
                        .family_awaits_flush_for_durability(cf, flush.sequence)
                })
        {
            return false;
        }
        !self.flush_waits_for_metadata_mirror(cf, id)
            && self.actors.flush_actor.can_start_or_resume(cf, id)
    }

    /// Whether this flush has to wait until the running metadata mirror ends.
    /// Only one mirror runs at a time, so no flush can reserve a new file name
    /// before that. A flush that needs no reservation goes on.
    fn flush_waits_for_metadata_mirror(&self, cf_id: u32, id: u64) -> bool {
        let cloud = &self.actors.cloud_coordinator;
        if !cloud.metadata_mirror.is_running() {
            return false;
        }
        let needs_reservation = || {
            cloud.hybrid_storage.is_some()
                && !self.state.sst_names.has_reserved_name(cf_id)
                && self.state.get_cf(cf_id).is_some_and(|family| {
                    let mut flushes = family.immutable_flushes.iter();
                    flushes.any(|flush| flush.flush_id == id && flush.sst_name.is_none())
                })
        };
        cloud.metadata_mirror.pending_flush == Some(id) || needs_reservation()
    }

    pub(super) fn schedule_next_flush_worker_with_shutdown(&mut self, allow_during_shutdown: bool) {
        if !allow_during_shutdown
            && self.cloud_maintenance_enabled()
            && !self.actors.cloud_coordinator.cloud_maintenance.dispatching
        {
            self.schedule_cloud_maintenance();
            return;
        }
        if self.flush_start_blocked(allow_during_shutdown) {
            return;
        }
        let storage = self.actors.wal_actor.storage_budget();
        self.state.wake_flushes_with_available_staging(|| {
            storage.map_or(0, |storage| {
                let budget = storage.budget_snapshot();
                budget
                    .free_bytes
                    .saturating_add(budget.usage.flush_headroom_reserved_bytes)
            })
        });
        // Local shutdown finishes builds already admitted before the drain.
        // It does not admit new jobs or retry failed publications.
        let draining_local = allow_during_shutdown
            && self.state.manifest.is_selected()
            && self.state.wal.cloud_owner().is_none();
        let Some((cf_id, flush_id)) = self.state.next_due_immutable_flush(|cf, id| {
            (!draining_local || self.actors.flush_actor.owns_pipeline(cf, id))
                && self.flush_can_start_or_resume(cf, id)
        }) else {
            return;
        };
        // Leave the immutable queued while the shared WAL catches up. The
        // publication receipt wakes the scheduler without occupying a worker.
        if self.await_flush_coverage(flush_id) {
            return;
        }
        let Some(mut flush) = self.state.begin_immutable_flush(cf_id, flush_id) else {
            return;
        };
        let identity = FlushIdentity {
            flush_id: flush.flush_id,
            writer_epoch: flush.writer_epoch,
            cf_id,
            sequence: flush.sequence,
        };
        if !allow_during_shutdown {
            if let Some(wait) = self.name_reservation_wait(&flush, cf_id) {
                self.state.defer_flush_for(flush.flush_id, wait);
                return;
            }
        }
        if flush.failures > 0 {
            let metrics = &mut self.state.flush_metrics;
            metrics.retries_total = metrics.retries_total.saturating_add(1);
        }
        if self.state.manifest.is_selected() {
            if let Err(error) = self.submit_selected_flush(identity, &flush) {
                self.fail_flush_pipeline(flush.flush_id, None, &error);
            }
            return;
        }
        let (sst_name, sst_seq) = match self.ensure_flush_sst_identity(identity) {
            Ok(identity) => identity,
            Err(cntryl_midge_core::common::MidgeError::Busy(_))
                if self.actors.cloud_coordinator.metadata_mirror.is_running() =>
            {
                // Reservation owns its own completion. Retain the immutable
                // and original flush waiters until its exact name is covered.
                if let Some((_, current)) = self.state.immutable_flush_by_id_mut(flush.flush_id) {
                    current.phase = ImmutableFlushPhase::Queued;
                }
                self.actors.cloud_coordinator.metadata_mirror.pending_flush = Some(flush.flush_id);
                return;
            }
            Err(error) => {
                self.fail_flush_pipeline(flush.flush_id, None, &error);
                return;
            }
        };
        flush.sst_name = Some(sst_name);
        flush.sst_seq = Some(sst_seq);
        if let Some(build) = flush.built.clone() {
            self.resume_built_flush(&flush, build);
            return;
        }

        let staging_path = std::path::Path::new(cntryl_midge_table::sst::fs::FLUSH_STAGING_DIR)
            .join(format!(
                "{}-{}.sst",
                identity.writer_epoch, identity.flush_id
            ));
        if let Err(error) = self.actors.flush_actor.submit_build(
            identity,
            Arc::clone(&flush.memtable),
            staging_path,
            self.actors.cloud_coordinator.hybrid_storage.as_ref(),
        ) {
            let bytes = flush_staging_bytes(flush.memtable.encoded_size_upper_bound());
            self.handle_flush_staging_error(flush.flush_id, bytes, &error);
        }
    }

    /// How long this flush must wait before it reserves a name. Each failed
    /// reservation publishes the metadata again, so in an outage they are
    /// spaced out. A flush that `flush_cf` or a drop waits for keeps its own
    /// short retry.
    fn name_reservation_wait(
        &self,
        flush: &ImmutableFlush,
        cf_id: u32,
    ) -> Option<std::time::Duration> {
        let names = &self.state.sst_names;
        if flush.sst_name.is_some()
            || names.has_reserved_name(cf_id)
            || self.publication.flush_barrier_waiters.contains_key(&cf_id)
            || self.publication.publication_gate.has_deferred_drop(cf_id)
        {
            return None;
        }
        Some(names.flush_wait()).filter(|wait| !wait.is_zero())
    }

    fn resume_built_flush(&mut self, flush: &ImmutableFlush, mut build: FlushBuildOutput) {
        if let Some(phase) = flush.mirror_phase {
            let Some(sst_name) = flush.sst_name.clone() else {
                self.fail_flush_pipeline(
                    flush.flush_id,
                    build.reservation,
                    &MidgeError::Internal("committed flush mirror has no SST name".into()),
                );
                return;
            };
            let Some(next_sst_seq) = flush.sst_seq.and_then(|sequence| sequence.checked_add(1))
            else {
                self.fail_flush_pipeline(
                    flush.flush_id,
                    build.reservation,
                    &MidgeError::ResourceLimit("SST sequence space exhausted".into()),
                );
                return;
            };
            build.file_meta.name = sst_name;
            let delta = super::FlushPublicationDelta {
                identity: build.identity,
                file_meta: build.file_meta.clone(),
                next_sst_seq,
            };
            let deadline = self.flush_mirror_deadline(build.identity);
            if let Err(error) = self.validate_flush_completion(build.identity) {
                self.fail_flush_pipeline(flush.flush_id, build.reservation, &error);
                return;
            }
            match self.submit_flush_mirror_phase(delta, build.reservation, phase, deadline) {
                Ok(()) => self
                    .state
                    .accept_flush_publication_attempt(flush.flush_id, std::time::Instant::now()),
                Err(error) => {
                    self.fail_flush_pipeline(flush.flush_id, build.reservation, &error);
                }
            }
            return;
        }
        if build.reservation.is_none() {
            let bytes = build.file_meta.size_bytes.saturating_mul(2).max(1);
            build.reservation = match FlushActor::reserve_flush(
                self.actors.cloud_coordinator.hybrid_storage.as_ref(),
                build.identity.cf_id,
                bytes,
            ) {
                Ok(reservation) => reservation,
                Err(error) => {
                    self.handle_flush_staging_error(flush.flush_id, bytes, &error);
                    return;
                }
            };
            if let Some((_, current)) = self.state.immutable_flush_by_id_mut(flush.flush_id) {
                current.built = Some(build.clone());
            }
        }
        self.schedule_flush_publication(flush, build);
    }

    fn handle_flush_staging_error(&mut self, flush_id: u64, bytes: u64, error: &MidgeError) {
        if matches!(error, MidgeError::NoSpace(_))
            && self
                .cloud_flush_staging_window()
                .is_some_and(|window| bytes <= window)
        {
            // Admission already set aside reusable staging for this data.
            // A concurrent owner can hold it until publication or cleanup.
            // Keep the accepted generation and its original callers queued.
            self.state
                .defer_flush_until_staging_available(flush_id, bytes);
        } else {
            self.fail_flush_pipeline(flush_id, None, error);
        }
    }

    pub(super) fn schedule_flush_publication(
        &mut self,
        flush: &ImmutableFlush,
        build: FlushBuildOutput,
    ) {
        let (Some(sst_name), Some(sst_seq)) = (flush.sst_name.clone(), flush.sst_seq) else {
            self.fail_flush_pipeline(
                flush.flush_id,
                build.reservation,
                &cntryl_midge_core::common::MidgeError::Internal(
                    "built flush has no canonical SST identity".to_string(),
                ),
            );
            return;
        };
        // The loop later validates and applies the returned edit to its live
        // manifest. The worker only finalizes/uploads its owned SST.
        if let Err(error) = self.state.sync_metadata_with_journal() {
            self.fail_flush_pipeline(flush.flush_id, build.reservation, &error);
            return;
        }
        let publication_owner =
            crate::runtime::event_loop::coordination::ManifestPublicationOwner::Flush {
                flush_id: flush.flush_id,
            };
        if self.pipeline.inline_flush_worker
            && !self
                .publication
                .publication_gate
                .try_acquire(publication_owner.clone())
        {
            if let Some((_, current)) = self.state.immutable_flush_by_id_mut(flush.flush_id) {
                current.phase = ImmutableFlushPhase::Queued;
            }
            return;
        }
        if let Err(error) = self.validate_flush_completion(build.identity) {
            self.fail_flush_pipeline(flush.flush_id, build.reservation, &error);
            return;
        }
        let task = FlushPublishTask {
            build,
            sst_name,
            sst_seq,
            fs: Arc::clone(&self.state.fs),
            storage: Arc::new(crate::runtime::actors::flush::HybridFlushStorage::new(
                self.actors.cloud_coordinator.hybrid_storage.clone(),
                self.actors.cloud_coordinator.cloud_metadata_storage.clone(),
            )),
            lease_validity: self.authority.fencing.lease_validity.clone(),
            lease_healthy: self.authority.fencing.lease_healthy.clone(),
            leader_store: self.authority.fencing.leader_store.clone(),
            leader_holder_id: self.authority.fencing.leader_holder_id.clone(),
        };
        let submitted_at = std::time::Instant::now();
        match self.actors.flush_actor.submit_publish(task) {
            Ok(()) => self
                .state
                .accept_flush_publication_attempt(flush.flush_id, submitted_at),
            Err(error) => {
                self.state.metadata_accounting().publication_attempt(
                    flush.accounting.origin,
                    self.state.metadata_medium(),
                    submitted_at.elapsed(),
                    true,
                );
                self.publication
                    .publication_gate
                    .release(&publication_owner);
                self.fail_flush_pipeline(flush.flush_id, None, &error);
            }
        }
    }

    pub(in crate::runtime::event_loop) fn handle_flush_worker_result(
        &mut self,
        result: FlushWorkerResult,
    ) {
        let identity = result.identity();
        #[cfg(test)]
        let fixture = self.pipeline.inline_flush_worker
            && !self.actors.flush_actor.has_pipeline(identity.flush_id);
        #[cfg(not(test))]
        let fixture = false;
        if !fixture && !self.actors.flush_actor.completion_is_ready(&result) {
            tracing::debug!(flush_id = identity.flush_id, "ignored unowned flush result");
            return;
        }
        let owner = crate::runtime::event_loop::coordination::ManifestPublicationOwner::Flush {
            flush_id: identity.flush_id,
        };
        let local_turn = !matches!(
            &result,
            FlushWorkerResult::Build(_) | FlushWorkerResult::LocalBuilt(_)
        );
        let turn = local_turn.then(|| self.publication.publication_gate.resume(&owner));
        if turn == Some(PublicationTurn::Deferred) {
            // One terminal result per admitted physical phase; its pipeline
            // retains capacity until this exact callback can take a local turn.
            if !self
                .pipeline
                .deferred_flush_results
                .iter()
                .any(|held| held.identity().flush_id == identity.flush_id)
            {
                if !fixture {
                    self.state.flush_metrics.publication_deferred_by_gate = self
                        .state
                        .flush_metrics
                        .publication_deferred_by_gate
                        .saturating_add(1);
                }
                self.pipeline.deferred_flush_results.push_back(result);
            }
            return;
        }
        if !self.actors.flush_actor.take_completion(&result) {
            // Inline unit fixtures also exercise settlement without submitting
            // a physical task. An existing owner always requires its terminal
            // proof, including under Inline mode; production has no bypass.
            if !fixture {
                if turn == Some(PublicationTurn::Acquired) {
                    self.publication.publication_gate.release(&owner);
                }
                tracing::debug!(
                    flush_id = identity.flush_id,
                    "ignored stale, duplicate or early flush worker completion"
                );
                return;
            }
        }
        let release_turn = local_turn
            && (!self.pipeline.inline_flush_worker
                || matches!(
                    &result,
                    FlushWorkerResult::Local(_) | FlushWorkerResult::Cloud(_)
                ));
        let mut installed = None;
        let should_continue = match result {
            FlushWorkerResult::LocalBuilt(completion) => self.handle_local_build(*completion),
            FlushWorkerResult::Local(completion) => {
                installed = self.handle_local_flush(*completion);
                installed.is_some()
            }
            FlushWorkerResult::Cloud(completion) => {
                installed = self.handle_cloud_flush(*completion);
                installed.is_some()
            }
            FlushWorkerResult::Build(completion) => self.handle_flush_build_completion(completion),
            FlushWorkerResult::Publish(completion) => {
                self.handle_flush_publish_completion(completion)
            }
            FlushWorkerResult::Mirror(completion) => {
                self.handle_flush_mirror_completion(completion)
            }
        };
        if release_turn {
            self.publication.publication_gate.release(&owner);
        }
        if !should_continue {
            return;
        }
        self.restore_publication_deferred_message();
        // Compaction can only acquire the publication turn after the
        // verified flush is visible and the flush owner has released it.
        if let Some(output) = installed {
            self.schedule_compaction_after_flush_publication(&output.name());
        }
        self.schedule_next_flush_worker();
    }

    pub(super) fn handle_flush_build_completion(
        &mut self,
        mut completion: FlushBuildCompletion,
    ) -> bool {
        self.state.flush_metrics.builds.record(completion.build_ns);

        let same_immutable = self
            .state
            .immutable_flush_by_id(completion.identity.flush_id)
            .is_some_and(|(_, flush)| Arc::ptr_eq(&flush.memtable, &completion.memtable));
        if !same_immutable {
            self.cleanup_failed_flush_build(&mut completion);
            let error = cntryl_midge_core::common::MidgeError::Fenced(format!(
                "flush {} build completion no longer owns its immutable",
                completion.identity.flush_id
            ));
            self.fail_flush_pipeline(completion.identity.flush_id, completion.reservation, &error);
            return false;
        }
        if let Err(error) = self.validate_flush_completion(completion.identity) {
            self.cleanup_failed_flush_build(&mut completion);
            self.fail_flush_pipeline(completion.identity.flush_id, completion.reservation, &error);
            return false;
        }
        if completion.result.is_err() {
            self.cleanup_failed_flush_build(&mut completion);
        }
        match completion.result {
            Ok(file_meta) => self.prepare_flush_publication(
                completion.identity,
                completion.staging_path,
                completion.reservation,
                file_meta,
            ),
            Err(error) => self.fail_flush_pipeline(
                completion.identity.flush_id,
                completion.reservation,
                &error,
            ),
        }
        true
    }

    pub(super) fn cleanup_failed_flush_build(&self, completion: &mut FlushBuildCompletion) {
        let mut temp = completion.staging_path.as_os_str().to_os_string();
        temp.push(".tmp");
        let mut retain = false;
        for path in [&completion.staging_path, &std::path::PathBuf::from(temp)] {
            let Ok(path) = self.runtime_fs_path(path) else {
                tracing::warn!(
                    ?path,
                    "retaining failed flush outside the runtime filesystem"
                );
                retain = true;
                continue;
            };
            match self.state.fs.remove_file(&path) {
                Ok(()) | Err(cntryl_midge_core::io::FsError::NotFound(_)) => {}
                Err(error) => {
                    // Keep the admission charged until startup can reconcile
                    // the residue. Failed deletion never returns capacity.
                    tracing::warn!(?path, %error, "retaining failed flush disk reservation");
                    retain = true;
                }
            }
        }
        if retain {
            if let (Some(storage), Some(token)) = (
                self.actors.cloud_coordinator.hybrid_storage.as_ref(),
                completion.reservation.take(),
            ) {
                storage.retain_failed_flush(token);
            }
        }
    }
}
