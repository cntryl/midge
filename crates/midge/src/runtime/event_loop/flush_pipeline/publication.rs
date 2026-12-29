use super::{
    Arc, EventLoop, FlushBuildOutput, FlushIdentity, FlushManifestPublication,
    FlushMirrorCompletion, FlushMirrorTask, FlushPublicationDelta, FlushPublishCompletion,
    ImmutableFlushPhase, Origin,
};
use crate::runtime::actors::flush::FlushMirrorPhase;
use cntryl_midge_core::telemetry::spans::number;

impl EventLoop {
    fn flush_metadata_publication_lock(&self) -> crate::runtime::MetadataPublicationLock {
        let lock = self.publication.metadata_publication_lock.clone();
        self.state.memory.as_ref().map_or(lock.clone(), |memory| {
            lock.with_phase_memory(memory.flush.clone())
        })
    }

    pub(super) fn runtime_fs_path(
        &self,
        path: &std::path::Path,
    ) -> cntryl_midge_core::common::MidgeResult<cntryl_midge_core::io::FsPath> {
        cntryl_midge_table::sst::fs::fs_relative_sst_path(&self.state.fs, path)
    }

    /// Picks the SST sequence for a flush output and, when the output can
    /// reach remote storage before it is published, makes the name durable.
    #[cfg(test)]
    pub(in crate::runtime::event_loop) fn reserve_flush_sst_seq(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> cntryl_midge_core::common::MidgeResult<u64> {
        self.reserve_flush_sst_seq_for(cf_id, Origin::Unclassified)
    }

    pub(super) fn reserve_flush_sst_seq_for(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        origin: Origin,
    ) -> cntryl_midge_core::common::MidgeResult<u64> {
        let sst_seq = self.next_sst_name(cf_id)?;
        if self.actors.cloud_coordinator.hybrid_storage.is_some() {
            // The publish worker uploads before it journals AddSst, so the
            // name must already be durable (as compaction does) or a crash in
            // that window leaves an orphan whose name the next flush reuses.
            // Names come from a cursor inside a durably reserved block, so
            // most flushes reserve nothing (#491). A restart resumes at the
            // durable reservation, past every name this session handed out.
            self.reserve_sst_name_durably_for(cf_id, sst_seq, origin)?;
        }
        self.consume_sst_name(cf_id, sst_seq)?;
        Ok(sst_seq)
    }

    pub(super) fn ensure_flush_sst_identity(
        &mut self,
        identity: FlushIdentity,
    ) -> cntryl_midge_core::common::MidgeResult<(String, u64)> {
        let (cf_id, flush) = self
            .state
            .immutable_flush_by_id(identity.flush_id)
            .ok_or_else(|| {
                cntryl_midge_core::common::MidgeError::Fenced(format!(
                    "flush {} lost immutable ownership before name reservation",
                    identity.flush_id
                ))
            })?;
        if cf_id != identity.cf_id
            || flush.writer_epoch != identity.writer_epoch
            || flush.sequence != identity.sequence
        {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(
                "flush identity changed before name reservation".into(),
            ));
        }
        match (&flush.sst_name, flush.sst_seq) {
            (Some(name), Some(seq))
                if *name == cntryl_midge_core::cloud_layout::file_name(cf_id, 0, seq) =>
            {
                return Ok((name.clone(), seq));
            }
            (None, None) => {}
            _ => {
                return Err(cntryl_midge_core::common::MidgeError::Internal(
                    "flush has an inconsistent canonical SST identity".into(),
                ));
            }
        }
        if self.publication.publication_gate.is_active() {
            return Err(cntryl_midge_core::common::MidgeError::Busy(
                "SST name reservation waits for the publication owner".into(),
            ));
        }
        // Reserve while this event-loop turn owns metadata, before build can
        // overlap compute. A later publisher may park the build without a new
        // journal append or mirror. Retries retain this canonical identity.
        let origin = flush.accounting.origin;
        let sst_seq = self.reserve_flush_sst_seq_for(cf_id, origin)?;
        let sst_name = cntryl_midge_core::cloud_layout::file_name(cf_id, 0, sst_seq);
        let (_, flush) = self
            .state
            .immutable_flush_by_id_mut(identity.flush_id)
            .expect("immutable ownership is stable during the event-loop turn");
        flush.sst_name = Some(sst_name.clone());
        flush.sst_seq = Some(sst_seq);
        Ok((sst_name, sst_seq))
    }

    pub(super) fn prepare_flush_publication(
        &mut self,
        identity: FlushIdentity,
        staging_path: std::path::PathBuf,
        reservation: Option<cntryl_midge_storage::hybrid::actor::StorageReservationToken>,
        file_meta: cntryl_midge_durability::metadata::intent::FileMeta,
    ) {
        let (sst_name, sst_seq) = match self.ensure_flush_sst_identity(identity) {
            Ok(identity) => identity,
            Err(error) => {
                self.fail_flush_pipeline(identity.flush_id, reservation, &error);
                return;
            }
        };
        let build = FlushBuildOutput {
            identity,
            staging_path,
            file_meta,
            reservation,
        };
        let flush = {
            let Some((_, flush)) = self.state.immutable_flush_by_id_mut(identity.flush_id) else {
                let error = cntryl_midge_core::common::MidgeError::Fenced(format!(
                    "flush {} lost immutable ownership before publication",
                    identity.flush_id
                ));
                self.fail_flush_pipeline(identity.flush_id, reservation, &error);
                return;
            };
            flush.sst_name = Some(sst_name);
            flush.sst_seq = Some(sst_seq);
            flush.built = Some(build.clone());
            flush.phase = ImmutableFlushPhase::Built;
            flush.clone()
        };
        // Inline compatibility publication still serializes its live-file
        // mirror. Background workers publish captured cuts independently.
        if self.pipeline.inline_flush_worker && self.publication.publication_gate.is_active() {
            if let Some((_, current)) = self.state.immutable_flush_by_id_mut(identity.flush_id) {
                current.phase = ImmutableFlushPhase::Queued;
            }
            return;
        }
        if let Some((_, current)) = self.state.immutable_flush_by_id_mut(identity.flush_id) {
            current.phase = ImmutableFlushPhase::Publishing;
        }
        self.schedule_flush_publication(&flush, build);
    }

    pub(super) fn handle_flush_publish_completion(
        &mut self,
        completion: FlushPublishCompletion,
    ) -> bool {
        self.state.flush_metrics.publish_count =
            self.state.flush_metrics.publish_count.saturating_add(1);
        self.state.flush_metrics.publish_ns_total = self
            .state
            .flush_metrics
            .publish_ns_total
            .saturating_add(completion.publish_ns);
        self.state.flush_metrics.publish_ns_max = self
            .state
            .flush_metrics
            .publish_ns_max
            .max(completion.publish_ns);
        if let Err(error) = self.validate_flush_completion(completion.identity) {
            // Busy and Timeout both mean the store did not answer: authority
            // is unknown, not lost.
            if matches!(
                error,
                cntryl_midge_core::common::MidgeError::Busy(_)
                    | cntryl_midge_core::common::MidgeError::Timeout(_)
            ) && self
                .state
                .immutable_flush_by_id(completion.identity.flush_id)
                .is_some()
            {
                // Validation could not complete, but this runtime still owns
                // the flush. The worker may already have published it, so
                // retry; the worker reconciles an already-published output.
                self.fail_flush_pipeline(
                    completion.identity.flush_id,
                    completion.reservation,
                    &error,
                );
                return true;
            }
            self.state
                .finish_flush_publication_attempt(completion.identity.flush_id, true);
            self.settle_stale_publish_reservation(&completion);
            self.actors
                .flush_actor
                .finish_pipeline(completion.identity.flush_id);
            self.publication.publication_gate.release(
                &crate::runtime::event_loop::coordination::ManifestPublicationOwner::Flush {
                    flush_id: completion.identity.flush_id,
                },
            );
            self.fail_flush_waiters(
                completion.identity.cf_id,
                completion.identity.sequence,
                &error,
            );
            // A flush this runtime epoch still owns must stay schedulable:
            // nothing else leaves Publishing, so a fence that later clears
            // would strand it and stall its family. A superseded epoch is
            // left to restart recovery.
            if self
                .state
                .immutable_flush_by_id(completion.identity.flush_id)
                .is_some_and(|(_, flush)| flush.writer_epoch == self.authority.fencing.writer_epoch)
            {
                self.state
                    .mark_immutable_flush_failed(completion.identity.flush_id);
            }
            return false;
        }
        match completion.result {
            Ok(delta) => {
                let frozen = self
                    .state
                    .immutable_flush_by_id(completion.identity.flush_id)
                    .map(|(_, flush)| (flush.started_at, flush.span.clone()));
                if let Err(error) = self.commit_flush_metadata(&delta) {
                    self.state.fence_metadata_until_reloaded();
                    self.fail_flush_pipeline(
                        completion.identity.flush_id,
                        completion.reservation,
                        &error,
                    );
                    return true;
                }
                if let Some((frozen_at, span)) = frozen {
                    span.record("midge.flush.bytes", number(delta.file_meta.size_bytes));
                    span.record("midge.sst.files_written", 1_i64);
                    self.state
                        .diagnostics
                        .record(|m| m.record_flush_latency(frozen_at.elapsed()));
                    #[cfg(feature = "otel")]
                    self.state
                        .diagnostics
                        .record(|m| m.record_flush_bytes(delta.file_meta.size_bytes));
                }
                if let Err(error) = self.submit_flush_mirror(delta, completion.reservation) {
                    self.fail_flush_pipeline(
                        completion.identity.flush_id,
                        completion.reservation,
                        &error,
                    );
                    return true;
                }
                return false;
            }
            Err(error) => self.fail_flush_pipeline(
                completion.identity.flush_id,
                completion.reservation,
                &error,
            ),
        }
        true
    }

    pub(super) fn commit_flush_metadata(
        &mut self,
        delta: &FlushPublicationDelta,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.validate_flush_completion(delta.identity)?;
        let origin = self
            .state
            .immutable_flush_by_id(delta.identity.flush_id)
            .expect("validated flush immutable exists")
            .1
            .accounting
            .origin;
        self.state.record_flush_publication_intent(
            delta.identity.cf_id,
            delta.identity.sequence,
            &delta.file_meta,
        )?;
        cntryl_midge_core::failpoints::fail_point!(
            "midge::flush::after_publication_intent_before_manifest"
        );
        self.check_lease_health()?;
        let publication = FlushManifestPublication {
            origin,
            cf_id: delta.identity.cf_id,
            sequence: delta.identity.sequence,
            file_meta: &delta.file_meta,
            next_sst_seq: delta.next_sst_seq,
            require_snapshot: self.actors.cloud_coordinator.hybrid_storage.is_some(),
        };
        if self.actors.cloud_coordinator.hybrid_storage.is_some() {
            self.state
                .commit_flush_manifest_retaining_intent(publication)?;
        } else {
            self.state.commit_flush_publication_for(publication)?;
        }
        Ok(())
    }

    pub(super) fn submit_flush_mirror(
        &mut self,
        delta: FlushPublicationDelta,
        reservation: Option<cntryl_midge_storage::hybrid::actor::StorageReservationToken>,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        let deadline = self.flush_mirror_deadline(delta.identity);
        self.submit_flush_mirror_phase(
            delta,
            reservation,
            FlushMirrorPhase::ManifestPublished,
            deadline,
        )
    }

    pub(super) fn submit_flush_mirror_phase(
        &mut self,
        delta: FlushPublicationDelta,
        reservation: Option<cntryl_midge_storage::hybrid::actor::StorageReservationToken>,
        phase: FlushMirrorPhase,
        deadline: cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        {
            let Some((cf_id, flush)) = self
                .state
                .immutable_flush_by_id_mut(delta.identity.flush_id)
            else {
                return Err(cntryl_midge_core::common::MidgeError::Fenced(format!(
                    "flush {} lost immutable ownership before metadata mirror",
                    delta.identity.flush_id
                )));
            };
            if cf_id != delta.identity.cf_id
                || flush.writer_epoch != delta.identity.writer_epoch
                || flush.sequence != delta.identity.sequence
            {
                return Err(cntryl_midge_core::common::MidgeError::Fenced(
                    "flush metadata mirror identity changed".into(),
                ));
            }
            flush.mirror_phase = Some(phase);
        }
        let metadata_publication_lock = self.flush_metadata_publication_lock();
        let task = FlushMirrorTask {
            phase,
            delta,
            reservation,
            fs: Arc::clone(&self.state.fs),
            metadata_cut: None,
            storage: Arc::new(crate::runtime::actors::flush::HybridFlushStorage::new(
                self.actors.cloud_coordinator.hybrid_storage.clone(),
                self.actors.cloud_coordinator.cloud_metadata_storage.clone(),
            )),
            metadata_publication_lock,
            lease_validity: self.authority.fencing.lease_validity.clone(),
            lease_healthy: self.authority.fencing.lease_healthy.clone(),
            leader_store: self.authority.fencing.leader_store.clone(),
            leader_holder_id: self.authority.fencing.leader_holder_id.clone(),
            deadline,
        };
        self.admit_flush_mirror(task)
    }

    pub(super) fn handle_flush_mirror_completion(
        &mut self,
        completion: FlushMirrorCompletion,
    ) -> bool {
        if let Err(error) = self.validate_flush_completion(completion.delta.identity) {
            self.fail_flush_pipeline(
                completion.delta.identity.flush_id,
                completion.reservation,
                &error,
            );
            return true;
        }
        match completion.result {
            Ok(cloud_metadata_published) => {
                if cloud_metadata_published
                    && completion.phase == FlushMirrorPhase::ManifestPublished
                {
                    let result = self
                        .state
                        .clear_flush_publication_intent(&completion.delta.file_meta.name)
                        .and_then(|()| {
                            self.submit_flush_mirror_phase(
                                completion.delta.clone(),
                                completion.reservation,
                                FlushMirrorPhase::IntentCleared,
                                completion.deadline,
                            )
                        });
                    self.publication.publication_gate.release(
                        &crate::runtime::event_loop::coordination::ManifestPublicationOwner::Flush { flush_id: completion.delta.identity.flush_id });
                    if let Err(error) = result {
                        self.fail_flush_pipeline(
                            completion.delta.identity.flush_id,
                            completion.reservation,
                            &error,
                        );
                        return true;
                    }
                    return false;
                }
                self.publication.publication_gate.release(
                    &crate::runtime::event_loop::coordination::ManifestPublicationOwner::Flush {
                        flush_id: completion.delta.identity.flush_id,
                    },
                );
                self.install_flush_publication(
                    &completion.delta,
                    completion.reservation,
                    cloud_metadata_published,
                );
            }
            Err(error) => self.fail_flush_pipeline(
                completion.delta.identity.flush_id,
                completion.reservation,
                &error,
            ),
        }
        true
    }

    pub(super) fn validate_flush_completion(
        &self,
        identity: FlushIdentity,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.validate_flush_owner(identity)?;
        if let Some(store) = &self.authority.fencing.leader_store {
            store
                .validate_epoch(
                    self.authority
                        .fencing
                        .leader_holder_id
                        .as_deref()
                        .unwrap_or_default(),
                    identity.writer_epoch,
                )
                .map_err(|error| {
                    error.into_validation_error(&format!(
                        "flush {} writer validation",
                        identity.flush_id
                    ))
                })?;
        }
        self.check_lease_health()?;
        Ok(())
    }

    pub(in crate::runtime::event_loop) fn validate_flush_owner(
        &self,
        identity: FlushIdentity,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.check_lease_health()?;
        if identity.writer_epoch != self.authority.fencing.writer_epoch {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(format!(
                "flush {} epoch {} does not match runtime epoch {}",
                identity.flush_id, identity.writer_epoch, self.authority.fencing.writer_epoch
            )));
        }
        let Some((cf_id, flush)) = self.state.immutable_flush_by_id(identity.flush_id) else {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(format!(
                "flush {} is no longer owned by this runtime",
                identity.flush_id
            )));
        };
        if cf_id != identity.cf_id
            || flush.writer_epoch != identity.writer_epoch
            || flush.sequence != identity.sequence
        {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(format!(
                "flush {} completion identity is stale",
                identity.flush_id
            )));
        }
        Ok(())
    }

    pub(super) fn install_flush_publication(
        &mut self,
        delta: &FlushPublicationDelta,
        reservation: Option<cntryl_midge_storage::hybrid::actor::StorageReservationToken>,
        cloud_metadata_published: bool,
    ) {
        self.settle_installed_flush(
            delta.identity,
            &delta.file_meta.name,
            delta.file_meta.size_bytes,
            reservation,
            cloud_metadata_published,
        );
    }

    pub(super) fn settle_installed_flush(
        &mut self,
        identity: FlushIdentity,
        name: &str,
        size_bytes: u64,
        reservation: Option<cntryl_midge_storage::hybrid::actor::StorageReservationToken>,
        cloud_metadata_published: bool,
    ) {
        let Some((cf_id, flush)) = self.state.immutable_flush_by_id(identity.flush_id) else {
            if let (Some(hybrid), Some(token)) =
                (&self.actors.cloud_coordinator.hybrid_storage, reservation)
            {
                hybrid.flush_completed_with_token(token, size_bytes);
            }
            self.actors.flush_actor.finish_pipeline(identity.flush_id);
            return;
        };
        let accounting = flush.accounting;
        #[cfg(feature = "otel")]
        let flush_origin = cntryl_midge_core::telemetry::CallerSpan::from_span(flush.span.clone());
        let frozen = Arc::clone(&flush.memtable);
        let observed_attempt = self
            .state
            .finish_flush_publication_attempt(identity.flush_id, false);
        if let Some(removed_size) = self.state.complete_immutable_flush(cf_id, &frozen) {
            if let Some(started) = accounting.started {
                self.state.metadata_accounting().flush_committed(
                    accounting.origin,
                    self.state.metadata_medium(),
                    size_bytes,
                    started.elapsed(),
                );
                if self.state.manifest.is_selected() {
                    self.state
                        .metadata_accounting()
                        .selected_checkpoint_committed(
                            accounting.origin,
                            self.state.metadata_medium(),
                        );
                }
            } else {
                self.state
                    .metadata_accounting()
                    .invalidate_missing_publication_start();
            }
            if !observed_attempt {
                self.state
                    .metadata_accounting()
                    .invalidate_missing_publication_start();
            }
            self.state.total_memtable_bytes =
                self.state.total_memtable_bytes.saturating_sub(removed_size);
        } else {
            self.state
                .metadata_accounting()
                .invalidate_missing_publication_start();
        }
        if let Err(error) = self.refresh_cloud_flush_headroom() {
            tracing::warn!(%error, "flush staging headroom awaits output retirement");
        }
        if let (Some(hybrid), Some(token)) =
            (&self.actors.cloud_coordinator.hybrid_storage, reservation)
        {
            hybrid.flush_completed_with_token(token, size_bytes);
        }
        if cloud_metadata_published {
            self.evict_published_sst_cache(&[name.to_owned()]);
        }
        self.actors.flush_actor.finish_pipeline(identity.flush_id);
        self.publish_snapshot();
        self.refresh_write_stall_timing();
        self.wake_write_stall_waiters();
        self.complete_flush_waiters(cf_id);
        #[cfg(feature = "otel")]
        flush_origin.in_scope(|| self.schedule_compaction_after_flush_publication(name));
        #[cfg(not(feature = "otel"))]
        self.schedule_compaction_after_flush_publication(name);
        // The selected journal reclaims retired inputs under the same
        // authority as publication, after all readers release their cuts.
        if self.state.manifest.is_selected() {
            return;
        }
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_wal_prune");
        if cloud_metadata_published {
            self.actors
                .cloud_coordinator
                .cloud_wal
                .expedite_catalog_retirement_retry();
            self.prune_cloud_wal_segments_covered_by_manifest();
        } else {
            self.prune_local_wal_segments_covered_by_manifest();
        }
    }
}
