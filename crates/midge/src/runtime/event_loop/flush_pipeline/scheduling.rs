use super::{Arc, EventLoop, FlushIdentity, FlushWorkerResult, Origin};
use crate::runtime::event_loop::coordination::{ManifestPublicationOwner, PublicationTurn};
use cntryl_midge_core::common::{ResourceLimitReason, WriteStallReason};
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
        if self.state.wal.cloud_owner().is_some() {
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
            return Err(cntryl_midge_core::common::MidgeError::from(
                cntryl_midge_core::common::WriteStall::new(
                    WriteStallReason::MemtableMemory,
                    format!("immutable memtable queue is full for column family {cf_id}"),
                )
                .with_family(cf_id),
            ));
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
                cntryl_midge_core::common::MidgeError::resource_limit(
                    ResourceLimitReason::Exhausted,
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
            || self.wal_group_in_flight()
            || self.publication.verification_barrier.is_active()
            || self.state.ensure_metadata_current().is_err()
            || (!allow_during_shutdown && self.routing.pending_msg.is_some())
    }

    /// Whether this queued flush can use a worker now. The scheduler, the run
    /// loop and the idle timer all ask here, so none of them counts a flush
    /// that has to wait as due work.
    pub(in crate::runtime::event_loop) fn flush_can_start_or_resume(
        &self,
        cf: u32,
        id: u64,
    ) -> bool {
        // An awaited local build writes a private candidate. It can overlap
        // compaction, but neither its publication nor a cloud task can do so.
        // Apply this check to idle wakeups as well as worker submission.
        let gate = &self.publication.publication_gate;
        // A flush that sealed its WAL already holds the turn.
        let owner = ManifestPublicationOwner::Flush { flush_id: id };
        if gate.is_active() && !gate.is_owned_by(&owner) {
            let can_build = gate.owned_by_compaction()
                && self.state.wal.cloud_owner().is_none()
                && self.publication.flush_barrier_waiters.contains_key(&cf)
                && self
                    .state
                    .immutable_flush_by_id(id)
                    .is_some_and(|(_, flush)| flush.local_output.is_none());
            if !can_build {
                return false;
            }
        }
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
        // A built local flush publishes behind the WAL work in flight. Its
        // receipt wakes the loop, which then finds this flush due.
        if !self.shutdown.shutting_down
            && self.buffered_sync_in_flight()
            && self
                .state
                .immutable_flush_by_id(id)
                .is_some_and(|(_, flush)| flush.local_output.is_some())
        {
            return false;
        }
        self.actors.flush_actor.can_start_or_resume(cf, id)
    }

    pub(super) fn schedule_next_flush_worker_with_shutdown(&mut self, allow_during_shutdown: bool) {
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
        let draining_local = allow_during_shutdown && self.state.wal.cloud_owner().is_none();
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
        let Some(flush) = self.state.begin_immutable_flush(cf_id, flush_id) else {
            return;
        };
        let identity = FlushIdentity {
            flush_id: flush.flush_id,
            writer_epoch: flush.writer_epoch,
            cf_id,
            sequence: flush.sequence,
        };
        if flush.failures > 0 {
            let metrics = &mut self.state.flush_metrics;
            metrics.retries_total = metrics.retries_total.saturating_add(1);
        }
        if let Err(error) = self.submit_selected_flush(identity, &flush) {
            self.fail_flush_pipeline(flush.flush_id, &error);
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
        let owner = ManifestPublicationOwner::Flush {
            flush_id: identity.flush_id,
        };
        let local_turn = !matches!(&result, FlushWorkerResult::LocalBuilt(_));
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
        };
        if local_turn {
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
}
