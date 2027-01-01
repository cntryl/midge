//! The selected journal orders flush publication with WAL sync and DDL.
//! Keep the old view and the immutable until the replacement is readable.
use super::{Arc, EventLoop, FlushIdentity, ImmutableFlush};
use crate::runtime::{
    actors::flush::{
        CloudFlushCompletion, CloudFlushReceipt, CloudFlushTask, LocalBuildCompletion,
        LocalBuildTask, LocalFlushCompletion, LocalFlushReceipt, LocalFlushTask,
    },
    event_loop::coordination::{ManifestPublicationOwner, PublicationTurn},
};
use cntryl_midge_core::common::WriteStallReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult, Severity};
use cntryl_midge_durability::selection::{remote::CloudFlush, table::TableId};

enum FlushSelection {
    Local(LocalFlushReceipt),
    Cloud(CloudFlushReceipt),
}

impl EventLoop {
    /// Called only after local WAL sync and flush worker shutdown. The
    /// journal checks the candidate digest, current lease and all selected
    /// references before removal. Leave uncertain or unlogged data alone.
    pub(in crate::runtime::event_loop) fn discard_unpublished_local_flushes(&self) {
        let Ok(catalog) = self.state.wal.local_catalog() else {
            return;
        };
        if self.state.ensure_metadata_current().is_err() {
            return;
        }
        let deadline =
            cntryl_midge_core::OperationDeadline::from_budget(self.pipeline.storage_io_timeout);
        for (&id, family) in &self.state.column_families {
            for flush in &family.immutable_flushes {
                let Some(output) = &flush.local_output else {
                    continue;
                };
                if deadline.is_expired()
                    || flush.writer_epoch != self.state.writer_epoch
                    || self.state.wal.frontiers.local_durable() < flush.sequence
                    || self
                        .state
                        .family_awaits_flush_for_durability(id, flush.sequence)
                {
                    continue;
                }
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::flush_worker::before_discard_unpublished"
                );
                if let Err(error) = catalog.discard_candidate(output.table(), deadline.remaining())
                {
                    tracing::warn!(%error, "retaining unpublished flush output");
                }
            }
        }
    }

    pub(super) fn await_flush_coverage(&mut self, flush_id: u64) -> bool {
        if self.state.wal.cloud_owner().is_none() {
            return self.await_local_seal(flush_id);
        }
        if self.state.wal.pending_writes == 0
            || self
                .state
                .immutable_flush_by_id(flush_id)
                .is_none_or(|(_, flush)| flush.sequence <= self.state.wal.frontiers.cloud_durable())
        {
            return false;
        }
        let deadline = self.event_loop_cloud_deadline();
        match self.start_cloud_seal_within(&deadline) {
            Ok(true) => {}
            Ok(false) => self.fail_flush_pipeline(
                flush_id,
                &MidgeError::write_stall(
                    WriteStallReason::CloudWal,
                    "cloud flush awaits WAL coverage".into(),
                ),
            ),
            Err(error) => self.fail_flush_pipeline(flush_id, &error),
        }
        true
    }

    /// Seal the WAL of a built local flush before it takes the publication
    /// turn. The journal handles nothing but appends beside a seal, so a flush
    /// submitted now would hold up every later commit. Rows above this cut
    /// stay in the open segment, or steady commits would ask for another seal
    /// each time. A full history leaves the segment open: only a flush can
    /// make room for it. The flush takes the publication turn first, so that a
    /// ready compaction cannot publish ahead of its waiters during the seal.
    fn await_local_seal(&mut self, flush_id: u64) -> bool {
        let Some(sequence) = self
            .state
            .immutable_flush_by_id(flush_id)
            .filter(|(_, flush)| flush.local_output.is_some())
            .map(|(_, flush)| flush.sequence)
        else {
            return false;
        };
        let unsealed = self
            .actors
            .wal_actor
            .open_tail()
            .first_seq
            .is_some_and(|first| first <= sequence);
        if !unsealed || self.actors.wal_actor.history_pressure().full {
            return false;
        }
        let owner = ManifestPublicationOwner::Flush { flush_id };
        if self.publication.publication_gate.resume(&owner) == PublicationTurn::Deferred {
            return true;
        }
        let started = self.start_buffered_seal(flush_id).and_then(|()| {
            // The shutdown drain has no later receipt to wake it.
            if self.shutdown.shutting_down {
                self.settle_buffered_sync()?;
            }
            Ok(())
        });
        match started {
            Ok(()) => self.buffered_sync_in_flight(),
            Err(error) => {
                self.fail_flush_pipeline(flush_id, &error);
                true
            }
        }
    }

    pub(super) fn submit_selected_flush(
        &mut self,
        identity: FlushIdentity,
        flush: &ImmutableFlush,
    ) -> MidgeResult<()> {
        self.validate_flush_completion(identity)?;
        if identity.sequence > self.state.applied_sequence {
            return Err(MidgeError::Fenced(
                "invalid selected flush authority".into(),
            ));
        }
        // A local candidate is an independent immutable file. Acquire the
        // shared publication turn only after the worker has verified it.
        if self.state.wal.cloud_owner().is_none() && flush.local_output.is_none() {
            return self.actors.flush_actor.submit_local_build(LocalBuildTask {
                identity,
                builds: self.state.flush_metrics.builds.clone(),
                memtable: flush.memtable.clone(),
                installed: Arc::clone(self.state.local_selection()?),
                page_bytes: crate::config::SST_BLOCK_SIZE,
                compression: self.pipeline.compression.clone(),
                limiter: self.state.write_pressure.admission.limiter(),
            });
        }
        let owner = ManifestPublicationOwner::Flush {
            flush_id: identity.flush_id,
        };
        if self.publication.publication_gate.resume(&owner) == PublicationTurn::Deferred {
            return Err(MidgeError::Busy("selected publication in progress".into()));
        }
        let started = std::time::Instant::now();
        if let Some(owner) = self.state.wal.cloud_owner() {
            let memory = self
                .state
                .memory
                .clone()
                .ok_or_else(|| MidgeError::Fenced("missing cloud flush budget".into()))?;
            self.actors.flush_actor.submit_cloud(CloudFlushTask {
                identity,
                builds: self.state.flush_metrics.builds.clone(),
                handle: owner.flush_handle(),
                memory,
                previous: self.state.manifest.read_view_for(identity.cf_id),
                timeout: self.pipeline.storage_io_timeout,
                publish_budget: Some(self.pipeline.storage_io_timeout),
                flush: CloudFlush {
                    installed: self.state.cloud_selection()?.clone(),
                    fs: self.state.fs.clone(),
                    family: identity.cf_id,
                    through: identity.sequence,
                    memtable: flush.memtable.clone(),
                    page_bytes: crate::config::SST_BLOCK_SIZE,
                    compression: self.pipeline.compression.clone(),
                },
            })?;
        } else {
            self.submit_local_flush(identity, flush)?;
        }
        self.state
            .accept_flush_publication_attempt(identity.flush_id, started);
        Ok(())
    }

    fn submit_local_flush(
        &mut self,
        identity: FlushIdentity,
        flush: &ImmutableFlush,
    ) -> MidgeResult<()> {
        if !self.state.local_selection()?.belongs_to(&self.state.fs) {
            return Err(MidgeError::Fenced("foreign local flush authority".into()));
        }
        // `await_local_seal` sealed this cut. Select rows that a full history
        // kept in the open segment, so the catalog can prove the frozen source.
        // Later appends stay independent.
        if self.state.wal.pending_writes != 0
            && self.state.wal.frontiers.local_durable() < identity.sequence
        {
            self.sync_current_wal()?;
        }
        let task = LocalFlushTask {
            identity,
            table: flush
                .local_output
                .clone()
                .ok_or_else(|| MidgeError::Fenced("missing verified flush candidate".into()))?,
            catalog: self.state.wal.local_catalog()?.with_accounting(
                self.state.metadata_accounting(),
                flush.accounting.origin,
                self.state.metadata_medium(),
            ),
            installed: Arc::clone(self.state.local_selection()?),
            timeout: self.pipeline.storage_io_timeout,
        };
        self.actors.flush_actor.submit_local(task)
    }

    fn install_selected_flush(
        &mut self,
        identity: FlushIdentity,
        selected: FlushSelection,
    ) -> MidgeResult<TableId> {
        self.validate_flush_completion(identity)?;
        let (catalog, outputs) = match &selected {
            FlushSelection::Local(receipt) => (receipt.selection.catalog(), vec![receipt.table]),
            FlushSelection::Cloud(receipt) => {
                (receipt.selected().catalog(), receipt.tables().to_vec())
            }
        };
        let output = *outputs
            .last()
            .ok_or_else(|| MidgeError::Fenced("flush without an output".into()))?;
        if output.family != identity.cf_id
            || catalog.family_frontier(identity.cf_id)? != identity.sequence
        {
            return Err(MidgeError::Fenced(
                "unexpected selected flush frontier".into(),
            ));
        }
        let selected_bytes = catalog
            .tables()
            .find(|(level, table)| *level == 0 && table.id() == output)
            .ok_or_else(|| MidgeError::Fenced("unselected flush output".into()))?
            .1
            .length();
        let bytes = match selected {
            FlushSelection::Local(receipt) => {
                self.settle_buffered_seal()?;
                let budget = self.state.published_view_budget()?;
                self.state
                    .install_local_publication(receipt.selection, &budget, &receipt.pins)?;
                selected_bytes
            }
            FlushSelection::Cloud(receipt) => {
                let retired = receipt.selected().root().retired
                    > self.state.cloud_selection()?.root().retired;
                let bytes = receipt.output_bytes;
                self.state.install_cloud_view(receipt.view)?;
                if retired {
                    cntryl_midge_core::failpoints::fail_point!(
                        "midge::cloud::after_selected_wal_retirement"
                    );
                }
                bytes
            }
        };
        self.record_published_flush(identity.flush_id, bytes);
        let names: Vec<String> = outputs.iter().map(|table| table.name()).collect();
        self.settle_installed_flush(identity, &names, bytes);
        Ok(output)
    }

    pub(super) fn handle_local_build(&mut self, completion: LocalBuildCompletion) -> bool {
        let identity = completion.identity;
        let staged = completion.result.and_then(|table| {
            self.validate_flush_owner(identity)?;
            let (_, flush) = self
                .state
                .immutable_flush_by_id_mut(identity.flush_id)
                .ok_or_else(|| MidgeError::Fenced("missing immutable flush owner".into()))?;
            if table.table().id().family != identity.cf_id
                || !Arc::ptr_eq(table.source(), &flush.memtable)
                || flush.local_output.is_some()
            {
                return Err(MidgeError::Fenced("stale local flush candidate".into()));
            }
            flush.local_output = Some(table);
            flush.phase = crate::runtime::state::ImmutableFlushPhase::Queued;
            Ok(())
        });
        if let Err(error) = staged {
            self.fail_flush_pipeline(identity.flush_id, &error);
            return false;
        }
        true
    }

    pub(super) fn handle_local_flush(
        &mut self,
        completion: LocalFlushCompletion,
    ) -> Option<TableId> {
        self.finish_selected_flush(
            completion.identity,
            completion.publish_ns,
            completion.result.map(FlushSelection::Local),
        )
    }

    pub(super) fn handle_cloud_flush(
        &mut self,
        completion: CloudFlushCompletion,
    ) -> Option<TableId> {
        self.finish_selected_flush(
            completion.identity,
            completion.publish_ns,
            completion.result.map(FlushSelection::Cloud),
        )
    }

    fn finish_selected_flush(
        &mut self,
        identity: FlushIdentity,
        publish_ns: Option<u64>,
        result: MidgeResult<FlushSelection>,
    ) -> Option<TableId> {
        if let Some(elapsed) = publish_ns {
            self.state.flush_metrics.record_publish(elapsed);
        }
        let result = result.and_then(|selected| {
            self.install_selected_flush(identity, selected)
                .map_err(|error| {
                    MidgeError::OutcomeUnknown(format!(
                        "flush committed but could not install its read view: {error}"
                    ))
                })
        });
        result
            .inspect_err(|error| {
                if matches!(
                    error.severity(),
                    Severity::OutcomeUnknown | Severity::Fatal | Severity::Fenced
                ) {
                    self.state.fence_metadata_until_reopen();
                }
                self.fail_flush_pipeline(identity.flush_id, error);
            })
            .ok()
    }
}
