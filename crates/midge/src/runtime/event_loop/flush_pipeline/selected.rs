//! The selected journal orders flush publication with WAL sync and DDL.
//! Keep the old view and the immutable until the replacement is readable.
use super::{Arc, EventLoop, FlushIdentity, ImmutableFlush};
use crate::runtime::{
    actors::flush::{
        CloudFlushCompletion, CloudFlushReceipt, CloudFlushTask, LocalFlushCompletion,
        LocalFlushTask,
    },
    event_loop::coordination::ManifestPublicationOwner,
};
use cntryl_midge_core::common::{MidgeError, MidgeResult, Severity};
use cntryl_midge_durability::selection::{
    local::LocalSelection, remote::CloudFlush, table::TableId,
};

enum FlushSelection {
    Local(Arc<LocalSelection>, TableId),
    Cloud(CloudFlushReceipt),
}

impl EventLoop {
    pub(super) fn await_flush_coverage(&mut self, flush_id: u64) -> bool {
        if self.state.wal.cloud_owner().is_none()
            || self.state.wal.pending_writes == 0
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
                None,
                &MidgeError::WriteStall("cloud flush awaits WAL coverage".into()),
            ),
            Err(error) => self.fail_flush_pipeline(flush_id, None, &error),
        }
        true
    }

    pub(super) fn submit_selected_flush(
        &mut self,
        identity: FlushIdentity,
        flush: &ImmutableFlush,
    ) -> MidgeResult<()> {
        self.validate_flush_completion(identity)?;
        if self.actors.cloud_coordinator.hybrid_storage.is_some()
            || identity.sequence > self.state.applied_sequence
        {
            return Err(MidgeError::Fenced(
                "invalid selected flush authority".into(),
            ));
        }
        let owner = ManifestPublicationOwner::Flush {
            flush_id: identity.flush_id,
        };
        if !self.publication.publication_gate.try_acquire(owner) {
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
                handle: owner
                    .flush_handle()
                    .with_storage(self.actors.wal_actor.storage_budget().cloned()),
                memory,
                timeout: self.pipeline.storage_io_timeout,
                flush: CloudFlush {
                    installed: self.state.cloud_selection()?.clone(),
                    fs: self.state.fs.clone(),
                    family: identity.cf_id,
                    through: identity.sequence,
                    memtable: flush.memtable.clone(),
                    page_bytes: 32 * 1024,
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
        // Select earlier buffered rows through the normal coordinator so the
        // catalog can prove the frozen source. Later appends stay independent.
        if self.state.wal.pending_writes != 0 {
            self.sync_current_wal()?;
        }
        // Seal this cut through the same transition as an ordinary rotation.
        // A different family may still need the segment after the flush.
        if self.actors.wal_actor.open_tail().record_count != 0 {
            self.rotate_local_wal_transition()?;
        }
        let task = LocalFlushTask {
            identity,
            memtable: flush.memtable.clone(),
            catalog: self.state.wal.local_catalog()?.with_accounting(
                self.state.metadata_accounting(),
                flush.accounting.origin,
                self.state.metadata_medium(),
            ),
            installed: Arc::clone(self.state.local_selection()?),
            page_bytes: 32 * 1024,
            compression: self.pipeline.compression.clone(),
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
        let (catalog, output) = match &selected {
            FlushSelection::Local(cut, id) => (cut.catalog(), *id),
            FlushSelection::Cloud(receipt) => (receipt.selected().catalog(), receipt.table_id()),
        };
        if output.family != identity.cf_id
            || catalog.family_frontier(identity.cf_id)? != identity.sequence
        {
            return Err(MidgeError::Fenced(
                "unexpected selected flush frontier".into(),
            ));
        }
        let bytes = catalog
            .tables()
            .find(|(level, table)| *level == 0 && table.id() == output)
            .ok_or_else(|| MidgeError::Fenced("unselected flush output".into()))?
            .1
            .length();
        match selected {
            FlushSelection::Local(cut, _) => {
                let budget = self.state.local_view_budget()?;
                self.state.install_local_views(cut, &budget)?;
            }
            FlushSelection::Cloud(receipt) => {
                let retired = receipt.selected().root().retired
                    > self.state.cloud_selection()?.root().retired;
                self.state.install_cloud_view(receipt.view)?;
                if retired {
                    cntryl_midge_core::failpoints::fail_point!(
                        "midge::cloud::after_selected_wal_retirement"
                    );
                }
            }
        }
        self.settle_installed_flush(identity, &output.name(), bytes, None, false);
        Ok(output)
    }

    pub(super) fn handle_local_flush(
        &mut self,
        completion: LocalFlushCompletion,
    ) -> Option<TableId> {
        self.finish_selected_flush(
            completion.identity,
            completion
                .result
                .map(|(cut, id)| FlushSelection::Local(cut, id)),
        )
    }

    pub(super) fn handle_cloud_flush(
        &mut self,
        completion: CloudFlushCompletion,
    ) -> Option<TableId> {
        self.finish_selected_flush(
            completion.identity,
            completion.result.map(FlushSelection::Cloud),
        )
    }

    fn finish_selected_flush(
        &mut self,
        identity: FlushIdentity,
        result: MidgeResult<FlushSelection>,
    ) -> Option<TableId> {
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
                    self.state.fence_metadata_until_reloaded();
                }
                self.fail_flush_pipeline(identity.flush_id, None, error);
            })
            .ok()
    }
}
