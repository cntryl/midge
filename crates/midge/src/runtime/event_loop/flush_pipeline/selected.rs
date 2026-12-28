//! The selected journal orders flush publication with WAL sync and DDL.
//! Keep the old view and the immutable until the replacement is readable.
use super::{Arc, EventLoop, FlushIdentity, ImmutableFlush};
use crate::runtime::{
    actors::flush::{LocalFlushCompletion, LocalFlushTask},
    event_loop::coordination::ManifestPublicationOwner,
};
use cntryl_midge_core::common::{MidgeError, MidgeResult, Severity};
use cntryl_midge_durability::selection::{local::LocalSelection, table::TableId};

impl EventLoop {
    pub(super) fn submit_local_flush(
        &mut self,
        identity: FlushIdentity,
        flush: &ImmutableFlush,
    ) -> MidgeResult<()> {
        self.validate_flush_completion(identity)?;
        if self.actors.cloud_coordinator.hybrid_storage.is_some()
            || !self.state.local_selection()?.belongs_to(&self.state.fs)
            || identity.sequence > self.state.applied_sequence
        {
            return Err(MidgeError::Fenced("invalid local flush authority".into()));
        }
        // Select earlier buffered rows through the normal coordinator so the
        // catalog can prove the frozen source. Later appends stay independent.
        if self.state.wal.pending_writes != 0 {
            self.sync_current_wal()?;
        }
        let task = LocalFlushTask {
            identity,
            memtable: flush.memtable.clone(),
            catalog: self.state.wal.local_catalog()?.clone(),
            installed: Arc::clone(self.state.local_selection()?),
            page_bytes: 32 * 1024,
            compression: self.pipeline.compression.clone(),
            timeout: self.pipeline.storage_io_timeout,
        };
        let owner = ManifestPublicationOwner::Flush {
            flush_id: identity.flush_id,
        };
        if !self.publication.publication_gate.try_acquire(owner) {
            return Err(MidgeError::Busy("local publication in progress".into()));
        }
        let started = std::time::Instant::now();
        self.actors.flush_actor.submit_local(task)?;
        self.state
            .accept_flush_publication_attempt(identity.flush_id, started);
        Ok(())
    }

    fn install_selected_flush(
        &mut self,
        identity: FlushIdentity,
        selected: Arc<LocalSelection>,
        output: TableId,
    ) -> MidgeResult<()> {
        self.validate_flush_completion(identity)?;
        let catalog = selected.catalog();
        if output.family != identity.cf_id
            || catalog.family_frontier(identity.cf_id)? != identity.sequence
        {
            return Err(MidgeError::Fenced("unexpected local flush frontier".into()));
        }
        let bytes = catalog
            .tables()
            .find(|(level, table)| *level == 0 && table.id() == output)
            .ok_or_else(|| MidgeError::Fenced("unselected flush output".into()))?
            .1
            .length();
        let budget = self.state.local_view_budget()?;
        self.state.install_local_views(selected, &budget)?;
        self.settle_installed_flush(identity, &output.name(), bytes, None, false);
        Ok(())
    }

    pub(super) fn handle_local_flush(
        &mut self,
        completion: LocalFlushCompletion,
    ) -> Option<TableId> {
        let identity = completion.identity;
        let result = completion.result.and_then(|(selected, output)| {
            self.install_selected_flush(identity, selected, output)
                .map(|()| output)
                .map_err(|error| {
                    MidgeError::OutcomeUnknown(format!(
                        "local flush committed but could not install its read view: {error}"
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
