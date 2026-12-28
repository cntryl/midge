//! Hold one publication turn until the journal's replacement is readable.
//! The commit retires the inputs in the catalog. Their immutable handles
//! and files remain available to snapshots that pinned the earlier cut.
use super::{
    CompactionCoordinator, CompactionPublishCompletion, CompactionPublishPhase, EventLoop,
    MidgeError, MidgeResult, OperationDeadline, PendingCompactionPublication,
};
use crate::runtime::{
    actors::compaction::publication::LocalPublication,
    event_loop::coordination::ManifestPublicationOwner,
};
use cntryl_midge_core::common::Severity;
use cntryl_midge_durability::selection::local::LocalSelection;
use std::sync::Arc;

impl CompactionCoordinator {
    pub(super) fn submit_selected(
        event_loop: &mut EventLoop,
        mut pending: PendingCompactionPublication,
        owner: &ManifestPublicationOwner,
    ) -> MidgeResult<()> {
        pending.expected_phase = CompactionPublishPhase::LocalCommitted;
        pending.token.attempt = 1;
        let publication = &mut event_loop.publication;
        if let Err(error) = publication.compaction_publication.install(
            &publication.publication_gate,
            owner.clone(),
            pending,
        ) {
            publication.publication_gate.release(owner);
            return Err(error);
        }
        event_loop.state.ensure_metadata_current()?;
        event_loop.check_lease_health()?;
        let pending = event_loop
            .publication
            .compaction_publication
            .get()
            .ok_or_else(|| MidgeError::Fenced("lost selected compaction owner".into()))?;
        let token = &pending.token;
        let installed = event_loop.state.local_selection()?;
        let outputs = pending
            .outputs
            .iter()
            .map(|output| {
                let table = output
                    .local
                    .as_ref()
                    .ok_or_else(|| MidgeError::Fenced("missing V6 compaction proof".into()))?;
                let id = table.id();
                if output.proof.is_some()
                    || id.database != installed.root().database
                    || id.family != token.cf_id
                    || id.name() != output.metadata.name
                    || table.length() != output.metadata.size_bytes
                {
                    return Err(MidgeError::Fenced("foreign V6 compaction proof".into()));
                }
                Ok(table.clone())
            })
            .collect::<MidgeResult<Vec<_>>>()?;
        let timeout = event_loop.pipeline.storage_io_timeout;
        let deadline = OperationDeadline::from_budget(
            pending
                .manual_deadline
                .map_or(timeout, |limit| timeout.min(limit.remaining())),
        );
        event_loop
            .actors
            .compaction_publish_actor
            .submit_local(LocalPublication {
                token: token.clone(),
                installed: installed.clone(),
                catalog: event_loop.state.wal.local_catalog()?.clone(),
                outputs,
                deadline,
            })
    }

    pub(super) fn finish_selected(
        event_loop: &mut EventLoop,
        pending: &PendingCompactionPublication,
        completion: CompactionPublishCompletion,
    ) {
        let result = completion.result.and_then(|()| {
            Self::install_selected(event_loop, pending, completion.local).map_err(|error| {
                MidgeError::OutcomeUnknown(format!(
                    "local compaction committed but its read view could not be installed: {error}"
                ))
            })
        });
        if let Err(error) = result {
            if matches!(
                error.severity(),
                Severity::OutcomeUnknown | Severity::Fenced | Severity::Fatal
            ) {
                event_loop.state.fence_metadata_until_reloaded();
                event_loop.authority.compaction_fence.degrade();
            }
            Self::finish_failed_publication(event_loop, &error);
            return;
        }
        event_loop.actors.compaction_actor.finish_publication(
            &mut event_loop.state,
            &pending.token.input_ssts,
            &pending.token.output_ssts,
        );
        Self::finish_successful_publication(event_loop, pending);
    }

    fn install_selected(
        event_loop: &mut EventLoop,
        pending: &PendingCompactionPublication,
        receipt: Option<Arc<LocalSelection>>,
    ) -> MidgeResult<()> {
        event_loop.check_lease_health()?;
        event_loop.state.ensure_metadata_current()?;
        let selected =
            receipt.ok_or_else(|| MidgeError::Fenced("missing compaction receipt".into()))?;
        let token = &pending.token;
        let catalog = selected.catalog();
        if token.writer_epoch != event_loop.authority.fencing.writer_epoch
            || selected.root().epoch != token.writer_epoch
            || pending.outputs.iter().any(|output| {
                !catalog.tables().any(|(level, table)| {
                    level == token.target_level && Some(table) == output.local.as_ref()
                })
            })
        {
            return Err(MidgeError::Fenced("unexpected compaction receipt".into()));
        }
        let budget = event_loop.state.local_view_budget()?;
        event_loop.state.install_local_views(selected, &budget)
    }
}
