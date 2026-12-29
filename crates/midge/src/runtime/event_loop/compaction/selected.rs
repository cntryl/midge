//! Hold one publication turn until the journal's replacement is readable.
//! The commit retires the inputs in the catalog. Their immutable handles
//! and files remain available to snapshots that pinned the earlier cut.
use super::{
    CompactionCoordinator, CompactionPublishCompletion, CompactionPublishPhase, EventLoop,
    MidgeError, MidgeResult, OperationDeadline, PendingCompactionPublication,
};
use crate::runtime::{
    actors::compaction::publication::{CloudPublication, LocalPublication, SelectedReceipt},
    event_loop::coordination::ManifestPublicationOwner,
};
use cntryl_midge_core::common::Severity;
use cntryl_midge_durability::metadata::accounting::Origin;
use cntryl_midge_durability::selection::remote::CloudCompaction;

impl CompactionCoordinator {
    pub(super) fn submit_selected(
        event_loop: &mut EventLoop,
        mut pending: PendingCompactionPublication,
        owner: &ManifestPublicationOwner,
    ) -> MidgeResult<()> {
        pending.expected_phase = CompactionPublishPhase::SelectedCommitted;
        if event_loop.actors.compaction_actor.active_trivial_move() {
            pending.move_sources = event_loop
                .actors
                .compaction_actor
                .captured_input_metadata()
                .to_vec();
        }
        let publication = &mut event_loop.publication;
        if let Err(error) = publication.compaction_publication.install(
            &publication.publication_gate,
            owner.clone(),
            pending,
        ) {
            publication.publication_gate.release(owner);
            return Err(error);
        }
        Self::submit_publication_phase(event_loop, CompactionPublishPhase::SelectedCommitted)
    }

    pub(super) fn dispatch_selected(
        event_loop: &mut EventLoop,
        admission: OperationDeadline,
    ) -> MidgeResult<()> {
        event_loop.state.ensure_metadata_current()?;
        event_loop.check_lease_health()?;
        let pending = event_loop
            .publication
            .compaction_publication
            .get()
            .ok_or_else(|| MidgeError::Fenced("lost selected compaction owner".into()))?;
        let token = &pending.token;
        if token.is_promotion() == pending.move_sources.is_empty() {
            return Err(MidgeError::Fenced(
                "inconsistent compaction promotion".into(),
            ));
        }
        let state = &event_loop.state;
        let owner = state.wal.cloud_owner();
        let database = if owner.is_some() {
            state.cloud_selection()?.root().database
        } else {
            state.local_selection()?.root().database
        };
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
                    || id.database != database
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
        let deadline = OperationDeadline::from_budget(timeout.min(admission.remaining()));
        let worker = &mut event_loop.actors.compaction_publish_actor;
        if let Some(owner) = owner {
            let memory = state
                .memory
                .clone()
                .ok_or_else(|| MidgeError::Fenced("missing cloud compaction budget".into()))?;
            worker.submit_cloud(CloudPublication {
                token: token.clone(),
                handle: owner.compaction_handle(),
                promotion_source: token
                    .is_promotion()
                    .then(|| state.manifest.read_view_for(token.cf_id)),
                scratch: pending
                    .outputs
                    .first()
                    .and_then(|output| output.scratch.clone()),
                task: CloudCompaction {
                    installed: state.cloud_selection()?.clone(),
                    fs: state.fs.clone(),
                    family: token.cf_id,
                    inputs: token.input_ssts.clone(),
                    level: token.target_level,
                    promote: token.is_promotion(),
                    outputs,
                },
                memory,
                deadline,
            })
        } else {
            worker.submit_local(LocalPublication {
                token: token.clone(),
                installed: state.local_selection()?.clone(),
                catalog: state.wal.local_catalog()?.with_accounting(
                    state.metadata_accounting(),
                    Origin::CompactionBeforeGc,
                    state.metadata_medium(),
                ),
                outputs,
                deadline,
            })
        }
    }

    pub(super) fn finish_selected(
        event_loop: &mut EventLoop,
        pending: &PendingCompactionPublication,
        completion: CompactionPublishCompletion,
    ) {
        let result = completion.result.and_then(|()| {
            Self::install_selected(event_loop, pending, completion.selected).map_err(|error| {
                MidgeError::OutcomeUnknown(format!(
                    "compaction committed but its read view could not be installed: {error}"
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
        cntryl_midge_core::failpoints::fail_point!(
            "midge::compaction::inject_failure_after_manifest_batch",
            |_| Self::finish_failed_publication(
                event_loop,
                &MidgeError::NoSpace("compaction acknowledgement failed".into())
            )
        );
        event_loop
            .state
            .metadata_accounting()
            .selected_checkpoint_committed(
                Origin::CompactionBeforeGc,
                event_loop.state.metadata_medium(),
            );
        cntryl_midge_core::failpoints::fail_point!("slice6::after_manifest_persist_before_sst_gc");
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
        receipt: Option<SelectedReceipt>,
    ) -> MidgeResult<()> {
        event_loop.check_lease_health()?;
        event_loop.state.ensure_metadata_current()?;
        let selected =
            receipt.ok_or_else(|| MidgeError::Fenced("missing compaction receipt".into()))?;
        let token = &pending.token;
        let (epoch, catalog) = match &selected {
            SelectedReceipt::Local(cut) => (cut.root().epoch, cut.catalog()),
            SelectedReceipt::Cloud(view) if view.family() == token.cf_id => {
                (view.selected().root().epoch, view.selected().catalog())
            }
            SelectedReceipt::Cloud(_) => {
                return Err(MidgeError::Fenced("foreign compaction view".into()))
            }
        };
        if token.writer_epoch != event_loop.authority.fencing.writer_epoch
            || epoch != token.writer_epoch
            || pending.outputs.iter().any(|output| {
                !catalog.tables().any(|(level, table)| {
                    level == token.target_level
                        && output.local.as_ref().is_some_and(|proof| match &selected {
                            SelectedReceipt::Local(_) => proof == table,
                            SelectedReceipt::Cloud(_) => proof.same_content(table),
                        })
                })
            })
        {
            return Err(MidgeError::Fenced("unexpected compaction receipt".into()));
        }
        match selected {
            SelectedReceipt::Local(cut) => {
                let budget = event_loop.state.local_view_budget()?;
                event_loop.state.install_local_views(cut, &budget)
            }
            SelectedReceipt::Cloud(view) => event_loop.state.install_cloud_view(view),
        }
    }
}
