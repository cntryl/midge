//! A family edit owns the head of the bounded WAL pipeline. Earlier writes
//! drain through normal seal receipts, later mutations wait for the new view.
use super::{EventLoop, MidgeError, MidgeResult};
use crate::runtime::{
    ddl,
    event_loop::{manifest::ManifestCoordinator, HandleOutcome},
    RuntimeResponse,
};
use cntryl_midge_core::common::{OperationDeadline, Severity};
use cntryl_midge_durability::{
    metadata::ManifestEdit,
    selection::{
        remote::{CloudSelection, FamilyChange, FamilyEdit},
        Identity,
    },
};
use crossbeam::channel::{Receiver, TryRecvError};
use std::sync::Arc;

pub(super) struct PendingFamily {
    request_id: u64,
    edit: ManifestEdit,
    publication: Identity,
    pub(super) deadline: OperationDeadline,
    pub(super) receipt: Option<Receiver<MidgeResult<Arc<CloudSelection>>>>,
}

impl EventLoop {
    pub(in crate::runtime::event_loop) fn create_cloud_family(
        &mut self,
        request_id: u64,
        name: &str,
    ) -> HandleOutcome {
        if let Some(existing) = self.state.manifest.get_column_family_by_name(name) {
            let cf_id = existing.id;
            let response = self.check_lease_health().map_or_else(
                |error| RuntimeResponse::Error { request_id, error },
                |()| RuntimeResponse::ColumnFamilyCreated { request_id, cf_id },
            );
            self.respond(request_id, response);
            return HandleOutcome::Continue;
        }
        let edit = ddl::create_edit(&self.state, name);
        self.start_cloud_family(request_id, edit)
    }

    pub(in crate::runtime::event_loop) fn start_cloud_family(
        &mut self,
        request_id: u64,
        edit: MidgeResult<ManifestEdit>,
    ) -> HandleOutcome {
        match edit {
            Ok(edit) => {
                self.pipeline.wal_commits.family = Some(Box::new(PendingFamily {
                    request_id,
                    edit,
                    publication: *uuid::Uuid::new_v4().as_bytes(),
                    deadline: self.registered_request_deadline(request_id),
                    receipt: None,
                }));
                self.progress_cloud_family();
            }
            Err(error) => self.respond(request_id, RuntimeResponse::Error { request_id, error }),
        }
        HandleOutcome::Continue
    }

    pub(super) fn progress_cloud_family(&mut self) {
        // Temporarily remove the admission gate. The ack and any following
        // seal need a ready WAL transition, with no nested message dispatch.
        let Some(mut pending) = self.pipeline.wal_commits.family.take() else {
            return;
        };
        let request_id = pending.request_id;
        let result = if let Some(receipt) = &pending.receipt {
            match receipt.try_recv() {
                Ok(result) => {
                    result.and_then(|selection| self.install_family_receipt(&pending, selection))
                }
                Err(TryRecvError::Empty) => {
                    self.pipeline.wal_commits.family = Some(pending);
                    return;
                }
                Err(TryRecvError::Disconnected) => Err(MidgeError::OutcomeUnknown(
                    "cloud family receipt lost".into(),
                )),
            }
        } else {
            match self.submit_drained_family(&mut pending) {
                Ok(()) => {
                    self.pipeline.wal_commits.family = Some(pending);
                    return;
                }
                Err(error) => Err(error),
            }
        };
        let response = result.unwrap_or_else(|error| {
            if pending.receipt.is_some()
                && matches!(
                    error.severity(),
                    Severity::Fenced | Severity::OutcomeUnknown | Severity::Fatal
                )
            {
                self.state.fence_metadata_until_reopen();
                self.authority.fencing.ddl_authority_ambiguous = true;
                self.fence_wal_transition(&error, None);
            }
            RuntimeResponse::Error { request_id, error }
        });
        self.respond(request_id, response);
    }

    fn submit_drained_family(&mut self, pending: &mut PendingFamily) -> MidgeResult<()> {
        if pending.deadline.is_expired() {
            return Err(MidgeError::Timeout("cloud family admission expired".into()));
        }
        if self.pipeline.pending_cloud_seal.is_some() {
            return Ok(());
        }
        self.progress_selected_publication();
        if self
            .state
            .wal
            .cloud_owner()
            .is_some_and(cntryl_midge_durability::selection::remote::CacheOwner::retrying_upload)
        {
            return Err(MidgeError::Busy(
                "cloud family change requires the pending WAL upload".into(),
            ));
        }
        if self.pipeline.selected_publication.is_some()
            || self.pipeline.pending_cloud_seal.is_some()
        {
            return Ok(());
        }
        self.pipeline.wal_transition.ensure_ready()?;
        self.check_lease_health()?;
        if self.state.wal.pending_writes > 0 {
            if !self.start_cloud_seal_within(&pending.deadline)? {
                return Err(MidgeError::Fenced(
                    "private WAL did not seal before DDL".into(),
                ));
            }
            return Ok(());
        }
        let change = match &pending.edit {
            ManifestEdit::CreateColumnFamily { name, .. } => FamilyChange::Create(name.clone()),
            ManifestEdit::DropColumnFamilyAt { id, .. } => FamilyChange::Drop(*id),
            _ => {
                return Err(MidgeError::InvalidArgument(
                    "expected a cloud family edit".into(),
                ))
            }
        };
        let wal = &self.state.wal;
        let owner = wal
            .cloud_owner()
            .ok_or_else(|| MidgeError::Fenced("missing cloud owner".into()))?;
        pending.receipt = Some(
            owner.edit_family(FamilyEdit {
                installed: self.state.cloud_selection()?.clone(),
                prefix: wal
                    .selected
                    .ok_or_else(|| MidgeError::Fenced("missing private prefix".into()))?,
                cloud_through: wal.frontiers.cloud_durable(),
                publication: pending.publication,
                change,
                deadline: pending.deadline,
            })?,
        );
        Ok(())
    }

    fn install_family_receipt(
        &mut self,
        pending: &PendingFamily,
        selection: Arc<CloudSelection>,
    ) -> MidgeResult<RuntimeResponse> {
        cntryl_midge_core::failpoints::fail_point!(
            "midge::ddl::before_selected_visibility",
            |_| Err(MidgeError::OutcomeUnknown(
                "cloud family selected before local installation failed".into(),
            ))
        );
        self.pipeline.wal_transition.ensure_ready()
            .and_then(|()| self.check_lease_health())
            .and_then(|()| self.state.install_cloud_family_change(selection, &pending.edit, pending.publication))
            .map_err(|error| {
                MidgeError::OutcomeUnknown(format!("cloud family edit selected but visibility failed, reopen to reconcile: {error}"))
            })?;
        ddl::apply_family_visibility(&mut self.state, &pending.edit);
        let request_id = pending.request_id;
        let response = match &pending.edit {
            ManifestEdit::CreateColumnFamily { id, .. } => RuntimeResponse::ColumnFamilyCreated {
                request_id,
                cf_id: *id,
            },
            ManifestEdit::DropColumnFamilyAt { id, .. } => {
                #[cfg(feature = "otel")]
                self.state.flush_metrics.clear_caller(*id);
                ManifestCoordinator::cancel_column_family_pending_work(self, *id);
                self.wake_write_stall_waiters();
                RuntimeResponse::Ok { request_id }
            }
            _ => unreachable!("family edit checked at admission"),
        };
        self.publish_snapshot();
        self.publish_family_catalog();
        if matches!(pending.edit, ManifestEdit::CreateColumnFamily { .. }) {
            ManifestCoordinator::reach_create_reply_boundary();
        } else {
            ManifestCoordinator::reach_drop_reply_boundary();
        }
        Ok(response)
    }
}
