//! Local family changes use the same selector and lease as sequenced WAL
//! groups. All fallible view construction precedes the runtime family switch.
use super::{apply_family_visibility, ManifestEdit, MidgeError, MidgeResult, RuntimeState};
use cntryl_midge_core::common::{OperationDeadline, Severity};
use cntryl_midge_durability::selection::{
    local::{CatalogEdit, CatalogOutcome},
    Identity,
};
use std::sync::Arc;

#[cfg(test)]
mod tests;

fn operation(
    state: &RuntimeState,
    edit: &ManifestEdit,
) -> MidgeResult<(CatalogEdit, CatalogOutcome)> {
    match edit {
        ManifestEdit::CreateColumnFamily { id, name, .. } => {
            super::validate_column_family_name(name)?;
            if *id != state.manifest.next_cf_id()?
                || state.local_selection()?.catalog().family_id(name).is_some()
            {
                return Err(MidgeError::WriteConflict(
                    "stale local family creation".into(),
                ));
            }
            Ok((
                CatalogEdit::CreateFamily(name.clone()),
                CatalogOutcome::Created(*id),
            ))
        }
        ManifestEdit::DropColumnFamilyAt {
            id,
            drop_sequence,
            dropped_sst_names,
        } => {
            // The caller already checked whether unflushed data may be
            // discarded. Recheck incarnation, in-flight work and the file cut.
            let current = super::drop_edit(state, *id, true)?;
            if !matches!(&current, ManifestEdit::DropColumnFamilyAt {
                drop_sequence: sequence, dropped_sst_names: files, ..
            } if sequence == drop_sequence && files == dropped_sst_names)
            {
                return Err(MidgeError::WriteConflict("stale local family drop".into()));
            }
            Ok((CatalogEdit::DropFamily(*id), CatalogOutcome::Published))
        }
        _ => Err(MidgeError::InvalidArgument(
            "expected a local family edit".into(),
        )),
    }
}

fn publish(
    state: &RuntimeState,
    edit: CatalogEdit,
    publication: Identity,
    deadline: &OperationDeadline,
) -> MidgeResult<CatalogOutcome> {
    let worker = state.wal.local_catalog()?;
    let current = worker.selected(deadline.remaining())?;
    let root = current.root();
    let installed = state.local_selection()?.root();
    if !current.belongs_to(&state.fs)
        || root.epoch != state.writer_epoch
        || root.owner != installed.owner
        || root.database != installed.database
    {
        return Err(MidgeError::Fenced("foreign local DDL selection".into()));
    }
    // The WAL may have advanced at the barrier preceding DDL. The runtime
    // must still be projecting the same immutable catalog and intents.
    if installed.manifest != root.manifest || installed.intents != root.intents {
        return Err(MidgeError::WriteConflict(
            "local catalog changed before DDL".into(),
        ));
    }
    cntryl_midge_core::failpoints::fail_point!("midge::ddl::before_local_commit", |_| Err(
        MidgeError::Internal("failpoint: DDL local commit failed".into())
    ));
    worker.publish(root, publication, edit, deadline.remaining())
}

fn reflect(
    state: &mut RuntimeState,
    edit: &ManifestEdit,
    publication: Identity,
    deadline: &OperationDeadline,
) -> MidgeResult<()> {
    cntryl_midge_core::failpoints::fail_point!(
        "midge::ddl::after_local_journal_before_memory",
        |_| Err(MidgeError::Internal(
            "failpoint: DDL local visibility failed".into()
        ))
    );
    let selection = Arc::new(state.wal.local_catalog()?.published(deadline.remaining())?);
    if selection.root().manifest.id != publication || selection.root().intents.id != publication {
        return Err(MidgeError::Fenced(
            "local DDL receipt no longer selected".into(),
        ));
    }
    let memory = state.published_view_budget()?;
    state.install_local_change(selection, &memory, Some(edit))?;
    apply_family_visibility(state, edit);
    Ok(())
}

fn fence(state: &mut RuntimeState) {
    state.mark_ddl_authority_ambiguous();
    state.fence_metadata_until_reopen();
}

pub(super) fn execute(
    state: &mut RuntimeState,
    edit: &ManifestEdit,
    deadline: &OperationDeadline,
) -> MidgeResult<()> {
    state.ensure_metadata_current()?;
    let (request, expected) = operation(state, edit)?;
    let publication = *uuid::Uuid::new_v4().as_bytes();
    let receipt = publish(state, request, publication, deadline).inspect_err(|error| {
        if matches!(
            error.severity(),
            Severity::OutcomeUnknown | Severity::Fenced | Severity::Fatal
        ) {
            fence(state);
        }
    })?;
    if receipt != expected {
        fence(state);
        return Err(MidgeError::OutcomeUnknown(
            "unexpected local DDL receipt".into(),
        ));
    }
    reflect(state, edit, publication, deadline).map_err(|error| {
        fence(state);
        MidgeError::OutcomeUnknown(format!(
            "local DDL was selected but visibility failed, reopen to reconcile: {error}"
        ))
    })
}
