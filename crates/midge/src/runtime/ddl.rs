//! Validate column-family edits and publish local changes. Cloud edits use
//! the same selected control as WAL and table publication via the WAL pipeline.
use crate::runtime::RuntimeState;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_durability::metadata::manifest::FamilyLifecycleEdit;
use cntryl_midge_durability::metadata::ManifestEdit;
mod selected;

pub(crate) const MAX_COLUMN_FAMILY_NAME_BYTES: usize = 255;

pub(crate) fn validate_column_family_name(name: &str) -> MidgeResult<()> {
    if name.is_empty() {
        return Err(MidgeError::InvalidArgument(
            "column family name must not be empty".to_string(),
        ));
    }
    if name.as_bytes().contains(&0) {
        return Err(MidgeError::InvalidArgument(
            "column family name must not contain NUL bytes".to_string(),
        ));
    }
    if name.len() > MAX_COLUMN_FAMILY_NAME_BYTES {
        return Err(MidgeError::InvalidArgument(format!(
            "column family name exceeds the {MAX_COLUMN_FAMILY_NAME_BYTES}-byte limit"
        )));
    }
    Ok(())
}

pub(crate) fn create_edit(state: &RuntimeState, name: &str) -> MidgeResult<ManifestEdit> {
    validate_column_family_name(name)?;
    if name == "default" {
        return Err(MidgeError::InvalidArgument(
            "column family name 'default' is reserved".to_string(),
        ));
    }
    if state.manifest.get_column_family_by_name(name).is_some() {
        return Err(MidgeError::InvalidArgument(format!(
            "column family '{name}' already exists"
        )));
    }
    let created_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX);
    Ok(ManifestEdit::CreateColumnFamily {
        id: state.manifest.next_cf_id()?,
        name: name.to_string(),
        created_at,
    })
}

pub(crate) fn drop_edit(
    state: &RuntimeState,
    cf_id: u32,
    discard_unflushed: bool,
) -> MidgeResult<ManifestEdit> {
    if cf_id == 0 {
        return Err(MidgeError::InvalidArgument(
            "Cannot drop default column family".to_string(),
        ));
    }
    if state
        .manifest
        .column_families
        .iter()
        .find(|cf| cf.id == cf_id && cf.deleted_at.is_none())
        .is_none()
    {
        return Err(MidgeError::InvalidArgument(format!(
            "Column family {cf_id} not found or already deleted"
        )));
    }
    let cf_state = state.get_cf(cf_id).ok_or_else(|| {
        MidgeError::InvalidArgument(format!(
            "Column family {cf_id} not found or already deleted"
        ))
    })?;
    // Report unflushed data before in-flight publication work. Both block a
    // safe drop, but only this one is actionable by the caller: flush, or
    // explicitly discard. In-flight publication clears on its own, so
    // surfacing it first would tell the caller to retry when what they
    // actually have to do is decide about their data.
    if !discard_unflushed {
        let unflushed_bytes = cf_state.memtable.size_bytes();
        if unflushed_bytes != 0 {
            // The one signal that licenses discarding committed data. Nothing
            // else on this path may construct it.
            return Err(MidgeError::UnflushedDataPresent {
                cf_id,
                bytes: unflushed_bytes,
            });
        }
    }
    if !cf_state.immutable_flushes.is_empty() {
        return Err(MidgeError::Busy(format!(
            "column family {cf_id} still has flush publication work in flight"
        )));
    }
    let dropped_sst_names = state
        .manifest
        .files
        .iter()
        .filter(|file| file.cf_id == cf_id)
        .map(|file| file.name.clone())
        .collect();
    Ok(ManifestEdit::DropColumnFamilyAt {
        id: cf_id,
        drop_sequence: state.sequence,
        dropped_sst_names,
    })
}

fn local_edit_matches(state: &RuntimeState, edit: &ManifestEdit) -> bool {
    FamilyLifecycleEdit::of(edit).is_some_and(|edit| edit.is_reflected_in(&state.manifest))
}

pub(super) fn apply_family_visibility(state: &mut RuntimeState, edit: &ManifestEdit) {
    match edit {
        ManifestEdit::CreateColumnFamily { id, name, .. } => {
            let memory_mode = state.is_memory_mode();
            state.column_families.entry(*id).or_insert_with(|| {
                if memory_mode {
                    crate::runtime::state::ColumnFamilyState::in_memory()
                } else {
                    crate::runtime::state::ColumnFamilyState::new(*id, name.clone())
                }
            });
        }
        ManifestEdit::DropColumnFamilyAt { id, .. } => {
            if let Some(family) = state.column_families.remove(id) {
                let bytes = family.immutable_memtables.iter().fold(
                    state.charge_retired_memtable(&family.memtable),
                    |total, memtable| total.saturating_add(state.charge_retired_memtable(memtable)),
                );
                state.total_memtable_bytes = state.total_memtable_bytes.saturating_sub(bytes);
            }
        }
        _ => {}
    }
}

/// Apply a prepared edit to the local journal and runtime state.  The
/// manifest transition is prepared first so a failed journal append cannot mutate
/// in-memory visibility.
pub(crate) fn apply_local_edit(state: &mut RuntimeState, edit: &ManifestEdit) -> MidgeResult<()> {
    if local_edit_matches(state, edit) {
        return Ok(());
    }
    let memory_mode = state.is_memory_mode();
    let prepared = state.manifest.prepare_edit(edit)?;
    cntryl_midge_core::failpoints::fail_point!("midge::ddl::before_local_commit", |_| Err(
        MidgeError::Internal("failpoint: DDL local commit failed".to_string())
    ));
    let journaled_id = if memory_mode {
        None
    } else {
        Some(
            state
                .manifest_store
                .append_ddl_for(cntryl_midge_durability::metadata::accounting::Origin::Ddl, edit)
                .map_err(|failure| {
                    if failure.may_have_written {
                        MidgeError::OutcomeUnknown(format!(
                            "column-family journal append may have committed; restart and reconcile before retrying: {}",
                            failure.error
                        ))
                    } else {
                        failure.error
                    }
                })?,
        )
    };
    #[cfg(feature = "failpoints")]
    if let Err(error) = fail_after_local_journal_before_memory() {
        return if journaled_id.is_some() {
            Err(MidgeError::OutcomeUnknown(format!(
                "column-family journal committed before visibility failed; restart and reconcile: {error}"
            )))
        } else {
            Err(error)
        };
    }
    prepared.commit();
    if let Some(edit_id) = journaled_id {
        state.manifest.note_applied_journal_edit(edit_id);
    }
    apply_family_visibility(state, edit);
    Ok(())
}

#[cfg(feature = "failpoints")]
fn fail_after_local_journal_before_memory() -> MidgeResult<()> {
    cntryl_midge_core::failpoints::fail_point!(
        "midge::ddl::after_local_journal_before_memory",
        |_| Err(MidgeError::Internal(
            "failpoint: DDL local visibility failed".to_string(),
        ))
    );
    Ok(())
}

pub(crate) fn execute_within(
    state: &mut RuntimeState,
    edit: &ManifestEdit,
    deadline: &cntryl_midge_core::common::OperationDeadline,
) -> MidgeResult<()> {
    if state.wal.cloud_owner().is_some() {
        return Err(MidgeError::Fenced(
            "cloud family changes require the selected WAL pipeline".into(),
        ));
    }
    if state.manifest.is_selected() {
        return selected::execute(state, edit, deadline);
    }
    let result = apply_local_edit(state, edit);
    if matches!(result, Err(MidgeError::OutcomeUnknown(_))) {
        state.mark_ddl_authority_ambiguous();
        state.mark_persistence_anomaly();
    }
    result
}
#[cfg(test)]
#[path = "ddl_drop_pressure_tests.rs"]
mod drop_pressure_tests;

#[cfg(test)]
mod tests {
    use super::*;
    /// A memory-mode state holding one empty column family, plus its id.
    fn state_with_column_family(
        label: &str,
    ) -> (RuntimeState, cntryl_midge_core::types::ColumnFamilyId) {
        let mut state = RuntimeState::new(std::path::PathBuf::from(label), true);
        let edit = create_edit(&state, "drop-me").expect("create edit");
        apply_local_edit(&mut state, &edit).expect("apply create");
        let ManifestEdit::CreateColumnFamily { id, .. } = edit else {
            unreachable!("create_edit returns a CreateColumnFamily edit")
        };
        (state, id)
    }

    #[test]
    fn should_license_unflushed_discard_when_safe_drop_finds_committed_data_in_active_memtable() {
        // Arrange
        let (state, cf_id) = state_with_column_family("/tmp/midge-ddl-licence");
        state
            .get_cf(cf_id)
            .expect("column family")
            .memtable
            .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)
            .expect("write into the active memtable");

        // Act
        let error = drop_edit(&state, cf_id, false).expect_err("safe drop must refuse");

        // Assert
        assert!(
            error.licenses_unflushed_discard(),
            "the refusal must be the discard licence: {error}"
        );
        assert!(matches!(
            error,
            MidgeError::UnflushedDataPresent { cf_id: reported, bytes } if reported == cf_id && bytes > 0
        ));
    }

    #[test]
    fn should_not_license_unflushed_discard_when_flush_publication_is_still_in_flight() {
        // Arrange: an empty active memtable, so the only thing blocking the
        // drop is publication work that will clear on its own.
        let (mut state, cf_id) = state_with_column_family("/tmp/midge-ddl-inflight");
        let memtable = std::sync::Arc::clone(&state.get_cf(cf_id).expect("column family").memtable);
        state
            .track_new_immutable_flush(cf_id, memtable, 1)
            .expect("queue a flush");

        // Act
        let error = drop_edit(&state, cf_id, false).expect_err("safe drop must refuse");

        // Assert
        assert!(
            !error.licenses_unflushed_discard(),
            "in-flight publication must never be read as permission to discard data: {error}"
        );
        assert!(matches!(error, MidgeError::Busy(_)));
    }

    #[test]
    fn should_report_unflushed_data_before_publication_work_when_both_block_a_safe_drop() {
        // Arrange: both conditions hold at once. Only one of them is
        // actionable by the caller, and that is the one they must be told.
        let (mut state, cf_id) = state_with_column_family("/tmp/midge-ddl-both");
        let memtable = std::sync::Arc::clone(&state.get_cf(cf_id).expect("column family").memtable);
        memtable
            .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)
            .expect("write into the active memtable");
        state
            .track_new_immutable_flush(cf_id, memtable, 1)
            .expect("queue a flush");

        // Act
        let safe = drop_edit(&state, cf_id, false).expect_err("safe drop must refuse");
        let destructive = drop_edit(&state, cf_id, true).expect_err("destructive drop must wait");

        // Assert
        assert!(
            safe.licenses_unflushed_discard(),
            "unflushed data outranks publication work on the safe path: {safe}"
        );
        // The destructive path skips the data check but still waits for
        // publication, so it reports the condition that really blocks it.
        assert!(
            !destructive.licenses_unflushed_discard(),
            "the destructive path has no data question left to answer: {destructive}"
        );
        assert!(matches!(destructive, MidgeError::Busy(_)));
    }
}
