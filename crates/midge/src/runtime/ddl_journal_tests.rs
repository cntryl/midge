//! A committed column-family change that only memory shows must reach the local
//! journal before any edit that depends on it.
use super::*;
use cntryl_midge_durability::metadata::ManifestPersistence;

/// A local database whose memory shows a create that its journal lacks.
fn visible_create() -> (tempfile::TempDir, std::path::PathBuf, RuntimeState, u32) {
    let directory = tempfile::tempdir().expect("temp dir");
    let db_path = directory.path().join("state");
    let mut state = RuntimeState::new(db_path.clone(), false);
    let create = create_edit(&state, "orders").expect("create family edit");
    let ManifestEdit::CreateColumnFamily { id, .. } = create else {
        unreachable!("create edit must create a family");
    };
    apply_remote_committed_visibility(&mut state, &create).expect("show the committed create");
    (directory, db_path, state, id)
}

fn is_visible(state: &RuntimeState, id: u32) -> bool {
    let mut families = state.manifest.column_families.iter();
    families.any(|family| family.id == id)
}

fn journaled_name(db_path: &std::path::Path, id: u32) -> Option<String> {
    let manifest = ManifestPersistence::load(db_path).expect("the journal replays");
    manifest
        .column_families
        .iter()
        .find(|family| family.id == id)
        .map(|family| family.name.clone())
}

#[test]
fn should_journal_a_visible_create_when_it_is_settled() {
    // Arrange
    let (_directory, db_path, mut state, id) = visible_create();
    let edit = state
        .recovery
        .unjournaled_family_change
        .clone()
        .expect("the change is remembered");
    let before = journaled_name(&db_path, id);

    // Act
    apply_local_edit(&mut state, &edit).expect("settle the change");
    apply_local_edit(&mut state, &edit).expect("settle it again");

    // Assert
    assert_eq!(before, None);
    assert_eq!(journaled_name(&db_path, id).as_deref(), Some("orders"));
    assert!(state.recovery.unjournaled_family_change.is_none());
}

#[test]
fn should_journal_a_visible_create_when_metadata_is_about_to_be_published() {
    // Arrange
    let (_directory, db_path, mut state, id) = visible_create();

    // Act
    state
        .sync_metadata_with_journal()
        .expect("bring the journal up to date");
    let next = state
        .manifest_store
        .append_for(
            cntryl_midge_durability::metadata::accounting::Origin::Ddl,
            &ManifestEdit::BumpNextSstSeq {
                cf_id: id,
                next_seq: 9,
            },
        )
        .expect("journal an edit about the family");

    // Assert
    assert!(state.manifest.note_applied_journal_edit(next));
    assert_eq!(journaled_name(&db_path, id).as_deref(), Some("orders"));
}

#[test]
fn should_keep_a_visible_create_when_metadata_is_reloaded_from_disk() {
    // Arrange
    let (_directory, db_path, mut state, id) = visible_create();

    // Act
    state.reload_persisted_metadata().expect("reload");

    // Assert
    assert!(is_visible(&state, id));
    assert_eq!(journaled_name(&db_path, id).as_deref(), Some("orders"));
}

#[cfg(feature = "failpoints")]
#[test]
fn should_retain_an_unjournaled_create_when_its_journal_write_fails() {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange
    let (_directory, db_path, mut state, id) = visible_create();
    fail::cfg("midge::manifest::inject_no_space_on_append_edit", "return").unwrap();

    // Act
    let refused = state.sync_metadata_with_journal();
    let reload = state.reload_persisted_metadata();
    let kept = is_visible(&state, id);
    fail::remove("midge::manifest::inject_no_space_on_append_edit");
    let retried = state.sync_metadata_with_journal();

    // Assert
    assert!(refused.is_err());
    assert!(reload.is_err());
    assert!(kept, "a failed reload must not hide the family");
    retried.expect("retry once the disk accepts writes");
    assert_eq!(journaled_name(&db_path, id).as_deref(), Some("orders"));
    assert!(is_visible(&state, id));
    scenario.teardown();
}
