use super::{CloudStorage, Dialect, Fixture, OperationDeadline};
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{Fs, RealFs};
use cntryl_midge_core::types::{EntryType, KeyState};
use cntryl_midge_durability::selection::table::TableId;
use cntryl_midge_table::sst::v6::{Builder, Point};
use std::sync::Arc;
use std::time::Duration;

const ID: TableId = TableId {
    database: [9; 16],
    family: 4,
    table: [7; 16],
};

fn candidate(fixture: &Fixture) -> Arc<dyn Fs> {
    let mut bytes = Vec::new();
    let rows = (0..256_u32).map(|n| Point {
        key: n.to_be_bytes().to_vec(),
        value: Some(vec![1; 1024]),
        op_type: EntryType::Put,
        sequence: 1,
        expiration: None,
    });
    Builder {
        table: ID.table,
        family: ID.family,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    }
    .write(&mut bytes, rows, &[])
    .unwrap();
    let path = fixture.dialect.path(&ID.remote_key());
    std::fs::write(fixture.directory.path().join(ID.name()), &bytes).unwrap();
    fixture
        .state
        .lock()
        .unwrap()
        .objects
        .insert(path, (bytes, 1));
    Arc::new(RealFs::new(fixture.directory.path()).unwrap())
}

#[test]
fn should_reopen_a_verified_remote_generation_with_only_a_head_before_any_lookup() {
    // Arrange
    let dialect = Dialect::GcsXml;
    // Act
    let startup = check_reopen(dialect, None, None);
    // Assert
    assert_eq!(startup, [("HEAD".into(), dialect.path(&ID.remote_key()))]);
}

#[test]
fn should_reject_a_changed_version_even_when_size_and_etag_are_unchanged() {
    // Arrange
    for (dialect, first, second) in [
        (Dialect::S3, "v1/abc+=", "v2/abc+="),
        (
            Dialect::Azure,
            "2026-06-01T17:01:05.0000000Z",
            "2026-06-01T17:01:06.0000000Z",
        ),
    ] {
        // Act
        let startup = check_reopen(dialect, Some(first), Some(second));
        // Assert
        assert_eq!(startup, [("HEAD".into(), dialect.path(&ID.remote_key()))]);
    }
}

#[test]
fn should_reject_a_missing_version_on_a_range_after_successful_selection() {
    // Arrange
    for (dialect, first) in [
        (Dialect::S3, "version-1"),
        (Dialect::Azure, "2026-06-01T17:01:05.0000000Z"),
    ] {
        // Act
        let startup = check_reopen(dialect, Some(first), None);
        // Assert
        assert_eq!(startup, [("HEAD".into(), dialect.path(&ID.remote_key()))]);
    }
}

fn check_reopen(
    dialect: Dialect,
    initial: Option<&'static str>,
    replacement: Option<&'static str>,
) -> Vec<(String, String)> {
    // Arrange
    let fixture = Fixture::new(dialect);
    fixture.state.lock().unwrap().version_id = initial;
    let fs = candidate(&fixture);
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let deadline = OperationDeadline::from_budget(Duration::from_secs(10));
    let memory = ResourceBudget::new(1024 * 1024);
    let local = ID.verify(fs.as_ref(), memory.clone().into()).unwrap();
    let selected = local
        .bind_remote(fs.clone(), cloud.clone(), &deadline, &memory.clone().into())
        .unwrap();
    let selected = ID.decode(&selected.encode().unwrap()).unwrap();
    fixture.state.lock().unwrap().requests.clear();

    // Act
    let pinned = selected
        .remote_view(fs.clone(), cloud.clone(), &deadline)
        .unwrap();
    let startup = std::mem::take(&mut fixture.state.lock().unwrap().requests);
    let reader = pinned.reader(memory.clone().into()).unwrap();
    let first = reader.get(&0_u32.to_be_bytes(), 1, 0).unwrap();
    let path = fixture.dialect.path(&ID.remote_key());
    {
        let mut state = fixture.state.lock().unwrap();
        if initial.is_some() {
            state.version_id = replacement;
        } else {
            state.objects.get_mut(&path).unwrap().1 += 1;
        }
    }

    // Assert
    assert!(matches!(first, KeyState::Value(_, 1, ..)));
    assert!(reader.get(&100_u32.to_be_bytes(), 1, 0).is_err());
    assert!(selected.remote_view(fs, cloud, &deadline).is_err());
    startup
}

#[test]
fn should_reject_opaque_etags_without_immutable_generation_evidence() {
    for (dialect, version) in [
        (Dialect::S3, None),
        (Dialect::S3, Some("null")),
        (Dialect::Azure, None),
    ] {
        // Arrange
        let fixture = Fixture::new(dialect);
        fixture.state.lock().unwrap().version_id = version;
        let fs = candidate(&fixture);
        let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
        let deadline = OperationDeadline::from_budget(Duration::from_secs(10));
        let memory = ResourceBudget::new(1024 * 1024);
        let local = ID.verify(fs.as_ref(), memory.clone().into()).unwrap();

        // Act
        let result = local.bind_remote(fs, cloud, &deadline, &memory.into());

        // Assert
        assert!(result.is_err());
        assert_eq!(fixture.state.lock().unwrap().requests.len(), 1);
    }
}
