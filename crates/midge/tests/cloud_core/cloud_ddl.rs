//! Every cache must recover the family catalog selected by the shared root.

use cntryl_midge::{Engine, OpenOptions};
use std::path::Path;
use std::time::Duration;

fn open_cloud(path: &Path) -> Engine {
    Engine::open(
        OpenOptions::cloud_simulated(path, "ddl-test-bucket", "ddl/")
            .background_compaction_for_testing(false)
            .build()
            .expect("build cloud options"),
    )
    .expect("open cloud engine")
}

fn shutdown(mut engine: Engine) {
    engine
        .shutdown(Duration::from_mins(2))
        .expect("shutdown cloud engine");
}

#[test]
fn should_converge_local_remote_ddl_state_given_normal_create_drop_when_reopening() {
    // Arrange
    let temp = tempfile::tempdir().expect("temp dir");
    let engine = open_cloud(temp.path());
    let created = engine
        .create_column_family("two-phase-cf")
        .expect("create column family");
    let active = crate::selected_cloud_root(temp.path());
    shutdown(engine);

    // Act
    let reopened = open_cloud(temp.path());
    assert!(reopened.get_column_family("two-phase-cf").is_some());
    reopened
        .drop_column_family(created.id())
        .expect("drop column family");
    let dropped = crate::selected_cloud_root(temp.path());
    shutdown(reopened);
    let final_open = open_cloud(temp.path());

    // Assert
    assert!(final_open.get_column_family("two-phase-cf").is_none());
    assert_eq!(active.database, dropped.database);
    assert!(dropped.generation > active.generation);
    assert_ne!(dropped.manifest, active.manifest);
    shutdown(final_open);
    crate::cloud_wal_fixture::reset_dir(&temp.path().join("cache"));
    let fresh = open_cloud(temp.path());
    assert!(fresh.get_column_family("two-phase-cf").is_none());
    let replacement = fresh.create_column_family("two-phase-cf").unwrap();
    assert!(
        replacement.id() > created.id(),
        "retired family ID was reused"
    );
    shutdown(fresh);
}
