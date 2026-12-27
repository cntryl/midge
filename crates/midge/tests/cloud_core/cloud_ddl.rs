//! The local manifest and remote registry must agree after a create and drop.

use cntryl_midge::{Engine, OpenOptions};
use std::fs;
use std::path::Path;
use std::time::Duration;

fn open_cloud(path: &Path) -> Engine {
    Engine::open(
        OpenOptions::cloud_simulated(path, "ddl-test-bucket", "ddl/")
            .background_compaction(false)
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
    shutdown(engine);

    // Act
    let reopened = open_cloud(temp.path());
    assert!(reopened.get_column_family("two-phase-cf").is_some());
    reopened
        .drop_column_family(created.id())
        .expect("drop column family");
    shutdown(reopened);
    let final_open = open_cloud(temp.path());

    // Assert
    assert!(final_open.get_column_family("two-phase-cf").is_none());
    let registry = fs::read(temp.path().join("cloud_store/metadata/ddl.registry.json"))
        .expect("read authoritative DDL registry");
    let registry: serde_json::Value = serde_json::from_slice(&registry).expect("decode registry");
    assert_eq!(registry["ddl_epoch"], 2);
    assert_eq!(registry["operations"].as_array().map(Vec::len), Some(2));
    shutdown(final_open);
}
