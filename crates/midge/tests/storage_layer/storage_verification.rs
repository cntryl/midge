//! Online and offline storage verification, including persisted intent validation.

use cntryl_midge::{Engine, MidgeError, OpenOptions};
#[path = "../common/selected_history.rs"]
mod fixture;
use std::time::Duration;

#[test]
fn should_reject_storage_verification_in_memory_mode() {
    // Arrange
    let engine = Engine::open(OpenOptions::in_memory().build().expect("build options"))
        .expect("open in-memory engine");

    // Act
    let result = engine
        .storage_verifier()
        .verify_storage(Duration::from_secs(5));

    // Assert
    match result {
        Err(MidgeError::NotSupported(message)) => {
            assert!(
                message.contains("not supported"),
                "expected descriptive not-supported message, got: {message}"
            );
        }
        other => panic!("expected NotSupported from verify_storage, got: {other:?}"),
    }
}

#[test]
fn should_not_create_storage_directories_when_offline_verification_runs() {
    // Arrange
    let dir = tempfile::tempdir().unwrap();
    Engine::open(OpenOptions::local(dir.path()).build().unwrap())
        .unwrap()
        .shutdown(Duration::from_secs(5))
        .unwrap();
    let contents = || {
        std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (entry.file_name(), std::fs::read(entry.path()).unwrap())
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let before = contents();

    // Act
    let report = cntryl_midge::StorageVerifier::verify_path(dir.path()).unwrap();

    // Assert
    assert!(report.authoritative);
    assert_eq!(before, contents());
    assert!(!dir.path().join("sst").exists());
    assert!(!dir.path().join("wal").exists());
}

#[test]
fn should_refuse_legacy_intent_paths_before_verification_can_follow_them() {
    for name in ["../escape.sst", "/tmp/escape.sst"] {
        // Arrange
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("intent_log.json");
        let intents = crate::common::metadata_fixtures::intents(&serde_json::json!([
            {"CompactionApplied": {"removed": [name], "added": []}}
        ]));
        std::fs::write(dir.path().join("FORMAT"), "midge-format-version=9\n").unwrap();
        std::fs::write(&path, &intents).unwrap();

        // Act
        let result = cntryl_midge::StorageVerifier::verify_path(dir.path());

        // Assert
        assert!(matches!(result, Err(MidgeError::CompatibilityError(_))));
        assert_eq!(std::fs::read(path).unwrap(), intents);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }
}

#[test]
fn should_report_local_storage_as_authoritative_when_recovery_intents_remain() {
    // Arrange
    let dir = tempfile::tempdir().unwrap();
    let (root, staged) = fixture::selected_history(dir.path(), false);
    let bytes = std::fs::read(dir.path().join(&staged)).unwrap();

    // Act
    let report = cntryl_midge::StorageVerifier::verify_path(dir.path()).unwrap();

    // Assert
    assert!(report.authoritative);
    assert_eq!(report.intent_entries_loaded, 1);
    assert_eq!(report.manifest_epoch, root.generation);
    assert_eq!(std::fs::read(dir.path().join(staged)).unwrap(), bytes);
}

#[test]
fn should_verify_online_layout_within_caller_timeout() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create temp directory");
    let mut engine = Engine::open(
        OpenOptions::local(temp_dir.path())
            .build()
            .expect("build local options"),
    )
    .expect("open local engine");

    // Act
    let report = engine
        .storage_verifier()
        .verify_storage(Duration::from_secs(2))
        .expect("verify online storage");

    // Assert
    assert!(report.authoritative);
    engine
        .shutdown(Duration::from_secs(2))
        .expect("shutdown verified engine");
}
