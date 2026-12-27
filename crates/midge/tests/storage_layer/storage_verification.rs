//! Online and offline storage verification, including persisted intent validation.

use cntryl_midge::{Engine, MidgeError, OpenOptions};
use serde_json::json;
use std::path::Path;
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

fn write_empty_storage_fixture(db_path: &Path) {
    std::fs::write(db_path.join("FORMAT"), "midge-format-version=9\n")
        .expect("write format marker");
    std::fs::write(
        db_path.join("manifest.json"),
        crate::common::metadata_fixtures::manifest(&json!({
            "flushed_through": [{"cf_id": 0, "through_sequence": 0}],
            "files": [],
            "column_families": [],
            "next_sst_seqs": {},
            "edit_checkpoint_id": 0
        })),
    )
    .expect("write empty manifest");
}

#[test]
fn should_not_create_storage_directories_when_offline_verification_runs() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create temp directory");
    write_empty_storage_fixture(temp_dir.path());
    let wal_dir = temp_dir.path().join("wal");
    let sst_dir = temp_dir.path().join("sst");
    // Without `wal/` the database has lost its WAL and does not verify.
    std::fs::create_dir(&wal_dir).expect("create empty WAL directory");
    assert!(!sst_dir.exists());

    // Act
    cntryl_midge::StorageVerifier::verify_path(temp_dir.path())
        .expect("verify empty storage fixture");

    // Assert
    assert_eq!(
        std::fs::read_dir(&wal_dir)
            .expect("list WAL directory")
            .count(),
        0,
        "offline verification must not create WAL files"
    );
    assert!(
        !sst_dir.exists(),
        "offline verification must not create sst/"
    );
}

#[test]
fn should_reject_parent_sst_name_when_intent_log_is_loaded() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create temp directory");
    write_empty_storage_fixture(temp_dir.path());
    std::fs::write(
        temp_dir.path().join("intent_log.json"),
        crate::common::metadata_fixtures::intents(&json!([
            {
                "SstAdded": {
                    "file_meta": {
                        "name": "../escape.sst",
                        "level": 0,
                        "size_bytes": 0,
                        "cf_id": 0,
                        "sst_seq": 1,
                        "sublevel": 0
                    }
                }
            }
        ])),
    )
    .expect("write unsafe intent");

    // Act
    let error = cntryl_midge::StorageVerifier::verify_path(temp_dir.path())
        .expect_err("unsafe persisted SST name must fail verification");

    // Assert
    assert!(
        error.to_string().contains("SST name"),
        "expected persisted-name error, got: {error}"
    );
}

#[test]
fn should_reject_absolute_sst_name_when_intent_log_is_loaded() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create temp directory");
    write_empty_storage_fixture(temp_dir.path());
    std::fs::write(
        temp_dir.path().join("intent_log.json"),
        crate::common::metadata_fixtures::intents(&json!([
            {
                "CompactionApplied": {
                    "removed": ["/tmp/escape.sst"],
                    "added": []
                }
            }
        ])),
    )
    .expect("write unsafe intent");

    // Act
    let error = cntryl_midge::StorageVerifier::verify_path(temp_dir.path())
        .expect_err("absolute persisted SST name must fail verification");

    // Assert
    assert!(
        error.to_string().contains("SST name"),
        "expected persisted-name error, got: {error}"
    );
}

#[test]
fn should_report_local_storage_as_authoritative_when_recovery_intents_remain() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create temp directory");
    // Metadata without a WAL does not verify; a first open creates one.
    Engine::open(
        OpenOptions::local(temp_dir.path())
            .build()
            .expect("build local options"),
    )
    .expect("open new database")
    .shutdown(Duration::from_secs(5))
    .expect("close new database");
    write_empty_storage_fixture(temp_dir.path());
    std::fs::write(
        temp_dir.path().join("intent_log.json"),
        crate::common::metadata_fixtures::intents(&json!([
            {
                "WalSynced": {
                    "segment_id": 7,
                    "seqno": 11
                }
            }
        ])),
    )
    .expect("write recovery intent");

    // Act
    let report =
        cntryl_midge::StorageVerifier::verify_path(temp_dir.path()).expect("verify local storage");

    // Assert
    assert!(
        report.authoritative,
        "pending recovery work affects health, not local storage authority"
    );
    assert_eq!(report.intent_entries_loaded, 1);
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
