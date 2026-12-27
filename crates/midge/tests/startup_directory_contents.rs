//! What an open does to directory contents it did not write.

use cntryl_midge::{Engine, EngineHealth, OpenOptions, TransactionMode, WriteOptions};
use std::time::Duration;
use tempfile::TempDir;

fn open(path: &std::path::Path) -> cntryl_midge::MidgeResult<Engine> {
    Engine::open(OpenOptions::local(path).build()?)
}

#[test]
fn should_keep_unrelated_files_when_opening_a_directory_that_holds_no_database() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let file = directory.path().join("thesis.tmp");
    let nested = directory.path().join("cloud_recovery");
    std::fs::write(&file, b"not a database file").expect("user file");
    std::fs::create_dir(&nested).expect("user directory");
    std::fs::write(nested.join("keys.txt"), b"not a database file").expect("nested file");

    // Act
    let mut engine = open(directory.path()).expect("open");
    engine.shutdown(Duration::from_secs(5)).expect("shutdown");

    // Assert
    assert_eq!(
        (file.exists(), nested.join("keys.txt").exists()),
        (true, true),
        "(thesis.tmp, cloud_recovery/keys.txt) still exist"
    );
}

#[test]
fn should_keep_the_scratch_directory_name_when_opening_a_directory_that_holds_no_database() {
    // Arrange: `txn` is where midge spills transactions, but it did not
    // create this one.
    let directory = tempfile::tempdir().expect("directory");
    let file = directory.path().join("txn/ledger.csv");
    std::fs::create_dir(directory.path().join("txn")).expect("user directory");
    std::fs::write(&file, b"not a database file").expect("user file");

    // Act
    let mut engine = open(directory.path()).expect("open");
    engine.shutdown(Duration::from_secs(5)).expect("shutdown");

    // Assert
    assert!(file.exists());
}

#[test]
fn should_delete_only_its_own_temporary_files_when_reopening_a_database() {
    // Arrange: files an interrupted run leaves behind, next to others.
    let directory = tempfile::tempdir().expect("directory");
    let mut engine = open(directory.path()).expect("first open");
    engine.shutdown(Duration::from_secs(5)).expect("shutdown");
    let residue = [
        "FORMAT.tmp",
        "manifest.snapshot.json.tmp",
        "manifest.journal.repair.tmp",
        "manifest.journal.corrupt.1766500000000.tmp",
        "intent_log.json.tmp",
        "ddl.prepare.json.tmp",
        ".midge_leader.4711.0.tmp",
        ".midge_leader.4711.0f8fad5bd9cb469fa16570867728950e.tmp",
        "cloud_recovery/wal/000001.wal",
        "txn/0000000000000001-00000000.run",
        "txn/0000000000000001-00000000.ranges.tmp",
        "txn/ordered-scratch/4711/0000000000000001.run",
    ];
    let foreign = [
        "thesis.tmp",
        "manifest.journal.corrupt.1766500000000",
        "cloud_recovery/keys.txt",
        "cloud_recovery/wal/notes.txt",
        "txn/ledger.csv",
        "txn/analysis.run",
        "txn/input.ranges.tmp",
        "txn/ordered-scratch/user.txt",
        "txn/ordered-scratch/4711/notes.txt",
    ];
    for name in residue.iter().chain(&foreign) {
        let path = directory.path().join(name);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("directory");
        std::fs::write(path, b"left behind").expect("file");
    }

    // Act
    let mut engine = open(directory.path()).expect("reopen");
    engine.shutdown(Duration::from_secs(5)).expect("shutdown");

    // Assert
    let remaining = |names: &[&'static str]| {
        names
            .iter()
            .copied()
            .filter(|name| directory.path().join(name).exists())
            .collect::<Vec<_>>()
    };
    assert_eq!(remaining(&residue), Vec::<&str>::new());
    assert_eq!(remaining(&foreign), foreign);
}

#[test]
fn should_ignore_stale_sst_temp_files_on_reopen() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path();

    let mut engine = open(db_path).expect("open engine");
    engine
        .shutdown(Duration::from_secs(2))
        .expect("shutdown before reopen");

    std::fs::create_dir_all(db_path.join("sst")).expect("create sst dir");
    std::fs::write(db_path.join("sst").join("orphan.sst.tmp"), b"temp-bytes")
        .expect("write stale temp sst");

    // Act
    let reopened = open(db_path).expect("reopen engine");
    let metrics = reopened
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");
    let layout = reopened
        .metrics()
        .get_storage_layout()
        .expect("storage layout");
    let report = reopened
        .storage_verifier()
        .verify_storage(Duration::from_secs(5))
        .expect("verify storage");

    // Assert
    assert_eq!(metrics.health, EngineHealth::Healthy);
    assert_eq!(metrics.obsolete_file_backlog, 0);
    assert_eq!(layout.health, EngineHealth::Healthy);
    assert!(
        layout.obsolete_files.is_empty(),
        "temp SST residue must not be reported as authoritative storage residue"
    );
    assert_eq!(report.health, EngineHealth::Healthy);
    assert!(
        !db_path.join("sst").join("orphan.sst.tmp").exists(),
        "startup cleanup should remove stale temp SST residue"
    );
}

#[test]
fn should_delete_orphan_sst_residue_during_startup_cleanup() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path();

    {
        let mut engine = open(db_path).expect("open engine");
        let default_cf = engine
            .get_column_family("default")
            .expect("default column family");

        let mut tx = engine
            .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
            .expect("begin tx");
        tx.put(b"delta".to_vec(), b"value-delta".to_vec(), None)
            .expect("put delta");
        tx.commit(WriteOptions::best_effort())
            .expect("commit best effort");
        engine.flush_cf(&default_cf).expect("flush default cf");
        engine
            .shutdown(Duration::from_secs(2))
            .expect("shutdown before reopen");
    }

    std::fs::write(db_path.join("sst").join("orphan.sst"), b"orphan-bytes")
        .expect("write orphan sst");

    // Act
    let reopened = open(db_path).expect("reopen engine");
    let metrics = reopened
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");
    let report = cntryl_midge::StorageVerifier::verify_path(db_path).expect("offline verify path");

    // Assert
    assert_eq!(metrics.health, EngineHealth::Healthy);
    assert_eq!(metrics.obsolete_file_backlog, 0);
    assert_eq!(report.health, EngineHealth::Healthy);
    assert!(
        !db_path.join("sst").join("orphan.sst").exists(),
        "startup cleanup should delete orphan final SST residue when possible"
    );
}

#[test]
fn should_ignore_stale_metadata_temp_files_on_reopen() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path();

    let mut engine = open(db_path).expect("open engine");
    engine
        .shutdown(Duration::from_secs(2))
        .expect("shutdown before reopen");

    let temp_manifest = serde_json::json!({
        "flushed_through": [{"cf_id": 0, "through_sequence": 99}],
        "ssts": [],
        "files": [{
            "name": "ghost.sst",
            "level": 0,
            "size_bytes": 123,
            "cf_id": 0,
            "sst_seq": 0,
            "smallest_key": null,
            "largest_key": null,
            "smallest_seq": null,
            "largest_seq": null,
            "sublevel": 0
        }],
        "column_families": [],
        "next_sst_seqs": {}
    });
    std::fs::write(
        db_path.join("manifest.json.tmp"),
        serde_json::to_vec_pretty(&temp_manifest).expect("serialize temp manifest"),
    )
    .expect("write temp manifest");
    std::fs::write(
        db_path.join("manifest.snapshot.json.tmp"),
        serde_json::to_vec_pretty(&temp_manifest).expect("serialize temp snapshot"),
    )
    .expect("write temp snapshot");
    std::fs::write(
        db_path.join("intent_log.json.tmp"),
        br#"[{"WalSynced":{"segment_id":7,"seqno":11}}]"#,
    )
    .expect("write temp intent log");

    // Act
    let reopened = open(db_path).expect("reopen engine");
    let metrics = reopened
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");
    let layout = reopened
        .metrics()
        .get_storage_layout()
        .expect("storage layout");

    // Assert
    assert_eq!(metrics.health, EngineHealth::Healthy);
    assert_eq!(metrics.sst_count, 0);
    assert_eq!(
        metrics.manifest_flush_frontiers[&0].expect("default family remains live"),
        0
    );
    assert!(
        layout.levels.iter().all(|level| level.file_count == 0),
        "stale metadata temp files must not publish SST state on reopen"
    );
    assert!(
        !db_path.join("manifest.json.tmp").exists(),
        "manifest staging residue should be cleaned up on reopen"
    );
    assert!(
        !db_path.join("manifest.snapshot.json.tmp").exists(),
        "snapshot staging residue should be cleaned up on reopen"
    );
    assert!(
        !db_path.join("intent_log.json.tmp").exists(),
        "intent staging residue should be cleaned up on reopen"
    );
}
