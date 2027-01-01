//! What an open does to directory contents it did not write.

use cntryl_midge::{Engine, EngineHealth, MidgeError, OpenOptions, TransactionMode, WriteOptions};
use std::time::Duration;
use tempfile::TempDir;

fn open(path: &std::path::Path) -> cntryl_midge::MidgeResult<Engine> {
    Engine::open(OpenOptions::local(path).build()?)
}

#[test]
fn should_recover_strict_writes_from_the_exclusive_format_12_root() -> cntryl_midge::MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let mut engine = open(path)?;
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    tx.put(b"k".to_vec(), b"value".to_vec(), None)?;
    tx.commit(WriteOptions::strict())?;
    engine.shutdown(Duration::from_secs(5))?;

    // Act
    let mut reopened = open(path)?;
    let reader = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
    let value = reader.get(b"k")?;
    drop(reader);
    reopened.shutdown(Duration::from_secs(5))?;

    // Assert
    assert_eq!(value.as_deref(), Some(b"value".as_slice()));
    assert_eq!(
        std::fs::read(path.join("FORMAT"))?,
        b"midge-format-version=12\n"
    );
    assert!(path.join("NAMESPACE").is_file());
    assert!(path.join("ROOT").is_file());
    assert!(!path.join("metadata/HEAD").try_exists()?);
    assert!(!path.join("manifest.snapshot.json").try_exists()?);
    Ok(())
}

#[test]
fn should_report_unaccounted_format_12_tables_without_removing_them(
) -> cntryl_midge::MidgeResult<()> {
    // Arrange
    let dir = tempfile::tempdir()?;
    let mut engine = open(dir.path())?;
    let file = dir.path().join("unaccounted.sst");
    std::fs::write(&file, b"uncertain")?;

    // Act
    let metrics = engine.metrics().get_runtime_metrics()?;
    let layout = engine.metrics().get_storage_layout()?;
    let report = engine
        .storage_verifier()
        .verify_storage(Duration::from_secs(5))?;
    engine.shutdown(Duration::from_secs(5))?;

    // Assert
    assert_eq!(metrics.health, EngineHealth::Degraded);
    assert_eq!(layout.health, EngineHealth::Degraded);
    assert_eq!(layout.obsolete_files, ["unaccounted.sst"]);
    assert_eq!(metrics.obsolete_file_backlog, 1);
    assert_eq!(report.health, EngineHealth::Degraded);
    assert_eq!(std::fs::read(file)?, b"uncertain");
    Ok(())
}

#[test]
fn should_preserve_every_file_when_refusing_an_unsupported_format() {
    for version in [9, 10, 11, 13] {
        // Arrange
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path();
        let marker = format!("midge-format-version={version}\n").into_bytes();
        std::fs::write(path.join("FORMAT"), &marker).unwrap();
        std::fs::write(path.join("saved.sst"), b"prior data").unwrap();

        // Act
        let opened = open(path);

        // Assert
        assert!(matches!(
            opened,
            Err(cntryl_midge::MidgeError::CompatibilityError(_))
        ));
        assert_eq!(std::fs::read_dir(path).unwrap().count(), 2);
        assert_eq!(std::fs::read(path.join("FORMAT")).unwrap(), marker);
        assert_eq!(
            std::fs::read(path.join("saved.sst")).unwrap(),
            b"prior data"
        );
    }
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
    let result = open(directory.path());

    // Assert
    assert!(matches!(result, Err(MidgeError::CompatibilityError(_))));
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 2);
    assert_eq!(std::fs::read(file).unwrap(), b"not a database file");
    assert_eq!(
        std::fs::read(nested.join("keys.txt")).unwrap(),
        b"not a database file"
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
    let result = open(directory.path());

    // Assert
    assert!(matches!(result, Err(MidgeError::CompatibilityError(_))));
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    assert_eq!(std::fs::read(file).unwrap(), b"not a database file");
}

#[test]
fn should_delete_only_its_own_temporary_files_when_reopening_a_database() {
    // Arrange: files an interrupted run leaves behind, next to others.
    let directory = tempfile::tempdir().expect("directory");
    let mut engine = open(directory.path()).expect("first open");
    engine.shutdown(Duration::from_secs(5)).expect("shutdown");
    let residue = [
        "txn/0000000000000001-00000000.run",
        "txn/0000000000000001-00000000.ranges.tmp",
        "txn/ordered-scratch/4711/0000000000000001.run",
    ];
    let foreign = [
        "sst/.flush-staging/1-1.sst",
        "sst/.compaction-repair/abandoned.sst",
        "sst/unclaimed.sst",
        "salvage-retained/old.sst",
        "FORMAT.tmp",
        "manifest.snapshot.json.tmp",
        "manifest.journal.repair.tmp",
        "manifest.journal.corrupt.1766500000000.tmp",
        "intent_log.json.tmp",
        "ddl.prepare.json.tmp",
        ".midge_leader.4711.0.tmp",
        ".midge_leader.4711.0f8fad5bd9cb469fa16570867728950e.tmp",
        "cloud_recovery/wal/000001.wal",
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
    for name in foreign {
        assert_eq!(
            std::fs::read(directory.path().join(name)).unwrap(),
            b"left behind"
        );
    }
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

    std::fs::write(db_path.join("orphan.sst.tmp"), b"temp-bytes").expect("write stale temp sst");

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
    assert_eq!(
        std::fs::read(db_path.join("orphan.sst.tmp")).unwrap(),
        b"temp-bytes"
    );
}

#[test]
fn should_preserve_unaccounted_ssts_when_reopening_after_an_unlogged_flush() {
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

    std::fs::write(db_path.join("orphan.sst"), b"orphan-bytes").expect("write orphan sst");

    // Act
    let reopened = open(db_path).expect("reopen engine");
    let metrics = reopened
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");
    let report = cntryl_midge::StorageVerifier::verify_path(db_path).expect("offline verify path");

    // Assert
    assert_eq!(metrics.health, EngineHealth::Degraded);
    assert_eq!(metrics.obsolete_file_backlog, 1);
    assert_eq!(report.health, EngineHealth::Degraded);
    assert_eq!(
        std::fs::read(db_path.join("orphan.sst")).unwrap(),
        b"orphan-bytes"
    );
    let tx = reopened.begin_tx(0, TransactionMode::ReadOnly).unwrap();
    assert_eq!(
        tx.get(b"delta").unwrap().as_deref(),
        Some(b"value-delta".as_slice())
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
    for name in ["manifest.json.tmp", "manifest.snapshot.json.tmp"] {
        assert_eq!(
            std::fs::read(db_path.join(name)).unwrap(),
            serde_json::to_vec_pretty(&temp_manifest).unwrap()
        );
    }
    assert_eq!(
        std::fs::read(db_path.join("intent_log.json.tmp")).unwrap(),
        br#"[{"WalSynced":{"segment_id":7,"seqno":11}}]"#
    );
}
