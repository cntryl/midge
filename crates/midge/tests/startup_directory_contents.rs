//! What an open does to directory contents it did not write.

use cntryl_midge::{Engine, OpenOptions};
use std::time::Duration;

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
