use cntryl_midge::{Engine, MidgeResult, OpenOptions, TransactionMode, WriteOptions};
use cntryl_midge_core::io::RealFs;
use cntryl_midge_durability::selection::{
    local::{salvage_wal, WalEvidence},
    Root,
};
use std::time::Duration;

fn selection(path: &std::path::Path) -> MidgeResult<Root> {
    let fs = RealFs::open_existing(path).unwrap();
    salvage_wal(&fs, |row| {
        assert!(matches!(row, WalEvidence::Record(_)));
        Ok(())
    })
}

#[test]
fn should_account_strict_sync_boundaries_through_restart() -> MidgeResult<()> {
    // Arrange: warm the sequence reservation before measuring one Strict group.
    let directory = tempfile::tempdir().unwrap();
    let options = OpenOptions::local(directory.path())
        .background_compaction_for_testing(false)
        .build()?;
    let mut engine = Engine::open(options.clone())?;
    let family = engine.get_column_family("default").unwrap();
    let mut warmup = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    warmup.put(b"first".to_vec(), b"one".to_vec(), None)?;
    warmup.commit(WriteOptions::strict())?;
    let before = engine.metrics().get_runtime_metrics()?;
    let initial = selection(directory.path())?;

    // Act
    let mut measured = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    measured.put(b"second".to_vec(), b"two".to_vec(), None)?;
    measured.commit(WriteOptions::strict())?;
    let after = engine.metrics().get_runtime_metrics()?;

    // Assert: the new prefix is selected by a staged file sync followed by
    // a directory sync in addition to the WAL data sync.
    let selected = selection(directory.path())?;
    assert_eq!(selected.generation, initial.generation + 1);
    assert!(selected.active.unwrap().end > initial.active.unwrap().end);
    assert_eq!(after.wal_fsync_count - before.wal_fsync_count, 1);
    assert_eq!(after.wal_root_file_syncs - before.wal_root_file_syncs, 1);
    assert_eq!(
        after.wal_root_file_sync_attempts - before.wal_root_file_sync_attempts,
        1
    );
    assert_eq!(
        after.wal_root_directory_syncs - before.wal_root_directory_syncs,
        1
    );
    assert_eq!(
        after.wal_root_directory_sync_attempts - before.wal_root_directory_sync_attempts,
        1
    );
    assert_eq!(after.wal_accounted_syncs - before.wal_accounted_syncs, 3);
    engine.shutdown(Duration::from_secs(10))?;
    drop(engine);
    let mut reopened = Engine::open(options)?;
    let read = reopened.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"first")?.as_deref(), Some(b"one".as_slice()));
    assert_eq!(read.get(b"second")?.as_deref(), Some(b"two".as_slice()));
    drop(read);
    reopened.shutdown(Duration::from_secs(10))
}

#[test]
fn should_persist_a_proof_for_each_separate_strict_group() -> MidgeResult<()> {
    // Arrange: warm the sequence reservation before measuring the syncs.
    let directory = tempfile::tempdir().unwrap();
    let options = OpenOptions::local(directory.path())
        .background_compaction_for_testing(false)
        .build()?;
    let mut engine = Engine::open(options.clone())?;
    let family = engine.get_column_family("default").unwrap();
    let mut warmup = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    warmup.put(b"first".to_vec(), b"one".to_vec(), None)?;
    warmup.commit(WriteOptions::strict())?;
    let before = engine.metrics().get_runtime_metrics()?;
    let mut previous = selection(directory.path())?;

    // Act
    for key in [b"second".as_slice(), b"third"] {
        let mut measured = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        measured.put(key.to_vec(), b"value".to_vec(), None)?;
        measured.commit(WriteOptions::strict())?;
        let selected = selection(directory.path())?;
        assert_eq!(selected.generation, previous.generation + 1);
        assert_eq!(selected.predecessor, previous.identity()?);
        previous = selected;
    }
    let after = engine.metrics().get_runtime_metrics()?;

    // Assert: every completed group has a WAL sync and an exact proof.
    assert_eq!(after.wal_fsync_count - before.wal_fsync_count, 2);
    assert_eq!(after.wal_root_file_syncs - before.wal_root_file_syncs, 2);
    assert_eq!(
        after.wal_root_file_sync_attempts - before.wal_root_file_sync_attempts,
        2
    );
    assert_eq!(
        after.wal_root_directory_syncs - before.wal_root_directory_syncs,
        2
    );
    assert_eq!(
        after.wal_root_directory_sync_attempts - before.wal_root_directory_sync_attempts,
        2
    );
    assert_eq!(after.wal_accounted_syncs - before.wal_accounted_syncs, 6);
    engine.shutdown(Duration::from_secs(10))?;
    drop(engine);
    let mut reopened = Engine::open(options)?;
    let read = reopened.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    for key in [b"first".as_slice(), b"second", b"third"] {
        assert!(read.get(key)?.is_some());
    }
    drop(read);
    reopened.shutdown(Duration::from_secs(10))
}
