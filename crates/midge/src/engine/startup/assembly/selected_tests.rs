use super::{Engine, OpenOptions, SelectedLocalStartup, StartupAdmission};
use crate::{TransactionMode, WriteOptions};
use cntryl_midge_core::common::{
    DeadlineScope, MidgeError, MidgeResult, OperationDeadline,
    DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT,
};
use cntryl_midge_durability::{metadata::files, wal::WAL_DIR};
use std::{path::Path, sync::atomic::Ordering, time::Instant};

fn open(opts: &OpenOptions) -> MidgeResult<Engine> {
    Engine::open(opts.clone())
}

fn commit(engine: &Engine, value: &[u8]) -> MidgeResult<u64> {
    write(engine, 0, b"key", value, WriteOptions::strict())
}

fn write(
    engine: &Engine,
    family: u32,
    key: &[u8],
    value: &[u8],
    options: WriteOptions,
) -> MidgeResult<u64> {
    let mut transaction = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    transaction.put(key.to_vec(), value.to_vec(), None)?;
    transaction.commit_with_sequence(options)
}

fn verify_layout(path: &Path) -> MidgeResult<()> {
    assert_eq!(
        std::fs::read(path.join(files::FORMAT))?,
        b"midge-format-version=12\n"
    );
    assert!(path.join("ROOT").is_file());
    for legacy in [
        files::MANIFEST,
        files::MANIFEST_SNAPSHOT,
        files::JOURNAL,
        files::INTENT_LOG,
        "metadata/HEAD",
        WAL_DIR,
        "sst",
    ] {
        assert!(!path.join(legacy).try_exists()?, "created {legacy}");
    }
    Ok(())
}

#[test]
fn should_recover_every_accepted_large_key_when_local_sync_crashes_before_flush() -> MidgeResult<()>
{
    use cntryl_midge_core::simulation::{clock::SimulatedClock, crash_fs::CrashDevice};
    use std::sync::Arc;

    // Arrange
    let directory = tempfile::tempdir()?;
    let clock = SimulatedClock::new();
    let device = CrashDevice::new();
    let open_device = |device: &CrashDevice| {
        Engine::open(
            OpenOptions::local(directory.path())
                .memory_budget(crate::MemoryBudget::Bytes(64 * 1024 * 1024))
                .local_storage_budget(128 * 1024 * 1024)
                .background_compaction_for_testing(false)
                .filesystem_for_testing(Arc::new(device.fs()))
                .lease_clock_for_testing(Arc::new(clock.clone()))
                .build()?,
        )
    };
    let writer = open_device(&device)?;
    let key = vec![b'k'; 1024 * 1024];
    let before = device.files();

    // Act
    let committed = write(&writer, 0, &key, b"v", WriteOptions::strict());
    let crash = device.fork();
    drop(writer);
    crash.power_loss(1);
    clock.advance(std::time::Duration::from_hours(1));

    // Assert
    let expected = match committed {
        Ok(_) => Some(b"v".as_slice()),
        Err(MidgeError::ResourceLimit(_)) => {
            assert_eq!(crash.files(), before);
            None
        }
        Err(error) => return Err(error),
    };
    let mut recovered = open_device(&crash)?;
    let read = recovered.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(&key)?.as_deref(), expected);
    drop(read);
    recovered.shutdown(TIMEOUT)
}

#[test]
fn should_restore_the_exclusive_writers_online_cut_when_reopening_a_selected_local_engine(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let source = directory.path().join("source");
    let backup = directory.path().join("backup");
    let target = directory.path().join("restored");
    let options = OpenOptions::local(&source)
        .background_compaction_for_testing(false)
        .build()?;
    let mut engine = open(&options)?;
    verify_layout(&source)?;
    let family = engine.get_column_family("default").unwrap();
    let first = commit(&engine, b"first")?;
    let root = std::fs::read(source.join("ROOT"))?;

    // Act
    let contender = open(&options);
    assert!(matches!(contender, Err(MidgeError::LeaseHeld(_))));
    assert_eq!(std::fs::read(source.join("ROOT"))?, root);
    assert!(engine.is_primary_lease_healthy());
    engine.flush_cf(&family)?;
    let pinned = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    let cut = engine.backup_to(&backup, TIMEOUT)?;
    let second = commit(&engine, b"second")?;
    assert_eq!(pinned.get(b"key")?.as_deref(), Some(b"first".as_slice()));
    drop(pinned);
    engine.shutdown(TIMEOUT)?;
    verify_layout(&source)?;
    let mut reopened = open(&options)?;
    let restore_options = OpenOptions::local(&target)
        .background_compaction_for_testing(false)
        .build()?;
    let restored_cut = Engine::restore_backup(&backup, restore_options.clone())?;
    let mut restored = open(&restore_options)?;

    // Assert
    assert_eq!(cut.database_format_version, 12);
    assert_eq!(cut.durability_frontier, first);
    assert_eq!(restored_cut, cut);
    assert!(second > first);
    for (instance, expected) in [
        (&reopened, b"second".as_slice()),
        (&restored, b"first".as_slice()),
    ] {
        let reader = instance.begin_tx(0, TransactionMode::ReadOnly)?;
        assert_eq!(reader.get(b"key")?.as_deref(), Some(expected));
    }
    assert!(commit(&reopened, b"third")? > second);
    reopened.shutdown(TIMEOUT)?;
    restored.shutdown(TIMEOUT)?;
    verify_layout(&source)?;
    verify_layout(&target)
}

#[test]
fn should_preserve_pinned_reads_when_compacting_selected_tables_before_reopen() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let options = OpenOptions::local(directory.path())
        .background_compaction_for_testing(false)
        .build()?;
    let mut engine = open(&options)?;
    let family = engine.get_column_family("default").unwrap();
    let mut first = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    first.put(b"a".to_vec(), b"old".to_vec(), None)?;
    first.put(b"m".to_vec(), b"removed".to_vec(), None)?;
    first.put(b"z".to_vec(), b"kept".to_vec(), None)?;
    first.commit(WriteOptions::strict())?;
    engine.flush_cf(&family)?;
    let pinned = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    let mut second = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    second.put(b"a".to_vec(), b"new".to_vec(), None)?;
    second.delete_range(b"b".to_vec(), b"z".to_vec())?;
    second.commit(WriteOptions::strict())?;
    engine.flush_cf(&family)?;
    let before = engine.storage_verifier().verify_storage(TIMEOUT)?;
    assert_eq!(before.manifest_files_verified, 2);

    // Act
    engine.compact_all()?;

    // Assert
    assert_eq!(pinned.get(b"a")?.as_deref(), Some(b"old".as_slice()));
    assert_eq!(pinned.get(b"m")?.as_deref(), Some(b"removed".as_slice()));
    drop(pinned);
    let check = |instance: &Engine| -> MidgeResult<()> {
        let reader = instance.begin_tx(0, TransactionMode::ReadOnly)?;
        assert_eq!(reader.get(b"a")?.as_deref(), Some(b"new".as_slice()));
        assert_eq!(reader.get(b"m")?, None);
        assert_eq!(reader.get(b"z")?.as_deref(), Some(b"kept".as_slice()));
        let report = instance.storage_verifier().verify_storage(TIMEOUT)?;
        assert_eq!(report.manifest_files_verified, 1);
        assert_eq!(report.intent_entries_loaded, 0);
        Ok(())
    };
    check(&engine)?;
    engine.shutdown(TIMEOUT)?;
    let mut reopened = open(&options)?;
    check(&reopened)?;
    reopened.shutdown(TIMEOUT)?;
    verify_layout(directory.path())
}

#[test]
fn should_leave_a_legacy_directory_untouched_when_claiming_selected_storage() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let marker = directory.path().join(files::FORMAT);
    let contents = b"midge-format-version=10\n";
    std::fs::write(&marker, contents)?;
    let options = OpenOptions::local(directory.path()).build()?;

    // Act
    let result = open(&options);

    // Assert
    assert!(matches!(result, Err(MidgeError::CompatibilityError(_))));
    assert_eq!(std::fs::read(marker)?, contents);
    assert_eq!(std::fs::read_dir(directory.path())?.count(), 1);
    Ok(())
}

#[test]
fn should_hold_the_checked_writer_until_timed_startup_is_admitted() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let opts = OpenOptions::local(directory.path()).build()?;
    let start = Instant::now();
    let scope = DeadlineScope::new(OperationDeadline::from_start(start, TIMEOUT));
    let (mut engine, gate): (Engine, Option<StartupAdmission>) = SelectedLocalStartup {
        opts: &opts,
        scope: Some(&scope),
        start,
    }
    .try_into()?;

    // Act
    let contender = open(&opts);
    let running_before = engine
        .runtime_handle
        .lifecycle
        .running
        .load(Ordering::Acquire);
    gate.unwrap().accept()?;
    commit(&engine, b"admitted")?;

    // Assert
    assert!(matches!(contender, Err(MidgeError::LeaseHeld(_))));
    assert!(!running_before);
    assert!(engine
        .runtime_handle
        .lifecycle
        .running
        .load(Ordering::Acquire));
    assert!(engine.get_column_family("default").is_some());
    engine.shutdown(TIMEOUT)?;
    verify_layout(directory.path())
}

#[test]
fn should_replay_buffered_rows_when_the_next_strict_commit_selects_the_group() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let options = OpenOptions::local(directory.path()).build()?;
    let mut engine = open(&options)?;
    let first = write(
        &engine,
        0,
        b"buffered",
        b"earlier",
        WriteOptions::buffered(),
    )?;

    // Act
    let last = commit(&engine, b"later")?;
    let verified = engine.storage_verifier().verify_storage(TIMEOUT)?;
    engine.shutdown(TIMEOUT)?;
    let mut reopened = open(&options)?;
    let reader = reopened.begin_tx(0, TransactionMode::ReadOnly)?;

    // Assert
    assert_eq!(
        reader.get(b"buffered")?.as_deref(),
        Some(b"earlier".as_slice())
    );
    assert_eq!(reader.get(b"key")?.as_deref(), Some(b"later".as_slice()));
    assert!(last > first);
    assert!(verified.authoritative);
    assert_eq!(verified.wal_boundary, Some(last));
    assert_eq!(verified.wal_recovery_records_replayed, 2);
    drop(reader);
    reopened.shutdown(TIMEOUT)?;
    verify_layout(directory.path())
}

#[test]
fn should_flush_buffered_rows_when_the_caller_has_not_requested_a_wal_sync() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let options = OpenOptions::local(directory.path()).build()?;
    let mut engine = open(&options)?;
    let family = engine.get_column_family("default").unwrap();
    write(&engine, 0, b"key", b"buffered", WriteOptions::buffered())?;

    // Act
    engine.flush_cf(&family)?;
    let verified = engine.storage_verifier().verify_storage(TIMEOUT)?;
    engine.shutdown(TIMEOUT)?;
    let mut reopened = open(&options)?;
    let reader = reopened.begin_tx(0, TransactionMode::ReadOnly)?;

    // Assert
    assert_eq!(reader.get(b"key")?.as_deref(), Some(b"buffered".as_slice()));
    assert_eq!(verified.sst_files_verified, 1);
    assert_eq!(verified.intent_entries_loaded, 0);
    drop(reader);
    reopened.shutdown(TIMEOUT)?;
    verify_layout(directory.path())
}

#[test]
fn should_keep_family_incarnations_isolated_when_recreating_and_reopening() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let options = OpenOptions::local(directory.path())
        .background_compaction_for_testing(false)
        .build()?;
    let mut engine = open(&options)?;
    let old = engine.create_column_family("events")?;
    write(&engine, old.id(), b"key", b"old", WriteOptions::strict())?;
    let safe_drop = engine.drop_column_family(old.id());
    engine.flush_cf(&old)?;
    let pinned = engine.begin_tx(old.id(), TransactionMode::ReadOnly)?;

    // Act
    engine.drop_column_family(old.id())?;
    let live = engine.create_column_family("events")?;
    let empty = engine.begin_tx(live.id(), TransactionMode::ReadOnly)?;
    write(&engine, live.id(), b"key", b"new", WriteOptions::buffered())?;
    let abandoned = engine.create_column_family("temporary")?;
    engine.drop_column_family(abandoned.id())?;
    assert_eq!(pinned.get(b"key")?.as_deref(), Some(b"old".as_slice()));
    assert_eq!(empty.get(b"key")?, None);
    drop((pinned, empty));
    engine.shutdown(TIMEOUT)?;
    let mut reopened = open(&options)?;
    let current = reopened.get_column_family("events").unwrap();
    let next = reopened.create_column_family("temporary")?;
    let reader = reopened.begin_tx(current.id(), TransactionMode::ReadOnly)?;

    // Assert
    assert!(matches!(
        safe_drop,
        Err(MidgeError::UnflushedDataPresent { .. })
    ));
    assert!(live.id() > old.id());
    assert_eq!(current.id(), live.id());
    assert!(next.id() > abandoned.id());
    assert_eq!(reader.get(b"key")?.as_deref(), Some(b"new".as_slice()));
    assert!(reopened
        .begin_tx(old.id(), TransactionMode::ReadOnly)
        .is_err());
    drop(reader);
    reopened.shutdown(TIMEOUT)?;
    verify_layout(directory.path())
}

#[test]
fn should_require_a_flush_for_unlogged_rows_when_a_later_sync_advances_the_wal() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let source = directory.path().join("source");
    let backup = directory.path().join("backup");
    let options = OpenOptions::local(&source).build()?;
    let mut engine = open(&options)?;
    let family = engine.get_column_family("default").unwrap();
    write(
        &engine,
        0,
        b"unlogged",
        b"earlier",
        WriteOptions::best_effort(),
    )?;
    let last = commit(&engine, b"later")?;

    // Act
    let denied = engine.backup_to(&backup, TIMEOUT);
    assert!(!backup.try_exists()?);
    engine.flush_cf(&family)?;
    let captured = engine.backup_to(&backup, TIMEOUT)?;
    engine.shutdown(TIMEOUT)?;
    let mut reopened = open(&options)?;
    let reader = reopened.begin_tx(0, TransactionMode::ReadOnly)?;

    // Assert
    assert!(matches!(denied, Err(MidgeError::WriteStall(_))));
    assert_eq!(captured.durability_frontier, last);
    assert_eq!(
        reader.get(b"unlogged")?.as_deref(),
        Some(b"earlier".as_slice())
    );
    assert_eq!(reader.get(b"key")?.as_deref(), Some(b"later".as_slice()));
    drop(reader);
    reopened.shutdown(TIMEOUT)?;
    verify_layout(&source)
}

#[test]
fn should_account_for_selected_readers_when_flushing_under_a_shared_limit() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let limit = 8 * 1024 * 1024;
    let options = OpenOptions::local(directory.path())
        .memory_budget(crate::MemoryBudget::Bytes(limit))
        .background_compaction_for_testing(false)
        .build()?;
    let mut engine = open(&options)?;
    let family = engine.get_column_family("default").unwrap();
    commit(&engine, b"value")?;

    // Act
    engine.flush_cf(&family)?;
    let flushed = engine
        .metrics()
        .get_runtime_metrics()?
        .memory_budget
        .unwrap();
    engine.shutdown(TIMEOUT)?;
    let mut reopened = open(&options)?;
    let reader = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
    let row = reader.get(b"key")?;
    let restored = reopened
        .metrics()
        .get_runtime_metrics()?
        .memory_budget
        .unwrap();

    // Assert
    assert_eq!(row.as_deref(), Some(b"value".as_slice()));
    for snapshot in [flushed, restored] {
        assert!(snapshot.read_bytes > 0, "{snapshot:?}");
        assert_eq!(snapshot.flush_bytes, 0);
        assert_eq!(snapshot.limit_bytes, limit);
        assert!(snapshot.peak_bytes <= limit);
    }
    drop(reader);
    reopened.shutdown(TIMEOUT)
}
