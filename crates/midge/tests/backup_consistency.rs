//! Consistent backup capture and validation before restore publication.

use cntryl_midge::{
    Engine, MidgeError, OpenOptions, StorageVerifier, TransactionMode, WriteOptions,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[test]
fn should_require_a_flush_before_backing_up_unlogged_writes() -> cntryl_midge::MidgeResult<()> {
    for cloud in [false, true] {
        // Arrange
        let directory = tempfile::tempdir()?;
        let source = directory.path().join("source");
        let artifact = directory.path().join("backup");
        let target = directory.path().join("restored");
        let options = |path: &std::path::Path| {
            if cloud {
                OpenOptions::cloud_simulated(path, "bucket", "prefix")
            } else {
                OpenOptions::local(path)
            }
            .background_compaction(false)
            .transaction_memory_pool_size(8 * 1024)
            .build()
        };
        let timeout = Duration::from_secs(10);
        let engine = Engine::open(options(&source)?)?;
        let family = engine.create_column_family("unlogged")?;
        let value = vec![7; 16 * 1024];
        let mut unlogged = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        unlogged.put(b"small".to_vec(), b"value".to_vec(), None)?;
        unlogged.commit(WriteOptions::best_effort())?;
        let mut spilled = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        spilled.put(b"large".to_vec(), value.clone(), None)?;
        let first = spilled.commit_with_sequence(WriteOptions::best_effort())?;
        let mut logged = engine.begin_tx(0, TransactionMode::ReadWrite)?;
        logged.put(b"later".to_vec(), b"logged".to_vec(), None)?;
        let latest = logged.commit_with_sequence(if cloud {
            WriteOptions::cloud_strict()
        } else {
            WriteOptions::sync()
        })?;
        assert!(latest > first);

        // Act
        let result = engine.backup_to(&artifact, timeout);

        // Assert
        assert!(
            matches!(&result, Err(MidgeError::WriteStall(stall))
            if stall.reason() == cntryl_midge::WriteStallReason::Deferred
                && stall.family().is_some()
                && stall.message().contains("best_effort")
                && stall.message().contains("flush")),
            "{result:?}"
        );
        assert!(!artifact.exists());
        engine.flush_cf(&family)?;
        let layout = engine.metrics().get_storage_layout()?;
        assert_eq!(
            layout.health,
            cntryl_midge::EngineHealth::Healthy,
            "cloud={cloud}"
        );
        let backup = engine.backup_to(&artifact, timeout)?;
        assert_eq!(backup.durability_frontier, latest);
        let restored = options(&target)?;
        Engine::restore_backup(&artifact, restored.clone())?;
        let reopened = Engine::open(restored)?;
        let read = reopened.begin_tx(family.id(), TransactionMode::ReadOnly)?;
        assert_eq!(read.get(b"small")?.as_deref(), Some(b"value".as_slice()));
        assert_eq!(read.get(b"large")?.as_deref(), Some(value.as_slice()));
        let logged = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
        assert_eq!(logged.get(b"later")?.as_deref(), Some(b"logged".as_slice()));
    }
    Ok(())
}

#[test]
fn should_refuse_restore_when_the_cloud_backup_uses_a_future_format(
) -> cntryl_midge::MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let artifact = directory.path().join("backup");
    let options = |name: &str| {
        OpenOptions::cloud_simulated(directory.path().join(name), "bucket", "prefix").build()
    };
    let engine = Engine::open(options("source")?)?;
    let mut write = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    write.put(b"key".to_vec(), b"durable".to_vec(), None)?;
    write.commit(WriteOptions::cloud_strict())?;
    engine.backup_to(&artifact, Duration::from_secs(10))?;
    let marker = artifact.join("CUT");
    let mut bytes = std::fs::read(&marker)?;
    bytes[..8].copy_from_slice(b"MDGEBK13");
    let end = bytes.len() - 4;
    let checksum = crc32c::crc32c(&bytes[..end]);
    bytes[end..].copy_from_slice(&checksum.to_le_bytes());
    std::fs::write(&marker, &bytes)?;

    // Act
    let result = Engine::restore_backup(&artifact, options("restored")?);

    // Assert
    assert!(
        matches!(
            result,
            Err(MidgeError::Corruption(_) | MidgeError::CompatibilityError(_))
        ),
        "{result:?}"
    );
    assert!(!directory.path().join("restored").exists());
    assert_eq!(std::fs::read(marker)?, bytes);
    Ok(())
}

#[test]
fn should_refuse_to_rebuild_a_damaged_cloud_backup_control_from_intact_objects(
) -> cntryl_midge::MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let artifact = directory.path().join("backup");
    let options = |name: &str| {
        OpenOptions::cloud_simulated(directory.path().join(name), "bucket", "prefix").build()
    };
    let engine = Engine::open(options("source")?)?;
    let mut write = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    write.put(b"key".to_vec(), b"durable".to_vec(), None)?;
    write.commit(WriteOptions::cloud_strict())?;
    engine.backup_to(&artifact, Duration::from_secs(10))?;
    let control = artifact.join("cloud_store/midge_primary_lease.json");
    let mut bytes = std::fs::read(&control)?;
    bytes[0] ^= 1;
    std::fs::write(&control, &bytes)?;

    // Act
    let result = Engine::restore_backup(&artifact, options("restored")?);

    // Assert
    assert!(
        matches!(result, Err(MidgeError::Corruption(_))),
        "{result:?}"
    );
    assert!(!directory.path().join("restored").exists());
    assert_eq!(std::fs::read(control)?, bytes);
    Ok(())
}

#[test]
fn should_capture_backup_when_snapshot_pins_retired_compaction_input() {
    // Arrange
    let directory = tempfile::tempdir().expect("test directory");
    let source = directory.path().join("source");
    let artifact = directory.path().join("backup");
    let target = directory.path().join("restored");
    let engine =
        Engine::open(OpenOptions::local(&source).build().expect("options")).expect("open source");
    let family = engine.get_column_family("default").expect("default family");
    commit_value(&engine, family.id(), b"key", b"old");
    engine.flush_cf(&family).expect("flush old value");
    let before = engine.metrics().get_storage_layout().expect("first layout");
    let pinned_file = &before.levels[0].files[0].name;
    let snapshot = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("pin old value");
    for value in [b"mid", b"new"] {
        commit_value(&engine, family.id(), b"key", value);
        engine.flush_cf(&family).expect("flush newer value");
    }
    engine.compact_all().expect("compact overlapping versions");
    let after = engine
        .metrics()
        .get_storage_layout()
        .expect("compacted layout");
    assert!(after.obsolete_files.contains(pinned_file));
    assert!(source.join(pinned_file).is_file());

    // Act
    let backup = engine.backup_to(&artifact, std::time::Duration::from_secs(10));

    // Assert
    backup.expect("capture healthy cut while its predecessor remains pinned");
    assert_eq!(after.health, cntryl_midge::EngineHealth::Healthy);
    assert_eq!(
        snapshot.get(b"key").unwrap().as_deref(),
        Some(b"old".as_slice())
    );
    let options = OpenOptions::local(&target)
        .build()
        .expect("restore options");
    Engine::restore_backup(&artifact, options.clone()).expect("restore current cut");
    let restored = Engine::open(options).expect("reopen backup");
    let tx = restored
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("read backup");
    assert_eq!(tx.get(b"key").unwrap().as_deref(), Some(b"new".as_slice()));
}

#[test]
fn should_preserve_cross_family_frontier_given_concurrent_backup_capture() {
    // Arrange
    let directory = tempfile::tempdir().expect("test directory");
    let source = directory.path().join("source");
    let artifact = directory.path().join("backup");
    let restored_path = directory.path().join("restored");
    let engine =
        Engine::open(OpenOptions::local(&source).build().expect("options")).expect("source engine");
    let events = engine.create_column_family("events").expect("events CF");
    let checkpoint = engine
        .create_column_family("checkpoint")
        .expect("checkpoint CF");
    commit_value(&engine, events.id(), &0_u64.to_be_bytes(), b"event");
    commit_value(&engine, checkpoint.id(), b"frontier", &0_u64.to_be_bytes());
    engine.flush_cf(&events).expect("flush event baseline");
    engine
        .flush_cf(&checkpoint)
        .expect("flush checkpoint baseline");
    let running = std::sync::Arc::new(AtomicBool::new(true));
    let writer_running = std::sync::Arc::clone(&running);
    let (writer_started_tx, writer_started_rx) = std::sync::mpsc::sync_channel(1);
    let writer_engine = &engine;
    let writer = std::thread::scope(|scope| {
        let handle = scope.spawn(move || {
            let mut next = 1_u64;
            while writer_running.load(Ordering::Acquire) {
                commit_value(writer_engine, events.id(), &next.to_be_bytes(), b"event");
                commit_value(
                    writer_engine,
                    checkpoint.id(),
                    b"frontier",
                    &next.to_be_bytes(),
                );
                if next == 1 {
                    let _ = writer_started_tx.send(());
                }
                next += 1;
            }
        });

        // Act
        let writer_started = writer_started_rx.recv_timeout(std::time::Duration::from_secs(30));
        let backup = engine.backup_to(&artifact, std::time::Duration::from_secs(10));
        running.store(false, Ordering::Release);
        handle.join().expect("writer thread");
        writer_started.expect("writer committed first event and checkpoint");
        let backup = backup.expect("capture backup");
        assert!(backup
            .objects
            .iter()
            .any(|object| std::path::Path::new(&object.path)
                .extension()
                .is_some_and(|ext| ext == "sst")
                && artifact.join(&object.path).is_file()));
        backup
    });
    assert!(writer.durability_frontier > 0);
    drop(engine);

    let options = OpenOptions::local(&restored_path)
        .build()
        .expect("restore options");
    Engine::restore_backup(&artifact, options).expect("restore backup");
    let restored = Engine::open(OpenOptions::local(&restored_path).build().expect("options"))
        .expect("open restored engine");
    let events = restored
        .get_column_family("events")
        .expect("restored events CF");
    let checkpoint = restored
        .get_column_family("checkpoint")
        .expect("restored checkpoint CF");
    let checkpoint_tx = restored
        .begin_tx(checkpoint.id(), TransactionMode::ReadOnly)
        .expect("read checkpoint");
    let frontier = checkpoint_tx
        .get(b"frontier")
        .expect("read checkpoint value")
        .map(|bytes| u64::from_be_bytes(bytes.as_ref().try_into().expect("frontier bytes")))
        .expect("backup must retain its committed checkpoint");
    let events_tx = restored
        .begin_tx(events.id(), TransactionMode::ReadOnly)
        .expect("read events");

    // Assert
    assert!(
        frontier >= 1,
        "backup began after event 1 and its checkpoint committed"
    );
    for sequence in 0..=frontier {
        assert_eq!(
            events_tx
                .get(&sequence.to_be_bytes())
                .expect("read event")
                .as_deref(),
            Some(b"event".as_slice()),
            "restored checkpoint {frontier} points past missing event {sequence}"
        );
    }
}

#[test]
fn should_leave_restore_target_absent_given_corrupt_backup_object() {
    // Arrange
    let directory = tempfile::tempdir().expect("test directory");
    let source = directory.path().join("source");
    let artifact = directory.path().join("backup");
    let target = directory.path().join("restored");
    let engine =
        Engine::open(OpenOptions::local(&source).build().expect("options")).expect("source engine");
    engine
        .backup_to(&artifact, std::time::Duration::from_secs(10))
        .expect("capture backup");
    drop(engine);
    let object = artifact.join("CUT");
    assert!(object.is_file());
    std::fs::write(object, b"corrupt").expect("corrupt object");

    // Act
    let options = OpenOptions::local(&target)
        .build()
        .expect("restore options");
    let result = Engine::restore_backup(&artifact, options);

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert!(!target.exists());
}

#[test]
fn should_not_publish_backup_given_corrupt_source_sst() {
    // Arrange
    let directory = tempfile::tempdir().expect("test directory");
    let source = directory.path().join("source");
    let artifact = directory.path().join("backup");
    let engine =
        Engine::open(OpenOptions::local(&source).build().expect("options")).expect("source engine");
    let default = engine.get_column_family("default").expect("default CF");
    commit_value(&engine, default.id(), b"key", b"value");
    engine.flush_cf(&default).expect("flush SST");
    let sst = std::fs::read_dir(&source)
        .expect("list SST directory")
        .map(|entry| entry.expect("read SST directory entry"))
        .map(|entry| entry.path())
        .find(|path| path.extension().is_some_and(|extension| extension == "sst"))
        .expect("flushed SST");
    let mut bytes = std::fs::read(&sst).expect("read SST");
    *bytes.last_mut().expect("non-empty SST") ^= 1;
    std::fs::write(sst, bytes).expect("corrupt SST");
    assert!(StorageVerifier::verify_path(&source).is_err());

    // Act
    let result = engine.backup_to(&artifact, std::time::Duration::from_secs(10));

    // Assert
    assert!(result.is_err(), "corrupt source must not produce a backup");
    assert!(!artifact.exists());
}

#[test]
fn should_leave_restore_target_absent_given_incomplete_backup_artifact() {
    // Arrange
    let directory = tempfile::tempdir().expect("test directory");
    let source = directory.path().join("source");
    let artifact = directory.path().join("backup");
    let target = directory.path().join("restored");
    let engine =
        Engine::open(OpenOptions::local(&source).build().expect("options")).expect("source engine");
    let inventory = engine
        .backup_to(&artifact, std::time::Duration::from_secs(10))
        .expect("capture backup");
    drop(engine);
    let first_object = inventory.objects.first().expect("captured object");
    std::fs::remove_file(artifact.join(&first_object.path))
        .expect("remove object to interrupt artifact copy");

    // Act
    let options = OpenOptions::local(&target)
        .build()
        .expect("restore options");
    let result = Engine::restore_backup(&artifact, options);

    // Assert
    assert!(result.is_err());
    assert!(!target.exists());
    assert!(std::fs::read_dir(directory.path())
        .expect("temporary directories")
        .all(|entry| !entry
            .expect("directory entry")
            .file_name()
            .to_string_lossy()
            .starts_with(".midge-restore-")));
}

#[test]
fn should_restore_split_cloud_simulation_layout_given_valid_backup() -> cntryl_midge::MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let source = directory.path().join("source");
    let artifact = directory.path().join("backup");
    let copy = directory.path().join("portable");
    let target = directory.path().join("restored");
    let options =
        |path: &std::path::Path| OpenOptions::cloud_simulated(path, "bucket", "prefix").build();
    let engine = Engine::open(options(&source)?)?;
    let default = engine.get_column_family("default").expect("default family");
    let mut table = engine.begin_tx(default.id(), TransactionMode::ReadWrite)?;
    table.put(b"key".to_vec(), b"value".to_vec(), None)?;
    table.commit(WriteOptions::cloud_async())?;
    engine.flush_cf(&default)?;
    let mut wal = engine.begin_tx(default.id(), TransactionMode::ReadWrite)?;
    wal.put(b"tail".to_vec(), b"logged".to_vec(), None)?;
    let through = wal.commit_with_sequence(WriteOptions::cloud_strict())?;
    let staging_object = "cloud_store/wal/.unpublished.tmp";
    std::fs::write(source.join(staging_object), b"partial WAL")?;
    let timeout = Duration::from_secs(10);
    let inventory = engine.backup_to(&artifact, timeout)?;
    assert_eq!(inventory.durability_frontier, through);
    assert_eq!(inventory.database_format_version, 12);
    assert!(inventory
        .objects
        .iter()
        .all(|object| { object.path != staging_object && !object.path.starts_with("cache/") }));
    for prefix in ["cloud_store/sst/", "cloud_store/wal/", "cloud_store/roots/"] {
        assert!(inventory
            .objects
            .iter()
            .any(|object| object.path.starts_with(prefix)));
    }
    // A raw copy has new host file IDs. The backup must be self-contained
    // and must rebind the restored selection to the new provider generations.
    for object in &inventory.objects {
        let destination = copy.join(&object.path);
        std::fs::create_dir_all(destination.parent().unwrap())?;
        std::fs::copy(artifact.join(&object.path), destination)?;
    }
    drop(engine);

    // Act
    let restored_inventory = Engine::restore_backup(&copy, options(&target)?)?;
    assert!(!target.join("cache").exists());
    let restored = Engine::open(options(&target)?)?;
    let report = restored.storage_verifier().verify_storage(timeout)?;
    let transaction = restored.begin_tx(default.id(), TransactionMode::ReadOnly)?;

    // Assert
    assert_eq!(inventory, restored_inventory);
    assert!(restored.is_primary_lease_healthy());
    assert_eq!(report.sst_files_verified, 1);
    assert!(report.wal_recovery_records_replayed > 0);
    assert_eq!(
        transaction.get(b"key")?.as_deref(),
        Some(b"value".as_slice())
    );
    assert_eq!(
        transaction.get(b"tail")?.as_deref(),
        Some(b"logged".as_slice())
    );
    Ok(())
}

fn commit_value(engine: &Engine, cf_id: u32, key: &[u8], value: &[u8]) {
    loop {
        let attempt = (|| {
            let mut transaction = engine.begin_tx(cf_id, TransactionMode::ReadWrite)?;
            transaction.put(key.to_vec(), value.to_vec(), None)?;
            transaction.commit(WriteOptions::sync())
        })();
        match attempt {
            Ok(()) => return,
            Err(MidgeError::Busy(_)) => std::thread::yield_now(),
            Err(error) => panic!("concurrent writer failed: {error}"),
        }
    }
}
