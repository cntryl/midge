//! What an open does to a database whose WAL is gone (#1340), and which
//! databases without a WAL must open all the same.

use cntryl_midge::{
    Engine, EngineHealth, MidgeError, OpenOptions, RecoveryPolicy, StorageVerifier,
    TransactionMode, WriteOptions,
};
use std::path::Path;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(30);

fn open(path: &Path) -> cntryl_midge::MidgeResult<Engine> {
    Engine::open(OpenOptions::local(path).build()?)
}

fn salvage(path: &Path) -> cntryl_midge::MidgeResult<Engine> {
    Engine::open(
        OpenOptions::local(path)
            .recovery_policy(RecoveryPolicy::Salvage)
            .build()?,
    )
}

fn put(engine: &Engine, key: &str, value: &str, options: WriteOptions) {
    let cf = engine.get_column_family("default").expect("default");
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin");
    tx.put(key.into(), value.into(), None).expect("put");
    tx.commit(options).expect("commit");
}

fn get(engine: &Engine, key: &str) -> Option<String> {
    let cf = engine.get_column_family("default").expect("default");
    engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("read")
        .get(key.as_bytes())
        .expect("get")
        .map(|value| String::from_utf8(value.to_vec()).expect("text"))
}

fn flush(engine: &Engine) {
    let cf = engine.get_column_family("default").expect("default");
    engine.flush_cf(&cf).expect("flush");
}

fn close(mut engine: Engine) {
    engine.shutdown(TIMEOUT).expect("shutdown");
}

/// A cleanly closed database with one flushed row and one synced row that only
/// the WAL holds.
fn closed_database() -> tempfile::TempDir {
    let directory = tempfile::tempdir().expect("directory");
    let engine = open(directory.path()).expect("open");
    put(&engine, "flushed", "value", WriteOptions::sync());
    flush(&engine);
    put(&engine, "wal-only", "value", WriteOptions::sync());
    close(engine);
    directory
}

/// Strict recovery and offline verification both refuse, and name what is
/// missing and the way out; the refusal changes nothing the next open reads.
fn assert_refused(path: &Path) {
    for _ in 0..2 {
        let verified = StorageVerifier::verify_path(path).map(|report| report.health);
        let opened = open(path).err();
        for error in [verified.err(), opened] {
            assert!(
                matches!(
                    &error,
                    Some(MidgeError::RecoveryFailed(message))
                        if message.contains("WAL") && message.contains("RecoveryPolicy::Salvage")
                ),
                "the loss was accepted silently: {error:?}"
            );
        }
    }
}

#[test]
fn should_refuse_strict_open_when_the_wal_directory_with_acknowledged_writes_is_gone() {
    // Arrange
    let directory = closed_database();
    let control = open(directory.path()).expect("control open");
    assert!(
        get(&control, "wal-only").is_some(),
        "the row survives while the WAL is there"
    );
    close(control);

    // Act
    std::fs::remove_dir_all(directory.path().join("wal")).expect("lose the WAL directory");

    // Assert
    assert_refused(directory.path());
    assert!(!directory.path().join("wal").exists());
}

#[test]
fn should_refuse_strict_open_when_the_lost_wal_held_every_row() {
    // Arrange: nothing was flushed, so no metadata names a row.
    let directory = tempfile::tempdir().expect("directory");
    let engine = open(directory.path()).expect("open");
    put(&engine, "wal-only", "value", WriteOptions::sync());
    close(engine);

    // Act
    std::fs::remove_dir_all(directory.path().join("wal")).expect("lose the WAL directory");

    // Assert
    assert_refused(directory.path());
}

#[test]
fn should_refuse_strict_open_when_the_wal_directory_lost_its_files() {
    // Arrange
    let directory = closed_database();
    let wal = directory.path().join("wal");

    // Act: as an empty mount point in its place looks.
    std::fs::remove_dir_all(&wal).expect("lose the WAL directory");
    std::fs::create_dir(&wal).expect("empty directory");

    // Assert
    assert_refused(directory.path());
}

#[test]
fn should_go_on_with_a_new_wal_when_salvage_opens_a_database_without_its_wal() {
    // Arrange
    let directory = closed_database();
    std::fs::remove_dir_all(directory.path().join("wal")).expect("lose the WAL directory");
    assert_refused(directory.path());

    // Act
    let salvaged = salvage(directory.path()).expect("salvage");
    let health = salvaged
        .metrics()
        .get_runtime_metrics()
        .expect("metrics")
        .health;
    let kept = (get(&salvaged, "flushed"), get(&salvaged, "wal-only"));
    put(&salvaged, "flushed", "overwritten", WriteOptions::sync());
    put(&salvaged, "new", "value", WriteOptions::sync());
    close(salvaged);

    // Assert: the flushed row is kept, the loss is reported, and what was
    // written since replays over the old rows under strict recovery.
    assert_eq!(kept, (Some("value".into()), None));
    assert_eq!(health, EngineHealth::SalvageMode);
    let report = StorageVerifier::verify_path(directory.path()).expect("verify");
    assert_eq!(report.health, EngineHealth::Healthy);
    let strict = open(directory.path()).expect("strict open after salvage");
    assert_eq!(get(&strict, "flushed").as_deref(), Some("overwritten"));
    assert_eq!(get(&strict, "new").as_deref(), Some("value"));
    close(strict);
}

#[test]
fn should_open_strictly_when_every_write_skipped_the_wal() {
    // Arrange: one skipped write is flushed, one is not.
    let directory = tempfile::tempdir().expect("directory");
    let engine = open(directory.path()).expect("open a new database");
    put(&engine, "flushed", "value", WriteOptions::best_effort());
    flush(&engine);
    put(&engine, "unflushed", "value", WriteOptions::best_effort());
    close(engine);

    // Act
    let verified = StorageVerifier::verify_path(directory.path());
    let reopened = open(directory.path()).expect("strict open");

    // Assert
    assert_eq!(verified.expect("verify").health, EngineHealth::Healthy);
    assert_eq!(get(&reopened, "flushed").as_deref(), Some("value"));
    close(reopened);
}

#[test]
fn should_open_in_memory_under_every_policy() {
    for policy in [RecoveryPolicy::Strict, RecoveryPolicy::Salvage] {
        // Arrange
        let options = OpenOptions::in_memory().recovery_policy(policy).build();

        // Act
        let engine = Engine::open(options.expect("options")).expect("open in memory");
        put(&engine, "key", "value", WriteOptions::buffered());

        // Assert: memory has no WAL to lose.
        assert_eq!(get(&engine, "key").as_deref(), Some("value"));
        assert_eq!(
            engine
                .metrics()
                .get_runtime_metrics()
                .expect("metrics")
                .health,
            EngineHealth::Healthy
        );
        close(engine);
    }
}

#[test]
fn should_tell_a_lost_wal_apart_when_format_nine_is_upgraded() {
    // Arrange: one FORMAT 9 database is whole, the other has lost its WAL.
    let whole = closed_database();
    let lost = closed_database();
    std::fs::remove_dir_all(lost.path().join("wal")).expect("lose the WAL directory");
    let before = open(whole.path()).expect("strict open before the upgrade");
    assert_eq!(get(&before, "wal-only").as_deref(), Some("value"));
    close(before);

    // Act
    let upgraded = [whole.path(), lost.path()].map(|path| {
        let options = OpenOptions::local(path).build().expect("options");
        Engine::upgrade_format_9(&options, TIMEOUT)
    });

    // Assert
    assert!(upgraded[0].is_ok(), "{upgraded:?}");
    let after = open(whole.path()).expect("strict open after the upgrade");
    assert_eq!(get(&after, "wal-only").as_deref(), Some("value"));
    close(after);
    assert_refused(lost.path());
    close(salvage(lost.path()).expect("salvage"));
    close(open(lost.path()).expect("strict open after salvage"));
}

#[test]
fn should_open_strictly_when_a_cloud_cache_has_no_wal() {
    // Arrange: a simulated cloud keeps its objects below the cache. Its
    // catalog names the WAL, so the cache may lose all of its own.
    let directory = tempfile::tempdir().expect("directory");
    let cloud = || {
        OpenOptions::cloud_simulated(directory.path(), "bucket", "missing-wal")
            .recovery_policy(RecoveryPolicy::Strict)
            .build()
            .expect("cloud options")
    };
    let engine = Engine::open(cloud()).expect("open");
    put(&engine, "flushed", "value", WriteOptions::cloud_strict());
    flush(&engine);
    put(&engine, "wal-only", "value", WriteOptions::cloud_strict());
    close(engine);

    for keep in [&["cloud_store", "FORMAT"][..], &["cloud_store"]] {
        // Act: lose the cache's WAL and metadata, then the marker as well.
        for entry in std::fs::read_dir(directory.path()).expect("list the cache") {
            let entry = entry.expect("cache entry");
            if keep.iter().any(|kept| entry.file_name() == *kept) {
                continue;
            }
            if entry.file_type().expect("file type").is_dir() {
                std::fs::remove_dir_all(entry.path()).expect("remove directory");
            } else {
                std::fs::remove_file(entry.path()).expect("remove file");
            }
        }
        let reopened = Engine::open(cloud()).expect("strict open with a cold cache");

        // Assert
        assert_eq!(get(&reopened, "flushed").as_deref(), Some("value"));
        assert_eq!(get(&reopened, "wal-only").as_deref(), Some("value"));
        close(reopened);
    }
}

/// A first open that was interrupted leaves a database without a WAL too.
#[cfg(feature = "internal-testing")]
mod interrupted_first_open {
    use super::{Engine, OpenOptions};
    use cntryl_midge::__internal::simulation::{
        CrashDevice, Fault, FaultEffect, FaultError, FaultOp,
    };
    use std::path::Path;
    use std::sync::Arc;

    fn open_on(named: &Path, device: &CrashDevice) -> cntryl_midge::MidgeResult<Engine> {
        Engine::open(
            OpenOptions::local(named)
                .filesystem_for_testing(Arc::new(device.fs()))
                .build()?,
        )
    }

    /// What a first open leaves whose `nth` call of `op` fails, and whether the
    /// open failed with it. `None` when it makes fewer calls.
    fn first_open_with_fault(op: FaultOp, nth: u64) -> Option<(CrashDevice, bool)> {
        let named = tempfile::tempdir().expect("named directory");
        let device = CrashDevice::new();
        let fault = device.inject(Fault {
            op,
            path: String::new(),
            nth,
            effect: FaultEffect::Before,
            error: FaultError::Io,
        });
        let opened = open_on(named.path(), &device);
        if !device.fired(fault) {
            return None;
        }
        let image = device.fork();
        image.disarm_faults();
        Some((image, opened.is_err()))
    }

    #[test]
    fn should_open_strictly_when_the_first_open_stopped_at_any_storage_effect() {
        let mut refused = Vec::new();
        let mut images = 0;
        for op in [
            FaultOp::CreateDirAll,
            FaultOp::Write,
            FaultOp::Sync,
            FaultOp::SyncDir,
            FaultOp::Rename,
            FaultOp::Publish,
        ] {
            // Arrange: a new database whose first open stopped.
            for nth in 1.. {
                let Some((image, stopped)) = first_open_with_fault(op, nth) else {
                    break;
                };
                if !stopped {
                    continue;
                }
                for power_loss in [None, Some(0), Some(1), Some(2)] {
                    let device = image.fork();
                    match power_loss {
                        Some(seed) => device.power_loss(seed),
                        None => device.process_crash(),
                    }
                    let files: Vec<_> = device.files().into_keys().collect();
                    // Before the marker this is no database yet, only a lease.
                    if !files.iter().any(|file| file == "FORMAT") {
                        continue;
                    }
                    images += 1;

                    // Act
                    let named = tempfile::tempdir().expect("named directory");
                    if let Err(error) = open_on(named.path(), &device) {
                        refused.push(format!(
                            "{op:?} {nth}, power loss {power_loss:?}, {files:?}: {error}"
                        ));
                    }
                }
            }
        }

        // Assert
        assert_eq!(refused, Vec::<String>::new());
        assert!(images > 20, "only {images} images were opened");
    }
}
