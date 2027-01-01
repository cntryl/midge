//! What an open does to a database whose WAL is gone (#1340), and which
//! databases without a WAL must open all the same.

use cntryl_midge::{
    Engine, EngineHealth, MidgeError, OpenOptions, StorageVerifier, TransactionMode, WriteOptions,
};
use cntryl_midge_core::io::RealFs;
use cntryl_midge_durability::selection::local::{salvage_wal, segment_path, WalEvidence};
use std::path::Path;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(30);

fn open(path: &Path) -> cntryl_midge::MidgeResult<Engine> {
    Engine::open(OpenOptions::local(path).build()?)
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
    put(&engine, "flushed", "value", WriteOptions::strict());
    flush(&engine);
    put(&engine, "wal-only", "value", WriteOptions::strict());
    close(engine);
    directory
}

/// Find the segment selected for the unflushed record, even when a
/// subsequent open has already started a fresh WAL.
fn wal_only_segment(path: &Path) -> u64 {
    let root = RealFs::open_existing(path).unwrap();
    let mut segment = None;
    salvage_wal(&root, |evidence| {
        let WalEvidence::Record(row) = evidence else {
            panic!("expected intact WAL evidence before damage");
        };
        if row.record.key.as_ref() == b"wal-only" {
            segment = Some(row.selected.segment);
        }
        Ok(())
    })
    .unwrap();
    segment.expect("the WAL must contain the acknowledged record")
}

/// Neither recovery nor verification may replace a missing selected WAL.
fn assert_refused(path: &Path, missing: u64) {
    let root = std::fs::read(path.join("ROOT")).unwrap();
    let name = segment_path(missing).0;
    for _ in 0..2 {
        let verified = StorageVerifier::verify_path(path).map(|report| report.health);
        let opened = open(path).err();
        for error in [verified.err(), opened] {
            assert!(
                matches!(
                    &error,
                    Some(MidgeError::Corruption(message))
                        if message.contains(&name)
                ),
                "the loss was accepted silently: {error:?}"
            );
        }
        assert_eq!(std::fs::read(path.join("ROOT")).unwrap(), root);
        assert!(!path.join(&name).exists());
    }
}

#[test]
fn should_refuse_strict_open_when_a_sealed_wal_with_acknowledged_writes_is_gone() {
    // Arrange
    let directory = closed_database();
    let control = open(directory.path()).expect("control open");
    assert!(
        get(&control, "wal-only").is_some(),
        "the row survives while the WAL is there"
    );
    close(control);
    let segment = wal_only_segment(directory.path());

    // Act
    std::fs::remove_file(directory.path().join(segment_path(segment).0)).unwrap();

    // Assert
    assert_refused(directory.path(), segment);
}

#[test]
fn should_refuse_strict_open_when_the_lost_wal_held_every_row() {
    // Arrange: nothing was flushed, so no metadata names a row.
    let directory = tempfile::tempdir().expect("directory");
    let engine = open(directory.path()).expect("open");
    put(&engine, "wal-only", "value", WriteOptions::strict());
    close(engine);
    let segment = wal_only_segment(directory.path());

    // Act
    std::fs::remove_file(directory.path().join(segment_path(segment).0)).unwrap();

    // Assert
    assert_refused(directory.path(), segment);
}

#[test]
fn should_refuse_strict_open_when_the_selected_active_wal_is_missing() {
    // Arrange
    let directory = closed_database();
    let root = RealFs::open_existing(directory.path()).unwrap();
    let selected = salvage_wal(&root, |_| Ok(())).unwrap();
    let active = selected.active.expect("selected WAL");

    // Act
    std::fs::remove_file(directory.path().join(segment_path(active.segment).0)).unwrap();

    // Assert
    assert_refused(directory.path(), active.segment);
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
fn should_open_in_memory_under_strict_recovery() {
    // Arrange
    let options = OpenOptions::in_memory().build();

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

#[test]
fn should_refuse_format_nine_before_recovery_even_when_wal_is_present_or_missing() {
    for remove_wal in [false, true] {
        // Arrange
        let database = closed_database();
        if remove_wal {
            let segment = wal_only_segment(database.path());
            std::fs::remove_file(database.path().join(segment_path(segment).0)).unwrap();
        }
        std::fs::write(database.path().join("FORMAT"), b"midge-format-version=9\n")
            .expect("mark the populated database as FORMAT 9");

        // Act
        let verification = StorageVerifier::verify_path(database.path());
        let opening = open(database.path());

        // Assert
        for error in [verification.err(), opening.err()] {
            assert!(
                matches!(error, Some(MidgeError::CompatibilityError(_))),
                "FORMAT 9 must be refused before WAL recovery; remove_wal={remove_wal}: {error:?}"
            );
        }
        assert_eq!(
            std::fs::read(database.path().join("FORMAT")).expect("read retained marker"),
            b"midge-format-version=9\n"
        );
    }
}

#[test]
fn should_open_strictly_when_a_cloud_cache_has_no_wal() {
    // Arrange: the simulator keeps the authoritative objects alongside
    // the private cache. Losing the entire cache is recoverable.
    let directory = tempfile::tempdir().expect("directory");
    let cloud = || {
        OpenOptions::cloud_simulated(directory.path(), "bucket", "missing-wal")
            .build()
            .expect("cloud options")
    };
    let engine = Engine::open(cloud()).expect("open");
    put(&engine, "flushed", "value", WriteOptions::strict());
    flush(&engine);
    put(&engine, "wal-only", "value", WriteOptions::strict());
    close(engine);

    let cache = directory.path().join("cache");
    for recreate in [false, true] {
        // Act
        std::fs::remove_dir_all(&cache).expect("remove private cache");
        if recreate {
            std::fs::create_dir(&cache).expect("empty replacement cache");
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
    use super::{close, Duration, Engine, MidgeError, OpenOptions, TIMEOUT};
    use cntryl_midge::__internal::simulation::{
        CrashDevice, Fault, FaultEffect, FaultError, FaultOp, SimulatedClock,
    };
    use std::path::Path;
    use std::sync::Arc;

    fn open_on(
        named: &Path,
        device: &CrashDevice,
        elapsed: Duration,
    ) -> cntryl_midge::MidgeResult<Engine> {
        let clock = SimulatedClock::new();
        clock.advance(elapsed);
        Engine::open(
            OpenOptions::local(named)
                .lease_ttl(TIMEOUT)
                .lease_clock_skew_tolerance_for_testing(Duration::ZERO)
                .lease_clock_for_testing(Arc::new(clock))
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
        let opened = open_on(named.path(), &device, Duration::ZERO);
        if !device.fired(fault) {
            return None;
        }
        let image = device.fork();
        image.disarm_faults();
        Some((image, opened.is_err()))
    }

    #[test]
    fn should_refuse_incomplete_selections_when_the_first_open_was_interrupted() {
        let mut saw_empty = false;
        let mut saw_complete = false;
        let mut saw_partial_marker = false;
        let mut images = 0;
        for op in [
            FaultOp::Open,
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
                    let files = device.files();
                    images += 1;
                    let named = tempfile::tempdir().expect("named directory");

                    // Act: wait out any lease left by the crashed creator.
                    let opened = open_on(named.path(), &device, TIMEOUT * 2);

                    // Assert: only publication of a complete ROOT permits
                    // takeover. A marker alone cannot authorize a new cut.
                    let context = format!(
                        "{op:?} {nth}, power loss {power_loss:?}, files {:?}",
                        files.keys()
                    );
                    if files.is_empty() || files.contains_key("ROOT") {
                        saw_empty |= files.is_empty();
                        saw_complete |= files.contains_key("ROOT");
                        let engine = opened.unwrap_or_else(|error| panic!("{context}: {error}"));
                        close(engine);
                    } else {
                        saw_partial_marker |= files.contains_key("FORMAT");
                        assert!(
                            matches!(
                                opened,
                                Err(MidgeError::Corruption(_) | MidgeError::CompatibilityError(_))
                            ),
                            "{context}: {:?}",
                            opened.err()
                        );
                        assert_eq!(device.files(), files, "{context}");
                    }
                }
            }
        }

        // Assert
        assert!(saw_empty && saw_complete && saw_partial_marker);
        assert!(images > 20, "only {images} crash images were checked");
    }
}
