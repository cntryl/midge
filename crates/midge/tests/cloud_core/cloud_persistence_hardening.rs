//! Cloud WAL authority, retirement, and recovery from a missing or corrupt cache.

use crate::cloud_wal_fixture::{
    cloud_db_path, default_cf, get_cf_by_handle, get_default, put_cf, put_default,
    remote_wal_segments, reset_dir, shutdown_test_engine, wait_for_remote_wal_count_at_least,
};
use crate::common::{crash, opts_for_mode};
use crate::{private_cache_root, selected_cloud_root};
use bytes::Bytes;
use cntryl_midge::__internal::simulation::SimulatedClock;
use cntryl_midge::{Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const WAL_CHILD: &str =
    "cloud_persistence_hardening::should_abort_in_child_process_when_remote_wal_is_selected";
const WAL_PATH: &str = "MIDGE_REMOTE_WAL_DB_PATH";
const WAL_CASE: &str = "MIDGE_REMOTE_WAL_CASE";
const WAL_TRIGGER: &str = "manual::remote_wal_after_strict_ack";
const STRICT: &str = "strict";
const PREFIX: &str = "prefix";
const RANGE: &str = "range";
const SHARED: &str = "shared";
const PARTIAL: &str = "partial";

#[test]
fn should_abort_in_child_process_when_remote_wal_is_selected() {
    // Arrange
    let Some(db_path) = std::env::var_os(WAL_PATH) else {
        return;
    };
    let db_path = Path::new(&db_path);
    let case = std::env::var(WAL_CASE).unwrap();
    let engine = Engine::open(cloud_open_options(db_path)).expect("open cloud engine in child");

    // Act
    match case.as_str() {
        STRICT => put_default(
            &engine,
            b"strict-remote-key",
            b"strict-remote-value",
            WriteOptions::cloud_strict(),
        ),
        PREFIX => {
            put_default(
                &engine,
                b"prefix-key",
                b"prefix-value",
                WriteOptions::cloud_strict(),
            );
            put_default(
                &engine,
                b"truncated-key",
                b"truncated-value",
                WriteOptions::cloud_strict(),
            );
        }
        RANGE => write_range_deletion(&engine),
        SHARED => flush_one_family(&engine, db_path),
        PARTIAL => write_after_retirement(&engine, db_path),
        other => panic!("unknown WAL case {other}"),
    }

    // Assert
    assert!(selected_cloud_root(db_path).wal.is_some());
    crash::abort_at_trigger(&case, WAL_TRIGGER);
}

#[test]
fn should_recover_cloud_strict_write_from_authoritative_remote_wal_after_local_cache_loss() {
    // Arrange
    let opts = opts_for_mode("cloud");
    let db_path = cloud_db_path(&opts);
    let options = crash_after_wal(&db_path, STRICT);

    // Act
    let reopened = Engine::open(options).expect("reopen cloud engine");

    // Assert
    assert_eq!(
        get_default(&reopened, b"strict-remote-key"),
        Some(Bytes::from_static(b"strict-remote-value"))
    );
    shutdown_test_engine(reopened);
}

#[test]
fn should_ignore_a_torn_unselected_root_when_reopening_after_publication() {
    // Arrange
    let opts = opts_for_mode("cloud");
    let db_path = cloud_db_path(&opts);
    let engine = Engine::open(opts.clone().to_open_options()).expect("open cloud engine");
    let old = selected_cloud_root(&db_path);
    let superseded = db_path
        .join("cloud_store/roots")
        .join(hex::encode(old.identity().unwrap()));
    let mut bytes = fs::read(&superseded).expect("old root");
    put_default(&engine, b"committed", b"kept", WriteOptions::cloud_strict());
    shutdown_test_engine(engine);
    let selected = selected_cloud_root(&db_path);
    assert!(selected.generation > old.generation);
    // A writer that stopped before deleting it could leave a torn copy.
    bytes.pop().unwrap();
    fs::write(&superseded, &bytes).unwrap();
    reset_dir(&db_path.join("cache"));

    // Act
    let reopened = Engine::open(opts.to_open_options()).expect("recover selected generation");
    let next = selected_cloud_root(&db_path);

    // Assert
    assert_eq!(
        get_default(&reopened, b"committed"),
        Some(Bytes::from_static(b"kept"))
    );
    assert!(next.epoch > selected.epoch);
    assert_eq!(next.database, selected.database);
    assert_eq!(fs::read(superseded).unwrap(), bytes);
    shutdown_test_engine(reopened);
}

#[test]
fn should_fail_closed_when_selected_cloud_wal_history_is_torn() {
    // Arrange
    let opts = opts_for_mode("cloud");
    let db_path = cloud_db_path(&opts);
    let options = crash_after_wal(&db_path, PREFIX);
    let selected = selected_cloud_root(&db_path);
    let history = selected.wal.expect("published WAL history");
    let shared = db_path.join("cloud_store");
    let path = shared.join(cntryl_midge_durability::selection::local::history_path(history.id).0);
    let mut torn = fs::read(&path).expect("selected history");
    torn.pop().unwrap();
    fs::write(&path, &torn).unwrap();
    let control = shared.join("midge_primary_lease.json");
    let before = fs::read(&control).unwrap();
    // Act
    let error = expect_engine_open_error(options);

    // Assert
    assert!(matches!(error, MidgeError::Corruption(_)), "{error:?}");
    assert_eq!(fs::read(control).unwrap(), before);
    assert_eq!(fs::read(path).unwrap(), torn);
}

#[test]
fn should_retire_the_private_prefix_when_its_shared_upload_is_confirmed() {
    // Arrange
    let opts = opts_for_mode("cloud");
    let db_path = cloud_db_path(&opts);
    let mut engine = Engine::open(opts.clone().to_open_options()).expect("open cloud engine");

    // Act
    put_default(
        &engine,
        b"cloud-pruned-local-wal",
        b"remote-wal-value",
        WriteOptions::cloud_strict(),
    );
    let metrics = engine
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");
    let local = private_cache_root(&db_path);
    let remote_segments = remote_wal_segments(&db_path.join("cloud_store/wal"));
    engine
        .shutdown(std::time::Duration::from_secs(5))
        .expect("shutdown before reopen");
    reset_dir(&db_path.join("cache"));
    let reopened = Engine::open(opts.to_open_options()).expect("reopen cloud engine");

    // Assert
    assert!(
        metrics.wal_cloud_durable_seq >= metrics.current_sequence,
        "cloud-strict write should advance the cloud durability frontier"
    );
    assert!(
        local.wal.is_none(),
        "shared segment still selected by the cache"
    );
    assert!(local.anchor_sequence >= metrics.current_sequence);
    assert!(
        !remote_segments.is_empty(),
        "authoritative remote WAL segment should remain available"
    );
    assert_eq!(
        get_default(&reopened, b"cloud-pruned-local-wal"),
        Some(Bytes::from_static(b"remote-wal-value"))
    );
    shutdown_test_engine(reopened);
}

#[test]
fn should_retire_remote_wal_when_a_cloud_table_covers_the_last_write() {
    // Arrange
    let opts = opts_for_mode("cloud");
    let db_path = cloud_db_path(&opts);
    let remote_wal_dir = db_path.join("cloud_store").join("wal");
    let options = crash_after_wal(&db_path, STRICT);
    let segments = remote_wal_segments(&remote_wal_dir);
    let [pinned] = segments.as_slice() else {
        panic!("expected one strict WAL segment, found {segments:?}");
    };
    let before = selected_cloud_root(&db_path);
    assert!(before.wal.is_some());

    // Act. The predecessor is fenced, so the new owner retires the covered
    // WAL from ROOT and then deletes it.
    let mut engine = Engine::open(options.clone()).expect("take over cloud engine");
    let sequence = engine.cloud_durable_sequence().unwrap();
    let default_cf = default_cf(&engine);
    engine.flush_cf(&default_cf).expect("flush default cf");
    wait_for_retirement(&db_path, sequence);
    wait_until_deleted(pinned);
    let after = selected_cloud_root(&db_path);
    assert!(after.epoch > before.epoch);
    assert_ne!(after.owner, before.owner);
    assert!(after.retired > before.retired);
    engine
        .shutdown(std::time::Duration::from_secs(5))
        .expect("shutdown before reopen");
    reset_dir(&db_path.join("cache"));
    let reopened = Engine::open(options).expect("reopen cloud engine");

    // Assert
    assert!(selected_cloud_root(&db_path).retired >= after.retired);
    assert_eq!(
        get_default(&reopened, b"strict-remote-key"),
        Some(Bytes::from_static(b"strict-remote-value"))
    );
    assert!(
        sst_files(&db_path.join("cache")).is_empty(),
        "reopen should read covered values without restoring full SST files"
    );
    shutdown_test_engine(reopened);
}

#[test]
fn should_ignore_reintroduced_manifest_covered_remote_wal_after_restart() {
    // Arrange
    let opts = opts_for_mode("cloud");
    let db_path = cloud_db_path(&opts);
    let remote_wal_dir = db_path.join("cloud_store").join("wal");
    let mut engine = Engine::open(opts.clone().to_open_options()).expect("open cloud engine");
    put_default(
        &engine,
        b"restart-prune-key",
        b"restart-prune-value",
        WriteOptions::cloud_strict(),
    );
    let retained_segments = wait_for_remote_wal_count_at_least(&remote_wal_dir, 1)
        .into_iter()
        .map(|path| {
            let bytes = fs::read(&path).expect("read remote WAL before simulated interruption");
            (
                path.strip_prefix(&remote_wal_dir)
                    .expect("remote WAL path below WAL root")
                    .to_owned(),
                bytes,
            )
        })
        .collect::<Vec<_>>();
    let default_cf = default_cf(&engine);
    let sequence = engine.cloud_durable_sequence().unwrap();
    engine.flush_cf(&default_cf).expect("flush covered value");
    wait_for_retirement(&db_path, sequence);
    engine
        .shutdown(Duration::from_secs(5))
        .expect("shutdown before restoring interrupted prune residue");

    fs::create_dir_all(&remote_wal_dir).expect("recreate remote WAL directory");
    for (relative_path, bytes) in retained_segments {
        let restored_path = remote_wal_dir.join(relative_path);
        fs::create_dir_all(restored_path.parent().expect("remote WAL parent"))
            .expect("restore remote WAL epoch directory");
        fs::write(restored_path, bytes).expect("restore covered remote WAL residue");
    }
    reset_dir(&db_path.join("cache"));

    // Act
    let reopened = Engine::open(opts.to_open_options()).expect("reopen cloud engine");
    let remaining = wait_for_remote_wal_count_at_least(&remote_wal_dir, 1);

    // Assert
    assert!(
        !remaining.is_empty(),
        "a WAL object reintroduced after catalog retirement should remain a harmless orphan"
    );
    assert_eq!(
        get_default(&reopened, b"restart-prune-key"),
        Some(Bytes::from_static(b"restart-prune-value"))
    );
    shutdown_test_engine(reopened);
}

fn write_range_deletion(engine: &Engine) {
    let default_cf = default_cf(engine);

    put_default(
        engine,
        b"range-10",
        b"covered-before-delete",
        WriteOptions::cloud_strict(),
    );
    put_default(
        engine,
        b"range-15",
        b"covered-before-delete",
        WriteOptions::cloud_strict(),
    );
    put_default(
        engine,
        b"range-25",
        b"outside-delete-range",
        WriteOptions::cloud_strict(),
    );
    let mut tx = engine
        .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
        .expect("begin delete-range tx");
    tx.delete_range(b"range-10".to_vec(), b"range-20".to_vec())
        .expect("delete range");
    tx.commit(WriteOptions::cloud_strict())
        .expect("commit delete range");
}

#[test]
fn should_recover_delete_range_given_remote_wal_only_when_local_cache_is_lost() {
    // Arrange
    let db_path = cloud_db_path(&opts_for_mode("cloud"));
    let options = crash_after_wal(&db_path, RANGE);
    assert_eq!(
        remote_wal_segments(&db_path.join("cloud_store/wal")).len(),
        4
    );

    // Act
    let reopened = Engine::open(options).expect("reopen cloud engine");

    // Assert
    assert_eq!(get_default(&reopened, b"range-10"), None);
    assert_eq!(get_default(&reopened, b"range-15"), None);
    assert_eq!(
        get_default(&reopened, b"range-25"),
        Some(Bytes::from_static(b"outside-delete-range"))
    );
    shutdown_test_engine(reopened);
}

fn flush_one_family(engine: &Engine, db_path: &Path) {
    let remote_wal_dir = db_path.join("cloud_store").join("wal");
    let default_cf = default_cf(engine);
    let other_cf = engine
        .create_column_family("other")
        .expect("create other cf");

    put_cf(
        engine,
        &default_cf,
        b"default-buffered",
        b"default-value",
        WriteOptions::cloud_async(),
    );
    put_cf(
        engine,
        &other_cf,
        b"other-buffered",
        b"other-value",
        WriteOptions::cloud_async(),
    );
    put_cf(
        engine,
        &default_cf,
        b"default-strict",
        b"default-strict-value",
        WriteOptions::cloud_strict(),
    );
    assert!(
        !wait_for_remote_wal_count_at_least(&remote_wal_dir, 1).is_empty(),
        "shared remote WAL segment should exist before partial flush"
    );

    engine.flush_cf(&default_cf).expect("flush default cf");
    wait_for_no_remote_wal_prune(&remote_wal_dir);
}

#[test]
fn should_preserve_remote_wal_when_unflushed_column_family_still_depends_on_it_given_partial_gc() {
    // Arrange
    let db_path = cloud_db_path(&opts_for_mode("cloud"));
    let options = crash_after_wal(&db_path, SHARED);

    // Act
    let reopened = Engine::open(options).expect("reopen cloud engine");

    // Assert
    assert_eq!(
        get_default(&reopened, b"default-buffered"),
        Some(Bytes::from_static(b"default-value"))
    );
    assert_eq!(
        get_default(&reopened, b"default-strict"),
        Some(Bytes::from_static(b"default-strict-value"))
    );
    assert_eq!(
        get_cf(&reopened, "other", b"other-buffered"),
        Some(Bytes::from_static(b"other-value")),
        "unflushed column family data should still recover from retained remote WAL"
    );
    shutdown_test_engine(reopened);
}

fn write_after_retirement(engine: &Engine, db_path: &Path) {
    let remote_wal_dir = db_path.join("cloud_store").join("wal");
    let default_cf = default_cf(engine);

    put_default(
        engine,
        b"covered-before-partial-cleanup",
        b"covered-value",
        WriteOptions::cloud_strict(),
    );
    assert!(
        !wait_for_remote_wal_count_at_least(&remote_wal_dir, 1).is_empty(),
        "first strict write should create remote WAL before flush"
    );
    let sequence = engine.cloud_durable_sequence().unwrap();
    engine.flush_cf(&default_cf).expect("flush covered value");
    wait_for_retirement(db_path, sequence);
    crate::cloud_wal_fixture::wait_for_remote_wal_condition(&remote_wal_dir, <[PathBuf]>::is_empty);

    // A later strict write remains WAL-backed after the earlier segment was pruned.
    put_default(
        engine,
        b"retained-after-partial-cleanup",
        b"retained-value",
        WriteOptions::cloud_strict(),
    );
    let selected = selected_cloud_root(db_path);
    assert!(selected.anchor_sequence >= sequence);
    assert!(selected.wal.is_some(), "new strict write must be selected");
}

#[test]
fn should_recover_partial_remote_wal_cleanup_given_mixed_flush_state_when_reopening() {
    // Arrange
    let db_path = cloud_db_path(&opts_for_mode("cloud"));
    let options = crash_after_wal(&db_path, PARTIAL);
    assert_eq!(
        remote_wal_segments(&db_path.join("cloud_store/wal")).len(),
        1
    );

    // Act
    let reopened = Engine::open(options).expect("reopen cloud engine");

    // Assert
    assert_eq!(
        get_default(&reopened, b"covered-before-partial-cleanup"),
        Some(Bytes::from_static(b"covered-value")),
        "covered data should recover from cloud SST after its remote WAL was pruned"
    );
    assert_eq!(
        get_default(&reopened, b"retained-after-partial-cleanup"),
        Some(Bytes::from_static(b"retained-value")),
        "later unflushed data should recover from the retained remote WAL"
    );
    shutdown_test_engine(reopened);
}

#[test]
fn should_reject_sync_buffered_options_given_cloud_storage_when_committing() {
    // Arrange
    let opts = opts_for_mode("cloud");
    let engine = Engine::open(opts.clone().to_open_options()).expect("open cloud engine");

    // Act
    let default_cf = default_cf(&engine);
    let mut tx = engine
        .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
        .expect("begin write tx");
    tx.put(b"sync-local-only".to_vec(), b"sync-value".to_vec(), None)
        .expect("put sync-local-only value");
    let error = tx
        .commit(WriteOptions::sync())
        .expect_err("sync() should be rejected for cloud-backed storage");

    // Assert
    assert!(
        matches!(error, MidgeError::InvalidArgument(message) if message.contains("local-only"))
    );
    shutdown_test_engine(engine);
}

#[test]
fn should_refuse_corrupt_authoritative_remote_wal_without_mutating_it() {
    // Arrange
    let opts = opts_for_mode("cloud");
    let db_path = cloud_db_path(&opts);
    let options = crash_after_wal(&db_path, PREFIX);

    let remote_wal_dir = db_path.join("cloud_store").join("wal");
    let corrupt_remote_wal = remote_wal_segments(&remote_wal_dir)
        .into_iter()
        .max()
        .expect("remote WAL object to corrupt");
    fs::write(&corrupt_remote_wal, b"broken").unwrap();
    let corrupt_authoritative_bytes =
        fs::read(&corrupt_remote_wal).expect("read corrupt authoritative WAL bytes");
    // Act
    let Err(strict_error) = Engine::open(options) else {
        panic!("strict cloud reopen should fail on corrupt authoritative WAL");
    };
    // Assert
    match strict_error {
        MidgeError::Corruption(message) if message.contains("sealed WAL") => {}
        other => panic!("expected strict recovery failure, got: {other:?}"),
    }
    assert!(
        corrupt_remote_wal.exists(),
        "refused startup must retain corrupt authoritative WAL"
    );
    assert_eq!(
        fs::read(&corrupt_remote_wal).expect("read retained corrupt authoritative WAL"),
        corrupt_authoritative_bytes,
        "strict refusal must retain corrupt authoritative WAL byte-for-byte"
    );
}

// A clean shutdown checkpoints active memtables and can reclaim this WAL.
fn crash_after_wal(db_path: &Path, case: &str) -> OpenOptions {
    let current_exe = std::env::current_exe().expect("current test executable");
    let mut command = Command::new(current_exe);
    command
        .arg("--exact")
        .arg(WAL_CHILD)
        .arg("--nocapture")
        .arg("--test-threads=1")
        .env(WAL_PATH, db_path)
        .env(WAL_CASE, case);
    crash::run_child_expect_abort(&mut command, case, WAL_TRIGGER, db_path);
    assert!(selected_cloud_root(db_path).wal.is_some());
    let tables = crate::cloud_sst_fixture::sst_object_names(&db_path.join("cloud_store/sst"));
    assert_eq!(tables.is_empty(), matches!(case, STRICT | PREFIX | RANGE));
    reset_dir(&db_path.join("cache"));
    let clock = SimulatedClock::new();
    clock.advance(Duration::from_mins(20));
    OpenOptions::cloud_simulated(db_path, "test-bucket", "test-prefix/")
        .lease_clock_for_testing(Arc::new(clock))
        .build()
        .unwrap()
}

#[test]
fn should_read_authoritative_remote_sst_when_reopening_after_cache_loss() {
    // Arrange
    let opts = opts_for_mode("cloud");
    let db_path = cloud_db_path(&opts);
    let mut engine = Engine::open(opts.clone().to_open_options()).expect("open cloud engine");
    let default_cf = default_cf(&engine);

    put_default(
        &engine,
        b"sst-restore-key",
        b"sst-restore-value",
        WriteOptions::best_effort(),
    );
    engine.flush_cf(&default_cf).expect("flush default cf");
    engine
        .shutdown(std::time::Duration::from_secs(5))
        .expect("shutdown before reopen");

    reset_dir(&db_path.join("cache"));

    // Act
    let reopened = Engine::open(opts.to_open_options()).expect("reopen cloud engine");

    // Assert
    assert_eq!(
        get_default(&reopened, b"sst-restore-key"),
        Some(Bytes::from_static(b"sst-restore-value"))
    );
    assert!(
        sst_files(&db_path.join("cache")).is_empty(),
        "reads should leave the full SST in authoritative cloud storage"
    );
    shutdown_test_engine(reopened);
}

#[test]
fn should_fail_strict_recovery_given_authoritative_remote_sst_missing_when_reopening() {
    // Arrange
    let opts = opts_for_mode("cloud");
    let db_path = cloud_db_path(&opts);
    let mut engine = Engine::open(opts.clone().to_open_options()).expect("open cloud engine");
    let default_cf = default_cf(&engine);

    put_default(
        &engine,
        b"missing-remote-sst-key",
        b"sst-value",
        WriteOptions::best_effort(),
    );
    engine.flush_cf(&default_cf).expect("flush default cf");
    engine
        .shutdown(std::time::Duration::from_secs(5))
        .expect("shutdown before reopen");

    let tables = sst_files(&db_path.join("cloud_store/sst"));
    assert_ne!(tables, [] as [std::path::PathBuf; 0]);
    for remote_sst in tables {
        fs::remove_file(&remote_sst).expect("delete authoritative remote sst");
    }

    // Act
    let Err(error) = Engine::open(opts.to_open_options()) else {
        panic!("strict reopen should reject missing remote sst");
    };

    // Assert
    match error {
        MidgeError::Corruption(message) => {
            assert!(
                message.contains("selected remote table is absent"),
                "expected remote SST recovery failure, got: {message}"
            );
        }
        other => panic!("expected recovery failure, got: {other:?}"),
    }
}

fn cloud_open_options(db_path: &Path) -> OpenOptions {
    OpenOptions::cloud_simulated(
        db_path.to_path_buf(),
        "test-bucket".to_string(),
        "test-prefix/".to_string(),
    )
    .build()
    .expect("build cloud options")
}

fn get_cf(engine: &Engine, name: &str, key: &[u8]) -> Option<Bytes> {
    let cf = engine
        .get_column_family(name)
        .unwrap_or_else(|| panic!("missing column family: {name}"));
    get_cf_by_handle(engine, &cf, key)
}

fn sst_files(directory: &Path) -> Vec<PathBuf> {
    fs::read_dir(directory)
        .expect("table directory")
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "sst"))
        .collect()
}

fn wait_for_retirement(directory: &Path, sequence: u64) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let root = selected_cloud_root(directory);
        if root.anchor_sequence >= sequence && root.wal.is_none() && root.retired > 0 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "no retirement through {sequence}: {root:?}"
        );
        thread::sleep(Duration::from_millis(25));
    }
}

fn wait_until_deleted(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while path.exists() {
        assert!(
            Instant::now() < deadline,
            "{} was not deleted",
            path.display()
        );
        thread::sleep(Duration::from_millis(25));
    }
}

fn wait_for_no_remote_wal_prune(dir: &Path) {
    let deadline = Instant::now() + Duration::from_millis(300);
    loop {
        let files = remote_wal_segments(dir);
        assert!(
            !files.is_empty(),
            "remote WAL segment was pruned while another column family still needed it"
        );
        if Instant::now() >= deadline {
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }
}

fn expect_engine_open_error(options: OpenOptions) -> MidgeError {
    match Engine::open(options) {
        Ok(_) => panic!("engine open unexpectedly succeeded"),
        Err(error) => error,
    }
}
