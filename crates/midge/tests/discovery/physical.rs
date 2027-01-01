//! Replayable serial process-abort tuples, independent of logical shrinking.

use super::driver::{self, Backend, Fixture, ReadPath};
use crate::common::selected_cloud_root;
use cntryl_midge::__internal::simulation::SimulatedClock;
use cntryl_midge::{Engine, Query, TransactionMode, WriteOptions};
use cntryl_midge_durability::selection::Root;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

const CHILD_ENV: &str = "MIDGE_DISCOVERY_CRASH_CASE";
const CHILD_TEST: &str = "physical::should_abort_physical_history_when_child_requested";
const RESTORE_TRIGGER: &str = "midge::backup::after_restore_object_copy";
const REMOVE_COMMITTED: &str = "midge::compaction::remove_only_committed";
const COMPACTION_TRIGGERS: [&str; 3] = [
    "midge::compaction::remove_only_prepared",
    "midge::compaction::remove_only_staged",
    REMOVE_COMMITTED,
];

#[derive(Debug, Deserialize, Serialize)]
struct CrashCase {
    root: PathBuf,
    backend: Backend,
    scenario: String,
    failpoint: String,
    ordinal: usize,
}

fn options(path: &Path, backend: Backend) -> cntryl_midge::MidgeResult<cntryl_midge::OpenOptions> {
    driver::options(
        path,
        Fixture {
            backend,
            read_path: ReadPath::Resident,
        },
    )
}

fn write_options(backend: Backend) -> WriteOptions {
    if matches!(backend, Backend::Local) {
        WriteOptions::sync()
    } else {
        WriteOptions::cloud_strict()
    }
}

fn seed(path: &Path, backend: Backend) {
    let mut engine = Engine::open(options(path, backend).unwrap()).unwrap();
    let cf = engine.get_column_family("default").unwrap();
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    for index in 0..16 {
        tx.put(format!("key-{index:02}").into_bytes(), vec![42; 1024], None)
            .unwrap();
    }
    tx.commit(write_options(backend)).unwrap();
    engine.flush_cf(&cf).unwrap();
    engine.shutdown(Duration::from_secs(10)).unwrap();
}

#[derive(Default, Serialize)]
struct Counters {
    validated_aborts: usize,
    successful_reopens: usize,
    validated_scans: usize,
}

fn assert_seed_rows(rows: &[(bytes::Bytes, bytes::Bytes)]) {
    assert_eq!(rows.len(), 16);
    for (index, (key, value)) in rows.iter().enumerate() {
        assert_eq!(key.as_ref(), format!("key-{index:02}").as_bytes());
        assert_eq!(value.as_ref(), [42; 1024]);
    }
}

fn assert_restored(case: &CrashCase, counters: &mut Counters) {
    let artifact = case.root.join("backup");
    let target = case.root.join("restored");
    assert!(
        !target.exists(),
        "interrupted restore must not publish its target"
    );
    Engine::restore_backup(&artifact, options(&target, case.backend).unwrap())
        .expect("same artifact must restore after an actual process abort");
    let mut engine = Engine::open(options(&target, case.backend).unwrap()).unwrap();
    counters.successful_reopens += 1;
    let cf = engine.get_column_family("default").unwrap();
    {
        let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
        let rows = tx.scan(&Query::new()).unwrap().try_collect().unwrap();
        assert_seed_rows(&rows);
    }
    counters.validated_scans += 1;
    engine.shutdown(Duration::from_secs(10)).unwrap();
}

#[derive(Deserialize, Serialize)]
struct RetirementEvidence {
    retained_before: Root,
    retired: Root,
    retired_after_reopen: Root,
    deleted: u64,
}

fn pin_cloud_wal(engine: &Engine) {
    let idle = engine.create_column_family("idle").unwrap();
    let mut pin = engine
        .begin_tx(idle.id(), TransactionMode::ReadWrite)
        .unwrap();
    pin.put(b"pin".to_vec(), b"retained".to_vec(), None)
        .unwrap();
    pin.commit(WriteOptions::cloud_strict()).unwrap();
}

fn assert_retirement(before: &Root, after: &Root, through: u64) {
    assert_eq!(before.database, after.database);
    assert!(before.wal.is_some() && before.anchor_sequence < through);
    assert!(after.wal.is_none());
    assert!(after.retired > before.retired);
    assert!(after.anchor_sequence >= through);
    assert_ne!(before.anchor, after.anchor);
}

fn retire_cloud_wal_before_compaction(
    mut engine: Engine,
    case: &CrashCase,
    deleted: u64,
) -> Engine {
    let path = case.root.join("db");
    let retained_before = selected_cloud_root(&path);
    let idle = engine.get_column_family("idle").unwrap();
    engine.flush_cf(&idle).unwrap();
    let retired = selected_cloud_root(&path);
    assert_retirement(&retained_before, &retired, deleted);
    engine.shutdown(Duration::from_secs(10)).unwrap();
    drop(engine);
    let engine = Engine::open(options(&path, case.backend).unwrap()).unwrap();
    // A new owner can seal the predecessor's empty tail. Verify the
    // selected bytes have no rows and preserve the exact retirement cut.
    let verified = engine
        .storage_verifier()
        .verify_storage(Duration::from_secs(10))
        .unwrap();
    assert_eq!(verified.wal_recovery_records_replayed, 0);
    let proof = RetirementEvidence {
        retained_before,
        retired,
        retired_after_reopen: selected_cloud_root(&path),
        deleted,
    };
    std::fs::write(
        case.root.join("wal-retirement.json"),
        serde_json::to_vec_pretty(&proof).unwrap(),
    )
    .unwrap();
    engine
}

fn assert_empty_compaction_recovery(case: &CrashCase, counters: &mut Counters) {
    let path = case.root.join("db");
    if matches!(case.backend, Backend::CloudSimulated) {
        let evidence: RetirementEvidence =
            serde_json::from_slice(&std::fs::read(case.root.join("wal-retirement.json")).unwrap())
                .unwrap();
        assert_retirement(
            &evidence.retained_before,
            &evidence.retired,
            evidence.deleted,
        );
        let recovered = evidence.retired_after_reopen;
        assert_eq!(recovered.database, evidence.retired.database);
        assert!(recovered.epoch > evidence.retired.epoch);
        assert_eq!(recovered.retired, evidence.retired.retired);
        assert_eq!(recovered.anchor, evidence.retired.anchor);
        assert_eq!(recovered.anchor_sequence, evidence.retired.anchor_sequence);
    }
    let cache = if matches!(case.backend, Backend::CloudSimulated) {
        path.join("cache")
    } else {
        path.clone()
    };
    crate::common::crash::clear_crashed_process_acquisition_lock(&cache);
    let clock = SimulatedClock::new();
    clock.advance(Duration::from_mins(5));
    let options = driver::builder(
        &path,
        Fixture {
            backend: case.backend,
            read_path: ReadPath::Resident,
        },
    )
    .lease_clock_for_testing(std::sync::Arc::new(clock))
    .build()
    .unwrap();
    // A local writer selects a remove-only intent before its result, so both
    // restarts must finish it without consulting an old format or an SST list.
    // A cloud writer selects only the result. Before that, the inputs stay.
    let committed = case.failpoint == REMOVE_COMMITTED;
    let pending = matches!(case.backend, Backend::Local) && !committed;
    for restart in 0..2 {
        let mut engine = Engine::open(options.clone()).unwrap();
        counters.successful_reopens += 1;
        let recovery = engine.metrics().get_recovery_metrics().unwrap();
        let expected = u64::from(restart == 0 && pending);
        assert_eq!(recovery.intent_log_replay_runs, expected);
        assert_eq!(recovery.intent_log_entries_replayed, expected);
        let cf = engine.get_column_family("default").unwrap();
        let layout = engine.metrics().get_storage_layout().unwrap();
        let inputs_remain = layout
            .levels
            .iter()
            .flat_map(|level| &level.files)
            .any(|file| file.cf_id == cf.id());
        assert_eq!(inputs_remain, !pending && !committed);
        {
            let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
            let rows = tx.scan(&Query::new()).unwrap().try_collect().unwrap();
            assert!(rows.is_empty(), "obsolete values must remain deleted");
        }
        if let Some(idle) = engine.get_column_family("idle") {
            let read = engine
                .begin_tx(idle.id(), TransactionMode::ReadOnly)
                .unwrap();
            assert_eq!(
                read.get(b"pin").unwrap().as_deref(),
                Some(b"retained".as_slice())
            );
        }
        counters.validated_scans += 1;
        engine.shutdown(Duration::from_secs(10)).unwrap();
    }
}

fn run_case(case: &CrashCase, counters: &mut Counters) {
    std::fs::create_dir(&case.root).unwrap();
    let path = case.root.join("case.json");
    std::fs::write(&path, serde_json::to_vec_pretty(case).unwrap()).unwrap();
    seed(&case.root.join("db"), case.backend);
    if case.scenario == "restore_retry" {
        let mut engine =
            Engine::open(options(&case.root.join("db"), case.backend).unwrap()).unwrap();
        engine
            .backup_to(case.root.join("backup"), Duration::from_secs(10))
            .unwrap();
        engine.shutdown(Duration::from_secs(10)).unwrap();
    }
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads=1"])
        .env(CHILD_ENV, &path);
    crate::common::crash::run_child_expect_abort(
        &mut child,
        &case.scenario,
        &case.failpoint,
        &case.root,
    );
    counters.validated_aborts += 1;
    if case.scenario == "restore_retry" {
        assert_restored(case, counters);
    } else {
        assert_empty_compaction_recovery(case, counters);
    }
}

#[test]
fn should_preserve_recoverable_state_when_restore_or_empty_compaction_aborts() {
    // Arrange
    let root = std::env::var_os("MIDGE_DISCOVERY_ARTIFACT_DIR")
        .map_or_else(
            || PathBuf::from("target/discovery-031/physical"),
            PathBuf::from,
        )
        .join(uuid::Uuid::new_v4().to_string());
    std::fs::create_dir_all(&root).unwrap();
    let mut cases = Vec::new();
    for backend in [Backend::Local, Backend::CloudSimulated] {
        for (scenario, failpoint) in std::iter::once(("restore_retry", RESTORE_TRIGGER))
            .chain(COMPACTION_TRIGGERS.map(|trigger| ("empty_compaction", trigger)))
        {
            cases.push(CrashCase {
                root: root.join(format!("case-{}", cases.len())),
                backend,
                scenario: scenario.into(),
                failpoint: failpoint.into(),
                ordinal: 1,
            });
        }
    }
    std::fs::write(
        root.join("corpus.json"),
        serde_json::to_vec_pretty(&cases).unwrap(),
    )
    .unwrap();
    let mut failures = 0;

    // Act
    for case in cases {
        let mut counters = Counters::default();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_case(&case, &mut counters);
        }));
        let failure = result.as_ref().err().map(|payload| {
            payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| {
                    payload
                        .downcast_ref::<&str>()
                        .map(|message| (*message).to_owned())
                })
                .unwrap_or_else(|| "non-string panic".into())
        });
        if result.is_err() {
            failures += 1;
        }
        std::fs::write(case.root.join("outcome.json"), serde_json::to_vec_pretty(&serde_json::json!({
            "passed": result.is_ok(), "seed": super::histories::SEED,
            "backend": case.backend, "failpoint_ordinal": case.ordinal,
            "durability": if matches!(case.backend, Backend::Local) {"sync"} else {"cloud_strict"},
            "planned_reopens": if case.scenario == "empty_compaction" {2} else {1},
            "counters": counters, "failure": failure,
        })).unwrap()).unwrap();
    }

    // Assert
    assert_eq!(
        failures,
        0,
        "physical counterexamples retained under {}",
        root.display()
    );
}

#[test]
fn should_abort_physical_history_when_child_requested() {
    // Arrange
    let Some(path) = std::env::var_os(CHILD_ENV) else {
        return;
    };
    let case: CrashCase = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();

    // Act
    if case.scenario == "restore_retry" {
        crate::common::crash::configure_nth_abort_failpoint(
            &case.failpoint,
            &case.scenario,
            case.ordinal,
        );
        Engine::restore_backup(
            case.root.join("backup"),
            options(&case.root.join("restored"), case.backend).unwrap(),
        )
        .unwrap();
    } else {
        let path = case.root.join("db");
        // Hold WAL through deletion flush, then prove catalog retirement and
        // reopen before testing the named remove-only publication abort.
        crate::common::crash::configure_nth_abort_failpoint(
            &case.failpoint,
            &case.scenario,
            case.ordinal,
        );
        let engine = Engine::open(options(&path, case.backend).unwrap()).unwrap();
        if matches!(case.backend, Backend::CloudSimulated) {
            pin_cloud_wal(&engine);
        }
        let cf = engine.get_column_family("default").unwrap();
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        tx.delete_range(b"key-".to_vec(), b"key.".to_vec()).unwrap();
        let deleted = tx
            .commit_with_sequence(write_options(case.backend))
            .unwrap();
        engine.flush_cf(&cf).unwrap();
        let engine = if matches!(case.backend, Backend::CloudSimulated) {
            retire_cloud_wal_before_compaction(engine, &case, deleted)
        } else {
            engine
        };
        engine.compact_all().unwrap();
    }

    // Assert
    panic!("named crash boundary was not reached");
}

#[test]
fn should_collect_tombstone_when_live_runtime_receives_cloud_wal_retirement() {
    // Arrange: both puts and the deletion retain WAL until the explicit release.
    let scenario = fail::FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut engine = Engine::open(options(path, Backend::CloudSimulated).unwrap()).unwrap();
    pin_cloud_wal(&engine);
    let cf = engine.get_column_family("default").unwrap();
    let mut put = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    put.put(b"key-00".to_vec(), b"value".to_vec(), None)
        .unwrap();
    put.commit(WriteOptions::cloud_strict()).unwrap();
    engine.flush_cf(&cf).unwrap();
    let mut delete = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    delete
        .delete_range(b"key-".to_vec(), b"key.".to_vec())
        .unwrap();
    let deleted = delete
        .commit_with_sequence(WriteOptions::cloud_strict())
        .unwrap();
    engine.flush_cf(&cf).unwrap();
    let retained = selected_cloud_root(path);
    assert!(retained.wal.is_some());
    let delivered = "midge::cloud::after_selected_wal_retirement";
    let (tx, rx) = std::sync::mpsc::channel();
    fail::cfg_callback(delivered, move || {
        tx.send(()).unwrap();
    })
    .unwrap();

    // Act: one selected flush delivers the entire covered prefix.
    engine
        .flush_cf(&engine.get_column_family("idle").unwrap())
        .unwrap();
    rx.recv_timeout(Duration::from_secs(10))
        .expect("installed retirement receipt");
    fail::remove(delivered);
    assert_retirement(&retained, &selected_cloud_root(path), deleted);
    engine.compact_all().unwrap();

    // Assert: real compaction collects the tombstone in this same Engine.
    assert!(engine
        .metrics()
        .get_storage_layout()
        .unwrap()
        .levels
        .iter()
        .flat_map(|level| &level.files)
        .all(|file| file.cf_id != cf.id()));
    let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
    assert_eq!(
        read.scan(&Query::new()).unwrap().try_collect().unwrap(),
        Vec::<(bytes::Bytes, bytes::Bytes)>::new()
    );
    drop(read);
    engine.shutdown(Duration::from_secs(10)).unwrap();
    drop(engine);
    scenario.teardown();
    let mut reopened = Engine::open(options(path, Backend::CloudSimulated).unwrap()).unwrap();
    let cf = reopened.get_column_family("default").unwrap();
    let read = reopened
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .unwrap();
    assert_eq!(
        read.scan(&Query::new()).unwrap().try_collect().unwrap(),
        Vec::<(bytes::Bytes, bytes::Bytes)>::new()
    );
    drop(read);
    reopened.shutdown(Duration::from_secs(10)).unwrap();
}
