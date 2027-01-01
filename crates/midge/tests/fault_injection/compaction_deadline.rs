//! Public Engine ownership and recovery at a genuine compaction boundary.
//!
//! The callback holds an accepted publication worker after its actual output
//! proof succeeds. It does not simulate a provider response or socket cancel.
//! The fault-injection target runs serially because failpoints are global.

use cntryl_midge::{
    Bytes, Engine, MidgeError, MidgeResult, OpenOptions, Query, TransactionMode, WriteOptions,
};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const OUTPUT_PROVED: &str = "midge::compaction::before_control_submission";
const FAILED_OUTPUT_DELETE: &str = "midge::cloud::before_compaction_orphan_delete";
const CALLER_BUDGET: Duration = Duration::from_secs(5);
const OBSERVATION_WAIT: Duration = Duration::from_secs(10);
const HOLD_LIMIT: Duration = Duration::from_secs(30);
const CLEANUP_WAIT: Duration = Duration::from_secs(15);
const SHORT_SHUTDOWN: Duration = Duration::from_millis(100);
const BATCHES: usize = 4;
const RECORDS_PER_BATCH: usize = 16;
const OVERLAP_ANCHOR: &[u8] = b"deadline:anchor";

type Row = (Bytes, Bytes);

struct ReadSnapshot {
    points: Vec<(Bytes, Option<Bytes>)>,
    scan: Vec<Row>,
}

#[derive(Default)]
struct PublicationHold {
    released: Mutex<bool>,
    changed: Condvar,
    entered: AtomicBool,
    exits: AtomicUsize,
    exhausted: AtomicBool,
}

impl PublicationHold {
    fn wait(&self) {
        let released = self
            .released
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (released, waited) = self
            .changed
            .wait_timeout_while(released, HOLD_LIMIT, |released| !*released)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if waited.timed_out() && !*released {
            self.exhausted.store(true, Ordering::Release);
        }
        self.exits.fetch_add(1, Ordering::AcqRel);
    }

    fn release(&self) {
        *self
            .released
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        self.changed.notify_all();
    }
}

struct ReleasePublication(Arc<PublicationHold>, &'static str);

impl Drop for ReleasePublication {
    fn drop(&mut self) {
        self.0.release();
        fail::remove(self.1);
    }
}

fn install_publication_hold(
    hold: &Arc<PublicationHold>,
    boundary: &'static str,
) -> mpsc::Receiver<()> {
    let callback_hold = Arc::clone(hold);
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    fail::cfg_callback(boundary, move || {
        if !callback_hold.entered.swap(true, Ordering::AcqRel) {
            let _ = entered_tx.try_send(());
            callback_hold.wait();
        }
    })
    .expect("hold the actual output-proved publication worker");
    entered_rx
}

fn options(path: &Path) -> OpenOptions {
    OpenOptions::cloud_simulated(path, "compaction-deadline", "owned-publication")
        .background_compaction_for_testing(false)
        .storage_io_timeout_for_testing(Duration::from_secs(4))
        .runtime_response_timeout_for_testing(CALLER_BUDGET)
        .build()
        .expect("build strict filesystem-backed cloud options")
}

fn acknowledge_flushed_batches(engine: &Engine) -> MidgeResult<Vec<Row>> {
    let cf = engine
        .get_column_family("default")
        .ok_or_else(|| MidgeError::Internal("fixture default column family is missing".into()))?;
    let mut acknowledged = Vec::new();
    for batch in 0..BATCHES {
        let mut write = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        let mut rows = Vec::new();
        for index in 0..RECORDS_PER_BATCH {
            let key = Bytes::from(format!("deadline:{batch:02}:{index:03}"));
            let value = Bytes::from(format!("strict-acknowledged-value:{batch:02}:{index:03}"));
            write.put(key.to_vec(), value.to_vec(), None)?;
            rows.push((key, value));
        }
        // The shared key requires a physical merge instead of a legal move.
        write.put(OVERLAP_ANCHOR.to_vec(), batch.to_be_bytes().to_vec(), None)?;
        write.commit(WriteOptions::strict())?;
        acknowledged.extend(rows);
        engine.flush_cf(&cf)?;
    }
    acknowledged.push((
        Bytes::from_static(OVERLAP_ANCHOR),
        Bytes::copy_from_slice(&(BATCHES - 1).to_be_bytes()),
    ));
    Ok(acknowledged)
}

fn read_acknowledged(engine: &Engine, acknowledged: &[Row]) -> MidgeResult<ReadSnapshot> {
    let cf = engine
        .get_column_family("default")
        .ok_or_else(|| MidgeError::Internal("fixture default column family is missing".into()))?;
    let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
    let points = acknowledged
        .iter()
        .map(|(key, _)| read.get(key).map(|value| (key.clone(), value)))
        .collect::<MidgeResult<Vec<_>>>()?;
    let scan = read.scan(&Query::new())?.try_collect()?;
    Ok(ReadSnapshot { points, scan })
}

fn manifest_names(engine: &Engine) -> MidgeResult<BTreeSet<String>> {
    Ok(engine
        .metrics()
        .get_storage_layout()?
        .levels
        .into_iter()
        .flat_map(|level| level.files.into_iter().map(|file| file.name))
        .collect())
}

fn assert_exact_rows(observed: MidgeResult<ReadSnapshot>, acknowledged: &[Row]) {
    let observed = observed.expect("read every acknowledged row and the full keyset");
    let expected_points = acknowledged
        .iter()
        .map(|(key, value)| (key.clone(), Some(value.clone())))
        .collect::<Vec<_>>();
    assert_eq!(observed.points, expected_points);
    assert_eq!(observed.scan, acknowledged);
    assert_eq!(observed.scan.len(), BATCHES * RECORDS_PER_BATCH + 1);
}

#[test]
fn should_retain_acknowledged_inputs_when_expired_publication_remains_owned_during_shutdown() {
    // Arrange
    let boundary = OUTPUT_PROVED;
    // Act: expire the caller while the chosen physical effect stays held.
    // Assert: the shared scenario checks writer ownership and exact recovery.
    verify_expired_owned_compaction(boundary);
}

#[test]
fn should_retain_writer_ownership_while_failed_compaction_cleanup_is_held() {
    // Arrange
    let boundary = FAILED_OUTPUT_DELETE;
    // Act: expire the caller while the chosen physical effect stays held.
    // Assert: the shared scenario checks writer ownership and exact recovery.
    verify_expired_owned_compaction(boundary);
}

fn verify_expired_owned_compaction(boundary: &'static str) {
    // Arrange: each real CloudStrict acknowledgement is followed by a flush.
    let directory = tempfile::tempdir().expect("create database directory");
    let options = options(directory.path());
    let mut engine = Engine::open(options.clone()).expect("open simulated cloud engine");
    let acknowledged = acknowledge_flushed_batches(&engine).expect("acknowledge four real batches");
    let inputs = manifest_names(&engine).expect("capture authoritative input names");
    let scenario = fail::FailScenario::setup();
    if boundary == FAILED_OUTPUT_DELETE {
        fail::cfg(
            "midge::compaction::after_remote_partition_verified",
            "return",
        )
        .expect("fail the actual compute task after its first remote upload");
    }
    let hold = Arc::new(PublicationHold::default());
    let release = ReleasePublication(Arc::clone(&hold), boundary);
    let entered_rx = install_publication_hold(&hold, boundary);

    // Act: abandoning the compact response does not cancel the owned worker.
    let (entered, compact_result, caller_elapsed) = std::thread::scope(|scope| {
        let compact = scope.spawn(|| {
            let started = Instant::now();
            (engine.compact_all(), started.elapsed())
        });
        let entered = entered_rx.recv_timeout(OBSERVATION_WAIT);
        let (result, elapsed) = compact.join().expect("join bounded CompactAll caller");
        (entered, result, elapsed)
    });
    let held_layout = manifest_names(&engine);
    let held_rows = read_acknowledged(&engine, &acknowledged);
    let still_owned = hold.exits.load(Ordering::Acquire);
    let shutdown_started = Instant::now();
    let first_shutdown = engine.shutdown(SHORT_SHUTDOWN);
    let shutdown_elapsed = shutdown_started.elapsed();
    let mut contender = Engine::open(options.clone());
    hold.release();
    let final_shutdown = engine.shutdown(CLEANUP_WAIT);
    if let Ok(competing) = &mut contender {
        let _ = competing.shutdown(CLEANUP_WAIT);
    }
    let contender_error = contender.err();
    drop(release);
    scenario.teardown();
    drop(engine);
    let mut reopened =
        Engine::open(options).expect("reopen after actual worker and fencing cleanup");
    let recovered_names = manifest_names(&reopened);
    let recovered_rows = read_acknowledged(&reopened, &acknowledged);
    let reopened_shutdown = reopened.shutdown(CLEANUP_WAIT);

    // Assert: expiry starts no new manifest switch, and every ACK survives.
    entered.expect("actual output proof completed before caller expiry");
    assert!(
        matches!(compact_result, Err(MidgeError::Timeout(_))),
        "{compact_result:?}"
    );
    assert!(caller_elapsed >= CALLER_BUDGET);
    assert!(caller_elapsed < OBSERVATION_WAIT, "{caller_elapsed:?}");
    assert_eq!(inputs.len(), BATCHES);
    assert_eq!(still_owned, 0, "publisher must still own the held callback");
    assert!(
        matches!(first_shutdown, Err(MidgeError::Timeout(_))),
        "{first_shutdown:?}"
    );
    assert!(
        shutdown_elapsed < Duration::from_secs(1),
        "{shutdown_elapsed:?}"
    );
    assert!(
        matches!(contender_error, Some(MidgeError::LeaseHeld(_))),
        "{contender_error:?}"
    );
    final_shutdown.expect("released publisher must join before writer fencing releases");
    assert_eq!(hold.exits.load(Ordering::Acquire), 1);
    assert!(
        !hold.exhausted.load(Ordering::Acquire),
        "finite safety release was not used"
    );
    assert_eq!(held_layout.expect("read held manifest"), inputs);
    assert_eq!(recovered_names.expect("read recovered manifest"), inputs);
    assert_exact_rows(held_rows, &acknowledged);
    assert_exact_rows(recovered_rows, &acknowledged);
    reopened_shutdown.expect("shutdown exact recovered dataset");
}

#[test]
fn should_recover_exact_acknowledged_rows_when_manual_compaction_finishes_within_budget() {
    // Arrange
    let directory = tempfile::tempdir().expect("create database directory");
    let options = options(directory.path());
    let mut engine = Engine::open(options.clone()).expect("open healthy simulated cloud engine");
    let acknowledged = acknowledge_flushed_batches(&engine).expect("acknowledge four real batches");
    let inputs = manifest_names(&engine).expect("capture healthy input names");

    // Act
    let compact_result = engine.compact_all();
    let compacted_names = manifest_names(&engine);
    let metrics = engine.metrics().get_runtime_metrics();
    let compacted_rows = read_acknowledged(&engine, &acknowledged);
    let shutdown = engine.shutdown(CLEANUP_WAIT);
    drop(engine);
    let mut reopened = Engine::open(options).expect("reopen normally compacted dataset");
    let recovered_rows = read_acknowledged(&reopened, &acknowledged);
    let recovered_names = manifest_names(&reopened);
    let reopened_shutdown = reopened.shutdown(CLEANUP_WAIT);

    // Assert
    compact_result.expect("healthy manual compaction must complete inside its original budget");
    shutdown.expect("shutdown healthy compacted engine");
    let compacted_names = compacted_names.expect("read actual replacement manifest");
    assert_eq!(inputs.len(), BATCHES);
    assert!(!compacted_names.is_empty());
    assert!(compacted_names.is_disjoint(&inputs));
    assert_eq!(
        recovered_names.expect("read healthy recovered manifest"),
        compacted_names
    );
    let metrics = metrics.expect("read actual compaction completion metrics");
    assert!(metrics.compactions_run > 0);
    assert_eq!(metrics.compaction_failures, 0);
    assert_eq!(metrics.active_compactions, 0);
    assert_exact_rows(compacted_rows, &acknowledged);
    assert_exact_rows(recovered_rows, &acknowledged);
    reopened_shutdown.expect("shutdown healthy recovered engine");
}

const OVERLAP_CRASH_ENV: &str = "MIDGE_OVERLAP_PUBLICATION_CRASH_ROOT";
const OVERLAP_CRASH_PHASE_ENV: &str = "MIDGE_OVERLAP_PUBLICATION_CRASH_PHASE";
const OVERLAP_CRASH_CHILD: &str =
    "compaction_deadline::should_hold_overlapping_publications_for_crash_parent";
const FLUSH_UPLOADED_HOOK: &str = "midge::cloud::after_metadata_chain_upload_before_pointer_cas";
const FLUSH_INSTALLED_HOOK: &str = "midge::flush_worker::after_control_metadata_publication";

fn crash_overlap_options(path: &Path, restart: bool) -> OpenOptions {
    let clock = cntryl_midge::__internal::simulation::SimulatedClock::new();
    if restart {
        clock.advance(Duration::from_mins(5));
    }
    OpenOptions::cloud_simulated(path, "compaction-deadline", "overlap-crash")
        .lease_clock_for_testing(Arc::new(clock))
        .background_compaction_for_testing(false)
        .lease_ttl(Duration::from_secs(18))
        .lease_clock_skew_tolerance_for_testing(Duration::ZERO)
        .storage_io_timeout_for_testing(Duration::from_secs(4))
        .runtime_response_timeout_for_testing(Duration::from_secs(30))
        .build()
        .expect("build overlap crash options")
}

#[test]
fn should_hold_overlapping_publications_for_crash_parent() {
    // Arrange
    let Some(root) = std::env::var_os(OVERLAP_CRASH_ENV) else {
        return;
    };
    let root = std::path::PathBuf::from(root);
    let after_install = std::env::var(OVERLAP_CRASH_PHASE_ENV).unwrap() == "installed";
    let engine = Arc::new(Engine::open(crash_overlap_options(&root, false)).unwrap());
    acknowledge_flushed_batches(&engine).unwrap();
    let scenario = fail::FailScenario::setup();
    let (entered, received) = mpsc::sync_channel(1);
    // Capture the verified private output before it can enter the one
    // selected catalog writer. A flush can publish while compute is held.
    fail::cfg_callback(
        "midge::compaction::after_private_output_verified",
        move || {
            let _ = entered.try_send(());
            loop {
                std::thread::park();
            }
        },
    )
    .unwrap();
    // Act
    let compact_engine = Arc::clone(&engine);
    let _compact = std::thread::spawn(move || compact_engine.compact_all());
    received
        .recv_timeout(OBSERVATION_WAIT)
        .expect("compaction output durable");
    let cf = engine.get_column_family("default").unwrap();
    let mut write = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    write
        .put(
            b"overlap-crash-row".to_vec(),
            b"acknowledged".to_vec(),
            None,
        )
        .unwrap();
    write.commit(WriteOptions::strict()).unwrap();
    let marker = root.with_extension("overlap");
    let outputs: Vec<String> = std::fs::read_dir(root.join("cache"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
        })
        .map(|path| path.file_name().unwrap().to_str().unwrap().to_owned())
        .collect();
    assert!(
        !outputs.is_empty(),
        "missing verified private compaction output"
    );
    let hook = if after_install {
        FLUSH_INSTALLED_HOOK
    } else {
        FLUSH_UPLOADED_HOOK
    };
    fail::cfg_callback(hook, move || {
        // The flush is either uploaded but not selected, or has its receipt.
        // The compaction outputs were captured before the flush began.
        let temporary_marker = marker.with_extension("tmp");
        std::fs::write(&temporary_marker, serde_json::to_vec(&outputs).unwrap()).unwrap();
        std::fs::rename(temporary_marker, &marker).unwrap();
        loop {
            std::thread::park();
        }
    })
    .unwrap();
    engine.flush_cf(&cf).unwrap();
    if after_install {
        loop {
            std::thread::park();
        }
    }
    // Assert: the parent must kill the child at the selected boundary.
    drop(scenario);
    panic!("expected parent to terminate child at overlapping publications");
}

#[test]
fn should_recover_acknowledged_rows_when_killed_with_overlapping_publications() {
    // Arrange
    let phase = "uploaded";
    // Act
    assert_overlap_crash_recovery(phase);
    // Assert: the helper checks recovery and authoritative output.
}

#[test]
fn should_recover_acknowledged_flush_when_killed_after_install_with_compaction_held() {
    // Arrange
    let phase = "installed";
    // Act
    assert_overlap_crash_recovery(phase);
    // Assert: the helper checks recovery and authoritative output.
}

fn assert_overlap_crash_recovery(phase: &str) {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("db");
    let root = database.as_path();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", OVERLAP_CRASH_CHILD, "--nocapture"])
        .env(OVERLAP_CRASH_ENV, root)
        .env(OVERLAP_CRASH_PHASE_ENV, phase)
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while !root.with_extension("overlap").exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "child exited before both publication boundaries"
        );
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("overlapping publication boundaries were not reached");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    // Act: terminate the real process while both publication operations are held.
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    let unpublished_outputs: Vec<String> =
        serde_json::from_slice(&std::fs::read(root.with_extension("overlap")).unwrap()).unwrap();
    crate::common::crash::clear_crashed_process_acquisition_lock(root);
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut recovered = loop {
        match Engine::open(crash_overlap_options(root, true)) {
            Ok(engine) => break engine,
            Err(MidgeError::LeaseHeld(_)) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(error) => panic!("reopen after overlapping publication crash: {error}"),
        }
    };
    // Assert: every cloud-acknowledged value remains visible after recovery,
    // and neither publication left a prepared edit to finish.
    let recovery = recovered.metrics().get_recovery_metrics().unwrap();
    assert_eq!(recovery.intent_log_entries_replayed, 0);
    let cf = recovered.get_column_family("default").unwrap();
    let authoritative_names = manifest_names(&recovered).unwrap();
    assert!(
        unpublished_outputs
            .iter()
            .all(|name| !authoritative_names.contains(name)),
        "unselected compaction outputs gained authority after recovery"
    );
    let read = recovered
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .unwrap();
    for batch in 0..BATCHES {
        for index in 0..RECORDS_PER_BATCH {
            let key = format!("deadline:{batch:02}:{index:03}");
            let value = format!("strict-acknowledged-value:{batch:02}:{index:03}");
            assert_eq!(read.get(key.as_bytes()).unwrap(), Some(Bytes::from(value)));
        }
    }
    assert_eq!(
        read.get(OVERLAP_ANCHOR).unwrap(),
        Some(Bytes::copy_from_slice(&(BATCHES - 1).to_be_bytes()))
    );
    assert_eq!(
        read.get(b"overlap-crash-row").unwrap(),
        Some(Bytes::from_static(b"acknowledged"))
    );
    let rows: Vec<_> = read.scan(&Query::new()).unwrap().try_collect().unwrap();
    assert_eq!(rows.len(), BATCHES * RECORDS_PER_BATCH + 2);
    drop(read);
    recovered.shutdown(CLEANUP_WAIT).unwrap();
}
