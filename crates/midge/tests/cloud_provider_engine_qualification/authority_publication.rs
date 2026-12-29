//! Composed native writer takeover, late WAL completion, cleanup and recovery.
//! These three explicit schedules are not an exhaustive simulation campaign.
#[path = "authority_publication/proxy.rs"]
mod proxy;
#[path = "authority_publication/read_fencing.rs"]
mod read_fencing;

use super::*;
use cntryl_midge::{MidgeError, Query};
use cntryl_midge_durability::selection::Root;
use proxy::{Boundary, Proxy};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{mpsc, Arc};
use std::time::Instant;

const CHILD_ENV: &str = "MIDGE_AUTHORITY_RECOVERY_CONFIG";
const CHILD_TEST: &str =
    "authority_publication::should_verify_acknowledged_state_in_fresh_recovery_process";
const WAIT: Duration = Duration::from_secs(60);
const INTENT_CLEAR_HOOK: &str = "midge::compaction::before_control_submission";

#[derive(Serialize, Deserialize)]
struct RecoveryConfig {
    bucket: String,
    prefix: String,
    cache: PathBuf,
    expected: BTreeMap<String, String>,
}

struct Evidence {
    path: PathBuf,
    predecessor: Arc<proxy::Control>,
    successor: Arc<proxy::Control>,
    details: serde_json::Value,
}

impl Drop for Evidence {
    fn drop(&mut self) {
        self.details["predecessor_requests"] =
            serde_json::to_value(self.predecessor.observations()).unwrap();
        self.details["successor_requests"] =
            serde_json::to_value(self.successor.observations()).unwrap();
        let result = serde_json::to_vec_pretty(&self.details)
            .map_err(std::io::Error::other)
            .and_then(|bytes| std::fs::write(&self.path, bytes));
        if let Err(error) = result {
            eprintln!("could not retain authority fixture evidence: {error}");
        }
    }
}

#[test]
fn should_preserve_acknowledged_history_when_predecessor_wal_resumes_after_takeover_and_cleanup() {
    // Arrange
    require_sqrzl("composed-authority-publication");
    // Act
    for boundary in [
        Boundary::BeforePut,
        Boundary::AfterPut,
        Boundary::LostResponse,
    ] {
        // Assert: native operations preserve the frontier/catalog and exact
        // acknowledged history through two independent recoveries.
        run_schedule(boundary);
    }
}

#[test]
fn should_preserve_authority_when_compaction_manifest_readback_is_interrupted() {
    // Arrange
    require_sqrzl("compaction-manifest-readback");
    // Act
    eprintln!("controlled compaction manifest schedule: PUT disconnected before forwarding");
    run_compaction_manifest_schedule(Boundary::DisconnectBeforePut);
    eprintln!("controlled compaction manifest schedule: committed lost response");
    run_compaction_manifest_schedule(Boundary::LostResponse);
    eprintln!("controlled compaction manifest schedule: unproven readback");
    run_compaction_manifest_schedule(Boundary::LostResponseAndReadback);
    // Assert: each schedule checks exact metadata selection and recovered rows.
}

fn run_compaction_manifest_schedule(boundary: Boundary) {
    let _scenario = fail::FailScenario::setup();
    let mut fixture = CompactionFixture::prepare(boundary);
    fixture.arm_intent_clear_hook();
    let (result, pointer_before_clear) = fixture.interrupt_intent_clear();
    let interrupted_manifest = interrupted_manifest(&fixture);
    fixture.assert_result(result, &pointer_before_clear, &interrupted_manifest);
    fixture.recover_fresh_cache(&interrupted_manifest);
}

struct CompactionFixture {
    bucket: String,
    prefix: &'static str,
    directory: tempfile::TempDir,
    initial_pointer: Root,
    boundary: Boundary,
    proxy: Proxy,
    recovered: Engine,
}

impl CompactionFixture {
    fn prepare(boundary: Boundary) -> Self {
        // Arrange: create two committed generations, then discard the cache so
        // the controlled publication starts from provider-backed recovery.
        let directory = tempfile::tempdir().expect("isolated cache");
        let bucket = format!("midge-compaction-manifest-{}", uuid::Uuid::new_v4());
        ensure_sqrzl_s3_bucket(&bucket).expect("isolated remote namespace");
        let prefix = "db";
        let cache = directory.path().join("cache");
        let direct = options(&cache, &bucket, prefix, "http://127.0.0.1:9000");
        let mut engine = Engine::open(direct.build().unwrap()).expect("initial provider open");
        for value in ["one", "two", "three", "four", "five"] {
            write_rows(&engine, &[("a", Some(value)), ("b", Some("stable"))]).unwrap();
            engine.flush_cf(&default_cf(&engine)).unwrap();
        }
        engine.shutdown(Duration::from_secs(10)).unwrap();
        drop(engine);
        std::fs::remove_dir_all(&cache).unwrap();

        let pointer_before = selected_root(&bucket, prefix);
        let proxy = Proxy::start_intent_clear_manifest("127.0.0.1:9000".parse().unwrap(), boundary);
        let recovered = Engine::open(
            options(&cache, &bucket, prefix, &proxy.endpoint)
                .build()
                .unwrap(),
        )
        .expect("recover committed provider state before compaction");
        assert_rows(&recovered);
        Self {
            bucket,
            prefix,
            directory,
            initial_pointer: pointer_before,
            boundary,
            proxy,
            recovered,
        }
    }

    fn arm_intent_clear_hook(&self) {
        let control = Arc::clone(&self.proxy.control);
        fail::cfg_callback(INTENT_CLEAR_HOOK, move || {
            control.arm();
        })
        .expect("arm intent-clear publication boundary");
    }

    fn interrupt_intent_clear(&mut self) -> (Result<(), MidgeError>, Root) {
        // Act: interrupt publication after the intent is selected, at the
        // immutable PUT that would stage the settlement.
        std::thread::scope(|scope| {
            let compaction = scope.spawn(|| self.recovered.compact_all());
            let deadline = Instant::now() + Duration::from_secs(15);
            while !self.proxy.control.has_reached_boundary()
                && !compaction.is_finished()
                && Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            if !self.proxy.control.has_reached_boundary() {
                let outcome = compaction.join().expect("compaction worker");
                panic!(
                    "compaction ended without intent-clear boundary: {outcome:?}; requests={:?}",
                    self.proxy.control.observations()
                );
            }
            let manifest_put = self.proxy.control.reached();
            // Later compactions must not be interrupted too.
            fail::remove(INTENT_CLEAR_HOOK);
            let pointer_before_clear = selected_root(&self.bucket, self.prefix);
            self.proxy.control.release();
            assert_eq!(manifest_put.method, "PUT");
            assert!(proxy::is_manifest_path(&manifest_put.path));
            assert_ne!(
                pointer_before_clear.intents, self.initial_pointer.intents,
                "the held manifest follows the selected compaction intent"
            );
            self.proxy.control.wait_finished();
            (
                compaction.join().expect("compaction request"),
                pointer_before_clear,
            )
        })
    }

    fn assert_result(
        &self,
        result: Result<(), MidgeError>,
        pointer_before_clear: &Root,
        interrupted_manifest: &str,
    ) {
        let pointer_after_clear = selected_root(&self.bucket, self.prefix);
        assert_manifest_unselected(&pointer_after_clear, interrupted_manifest);
        match self.boundary {
            Boundary::DisconnectBeforePut | Boundary::LostResponse => {
                result.expect("a fresh, verified manifest must settle the selected intent");
                assert_ne!(pointer_after_clear.intents, pointer_before_clear.intents);
                assert_rows(&self.recovered);
            }
            Boundary::LostResponseAndReadback => {
                assert!(
                    matches!(
                        result,
                        Err(MidgeError::OutcomeUnknown(_) | MidgeError::Fenced(_))
                    ),
                    "unproven manifest outcome must fence the writer: {result:?}"
                );
                self.recovered
                    .compact_all()
                    .expect_err("no compaction may finish while the outcome is unproven");
                assert_eq!(
                    selected_root(&self.bucket, self.prefix),
                    *pointer_before_clear,
                    "the selected preparation must survive an unverified settlement"
                );
            }
            _ => unreachable!("only manifest interruption schedules are used"),
        }
    }

    fn recover_fresh_cache(&mut self, interrupted_manifest: &str) {
        self.proxy.allow_pointer_readbacks();
        let shutdown = self.recovered.shutdown(Duration::from_secs(30));
        if !matches!(self.boundary, Boundary::LostResponseAndReadback) {
            shutdown.expect("settled writer must close cleanly");
        }
        let cache = self.directory.path().join("fresh");
        assert!(!cache.exists());
        let before = selected_root(&self.bucket, self.prefix);
        let mut reopened =
            open_after_compaction(&cache, &self.bucket, self.prefix, &self.proxy.endpoint);
        assert_rows(&reopened);
        let after_replay = selected_root(&self.bucket, self.prefix);
        assert_manifest_unselected(&after_replay, interrupted_manifest);
        if matches!(self.boundary, Boundary::LostResponseAndReadback) {
            assert_ne!(
                after_replay.intents, before.intents,
                "the successor must resolve the retained prepared intent before serving"
            );
        }
        reopened
            .compact_all()
            .expect("recovered owner can publish compaction");
        let after = selected_root(&self.bucket, self.prefix);
        assert!(
            after.generation >= before.generation && after.epoch > before.epoch,
            "fresh recovery cannot regress the selected generation"
        );
        assert_manifest_unselected(&after, interrupted_manifest);
        reopened.shutdown(Duration::from_secs(30)).unwrap();
    }
}

fn interrupted_manifest(fixture: &CompactionFixture) -> String {
    let observations = fixture.proxy.control.observations();
    let gated_put = observations
        .iter()
        .find(|event| {
            event.method == "PUT" && proxy::is_manifest_path(&event.path) && event.error.is_some()
        })
        .expect("controlled immutable manifest PUT disconnect");
    assert!(!gated_put.delivered);
    match fixture.boundary {
        Boundary::DisconnectBeforePut => {
            assert!(!gated_put.forwarded, "first PUT must have no remote effect");
            assert_eq!(gated_put.status, None);
            assert_current_object_absent(&gated_put.path);
        }
        Boundary::LostResponse | Boundary::LostResponseAndReadback => {
            assert_eq!(
                gated_put.status,
                Some(200),
                "Sqrzl must confirm immutable manifest storage before response interruption"
            );
            assert_ne!(
                signed_s3_request("GET", &gated_put.path, &[])
                    .expect("unselected manifest with a lost response must remain available"),
                [] as [u8; 0]
            );
        }
        _ => unreachable!("only manifest interruption schedules are used"),
    }
    if matches!(fixture.boundary, Boundary::LostResponseAndReadback) {
        assert!(observations.iter().any(|event| {
            event.method == "GET" && proxy::is_manifest_path(&event.path) && event.error.is_some()
        }));
    }
    gated_put.path.clone()
}

fn assert_manifest_unselected(root: &Root, interrupted_path: &str) {
    let id = uuid::Uuid::from_bytes(root.manifest.id).simple();
    let prefix = cntryl_midge_core::CloudObjectLayout::MANIFEST_PREFIX;
    assert!(
        !proxy::object_path(interrupted_path).ends_with(&format!("/{prefix}{id}")),
        "an immutable write with no terminal reply must remain unselected"
    );
}

/// The one selection that FORMAT 12 publishes, read from the emulator.
fn selected_root(bucket: &str, prefix: &str) -> Root {
    let secret = std::env::var("SQRZL_SECRET_ACCESS_KEY").expect("local Sqrzl credential");
    let provider =
        CloudProviderConfig::s3_compatible_static(bucket, "http://127.0.0.1:9000", "admin", secret);
    sqrzl_selected_root(&provider, prefix)
}

fn open_after_compaction(cache: &Path, bucket: &str, prefix: &str, endpoint: &str) -> Engine {
    let deadline = Instant::now() + WAIT;
    loop {
        match Engine::open(options(cache, bucket, prefix, endpoint).build().unwrap()) {
            Ok(engine) => return engine,
            Err(MidgeError::LeaseHeld(_)) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(error) => panic!("fresh recovery after pointer interruption failed: {error}"),
        }
    }
}

fn assert_rows(engine: &Engine) {
    let tx = engine
        .begin_tx(default_cf(engine).id(), TransactionMode::ReadOnly)
        .expect("verification transaction");
    assert_eq!(tx.get(b"a").unwrap().as_deref(), Some(b"five".as_slice()));
    assert_eq!(tx.get(b"b").unwrap().as_deref(), Some(b"stable".as_slice()));
}

fn options(
    cache: &Path,
    bucket: &str,
    prefix: &str,
    endpoint: &str,
) -> cntryl_midge::OpenOptionsBuilder {
    let secret = std::env::var("SQRZL_SECRET_ACCESS_KEY").expect("local Sqrzl credential");
    OpenOptions::cloud(
        cache,
        CloudStorageLocation::new(
            CloudProviderConfig::s3_compatible_static(bucket, endpoint, "admin", secret),
            prefix,
        ),
    )
    .background_compaction(false)
    .storage_io_timeout(Duration::from_secs(40))
    .runtime_response_timeout(WAIT)
    .lease_clock_skew_tolerance(Duration::ZERO)
    .with_memtable_size_limit(1024 * 1024)
    .with_memtable_flush_threshold(1024 * 1024)
}

fn write_rows(engine: &Engine, rows: &[(&str, Option<&str>)]) -> Result<(), MidgeError> {
    let cf = default_cf(engine);
    let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    for (key, value) in rows {
        if let Some(value) = value {
            tx.put(key.as_bytes().to_vec(), value.as_bytes().to_vec(), None)?;
        } else {
            tx.delete(key.as_bytes().to_vec())?;
        }
    }
    tx.commit(WriteOptions::cloud_strict())
}

fn assert_exact(engine: &Engine, expected: &BTreeMap<String, String>) {
    let cf = default_cf(engine);
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("verification snapshot");
    let actual = tx
        .scan(&Query::new())
        .expect("exact inventory")
        .try_collect()
        .expect("scan must not hide errors");
    let actual: BTreeMap<_, _> = actual
        .into_iter()
        .map(|(key, value)| {
            (
                String::from_utf8(key.to_vec()).unwrap(),
                String::from_utf8(value.to_vec()).unwrap(),
            )
        })
        .collect();
    assert_eq!(
        &actual, expected,
        "exact state must include every acknowledged effect and exclude uncatalogued history"
    );
    for (key, value) in expected {
        assert_eq!(
            tx.get(key.as_bytes()).unwrap(),
            Some(Bytes::copy_from_slice(value.as_bytes()))
        );
    }
    for key in ["deleted", "uncertain-a", "uncertain-b", "rejected"] {
        assert_eq!(
            tx.get(key.as_bytes()).unwrap(),
            None,
            "deleted and uncatalogued values must not appear"
        );
    }
}

fn control_object(bucket: &str, prefix: &str) -> Vec<u8> {
    signed_s3_request(
        "GET",
        &format!("/{bucket}/{prefix}/midge_primary_lease.json"),
        &[],
    )
    .expect("read the authoritative control object")
}

fn expected_state() -> BTreeMap<String, String> {
    [
        ("prefix", "durable"),
        ("overwritten", "new"),
        ("atomic-a", "final-a"),
        ("atomic-b", "final-b"),
        ("successor", "two"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .collect()
}

fn schedule_evidence(
    artifacts: &Path,
    boundary: Boundary,
    predecessor_proxy: &Proxy,
    successor_proxy: &Proxy,
) -> Evidence {
    Evidence {
        path: artifacts.join("receipt.json"),
        predecessor: Arc::clone(&predecessor_proxy.control),
        successor: Arc::clone(&successor_proxy.control),
        details: json!({
            "schema_version": 1, "boundary": boundary,
            "crate_version": env!("CARGO_PKG_VERSION"),
            "passed": false, "phase": "predecessor_open", "fresh_process_recoveries": 0,
            "expected_recovery_state": expected_state(),
            "acknowledged_transactions": [], "accepted_unacknowledged": [], "rejected": [],
        }),
    }
}

fn open_predecessor(
    cache: &Path,
    bucket: &str,
    prefix: &str,
    proxy: &Proxy,
) -> (Arc<Engine>, mpsc::Receiver<()>) {
    let (loss_tx, loss_rx) = mpsc::sync_channel(1);
    let predecessor = Arc::new(
        Engine::open(
            options(cache, bucket, prefix, &proxy.endpoint)
                .lease_ttl(Duration::from_secs(18))
                .shutdown_cloud_drain_timeout_for_testing(Duration::from_millis(100))
                .on_lease_loss(move || {
                    let _ = loss_tx.try_send(());
                })
                .build()
                .unwrap(),
        )
        .expect("predecessor native engine"),
    );
    (predecessor, loss_rx)
}

fn write_predecessor_prefix(predecessor: &Engine, evidence: &mut Evidence) -> u64 {
    write_rows(
        predecessor,
        &[
            ("prefix", Some("durable")),
            ("overwritten", Some("old")),
            ("deleted", Some("old")),
            ("atomic-a", Some("old")),
            ("atomic-b", Some("old")),
        ],
    )
    .expect("durable prefix ACK");
    evidence.details["acknowledged_transactions"] = json!(["predecessor_prefix"]);
    let prefix_frontier = predecessor
        .metrics()
        .get_runtime_metrics()
        .unwrap()
        .wal_cloud_durable_seq;
    assert!(prefix_frontier > 0);
    prefix_frontier
}

fn assert_predecessor_fenced(
    predecessor: &Engine,
    proxy: &Proxy,
    loss_rx: &mpsc::Receiver<()>,
    evidence: &mut Evidence,
) {
    proxy.control.stop_renewals();
    loss_rx
        .recv_timeout(WAIT)
        .expect("real predecessor authority loss");
    let rejected = write_rows(predecessor, &[("rejected", Some("must-not-appear"))]);
    assert!(
        matches!(rejected, Err(MidgeError::Fenced(_))),
        "new mutation after authority loss must be rejected: {rejected:?}"
    );
    evidence.details["rejected"] = json!(["rejected"]);
}

fn open_successor(options: &cntryl_midge::OpenOptions) -> Engine {
    let deadline = Instant::now() + WAIT;
    loop {
        match Engine::open(options.clone()) {
            Ok(engine) => return engine,
            Err(MidgeError::LeaseHeld(_)) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(error) => {
                panic!("successor acquisition must succeed after genuine expiry: {error}")
            }
        }
    }
}

fn publish_successor_history(
    cache: &Path,
    bucket: &str,
    prefix: &str,
    proxy: &Proxy,
    evidence: &mut Evidence,
) -> BTreeMap<String, String> {
    let successor_options = options(cache, bucket, prefix, &proxy.endpoint)
        .build()
        .unwrap();
    let mut successor = open_successor(&successor_options);
    write_rows(
        &successor,
        &[
            ("overwritten", Some("new")),
            ("deleted", None),
            ("atomic-a", Some("new-a")),
            ("atomic-b", Some("new-b")),
            ("successor", Some("one")),
        ],
    )
    .expect("successor strict ACK");
    let cf = default_cf(&successor);
    successor
        .flush_cf(&cf)
        .expect("first complete SST publication");
    write_rows(
        &successor,
        &[
            ("atomic-a", Some("final-a")),
            ("atomic-b", Some("final-b")),
            ("successor", Some("two")),
        ],
    )
    .expect("second successor strict ACK");
    evidence.details["acknowledged_transactions"] =
        json!(["predecessor_prefix", "successor_first", "successor_second"]);
    successor
        .flush_cf(&cf)
        .expect("second complete SST publication");
    successor
        .compact_all()
        .expect("complete replacement publication");
    wait_for_reclamation(proxy);
    let expected = expected_state();
    assert_exact(&successor, &expected);
    successor.shutdown(WAIT).expect("successor owned shutdown");
    drop(successor);
    expected
}

fn assert_stale_frontier_retained(
    predecessor: Arc<Engine>,
    prefix_frontier: u64,
    held_local_wal: &Path,
    evidence: &mut Evidence,
) {
    // The caller and proxy have observed the terminal result. The fenced writer
    // still owes this WAL because no control publication acknowledged it.
    let settled = predecessor.metrics().get_runtime_metrics().unwrap();
    assert_eq!(
        settled.pending_cloud_uploads, 1,
        "the late upload must remain an unacknowledged WAL obligation"
    );
    evidence.details["retained_pending_cloud_uploads"] = json!(settled.pending_cloud_uploads);
    assert_eq!(
        settled.wal_cloud_durable_seq, prefix_frontier,
        "late completion must not advance stale durability frontier"
    );
    let mut predecessor = Arc::try_unwrap(predecessor)
        .unwrap_or_else(|_| panic!("predecessor client must release engine"));
    let retained_wal = std::fs::read(held_local_wal).expect("accepted local WAL is retained");
    assert!(
        !retained_wal.is_empty(),
        "held immutable PUT has real WAL bytes"
    );
    // Fencing preserves the accepted, unpublished WAL obligation. Shutdown
    // may first exhaust its budget draining an accepted immutable flush.
    // Prove the retained obligation itself instead of one phase's wording.
    let predecessor_shutdown = predecessor.shutdown(WAIT);
    evidence.details["predecessor_shutdown"] = json!(format!("{predecessor_shutdown:?}"));
    evidence.details["settled_frontier"] = json!(settled.wal_cloud_durable_seq);
    assert!(
        matches!(
            &predecessor_shutdown,
            Err(MidgeError::Timeout(_) | MidgeError::Fenced(_) | MidgeError::OutcomeUnknown(_))
        ),
        "fenced dirty runtime must retain its unpublished obligation: {predecessor_shutdown:?}"
    );
    assert_eq!(
        std::fs::read(held_local_wal).expect("failed shutdown retains accepted local WAL"),
        retained_wal
    );
    evidence.details["retained_unpublished_local_wal_bytes"] = json!(retained_wal.len());
    drop(predecessor);
}

fn assert_fresh_process_recoveries(
    directory: &Path,
    bucket: String,
    prefix: &str,
    artifacts: &Path,
    expected: BTreeMap<String, String>,
    evidence: &mut Evidence,
) {
    let config = RecoveryConfig {
        bucket,
        prefix: prefix.into(),
        cache: directory.join("fresh-recovery"),
        expected,
    };
    let config_path = artifacts.join("recovery-config.json");
    std::fs::write(&config_path, serde_json::to_vec_pretty(&config).unwrap()).unwrap();
    evidence.details["phase"] = json!("fresh_process_recovery");
    for attempt in 0..2 {
        if config.cache.exists() {
            std::fs::remove_dir_all(&config.cache).unwrap();
        }
        run_recovery_child(&config_path, artifacts, attempt);
        evidence.details["fresh_process_recoveries"] = json!(attempt + 1);
    }
}

fn hold_predecessor_write(
    predecessor: &Arc<Engine>,
    proxy: &Proxy,
    boundary: Boundary,
    prefix_frontier: u64,
    evidence: &mut Evidence,
) -> (
    std::thread::JoinHandle<Result<(), MidgeError>>,
    proxy::Observation,
) {
    proxy.control.arm();
    let writer = Arc::clone(predecessor);
    let pending = std::thread::spawn(move || {
        write_rows(
            &writer,
            &[
                ("uncertain-a", Some("pending")),
                ("uncertain-b", Some("pending")),
            ],
        )
    });
    let held = proxy.control.reached();
    evidence.details["accepted_unacknowledged"] = json!(["uncertain-a", "uncertain-b"]);
    evidence.details["held"] = serde_json::to_value(&held).unwrap();
    evidence.details["prefix_frontier"] = json!(prefix_frontier);
    evidence.details["phase"] = json!("takeover");
    assert_eq!(held.forwarded, !matches!(boundary, Boundary::BeforePut));
    if held.forwarded {
        assert_eq!(
            held.status,
            Some(200),
            "post-PUT gates require actual upstream success"
        );
    }
    (pending, held)
}

fn release_predecessor_write(
    proxy: &Proxy,
    held: &proxy::Observation,
    pending: std::thread::JoinHandle<Result<(), MidgeError>>,
    evidence: &mut Evidence,
) -> usize {
    let release_index = proxy.control.observations().len();
    proxy.control.release();
    proxy.control.wait_finished();
    assert!(
        proxy
            .control
            .observations()
            .iter()
            .any(|event| event.path == held.path
                && event.method == "PUT"
                && event.status == Some(200)),
        "held WAL PUT must actually succeed upstream after release"
    );
    let result = pending.join().expect("predecessor client thread");
    evidence.details["predecessor_result"] = json!(format!("{result:?}"));
    assert!(
        matches!(&result, Err(MidgeError::OutcomeUnknown(_))),
        "a stale writer fenced after applying a WAL-backed transaction must report an unknown outcome, got {result:?}"
    );
    release_index
}

/// The private cache file behind a remote `wal/<segment>-<digest>` object.
fn local_wal_path(remote: &str) -> String {
    let segment = remote
        .rsplit('/')
        .next()
        .and_then(|name| name.split('-').next())
        .and_then(|segment| segment.parse().ok())
        .expect("remote WAL object name");
    cntryl_midge_durability::selection::local::segment_path(segment).0
}

fn run_schedule(boundary: Boundary) {
    // Arrange
    let directory = tempfile::tempdir().expect("isolated caches");
    let case = uuid::Uuid::new_v4().to_string();
    let bucket = format!("midge-authority-{case}");
    let prefix = "db";
    ensure_sqrzl_s3_bucket(&bucket).expect("isolated remote namespace");
    let artifacts = std::env::var_os("MIDGE_QUALIFICATION_ARTIFACT_DIR")
        .map_or_else(
            || PathBuf::from("target/authority-publication"),
            PathBuf::from,
        )
        .join(&case);
    std::fs::create_dir_all(&artifacts).unwrap();
    let predecessor_proxy = Proxy::start("127.0.0.1:9000".parse().unwrap(), boundary);
    let successor_proxy = Proxy::start("127.0.0.1:9000".parse().unwrap(), Boundary::BeforePut);
    let mut evidence =
        schedule_evidence(&artifacts, boundary, &predecessor_proxy, &successor_proxy);
    eprintln!("authority fixture {boundary:?}: {}", artifacts.display());
    let (predecessor, loss_rx) = open_predecessor(
        &directory.path().join("predecessor"),
        &bucket,
        prefix,
        &predecessor_proxy,
    );
    let prefix_frontier = write_predecessor_prefix(&predecessor, &mut evidence);
    let initial_root = selected_root(&bucket, prefix);
    let (pending, held) = hold_predecessor_write(
        &predecessor,
        &predecessor_proxy,
        boundary,
        prefix_frontier,
        &mut evidence,
    );
    assert_predecessor_fenced(&predecessor, &predecessor_proxy, &loss_rx, &mut evidence);

    // Act: acquire only after persisted lease expiry, then publish replacements.
    let expected = publish_successor_history(
        &directory.path().join("successor"),
        &bucket,
        prefix,
        &successor_proxy,
        &mut evidence,
    );
    let committed_control = control_object(&bucket, prefix);
    let successor_root = selected_root(&bucket, prefix);
    assert!(successor_root.epoch > initial_root.epoch);
    evidence.details["predecessor_epoch"] = json!(initial_root.epoch);
    evidence.details["successor_epoch"] = json!(successor_root.epoch);
    evidence.details["phase"] = json!("late_predecessor_completion");
    let predecessor_release_index =
        release_predecessor_write(&predecessor_proxy, &held, pending, &mut evidence);
    let held_local_wal = directory
        .path()
        .join("predecessor")
        .join(local_wal_path(&held.path));
    assert_stale_frontier_retained(predecessor, prefix_frontier, &held_local_wal, &mut evidence);
    assert!(predecessor_proxy.control.observations()[predecessor_release_index..]
        .iter().all(|event| !event.forwarded
            || !matches!(event.method.as_str(), "PUT" | "DELETE")
            || (event.method == "PUT" && event.path == held.path)),
        "stale predecessor may complete the held immutable PUT but must not mutate control authority or delete objects");
    signed_s3_request("GET", &held.path, &[])
        .expect("successful late immutable WAL must remain an uncatalogued orphan");
    assert_eq!(
        control_object(&bucket, prefix),
        committed_control,
        "late completion and predecessor cleanup must preserve the successor's control bytes"
    );
    assert_eq!(selected_root(&bucket, prefix), successor_root);

    // Assert: both recoveries use new processes and absent caches.
    assert_fresh_process_recoveries(
        directory.path(),
        bucket,
        prefix,
        &artifacts,
        expected,
        &mut evidence,
    );
    let observations = successor_proxy.control.observations();
    assert!(
        observations.iter().any(|event| event.method == "DELETE"
            && proxy::is_wal_path(&event.path)
            && matches!(event.status, Some(200 | 204))),
        "schedule must exercise actual successful remote WAL reclamation"
    );
    evidence.details["phase"] = json!("complete");
    evidence.details["passed"] = json!(true);
}

fn wait_for_reclamation(proxy: &Proxy) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let observations = proxy.control.observations();
        let successful_delete = |selected: fn(&str) -> bool| {
            observations
                .iter()
                .find(|event| {
                    event.method == "DELETE"
                        && selected(&event.path)
                        && matches!(event.status, Some(200 | 204))
                })
                .map(|event| proxy::object_path(&event.path))
        };
        if let (Some(wal), Some(table)) = (
            successful_delete(proxy::is_wal_path),
            successful_delete(proxy::is_table_path),
        ) {
            assert_current_object_absent(wal);
            assert_current_object_absent(table);
            return;
        }
        assert!(Instant::now() < deadline,
            "replacement publication must reclaim an actual remote WAL and obsolete SST before predecessor release");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn assert_current_object_absent(path: &str) {
    let error = signed_s3_request("GET", path, &[]).expect_err("retired object is still visible");
    assert!(
        error.contains("failed with status 404 "),
        "retired object visibility check failed for {path}: {error}"
    );
}

fn run_recovery_child(config: &Path, artifacts: &Path, attempt: usize) {
    let receipt = artifacts.join(format!("recovery-{attempt}.json"));
    let output_path = artifacts.join(format!("recovery-{attempt}.log"));
    let output = std::fs::File::create(output_path).unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", CHILD_TEST, "--nocapture"])
        .env(CHILD_ENV, config)
        .env("MIDGE_AUTHORITY_RECOVERY_RECEIPT", &receipt)
        .stdout(Stdio::from(output.try_clone().unwrap()))
        .stderr(Stdio::from(output))
        .spawn()
        .unwrap();
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(
                status.success(),
                "fresh-process exact recovery failed: {status}; see retained log"
            );
            break;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("fresh-process recovery exceeded fixture deadline");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let actual: serde_json::Value =
        serde_json::from_slice(&std::fs::read(receipt).expect("child must execute verification"))
            .unwrap();
    assert_eq!(actual, json!({"verified": true, "shutdown": true}));
}

#[test]
fn should_verify_acknowledged_state_in_fresh_recovery_process() {
    // Arrange
    let Some(path) = std::env::var_os(CHILD_ENV) else {
        return;
    };
    let config: RecoveryConfig = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert!(
        !config.cache.exists(),
        "recovery cannot inherit local bytes"
    );
    // Act
    let mut engine = Engine::open(
        options(
            &config.cache,
            &config.bucket,
            &config.prefix,
            "http://127.0.0.1:9000",
        )
        .build()
        .unwrap(),
    )
    .expect("strict cloud recovery");
    // Assert
    assert_exact(&engine, &config.expected);
    engine.shutdown(WAIT).expect("recovery shutdown");
    std::fs::write(
        std::env::var_os("MIDGE_AUTHORITY_RECOVERY_RECEIPT").expect("child receipt destination"),
        serde_json::to_vec(&json!({"verified": true, "shutdown": true})).unwrap(),
    )
    .unwrap();
}
