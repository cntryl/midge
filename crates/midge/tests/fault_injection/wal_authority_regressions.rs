//! #808 WAL authority regressions: native-provider predecessor cache and
//! strict refusal of damaged cloud publication members.
use crate::common::crash;
use cntryl_midge::__internal::simulation::SimulatedClock;
#[cfg(feature = "sqrzl-tests")]
use cntryl_midge::{CloudProviderConfig, CloudStorageLocation, MidgeError};
use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
#[cfg(feature = "sqrzl-tests")]
use cntryl_midge_core::CloudObjectLayout;
#[cfg(feature = "sqrzl-tests")]
use cntryl_midge_storage::test_support::sqrzl::signed_s3_request;
#[cfg(feature = "sqrzl-tests")]
use serde::{Deserialize, Serialize};
#[cfg(feature = "sqrzl-tests")]
use std::collections::BTreeMap;
use std::path::Path;
#[cfg(feature = "sqrzl-tests")]
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
#[cfg(feature = "sqrzl-tests")]
use std::time::Instant;

#[cfg(feature = "sqrzl-tests")]
const CHILD: &str =
    "wal_authority_regressions::should_abort_predecessor_when_audit_child_is_requested";
#[cfg(feature = "sqrzl-tests")]
const CHILD_ENV: &str = "MIDGE_808_PREDECESSOR_CASE";
#[cfg(feature = "sqrzl-tests")]
const SCENARIO: &str = "predecessor-cache";
#[cfg(feature = "sqrzl-tests")]
const TRIGGER: &str = "audit::after-unpublished-commits";

#[cfg(feature = "sqrzl-tests")]
#[derive(Deserialize, Serialize)]
struct Case {
    root: PathBuf,
    bucket: String,
    prefix: String,
}

#[cfg(feature = "sqrzl-tests")]
fn options(case: &Case, root: &Path) -> OpenOptions {
    OpenOptions::cloud(
        root,
        CloudStorageLocation::new(CloudProviderConfig::sqrzl_s3(&case.bucket), &case.prefix),
    )
    .background_compaction_for_testing(false)
    .lease_ttl(Duration::from_secs(18))
    .lease_clock_skew_tolerance_for_testing(Duration::ZERO)
    .build()
    .unwrap()
}

#[cfg(feature = "sqrzl-tests")]
fn cache_contents(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut contents = BTreeMap::new();
    let mut directories = vec![root.to_path_buf()];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let name = path.strip_prefix(root).unwrap().to_path_buf();
            let file_type = entry.file_type().unwrap();
            let bytes = if file_type.is_dir() {
                directories.push(path);
                None
            } else {
                assert!(file_type.is_file(), "unexpected cache entry {path:?}");
                Some(std::fs::read(path).unwrap())
            };
            contents.insert(name, bytes);
        }
    }
    contents
}

fn get(engine: &Engine, key: &[u8]) -> Option<Vec<u8>> {
    let cf = engine.get_column_family("default").unwrap();
    let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
    tx.get(key).unwrap().map(|value| value.to_vec())
}

#[test]
#[cfg(feature = "sqrzl-tests")]
fn should_abort_predecessor_when_audit_child_is_requested() {
    // Arrange
    let Some(path) = std::env::var_os(CHILD_ENV) else {
        return;
    };
    let case: Case = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let _scenario = fail::FailScenario::setup();
    fail::cfg("midge::cloud::before_wal_upload", "pause").unwrap();
    let engine = Engine::open(options(&case, &case.root)).unwrap();
    let cf = engine.get_column_family("default").unwrap();
    // Act
    let mut put = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    put.put(b"J".to_vec(), b"predecessor-only".to_vec(), None)
        .unwrap();
    put.commit(WriteOptions::buffered()).unwrap();
    let mut delete = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    delete.delete(b"K".to_vec()).unwrap();
    delete.commit(WriteOptions::buffered()).unwrap();
    // Assert: the parent requires this exact synced marker and process abort.
    assert_eq!(get(&engine, b"J"), Some(b"predecessor-only".to_vec()));
    crash::abort_at_trigger(SCENARIO, TRIGGER);
}

#[test]
#[cfg(feature = "sqrzl-tests")]
fn should_preserve_successor_strict_commits_when_predecessor_reopens_old_cache() {
    // Arrange: the predecessor dies with acknowledged but unpublished local WAL.
    let dir = tempfile::tempdir().unwrap();
    let case = Case {
        root: dir.path().join("predecessor"),
        bucket: "midge-808-audit".to_string(),
        prefix: format!("lineage/{}/", uuid::Uuid::new_v4()),
    };
    crate::common::prepare_sqrzl_namespace(&CloudProviderConfig::sqrzl_s3(&case.bucket)).unwrap();
    let case_path = dir.path().join("case.json");
    std::fs::write(&case_path, serde_json::to_vec(&case).unwrap()).unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", CHILD, "--nocapture"])
        .env(CHILD_ENV, case_path);
    crash::run_child_expect_abort(&mut child, SCENARIO, TRIGGER, &case.root);
    let successor = dir.path().join("successor");
    let deadline = Instant::now() + Duration::from_secs(35);
    let mut engine = loop {
        match Engine::open(options(&case, &successor)) {
            Ok(engine) => break engine,
            Err(error) => {
                assert!(
                    Instant::now() < deadline,
                    "successor could not acquire expired lease: {error}"
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    };
    let cf = engine.get_column_family("default").unwrap();
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.put(b"K".to_vec(), b"successor-K".to_vec(), None)
        .unwrap();
    tx.put(b"Q".to_vec(), b"successor-Q".to_vec(), None)
        .unwrap();
    tx.commit(WriteOptions::strict()).unwrap();
    engine.flush_cf(&cf).unwrap();
    assert_eq!(get(&engine, b"K"), Some(b"successor-K".to_vec()));
    assert_eq!(get(&engine, b"Q"), Some(b"successor-Q".to_vec()));
    engine.shutdown(Duration::from_secs(10)).unwrap();
    drop(engine);
    crash::clear_crashed_process_acquisition_lock(&case.root);
    let cache_before = cache_contents(&case.root);
    let control_path = format!(
        "/{}/{}{}",
        case.bucket,
        case.prefix,
        CloudObjectLayout::LEASE_OBJECT_KEY
    );
    let control_before = signed_s3_request("GET", &control_path, &[]).unwrap();

    // Act: try the predecessor cache, then recover from a separate empty cache.
    let refused = Engine::open(options(&case, &case.root));
    assert!(matches!(refused, Err(MidgeError::Fenced(_))));
    assert_eq!(cache_contents(&case.root), cache_before);
    assert_eq!(
        signed_s3_request("GET", &control_path, &[]).unwrap(),
        control_before,
        "refusing the predecessor cache must leave the shared lease untouched"
    );
    let fresh = dir.path().join("fresh");
    let mut reopened = Engine::open(options(&case, &fresh)).unwrap();
    let k = get(&reopened, b"K");
    let q = get(&reopened, b"Q");
    let j = get(&reopened, b"J");
    reopened.shutdown(Duration::from_secs(10)).unwrap();

    // Assert: fresh recovery keeps successor commits and excludes the old tail.
    assert_eq!(
        (k, q, j),
        (
            Some(b"successor-K".to_vec()),
            Some(b"successor-Q".to_vec()),
            None
        ),
        "foreign predecessor cache overrode successor authority"
    );
}

/// A substitute child: the process that acknowledged segment 1 dies before
/// that segment's local copy retires.
const SUBSTITUTE_CHILD: &str =
    "wal_authority_regressions::should_abort_before_local_retirement_when_substitute_child_is_requested";
const SUBSTITUTE_ENV: &str = "MIDGE_808_SUBSTITUTE_ROOT";
const SUBSTITUTE_SCENARIO: &str = "substitute-upload-collision";
/// The remote control selects the sealed member before cache retirement.
const LOCAL_RETIREMENT: &str = "midge::cloud::before_local_wal_retirement";
const SUBSTITUTE_LEASE_TTL: Duration = Duration::from_secs(30);
const SUBSTITUTE_REPAIR_CHILD: &str =
    "wal_authority_regressions::should_abort_during_substitute_repair_child_when_requested";
const SUBSTITUTE_REPAIR_ENV: &str = "MIDGE_808_SUBSTITUTE_REPAIR_TRIGGER";
const SUBSTITUTE_REPAIR_SCENARIO: &str = "substitute-repair";
const BEFORE_TAKEOVER: &str = "midge::startup::before_cache_takeover";
const BEFORE_REBASE: &str = "midge::startup::after_cache_takeover_before_rebase";

fn substitute_options(root: &Path, clock: SimulatedClock) -> OpenOptions {
    OpenOptions::cloud_simulated(root, "audit", "substitute")
        .background_compaction_for_testing(false)
        .runtime_response_timeout_for_testing(Duration::from_secs(5))
        .storage_io_timeout_for_testing(Duration::from_secs(2))
        .lease_ttl(SUBSTITUTE_LEASE_TTL)
        .lease_clock_for_testing(Arc::new(clock))
        .build()
        .unwrap()
}

fn prepare_acknowledged_segment(root: &Path) -> std::path::PathBuf {
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", SUBSTITUTE_CHILD, "--nocapture"])
        .env(SUBSTITUTE_ENV, root);
    crash::run_child_expect_abort(&mut child, SUBSTITUTE_SCENARIO, LOCAL_RETIREMENT, root);
    assert!(crate::common::selected_cloud_root(root).wal.is_some());
    let [remote]: [std::path::PathBuf; 1] =
        crate::cloud_wal_fixture::remote_wal_segments(&root.join("cloud_store/wal"))
            .try_into()
            .expect("exactly one published WAL");
    let original = std::fs::read(&remote).unwrap();
    let local = std::fs::read(crate::common::first_wal_segment(&root.join("cache")))
        .expect("the crash kept the acknowledged segment's local copy");
    assert_eq!(local, original, "the local member is the selected bytes");
    remote
}

#[test]
fn should_abort_before_local_retirement_when_substitute_child_is_requested() {
    // Arrange
    let Some(root) = std::env::var_os(SUBSTITUTE_ENV) else {
        return;
    };
    let engine = Engine::open(substitute_options(Path::new(&root), SimulatedClock::new())).unwrap();
    let cf = engine.get_column_family("default").unwrap();
    crash::configure_abort_failpoint(LOCAL_RETIREMENT, SUBSTITUTE_SCENARIO);

    // Act: segment 1 is cataloged and acknowledged; retiring its local copy
    // aborts the process.
    let mut seed = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    seed.put(b"seed".to_vec(), b"value".to_vec(), None).unwrap();
    seed.commit(WriteOptions::strict()).unwrap();
    std::thread::sleep(Duration::from_secs(10));

    // Assert: the parent requires this exact synced marker and process abort.
    panic!("the acknowledged segment's local retirement never ran");
}

#[test]
fn should_abort_during_substitute_repair_child_when_requested() {
    // Arrange
    let Some(root) = std::env::var_os(SUBSTITUTE_ENV) else {
        return;
    };
    let Some(trigger) = std::env::var_os(SUBSTITUTE_REPAIR_ENV) else {
        return;
    };
    let trigger = trigger.to_string_lossy().into_owned();
    crash::configure_abort_failpoint(&trigger, SUBSTITUTE_REPAIR_SCENARIO);
    let clock = SimulatedClock::new();
    clock.advance(SUBSTITUTE_LEASE_TTL * 2);

    // Act: startup must reach the selected repair boundary.
    let _engine = Engine::open(substitute_options(Path::new(&root), clock)).unwrap();

    // Assert: the parent requires an exact abort marker from the selected boundary.
    panic!("substitute repair did not reach failpoint {trigger}");
}

#[test]
fn should_refuse_damaged_cloud_segment_even_when_an_old_local_copy_exists() {
    // Arrange: damage the selected object while retaining the private bytes.
    let dir = tempfile::tempdir().unwrap();
    let remote = prepare_acknowledged_segment(dir.path());
    let mut corrupt = std::fs::read(&remote).unwrap();
    corrupt[8] ^= 1;
    std::fs::write(&remote, &corrupt).unwrap();
    let control = std::fs::read(dir.path().join("cloud_store/midge_primary_lease.json")).unwrap();
    // The restarted process's clock runs past the dead one's lease.
    let clock = SimulatedClock::new();
    clock.advance(SUBSTITUTE_LEASE_TTL * 2);

    // Act: strict writable startup refuses the damaged authoritative object.
    let recovered = Engine::open(substitute_options(dir.path(), clock));

    // Assert: refusal leaves the damaged immutable object unchanged.
    assert!(matches!(
        recovered,
        Err(cntryl_midge::MidgeError::Corruption(_))
    ));
    assert_eq!(std::fs::read(&remote).unwrap(), corrupt);
    assert_eq!(
        std::fs::read(dir.path().join("cloud_store/midge_primary_lease.json")).unwrap(),
        control
    );
}

#[test]
fn should_resume_verified_cache_when_crash_precedes_takeover() {
    recover_cache_after_crash_at(BEFORE_TAKEOVER);
}

#[test]
fn should_resume_verified_cache_when_crash_follows_takeover_before_rebase() {
    recover_cache_after_crash_at(BEFORE_REBASE);
}

fn recover_cache_after_crash_at(trigger: &str) {
    // Arrange: the private copy still exists when the first owner dies.
    let dir = tempfile::tempdir().unwrap();
    let remote = prepare_acknowledged_segment(dir.path());
    let original = std::fs::read(&remote).unwrap();
    let selected = crate::common::selected_cloud_root(dir.path());
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", SUBSTITUTE_REPAIR_CHILD, "--nocapture"])
        .env(SUBSTITUTE_ENV, dir.path())
        .env(SUBSTITUTE_REPAIR_ENV, trigger);

    // Act: crash at the selected durable authority boundary, then recover normally.
    crash::run_child_expect_abort(&mut child, SUBSTITUTE_REPAIR_SCENARIO, trigger, dir.path());
    let interrupted = crate::common::selected_cloud_root(dir.path());
    assert_eq!(
        interrupted.epoch,
        selected.epoch + u64::from(trigger == BEFORE_REBASE)
    );
    if trigger == BEFORE_TAKEOVER {
        assert_eq!(interrupted.wal, selected.wal);
    } else {
        // Taking over can extend the history with the former active header.
        assert!(interrupted.wal.is_some());
        assert_eq!(interrupted.retired, selected.retired);
        assert_eq!(interrupted.anchor, selected.anchor);
    }
    let clock = SimulatedClock::new();
    clock.advance(SUBSTITUTE_LEASE_TTL * 4);
    let mut recovered = Engine::open(substitute_options(dir.path(), clock)).unwrap();

    // Assert: the next owner resumes the exact immutable publication.
    assert_eq!(get(&recovered, b"seed"), Some(b"value".to_vec()));
    assert_eq!(std::fs::read(&remote).unwrap(), original);
    assert!(recovered.shutdown(Duration::from_secs(10)).is_ok());
}
