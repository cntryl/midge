use super::histories::{History, SEED};
use super::model::{self, Action, Intent, Model, Observation, Scan};
use cntryl_midge::{
    ColumnFamilyHandle, Engine, MemoryBudget, MidgeError, MidgeResult, OpenOptions, Query,
    Transaction, TransactionMode, WriteOptions,
};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum Backend {
    Local,
    CloudSimulated,
    #[cfg(feature = "sqrzl-tests")]
    SqrzlS3,
    #[cfg(feature = "sqrzl-tests")]
    SqrzlAzure,
    #[cfg(feature = "sqrzl-tests")]
    SqrzlGcsXml,
    #[cfg(feature = "sqrzl-tests")]
    SqrzlGcsJson,
}

impl Backend {
    fn write_options(self) -> WriteOptions {
        if matches!(self, Self::Local) {
            WriteOptions::sync()
        } else {
            WriteOptions::cloud_strict()
        }
    }

    fn durability(self) -> &'static str {
        if matches!(self, Self::Local) {
            "sync"
        } else {
            "cloud_strict"
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum ReadPath {
    Resident,
    Spilled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct Fixture {
    pub backend: Backend,
    pub read_path: ReadPath,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Counters {
    operations: usize,
    reads: usize,
    scans: usize,
    commits: usize,
    restarts: usize,
    maintenance: usize,
    peak_spill_files: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
pub enum FailureKind {
    Api,
    Read,
    Scan,
    FinalState,
    Harness,
    SpillCoverage,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Failure {
    step: usize,
    kind: FailureKind,
    detail: String,
    expected: Option<Box<Observation>>,
    actual: Option<Box<Observation>>,
    counters: Box<Counters>,
    api_signature: Option<String>,
}

struct Driver {
    // Drop explicitly settles transactions before closing the runtime.
    transactions: [Option<Transaction>; 2],
    engine: Option<Engine>,
    options: OpenOptions,
    cf: ColumnFamilyHandle,
}

pub(super) fn options(root: &Path, fixture: Fixture) -> MidgeResult<OpenOptions> {
    builder(root, fixture)?.build()
}

pub(super) fn builder(
    root: &Path,
    fixture: Fixture,
) -> MidgeResult<cntryl_midge::OpenOptionsBuilder> {
    let builder = match fixture.backend {
        Backend::Local => OpenOptions::local(root),
        Backend::CloudSimulated => OpenOptions::cloud_simulated(root, "discovery", "model/"),
        #[cfg(feature = "sqrzl-tests")]
        backend @ (Backend::SqrzlS3
        | Backend::SqrzlAzure
        | Backend::SqrzlGcsXml
        | Backend::SqrzlGcsJson) => {
            use cntryl_midge::{CloudProviderConfig, CloudStorageLocation};
            // Scope namespace-wide provider work to this history and reuse it on restart.
            let namespace = format!("midge-model-{}", uuid::Uuid::new_v4());
            let provider = match backend {
                Backend::SqrzlS3 => CloudProviderConfig::sqrzl_s3(namespace),
                Backend::SqrzlAzure => CloudProviderConfig::sqrzl_azure(namespace),
                Backend::SqrzlGcsXml => CloudProviderConfig::sqrzl_gcs(namespace),
                Backend::SqrzlGcsJson => CloudProviderConfig::sqrzl_gcs_json(namespace),
                Backend::Local | Backend::CloudSimulated => unreachable!("native provider fixture"),
            };
            crate::common::prepare_sqrzl_namespace(&provider).map_err(MidgeError::Internal)?;
            OpenOptions::cloud(
                root,
                CloudStorageLocation::new(provider, format!("model/{}/", uuid::Uuid::new_v4())),
            )
        }
    };
    Ok(builder
        .memory_budget(MemoryBudget::Bytes(64 * 1024 * 1024))
        .transaction_memory_pool_size(match fixture.read_path {
            ReadPath::Resident => 2 * 1024 * 1024,
            ReadPath::Spilled => 8 * 1024,
        })
        .with_memtable_size_limit(64 * 1024)
        .with_memtable_flush_threshold(64 * 1024)
        .background_compaction(false))
}

impl Driver {
    fn new(root: &Path, fixture: Fixture) -> MidgeResult<Self> {
        let options = options(root, fixture)?;
        let engine = Engine::open(options.clone())?;
        let cf = engine.create_column_family("discovery")?;
        Ok(Self {
            transactions: [None, None],
            engine: Some(engine),
            options,
            cf,
        })
    }

    fn engine(&self) -> &Engine {
        self.engine.as_ref().expect("live fixture engine")
    }

    fn transaction(&self, id: u8) -> &Transaction {
        self.transactions[usize::from(id)]
            .as_ref()
            .expect("legal active slot")
    }

    fn query(scan: &Scan) -> Query {
        let mut query = Query::new();
        if let Some(start) = &scan.start {
            query = query.start_key(start.clone().into());
        }
        if let Some(end) = &scan.end {
            query = query.end_key(end.clone().into());
        }
        if let Some(prefix) = &scan.prefix {
            query = query.prefix(prefix.clone().into());
        }
        if let Some(limit) = scan.limit {
            query = query.limit(limit);
        }
        if scan.reverse {
            query = query.reverse();
        }
        query
    }

    fn scan(tx: &Transaction, scan: &Scan) -> MidgeResult<Observation> {
        let mut iterator = tx.scan(&Self::query(scan))?;
        let rows: MidgeResult<model::Rows> = iterator
            .by_ref()
            .map(|row| row.map(|(key, value)| (key.to_vec(), value.to_vec())))
            .collect();
        let rows = rows?;
        if !iterator.exhausted() || iterator.failed() {
            return Err(MidgeError::Internal(
                "scan terminated without successful exhaustion".into(),
            ));
        }
        Ok(Observation::Rows(rows))
    }

    fn restart(&mut self) -> MidgeResult<()> {
        self.transactions = [None, None];
        let mut old = self.engine.take().expect("live fixture engine");
        old.shutdown(Duration::from_secs(10))?;
        drop(old);
        let engine = Engine::open(self.options.clone())?;
        self.cf = engine.get_column_family("discovery").ok_or_else(|| {
            MidgeError::Internal("column family disappeared after clean restart".into())
        })?;
        self.engine = Some(engine);
        Ok(())
    }

    fn apply(&mut self, action: &Action, fixture: Fixture) -> MidgeResult<Observation> {
        match action {
            Action::Begin(id) => {
                self.transactions[usize::from(*id)] = Some(
                    self.engine()
                        .begin_tx(self.cf.id(), TransactionMode::ReadWrite)?,
                );
            }
            Action::Write(id, intent) => {
                let tx = self.transactions[usize::from(*id)]
                    .as_mut()
                    .expect("legal active slot");
                match intent {
                    Intent::Put { key, byte, length } => {
                        tx.put(key.clone(), vec![*byte; usize::from(*length)], None)?;
                    }
                    Intent::Delete { key } => tx.delete(key.clone())?,
                    Intent::DeleteRange { start, end } => {
                        tx.delete_range(start.clone(), end.clone())?;
                    }
                }
            }
            Action::Read(id, key) => {
                return self
                    .transaction(*id)
                    .get(key)
                    .map(|value| Observation::Value(value.map(|value| value.to_vec())));
            }
            Action::Scan(id, scan) => return Self::scan(self.transaction(*id), scan),
            Action::Commit(id) => {
                let tx = self.transactions[usize::from(*id)]
                    .take()
                    .expect("legal active slot");
                tx.commit(fixture.backend.write_options())?;
            }
            Action::Rollback(id) => self.transactions[usize::from(*id)]
                .take()
                .expect("legal active slot")
                .rollback()?,
            Action::Flush => self.engine().flush_cf(&self.cf)?,
            Action::Compact => self.engine().compact_all()?,
            Action::Restart => self.restart()?,
        }
        Ok(Observation::None)
    }

    fn current(&self) -> MidgeResult<Observation> {
        let tx = self
            .engine()
            .begin_tx(self.cf.id(), TransactionMode::ReadOnly)?;
        Self::scan(&tx, &Scan::default())
    }

    fn close(&mut self) -> MidgeResult<()> {
        self.transactions = [None, None];
        if let Some(mut engine) = self.engine.take() {
            engine.shutdown(Duration::from_secs(10))?;
        }
        Ok(())
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn fail(step: usize, kind: FailureKind, detail: String, counters: &Counters) -> Failure {
    Failure {
        step,
        kind,
        detail,
        expected: None,
        actual: None,
        counters: Box::new(counters.clone()),
        api_signature: None,
    }
}

fn api_fail(step: usize, action: &'static str, error: &MidgeError, counters: &Counters) -> Failure {
    let mut failure = fail(step, FailureKind::Api, error.to_string(), counters);
    let debug = format!("{error:?}");
    let variant = debug.split(['(', '{']).next().expect("error variant");
    failure.api_signature = Some(format!("{action}:{variant}"));
    failure
}

fn action_name(action: &Action) -> &'static str {
    match action {
        Action::Begin(_) => "begin",
        Action::Write(_, Intent::Put { .. }) => "put",
        Action::Write(_, Intent::Delete { .. }) => "delete",
        Action::Write(_, Intent::DeleteRange { .. }) => "delete_range",
        Action::Read(..) => "get",
        Action::Scan(..) => "scan",
        Action::Commit(_) => "commit",
        Action::Rollback(_) => "rollback",
        Action::Flush => "flush",
        Action::Compact => "compact",
        Action::Restart => "restart",
    }
}

fn spill_files(root: &Path) -> std::io::Result<usize> {
    let entries = match std::fs::read_dir(root.join("txn")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    };
    let mut count = 0;
    for entry in entries {
        if entry?.file_type()?.is_file() {
            count += 1;
        }
    }
    Ok(count)
}

pub fn execute(
    history: &History,
    fixture: Fixture,
    require_spill: bool,
) -> Result<Counters, Failure> {
    let mut counters = Counters::default();
    if !model::is_legal(&history.actions) {
        return Err(fail(
            0,
            FailureKind::Harness,
            "illegal concrete history".into(),
            &counters,
        ));
    }
    let directory = tempfile::tempdir()
        .map_err(|error| fail(0, FailureKind::Harness, error.to_string(), &counters))?;
    let mut driver = Driver::new(directory.path(), fixture)
        .map_err(|error| api_fail(0, "open", &error, &counters))?;
    let mut model = Model::default();
    for (step, action) in history.actions.iter().enumerate() {
        counters.operations += 1;
        match action {
            Action::Read(..) => counters.reads += 1,
            Action::Scan(..) => counters.scans += 1,
            Action::Commit(..) => counters.commits += 1,
            Action::Restart => counters.restarts += 1,
            Action::Flush | Action::Compact => counters.maintenance += 1,
            _ => {}
        }
        let actual = driver
            .apply(action, fixture)
            .map_err(|error| api_fail(step, action_name(action), &error, &counters))?;
        // Only successful accepted operations advance the oracle. An unexpected
        // API error fails the probe; it is not assumed to imply nonapplication.
        let expected = model.apply(action).expect("validated legal history");
        if actual != expected {
            let kind = if matches!(action, Action::Read(..)) {
                FailureKind::Read
            } else {
                FailureKind::Scan
            };
            let mut failure = fail(
                step,
                kind,
                "public observation differs from oracle".into(),
                &counters,
            );
            failure.expected = Some(Box::new(expected));
            failure.actual = Some(Box::new(actual));
            return Err(failure);
        }
        let files = spill_files(directory.path())
            .map_err(|error| fail(step, FailureKind::Harness, error.to_string(), &counters))?;
        counters.peak_spill_files = counters.peak_spill_files.max(files);
    }
    let step = history.actions.len();
    let actual = driver
        .current()
        .map_err(|error| api_fail(step, "final_scan", &error, &counters))?;
    let expected = Observation::Rows(model.committed.into_iter().collect());
    if actual != expected {
        let mut failure = fail(
            step,
            FailureKind::FinalState,
            "final committed state differs".into(),
            &counters,
        );
        failure.actual = Some(Box::new(actual));
        failure.expected = Some(Box::new(expected));
        return Err(failure);
    }
    driver
        .close()
        .map_err(|error| api_fail(step, "shutdown", &error, &counters))?;
    if require_spill
        && matches!(fixture.read_path, ReadPath::Spilled)
        && counters.peak_spill_files == 0
    {
        return Err(fail(
            step,
            FailureKind::SpillCoverage,
            "spilled fixture never produced a spill file".into(),
            &counters,
        ));
    }
    Ok(counters)
}

/// Structurally remove legal chunks while preserving the failure class. Never
/// turn a missing Begin into a fake engine defect. The deterministic replay cap
/// bounds minimization separately from the campaign's operation budget.
fn minimize(
    history: &History,
    fixture: Fixture,
    failure: &Failure,
) -> (History, Failure, usize, bool) {
    if failure.kind == FailureKind::SpillCoverage {
        // Coverage depends on the full inducing workload. Removing its writes
        // can manufacture missing spill even after the engine is repaired.
        return (history.clone(), failure.clone(), 0, false);
    }
    minimize_with(history, failure, |candidate| {
        execute(candidate, fixture, false)
    })
}

fn minimize_with(
    history: &History,
    failure: &Failure,
    mut replay: impl FnMut(&History) -> Result<Counters, Failure>,
) -> (History, Failure, usize, bool) {
    const MAX_REPLAYS: usize = 128;
    let mut current = history.clone();
    let mut current_failure = failure.clone();
    let mut granularity = 2;
    let mut replays = 0;
    while current.actions.len() >= 2 && replays < MAX_REPLAYS {
        let chunk = current.actions.len().div_ceil(granularity);
        let mut reduced = false;
        for start in (0..current.actions.len()).step_by(chunk) {
            if replays == MAX_REPLAYS {
                break;
            }
            let mut candidate = current.clone();
            candidate
                .actions
                .drain(start..(start + chunk).min(current.actions.len()));
            if !model::is_legal(&candidate.actions) {
                continue;
            }
            replays += 1;
            if let Err(next) = replay(&candidate) {
                if next.kind == failure.kind && next.api_signature == failure.api_signature {
                    current = candidate;
                    current_failure = next;
                    granularity = granularity.saturating_sub(1).max(2);
                    reduced = true;
                    break;
                }
            }
        }
        if !reduced {
            if granularity >= current.actions.len() {
                break;
            }
            granularity = (granularity * 2).min(current.actions.len());
        }
    }
    (current, current_failure, replays, replays < MAX_REPLAYS)
}

#[derive(Serialize)]
struct Revision {
    head: String,
    dirty: bool,
    source: &'static str,
}

fn revision() -> Revision {
    let Ok(sha) = Command::new("git").args(["rev-parse", "HEAD"]).output() else {
        return archive_revision();
    };
    if !sha.status.success() {
        return archive_revision();
    }
    let status = Command::new("git")
        .args(["status", "--porcelain"])
        .output()
        .expect("read working state");
    assert!(status.status.success());
    Revision {
        head: String::from_utf8(sha.stdout)
            .expect("ASCII SHA")
            .trim()
            .to_string(),
        dirty: !status.stdout.is_empty(),
        source: "git",
    }
}

fn archive_revision() -> Revision {
    let supplied = std::env::var("MIDGE_DISCOVERY_SOURCE_REVISION")
        .ok()
        .filter(|value| !value.is_empty());
    if let Some(head) = &supplied {
        assert!(
            head.len() == 40 && head.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "source archive revision must be a full hexadecimal Git SHA"
        );
    }
    let dirty = match std::env::var("MIDGE_DISCOVERY_SOURCE_DIRTY").as_deref() {
        Ok("false") => false,
        Ok("true") | Err(_) => true,
        Ok(_) => panic!("source archive dirty state must be true or false"),
    };
    assert!(
        supplied.is_some() || dirty,
        "an unversioned archive cannot be clean"
    );
    Revision {
        head: supplied.unwrap_or_else(|| "unversioned-archive".to_string()),
        dirty,
        source: "archive",
    }
}

#[derive(Serialize)]
struct Counterexample<'a> {
    revision: &'a Revision,
    seed: u64,
    fixture: Fixture,
    durability: &'static str,
    failpoint_ordinal: Option<usize>,
    original: &'a History,
    original_failure: &'a Failure,
    original_require_spill: bool,
    minimized: History,
    minimized_failure: Failure,
    minimized_require_spill: bool,
    minimization_replays: usize,
    minimization_complete: bool,
    minimization_strategy: &'static str,
}

fn write_json(path: &Path, value: &impl Serialize) {
    publish_json(path, value, || Ok(())).expect("persist discovery artifact");
}

fn publish_json(
    path: &Path,
    value: &impl Serialize,
    before_publish: impl FnOnce() -> std::io::Result<()>,
) -> std::io::Result<()> {
    let bytes = serde_json::to_vec_pretty(value)?;
    let parent = path.parent().expect("artifact path has parent");
    let mut staged = tempfile::NamedTempFile::new_in(parent)?;
    staged.write_all(&bytes)?;
    staged.as_file().sync_all()?;
    before_publish()?;
    staged.persist(path).map_err(|error| error.error)?;
    #[cfg(unix)]
    std::fs::File::open(parent)?.sync_all()?;
    Ok(())
}

/// Replaying uses concrete actions, never regenerated random inputs. The other
/// artifact fields remain provenance rather than executable instructions.
pub fn replay(path: &Path) {
    #[derive(Deserialize)]
    struct SavedCounterexample {
        fixture: Fixture,
        minimized: History,
        minimized_require_spill: bool,
    }
    let bytes = std::fs::read(path).expect("read counterexample artifact");
    let saved: SavedCounterexample =
        serde_json::from_slice(&bytes).expect("decode counterexample artifact");
    if let Err(failure) = execute(
        &saved.minimized,
        saved.fixture,
        saved.minimized_require_spill,
    ) {
        panic!("replayed mismatch in {}: {failure:?}", path.display());
    }
}

pub fn campaign(profile: &str, histories: &[History], fixtures: &[Fixture]) {
    let revision = revision();
    let root = std::env::var_os("MIDGE_DISCOVERY_ARTIFACT_DIR")
        .map_or_else(|| PathBuf::from("target/discovery-031"), PathBuf::from);
    std::fs::create_dir_all(&root).expect("artifact directory");
    let root = root.join(uuid::Uuid::new_v4().to_string());
    std::fs::create_dir(&root).expect("unique attempt-owned artifact directory");
    // Persist the entire corpus before any backend executes it.
    write_json(&root.join("corpus.json"), &histories);
    write_json(&root.join("revision.json"), &revision);
    write_json(
        &root.join("run.json"),
        &serde_json::json!({
            "revision": revision, "seed": SEED, "profile": profile,
            "fixtures": fixtures, "histories": histories.len(),
            "max_operations": histories.iter().map(|history| history.actions.len()).max(),
            "scope": "logical histories only; crash, race, retry, TTL, and conflict-policy probes are separate",
        }),
    );
    let mut failures = 0;
    let mut successes = Vec::new();
    for fixture in fixtures {
        for history in histories {
            match execute(history, *fixture, true) {
                Ok(counters) => {
                    successes.push((history.ordinal, history.template, fixture, counters));
                }
                Err(failure) => {
                    failures += 1;
                    let mut artifact = Counterexample {
                        revision: &revision,
                        seed: SEED,
                        fixture: *fixture,
                        durability: fixture.backend.durability(),
                        failpoint_ordinal: None,
                        original: history,
                        original_failure: &failure,
                        original_require_spill: true,
                        minimized: history.clone(),
                        minimized_failure: failure.clone(),
                        minimized_require_spill: true,
                        minimization_replays: 0,
                        minimization_complete: false,
                        minimization_strategy: if failure.kind == FailureKind::SpillCoverage {
                            "retain_fixture_workload"
                        } else {
                            "legal_chunk_deletion"
                        },
                    };
                    let path = root.join(format!(
                        "failure-{}-{:?}-{:?}.json",
                        history.ordinal, fixture.backend, fixture.read_path
                    ));
                    // Retain a replayable failure even if a watchdog interrupts
                    // the subsequent structural minimization.
                    write_json(&path, &artifact);
                    let (minimized, minimized_failure, minimization_replays, minimization_complete) =
                        minimize(history, *fixture, &failure);
                    artifact.minimized = minimized;
                    artifact.minimized_failure = minimized_failure;
                    artifact.minimized_require_spill = failure.kind == FailureKind::SpillCoverage;
                    artifact.minimization_replays = minimization_replays;
                    artifact.minimization_complete = minimization_complete;
                    write_json(&path, &artifact);
                    eprintln!(
                        "discovery mismatch: {}: {:?} at step {}: {}",
                        path.display(),
                        failure.kind,
                        failure.step,
                        failure.detail
                    );
                }
            }
        }
    }
    write_json(&root.join("successes.json"), &successes);
    eprintln!("discovery artifacts: {}", root.display());
    assert_eq!(
        failures,
        0,
        "discovery mismatches; replay artifacts in {}",
        root.display()
    );
}
