//! A compaction whose publication is interrupted by a store failure.
//!
//! The simulated store fails individual immutable writes. A control PUT can
//! also arrive after its caller timed out and a replacement writer took over.

use cntryl_midge::__internal::simulation::{
    Failure, Fate, Operation, Schedule, SimulatedClock, SimulatedObjectStore,
};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MidgeError, MidgeResult, OpenOptions,
    TransactionMode, WriteOptions,
};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const OUTPUT_UPLOADED: &str = "midge::compaction::before_control_submission";
const MANIFEST: &str = "outage/MANIFEST-";
const INTENTS: &str = "outage/INTENTS-";
const ROOT: &str = "outage/roots/";
const CONTROL: &str = "outage/midge_primary_lease.json";
const KEYS: usize = 40;
const SHUTDOWN: Duration = Duration::from_secs(20);

struct Fixture {
    store: SimulatedObjectStore,
    clock: SimulatedClock,
}

impl Fixture {
    fn new() -> Self {
        Self {
            store: SimulatedObjectStore::versioned(Schedule::Eager),
            clock: SimulatedClock::new(),
        }
    }

    fn open(&self, cache: &Path, answer_within: Duration) -> Engine {
        Engine::open(
            OpenOptions::cloud(
                cache,
                CloudStorageLocation::new(
                    CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
                    "outage/",
                ),
            )
            .object_store_for_testing(Arc::new(self.store.process()))
            .lease_clock_for_testing(Arc::new(self.clock.clone()))
            .lease_ttl(Duration::from_mins(1))
            .storage_io_timeout_for_testing(Duration::from_secs(2))
            // Only an explicit call may merge, so no phase is reached early.
            .background_compaction_for_testing(false)
            .runtime_response_timeout_for_testing(answer_within)
            .build()
            .expect("build simulated cloud options"),
        )
        .expect("open simulated cloud engine")
    }

    /// Open an engine whose three flushed files are ready for a manual merge.
    fn open_with_debt(&self, cache: &Path, answer_within: Duration) -> Engine {
        let engine = self.open(cache, answer_within);
        for round in 0..3 {
            write_and_flush(&engine, round).expect("flush before the outage");
        }
        engine
    }

    fn fail_metadata_writes_from(&self, phase: &str, fate: Fate) {
        self.store.set_schedule(Schedule::Seeded {
            seed: 7,
            fates: vec![fate],
            scope: vec![phase.into()],
            operations: vec![Operation::Put],
        });
    }

    fn end_outage(&self, phase: &str) {
        self.store.set_schedule(Schedule::Eager);
        assert!(
            self.store.trace().iter().any(|(id, fate)| {
                id.key.starts_with(phase) && id.operation == Operation::Put && *fate != Fate::Normal
            }),
            "the store did not reject the targeted metadata write {phase}"
        );
        let _ = self.store.land_late_effects();
    }

    fn sst_objects(&self) -> Vec<String> {
        let mut keys = self.store.keys();
        keys.retain(|key| key.contains(".sst"));
        keys
    }

    /// Read every key from the object store alone.
    fn assert_recovers_round(&self, round: usize) {
        let cache = tempfile::tempdir().expect("create empty cache");
        let mut engine = self.open(cache.path(), Duration::from_secs(30));
        assert_round(&engine, round);
        engine
            .shutdown(SHUTDOWN)
            .expect("shut down recovered engine");
    }
}

/// Wait until a publication attempt has failed. The caller can be answered
/// before the last phase, so its result does not show this.
fn wait_for_failed_publication(engine: &Engine) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while engine
        .metrics()
        .get_runtime_metrics()
        .expect("read compaction metrics")
        .compaction_failures
        == 0
    {
        assert!(Instant::now() < deadline, "the outage never failed a phase");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn write_and_flush(engine: &Engine, round: usize) -> MidgeResult<()> {
    let family = engine.get_column_family("default").expect("default family");
    let mut write = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    for key in 0..KEYS {
        write.put(
            format!("key-{key:03}").into_bytes(),
            format!("round-{round:03}-{key:03}").into_bytes(),
            None,
        )?;
    }
    write.commit(WriteOptions::best_effort())?;
    engine.flush_cf(&family)
}

/// Write through ordinary backpressure. A stall must end by itself.
fn write_when_admitted(engine: &Engine, round: usize) -> MidgeResult<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match write_and_flush(engine, round) {
            Err(MidgeError::WriteStall(_)) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20));
            }
            result => return result,
        }
    }
}

fn assert_round(engine: &Engine, round: usize) {
    let family = engine.get_column_family("default").expect("default family");
    let read = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    for key in 0..KEYS {
        let value = read
            .get(format!("key-{key:03}").as_bytes())
            .expect("read acknowledged key");
        assert_eq!(
            value.as_deref(),
            Some(format!("round-{round:03}-{key:03}").as_bytes()),
            "key {key}"
        );
    }
}

fn verify_compaction_resumes_after(phase: &str) {
    for fate in [Fate::FailBefore(Failure::Server), Fate::Late] {
        // Arrange
        let _scenario = fail::FailScenario::setup();
        let fixture = Fixture::new();
        let cache = tempfile::tempdir().expect("create cache");
        let mut engine = fixture.open_with_debt(cache.path(), Duration::from_secs(30));
        let inputs = fixture.sst_objects();
        let control = fixture.store.object(CONTROL).unwrap();
        fixture.fail_metadata_writes_from(phase, fate);

        // Act
        let interrupted = engine.compact_all();
        wait_for_failed_publication(&engine);
        let held = fixture.sst_objects();
        fixture.end_outage(phase);

        // Assert
        assert!(
            matches!(
                interrupted,
                Err(MidgeError::Io(_) | MidgeError::Timeout(_) | MidgeError::Busy(_))
            ),
            "{fate:?}: {interrupted:?}"
        );
        assert_eq!(fixture.store.object(CONTROL).unwrap(), control);
        assert!(
            inputs.iter().all(|input| held.contains(input)),
            "{fate:?}: an unsettled compaction deleted its input"
        );
        let staged: Vec<_> = held
            .iter()
            .filter(|key| !inputs.contains(key))
            .map(|key| (key, fixture.store.object(key).unwrap()))
            .collect();
        assert!(
            !staged.is_empty(),
            "the outage must follow a physical upload"
        );
        engine
            .compact_all()
            .unwrap_or_else(|error| panic!("{fate:?}: compaction never resumed: {error}"));
        for (key, bytes) in staged {
            assert_eq!(
                fixture.store.object(key).unwrap(),
                bytes,
                "changed staged object {key}"
            );
        }
        for round in 3..23 {
            write_when_admitted(&engine, round)
                .unwrap_or_else(|error| panic!("{fate:?}: write {round}: {error}"));
        }
        engine
            .shutdown(SHUTDOWN)
            .expect("shut down after the outage");
        fixture.assert_recovers_round(22);
    }
}

#[test]
fn should_resume_compaction_when_the_store_refuses_the_staged_intent() {
    verify_compaction_resumes_after(INTENTS);
}

#[test]
fn should_resume_compaction_when_the_store_refuses_the_staged_manifest() {
    verify_compaction_resumes_after(MANIFEST);
}

#[test]
fn should_resume_compaction_when_the_store_refuses_the_immutable_root() {
    verify_compaction_resumes_after(ROOT);
}

#[test]
fn should_resume_compaction_when_the_same_outage_interrupted_a_column_family_create() {
    let _scenario = fail::FailScenario::setup();
    for phase in [MANIFEST, INTENTS, ROOT] {
        // Arrange
        let fixture = Fixture::new();
        let cache = tempfile::tempdir().expect("create cache");
        let mut engine = fixture.open_with_debt(cache.path(), Duration::from_secs(30));
        fixture.fail_metadata_writes_from(phase, Fate::FailBefore(Failure::Server));
        engine
            .compact_all()
            .expect_err("the outage must hit compaction");
        wait_for_failed_publication(&engine);
        let created = engine.create_column_family("orders");
        fixture.end_outage(phase);

        // Act
        engine.compact_all().expect("retry compaction");
        let listed = engine.get_column_family("orders").is_some();
        let retried = engine.create_column_family("orders");
        write_when_admitted(&engine, 3).expect("write after compaction retry");
        engine
            .shutdown(SHUTDOWN)
            .expect("shut down after the outage");

        // Assert
        assert!(
            matches!(
                created,
                Err(MidgeError::Io(_) | MidgeError::Timeout(_) | MidgeError::Busy(_))
            ),
            "{phase}: the create must be interrupted"
        );
        assert!(
            !listed,
            "an unselected create must not leak into the compaction"
        );
        let orders = retried.expect("retry create after metadata recovers");
        let empty = tempfile::tempdir().expect("create empty cache");
        let mut reopened = fixture.open(empty.path(), Duration::from_secs(30));
        assert_round(&reopened, 3);
        assert_eq!(
            reopened.get_column_family("orders").unwrap().id(),
            orders.id()
        );
        reopened
            .shutdown(SHUTDOWN)
            .expect("shut down recovered engine");
    }
}

/// A compaction is settled by one control write. Delay that write, and during
/// an outage also refuse every control write that follows it.
fn verify_late_settlement(outage: bool) {
    let _scenario = fail::FailScenario::setup();
    let fixture = Fixture::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = fixture.open_with_debt(cache.path(), Duration::from_secs(30));
    let inputs = fixture.sst_objects();
    let mut settlement = fixture
        .store
        .trace()
        .into_iter()
        .rev()
        .find(|(request, _)| request.key == CONTROL && request.operation == Operation::Put)
        .expect("control publication")
        .0;
    settlement.occurrence += 1;
    let mut faults = std::collections::BTreeMap::from([(settlement.clone(), Fate::Late)]);
    if outage {
        faults.extend((1..1_000).map(|later| {
            let mut request = settlement.clone();
            request.occurrence += later;
            (request, Fate::FailBefore(Failure::Server))
        }));
    }
    fixture.store.set_schedule(Schedule::Scripted(faults));

    let result = engine.compact_all();
    fixture.store.set_schedule(Schedule::Eager);
    let staged = fixture.sst_objects();
    let outputs: Vec<_> = staged
        .iter()
        .filter(|key| !inputs.contains(key))
        .map(|key| (key, fixture.store.object(key).unwrap()))
        .collect();
    assert_ne!(outputs.len(), 0);
    assert!(inputs.iter().all(|key| staged.contains(key)));
    assert!(
        if outage {
            matches!(result, Err(MidgeError::OutcomeUnknown(_)))
        } else {
            result.is_ok()
        },
        "outage={outage}: {result:?}"
    );
    let before_landing = fixture.store.object(CONTROL).unwrap();
    assert!(fixture.store.land_late(&settlement));
    // Without an outage, a repeated settlement already won, so the late copy
    // must change nothing. Otherwise recovery needs the exact staged output.
    assert_eq!(
        fixture.store.object(CONTROL).unwrap() != before_landing,
        outage
    );
    fixture.clock.advance(Duration::from_mins(5));
    let _ = engine.shutdown(SHUTDOWN);
    drop(engine);

    let fresh = tempfile::tempdir().expect("empty cache");
    let mut reopened = fixture.open(fresh.path(), Duration::from_secs(30));
    assert_round(&reopened, 2);
    let layout = reopened.metrics().get_storage_layout().unwrap();
    let tables: Vec<_> = layout
        .levels
        .iter()
        .flat_map(|level| &level.files)
        .collect();
    assert_eq!(tables.len(), outputs.len());
    for (key, bytes) in outputs {
        assert_eq!(fixture.store.object(key).unwrap(), bytes);
        assert!(tables.iter().any(|table| key.ends_with(&table.name)));
    }
    reopened
        .shutdown(SHUTDOWN)
        .expect("shutdown after cold recovery");
}

#[test]
fn should_recover_compacted_bytes_when_settlement_lands_after_an_outage() {
    verify_late_settlement(true);
}

#[test]
fn should_settle_compaction_once_when_only_the_settlement_reply_is_late() {
    verify_late_settlement(false);
}

#[test]
fn should_finish_compaction_when_its_caller_stops_waiting() {
    // Arrange: hold the publication for longer than its caller waits.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let fixture = Fixture::new();
    let cache = tempfile::tempdir().expect("create cache");
    let answer_within = Duration::from_secs(3);
    let mut engine = fixture.open_with_debt(cache.path(), answer_within);
    let (notify, observed) = std::sync::mpsc::channel();
    fail::cfg_callback(OUTPUT_UPLOADED, move || {
        notify.send(()).unwrap();
        std::thread::sleep(answer_within + Duration::from_millis(500));
    })
    .expect("hold the publication worker");

    // Act
    let abandoned = engine.compact_all();
    fail::remove(OUTPUT_UPLOADED);
    observed
        .try_recv()
        .expect("publication worker held before submission");
    let deadline = Instant::now() + Duration::from_secs(30);
    let finished = loop {
        // The held worker can outlive this call's own three seconds too.
        match engine.compact_all() {
            Err(MidgeError::Timeout(_)) if Instant::now() < deadline => {}
            result => break result,
        }
    };
    let shutdown = engine.shutdown(SHUTDOWN);

    // Assert
    assert!(
        matches!(abandoned, Err(MidgeError::Timeout(_))),
        "{abandoned:?}"
    );
    finished.expect("a caller's timeout must not stop later compactions");
    shutdown.expect("shut down after the abandoned call");
    fixture.assert_recovers_round(2);
    scenario.teardown();
}

#[test]
fn should_recover_after_shutdown_when_an_interrupted_compaction_is_still_waiting() {
    let _scenario = fail::FailScenario::setup();
    for phase in [MANIFEST, INTENTS, ROOT] {
        // Arrange
        let fixture = Fixture::new();
        let cache = tempfile::tempdir().expect("create cache");
        let mut engine = fixture.open_with_debt(cache.path(), Duration::from_secs(30));
        fixture.fail_metadata_writes_from(phase, Fate::FailBefore(Failure::Server));
        engine
            .compact_all()
            .expect_err("the outage must hit compaction");
        wait_for_failed_publication(&engine);

        // Act: shut down during the outage, so the publication cannot settle.
        let started = Instant::now();
        let interrupted = engine.shutdown(SHUTDOWN);
        let elapsed = started.elapsed();
        drop(engine);
        fixture.end_outage(phase);
        let mut reopened = fixture.open(cache.path(), Duration::from_secs(30));
        let compacted = reopened.compact_all();
        let shutdown = reopened.shutdown(SHUTDOWN);

        // Assert
        interrupted.unwrap_or_else(|error| panic!("{phase}: shutdown failed: {error}"));
        assert!(elapsed < SHUTDOWN, "{phase}: shutdown took {elapsed:?}");
        compacted.unwrap_or_else(|error| panic!("{phase}: reopen did not settle it: {error}"));
        shutdown.expect("shut down reopened engine");
        fixture.assert_recovers_round(2);
    }
}
