//! A compaction whose publication is interrupted by a store failure.
//!
//! Each failpoint callback only starts the outage at an exact phase. The
//! failures themselves come from the simulated object store.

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

const OUTPUT_UPLOADED: &str = "midge::compaction::after_remote_partition_evicted";
const INTENT_MIRRORED: &str = "slice7::after_compaction_output_durable_before_manifest_publish";
const MANIFEST_MIRRORED: &str = "slice6::after_manifest_persist_before_sst_gc";
const KEYS: usize = 40;
const SHUTDOWN: Duration = Duration::from_secs(20);

struct Fixture {
    store: SimulatedObjectStore,
    clock: SimulatedClock,
}

impl Fixture {
    fn new() -> Self {
        Self {
            store: SimulatedObjectStore::new(Schedule::Eager),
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
            .storage_io_timeout(Duration::from_secs(2))
            // Only an explicit call may merge, so no phase is reached early.
            .background_compaction(false)
            .runtime_response_timeout(answer_within)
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

    /// Fail every metadata write from the moment `phase` is reached.
    fn fail_metadata_writes_from(&self, phase: &str, fate: Fate) {
        let store = self.store.clone();
        fail::cfg_callback(phase, move || {
            store.set_schedule(Schedule::Seeded {
                seed: 7,
                fates: vec![fate],
                scope: vec!["outage/manifest/".into(), "outage/metadata".into()],
                operations: vec![Operation::Put],
            });
        })
        .expect("start the outage at an exact phase");
    }

    fn end_outage(&self, phase: &str) {
        fail::remove(phase);
        self.store.set_schedule(Schedule::Eager);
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
    // Once the manifest is mirrored, the store no longer needs the inputs and
    // the caller may already have its answer.
    let settled = phase == MANIFEST_MIRRORED;
    for fate in [Fate::FailBefore(Failure::Server), Fate::Late] {
        // Arrange
        let scenario = fail::FailScenario::setup();
        let fixture = Fixture::new();
        let cache = tempfile::tempdir().expect("create cache");
        let mut engine = fixture.open_with_debt(cache.path(), Duration::from_secs(30));
        let inputs = fixture.sst_objects();
        fixture.fail_metadata_writes_from(phase, fate);

        // Act: the store recovers after the caller was told about the failure.
        let interrupted = engine.compact_all();
        wait_for_failed_publication(&engine);
        let held = fixture.sst_objects();
        fixture.end_outage(phase);
        let resumed = engine.compact_all();
        let later_writes: Vec<_> = (3..23)
            .filter_map(|round| write_when_admitted(&engine, round).err())
            .collect();
        let shutdown = engine.shutdown(SHUTDOWN);

        // Assert
        assert!(settled || interrupted.is_err(), "{fate:?}: {interrupted:?}");
        assert!(
            settled || inputs.iter().all(|input| held.contains(input)),
            "{fate:?}: an unsettled compaction deleted its input"
        );
        resumed.unwrap_or_else(|error| panic!("{fate:?}: compaction never resumed: {error}"));
        assert!(later_writes.is_empty(), "{fate:?}: {later_writes:?}");
        shutdown.expect("shut down after the outage");
        fixture.assert_recovers_round(22);
        scenario.teardown();
    }
}

#[test]
fn should_resume_compaction_when_the_store_fails_before_its_intent_is_mirrored() {
    // Arrange
    let phase = OUTPUT_UPLOADED;

    // Act: end the outage and compact again in the same engine.
    // Assert: the shared scenario checks inputs, later writes and recovery.
    verify_compaction_resumes_after(phase);
}

#[test]
fn should_resume_compaction_when_the_store_fails_before_its_manifest_is_mirrored() {
    // Arrange
    let phase = INTENT_MIRRORED;

    // Act: end the outage and compact again in the same engine.
    // Assert: the shared scenario checks inputs, later writes and recovery.
    verify_compaction_resumes_after(phase);
}

#[test]
fn should_resume_compaction_when_the_store_fails_before_its_cleared_intent_is_mirrored() {
    // Arrange
    let phase = MANIFEST_MIRRORED;

    // Act: end the outage and compact again in the same engine.
    // Assert: the shared scenario checks inputs, later writes and recovery.
    verify_compaction_resumes_after(phase);
}

#[test]
fn should_resume_compaction_when_the_same_outage_interrupted_a_column_family_create() {
    for phase in [OUTPUT_UPLOADED, INTENT_MIRRORED, MANIFEST_MIRRORED] {
        // Arrange: the compaction is tried again while the create, which
        // failed after it, is still unsettled.
        let scenario = fail::FailScenario::setup();
        let fixture = Fixture::new();
        let cache = tempfile::tempdir().expect("create cache");
        let mut engine = fixture.open_with_debt(cache.path(), Duration::from_secs(30));
        fixture.fail_metadata_writes_from(phase, Fate::FailBefore(Failure::Server));
        let _ = engine.compact_all();
        wait_for_failed_publication(&engine);
        let created = engine.create_column_family("orders");
        fixture.end_outage(phase);

        // Act
        let deadline = Instant::now() + Duration::from_secs(30);
        let resumed = loop {
            match engine.compact_all() {
                Err(MidgeError::Fenced(_)) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                result => break result,
            }
        };
        let later_write = write_when_admitted(&engine, 3);
        let listed = engine.get_column_family("orders").is_some();
        let shutdown = engine.shutdown(SHUTDOWN);

        // Assert
        assert!(
            matches!(created, Err(MidgeError::Fenced(_))),
            "{phase}: the create must be interrupted"
        );
        resumed.unwrap_or_else(|error| panic!("{phase}: compaction never resumed: {error}"));
        later_write.unwrap_or_else(|error| panic!("{phase}: writes never resumed: {error}"));
        assert!(listed, "{phase}: the interrupted create takes effect");
        shutdown.expect("shut down after the outage");
        fixture.assert_recovers_round(3);
        scenario.teardown();
    }
}

#[test]
fn should_finish_compaction_when_its_caller_stops_waiting() {
    // Arrange: hold the publication for longer than its caller waits.
    let scenario = fail::FailScenario::setup();
    let fixture = Fixture::new();
    let cache = tempfile::tempdir().expect("create cache");
    let answer_within = Duration::from_secs(3);
    let mut engine = fixture.open_with_debt(cache.path(), answer_within);
    fail::cfg_callback(INTENT_MIRRORED, move || {
        std::thread::sleep(answer_within + Duration::from_millis(500));
    })
    .expect("hold the publication worker");

    // Act
    let abandoned = engine.compact_all();
    fail::remove(INTENT_MIRRORED);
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
    for phase in [OUTPUT_UPLOADED, INTENT_MIRRORED, MANIFEST_MIRRORED] {
        // Arrange
        let scenario = fail::FailScenario::setup();
        let fixture = Fixture::new();
        let cache = tempfile::tempdir().expect("create cache");
        let mut engine = fixture.open_with_debt(cache.path(), Duration::from_secs(30));
        fixture.fail_metadata_writes_from(phase, Fate::FailBefore(Failure::Server));
        let _ = engine.compact_all();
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
        scenario.teardown();
    }
}
