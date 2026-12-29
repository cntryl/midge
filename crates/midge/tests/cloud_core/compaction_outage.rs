//! Default settings: an outage that hits a compaction must not outlast itself.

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

const KEYS: usize = 40;
const SHUTDOWN: Duration = Duration::from_secs(20);

fn open(cache: &Path, store: &SimulatedObjectStore, clock: &SimulatedClock) -> Engine {
    Engine::open(
        OpenOptions::cloud(
            cache,
            CloudStorageLocation::new(
                CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
                "outage/",
            ),
        )
        .object_store_for_testing(Arc::new(store.process()))
        .lease_clock_for_testing(Arc::new(clock.clone()))
        .lease_ttl(Duration::from_mins(1))
        .build()
        .expect("build simulated cloud options"),
    )
    .expect("open simulated cloud engine")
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

#[test]
fn should_keep_accepting_writes_when_an_outage_interrupted_a_compaction() {
    // Arrange: a compaction has failed because the store refused metadata.
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = open(cache.path(), &store, &clock);
    for round in 0..3 {
        write_and_flush(&engine, round).expect("flush before the outage");
    }
    store.set_schedule(Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec!["outage/MANIFEST-".into(), "outage/INTENTS-".into()],
        operations: vec![Operation::Put],
    });
    let interrupted = engine.compact_all();

    // Act: the store recovers, and the same engine keeps writing.
    store.set_schedule(Schedule::Eager);
    let deadline = Instant::now() + Duration::from_mins(1);
    let mut round = 3;
    let mut stopped = None;
    while round < 60 {
        match write_and_flush(&engine, round) {
            Ok(()) => round += 1,
            // Ordinary backpressure ends by itself once compaction catches up.
            Err(MidgeError::WriteStall(_)) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(error) => {
                stopped = Some((round, error));
                break;
            }
        }
    }
    let shutdown = engine.shutdown(SHUTDOWN);

    // Assert
    assert!(interrupted.is_err(), "the outage must hit the compaction");
    assert!(stopped.is_none(), "writes never resumed: {stopped:?}");
    shutdown.expect("shut down after the outage");
    let empty = tempfile::tempdir().expect("create empty cache");
    let mut reopened = open(empty.path(), &store, &clock);
    let family = reopened
        .get_column_family("default")
        .expect("default family");
    let read = reopened
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    for key in 0..KEYS {
        assert_eq!(
            read.get(format!("key-{key:03}").as_bytes())
                .expect("read acknowledged key")
                .as_deref(),
            Some(format!("round-059-{key:03}").as_bytes())
        );
    }
    drop(read);
    reopened
        .shutdown(SHUTDOWN)
        .expect("shut down recovered engine");
}
