//! A lost control readback after submission requires a fresh grant before
//! further writes. A successor must still recover what actually landed.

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

const LEASE: &str = "outage/midge_primary_lease.json";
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
        .lease_ttl(Duration::from_mins(5))
        .storage_io_timeout(Duration::from_secs(2))
        .build()
        .expect("build simulated cloud options"),
    )
    .expect("open simulated cloud engine")
}

fn put(engine: &Engine, key: &str, options: WriteOptions) -> MidgeResult<()> {
    let family = engine.get_column_family("default").expect("default family");
    let mut write = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    write.put(key.as_bytes().to_vec(), b"value".to_vec(), None)?;
    write.commit(options)
}

fn holds(engine: &Engine, key: &str) -> bool {
    let family = engine.get_column_family("default").expect("default family");
    let read = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    read.get(key.as_bytes()).expect("read key").is_some()
}

#[test]
fn should_recover_a_selected_commit_when_its_control_readback_fails() {
    for failure in [Failure::Timeout, Failure::Server, Failure::Transport] {
        for asynchronous in [false, true] {
            // Arrange
            let store = SimulatedObjectStore::versioned(Schedule::Eager);
            let clock = SimulatedClock::new();
            let cache = tempfile::tempdir().expect("create cache");
            let engine = open(cache.path(), &store, &clock);
            put(&engine, "before", WriteOptions::cloud_strict()).unwrap();
            let before = store.object(LEASE).expect("control");
            store.set_schedule(Schedule::Seeded {
                seed: 7,
                fates: vec![Fate::FailBefore(failure)],
                scope: vec![LEASE.into()],
                operations: vec![Operation::RangeRead],
            });

            // Act
            let result = if asynchronous {
                let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
                tx.put(b"during".to_vec(), b"value".to_vec(), None).unwrap();
                let sequence = tx
                    .commit_with_sequence(WriteOptions::cloud_async())
                    .unwrap();
                // The writer keeps retrying while it can. Until it gives up, a
                // wait reports that the commit is not durable yet.
                let deadline = Instant::now() + Duration::from_mins(1);
                loop {
                    match engine.wait_cloud_durable(sequence, SHUTDOWN) {
                        Ok(false) if Instant::now() < deadline => {}
                        ended => break ended,
                    }
                }
            } else {
                put(&engine, "during", WriteOptions::cloud_strict()).map(|()| true)
            };
            store.set_schedule(Schedule::Eager);
            let later = put(&engine, "stale", WriteOptions::cloud_strict());

            // Assert
            assert_ne!(
                store.object(LEASE).unwrap(),
                before,
                "the CAS must have landed"
            );
            // A wait may start after the writer has already stopped.
            assert!(
                matches!(result, Err(MidgeError::OutcomeUnknown(_)))
                    || asynchronous && matches!(result, Err(MidgeError::Fenced(_))),
                "asynchronous={asynchronous}: {result:?}"
            );
            assert!(matches!(later, Err(MidgeError::Fenced(_))), "{later:?}");
            drop(engine);
            clock.advance(Duration::from_mins(10));
            let empty = tempfile::tempdir().expect("fresh cache");
            let mut reopened = open(empty.path(), &store, &clock);
            assert!(holds(&reopened, "before") && holds(&reopened, "during"));
            assert!(!holds(&reopened, "stale"));
            put(&reopened, "later", WriteOptions::cloud_strict()).expect("write after recovery");
            assert!(holds(&reopened, "later"));
            reopened
                .shutdown(SHUTDOWN)
                .expect("shut down recovered engine");
        }
    }
}
