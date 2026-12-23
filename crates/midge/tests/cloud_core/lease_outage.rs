//! Default settings: a lease read that fails during a commit must not stop the
//! writes that follow it.

use cntryl_midge::__internal::simulation::{
    Failure, Fate, Operation, Schedule, SimulatedClock, SimulatedObjectStore,
};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MidgeError, MidgeResult, OpenOptions,
    TransactionMode, WriteOptions,
};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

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
fn should_accept_later_writes_when_a_lease_read_failed_during_a_commit() {
    for failure in [Failure::Timeout, Failure::Server, Failure::Transport] {
        for options in [WriteOptions::cloud_strict(), WriteOptions::cloud_async()] {
            // Arrange
            let store = SimulatedObjectStore::new(Schedule::Eager);
            let clock = SimulatedClock::new();
            let cache = tempfile::tempdir().expect("create cache");
            let mut engine = open(cache.path(), &store, &clock);
            put(&engine, "before", options).expect("write before the outage");
            store.set_schedule(Schedule::Seeded {
                seed: 7,
                fates: vec![Fate::FailBefore(failure)],
                scope: vec![LEASE.into()],
                operations: vec![Operation::Get],
            });
            let refused = put(&engine, "refused", options);
            store.set_schedule(Schedule::Eager);

            // Act
            let later = put(&engine, "later", options);
            let shutdown = engine.shutdown(SHUTDOWN);

            // Assert
            assert!(
                matches!(refused, Err(MidgeError::Busy(_))),
                "nothing was logged, so the commit reports that it may be retried: {refused:?}"
            );
            later.expect("write after the outage");
            shutdown.expect("shut down after the outage");
            let empty = tempfile::tempdir().expect("create empty cache");
            let mut reopened = open(empty.path(), &store, &clock);
            assert!(holds(&reopened, "before") && holds(&reopened, "later"));
            assert!(
                !holds(&reopened, "refused"),
                "a refused write is not applied"
            );
            reopened
                .shutdown(SHUTDOWN)
                .expect("shut down recovered engine");
        }
    }
}
