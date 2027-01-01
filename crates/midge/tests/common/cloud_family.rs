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

pub(super) const CONTROL: &str = "outage/midge_primary_lease.json";
pub(super) const MANIFEST: &str = "outage/MANIFEST-";
pub(super) const SHUTDOWN: Duration = Duration::from_secs(20);

pub(super) fn open(cache: &Path, store: &SimulatedObjectStore, clock: &SimulatedClock) -> Engine {
    let options = options(cache, &store.process(), clock)
        .build()
        .expect("simulated options");
    Engine::open(options).expect("open simulated cloud engine")
}

/// Open an engine that the caller can crash through `process`.
pub(super) fn open_process(
    cache: &Path,
    process: &SimulatedObjectStore,
    clock: &SimulatedClock,
) -> Engine {
    let options = options(cache, process, clock)
        .shutdown_cloud_drain_timeout_for_testing(Duration::from_millis(100))
        .build()
        .expect("simulated crash options");
    Engine::open(options).expect("open simulated cloud engine")
}

fn options(
    cache: &Path,
    process: &SimulatedObjectStore,
    clock: &SimulatedClock,
) -> cntryl_midge::OpenOptionsBuilder {
    OpenOptions::cloud(
        cache,
        CloudStorageLocation::new(
            CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
            "outage/",
        ),
    )
    .object_store_for_testing(Arc::new(process.clone()))
    .lease_clock_for_testing(Arc::new(clock.clone()))
    // Keep periodic renewals outside the short control outage.
    .lease_ttl(Duration::from_mins(10))
}

pub(super) fn put(engine: &Engine, family: &str, value: &str) -> MidgeResult<()> {
    let family = engine
        .get_column_family(family)
        .ok_or_else(|| MidgeError::InvalidArgument(format!("no family {family}")))?;
    let mut write = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    write.put(b"key".to_vec(), value.as_bytes().to_vec(), None)?;
    write.commit(WriteOptions::strict())?;
    Ok(())
}

pub(super) fn get(engine: &Engine, family: &str) -> Option<Vec<u8>> {
    let family = engine.get_column_family(family)?;
    let read = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    read.get(b"key")
        .expect("read key")
        .map(|value| value.to_vec())
}

/// Apply the control write but lose its reply.
pub(super) fn unanswered<T>(
    store: &SimulatedObjectStore,
    change: impl FnOnce() -> MidgeResult<T>,
) -> MidgeResult<T> {
    store.set_schedule(Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::FailAfter(Failure::Timeout)],
        scope: vec![CONTROL.into()],
        operations: vec![Operation::Put],
    });
    let result = change();
    store.set_schedule(Schedule::Eager);
    result
}

/// A staged manifest alone must not make the change visible. Refuse the
/// immutable root upload after the manifest write and before the control CAS.
pub(super) fn refused_before_submission<T>(
    store: &SimulatedObjectStore,
    change: impl FnOnce() -> MidgeResult<T>,
) -> MidgeError {
    let control = store.object(CONTROL).expect("shared control");
    let staged = store
        .keys()
        .into_iter()
        .filter(|key| key.starts_with(MANIFEST))
        .count();
    store.set_schedule(Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec!["outage/roots/".into()],
        operations: vec![Operation::Put],
    });
    let error = change().err().expect("root staging must fail");
    store.set_schedule(Schedule::Eager);
    assert_eq!(store.object(CONTROL).unwrap(), control);
    assert!(
        store
            .keys()
            .into_iter()
            .filter(|key| key.starts_with(MANIFEST))
            .count()
            > staged
    );
    error
}

/// End the process without a clean shutdown and let its lease run out.
pub(super) fn crash(mut engine: Engine, process: &SimulatedObjectStore, clock: &SimulatedClock) {
    process.process_crash();
    // Expire the dead process's authority before joining its workers.
    // Otherwise teardown can keep retrying a final flush against the
    // unreachable provider while still owning the private directory.
    clock.advance(Duration::from_mins(20));
    let _ = engine.shutdown(SHUTDOWN);
    drop(engine);
}
