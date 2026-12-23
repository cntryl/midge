//! Default settings: an outage that hits a column-family change must not
//! outlast itself.

use cntryl_midge::__internal::simulation::{
    Failure, Fate, Operation, RequestId, Schedule, SimulatedClock, SimulatedObjectStore,
};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MidgeError, MidgeResult, OpenOptions,
    TransactionMode, WriteOptions,
};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const REGISTRY: &str = "outage/metadata/ddl.registry.json";
const SHUTDOWN: Duration = Duration::from_secs(20);
/// Far beyond the first retries, so only a stop that never ends exceeds it.
const RESUME_LIMIT: Duration = Duration::from_mins(1);

fn open(cache: &Path, store: &SimulatedObjectStore, clock: &SimulatedClock) -> Engine {
    open_process(cache, &store.process(), clock)
}

/// Open an engine that the caller can crash through `process`.
fn open_process(cache: &Path, process: &SimulatedObjectStore, clock: &SimulatedClock) -> Engine {
    Engine::open(
        OpenOptions::cloud(
            cache,
            CloudStorageLocation::new(
                CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
                "outage/",
            ),
        )
        .object_store_for_testing(Arc::new(process.clone()))
        .lease_clock_for_testing(Arc::new(clock.clone()))
        // Renewed every third of this, so no renewal reads the lease during a
        // test that fails one read of it by its position.
        .lease_ttl(Duration::from_mins(10))
        .build()
        .expect("build simulated cloud options"),
    )
    .expect("open simulated cloud engine")
}

fn put(engine: &Engine, family: &str, value: &str) -> MidgeResult<()> {
    let family = engine
        .get_column_family(family)
        .ok_or_else(|| MidgeError::InvalidArgument(format!("no family {family}")))?;
    let mut write = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    write.put(b"key".to_vec(), value.as_bytes().to_vec(), None)?;
    write.commit(WriteOptions::cloud_strict())
}

fn put_async(engine: &Engine, value: &str) -> u64 {
    let family = engine.get_column_family("default").expect("default family");
    let mut write = engine
        .begin_tx(family.id(), TransactionMode::ReadWrite)
        .expect("begin write");
    write
        .put(b"key".to_vec(), value.as_bytes().to_vec(), None)
        .expect("buffer write");
    write
        .commit_with_sequence(WriteOptions::cloud_async())
        .expect("accept write")
}

fn get(engine: &Engine, family: &str) -> Option<Vec<u8>> {
    let family = engine.get_column_family(family)?;
    let read = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("begin read");
    read.get(b"key")
        .expect("read key")
        .map(|value| value.to_vec())
}

/// Refuse registry writes, without applying them, while `change` runs.
fn interrupted<T>(
    store: &SimulatedObjectStore,
    failure: Failure,
    change: impl FnOnce() -> MidgeResult<T>,
) -> Option<MidgeError> {
    store.set_schedule(Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::FailBefore(failure)],
        scope: vec![REGISTRY.into()],
        operations: vec![Operation::Put],
    });
    let error = change().err();
    store.set_schedule(Schedule::Eager);
    error
}

/// Apply registry writes, but lose every reply, while `change` runs.
fn unanswered<T>(
    store: &SimulatedObjectStore,
    change: impl FnOnce() -> MidgeResult<T>,
) -> MidgeResult<T> {
    store.set_schedule(Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::FailAfter(Failure::Timeout)],
        scope: vec![REGISTRY.into()],
        operations: vec![Operation::Put],
    });
    let result = change();
    store.set_schedule(Schedule::Eager);
    result
}

/// Fail one lease read of `change` after another, until it is the read right
/// before the registry write. That one leaves the change prepared on disk.
fn refused_before_submission<T>(
    store: &SimulatedObjectStore,
    cache: &Path,
    mut change: impl FnMut() -> MidgeResult<T>,
) -> MidgeError {
    let lease_reads = || {
        let trace = store.trace().into_iter().map(|(request, _)| request);
        trace
            .filter(|request| request.operation == Operation::Get && request.key.contains("lease"))
            .collect::<Vec<_>>()
    };
    let key = lease_reads()
        .first()
        .expect("the lease was read")
        .key
        .clone();
    for skipped in 0..16 {
        let read = RequestId {
            operation: Operation::Get,
            key: key.clone(),
            occurrence: lease_reads().len() as u64 + skipped,
        };
        store.set_schedule(Schedule::Scripted(BTreeMap::from([(
            read,
            Fate::FailBefore(Failure::Server),
        )])));
        let result = change();
        store.set_schedule(Schedule::Eager);
        let error = result.err().expect("a lease read of the change must fail");
        if cache.join("ddl.prepare.json").exists() {
            return error;
        }
    }
    panic!("no lease read failed after the change was prepared");
}

/// End the process without a clean shutdown and let its lease run out.
fn crash(mut engine: Engine, process: &SimulatedObjectStore, clock: &SimulatedClock) {
    process.process_crash();
    let _ = engine.shutdown(Duration::from_millis(200));
    drop(engine);
    clock.advance(Duration::from_mins(20));
}

/// Write until it is accepted, with no other call that could settle the change.
fn write_until_accepted(engine: &Engine) -> MidgeResult<()> {
    let deadline = Instant::now() + RESUME_LIMIT;
    loop {
        match put(engine, "default", "after") {
            Err(MidgeError::Fenced(_)) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            result => return result,
        }
    }
}

#[test]
fn should_resume_writes_when_an_outage_interrupted_a_column_family_create() {
    for failure in [Failure::Server, Failure::Timeout] {
        // Arrange
        let store = SimulatedObjectStore::new(Schedule::Eager);
        let clock = SimulatedClock::new();
        let cache = tempfile::tempdir().expect("create cache");
        let mut engine = open(cache.path(), &store, &clock);
        put(&engine, "default", "before").expect("write before the outage");
        let refused = interrupted(&store, failure, || engine.create_column_family("orders"));

        // Act
        let resumed = write_until_accepted(&engine);
        let created = put(&engine, "orders", "first");
        let shutdown = engine.shutdown(SHUTDOWN);

        // Assert
        assert!(
            matches!(refused, Some(MidgeError::Fenced(_))),
            "{refused:?}"
        );
        resumed.expect("writes resume after the outage");
        created.expect("the interrupted create takes effect");
        shutdown.expect("shut down after the outage");
        let empty = tempfile::tempdir().expect("create empty cache");
        let mut reopened = open(empty.path(), &store, &clock);
        assert_eq!(
            get(&reopened, "default").as_deref(),
            Some(b"after".as_slice())
        );
        assert_eq!(
            get(&reopened, "orders").as_deref(),
            Some(b"first".as_slice())
        );
        reopened
            .shutdown(SHUTDOWN)
            .expect("shut down recovered engine");
    }
}

#[test]
fn should_resume_writes_when_an_outage_interrupted_a_column_family_drop() {
    for failure in [Failure::Server, Failure::Timeout] {
        // Arrange
        let store = SimulatedObjectStore::new(Schedule::Eager);
        let clock = SimulatedClock::new();
        let cache = tempfile::tempdir().expect("create cache");
        let mut engine = open(cache.path(), &store, &clock);
        let orders = engine
            .create_column_family("orders")
            .expect("create family");
        put(&engine, "orders", "first").expect("write before the outage");
        engine.flush_cf(&orders).expect("flush before the outage");
        let refused = interrupted(&store, failure, || engine.drop_column_family(orders.id()));

        // Act
        let resumed = write_until_accepted(&engine);
        let still_listed = engine.get_column_family("orders").is_some();
        let shutdown = engine.shutdown(SHUTDOWN);

        // Assert
        assert!(
            matches!(refused, Some(MidgeError::Fenced(_))),
            "{refused:?}"
        );
        resumed.expect("writes resume after the outage");
        assert!(!still_listed, "the interrupted drop takes effect");
        shutdown.expect("shut down after the outage");
        let empty = tempfile::tempdir().expect("create empty cache");
        let mut reopened = open(empty.path(), &store, &clock);
        assert_eq!(
            get(&reopened, "default").as_deref(),
            Some(b"after".as_slice())
        );
        assert!(reopened.get_column_family("orders").is_none());
        reopened
            .shutdown(SHUTDOWN)
            .expect("shut down recovered engine");
    }
}

#[test]
fn should_resume_writes_when_an_outage_also_interrupted_accepted_uploads() {
    // Arrange: every upload fails while accepted writes still need theirs.
    let store = SimulatedObjectStore::new(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = open(cache.path(), &store, &clock);
    put(&engine, "default", "before").expect("write before the outage");
    store.set_schedule(Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec!["outage/".into()],
        operations: vec![Operation::Put],
    });
    let accepted = put_async(&engine, "accepted");
    let uploading = engine.wait_cloud_durable(accepted, Duration::from_millis(500));
    let refused = engine.create_column_family("orders").err();
    store.set_schedule(Schedule::Eager);

    // Act
    let durable = engine.wait_cloud_durable(accepted, RESUME_LIMIT);
    let resumed = write_until_accepted(&engine);
    let shutdown = engine.shutdown(SHUTDOWN);

    // Assert
    assert!(!matches!(uploading, Ok(true)), "{uploading:?}");
    assert!(
        matches!(refused, Some(MidgeError::Fenced(_))),
        "{refused:?}"
    );
    assert!(matches!(durable, Ok(true)), "{durable:?}");
    resumed.expect("writes resume after the outage");
    shutdown.expect("shut down after the outage");
    let empty = tempfile::tempdir().expect("create empty cache");
    let mut reopened = open(empty.path(), &store, &clock);
    assert_eq!(
        get(&reopened, "default").as_deref(),
        Some(b"after".as_slice())
    );
    assert!(reopened.get_column_family("orders").is_some());
    reopened
        .shutdown(SHUTDOWN)
        .expect("shut down recovered engine");
}

#[test]
fn should_shut_down_when_an_interrupted_column_family_create_is_unsettled() {
    // Arrange
    let store = SimulatedObjectStore::new(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = open(cache.path(), &store, &clock);
    put(&engine, "default", "before").expect("write before the outage");
    let refused = interrupted(&store, Failure::Server, || {
        engine.create_column_family("orders")
    });

    // Act
    let shutdown = engine.shutdown(SHUTDOWN);

    // Assert
    assert!(
        matches!(refused, Some(MidgeError::Fenced(_))),
        "{refused:?}"
    );
    shutdown.expect("shut down after the outage");
    let empty = tempfile::tempdir().expect("create empty cache");
    let mut reopened = open(empty.path(), &store, &clock);
    assert_eq!(
        get(&reopened, "default").as_deref(),
        Some(b"before".as_slice())
    );
    reopened
        .shutdown(SHUTDOWN)
        .expect("shut down recovered engine");
}

#[test]
fn should_flush_a_new_family_when_the_reply_to_its_create_was_lost() {
    // Arrange
    let store = SimulatedObjectStore::new(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = open(cache.path(), &store, &clock);
    let orders = unanswered(&store, || engine.create_column_family("orders"))
        .expect("the registry shows the create");
    put(&engine, "orders", "first").expect("write to the new family");

    // Act
    let flushed = engine.flush_cf(&orders);
    let shutdown = engine.shutdown(SHUTDOWN);

    // Assert
    flushed.expect("flush the new family");
    shutdown.expect("shut down after the flush");
    drop(engine);
    let empty = tempfile::tempdir().expect("create empty cache");
    for directory in [cache.path(), empty.path()] {
        let mut reopened = open(directory, &store, &clock);
        assert_eq!(
            get(&reopened, "orders").as_deref(),
            Some(b"first".as_slice())
        );
        reopened
            .shutdown(SHUTDOWN)
            .expect("shut down recovered engine");
    }
}

#[test]
fn should_reopen_the_same_directory_when_a_create_then_its_drop_lost_their_replies() {
    // Arrange
    let store = SimulatedObjectStore::new(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let process = store.process();
    let engine = open_process(cache.path(), &process, &clock);
    put(&engine, "default", "kept").expect("write before the changes");
    let orders = unanswered(&store, || engine.create_column_family("orders"))
        .expect("the registry shows the create");
    unanswered(&store, || engine.drop_column_family(orders.id()))
        .expect("the registry shows the drop");

    // Act
    crash(engine, &process, &clock);
    let mut reopened = open(cache.path(), &store, &clock);

    // Assert
    assert_eq!(
        get(&reopened, "default").as_deref(),
        Some(b"kept".as_slice())
    );
    assert!(reopened.get_column_family("orders").is_none());
    reopened
        .shutdown(SHUTDOWN)
        .expect("shut down recovered engine");
}

#[test]
fn should_keep_a_family_when_its_drop_was_refused_before_submission() {
    // Arrange
    let store = SimulatedObjectStore::new(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = open(cache.path(), &store, &clock);
    let orders = engine
        .create_column_family("orders")
        .expect("create family")
        .id();
    let refused =
        refused_before_submission(&store, cache.path(), || engine.drop_column_family(orders));

    // Act: the family stays in use, then an unrelated change follows.
    let write = put(&engine, "orders", "acknowledged");
    let other = engine.create_column_family("other").map(|_| ());
    let listed = engine.get_column_family("orders").is_some();
    engine.shutdown(SHUTDOWN).expect("shut down");
    drop(engine);
    let empty = tempfile::tempdir().expect("create empty cache");
    let mut reopened = open(empty.path(), &store, &clock);

    // Assert
    assert!(!matches!(refused, MidgeError::Fenced(_)), "{refused:?}");
    write.expect("writes go on after a refused drop");
    other.expect("the next change succeeds");
    assert!(listed, "the refused drop was applied by the next change");
    assert_eq!(
        get(&reopened, "orders").as_deref(),
        Some(&b"acknowledged"[..])
    );
    reopened.shutdown(SHUTDOWN).expect("shut down again");
}

#[test]
fn should_not_create_a_family_when_its_create_was_refused_before_submission() {
    // Arrange
    let store = SimulatedObjectStore::new(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = open(cache.path(), &store, &clock);
    let refused = refused_before_submission(&store, cache.path(), || {
        engine.create_column_family("orders").map(|_| ())
    });

    // Act
    let other = engine.create_column_family("other").map(|_| ());
    let listed = engine.get_column_family("orders").is_some();
    engine.shutdown(SHUTDOWN).expect("shut down");
    drop(engine);
    let mut reopened = open(cache.path(), &store, &clock);

    // Assert
    assert!(!matches!(refused, MidgeError::Fenced(_)), "{refused:?}");
    other.expect("the next change succeeds");
    assert!(!listed, "the refused create was applied by the next change");
    assert!(reopened.get_column_family("orders").is_none());
    assert!(reopened.get_column_family("other").is_some());
    reopened.shutdown(SHUTDOWN).expect("shut down again");
}
