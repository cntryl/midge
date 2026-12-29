//! Default settings: an outage that hits a column-family change must not
//! outlast itself.

use cntryl_midge::__internal::simulation::{
    Failure, Fate, Operation, Schedule, SimulatedClock, SimulatedObjectStore,
};
use cntryl_midge::{Engine, MidgeError, MidgeResult, TransactionMode, WriteOptions};
use std::time::{Duration, Instant};

#[path = "../common/cloud_family.rs"]
mod fixture;

use fixture::{
    crash, get, open, open_process, put, refused_before_submission, unanswered, CONTROL, MANIFEST,
    SHUTDOWN,
};

/// Far beyond the first retries, so only a stop that never ends exceeds it.
const RESUME_LIMIT: Duration = Duration::from_mins(1);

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

/// Refuse the manifest upload before the control submission.
fn interrupted<T>(
    store: &SimulatedObjectStore,
    failure: Failure,
    change: impl FnOnce() -> MidgeResult<T>,
) -> Option<MidgeError> {
    store.set_schedule(Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::FailBefore(failure)],
        scope: vec![MANIFEST.into()],
        operations: vec![Operation::Put],
    });
    let error = change().err();
    store.set_schedule(Schedule::Eager);
    error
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
fn should_fence_an_unconfirmed_create_when_its_control_write_lands_after_takeover() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("writer cache");
    let fresh = tempfile::tempdir().expect("replacement cache");
    let process = store.process();
    let engine = open_process(cache.path(), &process, &clock);
    put(&engine, "default", "before").expect("acknowledged write");
    store.set_schedule(Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::Late],
        scope: vec![CONTROL.into()],
        operations: vec![Operation::Put],
    });

    // Act
    let error = engine
        .create_column_family("orders")
        .expect_err("unknown control");
    store.set_schedule(Schedule::Eager);
    let fenced = put(&engine, "default", "stale");
    crash(engine, &process, &clock);
    let mut successor = open(fresh.path(), &store, &clock);
    let control = store.object(CONTROL).unwrap();
    let late = store.land_late_effects();

    // Assert
    assert!(matches!(error, MidgeError::OutcomeUnknown(_)), "{error:?}");
    assert!(matches!(fenced, Err(MidgeError::Fenced(_))), "{fenced:?}");
    assert!(late > 0);
    assert_eq!(store.object(CONTROL).unwrap(), control);
    assert!(successor.get_column_family("orders").is_none());
    assert_eq!(
        get(&successor, "default").as_deref(),
        Some(b"before".as_slice())
    );
    successor.shutdown(SHUTDOWN).expect("shutdown");
}

#[test]
fn should_resume_writes_when_an_outage_interrupted_a_column_family_create() {
    for failure in [Failure::Server, Failure::Timeout] {
        // Arrange
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let clock = SimulatedClock::new();
        let cache = tempfile::tempdir().expect("create cache");
        let mut engine = open(cache.path(), &store, &clock);
        put(&engine, "default", "before").expect("write before the outage");
        let refused = interrupted(&store, failure, || engine.create_column_family("orders"));

        // Act
        assert!(engine.get_column_family("orders").is_none());
        let resumed = write_until_accepted(&engine);
        let retried = engine.create_column_family("orders");
        let created = put(&engine, "orders", "first");
        let shutdown = engine.shutdown(SHUTDOWN);

        // Assert
        assert!(
            matches!(
                refused,
                Some(MidgeError::Io(_) | MidgeError::Timeout(_) | MidgeError::Busy(_))
            ),
            "{refused:?}"
        );
        resumed.expect("writes resume after the outage");
        retried.expect("retry the unselected create");
        created.expect("the retried create takes effect");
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
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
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
        assert_eq!(get(&engine, "orders").as_deref(), Some(b"first".as_slice()));
        let resumed = write_until_accepted(&engine);
        let retried = engine.drop_column_family(orders.id());
        let still_listed = engine.get_column_family("orders").is_some();
        let shutdown = engine.shutdown(SHUTDOWN);

        // Assert
        assert!(
            matches!(
                refused,
                Some(MidgeError::Io(_) | MidgeError::Timeout(_) | MidgeError::Busy(_))
            ),
            "{refused:?}"
        );
        resumed.expect("writes resume after the outage");
        retried.expect("retry the unselected drop");
        assert!(!still_listed, "the retried drop takes effect");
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
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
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
    assert!(engine.get_column_family("orders").is_none());
    let retried = engine.create_column_family("orders");
    let resumed = write_until_accepted(&engine);
    let shutdown = engine.shutdown(SHUTDOWN);

    // Assert
    assert!(!matches!(uploading, Ok(true)), "{uploading:?}");
    assert!(
        matches!(
            refused,
            Some(MidgeError::Io(_) | MidgeError::Timeout(_) | MidgeError::Busy(_))
        ),
        "{refused:?}"
    );
    assert!(matches!(durable, Ok(true)), "{durable:?}");
    retried.expect("retry the refused family edit");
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
fn should_shut_down_when_an_interrupted_column_family_create_was_not_selected() {
    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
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
        matches!(
            refused,
            Some(MidgeError::Io(_) | MidgeError::Timeout(_) | MidgeError::Busy(_))
        ),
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
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = open(cache.path(), &store, &clock);
    let orders = unanswered(&store, || engine.create_column_family("orders"))
        .expect("the selected root shows the create");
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
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let process = store.process();
    let engine = open_process(cache.path(), &process, &clock);
    put(&engine, "default", "kept").expect("write before the changes");
    let orders = unanswered(&store, || engine.create_column_family("orders"))
        .expect("the selected root shows the create");
    unanswered(&store, || engine.drop_column_family(orders.id()))
        .expect("the selected root shows the drop");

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
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = open(cache.path(), &store, &clock);
    let orders = engine
        .create_column_family("orders")
        .expect("create family")
        .id();
    let refused = refused_before_submission(&store, || engine.drop_column_family(orders));

    // Act: the family stays in use, then an unrelated change follows.
    let write = put(&engine, "orders", "acknowledged");
    let other = engine.create_column_family("other").map(|_| ());
    let listed = engine.get_column_family("orders").is_some();
    engine.shutdown(SHUTDOWN).expect("shut down");
    drop(engine);
    let empty = tempfile::tempdir().expect("create empty cache");
    let mut reopened = open(empty.path(), &store, &clock);

    // Assert
    assert!(
        matches!(
            refused,
            MidgeError::Io(_) | MidgeError::Timeout(_) | MidgeError::Busy(_)
        ),
        "{refused:?}"
    );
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
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir().expect("create cache");
    let mut engine = open(cache.path(), &store, &clock);
    let refused =
        refused_before_submission(&store, || engine.create_column_family("orders").map(|_| ()));

    // Act
    let other = engine.create_column_family("other").map(|_| ());
    let listed = engine.get_column_family("orders").is_some();
    engine.shutdown(SHUTDOWN).expect("shut down");
    drop(engine);
    let mut reopened = open(cache.path(), &store, &clock);

    // Assert
    assert!(
        matches!(
            refused,
            MidgeError::Io(_) | MidgeError::Timeout(_) | MidgeError::Busy(_)
        ),
        "{refused:?}"
    );
    other.expect("the next change succeeds");
    assert!(!listed, "the refused create was applied by the next change");
    assert!(reopened.get_column_family("orders").is_none());
    assert!(reopened.get_column_family("other").is_some());
    reopened.shutdown(SHUTDOWN).expect("shut down again");
}
