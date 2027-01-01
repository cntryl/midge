//! Publication at the shared control revision must survive lost replies,
//! a failed local install, or a crash before the caller learns the result.

#[path = "../common/cloud_family.rs"]
mod fixture;

use cntryl_midge::__internal::simulation::{
    Failure, Fate, Operation, Schedule, SimulatedClock, SimulatedObjectStore,
};
use cntryl_midge::{Engine, MidgeError, MidgeResult, OpenOptions, TransactionMode, WriteOptions};
use cntryl_midge_core::failpoints::test_failpoint_guard;
use fixture::{
    crash, get, open, open_process, put, refused_before_submission, unanswered, CONTROL,
};
use std::time::Duration;

const BEFORE_VISIBILITY: &str = "midge::ddl::before_selected_visibility";
const AFTER_CONTROL: &str = "midge::selection::after_control_put";

fn write(engine: &Engine, id: u32) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(id, TransactionMode::ReadWrite)?;
    tx.put(b"key".to_vec(), b"value".to_vec(), None)?;
    tx.commit(WriteOptions::strict()).map(drop)
}

fn shutdown(mut engine: Engine) {
    engine
        .shutdown(Duration::from_mins(2))
        .expect("shutdown cloud engine");
}

#[test]
fn should_publish_cloud_family_catalog_when_committed_ddl_response_times_out() {
    // Arrange: hold each DDL after its remote authority switch, before the
    // caller receives the result or local visibility settles.
    let _guard = test_failpoint_guard();
    for drop_family in [false, true] {
        let temp = tempfile::tempdir().expect("temp dir");
        let options = OpenOptions::cloud_simulated(temp.path(), "ddl-timeout", "catalog/")
            .background_compaction_for_testing(false)
            .storage_io_timeout_for_testing(Duration::from_millis(900))
            .runtime_response_timeout_for_testing(Duration::from_secs(1))
            .build()
            .expect("cloud options");
        let engine = Engine::open(options.clone()).expect("open cloud engine");
        let family = drop_family.then(|| {
            engine
                .create_column_family("timed-cloud")
                .expect("seed family")
        });
        let scenario = fail::FailScenario::setup();
        let point = BEFORE_VISIBILITY;
        let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
        let (release_tx, release_rx) = crossbeam::channel::bounded::<()>(1);
        fail::cfg_callback(point, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv_timeout(Duration::from_secs(10));
        })
        .expect("hold committed DDL");

        // Act
        let result = std::thread::scope(|scope| {
            let caller = scope.spawn(|| {
                family.as_ref().map_or_else(
                    || engine.create_column_family("timed-cloud").map(|_| ()),
                    |family| engine.drop_column_family(family.id()),
                )
            });
            if entered_rx.recv_timeout(Duration::from_secs(5)).is_err() {
                let early_result = caller.join().expect("join DDL caller");
                panic!("DDL did not reach the committed boundary; drop={drop_family}, result={early_result:?}");
            }
            let result = caller.join().expect("join DDL caller");
            release_tx.send(()).expect("release DDL");
            result
        });
        fail::remove(point);
        engine.metrics().get_runtime_metrics().expect("DDL settled");
        let live_exists = engine.get_column_family("timed-cloud").is_some();
        shutdown(engine);
        let reopened = Engine::open(options).expect("reopen cloud engine");
        let recovered_exists = reopened.get_column_family("timed-cloud").is_some();
        shutdown(reopened);
        scenario.teardown();

        // Assert: live and recovered views agree with committed authority.
        assert_eq!(live_exists, !drop_family, "live catalog: {result:?}");
        assert_eq!(recovered_exists, !drop_family, "recovered catalog");
        assert!(matches!(result, Err(MidgeError::OutcomeUnknown(_))));
    }
}

#[test]
fn should_keep_staged_creates_invisible_when_the_writer_crashes_before_submission() {
    // Arrange
    let cache = tempfile::tempdir().unwrap();
    let empty = tempfile::tempdir().unwrap();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let process = store.process();
    let engine = open_process(cache.path(), &process, &clock);

    // Act
    refused_before_submission(&store, || engine.create_column_family("uncommitted"));
    assert!(engine.get_column_family("uncommitted").is_none());
    crash(engine, &process, &clock);

    // Assert
    for path in [cache.path(), empty.path()] {
        let reopened = open(path, &store, &clock);
        assert!(reopened.get_column_family("uncommitted").is_none());
        shutdown(reopened);
    }
}

#[test]
fn should_persist_the_retried_family_when_the_confirmed_create_reply_is_lost() {
    // Arrange
    let cache = tempfile::tempdir().unwrap();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let engine = open(cache.path(), &store, &clock);
    refused_before_submission(&store, || engine.create_column_family("orders"));

    // Act
    let family = unanswered(&store, || engine.create_column_family("orders"))
        .expect("confirmed by control readback");
    write(&engine, family.id()).expect("use confirmed handle");
    engine.flush_cf(&family).expect("flush confirmed family");
    shutdown(engine);

    // Assert
    let reopened = open(cache.path(), &store, &clock);
    assert_eq!(
        reopened.get_column_family("orders").unwrap().id(),
        family.id()
    );
    assert_eq!(
        get(&reopened, "orders").as_deref(),
        Some(b"value".as_slice())
    );
    shutdown(reopened);
}

#[test]
fn should_invalidate_old_handles_when_a_drop_is_confirmed_by_readback() {
    // Arrange
    let cache = tempfile::tempdir().unwrap();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let engine = open(cache.path(), &store, &clock);
    let old = engine.create_column_family("orders").unwrap();

    // Act
    unanswered(&store, || engine.drop_column_family(old.id())).expect("confirm selected drop");
    let next = engine
        .create_column_family("orders")
        .expect("replace family");

    // Assert
    assert_ne!(next.id(), old.id());
    assert!(write(&engine, old.id()).is_err());
    write(&engine, next.id()).expect("new handle works");
    shutdown(engine);
    let reopened = open(cache.path(), &store, &clock);
    assert_eq!(
        reopened.get_column_family("orders").unwrap().id(),
        next.id()
    );
    assert!(write(&reopened, old.id()).is_err());
    shutdown(reopened);
}

fn unresolved_edit(drop_family: bool, lose_confirmation: bool) {
    // Arrange
    let _guard = test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let cache = tempfile::tempdir().unwrap();
    let empty = tempfile::tempdir().unwrap();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let process = store.process();
    let engine = open_process(cache.path(), &process, &clock);
    let family = drop_family.then(|| engine.create_column_family("orders").unwrap());
    let default_id = engine.get_column_family("default").unwrap().id();
    let before = store.object(CONTROL).unwrap();
    if lose_confirmation {
        let backend = store.clone();
        fail::cfg_callback(AFTER_CONTROL, move || {
            backend.set_schedule(Schedule::Seeded {
                seed: 7,
                fates: vec![Fate::FailBefore(Failure::Server)],
                scope: vec![CONTROL.into()],
                operations: vec![Operation::RangeRead],
            });
        })
        .unwrap();
    } else {
        fail::cfg(BEFORE_VISIBILITY, "return").unwrap();
    }

    // Act
    let result = family.as_ref().map_or_else(
        || engine.create_column_family("orders").map(|_| ()),
        |old| engine.drop_column_family(old.id()),
    );
    scenario.teardown();
    store.set_schedule(Schedule::Eager);

    // Assert
    assert_ne!(store.object(CONTROL).unwrap(), before);
    assert!(
        matches!(result, Err(MidgeError::OutcomeUnknown(_))),
        "{result:?}"
    );
    assert!(
        write(&engine, default_id).is_err(),
        "unresolved authority must fence writes"
    );
    if let Some(old) = &family {
        assert!(write(&engine, old.id()).is_err());
    }
    crash(engine, &process, &clock);
    for path in [cache.path(), empty.path()] {
        let recovered = open(path, &store, &clock);
        assert_eq!(
            recovered.get_column_family("orders").is_some(),
            !drop_family
        );
        if let Some(old) = &family {
            assert!(write(&recovered, old.id()).is_err());
        } else {
            let orders = recovered.get_column_family("orders").unwrap();
            put(&recovered, "orders", "value").expect("use recovered family");
            recovered.flush_cf(&orders).expect("flush recovered family");
        }
        shutdown(recovered);
    }
}

#[test]
fn should_recover_a_create_when_confirmation_fails_after_control_publication() {
    unresolved_edit(false, true);
}

#[test]
fn should_fence_writes_when_a_drop_cannot_be_confirmed_after_control_publication() {
    unresolved_edit(true, true);
}

#[test]
fn should_recover_a_create_when_installation_fails_after_selection() {
    unresolved_edit(false, false);
}

#[test]
fn should_fence_the_dropped_family_when_installation_fails_after_selection() {
    unresolved_edit(true, false);
}
