//! A commit that the runtime admitted and then answered too late may still be
//! applied and made durable. Its error must say the outcome is unknown rather
//! than invite a retry (#901).
use cntryl_midge::{Engine, MidgeError, OpenOptions, Severity, TransactionMode, WriteOptions};
use std::time::Duration;

#[test]
fn should_keep_a_queued_commit_charged_after_its_caller_times_out() {
    // Arrange
    let _scenario = fail::FailScenario::setup();
    let mut engine = Engine::open(
        OpenOptions::in_memory()
            .transaction_memory_pool_size_for_testing(96 * 1024)
            .storage_io_timeout_for_testing(Duration::from_millis(500))
            .runtime_response_timeout_for_testing(Duration::from_secs(1))
            .build()
            .unwrap(),
    )
    .unwrap();
    let family = engine.get_column_family("default").unwrap().id();
    let mut first = engine.begin_tx(family, TransactionMode::ReadWrite).unwrap();
    first
        .put(b"queued".to_vec(), vec![1; 64 * 1024], None)
        .unwrap();
    let mut second = engine.begin_tx(family, TransactionMode::ReadWrite).unwrap();
    let mut resumed = engine.begin_tx(family, TransactionMode::ReadWrite).unwrap();
    let (entered, entry) = std::sync::mpsc::sync_channel(1);
    let release = std::sync::Arc::new(std::sync::Barrier::new(2));
    let dispatcher = release.clone();
    let pause = "midge::runtime::before_get_runtime_metrics_response";
    fail::cfg_callback(pause, move || {
        entered.send(()).unwrap();
        dispatcher.wait();
    })
    .unwrap();

    // Act
    let (commit, while_queued) = std::thread::scope(|scope| {
        let metrics = scope.spawn(|| engine.metrics().get_runtime_metrics());
        entry.recv_timeout(Duration::from_secs(5)).unwrap();
        let commit = first.commit(WriteOptions::buffered());
        let blocked = second.put(b"overlap".to_vec(), vec![2; 64 * 1024], None);
        fail::remove(pause);
        release.wait();
        let _ = metrics.join().unwrap();
        (commit, blocked)
    });
    drop(second);
    // This request passes the queued commit on the dispatcher before admission
    // is tried again on the API thread.
    engine.metrics().get_runtime_metrics().unwrap();
    resumed
        .put(b"resumed".to_vec(), vec![3; 64 * 1024], None)
        .unwrap();
    resumed.commit(WriteOptions::buffered()).unwrap();

    // Assert
    assert!(matches!(
        commit,
        Err(MidgeError::Timeout(_) | MidgeError::OutcomeUnknown(_))
    ));
    assert!(
        matches!(while_queued, Err(MidgeError::ResourceLimit(_))),
        "{while_queued:?}"
    );
    let read = engine.begin_tx(family, TransactionMode::ReadOnly).unwrap();
    assert_eq!(
        read.get(b"resumed").unwrap().unwrap().as_ref(),
        vec![3; 64 * 1024]
    );
    drop(read);
    engine.shutdown(Duration::from_secs(5)).unwrap();
}

#[test]
fn should_keep_the_writer_open_when_a_commit_times_out_before_the_wal_queue() {
    for pool_size in [1024, 16 * 1024] {
        // Arrange: the small pool exercises the spilled route; both requests
        // traverse Transaction, RuntimeHandle, the actor and the real writer.
        let scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir().unwrap();
        let options = || {
            OpenOptions::local(directory.path())
                .transaction_memory_pool_size_for_testing(pool_size)
                .background_compaction_for_testing(false)
                .build()
                .unwrap()
        };
        let mut engine = Engine::open(options()).unwrap();
        let cf = engine.get_column_family("default").unwrap();
        let point = "midge::wal::timeout_before_enqueue";
        fail::cfg(point, "1*return->off").unwrap();
        let mut transaction = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        transaction
            .put(b"unchanged-timeout".to_vec(), vec![7; 4096], None)
            .unwrap();

        // Act
        let result = transaction.commit(WriteOptions::strict());
        fail::remove(point);
        let mut retried = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        retried
            .put(b"after-timeout".to_vec(), vec![8; 4096], None)
            .unwrap();
        retried.commit(WriteOptions::strict()).unwrap();

        // Assert: the loop itself proved that nothing was queued, so this is a
        // refusal and not an expired caller wait. Restart must find no record
        // of it to replay.
        assert!(matches!(result, Err(MidgeError::Busy(_))), "{result:?}");
        assert!(result.is_err_and(|error| error.is_definite_refusal()));
        engine.shutdown(Duration::from_secs(5)).unwrap();
        drop(engine);
        let mut reopened = Engine::open(options()).unwrap();
        let read = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .unwrap();
        assert_eq!(read.get(b"unchanged-timeout").unwrap(), None);
        assert_eq!(
            read.get(b"after-timeout").unwrap().as_deref(),
            Some(&[8; 4096][..])
        );
        drop(read);
        reopened.shutdown(Duration::from_secs(5)).unwrap();
        drop(scenario);
    }
}

#[test]
fn should_classify_commit_timeout_as_outcome_unknown_given_admitted_write_when_response_arrives_late(
) {
    // Arrange: the strict durability step pauses on the event loop for longer
    // than the caller's response budget. The record is already appended and is
    // synced after the pause, so the caller stops waiting on a write that lands.
    let scenario = fail::FailScenario::setup();
    let paused = "midge::wal::txn_after_commit_append_before_sync";
    fail::cfg(paused, "1*sleep(2500)->off").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let options = || {
        OpenOptions::local(dir.path())
            .background_compaction_for_testing(false)
            // The fsync budget starts after the pause, so it only has to cover
            // one real fsync; keep it as wide as the response budget allows.
            .storage_io_timeout_for_testing(Duration::from_millis(900))
            .runtime_response_timeout_for_testing(Duration::from_millis(1000))
            .build()
            .unwrap()
    };
    let mut engine = Engine::open(options()).unwrap();
    let cf = engine.create_column_family("commit-timeout").unwrap();

    // Act
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.put(b"key".to_vec(), b"value".to_vec(), None).unwrap();
    let error = tx
        .commit(WriteOptions::strict())
        .expect_err("the response must arrive after the caller's budget");

    // Assert: the caller is told the outcome is unknown, never to retry, and
    // the write it must reconcile against is durable after reopen.
    assert_eq!(error.severity(), Severity::OutcomeUnknown, "{error}");
    assert!(matches!(error, MidgeError::OutcomeUnknown(_)), "{error}");
    assert!(!error.is_definite_refusal(), "{error}");
    fail::remove(paused);
    // Shutdown waits for the paused event loop to finish the sync and release
    // the lease; a plain drop would hand that wait to a detached reaper.
    engine.shutdown(Duration::from_secs(10)).unwrap();
    drop(engine);
    let reopened = Engine::open(options()).unwrap();
    let cf = reopened.get_column_family("commit-timeout").unwrap();
    let read = reopened
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .unwrap();
    assert_eq!(read.get(b"key").unwrap().as_deref(), Some(&b"value"[..]));
    drop(read);
    drop(reopened);
    drop(scenario);
}

#[test]
fn should_keep_backpressure_given_runtime_timeout_when_no_write_was_admitted() {
    // Arrange: the same variant outside an admitted commit still means
    // "retry later", so the mapping is specific to writes that may have landed.
    let error = MidgeError::Timeout("runtime request".into());

    // Act
    let severity = error.severity();

    // Assert
    assert_eq!(severity, Severity::Backpressure);
}

#[test]
fn should_report_outcome_unknown_when_event_loop_panics_after_transaction_wal_sync() {
    // Arrange: the event loop panics after the strict WAL sync and before it
    // answers, so the record is durable while the caller is still waiting.
    let scenario = fail::FailScenario::setup();
    let point = "midge::wal::txn_after_sync_before_ack";
    fail::cfg(point, "1*panic->off").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let options = || {
        OpenOptions::local(dir.path())
            .background_compaction_for_testing(false)
            .build()
            .unwrap()
    };
    let mut engine = Engine::open(options()).unwrap();
    let cf = engine.get_column_family("default").unwrap();
    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.put(b"panic-after-sync".to_vec(), b"value".to_vec(), None)
        .unwrap();

    // Act
    let result = tx.commit(WriteOptions::strict());
    fail::remove(point);
    let _ = engine.shutdown(Duration::from_secs(5));
    drop(engine);
    drop(scenario);
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let mut reopened = loop {
        match Engine::open(options()) {
            Ok(reopened) => break reopened,
            Err(MidgeError::LeaseHeld(_)) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("reopen after runtime exit: {error:?}"),
        }
    };

    // Assert: the synced record replays, so the caller must not have been told
    // the commit definitely failed.
    let read = reopened
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .unwrap();
    assert_eq!(
        read.get(b"panic-after-sync").unwrap().as_deref(),
        Some(&b"value"[..]),
        "the synced transaction must replay on reopen"
    );
    drop(read);
    reopened.shutdown(Duration::from_secs(5)).unwrap();
    assert!(
        matches!(&result, Err(MidgeError::OutcomeUnknown(message))
            if message.contains("runtime event loop panicked before responding")),
        "a commit lost to an event-loop panic after the WAL sync must be uncertain: {result:?}"
    );
}

#[test]
fn should_not_report_a_definite_refusal_when_a_stall_refuses_the_seal_of_an_applied_strict_commit()
{
    // Arrange: the commit is applied, then the seal that must confirm it in
    // the cloud is refused with a stall (#347).
    let scenario = fail::FailScenario::setup();
    let refuse = "midge::cloud::refuse_seal_request";
    fail::cfg(refuse, "return").unwrap();
    let directory = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(
        OpenOptions::cloud_simulated(directory.path(), "refusal", "refused-after-apply")
            .background_compaction_for_testing(false)
            .build()
            .unwrap(),
    )
    .unwrap();
    let family = engine.get_column_family("default").unwrap().id();
    let mut tx = engine.begin_tx(family, TransactionMode::ReadWrite).unwrap();
    tx.put(b"key".to_vec(), b"value".to_vec(), None).unwrap();

    // Act
    let error = tx
        .commit(WriteOptions::strict())
        .expect_err("the refused seal cannot confirm the commit");
    let visible = engine
        .begin_tx(family, TransactionMode::ReadOnly)
        .unwrap()
        .get(b"key")
        .unwrap();

    // Assert: the stall is reported inside an unknown outcome, never as a
    // refusal, because the write is there.
    assert!(
        matches!(&error, MidgeError::OutcomeUnknown(message) if message.contains("injected seal refusal")),
        "{error:?}"
    );
    assert!(!error.is_definite_refusal(), "{error}");
    assert_eq!(visible.as_deref(), Some(&b"value"[..]));
    fail::remove(refuse);
    engine.shutdown(Duration::from_secs(10)).unwrap();
    drop(scenario);
}
