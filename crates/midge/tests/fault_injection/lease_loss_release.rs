use cntryl_midge::{
    Engine, MidgeError, MidgeResult, OpenOptions, RecoveryPolicy, TransactionMode, WriteOptions,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const TTL: Duration = Duration::from_secs(1);

fn put(engine: &Engine, key: &'static [u8]) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    tx.put(key.to_vec(), b"value".to_vec(), None)?;
    tx.commit(WriteOptions::sync())
}

fn options(path: &std::path::Path) -> MidgeResult<OpenOptions> {
    OpenOptions::local(path)
        .lease_ttl(TTL)
        .lease_clock_skew_tolerance(TTL)
        .background_compaction(false)
        .build()
}

fn finish_a_stalled_flush_after_takeover(renewal_stall: Duration) -> MidgeResult<()> {
    // Arrange: the writer stalls just before it appends an accepted flush to
    // the manifest journal, and one lease renewal stalls past the TTL.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let first = Arc::new(Engine::open(options(directory.path())?)?);
    let family = first.get_column_family("default").expect("default family");
    put(&first, b"a")?;
    let (entered, waiting) = crossbeam::channel::bounded(1);
    let (resume, held) = crossbeam::channel::bounded::<()>(1);
    let paused = Arc::new(AtomicBool::new(false));
    fail::cfg_callback("midge::flush_worker::before_manifest_persist", move || {
        if !paused.swap(true, Ordering::AcqRel) {
            entered.send(()).expect("report the stalled append");
            let _ = held.recv();
        }
    })
    .unwrap();
    let stalled = Arc::new(AtomicBool::new(false));
    fail::cfg_callback("midge::fs_lease::after_leader_record_len", move || {
        if std::thread::current().name() == Some("midge-lease-renewal")
            && !stalled.swap(true, Ordering::AcqRel)
        {
            std::thread::sleep(renewal_stall);
        }
    })
    .unwrap();
    let flusher = Arc::clone(&first);
    let gate = cntryl_midge_core::failpoints::worker_gate();
    let flush = std::thread::spawn(move || gate.run(|| flusher.flush_cf(&family)));
    waiting
        .recv_timeout(Duration::from_secs(5))
        .expect("flush reached its manifest append");

    // Act: a standby opens as soon as the first writer has lost its lease.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while first.is_primary_lease_healthy() {
        assert!(std::time::Instant::now() < deadline, "lease never expired");
        std::thread::sleep(Duration::from_millis(5));
    }
    let lost = std::time::Instant::now();
    let successor = loop {
        match Engine::open(options(directory.path())?) {
            Ok(engine) => break engine,
            Err(MidgeError::LeaseHeld(_)) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => return Err(error),
        }
    };
    let takeover = lost.elapsed();
    put(&successor, b"b")?;
    let own = successor
        .get_column_family("default")
        .expect("default family");
    let first_flush = successor.flush_cf(&own);
    drop(resume);
    let late_flush = flush.join().expect("first writer's flush thread");
    drop(first);
    let second_write = put(&successor, b"c").and_then(|()| successor.flush_cf(&own));
    let mut successor = successor;
    let shutdown = successor.shutdown(Duration::from_secs(5));
    drop(successor);
    let reopened = Engine::open(options(directory.path())?);

    // Assert
    let context = format!(
        "takeover {takeover:?} after the loss; successor flush {first_flush:?}; \
         late flush {late_flush:?}; second write {second_write:?}; shutdown {shutdown:?}"
    );
    let reopened = reopened.unwrap_or_else(|error| {
        let salvage = OpenOptions::local(directory.path())
            .recovery_policy(RecoveryPolicy::Salvage)
            .build()
            .and_then(Engine::open)
            .map(|_| ());
        panic!("reopen failed: {error}; salvage: {salvage:?}; {context}")
    });
    let read = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
    for key in [b"a", b"b", b"c"] {
        assert_eq!(
            read.get(key)?.as_deref(),
            Some(b"value".as_slice()),
            "key {key:?}; {context}"
        );
    }
    Ok(())
}

#[test]
fn should_keep_the_database_usable_when_a_late_renewal_releases_the_lease_during_a_manifest_append()
{
    // Arrange: the renewal returns after the TTL and releases the lease early.
    let renewal = TTL + TTL / 4;

    // Act
    let outcome = finish_a_stalled_flush_after_takeover(renewal);

    // Assert
    assert!(outcome.is_ok(), "{outcome:?}");
}

#[test]
fn should_keep_the_database_usable_when_the_lease_expires_during_a_manifest_append() {
    // Arrange: the renewal outlasts the takeover, so the successor waits out
    // the full TTL and skew tolerance.
    let renewal = TTL * 4;

    // Act
    let outcome = finish_a_stalled_flush_after_takeover(renewal);

    // Assert
    assert!(outcome.is_ok(), "{outcome:?}");
}
