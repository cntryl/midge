use cntryl_midge::{
    Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions, WriterHandoffConfig,
    WriterState,
};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(10);

#[cfg(feature = "failpoints")]
#[test]
fn should_drain_only_once_when_a_deferred_attempt_cannot_update_its_mailbox() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir().unwrap();
    let (observer, states) = std::sync::mpsc::sync_channel(128);
    let options = |generation| {
        OpenOptions::local(directory.path())
            .writer_handoff(
                WriterHandoffConfig::new(generation)
                    .state_observer(observer.clone())
                    .transaction_drain_grace(Duration::ZERO),
            )
            .build()
            .unwrap()
    };
    let owner = Engine::open(options(1)).unwrap();
    let mut held = owner.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    held.put(vec![1], vec![2], None).unwrap();
    let prepared = Engine::prepare_replacement(options(2), TIMEOUT).unwrap();
    fail::cfg("midge::handoff::defer_record_unavailable", "return").unwrap();

    // Act
    let result = prepared.promote(Duration::from_secs(1));
    let drains = states
        .try_iter()
        .filter(|event| event.state == WriterState::Draining)
        .count();

    // Assert
    assert!(result.is_err());
    assert_eq!(
        drains, 1,
        "repeatedly closing admission for the same request"
    );
    assert_eq!(owner.writer_state(), WriterState::Serving);
    held.commit(WriteOptions::strict()).unwrap();
}

#[test]
fn should_reject_local_metadata_changed_after_the_final_handoff_confirmation() {
    use cntryl_midge::__internal::startup::{StartupEvent, StartupObserver};
    #[derive(Debug)]
    struct DamageOnOwnership(std::path::PathBuf);
    impl StartupObserver for DamageOnOwnership {
        fn observe(&self, event: StartupEvent) {
            if matches!(event, StartupEvent::LeaseAcquired { .. }) {
                std::fs::write(&self.0, b"damaged at assignment").unwrap();
            }
        }
    }

    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let options = |generation| {
        OpenOptions::local(directory.path()).writer_handoff(WriterHandoffConfig::new(generation))
    };
    let incumbent = Engine::open(options(1).build().unwrap()).unwrap();
    incumbent.create_column_family("important").unwrap();
    let manifest = directory.path().join("ROOT");
    let candidate = options(2)
        .startup_observer_for_testing(std::sync::Arc::new(DamageOnOwnership(manifest.clone())))
        .build()
        .unwrap();
    let prepared = Engine::prepare_replacement(candidate, TIMEOUT).unwrap();

    // Act
    let result = prepared.promote(TIMEOUT);

    // Assert
    assert!(matches!(result, Err(MidgeError::RecoveryFailed(_))));
    assert_eq!(incumbent.writer_state(), WriterState::Retired);
    assert_eq!(std::fs::read(manifest).unwrap(), b"damaged at assignment");
}

#[cfg(feature = "failpoints")]
#[test]
fn should_resume_writes_when_a_frozen_handoff_worker_outlives_its_deadline() {
    verify_stalled_handoff_reopens("midge::handoff::after_freeze");
}

#[cfg(feature = "failpoints")]
#[test]
fn should_resume_writes_when_a_handoff_stalls_before_the_runtime_can_freeze() {
    verify_stalled_handoff_reopens("midge::handoff::before_freeze");
}

#[cfg(feature = "failpoints")]
fn verify_stalled_handoff_reopens(point: &'static str) {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir().unwrap();
    let (observer, states) = std::sync::mpsc::sync_channel(8);
    let options = |generation| {
        OpenOptions::local(directory.path())
            // The response timeout bounds the stalled attempt. The commit that
            // follows it needs time for a real sync on a busy disk.
            .storage_io_timeout_for_testing(Duration::from_secs(3))
            .runtime_response_timeout_for_testing(Duration::from_secs(4))
            .writer_handoff(WriterHandoffConfig::new(generation).state_observer(observer.clone()))
            .build()
            .unwrap()
    };
    let incumbent = Engine::open(options(1)).unwrap();
    let prepared = Engine::prepare_replacement(options(2), TIMEOUT).unwrap();
    let (reached, frozen) = crossbeam::channel::bounded(1);
    let (release, blocked) = crossbeam::channel::bounded(1);
    fail::cfg_callback(point, move || {
        reached.send(()).unwrap();
        let _ = blocked.recv_timeout(TIMEOUT);
    })
    .unwrap();
    let gate = cntryl_midge_core::failpoints::worker_gate();

    // Act
    std::thread::scope(|threads| {
        let promote = threads.spawn(move || gate.run(|| prepared.promote(TIMEOUT)));
        frozen.recv_timeout(TIMEOUT).unwrap();
        while states.recv_timeout(TIMEOUT).unwrap().state != WriterState::Draining {}
        let resumed = states.recv_timeout(TIMEOUT);
        let write = incumbent
            .begin_tx(0, TransactionMode::ReadWrite)
            .and_then(|mut tx| {
                tx.put(b"still serving".to_vec(), vec![17], None)?;
                tx.commit(WriteOptions::strict())
            });
        release.send(()).unwrap();

        // Assert
        assert_eq!(resumed.unwrap().state, WriterState::Serving);
        write.unwrap();
        assert!(matches!(promote.join().unwrap(), Err(MidgeError::Busy(_))));
    });
    assert_eq!(incumbent.writer_state(), WriterState::Serving);
    assert_eq!(
        incumbent
            .begin_tx(0, TransactionMode::ReadOnly)
            .unwrap()
            .get(b"still serving")
            .unwrap()
            .as_deref(),
        Some([17].as_slice())
    );
}

#[test]
fn should_reject_a_changed_cloud_catalog_before_repairing_the_assigned_database() {
    use cntryl_midge::__internal::startup::{StartupEvent, StartupObserver};
    use cntryl_midge::__internal::storage::cloud::{CloudDeleteCapability, MockCloudBackend};
    #[derive(Debug)]
    struct OwnershipBarrier(
        crossbeam::channel::Sender<()>,
        crossbeam::channel::Receiver<()>,
    );
    impl StartupObserver for OwnershipBarrier {
        fn observe(&self, event: StartupEvent) {
            if matches!(event, StartupEvent::LeaseAcquired { .. }) {
                self.0.send(()).unwrap();
                self.1.recv_timeout(TIMEOUT).unwrap();
            }
        }
    }

    // Arrange
    let store = std::sync::Arc::new(MockCloudBackend::new());
    let root = tempfile::tempdir().unwrap();
    let options = |generation: u64| {
        OpenOptions::cloud_simulated(root.path().join(generation.to_string()), "shared", "")
            .object_store_for_testing(store.clone())
            .writer_handoff(WriterHandoffConfig::new(generation))
    };
    let incumbent = Engine::open(options(1).build().unwrap()).unwrap();
    let mut tx = incumbent.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    tx.put(vec![9], vec![7], None).unwrap();
    tx.commit(WriteOptions::buffered()).unwrap();
    let (acquired, owned) = crossbeam::channel::bounded(1);
    let (resume, changed) = crossbeam::channel::bounded(1);
    let opts = options(2)
        .startup_observer_for_testing(std::sync::Arc::new(OwnershipBarrier(acquired, changed)));
    let prepared = Engine::prepare_replacement(opts.build().unwrap(), TIMEOUT).unwrap();

    // Act
    let result = std::thread::scope(|threads| {
        let promote = threads.spawn(move || prepared.promote(TIMEOUT));
        owned.recv_timeout(TIMEOUT).unwrap();
        let history = store
            .get_uploads()
            .into_iter()
            .rev()
            .map(|(key, _)| key)
            .find(|key| key.starts_with("HISTORY-"))
            .expect("selected WAL history at takeover");
        let (done, deleted) = std::sync::mpsc::channel();
        store.submit_delete(&history, Vec::new(), done);
        deleted.recv_timeout(TIMEOUT).unwrap();
        store.clear_history();
        resume.send(()).unwrap();
        promote.join().unwrap()
    });

    // Assert
    assert!(matches!(result, Err(MidgeError::RecoveryFailed(_))));
    assert_eq!(incumbent.writer_state(), WriterState::Retired);
    assert!(store
        .get_uploads()
        .iter()
        .all(|(key, _)| !key.starts_with("HISTORY-")));
}

#[test]
fn should_finish_admitted_transaction_after_deferred_writer_handoff() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let options = |generation| {
        OpenOptions::local(directory.path())
            .writer_handoff(
                WriterHandoffConfig::new(generation)
                    .transaction_drain_grace(Duration::from_millis(30)),
            )
            .build()
            .unwrap()
    };
    let old = Engine::open(options(1)).unwrap();
    let mut tx = old.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    tx.put(b"volatile".to_vec(), b"kept".to_vec(), None)
        .unwrap();
    let prepared = Engine::prepare_replacement(options(2), TIMEOUT).unwrap();

    // Act
    assert!(matches!(
        prepared.promote(TIMEOUT),
        Err(MidgeError::Busy(_))
    ));
    assert_eq!(old.writer_state(), WriterState::Serving);
    tx.commit(WriteOptions::best_effort()).unwrap();
    let later = old.create_column_family("later").unwrap();
    let mut tx = old
        .begin_tx(later.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.put(b"logged".to_vec(), b"later".to_vec(), None).unwrap();
    tx.commit(WriteOptions::buffered()).unwrap();
    let mut new = Engine::prepare_replacement(options(2), TIMEOUT)
        .unwrap()
        .promote(TIMEOUT)
        .unwrap();

    // Assert
    assert_eq!(old.writer_state(), WriterState::Retired);
    assert!(old.begin_tx(0, TransactionMode::ReadWrite).is_err());
    drop(old);
    let verify = |engine: &Engine| {
        for (id, key, value) in [
            (0, b"volatile".as_slice(), b"kept".as_slice()),
            (later.id(), b"logged", b"later"),
        ] {
            let tx = engine.begin_tx(id, TransactionMode::ReadOnly).unwrap();
            assert_eq!(tx.get(key).unwrap().as_deref(), Some(value));
        }
    };
    verify(&new);
    new.shutdown(TIMEOUT).unwrap();
    verify(&Engine::open(options(2)).unwrap());
}

#[cfg(feature = "failpoints")]
#[test]
fn should_settle_an_already_submitted_commit_when_application_drain_grace_expires() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir().unwrap();
    let (observer, states) = std::sync::mpsc::sync_channel(8);
    let options = |generation| {
        OpenOptions::local(directory.path())
            .writer_handoff(
                WriterHandoffConfig::new(generation)
                    .transaction_drain_grace(Duration::ZERO)
                    .state_observer(observer.clone()),
            )
            .build()
            .unwrap()
    };
    let incumbent = Engine::open(options(1)).unwrap();
    let prepared = Engine::prepare_replacement(options(2), TIMEOUT).unwrap();
    let (reached, pending) = crossbeam::channel::bounded(1);
    let (release, resume) = crossbeam::channel::bounded(1);
    let armed = std::sync::atomic::AtomicBool::new(true);
    fail::cfg_callback("midge::wal::before_physical_sync", move || {
        if armed.swap(false, std::sync::atomic::Ordering::AcqRel) {
            reached.send(()).unwrap();
            resume.recv_timeout(TIMEOUT).unwrap();
        }
    })
    .unwrap();
    let writer_gate = cntryl_midge_core::failpoints::worker_gate();
    let candidate_gate = cntryl_midge_core::failpoints::worker_gate();

    // Act
    let successor = std::thread::scope(|threads| {
        let write = threads.spawn(|| {
            writer_gate.run(|| {
                let mut tx = incumbent.begin_tx(0, TransactionMode::ReadWrite).unwrap();
                tx.put(b"submitted".to_vec(), vec![19], None).unwrap();
                tx.commit(WriteOptions::strict())
            })
        });
        pending.recv_timeout(TIMEOUT).unwrap();
        let promote = threads.spawn(move || candidate_gate.run(|| prepared.promote(TIMEOUT)));
        while states.recv_timeout(TIMEOUT).unwrap().state != WriterState::Draining {}
        release.send(()).unwrap();
        write.join().unwrap().unwrap();
        promote.join().unwrap().unwrap()
    });

    // Assert
    assert_eq!(incumbent.writer_state(), WriterState::Retired);
    assert_eq!(
        successor
            .begin_tx(0, TransactionMode::ReadOnly)
            .unwrap()
            .get(b"submitted")
            .unwrap()
            .as_deref(),
        Some([19].as_slice())
    );
}

#[test]
fn should_recover_acknowledged_state_when_a_promoted_cloud_writer_loses_its_cache() {
    verify_promoted_cloud_recovery(None);
}

#[test]
fn should_recover_the_fenced_cloud_tail_given_an_explicit_recovery_allowance() {
    verify_promoted_cloud_recovery(Some(64 * 1024 * 1024));
}

fn verify_promoted_cloud_recovery(recovery_bytes: Option<usize>) {
    // Arrange
    let store =
        std::sync::Arc::new(cntryl_midge::__internal::storage::cloud::MockCloudBackend::new());
    let caches = tempfile::tempdir().unwrap();
    let opts = |cache: &str, generation| {
        let builder = OpenOptions::cloud_simulated(caches.path().join(cache), "shared", "")
            .object_store_for_testing(store.clone())
            .writer_handoff(WriterHandoffConfig::new(generation));
        let builder = match recovery_bytes.filter(|_| generation > 1) {
            Some(bytes) => builder
                .memory_budget(cntryl_midge::MemoryBudget::Bytes(32 * 1024 * 1024))
                .cloud_wal_recovery_memory_budget(bytes),
            None => builder,
        };
        builder.build().unwrap()
    };
    let old = Engine::open(opts("one", 1)).unwrap();
    let other = old.create_column_family("other").unwrap();
    let write = |cf, key: &[u8], mode| {
        let mut tx = old.begin_tx(cf, TransactionMode::ReadWrite).unwrap();
        tx.put(key.to_vec(), key.to_vec(), None).unwrap();
        tx.commit(mode).unwrap();
    };
    let replacement = Engine::prepare_replacement(opts("two", 2), TIMEOUT).unwrap();
    write(0, b"volatile", WriteOptions::best_effort());
    write(other.id(), b"later", WriteOptions::buffered());

    // Act
    let mut successor = replacement.promote(TIMEOUT).unwrap();

    // Assert
    let check = |engine: &Engine| {
        for (id, key) in [
            (0, b"volatile".as_slice()),
            (other.id(), b"later".as_slice()),
        ] {
            let tx = engine.begin_tx(id, TransactionMode::ReadOnly).unwrap();
            assert_eq!(tx.get(key).unwrap().as_deref(), Some(key));
        }
    };
    check(&successor);
    if let Some(bytes) = recovery_bytes {
        let metrics = successor.metrics();
        assert_eq!(
            metrics.cloud_wal_recovery_memory().unwrap().allowance_bytes,
            bytes
        );
        assert_eq!(
            metrics.get_runtime_metrics().unwrap().total_memtable_bytes,
            0
        );
    }
    drop(old);
    successor.shutdown(TIMEOUT).unwrap();
    check(&Engine::open(opts("three", 2)).unwrap());
}

#[test]
fn should_preserve_the_selected_generation_when_promoting_a_replacement() {
    for cloud in [false, true] {
        // Arrange
        let root = tempfile::tempdir().unwrap();
        let store =
            std::sync::Arc::new(cntryl_midge::__internal::storage::cloud::MockCloudBackend::new());
        let options = |cache: &str| {
            if cloud {
                OpenOptions::cloud_simulated(root.path().join(cache), "shared", "")
                    .object_store_for_testing(store.clone())
            } else {
                OpenOptions::local(root.path())
            }
        };
        let bootstrap = options("seed").build().unwrap();
        let mut seed = Engine::open(bootstrap.clone()).unwrap();
        let cf = seed.create_column_family("retained").unwrap();
        let mut tx = seed.begin_tx(cf.id(), TransactionMode::ReadWrite).unwrap();
        tx.put(b"before transfer".to_vec(), vec![33], None).unwrap();
        tx.commit(WriteOptions::best_effort()).unwrap();
        seed.flush_cf(&cf).unwrap();
        seed.shutdown(TIMEOUT).unwrap();
        let owner = |cache, generation| {
            options(cache)
                .writer_handoff(WriterHandoffConfig::new(generation))
                .build()
                .unwrap()
        };
        let incumbent = Engine::open(owner("one", 1)).unwrap();
        let prepared = Engine::prepare_replacement(owner("two", 2), TIMEOUT).unwrap();

        // Act
        let mut successor = prepared.promote(TIMEOUT).unwrap();

        // Assert
        assert_eq!(incumbent.writer_state(), WriterState::Retired);
        let verify = |engine: &Engine| {
            assert_eq!(engine.get_column_family("retained").unwrap().id(), cf.id());
            assert_eq!(
                engine
                    .begin_tx(cf.id(), TransactionMode::ReadOnly)
                    .unwrap()
                    .get(b"before transfer")
                    .unwrap()
                    .as_deref(),
                Some([33].as_slice())
            );
        };
        verify(&successor);
        successor.shutdown(TIMEOUT).unwrap();
        verify(&Engine::open(owner("cold", 2)).unwrap());
    }
}

#[test]
fn should_reject_a_shared_cloud_cache_before_requesting_writer_handoff() {
    // Arrange
    let store =
        std::sync::Arc::new(cntryl_midge::__internal::storage::cloud::MockCloudBackend::new());
    let caches = tempfile::tempdir().unwrap();
    let options = |generation| {
        OpenOptions::cloud_simulated(caches.path().join("cache"), "shared", "")
            .object_store_for_testing(store.clone())
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
    };
    let mut old = Engine::open(options(1)).unwrap();
    store.clear_history();

    // Act
    let result = Engine::prepare_replacement(options(2), TIMEOUT);

    // Assert
    assert!(matches!(result, Err(MidgeError::LeaseHeld(_))));
    assert!(store
        .get_uploads()
        .iter()
        .all(|(key, _)| !key.ends_with(".midge_writer_handoff.v1")));
    assert_eq!(old.writer_state(), WriterState::Serving);
    old.shutdown(TIMEOUT).unwrap();
    assert!(Engine::open(options(2)).is_ok());
}

#[test]
fn should_refuse_promotion_when_prepared_cloud_metadata_disappears() {
    use cntryl_midge::__internal::storage::cloud::{CloudDeleteCapability, MockCloudBackend};
    // Arrange
    let store = std::sync::Arc::new(MockCloudBackend::new());
    let caches = tempfile::tempdir().unwrap();
    let opts = |generation: u64| {
        OpenOptions::cloud_simulated(caches.path().join(generation.to_string()), "shared", "")
            .object_store_for_testing(store.clone())
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
    };
    let old = Engine::open(opts(1)).unwrap();
    old.create_column_family("preserved").unwrap();
    store.clear_history();
    let prepared = Engine::prepare_replacement(opts(2), TIMEOUT).unwrap();
    let key = store
        .get_range_downloads()
        .into_iter()
        .find(|key| key.starts_with("MANIFEST-"))
        .expect("selected immutable metadata object");
    let (done, result) = std::sync::mpsc::channel();
    store.submit_delete(&key, Vec::new(), done);
    result.recv_timeout(TIMEOUT).unwrap();

    // Act
    let activation = prepared.promote(TIMEOUT);

    // Assert
    assert!(matches!(
        activation,
        Err(MidgeError::Corruption(_) | MidgeError::RecoveryFailed(_))
    ));
}

#[test]
fn should_bound_mailbox_traffic_when_a_cloud_writer_serves_commits_or_waits_for_promotion() {
    use cntryl_midge::__internal::storage::cloud::MockCloudBackend;
    // Arrange
    let store = std::sync::Arc::new(MockCloudBackend::new());
    let caches = tempfile::tempdir().unwrap();
    let opts = |generation: u64| {
        OpenOptions::cloud_simulated(caches.path().join(generation.to_string()), "shared", "")
            .object_store_for_testing(store.clone())
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
    };
    let owner = Engine::open(opts(1_u64)).unwrap();
    let counts = || {
        let mailbox = |key: &str| key.ends_with(".midge_writer_handoff.v1");
        (
            store.get_downloads().iter().filter(|k| mailbox(k)).count(),
            store
                .get_uploads()
                .iter()
                .filter(|(k, _)| mailbox(k))
                .count(),
        )
    };
    store.clear_history();

    // Act
    for key in 0..128_u32 {
        let mut tx = owner.begin_tx(0, TransactionMode::ReadWrite).unwrap();
        tx.put(key.to_le_bytes().to_vec(), vec![1], None).unwrap();
        tx.commit(WriteOptions::buffered()).unwrap();
    }
    let idle = counts();
    let prepared = Engine::prepare_replacement(opts(2), TIMEOUT).unwrap();
    store.clear_history();
    std::thread::sleep(Duration::from_secs(1));
    let parked = counts();
    store.clear_history();
    let mut successor = prepared.promote(TIMEOUT).unwrap();
    let active = counts();

    // Assert
    assert!(idle.0 < 12 && idle.1 == 0, "idle {idle:?}");
    assert!(parked.0 <= 5 && parked.1 == 0, "prepared {parked:?}");
    assert!(active.0 <= 35 && active.1 == 3, "promotion {active:?}");
    successor.shutdown(TIMEOUT).unwrap();
}

#[test]
fn should_report_unsupported_when_a_live_writer_lacks_handoff() {
    // Arrange
    let dir = tempfile::tempdir().unwrap();
    let base = OpenOptions::local(dir.path());
    let _legacy = Engine::open(base.clone().build().unwrap()).unwrap();
    let opts = base
        .writer_handoff(WriterHandoffConfig::new(2))
        .build()
        .unwrap();
    // Act
    let result = Engine::prepare_replacement(opts, TIMEOUT);
    // Assert
    assert!(matches!(result, Err(MidgeError::NotSupported(_))));
}

#[test]
fn should_select_one_higher_generation_when_candidates_compete() {
    // Arrange
    let dir = tempfile::tempdir().unwrap();
    let base = OpenOptions::local(dir.path());
    let opts = |generation: u64| {
        base.clone()
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
    };
    let old = Engine::open(opts(5)).unwrap();

    // Act
    assert!(matches!(
        Engine::prepare_replacement(opts(5), TIMEOUT),
        Err(MidgeError::LeaseHeld(_))
    ));
    let first = Engine::prepare_replacement(opts(6), TIMEOUT).unwrap();
    assert!(matches!(
        Engine::prepare_replacement(opts(7), TIMEOUT),
        Err(MidgeError::LeaseHeld(_))
    ));
    let mut first = first;
    first.cancel(TIMEOUT).unwrap();
    drop(first);
    let next = Engine::prepare_replacement(opts(7), TIMEOUT)
        .unwrap()
        .promote(TIMEOUT)
        .unwrap();

    // Assert
    assert_eq!(old.writer_state(), WriterState::Retired);
    assert!(matches!(
        Engine::open(opts(8)),
        Err(MidgeError::LeaseHeld(_))
    ));
    assert!(next.begin_tx(0, TransactionMode::ReadWrite).is_ok());
}

#[cfg(feature = "failpoints")]
#[test]
fn should_refuse_competing_candidates_when_cancellation_is_unresolved() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let dir = tempfile::tempdir().unwrap();
    let opts = |generation: u64| {
        OpenOptions::local(dir.path())
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
    };
    let old = Engine::open(opts(5)).unwrap();
    let mut first = Engine::prepare_replacement(opts(6), TIMEOUT).unwrap();
    let cancel_budget = Duration::from_secs(1);
    let reached_transition = Arc::new(AtomicBool::new(false));
    let reached = Arc::clone(&reached_transition);
    fail::cfg_callback("midge::handoff::cancel_transition_unavailable", move || {
        reached.store(true, Ordering::Release);
        // Exhaust the full caller budget after the mailbox read. No upper
        // bound on elapsed time is needed to exercise the write admission.
        std::thread::sleep(cancel_budget);
    })
    .unwrap();

    // Act
    let unresolved = first.cancel(cancel_budget);
    let blocked = Engine::prepare_replacement(opts(7), TIMEOUT);
    fail::remove("midge::handoff::cancel_transition_unavailable");
    let confirmed = first.cancel(TIMEOUT);
    let next = Engine::prepare_replacement(opts(7), TIMEOUT);

    // Assert
    assert!(reached_transition.load(Ordering::Acquire));
    assert!(matches!(unresolved, Err(MidgeError::LeaseIndeterminate(_))));
    assert!(matches!(blocked, Err(MidgeError::LeaseHeld(_))));
    assert!(confirmed.is_ok());
    assert_eq!(old.writer_state(), WriterState::Serving);
    assert!(old.begin_tx(0, TransactionMode::ReadWrite).is_ok());
    let successor = next.unwrap().promote(TIMEOUT).unwrap();
    assert_eq!(old.writer_state(), WriterState::Retired);
    assert!(successor.begin_tx(0, TransactionMode::ReadWrite).is_ok());
}

#[test]
fn should_preserve_the_final_database_state_when_compaction_overlaps_preparation() {
    use std::sync::atomic::{AtomicU64, Ordering};
    struct Clock(AtomicU64);
    impl cntryl_midge::Clock for Clock {
        fn now_millis(&self) -> u64 {
            self.0.load(Ordering::Acquire)
        }
    }
    // Arrange
    let root = tempfile::tempdir().unwrap();
    let clock = std::sync::Arc::new(Clock(1000.into()));
    let opts = |gen| {
        OpenOptions::local(root.path())
            .ttl_clock(clock.clone())
            .writer_handoff(WriterHandoffConfig::new(gen))
            .build()
            .unwrap()
    };
    let old = Engine::open(opts(1)).unwrap();
    let data = old.create_column_family("data").unwrap();
    for version in 1..=3 {
        let mut tx = old.begin_tx(data.id(), TransactionMode::ReadWrite).unwrap();
        for key in [b"keep".as_slice(), b"delete", b"expires"] {
            tx.put(
                key.to_vec(),
                vec![version],
                (key == b"expires").then_some(10),
            )
            .unwrap();
        }
        tx.commit(WriteOptions::buffered()).unwrap();
        old.flush_cf(&data).unwrap();
    }
    let prepared = Engine::prepare_replacement(opts(2), TIMEOUT).unwrap();

    // Act
    old.compact_all().unwrap();
    let late = old.create_column_family("late").unwrap();
    let mut tx = old.begin_tx(data.id(), TransactionMode::ReadWrite).unwrap();
    tx.delete(b"delete".to_vec()).unwrap();
    tx.commit(WriteOptions::best_effort()).unwrap();
    let mut tx = old.begin_tx(late.id(), TransactionMode::ReadWrite).unwrap();
    tx.put(b"new".to_vec(), vec![9], None).unwrap();
    tx.commit(WriteOptions::buffered()).unwrap();
    clock.0.store(12_000, Ordering::Release);
    let mut successor = prepared.promote(TIMEOUT).unwrap();

    // Assert
    let check = |engine: &Engine| {
        let tx = engine
            .begin_tx(data.id(), TransactionMode::ReadOnly)
            .unwrap();
        assert_eq!(tx.get(b"keep").unwrap().unwrap().as_ref(), &[3]);
        assert!(tx.get(b"delete").unwrap().is_none());
        assert!(tx.get(b"expires").unwrap().is_none());
        let tx = engine
            .begin_tx(late.id(), TransactionMode::ReadOnly)
            .unwrap();
        assert_eq!(tx.get(b"new").unwrap().unwrap().as_ref(), &[9]);
    };
    check(&successor);
    successor.shutdown(TIMEOUT).unwrap();
    check(&Engine::open(opts(2)).unwrap());
}

#[test]
fn should_release_ownership_by_shutdown_when_an_admitted_transaction_blocks_promotion() {
    // Arrange
    // The handoff worker must settle inside the shutdown budget. Keep other
    // tests from holding the process-wide failpoint gate during that wait.
    #[cfg(feature = "failpoints")]
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let root = tempfile::tempdir().unwrap();
    let (events, receiver) = std::sync::mpsc::sync_channel(8);
    let opts = |generation| {
        OpenOptions::local(root.path())
            .writer_handoff(
                WriterHandoffConfig::new(generation)
                    .transaction_drain_grace(Duration::from_secs(60))
                    .state_observer(events.clone()),
            )
            .build()
            .unwrap()
    };
    let mut old = Engine::open(opts(1)).unwrap();
    let mut committed = old.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    committed
        .put(b"before shutdown".to_vec(), vec![2], None)
        .unwrap();
    committed.commit(WriteOptions::buffered()).unwrap();
    let mut tx = old.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    tx.put(b"in flight".to_vec(), vec![1], None).unwrap();
    let candidate = Engine::prepare_replacement(opts(2), TIMEOUT).unwrap();

    // Act
    let gate = cntryl_midge_core::failpoints::worker_gate();
    let promote = std::thread::spawn(move || gate.run(|| candidate.promote(TIMEOUT)));
    while receiver.recv_timeout(TIMEOUT).unwrap().state != WriterState::Draining {}
    let shutdown = old.shutdown(Duration::from_secs(2));
    assert!(matches!(shutdown, Err(MidgeError::Busy(_))), "{shutdown:?}");
    let promotion = promote.join().unwrap().map(|_| ());
    assert!(
        matches!(promotion, Err(MidgeError::Busy(_))),
        "{promotion:?}"
    );
    assert!(matches!(
        tx.commit(WriteOptions::strict()),
        Err(MidgeError::Busy(_))
    ));
    old.shutdown(TIMEOUT).unwrap();
    let open = Engine::open(opts(2)).unwrap();

    // Assert
    assert_eq!(old.writer_state(), WriterState::Retired);
    let reader = open.begin_tx(0, TransactionMode::ReadOnly).unwrap();
    assert!(reader.get(b"in flight").unwrap().is_none());
    assert_eq!(
        reader.get(b"before shutdown").unwrap().unwrap().as_ref(),
        &[2]
    );
}

fn write_slots_until_handoff(
    incumbent: &Engine,
    cf: u32,
    generation: u32,
    ready: &std::sync::mpsc::Sender<()>,
    until: std::time::Instant,
) -> (u32, u32) {
    let mut last = 0_u32;
    while incumbent.writer_state() != WriterState::Retired {
        assert!(
            std::time::Instant::now() < until,
            "handoff {generation} did not retire the incumbent"
        );
        // Sampling writer_state cannot reserve admission. Only begin_tx may
        // report a closed incumbent. Once admitted, the commit must settle.
        let admission = match incumbent.begin_tx(cf, TransactionMode::ReadWrite) {
            Err(MidgeError::Closed(_)) => {
                assert_eq!(incumbent.writer_state(), WriterState::Retired);
                break;
            }
            result => result,
        };
        let result = admission.and_then(|mut tx| {
            let mut value = vec![1; 1024];
            value[..4].copy_from_slice(&(last + 1).to_be_bytes());
            tx.put(b"slot".to_vec(), value, None)?;
            tx.commit(WriteOptions::buffered())
        });
        match result {
            Ok(()) => {
                last += 1;
                if last == 2 {
                    ready.send(()).unwrap();
                }
            }
            Err(MidgeError::Busy(_) | MidgeError::WriteStall(_)) => std::thread::yield_now(),
            Err(error) => panic!("generation {generation}, family {cf}: {error}"),
        }
    }
    (cf, last)
}

#[test]
fn should_recover_each_familys_last_acknowledged_write_under_concurrent_cloud_handoff() {
    // Arrange
    let root = tempfile::tempdir().unwrap();
    let store =
        std::sync::Arc::new(cntryl_midge::__internal::storage::cloud::MockCloudBackend::new());
    let opts = |generation: u32| {
        OpenOptions::cloud_simulated(root.path().join(generation.to_string()), "shared", "")
            .object_store_for_testing(store.clone())
            .writer_handoff(WriterHandoffConfig::new(generation.into()))
            .build()
            .unwrap()
    };
    let mut owner = Engine::open(opts(1)).unwrap();
    let families: Vec<_> = (0..4)
        .map(|i| {
            owner
                .create_column_family(&format!("writer-{i}"))
                .unwrap()
                .id()
        })
        .collect();

    // Act
    for generation in 2..=4 {
        assert_eq!(owner.writer_state(), WriterState::Serving);
        let (successor, receipts) = std::thread::scope(|scope| {
            let (ready, running) = std::sync::mpsc::channel();
            let until = std::time::Instant::now() + TIMEOUT * 3;
            let threads: Vec<_> = families
                .iter()
                .map(|&cf| {
                    let (ready, incumbent) = (ready.clone(), &owner);
                    scope.spawn(move || {
                        write_slots_until_handoff(incumbent, cf, generation, &ready, until)
                    })
                })
                .collect();
            for _ in &families {
                running.recv_timeout(TIMEOUT).unwrap();
            }
            let successor = Engine::prepare_replacement(opts(generation), TIMEOUT)
                .unwrap()
                .promote(TIMEOUT)
                .unwrap();
            (
                successor,
                threads
                    .into_iter()
                    .map(|thread| thread.join().unwrap())
                    .collect::<Vec<_>>(),
            )
        });

        // Assert
        // Exercise an admission delayed across the entire promotion. The
        // terminal writer may still be closing or have stopped completely.
        assert_eq!(owner.writer_state(), WriterState::Retired);
        assert!(matches!(
            owner.begin_tx(families[0], TransactionMode::ReadWrite),
            Err(MidgeError::Busy(_) | MidgeError::Closed(_))
        ));
        for (cf, last) in receipts {
            assert!(
                last >= 2,
                "generation {generation}, family {cf} did not start"
            );
            let value = successor
                .begin_tx(cf, TransactionMode::ReadOnly)
                .unwrap()
                .get(b"slot")
                .unwrap()
                .unwrap();
            assert_eq!(&value[..4], &last.to_be_bytes());
        }
        owner = successor;
    }
    owner.shutdown(TIMEOUT).unwrap();
}

#[cfg(feature = "failpoints")]
#[test]
fn should_close_admission_when_shutdown_times_out_waiting_for_deferral() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir().unwrap();
    let options = |generation| {
        OpenOptions::local(directory.path())
            .writer_handoff(
                WriterHandoffConfig::new(generation).transaction_drain_grace(Duration::ZERO),
            )
            .build()
            .unwrap()
    };
    let mut incumbent = Engine::open(options(1)).unwrap();
    let held = incumbent.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    let prepared = Engine::prepare_replacement(options(2), TIMEOUT).unwrap();
    let (reached, paused) = crossbeam::channel::bounded(1);
    let (release, resume) = crossbeam::channel::bounded(1);
    fail::cfg_callback("midge::handoff::defer_record_unavailable", move || {
        reached.send(()).unwrap();
        let _ = resume.recv_timeout(TIMEOUT);
    })
    .unwrap();

    // Act
    let gate = cntryl_midge_core::failpoints::worker_gate();
    let candidate = std::thread::spawn(move || gate.run(|| prepared.promote(TIMEOUT)));
    paused.recv_timeout(TIMEOUT).unwrap();
    assert!(matches!(
        incumbent.shutdown(Duration::from_millis(20)),
        Err(MidgeError::Timeout(_))
    ));
    drop(held);
    let attempt = incumbent
        .begin_tx(0, TransactionMode::ReadWrite)
        .and_then(|mut tx| {
            tx.put(b"after shutdown".to_vec(), vec![42], None)?;
            tx.commit(WriteOptions::strict())
        });
    release.send(()).unwrap();
    assert!(matches!(
        candidate.join().unwrap(),
        Err(MidgeError::Busy(_))
    ));
    incumbent.shutdown(TIMEOUT).unwrap();

    // Assert
    assert!(
        matches!(attempt, Err(MidgeError::Busy(_))),
        "fresh synchronous commit after shutdown returned {attempt:?}"
    );
}

#[cfg(feature = "failpoints")]
#[test]
fn should_bound_private_cache_reservation_by_the_open_timeout() {
    use cntryl_midge::__internal::simulation::CrashDevice;
    use cntryl_midge::__internal::startup::{install_manual_caller_expiry, OwnerExit};
    use cntryl_midge::__internal::storage::cloud::MockCloudBackend;

    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let options = OpenOptions::cloud_simulated("cache", "shared", "")
        .filesystem_for_testing(std::sync::Arc::new(CrashDevice::new().fs()))
        .object_store_for_testing(std::sync::Arc::new(MockCloudBackend::new()))
        .writer_handoff(WriterHandoffConfig::new(1))
        .open_timeout(TIMEOUT)
        .build()
        .unwrap();
    let (at, lock_started) = crossbeam::channel::bounded(1);
    let (release, blocked) = crossbeam::channel::bounded(1);
    fail::cfg_callback("midge::handoff::before_private_cache_lock", move || {
        at.send(()).unwrap();
        let _ = blocked.recv_timeout(TIMEOUT);
    })
    .unwrap();
    // Act
    let gate = cntryl_midge_core::failpoints::worker_gate();
    let (expire, cancellation) = crossbeam::channel::bounded(1);
    let (finished, owner_exit) = crossbeam::channel::bounded(1);
    let retry = options.clone();
    let (done, opened) = crossbeam::channel::bounded(1);
    let thread = std::thread::spawn(move || {
        gate.run(|| {
            let _control = install_manual_caller_expiry(cancellation, finished);
            let _ = done.send(Engine::open(options));
        });
    });
    lock_started.recv_timeout(TIMEOUT).unwrap();
    expire.send(()).unwrap();
    let result = opened.recv_timeout(Duration::from_secs(2));
    release.send(()).unwrap();
    thread.join().unwrap();
    // Assert
    assert!(matches!(result, Ok(Err(MidgeError::Timeout(_)))));
    assert_eq!(
        owner_exit.recv_timeout(TIMEOUT).unwrap(),
        OwnerExit::Returned
    );
    fail::remove("midge::handoff::before_private_cache_lock");
    Engine::open(retry).unwrap().shutdown(TIMEOUT).unwrap();
}

#[cfg(feature = "failpoints")]
#[test]
fn should_activate_the_assigned_writer_when_a_third_deployment_replaces_its_mailbox() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir().unwrap();
    let opts = |generation| {
        OpenOptions::local(directory.path())
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
    };
    let incumbent = Engine::open(opts(1)).unwrap();
    let cf = incumbent.create_column_family("confirmed").unwrap();
    let prepared = Engine::prepare_replacement(opts(2), TIMEOUT).unwrap();
    let (missed, wait_for_read) = crossbeam::channel::bounded(1);
    let (release, wait_for_replacement) = crossbeam::channel::bounded(1);
    let (assigned, assignment) = crossbeam::channel::bounded(1);
    fail::cfg_callback("midge::handoff::before_filesystem_assignment", move || {
        wait_for_read.recv_timeout(TIMEOUT).unwrap();
    })
    .unwrap();
    fail::cfg_callback("midge::handoff::ready_owner_not_observed", move || {
        missed.send(()).unwrap();
        wait_for_replacement.recv_timeout(TIMEOUT).unwrap();
    })
    .unwrap();
    fail::cfg_callback("midge::handoff::after_filesystem_assignment", move || {
        assigned.send(()).unwrap();
    })
    .unwrap();

    // Act
    let gate = cntryl_midge_core::failpoints::worker_gate();
    let promotion = std::thread::spawn(move || gate.run(|| prepared.promote(TIMEOUT)));
    assignment
        .recv_timeout(TIMEOUT)
        .expect("second writer assigned");
    // The assigned writer is paused before observing its ownership. A third
    // generation can start preparation against it and time out waiting for service.
    let third = Engine::prepare_replacement(opts(3), Duration::from_millis(400));
    release.send(()).unwrap();
    let result = promotion.join().unwrap();

    // Assert
    assert!(matches!(third, Err(MidgeError::Timeout(_))));
    let successor = result.expect("the durable named assignment survives mailbox turnover");
    assert_eq!(incumbent.writer_state(), WriterState::Retired);
    assert_eq!(
        successor.get_column_family("confirmed").unwrap().id(),
        cf.id()
    );
    let mut tx = successor
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .unwrap();
    tx.put(b"after".to_vec(), b"cutover".to_vec(), None)
        .unwrap();
    tx.commit(WriteOptions::strict()).unwrap();
}
