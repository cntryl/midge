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
    held.commit(WriteOptions::sync()).unwrap();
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
    let manifest = directory.path().join("manifest.snapshot.json");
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
            .storage_io_timeout(Duration::from_millis(500))
            .runtime_response_timeout(Duration::from_secs(1))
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
        let resumed = states.recv_timeout(Duration::from_secs(3));
        let write = incumbent
            .begin_tx(0, TransactionMode::ReadWrite)
            .and_then(|mut tx| {
                tx.put(b"still serving".to_vec(), vec![17], None)?;
                tx.commit(WriteOptions::sync())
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
    tx.commit(WriteOptions::cloud_async()).unwrap();
    let (acquired, owned) = crossbeam::channel::bounded(1);
    let (resume, changed) = crossbeam::channel::bounded(1);
    let opts = options(2)
        .startup_observer_for_testing(std::sync::Arc::new(OwnershipBarrier(acquired, changed)));
    let prepared = Engine::prepare_replacement(opts.build().unwrap(), TIMEOUT).unwrap();

    // Act
    let result = std::thread::scope(|threads| {
        let promote = threads.spawn(move || prepared.promote(TIMEOUT));
        owned.recv_timeout(TIMEOUT).unwrap();
        let mirror = store.get_uploads().into_iter().map(|(key, _)| key).find(|key| key.ends_with(cntryl_midge_core::cloud_layout::CloudObjectLayout::WAL_CATALOG_MIRROR_OBJECT_KEY)).unwrap();
        let (done, deleted) = std::sync::mpsc::channel();
        store.submit_delete(&mirror, Vec::new(), done);
        deleted.recv_timeout(TIMEOUT).unwrap();
        store.clear_history();
        resume.send(()).unwrap();
        promote.join().unwrap()
    });

    // Assert
    assert!(matches!(result, Err(MidgeError::RecoveryFailed(_))));
    assert_eq!(incumbent.writer_state(), WriterState::Retired);
    assert!(store.get_uploads().iter().all(|(key, _)| !key.ends_with(
        cntryl_midge_core::cloud_layout::CloudObjectLayout::WAL_CATALOG_MIRROR_OBJECT_KEY
    )));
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
                tx.commit(WriteOptions::sync())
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
    // Arrange
    let store =
        std::sync::Arc::new(cntryl_midge::__internal::storage::cloud::MockCloudBackend::new());
    let caches = tempfile::tempdir().unwrap();
    let opts = |cache: &str, generation| {
        OpenOptions::cloud_simulated(caches.path().join(cache), "shared", "")
            .object_store_for_testing(store.clone())
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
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
    write(other.id(), b"later", WriteOptions::cloud_async());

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
    drop(old);
    successor.shutdown(TIMEOUT).unwrap();
    check(&Engine::open(opts("three", 2)).unwrap());
}

#[test]
fn should_preserve_the_selected_format_10_generation_when_promoting_a_replacement() {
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
        let cf = seed.create_column_family("upgraded").unwrap();
        let mut tx = seed.begin_tx(cf.id(), TransactionMode::ReadWrite).unwrap();
        tx.put(b"before upgrade".to_vec(), vec![33], None).unwrap();
        tx.commit(WriteOptions::best_effort()).unwrap();
        seed.flush_cf(&cf).unwrap();
        seed.shutdown(TIMEOUT).unwrap();
        Engine::upgrade_format_9(&bootstrap, TIMEOUT).unwrap();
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
            assert_eq!(engine.get_column_family("upgraded").unwrap().id(), cf.id());
            assert_eq!(
                engine
                    .begin_tx(cf.id(), TransactionMode::ReadOnly)
                    .unwrap()
                    .get(b"before upgrade")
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
        .find(|key| key.split('/').any(|part| part == "manifest"))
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
        tx.commit(WriteOptions::cloud_async()).unwrap();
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

#[test]
fn should_admit_exactly_one_writer_when_replacement_processes_race() {
    use std::io::{BufRead, Write};
    const ROOT: &str = "MIDGE_RACING_REPLACEMENTS_ROOT";
    fn options(path: &std::path::Path, generation: u64) -> OpenOptions {
        OpenOptions::local(path)
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
    }
    if let Some(root) = std::env::var_os(ROOT) {
        let mut commands = std::io::stdin().lock().lines();
        assert_eq!(commands.next().unwrap().unwrap(), "start");
        match Engine::prepare_replacement(options(root.as_ref(), 2), TIMEOUT) {
            Ok(candidate) => {
                println!("claimed");
                assert_eq!(commands.next().unwrap().unwrap(), "promote");
                let mut engine = candidate.promote(TIMEOUT).unwrap();
                let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
                tx.put(b"winner".to_vec(), vec![42], None).unwrap();
                tx.commit(WriteOptions::sync()).unwrap();
                engine.shutdown(TIMEOUT).unwrap();
            }
            Err(MidgeError::LeaseHeld(_)) => println!("contended"),
            _ => panic!("unexpected competing preparation outcome"),
        }
        return;
    }

    // Arrange
    let root = tempfile::tempdir().unwrap();
    let incumbent = Engine::open(options(root.path(), 1)).unwrap();
    let mut children = (0..2).map(|_| {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "writer_handoff::should_admit_exactly_one_writer_when_replacement_processes_race", "--nocapture"])
            .env(ROOT, root.path()).stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped()).spawn().unwrap()
    }).collect::<Vec<_>>();

    // Act
    for child in &mut children {
        writeln!(child.stdin.as_mut().unwrap(), "start").unwrap();
    }
    let mut outputs = Vec::new();
    let mut winners = Vec::new();
    for (index, child) in children.iter_mut().enumerate() {
        let mut output = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
        let result = output
            .by_ref()
            .map(Result::unwrap)
            .find(|line| line == "claimed" || line == "contended")
            .unwrap();
        if result == "claimed" {
            winners.push(index);
        }
        outputs.push(output);
    }
    assert_eq!(winners.len(), 1);
    writeln!(children[winners[0]].stdin.take().unwrap(), "promote").unwrap();
    for mut child in children {
        assert!(child.wait().unwrap().success());
    }

    // Assert
    assert_eq!(incumbent.writer_state(), WriterState::Retired);
    let reopened = Engine::open(options(root.path(), 2)).unwrap();
    let tx = reopened.begin_tx(0, TransactionMode::ReadOnly).unwrap();
    assert_eq!(tx.get(b"winner").unwrap().as_deref(), Some([42].as_slice()));
}

#[test]
fn should_recover_when_replacement_process_dies_before_or_after_assignment() {
    use std::io::{BufRead, Write};
    const ROLE: &str = "MIDGE_TEST_HANDOFF_PROCESS";
    fn options(path: &std::path::Path, generation: u64) -> OpenOptions {
        OpenOptions::local(path)
            .lease_ttl(Duration::from_millis(700))
            .lease_clock_skew_tolerance(Duration::ZERO)
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
    }
    if let Some(root) = std::env::var_os(ROLE) {
        let prepared = Engine::prepare_replacement(options(root.as_ref(), 2), TIMEOUT).unwrap();
        println!("candidate prepared");
        std::io::stdout().flush().unwrap();
        let command = std::io::stdin().lock().lines().next().unwrap().unwrap();
        assert_eq!(command, "promote");
        let owner = prepared.promote(TIMEOUT).unwrap();
        let mut tx = owner.begin_tx(0, TransactionMode::ReadWrite).unwrap();
        tx.put(b"after".to_vec(), b"second".to_vec(), None).unwrap();
        tx.commit(WriteOptions::sync()).unwrap();
        // End the process without running Engine or lease destructors.
        std::process::exit(0);
    }

    // Arrange
    // The short test lease must keep renewing while its child process is running.
    #[cfg(feature = "failpoints")]
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let root = tempfile::tempdir().unwrap();
    let incumbent = Engine::open(options(root.path(), 1)).unwrap();
    let mut tx = incumbent.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    tx.put(b"before".to_vec(), b"first".to_vec(), None).unwrap();
    tx.commit(WriteOptions::buffered()).unwrap();
    let launch = || {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "writer_handoff::should_recover_when_replacement_process_dies_before_or_after_assignment", "--nocapture"])
            .env(ROLE, root.path()).stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped())
            .spawn().unwrap();
        let mut output = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
        assert!(output.any(|line| line.unwrap().contains("candidate prepared")));
        child
    };

    // Act
    let mut abandoned = launch();
    assert!(matches!(
        Engine::prepare_replacement(options(root.path(), 3), TIMEOUT),
        Err(MidgeError::LeaseHeld(_))
    ));
    abandoned.kill().unwrap();
    abandoned.wait().unwrap();
    assert!(incumbent.begin_tx(0, TransactionMode::ReadWrite).is_ok());
    std::thread::sleep(Duration::from_millis(850));
    let mut assigned = launch();
    writeln!(assigned.stdin.take().unwrap(), "promote").unwrap();
    assert!(assigned.wait().unwrap().success());
    assert_eq!(incumbent.writer_state(), WriterState::Retired);
    drop(incumbent);
    std::thread::sleep(Duration::from_millis(850));
    let recovered = Engine::open(options(root.path(), 2)).unwrap();

    // Assert
    let tx = recovered.begin_tx(0, TransactionMode::ReadOnly).unwrap();
    assert_eq!(tx.get(b"before").unwrap().unwrap().as_ref(), b"first");
    assert_eq!(tx.get(b"after").unwrap().unwrap().as_ref(), b"second");
    assert!(matches!(
        Engine::open(options(root.path(), 4)),
        Err(MidgeError::LeaseHeld(_))
    ));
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
    let promote = std::thread::spawn(move || candidate.promote(TIMEOUT));
    while receiver.recv_timeout(TIMEOUT).unwrap().state != WriterState::Draining {}
    assert!(matches!(
        old.shutdown(Duration::from_secs(2)),
        Err(MidgeError::Busy(_))
    ));
    assert!(matches!(promote.join().unwrap(), Err(MidgeError::Busy(_))));
    assert!(matches!(
        tx.commit(WriteOptions::sync()),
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
    let next = |engine: &Engine, cf, offset: u32| -> cntryl_midge::MidgeResult<()> {
        let mut tx = engine.begin_tx(cf, TransactionMode::ReadWrite)?;
        let mut value = vec![1; 1024];
        value[..4].copy_from_slice(&offset.to_be_bytes());
        tx.put(b"slot".to_vec(), value, None)?;
        tx.commit(WriteOptions::cloud_async())
    };

    // Act
    for generation in 2..=4 {
        let (successor, receipts) = std::thread::scope(|scope| {
            let (ready, running) = std::sync::mpsc::channel();
            let until = std::time::Instant::now() + TIMEOUT * 3;
            let threads: Vec<_> = families
                .iter()
                .map(|&cf| {
                    let (ready, incumbent, next) = (ready.clone(), &owner, &next);
                    scope.spawn(move || {
                        let mut last = 0;
                        loop {
                            if incumbent.writer_state() == WriterState::Retired
                                || std::time::Instant::now() >= until
                            {
                                return (cf, last);
                            }
                            match next(incumbent, cf, last + 1) {
                                Ok(()) => {
                                    last += 1;
                                    if last == 2 {
                                        ready.send(()).unwrap();
                                    }
                                }
                                Err(MidgeError::Busy(_) | MidgeError::WriteStall(_)) => {
                                    std::thread::yield_now();
                                }
                                Err(error) => {
                                    panic!("generation {generation}, family {cf}: {error}")
                                }
                            }
                        }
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
        for (cf, last) in receipts {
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
fn should_recover_on_both_sides_of_the_locked_filesystem_assignment_after_incumbent_process_crash()
{
    use crate::common::crash;
    const SCENARIO: &str = "locked-writer-transfer";
    const TRIGGER: &str = "MIDGE_TEST_INCUMBENT_CRASH_TRIGGER";
    const ROOT: &str = "MIDGE_TEST_INCUMBENT_CRASH_ROOT";
    fn options(path: &std::path::Path, generation: u64) -> OpenOptions {
        OpenOptions::local(path)
            .lease_ttl(Duration::from_secs(1))
            .lease_clock_skew_tolerance(Duration::ZERO)
            .writer_handoff(WriterHandoffConfig::new(generation))
            .build()
            .unwrap()
    }
    if let Ok(trigger) = std::env::var(TRIGGER) {
        let directory = std::path::PathBuf::from(std::env::var_os(ROOT).unwrap());
        crash::configure_abort_failpoint(&trigger, SCENARIO);
        let engine = Engine::open(options(&directory, 1)).unwrap();
        let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
        tx.put(b"preserved".to_vec(), vec![42], None).unwrap();
        tx.commit(WriteOptions::best_effort()).unwrap();
        std::fs::write(directory.join("ready"), []).unwrap();
        std::thread::park_timeout(TIMEOUT * 2);
        panic!("incumbent did not reach the requested assignment boundary");
    }
    // Other in-process failpoint scenarios may park engine workers. Isolate the
    // candidate's wall-clock lease and deadline from those unrelated pauses.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    for (trigger, assigned) in [
        ("midge::handoff::before_filesystem_assignment", false),
        ("midge::handoff::after_filesystem_assignment", true),
    ] {
        // Arrange
        let root = tempfile::tempdir().unwrap();
        let sentinel = root.path().join("crash-receipt");
        let child = std::process::Command::new(std::env::current_exe().unwrap()).args(["--exact","writer_handoff::should_recover_on_both_sides_of_the_locked_filesystem_assignment_after_incumbent_process_crash","--nocapture"])
            .env(TRIGGER, trigger).env(ROOT, root.path()).env("MIDGE_CRASH_TRIGGER_SENTINEL",&sentinel)
            .stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped()).spawn().unwrap();
        let until = std::time::Instant::now() + TIMEOUT;
        while !root.path().join("ready").exists() {
            assert!(std::time::Instant::now() < until);
            std::thread::sleep(Duration::from_millis(10));
        }

        // Act
        let result = Engine::prepare_replacement(options(root.path(), 2), TIMEOUT)
            .unwrap()
            .promote(if assigned {
                TIMEOUT
            } else {
                Duration::from_secs(3)
            });
        crash::validate_child_crash(
            &child.wait_with_output().unwrap(),
            &sentinel,
            SCENARIO,
            trigger,
        )
        .unwrap();
        let mut owner = if assigned {
            result.unwrap()
        } else {
            assert!(matches!(result, Err(MidgeError::LeaseIndeterminate(_))));
            Engine::open(options(root.path(), 2)).unwrap()
        };

        // Assert
        assert_eq!(
            owner
                .begin_tx(0, TransactionMode::ReadOnly)
                .unwrap()
                .get(b"preserved")
                .unwrap()
                .unwrap()
                .as_ref(),
            &[42]
        );
        assert!(matches!(
            Engine::open(options(root.path(), 3)),
            Err(MidgeError::LeaseHeld(_))
        ));
        owner.shutdown(TIMEOUT).unwrap();
    }
}
