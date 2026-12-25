use super::*;
use cntryl_midge_core::common::resource_budget::ResourceBudget;

fn capture_fixture() -> MidgeResult<(ConcurrentFixture, ResourceBudget, String)> {
    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
    let input = fixture.file(1, 1, b"a", b"accepted", 1)?;
    fixture.persist()?;
    fixture
        .event_loop
        .actors
        .cloud_coordinator
        .cloud_metadata_storage = Some(Arc::new(
        cntryl_midge_storage::cloud::CloudStorage::with_mock(),
    ));
    let memory = ResourceBudget::new(1024 * 1024);
    fixture
        .event_loop
        .publication
        .metadata_publication_lock
        .configure_capture_memory(memory.clone());
    Ok((fixture, memory, input))
}

fn wait_for_capture_retry(fixture: &mut ConcurrentFixture) {
    let until = Instant::now() + HANG_LIMIT;
    while !CompactionCoordinator::has_pending_capture(&fixture.event_loop) {
        fixture.progress();
        assert!(
            Instant::now() < until,
            "capture did not retain its contention"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn wait_for_phase_retry(fixture: &mut ConcurrentFixture) {
    let until = Instant::now() + HANG_LIMIT;
    while fixture
        .event_loop
        .publication
        .compaction_publication
        .get()
        .is_none_or(|pending| pending.waiting_phase().is_none())
    {
        fixture.progress();
        assert!(
            Instant::now() < until,
            "publication did not retain its refused phase"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn should_preserve_accepted_compaction_when_capture_memory_is_temporarily_owned() -> MidgeResult<()>
{
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: compute may finish, but another owner occupies the capture pool.
        let (mut fixture, memory, input) = capture_fixture()?;
        let held = memory.reserve(memory.limit(), "held metadata workspace")?;
        let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
        let _caller = fixture
            .event_loop
            .routing
            .router
            .register(91_971, "CompactAll");
        fixture
            .event_loop
            .state
            .pending_compaction_waits
            .insert(91_971, deadline);
        let plan = fixture.plan(&input, 1, 2);
        fixture.event_loop.launch_compaction(plan)?;

        // Act: retry admission repeatedly without resetting the accepted deadline.
        wait_for_capture_retry(&mut fixture);
        for _ in 0..3 {
            std::thread::sleep(crate::runtime::event_loop::HYBRID_STORAGE_POLL_INTERVAL);
            fixture.progress();
        }

        // Assert: the native compute owner, input and request allowance survive.
        let pending = fixture
            .event_loop
            .publication
            .compaction_publication
            .get()
            .unwrap();
        assert_eq!(pending.capture_retry.unwrap().deadline, deadline);
        assert_eq!(pending.manual_deadline, Some(deadline));
        assert_eq!(fixture.event_loop.actors.compaction_actor.active_count(), 1);
        assert!(!fixture
            .event_loop
            .actors
            .compaction_publish_actor
            .is_inflight());
        assert!(fixture.event_loop.state.manifest_has_file(&input));
        assert!(!fixture.event_loop.publication.publication_gate.is_active());
        fixture.assert_rows(&[(b"a", b"accepted")])?;
        drop(held);
        fixture.drain();
        assert!(!fixture.event_loop.state.manifest_has_file(&input));
        assert_eq!(memory.used(), 0);
        fixture.restart(&[(b"a", b"accepted")])
    })
}

#[test]
fn should_not_rewrite_compaction_intent_when_capture_cannot_fit() -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: the durable OutputDurable intent exists, but no metadata
        // capture can ever fit in the configured one-byte pool.
        let (mut fixture, _, input) = capture_fixture()?;
        fixture.event_loop.publication.metadata_publication_lock = fixture
            .event_loop
            .publication
            .metadata_publication_lock
            .with_phase_memory(ResourceBudget::new(1));
        let plan = fixture.plan(&input, 1, 2);
        fixture.event_loop.launch_compaction(plan)?;
        wait_for_phase_retry(&mut fixture);
        let intent_path = fixture
            .event_loop
            .state
            .db_path
            .join(cntryl_midge_durability::metadata::files::INTENT_LOG);
        let before = std::fs::read(&intent_path)?;
        let phases = fixture.event_loop.state.intent_log.len();

        // Act: repeated intrinsic refusals retry the same accepted publication.
        for _ in 0..3 {
            fixture
                .event_loop
                .publication
                .compaction_publication
                .get_mut()
                .unwrap()
                .retry_phase_in_for_test(Duration::ZERO);
            CompactionCoordinator::retry_pending_publication(&mut fixture.event_loop);
            assert_eq!(std::fs::read(&intent_path)?, before);
            assert_eq!(fixture.event_loop.state.intent_log.len(), phases);
        }

        // Act: the same phase becomes admissible.
        fixture.event_loop.publication.metadata_publication_lock = fixture
            .event_loop
            .publication
            .metadata_publication_lock
            .with_phase_memory(ResourceBudget::new(16 * 1024 * 1024));
        fixture
            .event_loop
            .publication
            .compaction_publication
            .get_mut()
            .unwrap()
            .retry_phase_in_for_test(Duration::ZERO);
        CompactionCoordinator::retry_pending_publication(&mut fixture.event_loop);
        fixture.drain();

        // Assert
        assert!(!fixture.event_loop.state.manifest_has_file(&input));
        fixture.restart(&[(b"a", b"accepted")])
    })
}

#[test]
fn should_finish_compaction_when_capture_admission_outlives_its_caller() -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: actual contention consumes the caller's short allowance.
        let (mut fixture, memory, input) = capture_fixture()?;
        let held = memory.reserve(memory.limit(), "held metadata workspace")?;
        let deadline = OperationDeadline::from_budget(Duration::from_secs(2));
        let caller = fixture
            .event_loop
            .routing
            .router
            .register(91_972, "CompactAll");
        fixture
            .event_loop
            .state
            .pending_compaction_waits
            .insert(91_972, deadline);
        let plan = fixture.plan(&input, 1, 2);
        fixture.event_loop.launch_compaction(plan)?;
        wait_for_capture_retry(&mut fixture);

        // Act: keep progressing until the caller's deadline ends its wait.
        let until = Instant::now() + HANG_LIMIT;
        let answer = loop {
            fixture.progress();
            if let Ok(answer) = caller.try_recv() {
                break answer;
            }
            assert!(Instant::now() < until, "the caller was never answered");
            std::thread::sleep(Duration::from_millis(1));
        };

        // Assert: the source stays live and owned until its replacement is.
        assert!(deadline.is_expired());
        assert!(
            matches!(
                answer,
                crate::runtime::RuntimeResponse::Error {
                    error: MidgeError::Timeout(_),
                    ..
                }
            ),
            "{answer:?}"
        );
        assert!(fixture.event_loop.state.manifest_has_file(&input));
        assert!(fixture
            .event_loop
            .state
            .host_sst_dir()
            .join(&input)
            .exists());
        assert_eq!(fixture.event_loop.actors.compaction_actor.active_count(), 1);
        assert!(!fixture.event_loop.publication.publication_gate.is_active());
        fixture.assert_rows(&[(b"a", b"accepted")])?;
        drop(held);
        fixture.drain();
        assert!(!fixture.event_loop.state.manifest_has_file(&input));
        assert!(!fixture.event_loop.authority.compaction_fence.is_degraded());
        fixture.restart(&[(b"a", b"accepted")])
    })
}

/// Compute one job, whose publication then waits for capture memory.
fn start_waiting_publication(fixture: &mut ConcurrentFixture, input: &str) -> MidgeResult<()> {
    let plan = fixture.plan(input, 1, 2);
    fixture.event_loop.launch_compaction(plan)?;
    wait_for_capture_retry(fixture);
    Ok(())
}

/// Fail the current attempt by its deadline, so it waits for another one.
fn expire_publication_attempt(fixture: &mut ConcurrentFixture) {
    let slot = &mut fixture.event_loop.publication.compaction_publication;
    let retry = &mut slot.get_mut().unwrap().capture_retry;
    retry.as_mut().unwrap().deadline = OperationDeadline::from_budget(Duration::ZERO);
    CompactionCoordinator::retry_pending_publication(&mut fixture.event_loop);
    assert!(fixture
        .event_loop
        .publication
        .compaction_publication
        .get()
        .is_some_and(|pending| pending.waiting_phase().is_some()));
}

/// Start a disjoint job and hold its native worker. This also selects it.
fn start_held_sibling(fixture: &mut ConcurrentFixture, input: &str) -> MidgeResult<HeldComputes> {
    let held_compute = HeldComputes::new();
    let plan = fixture.plan(input, 3, 4);
    fixture.event_loop.launch_compaction(plan)?;
    held_compute.enter();
    assert_eq!(fixture.event_loop.actors.compaction_actor.active_count(), 2);
    Ok(held_compute)
}

#[test]
fn should_keep_both_compute_owners_when_one_capture_retry_expires() -> MidgeResult<()> {
    // Arrange: A waits for capture memory; B owns a disjoint native worker.
    let guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let (mut fixture, memory, first) = capture_fixture()?;
    let second = fixture.file(3, 2, b"z", b"sibling", 2)?;
    fixture.persist()?;
    let held_memory = memory.reserve(memory.limit(), "held metadata workspace")?;
    start_waiting_publication(&mut fixture, &first)?;
    let held_compute = start_held_sibling(&mut fixture, &second)?;

    // Act: expire A's allowance while the facade still selects B.
    expire_publication_attempt(&mut fixture);

    // Assert: A waits for another attempt, and neither job loses its inputs.
    assert_eq!(fixture.event_loop.actors.compaction_actor.active_count(), 2);
    let protected = fixture
        .event_loop
        .actors
        .compaction_actor
        .protected_sst_names();
    for input in [&first, &second] {
        assert!(protected.contains(input), "{input} lost its input guard");
        assert!(fixture
            .event_loop
            .state
            .compaction
            .compacting_ssts
            .contains(input));
        assert!(fixture.event_loop.state.manifest_has_file(input));
    }
    drop(held_memory);
    held_compute.release.send(()).unwrap();
    fixture.drain();
    assert!(!fixture.event_loop.state.manifest_has_file(&first));
    assert!(!fixture.event_loop.state.manifest_has_file(&second));
    drop(held_compute);
    scenario.teardown();
    drop(guard);
    fixture.restart(&[(b"a", b"accepted"), (b"z", b"sibling")])
}

#[test]
fn should_release_only_the_waiting_job_when_shutdown_gives_up_its_publication() -> MidgeResult<()> {
    let guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange: B starts, and is selected, after A began to wait.
    let (mut fixture, memory, first) = capture_fixture()?;
    let second = fixture.file(3, 2, b"z", b"sibling", 2)?;
    fixture.persist()?;
    let held_memory = memory.reserve(memory.limit(), "held metadata workspace")?;
    start_waiting_publication(&mut fixture, &first)?;
    expire_publication_attempt(&mut fixture);
    let held_compute = start_held_sibling(&mut fixture, &second)?;
    fixture.event_loop.shutdown.shutting_down = true;

    // Act
    CompactionCoordinator::abandon_waiting_phase(&mut fixture.event_loop);

    // Assert: the running sibling keeps its inputs until its worker is joined.
    let owned = fixture.event_loop.state.compaction.compacting_ssts.clone();
    assert!(!owned.contains(&first), "{owned:?}");
    assert!(owned.contains(&second), "{owned:?}");
    assert!(!fixture
        .event_loop
        .publication
        .compaction_publication
        .is_active());
    drop(held_memory);
    held_compute.release.send(()).unwrap();
    fixture
        .event_loop
        .actors
        .compaction_actor
        .cancel_and_join_worker(&mut fixture.event_loop.state, None);
    drop(held_compute);
    scenario.teardown();
    drop(guard);
    fixture.restart(&[(b"a", b"accepted"), (b"z", b"sibling")])
}

#[test]
fn should_not_try_a_failed_phase_again_when_this_process_cannot_settle_it() -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: an accepted publication, and one reason at a time to stop.
        let (mut fixture, memory, input) = capture_fixture()?;
        let held = memory.reserve(memory.limit(), "held metadata workspace")?;
        let plan = fixture.plan(&input, 1, 2);
        fixture.event_loop.launch_compaction(plan)?;
        wait_for_capture_retry(&mut fixture);
        let event_loop = &mut fixture.event_loop;
        let outage = MidgeError::Internal("store failure".into());
        let fenced = MidgeError::Fenced("another writer took over".into());
        let phase = CompactionPublishPhase::OutputDurable;
        let kept = |event_loop: &mut EventLoop, error: &MidgeError| {
            CompactionCoordinator::retry_failed_phase(event_loop, phase, error)
        };

        // Act
        let after_fence = kept(event_loop, &fenced);
        event_loop.shutdown.shutting_down = true;
        let during_shutdown = kept(event_loop, &outage);
        event_loop.shutdown.shutting_down = false;
        let healthy = event_loop
            .authority
            .fencing
            .lease_healthy
            .replace(Arc::new(std::sync::atomic::AtomicBool::new(false)));
        let without_lease = kept(event_loop, &outage);
        event_loop.authority.fencing.lease_healthy = healthy;
        event_loop.authority.fencing.writer_epoch += 1;
        let under_another_epoch = kept(event_loop, &outage);
        event_loop.authority.fencing.writer_epoch -= 1;
        let after_an_outage = kept(event_loop, &outage);

        // Assert
        assert!(!after_fence, "the writer lost its authority");
        assert!(!during_shutdown, "no later attempt can run");
        assert!(!without_lease, "the lease is not healthy");
        assert!(!under_another_epoch, "another epoch owns the publication");
        assert!(after_an_outage, "a store failure is tried again");
        drop(held);
        fixture.drain();
        assert!(!fixture.event_loop.state.manifest_has_file(&input));
        fixture.restart(&[(b"a", b"accepted")])
    })
}
