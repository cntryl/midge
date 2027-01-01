use super::*;

const PUBLICATION_HOOK: &str = "slice7::after_compaction_output_durable_before_manifest_publish";

struct HeldPublication {
    entered: crossbeam::channel::Receiver<()>,
    release: crossbeam::channel::Sender<()>,
}

impl HeldPublication {
    fn new() -> Self {
        let (entered, arrived) = crossbeam::channel::bounded(1);
        let (release, resumed) = crossbeam::channel::unbounded();
        let first = std::sync::atomic::AtomicBool::new(true);
        fail::cfg_callback(PUBLICATION_HOOK, move || {
            if first.swap(false, Ordering::AcqRel) {
                entered.send(()).expect("publication reached");
                resumed
                    .recv_timeout(HANG_LIMIT)
                    .expect("publication released");
            }
        })
        .expect("hold actual publication worker");
        Self {
            entered: arrived,
            release,
        }
    }
}

impl Drop for HeldPublication {
    fn drop(&mut self) {
        let _ = self.release.send(());
        fail::remove(PUBLICATION_HOOK);
    }
}

fn wait_for_publication(fixture: &mut ConcurrentFixture, held: &HeldPublication) {
    let deadline = Instant::now() + HANG_LIMIT;
    loop {
        fixture.progress();
        if held.entered.try_recv().is_ok() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "first publisher did not reach hold"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn fixture_with_dirty_family() -> MidgeResult<(ConcurrentFixture, String, u64)> {
    use crate::runtime::event_loop::wal_pipeline::tests::{settle, write};

    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
    let input = fixture.file(1, 1, b"a", b"first", 1)?;
    fixture.persist()?;
    let runtime = &mut fixture.event_loop;
    let committed = runtime.routing.router.register(91_701, "ApplyTransaction");
    runtime.process_one(write(91_701, &[b"z"], true), &crossbeam::channel::never());
    let RuntimeResponse::TransactionApplied { last_sequence, .. } = settle(runtime, &committed)
    else {
        panic!("strict write was not accepted");
    };
    Ok((fixture, input, last_sequence))
}

fn request_flush(runtime: &mut EventLoop) -> crossbeam::channel::Receiver<RuntimeResponse> {
    let flushed = runtime.routing.router.register(91_702, "FlushMemtable");
    // Leave the worker results in their inbox until the test takes a turn.
    runtime.handle_runtime_msg(
        RuntimeMsg::FlushMemtable {
            request_id: 91_702,
            cf_id: 0,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        },
        &crossbeam::channel::never(),
    );
    flushed
}

#[test]
fn should_build_an_awaited_local_flush_while_a_compaction_owns_publication() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let (mut fixture, input, last_sequence) = fixture_with_dirty_family()?;
    let held = HeldPublication::new();
    let plan = fixture.plan(&input, 1, 2);
    fixture.event_loop.launch_compaction(plan)?;
    wait_for_publication(&mut fixture, &held);

    // Act
    let runtime = &mut fixture.event_loop;
    let flushed = request_flush(runtime);
    assert!(
        runtime.actors.flush_actor.is_inflight(),
        "the immutable can build independently"
    );
    let build = runtime
        .pipeline
        .flush_worker_result_rx
        .recv_timeout(HANG_LIMIT)
        .unwrap();
    let id = build.identity().flush_id;
    runtime.handle_flush_worker_result(build);

    // Assert
    assert!(flushed.try_recv().is_err());
    assert!(
        runtime
            .state
            .local_selection()?
            .catalog()
            .family_frontier(0)?
            < last_sequence
    );
    assert!(
        !runtime.flush_can_start_or_resume(0, id),
        "a built output waits for its turn without spinning"
    );
    fixture.assert_rows(&[(b"a", b"first"), (b"z", b"value")])?;
    held.release.send(()).unwrap();
    fixture.drain();
    let deadline = Instant::now() + HANG_LIMIT;
    while flushed.is_empty() {
        fixture.progress();
        assert!(
            Instant::now() < deadline,
            "flush did not resume after compaction"
        );
        std::thread::yield_now();
    }
    assert!(matches!(flushed.try_recv(), Ok(RuntimeResponse::Ok { .. })));
    assert_eq!(
        fixture
            .event_loop
            .state
            .local_selection()?
            .catalog()
            .family_frontier(0)?,
        last_sequence
    );
    drop(held);
    fixture.restart(&[(b"a", b"first"), (b"z", b"value")])?;
    scenario.teardown();
    Ok(())
}

#[test]
fn should_publish_an_awaited_local_build_before_competing_ready_compute() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let (mut fixture, input, sequence) = fixture_with_dirty_family()?;
    let plan = fixture.plan(&input, 1, 2);
    let runtime = &mut fixture.event_loop;
    runtime.launch_compaction(plan)?;
    let flushed = request_flush(runtime);
    let deadline = Instant::now() + HANG_LIMIT;
    while !runtime.actors.compaction_actor.has_ready_compute()
        || runtime.pipeline.flush_worker_result_rx.is_empty()
    {
        assert!(Instant::now() < deadline, "both results should arrive");
        std::thread::sleep(Duration::from_millis(1));
    }

    // Act
    runtime.background_progress(None);

    // Assert
    assert!(runtime.actors.compaction_actor.has_ready_compute());
    assert!(!runtime.publication.compaction_publication.is_active());
    fixture.drain();
    assert!(matches!(flushed.try_recv(), Ok(RuntimeResponse::Ok { .. })));
    let selected = fixture.event_loop.state.local_selection()?;
    assert_eq!(selected.catalog().family_frontier(0)?, sequence);
    assert!(selected.catalog().tables().any(|(level, _)| level == 2));
    fixture.restart(&[(b"a", b"first"), (b"z", b"value")])
}

#[test]
fn should_retain_ready_sibling_compute_while_first_publisher_has_released_local_gate(
) -> MidgeResult<()> {
    // Arrange: two disjoint physical jobs, with only the first publisher held.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
    let first = fixture.file(1, 1, b"a", b"first", 1)?;
    let second = fixture.file(3, 2, b"z", b"second", 2)?;
    fixture.persist()?;
    let held = HeldPublication::new();
    let memory = ResourceBudget::new(1024 * 1024).with_contention_errors();
    fixture.event_loop.publication.capture_memory = memory.clone();
    let workspace = memory.reserve(memory.limit(), "held publication workspace")?;
    let first_plan = fixture.plan(&first, 1, 2);
    fixture.event_loop.launch_compaction(first_plan)?;
    capture_queue_tests::wait_for_capture_retry(&mut fixture);
    let token = fixture
        .event_loop
        .publication
        .compaction_publication
        .get()
        .unwrap()
        .token
        .clone();
    assert!(!fixture.event_loop.publication.publication_gate.is_active());

    // Act: dispatch the sibling's real notification and polling while the
    // sole publication slot is occupied. Its native result must remain ready.
    let second_plan = fixture.plan(&second, 3, 4);
    fixture.event_loop.launch_compaction(second_plan)?;
    let deadline = Instant::now() + HANG_LIMIT;
    while !fixture
        .event_loop
        .actors
        .compaction_actor
        .has_ready_compute()
    {
        fixture.progress();
        assert!(Instant::now() < deadline, "sibling compute did not finish");
        std::thread::sleep(Duration::from_millis(1));
    }
    fixture.progress();

    // Assert: neither the first publication nor sibling input is settled by
    // the other job. Releasing the publisher allows both exact jobs to finish.
    assert_eq!(
        fixture
            .event_loop
            .publication
            .compaction_publication
            .get()
            .unwrap()
            .token,
        token
    );
    assert_eq!(fixture.event_loop.actors.compaction_actor.active_count(), 2);
    assert!(fixture
        .event_loop
        .actors
        .compaction_actor
        .has_ready_compute());
    assert!(fixture
        .event_loop
        .state
        .manifest
        .files
        .iter()
        .any(|file| file.name == first));
    assert!(fixture
        .event_loop
        .state
        .manifest
        .files
        .iter()
        .any(|file| file.name == second));
    fixture.assert_rows(&[(b"a", b"first"), (b"z", b"second")])?;
    drop(workspace);
    wait_for_publication(&mut fixture, &held);
    assert!(fixture
        .event_loop
        .actors
        .compaction_actor
        .has_ready_compute());
    held.release
        .send(())
        .expect("release actual first publisher");
    fixture.drain();
    drop(held);
    fixture.restart(&[(b"a", b"first"), (b"z", b"second")])?;
    scenario.teardown();
    Ok(())
}

#[test]
fn should_seal_for_a_waiting_flush_when_another_batched_sync_is_due() -> MidgeResult<()> {
    use crate::runtime::event_loop::coordination::ManifestPublicationOwner;
    use crate::runtime::event_loop::wal_pipeline::tests::write;

    // Arrange: a flush finishes its build while a batched sync is in flight.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let (mut fixture, _, sequence) = fixture_with_dirty_family()?;
    let runtime = &mut fixture.event_loop;
    let flushed = request_flush(runtime);
    let build = runtime
        .pipeline
        .flush_worker_result_rx
        .recv_timeout(HANG_LIMIT)
        .unwrap();
    let owner = ManifestPublicationOwner::Flush {
        flush_id: build.identity().flush_id,
    };
    let _later = runtime.routing.router.register(91_703, "ApplyTransaction");
    let mut commit = write(91_703, &[b"y"], false);
    if let RuntimeMsg::ApplyTransaction {
        durability_policy, ..
    } = &mut commit
    {
        *durability_policy = Some(cntryl_midge_durability::wal::DurabilityPolicy::Batched);
    }
    runtime.process_one(commit, &crossbeam::channel::never());
    assert!(runtime.start_buffered_sync()?);
    runtime.handle_flush_worker_result(build);
    assert!(!runtime.publication.publication_gate.is_owned_by(&owner));

    // Act: steady commits ask for the next sync as soon as this one ends.
    let started = runtime.start_buffered_sync()?;

    // Assert
    assert!(started);
    assert!(
        runtime.publication.publication_gate.is_owned_by(&owner),
        "the waiting flush goes before another sync"
    );
    let deadline = Instant::now() + HANG_LIMIT;
    while flushed.is_empty() {
        fixture.progress();
        assert!(
            Instant::now() < deadline,
            "the flush did not resume after its seal"
        );
        std::thread::yield_now();
    }
    assert!(matches!(flushed.try_recv(), Ok(RuntimeResponse::Ok { .. })));
    assert!(
        fixture
            .event_loop
            .state
            .local_selection()?
            .catalog()
            .family_frontier(0)?
            >= sequence
    );
    Ok(())
}
