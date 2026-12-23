//! Real loop-owned compute, publication and recovery with independent jobs.
use super::*;
use crate::runtime::{ResponseRouter, RuntimeConfig, RuntimeMsg, RuntimeState};
use cntryl_midge_core::types::EntryType;
use cntryl_midge_durability::lease::PrimaryLease as _;
use cntryl_midge_table::sst::{FsSstFactoryIo, SstFactory as _};
use std::sync::atomic::Ordering;
use std::time::Instant;
mod capture_queue_tests;
mod moves_tests;
mod publication_queue_tests;

/// Only ends a test that hangs. A slow machine does not reach it.
const HANG_LIMIT: Duration = Duration::from_mins(2);

struct ConcurrentFixture {
    event_loop: EventLoop,
    workers: crossbeam::channel::Receiver<RuntimeMsg>,
    requests: crossbeam::channel::Receiver<RuntimeMsg>,
    guard: cntryl_midge_durability::lease::LeaseGuard,
    lease: Arc<cntryl_midge_durability::lease::FileSystemLease>,
    directory: tempfile::TempDir,
}

impl ConcurrentFixture {
    fn new(memory: usize, debt: bool) -> MidgeResult<Self> {
        let directory = tempfile::tempdir()?;
        let fs = cntryl_midge_core::io::real::test_root(directory.path());
        cntryl_midge_durability::metadata::ensure_or_create_format_marker(&fs, directory.path())?;
        cntryl_midge_durability::metadata::ManifestPersistence::save_with_fs(
            &fs,
            &cntryl_midge_durability::metadata::Manifest::default(),
        )
        .map_err(MidgeError::Internal)?;
        let lease = Arc::new(cntryl_midge_durability::lease::FileSystemLease::new(
            directory.path(),
            false,
        )?);
        let guard = Arc::clone(&lease).try_acquire()?;
        let state = RuntimeState::new_in_epoch(directory.path(), false, lease.epoch());
        let (completed, workers) = crossbeam::channel::unbounded();
        let config = RuntimeConfig {
            compaction_concurrency: 2,
            flush_concurrency: 2,
            compaction_memory_limit: memory,
            background_compaction: debt,
            writer_epoch: lease.epoch(),
            leader_store: lease.get_leader_store(),
            leader_holder_id: Some(lease.holder_id()),
            lease_validity: Some(lease.lease_validity()),
            ..RuntimeConfig::default()
        };
        let mut event_loop = EventLoop::new(
            state,
            false,
            Arc::new(ResponseRouter::new()),
            config,
            crate::runtime::event_loop::FlushWorkerMode::Background(completed),
        )?;
        let factory = Arc::new(FsSstFactoryIo::new(
            cntryl_midge_core::io::subdirectory(Arc::clone(&event_loop.state.fs), "sst"),
            64 * 1024,
        ));
        let mut config = crate::compaction::LeveledCompactionConfig::default();
        if debt {
            config.l1_target_size = 1;
            config.level_multiplier = 1;
        }
        let mut actor = crate::runtime::actors::CompactionActor::new_with_config(factory, config);
        // These fixtures exercise physical compute rather than a legal
        // metadata-only move of their tiny disjoint immutable sources.
        actor.set_execution_limits(128, memory);
        actor.configure_concurrency(2)?;
        actor.configure_work_target(None);
        event_loop.actors.compaction_actor = actor;
        Ok(Self {
            event_loop,
            workers,
            requests: crossbeam::channel::never(),
            guard,
            lease,
            directory,
        })
    }

    fn file(
        &mut self,
        level: u32,
        generation: u64,
        key: &[u8],
        value: &[u8],
        sequence: u64,
    ) -> MidgeResult<String> {
        let name = cntryl_midge_core::cloud_layout::file_name(0, level, generation);
        let factory = FsSstFactoryIo::new(
            cntryl_midge_core::io::subdirectory(Arc::clone(&self.event_loop.state.fs), "sst"),
            64 * 1024,
        )
        .with_compression_policy(cntryl_midge_core::codec::CompressionPolicy::Fixed(
            cntryl_midge_core::codec::CompressionAlgo::None,
        ));
        let mut writer = factory.create()?;
        writer.add_sorted_with_meta(key, Some(value), sequence, EntryType::Put, None)?;
        let finalized = writer
            .finish_to_path_with_summary(std::path::Path::new(&name))?
            .unwrap();
        let summary = finalized.summary.unwrap();
        self.event_loop.state.manifest.test_mut().files.push(
            cntryl_midge_durability::metadata::FileMeta {
                name: name.clone(),
                level,
                cf_id: 0,
                sst_seq: generation,
                size_bytes: finalized.size_bytes,
                content_crc32c: Some(finalized.content_crc32c),
                smallest_key: Some(summary.smallest_key),
                largest_key: Some(summary.largest_key),
                smallest_seq: Some(summary.smallest_seq),
                largest_seq: Some(summary.largest_seq),
                key_bounds_complete: true,
                ..Default::default()
            },
        );
        Ok(name)
    }

    fn persist(&mut self) -> MidgeResult<()> {
        let sequence = self
            .event_loop
            .state
            .manifest
            .files
            .iter()
            .filter_map(|file| file.largest_seq)
            .max()
            .unwrap_or(0);
        let mut value = serde_json::to_value(&*self.event_loop.state.manifest).unwrap();
        value["flushed_through"][0]["through_sequence"] = sequence.into();
        *self.event_loop.state.manifest.test_mut() = serde_json::from_value(value).unwrap();
        self.event_loop.state.sequence = sequence;
        self.event_loop.state.applied_sequence = sequence;
        cntryl_midge_durability::metadata::ManifestPersistence::save_with_fs(
            &self.event_loop.state.fs,
            &self.event_loop.state.manifest,
        )
        .map_err(MidgeError::Internal)?;
        self.event_loop.publish_snapshot();
        Ok(())
    }

    fn plan(&self, name: &str, source: u32, target: u32) -> crate::compaction::CompactionPlan {
        let cf_id = self
            .event_loop
            .state
            .manifest
            .files
            .iter()
            .find(|file| file.name == name)
            .expect("fixture source metadata")
            .cf_id;
        let mut plan = crate::compaction::CompactionPlan::new(cf_id, source, target);
        plan.input_files.push(name.into());
        plan.source_files.push(name.into());
        plan
    }

    fn assert_rows(&mut self, rows: &[(&[u8], &[u8])]) -> MidgeResult<()> {
        let snapshot = self
            .event_loop
            .create_read_snapshot(0)
            .expect("default family snapshot");
        let sequence = self.event_loop.state.applied_sequence;
        for &(key, value) in rows {
            assert_eq!(snapshot.get(key, sequence)?.as_deref(), Some(value));
        }
        let mut expected: Vec<_> = rows
            .iter()
            .map(|(key, value)| (key.to_vec(), value.to_vec()))
            .collect();
        expected.sort_unstable();
        assert_eq!(snapshot.range_scan(b"", b"", sequence)?, expected);
        Ok(())
    }

    fn sst_files(&self) -> MidgeResult<std::collections::BTreeSet<String>> {
        let mut names = std::collections::BTreeSet::new();
        for entry in std::fs::read_dir(self.directory.path().join("sst"))? {
            names.insert(entry?.file_name().to_string_lossy().into_owned());
        }
        Ok(names)
    }

    fn progress(&mut self) {
        self.event_loop
            .run_turn_for_test(&self.workers, &self.requests);
    }

    fn next_compute(&mut self, held: &HeldComputes) -> std::thread::ThreadId {
        let deadline = Instant::now() + HANG_LIMIT;
        loop {
            self.progress();
            if let Ok(worker) = held.entered.try_recv() {
                return worker;
            }
            assert!(
                Instant::now() < deadline,
                "eligible debt must start promptly"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn drain(&mut self) {
        let deadline = Instant::now() + HANG_LIMIT;
        while self.event_loop.actors.compaction_actor.active_count() > 0
            || self
                .event_loop
                .publication
                .compaction_publication
                .is_active()
        {
            assert!(
                Instant::now() < deadline,
                "all accepted compute/publication owners must settle"
            );
            self.progress();
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn restart(self, rows: &[(&[u8], &[u8])]) -> MidgeResult<()> {
        let Self {
            event_loop,
            guard,
            lease,
            directory,
            ..
        } = self;
        drop(event_loop);
        guard.release();
        lease.release()?;
        let mut reopened = crate::Engine::open(
            crate::OpenOptions::local(directory.path())
                .background_compaction(false)
                .compaction_concurrency(2)
                .build()?,
        )?;
        let cf = reopened.get_column_family("default").unwrap();
        let transaction = reopened.begin_tx(cf.id(), crate::TransactionMode::ReadOnly)?;
        for &(key, value) in rows {
            assert_eq!(transaction.get(key)?.as_deref(), Some(value));
        }
        let scanned = transaction.scan(&crate::Query::new())?.try_collect()?;
        let mut expected: Vec<_> = rows
            .iter()
            .map(|(key, value)| (key.to_vec(), value.to_vec()))
            .collect();
        expected.sort_unstable();
        assert_eq!(
            scanned
                .into_iter()
                .map(|(key, value)| (key.to_vec(), value.to_vec()))
                .collect::<Vec<_>>(),
            expected
        );
        drop(transaction);
        reopened.shutdown(HANG_LIMIT)?;
        Ok(())
    }
}

fn cursor_fixture() -> MidgeResult<ConcurrentFixture> {
    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
    let factory = Arc::new(FsSstFactoryIo::new(
        cntryl_midge_core::io::subdirectory(Arc::clone(&fixture.event_loop.state.fs), "sst"),
        64 * 1024,
    ));
    let config = crate::compaction::LeveledCompactionConfig {
        l1_target_size: 1,
        level_multiplier: 1_000_000,
        ..Default::default()
    };
    let mut actor = crate::runtime::actors::CompactionActor::new_with_config(factory, config);
    actor.set_execution_limits(128, 16 * 1024 * 1024);
    actor.configure_concurrency(2)?;
    fixture.event_loop.actors.compaction_actor = actor;
    Ok(fixture)
}

#[test]
fn should_advance_inner_compaction_across_key_space_when_lower_keys_are_reintroduced(
) -> MidgeResult<()> {
    // Arrange: five real, disjoint L1 sources exceed the one-byte target.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut fixture = cursor_fixture()?;
    for (generation, key) in [(1, b"b"), (2, b"c"), (3, b"d"), (4, b"e"), (5, b"f")] {
        fixture.file(1, generation, key, b"value", generation)?;
    }
    fixture.persist()?;
    let first = fixture
        .event_loop
        .actors
        .compaction_actor
        .check_manual_compaction(&fixture.event_loop.state)?
        .unwrap();
    assert_eq!(first.source_files.len(), 4);
    fixture.event_loop.launch_compaction(first)?;
    fixture.drain();
    let new_low = fixture.file(1, 6, b"a", b"new", 6)?;
    fixture.persist()?;

    // Act: reintroducing a low range must not repeatedly preempt the cold tail.
    let next = fixture
        .event_loop
        .actors
        .compaction_actor
        .check_manual_compaction(&fixture.event_loop.state)?
        .unwrap();

    // Assert
    assert!(
        next.source_files
            .iter()
            .any(|name| name == &cntryl_midge_core::cloud_layout::file_name(0, 1, 5)),
        "cold tail was not selected: {:?}",
        next.source_files
    );
    assert!(
        !next.source_files.contains(&new_low),
        "cursor wrapped before selecting the cold tail"
    );
    let budget = fixture
        .event_loop
        .actors
        .compaction_actor
        .shared_memory_budget();
    let retained_before = fixture
        .event_loop
        .actors
        .compaction_actor
        .cursor_memory_usage();
    assert!(retained_before > 0);
    fixture.event_loop.launch_compaction(next)?;
    fixture.drain();
    assert_eq!(
        fixture
            .event_loop
            .actors
            .compaction_actor
            .cursor_memory_usage(),
        retained_before,
        "replacing a cursor must release its previous charge"
    );
    let wrapped = fixture
        .event_loop
        .actors
        .compaction_actor
        .check_manual_compaction(&fixture.event_loop.state)?
        .unwrap();
    assert!(
        wrapped.source_files.contains(&new_low),
        "cursor did not wrap to the new low range"
    );
    fixture.restart(&[
        (b"a", b"new"),
        (b"b", b"value"),
        (b"c", b"value"),
        (b"d", b"value"),
        (b"e", b"value"),
        (b"f", b"value"),
    ])?;
    assert_eq!(
        budget.used(),
        0,
        "dropping the actor must release its cursor charge"
    );
    Ok(())
}

#[test]
fn should_keep_compaction_retryable_when_cursor_admission_exceeds_memory_budget() -> MidgeResult<()>
{
    // Arrange: the file is real and eligible, but the cursor cannot be charged.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut fixture = ConcurrentFixture::new(64, false)?;
    let factory = Arc::new(FsSstFactoryIo::new(
        cntryl_midge_core::io::subdirectory(Arc::clone(&fixture.event_loop.state.fs), "sst"),
        64 * 1024,
    ));
    let config = crate::compaction::LeveledCompactionConfig {
        l1_target_size: 1,
        ..Default::default()
    };
    let mut actor = crate::runtime::actors::CompactionActor::new_with_config(factory, config);
    actor.set_execution_limits(128, 64);
    fixture.event_loop.actors.compaction_actor = actor;
    let source = fixture.file(1, 1, b"a", b"value", 1)?;
    fixture.persist()?;
    let first = fixture
        .event_loop
        .actors
        .compaction_actor
        .check_manual_compaction(&fixture.event_loop.state)?
        .unwrap();

    // Act
    let result = fixture.event_loop.launch_compaction(first);

    // Assert: failed admission retains both authority and the prior cursor.
    assert!(
        matches!(result, Err(MidgeError::ResourceLimit(message)) if message.contains("compaction selection cursor"))
    );
    assert_eq!(fixture.event_loop.actors.compaction_actor.active_count(), 0);
    let retry = fixture
        .event_loop
        .actors
        .compaction_actor
        .check_manual_compaction(&fixture.event_loop.state)?
        .unwrap();
    assert_eq!(retry.source_files, vec![source]);
    fixture.assert_rows(&[(b"a", b"value")])?;
    fixture.restart(&[(b"a", b"value")])?;
    Ok(())
}

#[test]
fn should_preserve_l0_level_order_when_an_overlapping_job_is_owned() -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange: hot newer overlapping L0 files cannot pass the cold oldest
    // file; an unrelated level can still compute while that L0 owner is held.
    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
    for sequence in 1..=6 {
        let value = format!("value-{sequence}");
        fixture.file(0, sequence, b"a", value.as_bytes(), sequence)?;
    }
    let independent = fixture.file(3, 7, b"z", b"other", 6)?;
    for file in &fixture.event_loop.state.manifest.files {
        if file.level == 0 && file.sst_seq >= 4 {
            file.read_count.store(100, Ordering::Relaxed);
        }
    }
    fixture.persist()?;
    let plan = fixture
        .event_loop
        .actors
        .compaction_actor
        .check_manual_compaction(&fixture.event_loop.state)?
        .expect("L0 plan");
    let selected: std::collections::HashSet<_> = plan.source_files.iter().cloned().collect();
    let l0: Vec<_> = fixture
        .event_loop
        .state
        .manifest
        .files
        .iter()
        .filter(|file| file.level == 0)
        .collect();
    assert!(selected.contains(&cntryl_midge_core::cloud_layout::file_name(0, 0, 1)));
    for older in l0.iter().filter(|file| !selected.contains(&file.name)) {
        for newer in l0.iter().filter(|file| selected.contains(&file.name)) {
            assert!(
                older.sst_seq > newer.sst_seq,
                "an older overlapping source must never remain above newer promoted data"
            );
        }
    }
    let competing = l0
        .iter()
        .find(|file| !selected.contains(&file.name))
        .map_or_else(|| plan.source_files[0].clone(), |file| file.name.clone());
    let competing_plan = fixture.plan(&competing, 0, 1);
    assert!(
        plan.input_files
            .iter()
            .all(|input| !competing_plan.input_files.contains(input)),
        "the competing L0 request must use a distinct input identity"
    );
    let held = HeldComputes::new();
    // Act
    fixture.event_loop.launch_compaction(plan)?;
    held.enter();
    assert!(matches!(
        fixture.event_loop.launch_compaction(competing_plan),
        Err(MidgeError::Busy(_))
    ));
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&independent, 3, 4))?;
    held.enter();
    held.release.send(()).unwrap();
    held.release.send(()).unwrap();
    fixture.drain();
    // Assert: independent publication keeps the newest L0 version observable.
    fail::remove("midge::compaction::before_compute");
    drop(held);
    fixture.restart(&[(b"a", b"value-6"), (b"z", b"other")])?;
    scenario.teardown();
    Ok(())
}

#[test]
fn should_reuse_free_compute_slot_immediately_when_publication_leaves_level_debt() -> MidgeResult<()>
{
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange: both worker slots are occupied; either completed output remains
    // above its one-byte target, independently of a new flush or timer tick.
    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, true)?;
    let first = fixture.file(1, 1, b"a", b"first", 1)?;
    let second = fixture.file(3, 2, b"z", b"second", 2)?;
    fixture.persist()?;
    let held = HeldComputes::new();
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&first, 1, 2))?;
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&second, 3, 4))?;
    let workers = [held.enter(), held.enter()];
    let initial_file_levels: std::collections::HashMap<_, _> = fixture
        .event_loop
        .state
        .manifest
        .files
        .iter()
        .map(|file| (file.name.clone(), file.level))
        .collect();
    // Act: one owner completes while the other remains physically held.
    held.release.send(()).unwrap();
    let replacement = fixture.next_compute(&held);
    // Assert: a reused fixed worker starts existing debt within five seconds;
    // the periodic idle timer is thirty seconds and no write or flush occurs.
    assert!(workers.contains(&replacement));
    let state = &fixture.event_loop.state;
    let next_job_uses_published_output = state.compaction.compacting_ssts.iter().any(|active| {
        state.manifest.files.iter().any(|file| {
            file.name == *active
                && matches!(file.level, 2 | 4)
                && initial_file_levels
                    .get(active)
                    .is_none_or(|initial_level| *initial_level != file.level)
        })
    });
    assert!(
        next_job_uses_published_output,
        "the next job must consume the just-published over-target output"
    );
    assert_eq!(fixture.event_loop.actors.compaction_actor.active_count(), 2);
    fixture.event_loop.state.set_compaction_enabled(false);
    held.release.send(()).unwrap();
    held.release.send(()).unwrap();
    fixture.drain();
    fail::remove("midge::compaction::before_compute");
    drop(held);
    fixture.restart(&[(b"a", b"first"), (b"z", b"second")])?;
    scenario.teardown();
    Ok(())
}

#[test]
fn should_keep_compact_all_waiting_for_an_existing_background_compaction() -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange: hold a real compaction worker after it becomes active, then
    // issue CompactAll while the actor cannot schedule another plan.
    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
    let source = fixture.file(1, 1, b"a", b"value", 1)?;
    fixture.persist()?;
    let held = HeldComputes::new();
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&source, 1, 2))?;
    held.enter();
    fixture.event_loop.routing.runtime_response_timeout = Duration::from_secs(10);
    let request_id = 91_713;
    let response = fixture.event_loop.routing.router.register_at_for_test(
        request_id,
        "CompactAll",
        Instant::now(),
    );

    // Act: CompactAll must retain its waiter while the existing compute is held.
    CompactionCoordinator::compact_all(&mut fixture.event_loop, request_id);

    // Assert: it cannot acknowledge quiescence before the active compute settles.
    assert!(response.try_recv().is_err());
    assert!(fixture
        .event_loop
        .state
        .pending_compaction_waits
        .contains_key(&request_id));
    assert_eq!(
        fixture
            .event_loop
            .state
            .active_compactions
            .load(Ordering::Acquire),
        1
    );

    held.release.send(()).unwrap();
    fixture.drain();
    let result = response.recv_timeout(HANG_LIMIT).unwrap();
    assert!(matches!(result, RuntimeResponse::Ok { request_id: id } if id == request_id));
    assert!(fixture.event_loop.state.pending_compaction_waits.is_empty());

    fail::remove("midge::compaction::before_compute");
    drop(held);
    scenario.teardown();
    Ok(())
}

#[test]
fn should_keep_compact_all_waiting_when_its_publication_has_only_released_the_gate(
) -> MidgeResult<()> {
    // Arrange: the new manifest is installed, so the compute slot is free, and
    // the last publication phase is out with the publisher, so the gate is too.
    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
    fixture.file(0, 1, b"key", b"old", 1)?;
    fixture.file(0, 2, b"key", b"new", 2)?;
    fixture.persist()?;
    let event_loop = &mut fixture.event_loop;
    event_loop.routing.runtime_response_timeout = HANG_LIMIT;
    let request_id = 91_714;
    let response =
        event_loop
            .routing
            .router
            .register_at_for_test(request_id, "CompactAll", Instant::now());
    CompactionCoordinator::compact_all(event_loop, request_id);
    let deadline = Instant::now() + HANG_LIMIT;
    while event_loop
        .publication
        .compaction_publication
        .get()
        .is_none_or(|pending| pending.expected_phase != CompactionPublishPhase::IntentCleared)
    {
        assert!(Instant::now() < deadline, "the last phase must start");
        event_loop.reap_compaction_compute_results();
        let phase = event_loop
            .publication
            .compaction_publish_result_rx
            .try_recv();
        if let Ok(completion) = phase {
            CompactionCoordinator::handle_publication_completion(event_loop, completion);
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(!event_loop.compaction_compute_owned());
    assert!(!event_loop.publication.publication_gate.is_active());

    // Act
    CompactionCoordinator::resume_manual_compaction_if_ready(event_loop);
    let early = response.try_recv();
    fixture.drain();

    // Assert
    assert!(early.is_err(), "answered before it was settled: {early:?}");
    let result = response.recv_timeout(HANG_LIMIT).unwrap();
    assert!(matches!(result, RuntimeResponse::Ok { request_id: id } if id == request_id));
    fixture.assert_rows(&[(b"key", b"new")])
}

#[test]
fn should_reject_conflicting_reserved_span_while_an_independent_job_publishes() -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange: the first job owns both source a and its overlapping target.
    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
    let source = fixture.file(1, 1, b"a", b"current", 2)?;
    let target = fixture.file(2, 2, b"a", b"older", 1)?;
    let independent = fixture.file(3, 3, b"z", b"other", 2)?;
    fixture.persist()?;
    let mut first = fixture.plan(&source, 1, 2);
    first.input_files.push(target.clone());
    first.target_files.push(target.clone());
    let held = HeldComputes::new();
    fixture.event_loop.launch_compaction(first)?;
    held.enter();
    // Act: the second request would rewrite the captured target identity.
    let conflict = fixture
        .event_loop
        .launch_compaction(fixture.plan(&target, 2, 3));
    assert!(matches!(conflict, Err(MidgeError::Busy(_))));
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&independent, 3, 4))?;
    held.enter();
    held.release.send(()).unwrap();
    held.release.send(()).unwrap();
    fixture.drain();
    // Assert: rejected work did not change the newer visible version; both
    // admitted owners survive publication and actual disk restart.
    assert_eq!(fixture.event_loop.actors.compaction_actor.active_count(), 0);
    fail::remove("midge::compaction::before_compute");
    drop(held);
    fixture.restart(&[(b"a", b"current"), (b"z", b"other")])?;
    scenario.teardown();
    Ok(())
}

#[test]
fn should_admit_large_rewrite_when_a_sibling_uses_little_shared_memory() -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange: the large job needs more than half the pool, but can share
    // it with the second job's much smaller working set.
    let mut fixture = ConcurrentFixture::new(1024 * 1024, false)?;
    let value = vec![7; 256 * 1024];
    let large = fixture.file(1, 1, b"a", &value, 1)?;
    let small = fixture.file(3, 2, b"z", b"small", 2)?;
    fixture.persist()?;
    let held = HeldComputes::new();
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&large, 1, 2))?;
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&small, 3, 4))?;
    held.enter();
    held.enter();

    // Act
    held.release.send(()).unwrap();
    held.release.send(()).unwrap();
    fixture.drain();

    // Assert
    let files = &fixture.event_loop.state.manifest.files;
    assert!(files
        .iter()
        .all(|file| file.name != large && file.name != small));
    let (_, peak) = fixture
        .event_loop
        .actors
        .compaction_actor
        .shared_memory_usage();
    assert!((512 * 1024..=1024 * 1024).contains(&peak));
    fail::remove("midge::compaction::before_compute");
    drop(held);
    fixture.restart(&[(b"a", &value), (b"z", b"small")])?;
    scenario.teardown();
    Ok(())
}

#[test]
fn should_retain_oversized_input_while_sibling_job_uses_the_shared_memory_pool() -> MidgeResult<()>
{
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange: merging this entry exceeds the entire 512KiB pool. The
    // sibling uses a small working set and remains independently admissible.
    let mut fixture = ConcurrentFixture::new(512 * 1024, false)?;
    let large_value = vec![7; 256 * 1024];
    let oversized = fixture.file(1, 1, b"a", &large_value, 1)?;
    let small = fixture.file(3, 2, b"z", b"small", 2)?;
    fixture.persist()?;
    let held = HeldComputes::new();
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&oversized, 1, 2))?;
    fixture
        .event_loop
        .launch_compaction(fixture.plan(&small, 3, 4))?;
    held.enter();
    held.enter();
    // Act
    held.release.send(()).unwrap();
    held.release.send(()).unwrap();
    fixture.drain();
    // Assert: no failed input is retired, the unrelated job commits, and the
    // authoritative shared ledger has no leaked or over-limit reservations.
    let files = &fixture.event_loop.state.manifest.files;
    assert!(files.iter().any(|file| file.name == oversized));
    assert!(!files.iter().any(|file| file.name == small));
    let (used, peak) = fixture
        .event_loop
        .actors
        .compaction_actor
        .shared_memory_usage();
    let budget = fixture
        .event_loop
        .actors
        .compaction_actor
        .shared_memory_budget();
    assert_eq!(
        used,
        fixture
            .event_loop
            .actors
            .compaction_actor
            .cursor_memory_usage(),
        "all remaining reservations belong to retained scheduling cursors"
    );
    assert!(peak > 0 && peak <= 512 * 1024);
    fail::remove("midge::compaction::before_compute");
    drop(held);
    fixture.restart(&[(b"a", &large_value), (b"z", b"small")])?;
    assert_eq!(
        budget.used(),
        0,
        "dropping the actor must release retained cursors"
    );
    scenario.teardown();
    Ok(())
}

struct HeldComputes {
    entered: crossbeam::channel::Receiver<std::thread::ThreadId>,
    release: crossbeam::channel::Sender<()>,
}
impl HeldComputes {
    fn new() -> Self {
        let (entered_tx, entered) = crossbeam::channel::bounded(64);
        let (release, release_rx) = crossbeam::channel::bounded(64);
        fail::cfg_callback("midge::compaction::before_compute", move || {
            entered_tx.send(std::thread::current().id()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
        Self { entered, release }
    }
    fn enter(&self) -> std::thread::ThreadId {
        self.entered
            .recv_timeout(HANG_LIMIT)
            .expect("compute worker entered")
    }
}
impl Drop for HeldComputes {
    fn drop(&mut self) {
        for _ in 0..64 {
            let _ = self.release.try_send(());
        }
    }
}

#[test]
fn should_recover_published_disjoint_jobs_when_both_compute_workers_are_held() -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange
    let mut fixture = ConcurrentFixture::new(16 * 1024 * 1024, false)?;
    let first = fixture.file(1, 1, b"a", b"first", 1)?;
    let second = fixture.file(3, 2, b"z", b"second", 2)?;
    fixture.persist()?;
    let held = HeldComputes::new();
    // Act: both real workers must enter before either receives a release.
    let first_plan = fixture.plan(&first, 1, 2);
    let second_plan = fixture.plan(&second, 3, 4);
    fixture.event_loop.launch_compaction(first_plan)?;
    fixture.event_loop.launch_compaction(second_plan)?;
    assert_ne!(held.enter(), held.enter());
    assert_eq!(
        fixture
            .event_loop
            .state
            .active_compactions
            .load(Ordering::Acquire),
        2
    );
    assert_eq!(
        fixture
            .event_loop
            .actors
            .compaction_actor
            .protected_output_generations()
            .len(),
        2
    );
    held.release.send(()).unwrap();
    held.release.send(()).unwrap();
    fixture.drain();
    // Assert: independent compute still uses current serialized publication.
    assert!(!fixture
        .event_loop
        .state
        .manifest
        .files
        .iter()
        .any(|file| file.name == first || file.name == second));
    assert_eq!(
        fixture
            .event_loop
            .state
            .manifest
            .files
            .iter()
            .map(|file| file.level)
            .collect::<std::collections::BTreeSet<_>>(),
        [2, 4].into_iter().collect()
    );
    fail::remove("midge::compaction::before_compute");
    drop(held);
    fixture.restart(&[(b"a", b"first"), (b"z", b"second")])?;
    scenario.teardown();
    Ok(())
}
