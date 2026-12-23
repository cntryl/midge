use super::*;
use crate::runtime::event_loop::tests::{
    create_test_cloud_event_loop, create_test_cloud_event_loop_with_store_factory,
};
use cntryl_midge_core::common::{MidgeResult, OperationDeadline};
use cntryl_midge_durability::lease::CloudMetadataHead;
use cntryl_midge_storage::cloud::BlockingCloud;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

#[test]
fn should_reclaim_bounded_backlog_on_idle_turns_without_new_metadata_writes() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: twenty-five standalone snapshots exceed a single GC pass.
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    for sequence in 1..=25 {
        cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::save_with_fs(
            &event_loop.state.fs,
            &[
                cntryl_midge_durability::metadata::intent::IntentLogEntry::CloudUploadComplete {
                    resource: format!("{sequence}:{}", "x".repeat(32 * 1024)),
                    seqno: sequence,
                },
            ],
        )
        .map_err(cntryl_midge_core::common::MidgeError::Internal)?;
        event_loop.mirror_metadata_to_authoritative_cloud()?;
    }
    // Settle the independent first-use name prewarm before freezing the idle
    // authority. This is a genuine metadata edit, rather than retention work.
    event_loop.prefetch_flush_sst_names_if_due();
    // Inject a short interval in both owners; do not reset the collector's
    // cooldown or cursor. Every following attempt is scheduled by idle time.
    let interval = Duration::from_millis(5);
    event_loop
        .publication
        .metadata_publication_lock
        .lock()
        .retention
        .interval = interval;
    let pipeline = &mut event_loop.actors.cloud_coordinator.metadata_mirror;
    pipeline.retention_interval = interval;
    pipeline.retention_due = Instant::now() + interval;
    event_loop.pipeline.inline_flush_worker = false;
    let cloud = event_loop
        .actors
        .cloud_coordinator
        .cloud_metadata_storage
        .clone()
        .unwrap();
    // The test's own reads carry no wall-clock budget; a stranded backlog is
    // detected by the bounded pass count below, which scheduler load cannot
    // shorten.
    let deadline = OperationDeadline::unbounded();
    let selected_before = event_loop
        .authority
        .fencing
        .leader_store
        .as_ref()
        .unwrap()
        .read_committed_metadata(deadline.remaining())?;

    // Act: only production background progress and its actual idle wakeups run.
    // Twenty-five snapshots need a handful of bounded passes; far more idle
    // turns than that without convergence means retention stranded the backlog.
    for _ in 0..1_000 {
        event_loop.background_progress(None);
        let keys = BlockingCloud::new(&cloud, &deadline).list("manifest/")?;
        if keys.len() <= 4 {
            break;
        }
        let wait = event_loop
            .idle_progress_timeout()
            .expect("retention has an idle wakeup");
        std::thread::sleep(wait.min(interval));
    }
    assert!(
        BlockingCloud::new(&cloud, &deadline)
            .list("manifest/")?
            .len()
            <= 4,
        "idle metadata retention stranded its backlog"
    );
    event_loop.drain_metadata_mirror_within(&deadline)?;

    // Assert: multiple bounded passes completed, and selected recovery bytes
    // remain readable after every process-local delete request has disappeared.
    let deleted = event_loop
        .publication
        .metadata_publication_lock
        .lock()
        .retention
        .totals
        .deleted;
    assert!(deleted >= 21);
    let store = event_loop.authority.fencing.leader_store.as_ref().unwrap();
    let CloudMetadataHead::Committed(generation) =
        store.read_committed_metadata(deadline.remaining())?
    else {
        panic!("selected history remains committed")
    };
    assert_eq!(
        CloudMetadataHead::Committed(generation.clone()),
        selected_before,
        "idle cleanup must not publish new manifest versions"
    );
    crate::runtime::hybrid_persistence::read_committed_metadata_bodies_within(
        &cloud,
        &generation,
        &deadline,
    )?;
    Ok(())
}

/// Provider whose writes fail while `down`; reads and deletes still work.
struct FailingWrites {
    inner: Arc<cntryl_midge_storage::filesystem::FileSystem>,
    down: Arc<AtomicBool>,
    refused: Arc<AtomicUsize>,
}

impl cntryl_midge_storage::StorageBackend for FailingWrites {
    cntryl_midge_storage::forward_storage_backend!(inner;
        submit_range_read_request,
        submit_range_head_request,
        submit_metadata_read_request,
        submit_head_request,
        submit_delete_request,
    );

    fn submit_write_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        data: Vec<u8>,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        if self.down.load(Ordering::Acquire) {
            self.refused.fetch_add(1, Ordering::AcqRel);
            let _ = callback.send(cntryl_midge_storage::StorageEvent::WriteComplete {
                key: request.key,
                result: cntryl_midge_storage::StorageOutcome::Err(
                    cntryl_midge_storage::StorageError::io("store is down"),
                ),
            });
            return;
        }
        self.inner.submit_write_request(request, data, callback);
    }
}

impl cntryl_midge_storage::inventory::ObjectInventory for FailingWrites {
    fn keys_page(
        &self,
        prefix: &str,
        page: cntryl_midge_storage::cloud::CloudListPageRequest,
        scope: Option<&cntryl_midge_core::common::DeadlineScope>,
    ) -> MidgeResult<Option<cntryl_midge_storage::cloud::CloudListPage>> {
        self.inner.keys_page(prefix, page, scope)
    }

    fn object_size(
        &self,
        key: &str,
        scope: Option<&cntryl_midge_core::common::DeadlineScope>,
    ) -> MidgeResult<Option<u64>> {
        self.inner.object_size(key, scope)
    }

    fn keys_under(
        &self,
        prefix: &str,
        scope: Option<&cntryl_midge_core::common::DeadlineScope>,
    ) -> MidgeResult<Vec<String>> {
        self.inner.keys_under(prefix, scope)
    }
}

/// An idle engine whose one retired SST waits on a cut that nobody will
/// publish: its publication ran out of time, so the outcome is unknown.
struct AbandonedCut {
    event_loop: EventLoop,
    remote_sst: std::path::PathBuf,
    down: Arc<AtomicBool>,
    refused: Arc<AtomicUsize>,
}

impl AbandonedCut {
    const IDLE_INTERVAL: Duration = Duration::from_millis(5);

    fn new() -> MidgeResult<Self> {
        let down = Arc::new(AtomicBool::new(false));
        let refused = Arc::new(AtomicUsize::new(0));
        let mut event_loop = create_test_cloud_event_loop_with_store_factory(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
            None,
            |inner| {
                Arc::new(FailingWrites {
                    inner,
                    down: Arc::clone(&down),
                    refused: Arc::clone(&refused),
                })
            },
        )?;
        // Two first-use steps publish metadata once: restoring deletions from
        // the manifest, and reserving file names. Settle both, or they would
        // cover the abandoned cut and hide a missing recovery.
        event_loop.background_progress(None);
        let (name, remote_sst) = retire_uploaded_sst(&mut event_loop)?;
        event_loop.prefetch_flush_sst_names_if_due();
        event_loop.mirror_metadata_to_authoritative_cloud()?;
        event_loop.pipeline.inline_flush_worker = false;
        let deadline = OperationDeadline::from_budget(Duration::from_secs(10));
        drop(
            event_loop
                .publication
                .metadata_publication_lock
                .capture_control_cut(
                    &event_loop.state.fs,
                    event_loop.state.writer_epoch,
                    &deadline,
                )?,
        );
        let storage = event_loop.actors.cloud_coordinator.hybrid_storage.clone();
        event_loop
            .actors
            .gc_actor
            .delete_ssts(&mut event_loop.state, &[name], storage);
        let pipeline = &mut event_loop.actors.cloud_coordinator.metadata_mirror;
        pipeline.retention_interval = Self::IDLE_INTERVAL;
        pipeline.retention_due = Instant::now();
        let fixture = Self {
            event_loop,
            remote_sst,
            down,
            refused,
        };
        assert_eq!(fixture.pending_cuts(), 1);
        assert!(fixture.remote_sst.exists());
        Ok(fixture)
    }

    fn pending_cuts(&self) -> usize {
        self.event_loop
            .publication
            .metadata_publication_lock
            .pending_captures()
    }

    /// Run idle turns until `done`. The limit only ends a test that would hang;
    /// a slow machine does not reach it.
    fn idle_until(&mut self, what: &str, done: impl Fn(&Self) -> bool) {
        let limit = Instant::now() + Duration::from_secs(120);
        while !done(self) {
            assert!(
                Instant::now() < limit,
                "idle engine never {what}: {}",
                self.event_loop.actors.gc_actor.describe_pending_deletes()
            );
            self.idle_turn();
        }
    }

    /// One retry of the first-use file-name reservation, run to its end. Only
    /// the wait between two retries is skipped.
    fn retry_name_reservation(&mut self) -> MidgeResult<()> {
        self.event_loop.state.sst_names.reservation_retry.mark_due();
        self.event_loop.background_progress(None);
        self.event_loop
            .drain_metadata_mirror_within(&OperationDeadline::unbounded())
    }

    fn mirrors_started(&self) -> u64 {
        self.event_loop
            .actors
            .cloud_coordinator
            .metadata_mirror
            .next_operation
    }

    /// Only production background progress and its own idle wakeups run.
    fn idle_turn(&mut self) {
        self.event_loop.background_progress(None);
        let wait = self
            .event_loop
            .idle_progress_timeout()
            .expect("an idle engine keeps a wakeup");
        std::thread::sleep(wait.min(Self::IDLE_INTERVAL));
    }
}

/// Retire one SST exactly as a committed compaction does: its object and local
/// file still exist, and the manifest keeps its identity for deletion.
fn retire_uploaded_sst(event_loop: &mut EventLoop) -> MidgeResult<(String, std::path::PathBuf)> {
    use cntryl_midge_durability::metadata::{FileMeta, ManifestEdit, ManifestPersistence};

    let body = b"retired";
    let name = cntryl_midge_core::cloud_layout::file_name(0, 1, 7);
    let state = &mut event_loop.state;
    state.manifest.add_file(FileMeta {
        name: name.clone(),
        level: 1,
        cf_id: 0,
        sst_seq: 7,
        size_bytes: body.len() as u64,
        content_crc32c: Some(crc32c::crc32c(body)),
        ..FileMeta::default()
    });
    ManifestPersistence::save_with_fs(&state.fs, &state.manifest)
        .map_err(cntryl_midge_core::common::MidgeError::Internal)?;
    let edit = ManifestEdit::RemoveSst { name: name.clone() };
    let id = state.manifest_store.append_for(
        cntryl_midge_durability::metadata::accounting::Origin::Administration,
        &edit,
    )?;
    state.manifest.apply_edit(&edit)?;
    state.manifest.note_applied_journal_edit(id);
    let checkpoint = state.manifest_store.save_snapshot(&state.manifest)?;
    state.manifest.adopt_checkpoint(checkpoint);
    let remote = state.db_path.join("cloud_store/sst").join(&name);
    for path in [state.host_sst_dir().join(&name), remote.clone()] {
        std::fs::create_dir_all(path.parent().expect("SST directory"))?;
        std::fs::write(path, body)?;
    }
    Ok((name, remote))
}

#[test]
fn should_delete_retired_files_on_idle_turns_when_a_publication_was_abandoned() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange
    let mut fixture = AbandonedCut::new()?;

    // Act: nothing writes, flushes or compacts.
    fixture.idle_until("deleted the file", |fixture| !fixture.remote_sst.exists());

    // Assert
    assert_eq!(fixture.pending_cuts(), 0);
    Ok(())
}

#[test]
fn should_hold_one_cut_when_idle_recovery_keeps_failing() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange
    let mut fixture = AbandonedCut::new()?;
    fixture.down.store(true, Ordering::Release);

    // Act
    fixture.idle_until("kept trying", |fixture| {
        assert_eq!(fixture.pending_cuts(), 1, "a failed attempt added a cut");
        fixture.refused.load(Ordering::Acquire) >= 10
    });
    let kept_during_outage = fixture.remote_sst.exists();
    fixture.down.store(false, Ordering::Release);
    fixture.idle_until("deleted the file", |fixture| !fixture.remote_sst.exists());

    // Assert
    assert!(kept_during_outage, "an unsettled cut protects its files");
    assert_eq!(fixture.pending_cuts(), 0);
    Ok(())
}

#[test]
fn should_publish_metadata_again_when_an_outage_outlasts_every_cut_slot() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: the store refuses writes while the engine keeps retrying its
    // file-name reservation, more often than there are slots for cuts. Each
    // failure leaves a cut, because the store may have applied it.
    let mut fixture = AbandonedCut::new()?;
    fixture.down.store(true, Ordering::Release);
    let event_loop = &mut fixture.event_loop;
    event_loop.state.sst_names.reserved_through.clear();
    event_loop
        .actors
        .cloud_coordinator
        .metadata_mirror
        .retention_due = Instant::now() + Duration::from_secs(3600);
    let started = fixture.mirrors_started();
    let mut most_pending = 0;
    for _ in 0..80 {
        fixture.retry_name_reservation()?;
        most_pending = most_pending.max(fixture.pending_cuts());
    }
    let attempts = fixture.mirrors_started() - started;
    fixture.down.store(false, Ordering::Release);

    // Act: the store is back.
    fixture.retry_name_reservation()?;

    // Assert
    assert_eq!(attempts, 80, "an attempt was refused before the store");
    // The last failed cut, and the one being captured on top of it.
    assert_eq!(most_pending, 2, "failed attempts kept superseded cuts");
    assert_eq!(
        fixture.pending_cuts(),
        0,
        "the store works, but nothing published"
    );
    Ok(())
}

#[test]
fn should_back_off_when_an_abandoned_cut_cannot_be_published() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: a failed attempt can leave an object behind, so an idle engine
    // must not retry at a fixed short interval for a whole outage.
    let mut fixture = AbandonedCut::new()?;
    fixture.down.store(true, Ordering::Release);
    let interval = Duration::from_secs(30);
    fixture
        .event_loop
        .actors
        .cloud_coordinator
        .metadata_mirror
        .retention_interval = interval;

    // Act
    let mut waits = Vec::new();
    for _ in 0..7 {
        let event_loop = &mut fixture.event_loop;
        event_loop.make_metadata_retention_due_for_test();
        let before = Instant::now();
        event_loop.schedule_metadata_retention_if_due();
        let due = event_loop
            .actors
            .cloud_coordinator
            .metadata_mirror
            .retention_due;
        waits.push((due - Instant::now(), due - before));
        event_loop.drain_metadata_mirror_within(&OperationDeadline::unbounded())?;
    }

    // Assert: each exact delay lies between the two measurements around it.
    let expected = [1, 2, 4, 8, 16, 30, 30].map(Duration::from_secs);
    for ((at_most, at_least), expected) in waits.iter().zip(expected) {
        assert!(
            *at_most <= expected && expected <= *at_least,
            "expected {expected:?} within {waits:?}"
        );
    }
    Ok(())
}

/// Time that moves only when the test says so.
struct ManualClock(std::sync::Mutex<Instant>);

impl crate::runtime::retry_schedule::RetryClock for ManualClock {
    fn now(&self) -> Instant {
        *self.0.lock().unwrap()
    }
}

impl ManualClock {
    fn advance(&self, by: Duration) {
        *self.0.lock().unwrap() += by;
    }
}

impl AbandonedCut {
    /// Drop every reserved name, and pace later reservations by the result.
    fn without_reserved_names(&mut self) -> Arc<ManualClock> {
        let clock = Arc::new(ManualClock(std::sync::Mutex::new(Instant::now())));
        let names = &mut self.event_loop.state.sst_names;
        names.reserved_through.clear();
        names.reservation_retry = crate::runtime::retry_schedule::RetrySchedule::with_clock(
            Duration::from_secs(1),
            clock.clone(),
        );
        clock
    }

    /// One turn with every queued flush due. Returns the publications started.
    fn flush_turn(&mut self) -> MidgeResult<u64> {
        self.flush_turn_with(0, EventLoop::schedule_next_flush_worker)
    }

    fn flush_turn_with(&mut self, cf_id: u32, schedule: fn(&mut EventLoop)) -> MidgeResult<u64> {
        let before = self.mirrors_started();
        self.event_loop.state.make_immutable_flush_retry_due(cf_id);
        schedule(&mut self.event_loop);
        self.event_loop
            .drain_metadata_mirror_within(&OperationDeadline::unbounded())?;
        Ok(self.mirrors_started() - before)
    }

    fn freeze_row(&mut self) -> MidgeResult<()> {
        self.freeze_row_in(0)
    }

    fn freeze_row_in(&mut self, cf_id: u32) -> MidgeResult<()> {
        let state = &mut self.event_loop.state;
        let sequence = state.sequence + 1;
        state.sequence = sequence;
        state.applied_sequence = sequence;
        let family = state.get_cf(cf_id).expect("open family");
        family
            .memtable
            .put_with_seq(b"key".to_vec(), b"value".to_vec(), sequence, None)?;
        self.event_loop.freeze_active_memtable(cf_id)?;
        Ok(())
    }

    fn create_family(&mut self, name: &str) -> MidgeResult<u32> {
        let requests = crossbeam::channel::never();
        let request_id = 93_020;
        let _response = self
            .event_loop
            .routing
            .router
            .register(request_id, "create");
        self.event_loop.process_one(
            crate::runtime::RuntimeMsg::ManifestCreateColumnFamily {
                request_id,
                name: name.into(),
            },
            &requests,
        );
        self.event_loop
            .drain_metadata_mirror_within(&OperationDeadline::unbounded())?;
        let families = &self.event_loop.state.manifest.column_families;
        let family = families.iter().find(|family| family.name == name);
        Ok(family.expect("created family").id)
    }

    fn queued_flush(&self) -> &crate::runtime::state::ImmutableFlush {
        let family = self.event_loop.state.get_cf(0).expect("default family");
        family.immutable_flushes.first().expect("queued flush")
    }

    fn queued_flushes(&self) -> usize {
        let family = self.event_loop.state.get_cf(0).expect("default family");
        family.immutable_flushes.len()
    }
}

#[test]
fn should_back_off_when_idle_name_reservations_keep_failing() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange
    let mut fixture = AbandonedCut::new()?;
    let clock = fixture.without_reserved_names();
    let reserve = |fixture: &mut AbandonedCut| -> MidgeResult<Option<Duration>> {
        // An empty reservation makes the first-use step due again.
        let names = &mut fixture.event_loop.state.sst_names;
        names.reserved_through.clear();
        clock.advance(names.reservation_retry.remaining().unwrap_or_default());
        fixture.event_loop.prefetch_flush_sst_names_if_due();
        fixture
            .event_loop
            .drain_metadata_mirror_within(&OperationDeadline::unbounded())?;
        Ok(fixture
            .event_loop
            .state
            .sst_names
            .reservation_retry
            .remaining())
    };

    // Act: a long outage, a recovery, and another outage.
    fixture.down.store(true, Ordering::Release);
    let mut waits = Vec::new();
    for _ in 0..7 {
        waits.push(reserve(&mut fixture)?);
    }
    fixture.down.store(false, Ordering::Release);
    waits.push(reserve(&mut fixture)?);
    fixture.down.store(true, Ordering::Release);
    waits.push(reserve(&mut fixture)?);

    // Assert
    let expected = [1, 2, 4, 8, 16, 30, 30, 0, 1];
    assert_eq!(
        waits
            .iter()
            .map(|wait| wait.map_or(0, |wait| wait.as_secs()))
            .collect::<Vec<_>>(),
        expected
    );
    Ok(())
}

#[test]
fn should_publish_less_often_when_a_flush_cannot_reserve_its_name() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: a queued flush needs a name, and the store refuses writes.
    let mut fixture = AbandonedCut::new()?;
    let clock = fixture.without_reserved_names();
    fixture.freeze_row()?;
    fixture.down.store(true, Ordering::Release);

    // Act: two minutes in which the flush is due once a second.
    let mut published_at = Vec::new();
    for second in 0..120 {
        for _ in 0..fixture.flush_turn()? {
            published_at.push(second);
        }
        clock.advance(Duration::from_secs(1));
    }
    let retained = fixture.queued_flushes();
    fixture.down.store(false, Ordering::Release);
    let mut waited = 0;
    while fixture.flush_turn()? == 0 {
        waited += 1;
        clock.advance(Duration::from_secs(1));
    }

    // Assert: 1, 2, 4 and 8 seconds apart, then every 10.
    let expected: Vec<_> = [0, 1, 3, 7]
        .into_iter()
        .chain((15..120).step_by(10))
        .collect();
    assert_eq!(published_at, expected);
    assert_eq!(retained, 1, "the flush stays queued");
    assert!(waited < 10, "resumed after {waited} seconds");
    assert!(fixture
        .event_loop
        .state
        .sst_names
        .reserved_through
        .contains_key(&0));
    Ok(())
}

#[test]
fn should_not_space_out_reservations_when_a_caller_waits_for_the_flush() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: the last reservation failed a moment ago.
    let mut fixture = AbandonedCut::new()?;
    let _clock = fixture.without_reserved_names();
    fixture.freeze_row()?;
    fixture.down.store(true, Ordering::Release);
    fixture.flush_turn()?;
    fixture.down.store(false, Ordering::Release);
    let unattended = fixture.flush_turn()?;

    // Act
    fixture
        .event_loop
        .publication
        .flush_barrier_waiters
        .entry(0)
        .or_default()
        .push(crate::runtime::event_loop::flush::FlushBarrierWaiter {
            request_id: 93_014,
            frontier: fixture.event_loop.state.sequence,
        });
    let with_caller = fixture.flush_turn()?;

    // Assert
    assert_eq!((unattended, with_caller), (0, 1));
    Ok(())
}

#[test]
fn should_not_space_out_reservations_when_a_drop_waits_for_the_flush() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: the family's last reservation failed a moment ago.
    let mut fixture = AbandonedCut::new()?;
    let cf_id = fixture.create_family("victim")?;
    let _clock = fixture.without_reserved_names();
    fixture.freeze_row_in(cf_id)?;
    let schedule = EventLoop::schedule_next_flush_worker;
    fixture.down.store(true, Ordering::Release);
    fixture.flush_turn_with(cf_id, schedule)?;
    fixture.down.store(false, Ordering::Release);
    let unattended = fixture.flush_turn_with(cf_id, schedule)?;

    // Act: the drop is held back until the flush is done.
    fixture.event_loop.process_one(
        crate::runtime::RuntimeMsg::ManifestDropColumnFamily {
            request_id: 93_021,
            cf_id,
            discard_unflushed: false,
        },
        &crossbeam::channel::never(),
    );
    let with_drop = fixture.flush_turn_with(cf_id, schedule)?;

    // Assert
    assert_eq!((unattended, with_drop), (0, 1));
    Ok(())
}

#[test]
fn should_check_for_a_caller_every_second_when_a_flush_waits_longer() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: enough failures that the next reservation is 8 seconds away.
    let mut fixture = AbandonedCut::new()?;
    let clock = fixture.without_reserved_names();
    fixture.freeze_row()?;
    fixture.down.store(true, Ordering::Release);
    for wait in [0, 1, 2, 4] {
        clock.advance(Duration::from_secs(wait));
        assert_eq!(fixture.flush_turn()?, 1);
    }
    let reservation_wait = fixture.event_loop.state.sst_names.flush_wait();

    // Act
    let published = fixture.flush_turn()?;

    // Assert: a caller that arrives now is noticed within a second.
    let flush_wait = fixture.queued_flush().retry.remaining();
    assert_eq!(published, 0);
    assert_eq!(reservation_wait, Duration::from_secs(8));
    assert!(
        flush_wait.is_some_and(|wait| wait <= Duration::from_secs(1)),
        "looks again after {flush_wait:?}"
    );
    Ok(())
}

#[test]
fn should_count_only_started_retries_when_a_flush_waits_to_reserve() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange
    let mut fixture = AbandonedCut::new()?;
    let clock = fixture.without_reserved_names();
    fixture.freeze_row()?;
    fixture.down.store(true, Ordering::Release);

    // Act: the flush is due 120 times, and most times it only waits.
    let mut published = 0;
    for _ in 0..120 {
        published += fixture.flush_turn()?;
        clock.advance(Duration::from_secs(1));
    }

    // Assert: every publication after the first is a retry.
    let metrics = &fixture.event_loop.state.flush_metrics;
    assert_eq!(metrics.failures_total, published);
    assert_eq!(metrics.retries_total, published - 1);
    Ok(())
}

#[test]
fn should_start_a_flush_when_it_already_has_a_name() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: a later step of this flush failed, and so did a reservation.
    let mut fixture = AbandonedCut::new()?;
    let _clock = fixture.without_reserved_names();
    fixture.freeze_row()?;
    let flush_id = fixture.queued_flush().flush_id;
    let state = &mut fixture.event_loop.state;
    let (_, flush) = state.immutable_flush_by_id_mut(flush_id).expect("flush");
    flush.sst_name = Some(cntryl_midge_core::cloud_layout::file_name(0, 0, 1));
    flush.sst_seq = Some(1);
    state.sst_names.reservation_failed();

    // Act
    fixture.event_loop.schedule_next_flush_worker();

    // Assert
    let phase = fixture.queued_flush().phase;
    assert_eq!(phase, crate::runtime::state::ImmutableFlushPhase::Building);
    Ok(())
}

#[test]
fn should_not_space_out_reservations_when_shutdown_drains_the_flush() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: the last reservation failed a moment ago.
    let mut fixture = AbandonedCut::new()?;
    let _clock = fixture.without_reserved_names();
    fixture.freeze_row()?;
    fixture.down.store(true, Ordering::Release);
    fixture.flush_turn()?;
    fixture.down.store(false, Ordering::Release);
    let running = fixture.flush_turn()?;

    // Act
    let draining =
        fixture.flush_turn_with(0, EventLoop::schedule_next_flush_worker_during_shutdown)?;

    // Assert
    assert_eq!((running, draining), (0, 1));
    Ok(())
}

#[test]
fn should_start_a_flush_when_its_name_was_reserved_before_the_outage() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: this family has reserved names, and a later reservation failed.
    let mut fixture = AbandonedCut::new()?;
    let _clock = fixture.without_reserved_names();
    fixture.event_loop.prefetch_flush_sst_names_if_due();
    fixture
        .event_loop
        .drain_metadata_mirror_within(&OperationDeadline::unbounded())?;
    fixture.freeze_row()?;
    fixture.event_loop.state.sst_names.reservation_failed();

    // Act
    fixture.event_loop.schedule_next_flush_worker();

    // Assert
    let family = fixture.event_loop.state.get_cf(0).expect("default family");
    let named = family
        .immutable_flushes
        .first()
        .is_none_or(|flush| flush.sst_name.is_some());
    assert!(named, "the flush waits for a reservation it does not need");
    Ok(())
}

impl AbandonedCut {
    /// Production cloud settings, with no idle retention turn in the way.
    fn settle_retention_and_enable_maintenance(&mut self) {
        let cloud = &mut self.event_loop.actors.cloud_coordinator;
        cloud.metadata_mirror.retention_due = Instant::now() + Duration::from_secs(600);
        let storage = cloud.hybrid_storage.as_ref().unwrap();
        storage.enable_ephemeral_sst_cache(64 * 1024 * 1024);
    }

    /// A caller of `flush_cf` that waits for everything written so far.
    fn wait_for_flush(&mut self, cf_id: u32, request_id: u64) {
        self.event_loop
            .publication
            .flush_barrier_waiters
            .entry(cf_id)
            .or_default()
            .push(crate::runtime::event_loop::flush::FlushBarrierWaiter {
                request_id,
                frontier: self.event_loop.state.sequence,
            });
    }

    /// Two families whose flushes have callers, and no family has a name.
    fn with_two_waiting_flushes() -> MidgeResult<(Self, u32)> {
        let mut fixture = Self::new()?;
        fixture.settle_retention_and_enable_maintenance();
        let other = fixture.create_family("second")?;
        let _clock = fixture.without_reserved_names();
        fixture.freeze_row()?;
        fixture.freeze_row_in(other)?;
        fixture.wait_for_flush(0, 93_031);
        fixture.wait_for_flush(other, 93_032);
        Ok((fixture, other))
    }
}

#[cfg(feature = "failpoints")]
impl AbandonedCut {
    const HOLD: &'static str = "midge::metadata_mirror::before_provider";

    /// Loop passes and journal edits while one reservation mirror is held and
    /// two families wait for a file name.
    fn passes_while_two_callers_wait() -> MidgeResult<(u32, u64)> {
        let (mut fixture, _) = Self::with_two_waiting_flushes()?;
        fail::cfg(Self::HOLD, "pause").unwrap();
        fixture.event_loop.schedule_next_flush_worker();
        let mirror = &fixture.event_loop.actors.cloud_coordinator.metadata_mirror;
        assert!(mirror.is_running());
        let before = fixture.event_loop.state.manifest.edit_checkpoint_id;

        let mut busy = 0;
        for _ in 0..200 {
            if fixture.event_loop.has_actionable_work() {
                busy += 1;
                fixture
                    .event_loop
                    .progress_pass(&crossbeam::channel::never());
            }
        }

        let appended = fixture.event_loop.state.manifest.edit_checkpoint_id - before;
        fixture.release_mirror()?;
        Ok((busy, appended))
    }

    /// A store without failures whose running mirror is held, and no family
    /// has a name. The retry clock stands still.
    fn with_held_healthy_mirror() -> MidgeResult<Self> {
        let mut fixture = Self::new()?;
        fixture.settle_retention_and_enable_maintenance();
        let _clock = fixture.without_reserved_names();
        fail::cfg(Self::HOLD, "pause").unwrap();
        let el = &mut fixture.event_loop;
        el.mirror_committed_ddl_within("a family change", &OperationDeadline::unbounded())?;
        assert!(el.actors.cloud_coordinator.metadata_mirror.is_running());
        Ok(fixture)
    }

    fn release_mirror(&mut self) -> MidgeResult<()> {
        fail::remove(Self::HOLD);
        self.event_loop
            .drain_metadata_mirror_within(&OperationDeadline::unbounded())
    }

    /// The phase of a queued flush after one flush turn behind a running mirror.
    fn phase_behind_a_running_mirror(
        prepare: impl FnOnce(&mut Self),
    ) -> MidgeResult<crate::runtime::state::ImmutableFlushPhase> {
        let mut fixture = Self::with_held_healthy_mirror()?;
        fixture.freeze_row()?;
        prepare(&mut fixture);
        fixture.event_loop.schedule_next_flush_worker();
        let phase = fixture.queued_flush().phase;
        fixture.release_mirror()?;
        Ok(phase)
    }

    /// Reservations that one flush turn starts right after a healthy metadata
    /// publication, during which an idle prefetch may have come due.
    fn reservations_after_a_healthy_mirror(prefetch: bool) -> MidgeResult<u64> {
        let mut fixture = Self::with_held_healthy_mirror()?;
        if prefetch {
            fixture.event_loop.prefetch_flush_sst_names_if_due();
        }
        fixture.release_mirror()?;
        fixture.freeze_row()?;
        fixture.flush_turn()
    }
}

#[cfg(feature = "failpoints")]
#[test]
fn should_wait_for_the_running_mirror_when_two_families_need_a_file_name() -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();

    // Arrange: `flush_cf` waits for both families.
    // Act
    let (busy, appended) = AbandonedCut::passes_while_two_callers_wait()?;
    scenario.teardown();

    // Assert: the running mirror covers the only edit, and the loop sleeps.
    assert_eq!(
        appended, 0,
        "journal edits in {busy} busy passes behind one mirror"
    );
    assert!(busy < 10, "{busy} of 200 passes were busy");
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_reserve_a_flush_name_at_once_when_a_prefetch_only_met_a_running_mirror() -> MidgeResult<()>
{
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();

    // Arrange: the same steps without the prefetch.
    let control = AbandonedCut::reservations_after_a_healthy_mirror(false)?;

    // Act
    let reserved = AbandonedCut::reservations_after_a_healthy_mirror(true)?;
    scenario.teardown();

    // Assert: the store never failed, so nothing has to wait.
    assert_eq!(control, 1, "control must reserve at once");
    assert_eq!(reserved, 1, "the flush waits although the store is healthy");
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_prefetch_names_without_a_new_event_when_the_running_mirror_ends() -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();

    // Arrange: a prefetch comes due while a mirror runs.
    let mut fixture = AbandonedCut::with_held_healthy_mirror()?;
    let edits = fixture.event_loop.state.manifest.edit_checkpoint_id;
    fixture.event_loop.prefetch_flush_sst_names_if_due();
    let appended = fixture.event_loop.state.manifest.edit_checkpoint_id - edits;
    let waits = !fixture.event_loop.has_actionable_work();

    // Act: the mirror ends, and nothing else happens.
    fixture.release_mirror()?;
    let before = fixture.mirrors_started();
    let wakes = fixture.event_loop.has_actionable_work();
    fixture
        .event_loop
        .progress_pass(&crossbeam::channel::never());
    let reserving = fixture.mirrors_started() - before;
    fixture.release_mirror()?;
    scenario.teardown();

    // Assert
    assert_eq!(appended, 0, "a refused reservation must not write an edit");
    assert!(waits, "the loop must sleep while the mirror runs");
    assert!(wakes, "the loop must wake for the prefetch it held back");
    assert_eq!(reserving, 1);
    let names = &fixture.event_loop.state.sst_names;
    assert!(names.reserved_through.contains_key(&0));
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_start_only_flushes_that_have_a_name_when_a_mirror_is_running() -> MidgeResult<()> {
    use crate::runtime::state::ImmutableFlushPhase;
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();

    // Arrange: a queued flush meets a held mirror each time.
    // Act
    let without_name = AbandonedCut::phase_behind_a_running_mirror(|_| {})?;
    let family_has_names = AbandonedCut::phase_behind_a_running_mirror(|fixture| {
        let names = &mut fixture.event_loop.state.sst_names;
        let next = names.cursor.get(&0).copied().unwrap_or(1);
        names.cursor.insert(0, next);
        names.reserved_through.insert(0, next + 1);
    })?;
    let named_before = AbandonedCut::phase_behind_a_running_mirror(|fixture| {
        let flush_id = fixture.queued_flush().flush_id;
        let state = &mut fixture.event_loop.state;
        let (_, flush) = state.immutable_flush_by_id_mut(flush_id).expect("flush");
        flush.sst_name = Some(cntryl_midge_core::cloud_layout::file_name(0, 0, 1));
        flush.sst_seq = Some(1);
    })?;
    scenario.teardown();

    // Assert
    assert_eq!(without_name, ImmutableFlushPhase::Queued);
    assert_eq!(family_has_names, ImmutableFlushPhase::Building);
    assert_eq!(named_before, ImmutableFlushPhase::Building);
    Ok(())
}

/// Two families need a name, and only the first one can ask for it. After its
/// reservation ended, the loop must serve both by its own wake-ups.
fn assert_both_families_get_names(first_reservation_fails: bool) -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange
    let (mut fixture, other) = AbandonedCut::with_two_waiting_flushes()?;
    fixture
        .down
        .store(first_reservation_fails, Ordering::Release);
    for _ in 0..2 {
        fixture.event_loop.schedule_next_flush_worker();
    }
    fixture
        .event_loop
        .drain_metadata_mirror_within(&OperationDeadline::unbounded())?;
    let failures = fixture.event_loop.state.flush_metrics.failures_total;

    // Act
    fixture.down.store(false, Ordering::Release);
    let limit = Instant::now() + Duration::from_secs(120);
    let has_names = |fixture: &AbandonedCut, cf_id: u32| {
        let names = &fixture.event_loop.state.sst_names;
        names.reserved_through.contains_key(&cf_id)
    };
    while !(has_names(&fixture, 0) && has_names(&fixture, other)) {
        assert!(Instant::now() < limit, "a family never got a file name");
        if fixture.event_loop.has_actionable_work() {
            fixture
                .event_loop
                .progress_pass(&crossbeam::channel::never());
        }
        std::thread::sleep(Duration::from_millis(1));
    }

    // Assert: only the flush that asked for the reservation fails with it.
    assert_eq!(failures, u64::from(first_reservation_fails));
    Ok(())
}

#[test]
fn should_name_both_waiting_flushes_when_the_running_mirror_succeeds() -> MidgeResult<()> {
    assert_both_families_get_names(false)
}

#[test]
fn should_name_both_waiting_flushes_when_the_running_mirror_fails() -> MidgeResult<()> {
    assert_both_families_get_names(true)
}

#[cfg(feature = "failpoints")]
#[test]
fn should_keep_the_loop_responsive_when_the_store_is_slow_to_delete_a_file() -> MidgeResult<()> {
    const HELD: Duration = Duration::from_secs(2);
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange: the deletion of a retired file waits for the store.
    let mut fixture = AbandonedCut::new()?;
    let (entered_tx, entered) = crossbeam::channel::bounded(1);
    fail::cfg_callback("midge::cloud::inject_fail_sst_delete", move || {
        if entered_tx.try_send(()).is_ok() {
            std::thread::sleep(HELD);
        }
    })
    .unwrap();
    fixture.idle_until("started a deletion", |_| !entered.is_empty());
    assert!(fixture.remote_sst.exists());
    fixture.settle_retention_and_enable_maintenance();
    fixture.freeze_row()?;

    // Act: only production progress runs until the flush has settled.
    let limit = Instant::now() + Duration::from_secs(30);
    let mut longest = Duration::ZERO;
    while fixture.queued_flushes() != 0 && Instant::now() < limit {
        let started = Instant::now();
        fixture.event_loop.background_progress(None);
        longest = longest.max(started.elapsed());
        std::thread::sleep(Duration::from_millis(1));
    }
    let settled = fixture.queued_flushes() == 0;
    scenario.teardown();

    // Assert: #907 allows 100 ms behind a provider that is a second late.
    assert!(settled, "the flush never finished");
    assert!(
        longest < HELD / 4,
        "one loop pass took {longest:?} behind a {HELD:?} store request"
    );
    Ok(())
}

#[test]
fn should_space_out_compaction_name_reservations_when_the_store_refuses_them() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: a merge is due, needs a name, and the store refuses writes.
    let mut fixture = AbandonedCut::new()?;
    let clock = fixture.without_reserved_names();
    fixture.settle_retention_and_enable_maintenance();
    let el = &mut fixture.event_loop;
    el.pipeline.compaction_retries =
        crate::runtime::event_loop::compaction_retry::CompactionRetryState::new(
            clock.clone(),
            |ceiling| ceiling,
        );
    for sst_seq in 1..=4 {
        el.state
            .manifest
            .test_mut()
            .add_file(cntryl_midge_durability::metadata::FileMeta {
                name: cntryl_midge_core::cloud_layout::file_name(0, 0, sst_seq),
                level: 0,
                cf_id: 0,
                sst_seq,
                size_bytes: 64,
                smallest_key: Some(b"a".to_vec()),
                largest_key: Some(b"z".to_vec()),
                ..Default::default()
            });
    }
    el.actors.compaction_actor.set_l0_file_count_threshold(4);
    el.state.limits.l0_compaction_trigger = 4;
    el.state.set_compaction_enabled(true);
    let (tx, _rx) = crossbeam::channel::unbounded();
    el.pipeline.worker_msg_tx = Some(tx);
    fixture.down.store(true, Ordering::Release);

    // Act: forty passes while the retry clock stands still, then recovery.
    let passes = |fixture: &mut AbandonedCut, count| -> MidgeResult<u64> {
        let before = fixture.mirrors_started();
        for _ in 0..count {
            fixture.event_loop.background_progress(None);
            fixture
                .event_loop
                .drain_metadata_mirror_within(&OperationDeadline::unbounded())?;
        }
        Ok(fixture.mirrors_started() - before)
    };
    let during_outage = passes(&mut fixture, 40)?;
    let started_early = fixture.event_loop.compaction_compute_owned();
    fixture.down.store(false, Ordering::Release);
    clock.advance(Duration::from_secs(1));
    let after_outage = passes(&mut fixture, 1)?;

    // Assert
    assert_eq!(
        (during_outage, after_outage),
        (1, 1),
        "metadata publications during and after the outage"
    );
    assert!(!started_early);
    assert!(
        fixture.event_loop.compaction_compute_owned(),
        "the merge resumes once its name is reserved"
    );
    Ok(())
}
