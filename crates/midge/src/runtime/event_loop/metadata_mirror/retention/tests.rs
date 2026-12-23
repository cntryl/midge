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
        self.event_loop.state.sst_names.prefetch_retry_at = None;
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

#[test]
fn should_back_off_when_idle_name_reservations_keep_failing() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange
    let mut fixture = AbandonedCut::new()?;
    let reserve = |fixture: &mut AbandonedCut| -> MidgeResult<Option<(Duration, Duration)>> {
        // An empty reservation makes the first-use step due again.
        let names = &mut fixture.event_loop.state.sst_names;
        names.reserved_through.clear();
        names.prefetch_retry_at = None;
        let before = Instant::now();
        fixture.event_loop.prefetch_flush_sst_names_if_due();
        fixture
            .event_loop
            .drain_metadata_mirror_within(&OperationDeadline::unbounded())?;
        let retry_at = fixture.event_loop.state.sst_names.prefetch_retry_at;
        Ok(retry_at.map(|at| (at - Instant::now(), at - before)))
    };

    // Act: a long outage, a recovery, and another outage.
    fixture.down.store(true, Ordering::Release);
    let mut waits = Vec::new();
    for _ in 0..7 {
        waits.push(reserve(&mut fixture)?);
    }
    fixture.down.store(false, Ordering::Release);
    let recovered = reserve(&mut fixture)?;
    fixture.down.store(true, Ordering::Release);
    waits.push(reserve(&mut fixture)?);

    // Assert: each exact delay lies between the two measurements around it.
    assert_eq!(recovered, None);
    let expected = [1, 2, 4, 8, 16, 30, 30, 1].map(Duration::from_secs);
    for (wait, expected) in waits.iter().zip(expected) {
        let (at_most, at_least) = wait.expect("a failed reservation is retried");
        assert!(
            at_most <= expected && expected <= at_least,
            "expected {expected:?} within {waits:?}"
        );
    }
    Ok(())
}
