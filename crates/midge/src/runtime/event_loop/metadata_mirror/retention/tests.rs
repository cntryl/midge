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

    fn postpone_retention(&mut self) {
        let pipeline = &mut self.event_loop.actors.cloud_coordinator.metadata_mirror;
        pipeline.retention_due = Instant::now() + Duration::from_secs(3600);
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
    for _ in 0..1_000 {
        if !fixture.remote_sst.exists() {
            break;
        }
        fixture.idle_turn();
    }

    // Assert
    assert_eq!(fixture.pending_cuts(), 0, "the abandoned cut never settled");
    assert!(
        !fixture.remote_sst.exists(),
        "an idle engine kept a retired object: {}",
        fixture
            .event_loop
            .actors
            .gc_actor
            .describe_pending_deletes()
    );
    Ok(())
}

#[test]
fn should_hold_one_cut_when_idle_recovery_keeps_failing() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: more failed attempts than the registry has room for cuts.
    let mut fixture = AbandonedCut::new()?;
    fixture.down.store(true, Ordering::Release);

    // Act
    let mut turns = 0;
    while fixture.refused.load(Ordering::Acquire) < 80 && turns < 10_000 {
        fixture.idle_turn();
        assert_eq!(fixture.pending_cuts(), 1, "a failed attempt added a cut");
        turns += 1;
    }
    let refused = fixture.refused.load(Ordering::Acquire);
    let kept_during_outage = fixture.remote_sst.exists();
    fixture.down.store(false, Ordering::Release);
    for _ in 0..1_000 {
        if !fixture.remote_sst.exists() {
            break;
        }
        fixture.idle_turn();
    }

    // Assert
    assert!(refused >= 80, "idle recovery stopped after {refused} tries");
    assert!(kept_during_outage, "an unsettled cut protects its files");
    assert_eq!(fixture.pending_cuts(), 0);
    assert!(!fixture.remote_sst.exists());
    Ok(())
}

#[test]
fn should_publish_metadata_again_when_an_outage_used_every_cut_slot() -> MidgeResult<()> {
    let _gate = cntryl_midge_core::failpoints::GateScope::enter();
    // Arrange: the store refuses writes while the engine keeps retrying its
    // file-name reservation. Each failure keeps a cut, because the store may
    // have applied it, until no slot is left for another capture.
    let mut fixture = AbandonedCut::new()?;
    let deadline = OperationDeadline::unbounded();
    fixture.down.store(true, Ordering::Release);
    fixture.event_loop.state.sst_names.reserved_through.clear();
    fixture.postpone_retention();
    let slots = 64;
    let mut turns = 0;
    while fixture.pending_cuts() < slots && turns < 10_000 {
        // Skip only the one-second wait between two of those retries.
        fixture.event_loop.state.sst_names.prefetch_retry_at = None;
        fixture.idle_turn();
        turns += 1;
    }
    // The last attempt fails too. Its success would settle every other cut.
    fixture.event_loop.drain_metadata_mirror_within(&deadline)?;
    let stranded = fixture.pending_cuts();
    fixture.down.store(false, Ordering::Release);
    fixture.event_loop.make_metadata_retention_due_for_test();

    // Act: the store is back and the engine is idle.
    for _ in 0..1_000 {
        if fixture.pending_cuts() == 0 {
            break;
        }
        fixture.idle_turn();
    }
    let event_loop = &mut fixture.event_loop;
    event_loop.drain_metadata_mirror_within(&deadline)?;
    let published = event_loop
        .start_metadata_mirror(
            MirrorContinuation::Auxiliary {
                context: "column-family change".into(),
            },
            deadline,
        )
        .and_then(|_| event_loop.drain_metadata_mirror_within(&deadline));

    // Assert
    assert_eq!(stranded, slots, "the outage did not use every slot");
    assert!(published.is_ok(), "{stranded} cuts left: {published:?}");
    assert_eq!(fixture.pending_cuts(), 0);
    Ok(())
}
