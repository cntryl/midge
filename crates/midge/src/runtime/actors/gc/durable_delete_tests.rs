use super::*;
use crate::runtime::hybrid_persistence::{
    mirror_control_metadata_within, CloudMetadataMirrorAuthority, CloudMetadataMirrorContext,
};
use cntryl_midge_core::common::OperationDeadline;
use cntryl_midge_durability::lease::fs_leader_store::FsLeaderStore;
use cntryl_midge_durability::lease::LeaderStore;
use cntryl_midge_durability::metadata::{FileMeta, ManifestEdit, ManifestPersistence};
use cntryl_midge_storage::cloud::{BlockingCloud, CloudStorage};

struct Fixture {
    _directory: tempfile::TempDir,
    state: RuntimeState,
    cloud: Arc<CloudStorage>,
    storage: Arc<cntryl_midge_storage::HybridStorage>,
    store: Arc<FsLeaderStore>,
    file: FileMeta,
    publication_lock: crate::runtime::MetadataPublicationLock,
}

#[test]
fn should_defer_cloud_sst_deletion_when_v10_metadata_reload_is_required() {
    // Arrange
    let mut fixture = Fixture::new();
    let format_10 = cntryl_midge_durability::metadata::format::CURRENT_FORMAT_VERSION + 1;
    fixture.state.manifest_store = Arc::new(
        cntryl_midge_durability::metadata::store::ManifestStore::new_with_format(
            Arc::clone(&fixture.state.fs),
            cntryl_midge_durability::metadata::accounting::Owner::new(),
            cntryl_midge_durability::metadata::accounting::Medium::Persistent,
            format_10,
        ),
    );
    fixture.state.fence_metadata_until_reloaded();
    let mut actor = GcActor::new();

    // Act
    actor.delete_ssts(
        &mut fixture.state,
        std::slice::from_ref(&fixture.file.name),
        Some(Arc::clone(&fixture.storage)),
    );

    // Assert: the remote object and local source remain available.
    actor.shutdown_workers();
    assert_eq!(fixture.remote().as_deref(), Some(b"original".as_slice()));
    assert!(fixture
        .state
        .host_sst_dir()
        .join(&fixture.file.name)
        .exists());
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let mut state = RuntimeState::new(directory.path().to_path_buf(), false);
        cntryl_midge_durability::metadata::ensure_or_create_format_marker(
            &state.fs,
            directory.path(),
        )
        .unwrap();
        std::fs::create_dir_all(state.host_sst_dir()).unwrap();
        let original = b"original";
        let file = FileMeta {
            name: cntryl_midge_core::cloud_layout::file_name(0, 1, 7),
            level: 1,
            cf_id: 0,
            sst_seq: 7,
            size_bytes: original.len() as u64,
            content_crc32c: Some(crc32c::crc32c(original)),
            ..FileMeta::default()
        };
        state.manifest.add_file(file.clone());
        ManifestPersistence::save_with_fs(&state.fs, &state.manifest).unwrap();
        let edit = ManifestEdit::RemoveSst {
            name: file.name.clone(),
        };
        let id = state
            .manifest_store
            .append_for(
                cntryl_midge_durability::metadata::accounting::Origin::Administration,
                &edit,
            )
            .unwrap();
        state.manifest.apply_edit(&edit).unwrap();
        state.manifest.note_applied_journal_edit(id);
        let checkpoint = state.manifest_store.save_snapshot(&state.manifest).unwrap();
        state.manifest.adopt_checkpoint(checkpoint);
        std::fs::write(state.host_sst_dir().join(&file.name), original).unwrap();
        let cloud = Arc::new(CloudStorage::with_mock());
        let storage = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
            cloud.clone(),
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        ));
        let store = Arc::new(FsLeaderStore::new(
            Arc::clone(&state.fs),
            cntryl_midge_durability::lease::LeaseClock::default(),
        ));
        store.acquire_leadership("writer").unwrap();
        let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
        let publication_lock = crate::runtime::MetadataPublicationLock::default();
        BlockingCloud::new(&cloud, &deadline)
            .put_with_headers(
                &cntryl_midge_core::cloud_layout::object_key(&file.name),
                original.to_vec(),
                Vec::new(),
            )
            .unwrap();
        mirror_control_metadata_within(
            CloudMetadataMirrorContext {
                cloud: &cloud,
                fs: state.fs.as_ref(),
                publication_lock: &publication_lock,
                lock_wait_budget: Duration::from_secs(5),
                deadline: &deadline,
                authority: CloudMetadataMirrorAuthority {
                    store: store.as_ref(),
                    holder_id: "writer",
                    writer_epoch: 1,
                },
            },
            |_| Ok(()),
        )
        .unwrap();
        Self {
            _directory: directory,
            state,
            cloud,
            storage,
            store,
            file,
            publication_lock,
        }
    }

    /// Publishes a captured cut, after which it protects nothing any more.
    fn publish(&self, cut: &crate::runtime::metadata_publication::CapturedMetadataCut) {
        let deadline = OperationDeadline::from_budget(Duration::from_secs(30));
        crate::runtime::hybrid_persistence::mirror_captured_control_metadata_within(
            CloudMetadataMirrorContext {
                cloud: &self.cloud,
                fs: self.state.fs.as_ref(),
                publication_lock: &self.publication_lock,
                lock_wait_budget: Duration::from_secs(30),
                deadline: &deadline,
                authority: CloudMetadataMirrorAuthority {
                    store: self.store.as_ref(),
                    holder_id: "writer",
                    writer_epoch: 1,
                },
            },
            cut,
            |_| Ok(()),
        )
        .unwrap();
    }

    fn remote(&self) -> Option<Vec<u8>> {
        BlockingCloud::new(
            &self.cloud,
            &OperationDeadline::from_budget(Duration::from_secs(5)),
        )
        .get_optional(&cntryl_midge_core::cloud_layout::object_key(
            &self.file.name,
        ))
        .unwrap()
    }
}

#[test]
fn should_defer_known_retired_sst_until_admitted_metadata_cut_commits() {
    // Arrange
    let mut fixture = Fixture::new();
    let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
    let cut = fixture
        .publication_lock
        .capture_control_cut(&fixture.state.fs, 1, &deadline)
        .unwrap();
    let mut actor = GcActor::new();
    actor.set_metadata_publication_lock(fixture.publication_lock.clone());

    // Act: a capture still owns its source authority even though the live
    // local manifest already records the original immutable as retired.
    actor.delete_ssts(
        &mut fixture.state,
        &[fixture.file.name.clone()],
        Some(Arc::clone(&fixture.storage)),
    );
    actor.shutdown_workers();

    // Assert: both copies and the durable original proof survive deferral.
    assert_eq!(fixture.remote().unwrap(), b"original");
    assert!(fixture
        .state
        .host_sst_dir()
        .join(&fixture.file.name)
        .exists());
    assert_eq!(actor.pending_obsolete.len(), 1);
    assert!(fixture
        .state
        .manifest
        .retired_ssts
        .contains_key(&fixture.file.name));

    fixture.publish(&cut);
    actor.retry_pending(&mut fixture.state, Some(Arc::clone(&fixture.storage)));
    actor.shutdown_workers();
    actor.retry_pending(&mut fixture.state, Some(Arc::clone(&fixture.storage)));
    assert!(fixture.remote().is_none());
    assert!(fixture.state.manifest.retired_ssts.is_empty());
}

#[test]
fn should_keep_a_failed_delete_when_its_retry_runs_before_the_worker_moves_on() {
    // Arrange: an admitted metadata cut makes the worker's delete fail. The
    // worker is held right after it has reported that.
    let mut fixture = Fixture::new();
    let mut actor = GcActor::new();
    actor.set_metadata_publication_lock(fixture.publication_lock.clone());
    let (start_worker, start) = crossbeam::channel::bounded(1);
    let (release_worker, release) = crossbeam::channel::bounded(1);
    // Restoring deletions from the manifest happens once, at startup.
    actor.durable_reclamation_restored = true;
    actor.hold_before_sst_delete = Some(start);
    actor.hold_after_failed_delete = Some(release);
    actor.delete_ssts(
        &mut fixture.state,
        std::slice::from_ref(&fixture.file.name),
        Some(Arc::clone(&fixture.storage)),
    );
    let deadline = OperationDeadline::from_budget(Duration::from_secs(30));
    let cut = fixture
        .publication_lock
        .capture_control_cut(&fixture.state.fs, 1, &deadline)
        .unwrap();
    start_worker.send(()).unwrap();
    while actor.failed_cloud_deletes.lock().is_empty() && !deadline.is_expired() {
        std::thread::sleep(Duration::from_millis(1));
    }
    fixture.publish(&cut);

    // Act: the retry is due now, and once more after the worker has moved on.
    let mut retry = |actor: &mut GcActor| {
        actor.failed_delete_retry.mark_due();
        actor.retry_failed_cloud_deletes_if_due(
            &mut fixture.state,
            Some(Arc::clone(&fixture.storage)),
        );
    };
    retry(&mut actor);
    release_worker.send(()).unwrap();
    actor.shutdown_workers();
    retry(&mut actor);
    actor.shutdown_workers();

    // Assert
    assert!(
        fixture.remote().is_none(),
        "nothing will delete the object: {}",
        actor.describe_pending_deletes()
    );
}

#[test]
fn should_recheck_pending_cuts_inside_physical_retired_sst_worker() {
    // Arrange: the worker may have been queued before this capture admitted.
    let fixture = Fixture::new();
    let cut = fixture
        .publication_lock
        .capture_control_cut(
            &fixture.state.fs,
            1,
            &OperationDeadline::from_budget(Duration::from_secs(5)),
        )
        .unwrap();
    let storage = CloudPersistence::new(Arc::clone(&fixture.storage));

    // Act
    let result = GcActor::delete_cloud_and_local_sst(
        &storage,
        &fixture.state.fs,
        &fixture.file,
        &SstDeleteWorkerState {
            publication_lock: fixture.publication_lock.clone(),
            ..SstDeleteWorkerState::default()
        },
    );

    // Assert: the final worker-owned check prevents both physical effects.
    assert!(matches!(
        result,
        Err(cntryl_midge_core::common::MidgeError::Busy(_))
    ));
    assert_eq!(fixture.remote().unwrap(), b"original");
    assert!(fixture
        .state
        .host_sst_dir()
        .join(&fixture.file.name)
        .exists());
    assert_eq!(cut.writer_epoch(), 1);
    assert_eq!(fixture.publication_lock.pending_captures(), 1);
}

#[test]
fn should_rediscover_original_delete_obligation_when_cloud_recovery_loses_local_queue() {
    // Arrange: the owning cloud publication committed, but physical DELETE did
    // not run before the cache and process-local queue were lost.
    let mut fixture = Fixture::new();
    let cold = tempfile::tempdir().unwrap();
    let fs = cntryl_midge_core::io::real::test_root(cold.path());

    // Act
    crate::runtime::cloud_startup::CloudStartupRecovery::hydrate_cloud_metadata(
        &fixture.cloud,
        fixture.store.as_ref(),
        &fs,
        cold.path(),
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .unwrap();
    let recovered = ManifestPersistence::load_with_fs_and_policy(
        &fs,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .unwrap();
    fixture.state.manifest.replace(recovered);
    let mut restarted = GcActor::new();
    restarted.restore_durable_sst_deletes(&fixture.state, true);

    // Assert: restart first queues authoritative republishing; it cannot delete
    // from an unmirrored local state merely because a file is absent there.
    assert!(restarted.has_manifest_reclamation());
    assert_eq!(fixture.remote().unwrap(), b"original");
    let covered = restarted.manifest_reclamation_snapshot();
    let names = restarted.take_covered_manifest_reclamation(&covered);
    restarted.delete_ssts(
        &mut fixture.state,
        &names,
        Some(Arc::clone(&fixture.storage)),
    );
    restarted.shutdown_workers();
    restarted.retry_pending(&mut fixture.state, Some(Arc::clone(&fixture.storage)));
    assert!(fixture.remote().is_none());
    assert!(!fixture
        .state
        .host_sst_dir()
        .join(&fixture.file.name)
        .exists());
    let confirmed = ManifestPersistence::load_with_fs_and_policy(
        &fixture.state.fs,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .unwrap();
    assert!(confirmed.retired_ssts.is_empty());
}

#[test]
fn should_keep_durable_obligation_when_remote_identity_is_replaced() {
    // Arrange
    let mut fixture = Fixture::new();
    BlockingCloud::new(
        &fixture.cloud,
        &OperationDeadline::from_budget(Duration::from_secs(5)),
    )
    .put_with_headers(
        &cntryl_midge_core::cloud_layout::object_key(&fixture.file.name),
        b"replaced".to_vec(),
        Vec::new(),
    )
    .unwrap();
    let mut actor = GcActor::new();

    // Act
    actor.delete_ssts(
        &mut fixture.state,
        &[fixture.file.name.clone()],
        Some(Arc::clone(&fixture.storage)),
    );
    actor.shutdown_workers();
    actor.retry_pending(&mut fixture.state, Some(Arc::clone(&fixture.storage)));

    // Assert
    assert_eq!(fixture.remote().unwrap(), b"replaced");
    assert!(fixture
        .state
        .host_sst_dir()
        .join(&fixture.file.name)
        .exists());
    let recovered = ManifestPersistence::load_with_fs_and_policy(
        &fixture.state.fs,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .unwrap();
    assert!(recovered.retired_ssts[&fixture.file.name].same_identity(&fixture.file));
}

#[test]
fn should_reject_stale_completion_when_original_retired_identity_disagrees() {
    // Arrange
    let mut fixture = Fixture::new();
    let mut wrong = fixture.file.clone();
    wrong.content_crc32c = Some(1);
    let mut actor = GcActor::new();
    actor.completed_sst_deletes.lock().push_back(wrong);

    // Act
    actor.confirm_completed_sst_deletes(&mut fixture.state);

    // Assert
    assert!(fixture.state.manifest.retired_ssts[&fixture.file.name].same_identity(&fixture.file));
    assert_eq!(actor.completed_sst_deletes.lock().len(), 1);
    assert_eq!(fixture.remote().unwrap(), b"original");
}

#[test]
fn should_retain_remote_snapshot_source_until_its_final_pin_is_released() {
    // Arrange
    let mut fixture = Fixture::new();
    fixture
        .state
        .register_snapshot(943, 1, vec![fixture.file.name.clone()]);
    let mut actor = GcActor::new();

    // Act: a current manifest no longer names this original, but its reader does.
    actor.delete_ssts(
        &mut fixture.state,
        &[fixture.file.name.clone()],
        Some(Arc::clone(&fixture.storage)),
    );
    actor.shutdown_workers();
    assert_eq!(fixture.remote().unwrap(), b"original");
    assert!(fixture
        .state
        .manifest
        .retired_ssts
        .contains_key(&fixture.file.name));
    fixture.state.unregister_snapshot(943);
    actor.retry_pending(&mut fixture.state, Some(Arc::clone(&fixture.storage)));
    actor.shutdown_workers();
    actor.retry_pending(&mut fixture.state, Some(Arc::clone(&fixture.storage)));

    // Assert
    assert!(fixture.remote().is_none());
    assert!(fixture.state.manifest.retired_ssts.is_empty());
}

#[test]
fn should_defer_retired_identity_tail_when_delete_batch_exceeds_eight() {
    // Arrange: recovered obligations may already be physically absent, but
    // every identity still needs its own terminal absence confirmation.
    let mut fixture = Fixture::new();
    let mut names = vec![fixture.file.name.clone()];
    for sequence in 20..28 {
        let mut file = fixture.file.clone();
        file.name = cntryl_midge_core::cloud_layout::file_name(0, 1, sequence);
        file.sst_seq = sequence;
        names.push(file.name.clone());
        fixture
            .state
            .manifest
            .test_mut()
            .retired_ssts
            .insert(file.name.clone(), file);
    }
    let checkpoint = fixture
        .state
        .manifest_store
        .save_snapshot(&fixture.state.manifest)
        .unwrap();
    fixture.state.manifest.adopt_checkpoint(checkpoint);
    let mut actor = GcActor::new();

    // Act
    actor.delete_ssts(
        &mut fixture.state,
        &names,
        Some(Arc::clone(&fixture.storage)),
    );
    actor.shutdown_workers();

    // Assert: eight terminal operations cannot consume the ninth obligation.
    assert_eq!(actor.pending_obsolete.len(), 1);
    assert!(fixture
        .state
        .manifest
        .retired_ssts
        .contains_key(names.last().unwrap()));
    actor.retry_pending(&mut fixture.state, Some(Arc::clone(&fixture.storage)));
    actor.shutdown_workers();
    actor.retry_pending(&mut fixture.state, Some(Arc::clone(&fixture.storage)));
    assert!(fixture.state.manifest.retired_ssts.is_empty());
}

/// A store that runs `before_read` ahead of each ranged read.
struct ObservedReads<F> {
    inner: Arc<CloudStorage>,
    before_read: F,
}

impl<F: Fn() + Send + Sync + 'static> cntryl_midge_storage::StorageBackend for ObservedReads<F> {
    cntryl_midge_storage::forward_storage_backend!(inner;
        submit_range_head_request,
        submit_metadata_read_request,
        submit_head_request,
        submit_write_request,
        submit_delete_request,
    );

    fn submit_range_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        range: std::ops::Range<u64>,
        callback: cntryl_midge_storage::RangeReadCallback,
    ) {
        (self.before_read)();
        self.inner
            .submit_range_read_request(request, range, callback);
    }
}

impl Fixture {
    const LARGE_FILE_READS: usize = 16;

    /// Retire a file that takes sixteen ranged reads instead of the small one.
    /// Each request to the returned store has 400 ms.
    fn retire_large_file(
        &mut self,
        before_read: impl Fn() + Send + Sync + 'static,
    ) -> (FileMeta, Arc<cntryl_midge_storage::HybridStorage>) {
        let body = vec![7_u8; Self::LARGE_FILE_READS * 256 * 1024];
        let mut file = self.file.clone();
        file.name = cntryl_midge_core::cloud_layout::file_name(0, 1, 30);
        file.sst_seq = 30;
        file.size_bytes = body.len() as u64;
        file.content_crc32c = Some(crc32c::crc32c(&body));
        let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
        BlockingCloud::new(&self.cloud, &deadline)
            .put_with_headers(
                &cntryl_midge_core::cloud_layout::object_key(&file.name),
                body,
                Vec::new(),
            )
            .unwrap();
        let retired = &mut self.state.manifest.test_mut().retired_ssts;
        retired.clear();
        retired.insert(file.name.clone(), file.clone());
        let storage = cntryl_midge_storage::HybridStorage::with_policy_event_sender_and_limits(
            Arc::new(ObservedReads {
                inner: Arc::clone(&self.cloud),
                before_read,
            }),
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
            None,
            cntryl_midge_storage::hybrid::backend::HybridQueueLimits {
                callback_timeout: Duration::from_millis(400),
                ..Default::default()
            },
        );
        (file, Arc::new(storage))
    }

    fn remote_exists(&self, file: &FileMeta) -> bool {
        let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
        BlockingCloud::new(&self.cloud, &deadline)
            .get_optional(&cntryl_midge_core::cloud_layout::object_key(&file.name))
            .unwrap()
            .is_some()
    }
}

#[test]
fn should_finish_deleting_a_large_retired_file_when_every_store_request_is_in_time() {
    // Arrange: sixteen ranged reads of 50 ms, and 400 ms for each request.
    let mut fixture = Fixture::new();
    let (file, storage) =
        fixture.retire_large_file(|| std::thread::sleep(Duration::from_millis(50)));
    let state = &mut fixture.state;
    let mut actor = GcActor::new();

    // Act: the first attempt and five retries.
    actor.delete_ssts(
        state,
        std::slice::from_ref(&file.name),
        Some(Arc::clone(&storage)),
    );
    actor.shutdown_workers();
    for _ in 0..5 {
        actor.failed_delete_retry.mark_due();
        actor.retry_failed_cloud_deletes_if_due(state, Some(Arc::clone(&storage)));
        actor.shutdown_workers();
    }

    // Assert
    assert!(
        !fixture.remote_exists(&file),
        "six attempts never deleted the file: {}",
        actor.describe_pending_deletes()
    );
}

#[test]
fn should_keep_a_retired_file_when_a_capture_starts_during_its_read_back() {
    // Arrange: the first ranged read finds the event loop at a capture.
    let mut fixture = Fixture::new();
    let lock = fixture.publication_lock.clone();
    let fs = Arc::clone(&fixture.state.fs);
    let captured = Arc::new(parking_lot::Mutex::new(None));
    let slot = Arc::clone(&captured);
    let (file, storage) = fixture.retire_large_file(move || {
        slot.lock().get_or_insert_with(|| {
            lock.capture_control_cut(
                &fs,
                1,
                &OperationDeadline::from_budget(Duration::from_secs(5)),
            )
        });
    });
    let mut actor = GcActor::new();
    actor.set_metadata_publication_lock(fixture.publication_lock.clone());

    // Act
    actor.delete_ssts(
        &mut fixture.state,
        std::slice::from_ref(&file.name),
        Some(Arc::clone(&storage)),
    );
    actor.shutdown_workers();

    // Assert: the capture did not have to wait, and the file it may name stays.
    let cut = captured.lock().take().expect("the read-back ran");
    assert!(cut.is_ok(), "the read-back holds the lock: {:?}", cut.err());
    assert!(fixture.remote_exists(&file));
    assert_eq!(*actor.failed_cloud_deletes.lock(), [file.name]);
}

#[test]
fn should_continue_the_deletion_later_when_a_handoff_stops_its_read_back() {
    // Arrange: a large file whose first ranged read is held.
    let mut fixture = Fixture::new();
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = Arc::clone(&reads);
    let (entered_tx, entered) = crossbeam::channel::bounded(1);
    let (release, released) = crossbeam::channel::bounded::<()>(1);
    let (file, storage) = fixture.retire_large_file(move || {
        if count.fetch_add(1, std::sync::atomic::Ordering::AcqRel) == 0 {
            entered_tx.send(()).unwrap();
            released.recv().unwrap();
        }
    });
    let mut actor = GcActor::new();
    actor.delete_ssts(
        &mut fixture.state,
        std::slice::from_ref(&file.name),
        Some(Arc::clone(&storage)),
    );
    entered.recv().unwrap();

    // Act
    actor.limit_read_backs(Duration::ZERO);
    release.send(()).unwrap();
    actor.shutdown_workers();
    let reads_before_the_stop = reads.load(std::sync::atomic::Ordering::Acquire);
    let kept = fixture.remote_exists(&file);
    actor.failed_delete_retry.mark_due();
    actor.retry_failed_cloud_deletes_if_due(&mut fixture.state, Some(storage));
    actor.shutdown_workers();

    // Assert: the retry read only what was missing.
    assert_eq!(reads_before_the_stop, 1);
    assert!(kept, "an unverified file was deleted");
    assert!(!fixture.remote_exists(&file));
    assert_eq!(
        reads.load(std::sync::atomic::Ordering::Acquire),
        Fixture::LARGE_FILE_READS
    );
}
