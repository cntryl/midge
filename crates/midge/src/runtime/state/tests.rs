use super::*;
use cntryl_midge_core::types::EntryType;
use std::path::PathBuf;

mod frontier_authority;

struct RecoveryRangeBudgetBackend {
    inner: Arc<cntryl_midge_storage::cloud::MockCloudBackend>,
    ranges: std::sync::atomic::AtomicUsize,
    max_range_bytes: std::sync::atomic::AtomicU64,
}

impl cntryl_midge_storage::cloud::CloudReadCapability for RecoveryRangeBudgetBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get_with_metadata, submit_get);

    fn submit_get_range(
        &self,
        key: &str,
        start: u64,
        end: Option<u64>,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        self.inner.submit_get_range(key, start, end, callback);
    }

    fn submit_get_range_with_identity(
        &self,
        key: &str,
        start: u64,
        end: u64,
        expected: cntryl_midge_storage::StorageObjectMetadata,
        timeout: std::time::Duration,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        self.ranges
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.max_range_bytes
            .fetch_max(end - start, std::sync::atomic::Ordering::Relaxed);
        self.inner
            .submit_get_range_with_identity(key, start, end, expected, timeout, callback);
    }
}

impl cntryl_midge_storage::cloud::CloudWriteCapability for RecoveryRangeBudgetBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_put);
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability for RecoveryRangeBudgetBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_delete);
}

impl cntryl_midge_storage::cloud::CloudListCapability for RecoveryRangeBudgetBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
}

impl cntryl_midge_storage::cloud::CloudHeadCapability for RecoveryRangeBudgetBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_head);
}

impl cntryl_midge_storage::cloud::CloudBackend for RecoveryRangeBudgetBackend {}

fn live_frontier(manifest: &Manifest, cf_id: u32) -> u64 {
    match manifest.flush_frontiers().get(cf_id).unwrap() {
        cntryl_midge_durability::metadata::FamilyFrontier::Live { through_sequence } => {
            through_sequence
        }
        cntryl_midge_durability::metadata::FamilyFrontier::Dropped => {
            panic!("expected live family {cf_id}")
        }
    }
}

#[test]
fn should_report_family_frontiers_when_one_family_is_dropped() {
    // Arrange
    let mut state = RuntimeState::new(PathBuf::from("metrics-frontiers"), true);
    let family = state.create_cf("flushed".into()).unwrap();
    let idle = state.create_cf("idle".into()).unwrap();
    let output = cntryl_midge_durability::metadata::intent::FileMeta {
        name: "metrics.sst".into(),
        level: 0,
        size_bytes: 1,
        content_crc32c: None,
        cf_id: family,
        smallest_key: None,
        largest_key: None,
        smallest_seq: None,
        largest_seq: Some(3),
        key_bounds_complete: false,
        earliest_expiration_millis: None,
    };
    state
        .commit_flush_publication(family, 4, &output, 2, false)
        .unwrap();

    // Act
    let before_drop = state.runtime_metrics_snapshot();
    state
        .manifest
        .apply_edit(
            &cntryl_midge_durability::metadata::ManifestEdit::DropColumnFamilyAt {
                id: family,
                drop_sequence: 5,
                dropped_sst_names: Vec::new(),
            },
        )
        .unwrap();
    let after_drop = state.runtime_metrics_snapshot();

    // Assert
    assert_eq!(before_drop.manifest_flush_frontiers.get(&0), Some(&Some(0)));
    assert_eq!(
        before_drop.manifest_flush_frontiers.get(&idle),
        Some(&Some(0))
    );
    assert_eq!(
        before_drop.manifest_flush_frontiers.get(&family),
        Some(&Some(4))
    );
    assert_eq!(
        after_drop.manifest_flush_frontiers.get(&family),
        Some(&None)
    );
    assert_eq!(
        after_drop.manifest_flush_frontiers.get(&idle),
        Some(&Some(0))
    );
    assert!(!after_drop.manifest_flush_frontiers.contains_key(&99));
}

fn isolated_test_db_path() -> PathBuf {
    tempfile::tempdir().expect("temp dir").keep()
}

#[test]
fn should_rebuild_manifest_read_view_when_files_change_through_owner() {
    // Arrange
    let mut owner = ManifestRuntimeState::new(Manifest::default());
    let initial = owner.read_view_for(0);
    assert!(initial.pinned_sst_names().is_empty());
    assert!(owner.take_rebuilt_live_names().is_some());

    // Act
    owner.add_file(cntryl_midge_durability::metadata::FileMeta {
        name: "new.sst".to_owned(),
        cf_id: 0,
        ..cntryl_midge_durability::metadata::FileMeta::default()
    });
    let updated = owner.read_view_for(0);
    let rebuilt_live_names = owner.take_rebuilt_live_names();

    // Assert
    assert!(!Arc::ptr_eq(&initial, &updated));
    assert!(updated.pinned_sst_names().contains("new.sst"));
    assert!(rebuilt_live_names
        .expect("changed manifest must rebuild")
        .contains("new.sst"));
    assert!(owner.take_rebuilt_live_names().is_none());
}

#[test]
fn should_reuse_manifest_read_view_when_only_sequence_metadata_changes() {
    // Arrange
    let mut owner = ManifestRuntimeState::new(Manifest::default());
    let initial = owner.read_view_for(0);
    assert!(owner.take_rebuilt_live_names().is_some());

    // Act

    owner.set_next_sst_seq(0, 7);
    owner.advance_next_sst_seq(0, 8);
    owner.note_applied_journal_edit(9);
    owner.adopt_checkpoint(
        cntryl_midge_durability::metadata::persistence::WrittenCheckpoint {
            edit_checkpoint_id: 9,
            caller_was_current: true,
        },
    );
    owner
        .apply_edit(
            &cntryl_midge_durability::metadata::ManifestEdit::BumpNextSstSeq {
                cf_id: 0,
                next_seq: 10,
            },
        )
        .unwrap();
    let after_sequence = owner.read_view_for(0);

    // Assert
    assert!(Arc::ptr_eq(&initial, &after_sequence));
    assert!(owner.take_rebuilt_live_names().is_none());
    assert_eq!(live_frontier(&owner, 0), 0);
    assert_eq!(owner.next_sst_seqs.get(&0), Some(&10));
    assert_eq!(owner.edit_checkpoint_id, 9);
}

#[test]
fn should_rebuild_one_read_view_after_manifest_file_batch() {
    // Arrange
    let mut owner = ManifestRuntimeState::new(Manifest::default());
    let initial = owner.read_view_for(0);
    assert!(owner.take_rebuilt_live_names().is_some());
    let file = |name: &str| cntryl_midge_durability::metadata::FileMeta {
        name: name.to_string(),
        cf_id: 0,
        ..Default::default()
    };

    // Act
    owner
        .apply_edit(&cntryl_midge_durability::metadata::ManifestEdit::Batch(
            vec![
                cntryl_midge_durability::metadata::ManifestEdit::AddSst(file("first.sst")),
                cntryl_midge_durability::metadata::ManifestEdit::AddSst(file("second.sst")),
            ],
        ))
        .unwrap();
    let updated = owner.read_view_for(0);

    // Assert
    assert!(!Arc::ptr_eq(&initial, &updated));
    assert_eq!(updated.pinned_sst_names().len(), 2);
    assert!(owner.take_rebuilt_live_names().is_some());
    assert!(owner.take_rebuilt_live_names().is_none());
}

#[test]
#[cfg(feature = "failpoints")]
fn should_count_retained_recovery_files_when_startup_cleanup_fails() -> MidgeResult<()> {
    // Arrange
    let _test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let dir = tempfile::tempdir()?;
    let mut state = RuntimeState::new(dir.path().to_path_buf(), false);
    let retained = dir.path().join("cloud_recovery/wal/retained.wal");
    std::fs::create_dir_all(retained.parent().expect("WAL staging directory"))?;
    std::fs::write(&retained, [0x5A; 257])?;
    fail::cfg(
        "midge::recovery::inject_root_staging_delete_failure",
        "return",
    )
    .expect("configure cleanup failure");

    // Act
    state.cleanup_storage_residue();
    let bytes = state.retained_startup_scratch_bytes()?;
    fail::remove("midge::recovery::inject_root_staging_delete_failure");
    scenario.teardown();

    // Assert
    assert!(retained.exists());
    assert!(state.persistence_anomaly_detected());
    assert_eq!(bytes, 257);
    Ok(())
}

#[test]
fn should_count_startup_scratch_residue_without_counting_sst_or_wal_staging_twice(
) -> MidgeResult<()> {
    // Arrange
    let dir = tempfile::tempdir()?;
    let state = RuntimeState::new(dir.path().to_path_buf(), false);
    for (path, bytes) in [
        ("txn/one.run", 17),
        ("txn/one.ranges", 23),
        ("cloud_recovery/wal/recovered.wal", 19),
        ("manifest.json.tmp", 11),
        ("sst/.flush-staging/output.sst", 200),
        ("wal/current.wal", 100),
        ("cloud_store/sst/remote.sst", 400),
        ("thesis.tmp", 800),
        ("cloud_recovery/keys.txt", 1600),
    ] {
        let path = dir.path().join(path);
        std::fs::create_dir_all(path.parent().expect("file directory"))?;
        std::fs::write(path, vec![0x5A; bytes])?;
    }

    // Act
    let bytes = state.retained_startup_scratch_bytes()?;

    // Assert
    assert_eq!(bytes, 70);
    Ok(())
}

#[test]
fn should_recover_compaction_generation_from_reserved_sst_namespace_without_published_outputs() {
    // Arrange
    let mut manifest = cntryl_midge_durability::metadata::Manifest::default();
    manifest.next_sst_seqs.insert(0, 73);
    manifest.next_sst_seqs.insert(1, 91);

    // Act
    let generation = RuntimeState::manifest_compaction_output_generation_floor(&manifest);

    // Assert
    assert!(manifest.files.is_empty());
    assert_eq!(
        generation, 91,
        "recovery must not reuse names uploaded before manifest publication"
    );
}

fn write_valid_sst_for_recovery_test(
    state: &RuntimeState,
    name: &str,
    level: u32,
    key: &[u8],
    sequence: u64,
) -> cntryl_midge_durability::metadata::intent::FileMeta {
    write_sst_entries_for_recovery_test(state, name, level, &[(key, sequence)])
}

fn write_sst_entries_for_recovery_test(
    state: &RuntimeState,
    name: &str,
    level: u32,
    entries: &[(&[u8], u64)],
) -> cntryl_midge_durability::metadata::intent::FileMeta {
    use cntryl_midge_table::sst::SstFactory;

    let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(
        Arc::new(cntryl_midge_core::io::MockFs::new()),
        4096,
    );
    let mut writer = factory.create().expect("create recovery test SST");
    for (key, sequence) in entries {
        writer
            .add_with_meta(key, Some(b"value"), *sequence, EntryType::Put, None)
            .expect("write recovery test entry");
    }
    let bytes = writer.finish_bytes().expect("finish recovery test SST");
    std::fs::create_dir_all(state.host_sst_dir()).expect("create recovery test SST directory");
    std::fs::write(state.host_sst_dir().join(name), &bytes).expect("persist recovery test SST");

    cntryl_midge_durability::metadata::intent::FileMeta {
        name: name.to_string(),
        level,
        size_bytes: u64::try_from(bytes.len()).expect("SST length fits u64"),
        content_crc32c: Some(crc32c::crc32c(&bytes)),
        cf_id: 0,
        smallest_key: Some(entries.first().expect("nonempty entries").0.to_vec()),
        largest_key: Some(entries.last().expect("nonempty entries").0.to_vec()),
        smallest_seq: entries.iter().map(|(_, sequence)| *sequence).min(),
        largest_seq: entries.iter().map(|(_, sequence)| *sequence).max(),
        key_bounds_complete: true,
        earliest_expiration_millis: None,
    }
}

fn manifest_meta_for_recovery_test(
    file: &cntryl_midge_durability::metadata::intent::FileMeta,
) -> cntryl_midge_durability::metadata::FileMeta {
    cntryl_midge_durability::metadata::FileMeta {
        name: file.name.clone(),
        level: file.level,
        size_bytes: file.size_bytes,
        content_crc32c: file.content_crc32c,
        cf_id: file.cf_id,
        smallest_key: file.smallest_key.clone(),
        largest_key: file.largest_key.clone(),
        smallest_seq: file.smallest_seq,
        largest_seq: file.largest_seq,
        key_bounds_complete: file.key_bounds_complete,
        ..Default::default()
    }
}

#[test]
fn should_replay_published_compaction_from_remote_ssts_without_local_staging() {
    // Arrange
    let local_dir = tempfile::tempdir().expect("local recovery directory");
    let remote_dir = tempfile::tempdir().expect("remote recovery directory");
    let mut state = RuntimeState::new(local_dir.path().to_path_buf(), false);
    let remote_state = RuntimeState::new(remote_dir.path().to_path_buf(), false);
    let input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let input = write_valid_sst_for_recovery_test(&remote_state, &input_name, 0, b"a", 1);
    let output_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 2);
    let output = write_valid_sst_for_recovery_test(&remote_state, &output_name, 1, b"a", 1);
    state
        .manifest
        .test_mut()
        .files
        .push(manifest_meta_for_recovery_test(&input));
    state.intent_log.push(
        cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
            phase: PublicationPhase::ManifestPublished,
            cf_id: 0,
            removed: vec![input_name.clone()],
            added: vec![output],
        },
    );
    let remote = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(remote_dir.path())
            .expect("remote object storage"),
    );
    state.recovery_sst_fs = Some(Arc::new(
        cntryl_midge_storage::remote_sst::RemoteSstFs::new(
            Arc::clone(&state.fs),
            remote,
            std::time::Duration::from_secs(5),
        ),
    ));

    // Act
    state
        .replay_intent_log()
        .expect("replay remote publication");

    // Assert
    assert!(!state.manifest_has_file(&input_name));
    assert!(state.manifest_has_file(&output_name));
    assert!(state.intent_log.is_empty());
    assert!(!state.host_sst_dir().join(&output_name).exists());
    assert!(remote_state.host_sst_dir().join(&input_name).exists());
    assert!(remote_state.host_sst_dir().join(&output_name).exists());
}

#[test]
fn should_reject_corrupt_remote_publication_with_bounded_checksum_ranges() {
    // Arrange
    let local_dir = tempfile::tempdir().expect("local recovery directory");
    let mut state = RuntimeState::new(local_dir.path().to_path_buf(), false);
    let backend = Arc::new(RecoveryRangeBudgetBackend {
        inner: Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new()),
        ranges: std::sync::atomic::AtomicUsize::new(0),
        max_range_bytes: std::sync::atomic::AtomicU64::new(0),
    });
    let cloud = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        backend.clone(),
        "midge".into(),
    ));
    let name = cntryl_midge_core::cloud_layout::file_name(0, 0, 7);
    let corrupt_bytes = vec![0x5A; 3 * 1024 * 1024 + 19];
    let file_meta = cntryl_midge_durability::metadata::intent::FileMeta {
        name: name.clone(),
        level: 0,
        size_bytes: corrupt_bytes.len() as u64,
        content_crc32c: Some(crc32c::crc32c(&corrupt_bytes) ^ 1),
        cf_id: 0,
        smallest_key: None,
        largest_key: None,
        smallest_seq: Some(7),
        largest_seq: Some(7),
        key_bounds_complete: false,
        earliest_expiration_millis: None,
    };
    let (tx, rx) = std::sync::mpsc::channel();
    cloud.submit_put(
        &cntryl_midge_core::cloud_layout::object_key(&name),
        corrupt_bytes,
        Vec::new(),
        tx,
    );
    assert!(matches!(
        rx.recv().expect("upload"),
        cntryl_midge_storage::cloud::CloudEvent::Put {
            result: cntryl_midge_storage::cloud::CloudOutcome::Ok(()),
            ..
        }
    ));
    state
        .intent_log
        .push(cntryl_midge_durability::metadata::intent::IntentLogEntry::SstAdded { file_meta });
    state.recovery_sst_fs = Some(Arc::new(
        cntryl_midge_storage::remote_sst::RemoteSstFs::new(
            Arc::clone(&state.fs),
            cloud,
            std::time::Duration::from_secs(5),
        ),
    ));
    backend.inner.clear_history();

    // Act
    let error = state
        .replay_intent_log()
        .expect_err("reject publication checksum mismatch");

    // Assert
    assert!(error.to_string().contains("content CRC"), "{error}");
    assert!(
        backend.inner.get_downloads().is_empty(),
        "no whole-object GET is allowed"
    );
    assert_eq!(backend.ranges.load(std::sync::atomic::Ordering::Relaxed), 4);
    assert!(
        backend
            .max_range_bytes
            .load(std::sync::atomic::Ordering::Relaxed)
            <= 1024 * 1024
    );
    assert!(!state.manifest_has_file(&name));
    assert_eq!(state.intent_log.len(), 1);
    assert!(!state.host_sst_dir().join(name).exists());
}

#[test]
fn should_preserve_column_family_identity_given_sst_add_is_appended_to_manifest() {
    // Arrange
    let state = RuntimeState::new(isolated_test_db_path(), false);
    let file = cntryl_midge_durability::metadata::intent::FileMeta {
        name: "000042_00_00000000000000000001.sst".to_string(),
        level: 0,
        size_bytes: 437,
        content_crc32c: Some(0xA5A5_A5A5),
        cf_id: 42,
        smallest_key: Some(b"alpha".to_vec()),
        largest_key: Some(b"omega".to_vec()),
        smallest_seq: Some(7),
        largest_seq: Some(9),
        key_bounds_complete: true,
        earliest_expiration_millis: None,
    };

    // Act
    state
        .append_manifest_add_sst(&file)
        .expect("append SST manifest edit");
    let edits = cntryl_midge_durability::metadata::journal::replay_journal(&state.db_path)
        .expect("replay SST manifest edit");

    // Assert
    let [cntryl_midge_durability::metadata::ManifestEdit::AddSst(persisted)] = edits.as_slice()
    else {
        panic!("expected one persisted SST add edit: {edits:?}");
    };
    assert_eq!(persisted.cf_id, 42);
    assert_eq!(persisted.name, file.name);
    assert_eq!(persisted.smallest_key.as_deref(), Some(b"alpha".as_slice()));
    assert_eq!(persisted.largest_key.as_deref(), Some(b"omega".as_slice()));
}

fn grow_active_memtable(
    state: &mut RuntimeState,
    cf_id: cntryl_midge_core::types::ColumnFamilyId,
    target_bytes: usize,
) {
    let mut seq = 1_u64;
    while state
        .get_cf(cf_id)
        .expect("column family")
        .memtable
        .size_bytes()
        < target_bytes
    {
        let cf = state.get_cf(cf_id).expect("column family");
        cf.memtable
            .put_with_seq(
                format!("key_{seq:06}").into_bytes(),
                vec![0xA5; 128],
                seq,
                None,
            )
            .expect("seed memtable");
        seq += 1;
    }

    state.total_memtable_bytes = state
        .get_cf(cf_id)
        .expect("column family")
        .memtable
        .size_bytes();
}

// =========== ColumnFamilyState Tests ===========

#[test]
fn should_create_column_family_state_with_empty_memtables() {
    // Arrange
    let id = 42;
    let name = "test_cf".to_string();

    // Act
    let cf = ColumnFamilyState::new(id, name);

    // Assert
    assert_eq!(cf.memtable.size_bytes(), 0);
    assert!(cf.immutable_memtables.is_empty());
    assert_eq!(cf.active_memtable_started_in_segment, 1);
}

#[test]
fn should_select_due_pending_immutable_before_active_memtable() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.limits.memtable_flush_threshold = 1;
    let immutable = Arc::new(SkipListMemtable::new());
    immutable
        .put_with_seq(b"older".to_vec(), b"value".to_vec(), 1, None)
        .expect("seed immutable");
    let tracked = state
        .track_new_immutable_flush(0, Arc::clone(&immutable), 1)
        .expect("track immutable");
    state
        .mark_immutable_flush_failed(tracked.flush_id)
        .expect("mark failed");
    state.make_immutable_flush_retry_due(0);
    state
        .get_cf(0)
        .expect("default cf")
        .memtable
        .put_with_seq(b"newer".to_vec(), b"value".to_vec(), 2, None)
        .expect("seed active memtable");

    // Act
    let candidate = state
        .next_flush_candidate(EventualFlush::Disabled)
        .expect("pending immutable candidate");

    // Assert
    assert_eq!(candidate.cf_id, 0);
    assert_eq!(candidate.reason, FlushReason::PendingImmutable);
}

#[test]
fn should_cap_immutable_flush_retry_backoff_at_one_second() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    let immutable = Arc::new(SkipListMemtable::new());
    immutable
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)
        .expect("seed immutable");
    let tracked = state
        .track_new_immutable_flush(0, Arc::clone(&immutable), 1)
        .expect("track immutable");

    // Act
    let mut final_delay = Duration::ZERO;
    for _ in 0..32 {
        final_delay = state
            .mark_immutable_flush_failed(tracked.flush_id)
            .expect("mark failed");
        state.make_immutable_flush_retry_due(0);
        state.begin_next_immutable_flush().expect("begin retry");
    }

    // Assert
    assert_eq!(final_delay, MAX_FLUSH_RETRY_BACKOFF);
    assert!(
        state
            .flush_retry_deadline_timeout(|_, _| true)
            .is_none_or(|delay| delay <= MAX_FLUSH_RETRY_BACKOFF),
        "maintenance retry deadline must remain bounded"
    );
}

#[test]
fn should_select_size_threshold_flush_candidate_before_segment_gap_candidate() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.limits.memtable_flush_threshold = 4 * 1024;
    state.limits.memtable_size_limit = 1024 * 1024;
    state.wal.history = crate::runtime::wal_history::WalHistory::in_memory(0);
    crate::runtime::wal_history::fixture::rotate_to(
        &mut state.wal.history,
        state.limits.eventual_flush_segment_gap + 50,
    )
    .expect("rotate the WAL ledger");

    grow_active_memtable(&mut state, 0, 5 * 1024);

    let other_cf_id = state
        .create_cf("other".to_string())
        .expect("create other cf");
    {
        let cf_state = state.get_cf(other_cf_id).expect("other cf");
        cf_state
            .memtable
            .put_with_seq(b"other".to_vec(), b"value".to_vec(), 1, None)
            .expect("seed other cf");
    }
    state
        .get_cf_mut(other_cf_id)
        .expect("other cf")
        .active_memtable_started_in_segment = 1;

    let candidate = state
        .next_flush_candidate(EventualFlush::SegmentGap)
        .expect("flush candidate should exist");
    // Act
    // Assert
    assert_eq!(candidate.cf_id, 0);
    assert_eq!(candidate.reason, FlushReason::SizeThreshold);
}

#[test]
fn should_select_segment_gap_flush_candidate_when_gap_exceeded() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.limits.memtable_flush_threshold = 1024 * 1024;
    state.limits.memtable_size_limit = 1024 * 1024;
    state.wal.history = crate::runtime::wal_history::WalHistory::in_memory(0);
    crate::runtime::wal_history::fixture::rotate_to(
        &mut state.wal.history,
        state.limits.eventual_flush_segment_gap + 1,
    )
    .expect("rotate the WAL ledger");

    {
        let cf_state = state.get_cf(0).expect("default cf");
        cf_state
            .memtable
            .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)
            .expect("seed default cf");
    }
    state
        .get_cf_mut(0)
        .expect("default cf")
        .active_memtable_started_in_segment = 1;

    let candidate = state
        .next_flush_candidate(EventualFlush::SegmentGap)
        .expect("cloud gap flush candidate should exist");
    // Act
    // Assert
    assert_eq!(candidate.cf_id, 0);
    assert_eq!(candidate.reason, FlushReason::WalSegmentGap);
}

#[test]
fn should_not_select_segment_gap_flush_candidate_when_gap_mode_disabled() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.limits.memtable_flush_threshold = 1024 * 1024;
    state.limits.memtable_size_limit = 1024 * 1024;
    state.wal.history = crate::runtime::wal_history::WalHistory::in_memory(0);
    crate::runtime::wal_history::fixture::rotate_to(
        &mut state.wal.history,
        state.limits.eventual_flush_segment_gap + 10,
    )
    .expect("rotate the WAL ledger");

    {
        let cf_state = state.get_cf(0).expect("default cf");
        cf_state
            .memtable
            .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)
            .expect("seed default cf");
    }
    state
        .get_cf_mut(0)
        .expect("default cf")
        .active_memtable_started_in_segment = 1;

    // Act
    // Assert
    assert!(state
        .next_flush_candidate(EventualFlush::Disabled)
        .is_none());
}

#[test]
fn should_report_max_memtable_wal_segment_gap_for_non_empty_memtables() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.wal.history = crate::runtime::wal_history::WalHistory::in_memory(0);
    crate::runtime::wal_history::fixture::rotate_to(
        &mut state.wal.history,
        state.limits.eventual_flush_segment_gap + 20,
    )
    .expect("rotate the WAL ledger");

    {
        let cf_state = state.get_cf(0).expect("default cf");
        cf_state
            .memtable
            .put_with_seq(b"default".to_vec(), b"value".to_vec(), 1, None)
            .expect("seed default cf");
    }
    state
        .get_cf_mut(0)
        .expect("default cf")
        .active_memtable_started_in_segment = 10;

    let cf_id = state.create_cf("secondary".to_string()).expect("create cf");
    {
        let cf_state = state.get_cf(cf_id).expect("secondary cf");
        cf_state
            .memtable
            .put_with_seq(b"secondary".to_vec(), b"value".to_vec(), 2, None)
            .expect("seed secondary cf");
    }
    state
        .get_cf_mut(cf_id)
        .expect("secondary cf")
        .active_memtable_started_in_segment = 1;

    // Act
    // Assert
    assert_eq!(
        state.max_memtable_wal_segment_gap(),
        state.wal.open_segment().saturating_sub(1)
    );
}

#[test]
fn should_flush_but_not_hard_stall_when_active_memtable_exceeds_flush_threshold() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.limits.memtable_size_limit = 1024 * 1024;
    state.limits.memtable_flush_threshold = 4 * 1024;
    state.total_memtable_bytes = 0;

    grow_active_memtable(&mut state, 0, 5 * 1024);

    // Act
    // Assert
    assert_eq!(state.needs_flush(), Some(0));
    assert!(!state.should_hard_stall_writes(0));
    assert!(!state.should_stall_writes(0));
    assert!(!state.has_any_hard_write_stall());
}

#[test]
fn should_hard_stall_when_immutable_memtable_queue_is_full() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.limits.max_immutable_memtables = 1;
    state
        .get_cf_mut(0)
        .expect("default cf")
        .immutable_memtables
        .push(Arc::new(SkipListMemtable::new()));

    // Act
    // Assert
    assert!(state.is_immutable_memtable_queue_full(0));
    assert!(state.should_hard_stall_writes(0));
    assert!(state.has_any_hard_write_stall());
}

#[test]
fn should_derive_hard_l0_ceiling_from_capacity() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.limits.l0_compaction_trigger = 3;
    state.limits.max_immutable_memtables = 2;
    state.manifest.test_mut().files.extend((0..4).map(|index| {
        cntryl_midge_durability::metadata::FileMeta {
            name: format!("l0-{index}.sst"),
            level: 0,
            cf_id: 0,
            ..Default::default()
        }
    }));
    let immutable = Arc::new(SkipListMemtable::new());
    state
        .get_cf_mut(0)
        .expect("default cf")
        .immutable_memtables
        .push(immutable);

    // Act
    let ceiling = state.l0_hard_ceiling();
    let usage = state.l0_slot_usage(0);

    // Assert
    assert_eq!(ceiling, 6);
    assert_eq!(usage, 5);
    assert!(!state.has_critical_l0_debt(0));
}

#[test]
fn should_stall_next_write_after_active_generation_reserves_last_l0_slot() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.limits.l0_compaction_trigger = 1;
    state.limits.max_immutable_memtables = 1;
    state.limits.memtable_flush_threshold = 1;
    state.manifest.test_mut().files.extend((0..2).map(|index| {
        cntryl_midge_durability::metadata::FileMeta {
            name: format!("l0-{index}.sst"),
            level: 0,
            cf_id: 0,
            ..Default::default()
        }
    }));
    assert_eq!(state.l0_hard_ceiling(), 3);
    assert!(!state.l0_write_slot_unavailable(0));
    state
        .get_cf(0)
        .expect("default cf")
        .memtable
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)
        .expect("reserve active L0 generation");

    // Act
    let usage = state.l0_slot_usage(0);

    // Assert
    assert_eq!(usage, state.l0_hard_ceiling());
    assert!(state.l0_write_slot_unavailable(0));
    assert!(state.should_hard_stall_writes(0));
    assert!(state.has_any_hard_write_stall());
}

#[test]
fn should_hard_stall_when_total_memtable_memory_exceeds_limit() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.limits.memtable_flush_threshold = 1024;
    state.total_memtable_bytes = 2 * 1024;

    // Act
    // Assert
    assert!(state.is_total_memtable_hard_limit_exceeded());
    assert!(state.should_hard_stall_writes(0));
    assert!(state.has_any_hard_write_stall());
}

#[test]
fn should_recompute_total_memtable_bytes_from_all_memtables() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    let immutable = Arc::new(SkipListMemtable::new());
    immutable
        .put_with_seq(b"immutable".to_vec(), b"value".to_vec(), 1, None)
        .expect("seed immutable memtable");
    {
        let cf = state.get_cf_mut(0).expect("default cf");
        cf.memtable
            .put_with_seq(b"active".to_vec(), b"value".to_vec(), 2, None)
            .expect("seed active memtable");
        cf.immutable_memtables.push(Arc::clone(&immutable));
    }
    state.total_memtable_bytes = usize::MAX;

    // Act
    state.recompute_total_memtable_bytes();

    // Assert
    let cf = state.get_cf(0).expect("default cf");
    assert_eq!(
        state.total_memtable_bytes,
        cf.memtable.size_bytes() + immutable.size_bytes()
    );
}

#[test]
fn should_account_for_recovered_wal_memtable_bytes_when_reopening() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create recovery directory");
    let state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    cntryl_midge_durability::metadata::ManifestPersistence::save(temp_dir.path(), &state.manifest)
        .expect("persist manifest");
    drop(state);
    let record = cntryl_midge_durability::wal::WalRecord::new_cf(
        0,
        cntryl_midge_durability::wal::WalOpKind::Put,
        bytes::Bytes::from_static(b"recovered-key"),
        Some(bytes::Bytes::from(vec![0xA5; 4096])),
        1,
    );
    let payload =
        cntryl_midge_durability::wal::encoding::encode(&record).expect("encode WAL record");
    let mut frame = Vec::new();
    cntryl_midge_durability::wal::frame::append_frame(&mut frame, &payload)
        .expect("frame WAL record");
    // The record follows the open segment's header.
    let mut segment = std::fs::OpenOptions::new()
        .append(true)
        .open(
            temp_dir
                .path()
                .join("wal")
                .join(cntryl_midge_durability::wal::segment_file_name(1)),
        )
        .expect("open the retained WAL");
    std::io::Write::write_all(&mut segment, &frame).expect("write retained WAL");
    segment.sync_all().expect("sync retained WAL");

    // Act
    let reopened = RuntimeState::try_new(
        temp_dir.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .expect("recover state");

    // Assert
    let recovered_bytes = reopened
        .get_cf(0)
        .expect("default column family")
        .memtable
        .size_bytes();
    assert!(recovered_bytes > 0);
    assert_eq!(reopened.total_memtable_bytes, recovered_bytes);
}

#[test]
fn should_hard_stall_when_external_backpressure_sets_write_stalled() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.set_write_stalled(true);

    // Act
    // Assert
    assert!(state.should_hard_stall_writes(0));
    assert!(state.has_any_hard_write_stall());
    assert!(state.runtime_metrics_snapshot().write_stalled);
}

// =========== WalState Tests ===========

// Scope: `WalState`/`CompactionState`/`CloudState` are plain field bags with
// no invariant-enforcing methods of their own — the invariants that matter
// (segment rotation, compacting-SST bookkeeping, upload tracking) are
// exercised through the real actor/state methods elsewhere in this module
// and in src/runtime/actors/*. These tests are kept only to pin the
// documented default values, since a silent default change would be a
// behavioral regression on a fresh RuntimeState.
#[test]
fn should_initialize_wal_state_with_defaults() {
    // Arrange
    // (no setup)

    // Act
    let wal = WalState::new(crate::runtime::wal_history::WalHistory::in_memory(0));

    // Assert
    assert_eq!(wal.open_segment(), 1);
    assert_eq!(wal.frontiers.last_synced(), 0);
    assert_eq!(wal.pending_writes, 0);
    assert_eq!(wal.frontiers.local_durable(), 0);
    assert_eq!(wal.frontiers.cloud_durable(), 0);
}

// =========== CompactionState Tests ===========

#[test]
fn should_initialize_compaction_state() {
    // Arrange
    // (no setup)

    // Act
    let compaction = CompactionState::default();

    // Assert
    assert_eq!(compaction.compacting_ssts.len(), 0);
}

// =========== CloudState Tests ===========

#[test]
fn should_initialize_cloud_state() {
    // Arrange
    // (no setup)

    // Act
    let cloud = CloudState::default();

    // Assert
    assert_eq!(cloud.pending_uploads.len(), 0);
}

// =========== RuntimeState Tests ===========

#[test]
fn should_create_runtime_state_in_memory_mode() {
    // Arrange
    // (no setup)

    // Act
    let state = RuntimeState::new("/tmp/test_midge".into(), true);

    // Assert
    assert!(state.is_memory_mode());
    assert!(!state.compaction_enabled());
    assert_eq!(state.sequence, 0);
    assert_eq!(state.transaction_id_cursor_for_test(), 0);
    assert!(state.column_families.contains_key(&0)); // Default CF
    assert_eq!(state.column_families.len(), 1);
}

#[test]
fn should_enable_persistence_capabilities_in_durable_mode() {
    // Arrange
    let directory = tempfile::tempdir().expect("temp dir");

    // Act
    let state = RuntimeState::new(directory.path().to_path_buf(), false);

    // Assert
    assert!(!state.is_memory_mode());
    assert!(state.compaction_enabled());
}

#[test]
fn should_retain_timed_out_snapshots_when_enforcement_runs() {
    // Arrange
    let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
    state.snapshots.max_snapshot_lifetime = std::time::Duration::from_millis(0);
    assert!(state.register_snapshot(1, 10, vec!["001.sst".to_string()]));
    assert_eq!(state.snapshot_pins.active_count(), 1);
    std::thread::sleep(std::time::Duration::from_millis(1));

    // Act
    let timed_out = state.warn_timed_out_snapshots();

    // Assert
    assert_eq!(timed_out, 1);
    assert_eq!(state.snapshot_pins.active_count(), 1);
    assert_eq!(state.oldest_active_snapshot_sequence(), Some(10));
    assert!(state.get_pinned_sst_names().contains("001.sst"));
}

#[test]
fn should_preserve_non_expired_snapshots_when_enforcement_runs() {
    // Arrange
    let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
    state.snapshots.max_snapshot_lifetime = std::time::Duration::from_hours(1);
    assert!(state.register_snapshot(2, 11, vec!["002.sst".to_string()]));

    // Act
    let timed_out = state.warn_timed_out_snapshots();

    // Assert
    assert_eq!(timed_out, 0);
    assert_eq!(state.snapshot_pins.active_count(), 1);
}

#[test]
fn should_prune_recent_delete_ranges_when_no_active_snapshots() {
    // Arrange
    let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
    state.record_delete_range(0, b"a", b"z", 10);

    // Act
    state.prune_recent_delete_ranges_by_snapshot_horizon();

    // Assert
    assert!(state.recent_delete_ranges.is_empty());
}

#[test]
fn should_retain_only_delete_ranges_newer_than_oldest_snapshot_when_pruning() {
    // Arrange
    let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
    assert!(state.register_snapshot(100, 20, vec![]));
    assert!(state.register_snapshot(101, 40, vec![]));

    state.recent_delete_ranges.push(RecentDeleteRange {
        cf_id: 0,
        start_key: b"a".to_vec(),
        end_key: b"c".to_vec(),
        sequence: 10,
    });
    state.recent_delete_ranges.push(RecentDeleteRange {
        cf_id: 0,
        start_key: b"c".to_vec(),
        end_key: b"e".to_vec(),
        sequence: 21,
    });
    state.recent_delete_ranges.push(RecentDeleteRange {
        cf_id: 0,
        start_key: b"e".to_vec(),
        end_key: b"g".to_vec(),
        sequence: 35,
    });

    // Act
    state.prune_recent_delete_ranges_by_snapshot_horizon();

    // Assert
    assert_eq!(state.recent_delete_ranges.len(), 2);
    assert!(state
        .recent_delete_ranges
        .iter()
        .all(|entry| entry.sequence > 20));
}

#[test]
fn should_increment_sequence_numbers_monotonically() {
    // Arrange
    let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
    let initial = state.sequence;

    // Act
    let seq1 = state.next_sequence();
    let seq2 = state.next_sequence();
    let seq3 = state.next_sequence();

    // Assert
    assert_eq!(seq1, initial + 1);
    assert_eq!(seq2, initial + 2);
    assert_eq!(seq3, initial + 3);
    assert!(seq1 < seq2 && seq2 < seq3);
}

#[test]
fn should_increment_transaction_ids_monotonically() {
    // Arrange
    let mut state = RuntimeState::new("/tmp/test_midge".into(), true);

    // Act
    let txn1 = state.next_txn_id().expect("first transaction ID");
    let txn2 = state.next_txn_id().expect("second transaction ID");
    let txn3 = state.next_txn_id().expect("third transaction ID");

    // Assert
    assert_eq!(txn1, 1);
    assert_eq!(txn2, 2);
    assert_eq!(txn3, 3);
    assert!(txn1 < txn2 && txn2 < txn3);
}

#[test]
fn should_reject_transaction_id_exhaustion_without_reusing_identity() {
    // Arrange
    let mut state = RuntimeState::new("/tmp/test_midge_txn_id_exhaustion".into(), true);
    state.set_transaction_id_cursor_for_test(u64::MAX);

    // Act
    let result = state.next_txn_id();

    // Assert
    assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(state.transaction_id_cursor_for_test(), u64::MAX);
}

#[test]
fn should_create_new_column_family() {
    // Arrange
    let mut state = RuntimeState::new("/tmp/test_midge".into(), true);

    // Act
    let cf_id = state
        .create_cf("test_cf".to_string())
        .expect("create_cf should succeed");

    // Assert
    assert_eq!(cf_id, 1); // After default (0)
    assert!(state.column_families.contains_key(&cf_id));
    let cf = state.get_cf(cf_id).expect("Created CF should exist");
    assert_eq!(cf.memtable.size_bytes(), 0);
    assert!(cf.immutable_memtables.is_empty());
}

#[test]
fn should_get_column_family_by_id() {
    // Arrange
    let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
    state
        .create_cf("my_cf".to_string())
        .expect("create_cf should succeed");

    // Act
    let cf = state.get_cf(1);

    // Assert
    assert!(cf.is_some());
    assert_eq!(cf.unwrap().memtable.size_bytes(), 0);
}

#[test]
fn should_return_none_for_nonexistent_column_family() {
    // Arrange
    let state = RuntimeState::new("/tmp/test_midge".into(), true);

    // Act
    // (none)

    // Assert
    assert!(state.get_cf(999).is_none());
}

#[test]
fn should_get_mutable_column_family() {
    // Arrange
    let mut state = RuntimeState::new("/tmp/test_midge".into(), true);
    state
        .create_cf("mutable_cf".to_string())
        .expect("create_cf should succeed");

    // Act
    {
        let cf_mut = state.get_cf_mut(1).expect("get_cf_mut should succeed");
        cf_mut
            .immutable_memtables
            .push(Arc::new(SkipListMemtable::new()));
    }

    // Assert
    let cf = state.get_cf(1).expect("CF should exist");
    assert_eq!(cf.immutable_memtables.len(), 1);
}

#[test]
fn should_leave_the_intent_log_unchanged_when_the_writer_lost_its_authority() {
    // Arrange: a recorded intent, then a successor takes the database over.
    let dir = tempfile::tempdir().expect("temp dir");
    let mut state = RuntimeState::new(dir.path().to_path_buf(), false);
    let input = |sequence| vec![cntryl_midge_core::cloud_layout::file_name(0, 0, sequence)];
    state
        .record_compaction_publication_intent(0, input(1), Vec::new())
        .expect("record an intent as the owner");
    let log = dir
        .path()
        .join(cntryl_midge_durability::metadata::files::INTENT_LOG);
    let before = std::fs::read(&log).expect("read intent log");
    state
        .manifest_store
        .set_write_authority(Some(Arc::new(|_: &mut dyn FnMut()| {
            Err(MidgeError::Fenced("the lease moved to a successor".into()))
        })));

    // Act
    let recorded = state.record_compaction_publication_intent(0, input(2), Vec::new());

    // Assert
    assert!(
        matches!(recorded, Err(MidgeError::Fenced(_))),
        "{recorded:?}"
    );
    assert_eq!(std::fs::read(&log).expect("read intent log"), before);
    assert_eq!(state.intent_log.len(), 1);
}

#[test]
fn should_load_intent_log_on_startup() {
    // Arrange: write an intent file to the test dir and then create RuntimeState
    let directory = tempfile::tempdir().expect("create test dir");
    let test_dir = directory.path();
    cntryl_midge_durability::metadata::ensure_or_create_format_marker(
        &cntryl_midge_core::io::real::test_root(test_dir),
        test_dir,
    )
    .expect("create format marker");

    let intents = vec![
        cntryl_midge_durability::metadata::intent::IntentLogEntry::WalSynced {
            segment_id: 2,
            seqno: 99,
        },
    ];
    cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::save(
        test_dir, &intents,
    )
    .expect("save intents");

    // Act: create runtime state for that path (not memory mode)
    let state = RuntimeState::new(test_dir.to_path_buf(), false);

    // Assert: intent log was loaded
    assert!(
        !state.intent_log.is_empty(),
        "intent log should be loaded from disk"
    );
    assert!(
        matches!(
            state.intent_log[0],
            cntryl_midge_durability::metadata::intent::IntentLogEntry::WalSynced {
                segment_id: 2,
                seqno: 99
            }
        ),
        "expected WalSynced entry with segment_id=2, seqno=99, got: {:?}",
        state.intent_log[0]
    );
}

#[test]
fn should_replay_intent_log_idempotently_given_duplicate_publish_intents_when_reopening() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create duplicate-intent directory");
    let state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let sst_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 17);
    let file_meta = write_valid_sst_for_recovery_test(&state, &sst_name, 0, b"value", 17);
    let duplicate = cntryl_midge_durability::metadata::intent::IntentLogEntry::SstAdded {
        file_meta: file_meta.clone(),
    };
    cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::save(
        temp_dir.path(),
        &[duplicate.clone(), duplicate],
    )
    .expect("persist duplicate publication intents");
    drop(state);

    // Act
    let mut reopened = RuntimeState::try_new(
        temp_dir.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .expect("reopen duplicate intent log");
    assert_eq!(reopened.intent_log.len(), 2);
    reopened
        .replay_intent_log()
        .expect("replay duplicate intents");
    drop(reopened);
    let mut second_reopen = RuntimeState::try_new(
        temp_dir.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .expect("reopen after idempotent replay");
    second_reopen
        .replay_intent_log()
        .expect("empty replay remains idempotent");

    // Assert
    assert_eq!(
        second_reopen
            .manifest
            .files
            .iter()
            .filter(|file| file.name == sst_name)
            .count(),
        1,
        "duplicate publication intents must produce one manifest owner"
    );
    assert!(second_reopen.intent_log.is_empty());
    assert!(second_reopen.host_sst_dir().join(sst_name).exists());
}

#[test]
fn should_sweep_non_authoritative_flush_staging_during_startup_cleanup() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create state directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let staging_dir = state.host_sst_dir().join(".flush-staging");
    std::fs::create_dir_all(&staging_dir).expect("create flush staging directory");
    std::fs::write(staging_dir.join("1-1.sst"), b"unpublished")
        .expect("write abandoned staging file");

    // Act
    state.cleanup_storage_residue();

    // Assert
    assert!(
        !staging_dir.exists(),
        "startup cleanup must remove the entire non-authoritative staging tree"
    );
    assert!(!state.persistence_anomaly_detected());
}

#[test]
fn should_sweep_non_authoritative_overlap_repair_runs_during_startup_cleanup() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create state directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let repair_dir = state.host_sst_dir().join(".compaction-repair");
    std::fs::create_dir_all(&repair_dir).expect("create repair scratch directory");
    std::fs::write(repair_dir.join("abandoned.sst"), b"non-authoritative")
        .expect("write abandoned repair run");

    // Act
    state.cleanup_storage_residue();

    // Assert
    assert!(!repair_dir.exists());
    assert!(!state.persistence_anomaly_detected());
}

#[test]
fn should_not_apply_wal_record_given_unknown_column_family_when_recovering() {
    // Arrange
    let mut column_families = HashMap::new();
    column_families.insert(0, ColumnFamilyState::new(0, "default".to_string()));
    let mut recovered = HashMap::new();
    recovered.insert(99, Arc::new(SkipListMemtable::new()));

    // Act
    RuntimeState::apply_recovered_memtables(&mut column_families, recovered);

    // Assert
    assert!(!column_families.contains_key(&99));
    assert!(column_families.contains_key(&0));
}

#[test]
fn should_not_mutate_compaction_intent_when_persistence_rejects_output() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create compaction intent directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let invalid_output = cntryl_midge_durability::metadata::intent::FileMeta {
        name: "../escape.sst".to_string(),
        level: 1,
        size_bytes: 1,
        content_crc32c: None,
        cf_id: 0,
        smallest_key: None,
        largest_key: None,
        smallest_seq: None,
        largest_seq: None,
        key_bounds_complete: false,
        earliest_expiration_millis: None,
    };

    // Act
    let result = state.record_compaction_publication_intent(0, Vec::new(), vec![invalid_output]);

    // Assert
    assert!(result.is_err(), "unsafe output name must be rejected");
    assert!(
        state.intent_log.is_empty(),
        "failed intent persistence must not mutate in-memory state"
    );
}

#[test]
fn should_roll_back_output_durable_compaction_when_manifest_is_still_prepublication() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create recovery directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let output_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 2);
    let input = write_valid_sst_for_recovery_test(&state, &input_name, 0, b"input", 1);
    let output = write_valid_sst_for_recovery_test(&state, &output_name, 1, b"input", 2);
    state
        .manifest
        .test_mut()
        .files
        .push(manifest_meta_for_recovery_test(&input));
    state
        .append_intent(
            cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                phase: PublicationPhase::OutputDurable,
                cf_id: 0,
                removed: vec![input_name.clone()],
                added: vec![output],
            },
        )
        .expect("persist output-durable intent");

    // Act
    state.replay_intent_log().expect("replay intent");

    // Assert
    assert!(state.manifest_has_file(&input_name));
    assert!(!state.manifest_has_file(&output_name));
    assert!(state.host_sst_dir().join(&input_name).exists());
    assert!(!state.host_sst_dir().join(&output_name).exists());
}

#[derive(Debug, Clone, Copy)]
enum CompactionPublicationCrashPoint {
    OutputDurability,
    IntentDurability,
    PartialMirror,
    CompleteMirror,
    ManifestSwitch,
    SnapshotPublication,
    InputGc,
    IntentClear,
}

impl CompactionPublicationCrashPoint {
    const ALL: [Self; 8] = [
        Self::OutputDurability,
        Self::IntentDurability,
        Self::PartialMirror,
        Self::CompleteMirror,
        Self::ManifestSwitch,
        Self::SnapshotPublication,
        Self::InputGc,
        Self::IntentClear,
    ];

    fn manifest_published(self) -> bool {
        matches!(
            self,
            Self::ManifestSwitch | Self::SnapshotPublication | Self::InputGc | Self::IntentClear
        )
    }

    fn intent_phase(self) -> Option<PublicationPhase> {
        match self {
            Self::OutputDurability | Self::IntentClear => None,
            Self::IntentDurability | Self::PartialMirror | Self::CompleteMirror => {
                Some(PublicationPhase::OutputDurable)
            }
            Self::ManifestSwitch => Some(PublicationPhase::OutputDurable),
            Self::SnapshotPublication | Self::InputGc => Some(PublicationPhase::ManifestPublished),
        }
    }

    fn mirrored_output_count(self) -> usize {
        match self {
            Self::OutputDurability | Self::IntentDurability => 0,
            Self::PartialMirror => 1,
            Self::CompleteMirror
            | Self::ManifestSwitch
            | Self::SnapshotPublication
            | Self::InputGc
            | Self::IntentClear => 2,
        }
    }

    fn inputs_garbage_collected(self) -> bool {
        matches!(self, Self::InputGc | Self::IntentClear)
    }
}

fn persist_proof_mirror(
    state: &RuntimeState,
    mirror_dir: &std::path::Path,
    outputs: &[cntryl_midge_durability::metadata::intent::FileMeta],
    output_count: usize,
) -> HashSet<String> {
    std::fs::create_dir_all(mirror_dir).expect("create proof mirror directory");
    for output in outputs.iter().take(output_count) {
        std::fs::copy(
            state.host_sst_dir().join(&output.name),
            mirror_dir.join(&output.name),
        )
        .expect("persist proof mirrored output");
    }
    std::fs::read_dir(mirror_dir)
        .expect("read proof mirror directory")
        .map(|entry| {
            entry
                .expect("read proof mirror entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect()
}

fn write_compaction_publication_fixture(
    state: &RuntimeState,
    input_names: &[String; 2],
    output_names: &[String; 2],
    repair: bool,
) -> (
    [cntryl_midge_durability::metadata::intent::FileMeta; 2],
    [cntryl_midge_durability::metadata::intent::FileMeta; 2],
) {
    if repair {
        (
            [
                write_sst_entries_for_recovery_test(
                    state,
                    &input_names[0],
                    1,
                    &[(b"a", 1), (b"z", 1)],
                ),
                write_valid_sst_for_recovery_test(state, &input_names[1], 1, b"m", 2),
            ],
            [
                write_sst_entries_for_recovery_test(
                    state,
                    &output_names[0],
                    1,
                    &[(b"a", 1), (b"m", 2)],
                ),
                write_valid_sst_for_recovery_test(state, &output_names[1], 1, b"z", 1),
            ],
        )
    } else {
        (
            [
                write_valid_sst_for_recovery_test(state, &input_names[0], 0, b"a", 1),
                write_valid_sst_for_recovery_test(state, &input_names[1], 0, b"z", 2),
            ],
            [
                write_valid_sst_for_recovery_test(state, &output_names[0], 1, b"a", 3),
                write_valid_sst_for_recovery_test(state, &output_names[1], 1, b"z", 3),
            ],
        )
    }
}

#[test]
fn should_replay_every_compaction_publication_crash_point_to_complete_authority() {
    for repair in [false, true] {
        for crash_point in CompactionPublicationCrashPoint::ALL {
            // Arrange
            let temp_dir = tempfile::tempdir().expect("create publication crash directory");
            let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
            let input_level = u32::from(repair);
            let input_names = [
                cntryl_midge_core::cloud_layout::file_name(0, input_level, 1),
                cntryl_midge_core::cloud_layout::file_name(0, input_level, 2),
            ];
            let output_names = [
                cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 3, 0),
                cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 3, 1),
            ];
            let (inputs, outputs) =
                write_compaction_publication_fixture(&state, &input_names, &output_names, repair);
            let old_authority = inputs
                .iter()
                .map(|file| file.name.clone())
                .collect::<HashSet<_>>();
            let new_authority = outputs
                .iter()
                .map(|file| file.name.clone())
                .collect::<HashSet<_>>();
            state.manifest.test_mut().files = if crash_point.manifest_published() {
                outputs
                    .iter()
                    .map(manifest_meta_for_recovery_test)
                    .collect()
            } else {
                inputs.iter().map(manifest_meta_for_recovery_test).collect()
            };
            cntryl_midge_durability::metadata::ManifestPersistence::save(
                temp_dir.path(),
                &state.manifest,
            )
            .expect("persist crash-point manifest");
            if let Some(phase) = crash_point.intent_phase() {
                state
                    .append_intent(cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                        phase,
                        cf_id: 0,
                        removed: input_names.to_vec(),
                        added: outputs.to_vec(),
                    })
                    .expect("persist crash-point intent");
            }
            if crash_point.inputs_garbage_collected() {
                for input_name in &input_names {
                    std::fs::remove_file(state.host_sst_dir().join(input_name))
                        .expect("remove garbage-collected proof input");
                }
            }
            let mirror_dir = temp_dir.path().join("proof-cloud-mirror");
            let mirrored_output_count = crash_point.mirrored_output_count();
            let mirrored_names =
                persist_proof_mirror(&state, &mirror_dir, &outputs, mirrored_output_count);
            assert_eq!(mirrored_names.len(), mirrored_output_count);
            assert!(mirrored_names.is_subset(&new_authority));
            drop(state);

            // Act
            let mut reopened = RuntimeState::try_new(
                temp_dir.path(),
                false,
                cntryl_midge_durability::RecoveryPolicy::Strict,
            )
            .expect("reopen crash-point state");
            reopened
                .replay_intent_log()
                .expect("replay crash-point intent");
            let recovered_authority = reopened
                .manifest
                .files
                .iter()
                .map(|file| file.name.clone())
                .collect::<HashSet<_>>();

            // Assert
            let expected = if crash_point.manifest_published() {
                &new_authority
            } else {
                &old_authority
            };
            assert_eq!(
                &recovered_authority, expected,
                "partial authority recovered after {crash_point:?}"
            );
            assert!(recovered_authority == old_authority || recovered_authority == new_authority);
            if repair {
                assert_eq!(
                    reopened.manifest.read_view_for(0).is_level_quarantined(1),
                    !crash_point.manifest_published(),
                    "repair read selection changed before complete publication at {crash_point:?}"
                );
            }
            assert_eq!(
                std::fs::read_dir(&mirror_dir)
                    .expect("re-read proof mirror directory")
                    .count(),
                mirrored_output_count,
                "object mirroring alone changed authority at {crash_point:?}"
            );
        }
    }
}

#[test]
fn should_retain_inputs_for_output_durable_remove_only_compaction_after_crash() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create recovery directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let input = write_valid_sst_for_recovery_test(&state, &input_name, 0, b"deleted", 1);
    state
        .manifest
        .test_mut()
        .files
        .push(manifest_meta_for_recovery_test(&input));
    cntryl_midge_durability::metadata::ManifestPersistence::save(temp_dir.path(), &state.manifest)
        .expect("persist prepublication manifest");
    state
        .append_intent(
            cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                phase: PublicationPhase::OutputDurable,
                cf_id: 0,
                removed: vec![input_name.clone()],
                added: Vec::new(),
            },
        )
        .expect("persist remove-only output intent");
    drop(state);

    // Act
    let mut reopened = RuntimeState::try_new(
        temp_dir.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .expect("reopen state");
    reopened.replay_intent_log().expect("replay intent");

    // Assert
    assert!(reopened.manifest_has_file(&input_name));
    assert!(reopened.host_sst_dir().join(input_name).exists());
}

/// A crash after a flush reached the manifest and compaction replaced its
/// file, but before the flush record was cleared. The file is still on disk.
fn state_with_replaced_flush_output(
    root: &std::path::Path,
    frontier: u64,
) -> (RuntimeState, String) {
    let mut state = RuntimeState::new(root.to_path_buf(), false);
    let name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let output = write_valid_sst_for_recovery_test(&state, &name, 0, b"deleted-later", 1);
    if frontier > 0 {
        let published = cntryl_midge_durability::metadata::ManifestEdit::Batch(vec![
            cntryl_midge_durability::metadata::ManifestEdit::BumpNextSstSeq {
                cf_id: 0,
                next_seq: 2,
            },
            cntryl_midge_durability::metadata::ManifestEdit::AddSst((&output).into()),
            cntryl_midge_durability::metadata::ManifestEdit::AdvanceFlushFrontier {
                cf_id: 0,
                freeze_sequence: frontier,
            },
        ]);
        let edit = state.manifest.prepare_edit(&published);
        edit.expect("publish flush").commit();
        state.manifest.test_mut().files.clear();
    }
    cntryl_midge_durability::metadata::ManifestPersistence::save(root, &state.manifest)
        .expect("persist manifest");
    state
        .append_intent(
            cntryl_midge_durability::metadata::intent::IntentLogEntry::FlushPublish {
                phase: PublicationPhase::ManifestPublished,
                cf_id: 0,
                sequence: 1,
                file_meta: output,
            },
        )
        .expect("persist flush record");
    drop(state);
    let reopened =
        RuntimeState::try_new(root, false, cntryl_midge_durability::RecoveryPolicy::Strict)
            .expect("reopen state");
    (reopened, name)
}

#[test]
fn should_not_restore_a_flushed_file_when_compaction_already_replaced_it() {
    // Arrange: the durable frontier covers the flush.
    let directory = tempfile::tempdir().expect("create recovery directory");
    let (mut state, name) = state_with_replaced_flush_output(directory.path(), 1);

    // Act
    let proofs = crate::runtime::cloud_startup::CloudStartupRecovery::cloud_recovery_sst_proofs_for_intent_replay(&state);
    state.replay_intent_log().expect("replay flush record");

    // Assert: restoring it could bring back keys that were deleted since.
    assert!(!state.manifest_has_file(&name));
    assert!(proofs.is_empty(), "startup must not require the old file");
}

#[test]
fn should_not_restore_a_flushed_file_when_its_family_was_dropped() {
    // Arrange: the family was dropped before the flush record was cleared.
    use cntryl_midge_durability::metadata::intent::IntentLogEntry;
    let directory = tempfile::tempdir().expect("create recovery directory");
    let mut state = RuntimeState::new(directory.path().to_path_buf(), false);
    let manifest = state.manifest.test_mut();
    let cf_id = manifest.create_column_family("dropped".to_string());
    assert!(manifest.delete_column_family_with_reclamation(cf_id, 1, Vec::new()));
    let name = cntryl_midge_core::cloud_layout::file_name(cf_id, 0, 1);
    let mut output = write_valid_sst_for_recovery_test(&state, &name, 0, b"dropped", 1);
    output.cf_id = cf_id;
    cntryl_midge_durability::metadata::ManifestPersistence::save(directory.path(), &state.manifest)
        .expect("persist manifest");
    state
        .append_intent(IntentLogEntry::FlushPublish {
            phase: PublicationPhase::ManifestPublished,
            cf_id,
            sequence: 1,
            file_meta: output,
        })
        .expect("persist flush record");
    drop(state);
    let policy = cntryl_midge_durability::RecoveryPolicy::Strict;
    let mut reopened =
        RuntimeState::try_new(directory.path(), false, policy).expect("reopen state");

    // Act
    let proofs = crate::runtime::cloud_startup::CloudStartupRecovery::cloud_recovery_sst_proofs_for_intent_replay(&reopened);
    let replay = reopened.replay_intent_log();

    // Assert
    assert!(replay.is_ok(), "{replay:?}");
    assert!(!reopened.manifest_has_file(&name));
    assert!(proofs.is_empty(), "startup must not require the old file");
}

#[test]
fn should_restore_a_flushed_file_when_the_frontier_does_not_cover_it() {
    // Arrange: the manifest never recorded the flush.
    let directory = tempfile::tempdir().expect("create recovery directory");
    let (mut state, name) = state_with_replaced_flush_output(directory.path(), 0);

    // Act
    let proofs = crate::runtime::cloud_startup::CloudStartupRecovery::cloud_recovery_sst_proofs_for_intent_replay(&state);
    state.replay_intent_log().expect("replay flush record");

    // Assert
    assert!(state.manifest_has_file(&name));
    assert_eq!(proofs.len(), 1);
}

#[test]
fn should_publish_remove_only_compaction_after_manifest_phase_crash() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create recovery directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let input = write_valid_sst_for_recovery_test(&state, &input_name, 0, b"deleted", 1);
    state
        .manifest
        .test_mut()
        .files
        .push(manifest_meta_for_recovery_test(&input));
    cntryl_midge_durability::metadata::ManifestPersistence::save(temp_dir.path(), &state.manifest)
        .expect("persist prepublication manifest");
    state
        .append_intent(
            cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                phase: PublicationPhase::ManifestPublished,
                cf_id: 0,
                removed: vec![input_name.clone()],
                added: Vec::new(),
            },
        )
        .expect("persist remove-only publication intent");
    drop(state);

    // Act
    let mut reopened = RuntimeState::try_new(
        temp_dir.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .expect("reopen state");
    reopened.replay_intent_log().expect("replay intent");

    // Assert
    assert!(!reopened.manifest_has_file(&input_name));
    assert!(!reopened.host_sst_dir().join(input_name).exists());
}

#[test]
fn should_supersede_stale_output_durable_intent_when_retrying_same_compaction_inputs() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create recovery directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let first_output = cntryl_midge_durability::metadata::intent::FileMeta {
        name: cntryl_midge_core::cloud_layout::file_name(0, 1, 2),
        level: 1,
        size_bytes: 1,
        content_crc32c: None,
        cf_id: 0,
        smallest_key: Some(b"a".to_vec()),
        largest_key: Some(b"a".to_vec()),
        smallest_seq: Some(2),
        largest_seq: Some(2),
        key_bounds_complete: true,
        earliest_expiration_millis: None,
    };
    let retry_output = cntryl_midge_durability::metadata::intent::FileMeta {
        name: cntryl_midge_core::cloud_layout::file_name(0, 1, 3),
        level: 1,
        size_bytes: 1,
        content_crc32c: None,
        cf_id: 0,
        smallest_key: Some(b"a".to_vec()),
        largest_key: Some(b"a".to_vec()),
        smallest_seq: Some(3),
        largest_seq: Some(3),
        key_bounds_complete: true,
        earliest_expiration_millis: None,
    };
    state
        .record_compaction_publication_intent(0, vec![input_name.clone()], vec![first_output])
        .expect("persist first compaction intent");

    // Act
    state
        .record_compaction_publication_intent(0, vec![input_name], vec![retry_output.clone()])
        .expect("persist retry compaction intent");

    // Assert
    let compaction_intents: Vec<_> = state
        .intent_log
        .iter()
        .filter_map(|entry| match entry {
            cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                added,
                ..
            } => Some(added),
            _ => None,
        })
        .collect();
    assert_eq!(compaction_intents.len(), 1);
    assert_eq!(compaction_intents[0][0].name, retry_output.name);
}

#[test]
fn should_keep_distinct_remove_only_compaction_intents_for_distinct_inputs() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create intent directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let first_input = cntryl_midge_core::cloud_layout::file_name(0, 6, 1);
    let second_input = cntryl_midge_core::cloud_layout::file_name(0, 6, 2);
    state
        .record_compaction_publication_intent(0, vec![first_input.clone()], Vec::new())
        .expect("persist first remove-only intent");

    // Act
    state
        .record_compaction_publication_intent(0, vec![second_input.clone()], Vec::new())
        .expect("persist independent remove-only intent");

    // Assert
    let removed_sets: Vec<_> = state
        .intent_log
        .iter()
        .filter_map(|entry| match entry {
            cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                removed,
                ..
            } => Some(removed.as_slice()),
            _ => None,
        })
        .collect();
    assert_eq!(removed_sets.len(), 2);
    assert!(removed_sets.contains(&[first_input].as_slice()));
    assert!(removed_sets.contains(&[second_input].as_slice()));
}

#[test]
fn should_recover_published_retry_when_legacy_stale_intent_precedes_it() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create recovery directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let stale_output_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 2);
    let retry_output_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 3);
    let stale_output = write_valid_sst_for_recovery_test(&state, &stale_output_name, 1, b"key", 2);
    let retry_output = write_valid_sst_for_recovery_test(&state, &retry_output_name, 1, b"key", 3);
    state
        .manifest
        .test_mut()
        .files
        .push(manifest_meta_for_recovery_test(&retry_output));
    state
        .append_intent(
            cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                phase: PublicationPhase::OutputDurable,
                cf_id: 0,
                removed: vec![input_name.clone()],
                added: vec![stale_output],
            },
        )
        .expect("persist stale intent");
    state
        .append_intent(
            cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                phase: PublicationPhase::OutputDurable,
                cf_id: 0,
                removed: vec![input_name],
                added: vec![retry_output],
            },
        )
        .expect("persist published retry intent");

    // Act
    state
        .replay_intent_log()
        .expect("published retry should disambiguate stale output");

    // Assert
    assert!(!state.host_sst_dir().join(stale_output_name).exists());
    assert!(state.host_sst_dir().join(retry_output_name).exists());
    assert!(state.intent_log.is_empty());
}

#[test]
fn should_recover_manifest_published_retry_when_it_precedes_stale_output_intent() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create recovery directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let stale_output_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 2);
    let retry_output_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 3);
    let input = write_valid_sst_for_recovery_test(&state, &input_name, 0, b"key", 1);
    let stale_output = write_valid_sst_for_recovery_test(&state, &stale_output_name, 1, b"key", 2);
    let retry_output = write_valid_sst_for_recovery_test(&state, &retry_output_name, 1, b"key", 3);
    state
        .manifest
        .test_mut()
        .files
        .push(manifest_meta_for_recovery_test(&input));
    state
        .append_intent(
            cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                phase: PublicationPhase::ManifestPublished,
                cf_id: 0,
                removed: vec![input_name.clone()],
                added: vec![retry_output],
            },
        )
        .expect("persist published retry intent");
    state
        .append_intent(
            cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                phase: PublicationPhase::OutputDurable,
                cf_id: 0,
                removed: vec![input_name.clone()],
                added: vec![stale_output],
            },
        )
        .expect("persist stale intent after retry");

    // Act
    state.replay_intent_log().expect("replay canonical retry");

    // Assert
    assert!(!state.manifest_has_file(&input_name));
    assert!(state.manifest_has_file(&retry_output_name));
    assert!(!state.manifest_has_file(&stale_output_name));
    assert!(!state.host_sst_dir().join(input_name).exists());
    assert!(state.host_sst_dir().join(retry_output_name).exists());
    assert!(!state.host_sst_dir().join(stale_output_name).exists());
}

#[test]
fn should_fail_closed_when_multiple_retry_outputs_are_manifest_visible() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create recovery directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let first_output_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 2);
    let second_output_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 3);
    let first_output = write_valid_sst_for_recovery_test(&state, &first_output_name, 1, b"key", 2);
    let second_output =
        write_valid_sst_for_recovery_test(&state, &second_output_name, 1, b"key", 3);
    state
        .manifest
        .test_mut()
        .files
        .extend([&first_output, &second_output].map(manifest_meta_for_recovery_test));
    for output in [first_output, second_output] {
        state
            .append_intent(
                cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                    phase: PublicationPhase::OutputDurable,
                    cf_id: 0,
                    removed: vec![input_name.clone()],
                    added: vec![output],
                },
            )
            .expect("persist legacy retry intent");
    }

    // Act
    let error = state
        .replay_intent_log()
        .expect_err("two published retry outputs are ambiguous");

    // Assert
    assert!(matches!(
        error,
        cntryl_midge_core::common::MidgeError::RecoveryFailed(_)
    ));
    assert!(state.manifest_has_file(&first_output_name));
    assert!(state.manifest_has_file(&second_output_name));
    assert!(state.host_sst_dir().join(first_output_name).exists());
    assert!(state.host_sst_dir().join(second_output_name).exists());
    assert_eq!(state.intent_log.len(), 2);
}

#[test]
fn should_reject_compaction_intent_for_dropped_column_family_after_crash() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create recovery directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let cf_id = state
        .manifest
        .test_mut()
        .create_column_family("dropped".to_string());
    state
        .column_families
        .insert(cf_id, ColumnFamilyState::new(cf_id, "dropped".to_string()));
    let input_name = cntryl_midge_core::cloud_layout::file_name(cf_id, 0, 1);
    let output_name = cntryl_midge_core::cloud_layout::file_name(cf_id, 1, 2);
    let mut input = write_valid_sst_for_recovery_test(&state, &input_name, 0, b"key", 1);
    input.cf_id = cf_id;
    let mut output = write_valid_sst_for_recovery_test(&state, &output_name, 1, b"key", 2);
    output.cf_id = cf_id;
    state
        .manifest
        .test_mut()
        .files
        .push(manifest_meta_for_recovery_test(&input));
    state
        .append_intent(
            cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                phase: PublicationPhase::ManifestPublished,
                cf_id,
                removed: vec![input_name.clone()],
                added: vec![output],
            },
        )
        .expect("persist late compaction intent");
    assert!(state
        .manifest
        .test_mut()
        .delete_column_family_with_reclamation(cf_id, 2, vec![input_name.clone()]));
    cntryl_midge_durability::metadata::ManifestPersistence::save(temp_dir.path(), &state.manifest)
        .expect("persist dropped column family");
    drop(state);

    // Act
    let mut reopened = RuntimeState::try_new(
        temp_dir.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .expect("reopen state");
    reopened.replay_intent_log().expect("reject late intent");

    // Assert
    assert!(reopened.manifest_has_file(&input_name));
    assert!(!reopened.manifest_has_file(&output_name));
    assert!(reopened.host_sst_dir().join(input_name).exists());
    assert!(!reopened.host_sst_dir().join(output_name).exists());
    assert!(reopened.persistence_anomaly_detected());
}

#[test]
fn should_fail_closed_when_output_durable_compaction_manifest_is_partial() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create recovery directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let first_input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let missing_input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 2);
    let output_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 3);
    let first_input = write_valid_sst_for_recovery_test(&state, &first_input_name, 0, b"a", 1);
    let output = write_valid_sst_for_recovery_test(&state, &output_name, 1, b"a", 3);
    state
        .manifest
        .test_mut()
        .files
        .push(manifest_meta_for_recovery_test(&first_input));
    state
        .append_intent(
            cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
                phase: PublicationPhase::OutputDurable,
                cf_id: 0,
                removed: vec![first_input_name.clone(), missing_input_name],
                added: vec![output],
            },
        )
        .expect("persist output-durable intent");

    // Act
    let error = state
        .replay_intent_log()
        .expect_err("partial compaction authority must fail strict recovery");

    // Assert
    assert!(matches!(
        error,
        cntryl_midge_core::common::MidgeError::RecoveryFailed(_)
    ));
    assert!(state.manifest_has_file(&first_input_name));
    assert!(state.host_sst_dir().join(&first_input_name).exists());
    assert!(state.host_sst_dir().join(&output_name).exists());
}

#[test]
fn should_delete_untracked_compaction_output_during_startup_residue_cleanup() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create residue directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let orphan_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 9);
    let _orphan = write_valid_sst_for_recovery_test(&state, &orphan_name, 1, b"orphan", 9);
    assert!(state.host_sst_dir().join(&orphan_name).exists());

    // Act
    state.cleanup_storage_residue();

    // Assert
    assert!(!state.host_sst_dir().join(orphan_name).exists());
}

#[test]
fn should_retain_salvage_kept_sst_when_later_strict_cleanup_runs() {
    // Arrange: a salvage open keeps an SST its recovered manifest does not
    // list. The next normal open sees a readable manifest without it.
    let temp_dir = tempfile::tempdir().expect("create residue directory");
    let mut salvage = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let kept_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 9);
    let _kept = write_valid_sst_for_recovery_test(&salvage, &kept_name, 1, b"kept", 9);
    salvage.mark_opened_in_salvage_mode();
    salvage.cleanup_storage_residue();
    drop(salvage);
    let mut strict = RuntimeState::new(temp_dir.path().to_path_buf(), false);

    // Act
    strict.cleanup_storage_residue();

    // Assert
    let retained = walk_files(temp_dir.path()).into_iter().any(|path| {
        path.file_name()
            .is_some_and(|name| name == kept_name.as_str())
    });
    assert!(
        retained,
        "strict cleanup must not delete an SST a salvage open retained"
    );
}

#[test]
fn should_ignore_salvage_sst_that_vanishes_before_quarantine_rename() {
    // Arrange: this SST was observed as residue, then disappeared before the
    // quarantine rename could run.
    let temp_dir = tempfile::tempdir().expect("create residue directory");
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let vanished_name = cntryl_midge_core::cloud_layout::file_name(0, 1, 10);
    let _vanished = write_valid_sst_for_recovery_test(&state, &vanished_name, 1, b"vanished", 10);
    std::fs::remove_file(state.host_sst_dir().join(&vanished_name))
        .expect("remove SST before quarantine");
    state.mark_opened_in_salvage_mode();

    // Act
    state
        .quarantine_salvage_retained_ssts(std::slice::from_ref(&vanished_name))
        .expect("a vanished SST is already absent from the quarantine source");

    // Assert
    assert!(!state.persistence_anomaly_detected());
    assert!(!state.host_sst_dir().join(vanished_name).exists());
}

fn walk_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).expect("read dir") {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                pending.push(path);
            } else {
                found.push(path);
            }
        }
    }
    found
}

#[test]
fn should_maintain_memtable_size_limit() {
    // Arrange
    let state = RuntimeState::new("/tmp/test_midge".into(), true);

    // Act
    // (none)

    // Assert
    assert!(state.limits.memtable_size_limit > 0);
    assert_eq!(state.limits.memtable_size_limit, 64 * 1024 * 1024); // 64MB
}

#[test]
fn should_respect_read_only_flag() {
    // Arrange
    let mut state = RuntimeState::new("/tmp/test_midge".into(), true);

    // Assert - Initially not read-only
    assert!(!state.is_read_only());

    // Act - Set read-only
    state.set_read_only(true);

    // Assert
    assert!(state.is_read_only());
}

#[test]
fn should_handle_multiple_column_families() {
    // Arrange
    let mut state = RuntimeState::new("/tmp/test_midge".into(), true);

    // Act
    let cf1 = state
        .create_cf("cf1".to_string())
        .expect("create_cf should succeed");
    let cf2 = state
        .create_cf("cf2".to_string())
        .expect("create_cf should succeed");
    let cf3 = state
        .create_cf("cf3".to_string())
        .expect("create_cf should succeed");

    // Assert
    assert_eq!(state.column_families.len(), 4); // default + 3 created
    assert!(state.get_cf(cf1).is_some());
    assert!(state.get_cf(cf2).is_some());
    assert!(state.get_cf(cf3).is_some());
}

#[test]
fn should_preserve_active_memtable_when_freeze_identity_is_exhausted() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.wal.history = crate::runtime::wal_history::WalHistory::in_memory(0);
    crate::runtime::wal_history::fixture::rotate_to(&mut state.wal.history, 20)
        .expect("rotate the WAL ledger");
    state.next_flush_id = u64::MAX;
    let cf = state.get_cf_mut(0).unwrap();
    cf.active_memtable_started_in_segment = 3;
    cf.memtable
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 5, None)
        .unwrap();
    let table = cf.memtable.clone();

    // Act
    let generation = state.track_new_immutable_flush(0, table, 5);

    // Assert
    assert!(generation.is_none());
    assert_eq!(live_frontier(&state.manifest, 0), 0);
    assert_eq!(
        state
            .get_cf(0)
            .unwrap()
            .memtable
            .get(b"key")
            .unwrap()
            .as_deref(),
        Some(b"value".as_slice())
    );
    assert!(state.get_cf(0).unwrap().immutable_memtables.is_empty());
}

/// The flush worker publishes by writing the manifest journal and the intent
/// log on disk. If the publication then fails, the event loop's in-memory
/// copies are behind disk, and the next publication it performs rewrites both
/// files from memory — erasing an SST that is already published. Reloading
/// from disk is what stops that.
#[test]
fn should_keep_a_worker_published_sst_when_the_event_loop_publishes_next() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create state directory");
    let mut state = RuntimeState::try_new(
        temp_dir.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .expect("open state");
    let published = cntryl_midge_durability::metadata::FileMeta {
        name: "000000_00_00000000000000000009.sst".to_string(),
        level: 0,
        size_bytes: 4096,
        content_crc32c: Some(7),
        cf_id: 0,
        sst_seq: 9,
        ..cntryl_midge_durability::metadata::FileMeta::default()
    };
    cntryl_midge_durability::metadata::journal::append_edit_batch_with_fs(
        &state.fs,
        &[cntryl_midge_durability::metadata::ManifestEdit::AddSst(
            published.clone(),
        )],
    )
    .expect("append worker journal edit");
    cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::save(
        &state.db_path,
        &[
            cntryl_midge_durability::metadata::intent::IntentLogEntry::SstAdded {
                file_meta: cntryl_midge_durability::metadata::intent::FileMeta {
                    name: published.name.clone(),
                    level: published.level,
                    size_bytes: published.size_bytes,
                    content_crc32c: published.content_crc32c,
                    cf_id: published.cf_id,
                    smallest_key: None,
                    largest_key: None,
                    smallest_seq: None,
                    largest_seq: None,
                    key_bounds_complete: false,
                    earliest_expiration_millis: None,
                },
            },
        ],
    )
    .expect("write worker intent");

    // Act
    state
        .reload_persisted_metadata()
        .expect("reconcile with disk");
    state
        .record_compaction_publication_intent(0, Vec::new(), Vec::new())
        .expect("event loop publishes next");

    // Assert
    assert!(
        state.manifest_has_file(&published.name),
        "the worker's published SST must survive the next publication"
    );
    let persisted = cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::load_with_fs_and_policy(
        &state.fs,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .expect("reload intents");
    assert!(
        persisted.iter().any(|entry| matches!(
            entry,
            cntryl_midge_durability::metadata::intent::IntentLogEntry::SstAdded { file_meta } if file_meta.name == published.name
        )),
        "the worker's intent must not be erased: {persisted:?}"
    );
}

fn state_with_worker_intent(
    temp_dir: &tempfile::TempDir,
) -> (
    RuntimeState,
    cntryl_midge_durability::metadata::intent::IntentLogEntry,
) {
    let state = RuntimeState::try_new(
        temp_dir.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .expect("open state");
    let intent = cntryl_midge_durability::metadata::intent::IntentLogEntry::SstAdded {
        file_meta: cntryl_midge_durability::metadata::intent::FileMeta {
            name: "000000_00_00000000000000000009.sst".to_string(),
            level: 0,
            size_bytes: 4096,
            content_crc32c: Some(7),
            cf_id: 0,
            smallest_key: None,
            largest_key: None,
            smallest_seq: None,
            largest_seq: None,
            key_bounds_complete: false,
            earliest_expiration_millis: None,
        },
    };
    cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::save(
        &state.db_path,
        std::slice::from_ref(&intent),
    )
    .expect("write worker intent");
    (state, intent)
}

/// #500: when the reload after a failed flush publication fails, memory is
/// still behind disk. Publishing from it would erase the worker's intent.
#[test]
fn should_refuse_event_loop_publication_when_metadata_reload_fails() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create state directory");
    let (mut state, intent) = state_with_worker_intent(&temp_dir);
    std::fs::write(
        temp_dir
            .path()
            .join(cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT),
        b"not a manifest",
    )
    .expect("corrupt snapshot");

    // Act
    let reload = state.reload_persisted_metadata();
    let intent_publication = state.record_compaction_publication_intent(0, Vec::new(), Vec::new());
    let manifest_publication = crate::runtime::actors::ManifestActor::persist(&mut state);

    // Assert
    assert!(reload.is_err());
    assert!(
        matches!(intent_publication, Err(MidgeError::Fenced(_))),
        "{intent_publication:?}"
    );
    assert!(
        matches!(manifest_publication, Err(MidgeError::Fenced(_))),
        "{manifest_publication:?}"
    );
    assert!(state.persistence_anomaly_detected());
    let persisted = cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::load_with_fs_and_policy(
        &state.fs,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .expect("reload intents");
    assert_eq!(format!("{persisted:?}"), format!("{:?}", vec![intent]));
}

#[test]
fn should_publish_again_when_a_later_metadata_reload_succeeds() {
    // Arrange
    let temp_dir = tempfile::tempdir().expect("create state directory");
    let (mut state, intent) = state_with_worker_intent(&temp_dir);
    let snapshot = temp_dir
        .path()
        .join(cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT);
    let original = std::fs::read(&snapshot).ok();
    std::fs::write(&snapshot, b"not a manifest").expect("corrupt snapshot");
    assert!(state.reload_persisted_metadata().is_err());
    match original {
        Some(bytes) => std::fs::write(&snapshot, bytes).expect("restore snapshot"),
        None => std::fs::remove_file(&snapshot).expect("remove corrupt snapshot"),
    }

    // Act
    state.reload_persisted_metadata().expect("reload succeeds");
    let publication = state.record_compaction_publication_intent(0, Vec::new(), Vec::new());

    // Assert
    assert!(publication.is_ok(), "{publication:?}");
    let persisted = cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::load_with_fs_and_policy(
        &state.fs,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .expect("reload intents");
    assert!(
        format!("{persisted:?}").contains(&format!("{intent:?}")),
        "{persisted:?}"
    );
}

#[test]
fn should_keep_in_memory_manifest_when_intent_reload_fails() {
    // Arrange: the manifest half of the reload would succeed.
    let temp_dir = tempfile::tempdir().expect("create state directory");
    let (mut state, _) = state_with_worker_intent(&temp_dir);
    cntryl_midge_durability::metadata::journal::append_edit_batch_with_fs(
        &state.fs,
        &[cntryl_midge_durability::metadata::ManifestEdit::AddSst(
            cntryl_midge_durability::metadata::FileMeta {
                name: "000000_00_00000000000000000009.sst".to_string(),
                size_bytes: 4096,
                sst_seq: 9,
                ..cntryl_midge_durability::metadata::FileMeta::default()
            },
        )],
    )
    .expect("append worker journal edit");
    let intents = temp_dir.path().join("intent_log.json");
    std::fs::write(&intents, b"not an intent log").expect("corrupt intent log");

    // Act
    let reload = state.reload_persisted_metadata();

    // Assert
    assert!(reload.is_err());
    assert!(
        !state.manifest_has_file("000000_00_00000000000000000009.sst"),
        "reload must assign both files or neither"
    );
}

fn state_with_unflushed_default_family(appended_since_start: u64) -> RuntimeState {
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.limits.memtable_flush_threshold = 1024;
    state.limits.memtable_size_limit = 1024;
    state
        .get_cf(0)
        .expect("default cf")
        .memtable
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)
        .expect("seed default cf");
    state.wal.appended_bytes = 10_000 + appended_since_start;
    let cf_state = state.get_cf_mut(0).expect("default cf");
    cf_state.active_memtable_started_in_segment = 1;
    cf_state.active_memtable_started_at_wal_bytes = 10_000;
    state
}

#[test]
fn should_select_wal_bytes_flush_candidate_when_family_pins_enough_local_wal() {
    // Arrange: 4 x the 1 KiB flush trigger appended since the memtable
    // started (#552).
    let state = state_with_unflushed_default_family(4 * 1024);

    // Act
    let candidate = state.next_flush_candidate(EventualFlush::WalBytes);

    // Assert
    let candidate = candidate.expect("wal-bytes flush candidate");
    assert_eq!(candidate.cf_id, 0);
    assert_eq!(candidate.reason, FlushReason::WalBytesGap);
}

#[test]
fn should_not_select_wal_bytes_flush_candidate_when_only_segments_advance() {
    // Arrange: flushes seal segments without appending WAL, so a family
    // far behind in segments but not in bytes must not be flushed. This is
    // what keeps local eventual flushes from feeding each other (#552).
    let mut state = state_with_unflushed_default_family(100);
    state.wal.history = crate::runtime::wal_history::WalHistory::in_memory(0);
    crate::runtime::wal_history::fixture::rotate_to(
        &mut state.wal.history,
        state.limits.eventual_flush_segment_gap + 100,
    )
    .expect("rotate the WAL ledger");

    // Act
    let by_bytes = state.next_flush_candidate(EventualFlush::WalBytes);
    let by_segments = state.next_flush_candidate(EventualFlush::SegmentGap);

    // Assert
    assert!(by_bytes.is_none(), "{by_bytes:?}");
    assert!(by_segments.is_some());
}

#[test]
fn should_sync_database_root_when_creating_wal_and_sst_directories() {
    // Arrange: `wal/` and `sst/` must be durable before the first write,
    // not only because some later step happens to sync the root (#519).
    let temp = tempfile::tempdir().expect("temp dir");
    let db_path = std::fs::canonicalize(temp.path()).expect("canonical db path");
    drop(cntryl_midge_core::io::durable_dir::take_synced_dirs());

    // Act
    let _state = RuntimeState::new(db_path.clone(), false);

    // Assert: one root sync for each of `wal/` and `sst/`.
    let synced = cntryl_midge_core::io::durable_dir::take_synced_dirs();
    assert!(db_path.join("wal").is_dir());
    assert!(
        synced.iter().filter(|dir| **dir == db_path).count() >= 2,
        "{synced:?}"
    );
}

/// Counts bytes written and durable syncs, split into the manifest journal and
/// everything else under the state directory (checkpoint staging files).
#[derive(Default)]
struct FlushIoCounters {
    journal_bytes: std::sync::atomic::AtomicU64,
    checkpoint_bytes: std::sync::atomic::AtomicU64,
    durable_syncs: std::sync::atomic::AtomicU64,
    manifest_stats: std::sync::atomic::AtomicU64,
}

struct CountingFs {
    inner: cntryl_midge_core::io::RealFs,
    counters: Arc<FlushIoCounters>,
}

struct CountingFile {
    inner: Box<dyn cntryl_midge_core::io::File>,
    journal: bool,
    counters: Arc<FlushIoCounters>,
}

impl CountingFile {
    fn record(&self, len: usize) {
        let bytes = if self.journal {
            &self.counters.journal_bytes
        } else {
            &self.counters.checkpoint_bytes
        };
        bytes.fetch_add(len as u64, std::sync::atomic::Ordering::SeqCst);
    }
}

impl cntryl_midge_core::io::ReadFile for CountingFile {
    fn read_at(&self, offset: u64, len: u64) -> cntryl_midge_core::io::FsResult<bytes::Bytes> {
        self.inner.read_at(offset, len)
    }

    fn len(&self) -> cntryl_midge_core::io::FsResult<u64> {
        self.inner.len()
    }
}

impl cntryl_midge_core::io::File for CountingFile {
    fn write_at(&mut self, offset: u64, data: bytes::Bytes) -> cntryl_midge_core::io::FsResult<()> {
        self.record(data.len());
        self.inner.write_at(offset, data)
    }

    fn truncate(&mut self, len: u64) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.truncate(len)
    }

    fn append(&mut self, data: bytes::Bytes) -> cntryl_midge_core::io::FsResult<u64> {
        self.record(data.len());
        self.inner.append(data)
    }

    fn sync(
        &mut self,
        durability: cntryl_midge_core::io::Durability,
    ) -> cntryl_midge_core::io::FsResult<()> {
        if durability == cntryl_midge_core::io::Durability::Durable {
            self.counters
                .durable_syncs
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        self.inner.sync(durability)
    }
}

impl CountingFs {
    fn wrap(
        &self,
        path: &cntryl_midge_core::io::FsPath,
        file: Box<dyn cntryl_midge_core::io::File>,
    ) -> CountingFile {
        CountingFile {
            inner: file,
            journal: path.0.contains("journal"),
            counters: Arc::clone(&self.counters),
        }
    }
}

impl cntryl_midge_core::io::ReadFs for CountingFs {
    fn open_read(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::ReadFile + '_>> {
        cntryl_midge_core::io::Fs::open(self, path, cntryl_midge_core::io::OpenOptions::READ_ONLY)
            .map(|file| file as Box<dyn cntryl_midge_core::io::ReadFile>)
    }

    fn exists(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<bool> {
        self.inner.exists(path)
    }

    fn metadata(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<cntryl_midge_core::io::traits::Metadata> {
        if matches!(
            path.0.as_str(),
            cntryl_midge_durability::metadata::files::JOURNAL
                | cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT
        ) {
            self.counters
                .manifest_stats
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        self.inner.metadata(path)
    }

    fn list_dir(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<Vec<cntryl_midge_core::io::traits::DirEntry>> {
        self.inner.list_dir(path)
    }
}

impl cntryl_midge_core::io::PersistentHandleFs for CountingFs {
    fn open_persistent(
        &self,
        path: &cntryl_midge_core::io::FsPath,
        options: cntryl_midge_core::io::OpenOptions,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::File>> {
        let file = cntryl_midge_core::io::open_persistent_handle(&self.inner, path, options)?;
        Ok(Box::new(self.wrap(path, file)))
    }
}

impl cntryl_midge_core::io::Fs for CountingFs {
    fn try_lock_exclusive(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::FsLock>> {
        self.inner.try_lock_exclusive(path)
    }

    fn persistent_handle_capability(
        &self,
    ) -> Option<&dyn cntryl_midge_core::io::PersistentHandleFs> {
        self.inner
            .persistent_handle_capability()
            .map(|_| self as &dyn cntryl_midge_core::io::PersistentHandleFs)
    }

    fn open(
        &self,
        path: &cntryl_midge_core::io::FsPath,
        options: cntryl_midge_core::io::OpenOptions,
    ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::File + '_>> {
        let file = cntryl_midge_core::io::open_persistent_handle(&self.inner, path, options)?;
        Ok(Box::new(self.wrap(path, file)))
    }

    fn remove_file(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.remove_file(path)
    }

    fn create_dir_all(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.create_dir_all(path)
    }

    fn remove_dir_all(
        &self,
        path: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.remove_dir_all(path)
    }

    fn sync_dir(
        &self,
        path: &cntryl_midge_core::io::FsPath,
        durability: cntryl_midge_core::io::Durability,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.sync_dir(path, durability)
    }

    fn rename_atomic(
        &self,
        from: &cntryl_midge_core::io::FsPath,
        to: &cntryl_midge_core::io::FsPath,
    ) -> cntryl_midge_core::io::FsResult<()> {
        self.inner.rename_atomic(from, to)
    }
}

fn measure_flush_publication_io_for(
    flushes: u64,
    origin: cntryl_midge_durability::metadata::accounting::Origin,
    require_snapshot: bool,
) -> (u64, u64, u64, u64) {
    measure_flush_publication_io_with_sst_size(flushes, origin, require_snapshot, 4096)
}

fn measure_flush_publication_io_with_sst_size(
    flushes: u64,
    origin: cntryl_midge_durability::metadata::accounting::Origin,
    require_snapshot: bool,
    sst_bytes: u64,
) -> (u64, u64, u64, u64) {
    let temp_dir = tempfile::tempdir().expect("create state directory");
    let mut state = RuntimeState::try_new(
        temp_dir.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .expect("open state");
    let counters = Arc::new(FlushIoCounters::default());
    let fs: Arc<dyn cntryl_midge_core::io::Fs> = Arc::new(CountingFs {
        inner: cntryl_midge_core::io::RealFs::new(temp_dir.path()).expect("counting filesystem"),
        counters: Arc::clone(&counters),
    });
    state.fs = Arc::clone(&fs);
    state.manifest_store =
        Arc::new(cntryl_midge_durability::metadata::store::ManifestStore::new(fs));

    for n in 1..=flushes {
        let file_meta = cntryl_midge_durability::metadata::intent::FileMeta {
            name: format!("000000_00_{n:020}.sst"),
            level: 0,
            size_bytes: sst_bytes,
            content_crc32c: Some(7),
            cf_id: 0,
            smallest_key: None,
            largest_key: None,
            smallest_seq: None,
            largest_seq: Some(n),
            key_bounds_complete: false,
            earliest_expiration_millis: None,
        };
        state
            .commit_flush_publication_for(super::manifest::FlushManifestPublication {
                origin,
                cf_id: 0,
                sequence: n,
                file_meta: &file_meta,
                next_sst_seq: n + 1,
                require_snapshot,
            })
            .expect("publish flush");
        // Reconstruct from disk after every publication, including deferred
        // checkpoints. The snapshot alone must never be needed for progress.
        let recovered =
            cntryl_midge_durability::metadata::ManifestPersistence::load_with_fs_and_policy_typed(
                &state.fs,
                cntryl_midge_durability::RecoveryPolicy::Strict,
            )
            .expect("reconstruct published authority");
        assert_eq!(live_frontier(&recovered, 0), n);
        if sst_bytes == 2 * 1024 * 1024 {
            let snapshot: cntryl_midge_durability::metadata::Manifest =
                cntryl_midge_durability::metadata::codec::decode(
                    cntryl_midge_durability::metadata::codec::MANIFEST,
                    &std::fs::read(
                        temp_dir
                            .path()
                            .join(cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT),
                    )
                    .unwrap(),
                )
                .unwrap();
            assert_eq!(
                live_frontier(&snapshot, 0),
                n,
                "cheap checkpoint must remain forced at each publication"
            );
        }
        assert_eq!(recovered.next_sst_seqs.get(&0), Some(&(n + 1)));
        assert_eq!(recovered.files.len(), usize::try_from(n).unwrap());
    }

    let load = std::sync::atomic::Ordering::SeqCst;
    let final_checkpoint = std::fs::metadata(
        temp_dir
            .path()
            .join(cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT),
    )
    .expect("final checkpoint exists")
    .len();
    (
        counters.journal_bytes.load(load),
        counters.checkpoint_bytes.load(load),
        counters.durable_syncs.load(load),
        final_checkpoint,
    )
}

#[test]
fn should_reduce_snapshot_bytes_when_ordinary_local_flushes_defer_checkpoints() {
    // Arrange
    let flushes = 128;
    let (_, forced_bytes, _, _) = measure_flush_publication_io_for(
        flushes,
        cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
        true,
    );

    // Act
    let (_, ordinary_bytes, _, _) = measure_flush_publication_io_for(
        flushes,
        cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
        false,
    );

    // Assert
    assert!(ordinary_bytes * 10 <= forced_bytes,
        "ordinary checkpoint payload must fall at least 90 percent: {ordinary_bytes} vs {forced_bytes}");
}

#[test]
#[cfg(feature = "failpoints")]
fn should_stop_journal_growth_when_deferred_checkpoint_cannot_be_saved() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    for failure in [
        "midge::manifest::inject_snapshot_write_failure",
        "midge::manifest::inject_no_space_on_checkpoint_save",
        "midge::manifest::after_snapshot_rename_before_journal_truncate",
    ] {
        let directory = tempfile::tempdir().unwrap();
        let mut state = RuntimeState::try_new(
            directory.path(),
            false,
            cntryl_midge_durability::RecoveryPolicy::Strict,
        )
        .unwrap();
        let publish = |state: &mut RuntimeState, n: u64| {
            let file_meta = cntryl_midge_durability::metadata::intent::FileMeta {
                name: format!("000000_00_{n:020}.sst"),
                level: 0,
                // Keep every publication above the five-percent checkpoint
                // cost gate so the first deferred interval has 16 records.
                size_bytes: 1,
                content_crc32c: Some(7),
                cf_id: 0,
                smallest_key: None,
                largest_key: None,
                smallest_seq: None,
                largest_seq: Some(n),
                key_bounds_complete: false,
                earliest_expiration_millis: None,
            };
            state.commit_flush_publication_for(super::manifest::FlushManifestPublication {
                origin: cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
                cf_id: 0,
                sequence: n,
                file_meta: &file_meta,
                next_sst_seq: n + 1,
                require_snapshot: false,
            })
        };
        for n in 1..16 {
            publish(&mut state, n).unwrap();
        }
        assert!(!state
            .manifest_store
            .local_checkpoint_due(state.manifest.edit_checkpoint_id));
        assert!(state.manifest_store.local_checkpoint_is_costly(1));
        fail::cfg(failure, "return").unwrap();

        // Act: the triggering publication remains journal-durable; subsequent
        // attempts must checkpoint before appending any more authority.
        publish(&mut state, 16).unwrap();
        let journal = directory
            .path()
            .join(cntryl_midge_durability::metadata::files::JOURNAL);
        let retained = std::fs::read(&journal).unwrap();
        for _ in 0..3 {
            assert!(publish(&mut state, 17).is_err());
            assert_eq!(std::fs::read(&journal).unwrap(), retained);
        }
        let recovered =
            cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();
        fail::remove(failure);
        publish(&mut state, 17).unwrap();
        let successor =
            cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();

        // Assert
        assert_eq!(recovered.files.len(), 16);
        assert_eq!(live_frontier(&recovered, 0), 16);
        assert_eq!(recovered.next_sst_seqs.get(&0), Some(&17));
        assert_eq!(successor.files.len(), 17);
        assert_eq!(live_frontier(&successor, 0), 17);
        assert_eq!(successor.next_sst_seqs.get(&0), Some(&18));
    }
    scenario.teardown();
}

#[test]
fn should_keep_forced_cadence_when_checkpoint_payload_is_small_relative_to_flush() {
    // Arrange
    let flushes = 128;
    let sst_bytes = 2 * 1024 * 1024;
    let (_, forced_bytes, _, _) = measure_flush_publication_io_with_sst_size(
        flushes,
        cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
        true,
        sst_bytes,
    );

    // Act
    let (_, ordinary_bytes, _, _) = measure_flush_publication_io_with_sst_size(
        flushes,
        cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
        false,
        sst_bytes,
    );

    // Assert: the preregistered byte-cost gate does not justify changing the
    // cadence of these larger flushes. Their checkpoint behavior stays forced.
    assert!(
        ordinary_bytes >= forced_bytes,
        "cheap checkpoints must remain forced: {ordinary_bytes} vs {forced_bytes}"
    );
}

#[test]
#[cfg(feature = "failpoints")]
fn should_recover_durable_flush_frontier_when_optional_checkpoint_fails() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir().unwrap();
    let mut state = RuntimeState::try_new(
        directory.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .unwrap();
    let file_meta = cntryl_midge_durability::metadata::intent::FileMeta {
        name: "000000_00_00000000000000000017.sst".into(),
        level: 0,
        size_bytes: 2 * 1024 * 1024,
        content_crc32c: Some(7),
        cf_id: 0,
        smallest_key: None,
        largest_key: None,
        smallest_seq: None,
        largest_seq: Some(17),
        key_bounds_complete: false,
        earliest_expiration_millis: None,
    };
    let checkpoint = state
        .manifest_store
        .save_snapshot_for(
            cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
            &state.manifest,
        )
        .unwrap();
    state.manifest.adopt_checkpoint(checkpoint);
    fail::cfg("midge::manifest::inject_snapshot_write_failure", "return").unwrap();

    // Act: optional snapshot failure must leave durable identity/frontiers.
    state
        .commit_flush_publication_for(super::manifest::FlushManifestPublication {
            origin: cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
            cf_id: 0,
            sequence: 123,
            file_meta: &file_meta,
            next_sst_seq: 18,
            require_snapshot: false,
        })
        .unwrap();
    fail::remove("midge::manifest::inject_snapshot_write_failure");
    let recovered =
        cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();

    // Assert
    assert_eq!(recovered.files.len(), 1);
    assert_eq!(recovered.files[0].name, file_meta.name);
    assert_eq!(recovered.next_sst_seqs.get(&0), Some(&18));
    assert_eq!(live_frontier(&recovered, 0), 123);
    scenario.teardown();
}

#[cfg(feature = "failpoints")]
fn cheap_flush_file(n: u64) -> cntryl_midge_durability::metadata::intent::FileMeta {
    cntryl_midge_durability::metadata::intent::FileMeta {
        name: format!("000000_00_{n:020}.sst"),
        level: 0,
        size_bytes: 2 * 1024 * 1024,
        content_crc32c: Some(7),
        cf_id: 0,
        smallest_key: None,
        largest_key: None,
        smallest_seq: None,
        largest_seq: Some(n),
        key_bounds_complete: false,
        earliest_expiration_millis: None,
    }
}

#[test]
#[cfg(feature = "failpoints")]
fn should_reject_flush_ack_when_the_complete_publication_batch_cannot_sync() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    for failure in [
        "midge::manifest::inject_fsync_marker_write_failure",
        "midge::manifest::inject_required_sync_failure",
    ] {
        let directory = tempfile::tempdir().unwrap();
        let mut state = RuntimeState::try_new(
            directory.path(),
            false,
            cntryl_midge_durability::RecoveryPolicy::Strict,
        )
        .unwrap();
        let checkpoint = state
            .manifest_store
            .save_snapshot_for(
                cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
                &state.manifest,
            )
            .unwrap();
        state.manifest.adopt_checkpoint(checkpoint);
        let file = cheap_flush_file(17);
        let publication = super::manifest::FlushManifestPublication {
            origin: cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
            cf_id: 0,
            sequence: 123,
            file_meta: &file,
            next_sst_seq: 18,
            require_snapshot: false,
        };
        fail::cfg("midge::manifest::inject_snapshot_write_failure", "return").unwrap();
        // Identity, allocation, and frontier are one durable batch.
        fail::cfg(failure, "return").unwrap();

        // Act
        let failed = state.commit_flush_publication_for(publication);
        fail::remove(failure);
        let journal = directory
            .path()
            .join(cntryl_midge_durability::metadata::files::JOURNAL);
        let retained = std::fs::read(&journal).unwrap();
        let before_retry =
            cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();
        for _ in 0..3 {
            assert!(state.commit_flush_publication_for(publication).is_err());
            assert_eq!(std::fs::read(&journal).unwrap(), retained);
        }
        fail::remove("midge::manifest::inject_snapshot_write_failure");
        state.reload_persisted_metadata().unwrap();
        state.commit_flush_publication_for(publication).unwrap();
        let recovered =
            cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();

        // Assert: no false ACK or deletion; a retry publishes exact authority.
        assert!(
            failed.is_err(),
            "the whole batch must be durable before flush ACK"
        );
        // A failed sync may leave readable bytes; recovery must observe the
        // whole batch or none of it, never an identity without its frontier.
        assert!(before_retry.files.len() <= 1);
        assert_eq!(
            live_frontier(&before_retry, 0),
            if before_retry.files.is_empty() {
                0
            } else {
                123
            }
        );
        if let Some(output) = before_retry.files.first() {
            assert_eq!(output.name, file.name);
            assert_eq!(before_retry.next_sst_seqs.get(&0), Some(&18));
        }
        assert_eq!(recovered.files.len(), 1);
        assert_eq!(recovered.next_sst_seqs.get(&0), Some(&18));
        assert_eq!(live_frontier(&recovered, 0), 123);
    }
    scenario.teardown();
}

#[test]
#[cfg(feature = "failpoints")]
fn should_refuse_duplicate_output_when_a_retry_claims_a_higher_flush_frontier() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir().unwrap();
    let mut state = RuntimeState::try_new(
        directory.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .unwrap();
    let file = cheap_flush_file(17);
    let mut publication = super::manifest::FlushManifestPublication {
        origin: cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
        cf_id: 0,
        sequence: 17,
        file_meta: &file,
        next_sst_seq: 18,
        require_snapshot: false,
    };
    state.commit_flush_publication_for(publication).unwrap();
    publication.sequence = 123;
    publication.next_sst_seq = 45;
    fail::cfg("midge::manifest::inject_snapshot_write_failure", "return").unwrap();

    let journal = directory
        .path()
        .join(cntryl_midge_durability::metadata::files::JOURNAL);
    let retained = std::fs::read(&journal).unwrap();

    // Act: an existing output cannot prove a newly claimed freeze boundary.
    assert!(state.commit_flush_publication_for(publication).is_err());
    let recovered =
        cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();
    assert!(state.commit_flush_publication_for(publication).is_err());
    fail::remove("midge::manifest::inject_snapshot_write_failure");

    // Assert
    assert_eq!(std::fs::read(&journal).unwrap(), retained);
    assert_eq!(recovered.files.len(), 1);
    assert_eq!(recovered.files[0].name, file.name);
    assert_eq!(recovered.next_sst_seqs.get(&0), Some(&18));
    assert_eq!(live_frontier(&recovered, 0), 17);
    scenario.teardown();
}

#[test]
fn should_avoid_extra_manifest_stats_when_cheap_flush_keeps_forced_cadence() {
    // Arrange
    let measure = |require_snapshot| {
        let directory = tempfile::tempdir().unwrap();
        let mut state = RuntimeState::try_new(
            directory.path(),
            false,
            cntryl_midge_durability::RecoveryPolicy::Strict,
        )
        .unwrap();
        let counters = Arc::new(FlushIoCounters::default());
        let fs: Arc<dyn cntryl_midge_core::io::Fs> = Arc::new(CountingFs {
            inner: cntryl_midge_core::io::RealFs::new(directory.path()).unwrap(),
            counters: Arc::clone(&counters),
        });
        state.fs = Arc::clone(&fs);
        state.manifest_store =
            Arc::new(cntryl_midge_durability::metadata::store::ManifestStore::new(fs));
        for n in 1..=65 {
            let file_meta = cntryl_midge_durability::metadata::intent::FileMeta {
                name: format!("000000_00_{n:020}.sst"),
                level: 0,
                size_bytes: 2 * 1024 * 1024,
                content_crc32c: Some(7),
                cf_id: 0,
                smallest_key: None,
                largest_key: None,
                smallest_seq: None,
                largest_seq: Some(n),
                key_bounds_complete: false,
                earliest_expiration_millis: None,
            };
            // Prime one forced checkpoint before counting either path.
            state
                .commit_flush_publication_for(super::manifest::FlushManifestPublication {
                    origin:
                        cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
                    cf_id: 0,
                    sequence: n,
                    file_meta: &file_meta,
                    next_sst_seq: n + 1,
                    require_snapshot: n == 1 || require_snapshot,
                })
                .unwrap();
            if n == 1 {
                counters
                    .manifest_stats
                    .store(0, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let recovered =
            cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();
        assert_eq!(recovered.files.len(), 65);
        assert_eq!(live_frontier(&recovered, 0), 65);
        assert_eq!(recovered.next_sst_seqs.get(&0), Some(&66));
        counters
            .manifest_stats
            .load(std::sync::atomic::Ordering::SeqCst)
    };
    let forced = measure(true);

    // Act
    let ordinary = measure(false);

    // Assert: original durable append + forced checkpoint already validates
    // the cheap path; preflight must not issue redundant filesystem stats.
    assert_eq!(ordinary, forced, "extra stats: {ordinary} vs {forced}");
}

#[test]
fn should_preserve_complete_batch_journal_cost_when_healthy_cheap_flush_is_checkpointed() {
    // Arrange
    let measure = |original: bool| {
        let directory = tempfile::tempdir().unwrap();
        let mut state = RuntimeState::try_new(
            directory.path(),
            false,
            cntryl_midge_durability::RecoveryPolicy::Strict,
        )
        .unwrap();
        let counters = Arc::new(FlushIoCounters::default());
        let fs: Arc<dyn cntryl_midge_core::io::Fs> = Arc::new(CountingFs {
            inner: cntryl_midge_core::io::RealFs::new(directory.path()).unwrap(),
            counters: Arc::clone(&counters),
        });
        state.fs = Arc::clone(&fs);
        state.manifest_store =
            Arc::new(cntryl_midge_durability::metadata::store::ManifestStore::new(fs));
        let checkpoint = state
            .manifest_store
            .save_snapshot_for(
                cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
                &state.manifest,
            )
            .unwrap();
        state.manifest.adopt_checkpoint(checkpoint);
        for n in 1..=8 {
            let file = cntryl_midge_durability::metadata::intent::FileMeta {
                name: format!("000000_00_{n:020}.sst"),
                level: 0,
                size_bytes: 2 * 1024 * 1024,
                content_crc32c: Some(7),
                cf_id: 0,
                smallest_key: None,
                largest_key: None,
                smallest_seq: None,
                largest_seq: Some(n),
                key_bounds_complete: false,
                earliest_expiration_millis: None,
            };
            if original {
                // Compare the public flush path with the explicit complete
                // durable batch required by the current format.
                let meta: cntryl_midge_durability::metadata::FileMeta = (&file).into();
                let batch = cntryl_midge_durability::metadata::ManifestEdit::Batch(vec![
                    cntryl_midge_durability::metadata::ManifestEdit::BumpNextSstSeq {
                        cf_id: 0,
                        next_seq: n + 1,
                    },
                    cntryl_midge_durability::metadata::ManifestEdit::AddSst(meta),
                    cntryl_midge_durability::metadata::ManifestEdit::AdvanceFlushFrontier {
                        cf_id: 0,
                        freeze_sequence: n,
                    },
                ]);
                let id = state
                    .manifest_store
                    .append_for(
                        cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
                        &batch,
                    )
                    .unwrap();
                state.manifest.apply_edit(&batch).unwrap();
                state.manifest.note_applied_journal_edit(id);
                let checkpoint = state
                    .manifest_store
                    .save_snapshot_for(
                        cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
                        &state.manifest,
                    )
                    .unwrap();
                state.manifest.adopt_checkpoint(checkpoint);
            } else {
                state
                    .commit_flush_publication_for(super::manifest::FlushManifestPublication {
                        origin: cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
                        cf_id: 0,
                        sequence: n,
                        file_meta: &file,
                        next_sst_seq: n + 1,
                        require_snapshot: false,
                    })
                    .unwrap();
            }
        }
        let recovered =
            cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();
        assert_eq!(recovered.files.len(), 8);
        assert_eq!(recovered.next_sst_seqs.get(&0), Some(&9));
        assert_eq!(live_frontier(&recovered, 0), 8);
        counters
            .journal_bytes
            .load(std::sync::atomic::Ordering::SeqCst)
    };
    let original = measure(true);

    // Act
    let ordinary = measure(false);

    // Assert: healthy forced publications retain the original issued payload.
    assert_eq!(ordinary, original);
}

#[test]
#[cfg(feature = "failpoints")]
fn should_stop_journal_growth_when_cheap_flush_checkpoint_cannot_be_saved() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    for failure in [
        "midge::manifest::inject_snapshot_write_failure",
        "midge::manifest::inject_no_space_on_checkpoint_save",
        "midge::manifest::after_snapshot_rename_before_journal_truncate",
    ] {
        let directory = tempfile::tempdir().unwrap();
        let mut state = RuntimeState::try_new(
            directory.path(),
            false,
            cntryl_midge_durability::RecoveryPolicy::Strict,
        )
        .unwrap();
        let publish = |state: &mut RuntimeState, n: u64| {
            let file_meta = cntryl_midge_durability::metadata::intent::FileMeta {
                name: format!("000000_00_{n:020}.sst"),
                level: 0,
                size_bytes: 2 * 1024 * 1024,
                content_crc32c: Some(7),
                cf_id: 0,
                smallest_key: None,
                largest_key: None,
                smallest_seq: None,
                largest_seq: Some(n),
                key_bounds_complete: false,
                earliest_expiration_millis: None,
            };
            state.commit_flush_publication_for(super::manifest::FlushManifestPublication {
                origin: cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
                cf_id: 0,
                sequence: n,
                file_meta: &file_meta,
                next_sst_seq: n + 1,
                require_snapshot: false,
            })
        };
        publish(&mut state, 1).unwrap();
        fail::cfg(failure, "return").unwrap();

        // Act: the failed forced snapshot leaves a durable publication, then
        // every later append must obtain a checkpoint instead of growing it.
        publish(&mut state, 2).unwrap();
        let journal = directory
            .path()
            .join(cntryl_midge_durability::metadata::files::JOURNAL);
        let retained = std::fs::read(&journal).unwrap();
        for _ in 0..3 {
            assert!(publish(&mut state, 3).is_err());
            assert_eq!(std::fs::read(&journal).unwrap(), retained);
        }
        let recovered =
            cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();
        fail::remove(failure);
        publish(&mut state, 3).unwrap();
        let successor =
            cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();

        // Assert
        assert_eq!(recovered.files.len(), 2);
        assert_eq!(live_frontier(&recovered, 0), 2);
        assert_eq!(recovered.next_sst_seqs.get(&0), Some(&3));
        assert_eq!(successor.files.len(), 3);
        assert_eq!(live_frontier(&successor, 0), 3);
        assert_eq!(successor.next_sst_seqs.get(&0), Some(&4));
    }
    scenario.teardown();
}

#[test]
fn should_preserve_intervening_edits_when_cheap_flush_uses_forced_path() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let mut state = RuntimeState::try_new(
        directory.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .unwrap();
    let file = |n: u64| cntryl_midge_durability::metadata::intent::FileMeta {
        name: format!("000000_00_{n:020}.sst"),
        level: 0,
        size_bytes: 2 * 1024 * 1024,
        content_crc32c: Some(7),
        cf_id: 0,
        smallest_key: None,
        largest_key: None,
        smallest_seq: None,
        largest_seq: Some(n),
        key_bounds_complete: false,
        earliest_expiration_millis: None,
    };
    let publish = |state: &mut RuntimeState, n: u64| {
        state.commit_flush_publication_for(super::manifest::FlushManifestPublication {
            origin: cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
            cf_id: 0,
            sequence: n,
            file_meta: &file(n),
            next_sst_seq: n + 1,
            require_snapshot: false,
        })
    };
    publish(&mut state, 1).unwrap();
    let other = cntryl_midge_durability::metadata::store::ManifestStore::new(Arc::clone(&state.fs));
    other
        .append_batch_for(
            cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
            &[
                cntryl_midge_durability::metadata::ManifestEdit::AddSst((&file(44)).into()),
                cntryl_midge_durability::metadata::ManifestEdit::BumpNextSstSeq {
                    cf_id: 0,
                    next_seq: 45,
                },
                cntryl_midge_durability::metadata::ManifestEdit::AdvanceFlushFrontier {
                    cf_id: 0,
                    freeze_sequence: 77,
                },
            ],
        )
        .unwrap();

    // Act: cached state is cheap/current, but append must observe the new
    // durable edit and the forced checkpoint must reconstruct all authority.
    state
        .commit_flush_publication_for(super::manifest::FlushManifestPublication {
            origin: cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
            cf_id: 0,
            sequence: 123,
            file_meta: &file(2),
            next_sst_seq: 3,
            require_snapshot: false,
        })
        .unwrap();
    let recovered =
        cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();
    let journal = directory
        .path()
        .join(cntryl_midge_durability::metadata::files::JOURNAL);
    let retained = std::fs::read(&journal).unwrap();
    let blocked = publish(&mut state, 45);
    assert_eq!(std::fs::read(&journal).unwrap(), retained);
    let blocked_recovery =
        cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();
    state.reload_persisted_metadata().unwrap();
    state
        .commit_flush_publication_for(super::manifest::FlushManifestPublication {
            origin: cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
            cf_id: 0,
            sequence: 124,
            file_meta: &file(45),
            next_sst_seq: 46,
            require_snapshot: false,
        })
        .unwrap();
    let successor =
        cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();

    // Assert
    assert_eq!(recovered.files.len(), 3);
    assert_eq!(live_frontier(&recovered, 0), 123);
    assert_eq!(recovered.next_sst_seqs.get(&0), Some(&45));
    assert!(matches!(
        blocked,
        Err(cntryl_midge_core::common::MidgeError::Fenced(_))
    ));
    assert_eq!(retained, Vec::<u8>::new());
    assert_eq!(blocked_recovery.files.len(), 3);
    assert_eq!(blocked_recovery.next_sst_seqs.get(&0), Some(&45));
    assert_eq!(successor.files.len(), 4);
    assert_eq!(live_frontier(&successor, 0), 124);
    assert_eq!(successor.next_sst_seqs.get(&0), Some(&46));
}

#[test]
#[cfg(feature = "failpoints")]
fn should_preserve_flush_progress_when_foreign_edit_arrives_after_cheap_journal_append() {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir().unwrap();
    let mut state = RuntimeState::try_new(
        directory.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
    .unwrap();
    let checkpoint = state
        .manifest_store
        .save_snapshot_for(
            cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
            &state.manifest,
        )
        .unwrap();
    state.manifest.adopt_checkpoint(checkpoint);
    let other = cntryl_midge_durability::metadata::store::ManifestStore::new(Arc::clone(&state.fs));
    fail::cfg_callback("midge::flush_worker::after_manifest_journal", move || {
        other
            .append_batch_for(
                cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
                &[
                    cntryl_midge_durability::metadata::ManifestEdit::AddSst(
                        (&cheap_flush_file(44)).into(),
                    ),
                    cntryl_midge_durability::metadata::ManifestEdit::BumpNextSstSeq {
                        cf_id: 0,
                        next_seq: 45,
                    },
                    cntryl_midge_durability::metadata::ManifestEdit::AdvanceFlushFrontier {
                        cf_id: 0,
                        freeze_sequence: 145,
                    },
                ],
            )
            .unwrap();
    })
    .unwrap();
    let file = cheap_flush_file(17);

    // Act: replay must retain the caller's monotonic progress as well as the
    // foreign structural authority; no extra healthy-path journal edit is needed.
    state
        .commit_flush_publication_for(super::manifest::FlushManifestPublication {
            origin: cntryl_midge_durability::metadata::accounting::Origin::OrdinaryLocalFlush,
            cf_id: 0,
            sequence: 123,
            file_meta: &file,
            next_sst_seq: 18,
            require_snapshot: false,
        })
        .unwrap();
    fail::remove("midge::flush_worker::after_manifest_journal");
    let recovered =
        cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path()).unwrap();

    // Assert
    assert_eq!(recovered.files.len(), 2);
    assert!(recovered
        .files
        .iter()
        .any(|output| output.name == file.name));
    assert!(recovered
        .files
        .iter()
        .any(|output| output.name == cheap_flush_file(44).name));
    assert_eq!(live_frontier(&recovered, 0), 145);
    assert_eq!(recovered.next_sst_seqs.get(&0), Some(&45));
    assert_eq!(
        std::fs::read(
            directory
                .path()
                .join(cntryl_midge_durability::metadata::files::JOURNAL)
        )
        .unwrap(),
        Vec::<u8>::new()
    );
    scenario.teardown();
}

// =========== Sequence reservation tests (#843) ===========

/// A file-backed state over a simulated device, so a test can fault the
/// LEDGER and read back what it persisted.
fn state_on_device(
    device: &cntryl_midge_core::simulation::crash_fs::CrashDevice,
) -> cntryl_midge_core::common::MidgeResult<RuntimeState> {
    RuntimeState::recover(
        std::path::Path::new("/device"),
        false,
        Arc::new(device.fs()),
        cntryl_midge_durability::RecoveryPolicy::Strict,
        crate::runtime::state::RecoveryWal::Replay { writer_epoch: 1 },
        None,
        None,
    )
}

/// The reservation LEDGER holds on `device`.
fn persisted_reservation(device: &cntryl_midge_core::simulation::crash_fs::CrashDevice) -> u64 {
    let wal: Arc<dyn cntryl_midge_core::io::ReadFs> = cntryl_midge_core::io::subdirectory(
        Arc::new(device.fs()),
        cntryl_midge_durability::wal::WAL_DIR,
    );
    crate::runtime::wal_history::WalHistory::read(&wal)
        .expect("read the WAL ledger")
        .expect("the WAL ledger exists")
        .seq_reserved_through()
}

/// Append one put through the WAL actor, as a commit does.
fn commit_put(
    state: &mut RuntimeState,
    key: &'static [u8],
) -> cntryl_midge_core::common::MidgeResult<u64> {
    let mut actor = crate::runtime::actors::WalActor::open(
        state,
        cntryl_midge_durability::wal::DurabilityPolicy::Strict,
        cntryl_midge_durability::wal::policy::BatchConfig::default(),
        0,
        cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
    )?;
    let prepared = actor.prepare_transaction_append(
        state,
        crate::runtime::actors::wal::TransactionAppendParams {
            request_id: 1,
            ops: vec![crate::runtime::TransactionOp::Put {
                cf_id: 0,
                key: bytes::Bytes::from_static(key),
                value: bytes::Bytes::from_static(b"value"),
                ttl_seconds: None,
                insert_only: false,
            }],
            assertions: Vec::new(),
            durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::Strict),
            start_sequence: None,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
        },
    )?;
    let results = actor.append_prepared_transactions(state, vec![prepared])?;
    Ok(results[0].last_sequence)
}

#[test]
fn should_persist_reservation_before_allocating_past_it() {
    // Arrange
    let device = cntryl_midge_core::simulation::crash_fs::CrashDevice::new();
    let mut state = state_on_device(&device).expect("recover");

    // Act
    let last = commit_put(&mut state, b"reserved").expect("commit");

    // Assert
    assert!(
        persisted_reservation(&device) >= last,
        "sequence {last} was handed out past the persisted reservation {}",
        persisted_reservation(&device)
    );
}

#[test]
fn should_return_error_without_wal_bytes_when_reservation_cannot_be_persisted() {
    // Arrange: the first LEDGER sync after recovery fails.
    let device = cntryl_midge_core::simulation::crash_fs::CrashDevice::new();
    let mut state = state_on_device(&device).expect("recover");
    let sequence_before = state.sequence;
    let segment = format!(
        "{}/{}",
        cntryl_midge_durability::wal::WAL_DIR,
        cntryl_midge_durability::wal::segment_file_name(state.wal.open_segment())
    );
    let segment_before = device.files()[&segment].clone();
    let fault = device.inject(cntryl_midge_core::simulation::crash_fs::Fault {
        op: cntryl_midge_core::simulation::crash_fs::FaultOp::Sync,
        path: format!("{}/LEDGER", cntryl_midge_durability::wal::WAL_DIR),
        nth: 1,
        effect: cntryl_midge_core::simulation::crash_fs::FaultEffect::Before,
        error: cntryl_midge_core::simulation::crash_fs::FaultError::Io,
    });

    // Act
    let result = commit_put(&mut state, b"unreserved");

    // Assert
    assert!(device.fired(fault), "the reservation must reach the LEDGER");
    assert!(result.is_err(), "{result:?}");
    assert_eq!(state.sequence, sequence_before);
    assert_eq!(device.files()[&segment], segment_before);
}
