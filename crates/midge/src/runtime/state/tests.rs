use super::*;
use cntryl_midge_durability::metadata::ManifestEdit;
use std::path::PathBuf;

/// Move the selected journal prefix to `segment`, as sealed segments do.
fn open_segment_at(state: &mut RuntimeState, segment: u64) {
    state
        .wal
        .selected
        .as_mut()
        .expect("selected journal")
        .segment_id = segment;
}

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
    let output = cntryl_midge_durability::metadata::FileMeta {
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
        ..Default::default()
    };
    state
        .manifest
        .apply_edit(&ManifestEdit::Batch(vec![
            ManifestEdit::AddSst(output),
            ManifestEdit::AdvanceFlushFrontier {
                cf_id: family,
                freeze_sequence: 4,
            },
        ]))
        .unwrap();

    // Act
    let before_drop = state.runtime_metrics_snapshot();
    state
        .manifest
        .apply_edit(&ManifestEdit::DropColumnFamilyAt {
            id: family,
            drop_sequence: 5,
            dropped_sst_names: Vec::new(),
        })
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

    // Act
    owner.add_file(cntryl_midge_durability::metadata::FileMeta {
        name: "new.sst".to_owned(),
        cf_id: 0,
        ..cntryl_midge_durability::metadata::FileMeta::default()
    });
    let updated = owner.read_view_for(0);

    // Assert
    assert!(!Arc::ptr_eq(&initial, &updated));
    assert!(updated.pinned_sst_names().contains("new.sst"));
}

#[test]
fn should_reuse_manifest_read_view_when_only_sequence_metadata_changes() {
    // Arrange
    let mut owner = ManifestRuntimeState::new(Manifest::default());
    let initial = owner.read_view_for(0);

    // Act
    owner
        .apply_edit(&ManifestEdit::BumpNextSstSeq {
            cf_id: 0,
            next_seq: 10,
        })
        .unwrap();
    let after_sequence = owner.read_view_for(0);

    // Assert
    assert!(Arc::ptr_eq(&initial, &after_sequence));
    assert_eq!(live_frontier(&owner, 0), 0);
    assert_eq!(owner.next_sst_seqs.get(&0), Some(&10));
}

#[test]
fn should_rebuild_one_read_view_after_manifest_file_batch() {
    // Arrange
    let mut owner = ManifestRuntimeState::new(Manifest::default());
    let initial = owner.read_view_for(0);
    let file = |name: &str| cntryl_midge_durability::metadata::FileMeta {
        name: name.to_string(),
        cf_id: 0,
        ..Default::default()
    };

    // Act
    owner
        .apply_edit(&ManifestEdit::Batch(vec![
            ManifestEdit::AddSst(file("first.sst")),
            ManifestEdit::AddSst(file("second.sst")),
        ]))
        .unwrap();
    let updated = owner.read_view_for(0);

    // Assert
    assert!(!Arc::ptr_eq(&initial, &updated));
    assert_eq!(updated.pinned_sst_names().len(), 2);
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
fn should_wait_longer_between_flush_retries_when_failures_continue() {
    // Arrange
    let mut local = RuntimeState::new(isolated_test_db_path(), false);
    let mut cloud = crate::runtime::tests::create_test_cloud_state(&isolated_test_db_path())
        .expect("cloud state");

    // Act
    let local_delays = fail_flush_repeatedly(&mut local);
    let cloud_delays = fail_flush_repeatedly(&mut cloud);
    cloud.note_upload_retries(true);
    let during_outage = cloud.flush_retry_deadline_timeout(|_, _| true);
    cloud.note_upload_retries(false);
    let after_outage = cloud.flush_retry_deadline_timeout(|_, _| true);

    // Assert: each cloud attempt uploads again, so a failure that lasts must
    // not be retried every second.
    assert_eq!(local_delays[31], Duration::from_secs(1));
    assert_eq!(cloud_delays[0], Duration::from_millis(10));
    assert_eq!(cloud_delays[31], Duration::from_secs(30));
    assert!(cloud_delays.windows(2).all(|pair| pair[0] <= pair[1]));
    assert!(during_outage.is_some_and(|delay| delay > Duration::from_secs(20)));
    assert!(after_outage.is_some_and(|delay| delay <= Duration::from_secs(1)));
}

/// The waits between 32 failed attempts. The last one is still running.
fn fail_flush_repeatedly(state: &mut RuntimeState) -> Vec<Duration> {
    let immutable = Arc::new(SkipListMemtable::new());
    immutable
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)
        .expect("seed immutable");
    let tracked = state
        .track_new_immutable_flush(0, immutable, 1)
        .expect("track immutable");
    let mut delays = Vec::new();
    for _ in 0..32 {
        if !delays.is_empty() {
            state.make_immutable_flush_retry_due(0);
            state.begin_next_immutable_flush().expect("begin retry");
        }
        let delay = state
            .mark_immutable_flush_failed(tracked.flush_id)
            .expect("mark failed");
        delays.push(delay);
    }
    delays
}

#[test]
fn should_select_size_threshold_flush_candidate_before_segment_gap_candidate() {
    // Arrange
    let mut state = RuntimeState::new(isolated_test_db_path(), false);
    state.limits.memtable_flush_threshold = 4 * 1024;
    state.limits.memtable_size_limit = 1024 * 1024;
    let segment = state.limits.eventual_flush_segment_gap + 50;
    open_segment_at(&mut state, segment);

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
    let segment = state.limits.eventual_flush_segment_gap + 1;
    open_segment_at(&mut state, segment);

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
    let segment = state.limits.eventual_flush_segment_gap + 10;
    open_segment_at(&mut state, segment);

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
    let segment = state.limits.eventual_flush_segment_gap + 20;
    open_segment_at(&mut state, segment);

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
    let mut state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    commit_put(&mut state, b"recovered-key").expect("commit");
    drop(state);

    // Act
    let reopened = RuntimeState::try_new(temp_dir.path(), false).expect("recover state");

    // Assert
    let recovered_bytes = reopened
        .get_cf(0)
        .expect("default column family")
        .memtable
        .size_bytes();
    assert!(recovered_bytes > 0);
    assert_eq!(reopened.total_memtable_bytes, recovered_bytes);
}

// =========== WalState Tests ===========

// Scope: `WalState`/`CompactionState` are plain field bags with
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
    let wal = WalState::default();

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
    assert!(state.snapshot_pins.pinned_sst_names().contains("001.sst"));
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
    assert!(matches!(&result, Err(MidgeError::ResourceLimit(limit))
        if limit.reason() == cntryl_midge_core::common::ResourceLimitReason::Exhausted));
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
    open_segment_at(&mut state, 20);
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
    let segment = state.limits.eventual_flush_segment_gap + 100;
    open_segment_at(&mut state, segment);

    // Act
    let by_bytes = state.next_flush_candidate(EventualFlush::WalBytes);
    let by_segments = state.next_flush_candidate(EventualFlush::SegmentGap);

    // Assert
    assert!(by_bytes.is_none(), "{by_bytes:?}");
    assert!(by_segments.is_some());
}

#[test]
fn should_flush_the_blocking_family_first_when_the_wal_history_fills() {
    // Arrange: the default family started later, but it blocks retirement.
    let mut state = state_with_unflushed_default_family(100);
    let mut older = crate::runtime::state::ColumnFamilyState::new(7, "older".into());
    older
        .memtable
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 2, None)
        .expect("seed older family");
    older.active_memtable_started_at_wal_bytes = 1;
    state.column_families.insert(7, older);

    // Act
    let blocker = state.history_pressure_flush_family(Some(0));
    let unknown = state.history_pressure_flush_family(None);
    let already_flushed = state.history_pressure_flush_family(Some(99));

    // Assert
    assert_eq!(blocker, Some(0));
    assert_eq!(unknown, Some(7));
    assert_eq!(already_flushed, Some(7));
}

#[test]
fn should_recover_the_initial_journal_when_power_is_lost_before_the_first_write(
) -> cntryl_midge_core::common::MidgeResult<()> {
    use cntryl_midge_core::{
        common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT},
        simulation::crash_fs::CrashDevice,
    };
    use cntryl_midge_durability::selection::local;

    // Arrange: FORMAT 12 stores its initial journal and catalog at the root.
    let directory = tempfile::tempdir()?;
    let device = CrashDevice::new();
    let state = RuntimeState::try_from(LocalStartup {
        db_path: directory.path(),
        fs: Arc::new(device.fs()),
        owner: [1; 16],
        memory: &ResourceBudget::new(64 * 1024 * 1024),
        timeout: DEFAULT_STORAGE_IO_TIMEOUT,
    })?;
    let selected = state.local_selection()?.root().clone();

    // Act: crash without flushing rows or shutting down the runtime.
    device.power_loss_with(|_| 0);
    drop(state);
    let mut rows = 0;
    let recovered = local::salvage_wal(&device.fs(), |_| {
        rows += 1;
        Ok(())
    })?;

    // Assert: the exact initial selection and its empty journal survived.
    assert_eq!(recovered, selected);
    assert!(recovered.active.is_some());
    assert_eq!(rows, 0);
    Ok(())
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
        state.writer_epoch,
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
fn should_refuse_a_conflict_check_when_its_transaction_predates_reclaimed_history() {
    // Arrange: only a commit whose caller gave up can be older than the floor.
    let mut state = RuntimeState::new(PathBuf::from("reclaimed-floor"), true);
    state.get_cf_mut(0).unwrap().reclaimed_floor = 10;

    // Act
    let abandoned = state.ensure_conflict_history(0, 9);
    let pinned = state.ensure_conflict_history(0, 10);

    // Assert
    assert!(matches!(
        abandoned,
        Err(cntryl_midge_core::MidgeError::WriteConflict(_))
    ));
    assert!(pinned.is_ok());
}
