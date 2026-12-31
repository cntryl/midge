use super::{
    first, CrashDevice, Fault, FaultEffect, FaultError, FaultOp, Fs, FsLeaderStore, LeaderStore,
    LeaseClock, Namespace, Roles, DATABASE, WRITER,
};
use crate::selection::local;
use crate::selection::wal::{SegmentWriter, Transaction};
use crate::selection::{digest, Root};
use crate::wal::{encoding::TxnBatchRecord, types::WalOpKind};
use bytes::Bytes;
use cntryl_midge_core::telemetry::{Metrics, TelemetryConfig};
use std::io::Cursor;
use std::sync::Arc;

pub(super) fn row(seq: u64) -> TxnBatchRecord {
    TxnBatchRecord {
        cf_id: 0,
        op: WalOpKind::Insert,
        key: Bytes::from_static(b"key"),
        value: Some(Bytes::new()),
        seq,
        expiration: Some(123),
        range_end: None,
    }
}

pub(super) fn journal(device: &CrashDevice) -> local::Journal {
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let owner = Namespace::new(DATABASE, [6; 16], Roles::ALL).unwrap();
    let claim = owner.claim_local(fs.as_ref()).unwrap();
    let lease = Arc::new(FsLeaderStore::new(Arc::clone(&fs), LeaseClock::default()));
    let epoch = lease
        .acquire_leadership(&hex::encode(WRITER))
        .unwrap()
        .epoch;
    let genesis = local::Genesis {
        database: DATABASE,
        owner: WRITER,
        epoch,
        publication: [3; 16],
        sequence_limit: 16,
        segment_limit: 4,
    };
    local::Journal::initialize(fs, lease, claim, genesis).unwrap()
}

#[test]
fn should_refuse_a_barrier_after_the_spill_source_disconnects_on_the_last_row() {
    use crate::wal::{
        append_completion::WalAppendPrefix, spill::SpillGroup, traits::WalSyncPrefix,
    };
    use cntryl_midge_core::common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT};

    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(512 * 1024);
    let worker = journal(&device).into_writer(memory.clone()).unwrap();
    let before = local::read(&device.fs(), DATABASE).unwrap();
    let txn = batch(1, 2);
    let spill = SpillGroup {
        prefix: WalAppendPrefix {
            barrier_id: 1,
            writer_epoch: before.epoch,
            segment_id: 1,
            first_sequence: txn.begin,
            last_sequence: txn.commit,
        },
        family: txn.family,
        txn_id: txn.id,
    };
    let pending = worker
        .submit_spill(spill, DEFAULT_STORAGE_IO_TIMEOUT, None, None)
        .unwrap()
        .unwrap();
    pending.push(row(2)).unwrap();
    pending.push(row(3)).unwrap();

    // Act
    drop(pending);
    let sync = worker
        .submit_sync_prefix(
            WalSyncPrefix {
                barrier_id: 1,
                writer_epoch: before.epoch,
                segment_id: 1,
                first_sequence: txn.begin,
                last_sequence: txn.commit,
                end_offset: worker.current_pos(),
            },
            DEFAULT_STORAGE_IO_TIMEOUT,
            None,
        )
        .unwrap()
        .and_then(|pending| pending.wait_with_timeout(std::time::Duration::from_secs(1)));
    drop(worker);
    device.power_loss_with(|d| d.options - 1);
    let root = local::replay(&device.fs(), DATABASE, |_, _| panic!("incomplete spill")).unwrap();

    // Assert
    assert!(sync.is_err());
    assert!(!matches!(sync, Err(super::MidgeError::Timeout(_))));
    assert_eq!(root, before);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_materialize_the_verified_wal_under_one_recovery_budget() {
    use cntryl_midge_core::common::resource_budget::ResourceBudget;
    use cntryl_midge_table::memtable::SkipListMemtable;

    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    let mut point = row(2);
    point.value = Some(Bytes::from_static(b"value"));
    let mut range = row(3);
    range.op = WalOpKind::DeleteRange;
    range.expiration = None;
    range.value = None;
    range.range_end = Some(Bytes::from_static(b"z"));
    log.append(batch(1, 2), [Ok([point, range])]).unwrap();
    log.sync_group([9; 16]).unwrap();
    drop(log);
    device.power_loss_with(|d| d.options - 1);
    let before = device.files();
    let tight = ResourceBudget::new(SkipListMemtable::point_growth_bound(3, 5));
    let memory = ResourceBudget::new(1024 * 1024);

    // Act
    let denied = local::recover_memtables(&device.fs(), DATABASE, &tight);
    let recovered = local::recover_memtables(&device.fs(), DATABASE, &memory).unwrap();
    let table = &recovered.memtables[&0];

    // Assert
    assert!(denied.is_err());
    assert_eq!(tight.used(), 0);
    assert_eq!(before, device.files());
    assert_eq!(recovered.through, 4);
    assert!(matches!(
        table.get_key_state_at_with_time(b"key", 2, 100).unwrap(),
        cntryl_midge_core::types::KeyState::Value(value, 2, Some(123), _) if value == b"value"[..]
    ));
    assert!(matches!(
        table.get_key_state_at_with_time(b"key", 2, 124).unwrap(),
        cntryl_midge_core::types::KeyState::Tombstone(2)
    ));
    assert_eq!(table.max_covering_tombstone_seq(b"key", 4), Some(3));
    assert!(memory.used() > 0);
    drop(recovered);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_refuse_to_publish_a_sync_when_the_local_namespace_is_lost_or_replaced() {
    use cntryl_midge_core::io::{FsPath, OpenMode, OpenOptions};

    for replace in [false, true] {
        // Arrange
        let device = CrashDevice::new();
        let fs = device.fs();
        let mut log = journal(&device);
        let before = local::read(&fs, DATABASE).unwrap();
        log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
        let path = FsPath::new("NAMESPACE");
        if replace {
            let other = Namespace::new(DATABASE, [19; 16], Roles::ALL).unwrap();
            let mut file = fs
                .open(
                    &path,
                    OpenOptions {
                        mode: OpenMode::ReadWrite,
                        create: false,
                        create_new: false,
                        truncate: false,
                    },
                )
                .unwrap();
            file.write_at(0, other.encode().to_vec().into()).unwrap();
        } else {
            fs.remove_file(&path).unwrap();
        }
        let observed = Namespace::read_local(&fs).unwrap();

        // Act
        let synced = log.sync_group([8; 16]);

        // Assert
        assert!(
            synced.is_err(),
            "published despite changed claim, replace={replace}"
        );
        assert_eq!(local::read(&fs, DATABASE).unwrap(), before);
        assert_eq!(Namespace::read_local(&fs).unwrap(), observed);
    }
}

#[test]
fn should_leave_the_log_usable_when_a_transaction_needs_another_reservation() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let before = local::read(&device.fs(), DATABASE).unwrap();

    // Act
    let declined = log.append(batch(15, 1), [Ok([row(16)])]);
    let after = local::read(&device.fs(), DATABASE).unwrap();
    let barrier = log.sync_group([8; 16]);

    // Assert
    assert_eq!(before, after);
    assert!(
        matches!(declined, Err(super::MidgeError::Busy(_))),
        "{declined:?}"
    );
    barrier.unwrap();
    device.power_loss_with(|_| 0);
    let mut rows = vec![];
    local::replay(&device.fs(), DATABASE, |_, row| {
        rows.push(row);
        Ok(())
    })
    .unwrap();
    assert_eq!(rows, [row(2)]);
}

#[test]
fn should_extend_both_limits_without_selecting_a_buffered_append() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let old = local::read(&device.fs(), DATABASE).unwrap();

    // Act
    assert!(log.reserve([7; 16], u64::MAX, 1).is_err());
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap(), old);
    let grant = log.reserve([8; 16], 16, 1).unwrap();
    let reserved = local::replay(&device.fs(), DATABASE, |_, _| panic!("not synced")).unwrap();
    log.append(batch(17, 1), [Ok([row(18)])]).unwrap();
    for publication in 9..=12 {
        log.rotate([publication; 16]).unwrap();
    }
    drop(log);
    device.power_loss_with(|_| 0);

    // Assert
    assert_eq!(grant.sequences, Some(17..=32));
    assert_eq!(grant.segments, Some(5..=5));
    assert_eq!(reserved.active, old.active);
    assert_eq!(reserved.identity().unwrap(), grant.selection);
    let mut rows = vec![];
    let final_root = local::replay(&device.fs(), DATABASE, |_, row| {
        rows.push(row);
        Ok(())
    })
    .unwrap();
    assert_eq!(rows, [row(2), row(18)]);
    assert_eq!(final_root.active.unwrap().segment, 5);
}

#[test]
fn should_fence_the_allocator_when_reservation_sync_is_uncertain() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    let fault = device.inject(Fault {
        op: FaultOp::SyncDir,
        path: String::new(),
        nth: 1,
        effect: FaultEffect::After,
        error: FaultError::Io,
    });

    // Act
    let failed = log.reserve([8; 16], 16, 1);
    let retry = log.reserve([9; 16], 16, 1);
    let used = log.append(batch(17, 1), [Ok([row(18)])]);
    drop(log);
    device.power_loss_with(|_| 0);

    // Assert
    assert!(device.fired(fault));
    assert!(failed.is_err());
    assert!(retry.is_err());
    assert!(used.is_err());
    let durable = local::read(&device.fs(), DATABASE).unwrap();
    assert_eq!((durable.sequence_limit, durable.segment_limit), (32, 5));
}

#[test]
fn should_refuse_missing_or_damaged_metadata_before_delivering_selected_wal_rows() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let selected = log.sync_group([8; 16]).unwrap().clone();
    drop(log);
    device.power_loss_with(|_| 0);

    // Act
    for reference in [&selected.manifest, &selected.intents] {
        let path = local::metadata_path(reference).unwrap();
        let mut files = device.files();
        let data = files.get_mut(&path.0).unwrap();
        reference.verify(data, None).unwrap();
        data[0] ^= 1;

        // Assert
        let bad = CrashDevice::with_files(&files);
        assert!(local::replay(&bad.fs(), DATABASE, |_, _| panic!("unverified metadata")).is_err());
        files.remove(&path.0);
        let missing = CrashDevice::with_files(&files);
        assert!(local::replay(&missing.fs(), DATABASE, |_, _| panic!("missing metadata")).is_err());
    }
}

#[test]
fn should_exclude_dropped_family_rows_when_the_name_is_recreated_after_a_crash() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    let original = log.create_family("events", [31; 16]).unwrap();
    let old_txn = Transaction {
        family: original,
        ..batch(1, 1)
    };
    let old_record = TxnBatchRecord {
        cf_id: original,
        ..row(2)
    };
    log.append(old_txn, [Ok([old_record])]).unwrap();
    log.sync_group([32; 16]).unwrap();
    log.rotate([33; 16]).unwrap();

    // Act
    log.drop_family(original, [34; 16]).unwrap();
    let next = log.create_family("events", [35; 16]).unwrap();
    let stale = Transaction {
        family: original,
        ..batch(4, 1)
    };
    assert!(log
        .append(
            stale,
            [Ok([TxnBatchRecord {
                cf_id: original,
                ..row(5)
            }])]
        )
        .is_err());
    let retained = TxnBatchRecord {
        cf_id: next,
        ..row(5)
    };
    log.append(
        Transaction {
            family: next,
            ..batch(4, 1)
        },
        [Ok([retained.clone()])],
    )
    .unwrap();
    log.sync_group([36; 16]).unwrap();
    drop(log);
    device.power_loss_with(|_| 0);

    // Assert
    assert!(next > original);
    let mut rows = Vec::new();
    let selected = local::replay(&device.fs(), DATABASE, |_, record| {
        rows.push(record);
        Ok(())
    })
    .unwrap();
    assert_eq!(rows, [retained]);
    let catalog = local::Catalog::read(&device.fs(), &selected).unwrap();
    assert_eq!(catalog.family_id("events"), Some(next));
    assert_eq!(catalog.family_frontier(next).unwrap(), 0);
    assert!(catalog.family_frontier(original).is_err());
    assert!(catalog.family_frontier(next + 1).is_err());
}

#[test]
fn should_recover_only_synced_groups_when_buffered_writes_reach_disk_before_a_crash() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    log.append(batch(4, 1), [Ok([row(5)])]).unwrap();
    let selected = log.sync_group([8; 16]).unwrap().clone();
    log.append(batch(7, 1), [Ok([row(8)])]).unwrap();
    drop(log);

    // Act
    device.power_loss_with(|decision| decision.options - 1);
    let mut rows = Vec::new();
    let recovered = local::replay(&device.fs(), DATABASE, |_, record| {
        rows.push(record);
        Ok(())
    })
    .unwrap();

    // Assert
    assert_eq!(selected, recovered);
    assert_eq!(rows, [row(2), row(5)]);
    let mut files = device.files();
    let wal = files.get_mut(&local::segment_path(1).0).unwrap();
    let end = usize::try_from(selected.active.unwrap().end).unwrap();
    assert!(wal.len() > end);
    wal.truncate(end - 1);
    assert!(local::replay(
        &CrashDevice::with_files(&files).fs(),
        DATABASE,
        |_, _| panic!("partial")
    )
    .is_err());
}

fn observe_wal_syncs(journal: &local::Journal) -> Arc<Metrics> {
    let counters = Arc::new(Metrics::new(&TelemetryConfig::default().with_enabled(true)));
    journal.wal_counters().attach(counters.clone());
    counters
}

#[test]
fn should_fence_an_idle_barrier_when_the_existing_wal_cannot_be_synced() {
    use cntryl_midge_core::common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT};

    // Arrange
    let device = CrashDevice::new();
    let log = journal(&device);
    let counters = observe_wal_syncs(&log);
    let before = local::read(&device.fs(), DATABASE).unwrap();
    let worker = log.into_writer(ResourceBudget::new(512 * 1024)).unwrap();
    let fault = device.inject(Fault {
        op: FaultOp::Sync,
        path: local::segment_path(before.active.unwrap().segment).0,
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let result = worker.sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT);

    // Assert
    assert!(
        device.fired(fault),
        "an idle Sync must issue a physical WAL barrier"
    );
    assert!(result.is_err());
    assert!(worker
        .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .is_err());
    assert_eq!(counters.snapshot().wal_fsync_count, 0);
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap(), before);
}

#[test]
fn should_count_only_completed_root_syncs_when_a_publication_step_fails() {
    for (op, path) in [(FaultOp::Sync, "ROOT.tmp"), (FaultOp::SyncDir, "")] {
        // Arrange
        let device = CrashDevice::new();
        let mut log = journal(&device);
        log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
        let syncs = log.root_syncs();
        let counters = observe_wal_syncs(&log);
        let before = syncs.snapshot();
        let fault = device.inject(Fault {
            op,
            path: path.into(),
            nth: 1,
            effect: FaultEffect::Before,
            error: FaultError::Io,
        });

        // Act
        let result = log.sync_group([8; 16]);
        let after = syncs.snapshot();

        // Assert
        assert!(device.fired(fault));
        assert!(result.is_err());
        assert_eq!(counters.snapshot().wal_fsync_count, 1);
        let reached_directory = u64::from(op == FaultOp::SyncDir);
        assert_eq!(after.file_attempts - before.file_attempts, 1);
        assert_eq!(
            after.file_completed - before.file_completed,
            reached_directory
        );
        assert_eq!(
            after.directory_attempts - before.directory_attempts,
            reached_directory
        );
        assert_eq!(after.directory_completed, before.directory_completed);
        assert!(log.append(batch(4, 1), [Ok([row(5)])]).is_err());
    }
}

#[test]
fn should_fence_without_advancing_the_root_when_the_group_wal_sync_fails() {
    for effect in [FaultEffect::Before, FaultEffect::After] {
        // Arrange
        let device = CrashDevice::new();
        let mut log = journal(&device);
        let counters = observe_wal_syncs(&log);
        let root = local::read(&device.fs(), DATABASE).unwrap();
        log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
        let fault = device.inject(Fault {
            op: FaultOp::Sync,
            path: local::segment_path(1).0,
            nth: 1,
            effect,
            error: FaultError::Io,
        });

        // Act
        let result = log.sync_group([8; 16]);

        // Assert
        assert!(result.is_err());
        assert!(device.fired(fault));
        assert_eq!(counters.snapshot().wal_fsync_count, 0);
        assert!(log.append(batch(4, 1), [Ok([row(5)])]).is_err());
        device.power_loss_with(|_| 0);
        assert_eq!(
            local::replay(&device.fs(), DATABASE, |_, _| panic!("unselected")).unwrap(),
            root
        );
    }
}

pub(super) fn batch(begin: u64, count: u64) -> Transaction {
    Transaction {
        id: 100 + begin,
        family: 0,
        begin,
        commit: begin + count + 1,
    }
}

#[test]
fn should_replay_once_when_the_entire_rotated_chain_is_intact() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    log.rotate([7; 16]).unwrap();
    log.append(batch(4, 1), [Ok([row(5)])]).unwrap();
    log.rotate([8; 16]).unwrap();
    log.append(batch(8, 1), [Ok([row(9)])]).unwrap();
    let last = log.sync_group([9; 16]).unwrap().clone();
    drop(log);
    device.power_loss_with(|_| 0);

    // Act
    let mut rows = Vec::new();
    let root = local::replay(&device.fs(), DATABASE, |_, record| {
        rows.push(record);
        Ok(())
    })
    .unwrap();

    // Assert
    assert_eq!(last, root);
    assert_eq!(rows, [row(2), row(5), row(9)]);
    let history = local::history_path(root.wal.as_ref().unwrap().id);
    for path in [
        local::segment_path(1),
        local::segment_path(2),
        local::segment_path(3),
        history,
    ] {
        let mut files = device.files();
        files.get_mut(&path.0).unwrap().pop();
        let bad = CrashDevice::with_files(&files);
        assert!(local::replay(&bad.fs(), DATABASE, |_, _| panic!("incomplete chain")).is_err());
    }
}

#[test]
fn should_retain_the_selected_root_when_rotation_cannot_sync_an_appended_suffix() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let selected = log.sync_group([7; 16]).unwrap().clone();
    log.append(batch(4, 1), [Ok([row(5)])]).unwrap();
    let fault = device.inject(Fault {
        op: FaultOp::Sync,
        path: local::segment_path(selected.active.unwrap().segment).0,
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let rotated = log.rotate([8; 16]).map(drop);
    drop(log);
    device.power_loss_with(|_| 0);
    let mut rows = Vec::new();
    let recovered = local::replay(&device.fs(), DATABASE, |_, record| {
        rows.push(record);
        Ok(())
    })
    .unwrap();

    // Assert
    assert!(device.fired(fault));
    assert!(rotated.is_err());
    assert_eq!(recovered, selected);
    assert_eq!(rows, [row(2)]);
}

#[test]
fn should_recover_the_previous_selection_when_a_new_segment_cannot_be_synced() {
    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let before = log.sync_group([7; 16]).unwrap().clone();
    log.append(batch(4, 1), [Ok([row(5)])]).unwrap();
    let fault = device.inject(Fault {
        op: FaultOp::Sync,
        path: local::segment_path(2).0,
        nth: 1,
        effect: FaultEffect::After,
        error: FaultError::Io,
    });

    // Act
    let result = log.rotate([8; 16]);

    // Assert
    assert!(result.is_err());
    assert!(device.fired(fault));
    assert!(log.sync_group([9; 16]).is_err());
    device.power_loss_with(|d| d.options - 1);
    let mut rows = Vec::new();
    let recovered = local::replay(&device.fs(), DATABASE, |_, record| {
        rows.push(record);
        Ok(())
    })
    .unwrap();
    assert_eq!(rows, [row(2)]);
    assert_eq!(recovered, before);
}

#[test]
fn should_preserve_the_local_selection_when_catalog_memory_is_busy() {
    use cntryl_midge_core::common::{
        resource_budget::ResourceBudget, MidgeError, DEFAULT_STORAGE_IO_TIMEOUT,
    };

    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let (mut journal, recovered) = local::open(
        Arc::new(device.fs()),
        WRITER,
        &memory,
        DEFAULT_STORAGE_IO_TIMEOUT,
    )
    .unwrap();
    let before = device.files();
    let busy = memory
        .reserve(memory.limit() - 128, "held by recovery")
        .unwrap();

    // Act
    let refused = journal.create_family("events", [7; 16]);
    let after = device.files();
    drop(busy);
    let id = journal.create_family("events", [8; 16]);
    drop(journal);
    device.power_loss_with(|_| 0);
    let root = local::read(&device.fs(), recovered.root.database).unwrap();
    let selected = local::Catalog::read(&device.fs(), &root).unwrap();

    // Assert
    assert!(matches!(refused, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(before, after);
    assert_eq!(id.unwrap(), 1);
    assert_eq!(selected.family_id("events"), Some(1));
    assert_eq!(root.publication, [8; 16]);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_open_a_new_local_writer_only_after_recovering_the_selected_cut() {
    use cntryl_midge_core::common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT};

    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let (mut journal, initial) = local::open(
        Arc::new(device.fs()),
        WRITER,
        &memory,
        DEFAULT_STORAGE_IO_TIMEOUT,
    )
    .unwrap();
    journal.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let cut = journal.sync_group([7; 16]).unwrap().clone();
    journal.append(batch(4, 1), [Ok([row(5)])]).unwrap();
    drop(journal);
    device.power_loss_with(|d| d.options - 1);
    let lease = FsLeaderStore::new(Arc::new(device.fs()), LeaseClock::default());
    lease
        .release_if_owner(&hex::encode(WRITER), cut.epoch)
        .unwrap();

    // Act
    let (mut resumed, recovered) = local::open(
        Arc::new(device.fs()),
        [9; 16],
        &memory,
        DEFAULT_STORAGE_IO_TIMEOUT,
    )
    .unwrap();
    let stale = resumed.append(batch(4, 1), [Ok([row(5)])]);
    let next = cut.sequence_limit + 1;
    resumed
        .append(batch(next, 1), [Ok([row(next + 1)])])
        .unwrap();
    let active = resumed.sync_group([10; 16]).unwrap().clone();
    drop(resumed);
    device.power_loss_with(|d| d.options - 1);
    let mut rows = vec![];
    local::replay(&device.fs(), cut.database, |_, row| {
        rows.push(row.seq);
        Ok(())
    })
    .unwrap();

    // Assert
    assert!(initial.memtables.is_empty());
    assert_eq!(recovered.root, cut);
    assert_eq!(recovered.through, 3);
    assert!(stale.is_err());
    assert!(active.epoch > cut.epoch);
    assert!(active.active.unwrap().segment > cut.segment_limit);
    assert_eq!(rows, [2, next + 1]);
}

fn lease_options() -> local::LeaseOptions {
    local::LeaseOptions {
        ttl: std::time::Duration::from_secs(30),
        clock_skew_tolerance: std::time::Duration::from_secs(1),
        clock: LeaseClock::default(),
        storage_io_timeout: cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
    }
}

#[test]
fn should_keep_the_same_writer_until_the_verified_local_lease_is_released() {
    use crate::lease::PrimaryLease;
    use cntryl_midge_core::common::{resource_budget::ResourceBudget, MidgeError};

    // Arrange
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let open = || local::open_leased(Arc::new(device.fs()), &memory, lease_options(), None);
    let mut live = open().unwrap();
    let original = live.recovered.root.clone();
    let before = device.files();

    // Act
    let rejected = open();
    let after = device.files();
    live.lease.renew().unwrap();
    live.journal.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let synced = live.journal.sync_group([9; 16]).unwrap().clone();
    drop(live);
    let next = open().unwrap();
    let selected = local::read(&device.fs(), original.database).unwrap();

    // Assert
    assert!(matches!(rejected, Err(MidgeError::LeaseHeld(_))));
    assert_eq!(before, after);
    assert_eq!(synced.owner, original.owner);
    assert_eq!(synced.epoch, original.epoch);
    assert_eq!(next.recovered.through, 3);
    assert!(selected.epoch > synced.epoch);
    assert_eq!(next.lease.epoch(), selected.epoch);
    assert_eq!(next.lease.holder_id(), hex::encode(selected.owner));
    assert_ne!(selected.owner, synced.owner);
}

#[test]
fn should_refuse_every_inexact_format_marker_when_opening_a_store() {
    use cntryl_midge_core::common::{resource_budget::ResourceBudget, MidgeError};

    // Arrange
    let initial = CrashDevice::new();
    drop(journal(&initial));
    let markers = [
        "midge-format-version=4\n",
        "midge-format-version=10\n",
        "midge-format-version=11\n",
        "midge-format-version=13\n",
        " midge-format-version=12\n",
        "midge-format-version=12 \n",
        "midge-format-version=12\n\n",
        "midge-format-version=12\r\n",
        "midge-format-version=12",
        "midge-format-version=+12\n",
        "midge-format-version=012\n",
        "not-a-format-marker\n",
    ];
    let memory = ResourceBudget::new(1024 * 1024);

    for marker in markers {
        let mut files = initial.files();
        files.insert("FORMAT".into(), marker.as_bytes().to_vec());
        let device = CrashDevice::with_files(&files);

        // Act
        let read = local::read(&device.fs(), DATABASE);
        let opened = local::open_leased(Arc::new(device.fs()), &memory, lease_options(), None);

        // Assert
        assert!(
            matches!(read, Err(MidgeError::CompatibilityError(_))),
            "{marker:?}: {read:?}"
        );
        assert!(
            matches!(opened, Err(MidgeError::CompatibilityError(_))),
            "{marker:?}"
        );
        assert_eq!(device.files(), files, "{marker:?}");
    }
}

#[test]
fn should_reject_a_damaged_or_legacy_store_before_claiming_a_writer_lease() {
    use cntryl_midge_core::common::resource_budget::ResourceBudget;
    use std::collections::BTreeMap;

    // Arrange
    let initial = CrashDevice::new();
    let mut log = journal(&initial);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    log.sync_group([9; 16]).unwrap();
    drop(log);
    let mut damaged = initial.files();
    damaged.get_mut(&local::segment_path(1).0).unwrap().pop();
    let old = BTreeMap::from([("FORMAT".to_string(), b"midge-format-version=10\n".to_vec())]);
    let mut mixed = initial.files();
    mixed.insert("FORMAT".into(), b"midge-format-version=10\n".to_vec());
    let mut unmarked = initial.files();
    unmarked.remove("FORMAT").unwrap();
    let memory = ResourceBudget::new(1024 * 1024);

    // Act
    for files in [old, mixed, unmarked, damaged] {
        let device = CrashDevice::with_files(&files);
        let names = device.names_ever();
        let result = local::open_leased(Arc::new(device.fs()), &memory, lease_options(), None);

        // Assert
        assert!(result.is_err());
        assert_eq!(device.files(), files);
        assert_eq!(device.names_ever(), names);
        assert_eq!(memory.used(), 0);
    }
}

#[test]
fn should_skip_every_previous_reservation_when_restarting_after_a_second_crash() {
    use cntryl_midge_core::common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT};

    // Arrange
    let device = CrashDevice::new();
    let mut log = journal(&device);
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    log.sync_group([7; 16]).unwrap();
    log.append(batch(6, 1), [Ok([row(7)])]).unwrap();
    drop(log);
    device.power_loss_with(|d| d.options - 1);
    let previous = local::read(&device.fs(), DATABASE).unwrap();
    let lease = FsLeaderStore::new(Arc::new(device.fs()), LeaseClock::default());
    lease
        .release_if_owner(&hex::encode(previous.owner), previous.epoch)
        .unwrap();
    let memory = ResourceBudget::new(1024 * 1024);
    let open = |owner| {
        local::open(
            Arc::new(device.fs()),
            owner,
            &memory,
            DEFAULT_STORAGE_IO_TIMEOUT,
        )
    };
    let fault = device.inject(Fault {
        op: FaultOp::Sync,
        path: local::segment_path(previous.segment_limit + 1).0,
        nth: 1,
        effect: FaultEffect::After,
        error: FaultError::Io,
    });

    // Act
    assert!(open([10; 16]).is_err());
    assert!(device.fired(fault));
    device.power_loss_with(|d| d.options - 1);
    let reservation = local::read(&device.fs(), DATABASE).unwrap();
    let (mut successor, _) = open([20; 16]).unwrap();
    let abandoned = previous.sequence_limit + 1;
    assert!(successor
        .append(batch(abandoned, 1), [Ok([row(abandoned + 1)])])
        .is_err());
    let next = reservation.sequence_limit + 1;
    successor
        .append(batch(next, 1), [Ok([row(next + 1)])])
        .unwrap();
    let landed = successor.sync_group([30; 16]).unwrap().clone();
    drop(successor);
    device.power_loss_with(|_| 0);

    // Assert
    assert!(reservation.sequence_limit > previous.sequence_limit);
    assert!(reservation.segment_limit > previous.segment_limit);
    assert_eq!(
        landed.active.unwrap().segment,
        reservation.segment_limit + 1
    );
    let mut rows = Vec::new();
    let recovered = local::replay(&device.fs(), DATABASE, |_, record| {
        rows.push(record);
        Ok(())
    })
    .unwrap();
    assert_eq!(landed, recovered);
    assert_eq!(rows, [row(2), row(next + 1)]);
}

fn segment() -> (Root, Vec<u8>, usize) {
    let mut root = first();
    let mut bytes = Vec::new();
    let mut writer = SegmentWriter::start(&mut bytes, &root, 1, None).unwrap();
    writer.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let first_end = writer.prefix().unwrap().end;
    writer
        .append(batch(8, 3), [Ok([row(9)]), Ok([row(10)]), Ok([row(11)])])
        .unwrap();
    root.active = Some(writer.prefix().unwrap());
    (root, bytes, usize::try_from(first_end).unwrap())
}

#[test]
fn should_recover_only_complete_selected_commits_when_rotation_leaves_an_unselected_tail() {
    // Arrange
    let (root, mut bytes, _) = segment();
    bytes.extend_from_within(..);
    let mut recovered = Vec::new();

    // Act
    let summary = root
        .replay_active(&mut Cursor::new(bytes), None, |txn, record| {
            recovered.push((txn.commit, record));
            Ok(())
        })
        .unwrap();

    // Assert
    assert_eq!(
        recovered,
        [(3, row(2)), (12, row(9)), (12, row(10)), (12, row(11))]
    );
    assert_eq!(summary.maxima[&0], 12);
    assert_eq!(summary.link.last_sequence, 12);
    assert_eq!(summary.link.digest, root.active.unwrap().digest);
}

fn refuses(root: &Root, bytes: &[u8]) {
    let result = root.replay_active(&mut Cursor::new(bytes), None, |_, _| {
        panic!("partial replay")
    });
    assert!(result.is_err());
}

#[test]
fn should_refuse_every_short_selected_prefix_before_applying_the_first_row() {
    // Arrange
    let (mut root, bytes, _) = segment();

    // Act
    let valid = root.replay_active(&mut Cursor::new(&bytes), None, |_, _| Ok(()));

    // Assert
    assert!(valid.is_ok());
    for end in 0..bytes.len() {
        refuses(&root, &bytes[..end]);
    }
    root.sequence_limit = 11;
    refuses(&root, &bytes);
    root.sequence_limit = 12;
    root.database[0] ^= 1;
    refuses(&root, &bytes);
}

fn frame_end(bytes: &[u8], start: usize) -> usize {
    start + 8 + u32::from_le_bytes(bytes[start..start + 4].try_into().unwrap()) as usize
}

#[test]
fn should_check_the_decoded_value_budget_when_a_full_size_wal_entry_compresses() {
    use crate::wal::frame::WAL_MAX_RECORD_LEN;

    // Arrange
    let mut root = first();
    let mut writer = SegmentWriter::start(Vec::new(), &root, 1, None).unwrap();
    let size = WAL_MAX_RECORD_LEN - 34;
    let mut point = row(2);
    point.value = Some(Bytes::from(vec![7; size]));
    writer.append(batch(1, 1), [Ok([point])]).unwrap();
    let (bytes, prefix, _) = writer.seal().unwrap();
    root.active = Some(prefix);
    assert!(bytes.len() < 1024 * 1024);

    // Act
    let mut corrupt = bytes.clone();
    let mut damaged = root.clone();
    // Forge a size above the decoder ceiling with a valid transaction digest,
    // frame CRC and selected prefix. The LZ4 size precedes the encoded bytes.
    let body = frame_end(&bytes, 0) + crate::wal::frame::WAL_FRAME_HEADER_LEN;
    let encoded = body + 40 + 10 + 8 + 3; // TX12 header, member, TTL, key.
    corrupt[encoded..encoded + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    let end = corrupt.len();
    let hash = digest(&corrupt[body..end - 36]);
    corrupt[end - 32..].copy_from_slice(&hash);
    let crc = crc32c::crc32c(&corrupt[body..]);
    corrupt[body - 4..body].copy_from_slice(&crc.to_le_bytes());
    damaged.active.as_mut().unwrap().digest = digest(&corrupt);
    let denied = crate::selection::wal::scan_stream(
        &mut bytes.as_slice(),
        &root,
        prefix,
        None,
        1024 * 1024,
        |_, _| panic!("oversized value reached replay"),
    );
    let mut recovered = Vec::new();
    root.replay_active(&mut Cursor::new(bytes), None, |_, point| {
        recovered.push(point);
        Ok(())
    })
    .unwrap();

    // Assert
    refuses(&damaged, &corrupt);
    assert!(matches!(denied, Err(super::MidgeError::ResourceLimit(_))));
    assert_eq!(recovered.len(), 1);
    let point = &recovered[0];
    assert_eq!(point.expiration, Some(123));
    let value = point.value.as_ref().unwrap();
    assert_eq!(value.len(), size);
    assert!(value.iter().all(|byte| *byte == 7));
}

#[test]
fn should_refuse_a_full_size_wal_entry_when_its_final_commit_is_torn() {
    use crate::wal::frame::WAL_MAX_RECORD_LEN;

    // Arrange: a single entry fits one member frame without its commit digest.
    let mut root = first();
    let mut writer = SegmentWriter::start(Vec::new(), &root, 1, None).unwrap();
    let mut point = row(2);
    let size = WAL_MAX_RECORD_LEN - 60;
    point.key = Bytes::from(vec![b'x'; size]);
    writer.append(batch(1, 1), [Ok([point])]).unwrap();
    let (mut bytes, prefix, _) = writer.seal().unwrap();
    root.active = Some(prefix);
    let mut recovered = 0;
    root.replay_active(&mut Cursor::new(&bytes), None, |_, record| {
        assert_eq!(record.key.len(), size);
        assert!(record.key.iter().all(|byte| *byte == b'x'));
        recovered += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(recovered, 1);

    // Act: the member frame is complete but its commit is absent.
    let body_end = frame_end(&bytes, frame_end(&bytes, 0));
    assert!(body_end < bytes.len());
    bytes.truncate(body_end);
    let torn = root.active.as_mut().unwrap();
    torn.end = bytes.len() as u64;
    torn.digest = digest(&bytes);

    // Assert
    refuses(&root, &bytes);
}

#[test]
fn should_reject_broken_spill_sequences_when_the_prefix_digest_matches() {
    // Arrange
    let (mut root, bytes, a) = segment();
    let b = frame_end(&bytes, a);
    let c = frame_end(&bytes, b);

    // Act
    for broken in [
        [&bytes[..a], &bytes[b..c], &bytes[a..b], &bytes[c..]].concat(),
        [&bytes[..b], &bytes[a..b], &bytes[c..]].concat(),
        bytes[..c].to_vec(),
    ] {
        let prefix = root.active.as_mut().unwrap();
        prefix.digest = digest(&broken);
        prefix.end = broken.len() as u64;

        // Assert
        refuses(&root, &broken);
    }
}

#[test]
fn should_invalidate_partial_writer_when_a_spilled_member_changes_family() {
    // Arrange
    let root = first();
    let mut writer = SegmentWriter::start(Vec::new(), &root, 1, None).unwrap();
    let other = TxnBatchRecord { cf_id: 5, ..row(3) };

    // Act
    let result = writer.append(batch(1, 2), [Ok([row(2)]), Ok([other])]);

    // Assert
    assert!(result.is_err());
    assert!(writer.prefix().is_err());
    assert!(writer.append(batch(4, 1), [Ok([row(5)])]).is_err());
}

#[test]
fn should_keep_the_prior_selected_prefix_when_the_next_barrier_fails() {
    // Arrange
    let mut root = first();
    let mut bytes = Vec::new();
    let mut writer = SegmentWriter::start(&mut bytes, &root, 1, None).unwrap();
    writer.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    root.active = Some(writer.sync(|_| Ok(())).unwrap());
    writer.append(batch(4, 1), [Ok([row(5)])]).unwrap();

    // Act
    let failed = writer.sync(|_| Err(crate::selection::invalid("sync failure")));

    // Assert
    assert!(failed.is_err());
    assert!(writer.seal().is_err());
    let summary = root
        .replay_active(&mut Cursor::new(bytes), None, |_, row| {
            assert_eq!(row.seq, 2);
            Ok(())
        })
        .unwrap();
    assert_eq!(summary.link.last_sequence, 3);
}

#[test]
fn should_reject_a_sibling_segment_when_the_expected_predecessor_differs() {
    // Arrange
    let mut root = first();
    let mut writer = SegmentWriter::start(Vec::new(), &root, 1, None).unwrap();
    writer.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let (_, _, sealed) = writer.seal().unwrap();
    let mut link = sealed.link;
    let mut next = SegmentWriter::start(Vec::new(), &root, 3, Some(link)).unwrap();
    next.append(batch(6, 1), [Ok([row(7)])]).unwrap();
    let (bytes, prefix, expected) = next.seal().unwrap();
    root.active = Some(prefix);

    // Act
    let mut source = Cursor::new(bytes);
    let replay = root
        .replay_active(&mut source, Some(link), |_, _| Ok(()))
        .unwrap();
    link.digest[0] ^= 1;
    let sibling = root.replay_active(&mut source, Some(link), |_, _| panic!("wrong chain"));

    // Assert
    assert_eq!(replay, expected);
    assert!(sibling.is_err());
    assert!(SegmentWriter::start(Vec::new(), &root, 5, Some(link)).is_err());
}

#[test]
fn should_export_only_verified_raw_transactions_when_the_selected_commit_is_torn() {
    // Arrange
    let (root, mut bytes, boundary) = segment();
    bytes.pop();
    let selected = root.active.unwrap();
    refuses(&root, &bytes);
    let mut exports = Vec::new();

    // Act
    let report = root
        .salvage_active(&mut Cursor::new(&bytes), None, |raw| {
            exports.push(raw);
            Ok(())
        })
        .unwrap();

    // Assert
    assert_eq!(report.omitted, boundary as u64..selected.end);
    assert!(report.damage.is_some());
    assert_eq!(exports.len(), 1);
    assert_eq!(exports[0].selected, selected);
    assert_eq!(exports[0].database, root.database);
    assert_eq!(exports[0].transaction, batch(1, 1));
    assert_eq!(exports[0].record, row(2));
    refuses(&root, &bytes);
}

#[test]
fn should_stop_before_the_first_bad_transaction_without_resynchronizing_or_claiming_visibility() {
    // Arrange
    let (root, mut bytes, boundary) = segment();
    let first = frame_end(&bytes, 0);
    bytes[boundary - 1] ^= 1;

    // Act
    let report = root
        .salvage_active(&mut Cursor::new(&bytes), None, |_| {
            panic!("untrusted suffix")
        })
        .unwrap();

    // Assert
    assert_eq!(report.omitted, first as u64..root.active.unwrap().end);
    assert!(report.damage.is_some());
    bytes[8] ^= 1;
    assert!(root
        .salvage_active(&mut Cursor::new(&bytes), None, |_| panic!("wrong header"))
        .is_err());
}

/// One segment holds a row from more families than a history page could list.
/// No family is flushed, so every sealed segment has to stay reachable.
#[test]
fn should_reopen_every_row_when_a_sealed_segment_holds_thousands_of_families() {
    use cntryl_midge_core::common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT};

    // Arrange
    const FAMILIES: u32 = 16_000;
    let device = CrashDevice::new();
    let mut log = journal(&device);
    log.reserve([20; 16], 1 << 20, 1 << 10).unwrap();
    log.edit_catalog([21; 16], |catalog| {
        (1..FAMILIES).try_for_each(|id| catalog.create(&format!("f{id}")).map(drop))
    })
    .unwrap();

    // Act
    let mut sequence = 1;
    for publication in [[22; 16], [23; 16]] {
        for family in 0..FAMILIES {
            let txn = Transaction {
                family,
                ..batch(sequence, 1)
            };
            let record = TxnBatchRecord {
                cf_id: family,
                ..row(sequence + 1)
            };
            log.append(txn, [Ok([record])]).unwrap();
            sequence = txn.commit + 1;
        }
        log.rotate(publication).unwrap();
    }
    drop(log);
    let memory = ResourceBudget::new(256 * 1024 * 1024);
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let (_, recovered) = local::open(fs, [8; 16], &memory, DEFAULT_STORAGE_IO_TIMEOUT).unwrap();

    // Assert
    assert_eq!(recovered.memtables.len(), FAMILIES as usize);
    assert_eq!(recovered.through, sequence - 1);
}
