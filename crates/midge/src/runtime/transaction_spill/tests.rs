use super::*;

mod bounded_decode;

fn root_at(directory: &std::path::Path) -> Arc<dyn Fs> {
    cntryl_midge_core::io::real::test_root(directory)
}

/// The host file behind a spill key in a host-backed test root.
fn host_path(root: &SpillRoot, path: &FsPath) -> std::path::PathBuf {
    root.host_addressing()
        .expect("host-backed test root")
        .root
        .join(&path.0)
}

#[test]
fn should_reject_spill_before_creating_files_when_shared_disk_budget_is_exhausted(
) -> MidgeResult<()> {
    // Arrange
    let dir = tempfile::tempdir()?;
    let storage = cntryl_midge_storage::LocalStorageBudget::for_recovery(128, 0);
    let mut writes = TransactionWriteSet::new(
        Arc::new(TransactionMemoryPool::new(0).with_local_storage(Some(storage.clone()))),
        &root_at(dir.path()),
        false,
        1,
    );

    // Act
    let result = writes.push(put(b"key", &[0x5A; 256]));

    // Assert
    assert!(matches!(result, Err(MidgeError::NoSpace(_))), "{result:?}");
    assert!(writes.is_empty());
    assert!(!dir.path().join("txn").exists());
    assert_eq!(storage.budget_snapshot().total_committed_bytes, 0);
    Ok(())
}

#[test]
fn should_preserve_existing_spill_files_given_run_name_collision() -> MidgeResult<()> {
    // Arrange
    let dir = tempfile::tempdir()?;
    let pool = Arc::new(TransactionMemoryPool::new(0));
    for (txn_id, suffix) in [(1, "run.tmp"), (2, "run")] {
        let name = format!("{txn_id:016x}-00000000.{suffix}");
        let collision = dir.path().join("txn").join(&name);
        std::fs::create_dir_all(collision.parent().expect("spill directory"))?;
        std::fs::write(&collision, b"owned by an earlier run")?;
        let mut writes =
            TransactionWriteSet::new(Arc::clone(&pool), &root_at(dir.path()), false, txn_id);

        // Act
        let result = writes.push(put(b"key", b"value"));

        // Assert
        assert!(
            matches!(result, Err(MidgeError::Internal(_))),
            "collision at {name} should be reported as an engine collision: {result:?}"
        );
        assert_eq!(
            std::fs::read(&collision)?,
            b"owned by an earlier run",
            "collision at {name} must not replace or remove the existing spill"
        );
        let remaining = std::fs::read_dir(dir.path().join("txn"))?
            .map(|entry| entry.expect("spill entry").file_name())
            .collect::<Vec<_>>();
        assert_eq!(remaining.len(), 1, "failed run left its own scratch files");
        assert_eq!(remaining[0], std::ffi::OsStr::new(&name));
        std::fs::remove_file(collision)?;
    }
    Ok(())
}

#[test]
fn should_hold_spill_disk_charge_through_commit_source_until_files_are_removed() -> MidgeResult<()>
{
    // Arrange
    let dir = tempfile::tempdir()?;
    let storage = cntryl_midge_storage::LocalStorageBudget::for_recovery(4096, 0);
    let mut writes = TransactionWriteSet::new(
        Arc::new(TransactionMemoryPool::new(0).with_local_storage(Some(storage.clone()))),
        &root_at(dir.path()),
        false,
        1,
    );
    writes.push(put(b"key", &[0x5A; 256]))?;
    let charged = storage.budget_snapshot().total_committed_bytes;

    // Act
    let source = writes.take_source();
    drop(writes);
    let wal_admission = storage.admit_local_scratch_bytes(4097 - charged);

    // Assert
    assert!(charged > 0);
    assert_eq!(storage.budget_snapshot().total_committed_bytes, charged);
    assert!(matches!(wal_admission, Err(MidgeError::NoSpace(_))));
    assert_eq!(std::fs::read_dir(dir.path().join("txn"))?.count(), 2);
    drop(source);
    assert_eq!(std::fs::read_dir(dir.path().join("txn"))?.count(), 0);
    assert_eq!(storage.budget_snapshot().total_committed_bytes, 0);
    storage.admit_local_scratch_bytes(4096)?;
    Ok(())
}

#[test]
fn should_reject_oversized_range_before_staging_or_spilling() -> MidgeResult<()> {
    // Arrange
    let dir = tempfile::tempdir()?;
    let limit = cntryl_midge_core::codec::MAX_DECOMPRESSED_BLOCK_SIZE;
    for (start_len, end_len) in [(limit, 1), (1, limit), (limit / 2, limit / 2)] {
        let pool = Arc::new(TransactionMemoryPool::new(1024));
        let mut writes = TransactionWriteSet::new(pool.clone(), &root_at(dir.path()), false, 1);
        writes.push(put(b"safe", b"value"))?;
        let reserved = pool.budget.used();
        // Act
        let result = writes.push(TransactionOp::DeleteRange {
            cf_id: 0,
            start_key: Bytes::from(vec![b'a'; start_len]),
            end_key: Bytes::from(vec![b'z'; end_len]),
        });
        // Assert
        assert!(
            matches!(result, Err(MidgeError::ResourceLimit(_))),
            "oversized range was admitted: {result:?}"
        );
        assert_eq!(writes.next_ordinal, 1);
        assert!(!writes.has_spills());
        assert_eq!(pool.budget.used(), reserved);
        assert!(
            matches!(writes.latest_for_key(b"safe")?, Some(IntentLookup::Present(value)) if value.as_ref() == b"value")
        );
    }
    Ok(())
}

#[test]
fn should_cover_range_tree_endpoint_duplication_with_spill_disk_reservation() -> MidgeResult<()> {
    // Arrange
    let dir = tempfile::tempdir()?;
    let storage = cntryl_midge_storage::LocalStorageBudget::for_recovery(1024 * 1024, 0);
    let budget = SpillDiskBudget::Selected(storage.clone());
    let mut ops = (0_u64..64)
        .map(|ordinal| OrdinalOp {
            ordinal,
            op: delete_range(
                format!("a{ordinal:02}").as_bytes(),
                if ordinal == 63 { &[b'z'; 4096] } else { b"m" },
            ),
        })
        .collect::<Vec<_>>();

    // Act
    let pool = Arc::new(TransactionMemoryPool::new(usize::MAX));
    let run = write_run_with_budget(
        &SpillRoot(root_at(dir.path())),
        1,
        0,
        &mut ops,
        Some(&budget),
        &pool,
    )?;
    let bytes = std::fs::metadata(host_path(&run.root, &run.path))?.len()
        + std::fs::metadata(host_path(&run.root, &run.range_path))?.len();

    // Assert
    assert!(storage.budget_snapshot().total_committed_bytes >= bytes);
    drop(run);
    assert_eq!(storage.budget_snapshot().total_committed_bytes, 0);
    Ok(())
}

#[test]
fn should_retain_spill_disk_charge_when_run_cleanup_fails() -> MidgeResult<()> {
    // Arrange
    let dir = tempfile::tempdir()?;
    let storage = cntryl_midge_storage::LocalStorageBudget::for_recovery(4096, 0);
    let mut writes = TransactionWriteSet::new(
        Arc::new(TransactionMemoryPool::new(0).with_local_storage(Some(storage.clone()))),
        &root_at(dir.path()),
        false,
        1,
    );
    writes.push(put(b"key", b"value"))?;
    let run_path = host_path(&writes.runs[0].root, &writes.runs[0].path);
    let charged = storage.budget_snapshot().total_committed_bytes;
    std::fs::remove_file(&run_path)?;
    std::fs::create_dir(&run_path)?;

    // Act
    drop(writes);

    // Assert
    assert!(
        run_path.is_dir(),
        "failed cleanup residue remains accounted for"
    );
    assert_eq!(storage.budget_snapshot().total_committed_bytes, charged);
    Ok(())
}

fn put(key: &[u8], value: &[u8]) -> TransactionOp {
    TransactionOp::Put {
        cf_id: 0,
        key: Bytes::copy_from_slice(key),
        value: Bytes::copy_from_slice(value),
        ttl_seconds: None,
        insert_only: false,
    }
}

fn delete_range(start: &[u8], end: &[u8]) -> TransactionOp {
    TransactionOp::DeleteRange {
        cf_id: 0,
        start_key: Bytes::copy_from_slice(start),
        end_key: Bytes::copy_from_slice(end),
    }
}

#[test]
fn should_distinguish_absent_ttl_from_maximum_ttl_when_spilling_transaction_ops() -> MidgeResult<()>
{
    // Arrange
    let temp = tempfile::tempdir()?;
    let mut ops = vec![
        OrdinalOp {
            ordinal: 0,
            op: put(b"no-ttl", b"value"),
        },
        OrdinalOp {
            ordinal: 1,
            op: TransactionOp::Put {
                cf_id: 0,
                key: Bytes::from_static(b"max-ttl"),
                value: Bytes::from_static(b"value"),
                ttl_seconds: Some(u64::MAX),
                insert_only: false,
            },
        },
    ];
    let run = write_run(&SpillRoot(root_at(temp.path())), 1, 0, &mut ops)?;

    // Act
    let mut decoded = Vec::new();
    for_each_run_ordinal(&run, |ordinal_op| {
        if let TransactionOp::Put { ttl_seconds, .. } = ordinal_op.op {
            decoded.push(ttl_seconds);
        }
        Ok(())
    })?;

    // Assert
    assert_eq!(decoded, vec![None, Some(u64::MAX)]);
    Ok(())
}

#[test]
fn should_reject_corrupt_data_frame_when_reading_spill_run() -> MidgeResult<()> {
    // Arrange
    let temp = tempfile::tempdir()?;
    let mut ops = vec![OrdinalOp {
        ordinal: 0,
        op: put(b"key", b"value"),
    }];
    let run = write_run(&SpillRoot(root_at(temp.path())), 1, 0, &mut ops)?;
    let mut bytes = std::fs::read(host_path(&run.root, &run.path))?;
    bytes[RUN_HEADER_LEN + 8] ^= 0x55;
    std::fs::write(host_path(&run.root, &run.path), bytes)?;

    // Act
    let result = for_each_run_ordinal(&run, |_| Ok(()));

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    Ok(())
}

#[test]
fn should_reject_corrupt_sparse_index_when_reading_spill_run() -> MidgeResult<()> {
    // Arrange
    let temp = tempfile::tempdir()?;
    let mut ops = vec![OrdinalOp {
        ordinal: 0,
        op: put(b"key", b"value"),
    }];
    let run = write_run(&SpillRoot(root_at(temp.path())), 1, 0, &mut ops)?;
    let mut file = RunFile::open(&*run.root, &run.path)?;
    let header = read_header(&mut file)?;
    drop(file);
    let mut bytes = std::fs::read(host_path(&run.root, &run.path))?;
    let corrupt_at = usize::try_from(header.sparse_index_offset)
        .map_err(|_| MidgeError::Corruption("index offset exceeds usize".to_string()))?
        + 8;
    bytes[corrupt_at] ^= 0x55;
    std::fs::write(host_path(&run.root, &run.path), bytes)?;

    // Act
    let result = for_each_run_ordinal(&run, |_| Ok(()));

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    Ok(())
}

#[test]
fn should_reject_a_corrupt_sparse_directory_entry_when_scanning_in_reverse() -> MidgeResult<()> {
    // Arrange
    let temp = tempfile::tempdir()?;
    let pool = Arc::new(TransactionMemoryPool::new(0));
    let mut ops: Vec<_> = (0_u64..32)
        .map(|ordinal| OrdinalOp {
            ordinal,
            op: put(format!("key-{ordinal:02}").as_bytes(), b"value"),
        })
        .collect();
    let run = write_run_with_budget(
        &SpillRoot(root_at(temp.path())),
        1,
        0,
        &mut ops,
        None,
        &pool,
    )?;
    let path = host_path(&run.root, &run.path);
    let mut bytes = std::fs::read(&path)?;
    *bytes.last_mut().expect("last directory checksum byte") ^= 0x55;
    std::fs::write(path, bytes)?;

    // Act
    let mut cursor = RunKeyCursor::new(&run, None, None, true)?;
    let first = cursor.next();

    // Assert
    assert!(matches!(first, Some(Err(MidgeError::Corruption(_)))));
    Ok(())
}

#[test]
fn should_resolve_range_tombstone_before_ordinal_ceiling() -> MidgeResult<()> {
    // Arrange
    let temp = tempfile::tempdir()?;
    let mut ops = vec![
        OrdinalOp {
            ordinal: 0,
            op: put(b"middle", b"before"),
        },
        OrdinalOp {
            ordinal: 1,
            op: delete_range(b"alpha", b"omega"),
        },
        OrdinalOp {
            ordinal: 2,
            op: put(b"middle", b"after"),
        },
    ];
    let run = write_run(&SpillRoot(root_at(temp.path())), 1, 0, &mut ops)?;

    // Act
    let mut before_final_put = None;
    lookup_run_key(&run, b"middle", 2, &mut before_final_put)?;
    let mut after_final_put = None;
    lookup_run_key(&run, b"middle", 3, &mut after_final_put)?;

    // Assert
    assert!(matches!(before_final_put, Some((1, IntentLookup::Deleted))));
    assert!(matches!(
        after_final_put,
        Some((2, IntentLookup::Present(value))) if value == Bytes::from_static(b"after")
    ));
    Ok(())
}

#[test]
fn should_reject_corrupt_range_index_when_reading_spill_run() -> MidgeResult<()> {
    // Arrange
    let temp = tempfile::tempdir()?;
    let mut ops = vec![OrdinalOp {
        ordinal: 0,
        op: delete_range(b"alpha", b"omega"),
    }];
    let run = write_run(&SpillRoot(root_at(temp.path())), 1, 0, &mut ops)?;
    let mut file = RunFile::open(&*run.root, &run.range_path)?;
    let header = read_range_header(&mut file)?;
    drop(file);
    let mut bytes = std::fs::read(host_path(&run.root, &run.range_path))?;
    let corrupt_at = usize::try_from(header.node_section_offset)
        .map_err(|_| MidgeError::Corruption("range offset exceeds usize".to_string()))?
        + 8;
    bytes[corrupt_at] ^= 0x55;
    std::fs::write(host_path(&run.root, &run.range_path), bytes)?;

    // Act
    let result = lookup_run_key(&run, b"middle", u64::MAX, &mut None);

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    Ok(())
}

#[test]
fn should_stream_large_spill_record_with_wal_sized_bound() -> MidgeResult<()> {
    // Arrange
    let temp = tempfile::tempdir()?;
    let value = vec![b'x'; 2 * 1024 * 1024];
    let mut ops = vec![OrdinalOp {
        ordinal: 0,
        op: put(b"large", &value),
    }];

    // Act
    let run = write_run(&SpillRoot(root_at(temp.path())), 1, 0, &mut ops)?;
    let mut read_value = None;
    for_each_run_ordinal(&run, |ordinal_op| {
        if let TransactionOp::Put { value, .. } = ordinal_op.op {
            read_value = Some(value);
        }
        Ok(())
    })?;

    // Assert
    assert_eq!(read_value.as_ref().map(Bytes::len), Some(value.len()));
    Ok(())
}

#[test]
fn should_scan_spill_keys_in_both_directions_across_sparse_chunks() -> MidgeResult<()> {
    // Arrange
    let temp = tempfile::tempdir()?;
    let mut ops = (0_u64..40)
        .map(|ordinal| OrdinalOp {
            ordinal,
            op: put(format!("key-{ordinal:02}").as_bytes(), b"value"),
        })
        .collect::<Vec<_>>();
    let run = write_run(&SpillRoot(root_at(temp.path())), 1, 0, &mut ops)?;

    // Act
    let forward = RunKeyCursor::new(&run, Some(b"key-10"), Some(b"key-20"), false)?
        .collect::<MidgeResult<Vec<_>>>()?;
    let reverse = RunKeyCursor::new(&run, Some(b"key-10"), Some(b"key-20"), true)?
        .collect::<MidgeResult<Vec<_>>>()?;

    // Assert
    let expected = (10_u64..20)
        .map(|ordinal| Bytes::from(format!("key-{ordinal:02}")))
        .collect::<Vec<_>>();
    assert_eq!(forward, expected);
    assert_eq!(reverse, expected.into_iter().rev().collect::<Vec<_>>());
    Ok(())
}

#[test]
fn should_surface_late_spill_corruption_from_key_cursor_item() -> MidgeResult<()> {
    // Arrange
    let temp = tempfile::tempdir()?;
    let mut ops = vec![
        OrdinalOp {
            ordinal: 0,
            op: put(b"alpha", b"one"),
        },
        OrdinalOp {
            ordinal: 1,
            op: put(b"bravo", b"two"),
        },
    ];
    let run = write_run(&SpillRoot(root_at(temp.path())), 1, 0, &mut ops)?;
    let mut file = RunFile::open(&*run.root, &run.path)?;
    file.seek_to(RUN_HEADER_LEN as u64)?;
    let (_, second_offset) = read_op_frame(&mut file)?;
    drop(file);
    let mut bytes = std::fs::read(host_path(&run.root, &run.path))?;
    let corrupt_at = u64_to_usize(second_offset)?.saturating_add(8);
    bytes[corrupt_at] ^= 0x55;
    std::fs::write(host_path(&run.root, &run.path), bytes)?;
    let mut scan = RunKeyCursor::new(&run, None, None, false)?;

    // Act
    let first = scan.next().transpose()?;
    let late = scan.next().expect("second item must report corruption");

    // Assert
    assert_eq!(first, Some(Bytes::from_static(b"alpha")));
    assert!(matches!(late, Err(MidgeError::Corruption(_))));
    Ok(())
}

#[test]
fn should_find_earliest_same_key_intent_when_key_spans_many_sparse_index_strides() -> MidgeResult<()>
{
    // Arrange: one run holds 40 writes to the same key, far more than one
    // 16-record sparse-index stride, so the earliest ones sit well before the
    // last index entry for that key.
    let dir = tempfile::tempdir()?;
    let mut writes = TransactionWriteSet::new(
        Arc::new(TransactionMemoryPool::new(64 * 1024)),
        &root_at(dir.path()),
        false,
        1,
    );
    for index in 0_u8..40 {
        writes.push(put(b"k", &[index; 8]))?;
    }
    writes.push(put(b"spill-trigger", &vec![0x5A; 128 * 1024]))?;
    assert!(
        writes.has_spills(),
        "the resident writes must have spilled to a run"
    );

    let source = writes.take_source();

    // Act
    let before_second = source.latest_before(1, b"k")?;
    let before_twentieth = source.latest_before(20, b"k")?;

    // Assert
    assert!(
        before_second.is_some(),
        "the first write to the key (ordinal 0) must be visible before ordinal 1"
    );
    assert!(before_twentieth.is_some());
    Ok(())
}

#[test]
fn should_bound_live_file_handles_when_scanning_spilled_runs() -> MidgeResult<()> {
    // Arrange: another transaction holds the pool. The writer must bound the
    // number of physical runs, and the scan must bound live file handles.
    let dir = tempfile::tempdir()?;
    let pool = Arc::new(TransactionMemoryPool::new(4096));
    let charge = pool.reserve(4096, "held transaction pool").unwrap();
    let mut writes = TransactionWriteSet::new(Arc::clone(&pool), &root_at(dir.path()), false, 1);
    for index in 0_u32..256 {
        writes.push(put(format!("key-{index:04}").as_bytes(), b"value"))?;
    }
    let files = dir.path().join(SPILL_DIR).read_dir()?.count();
    reset_peak_run_files();
    reset_sparse_index_decodes();

    // Act
    let keys = resolved_scan(&writes, None, None, true)?;
    let peak = peak_run_files();

    // Assert
    assert_eq!(keys.len(), 256);
    assert!((1..=64).contains(&files), "created {files} scratch files");
    assert!(
        peak <= MAX_CACHED_SPILL_READERS * 2 + 1,
        "{peak} spill handles were live for a cache limit of {MAX_CACHED_SPILL_READERS}"
    );
    assert_eq!(sparse_index_decodes(), 0);
    drop(writes);
    assert_eq!(dir.path().join(SPILL_DIR).read_dir()?.count(), 0);
    assert!(
        pool.spill_memory.used() > 0,
        "retained scan keys still own their backing memory"
    );
    drop(keys);
    assert_eq!(pool.spill_memory.used(), 0);
    drop(charge);
    Ok(())
}

fn read_spill_index_with_scans_and_points(count: u32) -> MidgeResult<usize> {
    let temp = tempfile::tempdir()?;
    let pool = Arc::new(TransactionMemoryPool::new(4096));
    let _held = pool.reserve(4096, "held transaction pool")?;
    let keys: Vec<_> = (0..count)
        .map(|n| Bytes::from(format!("key-{n:04}")))
        .collect();
    let mut ops: Vec<_> = keys
        .iter()
        .zip(0_u64..)
        .map(|(key, ordinal)| OrdinalOp {
            ordinal,
            op: put(key, b"value"),
        })
        .collect();
    let run = write_run_with_budget(
        &SpillRoot(root_at(temp.path())),
        1,
        0,
        &mut ops,
        None,
        &pool,
    )?;
    format::take_sparse_index_frame_reads();
    let start = keys[1].as_ref();
    let end = keys[keys.len() - 1].as_ref();
    let forward =
        RunKeyCursor::new(&run, Some(start), Some(end), false)?.collect::<MidgeResult<Vec<_>>>()?;
    let reverse =
        RunKeyCursor::new(&run, Some(start), Some(end), true)?.collect::<MidgeResult<Vec<_>>>()?;
    assert_eq!(forward, keys[1..keys.len() - 1]);
    assert!(reverse.iter().eq(forward.iter().rev()));
    for key in keys {
        let mut latest = None;
        lookup_run_key(&run, &key, u64::MAX, &mut latest)?;
        assert!(
            matches!(latest, Some((_, IntentLookup::Present(value))) if value.as_ref() == b"value")
        );
    }
    Ok(format::take_sparse_index_frame_reads())
}

#[test]
fn should_bound_sparse_index_reads_when_a_spilled_scan_doubles_under_pool_pressure(
) -> MidgeResult<()> {
    // Arrange
    let small = 512;
    let large = 2 * small;

    // Act
    let small_reads = read_spill_index_with_scans_and_points(small)?;
    let large_reads = read_spill_index_with_scans_and_points(large)?;

    // Assert
    assert!(small_reads > 0, "the cursors must use the physical index");
    assert!(
        large_reads * 5 < small_reads * 12,
        "index reads grew from {small_reads} to {large_reads}"
    );
    Ok(())
}

#[test]
fn should_hold_no_uncharged_intents_in_memory_when_other_transactions_hold_the_pool(
) -> MidgeResult<()> {
    // Arrange: another transaction holds the resident pool. The short tail
    // can remain visible only while charged to the separate staging allowance.
    let dir = tempfile::tempdir()?;
    let pool = Arc::new(TransactionMemoryPool::new(64 * 1024));
    let charge = pool.reserve(64 * 1024, "held transaction pool").unwrap();
    let mut writes = TransactionWriteSet::new(Arc::clone(&pool), &root_at(dir.path()), false, 2);

    // Act
    for index in 0_u32..8 {
        writes.push(put(format!("key-{index:04}").as_bytes(), b"value"))?;
    }

    // Assert
    assert_eq!(pool.budget.used(), 64 * 1024);
    assert!(writes.resident_from_spill_allowance);
    assert_eq!(
        pool.spill_staging.used(),
        writes.resident_charge.as_ref().unwrap().bytes()
    );
    for index in 0_u32..8 {
        let key = format!("key-{index:04}");
        assert!(
            matches!(
                writes.latest_for_key(key.as_bytes())?,
                Some(IntentLookup::Present(value)) if value.as_ref() == b"value"
            ),
            "{key} was lost while spilling under pool pressure"
        );
    }
    drop(writes);
    assert_eq!(pool.spill_staging.used(), 0);
    drop(charge);
    Ok(())
}

#[test]
fn should_admit_one_direct_spill_for_a_new_transaction_when_both_pools_are_full() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let pool = Arc::new(TransactionMemoryPool::new(4096));
    let _resident = pool.reserve(4096, "another transaction owns the resident pool")?;
    let staging = pool
        .spill_staging
        .reserve(4096, "another transaction owns spill staging")?;
    let mut writer =
        TransactionWriteSet::new(Arc::clone(&pool), &root_at(directory.path()), false, 1);

    // Act
    writer.push(put(b"first", b"value"))?;
    let blocked = writer.push(put(b"second", b"value"));
    let files = directory.path().join(SPILL_DIR).read_dir()?.count();
    drop(staging);
    writer.push(put(b"second", b"after-release"))?;

    // Assert
    assert!(matches!(blocked, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(files, 2, "the first spill owns one run and its sidecar");
    assert!(
        matches!(writer.latest_for_key(b"first")?, Some(IntentLookup::Present(value)) if value.as_ref() == b"value")
    );
    assert!(
        matches!(writer.latest_for_key(b"second")?, Some(IntentLookup::Present(value)) if value.as_ref() == b"after-release")
    );
    Ok(())
}

#[test]
fn should_look_up_spilled_key_when_pool_cannot_charge_sparse_index() -> MidgeResult<()> {
    // Arrange: a pool with no capacity refuses the cached index, so the reader
    // must fall back to walking the index in the file.
    let temp = tempfile::tempdir()?;
    let pool = Arc::new(TransactionMemoryPool::new(0));
    let mut ops = (0_u64..40)
        .map(|ordinal| OrdinalOp {
            ordinal,
            op: put(format!("key-{ordinal:02}").as_bytes(), b"value"),
        })
        .collect::<Vec<_>>();
    let run = write_run_with_budget(
        &SpillRoot(root_at(temp.path())),
        1,
        0,
        &mut ops,
        None,
        &pool,
    )?;
    reset_sparse_index_decodes();

    // Act
    let mut latest = None;
    lookup_run_key(&run, b"key-37", u64::MAX, &mut latest)?;

    // Assert
    assert!(
        matches!(latest, Some((37, IntentLookup::Present(value))) if value.as_ref() == b"value")
    );
    assert_eq!(pool.budget.used(), 0);
    assert_eq!(
        sparse_index_decodes(),
        0,
        "a rejected reservation must fall back before decoding the sparse index"
    );
    Ok(())
}

/// Drives the intent scan the way a transaction scan does and returns each
/// distinct intent key with its resolved newest intent.
fn resolved_scan(
    writes: &TransactionWriteSet,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    reverse: bool,
) -> MidgeResult<Vec<(Bytes, Option<IntentLookup>)>> {
    let mut scan = writes.key_scan(start, end, reverse)?;
    let mut rows = Vec::new();
    while let Some(entry) = scan.next_entry(writes) {
        let entry = entry?;
        let lookup = scan.resolve(writes, &entry.key, entry.point)?;
        rows.push((entry.key, lookup));
    }
    Ok(rows)
}

/// Resolves every intent key through the scan path and returns the lookup
/// work it took.
fn scan_lookup_work(writes: &TransactionWriteSet) -> MidgeResult<u64> {
    let before = writes.lookup_work();
    resolved_scan(writes, None, None, false)?;
    Ok(writes.lookup_work() - before)
}

fn write_keys(
    pool_bytes: usize,
    dir: &std::path::Path,
    count: u32,
) -> MidgeResult<(TransactionWriteSet, Arc<TransactionMemoryPool>)> {
    let pool = Arc::new(TransactionMemoryPool::new(pool_bytes));
    let mut writes = TransactionWriteSet::new(Arc::clone(&pool), &root_at(dir), false, 1);
    for index in 0..count {
        // Interleave key order so runs overlap in key space.
        let scrambled = index.wrapping_mul(7919) % count;
        writes.push(put(format!("key-{scrambled:06}").as_bytes(), b"value"))?;
    }
    Ok((writes, pool))
}

#[test]
fn should_not_quadruple_resident_lookup_work_when_operation_count_doubles() -> MidgeResult<()> {
    // Arrange
    let dir = tempfile::tempdir()?;
    let (small, _small_pool) = write_keys(usize::MAX / 2, dir.path(), 500)?;
    let (large, _large_pool) = write_keys(usize::MAX / 2, dir.path(), 1000)?;
    assert!(!small.has_spills() && !large.has_spills());

    // Act
    let small_work = scan_lookup_work(&small)?;
    let large_work = scan_lookup_work(&large)?;

    // Assert: linear growth doubles the work (log factors stay under 2.4x);
    // quadratic growth quadruples it.
    assert!(
        large_work * 5 < small_work * 12,
        "work grew from {small_work} to {large_work}"
    );
    Ok(())
}

#[test]
fn should_not_quadruple_spilled_lookup_work_when_operation_count_doubles() -> MidgeResult<()> {
    // Arrange
    let dir = tempfile::tempdir()?;
    let (small, _small_pool) = write_keys(8 * 1024, dir.path(), 400)?;
    let large_dir = tempfile::tempdir()?;
    let (large, _large_pool) = write_keys(8 * 1024, large_dir.path(), 800)?;
    assert!(small.has_spills() && large.has_spills());

    // Act
    let small_work = scan_lookup_work(&small)?;
    let large_work = scan_lookup_work(&large)?;

    // Assert
    assert!(
        large_work * 5 < small_work * 12,
        "work grew from {small_work} to {large_work}"
    );
    Ok(())
}

fn delete(key: &[u8]) -> TransactionOp {
    TransactionOp::Delete {
        cf_id: 0,
        key: Bytes::copy_from_slice(key),
    }
}

fn model_key(n: u64) -> Vec<u8> {
    format!("k{n:02}").into_bytes()
}

#[derive(Debug, Clone, PartialEq)]
enum LookupView {
    Untouched,
    Deleted,
    Present(Vec<u8>),
}

fn lookup_view(lookup: Option<IntentLookup>) -> LookupView {
    match lookup {
        None => LookupView::Untouched,
        Some(IntentLookup::Deleted) => LookupView::Deleted,
        Some(IntentLookup::Present(value)) => LookupView::Present(value.to_vec()),
    }
}

#[test]
fn should_match_model_when_point_and_scan_lookups_follow_mixed_ops_in_every_residency(
) -> MidgeResult<()> {
    let mut state = 0x1234_5678_u64;
    let mut next = move |bound: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % bound
    };
    // Resident only, mixed resident and spilled, and one run per operation.
    for pool_bytes in [usize::MAX / 2, 3 * 1024, 0] {
        for round in 0..3 {
            // Arrange
            let dir = tempfile::tempdir()?;
            let pool = Arc::new(TransactionMemoryPool::new(pool_bytes));
            let mut writes =
                TransactionWriteSet::new(Arc::clone(&pool), &root_at(dir.path()), false, 1);
            let mut model: std::collections::BTreeMap<Vec<u8>, LookupView> =
                std::collections::BTreeMap::new();
            for op_index in 0..50_u64 {
                match next(4) {
                    0 | 1 => {
                        let key = model_key(next(40));
                        let value = format!("v{round}-{op_index}").into_bytes();
                        writes.push(put(&key, &value))?;
                        model.insert(key, LookupView::Present(value));
                    }
                    2 => {
                        let key = model_key(next(40));
                        writes.push(delete(&key))?;
                        model.insert(key, LookupView::Deleted);
                    }
                    _ => {
                        let (a, b) = (next(40), next(40));
                        let (low, high) = (a.min(b), a.max(b));
                        writes.push(delete_range(&model_key(low), &model_key(high + 1)))?;
                        for n in low..=high {
                            model.insert(model_key(n), LookupView::Deleted);
                        }
                    }
                }
            }
            if pool_bytes != usize::MAX / 2 {
                assert!(writes.has_spills(), "pool {pool_bytes} did not spill");
            }

            // Act
            let mut point_views = Vec::new();
            for n in 0..42 {
                point_views.push(lookup_view(writes.latest_for_key(&model_key(n))?));
            }

            // Assert: point lookups match the model.
            for (n, view) in point_views.into_iter().enumerate() {
                assert_eq!(
                    view,
                    model
                        .get(&model_key(n as u64))
                        .cloned()
                        .unwrap_or(LookupView::Untouched),
                    "pool {pool_bytes} round {round} get {n}"
                );
            }

            // Assert: scans walk every key, including keys only a
            // snapshot would hold, in each direction and with bounds.
            for (start, end) in [(None, None), (Some(model_key(10)), Some(model_key(30)))] {
                for reverse in [false, true] {
                    let mut stream: Vec<Vec<u8>> = (0..42)
                        .map(model_key)
                        .filter(|key| {
                            start.as_ref().is_none_or(|start| key >= start)
                                && end.as_ref().is_none_or(|end| key < end)
                        })
                        .collect();
                    if reverse {
                        stream.reverse();
                    }
                    let mut scan = writes.key_scan(start.as_deref(), end.as_deref(), reverse)?;
                    let mut head = scan.next_entry(&writes).transpose()?;
                    for key in stream {
                        let point = if head.as_ref().is_some_and(|entry| entry.key == key) {
                            let entry = head.take().expect("matched head");
                            head = scan.next_entry(&writes).transpose()?;
                            entry.point
                        } else {
                            None
                        };
                        let resolved = lookup_view(scan.resolve(&writes, &key, point)?);
                        assert_eq!(
                            resolved,
                            model.get(&key).cloned().unwrap_or(LookupView::Untouched),
                            "pool {pool_bytes} round {round} reverse {reverse} scan {key:?}"
                        );
                    }
                    assert!(head.is_none(), "scan produced keys outside the stream");
                }
            }
        }
    }
    Ok(())
}

#[test]
fn should_not_quadruple_range_delete_lookup_work_when_spilled_operation_count_doubles(
) -> MidgeResult<()> {
    // Arrange: puts interleaved with narrow range deletes, so most spill runs
    // hold a range index that a naive scan would stab once per key.
    let build = |count: u32, dir: &std::path::Path| -> MidgeResult<TransactionWriteSet> {
        let pool = Arc::new(TransactionMemoryPool::new(8 * 1024));
        let mut writes = TransactionWriteSet::new(pool, &root_at(dir), false, 1);
        for index in 0..count {
            let scrambled = index.wrapping_mul(7919) % count;
            writes.push(put(format!("key-{scrambled:06}").as_bytes(), b"value"))?;
            if index % 5 == 0 {
                let start = format!("key-{scrambled:06}x");
                let end = format!("key-{scrambled:06}y");
                writes.push(delete_range(start.as_bytes(), end.as_bytes()))?;
            }
        }
        Ok(writes)
    };
    let small_dir = tempfile::tempdir()?;
    let large_dir = tempfile::tempdir()?;
    let small = build(400, small_dir.path())?;
    let large = build(800, large_dir.path())?;
    assert!(small.runs.iter().any(|run| run.range_count != 0));

    // Act
    let small_work = scan_lookup_work(&small)?;
    let large_work = scan_lookup_work(&large)?;

    // Assert
    assert!(
        large_work * 5 < small_work * 12,
        "work grew from {small_work} to {large_work}"
    );
    Ok(())
}

fn put_of(key: u8, value_len: usize) -> TransactionOp {
    TransactionOp::Put {
        cf_id: 0,
        key: Bytes::from(vec![key]),
        value: Bytes::from(vec![key; value_len]),
        ttl_seconds: None,
        insert_only: false,
    }
}

/// The largest value a single put may have to stay within `pool`'s one record.
fn largest_resident_value(pool: &TransactionMemoryPool) -> usize {
    let (mut fits, mut outgrows) = (0, MAX_FRAME_BYTES + 1);
    while outgrows - fits > 1 {
        let len = usize::midpoint(fits, outgrows);
        let size = TxnBatchSize::default().with_operation(1, Some(len), None, false);
        if pool.accepts_one_record(size) {
            fits = len;
        } else {
            outgrows = len;
        }
    }
    fits
}

#[test]
fn should_spill_when_the_next_operation_outgrows_one_wal_record() -> MidgeResult<()> {
    // Arrange: a pool that never refuses, so only the record size counts.
    for replay_limit in [None, Some(1024 * 1024)] {
        let directory = tempfile::tempdir()?;
        let root: Arc<dyn Fs> = Arc::new(
            cntryl_midge_core::io::RealFs::new(directory.path()).map_err(FsError::into_midge)?,
        );
        let pool =
            Arc::new(TransactionMemoryPool::new(usize::MAX).with_batch_replay_limit(replay_limit));
        let largest = largest_resident_value(&pool);
        let mut exact = TransactionWriteSet::new(Arc::clone(&pool), &root, false, 1);
        let mut above = TransactionWriteSet::new(Arc::clone(&pool), &root, false, 2);
        let mut grown = TransactionWriteSet::new(Arc::clone(&pool), &root, false, 3);

        // Act
        exact.push(put_of(1, largest))?;
        above.push(put_of(1, largest + 1))?;
        grown.push(put_of(1, largest))?;
        grown.push(put_of(2, 1))?;
        grown.push(put_of(3, 1))?;

        // Assert: what does not fit is spilled, and nothing is lost or reordered.
        assert!(!exact.has_spills());
        assert!(above.has_spills());
        assert_eq!(grown.runs.len(), 1);
        assert_eq!(grown.resident.len(), 2);
        let mut keys = Vec::new();
        grown.take_source().for_each(|_, op| {
            keys.push(op_primary_key_bytes(&op).to_vec());
            Ok(())
        })?;
        assert_eq!(keys, [vec![1], vec![2], vec![3]]);
    }
    Ok(())
}

#[test]
fn should_keep_a_large_transaction_in_memory_when_the_database_has_no_wal() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let root: Arc<dyn Fs> = Arc::new(
        cntryl_midge_core::io::RealFs::new(directory.path()).map_err(FsError::into_midge)?,
    );
    let pool = Arc::new(TransactionMemoryPool::new(usize::MAX).with_batch_replay_limit(Some(1024)));
    let mut intents = TransactionWriteSet::new(pool, &root, true, 1);

    // Act
    intents.push(put_of(1, 4096))?;
    intents.push(put_of(2, 4096))?;

    // Assert
    assert!(!intents.has_spills());
    Ok(())
}

#[test]
fn should_read_every_row_for_the_wal_when_its_memory_is_reserved_up_front() -> MidgeResult<()> {
    const LARGE: usize = 200 * 1024;
    // Two index keys need a run of more than sixteen rows.
    for (rows, key_bytes, value_bytes) in [
        (48, LARGE, None),
        (48, 16, Some(LARGE)),
        (1, 16, Some(8 * LARGE)),
        (1, LARGE, Some(LARGE)),
        (1, LARGE, None),
    ] {
        // Arrange
        let directory = tempfile::tempdir()?;
        let pool_bytes = if rows == 1 { 16 } else { 5 * 1024 * 1024 };
        let pool = Arc::new(TransactionMemoryPool::new(pool_bytes));
        let mut writes = TransactionWriteSet::new(pool, &root_at(directory.path()), false, 1);
        for row in 0..rows {
            let key = Bytes::from(vec![row; key_bytes]);
            writes.push(match value_bytes {
                None => TransactionOp::Delete { cf_id: 0, key },
                Some(bytes) => TransactionOp::Put {
                    cf_id: 0,
                    key,
                    value: Bytes::from(vec![row; bytes]),
                    ttl_seconds: None,
                    insert_only: false,
                },
            })?;
        }
        let source = writes.take_source();
        let wal = ResourceBudget::new(source.streaming_memory_bound()?);
        let (reservation, memory) = source.reserve_append_workspace(&wal)?;

        // Act: the WAL worker can hold the previous row while the next is read.
        let mut held = None;
        let mut read = 0;
        let result = source.for_each_bounded(Some(&memory), |_, op| {
            read += 1;
            held = Some(op);
            Ok(())
        });

        // Assert
        assert!(result.is_ok(), "{rows} rows, {key_bytes}: {result:?}");
        assert_eq!(read, rows);
        let row = key_bytes + value_bytes.unwrap_or(0);
        if rows == 1 {
            assert!(reservation.bytes() <= 4 * row + 128 * 1024, "{key_bytes}");
        }
    }
    Ok(())
}
