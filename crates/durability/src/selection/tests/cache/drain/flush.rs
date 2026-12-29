use super::*;
use crate::selection::remote::CloudFlush;
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_table::memtable::SkipListMemtable;

#[test]
fn should_exclude_every_buffered_transaction_begin_when_pinning_a_flush() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
    let edits = ResourceBudget::new(1024 * 1024);
    let store = control(&cloud, &SimulatedClock::new()).with_catalog_budget(&edits);
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let memory = ResourceBudget::new(1024 * 1024);
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    let shared = writer.drain_cache(&memory, &deadline)?;
    let frozen = store.recover_memtables(None, &deadline, &memory)?;
    let source = &frozen.memtables[&0];
    let factory = local::TableFactory::bind(
        fs,
        writer.catalog(),
        DATABASE,
        0,
        4096,
        CompressionPolicy::None,
    )?;
    let proof = |through| factory.flush(source, through, &memory);
    let before = proof(3)?;
    let overlaps = (4..=9).map(proof).collect::<MidgeResult<Vec<_>>>()?;
    append_one(worker.as_ref(), 4);
    append_one(worker.as_ref(), 7);
    // The immediately preceding cut may enter catalog admission. Exhaust
    // that budget so no candidate ever requires a remote table generation.
    let pressure = edits.reserve(edits.limit() - edits.used(), "hold catalog admission")?;

    // Act
    let prior = writer.prepare_flush([10; 16], before, &deadline);
    for overlap in overlaps {
        let split = writer.prepare_flush([11; 16], overlap, &deadline);
        assert!(matches!(split, Err(MidgeError::Busy(_))), "{split:?}");
    }
    let unchanged = store.read(&deadline)?;
    drop(pressure);
    writer.drain_cache(&memory, &deadline)?;
    let mut rows = vec![];
    store.replay(&deadline, |_, row| {
        rows.push(row.seq);
        Ok(())
    })?;

    // Assert
    assert!(
        matches!(prior, Err(MidgeError::ResourceLimit(_))),
        "{prior:?}"
    );
    assert_eq!(unchanged, shared.selected);
    assert_eq!(rows, [2, 5, 8]);
    Ok(())
}

#[test]
fn should_withhold_a_cloud_flush_on_pressure_or_missing_immutable_generation() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let memory = ResourceBudget::new(1024 * 1024);
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    let installed = writer.read_selection()?;
    let owner = writer.into_cache_owner(memory, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let handle = owner.flush_handle();
    let source = Arc::new(SkipListMemtable::new());
    source.put_with_seq(b"key".to_vec(), vec![], 2, None)?;
    let task = |fs| CloudFlush {
        installed: installed.clone(),
        fs,
        family: 0,
        through: 3,
        memtable: source.clone(),
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    };
    append_one(worker.as_ref(), 1);
    let seal = owner
        .seal()?
        .recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap()?;
    let barrier = seal
        .publication
        .recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap()?;
    let flush = ResourceBudget::new(1024 * 1024);

    // Act
    let foreign = handle.publish(task(Arc::new(CrashDevice::new().fs())), &flush, &deadline);
    let held = flush.reserve(flush.limit(), "hold flush pool")?;
    let denied = handle.publish(task(fs.clone()), &flush, &deadline);
    drop(held);
    // The simulator returns an ETag but no immutable generation.
    let unbound = handle.publish(task(fs.clone()), &flush, &deadline);
    drop(worker);
    owner.release(&deadline)?;
    let stopped = handle.publish(task(fs), &flush, &deadline);
    let mut rows = vec![];
    let recovered = store.replay(&deadline, |_, row| {
        rows.push(row.seq);
        Ok(())
    })?;

    // Assert
    assert!(matches!(foreign, Err(MidgeError::Fenced(_))));
    assert!(matches!(denied, Err(MidgeError::ResourceLimit(_))));
    assert!(matches!(unbound, Err(MidgeError::Corruption(message))
        if message.contains("missing immutable table generation")));
    assert!(matches!(stopped, Err(MidgeError::Fenced(_))));
    assert_eq!(
        cloud
            .trace()
            .iter()
            .filter(|(request, _)| {
                request.operation == Operation::Put && request.key.starts_with("db/sst/")
            })
            .count(),
        1
    );
    assert_eq!(recovered, barrier.selected);
    assert_eq!(rows, [2]);
    assert_eq!(flush.used(), 0);
    Ok(())
}
