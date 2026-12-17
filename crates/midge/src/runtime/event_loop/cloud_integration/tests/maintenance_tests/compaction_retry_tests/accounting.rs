//! Distinguish live maintenance owners from settled compaction reservations.
use super::*;

impl PressureFixture {
    fn storage(&self) -> Arc<cntryl_midge_storage::HybridStorage> {
        self.el
            .actors
            .cloud_coordinator
            .hybrid_storage
            .clone()
            .unwrap()
    }

    fn assert_settled(&self, baseline: usize) {
        let until = Instant::now() + WAIT;
        while self.pool.used() > baseline && Instant::now() < until {
            std::thread::yield_now();
        }
        assert_eq!(self.pool.used(), baseline);
        let owners = self.pool.reservation_owners();
        assert_eq!(
            owners.iter().map(|owner| owner.bytes).sum::<usize>(),
            baseline,
            "{owners:?}"
        );
        let actor = &self.el.actors.compaction_actor;
        assert_eq!(actor.shared_memory_usage().0, actor.cursor_memory_usage());
    }
}

#[test]
fn should_settle_compaction_reservations_when_upload_is_refused_454_times() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    let storage = fixture.storage();
    let first = fixture.el.next_sst_name(0)?;
    let disk = storage.budget_snapshot();
    let baseline = fixture.pool.used();
    let inputs = serde_json::to_value(&fixture.el.state.manifest.files).unwrap();

    // Act
    for attempt in 1..=454 {
        // Complete block prefetch between attempts under the normal mirror
        // gates. Its metadata workspace has a separate lifetime from compute.
        fixture.el.prefetch_flush_sst_names_if_due();
        fixture
            .el
            .drain_metadata_mirror_within(&OperationDeadline::from_budget(WAIT))?;
        fixture.assert_settled(baseline);
        let sibling = fixture.hold_pressure()?;
        fixture.launch();
        fixture.finish_refusal();
        fixture.assert_idle(first + attempt);
        fixture.assert_settled(baseline + sibling.bytes());
        drop(sibling);
        fixture.assert_settled(baseline);
        let settled = storage.budget_snapshot();
        assert_eq!(settled.usage.reservations, disk.usage.reservations);
        assert_eq!(
            settled.usage.compaction_staging_reserved_bytes,
            disk.usage.compaction_staging_reserved_bytes
        );
        assert_eq!(
            settled.usage.resident_sst_bytes,
            disk.usage.resident_sst_bytes
        );
        fixture.clock.advance(Duration::from_secs(30));
    }

    // Assert
    assert_eq!(
        serde_json::to_value(&fixture.el.state.manifest.files).unwrap(),
        inputs
    );
    let (used, peak) = fixture.el.actors.compaction_actor.shared_memory_usage();
    assert!(peak > used);
    eprintln!("454 refusals: baseline {baseline}, compute peak {peak}, settled {used}");
    Ok(())
}

#[test]
fn should_account_for_retained_metadata_when_compaction_upload_is_refused() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    let deadline = OperationDeadline::from_budget(WAIT);
    fixture.el.drain_metadata_mirror_within(&deadline)?;
    let baseline = fixture.pool.used();
    let lock = fixture.el.publication.metadata_publication_lock.clone();
    let cut = lock.capture_control_cut(
        &fixture.el.state.fs,
        fixture.el.authority.fencing.writer_epoch,
        &deadline,
    )?;
    let retained = fixture.pool.used() - baseline;
    assert!(retained > 0);
    let sibling = fixture.hold_pressure()?;

    // Act
    fixture.launch();
    fixture.finish_refusal();
    fixture.assert_settled(baseline + retained + sibling.bytes());
    drop(sibling);
    fixture.assert_settled(baseline + retained);

    // Assert
    let owners = fixture.pool.reservation_owners();
    assert_eq!(
        owners
            .iter()
            .find(|owner| owner.name == "metadata publication")
            .unwrap()
            .bytes,
        retained
    );
    eprintln!("metadata held after refusal {owners:?}");
    fixture
        .el
        .mirror_metadata_after_local_commit_within("cover retained cut", &deadline)?;
    fixture.el.drain_metadata_mirror_within(&deadline)?;
    assert_eq!(lock.pending_captures(), 0);
    drop(cut);
    fixture.assert_settled(baseline);
    Ok(())
}

#[test]
fn should_settle_fourteen_input_compaction_when_shared_pool_is_160_mib() -> MidgeResult<()> {
    // Arrange: use the same ledger handoff as startup with all seed jobs joined.
    let mut fixture = PressureFixture::new(14)?;
    let memory = ResourceBudget::new(160 * 1024 * 1024);
    let storage = fixture.storage();
    storage.finish_startup_maintenance_memory(memory.clone());
    let lock = &mut fixture.el.publication.metadata_publication_lock;
    *lock = lock.with_phase_memory(memory.clone());
    fixture
        .el
        .actors
        .compaction_actor
        .set_execution_limits(crate::compaction::DEFAULT_TARGET_SST_SIZE, memory.limit());
    fixture.pool = storage.maintenance_memory().unwrap();
    let baseline = fixture.pool.used();
    let sibling = fixture.hold_pressure()?;
    let held = fixture.pool.used();

    // Act
    fixture.launch();
    fixture.finish_refusal();
    fixture.assert_settled(held);
    let owners = fixture.pool.reservation_owners();
    assert_eq!(owners.len(), 1);
    assert_eq!(owners[0].name, "other maintenance");
    assert_eq!(owners[0].bytes, sibling.bytes());
    eprintln!("14 inputs after refusal {owners:?}");
    drop(sibling);

    // Assert
    fixture.assert_settled(baseline);
    eprintln!(
        "14 inputs: limit {}, held {held}, peak {}, settled {}",
        fixture.pool.limit(),
        fixture.pool.peak(),
        fixture.pool.used()
    );
    fixture.clock.advance(Duration::from_secs(1));
    (
        fixture.el.actors.compaction_publish_actor,
        fixture.el.publication.compaction_publish_result_rx,
    ) = EventLoop::create_compaction_publish_actor(false)?;
    fixture.launch();
    complete_compaction(&mut fixture.el, &fixture.worker);
    assert!(fixture.el.publication.compaction_publication.is_active());
    assert_eq!(storage.budget_snapshot().usage.reservations, 1);
    eprintln!(
        "14 inputs: publication {}, compute peak {}",
        fixture.pool.used(),
        fixture.el.actors.compaction_actor.shared_memory_usage().1
    );
    complete_compaction_publication(&mut fixture.el);
    assert_eq!(storage.budget_snapshot().usage.reservations, 0);
    assert!(fixture
        .el
        .state
        .manifest
        .files
        .iter()
        .all(|file| file.level == 1));
    fixture.assert_settled(baseline);
    Ok(())
}

#[test]
fn should_reclaim_prepared_compaction_output_when_second_upload_is_refused() -> MidgeResult<()> {
    // Arrange: a flush adds a distinct key. Force a cut and pause the second
    // writer after the first partition has been uploaded and evicted.
    let mut fixture = PressureFixture::new(4)?;
    fixture.el.state.set_compaction_enabled(false);
    fixture.flush(82)?;
    let (resume, reached) = manual_flush_tests::paused_compactor::install_after(&mut fixture.el, 1);
    let actor = &mut fixture.el.actors.compaction_actor;
    actor.set_l0_file_count_threshold(5);
    actor.set_execution_limits(1, fixture.pool.limit());
    fixture.el.state.set_compaction_enabled(true);
    let storage = fixture.storage();
    let disk = storage.budget_snapshot();
    let baseline = fixture.pool.used();
    let generation = fixture.el.next_sst_name(0)?;
    let first = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, generation, 0);
    let path = remote_sst_path_for_test(&fixture.el, &first);
    fixture.launch();
    reached
        .recv_timeout(WAIT)
        .expect("second finalized partition");
    let actor = &fixture.el.actors.compaction_actor;
    assert!(path.exists());
    assert!(
        actor.prepared_outputs_exact(std::slice::from_ref(&first), 0, 1)?[0]
            .proof
            .is_some()
    );
    assert_eq!(
        storage.budget_snapshot().usage.reservations,
        disk.usage.reservations + 1
    );
    let compute = actor.shared_memory_usage().0;
    assert!(compute > 0);
    assert_eq!(fixture.pool.used(), baseline + compute);
    let owners = fixture.pool.reservation_owners();
    let worker = owners
        .iter()
        .find(|owner| owner.name == "compaction compute")
        .expect("live merge");
    assert_eq!(worker.bytes, compute);
    assert_eq!(
        owners.iter().map(|owner| owner.bytes).sum::<usize>(),
        baseline + compute
    );

    // Act
    let sibling = fixture.hold_pressure()?;
    drop(resume);
    fixture.finish_refusal();

    // Assert
    fixture.assert_idle(generation + 1);
    assert!(!path.exists());
    assert!(fixture
        .el
        .actors
        .compaction_actor
        .prepared_outputs_exact(&[], 0, 1)?
        .is_empty());
    assert_eq!(
        storage.budget_snapshot().usage.reservations,
        disk.usage.reservations
    );
    assert_eq!(
        storage.budget_snapshot().usage.resident_sst_bytes,
        disk.usage.resident_sst_bytes
    );
    fixture.assert_settled(baseline + sibling.bytes());
    drop(sibling);
    fixture.assert_settled(baseline);
    eprintln!(
        "two partitions: baseline {baseline}, live compute {compute}, settled {}",
        fixture.pool.used()
    );
    Ok(())
}
