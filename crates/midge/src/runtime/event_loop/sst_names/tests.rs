use super::*;
use crate::runtime::event_loop::tests::create_test_cloud_event_loop;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::common::{MidgeResult, OperationDeadline};
use cntryl_midge_core::io::FsPath;
use cntryl_midge_durability::lease::{CloudMetadataGeneration, CloudMetadataHead};
use std::time::Duration;

fn generation(event_loop: &EventLoop) -> CloudMetadataGeneration {
    let CloudMetadataHead::Committed(generation) = event_loop
        .authority
        .fencing
        .leader_store
        .as_ref()
        .unwrap()
        .read_committed_metadata(Duration::from_secs(5))
        .unwrap()
    else {
        panic!("reservation must be mirrored")
    };
    generation
}

#[test]
fn should_use_flush_memory_when_reserving_a_flush_name_at_8_mib() -> MidgeResult<()> {
    // Arrange: the compaction metadata pool cannot hold even a trivial cut,
    // while the independent root-level flush allowance can.
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let directory = tempfile::tempdir()?;
    let options = crate::OpenOptions::cloud_simulated(
        directory.path().join("cache"),
        "name-reservation-memory",
        "",
    )
    .memory_budget(crate::MemoryBudget::Bytes(8 * 1024 * 1024))
    .build()?;
    let memory = crate::runtime::memory::EngineMemory::new(&options);
    event_loop.publication.metadata_publication_lock = event_loop
        .publication
        .metadata_publication_lock
        .with_phase_memory(ResourceBudget::new(1));
    event_loop.state.memory = Some(memory);
    event_loop.pipeline.inline_flush_worker = false;

    // Act
    let started = event_loop.begin_sst_name_reservation(
        0,
        1,
        None,
        cntryl_midge_durability::metadata::accounting::Origin::CloudFlush,
    )?;
    event_loop
        .drain_metadata_mirror_within(&OperationDeadline::from_budget(Duration::from_secs(5)))?;

    // Assert
    assert!(started);
    assert_eq!(event_loop.state.sst_names.reserved_through[&0], 17);
    Ok(())
}

#[test]
fn should_keep_flush_memory_when_name_capture_waits_for_the_publication_turn() -> MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let directory = tempfile::tempdir()?;
    let options = crate::OpenOptions::cloud_simulated(
        directory.path().join("cache"),
        "waiting-name-memory",
        "",
    )
    .memory_budget(crate::MemoryBudget::Bytes(8 * 1024 * 1024))
    .build()?;
    event_loop.state.memory = Some(crate::runtime::memory::EngineMemory::new(&options));
    event_loop.publication.metadata_publication_lock = event_loop
        .publication
        .metadata_publication_lock
        .with_phase_memory(ResourceBudget::new(1));
    event_loop.pipeline.inline_flush_worker = false;
    let held_lock = event_loop.publication.metadata_publication_lock.clone();
    let guard = held_lock
        .lock_for(Duration::from_secs(5))
        .expect("held publication turn");

    // Act
    assert!(event_loop.begin_sst_name_reservation(
        0,
        1,
        None,
        cntryl_midge_durability::metadata::accounting::Origin::CloudFlush,
    )?);
    drop(guard);
    event_loop
        .drain_metadata_mirror_within(&OperationDeadline::from_budget(Duration::from_secs(5)))?;

    // Assert
    assert_eq!(event_loop.state.sst_names.reserved_through[&0], 17);
    Ok(())
}

#[test]
fn should_use_compaction_memory_when_reserving_a_compaction_name() -> MidgeResult<()> {
    // Arrange: unrelated flush capture pressure must not reject compaction.
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let directory = tempfile::tempdir()?;
    let options = crate::OpenOptions::cloud_simulated(
        directory.path().join("cache"),
        "compaction-name-memory",
        "",
    )
    .memory_budget(crate::MemoryBudget::Bytes(8 * 1024 * 1024))
    .build()?;
    let mut memory = crate::runtime::memory::EngineMemory::new(&options);
    memory.flush = ResourceBudget::new(1);
    memory.compaction = ResourceBudget::new(16 * 1024 * 1024);
    event_loop.publication.metadata_publication_lock = event_loop
        .publication
        .metadata_publication_lock
        .with_phase_memory(ResourceBudget::new(1));
    event_loop.state.memory = Some(memory);
    event_loop.pipeline.inline_flush_worker = false;

    // Act
    let started = event_loop.begin_sst_name_reservation(
        0,
        1,
        None,
        cntryl_midge_durability::metadata::accounting::Origin::CompactionBeforeGc,
    )?;
    event_loop
        .drain_metadata_mirror_within(&OperationDeadline::from_budget(Duration::from_secs(5)))?;

    // Assert
    assert!(started);
    assert_eq!(event_loop.state.sst_names.reserved_through[&0], 17);
    Ok(())
}

#[test]
fn should_not_reappend_a_durable_name_block_when_capture_keeps_failing() -> MidgeResult<()> {
    // Arrange: the first reservation journals its boundary, then capture
    // admission refuses the metadata mirror permanently.
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    event_loop.publication.metadata_publication_lock = event_loop
        .publication
        .metadata_publication_lock
        .with_phase_memory(ResourceBudget::new(1));
    event_loop.pipeline.inline_flush_worker = false;
    let first = event_loop.begin_sst_name_reservation(
        0,
        1,
        None,
        cntryl_midge_durability::metadata::accounting::Origin::CloudFlush,
    );
    let journal = cntryl_midge_core::io::read_all(
        event_loop.state.fs.as_ref(),
        &FsPath::new(cntryl_midge_durability::metadata::files::JOURNAL),
    )
    .map_err(cntryl_midge_core::io::FsError::into_midge)?;

    // Act
    let retried = event_loop.begin_sst_name_reservation(
        0,
        1,
        None,
        cntryl_midge_durability::metadata::accounting::Origin::CloudFlush,
    );

    // Assert
    assert!(matches!(
        first,
        Err(cntryl_midge_core::common::MidgeError::ResourceLimit(_))
    ));
    assert!(matches!(
        retried,
        Err(cntryl_midge_core::common::MidgeError::ResourceLimit(_))
    ));
    assert_eq!(
        cntryl_midge_core::io::read_all(
            event_loop.state.fs.as_ref(),
            &FsPath::new(cntryl_midge_durability::metadata::files::JOURNAL),
        )
        .map_err(cntryl_midge_core::io::FsError::into_midge)?,
        journal
    );
    let durable =
        cntryl_midge_durability::metadata::ManifestPersistence::load(&event_loop.state.db_path)
            .map_err(cntryl_midge_core::common::MidgeError::Internal)?;
    assert_eq!(durable.next_sst_seqs[&0], 17);
    Ok(())
}

#[test]
fn should_keep_an_unadmitted_compaction_name_stable_across_retries() -> MidgeResult<()> {
    // Arrange: a genuine compaction plan cannot admit metadata capture.
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    event_loop.publication.metadata_publication_lock = event_loop
        .publication
        .metadata_publication_lock
        .with_phase_memory(ResourceBudget::new(1));
    event_loop.pipeline.inline_flush_worker = false;
    let plan = crate::compaction::CompactionPlan::new(0, 1, 2);
    let first = event_loop.assign_compaction_output_sequence(plan.clone());
    let journal = cntryl_midge_core::io::read_all(
        event_loop.state.fs.as_ref(),
        &FsPath::new(cntryl_midge_durability::metadata::files::JOURNAL),
    )
    .map_err(cntryl_midge_core::io::FsError::into_midge)?;

    // Act: repeated retries cannot stage output, so they must retain one name.
    let retries = (0..16)
        .map(|_| event_loop.assign_compaction_output_sequence(plan.clone()))
        .collect::<Vec<_>>();

    // Assert
    assert!(matches!(
        first,
        Err(cntryl_midge_core::common::MidgeError::ResourceLimit(_))
    ));
    assert!(retries.iter().all(|result| matches!(
        result,
        Err(cntryl_midge_core::common::MidgeError::ResourceLimit(_))
    )));
    assert_eq!(
        cntryl_midge_core::io::read_all(
            event_loop.state.fs.as_ref(),
            &FsPath::new(cntryl_midge_durability::metadata::files::JOURNAL),
        )
        .map_err(cntryl_midge_core::io::FsError::into_midge)?,
        journal
    );
    assert_eq!(event_loop.state.sst_names.cursor[&0], 2);
    assert_eq!(event_loop.next_sst_name(0)?, 1);
    let durable =
        cntryl_midge_durability::metadata::ManifestPersistence::load(&event_loop.state.db_path)
            .map_err(cntryl_midge_core::common::MidgeError::Internal)?;
    assert_eq!(durable.next_sst_seqs[&0], 17);
    Ok(())
}

#[test]
fn should_reuse_compaction_name_when_accepted_reservation_never_reaches_actor() -> MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    event_loop.prefetch_flush_sst_names_if_due();
    event_loop.pipeline.inline_flush_worker = false;
    let name = event_loop.allocate_compaction_sst_name(0)?;
    let plan = crate::compaction::CompactionPlan::new(0, 1, 2).with_output_seq(name);
    let journal = cntryl_midge_core::io::read_all(
        event_loop.state.fs.as_ref(),
        &FsPath::new(cntryl_midge_durability::metadata::files::JOURNAL),
    )
    .map_err(cntryl_midge_core::io::FsError::into_midge)?;

    // Act: accepted reservation work ends before any compute actor owns output.
    event_loop.resume_compaction_after_metadata_mirror(
        plan.clone(),
        None,
        Err(cntryl_midge_core::common::MidgeError::ResourceLimit(
            "metadata publication unavailable".into(),
        )),
    );
    assert_eq!(event_loop.allocate_compaction_sst_name(0)?, name);
    event_loop.resume_compaction_after_metadata_mirror(
        plan,
        Some(OperationDeadline::from_budget(Duration::ZERO)),
        Ok(()),
    );

    // Assert
    assert_eq!(event_loop.next_sst_name(0)?, name);
    assert_eq!(
        cntryl_midge_core::io::read_all(
            event_loop.state.fs.as_ref(),
            &FsPath::new(cntryl_midge_durability::metadata::files::JOURNAL),
        )
        .map_err(cntryl_midge_core::io::FsError::into_midge)?,
        journal
    );
    Ok(())
}

#[test]
fn should_prewarm_first_flush_block_before_output_needs_its_name() -> MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;

    // Act: maintenance publishes a block while no output owns the control turn.
    event_loop.prefetch_flush_sst_names_if_due();
    let before = generation(&event_loop);
    let journal_before = event_loop
        .state
        .fs
        .metadata(&cntryl_midge_core::io::FsPath::new(
            cntryl_midge_durability::metadata::files::JOURNAL,
        ))
        .map_err(cntryl_midge_core::io::FsError::into_midge)?
        .len;
    let assigned = event_loop.reserve_flush_sst_seq(0)?;

    // Assert: output launch consumes the admitted block without metadata I/O.
    assert_eq!(assigned, 1);
    assert_eq!(event_loop.state.sst_names.cursor[&0], 2);
    assert_eq!(event_loop.state.sst_names.reserved_through[&0], 17);
    assert_eq!(generation(&event_loop), before);
    assert_eq!(
        event_loop
            .state
            .fs
            .metadata(&cntryl_midge_core::io::FsPath::new(
                cntryl_midge_durability::metadata::files::JOURNAL
            ))
            .map_err(cntryl_midge_core::io::FsError::into_midge)?
            .len,
        journal_before
    );
    let cloud = event_loop
        .actors
        .cloud_coordinator
        .cloud_metadata_storage
        .as_ref()
        .unwrap();
    let bodies = crate::runtime::hybrid_persistence::read_committed_metadata_bodies_within(
        cloud,
        &before,
        &OperationDeadline::from_budget(Duration::from_secs(5)),
    )?;
    let durable = crate::runtime::hybrid_persistence::decode_generation_manifest(
        &before,
        &bodies,
        &OperationDeadline::from_budget(Duration::from_secs(5)),
    )?;
    assert_eq!(durable.next_sst_seqs[&0], 17);
    Ok(())
}

#[test]
fn should_reserve_next_flush_block_when_eight_names_remain() -> MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    event_loop.prefetch_flush_sst_names_if_due();
    for expected in 1..=8 {
        assert_eq!(event_loop.reserve_flush_sst_seq(0)?, expected);
    }
    let first = generation(&event_loop);

    // Act
    event_loop.prefetch_flush_sst_names_if_due();
    let prefetched = generation(&event_loop);
    let assigned = event_loop.reserve_flush_sst_seq(0)?;

    // Assert: prefetch extends the bound and preserves every unconsumed name.
    assert_eq!(assigned, 9);
    assert_eq!(event_loop.state.sst_names.reserved_through[&0], 33);
    assert_eq!(prefetched.id, first.id.checked_next().unwrap());
    assert_eq!(generation(&event_loop), prefetched);
    assert_eq!(event_loop.state.sst_names.cursor[&0], 10);
    Ok(())
}

#[test]
fn should_use_shared_prefetched_name_cursor_when_wal_sequence_is_high() -> MidgeResult<()> {
    // Arrange: allocating data sequence one million must not discard the
    // durably mirrored filename block beginning at one.
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    event_loop.state.sequence = event_loop.state.sequence.max(1_000_000);
    event_loop.state.allocate_sequences(1)?;
    let sequence = event_loop.state.sequence;
    event_loop.prefetch_flush_sst_names_if_due();
    let committed = generation(&event_loop);
    let journal_before = event_loop
        .state
        .fs
        .metadata(&cntryl_midge_core::io::FsPath::new(
            cntryl_midge_durability::metadata::files::JOURNAL,
        ))
        .map_err(cntryl_midge_core::io::FsError::into_midge)?
        .len;
    // Act: these are the production naming entry points used by output launch.
    let first = event_loop
        .assign_compaction_output_sequence(crate::compaction::CompactionPlan::new(0, 1, 2))?;
    let flush = event_loop.reserve_flush_sst_seq(0)?;
    let third = event_loop
        .assign_compaction_output_sequence(crate::compaction::CompactionPlan::new(0, 3, 4))?;
    // Assert: common naming spends neither a WAL sequence nor another mirror.
    assert_eq!([first.output_seq, flush, third.output_seq], [1, 2, 3]);
    assert_eq!(event_loop.state.sequence, sequence);
    assert_eq!(generation(&event_loop), committed);
    assert_eq!(
        event_loop
            .state
            .fs
            .metadata(&cntryl_midge_core::io::FsPath::new(
                cntryl_midge_durability::metadata::files::JOURNAL
            ))
            .map_err(cntryl_midge_core::io::FsError::into_midge)?
            .len,
        journal_before
    );
    Ok(())
}

#[test]
fn should_keep_preassigned_compaction_generation_when_resumed_after_name_publication(
) -> MidgeResult<()> {
    // Arrange: the accepted generation survives provider wait and resumes
    // through this same preparation entry point without consuming another.
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let accepted = event_loop
        .assign_compaction_output_sequence(crate::compaction::CompactionPlan::new(0, 0, 1))?;
    let mirrored = generation(&event_loop);
    let cursor = event_loop.state.sst_names.cursor[&0];
    // Act
    let resumed = event_loop.assign_compaction_output_sequence(accepted.clone())?;
    let following = event_loop.reserve_flush_sst_seq(0)?;
    // Assert
    assert_eq!(resumed.output_seq, accepted.output_seq);
    assert_eq!(following, cursor);
    assert_eq!(generation(&event_loop), mirrored);
    Ok(())
}

#[test]
fn should_prefetch_next_block_as_compaction_consumes_the_shared_name_cursor() -> MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    event_loop.prefetch_flush_sst_names_if_due();
    let first = generation(&event_loop);
    for expected in 1..=8 {
        let plan = event_loop
            .assign_compaction_output_sequence(crate::compaction::CompactionPlan::new(0, 1, 2))?;
        assert_eq!(plan.output_seq, expected);
    }
    // Act: maintenance starts the next block before a job reaches exhaustion.
    event_loop.prefetch_flush_sst_names_if_due();
    let prefetched = generation(&event_loop);
    let plan = event_loop
        .assign_compaction_output_sequence(crate::compaction::CompactionPlan::new(0, 1, 2))?;
    // Assert
    assert_eq!(plan.output_seq, 9);
    assert_eq!(prefetched.id, first.id.checked_next().unwrap());
    assert_eq!(generation(&event_loop), prefetched);
    assert_eq!(event_loop.state.sst_names.reserved_through[&0], 33);
    Ok(())
}
