use super::*;
use crate::runtime::event_loop::tests::create_test_local_event_loop;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use std::sync::Arc;

const LOCAL_BUDGET: u64 = 1_000;
const STAGING_BYTES: u64 = 500;

#[test]
fn should_preserve_current_publication_when_another_job_reports_failure() -> MidgeResult<()> {
    // Arrange: the durable intent belongs to one exact operation. An unrelated
    // result must not settle it or authorize cleanup of its retained files.
    let directory = tempfile::tempdir()?;
    let mut event_loop = EventLoop::new(
        crate::runtime::RuntimeState::new(directory.path().to_path_buf(), false),
        false,
        Arc::new(crate::runtime::ResponseRouter::new()),
        crate::runtime::RuntimeConfig::default(),
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;
    let input = "retained-input.sst".to_string();
    let output = "retained-output.sst".to_string();
    std::fs::write(event_loop.state.host_sst_dir().join(&input), b"input")?;
    std::fs::write(event_loop.state.host_sst_dir().join(&output), b"output")?;
    event_loop
        .state
        .record_compaction_publication_intent(0, vec![input.clone()], Vec::new())?;
    let intent_path = directory
        .path()
        .join(cntryl_midge_durability::metadata::files::INTENT_LOG);
    let before = std::fs::read(&intent_path)?;
    let token = CompactionPublicationToken {
        request_id: 41,
        attempt: 1,
        writer_epoch: event_loop.state.writer_epoch,
        cf_id: 0,
        target_level: 1,
        output_generation: 10,
        input_ssts: vec![input.clone()],
        output_ssts: vec![output.clone()],
        started_at: None,
    };
    let owner = CompactionCoordinator::publication_owner(&token);
    assert!(event_loop
        .publication
        .publication_gate
        .try_acquire(owner.clone()));
    event_loop.publication.compaction_publication.install(
        &event_loop.publication.publication_gate,
        owner.clone(),
        PendingCompactionPublication {
            capture_retry: None,
            selected_capture: None,
            phase_retry: PhaseRetry::default(),
            #[cfg(feature = "otel")]
            span: None,
            move_sources: Vec::new(),
            manual_deadline: None,
            token: token.clone(),
            outputs: Vec::new(),
            added: Vec::new(),
            superseded_outputs: Vec::new(),
            expected_phase: CompactionPublishPhase::OutputDurable,
        },
    )?;
    let mut stale = token.clone();
    stale.request_id = 40;

    // Act
    CompactionCoordinator::handle_publication_completion(
        &mut event_loop,
        CompactionPublishCompletion {
            selected: None,
            token: stale,
            phase: CompactionPublishPhase::OutputDurable,
            result: Err(MidgeError::Internal("earlier job failed".into())),
        },
    );
    CompactionCoordinator::handle_publication_completion(
        &mut event_loop,
        CompactionPublishCompletion {
            selected: None,
            token: token.clone(),
            phase: CompactionPublishPhase::ManifestPublished,
            result: Ok(()),
        },
    );

    // Assert
    assert_eq!(
        event_loop
            .publication
            .compaction_publication
            .get()
            .unwrap()
            .token,
        token
    );
    assert!(event_loop.publication.publication_gate.is_owned_by(&owner));
    assert_eq!(std::fs::read(&intent_path)?, before);
    assert_eq!(
        std::fs::read(event_loop.state.host_sst_dir().join(input))?,
        b"input"
    );
    assert_eq!(
        std::fs::read(event_loop.state.host_sst_dir().join(output))?,
        b"output"
    );
    Ok(())
}

#[test]
fn should_reject_stale_repair_publication_state() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let state = crate::runtime::RuntimeState::new(directory.path().to_path_buf(), false);
    let mut event_loop = EventLoop::new(
        state,
        false,
        Arc::new(crate::runtime::ResponseRouter::new()),
        crate::runtime::RuntimeConfig::default(),
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;
    let file = |name: &str, start: &[u8], end: &[u8]| cntryl_midge_durability::metadata::FileMeta {
        name: name.to_string(),
        cf_id: 0,
        level: 1,
        smallest_key: Some(start.to_vec()),
        largest_key: Some(end.to_vec()),
        key_bounds_complete: true,
        earliest_expiration_millis: None,
        ..Default::default()
    };
    event_loop
        .state
        .manifest
        .add_file(file("left.sst", b"a", b"m"));
    event_loop
        .state
        .manifest
        .add_file(file("right.sst", b"b", b"z"));
    event_loop
        .state
        .manifest
        .add_file(file("neighbor.sst", b"z", b"zz"));
    let selected = vec!["left.sst".to_string(), "right.sst".to_string()];
    event_loop
        .actors
        .compaction_actor
        .prepare_repair_for_completion_test(&mut event_loop.state, &selected, 1)?;

    // Act: one equality neighbor is safe; changed identity and a replacement
    // creating a three-way boundary are rejected.
    CompactionCoordinator::validate_captured_target_span(&event_loop, &selected, 0, 1)?;
    let good =
        cntryl_midge_durability::metadata::intent::FileMeta::from(&file("new.sst", b"a", b"z"));
    CompactionCoordinator::validate_repair_replacement_level(
        &event_loop,
        &selected,
        &[good],
        0,
        1,
    )?;
    let bad = [
        cntryl_midge_durability::metadata::intent::FileMeta::from(&file("new-a.sst", b"a", b"z")),
        cntryl_midge_durability::metadata::intent::FileMeta::from(&file("new-b.sst", b"z", b"zz")),
    ];
    // Assert
    assert!(CompactionCoordinator::validate_repair_replacement_level(
        &event_loop,
        &selected,
        &bad,
        0,
        1
    )
    .is_err());
    event_loop
        .state
        .manifest
        .retain_files(|file| file.name != "right.sst");
    event_loop
        .state
        .manifest
        .add_file(file("right.sst", b"b", b"y"));
    assert!(
        CompactionCoordinator::validate_captured_target_span(&event_loop, &selected, 0, 1).is_err()
    );
    event_loop
        .actors
        .compaction_actor
        .finish_publication(&mut event_loop.state, &selected, &[]);
    Ok(())
}

/// A write that needs the retained staging too must not wait for it.
fn assert_no_write_waits_for_staging(hybrid: &cntryl_midge_storage::HybridStorage) {
    let refused = hybrid.admit_write_wal(LOCAL_BUDGET - STAGING_BYTES + 1, || 0);
    assert!(
        matches!(refused, Err(MidgeError::NoSpace(_))),
        "{refused:?}"
    );
    assert!(!hybrid.write_capacity_stalled(|| Some(0)));
}

struct UnknownScratchFactory;

impl cntryl_midge_table::sst::SstFactory for UnknownScratchFactory {
    fn output_fs(&self) -> Arc<dyn cntryl_midge_core::io::Fs> {
        Arc::new(cntryl_midge_core::io::MockFs::new())
    }

    fn compaction_scratch_cleanup_verified(&self) -> bool {
        false
    }

    fn create_for_compaction(
        &self,
        _budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
    ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>> {
        unreachable!("completion fixture already ran its worker")
    }

    fn open_for_compaction(
        &self,
        _path: &std::path::Path,
        _budget: cntryl_midge_core::common::resource_budget::ResourceBudget,
    ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::SstReaderExt>> {
        unreachable!("completion fixture does not read inputs")
    }

    #[cfg(test)]
    fn create(&self) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::DynSstWriter>> {
        unreachable!("completion fixture already ran its worker")
    }
    fn open(
        &self,
        _path: &std::path::Path,
    ) -> MidgeResult<Box<dyn cntryl_midge_table::sst::traits::SstReaderExt>> {
        unreachable!("completion fixture does not read inputs")
    }
}

#[test]
fn should_retain_failed_compaction_admission_when_anonymous_scratch_cleanup_is_unproven(
) -> MidgeResult<()> {
    for error in [
        MidgeError::NoSpace("partial final write".into()),
        MidgeError::Aborted("canceled after scratch write".into()),
        MidgeError::ResourceLimit("metadata limit after scratch write".into()),
        MidgeError::Corruption("late input corruption".into()),
    ] {
        // Arrange
        let directory = tempfile::tempdir()?;
        let (mut event_loop, hybrid) = event_loop_with_storage(&directory, true)?;
        let compaction_storage: Arc<dyn crate::runtime::actors::compaction::CompactionStorage> =
            hybrid.clone();
        event_loop.actors.compaction_actor =
            crate::runtime::actors::compaction::CompactionActor::new(Arc::new(
                UnknownScratchFactory,
            ));
        event_loop
            .actors
            .compaction_actor
            .prepare_for_completion_with_storage_test(
                &mut event_loop.state,
                &[],
                Some(&compaction_storage),
                STAGING_BYTES,
            )?;
        event_loop
            .actors
            .compaction_actor
            .set_worker_error_for_test(error);
        // Act
        CompactionCoordinator::complete(
            &mut event_loop,
            CompactionCompleteRequest {
                request_id: 7603,
                input_ssts: Vec::new(),
                output_ssts: Vec::new(),
                cf_id: 0,
                target_level: 1,
                succeeded: false,
            },
        );
        // Assert
        let retained = hybrid.budget_snapshot();
        assert_eq!(retained.total_committed_bytes, STAGING_BYTES);
        assert_eq!(retained.usage.reservations, 1);
        assert_eq!(
            retained.usage.compaction_staging_reserved_bytes,
            STAGING_BYTES
        );
        assert_eq!(retained.usage.resident_sst_bytes, 0);
        assert_no_write_waits_for_staging(&hybrid);
    }
    Ok(())
}

fn event_loop_with_storage(
    directory: &tempfile::TempDir,
    ephemeral: bool,
) -> MidgeResult<(EventLoop, Arc<cntryl_midge_storage::HybridStorage>)> {
    let state = crate::runtime::RuntimeState::new(directory.path().to_path_buf(), false);
    let cloud = Arc::new(cntryl_midge_storage::filesystem::FileSystem::new(
        directory.path().join("cloud_store"),
    )?);
    let hybrid = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud,
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::new(LOCAL_BUDGET),
    ));
    if ephemeral {
        hybrid.enable_ephemeral_sst_cache(LOCAL_BUDGET);
    }
    let event_loop = EventLoop::new(
        state,
        false,
        Arc::new(crate::runtime::ResponseRouter::new()),
        crate::runtime::RuntimeConfig {
            hybrid_storage: Some(Arc::clone(&hybrid)),
            ..Default::default()
        },
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;
    Ok((event_loop, hybrid))
}

fn published_output(event_loop: &mut EventLoop) -> String {
    let output_name = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 42, 0);
    let metadata = cntryl_midge_durability::metadata::FileMeta {
        name: output_name.clone(),
        level: 1,
        cf_id: 0,
        size_bytes: 300,
        ..Default::default()
    };
    event_loop
        .state
        .manifest
        .test_mut()
        .files
        .push(metadata.clone());
    event_loop.state.intent_log.push(
        cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish {
            phase: cntryl_midge_durability::metadata::intent::PublicationPhase::ManifestPublished,
            cf_id: 0,
            removed: Vec::new(),
            added: vec![cntryl_midge_durability::metadata::intent::FileMeta {
                name: metadata.name,
                level: metadata.level,
                cf_id: metadata.cf_id,
                size_bytes: metadata.size_bytes,
                content_crc32c: None,
                smallest_key: None,
                largest_key: None,
                smallest_seq: None,
                largest_seq: None,
                key_bounds_complete: false,
                earliest_expiration_millis: None,
            }],
        },
    );
    output_name
}

fn settle_publication(
    event_loop: &mut EventLoop,
    output: &str,
    reservation: cntryl_midge_storage::hybrid::actor::StorageReservationToken,
    complete: bool,
) {
    let outputs = vec![output.to_string()];
    if complete {
        CompactionCoordinator::finalize_published_compaction(
            event_loop,
            7_601,
            &[],
            &outputs,
            Some(reservation),
        );
    } else {
        CompactionCoordinator::settle_incomplete_authoritative_publication(
            event_loop,
            &[],
            &outputs,
            Some(reservation),
        );
    }
}

#[test]
fn should_settle_async_compaction_failure_according_to_owned_scratch() -> MidgeResult<()> {
    for ephemeral in [false, true] {
        for io_failure in [false, true] {
            // Arrange
            let directory = tempfile::tempdir()?;
            let (mut event_loop, hybrid) = event_loop_with_storage(&directory, ephemeral)?;
            let compaction_storage: Arc<dyn crate::runtime::actors::compaction::CompactionStorage> =
                hybrid.clone();
            let input = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
            event_loop.state.manifest.test_mut().files.push(
                cntryl_midge_durability::metadata::FileMeta {
                    name: input.clone(),
                    size_bytes: 100,
                    ..Default::default()
                },
            );
            hybrid.reconcile_local_disk_usage(100, 0);
            event_loop
                .actors
                .compaction_actor
                .prepare_for_completion_with_storage_test(
                    &mut event_loop.state,
                    std::slice::from_ref(&input),
                    Some(&compaction_storage),
                    0,
                )?;
            let error = if io_failure {
                MidgeError::Io(std::io::Error::other("failed local writer"))
            } else {
                MidgeError::Aborted("compaction canceled".into())
            };
            event_loop
                .actors
                .compaction_actor
                .set_worker_error_for_test(error);

            // Act
            CompactionCoordinator::complete(
                &mut event_loop,
                CompactionCompleteRequest {
                    request_id: 7_602,
                    input_ssts: vec![input.clone()],
                    output_ssts: Vec::new(),
                    cf_id: 0,
                    target_level: 1,
                    succeeded: false,
                },
            );

            // Assert
            // This injected worker failure created no scratch. The production
            // factory can prove that independently of the returned error type.
            let settled = hybrid.budget_snapshot();
            assert_eq!(
                settled.total_committed_bytes, 100,
                "ephemeral={ephemeral}, io_failure={io_failure}"
            );
            assert_eq!(settled.usage.reservations, 0);
            assert_eq!(settled.usage.compaction_staging_reserved_bytes, 0);
            assert_eq!(settled.usage.resident_sst_bytes, 100);
            assert!(event_loop.state.manifest_has_file(&input));
            assert_eq!(
                event_loop
                    .state
                    .active_compactions
                    .load(std::sync::atomic::Ordering::SeqCst),
                0
            );
        }
    }
    Ok(())
}

/// Retry time that does not pass.
struct StoppedClock(std::time::Instant);

impl crate::runtime::retry_schedule::RetryClock for StoppedClock {
    fn now(&self) -> std::time::Instant {
        self.0
    }
}

#[test]
fn should_defer_failed_repair_until_its_family_retry_is_due() -> MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop()?;
    event_loop.pipeline.compaction_retries =
        crate::runtime::event_loop::compaction_retry::CompactionRetryState::new(
            Arc::new(StoppedClock(std::time::Instant::now())),
            |ceiling| ceiling,
        );
    let inputs = ["repair-a.sst".to_string(), "repair-b.sst".to_string()];
    for (name, start, end) in [
        (&inputs[0], b"a".as_slice(), b"m".as_slice()),
        (&inputs[1], b"g".as_slice(), b"z".as_slice()),
    ] {
        event_loop.state.manifest.test_mut().files.push(
            cntryl_midge_durability::metadata::FileMeta {
                name: name.clone(),
                cf_id: 0,
                level: 1,
                smallest_key: Some(start.to_vec()),
                largest_key: Some(end.to_vec()),
                key_bounds_complete: true,
                earliest_expiration_millis: None,
                ..Default::default()
            },
        );
    }
    event_loop
        .actors
        .compaction_actor
        .prepare_repair_for_completion_test(&mut event_loop.state, &inputs, 1)?;
    event_loop
        .actors
        .compaction_actor
        .set_worker_error_for_test(MidgeError::Io(std::io::Error::other(
            "scratch write failed",
        )));
    assert!(event_loop
        .actors
        .compaction_actor
        .active_same_level_repair());
    event_loop
        .pipeline
        .background_compaction_schedule
        .mark_due();

    // Act
    CompactionCoordinator::complete(
        &mut event_loop,
        CompactionCompleteRequest {
            request_id: 7_603,
            input_ssts: inputs.to_vec(),
            output_ssts: Vec::new(),
            cf_id: 0,
            target_level: 1,
            succeeded: false,
        },
    );

    // Assert
    assert!(event_loop.state.manifest_has_file(&inputs[0]));
    assert!(event_loop.state.manifest_has_file(&inputs[1]));
    // The common timer stays due for the other families, and its pass leaves
    // out the family that waits.
    assert_eq!(
        event_loop.background_maintenance_timeout(),
        std::time::Duration::ZERO
    );
    event_loop.run_background_compaction_maintenance_if_due();
    assert_eq!(event_loop.actors.compaction_actor.active_count(), 0);
    assert_eq!(
        event_loop.background_maintenance_timeout(),
        std::time::Duration::from_secs(1)
    );
    Ok(())
}

#[test]
fn should_not_retry_repair_while_compaction_publication_is_degraded() -> MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop()?;
    event_loop
        .pipeline
        .background_compaction_schedule
        .mark_due();
    event_loop.authority.compaction_fence.degrade();

    // Act
    event_loop.defer_automatic_compaction(0, 1, 2, &MidgeError::Internal("publication".into()));

    // Assert
    assert!(event_loop.pipeline.compaction_retries.eligible(0));
    assert_eq!(
        event_loop.background_maintenance_timeout(),
        std::time::Duration::ZERO
    );
    Ok(())
}

#[cfg(unix)]
#[test]
fn should_keep_compaction_allowance_when_published_output_metadata_fails() -> MidgeResult<()> {
    for complete in [false, true] {
        // Arrange
        let directory = tempfile::tempdir()?;
        let (mut event_loop, hybrid) = event_loop_with_storage(&directory, true)?;
        let output = published_output(&mut event_loop);
        let path = event_loop.state.host_sst_dir().join(&output);
        std::os::unix::fs::symlink(&output, &path)?;
        assert!(std::fs::metadata(&path).is_err());
        let reservation = hybrid
            .reserve_compaction_staging_with_token(STAGING_BYTES)
            .expect("reserve compaction window");

        // Act
        settle_publication(&mut event_loop, &output, reservation, complete);

        // Assert
        assert_eq!(
            hybrid.budget_snapshot().total_committed_bytes,
            STAGING_BYTES,
            "complete={complete}"
        );
        assert!(event_loop.state.manifest_has_file(&output));
        assert!(!event_loop.state.intent_log.is_empty());
    }
    Ok(())
}

#[test]
fn should_keep_compaction_allowance_when_published_output_is_not_a_file() -> MidgeResult<()> {
    for complete in [false, true] {
        // Arrange
        let directory = tempfile::tempdir()?;
        let (mut event_loop, hybrid) = event_loop_with_storage(&directory, true)?;
        let output = published_output(&mut event_loop);
        std::fs::create_dir(event_loop.state.host_sst_dir().join(&output))?;
        let reservation = hybrid
            .reserve_compaction_staging_with_token(STAGING_BYTES)
            .expect("reserve compaction window");

        // Act
        settle_publication(&mut event_loop, &output, reservation, complete);

        // Assert
        assert_eq!(
            hybrid.budget_snapshot().total_committed_bytes,
            STAGING_BYTES,
            "complete={complete}"
        );
        assert!(!event_loop.state.intent_log.is_empty());
        if !complete {
            assert_no_write_waits_for_staging(&hybrid);
        }
    }
    Ok(())
}

#[test]
fn should_stop_write_waits_when_overlap_repair_scratch_outlives_its_compaction() -> MidgeResult<()>
{
    // Arrange: the commit waits for the staging of a running compaction.
    let directory = tempfile::tempdir()?;
    let (event_loop, hybrid) = event_loop_with_storage(&directory, true)?;
    let repair = event_loop
        .state
        .host_sst_dir()
        .join(cntryl_midge_table::sst::fs::REPAIR_DIR_NAME);
    std::fs::create_dir_all(&repair)?;
    std::fs::write(repair.join("residue"), b"scratch")?;
    let reservation = hybrid
        .reserve_compaction_staging_with_token(STAGING_BYTES)
        .expect("reserve compaction window");
    let during = hybrid.admit_write_wal(LOCAL_BUDGET - STAGING_BYTES + 1, || 0);

    // Act: it fails, and its scratch is still there.
    event_loop
        .actors
        .compaction_actor
        .settle_failed_compaction_reservation(hybrid.as_ref(), reservation);

    // Assert
    assert!(
        matches!(during, Err(MidgeError::WriteStall(_))),
        "{during:?}"
    );
    assert_eq!(
        hybrid.budget_snapshot().total_committed_bytes,
        STAGING_BYTES
    );
    assert_no_write_waits_for_staging(&hybrid);
    Ok(())
}

#[test]
fn should_release_compaction_allowance_when_published_output_is_remote_only() -> MidgeResult<()> {
    for complete in [false, true] {
        // Arrange
        let directory = tempfile::tempdir()?;
        let (mut event_loop, hybrid) = event_loop_with_storage(&directory, true)?;
        let output = published_output(&mut event_loop);
        let reservation = hybrid
            .reserve_compaction_staging_with_token(STAGING_BYTES)
            .expect("reserve compaction window");

        // Act
        settle_publication(&mut event_loop, &output, reservation, complete);

        // Assert
        assert_eq!(
            hybrid.budget_snapshot().total_committed_bytes,
            0,
            "complete={complete}"
        );
        assert_eq!(event_loop.state.intent_log.is_empty(), complete);
        assert!(event_loop.state.manifest_has_file(&output));
    }
    Ok(())
}

#[test]
fn should_account_resident_outputs_when_compaction_publication_retains_inputs() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let (mut event_loop, hybrid) = event_loop_with_storage(&directory, true)?;
    let output = published_output(&mut event_loop);
    std::fs::write(event_loop.state.host_sst_dir().join(&output), [0_u8; 300])?;
    hybrid.reconcile_local_disk_usage(100, 0);
    let reservation = hybrid
        .reserve_compaction_staging_with_token(STAGING_BYTES)
        .expect("reserve compaction window");

    // Act
    settle_publication(&mut event_loop, &output, reservation, false);

    // Assert
    assert_eq!(hybrid.budget_snapshot().total_committed_bytes, 400);
    assert!(!event_loop.state.intent_log.is_empty());
    Ok(())
}

/// Names a newer holder as soon as `moved` is set.
struct MovingLeaderStore {
    moved: Arc<std::sync::atomic::AtomicBool>,
}

impl cntryl_midge_durability::lease::LeaderStore for MovingLeaderStore {
    fn acquire_leadership(
        &self,
        _holder_id: &str,
    ) -> Result<
        cntryl_midge_durability::lease::LeaderRecord,
        cntryl_midge_durability::lease::LeaseError,
    > {
        Err(cntryl_midge_durability::lease::LeaseError::Internal(
            "test leader store does not acquire leadership".to_string(),
        ))
    }

    fn read_current(
        &self,
    ) -> Result<
        Option<cntryl_midge_durability::lease::LeaderRecord>,
        cntryl_midge_durability::lease::LeaseError,
    > {
        let moved = self.moved.load(std::sync::atomic::Ordering::SeqCst);
        Ok(Some(cntryl_midge_durability::lease::LeaderRecord {
            epoch: if moved { 2 } else { 1 },
            holder_id: if moved { "new-writer" } else { "old-writer" }.to_string(),
            acquired_at: "test".to_string(),
        }))
    }
}

fn stale_writer_event_loop(directory: &tempfile::TempDir) -> MidgeResult<EventLoop> {
    writer_event_loop(
        directory,
        &Arc::new(std::sync::atomic::AtomicBool::new(true)),
    )
}

/// A writer that loses its lease to a newer holder once `moved` is set.
fn writer_event_loop(
    directory: &tempfile::TempDir,
    moved: &Arc<std::sync::atomic::AtomicBool>,
) -> MidgeResult<EventLoop> {
    let state = crate::runtime::RuntimeState::new(directory.path().to_path_buf(), false);
    let leader_store: Arc<dyn cntryl_midge_durability::lease::LeaderStore> =
        Arc::new(MovingLeaderStore {
            moved: Arc::clone(moved),
        });
    let config = crate::runtime::RuntimeConfig {
        writer_epoch: 1,
        lease_healthy: Some(Arc::new(std::sync::atomic::AtomicBool::new(false))),
        leader_store: Some(leader_store),
        leader_holder_id: Some("old-writer".to_string()),
        ..crate::runtime::RuntimeConfig::default()
    };
    EventLoop::new(
        state,
        false,
        Arc::new(crate::runtime::ResponseRouter::new()),
        config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )
}

/// Prepares a compaction of `input.sst` without outputs for publication.
fn prepare_input_removal(event_loop: &mut EventLoop) -> MidgeResult<String> {
    let input = "input.sst".to_string();
    event_loop
        .state
        .manifest
        .test_mut()
        .files
        .push(cntryl_midge_durability::metadata::FileMeta {
            name: input.clone(),
            level: 0,
            cf_id: 0,
            smallest_key: Some(b"a".to_vec()),
            largest_key: Some(b"z".to_vec()),
            ..Default::default()
        });
    event_loop
        .actors
        .compaction_actor
        .prepare_for_completion_test(&mut event_loop.state, std::slice::from_ref(&input))?;
    Ok(input)
}

#[test]
fn should_write_no_compaction_intent_when_writer_lease_already_moved() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut event_loop = stale_writer_event_loop(&directory)?;
    let input = prepare_input_removal(&mut event_loop)?;
    let intent_path = directory
        .path()
        .join(cntryl_midge_durability::metadata::files::INTENT_LOG);
    let before = std::fs::read(&intent_path).ok();

    // Act
    let started = CompactionCoordinator::start_publication(
        &mut event_loop,
        7_328,
        std::slice::from_ref(&input),
        &[],
        0,
        1,
    );

    // Assert
    assert!(matches!(started, Err(MidgeError::Fenced(_))), "{started:?}");
    assert_eq!(
        std::fs::read(&intent_path).ok(),
        before,
        "a stale writer must not write to the intent log of the new holder"
    );
    assert!(
        event_loop.authority.compaction_fence.is_degraded(),
        "a stale writer must not start another compaction"
    );
    let files = &event_loop.state.manifest.files;
    assert!(files.iter().any(|file| file.name == input));
    Ok(())
}

#[test]
fn should_reject_compaction_publication_when_writer_lease_moved_to_newer_holder() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let moved = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut event_loop = writer_event_loop(&directory, &moved)?;
    let input = prepare_input_removal(&mut event_loop)?;

    // Act: the lease moves right after the intent became durable.
    CompactionCoordinator::start_publication(
        &mut event_loop,
        7_329,
        std::slice::from_ref(&input),
        &[],
        0,
        1,
    )?;
    moved.store(true, std::sync::atomic::Ordering::SeqCst);
    CompactionCoordinator::drain_inline_publish_worker(&mut event_loop);

    // Assert
    assert!(
        event_loop.authority.compaction_fence.is_degraded(),
        "a stale writer must retain the durable publication obligation"
    );
    assert_eq!(
        event_loop.state.intent_log.len(),
        1,
        "a fenced publisher must not discard the recovery intent"
    );
    Ok(())
}

#[test]
fn should_retain_compaction_inputs_when_writer_lease_moved_before_input_gc() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut event_loop = stale_writer_event_loop(&directory)?;
    let input_name = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 1, 0);
    let input_path = event_loop.state.host_sst_dir().join(&input_name);
    std::fs::create_dir_all(event_loop.state.host_sst_dir())?;
    std::fs::write(&input_path, b"still read by the new holder")?;

    // Act
    CompactionCoordinator::finalize_published_compaction(
        &mut event_loop,
        7_330,
        std::slice::from_ref(&input_name),
        &[],
        None,
    );

    // Assert
    assert!(
        input_path.exists(),
        "a stale writer must not delete compaction inputs the new holder may still read"
    );
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_retain_compaction_intent_when_validity_expires_before_gc() -> MidgeResult<()> {
    for before_gc in [true, false] {
        // Arrange
        let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
        let scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir()?;
        let state = crate::runtime::RuntimeState::new(directory.path().to_path_buf(), false);
        let mut event_loop = EventLoop::new(
            state,
            false,
            Arc::new(crate::runtime::ResponseRouter::new()),
            crate::runtime::RuntimeConfig::default(),
            crate::runtime::event_loop::FlushWorkerMode::Inline,
        )?;
        let input = "input.sst".to_string();
        let input_path = event_loop.state.host_sst_dir().join(&input);
        std::fs::write(&input_path, b"retained predecessor input")?;
        record_published_empty_compaction(&mut event_loop, &input)?;
        let intent_path = directory
            .path()
            .join(cntryl_midge_durability::metadata::files::INTENT_LOG);
        let before = std::fs::read(&intent_path)?;
        let epoch = event_loop.authority.fencing.writer_epoch;
        let validity = Arc::new(cntryl_midge_durability::lease::LeaseValidity::new());
        validity
            .activate(
                epoch,
                std::time::Instant::now() + std::time::Duration::from_mins(1),
            )
            .unwrap();
        event_loop.authority.fencing.lease_validity = Some(Arc::clone(&validity));
        let pending = PendingCompactionPublication {
            capture_retry: None,
            selected_capture: None,
            phase_retry: PhaseRetry::default(),
            #[cfg(feature = "otel")]
            span: None,
            move_sources: Vec::new(),
            manual_deadline: None,
            token: CompactionPublicationToken {
                request_id: 1,
                attempt: 1,
                writer_epoch: epoch,
                cf_id: 0,
                target_level: 1,
                output_generation: 1,
                input_ssts: vec![input],
                output_ssts: Vec::new(),
                started_at: None,
            },
            outputs: Vec::new(),
            added: Vec::new(),
            superseded_outputs: Vec::new(),
            expected_phase: CompactionPublishPhase::ManifestPublished,
        };
        expire_validity_at_publication_boundary(before_gc, validity);
        let owner = CompactionCoordinator::publication_owner(&pending.token);
        assert!(event_loop
            .publication
            .publication_gate
            .try_acquire(owner.clone()));
        let completion = CompactionPublishCompletion {
            selected: None,
            token: pending.token.clone(),
            phase: CompactionPublishPhase::ManifestPublished,
            result: Ok(()),
        };
        event_loop.publication.compaction_publication.install(
            &event_loop.publication.publication_gate,
            owner,
            pending,
        )?;
        let waiter_request_id = 2;
        let response = event_loop
            .routing
            .router
            .register(waiter_request_id, "CompactAll");
        event_loop.state.pending_compaction_waits.insert(
            waiter_request_id,
            event_loop
                .routing
                .router
                .request_deadline(
                    waiter_request_id,
                    event_loop.routing.runtime_response_timeout,
                )
                .expect("manual caller's original deadline"),
        );
        assert!(event_loop.routing.router.registered_at(1).is_none());
        // Act
        assert_rejected_fenced_publication(
            &mut event_loop,
            completion,
            &response,
            &FencedPublicationExpectation {
                waiter_request_id,
                intent: (&intent_path, &before),
                input: (&input_path, before_gc),
            },
        )?;
        // Assert
        drop(scenario);
    }
    Ok(())
}

#[cfg(feature = "failpoints")]
fn expire_validity_at_publication_boundary(
    before_gc: bool,
    validity: Arc<cntryl_midge_durability::lease::LeaseValidity>,
) {
    let boundary = if before_gc {
        "slice6::after_manifest_persist_before_sst_gc"
    } else {
        "midge::compaction::after_input_sst_gc"
    };
    fail::cfg_callback(boundary, move || validity.expire_for_test()).unwrap();
}

#[cfg(feature = "failpoints")]
fn record_published_empty_compaction(event_loop: &mut EventLoop, input: &str) -> MidgeResult<()> {
    event_loop
        .state
        .record_compaction_publication_intent(0, vec![input.to_owned()], Vec::new())?;
    event_loop.state.transition_compaction_publication_intent(
        &[input.to_owned()],
        &[],
        cntryl_midge_durability::metadata::intent::PublicationPhase::ManifestPublished,
    )
}

#[cfg(feature = "failpoints")]
struct FencedPublicationExpectation<'a> {
    waiter_request_id: u64,
    intent: (&'a std::path::Path, &'a [u8]),
    input: (&'a std::path::Path, bool),
}

#[cfg(feature = "failpoints")]
fn assert_rejected_fenced_publication(
    event_loop: &mut EventLoop,
    completion: CompactionPublishCompletion,
    response: &crossbeam::channel::Receiver<RuntimeResponse>,
    expectation: &FencedPublicationExpectation<'_>,
) -> MidgeResult<()> {
    // Act
    CompactionCoordinator::handle_publication_completion(event_loop, completion);
    let result = response
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    // Assert
    assert_eq!(result.request_id(), expectation.waiter_request_id);
    assert_fenced_publication_response(&result, expectation.input.1);
    assert!(response.try_recv().is_err());
    assert!(event_loop.state.pending_compaction_waits.is_empty());
    assert_eq!(event_loop.routing.router.late_responses_total(), 0);
    assert_eq!(std::fs::read(expectation.intent.0)?, expectation.intent.1);
    assert_eq!(expectation.input.0.exists(), expectation.input.1);
    if expectation.input.1 {
        assert_eq!(
            std::fs::read(expectation.input.0)?,
            b"retained predecessor input"
        );
    }
    Ok(())
}

#[cfg(feature = "failpoints")]
fn assert_fenced_publication_response(result: &RuntimeResponse, before_gc: bool) {
    if before_gc {
        assert!(
            matches!(
                result,
                RuntimeResponse::Error {
                    error: MidgeError::Fenced(_),
                    ..
                }
            ),
            "pre-GC caller retains typed fencing error: {result:?}"
        );
    } else {
        assert!(
            matches!(result, RuntimeResponse::Error {
                error: MidgeError::Internal(message), ..
            } if message.contains("failed to mirror cleared compaction publication intent")
                && message.contains("Fenced")),
            "settled publication retains contextual intent-clear error: {result:?}"
        );
    }
}

#[test]
fn should_preserve_snapshot_horizon_when_retained_wal_no_longer_pins_tombstone_gc(
) -> MidgeResult<()> {
    // Arrange
    let mut el = crate::runtime::event_loop::tests::create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let plan =
        crate::compaction::CompactionPlan::new(0, 0, 1).with_tombstone_gc_eligibility(true, true);
    el.state.register_snapshot(1, 10, Vec::new());

    // Act
    let first = el.prepare_compaction_plan_for_launch(plan.clone())?;
    el.state.unregister_snapshot(1);
    el.state.register_snapshot(2, 30, Vec::new());
    el.pipeline.wal_transition.register_recovered(81, 5, true);
    let retained_wal = el.prepare_compaction_plan_for_launch(plan.clone())?;
    el.state.unregister_snapshot(2);
    let unpinned = el.prepare_compaction_plan_for_launch(plan)?;

    // Assert
    assert_eq!(first.snapshot_horizon, Some(10));
    assert_eq!(retained_wal.snapshot_horizon, Some(30));
    assert_eq!(unpinned.snapshot_horizon, None);
    assert!(retained_wal.point_tombstone_gc_eligible);
    assert!(retained_wal.range_tombstone_gc_eligible);
    assert_ne!(unpinned.output_seq, 0);
    Ok(())
}
