use super::*;
use crate::runtime::event_loop::tests::create_test_local_event_loop;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use std::sync::Arc;

#[test]
fn should_preserve_current_publication_when_another_job_reports_failure() -> MidgeResult<()> {
    // Arrange: the publication belongs to one exact operation. An unrelated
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
        },
    )?;
    let mut stale = token.clone();
    stale.request_id = 40;
    let mut next_attempt = token.clone();
    next_attempt.attempt += 1;

    // Act
    CompactionCoordinator::handle_publication_completion(
        &mut event_loop,
        CompactionPublishCompletion {
            selected: None,
            token: stale,
            result: Err(MidgeError::Internal("earlier job failed".into())),
        },
    );
    CompactionCoordinator::handle_publication_completion(
        &mut event_loop,
        CompactionPublishCompletion {
            selected: None,
            token: next_attempt,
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
    assert_eq!(event_loop.state.manifest.files[0].name, inputs[0]);
    assert_eq!(event_loop.state.manifest.files[1].name, inputs[1]);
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

#[test]
fn should_follow_the_oldest_snapshot_when_planning_tombstone_gc() -> MidgeResult<()> {
    // Arrange
    let mut el = create_test_local_event_loop()?;
    let plan =
        crate::compaction::CompactionPlan::new(0, 0, 1).with_tombstone_gc_eligibility(true, true);
    el.state.register_snapshot(1, 10, Vec::new());

    // Act
    let first = el.prepare_compaction_plan_for_launch(plan.clone())?;
    el.state.unregister_snapshot(1);
    el.state.register_snapshot(2, 30, Vec::new());
    let later = el.prepare_compaction_plan_for_launch(plan.clone())?;
    el.state.unregister_snapshot(2);
    let unpinned = el.prepare_compaction_plan_for_launch(plan)?;

    // Assert
    assert_eq!(first.snapshot_horizon, Some(10));
    assert_eq!(later.snapshot_horizon, Some(30));
    assert_eq!(unpinned.snapshot_horizon, None);
    assert!(later.point_tombstone_gc_eligible);
    assert!(later.range_tombstone_gc_eligible);
    assert_ne!(unpinned.output_seq, 0);
    Ok(())
}
