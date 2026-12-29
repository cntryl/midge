//! Delay delivery of genuine successful receipts across the accepted deadline.

use super::*;
use crate::runtime::actors::compaction::publication::CompactionPublishCompletion;
use crate::runtime::event_loop::compaction::PendingCompactionPublication;

struct QueuedEvidence {
    outcome: Result<RuntimeResponse, crossbeam::channel::RecvTimeoutError>,
    rows: MidgeResult<Vec<(Bytes, KeyState)>>,
    committed: MidgeResult<cntryl_midge_durability::metadata::Manifest>,
    local_files: std::collections::BTreeSet<String>,
    outputs: Vec<String>,
    retired_inputs: Vec<bool>,
    has_intent: bool,
    no_phase: bool,
    active: usize,
    degraded: bool,
    failures: u64,
    reservations: usize,
    staging_reserved: u64,
    uploads_before: Vec<(String, u64)>,
    uploads_after: Vec<(String, u64)>,
}

fn input_names(fixture: &BudgetFixture) -> Vec<String> {
    fixture
        .inputs
        .iter()
        .map(|(name, _)| name.clone())
        .collect()
}

fn capture_queued_evidence(
    fixture: &mut BudgetFixture,
    response: &crossbeam::channel::Receiver<RuntimeResponse>,
    uploads_before: Vec<(String, u64)>,
) -> MidgeResult<QueuedEvidence> {
    let outcome = fixture.drive_manual_response(response);
    fixture.finish_publication();
    fixture.drain_retired_inputs_after_clear()?;
    fixture.el.actors.gc_actor.shutdown_workers();
    let inputs = input_names(fixture);
    let quotas = fixture
        .el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .unwrap()
        .budget_snapshot();
    let rows = fixture.exact_output_rows();
    let committed = fixture.committed_manifest();
    let evidence = QueuedEvidence {
        outcome,
        rows,
        committed,
        local_files: fixture
            .el
            .state
            .manifest
            .files
            .iter()
            .map(|file| file.name.clone())
            .collect(),
        outputs: fixture.outputs.clone(),
        retired_inputs: fixture
            .inputs
            .iter()
            .map(|(name, _)| !remote_sst_path_for_test(&fixture.el, name).exists())
            .collect(),
        has_intent: fixture
            .el
            .state
            .has_compaction_publication_intent(&inputs, &fixture.outputs),
        no_phase: !fixture.el.actors.compaction_publish_actor.is_inflight()
            && fixture
                .el
                .publication
                .compaction_publish_result_rx
                .is_empty()
            && fixture
                .el
                .publication
                .compaction_publication
                .get()
                .is_none(),
        active: fixture.el.state.active_compactions.load(Ordering::Acquire),
        degraded: fixture.el.authority.compaction_fence.is_degraded(),
        failures: fixture.el.state.diagnostics.counters().compaction_failures,
        reservations: quotas.usage.reservations,
        staging_reserved: quotas.usage.compaction_staging_reserved_bytes,
        uploads_before,
        uploads_after: fixture.backend.inner.get_uploads(),
    };
    fixture.stop()?;
    Ok(evidence)
}

fn receive_live_success(
    fixture: &mut BudgetFixture,
    phase: CompactionPublishPhase,
    started: Instant,
) -> CompactionPublishCompletion {
    let completion = fixture
        .el
        .publication
        .compaction_publish_result_rx
        .recv_timeout(FIXTURE_WAIT)
        .expect("actual successful worker receipt");
    assert_eq!(completion.phase, phase);
    assert!(
        completion.result.is_ok(),
        "actual phase: {:?}",
        completion.result.as_ref().err()
    );
    assert!(
        Instant::now() < started + CALLER_BUDGET,
        "positive phase must genuinely complete while original owner is live"
    );
    completion
}

#[test]
fn should_ignore_an_old_output_receipt_when_the_same_phase_has_been_resubmitted() -> MidgeResult<()>
{
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: DDL prevents accepting the first real output proof.
        let mut fixture = BudgetFixture::new()?;
        let (started, response) = fixture.start_manual();
        fixture.complete_actual_compute();
        let phase = CompactionPublishPhase::OutputDurable;
        let original = receive_live_success(&mut fixture, phase, started);
        let duplicate = CompactionPublishCompletion {
            selected: None,
            token: original.token.clone(),
            phase,
            result: Ok(()),
        };
        fixture.el.authority.fencing.ddl_authority_ambiguous = true;
        CompactionCoordinator::handle_publication_completion(&mut fixture.el, original);
        fixture.el.authority.fencing.ddl_authority_ambiguous = false;
        fixture.retry_phase_in(Duration::ZERO);
        CompactionCoordinator::retry_pending_publication(&mut fixture.el);
        crate::runtime::event_loop::tests::admit_deferred_publication(&mut fixture.el);
        let current = receive_live_success(&mut fixture, phase, started);
        let inputs = input_names(&fixture);
        let before = fixture
            .el
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .unwrap()
            .budget_snapshot()
            .usage;

        // Act: deliver the first successful proof again ahead of its replacement.
        CompactionCoordinator::handle_publication_completion(&mut fixture.el, duplicate);

        // Assert: only the replacement may select the outputs or release the inputs.
        assert!(inputs
            .iter()
            .all(|name| fixture.el.state.manifest_has_file(name)));
        assert!(fixture.el.actors.compaction_publish_actor.is_inflight());
        let after = fixture
            .el
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .unwrap()
            .budget_snapshot()
            .usage;
        assert_eq!(before.reservations, after.reservations);
        assert_eq!(
            before.compaction_staging_reserved_bytes,
            after.compaction_staging_reserved_bytes
        );
        CompactionCoordinator::handle_publication_completion(&mut fixture.el, current);
        let evidence = capture_queued_evidence(&mut fixture, &response, Vec::new())?;
        assert!(evidence.no_phase && !evidence.has_intent);
        assert_eq!(evidence.reservations, 0);
        assert_eq!(evidence.staging_reserved, 0);
        assert_eq!(names(&evidence.committed?.files), evidence.local_files);
        assert_one_exact_fixture_row(evidence.rows);
        Ok(())
    })
}

fn delayed_success_case(phase: CompactionPublishPhase) -> MidgeResult<QueuedEvidence> {
    cntryl_midge_core::failpoints::with_read_gate(|| delayed_success_case_inner(phase))
}

fn delayed_success_case_inner(phase: CompactionPublishPhase) -> MidgeResult<QueuedEvidence> {
    let mut fixture = BudgetFixture::new()?;
    let (started, response) = fixture.start_manual();
    fixture.complete_actual_compute();
    if phase != CompactionPublishPhase::OutputDurable {
        let prior = fixture.complete_actual_phase(None);
        assert!(prior.error.is_none() && prior.phase == CompactionPublishPhase::OutputDurable);
    }
    if phase == CompactionPublishPhase::IntentCleared {
        let prior = fixture.complete_actual_phase(None);
        assert!(prior.error.is_none() && prior.phase == CompactionPublishPhase::ManifestPublished);
    }
    let completion = receive_live_success(&mut fixture, phase, started);
    let duplicate =
        (phase == CompactionPublishPhase::IntentCleared).then(|| CompactionPublishCompletion {
            selected: None,
            token: completion.token.clone(),
            phase: completion.phase,
            result: Ok(()),
        });
    let uploads_before = fixture.backend.inner.get_uploads();
    while Instant::now() < started + CALLER_BUDGET {
        std::thread::sleep(Duration::from_millis(5));
    }
    // Deliver the unchanged actual receipt. The optional second message is
    // explicitly a replay of that observed final receipt, not another success.
    CompactionCoordinator::handle_publication_completion(&mut fixture.el, completion);
    if let Some(duplicate) = duplicate {
        CompactionCoordinator::handle_publication_completion(&mut fixture.el, duplicate);
    }
    capture_queued_evidence(&mut fixture, &response, uploads_before)
}

/// The caller gets its timeout, and the compaction it started still finishes.
fn assert_finished_after_caller_timeout(
    evidence: QueuedEvidence,
    failed_attempts: u64,
) -> MidgeResult<()> {
    assert!(
        matches!(
            evidence.outcome,
            Ok(RuntimeResponse::Error {
                request_id: MANUAL_REQUEST,
                error: MidgeError::Timeout(_)
            })
        ),
        "actual caller route: {:?}",
        evidence.outcome
    );
    assert!(evidence.no_phase && !evidence.degraded);
    assert_eq!(evidence.failures, failed_attempts);
    assert_eq!(evidence.active, 0);
    assert!(!evidence.has_intent && evidence.retired_inputs.iter().all(|retired| *retired));
    assert_eq!(evidence.reservations, 0);
    assert_eq!(evidence.staging_reserved, 0);
    let expected = evidence.outputs.into_iter().collect();
    assert_eq!(evidence.local_files, expected);
    assert_eq!(names(&evidence.committed?.files), expected);
    assert_one_exact_fixture_row(evidence.rows);
    Ok(())
}

fn names(
    files: &[cntryl_midge_durability::metadata::FileMeta],
) -> std::collections::BTreeSet<String> {
    files.iter().map(|file| file.name.clone()).collect()
}

#[test]
fn should_finish_compaction_when_live_output_receipt_is_delivered_after_deadline() -> MidgeResult<()>
{
    // Arrange: the actual output worker finishes within the original budget.
    // Act: defer only delivery of its genuine success until original expiry.
    let evidence = delayed_success_case(CompactionPublishPhase::OutputDurable)?;

    // Assert
    assert_finished_after_caller_timeout(evidence, 0)
}

#[test]
fn should_finish_compaction_when_live_manifest_receipt_is_delivered_after_deadline(
) -> MidgeResult<()> {
    // Arrange: real output and manifest phases genuinely complete while live.
    // Act: defer only the actual successful manifest receipt across expiry.
    let evidence = delayed_success_case(CompactionPublishPhase::ManifestPublished)?;

    // Assert
    assert_finished_after_caller_timeout(evidence, 0)
}

#[test]
fn should_settle_completed_clear_when_actual_final_receipt_is_delivered_after_deadline(
) -> MidgeResult<()> {
    // Arrange: all three actual phases succeed and GC is accepted while live.
    // Act: delayed final receipt and explicit replay only passively settle owner.
    let evidence = delayed_success_case(CompactionPublishPhase::IntentCleared)?;

    // Assert: a phase that already succeeded is not published again.
    assert_eq!(evidence.uploads_after, evidence.uploads_before);
    assert_finished_after_caller_timeout(evidence, 0)
}

fn final_clear_timeout_case(
) -> MidgeResult<(QueuedEvidence, Vec<MetadataIoEvidence>, PhaseEvidence)> {
    let mut fixture = BudgetFixture::new()?;
    let (started, response) = fixture.start_manual();
    // Only the final genuine metadata write consumes the original clock. Keeping
    // prior phases unheld leaves room for the coordinator's durable GC/clear.
    fixture.complete_actual_compute();
    let first = fixture.complete_actual_phase(None);
    assert!(first.error.is_none() && first.completed_at < started + CALLER_BUDGET);
    let final_budget_bound = OperationDeadline::from_start(started, CALLER_BUDGET).remaining();
    let second = complete_manifest_after_real_input_retirement(
        &mut fixture,
        started,
        MetadataHold {
            phase: CompactionPublishPhase::IntentCleared,
            until: started + CALLER_BUDGET + Duration::from_millis(500),
        },
    )?;
    assert!(second.error.is_none() && second.completed_at < started + CALLER_BUDGET);
    assert!(
        fixture.el.actors.compaction_publish_actor.is_inflight(),
        "the genuine final worker must be submitted before expiry"
    );
    let completion = fixture
        .el
        .publication
        .compaction_publish_result_rx
        .recv_timeout(FIXTURE_WAIT)
        .expect("actual final mirror completion");
    let phase = PhaseEvidence {
        phase: completion.phase,
        completed_at: Instant::now(),
        error: completion.result.as_ref().err().map(MidgeError::replay),
    };
    // Explicit transport replay preserves the actual observed error variant.
    let replay = CompactionPublishCompletion {
        selected: None,
        token: completion.token.clone(),
        phase: completion.phase,
        result: completion
            .result
            .as_ref()
            .copied()
            .map_err(MidgeError::replay),
    };
    let uploads_before = fixture.backend.inner.get_uploads();
    CompactionCoordinator::handle_publication_completion(&mut fixture.el, completion);
    CompactionCoordinator::handle_publication_completion(&mut fixture.el, replay);
    let reads = fixture.backend.observations.lock().unwrap().clone();
    assert_eq!(reads.len(), 1);
    assert!(final_budget_bound < CALLER_BUDGET);
    assert!(reads[0].forwarded_at >= started + CALLER_BUDGET);
    assert!(reads[0]
        .provider_budget
        .is_some_and(|budget| !budget.is_zero() && budget <= final_budget_bound));
    let evidence = capture_queued_evidence(&mut fixture, &response, uploads_before)?;
    Ok((evidence, reads, phase))
}

fn complete_manifest_after_real_input_retirement(
    fixture: &mut BudgetFixture,
    started: Instant,
    next_hold: MetadataHold,
) -> MidgeResult<PhaseEvidence> {
    let completion =
        receive_live_success(fixture, CompactionPublishPhase::ManifestPublished, started);
    let committed = fixture.committed_manifest()?;
    assert!(fixture
        .inputs
        .iter()
        .all(|(name, _)| committed.retired_ssts.contains_key(name)));
    let fs = Arc::clone(&fixture.el.state.fs);
    let paths = fixture
        .inputs
        .iter()
        .flat_map(|(name, _)| {
            [
                remote_sst_path_for_test(&fixture.el, name),
                fixture.el.state.host_sst_dir().join(name),
            ]
        })
        .collect::<Vec<_>>();
    let original = OperationDeadline::from_start(started, CALLER_BUDGET);
    let inherited = cntryl_midge_core::failpoints::worker_gate();
    let (ready, entered) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        // The actual MMP worker has finished its checkpoint. Holding this
        // existing writer lock delays the subsequent intent-clear save, not
        // GC's physical effects, which use the separate publication lock.
        let observer = scope.spawn(move || {
            inherited.run(|| {
                cntryl_midge_durability::metadata::journal::with_manifest_writer_lock(&fs, || {
                    ready.send(()).unwrap();
                    while paths.iter().any(|path| path.exists()) {
                        cntryl_midge_core::common::DeadlineScope::new(original)
                            .check("actual input GC before clear admission")?;
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Ok::<_, MidgeError>(())
                })
            })
        });
        entered
            .recv_timeout(FIXTURE_WAIT)
            .expect("pre-clear writer observation acquired");
        fixture.backend.arm(next_hold.phase, next_hold.until);
        let evidence = PhaseEvidence {
            phase: completion.phase,
            completed_at: Instant::now(),
            error: completion.result.as_ref().err().map(MidgeError::replay),
        };
        CompactionCoordinator::handle_publication_completion(&mut fixture.el, completion);
        crate::runtime::event_loop::tests::admit_deferred_publication(&mut fixture.el);
        observer
            .join()
            .expect("join actual input retirement observation")?;
        assert!(
            !original.is_expired(),
            "input GC must complete under the original caller clock"
        );
        Ok(evidence)
    })
}

#[test]
fn should_finish_clear_after_typed_timeout_when_final_mirror_exhausts_original_budget(
) -> MidgeResult<()> {
    // Arrange: real output/manifest phases leave less than the ordinary I/O cap.
    // Act: the final metadata write returns late; replay its actual error receipt.
    let (evidence, reads, phase) =
        cntryl_midge_core::failpoints::with_read_gate(final_clear_timeout_case)?;

    // Assert
    assert!(
        reads.len() == 1
            && reads.iter().all(|read| read.genuine_success
                && read.forwarded_at.duration_since(read.delegated_at) < PROVIDER_CAP)
    );
    assert_eq!(reads[0].phase, CompactionPublishPhase::IntentCleared);
    assert_eq!(phase.phase, CompactionPublishPhase::IntentCleared);
    assert!(
        matches!(phase.error, Some(MidgeError::Timeout(_))),
        "actual final phase: {phase:?}"
    );
    // The replayed receipt is not a second failure.
    assert_finished_after_caller_timeout(evidence, 1)
}

struct UnsettledEvidence {
    waiting: Option<CompactionPublishPhase>,
    degraded: bool,
    settled: QueuedEvidence,
}

/// Deliver the success of `phase` while a column-family change is unsettled,
/// then settle the change.
fn unsettled_change_case(phase: CompactionPublishPhase) -> MidgeResult<UnsettledEvidence> {
    let mut fixture = BudgetFixture::new()?;
    let (_, response) = fixture.start_manual();
    fixture.complete_actual_compute();
    let completion = loop {
        let completion = fixture
            .el
            .publication
            .compaction_publish_result_rx
            .recv_timeout(FIXTURE_WAIT)
            .expect("actual publication worker completion");
        assert!(completion.result.is_ok(), "{:?}", completion.result);
        if completion.phase == phase {
            break completion;
        }
        CompactionCoordinator::handle_publication_completion(&mut fixture.el, completion);
        crate::runtime::event_loop::tests::admit_deferred_publication(&mut fixture.el);
    };
    let uploads_before = fixture.backend.inner.get_uploads();
    fixture.el.authority.fencing.ddl_authority_ambiguous = true;
    CompactionCoordinator::handle_publication_completion(&mut fixture.el, completion);
    let waiting = fixture
        .el
        .publication
        .compaction_publication
        .get()
        .and_then(PendingCompactionPublication::waiting_phase);
    let degraded = fixture.el.authority.compaction_fence.is_degraded();
    fixture.el.authority.fencing.ddl_authority_ambiguous = false;
    Ok(UnsettledEvidence {
        waiting,
        degraded,
        settled: capture_queued_evidence(&mut fixture, &response, uploads_before)?,
    })
}

#[test]
fn should_keep_a_publication_waiting_when_a_column_family_change_is_unsettled() -> MidgeResult<()> {
    for phase in [
        CompactionPublishPhase::OutputDurable,
        CompactionPublishPhase::ManifestPublished,
        CompactionPublishPhase::IntentCleared,
    ] {
        // Arrange: the phase itself succeeds.
        // Act
        let evidence =
            cntryl_midge_core::failpoints::with_read_gate(|| unsettled_change_case(phase))?;

        // Assert
        assert_eq!(evidence.waiting, Some(phase));
        assert!(!evidence.degraded, "{phase:?}");
        let settled = evidence.settled;
        assert!(settled.no_phase && !settled.degraded, "{phase:?}");
        assert!(!settled.has_intent, "{phase:?}");
        assert!(settled.retired_inputs.iter().all(|retired| *retired));
        let expected = settled.outputs.into_iter().collect();
        assert_eq!(settled.local_files, expected, "{phase:?}");
        assert_eq!(names(&settled.committed?.files), expected, "{phase:?}");
        assert_one_exact_fixture_row(settled.rows);
    }
    Ok(())
}
