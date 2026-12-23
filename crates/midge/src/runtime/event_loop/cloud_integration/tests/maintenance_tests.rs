use super::*;
use crate::runtime::event_loop::compaction::CompactionCoordinator;
use cntryl_midge_core::io::FsError;

mod compaction_notification_tests;
mod compaction_retry_tests;
mod manual_flush_tests;
mod quantum_tests;
mod wake_tests;

/// Ends a hung test. Far beyond what a busy machine needs.
const HANG_LIMIT: Duration = Duration::from_mins(2);

fn cloud_debt(
    files_per_cf: u64,
) -> cntryl_midge_core::common::MidgeResult<(
    EventLoop,
    crossbeam::channel::Receiver<RuntimeMsg>,
    u32,
)> {
    cloud_debt_with_wal_records(files_per_cf, 1)
}

/// The last sequence of the WAL debt `cloud_debt_with_wal_records` seeds
/// with `records` records.
fn wal_debt_last_sequence(records: usize) -> u64 {
    80 + u64::try_from(records).expect("record count fits u64")
}

fn cloud_debt_with_wal_records(
    files_per_cf: u64,
    wal_record_count: usize,
) -> cntryl_midge_core::common::MidgeResult<(
    EventLoop,
    crossbeam::channel::Receiver<RuntimeMsg>,
    u32,
)> {
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .unwrap()
        .enable_ephemeral_sst_cache(64 * 1024 * 1024);
    let reads = Arc::new(cntryl_midge_storage::remote_sst::RemoteSstFs::new(
        Arc::clone(&el.state.fs),
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .unwrap()
            .remote_sst_backend(),
        HANG_LIMIT,
    ));
    el.actors.compaction_actor = crate::runtime::actors::CompactionActor::new(Arc::new(
        crate::runtime::event_loop::resources::compaction_sst_factory(
            reads,
            cntryl_midge_core::codec::CompressionPolicy::default(),
        ),
    ));
    let other = el.state.create_cf("remaining-debt".into())?;
    // Sequences strictly increase within a segment (#843): the records are
    // versions 81.. of one key, and one more SST holds every version past
    // 81, so each record stays exactly covered.
    let last = wal_debt_last_sequence(wal_record_count);
    let records = (81..=last)
        .map(|sequence| {
            cntryl_midge_durability::wal::WalRecord::new(
                cntryl_midge_durability::wal::WalOpKind::Put,
                Bytes::from_static(b"prune-candidate"),
                Some(Bytes::from_static(b"value")),
                sequence,
            )
        })
        .collect();
    seed_cloud_prune_candidate_with_records(&mut el, 81, last, records);
    el.actors
        .wal_actor
        .reopen_empty_writer_from_state_for_test(&el.state)?;
    el.state.wal.frontiers.set_cloud_durable_for_test(last);
    if last > 81 {
        add_valid_versions_manifest_sst_for_test(&mut el, "wal-debt-versions.sst", 82..=last);
    }
    for cf_id in [0, other] {
        el.state
            .manifest
            .test_mut()
            .next_sst_seqs
            .insert(cf_id, files_per_cf + 1);
        for number in 1..=files_per_cf {
            let name = cntryl_midge_core::cloud_layout::file_name(cf_id, 0, number);
            let bytes = add_valid_manifest_sst_for_test(&mut el, &name, 81);
            el.state.manifest.test_mut().files.last_mut().unwrap().cf_id = cf_id;
            write_test_file(el.state.host_sst_dir().join(&name), &bytes);
        }
    }
    publish_test_flush_frontier(&mut el, 0, last);
    // Seed setup reserves both families through real journal/mirror work,
    // before tests measure their accepted asynchronous compute/publication.
    for _ in [0, other] {
        el.prefetch_flush_sst_names_if_due();
    }
    let (tx, rx) = crossbeam::channel::unbounded();
    el.pipeline.worker_msg_tx = Some(tx);
    el.pipeline.inline_flush_worker = false;
    Ok((el, rx, other))
}

fn complete_compaction(el: &mut EventLoop, worker: &crossbeam::channel::Receiver<RuntimeMsg>) {
    let deadline = Instant::now() + HANG_LIMIT;
    let completion = receive_owned_compaction_completion(el, worker, deadline);
    let (_tx, rx) = crossbeam::channel::unbounded();
    el.handle_runtime_msg(completion, &rx);
    crate::runtime::event_loop::tests::admit_deferred_publication(el);
}

fn complete_compaction_publication(el: &mut EventLoop) {
    while el.publication.compaction_publication.is_active() {
        crate::runtime::event_loop::tests::admit_deferred_publication(el);
        let completion = el
            .publication
            .compaction_publish_result_rx
            .recv_timeout(HANG_LIMIT)
            .expect("compaction publication completion");
        assert!(
            completion.result.is_ok(),
            "compaction publication {:?} failed: {:?}",
            completion.phase,
            completion.result.as_ref().err()
        );
        CompactionCoordinator::handle_publication_completion(el, completion);
    }
}

fn complete_flush(el: &mut EventLoop) {
    // Each phase reports by its own deadline, so waiting for longer than that
    // can only mean that a completion was lost.
    let limit = el.routing.runtime_response_timeout * 2;
    for phase in ["build", "publish", "manifest mirror", "intent clear"] {
        let completion = el
            .pipeline
            .flush_worker_result_rx
            .recv_timeout(limit)
            .unwrap_or_else(|error| panic!("flush {phase}: {error}"));
        el.handle_flush_worker_result(completion);
    }
}

#[test]
fn should_resume_due_flush_when_compaction_debt_remains_in_another_family(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let (mut el, worker, other) = cloud_debt(4)?;
    el.state.set_compaction_enabled(true);
    queue_generation_for_maintenance_test(&mut el, 82)?;
    let flush_id = el.state.get_cf(0).unwrap().immutable_flushes[0].flush_id;
    el.state.mark_immutable_flush_failed(flush_id).unwrap();
    el.state.make_immutable_flush_retry_due(0);
    el.actors.cloud_coordinator.cloud_maintenance.next =
        crate::runtime::event_loop::cloud_maintenance::MaintenanceTask::Compaction;

    // Act
    el.schedule_next_flush_worker();
    complete_compaction(&mut el, &worker);
    complete_compaction_publication(&mut el);

    // Assert: another eligible compaction cannot take the retirement/flush turns.
    assert_eq!(el.state.active_compactions.load(Ordering::Acquire), 0);
    assert_eq!(
        el.state
            .manifest
            .files
            .iter()
            .filter(|file| file.cf_id == other && file.level == 0)
            .count(),
        4
    );
    drain_prune_completion_for_test(&mut el);
    assert!(!el.actors.cloud_coordinator.cloud_wal.acks().contains(81));
    el.schedule_next_flush_worker();
    assert!(el.actors.flush_actor.is_inflight());
    complete_flush(&mut el);
    assert!(el.state.get_cf(0).unwrap().immutable_memtables.is_empty());
    assert_eq!(el.state.flush_metrics.publish_count, 1);
    assert_eq!(el.state.flush_metrics.failures_total, 1);
    Ok(())
}

#[test]
fn should_keep_compact_all_pending_while_fair_turns_service_other_work(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let (mut el, worker, _) = cloud_debt(1)?;
    el.state.set_compaction_enabled(false);
    queue_generation_for_maintenance_test(&mut el, 82)?;
    let request_id = 91_001;
    let response = el.routing.router.register(request_id, "CompactAll");

    // Act
    CompactionCoordinator::compact_all(&mut el, request_id);

    // Assert: explicit entry also respects the preferred flush turn.
    assert!(el.actors.flush_actor.is_inflight());
    assert_eq!(el.state.active_compactions.load(Ordering::Acquire), 0);
    assert!(response.try_recv().is_err());
    complete_flush(&mut el);
    complete_compaction(&mut el, &worker);
    let premature = response.try_recv();
    assert!(
        premature.is_err(),
        "another CF still has manual debt: {premature:?}"
    );
    drain_prune_completion_for_test(&mut el);
    el.schedule_next_flush_worker();
    complete_compaction(&mut el, &worker);
    drain_prune_completion_for_test(&mut el);
    el.schedule_next_flush_worker();
    manual_flush_tests::settle_owned_work(&mut el, &worker);
    let outcome = response.recv_timeout(HANG_LIMIT);
    assert!(
        matches!(outcome, Ok(RuntimeResponse::Ok { request_id: 91_001 })),
        "{outcome:?}"
    );
    assert!(el.state.manifest.files.iter().all(|file| file.level > 0));
    assert!(el.state.pending_compaction_waits.is_empty());
    Ok(())
}

#[test]
fn should_fail_queued_manual_waiter_when_compaction_cannot_launch_after_its_turn(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let (mut el, _, _) = cloud_debt(1)?;
    queue_generation_for_maintenance_test(&mut el, 82)?;
    let request_id = 91_002;
    let response = el.routing.router.register(request_id, "CompactAll");
    CompactionCoordinator::compact_all(&mut el, request_id);

    // Act
    el.authority.compaction_fence.degrade();
    complete_flush(&mut el);

    // Assert
    assert!(matches!(
        response.recv_timeout(HANG_LIMIT),
        Ok(RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::Fenced(_),
            ..
        })
    ));
    assert!(el.state.pending_compaction_waits.is_empty());
    Ok(())
}

fn local_debt(
) -> cntryl_midge_core::common::MidgeResult<(EventLoop, crossbeam::channel::Receiver<RuntimeMsg>)> {
    let mut el = crate::runtime::event_loop::tests::create_test_local_event_loop()?;
    let other = el.state.create_cf("remaining-debt".into())?;
    for cf_id in [0, other] {
        let name = cntryl_midge_core::cloud_layout::file_name(cf_id, 0, 1);
        let bytes = valid_sst_bytes_for_test(b"local-debt", b"value", 81);
        write_test_file(el.state.host_sst_dir().join(&name), &bytes);
        el.state
            .manifest
            .test_mut()
            .files
            .push(cntryl_midge_durability::metadata::FileMeta {
                name,
                cf_id,
                level: 0,
                size_bytes: bytes.len() as u64,
                content_crc32c: Some(crc32c::crc32c(&bytes)),
                smallest_key: Some(b"local-debt".to_vec()),
                largest_key: Some(b"local-debt".to_vec()),
                smallest_seq: Some(81),
                largest_seq: Some(81),
                key_bounds_complete: true,
                ..Default::default()
            });
        el.state.manifest.test_mut().next_sst_seqs.insert(cf_id, 2);
    }
    let (tx, rx) = crossbeam::channel::unbounded();
    el.pipeline.worker_msg_tx = Some(tx);
    Ok((el, rx))
}

#[test]
fn should_leave_below_threshold_local_debt_when_no_manual_obligation_exists(
) -> cntryl_midge_core::common::MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let (mut el, worker) = local_debt()?;
        el.state.set_compaction_enabled(true);
        let plan = el
            .actors
            .compaction_actor
            .check_manual_compaction(&el.state)?
            .unwrap();
        el.launch_compaction(plan)?;

        // Act
        complete_compaction(&mut el, &worker);
        manual_flush_tests::settle_owned_work(&mut el, &worker);
        el.schedule_one_background_compaction_if_needed("ordinary policy regression")?;

        // Assert
        assert_eq!(el.state.active_compactions.load(Ordering::Acquire), 0);
        assert_eq!(
            el.state
                .manifest
                .files
                .iter()
                .filter(|file| file.level == 0)
                .count(),
            1
        );
        assert!(worker.try_recv().is_err());
        Ok(())
    })
}

#[test]
fn should_finish_requested_local_debt_when_background_compaction_is_disabled(
) -> cntryl_midge_core::common::MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let (mut el, worker) = local_debt()?;
        el.state.set_compaction_enabled(false);
        let response = el.routing.router.register(91_007, "CompactAll");

        // Act
        CompactionCoordinator::compact_all(&mut el, 91_007);
        complete_compaction(&mut el, &worker);
        assert!(
            response.try_recv().is_err(),
            "the other CF still needs compaction"
        );
        complete_compaction(&mut el, &worker);
        manual_flush_tests::settle_owned_work(&mut el, &worker);

        // Assert
        assert!(matches!(
            response.try_recv(),
            Ok(RuntimeResponse::Ok { request_id: 91_007 })
        ));
        assert!(el.state.manifest.files.iter().all(|file| file.level > 0));
        assert_eq!(el.state.active_compactions.load(Ordering::Acquire), 0);
        Ok(())
    })
}

/// Freeze one row of `cf_id` as the newest immutable of that family.
fn freeze_row_in(
    el: &mut EventLoop,
    cf_id: u32,
    sequence: u64,
) -> cntryl_midge_core::common::MidgeResult<()> {
    el.state.sequence = sequence;
    let segment = el.state.wal.open_segment();
    let cf = el.state.get_cf_mut(cf_id).unwrap();
    cf.active_memtable_started_in_segment = segment;
    cf.memtable.put_with_seq(
        format!("row-{sequence}").into_bytes(),
        b"value".to_vec(),
        sequence,
        None,
    )?;
    el.freeze_active_memtable(cf_id)?;
    Ok(())
}

/// One turn of the loop with every completion that is ready.
fn progress_turn(el: &mut EventLoop, worker: &crossbeam::channel::Receiver<RuntimeMsg>) {
    let (_, messages) = crossbeam::channel::unbounded();
    while let Ok(message) = worker.try_recv() {
        el.handle_runtime_msg(message, &messages);
    }
    while let Ok(completion) = el.pipeline.flush_worker_result_rx.try_recv() {
        el.handle_flush_worker_result(completion);
    }
    if let Some(message) = el.routing.pending_msg.take() {
        el.process_restored_one(message, &messages);
    }
    el.run_request_fairness_slot();
}

/// Give the loop real progress for `limit`, or until no immutable is left
/// and no deferred request waits.
fn progress_for(
    el: &mut EventLoop,
    worker: &crossbeam::channel::Receiver<RuntimeMsg>,
    limit: Duration,
) {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        progress_turn(el, worker);
        let flushed = el
            .state
            .column_families
            .values()
            .all(|cf| cf.immutable_flushes.is_empty());
        if flushed
            && el.routing.pending_msg.is_none()
            && el.publication.publication_gate.deferred_messages_is_empty()
        {
            return;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn immutable_count(el: &EventLoop, cf_id: u32) -> usize {
    el.state
        .get_cf(cf_id)
        .map_or(0, |cf| cf.immutable_flushes.len())
}

#[test]
fn should_flush_both_generations_when_no_drop_waits_for_them(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the control for the drop test below.
    let (mut el, worker, family) = cloud_debt(1)?;
    el.state.set_compaction_enabled(false);
    freeze_row_in(&mut el, family, 82)?;
    freeze_row_in(&mut el, family, 83)?;
    el.schedule_next_flush_worker();
    assert!(el.actors.flush_actor.is_inflight());
    freeze_row_in(&mut el, 0, 84)?;

    // Act
    progress_for(&mut el, &worker, HANG_LIMIT);

    // Assert
    assert_eq!(immutable_count(&el, family), 0);
    assert_eq!(immutable_count(&el, 0), 0);
    Ok(())
}

#[test]
fn should_finish_every_flush_when_a_drop_waits_for_a_queued_generation(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: one generation of the family is in flight, a second is queued.
    let (mut el, worker, family) = cloud_debt(1)?;
    el.state.set_compaction_enabled(false);
    freeze_row_in(&mut el, family, 82)?;
    freeze_row_in(&mut el, family, 83)?;
    el.schedule_next_flush_worker();
    assert!(el.actors.flush_actor.is_inflight());
    let request_id = 91_050;
    let response = el
        .routing
        .router
        .register(request_id, "ManifestDropColumnFamily");

    // Act
    el.process_one(
        RuntimeMsg::ManifestDropColumnFamily {
            request_id,
            cf_id: family,
            discard_unflushed: false,
        },
        &crossbeam::channel::never(),
    );
    freeze_row_in(&mut el, 0, 84)?;
    progress_for(&mut el, &worker, HANG_LIMIT);

    // Assert
    let answer = response.try_recv();
    assert_eq!(
        (
            immutable_count(&el, family),
            immutable_count(&el, 0),
            answer.is_ok(),
        ),
        (0, 0, true),
        "queued flushes of the dropped family, queued flushes of the default \
         family, drop answered: {answer:?}; flush failures {}",
        el.state.flush_metrics.failures_total,
    );
    Ok(())
}

#[test]
fn should_finish_the_drop_when_its_only_flush_failed_once(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: one generation, whose single failed attempt is due again.
    let (mut el, worker, family) = cloud_debt(1)?;
    el.state.set_compaction_enabled(false);
    freeze_row_in(&mut el, family, 82)?;
    let flush_id = el.state.get_cf(family).unwrap().immutable_flushes[0].flush_id;
    el.state.mark_immutable_flush_failed(flush_id).unwrap();
    let response = el
        .routing
        .router
        .register(91_051, "ManifestDropColumnFamily");

    // Act
    el.process_one(
        RuntimeMsg::ManifestDropColumnFamily {
            request_id: 91_051,
            cf_id: family,
            discard_unflushed: false,
        },
        &crossbeam::channel::never(),
    );
    progress_for(&mut el, &worker, HANG_LIMIT);

    // Assert
    let answer = response.try_recv();
    assert_eq!(
        (immutable_count(&el, family), answer.is_ok()),
        (0, true),
        "queued flushes, drop answered: {answer:?}"
    );
    Ok(())
}

/// Ask to drop `cf_id` while its pipeline is busy, so that the drop waits.
fn defer_drop(el: &mut EventLoop, request_id: u64, cf_id: u32) {
    el.handle_runtime_msg(
        RuntimeMsg::ManifestDropColumnFamily {
            request_id,
            cf_id,
            discard_unflushed: false,
        },
        &crossbeam::channel::never(),
    );
    assert!(el.publication.publication_gate.has_deferred_drop(cf_id));
}

#[test]
fn should_start_compaction_only_after_the_drop_when_a_drop_waits_for_flushes(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: every family has compaction debt, and compaction has the turn.
    let (mut el, worker, family) = cloud_debt(4)?;
    freeze_row_in(&mut el, family, 82)?;
    freeze_row_in(&mut el, family, 83)?;
    el.schedule_next_flush_worker();
    assert!(el.actors.flush_actor.is_inflight());
    el.state.set_compaction_enabled(true);
    let response = el
        .routing
        .router
        .register(91_052, "ManifestDropColumnFamily");
    defer_drop(&mut el, 91_052, family);

    // Act
    let until = Instant::now() + HANG_LIMIT;
    let mut started_before_the_drop = false;
    loop {
        el.actors.cloud_coordinator.cloud_maintenance.next =
            crate::runtime::event_loop::cloud_maintenance::MaintenanceTask::Compaction;
        progress_turn(&mut el, &worker);
        if !el.publication.publication_gate.has_deferred_drop(family) {
            break;
        }
        started_before_the_drop |= el.compaction_compute_owned();
        assert!(Instant::now() < until, "the drop never got its turn");
        std::thread::sleep(Duration::from_millis(1));
    }
    let l0_files = |el: &EventLoop| {
        let files = el.state.manifest.files.iter();
        files
            .filter(|file| file.cf_id == 0 && file.level == 0)
            .count()
    };
    while l0_files(&el) == 4 {
        progress_turn(&mut el, &worker);
        assert!(Instant::now() < until, "compaction never resumed");
        std::thread::sleep(Duration::from_millis(1));
    }

    // Assert
    let answer = response.try_recv();
    assert!(answer.is_ok(), "{answer:?}");
    assert!(
        !started_before_the_drop,
        "a new compaction started ahead of the waiting drop"
    );
    Ok(())
}

#[test]
fn should_sleep_until_the_flush_is_due_when_a_drop_waits_for_its_retry(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the flush that the drop waits for is due in ten minutes.
    let retry_in = Duration::from_mins(10);
    let (mut el, _worker, family) = cloud_debt(1)?;
    el.state.set_compaction_enabled(false);
    freeze_row_in(&mut el, family, 82)?;
    let flush_id = el.state.get_cf(family).unwrap().immutable_flushes[0].flush_id;
    el.state.mark_immutable_flush_failed(flush_id).unwrap();
    let (_, flush) = el.state.immutable_flush_by_id_mut(flush_id).unwrap();
    flush.retry.defer_for(retry_in);
    defer_drop(&mut el, 91_053, family);

    // Act: finish unrelated first-turn work, then look at the idle loop.
    let until = Instant::now() + HANG_LIMIT;
    while el.has_actionable_work() || el.publication.publication_gate.is_active() {
        el.progress_pass(&crossbeam::channel::never());
        assert!(Instant::now() < until, "the loop spins behind the drop");
        std::thread::sleep(Duration::from_millis(1));
    }
    let sleeps_for = el.flush_retry_timeout(false);
    el.state.make_immutable_flush_retry_due(family);
    let wakes = el.has_actionable_work();

    // Assert
    assert!(
        sleeps_for.is_some_and(|wait| wait <= retry_in),
        "no wake-up for the flush retry: {sleeps_for:?}"
    );
    assert!(wakes, "a due flush must wake the loop");
    Ok(())
}
