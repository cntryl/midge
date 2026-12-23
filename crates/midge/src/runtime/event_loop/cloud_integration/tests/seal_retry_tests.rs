//! A cloud WAL seal that cannot run now must not keep the event loop busy.

use super::*;

/// Turn the idle loop for `window` and count its turns. No message arrives.
/// A loop that would sleep past the end of the window has no more turns in it.
fn count_idle_loop_turns(el: &mut EventLoop, window: Duration) -> usize {
    let (_requests, msg_rx) = crossbeam::channel::unbounded::<RuntimeMsg>();
    let (_workers, worker_rx) = crossbeam::channel::unbounded::<RuntimeMsg>();
    let until = Instant::now() + window;
    let mut turns = 0;
    while Instant::now() < until {
        turns += 1;
        el.progress_wal_pipeline();
        if el.run_actionable_pass(&msg_rx, 64).is_some() {
            continue;
        }
        let left = until.saturating_duration_since(Instant::now());
        if el.idle_progress_timeout().is_none_or(|wait| wait >= left) {
            break;
        }
        let _ = el.wait_for_runtime_event(&msg_rx, &worker_rx);
    }
    turns
}

/// A loop whose first segment waits out its upload retry delay, and whose open
/// segment holds a later record that is due for a seal if `unsealed`.
fn loop_with_upload_in_retry_delay(
    unsealed: bool,
) -> cntryl_midge_core::common::MidgeResult<EventLoop> {
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.actors.cloud_coordinator.cloud_wal =
        super::super::super::coordination::CloudWalUploadTracker::with_retry_policy(
            std::collections::BTreeMap::new(),
            crate::runtime::RuntimeRetryPolicy::default(),
        );
    append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = el.seal_cloud_wal_without_enqueue_for_test()?;
    if unsealed {
        append_cloud_async_put(&mut el)?;
    }
    std::thread::sleep(Duration::from_millis(550));
    // The readback finds no object, so the segment waits for a fresh upload.
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });
    let settle = Instant::now() + Duration::from_secs(5);
    while el.actors.cloud_coordinator.cloud_wal.backlog().is_empty() {
        assert!(Instant::now() < settle, "the failed readback is requeued");
        el.reap_cloud_publication();
        std::thread::sleep(Duration::from_millis(1));
    }
    Ok(el)
}

#[test]
fn should_sleep_when_a_fenced_wal_still_holds_unsealed_cloud_records(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: loops fenced for good. The control has no unsealed records.
    // One of the others was already waiting to repeat a failed seal.
    let fenced_loop =
        |unsealed: bool, seal_failed: bool| -> cntryl_midge_core::common::MidgeResult<EventLoop> {
            let mut el = create_test_cloud_event_loop(
                cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
            )?;
            if unsealed {
                append_cloud_async_put(&mut el)?;
            }
            if seal_failed {
                el.pipeline.durability.mark_cloud_seal_retry_needed();
                el.pipeline.durability.defer_cloud_seal_retry();
            }
            el.fence_wal_transition(
                &cntryl_midge_core::common::MidgeError::Corruption("uploaded WAL differs".into()),
                None,
            );
            std::thread::sleep(Duration::from_millis(550));
            Ok(el)
        };
    let mut without_records = fenced_loop(false, false)?;
    let mut with_records = fenced_loop(true, false)?;
    let mut after_failed_seal = fenced_loop(true, true)?;

    // Act
    let window = Duration::from_millis(300);
    let control = count_idle_loop_turns(&mut without_records, window);
    let turns = count_idle_loop_turns(&mut with_records, window);
    let turns_after_failed_seal = count_idle_loop_turns(&mut after_failed_seal, window);

    // Assert
    assert!(
        turns <= control + 5 && turns_after_failed_seal <= control + 5,
        "a fenced loop turned {turns} times in 300 ms, and {turns_after_failed_seal} times \
         after a failed seal; without unsealed records {control}"
    );
    Ok(())
}

#[test]
fn should_sleep_when_unsealed_records_wait_behind_a_segment_in_its_upload_retry_delay(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: production retry delays.
    let mut without_records = loop_with_upload_in_retry_delay(false)?;
    let control = count_idle_loop_turns(&mut without_records, Duration::from_millis(300));
    let mut with_records = loop_with_upload_in_retry_delay(true)?;

    // Act
    let turns = count_idle_loop_turns(&mut with_records, Duration::from_millis(300));

    // Assert
    assert!(
        !with_records
            .actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .is_empty(),
        "the retry delay has not passed"
    );
    assert!(
        turns <= control + 5,
        "the loop turned {turns} times in 300 ms while the upload retry was not due; \
         without unsealed records {control}"
    );
    Ok(())
}

#[test]
fn should_seal_at_once_when_the_older_segment_leaves_the_upload_backlog(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the seal is due but waits for the older segment.
    let mut el = loop_with_upload_in_retry_delay(true)?;
    let open_segment = el.state.wal.open_segment();
    el.maybe_flush_cloud_async_wal();
    let waited = !el.wal_group_in_flight();
    let (older, _) = el
        .actors
        .cloud_coordinator
        .cloud_wal
        .backlog()
        .first()
        .expect("the older segment is queued");

    // Act: the upload queue takes the older segment.
    el.actors.cloud_coordinator.cloud_wal.admitted_upload(older);
    let wait = el.idle_progress_timeout();
    el.maybe_flush_cloud_async_wal();

    // Assert
    assert!(waited, "no seal starts while an older segment is queued");
    assert_eq!(wait, Some(Duration::ZERO), "the waiting seal is due now");
    assert!(el.wal_group_in_flight(), "the seal starts without a delay");
    while el.wal_group_in_flight() {
        el.progress_cloud_seal();
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(el.state.wal.open_segment() > open_segment);
    Ok(())
}

/// A loop with one unsealed record and a retry clock that stands still.
fn loop_with_unsealed_record() -> cntryl_midge_core::common::MidgeResult<(EventLoop, Arc<HandClock>)>
{
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let clock = Arc::new(HandClock(Mutex::new(Instant::now())));
    el.pipeline
        .durability
        .set_cloud_seal_retry_clock(clock.clone());
    append_cloud_async_put(&mut el)?;
    // Name reservations also ask for authority. Finish them first.
    el.prefetch_flush_sst_names_if_due();
    Ok((el, clock))
}

/// Start a background seal and run it to its end.
fn run_started_seal(el: &mut EventLoop) -> cntryl_midge_core::common::MidgeResult<()> {
    let deadline = el.event_loop_cloud_deadline();
    assert!(el.start_cloud_seal_within(&deadline)?, "the seal starts");
    let settle = Instant::now() + Duration::from_secs(30);
    while el.pipeline.pending_cloud_seal.is_some() {
        assert!(Instant::now() < settle, "the seal ends");
        el.progress_cloud_seal();
        std::thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

/// The segment is still open and the next seal waits for the retry delay.
fn assert_seal_waits_for_its_retry_delay(el: &mut EventLoop, clock: &HandClock) {
    assert!(!el.pipeline.wal_transition.is_fenced());
    assert!(el.state.wal.pending_writes > 0, "the segment is unsealed");
    assert!(
        !el.pipeline.durability.cloud_seal_retry_due(),
        "a seal that failed after its start is due again without a delay"
    );
    el.maybe_flush_cloud_async_wal();
    assert!(
        el.pipeline.pending_cloud_seal.is_none(),
        "no second seal starts before the retry delay is over"
    );
    *clock.0.lock().expect("clock lock") += el.pipeline.durability.cloud_seal_retry_delay();
    assert!(
        el.pipeline.durability.cloud_seal_retry_due(),
        "the seal is due after its retry delay"
    );
}

#[test]
fn should_wait_for_the_retry_delay_when_a_started_cloud_seal_loses_its_authority_check(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the check before the prefix sync passes, the one after it fails.
    let (mut el, clock) = loop_with_unsealed_record()?;
    let leader_store = Arc::new(FailAfterFirstLeaderStore::new(
        Duration::ZERO,
        "writer-1",
        1,
    ));
    el.authority.fencing.leader_store =
        Some(Arc::clone(&leader_store) as Arc<dyn cntryl_midge_durability::lease::LeaderStore>);
    el.authority.fencing.leader_holder_id = Some("writer-1".to_string());

    // Act
    run_started_seal(&mut el)?;

    // Assert
    assert_eq!(leader_store.reads(), 2, "the second check failed the seal");
    assert_seal_waits_for_its_retry_delay(&mut el, &clock);
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_wait_for_the_retry_delay_when_a_started_cloud_seal_fails_at_its_flush_boundary(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let (mut el, clock) = loop_with_unsealed_record()?;
    fail::cfg(
        "midge::cloud::inject_fail_after_wal_flush_before_rotate",
        "return",
    )
    .expect("fail the flush boundary");

    // Act
    run_started_seal(&mut el)?;
    scenario.teardown();

    // Assert
    assert_seal_waits_for_its_retry_delay(&mut el, &clock);
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_wait_for_the_retry_delay_when_a_started_cloud_seal_cannot_create_its_next_segment(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the prefix sync works, creating the next segment does not.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let (mut el, clock) = loop_with_unsealed_record()?;
    let open_segment = el.state.wal.open_segment();
    fail::cfg("midge::wal::inject_fail_before_segment_create", "return")
        .expect("fail segment creation");

    // Act
    run_started_seal(&mut el)?;
    scenario.teardown();

    // Assert: nothing is lost, and the retry seals the same segment.
    assert_seal_waits_for_its_retry_delay(&mut el, &clock);
    run_started_seal(&mut el)?;
    assert!(el.state.wal.open_segment() > open_segment);
    assert_eq!(el.state.wal.pending_writes, 0);
    Ok(())
}
