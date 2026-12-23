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
