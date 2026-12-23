//! A file belongs to its flush until the flush settles.

use super::tests::{event_loop_with_publish_result_pending, recv_flush_result};
use super::{EventLoop, FlushWorkerResult, ImmutableFlushPhase};
use crate::runtime::event_loop::compaction::CompactionCoordinator;
use crate::runtime::{RuntimeMsg, RuntimeResponse};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use std::time::{Duration, Instant};

/// Commits one flush to the manifest, then fails the copy of the metadata to
/// the store. The flush keeps its place in the queue and must run again.
fn committed_flush_awaiting_retry(directory: &tempfile::TempDir) -> MidgeResult<EventLoop> {
    let (mut event_loop, _hybrid, flush_id, publish, _response) =
        event_loop_with_publish_result_pending(directory)?;
    event_loop.handle_flush_worker_result(publish);
    fail_metadata_copy(&mut event_loop);
    let (_, flush) = event_loop.state.immutable_flush_by_id(flush_id).unwrap();
    assert_eq!(flush.phase, ImmutableFlushPhase::RetryPending);
    assert_eq!(levels(&event_loop), [0]);
    Ok(event_loop)
}

fn fail_metadata_copy(event_loop: &mut EventLoop) {
    let FlushWorkerResult::Mirror(mut mirror) = recv_flush_result(event_loop) else {
        panic!("a committed flush copies the metadata next");
    };
    mirror.result = Err(MidgeError::Timeout("the store did not answer".into()));
    event_loop.handle_flush_worker_result(FlushWorkerResult::Mirror(mirror));
    // Only `retry_flush` runs the retry, however slow the machine is.
    let family = event_loop.state.get_cf_mut(0).unwrap();
    for flush in &mut family.immutable_flushes {
        flush.retry.defer_for(Duration::from_hours(1));
    }
}

fn retry_flush(event_loop: &mut EventLoop) {
    event_loop.state.make_immutable_flush_retry_due(0);
    event_loop.schedule_next_flush_worker();
    event_loop.drain_inline_flush_worker();
}

/// Runs `compact_all` to its answer.
fn compact_all(event_loop: &mut EventLoop) -> RuntimeResponse {
    let request_id = 93_100;
    let response = event_loop.routing.router.register(request_id, "CompactAll");
    let (completed_tx, completed_rx) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(completed_tx);
    event_loop.process_one(
        RuntimeMsg::CompactAll { request_id },
        &crossbeam::channel::never(),
    );
    let hang_limit = Instant::now() + Duration::from_mins(2);
    loop {
        if let Ok(answer) = response.try_recv() {
            return answer;
        }
        assert!(Instant::now() < hang_limit, "compact_all was not answered");
        if let Ok(completion) = completed_rx.recv_timeout(Duration::from_millis(1)) {
            event_loop.process_one(completion, &crossbeam::channel::never());
        }
        // The completion is ignored while its worker thread still exits, so
        // look again on every turn, as the engine's loop does.
        event_loop.reap_compaction_compute_results();
        CompactionCoordinator::drain_publish_results(event_loop);
    }
}

fn write_and_freeze(event_loop: &mut EventLoop, key: &[u8], sequence: u64) -> MidgeResult<()> {
    let family = event_loop.state.get_cf(0).unwrap();
    family
        .memtable
        .put_with_seq(key.to_vec(), b"value".to_vec(), sequence, None)?;
    event_loop.state.sequence = sequence;
    event_loop.state.applied_sequence = sequence;
    event_loop.freeze_active_memtable(0)?.expect("frozen");
    Ok(())
}

fn levels(event_loop: &EventLoop) -> Vec<u32> {
    let files = event_loop.state.manifest.files.iter();
    files.map(|file| file.level).collect()
}

fn is_settled(event_loop: &EventLoop) -> bool {
    let family = event_loop.state.get_cf(0).unwrap();
    family.immutable_flushes.is_empty()
}

#[test]
fn should_settle_a_committed_flush_when_compaction_runs_before_its_retry() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut event_loop = committed_flush_awaiting_retry(&directory)?;

    // Act
    let before_retry = compact_all(&mut event_loop);
    let levels_before_retry = levels(&event_loop);
    retry_flush(&mut event_loop);
    let settled = is_settled(&event_loop);
    let after_retry = compact_all(&mut event_loop);

    // Assert: compaction left the file to its flush, then took it.
    assert!(matches!(before_retry, RuntimeResponse::Ok { .. }));
    assert_eq!(levels_before_retry, [0]);
    assert!(settled, "the flush must settle at its first retry");
    assert!(matches!(after_retry, RuntimeResponse::Ok { .. }));
    assert_eq!(levels(&event_loop), [1]);
    Ok(())
}

#[test]
fn should_compact_older_files_when_the_newest_flush_is_not_settled() -> MidgeResult<()> {
    // Arrange: one settled file, then a newer one whose flush must retry.
    let directory = tempfile::tempdir()?;
    let mut event_loop = committed_flush_awaiting_retry(&directory)?;
    retry_flush(&mut event_loop);
    assert!(is_settled(&event_loop));
    write_and_freeze(&mut event_loop, b"newer", 2)?;
    event_loop.schedule_next_flush_worker();
    for _ in 0..2 {
        let result = recv_flush_result(&event_loop);
        event_loop.handle_flush_worker_result(result);
    }
    fail_metadata_copy(&mut event_loop);
    assert_eq!(levels(&event_loop), [0, 0]);

    // Act
    let response = compact_all(&mut event_loop);
    let mut levels_before_retry = levels(&event_loop);
    retry_flush(&mut event_loop);

    // Assert
    assert!(matches!(response, RuntimeResponse::Ok { .. }));
    levels_before_retry.sort_unstable();
    assert_eq!(levels_before_retry, [0, 1]);
    assert!(is_settled(&event_loop));
    Ok(())
}
