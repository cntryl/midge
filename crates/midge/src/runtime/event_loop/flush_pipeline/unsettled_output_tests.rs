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
    while event_loop.actors.flush_actor.is_inflight() {
        let result = recv_flush_result(event_loop);
        event_loop.handle_flush_worker_result(result);
    }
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

fn cloud_publish_result_pending() -> MidgeResult<(
    EventLoop,
    u64,
    FlushWorkerResult,
    crossbeam::channel::Receiver<RuntimeResponse>,
)> {
    let mut event_loop = crate::runtime::event_loop::tests::create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let remote_reads = std::sync::Arc::new(cntryl_midge_storage::remote_sst::RemoteSstFs::new(
        std::sync::Arc::clone(&event_loop.state.fs),
        event_loop
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .unwrap()
            .remote_sst_backend(),
        Duration::from_secs(5),
    ));
    event_loop.authority.read_resources = Some(std::sync::Arc::new(
        crate::runtime::read_resources::ReadResources::new(
            remote_reads,
            std::path::PathBuf::from(cntryl_midge_table::sst::fs::SST_DIR),
            1024 * 1024,
            cntryl_midge_table::sst::cache::CachePolicyType::Lru,
        ),
    ));
    event_loop.prefetch_flush_sst_names_if_due();
    event_loop.pipeline.inline_flush_worker = false;
    event_loop.state.sequence = 1;
    event_loop
        .state
        .get_cf(0)
        .expect("family")
        .memtable
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)?;
    let flush_id = event_loop.freeze_active_memtable(0)?.expect("frozen");
    let response = event_loop.routing.router.register(77_1399, "FlushMemtable");
    event_loop.publication.flush_barrier_waiters.insert(
        0,
        vec![crate::runtime::event_loop::flush::FlushBarrierWaiter {
            request_id: 77_1399,
            frontier: 1,
        }],
    );
    event_loop.schedule_next_flush_worker();
    let build = recv_flush_result(&event_loop);
    assert!(matches!(build, FlushWorkerResult::Build(_)));
    event_loop.handle_flush_worker_result(build);
    let publish = recv_flush_result(&event_loop);
    assert!(matches!(publish, FlushWorkerResult::Publish(_)));
    Ok((event_loop, flush_id, publish, response))
}

#[test]
fn should_publish_flush_metadata_while_foreground_memory_holds_the_root_ancestor() -> MidgeResult<()>
{
    // Arrange: accepted immutable bytes leave the foreground ancestor full,
    // but the engine reserves a separate root-level flush allowance.
    let (mut event_loop, flush_id, publish, response) = cloud_publish_result_pending()?;
    let config = tempfile::tempdir()?;
    let options = crate::OpenOptions::cloud_simulated(config.path().join("cache"), "shared", "")
        .memory_budget(crate::MemoryBudget::Bytes(32 * 1024 * 1024))
        .build()?;
    let memory = crate::runtime::memory::EngineMemory::new(&options);
    let held = memory
        .foreground
        .reserve(memory.foreground.limit(), "retained immutable memtables")?;
    event_loop.publication.metadata_publication_lock = event_loop
        .publication
        .metadata_publication_lock
        .with_phase_memory(memory.compaction.clone());
    event_loop.state.memory = Some(memory);

    // Act
    event_loop.handle_flush_worker_result(publish);

    // Assert: flush metadata admission does not wait on the foreground pool
    // that its own immutable data keeps occupied.
    assert!(
        event_loop.pipeline.pending_flush_mirrors.is_empty(),
        "flush metadata capture was parked behind foreground memory"
    );
    while event_loop.actors.flush_actor.is_inflight() {
        let result = recv_flush_result(&event_loop);
        event_loop.handle_flush_worker_result(result);
    }
    assert!(event_loop.state.immutable_flush_by_id(flush_id).is_none());
    assert!(matches!(
        response.try_recv(),
        Ok(crate::runtime::RuntimeResponse::Ok { .. })
    ));
    drop(held);
    Ok(())
}

#[test]
fn should_not_rewrite_committed_flush_metadata_when_capture_cannot_fit() -> MidgeResult<()> {
    // Arrange: the physical output and local manifest commit succeed, but the
    // first metadata copy cannot admit its capture workspace.
    let (mut event_loop, flush_id, publish, response) = cloud_publish_result_pending()?;
    let small =
        cntryl_midge_core::common::resource_budget::ResourceBudget::new(1).with_contention_errors();
    event_loop.publication.metadata_publication_lock = event_loop
        .publication
        .metadata_publication_lock
        .with_phase_memory(small);

    event_loop.handle_flush_worker_result(publish);
    let first = response.try_recv();
    let remaining = event_loop
        .state
        .immutable_flush_by_id(flush_id)
        .map(|(_, flush)| (flush.phase, flush.failures));
    assert!(
        matches!(
            first,
            Ok(crate::runtime::RuntimeResponse::Error {
                error: crate::MidgeError::ResourceLimit(_),
                ..
            })
        ),
        "unexpected first response: {first:?}, pending={}, phase={:?}, failures={:?}",
        event_loop.pipeline.pending_flush_mirrors.len(),
        remaining.map(|(phase, _)| phase),
        remaining.map(|(_, failures)| failures)
    );
    let intent_path = event_loop
        .state
        .db_path
        .join(cntryl_midge_durability::metadata::files::INTENT_LOG);
    let intent_bytes = std::fs::read(&intent_path)?;
    let manifest = event_loop.state.manifest.clone();
    let publishes = event_loop.state.flush_metrics.publish_count;
    let (_, flush) = event_loop.state.immutable_flush_by_id(flush_id).unwrap();
    assert!(flush.built.is_some());
    assert!(event_loop
        .state
        .manifest_has_file(flush.sst_name.as_ref().unwrap()));

    // Act: repeated post-commit admission failures must retry the metadata
    // copy, not rebuild or recommit the same flush.
    for _ in 0..3 {
        retry_flush(&mut event_loop);
    }

    // Assert: the durable bodies and publication count are retry-stable.
    assert_eq!(std::fs::read(&intent_path)?, intent_bytes);
    assert_eq!(event_loop.state.manifest.files.len(), manifest.files.len());
    assert!(event_loop
        .state
        .manifest
        .files
        .iter()
        .zip(&manifest.files)
        .all(|(actual, expected)| actual.same_identity(expected)));
    assert_eq!(
        event_loop.state.manifest.next_sst_seqs,
        manifest.next_sst_seqs
    );
    assert_eq!(
        event_loop.state.manifest.flush_frontiers(),
        manifest.flush_frontiers()
    );
    assert_eq!(event_loop.state.flush_metrics.publish_count, publishes);

    // Act: give the same captured operation enough memory.
    let admitted =
        cntryl_midge_core::common::resource_budget::ResourceBudget::new(64 * 1024 * 1024);
    event_loop.publication.metadata_publication_lock = event_loop
        .publication
        .metadata_publication_lock
        .with_phase_memory(admitted);
    event_loop.state.fence_metadata_until_reloaded();
    retry_flush(&mut event_loop);

    // Assert: the exact output settles without another physical publication.
    assert!(is_settled(&event_loop));
    assert_eq!(event_loop.state.flush_metrics.publish_count, publishes);
    let snapshot = event_loop.create_read_snapshot(0).expect("read snapshot");
    assert_eq!(
        snapshot.get(b"key", 1)?.as_deref(),
        Some(b"value".as_slice())
    );
    let name = event_loop.state.manifest.files[0].name.clone();
    let db_path = event_loop.state.db_path.clone();
    drop(event_loop);
    let reopened = crate::runtime::RuntimeState::try_new(
        &db_path,
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )?;
    assert!(reopened.manifest_has_file(&name));
    assert!(reopened.intent_log.is_empty());
    Ok(())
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
