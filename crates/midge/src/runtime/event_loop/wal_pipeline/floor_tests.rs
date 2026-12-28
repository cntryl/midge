//! The selected WAL boundary must match every completed strict sync.

use super::tests::{settle, write};
use super::*;
use crate::runtime::TestRuntimeMsg;
fn commit_strict(event_loop: &mut EventLoop, request_id: u64, key: &'static [u8]) -> u64 {
    let response = event_loop
        .routing
        .router
        .register(request_id, "strict commit");
    event_loop.process_one(
        write(request_id, &[key], true),
        &crossbeam::channel::never(),
    );
    match settle(event_loop, &response) {
        RuntimeResponse::TransactionApplied { last_sequence, .. } => last_sequence,
        response => panic!("strict commit failed: {response:?}"),
    }
}

fn recorded_floor(event_loop: &EventLoop) -> Option<u64> {
    event_loop
        .state
        .wal
        .history
        .ledger()
        .open_member()
        .durable_bytes
}

fn open_segment_len(event_loop: &EventLoop) -> MidgeResult<u64> {
    let path = cntryl_midge_durability::wal::segment_key(event_loop.state.wal.open_segment());
    Ok(event_loop
        .state
        .fs
        .metadata(&path)
        .map_err(cntryl_midge_core::io::FsError::into_midge)?
        .len)
}

fn ledger_file_syncs(event_loop: &EventLoop) -> u64 {
    event_loop
        .state
        .wal
        .history
        .ledger_sync_counts()
        .file_completed
}

#[test]
fn should_record_independent_exact_ends_when_rotating_between_strict_commits() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = super::super::tests::create_test_local_event_loop()?;
    event_loop.pipeline.inline_flush_worker = false;
    commit_strict(&mut event_loop, 95_300, b"warmup");
    commit_strict(&mut event_loop, 95_301, b"before-rotation");
    let old_segment = event_loop.state.wal.open_segment();
    let old_len = open_segment_len(&event_loop)?;
    assert_eq!(recorded_floor(&event_loop), Some(old_len));
    let rotate = event_loop.routing.router.register(95_302, "rotate");

    // Act
    event_loop.process_one(
        RuntimeMsg::Test(TestRuntimeMsg::WalRotate { request_id: 95_302 }),
        &crossbeam::channel::never(),
    );
    assert!(matches!(
        settle(&mut event_loop, &rotate),
        RuntimeResponse::Ok { .. }
    ));
    commit_strict(&mut event_loop, 95_303, b"after-rotation");

    // Assert: each segment carries only its own completed boundary.
    let ledger = event_loop.state.wal.history.ledger();
    let sealed = ledger
        .member_facts()
        .find(|member| member.id() == old_segment)
        .and_then(|member| member.sealed.as_ref())
        .expect("the rotated segment is sealed");
    assert_eq!(sealed.data_len, old_len);
    let new_segment = event_loop.state.wal.open_segment();
    assert!(new_segment > old_segment);
    assert_eq!(
        recorded_floor(&event_loop),
        Some(open_segment_len(&event_loop)?)
    );
    Ok(())
}

#[test]
fn should_not_write_ledger_when_storage_verification_barrier_begins_with_exact_floor(
) -> MidgeResult<()> {
    // Arrange: the default configuration records every strict sync exactly.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = super::super::tests::create_test_local_event_loop()?;
    event_loop.pipeline.inline_flush_worker = false;
    commit_strict(&mut event_loop, 96_100, b"warmup");
    commit_strict(&mut event_loop, 96_101, b"exact");
    let ledger_syncs = ledger_file_syncs(&event_loop);
    let begin = event_loop
        .routing
        .router
        .register(96_102, "begin verification");

    // Act
    event_loop.process_one(
        RuntimeMsg::BeginStorageVerification { request_id: 96_102 },
        &crossbeam::channel::never(),
    );
    settle(&mut event_loop, &begin);

    // Assert: verification cannot advance a WAL proof.
    assert_eq!(ledger_file_syncs(&event_loop), ledger_syncs);
    Ok(())
}
