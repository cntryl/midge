//! Admission order, conflicts and terminal answers of parked commits, on a
//! loop that the test drives.

use super::super::EventLoop;
use crate::runtime::{ConflictPolicy, RuntimeMsg, RuntimeResponse, TransactionOp};
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::wal::DurabilityPolicy;
use crossbeam::channel::Receiver;
use std::sync::Arc;
use std::time::{Duration, Instant};

const HANG_LIMIT: Duration = Duration::from_secs(30);
const FAMILY: u32 = 0;

fn write(request_id: u64, key: &'static [u8], start_sequence: Option<u64>) -> RuntimeMsg {
    RuntimeMsg::ApplyTransaction {
        request_id,
        ops: vec![TransactionOp::Put {
            cf_id: FAMILY,
            key: bytes::Bytes::from_static(key),
            value: bytes::Bytes::from_static(b"value"),
            ttl_seconds: None,
            insert_only: false,
        }],
        charge: None,
        assertions: Vec::new(),
        durability_policy: Some(DurabilityPolicy::Strict),
        start_sequence,
        conflict_policy: if start_sequence.is_some() {
            ConflictPolicy::AbortOnWriteConflict
        } else {
            ConflictPolicy::LastWriteWins
        },
        response_tx: None,
        caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
    }
}

/// One turn of the loop, as `run` takes it.
fn turn(event_loop: &mut EventLoop) {
    let never = crossbeam::channel::never();
    if let Ok(completion) = event_loop
        .pipeline
        .validation
        .completions_for_test()
        .try_recv()
    {
        event_loop.handle_validation_completion(completion, &never);
    }
    event_loop.run_turn_for_test(&never, &never);
}

fn answer(event_loop: &mut EventLoop, response: &Receiver<RuntimeResponse>) -> RuntimeResponse {
    let started = Instant::now();
    loop {
        if let Ok(response) = response.try_recv() {
            return response;
        }
        assert!(started.elapsed() < HANG_LIMIT, "no answer");
        turn(event_loop);
        std::thread::yield_now();
    }
}

fn submit(event_loop: &mut EventLoop, message: RuntimeMsg) -> Receiver<RuntimeResponse> {
    let request_id = message.request_id().expect("request");
    let response = event_loop.routing.router.register(request_id, "fixture");
    event_loop.routing.router.set_admission_deadline(
        request_id,
        OperationDeadline::from_budget(Duration::from_hours(1)),
    );
    event_loop.handle_runtime_msg(message, &crossbeam::channel::never());
    response
}

/// One published L0 file and room for no more.
fn stalled() -> MidgeResult<EventLoop> {
    let mut event_loop = super::super::tests::create_test_local_event_loop()?;
    let seeded = submit(&mut event_loop, write(100, b"seed", None));
    let applied = answer(&mut event_loop, &seeded);
    assert!(
        matches!(applied, RuntimeResponse::TransactionApplied { .. }),
        "{applied:?}"
    );
    let flushed = event_loop.routing.router.register(101, "FlushMemtable");
    event_loop.handle_runtime_msg(
        RuntimeMsg::FlushMemtable {
            request_id: 101,
            cf_id: FAMILY,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        },
        &crossbeam::channel::never(),
    );
    answer(&mut event_loop, &flushed);
    event_loop.state.limits.l0_compaction_trigger = 0;
    event_loop.state.limits.max_immutable_memtables = 0;
    assert!(event_loop.state.l0_write_slot_unavailable(FAMILY));
    Ok(event_loop)
}

fn make_room(event_loop: &mut EventLoop) {
    event_loop.state.limits.l0_compaction_trigger = 16;
    event_loop.state.limits.max_immutable_memtables = 4;
}

fn applied_at(response: &RuntimeResponse) -> u64 {
    match response {
        RuntimeResponse::TransactionApplied { last_sequence, .. } => *last_sequence,
        other => panic!("not applied: {other:?}"),
    }
}

#[test]
fn should_admit_parked_commits_in_the_order_they_arrived() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = stalled()?;
    let responses = [
        (1, b"a".as_slice()),
        (2, b"b".as_slice()),
        (3, b"c".as_slice()),
    ]
    .map(|(request_id, key)| submit(&mut event_loop, write(request_id, key, None)));
    turn(&mut event_loop);
    assert!(responses.iter().all(Receiver::is_empty), "not parked");

    // Act
    make_room(&mut event_loop);
    let late = submit(&mut event_loop, write(4, b"d", None));
    let sequences = responses.map(|response| applied_at(&answer(&mut event_loop, &response)));
    let late = applied_at(&answer(&mut event_loop, &late));

    // Assert: a commit that found room still goes behind the earlier ones.
    assert!(sequences.is_sorted(), "{sequences:?}");
    assert!(late > sequences[2], "{late} overtook {sequences:?}");
    Ok(())
}

#[test]
fn should_find_a_conflict_when_another_commit_wins_while_it_waits() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = stalled()?;
    let start = event_loop.state.applied_sequence;
    let waiting = submit(&mut event_loop, write(1, b"contested", Some(start)));
    let started = Instant::now();
    while event_loop.pipeline.validation.is_pending() {
        assert!(started.elapsed() < HANG_LIMIT, "the check never ended");
        turn(&mut event_loop);
    }
    assert!(waiting.is_empty(), "not parked");

    // Act: a commit without a timeout does not wait behind it.
    make_room(&mut event_loop);
    let winner = event_loop.routing.router.register(2, "fixture");
    event_loop.handle_runtime_msg(write(2, b"contested", None), &crossbeam::channel::never());
    applied_at(&answer(&mut event_loop, &winner));
    let loser = answer(&mut event_loop, &waiting);

    // Assert
    assert!(
        matches!(
            loser,
            RuntimeResponse::Error {
                error: MidgeError::WriteConflict(_),
                ..
            }
        ),
        "{loser:?}"
    );
    Ok(())
}

#[test]
fn should_not_wake_the_event_loop_repeatedly_when_commits_are_parked() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = stalled()?;
    let responses = [(1, b"a".as_slice()), (2, b"b".as_slice())]
        .map(|(request_id, key)| submit(&mut event_loop, write(request_id, key, None)));

    // Act
    for _ in 0..4 {
        turn(&mut event_loop);
    }
    let actionable = event_loop.has_actionable_work();
    let sleep = event_loop.idle_progress_timeout();

    // Assert: the loop sleeps, and wakes by itself to watch the deadlines.
    assert!(responses.iter().all(Receiver::is_empty), "not parked");
    assert!(!actionable);
    assert!(
        sleep.is_some_and(|sleep| sleep > Duration::ZERO && sleep <= Duration::from_secs(1)),
        "{sleep:?}"
    );
    Ok(())
}

#[test]
fn should_answer_every_parked_commit_when_the_writer_is_fenced() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = stalled()?;
    let responses = [(1, b"a".as_slice()), (2, b"b".as_slice())]
        .map(|(request_id, key)| submit(&mut event_loop, write(request_id, key, None)));
    assert!(responses.iter().all(Receiver::is_empty), "not parked");

    // Act
    event_loop.authority.fencing.lease_healthy =
        Some(Arc::new(std::sync::atomic::AtomicBool::new(false)));
    event_loop.wake_write_stall_waiters();

    // Assert
    for response in responses {
        let response = response.try_recv();
        assert!(
            matches!(
                response,
                Ok(RuntimeResponse::Error {
                    error: MidgeError::Fenced(_),
                    ..
                })
            ),
            "{response:?}"
        );
    }
    Ok(())
}
