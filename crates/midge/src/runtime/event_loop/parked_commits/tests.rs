//! Admission order, conflicts and terminal answers of parked commits, on a
//! loop that the test drives.

use super::super::EventLoop;
use crate::runtime::tests::HeldSync;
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

struct NoObserver;

impl crate::runtime::CommitObserver for NoObserver {
    fn applied(&self) {}
    fn answered(&mut self, _: &RuntimeResponse) {}
    fn abandoned(&mut self) {}
}

fn mark_submitted(event_loop: &EventLoop, request_id: u64) {
    let router = &event_loop.routing.router;
    router.set_commit(
        request_id,
        crate::runtime::PendingCommit::new(
            crate::runtime::Confirmation::AtApplication,
            router.submitted_slot(),
            Box::new(NoObserver),
        ),
    );
}

fn submit_with_handle(
    event_loop: &mut EventLoop,
    message: RuntimeMsg,
    admission: Option<Duration>,
) -> Receiver<RuntimeResponse> {
    let request_id = message.request_id().expect("request");
    let router = &event_loop.routing.router;
    let response = router.register(request_id, "fixture");
    if let Some(budget) = admission {
        router.set_admission_deadline(request_id, OperationDeadline::from_budget(budget));
    }
    mark_submitted(event_loop, request_id);
    event_loop.handle_runtime_msg(message, &crossbeam::channel::never());
    response
}

#[test]
fn should_keep_submission_order_when_the_earlier_commit_waits_for_room() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = stalled()?;
    let hour = Some(Duration::from_hours(1));
    let first = submit_with_handle(&mut event_loop, write(1, b"k", None), hour);
    assert!(first.is_empty(), "not parked");

    // Act: room appears just before the next one, which does not ask to wait.
    make_room(&mut event_loop);
    let second = submit_with_handle(&mut event_loop, write(2, b"k", None), None);
    let second = applied_at(&answer(&mut event_loop, &second));
    let first = applied_at(&answer(&mut event_loop, &first));

    // Assert
    assert!(first < second, "first={first} second={second}");
    Ok(())
}

#[test]
fn should_keep_submission_order_when_the_earlier_commit_met_a_full_queue() -> MidgeResult<()> {
    // Arrange: refused before its turn in the order was ever looked at.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = super::super::tests::create_test_local_event_loop()?;
    let router = &event_loop.routing.router;
    let first = router.register(1, "fixture");
    router.set_admission_deadline(1, OperationDeadline::from_budget(Duration::from_hours(1)));
    mark_submitted(&event_loop, 1);
    let full = MidgeError::write_stall(
        cntryl_midge_core::common::WriteStallReason::QueueFull,
        "fixture".into(),
    );
    event_loop.park_or_refuse(write(1, b"k", None), full);
    assert!(first.is_empty(), "not parked");

    // Act
    let second = submit_with_handle(&mut event_loop, write(2, b"k", None), None);
    let second = applied_at(&answer(&mut event_loop, &second));
    let first = applied_at(&answer(&mut event_loop, &first));

    // Assert
    assert!(first < second, "first={first} second={second}");
    Ok(())
}

#[test]
fn should_answer_at_its_own_deadline_when_an_earlier_submission_waits_longer() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = stalled()?;
    let hour = Some(Duration::from_hours(1));
    let first = submit_with_handle(&mut event_loop, write(1, b"k", None), hour);

    // Act
    let brief = Some(Duration::from_millis(50));
    let second = submit_with_handle(&mut event_loop, write(2, b"k", None), brief);
    let second = answer(&mut event_loop, &second);

    // Assert
    assert!(
        matches!(
            &second,
            RuntimeResponse::Error {
                error: MidgeError::WriteStall(_),
                ..
            }
        ),
        "{second:?}"
    );
    assert!(first.is_empty(), "the earlier commit still waits");
    Ok(())
}

#[test]
fn should_start_a_plain_confirmation_when_submitted_ones_use_every_slot() -> MidgeResult<()> {
    // Arrange
    let mut event_loop = super::super::tests::create_test_local_event_loop()?;
    let mut responses = Vec::new();
    for request_id in 1..=100 {
        let router = &event_loop.routing.router;
        responses.push(router.register(request_id, "fixture"));
        if request_id < 100 {
            mark_submitted(&event_loop, request_id);
        }
        event_loop.push_confirmation(RuntimeMsg::WalSync { request_id });
    }

    // Act
    let started = std::iter::from_fn(|| event_loop.next_due_confirmation())
        .filter_map(|message| message.request_id())
        .collect::<Vec<_>>();

    // Assert
    assert!(started.len() < responses.len(), "the limit was not reached");
    assert!(started.contains(&100), "{started:?}");
    Ok(())
}

#[test]
fn should_not_park_a_confirmation_when_the_ordered_queue_is_full() -> MidgeResult<()> {
    // Arrange: the sync of an applied commit that had asked to wait for room.
    let mut event_loop = super::super::tests::create_test_local_event_loop()?;
    let router = &event_loop.routing.router;
    let response = router.register(1, "fixture");
    router.set_admission_deadline(1, OperationDeadline::from_budget(Duration::from_hours(1)));
    let full = MidgeError::write_stall(
        cntryl_midge_core::common::WriteStallReason::QueueFull,
        "fixture".into(),
    );

    // Act
    event_loop.park_or_refuse(RuntimeMsg::WalSync { request_id: 1 }, full);

    // Assert
    assert!(event_loop.parked.is_empty(), "every family waits behind it");
    assert!(matches!(
        response.try_recv(),
        Ok(RuntimeResponse::Error { .. })
    ));
    Ok(())
}

#[test]
fn should_keep_the_loop_awake_when_a_refusal_gives_the_next_submission_its_turn() -> MidgeResult<()>
{
    // Arrange: an idle loop with one submission behind another.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = stalled()?;
    let hour = Some(Duration::from_hours(1));
    let first = submit_with_handle(&mut event_loop, write(1, b"k", None), hour);
    let second = submit_with_handle(&mut event_loop, write(2, b"k", None), None);
    for _ in 0..4 {
        turn(&mut event_loop);
    }
    assert!(first.is_empty() && second.is_empty(), "not waiting");
    assert!(!event_loop.has_actionable_work());

    // Act
    let error = MidgeError::Timeout("fixture".into());
    event_loop.respond(
        1,
        RuntimeResponse::Error {
            request_id: 1,
            error,
        },
    );
    event_loop.release_submission_turns();

    // Assert
    assert!(event_loop.has_actionable_work(), "nothing wakes the loop");
    answer(&mut event_loop, &second);
    Ok(())
}

#[test]
fn should_answer_at_its_own_deadline_when_the_earlier_submission_parks_later() -> MidgeResult<()> {
    // Arrange: the earlier one is still being checked when the next arrives.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = stalled()?;
    let start = event_loop.state.applied_sequence;
    let hour = Some(Duration::from_hours(1));
    let first = submit_with_handle(&mut event_loop, write(1, b"k", Some(start)), hour);
    assert!(event_loop.parked.is_empty(), "parked too early");

    // Act
    let brief = Some(Duration::from_millis(50));
    let second = submit_with_handle(&mut event_loop, write(2, b"k", None), brief);
    let second = answer(&mut event_loop, &second);

    // Assert
    assert!(
        matches!(
            &second,
            RuntimeResponse::Error {
                error: MidgeError::WriteStall(_),
                ..
            }
        ),
        "{second:?}"
    );
    assert!(first.is_empty(), "the earlier commit still waits");
    Ok(())
}

#[test]
fn should_answer_at_its_own_deadline_when_an_untimed_submission_is_in_between() -> MidgeResult<()> {
    // Arrange: the one in between names no family, so it waits for the first
    // and holds back the third, which shares nothing with the first.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = stalled()?;
    let hour = Some(Duration::from_hours(1));
    let first = submit_with_handle(&mut event_loop, write(1, b"k", None), hour);
    let mut empty = write(2, b"k", None);
    let mut other = write(3, b"k", None);
    if let RuntimeMsg::ApplyTransaction { ops, .. } = &mut empty {
        ops.clear();
    }
    if let RuntimeMsg::ApplyTransaction { ops, .. } = &mut other {
        if let TransactionOp::Put { cf_id, .. } = &mut ops[0] {
            *cf_id = FAMILY + 1;
        }
    }
    let between = submit_with_handle(&mut event_loop, empty, None);

    // Act
    let brief = Some(Duration::from_millis(50));
    let third = submit_with_handle(&mut event_loop, other, brief);
    let third = answer(&mut event_loop, &third);

    // Assert
    assert!(
        matches!(
            &third,
            RuntimeResponse::Error {
                error: MidgeError::WriteStall(_),
                ..
            }
        ),
        "{third:?}"
    );
    assert!(first.is_empty(), "the first commit still waits");
    assert!(between.is_empty(), "the one in between still waits");
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_answer_at_its_own_deadline_when_another_commit_is_slow_to_sync() -> MidgeResult<()> {
    // Arrange: one commit waits for room, then another reaches a stuck disk.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let mut event_loop = stalled()?;
    let brief = Some(Duration::from_millis(500));
    let waiting = submit_with_handle(&mut event_loop, write(1, b"k", None), brief);
    make_room(&mut event_loop);
    event_loop.pipeline.inline_flush_worker = false;
    let sync = HeldSync::at("midge::wal::before_physical_sync");
    let slow = event_loop.routing.router.register(2, "fixture");
    event_loop.handle_runtime_msg(write(2, b"other", None), &crossbeam::channel::never());
    event_loop.state.limits.l0_compaction_trigger = 0;
    event_loop.state.limits.max_immutable_memtables = 0;
    let started = Instant::now();
    while sync.reached.is_empty() {
        assert!(started.elapsed() < HANG_LIMIT, "never reached the sync");
        turn(&mut event_loop);
        std::thread::yield_now();
    }

    // Act
    let sleep = waiting
        .is_empty()
        .then(|| event_loop.idle_progress_timeout().unwrap_or(HANG_LIMIT));
    let started = Instant::now();
    while waiting.is_empty() && started.elapsed() < Duration::from_secs(5) {
        turn(&mut event_loop);
        std::thread::yield_now();
    }
    let refused = waiting.try_recv();
    let unsynced = slow.is_empty();
    drop(sync);
    let slow = answer(&mut event_loop, &slow);

    // Assert
    assert!(
        sleep.is_none_or(|sleep| sleep <= Duration::from_millis(500)),
        "{sleep:?}"
    );
    assert!(
        matches!(
            &refused,
            Ok(RuntimeResponse::Error {
                error: MidgeError::WriteStall(_),
                ..
            })
        ),
        "{refused:?}"
    );
    assert!(unsynced, "the sync ended too early to prove anything");
    applied_at(&slow);
    Ok(())
}

#[test]
fn should_wait_for_room_when_the_disk_has_space_for_the_flush_but_not_the_log() -> MidgeResult<()> {
    // Arrange: the flush headroom already covers the write, and a compaction
    // holds the rest of the disk.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = super::super::tests::create_test_local_event_loop()?;
    let budget = cntryl_midge_storage::LocalStorageBudget::new(4 * 1024 * 1024, 0);
    event_loop.actors.wal_actor.set_local_budget(budget.clone());
    let message = write(1, b"key", None);
    let RuntimeMsg::ApplyTransaction { ops, .. } = &message else {
        unreachable!("a transaction")
    };
    event_loop.prepare_cloud_transaction_memtables(ops, true)?;
    let free = budget.budget_snapshot().free_bytes;
    let compaction = budget.reserve_compaction_staging(free - 16)?;

    // Act
    let waiting = submit(&mut event_loop, message);
    turn(&mut event_loop);
    let early = waiting.try_recv();
    drop(compaction);
    let applied = early.is_err().then(|| answer(&mut event_loop, &waiting));

    // Assert
    assert!(early.is_err(), "refused instead of waiting: {early:?}");
    assert!(applied_at(&applied.expect("answer")) > 0);
    Ok(())
}
