//! Who pays for a checked payload while its check runs, and when it restarts.

use super::*;
use crate::runtime::transaction_spill::{TransactionMemoryPool, TransactionWriteSet};

#[test]
fn should_keep_checked_payload_charged_to_its_pool_when_the_caller_has_gone() -> MidgeResult<()> {
    // Arrange: a payload above the 8 MiB check budget, charged to its pool.
    const PAYLOAD: usize = 9 * 1024 * 1024;
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let mut event_loop = super::super::super::tests::create_test_local_event_loop()?;
    apply_and_flush(&mut event_loop, request(94_000, b"seed", false));
    let pool = Arc::new(TransactionMemoryPool::new(10 * 1024 * 1024));
    let mut intents =
        TransactionWriteSet::new(Arc::clone(&pool), &event_loop.state.fs, false, 94_001);
    intents.push(TransactionOp::Put {
        cf_id: 0,
        key: Bytes::from_static(b"checked"),
        value: Bytes::from(vec![3; PAYLOAD]),
        ttl_seconds: None,
        insert_only: false,
    })?;
    let (ops, charge) = intents.take_in_memory_ops(None);
    drop(intents);
    let mut checked = request(94_001, b"checked", true);
    checked.start_sequence = Some(event_loop.state.applied_sequence);
    checked.ops = ops;
    checked.charge = Some(Box::new(charge));
    let response = event_loop.routing.router.register(94_001, "checked write");
    let held = HeldCallback::first("midge::validation::before_snapshot_reads");

    // Act: the caller times out while the detached read still owns the bytes.
    WalCoordinator::apply_transaction(&mut event_loop, &crossbeam::channel::never(), checked, None);
    // A refusal is answered at once, so it cannot reach the held read.
    let refused = response.try_recv();
    assert!(refused.is_err(), "the check was refused: {refused:?}");
    held.reached
        .recv_timeout(HANG_LIMIT)
        .expect("the checked write reaches its detached read");
    assert!(event_loop
        .routing
        .router
        .abandon(94_001, Duration::from_secs(1)));
    drop(response);
    let while_held = pool.reserve(2 * 1024 * 1024, "payload of the held check");
    let added = event_loop.pipeline.validation.memory.used();
    held.release.send(()).expect("release the detached read");
    let settled = Instant::now();
    while event_loop.pipeline.validation.is_pending() {
        assert!(settled.elapsed() < HANG_LIMIT, "the check never settled");
        event_loop.drain_validation_results(&crossbeam::channel::never());
        std::thread::sleep(Duration::from_millis(1));
    }

    // Assert: the pool pays until the job ends, and nobody pays twice.
    assert!(while_held.is_err(), "the held payload is still in memory");
    assert!(added < 1024 * 1024, "the check charged {added} bytes again");
    assert_eq!(event_loop.pipeline.validation.memory.used(), 0);
    assert!(pool.reserve(PAYLOAD, "released payload").is_ok());
    Ok(())
}

/// Fits the 8 MiB check budget once, not twice.
const RESTARTED_BYTES: usize = 5 * 1024 * 1024;

/// Let another key of the same family land while a check is held, then settle
/// the checked commit.
fn settle_after_a_restart(
    event_loop: &mut EventLoop,
    held: &HeldCallback,
    response: &Receiver<RuntimeResponse>,
    other_id: u64,
) -> RuntimeResponse {
    held.reached
        .recv_timeout(HANG_LIMIT)
        .expect("the checked write reaches its detached read");
    let reserved = event_loop.pipeline.validation.memory.used();
    assert!(
        reserved > RESTARTED_BYTES,
        "the check holds {reserved} bytes"
    );
    let other = event_loop.routing.router.register(other_id, "other key");
    WalCoordinator::apply_transaction(
        event_loop,
        &crossbeam::channel::never(),
        request(other_id, b"other", false),
        None,
    );
    assert!(matches!(
        other.recv_timeout(HANG_LIMIT),
        Ok(RuntimeResponse::TransactionApplied { .. })
    ));
    held.release.send(()).expect("release the detached read");
    settle_validation_request(event_loop, response)
}

#[test]
fn should_commit_checked_write_when_a_restarted_validation_carries_five_mebibytes(
) -> MidgeResult<()> {
    // Arrange: without a pool charge, the check pays for the payload itself.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let mut event_loop = super::super::super::tests::create_test_local_event_loop()?;
    apply_and_flush(&mut event_loop, request(95_000, b"seed", false));
    let mut checked = request(95_001, b"checked", true);
    checked.start_sequence = Some(event_loop.state.applied_sequence);
    if let TransactionOp::Put { value, .. } = &mut checked.ops[0] {
        *value = Bytes::from(vec![3; RESTARTED_BYTES]);
    }
    let response = event_loop.routing.router.register(95_001, "checked write");
    let held = HeldCallback::first("midge::validation::before_snapshot_reads");

    // Act: an unrelated key in the same family commits during that read.
    WalCoordinator::apply_transaction(&mut event_loop, &crossbeam::channel::never(), checked, None);
    let result = settle_after_a_restart(&mut event_loop, &held, &response, 95_002);

    // Assert
    assert!(
        matches!(result, RuntimeResponse::TransactionApplied { .. }),
        "nothing conflicts and the first pass was admitted: {result:?}"
    );
    assert_eq!(held.calls.load(Ordering::SeqCst), 2);
    assert_eq!(event_loop.pipeline.validation.memory.used(), 0);
    Ok(())
}

#[test]
fn should_commit_spilled_write_when_a_restarted_validation_carries_five_mebibytes(
) -> MidgeResult<()> {
    // Arrange: a spilled commit whose asserted key is that large.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let mut event_loop = super::super::super::tests::create_test_local_event_loop()?;
    apply_and_flush(&mut event_loop, request(95_010, b"seed", false));
    let mut checked =
        spilled_tests::spill_request(&event_loop, 95_011, request(0, b"checked", false).ops)?;
    checked.assertions.push(crate::runtime::KeyAssertion {
        cf_id: 0,
        key: Bytes::from(vec![b'k'; RESTARTED_BYTES]),
    });
    let response = event_loop
        .routing
        .router
        .register(95_011, "checked spilled write");
    let held = HeldCallback::first("midge::validation::before_spill_snapshot_reads");

    // Act
    WalCoordinator::apply_spilled_transaction(
        &mut event_loop,
        &crossbeam::channel::never(),
        checked,
        None,
    );
    let result = settle_after_a_restart(&mut event_loop, &held, &response, 95_012);

    // Assert
    assert!(
        matches!(result, RuntimeResponse::TransactionApplied { .. }),
        "nothing conflicts and the first pass was admitted: {result:?}"
    );
    assert_eq!(held.calls.load(Ordering::SeqCst), 2);
    assert_eq!(event_loop.pipeline.validation.memory.used(), 0);
    Ok(())
}
