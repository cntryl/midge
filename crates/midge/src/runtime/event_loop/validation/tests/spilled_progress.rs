//! What restarts a commit check, and that a check finishes in the end.

use super::*;

const SPILL_HOOK: &str = "midge::validation::before_spill_snapshot_reads";
const RESIDENT_HOOK: &str = "midge::validation::before_snapshot_reads";
/// More passes than a check may ever need here.
const PASS_LIMIT: usize = 12;

/// Holds every pass of a check until the test lets it go on.
struct SteppedPasses {
    started: Receiver<()>,
    resume: Option<Sender<()>>,
    hook: &'static str,
}

impl SteppedPasses {
    fn on(hook: &'static str) -> Self {
        let (entered, started) = crossbeam::channel::unbounded();
        let (resume, resumed) = crossbeam::channel::unbounded::<()>();
        fail::cfg_callback(hook, move || {
            let _ = entered.send(());
            // A dropped sender lets every later pass run.
            let _ = resumed.recv_timeout(HANG_LIMIT);
        })
        .expect("step validation passes");
        Self {
            started,
            resume: Some(resume),
            hook,
        }
    }

    fn wait_for_pass(&self) {
        self.started
            .recv_timeout(HANG_LIMIT)
            .expect("a validation pass starts");
    }

    fn finish_pass(&self) {
        let resume = self.resume.as_ref().expect("passes are stepped");
        resume.send(()).expect("resume the validation pass");
    }
}

impl Drop for SteppedPasses {
    fn drop(&mut self) {
        self.resume = None;
        fail::remove(self.hook);
    }
}

fn put_in(family: u32, key: &[u8]) -> TransactionOp {
    TransactionOp::Put {
        cf_id: family,
        key: Bytes::copy_from_slice(key),
        value: Bytes::from_static(b"value"),
        ttl_seconds: None,
        insert_only: false,
    }
}

/// Submit an unchecked write and return its response channel.
fn write(event_loop: &mut EventLoop, id: u64, op: TransactionOp) -> Receiver<RuntimeResponse> {
    let mut blind = request(id, b"unused", false);
    blind.ops = vec![op];
    let response = event_loop.routing.router.register(id, "steady write");
    WalCoordinator::apply_transaction(event_loop, &crossbeam::channel::never(), blind, None);
    response
}

fn submit_spilled(
    event_loop: &mut EventLoop,
    request: SpilledTransactionRequest,
) -> Receiver<RuntimeResponse> {
    let id = request.request_id;
    let response = event_loop.routing.router.register(id, "spilled commit");
    WalCoordinator::apply_spilled_transaction(
        event_loop,
        &crossbeam::channel::never(),
        request,
        None,
    );
    response
}

fn applied_sequence_of(response: &RuntimeResponse) -> u64 {
    match response {
        RuntimeResponse::TransactionApplied { last_sequence, .. } => *last_sequence,
        other => panic!("the write was not applied: {other:?}"),
    }
}

/// Let the event loop handle the completion of the current pass.
fn complete_pass(event_loop: &mut EventLoop) {
    let completion = event_loop
        .validation_completion_receiver()
        .expect("a check is pending")
        .recv_timeout(HANG_LIMIT)
        .expect("the validation pass ends");
    event_loop.handle_validation_completion(completion, &crossbeam::channel::never());
}

/// Write to the check's own family during every pass, until such a write has
/// to wait. Returns its response and the passes the check had started by then.
fn write_during_passes(
    event_loop: &mut EventLoop,
    passes: &SteppedPasses,
) -> (Receiver<RuntimeResponse>, usize) {
    for pass in 1..=PASS_LIMIT {
        passes.wait_for_pass();
        let id = 947_500 + pass as u64;
        let response = write(event_loop, id, put_in(0, format!("w{pass}").as_bytes()));
        if event_loop.pipeline.validation.holds.is_holding() {
            return (response, pass);
        }
        applied_sequence_of(&response.try_recv().expect("the write is not held back"));
        passes.finish_pass();
        complete_pass(event_loop);
    }
    panic!("the check restarted {PASS_LIMIT} times and never held its family");
}

/// A family that holds an SST, and another one beside it.
fn two_families() -> MidgeResult<(EventLoop, u32)> {
    let mut event_loop = super::super::super::super::tests::create_test_local_event_loop()?;
    let other = event_loop.state.create_cf("other".into())?;
    seed_spanning_sst(&mut event_loop);
    Ok((event_loop, other))
}

#[test]
fn should_finish_spilled_check_in_one_pass_when_another_family_is_written() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (mut event_loop, other) = two_families()?;
    let held = HeldCallback::first(SPILL_HOOK);
    let checked = spill_request(&event_loop, 947_001, request(0, b"m", false).ops)?;
    let response = submit_spilled(&mut event_loop, checked);
    held.reached
        .recv_timeout(HANG_LIMIT)
        .expect("held spill read");

    // Act: a point write and a range delete land in the other family.
    let point = write(&mut event_loop, 947_002, put_in(other, b"m"));
    let range = write(
        &mut event_loop,
        947_003,
        TransactionOp::DeleteRange {
            cf_id: other,
            start_key: Bytes::from_static(b"a"),
            end_key: Bytes::from_static(b"z"),
        },
    );
    held.release.send(()).expect("release the spill read");
    let result = settle_validation_request(&mut event_loop, &response);

    // Assert
    applied_sequence_of(&point.try_recv().expect("the point write is applied"));
    applied_sequence_of(&range.try_recv().expect("the range delete is applied"));
    applied_sequence_of(&result);
    assert_eq!(held.calls.load(Ordering::SeqCst), 1);
    assert_eq!(event_loop.pipeline.validation.memory.used(), 0);
    Ok(())
}

#[test]
fn should_not_check_spilled_commit_when_plain_writes_have_nothing_to_check() -> MidgeResult<()> {
    // Arrange: the key was written after this transaction began.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (mut event_loop, _) = two_families()?;
    let passes = SteppedPasses::on(SPILL_HOOK);
    let mut blind = spill_request(&event_loop, 947_011, request(0, b"m", false).ops)?;
    blind.conflict_policy = ConflictPolicy::LastWriteWins;
    let newer = write(&mut event_loop, 947_012, put_in(0, b"m"));
    let newer = applied_sequence_of(&newer.try_recv().expect("the newer write is applied"));

    // Act
    let response = submit_spilled(&mut event_loop, blind);
    let result = settle_validation_request(&mut event_loop, &response);

    // Assert: the last write wins without one detached read.
    assert!(applied_sequence_of(&result) > newer);
    assert!(passes.started.try_recv().is_err());
    Ok(())
}

#[test]
fn should_reject_spilled_commit_when_a_conflict_stays_in_the_same_memtable() -> MidgeResult<()> {
    // Arrange: without a flush the family keeps its memtables and files.
    let point = put_in(0, b"m");
    let range = TransactionOp::DeleteRange {
        cf_id: 0,
        start_key: Bytes::from_static(b"l"),
        end_key: Bytes::from_static(b"n"),
    };
    for (id, conflicting) in [(947_021, point), (947_031, range)] {
        let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
        let _scenario = fail::FailScenario::setup();
        let (mut event_loop, _) = two_families()?;
        let held = HeldCallback::first(SPILL_HOOK);
        let checked = spill_request(&event_loop, id, request(0, b"m", false).ops)?;
        let response = submit_spilled(&mut event_loop, checked);
        held.reached
            .recv_timeout(HANG_LIMIT)
            .expect("held spill read");

        // Act
        let conflict = write(&mut event_loop, id + 1, conflicting);
        applied_sequence_of(&conflict.try_recv().expect("the conflict is applied"));
        held.release.send(()).expect("release the spill read");
        let result = settle_validation_request(&mut event_loop, &response);

        // Assert
        assert!(
            matches!(
                &result,
                RuntimeResponse::Error {
                    error: MidgeError::WriteConflict(_),
                    ..
                }
            ),
            "{result:?}"
        );
    }
    Ok(())
}

#[test]
fn should_finish_spilled_check_when_its_own_family_keeps_being_written() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (mut event_loop, other) = two_families()?;
    let passes = SteppedPasses::on(SPILL_HOOK);
    let checked = spill_request(&event_loop, 947_041, request(0, b"m", false).ops)?;

    // Act
    let response = submit_spilled(&mut event_loop, checked);

    // Assert
    assert_check_finishes_before_held_writes(&mut event_loop, other, &passes, &response);
    Ok(())
}

#[test]
fn should_finish_resident_check_when_its_own_family_keeps_being_written() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (mut event_loop, other) = two_families()?;
    let passes = SteppedPasses::on(RESIDENT_HOOK);

    // Act
    let response = submit_checked(&mut event_loop, 947_051, b"m");

    // Assert
    assert_check_finishes_before_held_writes(&mut event_loop, other, &passes, &response);
    Ok(())
}

fn submit_checked(
    event_loop: &mut EventLoop,
    id: u64,
    key: &'static [u8],
) -> Receiver<RuntimeResponse> {
    let mut checked = request(id, key, true);
    checked.start_sequence = Some(event_loop.state.applied_sequence);
    let response = event_loop.routing.router.register(id, "checked commit");
    WalCoordinator::apply_transaction(event_loop, &crossbeam::channel::never(), checked, None);
    response
}

fn assert_check_finishes_before_held_writes(
    event_loop: &mut EventLoop,
    other: u32,
    passes: &SteppedPasses,
    response: &Receiver<RuntimeResponse>,
) {
    let (held_write, started) = write_during_passes(event_loop, passes);
    assert!(started <= 4, "the check needed {started} passes");
    assert!(
        held_write.try_recv().is_err(),
        "a write to the held family waits"
    );
    let elsewhere = write(event_loop, 947_600, put_in(other, b"free"));
    applied_sequence_of(&elsewhere.try_recv().expect("other families are not held"));

    passes.finish_pass();
    let checked = settle_validation_request(event_loop, response);
    let held = settle_validation_request(event_loop, &held_write);

    assert!(applied_sequence_of(&checked) < applied_sequence_of(&held));
    assert!(passes.started.try_recv().is_err(), "no further pass starts");
    assert!(!event_loop.pipeline.validation.holds.is_holding());
    assert_eq!(event_loop.pipeline.validation.holds.waiting(), 0);
}

#[test]
fn should_apply_plain_writes_before_checked_ones_when_a_hold_ends() -> MidgeResult<()> {
    // Arrange: a checked commit waits under the hold ahead of a plain write.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (mut event_loop, _) = two_families()?;
    let passes = SteppedPasses::on(SPILL_HOOK);
    let holder = spill_request(&event_loop, 947_061, request(0, b"m", false).ops)?;
    let holder = submit_spilled(&mut event_loop, holder);
    let (first_plain, _) = write_during_passes(&mut event_loop, &passes);
    let checked = submit_checked(&mut event_loop, 947_062, b"n");
    let spilled = spill_request(&event_loop, 947_063, request(0, b"o", false).ops)?;
    let spilled = submit_spilled(&mut event_loop, spilled);
    let last_plain = write(&mut event_loop, 947_064, put_in(0, b"p"));
    assert_eq!(event_loop.pipeline.validation.holds.waiting(), 4);

    // Act
    drop(passes);
    let holder = applied_sequence_of(&settle_validation_request(&mut event_loop, &holder));
    let first_plain =
        applied_sequence_of(&settle_validation_request(&mut event_loop, &first_plain));
    let last_plain = applied_sequence_of(&settle_validation_request(&mut event_loop, &last_plain));
    let checked = applied_sequence_of(&settle_validation_request(&mut event_loop, &checked));
    let spilled = applied_sequence_of(&settle_validation_request(&mut event_loop, &spilled));

    // Assert
    assert!(holder < first_plain && first_plain < last_plain);
    assert!(last_plain < checked && last_plain < spilled);
    Ok(())
}

#[test]
fn should_release_held_writes_when_the_check_ends_with_an_error() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (mut event_loop, _) = two_families()?;
    let passes = SteppedPasses::on(SPILL_HOOK);
    let mut checked = spill_request(&event_loop, 947_071, request(0, b"a", false).ops)?;
    checked.start_sequence = 0;
    let checked = submit_spilled(&mut event_loop, checked);
    let (held_write, _) = write_during_passes(&mut event_loop, &passes);

    // Act: `a` was written after the start sequence, so the commit conflicts.
    passes.finish_pass();
    let result = settle_validation_request(&mut event_loop, &checked);
    let held = settle_validation_request(&mut event_loop, &held_write);

    // Assert
    assert!(matches!(
        result,
        RuntimeResponse::Error {
            error: MidgeError::WriteConflict(_),
            ..
        }
    ));
    applied_sequence_of(&held);
    assert!(!event_loop.pipeline.validation.holds.is_holding());
    Ok(())
}

#[test]
fn should_answer_held_writes_when_the_runtime_shuts_down() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (mut event_loop, _) = two_families()?;
    let passes = SteppedPasses::on(SPILL_HOOK);
    let checked = spill_request(&event_loop, 947_081, request(0, b"m", false).ops)?;
    let checked = submit_spilled(&mut event_loop, checked);
    let (held_write, _) = write_during_passes(&mut event_loop, &passes);

    // Act
    event_loop.fail_validation_requests_on_shutdown();

    // Assert: both callers learn that nothing was written.
    for response in [checked, held_write] {
        let response = response.try_recv().expect("the caller is answered");
        assert!(
            matches!(
                &response,
                RuntimeResponse::Error {
                    error: MidgeError::WriteStall(stall),
                    ..
                } if stall.reason() == cntryl_midge_core::common::WriteStallReason::ShuttingDown
            ),
            "{response:?}"
        );
    }
    assert!(!event_loop.pipeline.validation.holds.is_holding());
    drop(passes);
    Ok(())
}

#[test]
fn should_refuse_writes_when_too_many_wait_for_one_hold() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let (mut event_loop, _) = two_families()?;
    let passes = SteppedPasses::on(SPILL_HOOK);
    let checked = spill_request(&event_loop, 947_091, request(0, b"m", false).ops)?;
    let checked = submit_spilled(&mut event_loop, checked);
    let (first, _) = write_during_passes(&mut event_loop, &passes);
    let mut held = vec![first];
    while event_loop.pipeline.validation.holds.waiting() < 128 {
        let id = 948_000 + held.len() as u64;
        held.push(write(&mut event_loop, id, put_in(0, b"p")));
    }

    // Act
    let refused = write(&mut event_loop, 948_900, put_in(0, b"p"));

    // Assert: the refusal is definite, and every waiting write still lands.
    assert!(matches!(
        refused.try_recv(),
        Ok(RuntimeResponse::Error {
            error: MidgeError::WriteStall(stall),
            ..
        }) if stall.reason() == cntryl_midge_core::common::WriteStallReason::QueueFull
    ));
    drop(passes);
    applied_sequence_of(&settle_validation_request(&mut event_loop, &checked));
    for response in &held {
        applied_sequence_of(&settle_validation_request(&mut event_loop, response));
    }
    Ok(())
}
