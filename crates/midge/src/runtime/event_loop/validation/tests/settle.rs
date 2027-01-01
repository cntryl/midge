//! A settle request is answered when, and only when, every commit of its family
//! that the loop held at its arrival was applied or rejected.

use super::*;

const FAMILY: u32 = 0;

fn commit(request: ApplyTransactionRequest) -> RuntimeMsg {
    RuntimeMsg::ApplyTransaction {
        request_id: request.request_id,
        ops: request.ops,
        charge: request.charge,
        assertions: request.assertions,
        durability_policy: request.durability_policy,
        start_sequence: request.start_sequence,
        conflict_policy: request.conflict_policy,
        response_tx: None,
        caller_span: request.caller,
    }
}

fn dispatch(event_loop: &mut EventLoop, message: RuntimeMsg) {
    event_loop.handle_runtime_msg(message, &crossbeam::channel::never());
}

fn submit(event_loop: &mut EventLoop, message: RuntimeMsg) -> Receiver<RuntimeResponse> {
    let request_id = message.request_id().expect("request");
    let response = event_loop.routing.router.register(request_id, "fixture");
    dispatch(event_loop, message);
    response
}

fn settle(event_loop: &mut EventLoop, request_id: u64, cf_id: u32) -> Receiver<RuntimeResponse> {
    submit(event_loop, RuntimeMsg::SettleCommits { request_id, cf_id })
}

/// A checked commit against an SST leaves the loop for its check.
fn checked_commit(event_loop: &EventLoop, request_id: u64, key: &'static [u8]) -> RuntimeMsg {
    let mut checked = request(request_id, key, true);
    checked.start_sequence = Some(event_loop.state.applied_sequence);
    commit(checked)
}

fn fixture() -> MidgeResult<EventLoop> {
    let mut event_loop = super::super::super::tests::create_test_local_event_loop()?;
    apply_and_flush(&mut event_loop, request(100, b"seed", false));
    Ok(event_loop)
}

fn assert_applied(response: &Receiver<RuntimeResponse>) {
    let response = response.try_recv();
    assert!(
        matches!(response, Ok(RuntimeResponse::TransactionApplied { .. })),
        "{response:?}"
    );
}

fn assert_settled(response: &Receiver<RuntimeResponse>) {
    let response = response.try_recv();
    assert!(
        matches!(response, Ok(RuntimeResponse::Ok { .. })),
        "{response:?}"
    );
}

#[test]
fn should_not_wait_for_commits_accepted_after_the_call() -> MidgeResult<()> {
    // Arrange: hold the checks of the first two commits separately.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = fixture()?;
    let (entered, reached) = crossbeam::channel::unbounded();
    let releases = [(); 2].map(|()| crossbeam::channel::bounded::<()>(1));
    let resumes = releases.each_ref().map(|(_, resume)| resume.clone());
    let calls = AtomicUsize::new(0);
    fail::cfg_callback("midge::validation::before_snapshot_reads", move || {
        if let Some(resume) = resumes.get(calls.fetch_add(1, Ordering::SeqCst)) {
            entered.send(()).unwrap();
            let _ = resume.recv_timeout(Duration::from_secs(30));
        }
    })
    .unwrap();
    let message = checked_commit(&event_loop, 1, b"earlier");
    let earlier = submit(&mut event_loop, message);
    reached.recv_timeout(HANG_LIMIT).expect("earlier held");
    let settled = settle(&mut event_loop, 2, FAMILY);
    let message = checked_commit(&event_loop, 3, b"later");
    let later = submit(&mut event_loop, message);
    reached.recv_timeout(HANG_LIMIT).expect("later held");
    assert!(settled.try_recv().is_err(), "the earlier commit is open");

    // Act
    releases[0].0.send(()).unwrap();
    assert!(matches!(
        settle_validation_request(&mut event_loop, &earlier),
        RuntimeResponse::TransactionApplied { .. }
    ));

    // Assert
    assert_settled(&settled);
    assert!(later.try_recv().is_err(), "the later commit is still open");
    releases[1].0.send(()).unwrap();
    settle_validation_request(&mut event_loop, &later);
    fail::remove("midge::validation::before_snapshot_reads");
    Ok(())
}

#[test]
fn should_answer_every_settle_waiter_when_the_engine_shuts_down() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = fixture()?;
    let held = HeldCallback::first("midge::validation::before_snapshot_reads");
    let message = checked_commit(&event_loop, 1, b"held");
    let commit = submit(&mut event_loop, message);
    held.reached.recv_timeout(HANG_LIMIT).expect("commit held");
    let first = settle(&mut event_loop, 2, FAMILY);
    let second = settle(&mut event_loop, 3, FAMILY);
    assert!(first.try_recv().is_err() && second.try_recv().is_err());

    // Act
    held.release.send(()).unwrap();
    let shutdown = submit(
        &mut event_loop,
        RuntimeMsg::ShutdownWithResponse { request_id: 4 },
    );

    // Assert
    assert!(shutdown.try_recv().is_ok());
    assert!(commit.try_recv().is_ok());
    for waiter in [first, second] {
        let response = waiter.try_recv();
        assert!(
            matches!(
                response,
                Ok(RuntimeResponse::Error {
                    error: MidgeError::Busy(_),
                    ..
                })
            ),
            "{response:?}"
        );
    }
    Ok(())
}

#[test]
fn should_wait_for_a_commit_queued_behind_a_wal_group_when_settling() -> MidgeResult<()> {
    // Arrange: one group waits in its sync and one commit queues behind it.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = fixture()?;
    event_loop.pipeline.inline_flush_worker = false;
    let sync = HeldCallback::first("midge::wal::before_physical_sync");
    let first = submit(&mut event_loop, commit(request(1, b"first", false)));
    wait_for_stage(&mut event_loop, &sync.reached);
    let queued = submit(&mut event_loop, commit(request(2, b"queued", false)));

    // Act
    let settled = settle(&mut event_loop, 3, FAMILY);
    let open_while_held = settled.try_recv().is_err();
    sync.release.send(()).unwrap();
    let response = settle_validation_request(&mut event_loop, &settled);

    // Assert
    assert!(open_while_held);
    assert!(matches!(response, RuntimeResponse::Ok { .. }));
    assert_applied(&first);
    assert_applied(&queued);
    Ok(())
}

#[test]
fn should_wait_for_a_commit_in_the_lookahead_slot_when_settling() -> MidgeResult<()> {
    // Arrange: a commit was taken from the channel and not yet dispatched.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = fixture()?;
    let response = event_loop.routing.router.register(1, "lookahead commit");
    event_loop.routing.pending_msg = Some(commit(request(1, b"pending", false)));

    // Act
    let settled = settle(&mut event_loop, 2, FAMILY);
    let open_while_pending = settled.try_recv().is_err();
    event_loop.process_pending_message(&crossbeam::channel::never());

    // Assert
    assert!(open_while_pending);
    assert_applied(&response);
    assert_settled(&settled);
    Ok(())
}

#[test]
fn should_wait_for_a_commit_taken_by_the_write_drain_when_settling() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = fixture()?;
    let held = HeldCallback::first("midge::validation::before_snapshot_reads");
    let (sender, channel) = crossbeam::channel::unbounded();
    let response = event_loop.routing.router.register(1, "drained commit");
    sender
        .send(checked_commit(&event_loop, 1, b"drained"))
        .unwrap();
    assert_eq!(event_loop.drain_pending_writes(&channel, 8), 1);
    held.reached.recv_timeout(HANG_LIMIT).expect("commit held");

    // Act
    let settled = settle(&mut event_loop, 2, FAMILY);
    let open_while_held = settled.try_recv().is_err();
    held.release.send(()).unwrap();
    settle_validation_request(&mut event_loop, &response);

    // Assert
    assert!(open_while_held);
    assert_settled(&settled);
    Ok(())
}

#[test]
fn should_refuse_to_settle_when_the_writer_is_fenced() -> MidgeResult<()> {
    // Arrange: one settle waits before the lease is lost.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = fixture()?;
    let held = HeldCallback::first("midge::validation::before_snapshot_reads");
    let message = checked_commit(&event_loop, 1, b"held");
    let _commit = submit(&mut event_loop, message);
    held.reached.recv_timeout(HANG_LIMIT).expect("commit held");
    let waiting = settle(&mut event_loop, 2, FAMILY);

    // Act
    event_loop.authority.fencing.lease_healthy =
        Some(Arc::new(std::sync::atomic::AtomicBool::new(false)));
    event_loop.wake_write_stall_waiters();
    let arriving = settle(&mut event_loop, 3, FAMILY);

    // Assert
    for waiter in [waiting, arriving] {
        let response = waiter.try_recv();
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

#[test]
fn should_fail_a_settle_waiter_when_its_family_is_dropped() -> MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = fixture()?;
    let created = submit(
        &mut event_loop,
        RuntimeMsg::ManifestCreateColumnFamily {
            request_id: 10,
            name: "dropped".into(),
        },
    );
    let Ok(RuntimeResponse::ColumnFamilyCreated { cf_id, .. }) = created.try_recv() else {
        panic!("family fixture");
    };
    apply_and_flush_family(&mut event_loop, family_request(200, cf_id, false), cf_id);
    let held = HeldCallback::first("midge::validation::before_snapshot_reads");
    let mut checked = family_request(1, cf_id, true);
    checked.start_sequence = Some(event_loop.state.applied_sequence);
    let commit = submit(&mut event_loop, self::commit(checked));
    held.reached.recv_timeout(HANG_LIMIT).expect("commit held");
    let waiting = settle(&mut event_loop, 2, cf_id);
    assert!(waiting.try_recv().is_err());

    // Act
    let dropped = submit(
        &mut event_loop,
        RuntimeMsg::ManifestDropColumnFamily {
            request_id: 11,
            cf_id,
            discard_unflushed: true,
        },
    );
    let unknown = settle(&mut event_loop, 3, cf_id);

    // Assert
    assert!(matches!(dropped.try_recv(), Ok(RuntimeResponse::Ok { .. })));
    for waiter in [waiting, unknown] {
        let response = waiter.try_recv();
        assert!(
            matches!(
                response,
                Ok(RuntimeResponse::Error {
                    error: MidgeError::InvalidArgument(_),
                    ..
                })
            ),
            "{response:?}"
        );
    }
    held.release.send(()).unwrap();
    settle_validation_request(&mut event_loop, &commit);
    Ok(())
}

#[test]
fn should_keep_settle_open_when_a_verification_barrier_holds_a_commit_check() -> MidgeResult<()> {
    // Arrange: the barrier blocks the completion of a check already running.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = fixture()?;
    let held = HeldCallback::first("midge::validation::before_snapshot_reads");
    let message = checked_commit(&event_loop, 1, b"held");
    let commit = submit(&mut event_loop, message);
    held.reached.recv_timeout(HANG_LIMIT).expect("commit held");
    let _barrier = submit(
        &mut event_loop,
        RuntimeMsg::BeginStorageVerification { request_id: 2 },
    );
    held.release.send(()).unwrap();

    // Act
    let settled = settle(&mut event_loop, 3, FAMILY);
    let open_under_barrier = settled.try_recv().is_err();
    let _ended = submit(
        &mut event_loop,
        RuntimeMsg::EndStorageVerification {
            request_id: 4,
            token: 2,
        },
    );
    settle_validation_request(&mut event_loop, &commit);

    // Assert
    assert!(open_under_barrier);
    assert_settled(&settled);
    Ok(())
}
