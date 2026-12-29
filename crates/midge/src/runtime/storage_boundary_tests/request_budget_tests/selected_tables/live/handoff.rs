use super::*;
use crate::runtime::{CloudHandoff, WriterFreezeGate};
use crossbeam::channel::{bounded, Receiver};

fn freeze(
    handle: &RuntimeHandle,
    submitted: &Arc<WriterFreezeGate>,
    resume: Receiver<CloudHandoff>,
    unlogged: &[u32],
) -> MidgeResult<RuntimeResponse> {
    let request = RuntimeMsg::FreezeWriter {
        unlogged: unlogged.into(),
        request_id: next_request_id()?,
        deadline: OperationDeadline::from_budget(TIMEOUT),
        resume,
        submitted: Arc::clone(submitted),
    };
    handle
        .send_and_wait_timeout(request, TIMEOUT)?
        .ok_or_else(|| MidgeError::Timeout("writer freeze".into()))
}

#[test]
fn should_refuse_a_stale_cloud_decision_without_consuming_the_incumbent() -> MidgeResult<()> {
    check_refusal(RejectedDecision::Stale)
}

#[test]
fn should_resume_the_incumbent_when_the_freeze_deadline_wins_before_assignment() -> MidgeResult<()>
{
    check_refusal(RejectedDecision::Expired)
}

#[derive(Clone, Copy)]
enum RejectedDecision {
    Stale,
    Expired,
}

fn check_refusal(reason: RejectedDecision) -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let (store, _runtime, handle) = flush::start_tables(&fixture, &device, &memory)?;
    let first = strict(&handle, b"saved")?;
    let submitted = Arc::new(WriterFreezeGate::default());
    let (decision, parked) = bounded(0);
    let (receipt, response) = bounded(1);
    let frozen = freeze(&handle, &submitted, parked, &[])?;
    assert!(
        matches!(frozen, RuntimeResponse::StorageVerificationBarrier { .. }),
        "{frozen:?}"
    );

    // Act
    let before = store.read(&OperationDeadline::from_budget(TIMEOUT))?;
    let through = match reason {
        RejectedDecision::Stale => first - 1,
        RejectedDecision::Expired => {
            // Deterministically run the incumbent's deadline action while
            // the event loop is parked, before it can submit the offer.
            assert!(!submitted.close());
            first
        }
    };
    decision
        .send_timeout(
            CloudHandoff {
                target: [9; 16],
                through,
                receipt,
            },
            TIMEOUT,
        )
        .unwrap();
    let refused = response.recv_timeout(TIMEOUT).unwrap();
    let after = store.read(&OperationDeadline::from_budget(TIMEOUT))?;
    let later = strict(&handle, b"still-live")?;
    handle.shutdown(TIMEOUT)?;

    // Assert
    match reason {
        RejectedDecision::Stale => assert!(matches!(refused, Err(MidgeError::InvalidArgument(_)))),
        RejectedDecision::Expired => assert!(matches!(refused, Err(MidgeError::Timeout(_)))),
    }
    assert_eq!(before, after);
    assert!(!submitted.was_submitted());
    verify_released_rows(
        &fixture,
        &store,
        &[(b"saved".to_vec(), first), (b"still-live".to_vec(), later)],
    )
}

#[test]
fn should_activate_the_exact_cloud_cut_after_the_incumbent_loses_its_offer_receipt(
) -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let (store, runtime, handle) = flush::start_tables(&fixture, &device, &memory)?;
    let family = families::create(&handle)?;
    let table = put_family(&handle, family, b"table", DurabilityPolicy::BestEffort)?;
    flush::flush(&handle, family)?;
    let last = put(&handle, b"tail", DurabilityPolicy::Strict)?;
    let submitted = Arc::new(WriterFreezeGate::default());
    let (decision, parked) = bounded(0);
    let (receipt, response) = bounded(1);
    let frozen = freeze(&handle, &submitted, parked, &[family])?;
    assert!(
        matches!(frozen, RuntimeResponse::StorageVerificationBarrier { sequence, .. } if sequence == last),
        "{frozen:?}"
    );
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let drained = store.read(&deadline)?;

    // Act
    drop(response);
    decision
        .send_timeout(
            CloudHandoff {
                target: [9; 16],
                through: last,
                receipt,
            },
            TIMEOUT,
        )
        .unwrap();
    // The receiver disappears only once the offer has reached a terminal state.
    assert!(matches!(
        decision.send_timeout(
            CloudHandoff {
                target: [8; 16],
                through: last,
                receipt: bounded(1).0
            },
            TIMEOUT
        ),
        Err(crossbeam::channel::SendTimeoutError::Disconnected(_))
    ));
    drop((runtime, handle));
    let offer = store.pending_handoff([9; 16], &deadline)?;
    assert_eq!(offer.selected(), &drained);
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let (writer, cache, replay) =
        offer.accept_fresh_cache(fs.clone(), memory.recovery_memtables(), &deadline)?;
    let (_runtime, next) = start(CloudStartup {
        db_path: fixture.directory.path(),
        fs,
        writer,
        cache,
        replay,
        memory: &memory,
        timeout: TIMEOUT,
        deadline,
    })?;
    let (cut, current) = next.snapshot_cache.load_family(0).unwrap();
    let (_, restored) = next.snapshot_cache.load_family(family).unwrap();
    let resumed = strict(&next, b"new")?;

    // Assert
    assert!(submitted.was_submitted());
    assert!(table < last);
    assert_eq!(cut, last);
    assert_eq!(current.get(b"tail", cut)?, Some(b"live".to_vec()));
    assert_eq!(restored.get(b"table", cut)?, Some(b"live".to_vec()));
    assert!(resumed > drained.sequence_limit);
    next.shutdown(TIMEOUT)
}

#[test]
fn should_resume_the_incumbent_when_a_cloud_handoff_is_abandoned() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let (store, _runtime, handle) = flush::start_tables(&fixture, &device, &memory)?;
    let first = put(&handle, b"before", DurabilityPolicy::Strict)?;
    let submitted = Arc::new(WriterFreezeGate::default());
    let (resume, parked) = bounded(0);

    // Act
    let frozen = freeze(&handle, &submitted, parked, &[])?;
    let before = shared_rows(&store)?;
    drop(resume);
    let later = strict(&handle, b"after")?;
    handle.shutdown(TIMEOUT)?;

    // Assert
    assert!(
        matches!(frozen, RuntimeResponse::StorageVerificationBarrier { sequence, .. } if sequence == first),
        "{frozen:?}"
    );
    assert!(!submitted.was_submitted());
    assert_eq!(before, [(b"before".to_vec(), first)]);
    verify_released_rows(
        &fixture,
        &store,
        &[(b"before".to_vec(), first), (b"after".to_vec(), later)],
    )
}

#[test]
fn should_require_the_unlogged_family_before_parking_the_cloud_writer() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let device = CrashDevice::new();
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let (store, _runtime, handle) = flush::start_tables(&fixture, &device, &memory)?;
    let family = families::create(&handle)?;
    let first = put_family(&handle, family, b"unlogged", DurabilityPolicy::BestEffort)?;
    let later = strict(&handle, b"other")?;
    let submitted = Arc::new(WriterFreezeGate::default());
    let (resume, parked) = bounded(0);

    // Act
    let refused = freeze(&handle, &submitted, parked.clone(), &[family])?;
    flush::flush(&handle, family)?;
    let frozen = freeze(&handle, &submitted, parked, &[family])?;
    drop(resume);
    handle.shutdown(TIMEOUT)?;

    // Assert
    assert!(matches!(
        refused,
        RuntimeResponse::HandoffFlushRequired { .. }
    ));
    assert!(
        matches!(frozen, RuntimeResponse::StorageVerificationBarrier { sequence, .. } if sequence == later),
        "{frozen:?}"
    );
    assert!(later > first);
    verify_released_rows(&fixture, &store, &[(b"other".to_vec(), later)])
}
