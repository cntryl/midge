use super::*;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::simulation::crash_fs::{
    CrashDevice, Fault, FaultEffect, FaultError, FaultOp,
};

#[test]
fn should_reject_spilled_transaction_before_wal_write_when_preflight_finds_duplicate_sequence(
) -> MidgeResult<()> {
    // Arrange
    let temp = tempfile::tempdir()?;
    let mut state = RuntimeState::new(temp.path().to_path_buf(), false);
    let mut actor = WalActor::open(
        &state,
        DurabilityPolicy::Strict,
        BatchConfig::default(),
        1,
        cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
    )?;
    let key = Bytes::from_static(b"duplicate-sequence");
    state
        .get_cf(0)
        .expect("default CF")
        .memtable
        .put_bytes_with_seq(key.clone(), Bytes::from_static(b"old"), 2, None)?;
    state.applied_sequence = 2;
    let pool = Arc::new(crate::runtime::transaction_spill::TransactionMemoryPool::new(16));
    let mut write_set = crate::runtime::transaction_spill::TransactionWriteSet::new(
        pool,
        &cntryl_midge_core::io::real::test_root(temp.path()),
        false,
        1,
    );
    write_set.push(crate::runtime::TransactionOp::Put {
        cf_id: 0,
        key,
        value: Bytes::from_static(b"new"),
        ttl_seconds: None,
        insert_only: false,
    })?;
    let source = write_set.take_source();
    let original_pos = actor.writer().expect("WAL writer").current_pos();

    // Act
    let result = actor.append_spilled_transaction(
        &mut state,
        &source,
        &SpilledTransactionAppendParams {
            request_id: 1,
            assertions: Vec::new(),
            durability_policy: Some(DurabilityPolicy::Strict),
            start_sequence: 0,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
        },
    );

    // Assert
    assert!(
        matches!(result, Err(MidgeError::Corruption(_))),
        "{result:?}"
    );
    assert_eq!(
        actor.writer().expect("WAL writer").current_pos(),
        original_pos
    );
    assert!(actor.is_open());
    assert!(!actor.is_fenced());
    Ok(())
}

fn append_admission_test_transaction(
    actor: &mut WalActor,
    state: &mut RuntimeState,
    path: &std::path::Path,
    spilled: bool,
) -> MidgeResult<()> {
    if spilled {
        let pool = Arc::new(crate::runtime::transaction_spill::TransactionMemoryPool::new(8192));
        let mut write_set = crate::runtime::transaction_spill::TransactionWriteSet::new(
            pool,
            &cntryl_midge_core::io::real::test_root(path),
            true,
            1,
        );
        write_set.push(crate::runtime::TransactionOp::Put {
            cf_id: 0,
            key: Bytes::from_static(b"failed-key"),
            value: Bytes::from_static(b"value"),
            ttl_seconds: None,
            insert_only: false,
        })?;
        actor
            .append_spilled_transaction(
                state,
                &write_set.take_source(),
                &SpilledTransactionAppendParams {
                    request_id: 2,
                    assertions: Vec::new(),
                    durability_policy: Some(DurabilityPolicy::CloudAsync),
                    start_sequence: 0,
                    conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
                },
            )
            .map(|_| ())
    } else {
        let prepared = prepare_put_transaction(
            actor,
            state,
            2,
            b"failed-key",
            b"value",
            DurabilityPolicy::CloudAsync,
        )?;
        actor
            .append_prepared_transactions(state, vec![prepared])
            .map(|_| ())
    }
}

/// Refuses appends with proof that nothing was written, until released.
struct RefusingWriter {
    inner: Box<dyn WalWriter>,
    refuse: Arc<std::sync::atomic::AtomicBool>,
}

impl RefusingWriter {
    fn admit(&self) -> Result<(), cntryl_midge_durability::wal::traits::WalAppendError> {
        if self.refuse.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(cntryl_midge_durability::wal::traits::WalAppendError {
                error: MidgeError::NoSpace("no room for the WAL append".into()),
                unchanged: true,
                refused: false,
            });
        }
        Ok(())
    }
}

impl WalWriter for RefusingWriter {
    forward_selection!();

    fn submit_sequenced_batch(
        &self,
        prefix: cntryl_midge_durability::wal::append_completion::WalAppendPrefix,
        units: Vec<cntryl_midge_durability::wal::sequenced::SequencedWalUnit>,
        timeout: std::time::Duration,
        group: Option<&cntryl_midge_durability::lease::WriterEffectGroup>,
    ) -> Option<
        Result<
            cntryl_midge_durability::wal::append_completion::WalPendingAppend,
            cntryl_midge_durability::wal::traits::WalAppendError,
        >,
    > {
        match self.admit() {
            Ok(()) => self
                .inner
                .submit_sequenced_batch(prefix, units, timeout, group),
            Err(refusal) => Some(Err(refusal)),
        }
    }

    fn submit_spill(
        &self,
        spill: cntryl_midge_durability::wal::spill::SpillGroup,
        timeout: std::time::Duration,
        group: Option<&cntryl_midge_durability::lease::WriterEffectGroup>,
        workspace: Option<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    ) -> Option<
        Result<
            cntryl_midge_durability::wal::spill::PendingSpill,
            cntryl_midge_durability::wal::traits::WalAppendError,
        >,
    > {
        match self.admit() {
            Ok(()) => self.inner.submit_spill(spill, timeout, group, workspace),
            Err(refusal) => Some(Err(refusal)),
        }
    }

    fn append_record_accounted(
        &self,
        record: &WalRecord,
    ) -> Result<u64, cntryl_midge_durability::wal::traits::WalAppendError> {
        self.admit()?;
        self.inner.append_record_accounted(record)
    }

    fn append_batch_accounted(
        &self,
        records: &[WalRecord],
    ) -> Result<u64, cntryl_midge_durability::wal::traits::WalAppendError> {
        self.admit()?;
        self.inner.append_batch_accounted(records)
    }

    fn sync_with_timeout(&self, timeout: std::time::Duration) -> MidgeResult<()> {
        self.inner.sync_with_timeout(timeout)
    }

    fn current_pos(&self) -> u64 {
        self.inner.current_pos()
    }

    fn tail(&self) -> cntryl_midge_durability::wal::format::SegmentTail {
        self.inner.tail()
    }
}

fn open_cloud_async_actor(path: &std::path::Path) -> MidgeResult<(RuntimeState, WalActor)> {
    let state = RuntimeState::new(path.to_path_buf(), false);
    let actor = WalActor::open(
        &state,
        DurabilityPolicy::CloudAsync,
        BatchConfig::default(),
        1,
        cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
    )?;
    Ok((state, actor))
}

#[test]
fn should_keep_append_retryable_when_wal_admission_is_refused_before_any_write() -> MidgeResult<()>
{
    for spilled in [false, true] {
        // Arrange
        let temp = tempfile::tempdir()?;
        let (mut state, mut actor) = open_cloud_async_actor(temp.path())?;
        let refuse = Arc::new(std::sync::atomic::AtomicBool::new(true));
        wrap_writer(&mut actor, |inner| {
            Box::new(RefusingWriter {
                inner,
                refuse: Arc::clone(&refuse),
            })
        });

        // Act
        let refused =
            append_admission_test_transaction(&mut actor, &mut state, temp.path(), spilled);
        let pending = state.wal.pending_writes;
        let rows = state.get_cf(0).expect("default CF").memtable.iter_all();
        refuse.store(false, std::sync::atomic::Ordering::SeqCst);
        let retried =
            append_admission_test_transaction(&mut actor, &mut state, temp.path(), spilled);

        // Assert
        assert!(
            matches!(refused, Err(MidgeError::NoSpace(_))),
            "{refused:?}"
        );
        assert_eq!((pending, rows.len()), (0, 0), "spilled={spilled}");
        assert!(retried.is_ok(), "spilled={spilled}: {retried:?}");
        assert!(actor.is_open());
        assert!(!state.persistence_anomaly_detected());
        let applied = state.get_cf(0).expect("default CF").memtable.iter_all();
        assert_eq!(applied.len(), 1);
    }
    Ok(())
}

#[test]
fn should_require_recovery_when_failed_append_has_no_rollback_proof() -> MidgeResult<()> {
    for (spilled, timeout) in [(false, false), (false, true), (true, false), (true, true)] {
        // Arrange: either the segment write fails, or the append is still in
        // flight when the caller's deadline expires.
        let temp = tempfile::tempdir()?;
        let device = CrashDevice::new();
        let memory = ResourceBudget::new(8 * 1024 * 1024);
        let mut state = RuntimeState::try_from(crate::runtime::state::LocalStartup {
            db_path: temp.path(),
            fs: Arc::new(device.fs()),
            owner: [1; 16],
            memory: &memory,
            timeout: cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
        })?;
        let mut actor = WalActor::open(
            &state,
            DurabilityPolicy::CloudAsync,
            BatchConfig::default(),
            1,
            std::time::Duration::from_millis(200),
        )?;
        if timeout {
            actor.set_write_authority_for_test(Arc::new(|operation: &mut dyn FnMut()| {
                std::thread::sleep(std::time::Duration::from_millis(600));
                operation();
                Ok(())
            }));
        }
        let fault = (!timeout).then(|| {
            device.inject(Fault {
                op: FaultOp::Write,
                path: cntryl_midge_durability::selection::local::segment_path(1).0,
                nth: 1,
                effect: FaultEffect::Before,
                error: FaultError::NoSpace,
            })
        });

        // Act
        let first = append_admission_test_transaction(&mut actor, &mut state, temp.path(), spilled);
        let later = append_admission_test_transaction(&mut actor, &mut state, temp.path(), spilled);

        // Assert: disk trouble needs a restart. It is not lost lease authority.
        assert!(fault.is_none_or(|fault| device.fired(fault)));
        assert!(
            matches!(first, Err(MidgeError::OutcomeUnknown(_))),
            "{first:?}"
        );
        let Err(later) = later else {
            panic!("a poisoned WAL must reject later appends");
        };
        assert!(matches!(later, MidgeError::RecoveryFailed(_)), "{later:?}");
        assert_eq!(later.severity(), cntryl_midge_core::common::Severity::Fatal);
        assert!(actor.is_fenced());
        assert!(!actor.authority_lost());
        assert_eq!(
            state.get_cf(0).expect("default CF").memtable.iter_all(),
            Vec::<(Vec<u8>, Option<Vec<u8>>, u64)>::new()
        );
    }
    Ok(())
}
