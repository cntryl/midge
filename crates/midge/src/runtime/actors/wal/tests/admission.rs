use super::*;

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

struct UncertainAppendWriter {
    timeout: bool,
}

impl UncertainAppendWriter {
    fn failure(&self) -> cntryl_midge_durability::wal::traits::WalAppendError {
        let error = if self.timeout {
            MidgeError::Timeout("append remains in flight".into())
        } else {
            MidgeError::NoSpace("partial append could not roll back".into())
        };
        cntryl_midge_durability::wal::traits::WalAppendError::unknown(error)
    }
}

impl WalWriter for UncertainAppendWriter {
    fn supports_sequenced_submission(&self) -> bool {
        true
    }

    fn submit_sequenced_batch(
        &self,
        _prefix: cntryl_midge_durability::wal::append_completion::WalAppendPrefix,
        _units: Vec<cntryl_midge_durability::wal::sequenced::SequencedWalUnit>,
        _timeout: std::time::Duration,
        _group: Option<&cntryl_midge_durability::lease::WriterEffectGroup>,
    ) -> Option<
        Result<
            cntryl_midge_durability::wal::append_completion::WalPendingAppend,
            cntryl_midge_durability::wal::traits::WalAppendError,
        >,
    > {
        Some(Err(self.failure()))
    }

    fn submit_spill(
        &self,
        _spill: cntryl_midge_durability::wal::spill::SpillGroup,
        _timeout: std::time::Duration,
        _group: Option<&cntryl_midge_durability::lease::WriterEffectGroup>,
        _workspace: Option<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    ) -> Option<
        Result<
            cntryl_midge_durability::wal::spill::PendingSpill,
            cntryl_midge_durability::wal::traits::WalAppendError,
        >,
    > {
        Some(Err(self.failure()))
    }

    fn append_record_accounted(
        &self,
        _record: &WalRecord,
    ) -> Result<u64, cntryl_midge_durability::wal::traits::WalAppendError> {
        Err(self.failure())
    }

    fn append_batch_accounted(
        &self,
        records: &[WalRecord],
    ) -> Result<u64, cntryl_midge_durability::wal::traits::WalAppendError> {
        records.first().map_or_else(
            || Ok(self.current_pos()),
            |record| self.append_record_accounted(record),
        )
    }

    fn current_pos(&self) -> u64 {
        0
    }
    fn sync_with_timeout(&self, _timeout: std::time::Duration) -> MidgeResult<()> {
        Ok(())
    }

    fn tail(&self) -> cntryl_midge_durability::wal::format::SegmentTail {
        cntryl_midge_durability::wal::traits::unsealable::tail()
    }

    fn seal_facts(
        &self,
        _timeout: std::time::Duration,
    ) -> cntryl_midge_core::common::MidgeResult<cntryl_midge_durability::wal::format::SealedFacts>
    {
        cntryl_midge_durability::wal::traits::unsealable::seal()
    }

    fn write_footer(
        &self,
        _facts: &cntryl_midge_durability::wal::format::SealedFacts,
        _timeout: std::time::Duration,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        cntryl_midge_durability::wal::traits::unsealable::write_footer()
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

    fn seal_facts(
        &self,
        timeout: std::time::Duration,
    ) -> MidgeResult<cntryl_midge_durability::wal::format::SealedFacts> {
        self.inner.seal_facts(timeout)
    }

    fn write_footer(
        &self,
        facts: &cntryl_midge_durability::wal::format::SealedFacts,
        timeout: std::time::Duration,
    ) -> MidgeResult<()> {
        self.inner.write_footer(facts, timeout)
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
        // Arrange
        let temp = tempfile::tempdir()?;
        let (mut state, mut actor) = open_cloud_async_actor(temp.path())?;
        actor.replace_writer_for_test(Box::new(UncertainAppendWriter { timeout }));

        // Act
        let first = append_admission_test_transaction(&mut actor, &mut state, temp.path(), spilled);
        let later = append_admission_test_transaction(&mut actor, &mut state, temp.path(), spilled);

        // Assert: disk trouble needs a restart. It is not lost lease authority.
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
