use super::*;
use cntryl_midge_durability::wal::append_completion::WalAppendPrefix;
use cntryl_midge_durability::wal::sequenced::SequencedWalUnit;

struct AppendAfterSyncWriter {
    inner: Box<dyn WalWriter>,
    next: std::sync::Mutex<Option<(WalAppendPrefix, SequencedWalUnit)>>,
}

impl WalWriter for AppendAfterSyncWriter {
    forward_selection!();
    forward_submission!();
    fn set_write_authority(
        &self,
        authority: Option<cntryl_midge_durability::wal::traits::WriteAuthority>,
    ) {
        self.inner.set_write_authority(authority);
    }
    fn append_record_accounted(
        &self,
        record: &WalRecord,
    ) -> Result<u64, cntryl_midge_durability::wal::traits::WalAppendError> {
        self.inner.append_record_accounted(record)
    }
    fn append_batch_accounted(
        &self,
        records: &[WalRecord],
    ) -> Result<u64, cntryl_midge_durability::wal::traits::WalAppendError> {
        self.inner.append_batch_accounted(records)
    }
    fn sync_with_timeout(&self, timeout: Duration) -> MidgeResult<()> {
        self.inner.sync_with_timeout(timeout)?;
        let next = self.next.lock().expect("later unit").take();
        if let Some((prefix, unit)) = next {
            let pending = self
                .inner
                .submit_sequenced_batch(prefix, vec![unit], timeout, None)
                .expect("sequenced writer")
                .map_err(|failure| failure.error)?;
            let started = std::time::Instant::now();
            let appended = loop {
                if let Some(result) = pending.try_complete() {
                    break result;
                }
                assert!(started.elapsed() < timeout, "later append did not finish");
                std::thread::yield_now();
            };
            appended.map_err(|failure| failure.error)?;
        }
        Ok(())
    }
    fn current_pos(&self) -> u64 {
        self.inner.current_pos()
    }
    fn tail(&self) -> cntryl_midge_durability::wal::format::SegmentTail {
        self.inner.tail()
    }
    fn seal_facts(
        &self,
        timeout: Duration,
    ) -> MidgeResult<cntryl_midge_durability::wal::format::SealedFacts> {
        self.inner.seal_facts(timeout)
    }
    fn write_footer(
        &self,
        facts: &cntryl_midge_durability::wal::format::SealedFacts,
        timeout: Duration,
    ) -> MidgeResult<()> {
        self.inner.write_footer(facts, timeout)
    }
}

#[test]
fn should_record_only_captured_sync_prefix_when_later_frame_arrives_before_receipt(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut state = RuntimeState::new(directory.path().to_path_buf(), false);
    let mut actor = WalActor::open(
        &state,
        DurabilityPolicy::Batched,
        BatchConfig::default(),
        1,
        cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
    )?;
    let first = prepare_put_transaction(
        &mut actor,
        &mut state,
        9401,
        b"synced",
        b"first",
        DurabilityPolicy::Batched,
    )?;
    let first_sequence = first.sequence_plan.commit_seq;
    actor.append_prepared_transactions(&mut state, vec![first])?;
    let mut later = prepare_put_transaction(
        &mut actor,
        &mut state,
        9402,
        b"not-synced",
        b"later",
        DurabilityPolicy::Batched,
    )?;
    let unit = later.wal_batch.unit.take().expect("sequenced later unit");
    let prefix = WalAppendPrefix {
        barrier_id: 99,
        writer_epoch: 1,
        segment_id: state.wal.open_segment(),
        first_sequence: unit.begin_sequence,
        last_sequence: unit.commit_sequence,
    };
    let expected_floor = actor.writer().expect("writer").current_pos();
    wrap_writer(&mut actor, |inner| {
        Box::new(AppendAfterSyncWriter {
            inner,
            next: std::sync::Mutex::new(Some((prefix, unit))),
        })
    });
    let ticket = WalSyncTicket::for_test(7);

    // Act: the double performs a real later append after the physical sync,
    // before the actor receives its acknowledgement. Only the first prefix
    // is simulated as surviving the subsequent power loss.
    let receipt = actor.begin_sync_transition(&mut state, &ticket)?;
    assert!(actor.writer().expect("writer").current_pos() > expected_floor);
    actor.commit_sync_transition(&mut state, receipt, &ticket)?;

    // Assert
    assert_eq!(
        state.wal.selected.map(|prefix| prefix.end_offset),
        Some(expected_floor)
    );
    assert_eq!(state.wal.frontiers.last_synced(), first_sequence);
    let segment = state.wal.open_segment();
    drop(actor);
    drop(state);
    std::fs::OpenOptions::new()
        .write(true)
        .open(segment_file(directory.path(), segment))?
        .set_len(expected_floor)?;
    let recovered = RuntimeState::try_new(directory.path(), false)?;
    let table = &recovered.get_cf(0).expect("default family").memtable;
    assert_eq!(table.get(b"synced")?, Some(b"first".to_vec()));
    assert_eq!(table.get(b"not-synced")?, None);
    Ok(())
}

#[test]
fn should_fence_receipt_commit_when_barrier_generation_or_writer_identity_mismatches(
) -> MidgeResult<()> {
    for mismatch in 0..3 {
        // Arrange
        let directory = tempfile::tempdir()?;
        let mut state = RuntimeState::new(directory.path().to_path_buf(), false);
        let mut actor = WalActor::open(
            &state,
            DurabilityPolicy::Batched,
            BatchConfig::default(),
            1,
            cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
        )?;
        let unit = prepare_put_transaction(
            &mut actor,
            &mut state,
            9781,
            b"key",
            b"value",
            DurabilityPolicy::Batched,
        )?;
        actor.append_prepared_transactions(&mut state, vec![unit])?;
        let ticket = WalSyncTicket::for_test(7);
        let mut receipt = actor.begin_sync_transition(&mut state, &ticket)?;
        match mismatch {
            0 => receipt.generation = Some(8),
            1 => receipt.writer_epoch = receipt.writer_epoch.saturating_add(1),
            _ => receipt.segment_id = receipt.segment_id.saturating_add(1),
        }

        // Act
        let result = actor.commit_sync_transition(&mut state, receipt, &ticket);

        // Assert
        assert!(result.is_err());
        assert!(actor.is_fenced());
        assert_eq!(state.wal.frontiers.last_synced(), 0);
    }
    Ok(())
}

#[test]
fn should_fence_duplicate_valid_sync_receipt_without_advancing_frontier_twice() -> MidgeResult<()> {
    // Arrange: retain the exact receipt after its first valid commit.
    let directory = tempfile::tempdir()?;
    let mut state = RuntimeState::new(directory.path().to_path_buf(), false);
    let mut actor = WalActor::open(
        &state,
        DurabilityPolicy::Strict,
        BatchConfig::default(),
        1,
        cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
    )?;
    let unit = prepare_put_transaction(
        &mut actor,
        &mut state,
        9782,
        b"duplicate-receipt",
        b"value",
        DurabilityPolicy::Strict,
    )?;
    let expected_sequence = unit.sequence_plan.commit_seq;
    actor.preflight_prepared_group(&mut state, std::slice::from_ref(&unit))?;
    actor.append_prepared_transaction_batches(&mut state, std::slice::from_ref(&unit), None)?;
    assert!(state.wal.pending_writes > 0);
    let ticket = WalSyncTicket::for_test(9);
    let receipt = actor.begin_sync_transition(&mut state, &ticket)?;
    actor.commit_sync_transition(&mut state, receipt, &ticket)?;
    assert_eq!(state.wal.frontiers.last_synced(), expected_sequence);
    assert_eq!(state.wal.pending_writes, 0);

    // Act: replay the same valid, copyable receipt.
    let duplicate = actor.commit_sync_transition(&mut state, receipt, &ticket);

    // Assert: the consumed receipt is rejected and cannot move the frontier.
    assert!(matches!(duplicate, Err(MidgeError::Internal(_))));
    assert!(actor.is_fenced());
    assert_eq!(state.wal.frontiers.last_synced(), expected_sequence);
    assert_eq!(state.wal.pending_writes, 0);
    Ok(())
}
