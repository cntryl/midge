//! Loop-owned accounting for writer-owned sequenced encoding and append.

use super::{
    PendingStrictAppend, PendingStrictSync, PreparedTransactionAppend, WalActor,
    WalTransitionOperation,
};
use crate::runtime::state::RuntimeState;
use crate::runtime::wal_transition::{WalAppendTicket, WalSyncTicket};
use crate::runtime::wal_transition_boundary::WalTransitionBoundary;
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::wal::append_completion::{AppendResult, WalAppendPrefix};
use cntryl_midge_durability::wal::sequenced::SequencedWalUnit;
use cntryl_midge_durability::wal::traits::WalAppendError;
use std::time::Instant;

impl WalActor {
    pub(crate) fn supports_sequenced_submission(&self) -> bool {
        self.writer()
            .is_some_and(cntryl_midge_durability::wal::WalWriter::supports_sequenced_submission)
    }

    pub(crate) fn begin_cloud_group_append(
        &mut self,
        state: &mut RuntimeState,
        prepared: &mut [PreparedTransactionAppend],
        ticket: &WalAppendTicket,
    ) -> MidgeResult<PendingStrictAppend> {
        if prepared.is_empty()
            || prepared.iter().any(|unit| {
                unit.effective_durability
                    != cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync
            })
            || ticket.segment_id() != state.wal.open_segment()
        {
            return Err(MidgeError::Internal(
                "CloudAsync append does not match its admitted WAL segment and policy".into(),
            ));
        }
        self.preflight_prepared_group(state, prepared)?;
        // Some leader stores validate before admission and delegate only the
        // local physical write boundary to the writer thread.
        self.validate_writer_admission(state)?;
        self.begin_sequenced_group_append(state, prepared, ticket.operation_id(), None, false)
    }

    pub(crate) fn finish_cloud_group_append(
        &mut self,
        state: &mut RuntimeState,
        pending: &PendingStrictAppend,
        ticket: &WalAppendTicket,
        completion: AppendResult,
    ) -> MidgeResult<()> {
        self.commit_sequenced_append(state, pending, ticket.operation_id(), completion)
    }

    /// The actor's synchronous path uses the same admission, accounting and
    /// physical receipt checks as the event loop's nonblocking path.
    pub(super) fn append_journal_group(
        &mut self,
        state: &mut RuntimeState,
        prepared: &mut [PreparedTransactionAppend],
        root: Option<cntryl_midge_durability::lease::WriterEffectGroup>,
        prevalidated: bool,
    ) -> MidgeResult<Option<cntryl_midge_durability::lease::WriterEffectGroup>> {
        let operation = prepared
            .first()
            .ok_or_else(|| MidgeError::Internal("empty journal group".into()))?
            .sequence_plan
            .txn_id;
        let mut pending =
            self.begin_sequenced_group_append(state, prepared, operation, root, prevalidated)?;
        let completion = {
            let mut select = crossbeam::channel::Select::new();
            pending.physical.register_receipt(&mut select);
            if select.ready_timeout(pending.deadline.remaining()).is_ok() {
                pending.poll().unwrap_or_else(|| {
                    Err(WalAppendError::unknown(MidgeError::Internal(
                        "journal append receipt unavailable".into(),
                    )))
                })
            } else {
                Err(WalAppendError::unknown(MidgeError::Timeout(
                    "journal append deadline expired".into(),
                )))
            }
        };
        if let Err(error) = self.commit_sequenced_append(state, &pending, operation, completion) {
            self.fence_transition(state, format!("journal append failed: {error}"));
            return Err(error);
        }
        Ok(pending.root.take())
    }

    pub(super) fn begin_sequenced_group_append(
        &mut self,
        state: &mut RuntimeState,
        prepared: &mut [PreparedTransactionAppend],
        operation_id: u64,
        root: Option<cntryl_midge_durability::lease::WriterEffectGroup>,
        authority_prevalidated: bool,
    ) -> MidgeResult<PendingStrictAppend> {
        #[cfg(feature = "failpoints")]
        Self::prepared_append_failpoints(prepared)?;
        #[cfg(not(feature = "failpoints"))]
        Self::prepared_append_failpoints(prepared);
        // The writer thread takes the units; nothing here reads them again.
        let mut units = Vec::with_capacity(prepared.len());
        units.extend(
            prepared
                .iter_mut()
                .filter_map(|unit| unit.wal_batch.unit.take()),
        );
        let total_wal_bytes = prepared
            .iter()
            .map(|unit| unit.wal_batch.total_wal_bytes)
            .sum();
        let pending_wal_records = prepared
            .iter()
            .map(|unit| unit.wal_batch.pending_wal_records)
            .sum();
        let expected = WalAppendPrefix {
            barrier_id: operation_id,
            writer_epoch: self.current_epoch,
            segment_id: state.wal.open_segment(),
            first_sequence: units
                .first()
                .ok_or_else(|| MidgeError::Internal("missing logged transaction".into()))?
                .begin_sequence,
            last_sequence: units.last().expect("nonempty logged group").commit_sequence,
        };
        let admitted = self.admit_sequenced_wal(state, &units)?;
        let previous_position = self
            .writer()
            .map_or(0, cntryl_midge_durability::wal::WalWriter::current_pos);
        let started = Instant::now();
        if let Err(error) = self
            .ensure_lease_validity()
            .and_then(|()| self.begin_io_transition(WalTransitionOperation::Append))
        {
            self.settle_wal_append(admitted, previous_position);
            return Err(error);
        }
        let submitted = self
            .writer()
            .and_then(|writer| {
                writer.submit_sequenced_batch(
                    expected,
                    units,
                    self.storage_io_timeout,
                    root.as_ref(),
                )
            })
            .unwrap_or_else(|| {
                Err(
                    cntryl_midge_durability::wal::traits::WalAppendError::unchanged(
                        MidgeError::Internal(
                            "WAL writer lost sequenced submission capability".into(),
                        ),
                    ),
                )
            });
        match submitted {
            Ok(physical) => Ok(PendingStrictAppend {
                root,
                physical,
                expected,
                admitted,
                previous_position,
                total_wal_bytes,
                pending_wal_records,
                authority_prevalidated,
                started,
                deadline: OperationDeadline::from_start(started, self.storage_io_timeout),
            }),
            Err(failure) => {
                let error = self.settle_failed_wal_append(admitted, failure);
                self.finish_io_transition()?;
                Err(error)
            }
        }
    }

    fn admit_sequenced_wal(
        &self,
        state: &RuntimeState,
        units: &[SequencedWalUnit],
    ) -> MidgeResult<u64> {
        let Some(storage) = self.storage_budget.as_ref() else {
            return Ok(0);
        };
        let bytes = units.iter().try_fold(0u64, |bytes, unit| {
            bytes
                .checked_add(u64::try_from(unit.frame_size_bound()?).unwrap_or(u64::MAX))
                .ok_or_else(|| {
                    MidgeError::resource_limit(
                        ResourceLimitReason::OverCapacity,
                        "WAL append admission overflow".into(),
                    )
                })
        })?;
        storage.admit_write_wal(bytes, || self.reclaimable_cloud_wal_bytes(state))?;
        Ok(bytes)
    }

    pub(crate) fn finish_sequenced_group_append(
        &mut self,
        state: &mut RuntimeState,
        mut pending: PendingStrictAppend,
        ticket: &WalSyncTicket,
        completion: AppendResult,
    ) -> MidgeResult<PendingStrictSync> {
        if let Err(error) =
            self.commit_sequenced_append(state, &pending, ticket.generation(), completion)
        {
            self.fence_transition(state, format!("sequenced WAL append failed: {error}"));
            return Err(error);
        }
        self.sync_authority_prevalidated = pending.authority_prevalidated;
        let submitted = self.submit_strict_sync(state, ticket, pending.root.as_ref());
        self.sync_authority_prevalidated = false;
        match submitted {
            Ok(mut sync) => {
                sync.root = pending.root.take();
                Ok(sync)
            }
            Err(error) => {
                self.fence_transition(
                    state,
                    format!("strict sync submission failed after append: {error}"),
                );
                Err(Self::appended_unit_error(error))
            }
        }
    }

    fn commit_sequenced_append(
        &mut self,
        state: &mut RuntimeState,
        pending: &PendingStrictAppend,
        operation_id: u64,
        completion: AppendResult,
    ) -> MidgeResult<()> {
        let receipt = match completion {
            Ok(receipt) => receipt,
            Err(failure) => return Err(self.settle_failed_wal_append(pending.admitted, failure)),
        };
        if receipt.prefix != pending.expected
            || receipt.prefix.barrier_id != operation_id
            || receipt.start_offset != pending.previous_position
            || receipt.end_offset
                != self
                    .writer()
                    .map_or(0, cntryl_midge_durability::wal::WalWriter::current_pos)
        {
            return Err(MidgeError::OutcomeUnknown(
                "WAL append completion does not match its admitted group".into(),
            ));
        }
        self.settle_wal_append(pending.admitted, pending.previous_position);
        self.finish_append_instrumentation(
            pending.total_wal_bytes as u64,
            pending.started.elapsed(),
        );
        WalTransitionBoundary::AfterAppendBeforeAccounting
            .check()
            .map_err(Self::appended_unit_error)?;
        cntryl_midge_core::failpoints::fail_point!("midge::wal::after_append_batch_before_sync");
        state.wal.pending_writes = state
            .wal
            .pending_writes
            .saturating_add(pending.pending_wal_records);
        state.wal.appended_bytes = state
            .wal
            .appended_bytes
            .saturating_add(pending.total_wal_bytes as u64);
        self.pending_sync_count = self
            .pending_sync_count
            .saturating_add(pending.pending_wal_records);
        self.bytes_since_sync = self
            .bytes_since_sync
            .saturating_add(pending.total_wal_bytes);
        self.finish_io_transition()
    }
}
