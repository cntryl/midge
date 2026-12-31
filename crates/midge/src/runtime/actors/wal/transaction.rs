// Responsibilities for this WAL actor slice stay within the actor namespace.
use super::TransactionIntent;
use super::{
    PreparedGroupOutcome, PreparedTransactionAppend, TransactionAppendParams,
    TransactionAppendResult, TransactionApplyOp, TxnSequencePlan, TxnWalBatch, WalActor,
};
#[cfg(all(test, feature = "failpoints"))]
use super::{
    TXN_APPEND_BATCH_NO_SPACE_FAILPOINT_DISABLED_REQUEST_ID,
    TXN_APPEND_BATCH_NO_SPACE_FAILPOINT_REQUEST_ID,
};
use crate::runtime::memory::MemtableGrowthBound;
use crate::runtime::state::RuntimeState;
use crate::runtime::wal_transition_boundary::WalTransitionBoundary;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_durability::wal::frame::{
    WAL_FRAME_HEADER_LEN, WAL_MAX_RECORD_LEN, WAL_MAX_VALUE_LEN,
};
use cntryl_midge_durability::wal::traits::SelectedWalPrefix;
use cntryl_midge_durability::wal::DurabilityPolicy;
#[cfg(all(test, feature = "failpoints"))]
use std::sync::atomic::Ordering;
use std::time::Instant;

#[derive(Clone, Copy)]
struct TransactionValidation<'a> {
    ops: &'a [crate::runtime::TransactionOp],
    assertions: &'a [crate::runtime::KeyAssertion],
    start_sequence: Option<u64>,
    conflict_policy: crate::runtime::ConflictPolicy,
}

/// Read-only work reusable when the same immutable request reaches admission.
/// The family and current memtable still have to be checked at that point.
pub(super) struct BufferedPreparation {
    request_id: u64,
    family: u32,
    growth: MemtableGrowthBound,
}

impl WalActor {
    pub(crate) fn prepare_buffered_transaction(
        &mut self,
        request_id: u64,
        ops: &[crate::runtime::TransactionOp],
        policy: Option<DurabilityPolicy>,
    ) {
        if ops.is_empty() || policy.unwrap_or(self.durability_policy) != DurabilityPolicy::Batched {
            return;
        }
        let mut growth = MemtableGrowthBound::default();
        let families = ops.iter().map(|op| {
            growth.add(op);
            crate::runtime::transaction_spill::op_cf_id(op)
        });
        if let Ok(family) = Self::transaction_family(families) {
            self.buffered_preparation = Some(BufferedPreparation {
                request_id,
                family,
                growth,
            });
            cntryl_midge_core::failpoints::fail_point!("midge::wal::after_buffered_preparation");
        }
    }

    /// Apply a transaction's operations to the WAL as a single atomic unit.
    ///
    /// This method:
    /// - allocates a single transaction id
    /// - writes one `TxnBatch` frame containing the logical transaction (unless `BestEffort`)
    /// - applies all operations to memtables (in order)
    ///
    /// The `durability_policy` parameter allows per-request durability control.
    /// If `Some(DurabilityPolicy::BestEffort)`, WAL writes are skipped entirely
    /// (only memtable updates happen) for maximum bulk-load performance.
    /// If None, uses the actor's configured durability policy.
    ///
    /// Returns the last allocated sequence number for the batch.
    #[cfg(test)]
    pub fn append_transaction(
        &mut self,
        state: &mut RuntimeState,
        params: TransactionAppendParams,
    ) -> MidgeResult<(u64, usize, bool)> {
        self.append_transaction_with_proof(state, params, None)
    }

    pub(crate) fn append_transaction_with_proof(
        &mut self,
        state: &mut RuntimeState,
        params: TransactionAppendParams,
        proof: Option<&super::CommitValidationProof>,
    ) -> MidgeResult<(u64, usize, bool)> {
        self.ensure_lease_validity()?;
        if params.ops.is_empty() {
            // An assertion-only commit is validated here without ever
            // reaching sequence allocation, WAL append, or memtable apply —
            // it has nothing to sequence.
            if !params.assertions.is_empty() {
                let start_sequence = params.start_sequence.ok_or_else(|| {
                    MidgeError::InvalidArgument(
                        "assert_value requires transaction start_sequence".to_string(),
                    )
                })?;
                let overlay = super::StagedWriteOverlay::default();
                let mut snapshots = super::transaction_state::ValidationSnapshots::with_proof(
                    state,
                    self.read_diagnostics.clone(),
                    &overlay,
                    proof,
                );
                Self::ensure_no_assertion_conflicts(
                    state,
                    &mut snapshots,
                    &params.assertions,
                    start_sequence,
                )?;
            }
            return Ok((state.applied_sequence, 0, false));
        }

        let prepared = self.prepare_transaction_append_with_proof(
            state,
            params,
            &super::StagedWriteOverlay::default(),
            proof,
        )?;
        let last_sequence = prepared.sequence_plan.commit_seq;
        let apply_op_count = prepared.apply_ops.len();
        let txn_id = prepared.sequence_plan.txn_id;

        let results = self.append_prepared_transactions(state, vec![prepared])?;
        let deferred = results
            .into_iter()
            .next()
            .is_some_and(|result| result.deferred);

        tracing::trace!(
            txn_id,
            last_sequence,
            apply_op_count,
            "WAL transaction apply"
        );

        Ok((last_sequence, apply_op_count, deferred))
    }

    #[cfg(test)]
    pub(crate) fn prepare_transaction_append(
        &mut self,
        state: &mut RuntimeState,
        params: TransactionAppendParams,
    ) -> MidgeResult<PreparedTransactionAppend> {
        self.prepare_transaction_append_with_overlay(
            state,
            params,
            &super::StagedWriteOverlay::default(),
        )
    }

    #[cfg(test)]
    pub(crate) fn prepare_transaction_append_with_overlay(
        &mut self,
        state: &mut RuntimeState,
        params: TransactionAppendParams,
        overlay: &super::StagedWriteOverlay,
    ) -> MidgeResult<PreparedTransactionAppend> {
        self.prepare_transaction_append_with_proof(state, params, overlay, None)
    }

    pub(crate) fn prepare_transaction_append_with_proof(
        &mut self,
        state: &mut RuntimeState,
        params: TransactionAppendParams,
        overlay: &super::StagedWriteOverlay,
        proof: Option<&super::CommitValidationProof>,
    ) -> MidgeResult<PreparedTransactionAppend> {
        if proof.is_some_and(|proof| !proof.is_current(state)) {
            return Err(MidgeError::Internal(
                "detached transaction validation has a stale applied cut".into(),
            ));
        }
        self.ensure_lease_validity()?;
        let TransactionAppendParams {
            request_id,
            ops,
            assertions,
            durability_policy,
            start_sequence,
            conflict_policy,
        } = params;

        if ops.is_empty() {
            return Err(MidgeError::InvalidArgument(
                "transaction append requires at least one operation".to_string(),
            ));
        }

        let effective_durability = durability_policy.unwrap_or(self.durability_policy);
        self.ensure_write_durability_available(state, effective_durability)?;

        let preparation = self
            .buffered_preparation
            .take()
            .filter(|prepared| prepared.request_id == request_id);
        let cf_id = Self::admit_transaction_family(state, &ops, preparation.as_ref())?;
        Self::validate_transaction_preconditions(
            state,
            self.read_diagnostics.clone(),
            TransactionValidation {
                ops: &ops,
                assertions: &assertions,
                start_sequence,
                conflict_policy,
            },
            overlay,
            proof,
        )?;
        let memory_growth = if state.memory.is_some() {
            let growth = preparation.map_or_else(
                || {
                    let mut growth = MemtableGrowthBound::default();
                    for operation in &ops {
                        growth.add(operation);
                    }
                    growth
                },
                |prepared| prepared.growth,
            );
            growth.reserve(state, cf_id)?
        } else {
            None
        };
        let sequence_plan = self.allocate_transaction_sequences(state, ops.len(), cf_id)?;
        let (apply_ops, wal_batch) = match self.build_transaction_wal_batch(
            state,
            ops,
            &sequence_plan,
            effective_durability,
        ) {
            Ok(built) => built,
            Err(error) => {
                // Nothing was written; give the sequences back so the
                // durable frontier never skips over an unwritten range.
                state.release_sequences(&sequence_plan.range());
                return Err(error);
            }
        };

        cntryl_midge_core::failpoints::fail_point!("midge::wal::after_transaction_preparation");
        if let Err(error) = self.ensure_lease_validity() {
            state.release_sequences(&sequence_plan.range());
            return Err(error);
        }
        Ok(PreparedTransactionAppend {
            request_id,
            sequence_plan,
            apply_ops,
            wal_batch,
            effective_durability,
            memory_growth,
        })
    }

    /// Append and apply `prepared_transactions` as one group, failing the
    /// whole group unless every unit is applied.
    pub(crate) fn append_prepared_transactions(
        &mut self,
        state: &mut RuntimeState,
        prepared_transactions: Vec<PreparedTransactionAppend>,
    ) -> MidgeResult<Vec<TransactionAppendResult>> {
        let outcome = self.append_prepared_transaction_group(state, prepared_transactions)?;
        match outcome.failure {
            Some(error) => Err(error),
            None => Ok(outcome.applied),
        }
    }

    /// Append and apply `prepared_transactions` as one group. A failure
    /// before any unit is applied fails the group. A failure after some
    /// units are applied reports those units in `applied`, since they are
    /// visible, and the error that stopped the rest in `failure`. An applied
    /// unit is durable only under its policy: a `Strict` one is synced, a
    /// `Batched` one is written but not synced. A unit in `failure` whose frame is
    /// appended may be applied on restart, so its error is `Timeout`.
    pub(crate) fn append_prepared_transaction_group(
        &mut self,
        state: &mut RuntimeState,
        prepared_transactions: Vec<PreparedTransactionAppend>,
    ) -> MidgeResult<PreparedGroupOutcome> {
        if prepared_transactions.is_empty() {
            return Ok(PreparedGroupOutcome {
                applied: Vec::new(),
                failure: None,
            });
        }

        self.preflight_prepared_group(state, &prepared_transactions)?;

        let strict_group = prepared_transactions
            .iter()
            .all(|prepared| matches!(prepared.effective_durability, DurabilityPolicy::Strict));
        self.append_prepared_group_wal(state, &prepared_transactions, strict_group)?;
        Ok(self.apply_prepared_group(state, prepared_transactions, strict_group))
    }

    pub(super) fn preflight_prepared_group(
        &self,
        state: &mut RuntimeState,
        prepared_transactions: &[PreparedTransactionAppend],
    ) -> MidgeResult<()> {
        for prepared in prepared_transactions {
            self.ensure_write_durability_available(state, prepared.effective_durability)?;
            Self::ensure_family_accepts_writes(state, prepared.sequence_plan.cf_id)?;
        }

        let apply_ops = prepared_transactions
            .iter()
            .flat_map(|prepared| prepared.apply_ops.iter())
            .collect::<Vec<_>>();
        Self::preflight_prepared_transaction_ops(state, &apply_ops)?;
        self.ensure_lease_validity()
    }

    pub(crate) fn apply_prepared_group(
        &mut self,
        state: &mut RuntimeState,
        prepared_transactions: Vec<PreparedTransactionAppend>,
        strict_group: bool,
    ) -> PreparedGroupOutcome {
        let mut results = Vec::with_capacity(prepared_transactions.len());
        let mut pending = prepared_transactions.into_iter();
        while let Some(prepared) = pending.next() {
            if !strict_group {
                if let Err(error) = self.apply_transaction_durability(
                    state,
                    prepared.effective_durability,
                    &prepared.sequence_plan,
                ) {
                    let unapplied = std::iter::once(&prepared)
                        .chain(pending.as_slice())
                        .collect::<Vec<_>>();
                    return PreparedGroupOutcome {
                        applied: results,
                        failure: Some(Self::group_durability_error(&unapplied, error)),
                    };
                }
            }
            cntryl_midge_core::failpoints::fail_point!(
                "midge::wal::before_prepared_transaction_apply"
            );
            // Every unit in the group is in the WAL and `state.sequence` is
            // past every commit; the earlier units are applied. A lease that
            // lapsed since is a failed apply of this unit and the rest, none
            // of which reached the memtables.
            if let Err(error) = self.ensure_lease_validity() {
                let unapplied = std::iter::once(&prepared)
                    .chain(pending.as_slice())
                    .collect::<Vec<_>>();
                return PreparedGroupOutcome {
                    applied: results,
                    failure: Some(self.fail_unapplied_group(state, &unapplied, error)),
                };
            }
            let PreparedTransactionAppend {
                request_id,
                sequence_plan,
                apply_ops,
                effective_durability,
                memory_growth,
                ..
            } = prepared;
            let last_sequence = sequence_plan.commit_seq;
            let apply_op_count = apply_ops.len();
            Self::apply_prevalidated_transaction_ops(
                state,
                apply_ops,
                effective_durability,
                last_sequence,
                apply_op_count,
            );
            drop(memory_growth);
            state.record_applied_transaction(sequence_plan.cf_id, last_sequence);

            tracing::trace!(
                txn_id = sequence_plan.txn_id,
                last_sequence,
                apply_op_count,
                "WAL transaction apply"
            );

            let deferred = matches!(
                effective_durability,
                DurabilityPolicy::Batched | DurabilityPolicy::CloudAsync
            );
            results.push(TransactionAppendResult {
                request_id,
                last_sequence,
                op_count: apply_op_count,
                deferred,
            });
        }

        PreparedGroupOutcome {
            applied: results,
            failure: None,
        }
    }

    fn append_prepared_group_wal(
        &mut self,
        state: &mut RuntimeState,
        prepared: &[PreparedTransactionAppend],
        strict: bool,
    ) -> MidgeResult<()> {
        // The selected journal owns its frame reservation until the worker
        // settles the append, including after a caller timeout.
        let _workspace = if self.writer().is_some() && state.wal.selected.is_none() {
            state
                .memory
                .as_ref()
                .map(|memory| {
                    let bytes = prepared.iter().fold(0usize, |total, unit| {
                        total.saturating_add(unit.wal_batch.total_wal_bytes)
                    });
                    memory
                        .wal
                        .reserve(bytes.saturating_mul(2), "WAL serialization buffers")
                })
                .transpose()?
        } else {
            None
        };
        let group = if strict {
            self.begin_strict_writer_group(state)?
        } else {
            None
        };
        let prevalidated = group.is_some() || self.validate_writer_admission(state)?;
        let group = if state.wal.selected.is_some()
            && prepared.iter().any(|unit| unit.wal_batch.unit.is_some())
        {
            self.append_journal_group(state, prepared, group, prevalidated)?
        } else {
            self.append_prepared_transaction_batches(state, prepared, group.as_ref())?;
            group
        };
        if strict {
            let last_sequence = prepared
                .last()
                .map_or(state.sequence, |unit| unit.sequence_plan.commit_seq);
            // The root covers append, fsync and ledger evidence, then leaves
            // before applying any unit or starting a lease transition.
            self.sync_authority_prevalidated = prevalidated;
            let result =
                self.apply_strict_group_durability_with_group(state, last_sequence, group.as_ref());
            self.sync_authority_prevalidated = false;
            if let Err(error) = result {
                return Err(Self::group_durability_error(
                    &prepared.iter().collect::<Vec<_>>(),
                    error,
                ));
            }
        }
        Ok(())
    }

    pub(super) fn begin_strict_writer_group(
        &mut self,
        state: &mut RuntimeState,
    ) -> MidgeResult<Option<cntryl_midge_durability::lease::WriterEffectGroup>> {
        let acquired = self
            .writer()
            .and_then(cntryl_midge_durability::wal::WalWriter::writer_group_capability)
            .map(|writer| writer.begin_group(self.storage_io_timeout))
            .transpose();
        match acquired {
            Ok(group) => Ok(group),
            Err(error) => {
                if Self::is_authority_failure(&error) {
                    self.fence_with_cause(
                        state,
                        format!("WAL group admission authority validation failed: {error}"),
                        true,
                    );
                }
                // The group comes before the first append of its commits.
                Err(cntryl_midge_core::common::error::refuse_unqueued_commit(
                    error,
                ))
            }
        }
    }

    /// Fence the WAL for group units none of whose ops reached the memtables.
    /// The error for group units a durability step failed before any of
    /// them was applied: outcome unknown when their frames are appended.
    fn group_durability_error(
        unapplied: &[&PreparedTransactionAppend],
        error: MidgeError,
    ) -> MidgeError {
        let logged = unapplied
            .iter()
            .any(|prepared| prepared.wal_batch.unit.is_some());
        cntryl_midge_core::common::error::classify_commit_error(error, !logged)
    }

    fn fail_unapplied_group(
        &mut self,
        state: &mut RuntimeState,
        unapplied: &[&PreparedTransactionAppend],
        error: MidgeError,
    ) -> MidgeError {
        let logged = unapplied
            .iter()
            .any(|prepared| prepared.wal_batch.unit.is_some());
        let plans = unapplied
            .iter()
            .map(|prepared| &prepared.sequence_plan)
            .collect::<Vec<_>>();
        self.fail_unapplied_transactions(
            state,
            &plans,
            super::UnappliedOutcome {
                logged,
                partly_applied: false,
            },
            error,
        )
    }

    fn validate_transaction_preconditions(
        state: &RuntimeState,
        counters: Option<std::sync::Arc<crate::diagnostics::RuntimeDiagnostics>>,
        validation: TransactionValidation<'_>,
        overlay: &super::StagedWriteOverlay,
        proof: Option<&super::CommitValidationProof>,
    ) -> MidgeResult<()> {
        let TransactionValidation {
            ops,
            assertions,
            start_sequence,
            conflict_policy,
        } = validation;
        // One snapshot per family serves conflict checks and assertions.
        let mut snapshots = super::transaction_state::ValidationSnapshots::with_proof(
            state, counters, overlay, proof,
        );
        if matches!(
            conflict_policy,
            crate::runtime::ConflictPolicy::AbortOnWriteConflict
        ) {
            let start_sequence = start_sequence.ok_or_else(|| {
                MidgeError::InvalidArgument(
                    "AbortOnWriteConflict requires transaction start_sequence".to_string(),
                )
            })?;
            Self::ensure_no_write_conflicts(state, &mut snapshots, ops, start_sequence)?;
        }

        // Assertions are enforced regardless of ConflictPolicy: an explicit
        // assertion is a stronger guarantee than the ambient policy, so even
        // LastWriteWins transactions must not silently pass a stale assert.
        if !assertions.is_empty() {
            let start_sequence = start_sequence.ok_or_else(|| {
                MidgeError::InvalidArgument(
                    "assert_value requires transaction start_sequence".to_string(),
                )
            })?;
            Self::ensure_no_assertion_conflicts(state, &mut snapshots, assertions, start_sequence)?;
        }

        let mut intents = Vec::with_capacity(ops.len());
        let mut key_exists_after_intents =
            |cf_id: cntryl_midge_core::types::ColumnFamilyId,
             key: &[u8],
             intents: &[TransactionIntent<'_>]| {
                for intent in intents.iter().rev() {
                    match intent {
                        TransactionIntent::Point {
                            cf_id: intent_cf,
                            key: intent_key,
                            exists,
                        } if *intent_cf == cf_id && *intent_key == key => return Ok(*exists),
                        TransactionIntent::Range {
                            cf_id: intent_cf,
                            start,
                            end,
                        } if *intent_cf == cf_id && *start <= key && key < *end => {
                            return Ok(false)
                        }
                        _ => {}
                    }
                }
                Self::key_exists(&mut snapshots, cf_id, key)
            };

        for op in ops {
            match op {
                crate::runtime::TransactionOp::Put {
                    cf_id,
                    key,
                    insert_only: false,
                    ..
                } => intents.push(TransactionIntent::Point {
                    cf_id: *cf_id,
                    key: key.as_ref(),
                    exists: true,
                }),
                crate::runtime::TransactionOp::Delete { cf_id, key } => {
                    intents.push(TransactionIntent::Point {
                        cf_id: *cf_id,
                        key: key.as_ref(),
                        exists: false,
                    });
                }
                crate::runtime::TransactionOp::DeleteRange {
                    cf_id,
                    start_key,
                    end_key,
                } => intents.push(TransactionIntent::Range {
                    cf_id: *cf_id,
                    start: start_key.as_ref(),
                    end: end_key.as_ref(),
                }),
                crate::runtime::TransactionOp::Put {
                    cf_id,
                    key,
                    insert_only: true,
                    ..
                } => {
                    if key_exists_after_intents(*cf_id, key, &intents)? {
                        return Err(MidgeError::InvalidArgument(
                            "key already exists".to_string(),
                        ));
                    }
                    intents.push(TransactionIntent::Point {
                        cf_id: *cf_id,
                        key: key.as_ref(),
                        exists: true,
                    });
                }
            }
        }
        Ok(())
    }

    fn admit_transaction_family(
        state: &RuntimeState,
        ops: &[crate::runtime::TransactionOp],
        preparation: Option<&BufferedPreparation>,
    ) -> MidgeResult<u32> {
        use crate::runtime::transaction_spill::op_cf_id;
        let ensure_exists = |cf_id| {
            if state.column_families.contains_key(&cf_id) {
                Ok(())
            } else {
                Err(MidgeError::InvalidArgument(format!(
                    "column family {cf_id} does not exist"
                )))
            }
        };
        let family = if let Some(prepared) = preparation {
            ensure_exists(prepared.family)?;
            prepared.family
        } else {
            for op in ops {
                ensure_exists(op_cf_id(op))?;
            }
            Self::transaction_family(ops.iter().map(op_cf_id))?
        };
        Self::ensure_family_accepts_writes(state, family)?;
        Ok(family)
    }

    /// The one column family a transaction's operations write. A transaction
    /// is per family (#843): its WAL frames carry that family, and replay
    /// rejects an operation from another one.
    ///
    /// # Errors
    ///
    /// `InvalidArgument` when the operations span families.
    pub(super) fn transaction_family(
        mut families: impl Iterator<Item = cntryl_midge_core::types::ColumnFamilyId>,
    ) -> MidgeResult<cntryl_midge_core::types::ColumnFamilyId> {
        let first = families.next().unwrap_or_default();
        match families.find(|cf_id| *cf_id != first) {
            Some(other) => Err(MidgeError::InvalidArgument(format!(
                "a transaction writes one column family; it holds operations for {first} and {other}"
            ))),
            None => Ok(first),
        }
    }

    fn transaction_sequences(operations: usize) -> Option<u64> {
        // Begin, one sequence per operation, then commit.
        u64::try_from(operations).ok()?.checked_add(2)
    }

    fn required_grant(
        last: u64,
        prefix: SelectedWalPrefix,
        count: u64,
    ) -> Option<SelectedWalPrefix> {
        use cntryl_midge_durability::wal::sequence::{allocate, Allocation, RESERVATION_BLOCK};
        match allocate(last, prefix.sequence_limit, count)? {
            Allocation::Ready(_) => None,
            Allocation::NeedsReservation { through } => Some(SelectedWalPrefix {
                sequence_limit: through.saturating_add(RESERVATION_BLOCK).min(u64::MAX - 1),
                ..prefix
            }),
        }
    }

    pub(in crate::runtime) fn private_grant_for(
        state: &RuntimeState,
        operations: usize,
    ) -> Option<SelectedWalPrefix> {
        state.wal.cloud_owner()?;
        if operations == 0 {
            return None;
        }
        Self::required_grant(
            state.sequence,
            state.wal.selected?,
            Self::transaction_sequences(operations)?,
        )
    }

    pub(super) fn allocate_transaction_sequences(
        &self,
        state: &mut RuntimeState,
        ops_count: usize,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> MidgeResult<TxnSequencePlan> {
        debug_assert!(
            ops_count > 0,
            "append_transaction requires at least one operation"
        );
        let count = Self::transaction_sequences(ops_count).ok_or_else(|| {
            MidgeError::ResourceLimit("transaction operation count exceeds sequence space".into())
        })?;
        self.ensure_sequence_reservation(state, count)?;
        let range = state.allocate_sequences(count)?;
        let txn_id = match state.next_txn_id() {
            Ok(txn_id) => txn_id,
            Err(error) => {
                state.release_sequences(&range);
                return Err(error);
            }
        };
        let begin_seq = *range.start();
        Ok(TxnSequencePlan {
            txn_id,
            cf_id,
            begin_seq,
            first_op_seq: begin_seq + 1,
            commit_seq: *range.end(),
        })
    }

    fn ensure_sequence_reservation(&self, state: &mut RuntimeState, count: u64) -> MidgeResult<()> {
        let Some(writer) = self.writer() else {
            return Ok(());
        };
        let Some(prefix) = writer.selected_prefix() else {
            return Ok(());
        };
        if prefix.writer_epoch != self.current_epoch
            || state.wal.selected.is_some_and(|active| active != prefix)
            || state.sequence < prefix.through
        {
            return Err(MidgeError::Fenced(
                "journal allocation authority changed".into(),
            ));
        }
        state.wal.selected = Some(prefix);
        if let Some(grant) = Self::required_grant(state.sequence, prefix, count) {
            if state.wal.cloud_owner().is_some() {
                return Err(MidgeError::WriteStall(
                    "private WAL awaits a shared reservation".into(),
                ));
            }
            let confirmed = writer
                .reserve_sequences(grant.sequence_limit, self.storage_io_timeout)
                .ok_or_else(|| MidgeError::Busy("journal reservation unavailable".into()))??;
            if confirmed.sequence_limit < state.sequence.saturating_add(count)
                || confirmed
                    != (SelectedWalPrefix {
                        sequence_limit: confirmed.sequence_limit,
                        ..prefix
                    })
            {
                return Err(MidgeError::Fenced(
                    "journal reservation receipt mismatch".into(),
                ));
            }
            state.wal.selected = Some(confirmed);
        }
        Ok(())
    }

    fn build_transaction_wal_batch(
        &mut self,
        state: &RuntimeState,
        ops: Vec<crate::runtime::TransactionOp>,
        sequence_plan: &TxnSequencePlan,
        effective_durability: DurabilityPolicy,
    ) -> MidgeResult<(Vec<TransactionApplyOp>, TxnWalBatch)> {
        let skip_wal = matches!(effective_durability, DurabilityPolicy::BestEffort);
        let encode_wal = !skip_wal && self.writer().is_some();
        let apply_ops = Self::build_apply_ops(
            ops,
            sequence_plan.first_op_seq,
            sequence_plan.txn_id,
            state.observed_time_millis(),
        );
        let unit = self.build_transaction_batch_unit(sequence_plan, &apply_ops, encode_wal)?;
        let total_wal_bytes = unit.as_ref().map_or(
            Ok(0),
            cntryl_midge_durability::wal::sequenced::SequencedWalUnit::frame_size_bound,
        )?;
        let pending_wal_records = usize::from(!skip_wal);
        Ok((
            apply_ops,
            TxnWalBatch {
                unit,
                total_wal_bytes,
                pending_wal_records,
            },
        ))
    }

    fn build_transaction_batch_unit(
        &self,
        sequence_plan: &TxnSequencePlan,
        apply_ops: &[TransactionApplyOp],
        encode_wal: bool,
    ) -> MidgeResult<Option<cntryl_midge_durability::wal::sequenced::SequencedWalUnit>> {
        if !encode_wal {
            return Ok(None);
        }
        let unit = cntryl_midge_durability::wal::sequenced::SequencedWalUnit {
            txn_id: sequence_plan.txn_id,
            begin_sequence: sequence_plan.begin_seq,
            commit_sequence: sequence_plan.commit_seq,
            cf_id: sequence_plan.cf_id,
            operations: apply_ops
                .iter()
                .map(|op| op.wal_record(sequence_plan.txn_id))
                .collect(),
        };
        let payload_len = unit.nested_payload_len()?;
        let frame_bound = unit.frame_size_bound()?;
        // Writing the frame would refuse a record above the limit as well, but
        // after the append began, and that stops the writer.
        if payload_len > WAL_MAX_VALUE_LEN
            || frame_bound > WAL_FRAME_HEADER_LEN + WAL_MAX_RECORD_LEN
        {
            return Err(MidgeError::ResourceLimit(format!(
                "transaction batch {} encodes to {} bytes; WAL replay accepts at most {} bytes",
                sequence_plan.txn_id,
                frame_bound - WAL_FRAME_HEADER_LEN,
                WAL_MAX_RECORD_LEN
            )));
        }

        let decoded_bound = cntryl_midge_durability::wal::encoding::txn_batch_decoded_bound(
            payload_len,
            apply_ops.len(),
        );
        // Replay rejects the batch if either its frame or its decoded
        // allocation exceeds the budget; check the larger of the two.
        self.ensure_replayable_transaction(frame_bound.max(decoded_bound))?;
        Ok(Some(unit))
    }

    pub(super) fn append_prepared_transaction_batches(
        &mut self,
        state: &mut RuntimeState,
        prepared_transactions: &[PreparedTransactionAppend],
        group: Option<&cntryl_midge_durability::lease::WriterEffectGroup>,
    ) -> MidgeResult<()> {
        let mut records = Vec::with_capacity(prepared_transactions.len());
        let mut total_wal_bytes = 0usize;
        let mut pending_wal_records = 0usize;

        for prepared in prepared_transactions {
            if let Some(unit) = prepared.wal_batch.unit.as_ref() {
                records.push(unit.encode_record()?);
            }
            total_wal_bytes += prepared.wal_batch.total_wal_bytes;
            pending_wal_records += prepared.wal_batch.pending_wal_records;
        }

        if records.is_empty() {
            state.wal.pending_writes += pending_wal_records;
            self.pending_sync_count += pending_wal_records;
            return Ok(());
        }

        if self.writer().is_some() {
            #[cfg(feature = "failpoints")]
            Self::prepared_append_failpoints(prepared_transactions)?;
            #[cfg(not(feature = "failpoints"))]
            Self::prepared_append_failpoints(prepared_transactions);
        }

        let admitted = self.admit_wal_records(state, &records)?;
        let previous_position = self
            .writer()
            .map_or(0, cntryl_midge_durability::wal::WalWriter::current_pos);

        if let Err(error) = self.ensure_lease_validity() {
            self.settle_wal_append(admitted, previous_position);
            return Err(error);
        }
        if let Some(writer) = self.writer_mut() {
            let append_start = Instant::now();
            let append_result = match group {
                Some(group) => writer
                    .writer_group_capability()
                    .ok_or_else(|| {
                        MidgeError::Internal("strict WAL group lost its writer capability".into())
                    })?
                    .append_batch_in_group(&records, group),
                None => writer.append_batch_accounted(&records),
            };
            if let Err(failure) = append_result {
                let refused = failure.refused;
                let error = self.settle_failed_wal_append(admitted, failure);
                if refused {
                    return Err(error);
                }
                self.fence_transition(state, format!("WAL batch append failed: {error}"));
                // One write carries every unit's frames. When it may have
                // left some of them in the file, replay may apply them.
                return Err(error);
            }
            self.settle_wal_append(admitted, previous_position);
            self.finish_append_instrumentation(total_wal_bytes as u64, append_start.elapsed());
            if let Err(error) = WalTransitionBoundary::AfterAppendBeforeAccounting.check() {
                self.fence_transition(state, error.to_string());
                return Err(Self::appended_unit_error(error));
            }
            cntryl_midge_core::failpoints::fail_point!(
                "midge::wal::after_append_batch_before_sync"
            );
        }

        state.wal.pending_writes += pending_wal_records;
        state.wal.appended_bytes = state
            .wal
            .appended_bytes
            .saturating_add(total_wal_bytes as u64);
        self.pending_sync_count += pending_wal_records;
        self.bytes_since_sync += total_wal_bytes;
        Ok(())
    }

    #[cfg(feature = "failpoints")]
    pub(super) fn prepared_append_failpoints(
        prepared_transactions: &[PreparedTransactionAppend],
    ) -> MidgeResult<()> {
        let _ = prepared_transactions;
        cntryl_midge_core::failpoints::fail_point!(
            "midge::wal::inject_no_space_on_txn_append_batch",
            Self::should_inject_txn_append_batch_no_space(prepared_transactions),
            |_| Err(MidgeError::NoSpace(
                "failpoint: no space on transaction batch append".into()
            ))
        );
        cntryl_midge_core::failpoints::fail_point!(
            "midge::wal::inject_no_space_on_txn_commit_append",
            |_| Err(MidgeError::NoSpace(
                "failpoint: no space on transaction batch append".into()
            ))
        );
        cntryl_midge_core::failpoints::fail_point!(
            "midge::wal::txn_after_ops_append_before_commit"
        );
        Ok(())
    }

    #[cfg(not(feature = "failpoints"))]
    pub(super) fn prepared_append_failpoints(_prepared_transactions: &[PreparedTransactionAppend]) {
    }

    #[cfg(all(test, feature = "failpoints"))]
    fn should_inject_txn_append_batch_no_space(
        prepared_transactions: &[PreparedTransactionAppend],
    ) -> bool {
        let target_request_id =
            TXN_APPEND_BATCH_NO_SPACE_FAILPOINT_REQUEST_ID.load(Ordering::SeqCst);
        target_request_id != TXN_APPEND_BATCH_NO_SPACE_FAILPOINT_DISABLED_REQUEST_ID
            && prepared_transactions
                .iter()
                .any(|prepared| prepared.request_id == target_request_id)
    }

    #[cfg(all(not(test), feature = "failpoints"))]
    fn should_inject_txn_append_batch_no_space(
        _prepared_transactions: &[PreparedTransactionAppend],
    ) -> bool {
        true
    }
}
