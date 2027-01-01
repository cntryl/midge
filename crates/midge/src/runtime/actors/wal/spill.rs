use cntryl_midge_core::common::ResourceLimitReason;
// Responsibilities for this WAL actor slice stay within the actor namespace.
use super::TransactionApplyOp;
use super::{TxnSequencePlan, WalActor};
use crate::runtime::state::RuntimeState;
use crate::runtime::wal_transition_boundary::WalTransitionBoundary;
use bytes::Bytes;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_durability::wal::DurabilityPolicy;
use cntryl_midge_durability::wal::{WalOpKind, WalRecord};
use std::time::Instant;

struct SpilledTransactionContext<'a> {
    source: &'a crate::runtime::transaction_spill::TransactionOpSource,
    sequence_plan: &'a TxnSequencePlan,
    effective_durability: DurabilityPolicy,
    commit_time_millis: u64,
    memory: Option<&'a ResourceBudget>,
}

impl WalActor {
    fn reserve_spilled_memtable(
        state: &mut RuntimeState,
        source: &crate::runtime::transaction_spill::TransactionOpSource,
        family: u32,
        memory: Option<&ResourceBudget>,
    ) -> MidgeResult<Option<crate::runtime::memory::MemtableGrowth>> {
        if state.memory.is_none() {
            return Ok(None);
        }
        let mut growth = crate::runtime::memory::MemtableGrowthBound::default();
        source.for_each_bounded(memory, |_, operation| {
            growth.add(&operation);
            Ok(())
        })?;
        growth.reserve(state, family)
    }

    /// Replay buffer bytes a split-marker transaction needs, charged with the
    /// same accounting streaming replay uses.
    pub(super) fn spilled_replay_bytes(
        source: &crate::runtime::transaction_spill::TransactionOpSource,
        memory: Option<&ResourceBudget>,
    ) -> MidgeResult<usize> {
        let mut replay_bytes =
            cntryl_midge_durability::wal::recovery::streaming::pending_txn_overhead_bytes();
        source.for_each_bounded(memory, |_, op| {
            replay_bytes = replay_bytes
                .saturating_add(crate::runtime::transaction_spill::pending_op_bytes(&op));
            Ok(())
        })?;
        Ok(replay_bytes)
    }

    /// Stream a spilled transaction through split WAL markers without
    /// reconstructing its complete write set in memory.
    #[cfg(test)]
    pub(crate) fn append_spilled_transaction(
        &mut self,
        state: &mut RuntimeState,
        source: &crate::runtime::transaction_spill::TransactionOpSource,
        params: &super::SpilledTransactionAppendParams,
    ) -> MidgeResult<(u64, usize, bool)> {
        self.append_spilled_transaction_with_proof(state, source, params, None)
    }

    pub(crate) fn append_spilled_transaction_with_proof(
        &mut self,
        state: &mut RuntimeState,
        source: &crate::runtime::transaction_spill::TransactionOpSource,
        params: &super::SpilledTransactionAppendParams,
        proof: Option<&super::SpilledValidationProof>,
    ) -> MidgeResult<(u64, usize, bool)> {
        self.ensure_lease_validity()?;
        let Some(cf_id) =
            self.validate_spilled_preconditions(state, source, params, proof, None)?
        else {
            return Ok((state.applied_sequence, 0, false));
        };
        let request_id = params.request_id;
        let durability_policy = params.durability_policy;
        Self::ensure_family_accepts_writes(state, cf_id)?;

        let effective_durability = durability_policy.unwrap_or(self.durability_policy);
        self.ensure_write_durability_available(state, effective_durability)?;
        if self.max_replayable_txn_bytes.is_some() {
            self.ensure_replayable_transaction(Self::spilled_replay_bytes(source, None)?)?;
        }
        let _memory_growth = Self::reserve_spilled_memtable(state, source, cf_id, None)?;
        // Synchronous spills bypass the strict pipeline's admission check.
        // Refuse a busy writer before queuing the WAL receiver or its rows.
        if effective_durability != DurabilityPolicy::BestEffort {
            self.validate_writer_admission(state)?;
        }
        let (append_reservation, append_memory) =
            Self::reserve_spilled_append(state, source, effective_durability)?;
        let sequence_plan = self.allocate_transaction_sequences(state, source.len(), cf_id)?;
        let commit_time_millis = state.observed_time_millis();
        let op_bytes = Self::preflight_spilled_ops(
            state,
            &SpilledTransactionContext {
                source,
                sequence_plan: &sequence_plan,
                effective_durability,
                commit_time_millis,
                memory: append_memory.as_ref(),
            },
        )?;
        cntryl_midge_core::failpoints::fail_point!("midge::wal::after_spilled_preparation");
        self.ensure_lease_validity()?;
        let admitted =
            self.admit_spilled_wal(state, &sequence_plan, effective_durability, op_bytes)?;
        let previous_position = self
            .writer()
            .map_or(0, cntryl_midge_durability::wal::WalWriter::current_pos);
        let mut wal_may_have_changed = false;
        let append_result = self.append_spilled_wal_records(
            request_id,
            &SpilledTransactionContext {
                source,
                sequence_plan: &sequence_plan,
                effective_durability,
                commit_time_millis,
                memory: append_memory.as_ref(),
            },
            &mut wal_may_have_changed,
            None,
            append_reservation,
        );
        // An ambiguous writer failure may still land bytes after it returns.
        // Keep the full reservation until restart reconciles the poisoned WAL;
        // its current position is not proof of the final physical footprint.
        if append_result.is_ok() || !wal_may_have_changed {
            self.settle_wal_append(admitted, previous_position);
        }
        let (wal_bytes, wal_records) = match append_result {
            Ok(result) => result,
            Err(error) => {
                if wal_may_have_changed {
                    self.fence_transition(
                        state,
                        format!("spilled transaction WAL append failed: {error}"),
                    );
                }
                return Err(cntryl_midge_core::common::error::classify_commit_error(
                    error,
                    !wal_may_have_changed,
                ));
            }
        };
        state.wal.pending_writes = state.wal.pending_writes.saturating_add(wal_records);
        state.wal.appended_bytes = state.wal.appended_bytes.saturating_add(wal_bytes as u64);
        self.pending_sync_count = self.pending_sync_count.saturating_add(wal_records);
        self.bytes_since_sync = self.bytes_since_sync.saturating_add(wal_bytes);

        self.make_durable_and_apply_spill(
            state,
            source,
            &sequence_plan,
            (effective_durability, commit_time_millis),
            wal_records > 0,
        )?;

        let deferred = matches!(
            effective_durability,
            DurabilityPolicy::Batched | DurabilityPolicy::CloudAsync
        );
        tracing::trace!(
            txn_id = sequence_plan.txn_id,
            last_sequence = sequence_plan.commit_seq,
            apply_op_count = source.len(),
            "streamed spilled WAL transaction apply"
        );
        Ok((sequence_plan.commit_seq, source.len(), deferred))
    }

    /// A refusal after the first record would leave a torn append and fence
    /// the WAL, so take the memory for every record first.
    fn reserve_spilled_append(
        state: &RuntimeState,
        source: &crate::runtime::transaction_spill::TransactionOpSource,
        policy: DurabilityPolicy,
    ) -> MidgeResult<(Option<ResourceReservation>, Option<ResourceBudget>)> {
        if policy == DurabilityPolicy::BestEffort {
            return Ok((None, None));
        }
        let bound = source.streaming_memory_bound()?;
        let wal = state.memory.as_ref().map_or_else(
            || ResourceBudget::new(bound),
            |memory| memory.wal.child(bound),
        );
        let (reservation, memory) = source.reserve_append_workspace(&wal)?;
        Ok((Some(reservation), Some(memory)))
    }

    /// Append a Strict spill without waiting for its physical sync or applying
    /// it. The caller retains the source and returned metadata until the
    /// ticketed sync receipt commits.
    pub(crate) fn append_spilled_strict_for_pipeline(
        &mut self,
        state: &mut RuntimeState,
        source: &crate::runtime::transaction_spill::TransactionOpSource,
        params: &super::SpilledTransactionAppendParams,
        proof: Option<&super::SpilledValidationProof>,
        group: Option<&cntryl_midge_durability::lease::WriterEffectGroup>,
        memory: &ResourceBudget,
    ) -> MidgeResult<super::PreparedSpilledAppend> {
        self.ensure_lease_validity()?;
        let Some(cf_id) =
            self.validate_spilled_preconditions(state, source, params, proof, Some(memory))?
        else {
            return Err(MidgeError::InvalidArgument(
                "an empty strict spill has no asynchronous WAL work".into(),
            ));
        };
        let request_id = params.request_id;
        let effective_durability = params.durability_policy.unwrap_or(self.durability_policy);
        if effective_durability != DurabilityPolicy::Strict {
            return Err(MidgeError::InvalidArgument(
                "the spilled WAL pipeline accepts Strict transactions only".into(),
            ));
        }
        Self::ensure_family_accepts_writes(state, cf_id)?;
        self.ensure_write_durability_available(state, effective_durability)?;
        if self.max_replayable_txn_bytes.is_some() {
            self.ensure_replayable_transaction(Self::spilled_replay_bytes(source, Some(memory))?)?;
        }
        let memory_growth = Self::reserve_spilled_memtable(state, source, cf_id, Some(memory))?;
        let (append_reservation, append_memory) = source.reserve_append_workspace(memory)?;
        let sequence_plan = self.allocate_transaction_sequences(state, source.len(), cf_id)?;
        let commit_time_millis = state.observed_time_millis();
        let op_bytes = Self::preflight_spilled_ops(
            state,
            &SpilledTransactionContext {
                source,
                sequence_plan: &sequence_plan,
                effective_durability,
                commit_time_millis,
                memory: Some(&append_memory),
            },
        )?;
        cntryl_midge_core::failpoints::fail_point!("midge::wal::after_spilled_preparation");
        self.ensure_lease_validity()?;
        let admitted =
            self.admit_spilled_wal(state, &sequence_plan, effective_durability, op_bytes)?;
        let previous_position = self
            .writer()
            .map_or(0, cntryl_midge_durability::wal::WalWriter::current_pos);
        let mut wal_may_have_changed = false;
        let append_result = self.append_spilled_wal_records(
            request_id,
            &SpilledTransactionContext {
                source,
                sequence_plan: &sequence_plan,
                effective_durability,
                commit_time_millis,
                memory: Some(&append_memory),
            },
            &mut wal_may_have_changed,
            group,
            Some(append_reservation),
        );
        if append_result.is_ok() || !wal_may_have_changed {
            self.settle_wal_append(admitted, previous_position);
        }
        let (wal_bytes, wal_records) = match append_result {
            Ok(result) => result,
            Err(error) => {
                if wal_may_have_changed {
                    self.fence_transition(
                        state,
                        format!("spilled transaction WAL append failed: {error}"),
                    );
                }
                return Err(cntryl_midge_core::common::error::classify_commit_error(
                    error,
                    !wal_may_have_changed,
                ));
            }
        };
        state.wal.pending_writes = state.wal.pending_writes.saturating_add(wal_records);
        state.wal.appended_bytes = state.wal.appended_bytes.saturating_add(wal_bytes as u64);
        self.pending_sync_count = self.pending_sync_count.saturating_add(wal_records);
        self.bytes_since_sync = self.bytes_since_sync.saturating_add(wal_bytes);
        Ok(super::PreparedSpilledAppend {
            request_id,
            last_sequence: sequence_plan.commit_seq,
            op_count: source.len(),
            touched_cfs: vec![cf_id],
            effective_durability,
            sequence_plan,
            commit_time_millis,
            logged: wal_records > 0,
            _memory_growth: memory_growth,
        })
    }

    /// Apply a previously synchronized spilled Strict transaction as one
    /// publication unit and advance the shared visibility cut only on success.
    pub(crate) fn apply_spilled_strict_after_pipeline_sync(
        &mut self,
        state: &mut RuntimeState,
        source: &crate::runtime::transaction_spill::TransactionOpSource,
        prepared: super::PreparedSpilledAppend,
        memory: &ResourceBudget,
    ) -> MidgeResult<(u64, usize, Vec<cntryl_midge_core::types::ColumnFamilyId>)> {
        let mut applied_ops = 0_usize;
        let context = SpilledTransactionContext {
            source,
            sequence_plan: &prepared.sequence_plan,
            effective_durability: prepared.effective_durability,
            commit_time_millis: prepared.commit_time_millis,
            memory: Some(memory),
        };
        if let Err(error) = self
            .ensure_lease_validity()
            .and_then(|()| self.apply_spilled_transaction_ops(state, &context, &mut applied_ops))
        {
            return Err(self.fail_unapplied_transactions(
                state,
                &[&prepared.sequence_plan],
                super::UnappliedOutcome {
                    logged: prepared.logged,
                    partly_applied: applied_ops > 0,
                },
                error,
            ));
        }
        state.record_applied_transaction(
            prepared.sequence_plan.cf_id,
            prepared.sequence_plan.commit_seq,
        );
        Ok((
            prepared.last_sequence,
            prepared.op_count,
            prepared.touched_cfs,
        ))
    }

    fn validate_spilled_preconditions(
        &self,
        state: &RuntimeState,
        source: &crate::runtime::transaction_spill::TransactionOpSource,
        params: &super::SpilledTransactionAppendParams,
        proof: Option<&super::SpilledValidationProof>,
        memory: Option<&ResourceBudget>,
    ) -> MidgeResult<Option<u32>> {
        if let Some(proof) = proof {
            let cf_id = proof.validate(state)?;
            return Ok((!source.is_empty()).then_some(cf_id));
        }
        if source.is_empty() {
            self.validate_assertion_only_spill(state, &params.assertions, params.start_sequence)?;
            return Ok(None);
        }
        Self::validate_spilled_transaction(
            state,
            self.read_diagnostics.clone(),
            source,
            &params.assertions,
            params.start_sequence,
            params.conflict_policy,
            memory,
        )
        .map(Some)
    }

    /// Make an appended spilled unit durable under its policy, then apply it.
    /// `logged` says whether its WAL frames were appended.
    fn make_durable_and_apply_spill(
        &mut self,
        state: &mut RuntimeState,
        source: &crate::runtime::transaction_spill::TransactionOpSource,
        sequence_plan: &TxnSequencePlan,
        (effective_durability, commit_time_millis): (DurabilityPolicy, u64),
        logged: bool,
    ) -> MidgeResult<()> {
        // A failed sync fences the WAL. None of the unit is in the memtables,
        // so replay keeps or drops it whole whatever frontier a later flush
        // publishes; an appended unit's outcome is unknown.
        self.apply_transaction_durability(state, effective_durability, sequence_plan)
            .map_err(|error| {
                cntryl_midge_core::common::error::classify_commit_error(error, !logged)
            })?;
        // The WAL now holds the unit and `state.sequence` is past its commit.
        // A lease that lapsed since is a failed apply.
        let mut applied_ops = 0_usize;
        let context = SpilledTransactionContext {
            source,
            sequence_plan,
            effective_durability,
            commit_time_millis,
            memory: None,
        };
        if let Err(error) = self
            .ensure_lease_validity()
            .and_then(|()| self.apply_spilled_transaction_ops(state, &context, &mut applied_ops))
        {
            return Err(self.fail_unapplied_transactions(
                state,
                &[sequence_plan],
                super::UnappliedOutcome {
                    logged,
                    partly_applied: applied_ops > 0,
                },
                error,
            ));
        }
        state.record_applied_transaction(sequence_plan.cf_id, sequence_plan.commit_seq);
        Ok(())
    }

    fn validate_assertion_only_spill(
        &self,
        state: &RuntimeState,
        assertions: &[crate::runtime::KeyAssertion],
        start_sequence: u64,
    ) -> MidgeResult<()> {
        // An assertion-only commit does not allocate sequences or append to the WAL.
        if assertions.is_empty() {
            return Ok(());
        }
        let mut snapshots = super::transaction_state::ValidationSnapshots::new(
            state,
            self.read_diagnostics.clone(),
        );
        Self::ensure_no_assertion_conflicts(state, &mut snapshots, assertions, start_sequence)
    }

    fn validate_spilled_transaction(
        state: &RuntimeState,
        diagnostics: Option<std::sync::Arc<crate::diagnostics::RuntimeDiagnostics>>,
        source: &crate::runtime::transaction_spill::TransactionOpSource,
        assertions: &[crate::runtime::KeyAssertion],
        start_sequence: u64,
        conflict_policy: crate::runtime::ConflictPolicy,
        memory: Option<&ResourceBudget>,
    ) -> MidgeResult<cntryl_midge_core::types::ColumnFamilyId> {
        // A transaction writes one family; check before anything is read.
        let mut families = Vec::new();
        source.for_each_bounded(memory, |_, op| {
            let cf_id = crate::runtime::transaction_spill::op_cf_id(&op);
            if !families.contains(&cf_id) {
                families.push(cf_id);
            }
            Ok(())
        })?;
        let family = Self::transaction_family(families.into_iter())?;
        // Assertions are enforced regardless of ConflictPolicy — see the
        // in-memory counterpart in validate_transaction_preconditions.
        // One snapshot per family serves assertions and conflict checks.
        let mut snapshots = super::transaction_state::ValidationSnapshots::new(state, diagnostics);
        if !assertions.is_empty() {
            Self::ensure_no_assertion_conflicts(state, &mut snapshots, assertions, start_sequence)?;
        }

        let mut expected_ordinal = 0_u64;
        source.for_each_bounded(memory, |ordinal, op| {
            if ordinal != expected_ordinal {
                return Err(MidgeError::Corruption(format!(
                    "transaction spill ordinal {ordinal} is out of order; expected {expected_ordinal}"
                )));
            }
            expected_ordinal = expected_ordinal.saturating_add(1);
            let cf_id = crate::runtime::transaction_spill::op_cf_id(&op);
            if !state.column_families.contains_key(&cf_id) {
                return Err(MidgeError::InvalidArgument(format!(
                    "column family {cf_id} does not exist"
                )));
            }

            if matches!(
                conflict_policy,
                crate::runtime::ConflictPolicy::AbortOnWriteConflict
            ) {
                Self::ensure_no_write_conflict_for_op(state, &mut snapshots, &op, start_sequence)?;
            }

            if let crate::runtime::TransactionOp::Put {
                cf_id,
                key,
                insert_only: true,
                ..
            } = &op
            {
                let exists = match source.latest_before_bounded(ordinal, key, memory)? {
                    Some(crate::runtime::transaction_spill::IntentLookup::Present(_)) => true,
                    Some(crate::runtime::transaction_spill::IntentLookup::Deleted) => false,
                    None => Self::key_exists(&mut snapshots, *cf_id, key)?,
                };
                if exists {
                    return Err(MidgeError::InvalidArgument(
                        "key already exists".to_string(),
                    ));
                }
            }
            Ok(())
        })?;
        if usize::try_from(expected_ordinal).unwrap_or(usize::MAX) != source.len() {
            return Err(MidgeError::Corruption(
                "transaction spill operation count does not match its header".to_string(),
            ));
        }
        Ok(family)
    }

    fn ensure_no_write_conflict_for_op(
        state: &RuntimeState,
        snapshots: &mut super::transaction_state::ValidationSnapshots<'_>,
        op: &crate::runtime::TransactionOp,
        start_sequence: u64,
    ) -> MidgeResult<()> {
        state.ensure_conflict_history(
            crate::runtime::transaction_spill::op_cf_id(op),
            start_sequence,
        )?;
        match op {
            crate::runtime::TransactionOp::Put { cf_id, key, .. }
            | crate::runtime::TransactionOp::Delete { cf_id, key } => {
                if Self::latest_key_sequence(snapshots, *cf_id, key)?
                    .is_some_and(|sequence| sequence > start_sequence)
                    || state
                        .latest_covering_delete_range_sequence(*cf_id, key)
                        .is_some_and(|sequence| sequence > start_sequence)
                {
                    state
                        .diagnostics
                        .record(cntryl_midge_core::telemetry::Metrics::record_write_conflict_point);
                    return Err(MidgeError::WriteConflict(format!(
                        "key conflict on cf {cf_id} for key {key:?} after tx start {start_sequence}"
                    )));
                }
            }
            crate::runtime::TransactionOp::DeleteRange {
                cf_id,
                start_key,
                end_key,
            } => {
                if Self::any_range_sequence_after(
                    snapshots,
                    *cf_id,
                    start_key,
                    end_key,
                    start_sequence,
                )?
                .is_some()
                    || state
                        .latest_overlapping_delete_range_sequence(*cf_id, start_key, end_key)
                        .is_some_and(|sequence| sequence > start_sequence)
                {
                    state
                        .diagnostics
                        .record(cntryl_midge_core::telemetry::Metrics::record_write_conflict_range);
                    return Err(MidgeError::WriteConflict(format!(
                        "range conflict on cf {cf_id} for [{start_key:?}, {end_key:?}) after tx start {start_sequence}"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Refuse an operation that cannot be applied or logged before the first
    /// frame is written. Return the checked frame sizes for cloud admission
    /// so it uses the same compression decision without reading the spill again.
    fn preflight_spilled_ops(
        state: &RuntimeState,
        context: &SpilledTransactionContext<'_>,
    ) -> MidgeResult<u64> {
        let plan = context.sequence_plan;
        let mut bytes = 0_u64;
        let mut previous = state.applied_sequence;
        context
            .source
            .for_each_bounded(context.memory, |ordinal, op| {
                let sequence = plan.first_op_seq.checked_add(ordinal).ok_or_else(|| {
                    MidgeError::resource_limit(
                        ResourceLimitReason::Exhausted,
                        "transaction spill sequence allocation overflow".into(),
                    )
                })?;
                let op = TransactionApplyOp::from_source(op, sequence, context.commit_time_millis);
                if context.effective_durability != DurabilityPolicy::BestEffort {
                    if state.manifest.is_selected() {
                        let last = sequence.checked_add(1) == Some(plan.commit_seq);
                        let size = cntryl_midge_durability::selection::wal::spill_frame_len(
                            &op.spill_row(),
                            last,
                        )?;
                        bytes = bytes.checked_add(size as u64).ok_or_else(|| {
                            MidgeError::resource_limit(
                                ResourceLimitReason::OverCapacity,
                                "WAL transaction size overflow".into(),
                            )
                        })?;
                    } else {
                        bytes = Self::add_spilled_frame(bytes, &op.wal_record(plan.txn_id))?;
                    }
                }
                previous = Self::preflight_op(state, &op, previous)?;
                Ok(())
            })?;
        Ok(bytes)
    }

    /// The size bound ignores compression, so an entry above it is encoded to
    /// find out. Only the last few sizes that entry admission accepts get there.
    fn add_spilled_frame(bytes: u64, record: &WalRecord) -> MidgeResult<u64> {
        use cntryl_midge_durability::wal::{encoding, frame};
        let size = if let Ok(bound) = encoding::record_frame_size_bound(record) {
            bound
        } else {
            let encoded = encoding::encode(record)?.len();
            frame::encoded_frame_len(encoded).map_err(|_| {
                MidgeError::resource_limit(
                    ResourceLimitReason::TransactionTooLarge {
                        bytes: encoded,
                        limit: frame::WAL_MAX_RECORD_LEN,
                    },
                    format!(
                    "an entry encodes to a WAL record of {encoded} bytes; the largest is {} bytes",
                    frame::WAL_MAX_RECORD_LEN
                ),
                )
            })?
        };
        bytes
            .checked_add(u64::try_from(size).unwrap_or(u64::MAX))
            .ok_or_else(|| {
                MidgeError::resource_limit(
                    ResourceLimitReason::OverCapacity,
                    "WAL transaction size overflow".into(),
                )
            })
    }

    /// Add the envelope to the checked operation sizes before reserving the unit.
    fn admit_spilled_wal(
        &self,
        state: &RuntimeState,
        plan: &TxnSequencePlan,
        durability: DurabilityPolicy,
        mut bytes: u64,
    ) -> MidgeResult<u64> {
        let Some(storage) = self
            .storage_budget
            .as_ref()
            .filter(|_| self.writer().is_some() && durability != DurabilityPolicy::BestEffort)
        else {
            return Ok(0);
        };
        if !state.manifest.is_selected() {
            for (kind, sequence) in [
                (WalOpKind::TxnBegin, plan.begin_seq),
                (WalOpKind::TxnCommit, plan.commit_seq),
            ] {
                let mut record =
                    WalRecord::new_cf(plan.cf_id, kind, Bytes::from_static(b"txn"), None, sequence);
                record.txn_id = Some(plan.txn_id);
                bytes = Self::add_spilled_frame(bytes, &record)?;
            }
        }
        storage.admit_write_wal(bytes, || self.reclaimable_cloud_wal_bytes(state))?;
        Ok(bytes)
    }

    fn append_spilled_wal_records(
        &mut self,
        request_id: u64,
        context: &SpilledTransactionContext<'_>,
        wal_may_have_changed: &mut bool,
        group: Option<&cntryl_midge_durability::lease::WriterEffectGroup>,
        workspace: Option<ResourceReservation>,
    ) -> MidgeResult<(usize, usize)> {
        if matches!(context.effective_durability, DurabilityPolicy::BestEffort) {
            return Ok((0, 0));
        }

        if self
            .writer()
            .and_then(cntryl_midge_durability::wal::WalWriter::selected_prefix)
            .is_some()
        {
            return self.append_journal_spill(
                request_id,
                context,
                wal_may_have_changed,
                group,
                workspace,
            );
        }
        let mut begin = WalRecord::new_cf(
            context.sequence_plan.cf_id,
            WalOpKind::TxnBegin,
            Bytes::from_static(b"txn"),
            None,
            context.sequence_plan.begin_seq,
        );
        begin.txn_id = Some(context.sequence_plan.txn_id);
        let mut total_bytes = begin.estimated_size();
        let append_started_at = Instant::now();
        self.append_spilled_record(&begin, wal_may_have_changed, group)?;

        context
            .source
            .for_each_bounded(context.memory, |ordinal, op| {
                let sequence = context
                    .sequence_plan
                    .first_op_seq
                    .checked_add(ordinal)
                    .ok_or_else(|| {
                        MidgeError::resource_limit(
                            ResourceLimitReason::Exhausted,
                            "transaction spill sequence allocation overflow".to_string(),
                        )
                    })?;
                let apply_op =
                    TransactionApplyOp::from_source(op, sequence, context.commit_time_millis);
                let record = apply_op.wal_record(context.sequence_plan.txn_id);
                total_bytes = total_bytes.saturating_add(record.estimated_size());
                self.append_spilled_record(&record, wal_may_have_changed, group)
            })?;

        cntryl_midge_core::failpoints::fail_point!(
            "midge::wal::spilled_txn_after_ops_append_before_commit"
        );
        cntryl_midge_core::failpoints::fail_point!(
            "midge::wal::inject_no_space_on_txn_commit_append",
            |_| Err(MidgeError::NoSpace(
                "failpoint: no space on transaction commit append".to_string()
            ))
        );
        let mut commit = WalRecord::new_cf(
            context.sequence_plan.cf_id,
            WalOpKind::TxnCommit,
            Bytes::from_static(b"txn"),
            None,
            context.sequence_plan.commit_seq,
        );
        commit.txn_id = Some(context.sequence_plan.txn_id);
        total_bytes = total_bytes.saturating_add(commit.estimated_size());
        self.append_spilled_record(&commit, wal_may_have_changed, group)?;
        self.finish_append_instrumentation(total_bytes as u64, append_started_at.elapsed());
        if let Err(error) = WalTransitionBoundary::AfterAppendBeforeAccounting.check() {
            return Err(Self::appended_unit_error(error));
        }
        cntryl_midge_core::failpoints::fail_point!(
            "midge::wal::spilled_after_append_batch_before_sync"
        );
        tracing::trace!(request_id, "appended split transaction WAL frames");
        Ok((total_bytes, context.source.len().saturating_add(2)))
    }

    fn append_journal_spill(
        &mut self,
        request_id: u64,
        context: &SpilledTransactionContext<'_>,
        wal_may_have_changed: &mut bool,
        group: Option<&cntryl_midge_durability::lease::WriterEffectGroup>,
        workspace: Option<ResourceReservation>,
    ) -> MidgeResult<(usize, usize)> {
        use cntryl_midge_durability::wal::{append_completion::WalAppendPrefix, spill::SpillGroup};
        let writer = self
            .writer()
            .ok_or_else(|| MidgeError::Fenced("journal writer missing".into()))?;
        let selected = writer
            .selected_prefix()
            .ok_or_else(|| MidgeError::Fenced("journal selection missing".into()))?;
        let plan = context.sequence_plan;
        let prefix = WalAppendPrefix {
            barrier_id: request_id,
            writer_epoch: self.current_epoch,
            segment_id: selected.segment_id,
            first_sequence: plan.begin_seq,
            last_sequence: plan.commit_seq,
        };
        let started = Instant::now();
        let previous = writer.current_pos();
        let spill = SpillGroup {
            prefix,
            txn_id: plan.txn_id,
            family: plan.cf_id,
        };
        let pending = writer
            .submit_spill(spill, self.storage_io_timeout, group, workspace)
            .ok_or_else(|| MidgeError::Internal("journal lost spill capability".into()))?
            .map_err(|failure| failure.error)?;
        *wal_may_have_changed = true;
        context
            .source
            .for_each_bounded(context.memory, |ordinal, op| {
                let seq = plan.first_op_seq.checked_add(ordinal).ok_or_else(|| {
                    MidgeError::resource_limit(
                        ResourceLimitReason::Exhausted,
                        "spill sequence exhausted".into(),
                    )
                })?;
                let row = TransactionApplyOp::from_source(op, seq, context.commit_time_millis);
                pending.push(row.spill_row())
            })?;
        let receipt = pending.finish().map_err(|failure| failure.error)?;
        if receipt.prefix != prefix
            || receipt.start_offset != previous
            || receipt.end_offset != writer.current_pos()
        {
            return Err(MidgeError::OutcomeUnknown(
                "journal spill receipt mismatch".into(),
            ));
        }
        let bytes = receipt
            .end_offset
            .checked_sub(previous)
            .ok_or_else(|| MidgeError::OutcomeUnknown("journal spill position regressed".into()))?;
        self.finish_append_instrumentation(bytes, started.elapsed());
        WalTransitionBoundary::AfterAppendBeforeAccounting
            .check()
            .map_err(Self::appended_unit_error)?;
        cntryl_midge_core::failpoints::fail_point!(
            "midge::wal::spilled_after_append_batch_before_sync"
        );
        Ok((
            usize::try_from(bytes).unwrap_or(usize::MAX),
            context.source.len(),
        ))
    }

    fn append_spilled_record(
        &mut self,
        record: &WalRecord,
        wal_may_have_changed: &mut bool,
        group: Option<&cntryl_midge_durability::lease::WriterEffectGroup>,
    ) -> MidgeResult<()> {
        self.ensure_lease_validity()?;
        let Some(writer) = self.writer_mut() else {
            return Err(MidgeError::Internal(
                "transaction WAL writer disappeared during append".to_string(),
            ));
        };
        let append = match group {
            Some(group) => match writer.writer_group_capability() {
                Some(capability) => {
                    capability.append_batch_in_group(std::slice::from_ref(record), group)
                }
                None => Err(
                    cntryl_midge_durability::wal::traits::WalAppendError::unchanged(
                        MidgeError::Internal(
                            "strict spill lost its writer group capability".into(),
                        ),
                    ),
                ),
            },
            None => writer.append_record_accounted(record),
        };
        if let Err(failure) = append {
            *wal_may_have_changed |= !failure.unchanged;
            return Err(self.settle_failed_wal_append(0, failure));
        }
        *wal_may_have_changed = true;
        Ok(())
    }

    fn apply_spilled_transaction_ops(
        &self,
        state: &mut RuntimeState,
        context: &SpilledTransactionContext<'_>,
        applied_ops: &mut usize,
    ) -> MidgeResult<()> {
        // Decoded values become memtable-owned here. The memtable accounts
        // their retained bytes through `state.total_memtable_bytes`; charging
        // them to the bounded per-pass spill workspace would keep that
        // workspace reservation alive with each Bytes value and could exhaust
        // it after the transaction is already durable.
        context.source.for_each(|ordinal, op| {
            cntryl_midge_core::failpoints::fail_point!("midge::wal::spilled_apply_op", |_| Err(
                MidgeError::Io(std::io::Error::other(
                    "failpoint: spilled transaction apply read failed"
                ))
            ));
            let sequence = context.sequence_plan.first_op_seq.saturating_add(ordinal);
            let apply_op =
                TransactionApplyOp::from_source(op, sequence, context.commit_time_millis);
            self.ensure_lease_validity()?;
            Self::apply_transaction_op_to_memtable(state, apply_op)?;
            *applied_ops += 1;
            Ok(())
        })?;
        tracing::trace!(
            commit_sequence = context.sequence_plan.commit_seq,
            apply_op_count = context.source.len(),
            ?context.effective_durability,
            "applied streamed transaction to memtables"
        );
        Ok(())
    }
}
