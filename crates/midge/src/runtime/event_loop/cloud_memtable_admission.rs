//! Keep accepted cloud transactions inside a flushable memtable generation.

use super::EventLoop;
use crate::runtime::TransactionOp;
use cntryl_midge_core::common::WriteStallReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_table::memtable::size_bound::{
    flush_staging_bytes, point_bytes, range_bytes, FIXED_SST_BYTES,
};
use std::collections::HashMap;

impl EventLoop {
    pub(super) fn cloud_flush_staging_window(&self) -> Option<u64> {
        self.actors
            .wal_actor
            .storage_budget()
            // Leave room for the WAL and concurrent local staging.
            .map(|storage| storage.budget_snapshot().max_local_bytes / 2)
    }

    pub(super) fn prepare_cloud_transaction_memtables(
        &mut self,
        ops: &[TransactionOp],
        waits_for_log: bool,
    ) -> MidgeResult<()> {
        let Some(window) = self.cloud_flush_staging_window() else {
            return Ok(());
        };
        let mut growth = HashMap::new();
        for op in ops {
            add_operation_growth(&mut growth, op);
        }
        self.admit_cloud_memtable_growth(&growth, window, waits_for_log, true)
            .map(|_| ())
    }

    pub(super) fn prepare_cloud_spilled_transaction_memtables(
        &mut self,
        source: &crate::runtime::transaction_spill::TransactionOpSource,
        waits_for_log: bool,
    ) -> MidgeResult<()> {
        let Some(window) = self.cloud_flush_staging_window() else {
            return Ok(());
        };
        let mut growth = HashMap::new();
        source.for_each(|_, op| {
            add_operation_growth(&mut growth, &op);
            Ok(())
        })?;
        self.admit_cloud_memtable_growth(&growth, window, waits_for_log, true)
            .map(|_| ())
    }

    /// Reserve for every prepared member, whose writes are not yet reflected
    /// in the active memtable. False ends the group before this transaction;
    /// ordinary admission can then freeze the earlier group's generation.
    /// No freeze happens while a prepared member is unapplied, because a
    /// freeze stamps a frontier covering that member's commit sequence.
    pub(super) fn prepare_coalesced_cloud_memtables(
        &mut self,
        ops: &[TransactionOp],
        waits_for_log: bool,
        group_has_prepared_member: bool,
        staged_growth: &mut HashMap<u32, usize>,
    ) -> MidgeResult<bool> {
        let Some(window) = self.cloud_flush_staging_window() else {
            return Ok(true);
        };
        let mut growth = staged_growth.clone();
        for op in ops {
            add_operation_growth(&mut growth, op);
        }
        if !staged_growth.is_empty()
            && growth.values().any(|&additional| {
                flush_staging_bytes(FIXED_SST_BYTES.saturating_add(additional)) > window
            })
        {
            return Ok(false);
        }
        // End the group before freezing so its prepared members can apply.
        // The frozen generation must contain the writes covered by its frontier.
        // The prepared-member check does not depend on the growth estimate.
        if !self.admit_cloud_memtable_growth(
            &growth,
            window,
            waits_for_log,
            !group_has_prepared_member,
        )? {
            return Ok(false);
        }
        *staged_growth = growth;
        Ok(true)
    }

    fn admit_cloud_memtable_growth(
        &mut self,
        growth: &HashMap<u32, usize>,
        window: u64,
        waits_for_log: bool,
        may_freeze: bool,
    ) -> MidgeResult<bool> {
        let mut freeze = Vec::new();
        // Validate every family before changing any generation. In particular,
        // an indivisible transaction must fail before its first WAL frame.
        for (&cf_id, &additional) in growth {
            let standalone = flush_staging_bytes(FIXED_SST_BYTES.saturating_add(additional));
            if standalone > window {
                return Err(MidgeError::NoSpace(format!(
                    "column family {cf_id} transaction requires {standalone} flush staging bytes, exceeding its {window}-byte local window"
                )));
            }
            let cf = self.state.get_cf(cf_id).ok_or_else(|| {
                MidgeError::InvalidArgument(format!("column family {cf_id} does not exist"))
            })?;
            let projected = flush_staging_bytes(
                cf.memtable
                    .encoded_size_upper_bound()
                    .saturating_add(additional),
            );
            if projected > window && cf.memtable.size_bytes() > 0 {
                if self.state.is_immutable_memtable_queue_full(cf_id)
                    || self.state.l0_slot_usage(cf_id) >= self.state.l0_hard_ceiling()
                {
                    self.state.diagnostics.record_write_admission_rejection(
                        crate::diagnostics::WriteAdmissionRejection::CloudGeneration,
                    );
                    return Err(MidgeError::from(cntryl_midge_core::common::WriteStall::new(WriteStallReason::MemtableMemory, format!(
                        "column family {cf_id} must publish an immutable before admitting another cloud generation"
                    )).with_family(cf_id)));
                }
                freeze.push(cf_id);
            }
        }
        if !may_freeze && !freeze.is_empty() {
            return Ok(false);
        }
        let required = self.pending_cloud_flush_headroom(growth, window);
        self.actors
            .wal_actor
            .storage_budget()
            .expect("cloud staging storage")
            .admit_write_flush_headroom(required, wal_bytes_bound(growth), || {
                self.actors
                    .wal_actor
                    .reclaimable_cloud_wal_bytes(&self.state)
            })?;
        // A follower that does not fit must not fail the whole group's append.
        // Any other commit that does not wait is judged there, by exact size.
        if waits_for_log || !may_freeze {
            if let Err(error) = self.probe_wal_room(wal_bytes_bound(growth)) {
                return if may_freeze { Err(error) } else { Ok(false) };
            }
        }
        for cf_id in freeze {
            self.freeze_active_memtable(cf_id)?;
        }
        // The turn that ends this commit starts the flush. Started here, the
        // flush would seal the WAL segment that the commit still has to use.
        Ok(true)
    }

    /// Whether the commit is logged and asked to wait for room.
    pub(super) fn waits_for_log(
        &self,
        request_id: u64,
        policy: Option<cntryl_midge_durability::wal::DurabilityPolicy>,
    ) -> bool {
        policy != Some(cntryl_midge_durability::wal::DurabilityPolicy::BestEffort)
            && self.routing.router.admission_deadline(request_id).is_some()
    }

    /// Refuse while the transaction is still whole and can wait for room. The
    /// append reserves the exact size, but by then the request is consumed.
    /// Only a shortage that will clear counts: the bound is above that size.
    fn probe_wal_room(&self, bytes: u64) -> MidgeResult<()> {
        let wal = &self.actors.wal_actor;
        let storage = wal.storage_budget().expect("cloud staging storage");
        match storage.admit_write_wal(bytes, || wal.reclaimable_cloud_wal_bytes(&self.state)) {
            Ok(()) => storage.settle_local_wal_admission(bytes, 0),
            Err(error @ MidgeError::WriteStall(_)) => return Err(error),
            Err(_) => {}
        }
        Ok(())
    }

    fn pending_cloud_flush_headroom(&self, growth: &HashMap<u32, usize>, window: u64) -> u64 {
        self.state
            .column_families
            .iter()
            .flat_map(|(&cf_id, cf)| {
                let additional = growth.get(&cf_id).copied().unwrap_or(0);
                // A family holding a partly applied unit cannot freeze its
                // active memtable until restart, so it needs no staging.
                let active = if cf.partially_applied_commit().is_some()
                    || (cf.memtable.size_bytes() == 0 && additional == 0)
                {
                    0
                } else {
                    let projected = flush_staging_bytes(
                        cf.memtable
                            .encoded_size_upper_bound()
                            .saturating_add(additional),
                    );
                    if projected > window && cf.memtable.size_bytes() > 0 {
                        flush_staging_bytes(cf.memtable.encoded_size_upper_bound()).max(
                            flush_staging_bytes(FIXED_SST_BYTES.saturating_add(additional)),
                        )
                    } else {
                        projected
                    }
                };
                std::iter::once(active).chain(
                    cf.immutable_flushes.iter().map(|flush| {
                        flush_staging_bytes(flush.memtable.encoded_size_upper_bound())
                    }),
                )
            })
            .max()
            .unwrap_or(0)
    }

    pub(super) fn refresh_cloud_flush_headroom(&self) -> MidgeResult<()> {
        let Some(window) = self.cloud_flush_staging_window() else {
            return Ok(());
        };
        let required = self.pending_cloud_flush_headroom(&HashMap::new(), window);
        self.actors
            .wal_actor
            .storage_budget()
            .expect("cloud staging storage")
            .set_flush_headroom(required)
    }

    pub(super) fn freeze_cloud_memtables_near_staging_limit(&mut self) -> MidgeResult<usize> {
        let Some(window) = self.cloud_flush_staging_window() else {
            return Ok(0);
        };
        self.refresh_cloud_flush_headroom()?;
        let combined_staging = self
            .state
            .column_families
            .values()
            .filter(|cf| cf.memtable.size_bytes() > 0 && cf.partially_applied_commit().is_none())
            .map(|cf| flush_staging_bytes(cf.memtable.encoded_size_upper_bound()))
            .fold(0_u64, u64::saturating_add);
        if combined_staging < window / 2 {
            return Ok(0);
        }
        let candidates: Vec<_> = self
            .state
            .column_families
            .iter()
            .filter(|(_, cf)| {
                cf.memtable.size_bytes() > 0 && cf.partially_applied_commit().is_none()
            })
            .map(|(&cf_id, _)| cf_id)
            .collect();
        let mut count = 0;
        let mut failure = None;
        for cf_id in candidates {
            match self.freeze_active_memtable(cf_id) {
                Ok(frozen) => count += usize::from(frozen.is_some()),
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        failure.map_or(Ok(count), Err)
    }
}

/// Bytes the WAL record of these writes can take. The staging growth counts
/// each value twice and each key several times, so half of it covers them and
/// their framing.
fn wal_bytes_bound(growth: &HashMap<u32, usize>) -> u64 {
    const RECORD_BYTES: u64 = 512;
    growth.values().fold(RECORD_BYTES, |total, &bytes| {
        total.saturating_add(u64::try_from(bytes / 2).unwrap_or(u64::MAX))
    })
}

fn add_operation_growth(growth: &mut HashMap<u32, usize>, op: &TransactionOp) {
    let (cf_id, bytes) = match op {
        TransactionOp::Put {
            cf_id, key, value, ..
        } => (*cf_id, point_bytes(key.len(), value.len())),
        TransactionOp::Delete { cf_id, key } => (*cf_id, point_bytes(key.len(), 0)),
        TransactionOp::DeleteRange {
            cf_id,
            start_key,
            end_key,
        } => {
            if start_key >= end_key {
                return;
            }
            (*cf_id, range_bytes(start_key.len(), end_key.len()))
        }
    };
    let current = growth.entry(cf_id).or_default();
    *current = current.saturating_add(bytes);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn fixture() -> MidgeResult<(tempfile::TempDir, EventLoop)> {
        let directory = tempfile::tempdir()?;
        let state = crate::runtime::RuntimeState::new(directory.path().to_path_buf(), false);
        let config = crate::runtime::RuntimeConfig {
            local_storage: Some(cntryl_midge_storage::LocalStorageBudget::new(256 * 1024, 0)),
            writer_epoch: state.writer_epoch,
            ..crate::runtime::RuntimeConfig::default()
        };
        let event_loop = EventLoop::new(
            state,
            false,
            Arc::new(crate::runtime::ResponseRouter::new()),
            &config,
            crate::runtime::event_loop::FlushWorkerMode::Inline,
        )?;
        Ok((directory, event_loop))
    }

    #[test]
    fn should_release_kept_wal_files_when_a_flush_finds_the_disk_full() -> MidgeResult<()> {
        use cntryl_midge_core::io::{open_persistent_handle, FsPath, OpenOptions, RealFs};
        // Arrange
        const SEGMENT: u64 = 1;
        let (directory, mut event_loop) = fixture()?;
        std::fs::write(directory.path().join("kept"), b"rows")?;
        let fs = RealFs::new(directory.path()).expect("filesystem");
        let file = open_persistent_handle(&fs, &FsPath::new("kept"), OpenOptions::READ_ONLY)
            .expect("segment");
        let storage = event_loop.actors.wal_actor.storage_budget().cloned();
        let storage = storage.expect("disk budget");
        storage.keep_spare(SEGMENT, 64 * 1024, file.into());
        let kept = storage.spare(SEGMENT).is_some();

        // Act
        event_loop.fail_flush_pipeline(1, &MidgeError::NoSpace("disk full".into()));

        // Assert
        assert!(kept);
        assert!(storage.spare(SEGMENT).is_none());
        Ok(())
    }

    #[test]
    fn should_apply_flush_staging_admission_to_coalesced_followers_given_ephemeral_cache(
    ) -> MidgeResult<()> {
        use super::super::wal::{ApplyTransactionRequest, WalCoordinator};
        use crate::runtime::{ConflictPolicy, RuntimeMsg, RuntimeResponse};
        use cntryl_midge_durability::wal::DurabilityPolicy;

        for policy in [DurabilityPolicy::Strict, DurabilityPolicy::Batched] {
            for (stalled, fallback) in [(false, false), (false, true), (true, false), (true, true)]
            {
                // Arrange: the first family fits. The queued follower either
                // cannot fit alone or cannot freeze its already full family.
                let (_directory, mut event_loop) = fixture()?;
                let other = event_loop.state.create_cf("follower".into())?;
                if stalled {
                    event_loop.state.limits.max_immutable_memtables = 1;
                    let cf = event_loop.state.get_cf_mut(other).unwrap();
                    cf.memtable
                        .put_with_seq(b"seed".to_vec(), vec![1; 20 * 1024], 1, None)?;
                    cf.immutable_memtables.push(Arc::new(
                        cntryl_midge_table::memtable::SkipListMemtable::new(),
                    ));
                    event_loop.state.sequence = 1;
                }
                let put = |cf_id, key: &'static [u8], size| TransactionOp::Put {
                    cf_id,
                    key: bytes::Bytes::from_static(key),
                    value: bytes::Bytes::from(vec![2; size]),
                    ttl_seconds: None,
                    insert_only: false,
                };
                let (messages, message_rx) = crossbeam::channel::unbounded();
                let (follower_response, follower_rx) = crossbeam::channel::bounded(1);
                messages
                    .send(RuntimeMsg::ApplyTransaction {
                        charge: None,
                        request_id: 7202,
                        ops: vec![put(
                            other,
                            b"rejected",
                            if stalled { 16 * 1024 } else { 40 * 1024 },
                        )],
                        assertions: Vec::new(),
                        durability_policy: Some(policy),
                        start_sequence: fallback.then_some(0),
                        conflict_policy: ConflictPolicy::LastWriteWins,
                        response_tx: Some(follower_response),
                        caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
                    })
                    .unwrap();
                let (first_response, first_rx) = crossbeam::channel::bounded(1);

                // Act: production dispatch collects or falls back to the follower.
                WalCoordinator::apply_transaction(
                    &mut event_loop,
                    &message_rx,
                    ApplyTransactionRequest {
                        charge: None,
                        validation: None,
                        request_id: 7201,
                        ops: vec![put(0, b"accepted", 8)],
                        assertions: Vec::new(),
                        durability_policy: Some(policy),
                        start_sequence: None,
                        conflict_policy: ConflictPolicy::LastWriteWins,
                        caller: cntryl_midge_core::telemetry::CallerSpan::default(),
                    },
                    Some(first_response),
                );

                // Assert: no WAL record or memtable value for the rejected follower.
                assert!(matches!(
                    first_rx.try_recv(),
                    Ok(RuntimeResponse::TransactionApplied { .. })
                ));
                let response = follower_rx.try_recv().unwrap();
                assert!(matches!(&response,
                    RuntimeResponse::Error { error: MidgeError::NoSpace(_), .. } if !stalled
                ) || matches!(&response,
                    RuntimeResponse::Error { error: MidgeError::WriteStall(_), .. } if stalled
                ), "follower skipped staging admission (policy={policy:?}, stalled={stalled}, fallback={fallback}): {response:?}");
                assert_eq!(
                    event_loop
                        .state
                        .get_cf(other)
                        .unwrap()
                        .memtable
                        .get(b"rejected")?,
                    None
                );
                assert_eq!(event_loop.actors.wal_actor.append_calls(), 1);
                assert!(!event_loop.actors.wal_actor.is_fenced());
            }
        }
        Ok(())
    }

    #[test]
    fn should_split_coalesced_group_before_combined_cloud_growth_exceeds_flush_window(
    ) -> MidgeResult<()> {
        use super::super::wal::ApplyTransactionRequest;
        use crate::runtime::{ConflictPolicy, RuntimeMsg, RuntimeResponse};
        use cntryl_midge_durability::wal::DurabilityPolicy;

        for (policy, value_size, appends) in [
            (DurabilityPolicy::Strict, 2 * 1024, 1),
            (DurabilityPolicy::Strict, 20 * 1024, 2),
            (DurabilityPolicy::Batched, 2 * 1024, 1),
            (DurabilityPolicy::Batched, 20 * 1024, 2),
        ] {
            // Arrange: small transactions fit together; larger ones fit alone
            // but exceed the conservative staging window when combined.
            let (_directory, mut event_loop) = fixture()?;
            let put = |key: &'static [u8]| TransactionOp::Put {
                cf_id: 0,
                key: bytes::Bytes::from_static(key),
                value: bytes::Bytes::from(vec![3; value_size]),
                ttl_seconds: None,
                insert_only: false,
            };
            let (messages, message_rx) = crossbeam::channel::unbounded();
            let first_rx = event_loop.routing.router.register(7301, "ApplyTransaction");
            let second_rx = event_loop.routing.router.register(7302, "ApplyTransaction");
            messages
                .send(RuntimeMsg::ApplyTransaction {
                    charge: None,
                    request_id: 7302,
                    ops: vec![put(b"second")],
                    assertions: Vec::new(),
                    durability_policy: Some(policy),
                    start_sequence: None,
                    conflict_policy: ConflictPolicy::LastWriteWins,
                    response_tx: None,
                    caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
                })
                .unwrap();

            // Act
            event_loop.apply_transaction_with_coalescing(
                &message_rx,
                ApplyTransactionRequest {
                    charge: None,
                    validation: None,
                    request_id: 7301,
                    ops: vec![put(b"first")],
                    assertions: Vec::new(),
                    durability_policy: Some(policy),
                    start_sequence: None,
                    conflict_policy: ConflictPolicy::LastWriteWins,
                    caller: cntryl_midge_core::telemetry::CallerSpan::default(),
                },
                2,
            );

            // Assert: both writes succeed through separately flushable generations.
            for response in [first_rx, second_rx] {
                assert!(matches!(
                    response.try_recv(),
                    Ok(RuntimeResponse::TransactionApplied { .. })
                ));
            }
            let cf = event_loop.state.get_cf(0).unwrap();
            let window = event_loop.cloud_flush_staging_window().unwrap();
            for memtable in std::iter::once(&cf.memtable).chain(cf.immutable_memtables.iter()) {
                assert!(
                    flush_staging_bytes(memtable.encoded_size_upper_bound()) <= window,
                    "coalescing admitted an unflushable generation under {policy:?}"
                );
            }
            assert_eq!(event_loop.actors.wal_actor.append_calls(), appends);
        }
        Ok(())
    }

    #[test]
    fn should_not_stamp_flush_frontier_past_staged_member_when_coalesced_follower_needs_freeze(
    ) -> MidgeResult<()> {
        use super::super::wal::ApplyTransactionRequest;
        use crate::runtime::{ConflictPolicy, RuntimeMsg, RuntimeResponse};
        use cntryl_midge_durability::wal::DurabilityPolicy;

        for policy in [DurabilityPolicy::Strict, DurabilityPolicy::Batched] {
            // Arrange: the seeded memtable plus both members exceed the window,
            // but the members alone fit, so only the follower's admission freezes.
            let (_directory, mut event_loop) = fixture()?;
            event_loop.state.get_cf(0).unwrap().memtable.put_with_seq(
                b"seed".to_vec(),
                vec![1; 12 * 1024],
                1,
                None,
            )?;
            event_loop.state.sequence = 1;
            let put = |key: &'static [u8]| TransactionOp::Put {
                cf_id: 0,
                key: bytes::Bytes::from_static(key),
                value: bytes::Bytes::from(vec![3; 10_800]),
                ttl_seconds: None,
                insert_only: false,
            };
            let (messages, message_rx) = crossbeam::channel::unbounded();
            let first_rx = event_loop.routing.router.register(7401, "ApplyTransaction");
            let second_rx = event_loop.routing.router.register(7402, "ApplyTransaction");
            messages
                .send(RuntimeMsg::ApplyTransaction {
                    charge: None,
                    request_id: 7402,
                    ops: vec![put(b"second")],
                    assertions: Vec::new(),
                    durability_policy: Some(policy),
                    start_sequence: None,
                    conflict_policy: ConflictPolicy::LastWriteWins,
                    response_tx: None,
                    caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
                })
                .unwrap();

            // Act
            event_loop.apply_transaction_with_coalescing(
                &message_rx,
                ApplyTransactionRequest {
                    charge: None,
                    validation: None,
                    request_id: 7401,
                    ops: vec![put(b"first")],
                    assertions: Vec::new(),
                    durability_policy: Some(policy),
                    start_sequence: None,
                    conflict_policy: ConflictPolicy::LastWriteWins,
                    caller: cntryl_midge_core::telemetry::CallerSpan::default(),
                },
                2,
            );

            // Assert: both are acknowledged, and any frozen generation whose
            // flush frontier covers the first member's commit contains it.
            let Ok(RuntimeResponse::TransactionApplied {
                last_sequence: first_commit,
                ..
            }) = first_rx.try_recv()
            else {
                panic!("first member must be acknowledged under {policy:?}");
            };
            assert!(matches!(
                second_rx.try_recv(),
                Ok(RuntimeResponse::TransactionApplied { .. })
            ));
            let cf = event_loop.state.get_cf(0).unwrap();
            let mut frozen_generations = 0;
            for flush in &cf.immutable_flushes {
                frozen_generations += 1;
                assert!(
                    flush.sequence < first_commit || flush.memtable.get(b"first")?.is_some(),
                    "flush frontier {} covers staged commit {first_commit} that its \
                     frozen memtable lacks under {policy:?}",
                    flush.sequence
                );
            }
            assert!(
                frozen_generations > 0,
                "fixture must freeze under {policy:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn should_defer_a_follower_freeze_when_staged_growth_is_empty_but_a_commit_is_prepared(
    ) -> MidgeResult<()> {
        use crate::runtime::actors::wal::TransactionAppendParams;
        use crate::runtime::ConflictPolicy;
        use cntryl_midge_durability::wal::DurabilityPolicy;

        // Arrange: prepare a real commit without recording its growth in the
        // collector. The follower alone fits the window, but not beside the seed.
        let (_directory, mut event_loop) = fixture()?;
        event_loop.state.get_cf(0).unwrap().memtable.put_with_seq(
            b"seed".to_vec(),
            vec![1; 20 * 1024],
            1,
            None,
        )?;
        event_loop.state.sequence = 1;
        let put = |key: &'static [u8], len| TransactionOp::Put {
            cf_id: 0,
            key: bytes::Bytes::from_static(key),
            value: bytes::Bytes::from(vec![3; len]),
            ttl_seconds: None,
            insert_only: false,
        };
        let params = |request_id, op| TransactionAppendParams {
            request_id,
            ops: vec![op],
            assertions: Vec::new(),
            durability_policy: Some(DurabilityPolicy::Strict),
            start_sequence: None,
            conflict_policy: ConflictPolicy::LastWriteWins,
        };
        let prepared = event_loop
            .actors
            .wal_actor
            .prepare_transaction_append(&mut event_loop.state, params(7501, put(b"first", 1)))?;
        let follower = put(b"second", 18 * 1024);
        let mut staged_growth = HashMap::new();

        // Act
        let follower_ops = std::slice::from_ref(&follower);
        let admitted_while_prepared = event_loop.prepare_coalesced_cloud_memtables(
            follower_ops,
            false,
            true,
            &mut staged_growth,
        )?;
        let generations_before_apply = event_loop.state.get_cf(0).unwrap().immutable_flushes.len();
        let first = event_loop
            .actors
            .wal_actor
            .append_prepared_transactions(&mut event_loop.state, vec![prepared])?;
        let admitted_after_apply = event_loop.prepare_coalesced_cloud_memtables(
            follower_ops,
            false,
            false,
            &mut staged_growth,
        )?;
        let (follower_sequence, _, _) = event_loop
            .actors
            .wal_actor
            .append_transaction(&mut event_loop.state, params(7502, follower))?;

        // Assert
        assert!(!admitted_while_prepared);
        assert_eq!(generations_before_apply, 0);
        assert!(admitted_after_apply);
        assert_eq!(first.len(), 1);
        let cf = event_loop.state.get_cf(0).unwrap();
        let flush = cf
            .immutable_flushes
            .first()
            .expect("follower required a freeze");
        assert_eq!(flush.sequence, first[0].last_sequence);
        assert!(flush.memtable.get(b"first")?.is_some());
        assert!(follower_sequence > flush.sequence);
        assert!(cf.memtable.get(b"second")?.is_some());
        assert_eq!(event_loop.actors.wal_actor.append_calls(), 2);
        Ok(())
    }

    #[test]
    fn should_not_freeze_for_staging_pressure_held_by_partly_applied_family() -> MidgeResult<()> {
        // Arrange: a family holding a partly applied unit cannot freeze until
        // restart, so its memtable never needs flush staging before then.
        let (_directory, mut event_loop) = fixture()?;
        let cf = event_loop.state.get_cf_mut(0).unwrap();
        cf.memtable
            .put_with_seq(b"partial".to_vec(), vec![1; 80 * 1024], 1, None)?;
        cf.mark_partially_applied(2);
        event_loop.state.sequence = 2;

        // Act
        let frozen = event_loop.freeze_cloud_memtables_near_staging_limit();

        // Assert
        assert!(matches!(frozen, Ok(0)), "{frozen:?}");
        Ok(())
    }

    #[test]
    fn should_freeze_only_unmarked_family_when_its_staging_crosses_half_the_window(
    ) -> MidgeResult<()> {
        // Arrange: the exemption covers only the marked family; an unmarked
        // family over half the staging window still freezes.
        let (_directory, mut event_loop) = fixture()?;
        let other = event_loop.state.create_cf("other".into())?;
        let cf = event_loop.state.get_cf_mut(0).unwrap();
        cf.memtable
            .put_with_seq(b"partial".to_vec(), vec![1; 24 * 1024], 1, None)?;
        cf.mark_partially_applied(2);
        event_loop
            .state
            .get_cf_mut(other)
            .unwrap()
            .memtable
            .put_with_seq(b"flushable".to_vec(), vec![2; 24 * 1024], 3, None)?;
        event_loop.state.sequence = 3;

        // Act
        let frozen = event_loop.freeze_cloud_memtables_near_staging_limit();

        // Assert
        assert!(matches!(frozen, Ok(1)), "{frozen:?}");
        let marked = event_loop.state.get_cf(0).unwrap();
        assert!(marked.memtable.size_bytes() > 0);
        assert!(marked.immutable_flushes.is_empty());
        assert_eq!(
            event_loop
                .state
                .get_cf(other)
                .unwrap()
                .memtable
                .size_bytes(),
            0
        );
        Ok(())
    }

    #[test]
    fn should_preserve_flush_capacity_before_admitting_cloud_transaction_wal() -> MidgeResult<()> {
        // Arrange
        let (_directory, mut event_loop) = fixture()?;
        let storage = event_loop.actors.wal_actor.storage_budget().cloned();
        let storage = storage.expect("local budget");
        let ops = [TransactionOp::Put {
            cf_id: 0,
            key: bytes::Bytes::from_static(b"key"),
            value: bytes::Bytes::from(vec![1; 2048]),
            ttl_seconds: None,
            insert_only: false,
        }];
        // Act
        event_loop.prepare_cloud_transaction_memtables(&ops, false)?;
        let append = storage.admit_local_scratch_bytes(256 * 1024 - 1);
        // Assert
        assert!(
            matches!(append, Err(MidgeError::NoSpace(_))),
            "WAL must not consume the last flush staging bytes"
        );
        assert!(storage.budget_snapshot().total_committed_bytes > 0);
        Ok(())
    }

    #[test]
    fn should_count_only_rejected_cloud_transactions_when_pressure_clears() -> MidgeResult<()> {
        // Arrange
        let (_directory, mut event_loop) = fixture()?;
        event_loop.state.limits.max_immutable_memtables = 1;
        let cf = event_loop.state.get_cf(0).unwrap();
        cf.memtable
            .put_with_seq(b"accepted".to_vec(), vec![1; 20 * 1024], 1, None)?;
        event_loop.state.sequence = 1;
        event_loop
            .state
            .get_cf_mut(0)
            .unwrap()
            .immutable_memtables
            .push(Arc::new(
                cntryl_midge_table::memtable::SkipListMemtable::new(),
            ));
        let ops = || {
            vec![TransactionOp::Put {
                cf_id: 0,
                key: bytes::Bytes::from_static(b"retry"),
                value: bytes::Bytes::from(vec![2; 16 * 1024]),
                ttl_seconds: None,
                insert_only: false,
            }]
        };
        let request = |request_id| super::super::wal::ApplyTransactionRequest {
            charge: None,
            validation: None,
            request_id,
            ops: ops(),
            assertions: Vec::new(),
            durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::Batched),
            start_sequence: None,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
            caller: cntryl_midge_core::telemetry::CallerSpan::default(),
        };
        let before = event_loop.state.runtime_metrics_snapshot();
        let (_, messages) = crossbeam::channel::unbounded();
        let (responses, response_rx) = crossbeam::channel::unbounded();

        // Act
        super::super::wal::WalCoordinator::apply_transaction(
            &mut event_loop,
            &messages,
            request(7101),
            Some(responses.clone()),
        );

        // Assert
        assert!(matches!(
            response_rx.try_recv(),
            Ok(crate::runtime::RuntimeResponse::Error {
                error: MidgeError::WriteStall(_),
                ..
            })
        ));
        assert!(
            response_rx.try_recv().is_err(),
            "no acknowledgement follows rejection"
        );
        let after = event_loop.state.runtime_metrics_snapshot();
        assert_eq!(after.current_sequence, before.current_sequence);
        assert_eq!(after.wal_append_count, before.wal_append_count);
        assert_eq!(after.flush_enqueued_total, before.flush_enqueued_total);
        assert_eq!(
            after.write_stalls_cloud_total,
            before.write_stalls_cloud_total
        );
        assert_eq!(
            event_loop.state.get_cf(0).unwrap().memtable.get(b"retry")?,
            None
        );
        let counts = event_loop.state.diagnostics.write_admission_snapshot();
        assert_eq!(counts.cloud_generation_total, 1);
        assert_eq!(counts.l0_total, 0);
        // A completed immutable publication removes this admission barrier.
        event_loop
            .state
            .get_cf_mut(0)
            .unwrap()
            .immutable_memtables
            .clear();
        super::super::wal::WalCoordinator::apply_transaction(
            &mut event_loop,
            &messages,
            request(7102),
            Some(responses),
        );
        assert!(matches!(
            response_rx.try_recv(),
            Ok(crate::runtime::RuntimeResponse::TransactionApplied { .. })
        ));
        assert_eq!(
            event_loop
                .state
                .diagnostics
                .write_admission_snapshot()
                .cloud_generation_total,
            1
        );
        assert_eq!(
            event_loop.state.get_cf(0).unwrap().memtable.get(b"retry")?,
            Some(vec![2; 16 * 1024])
        );
        Ok(())
    }

    #[test]
    fn should_freeze_small_cloud_families_when_combined_staging_pressure_is_high() -> MidgeResult<()>
    {
        // Arrange
        let (_directory, mut event_loop) = fixture()?;
        let window = event_loop
            .cloud_flush_staging_window()
            .expect("cloud window");
        for index in 0..4 {
            let cf_id = event_loop.state.create_cf(format!("small-{index}"))?;
            let cf = event_loop.state.get_cf(cf_id).expect("family");
            cf.memtable
                .put_with_seq(b"key".to_vec(), vec![1; 2048], 1, None)?;
            assert!(flush_staging_bytes(cf.memtable.encoded_size_upper_bound()) < window / 2);
        }
        // Act
        let frozen = event_loop.freeze_cloud_memtables_near_staging_limit()?;
        // Assert
        assert_eq!(
            frozen, 4,
            "shared WAL pressure must drain individually small families"
        );
        Ok(())
    }

    #[test]
    fn should_report_near_limit_freeze_error_when_flush_identity_space_is_exhausted(
    ) -> MidgeResult<()> {
        // Arrange
        let (_directory, mut event_loop) = fixture()?;
        event_loop.state.next_flush_id = u64::MAX;
        event_loop
            .state
            .get_cf(0)
            .expect("family")
            .memtable
            .put_with_seq(b"key".to_vec(), vec![1; 16 * 1024], 1, None)?;
        // Act
        let result = event_loop.freeze_cloud_memtables_near_staging_limit();
        // Assert
        assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
        assert!(event_loop
            .state
            .get_cf(0)
            .expect("family")
            .memtable
            .get_bytes(b"key")?
            .is_some());
        Ok(())
    }

    #[test]
    fn should_preserve_active_memtable_when_flush_identity_space_is_exhausted() -> MidgeResult<()> {
        // Arrange
        let (_directory, mut event_loop) = fixture()?;
        event_loop.state.next_flush_id = u64::MAX;
        let cf = event_loop.state.get_cf(0).expect("family");
        cf.memtable
            .put_with_seq(b"key".to_vec(), b"accepted".to_vec(), 1, None)?;
        // Act
        let result = event_loop.freeze_active_memtable(0);
        // Assert
        assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
        assert_eq!(
            event_loop
                .state
                .get_cf(0)
                .expect("family")
                .memtable
                .get_bytes(b"key")?,
            Some(bytes::Bytes::from_static(b"accepted"))
        );
        Ok(())
    }
}
