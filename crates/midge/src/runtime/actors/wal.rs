//! WAL Actor - handles write-ahead log operations
//!
//! Responsible for:
//! - Appending records to WAL
//! - Syncing WAL to disk
//! - Rotating WAL segments
//! - Handing sealed WAL segments to hybrid storage for cloud upload
//! - Tracking `local_durable_seq` and `cloud_durable_seq` frontiers
//! - Managing pending requests waiting for cloud durability
//!
//! ARCHITECTURAL RULES:
//! - Uses the recovery-owned journal or opens the ledger's active segment
//! - Assigns global sequence numbers via `state.next_sequence()`
//! - Tracks two durability frontiers for `CloudAsync` mode
//! - Does NOT block event loop waiting for cloud
//! - Queues pending requests and completes them when `cloud_durable_seq` advances
//!
//! NOTE: `DurabilityPolicy::CloudAsync` is wired as an async cloud-backed mode.
//! Local WAL append is the immediate visibility barrier; cloud durability advances
//! independently via `cloud_durable_seq`.
//!
//! CLOUD-BACKED VISIBILITY RULE:
//! In `DurabilityPolicy::CloudAsync`, writes become visible after the local WAL
//! append barrier succeeds and the memtable is updated. Cloud upload remains
//! asynchronous unless the caller explicitly waits on the cloud durability frontier.
//!
//! TRANSITION INVARIANT (see `crate::runtime::wal_transition`):
//! A durability transition (fsync, rotate, cloud seal, cloud ack) is committed
//! only when the actor, the durability coordinator, runtime frontiers, sealed
//! segment ownership, and durability waiters all moved together. The actor
//! enforces its part with `WalIoState`:
//!
//! - durable work (any policy other than explicit `BestEffort`) is accepted only
//!   in `Open`, before any sequence is allocated or memtable mutated;
//! - every transition installs `Transitioning` before its first irreversible or
//!   ambiguous I/O step and returns to `Open` only when it fully completed;
//! - any failure after an irreversible step lands in `Fenced`, which rejects
//!   durable work, degrades health, and records a sealed segment that needs
//!   restart recovery. A transition never returns while still `Transitioning`;
//! - the frontier-moving entry points (`begin_sync_transition`,
//!   `commit_sync_transition`, `flush_for_cloud_upload_within`, `rotate`,
//!   `complete_cloud_upload_seal`, `cancel_reversible_cloud_flush`) require a
//!   protocol ticket or rotation receipt, so no caller can run half of a
//!   paired transition.

use super::super::state::RuntimeState;
use crate::runtime::wal_transition::WalSealTicket;
use apply_op::TransactionApplyOp;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::Fs;
use cntryl_midge_durability::wal::policy::BatchConfig;
use cntryl_midge_durability::wal::{DurabilityPolicy, FsWalFactoryIo, WalRecord, WalWriter};
#[cfg(all(test, feature = "failpoints"))]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[cfg(all(test, feature = "failpoints"))]
const TXN_APPEND_BATCH_NO_SPACE_FAILPOINT_DISABLED_REQUEST_ID: u64 = u64::MAX;

#[cfg(all(test, feature = "failpoints"))]
static TXN_APPEND_BATCH_NO_SPACE_FAILPOINT_REQUEST_ID: AtomicU64 =
    AtomicU64::new(TXN_APPEND_BATCH_NO_SPACE_FAILPOINT_DISABLED_REQUEST_ID);

struct TxnSequencePlan {
    txn_id: u64,
    /// The one column family the transaction writes; its WAL frames carry it.
    cf_id: cntryl_midge_core::types::ColumnFamilyId,
    begin_seq: u64,
    first_op_seq: u64,
    commit_seq: u64,
}

impl TxnSequencePlan {
    /// Every sequence the transaction took.
    fn range(&self) -> std::ops::RangeInclusive<u64> {
        self.begin_seq..=self.commit_seq
    }
}

/// What reached the WAL and the memtables of units that failed to apply.
#[derive(Clone, Copy)]
struct UnappliedOutcome {
    /// The units' records are appended to the WAL.
    logged: bool,
    /// Some, but not all, of a unit's ops reached the memtables.
    partly_applied: bool,
}

struct TxnWalBatch {
    unit: Option<cntryl_midge_durability::wal::sequenced::SequencedWalUnit>,
    total_wal_bytes: usize,
    pending_wal_records: usize,
}

/// Inputs needed to prepare one transaction append.
pub(crate) struct TransactionAppendParams {
    pub request_id: u64,
    pub ops: Vec<crate::runtime::TransactionOp>,
    pub assertions: Vec<crate::runtime::KeyAssertion>,
    pub durability_policy: Option<DurabilityPolicy>,
    pub start_sequence: Option<u64>,
    pub conflict_policy: crate::runtime::ConflictPolicy,
}

/// Inputs needed to append one spilled transaction. Mirrors
/// `TransactionAppendParams` for the streamed-source variant.
pub(crate) struct SpilledTransactionAppendParams {
    pub request_id: u64,
    pub assertions: Vec<crate::runtime::KeyAssertion>,
    pub durability_policy: Option<DurabilityPolicy>,
    pub start_sequence: u64,
    pub conflict_policy: crate::runtime::ConflictPolicy,
}

/// Prepared transaction state that has allocated sequences but has not yet
/// published memtable updates.
pub(crate) struct PreparedTransactionAppend {
    request_id: u64,
    sequence_plan: TxnSequencePlan,
    apply_ops: Vec<TransactionApplyOp>,
    wal_batch: TxnWalBatch,
    effective_durability: DurabilityPolicy,
    memory_growth: Option<crate::runtime::memory::MemtableGrowth>,
}

/// A streamed transaction whose WAL records are appended but whose durable
/// sync and memtable publication are owned by the event-loop pipeline.
pub(crate) struct PreparedSpilledAppend {
    pub(crate) request_id: u64,
    pub(crate) last_sequence: u64,
    pub(crate) op_count: usize,
    pub(crate) touched_cfs: Vec<cntryl_midge_core::types::ColumnFamilyId>,
    pub(crate) effective_durability: DurabilityPolicy,
    sequence_plan: TxnSequencePlan,
    pub(crate) commit_time_millis: u64,
    pub(crate) logged: bool,
    _memory_growth: Option<crate::runtime::memory::MemtableGrowth>,
}

/// Result returned after a prepared transaction has been appended and applied.
pub(crate) struct TransactionAppendResult {
    pub request_id: u64,
    pub last_sequence: u64,
    pub op_count: usize,
    pub deferred: bool,
}

/// Outcome of a prepared group: the units applied, in order, and the error
/// that stopped the remaining units, if any.
pub(crate) struct PreparedGroupOutcome {
    pub applied: Vec<TransactionAppendResult>,
    pub failure: Option<MidgeError>,
}

/// The runtime thread retains this lexical root until physical sync and its
/// ledger proof settle. It intentionally cannot be sent to another thread.
pub(crate) struct PendingStrictSync {
    root: Option<cntryl_midge_durability::lease::WriterEffectGroup>,
    physical: cntryl_midge_durability::wal::traits::WalPendingSync,
    receipt: WalSyncReceipt,
    expected: cntryl_midge_durability::wal::traits::WalSyncPrefix,
    started: std::time::Instant,
    deadline: cntryl_midge_core::common::OperationDeadline,
}

pub(crate) struct PendingStrictAppend {
    root: Option<cntryl_midge_durability::lease::WriterEffectGroup>,
    physical: cntryl_midge_durability::wal::append_completion::WalPendingAppend,
    expected: cntryl_midge_durability::wal::append_completion::WalAppendPrefix,
    admitted: u64,
    previous_position: u64,
    total_wal_bytes: usize,
    pending_wal_records: usize,
    authority_prevalidated: bool,
    started: std::time::Instant,
    deadline: cntryl_midge_core::common::OperationDeadline,
}

impl PendingStrictAppend {
    pub(crate) fn poll(
        &self,
    ) -> Option<cntryl_midge_durability::wal::append_completion::AppendResult> {
        self.physical.try_complete()
    }
}

impl PendingStrictSync {
    pub(crate) fn poll(
        &self,
    ) -> Option<MidgeResult<cntryl_midge_durability::wal::traits::WalSyncCompletion>> {
        self.physical.try_complete()
    }
}

pub(crate) enum PendingStrictIo {
    Append(PendingStrictAppend),
    Sync(PendingStrictSync),
}

pub(crate) enum StrictIoCompletion {
    Append(cntryl_midge_durability::wal::append_completion::AppendResult),
    Sync(MidgeResult<cntryl_midge_durability::wal::traits::WalSyncCompletion>),
}

impl PendingStrictIo {
    pub(crate) fn poll(&self) -> Option<StrictIoCompletion> {
        match self {
            Self::Append(append) => append.poll().map(StrictIoCompletion::Append),
            Self::Sync(sync) => sync.poll().map(StrictIoCompletion::Sync),
        }
    }

    pub(crate) fn deadline(&self) -> cntryl_midge_core::common::OperationDeadline {
        match self {
            Self::Append(append) => append.deadline,
            Self::Sync(sync) => sync.deadline,
        }
    }

    pub(crate) fn register_receipt<'a>(
        &'a self,
        select: &mut crossbeam::channel::Select<'a>,
    ) -> usize {
        match self {
            Self::Append(append) => append.physical.register_receipt(select),
            Self::Sync(sync) => sync.physical.register_receipt(select),
        }
    }
}

enum TransactionIntent<'a> {
    Point {
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        key: &'a [u8],
        exists: bool,
    },
    Range {
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        start: &'a [u8],
        end: &'a [u8],
    },
}
use std::time::{Duration, Instant};

#[cfg(all(test, feature = "failpoints"))]
pub(crate) fn set_txn_append_batch_no_space_failpoint_request_id(request_id: Option<u64>) {
    TXN_APPEND_BATCH_NO_SPACE_FAILPOINT_REQUEST_ID.store(
        request_id.unwrap_or(TXN_APPEND_BATCH_NO_SPACE_FAILPOINT_DISABLED_REQUEST_ID),
        Ordering::SeqCst,
    );
}

#[cfg(test)]
pub(crate) use test_append::AppendParams;

/// Operational state of the filesystem WAL.
///
/// A filesystem-backed actor may accept durable work only in `Open`. Rotation
/// and fsync install `Transitioning` before their first irreversible or
/// potentially ambiguous I/O step. Any failure from that point is represented
/// as `Fenced`; the actor cannot accidentally behave as though its old writer
/// were still usable.
enum WalIoState {
    Memory,
    Open {
        fs: Arc<dyn Fs>,
        writer: Box<dyn WalWriter>,
    },
    Transitioning {
        fs: Arc<dyn Fs>,
        writer: Option<Box<dyn WalWriter>>,
        operation: WalTransitionOperation,
        sealed_segment: Option<u64>,
    },
    Fenced {
        fs: Arc<dyn Fs>,
        reason: String,
        sealed_segment: Option<u64>,
        /// This writer may be stale (lease or epoch check failed), as opposed
        /// to a local I/O failure that poisoned the WAL.
        authority_lost: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalTransitionOperation {
    Append,
    Sync,
    CloudFlush,
    Rotate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WalSyncReceipt {
    durable_sequence: u64,
    pending_writes: usize,
    pending_sync_count: usize,
    bytes_since_sync: usize,
    end_offset: Option<u64>,
    writer_epoch: u64,
    segment_id: u64,
    generation: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WalRotationReceipt {
    sealed_segment: u64,
    next_segment: u64,
    max_sequence: u64,
}

impl WalRotationReceipt {
    #[must_use]
    pub(crate) fn sealed_segment(self) -> u64 {
        self.sealed_segment
    }

    #[must_use]
    pub(crate) fn next_segment(self) -> u64 {
        self.next_segment
    }

    #[must_use]
    pub(crate) fn max_sequence(self) -> u64 {
        self.max_sequence
    }

    #[cfg(test)]
    pub(crate) fn for_test(sealed_segment: u64, next_segment: u64, max_sequence: u64) -> Self {
        Self {
            sealed_segment,
            next_segment,
            max_sequence,
        }
    }
}

/// Actor handling WAL operations
pub struct WalActor {
    io: WalIoState,
    /// Logical fencing cannot detach or synchronously join an admitted worker
    /// while the runtime still needs to service completion/control messages.
    fenced_writer: Option<Box<dyn WalWriter>>,
    /// Operational counters of the owning engine; shared with every writer.
    counters: cntryl_midge_core::telemetry::CounterSink,
    storage_budget: Option<cntryl_midge_storage::LocalStorageBudget>,
    /// The event loop's read resources (reader and block caches), shared by
    /// transaction validation so its SST reads reuse cached readers (#492).
    read_resources: Option<Arc<crate::runtime::read_resources::ReadResources>>,
    /// Buffered writes pending sync
    pending_sync_count: usize,
    /// Durability policy (determines sync behavior)
    durability_policy: DurabilityPolicy,
    /// Bytes written since last sync (for batched mode)
    bytes_since_sync: usize,
    /// Batch configuration governing `max_delay_ms` and `max_bytes`
    batch_config: BatchConfig,
    /// Last wall-clock time we performed a WAL fsync
    last_sync_instant: Instant,
    /// Maximum wait for storage append, flush, and sync acknowledgements.
    storage_io_timeout: Duration,

    /// Fencing epoch assigned when this writer acquired leadership.
    /// Stamped on every WAL record so stale writers can be detected.
    current_epoch: u64,
    lease_validity: Option<Arc<cntryl_midge_durability::lease::LeaseValidity>>,

    /// Optional leader store for writer ownership validation. Provider stores
    /// validate once per logical write group and at ungrouped sync boundaries;
    /// filesystem stores validate under the physical effect lock.
    leader_store: Option<Arc<dyn cntryl_midge_durability::lease::LeaderStore>>,
    /// This writer's own lease holder identity, checked alongside epoch at
    /// each fencing validation.
    leader_holder_id: String,
    /// A strict transaction group was remotely validated immediately before
    /// its WAL effects, so its following fsync does not repeat that request.
    sync_authority_prevalidated: bool,
    /// Largest transaction WAL footprint recovery can replay, when bounded.
    max_replayable_txn_bytes: Option<usize>,

    // === Optional instrumentation ===
    sync_calls: u64,
    sync_total: Duration,

    // WAL append instrumentation
    append_calls: u64,
    append_total: Duration,
}

mod append_pipeline;
mod apply_op;
mod authority;
mod durability;
mod memtable_apply;
pub(crate) use memtable_apply::{MemtableApplyAuthority, MemtableApplyJob, MemtableApplyPlan};
mod rotation;
mod spill;
mod spill_validation;
mod staged_writes;
mod strict_pipeline;
#[cfg(test)]
mod test_append;
mod transaction;
mod transaction_state;
mod validation_proof;
pub(crate) use spill_validation::{
    SpilledValidationInput, SpilledValidationProof, SpilledValidationSources,
};
pub(crate) use staged_writes::StagedWriteOverlay;
pub(crate) use validation_proof::{CommitValidationProof, ValidationCut};

impl WalActor {
    #[cfg(test)]
    pub(crate) fn reopen_empty_writer_from_state_for_test(
        &mut self,
        state: &RuntimeState,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        if self.pending_sync_count != 0
            || self.bytes_since_sync != 0
            || state.wal.pending_writes != 0
        {
            return Err(cntryl_midge_core::common::MidgeError::Internal(
                "cannot realign WAL fixture with pending writes or syncs".into(),
            ));
        }
        let fs = state.wal.history.segment_files().ok_or_else(|| {
            cntryl_midge_core::common::MidgeError::Internal(
                "cannot realign a memory-mode WAL fixture writer".into(),
            )
        })?;
        let writer = match &self.io {
            WalIoState::Open { writer, .. }
                if writer.tail().first_seq.is_none()
                    && writer.tail().last_seq.is_none()
                    && writer.current_pos()
                        == cntryl_midge_durability::wal::format::HEADER_LEN as u64 =>
            {
                FsWalFactoryIo::new(Arc::clone(&fs))
                    .with_io_timeout(self.storage_io_timeout)
                    .with_counters(self.counters.clone())
                    .with_write_authority(self.write_authority())
                    .open_segment(state.wal.open_segment())?
            }
            WalIoState::Open { .. } => {
                return Err(cntryl_midge_core::common::MidgeError::Internal(
                    "cannot realign WAL fixture after the writer has accepted records".into(),
                ));
            }
            _ => {
                return Err(cntryl_midge_core::common::MidgeError::Internal(
                    "cannot realign WAL fixture while the actor is not open".into(),
                ));
            }
        };
        match &mut self.io {
            WalIoState::Open {
                fs: current_fs,
                writer: current_writer,
            } => {
                *current_fs = fs;
                *current_writer = writer;
                Ok(())
            }
            _ => Err(cntryl_midge_core::common::MidgeError::Internal(
                "WAL actor changed state while realigning fixture writer".into(),
            )),
        }
    }

    #[cfg(test)]
    pub(crate) fn replace_writer_for_test(&mut self, writer: Box<dyn WalWriter>) {
        writer.set_write_authority(self.write_authority());
        match &mut self.io {
            WalIoState::Open {
                writer: current, ..
            } => *current = writer,
            WalIoState::Memory => {
                self.io = WalIoState::Open {
                    fs: Arc::new(cntryl_midge_core::io::MockFs::new()),
                    writer,
                };
            }
            WalIoState::Transitioning { .. } | WalIoState::Fenced { .. } => {
                panic!("cannot replace a WAL writer while the actor is not open")
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn install_filesystem_for_test(
        &mut self,
        fs: Arc<dyn Fs>,
        writer: Box<dyn WalWriter>,
    ) {
        writer.set_write_authority(self.write_authority());
        self.io = WalIoState::Open { fs, writer };
    }

    /// Stop the private WAL before asking the cloud owner to release.
    /// Dropping the writer joins its worker and reports the closed tip.
    pub(crate) fn close_private_wal(&mut self, state: &RuntimeState) -> MidgeResult<()> {
        let WalIoState::Open { fs, writer } = &self.io else {
            return Err(MidgeError::Fenced("private WAL not open".into()));
        };
        let owner = state
            .wal
            .cloud_owner()
            .ok_or_else(|| MidgeError::Fenced("missing private WAL owner".into()))?;
        owner.check(fs, self.current_epoch)?;
        if state.wal.pending_writes != 0
            || self.open_segment_max_sequence() != 0
            || writer.selected_prefix() != state.wal.selected
        {
            return Err(MidgeError::Busy("private WAL not drained".into()));
        }
        self.io = WalIoState::Fenced {
            fs: fs.clone(),
            reason: "private WAL closed".into(),
            sealed_segment: None,
            authority_lost: false,
        };
        Ok(())
    }

    fn writer(&self) -> Option<&dyn WalWriter> {
        match &self.io {
            WalIoState::Open { writer, .. }
            | WalIoState::Transitioning {
                writer: Some(writer),
                ..
            } => Some(writer.as_ref()),
            WalIoState::Memory
            | WalIoState::Transitioning { writer: None, .. }
            | WalIoState::Fenced { .. } => None,
        }
    }

    fn writer_mut(&mut self) -> Option<&mut (dyn WalWriter + '_)> {
        match &mut self.io {
            WalIoState::Open { writer, .. }
            | WalIoState::Transitioning {
                writer: Some(writer),
                ..
            } => Some(writer.as_mut()),
            WalIoState::Memory
            | WalIoState::Transitioning { writer: None, .. }
            | WalIoState::Fenced { .. } => None,
        }
    }

    fn filesystem(&self) -> Option<Arc<dyn Fs>> {
        match &self.io {
            WalIoState::Open { fs, .. }
            | WalIoState::Transitioning { fs, .. }
            | WalIoState::Fenced { fs, .. } => Some(Arc::clone(fs)),
            WalIoState::Memory => None,
        }
    }

    /// Whether the actor can accept durable work right now.
    pub(crate) fn is_open(&self) -> bool {
        matches!(self.io, WalIoState::Memory | WalIoState::Open { .. })
    }

    pub(crate) fn is_fenced(&self) -> bool {
        matches!(self.io, WalIoState::Fenced { .. })
    }

    /// Whether the actor is fenced because writer authority was lost or could
    /// not be proven, as opposed to a local failure poisoning the WAL.
    pub(crate) fn authority_lost(&self) -> bool {
        matches!(
            self.io,
            WalIoState::Fenced {
                authority_lost: true,
                ..
            }
        )
    }

    pub(crate) fn fenced_sealed_segment(&self) -> Option<u64> {
        match self.io {
            WalIoState::Transitioning { sealed_segment, .. }
            | WalIoState::Fenced { sealed_segment, .. } => sealed_segment,
            WalIoState::Memory | WalIoState::Open { .. } => None,
        }
    }

    /// Roll back a `CloudFlush` transition that has not yet renamed anything.
    ///
    /// Requires the seal ticket of the transition being cancelled so the
    /// rollback cannot be issued outside the protocol-owned seal.
    pub(crate) fn cancel_reversible_cloud_flush(
        &mut self,
        _ticket: &WalSealTicket,
    ) -> MidgeResult<()> {
        match self.io {
            WalIoState::Transitioning {
                operation: WalTransitionOperation::CloudFlush,
                sealed_segment: None,
                ..
            } => self.finish_io_transition(),
            WalIoState::Memory | WalIoState::Open { .. } => Ok(()),
            _ => Err(self.io_error().unwrap_or_else(|| {
                MidgeError::Internal("WAL cloud flush cannot be rolled back".to_string())
            })),
        }
    }

    fn begin_io_transition(&mut self, operation: WalTransitionOperation) -> MidgeResult<()> {
        let previous = std::mem::replace(&mut self.io, WalIoState::Memory);
        match previous {
            WalIoState::Memory => {
                self.io = WalIoState::Memory;
                Ok(())
            }
            WalIoState::Open { fs, writer } => {
                self.io = WalIoState::Transitioning {
                    fs,
                    writer: Some(writer),
                    operation,
                    sealed_segment: None,
                };
                Ok(())
            }
            WalIoState::Transitioning {
                fs,
                writer,
                operation: WalTransitionOperation::CloudFlush,
                sealed_segment: None,
            } if operation == WalTransitionOperation::Rotate => {
                self.io = WalIoState::Transitioning {
                    fs,
                    writer,
                    operation,
                    sealed_segment: None,
                };
                Ok(())
            }
            unavailable => {
                self.io = unavailable;
                Err(self.io_error().unwrap_or_else(|| {
                    MidgeError::Internal("WAL transition is unavailable".to_string())
                }))
            }
        }
    }

    fn finish_io_transition(&mut self) -> MidgeResult<()> {
        let previous = std::mem::replace(&mut self.io, WalIoState::Memory);
        match previous {
            WalIoState::Memory => Ok(()),
            WalIoState::Transitioning {
                fs,
                writer: Some(writer),
                ..
            } => {
                self.io = WalIoState::Open { fs, writer };
                Ok(())
            }
            unavailable => {
                self.io = unavailable;
                Err(self.io_error().unwrap_or_else(|| {
                    MidgeError::Internal("WAL transition lost its writer".to_string())
                }))
            }
        }
    }

    fn mark_transition_sealed(&mut self, segment_id: u64) {
        if let WalIoState::Transitioning { sealed_segment, .. } = &mut self.io {
            *sealed_segment = Some(segment_id);
        }
    }

    fn take_transition_writer(&mut self) -> Option<Box<dyn WalWriter>> {
        match &mut self.io {
            WalIoState::Transitioning { writer, .. } => writer.take(),
            WalIoState::Memory | WalIoState::Open { .. } | WalIoState::Fenced { .. } => None,
        }
    }

    fn install_transition_writer(&mut self, writer: Box<dyn WalWriter>) -> MidgeResult<()> {
        writer.set_write_authority(self.write_authority());
        match &mut self.io {
            WalIoState::Transitioning {
                writer: current, ..
            } => {
                *current = Some(writer);
                Ok(())
            }
            _ => Err(MidgeError::Internal(
                "replacement WAL writer arrived outside rotation transition".to_string(),
            )),
        }
    }

    fn io_error(&self) -> Option<MidgeError> {
        match &self.io {
            WalIoState::Memory | WalIoState::Open { .. } => None,
            WalIoState::Transitioning {
                operation,
                sealed_segment,
                ..
            } => Some(MidgeError::RecoveryFailed(format!(
                "WAL {operation:?} transition did not complete{}; restart is required",
                sealed_segment.map_or_else(String::new, |segment| format!(
                    " after sealing segment {segment}"
                ))
            ))),
            WalIoState::Fenced {
                reason,
                sealed_segment,
                authority_lost,
                ..
            } => {
                let message = format!(
                    "{reason}{}",
                    sealed_segment.map_or_else(String::new, |segment| format!(
                        "; sealed segment {segment} requires restart recovery"
                    ))
                );
                // Only lost authority is `Fenced`. A WAL poisoned by local
                // I/O needs a restart, which is what `RecoveryFailed` says.
                Some(if *authority_lost {
                    MidgeError::Fenced(message)
                } else {
                    MidgeError::RecoveryFailed(format!("local WAL is poisoned: {message}"))
                })
            }
        }
    }

    /// Stop the WAL after a local failure it cannot recover from in place.
    pub(crate) fn fence_transition(&mut self, state: &mut RuntimeState, reason: impl Into<String>) {
        self.fence_with_cause(state, reason, false);
    }

    /// Stop the WAL, recording whether writer authority was lost (lease or
    /// epoch) or the WAL was poisoned by I/O. Once lost, authority stays lost.
    pub(crate) fn fence_with_cause(
        &mut self,
        state: &mut RuntimeState,
        reason: impl Into<String>,
        authority_lost: bool,
    ) {
        let reason = reason.into();
        let previous = std::mem::replace(&mut self.io, WalIoState::Memory);
        self.io = match previous {
            WalIoState::Memory => WalIoState::Memory,
            WalIoState::Open { fs, writer } => {
                self.fenced_writer = Some(writer);
                WalIoState::Fenced {
                    fs,
                    reason,
                    sealed_segment: None,
                    authority_lost,
                }
            }
            WalIoState::Transitioning {
                fs,
                writer,
                sealed_segment,
                ..
            } => {
                if let Some(writer) = writer {
                    self.fenced_writer = Some(writer);
                }
                WalIoState::Fenced {
                    fs,
                    reason,
                    sealed_segment,
                    authority_lost,
                }
            }
            WalIoState::Fenced {
                fs,
                sealed_segment,
                authority_lost: already_lost,
                ..
            } => WalIoState::Fenced {
                fs,
                reason,
                sealed_segment,
                authority_lost: authority_lost || already_lost,
            },
        };
        if !matches!(self.io, WalIoState::Memory) {
            state.mark_persistence_anomaly();
        }
    }

    fn duration_nanos_u64(duration: Duration) -> u64 {
        u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
    }

    fn u64_to_f64(value: u64) -> f64 {
        let upper = u32::try_from(value >> 32).unwrap_or(u32::MAX);
        let lower = u32::try_from(value & u64::from(u32::MAX)).unwrap_or(u32::MAX);
        f64::from(upper) * 4_294_967_296.0 + f64::from(lower)
    }

    /// Route this actor's (and its writers') events to an engine's counters.
    pub(crate) fn attach_counters(&self, diagnostics: &crate::diagnostics::RuntimeDiagnostics) {
        diagnostics.attach(&self.counters);
    }

    fn record_no_space_event(counters: &cntryl_midge_core::telemetry::CounterSink) {
        counters.record(|m| {
            m.record_no_space_event();
            m.record_write_stall_no_space();
        });
    }

    fn finish_append_instrumentation(&mut self, bytes_written: u64, elapsed: Duration) {
        self.append_calls += 1;
        self.append_total += elapsed;
        self.counters.record(|m| {
            m.record_wal_append(bytes_written);
            m.record_wal_append_count();
            m.record_wal_append_ns(Self::duration_nanos_u64(elapsed));
        });
    }

    /// Open the WAL actor over `state`'s segment ledger: a file-backed WAL
    /// appends to the ledger's open segment, a memory-mode one nowhere.
    pub(crate) fn open(
        state: &RuntimeState,
        durability_policy: DurabilityPolicy,
        batch_config: BatchConfig,
        writer_epoch: u64,
        storage_io_timeout: Duration,
    ) -> MidgeResult<Self> {
        let counters = cntryl_midge_core::telemetry::CounterSink::default();
        let io = if let Some(writer) =
            state
                .wal
                .take_selected_writer(&state.fs, writer_epoch, storage_io_timeout)?
        {
            WalIoState::Open {
                fs: state.fs.clone(),
                writer,
            }
        } else {
            match state.wal.history.segment_files() {
                None => WalIoState::Memory,
                Some(fs) => {
                    let factory = FsWalFactoryIo::new(Arc::clone(&fs))
                        .with_io_timeout(storage_io_timeout)
                        .with_counters(counters.clone());
                    let writer = factory.open_segment(state.wal.open_segment())?;
                    WalIoState::Open { fs, writer }
                }
            }
        };

        let actor = Self {
            fenced_writer: None,
            io,
            counters,
            storage_budget: None,
            read_resources: None,
            pending_sync_count: 0,
            durability_policy,
            bytes_since_sync: 0,
            sync_calls: 0,
            sync_total: Duration::from_secs(0),
            append_calls: 0,
            append_total: Duration::from_secs(0),
            batch_config,
            last_sync_instant: Instant::now(),
            storage_io_timeout,
            current_epoch: writer_epoch,
            lease_validity: None,
            leader_store: None,
            leader_holder_id: String::new(),
            sync_authority_prevalidated: false,
            max_replayable_txn_bytes: None,
        };

        // Log resolved WAL mode for diagnostics
        tracing::info!(
            wal_policy = ?actor.durability_policy,
            batching_enabled = matches!(actor.durability_policy, DurabilityPolicy::Batched) || matches!(actor.durability_policy, DurabilityPolicy::CloudAsync),
            max_delay_ms = actor.batch_config.max_delay_ms,
            max_bytes = actor.batch_config.max_bytes,
            "WAL actor initialized"
        );

        Ok(actor)
    }

    pub(crate) fn durability_policy(&self) -> DurabilityPolicy {
        self.durability_policy
    }

    pub(crate) fn set_max_replayable_txn_bytes(&mut self, limit: Option<usize>) {
        self.max_replayable_txn_bytes = limit;
    }

    /// Reject a transaction recovery could not replay, before any byte of it
    /// is written.
    fn ensure_replayable_transaction(&self, wal_bytes: usize) -> MidgeResult<()> {
        match self.max_replayable_txn_bytes {
            Some(limit) if wal_bytes > limit => Err(MidgeError::ResourceLimit(format!(
                "transaction needs {wal_bytes} WAL replay bytes; recovery replays at most {limit} bytes with the configured memory budget"
            ))),
            _ => Ok(()),
        }
    }

    pub(crate) fn set_storage_budget(&mut self, storage: &cntryl_midge_storage::HybridStorage) {
        self.storage_budget = storage
            .ephemeral_sst_cache_enabled()
            .then(|| storage.local_budget());
    }

    pub(crate) fn set_local_budget(&mut self, budget: cntryl_midge_storage::LocalStorageBudget) {
        self.storage_budget = Some(budget);
    }

    pub(crate) fn storage_budget(&self) -> Option<&cntryl_midge_storage::LocalStorageBudget> {
        self.storage_budget.as_ref()
    }

    #[cfg(test)]
    pub(crate) fn has_read_resources(&self) -> bool {
        self.read_resources.is_some()
    }

    /// Lets transaction validation read through the event loop's reader and
    /// block caches instead of opening SSTs per validated op (#492).
    pub(crate) fn set_read_resources(
        &mut self,
        resources: Option<Arc<crate::runtime::read_resources::ReadResources>>,
    ) {
        self.read_resources = resources;
    }

    fn admit_wal_records(&self, state: &RuntimeState, records: &[WalRecord]) -> MidgeResult<u64> {
        let Some(storage) = self
            .storage_budget
            .as_ref()
            .filter(|_| self.writer().is_some())
        else {
            return Ok(0);
        };
        let bytes = records.iter().try_fold(0_u64, |total, record| {
            let frame = cntryl_midge_durability::wal::encoding::record_frame_size_bound(record)?;
            total
                .checked_add(u64::try_from(frame).unwrap_or(u64::MAX))
                .ok_or_else(|| {
                    cntryl_midge_core::common::MidgeError::ResourceLimit(
                        "WAL batch size overflow".into(),
                    )
                })
        })?;
        storage.admit_write_wal(bytes, || self.reclaimable_cloud_wal_bytes(state))?;
        Ok(bytes)
    }

    /// Live ledger members are owned by the seal/upload/retirement protocol.
    /// Journal files, orphans, and unresolved unlinks contribute no credit.
    pub(crate) fn reclaimable_cloud_wal_bytes(&self, state: &RuntimeState) -> u64 {
        if !self.is_cloud_async() || self.is_fenced() || state.is_memory_mode() {
            return 0;
        }
        let sealed = state
            .wal
            .history
            .ledger()
            .member_facts()
            .filter_map(|member| member.sealed.as_ref())
            .map(|facts| facts.data_len.saturating_add(facts.footer_frame_bytes()))
            .fold(0_u64, u64::saturating_add);
        // A non-empty open segment has its own scheduled seal deadline.
        let open = self
            .writer()
            .filter(|_| state.wal.pending_writes > 0)
            .map_or(0, |writer| {
                writer
                    .current_pos()
                    .saturating_sub(cntryl_midge_durability::wal::format::HEADER_LEN as u64)
            });
        sealed.saturating_add(open)
    }

    fn settle_wal_append(&self, admitted: u64, previous_position: u64) {
        if admitted == 0 {
            return;
        }
        let Some(storage) = &self.storage_budget else {
            return;
        };
        let actual = self
            .writer()
            .map_or(
                previous_position,
                cntryl_midge_durability::wal::WalWriter::current_pos,
            )
            .saturating_sub(previous_position);
        storage.settle_local_wal_admission(admitted, actual);
    }

    fn settle_failed_wal_append(
        &self,
        admitted: u64,
        failure: cntryl_midge_durability::wal::traits::WalAppendError,
    ) -> cntryl_midge_core::common::MidgeError {
        if failure.unchanged {
            if let Some(storage) = &self.storage_budget {
                storage.settle_local_wal_admission(admitted, 0);
            }
        }
        if matches!(
            failure.error,
            cntryl_midge_core::common::MidgeError::NoSpace(_)
        ) {
            Self::record_no_space_event(&self.counters);
        }
        cntryl_midge_core::common::error::classify_commit_error(failure.error, failure.unchanged)
    }

    /// Attach a leader store for epoch validation at sync boundaries, along
    /// with this writer's own holder identity.
    pub fn set_leader_store(
        &mut self,
        store: Arc<dyn cntryl_midge_durability::lease::LeaderStore>,
        holder_id: String,
    ) {
        self.leader_store = Some(store);
        self.leader_holder_id = holder_id;
        self.sync_authority_prevalidated = false;
        if let Some(writer) = self.writer() {
            writer.set_write_authority(self.write_authority());
        }
    }

    #[cfg(test)]
    pub fn batch_config(&self) -> cntryl_midge_durability::wal::policy::BatchConfig {
        self.batch_config
    }

    /// Set durability policy and optional batch config at runtime
    #[cfg(test)]
    pub fn set_durability(
        &mut self,
        policy: DurabilityPolicy,
        batch_config: cntryl_midge_durability::wal::policy::BatchConfig,
    ) {
        // Update batch config and policy atomically
        self.batch_config = batch_config;
        self.durability_policy = policy;
    }

    pub fn is_cloud_async(&self) -> bool {
        matches!(self.durability_policy, DurabilityPolicy::CloudAsync)
    }

    fn ensure_filesystem_wal_available(&self, state: &mut RuntimeState) -> MidgeResult<()> {
        if let Some(error) = self.io_error() {
            state.mark_persistence_anomaly();
            return Err(error);
        }
        Ok(())
    }

    fn ensure_write_durability_available(
        &self,
        state: &mut RuntimeState,
        durability_policy: DurabilityPolicy,
    ) -> MidgeResult<()> {
        // A fenced filesystem WAL cannot safely accept even BestEffort writes:
        // without a writer they would otherwise be applied only in memory.
        if self.is_fenced() {
            return self.ensure_filesystem_wal_available(state);
        }
        if matches!(durability_policy, DurabilityPolicy::BestEffort) {
            return Ok(());
        }
        self.ensure_filesystem_wal_available(state)
    }

    /// Refuse a write, under any durability policy, to a family whose active
    /// memtable holds a partly applied unit. That memtable cannot freeze
    /// until restart, so the family could never persist the write it would
    /// acknowledge; refusing it before it reaches the memtable keeps the
    /// write unacknowledged instead of acknowledged and unflushable.
    fn ensure_family_accepts_writes(
        state: &RuntimeState,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) -> MidgeResult<()> {
        if state.partial_apply_prefix {
            return Err(MidgeError::RecoveryFailed(
                "a transaction holds a partial global applied prefix; restart before writing to any family".into(),
            ));
        }
        match state
            .get_cf(cf_id)
            .and_then(crate::runtime::state::ColumnFamilyState::partially_applied_commit)
        {
            Some(commit_seq) => Err(MidgeError::RecoveryFailed(format!(
                "column family {cf_id} holds a partly applied transaction committed at \
                 sequence {commit_seq}; restart before writing to it"
            ))),
            None => Ok(()),
        }
    }

    /// Stop a writer whose units in `plans`, with sequences allocated and WAL
    /// records (if `outcome.logged`) appended, did not reach the memtables
    /// whole.
    ///
    /// Replay keeps a unit iff its commit is above the family's flush
    /// frontier, so a unit none of whose ops reached the memtables is kept or
    /// dropped whole whatever frontier a later flush publishes: the WAL is
    /// only fenced. A partly applied unit would reach a flushed SST in part,
    /// so its family is marked and refuses to freeze, and to take writes,
    /// until restart. Restart then replays a logged unit whole (#537) and
    /// discards an unlogged `BestEffort` one whole.
    ///
    /// The caller learns `OutcomeUnknown` for a logged unit,
    /// which replay may apply; `Fenced` only when nothing was logged or
    /// applied; and `RecoveryFailed` otherwise.
    fn fail_unapplied_transactions(
        &mut self,
        state: &mut RuntimeState,
        plans: &[&TxnSequencePlan],
        outcome: UnappliedOutcome,
        error: MidgeError,
    ) -> MidgeError {
        if outcome.partly_applied {
            state.partial_apply_prefix = true;
            for plan in plans {
                if let Some(cf) = state.get_cf_mut(plan.cf_id) {
                    cf.mark_partially_applied(plan.commit_seq);
                }
            }
        }
        let txn_ids = plans
            .iter()
            .map(|plan| plan.txn_id.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let message = match (outcome.logged, outcome.partly_applied) {
            (true, true) => format!(
                "transaction {txn_ids} is logged in the WAL but only part of it reached the \
                 memtables; it may be applied on restart, and then whole: {error}"
            ),
            (false, true) => format!(
                "transaction {txn_ids} has no WAL record and only part of it reached the \
                 memtables; restart discards all of it: {error}"
            ),
            (true, false) => format!(
                "transaction {txn_ids} is logged in the WAL but none of it reached the \
                 memtables; it may be applied on restart: {error}"
            ),
            (false, false) => format!(
                "transaction {txn_ids} has no WAL record and none of it reached the \
                 memtables; it is not applied: {error}"
            ),
        };
        self.fence_with_cause(state, message.clone(), Self::is_authority_failure(&error));
        state.mark_persistence_anomaly();
        if outcome.logged {
            // Replay may apply a logged unit, so its outcome is unknown.
            Self::appended_unit_error(MidgeError::RecoveryFailed(message))
        } else if !outcome.partly_applied && matches!(error, MidgeError::Fenced(_)) {
            // Nothing logged and nothing applied: definitely not applied.
            error
        } else {
            MidgeError::RecoveryFailed(message)
        }
    }

    pub(crate) fn is_authority_failure(error: &MidgeError) -> bool {
        matches!(
            error,
            MidgeError::Fenced(_)
                | MidgeError::LeaseHeld(_)
                | MidgeError::LeaseUnavailable(_)
                | MidgeError::LeaseIndeterminate(_)
                | MidgeError::LeaseEpochExhausted
        )
    }

    /// The caller's error for units whose WAL frames may be in the file when
    /// a later step fails before any of them is applied. Replay may still
    /// apply them. A lease or authority error reads as "not applied" or
    /// "retry", either of which could apply the unit twice, so it becomes
    /// `OutcomeUnknown`, including a failed fsync or an ambiguous append.
    fn appended_unit_error(error: MidgeError) -> MidgeError {
        cntryl_midge_core::common::error::classify_commit_error(error, false)
    }

    pub(crate) fn can_coalesce_transaction_append(
        &self,
        durability_policy: Option<DurabilityPolicy>,
    ) -> bool {
        self.coalesced_transaction_durability(durability_policy)
            .is_some()
    }

    pub(crate) fn coalesced_transaction_durability(
        &self,
        durability_policy: Option<DurabilityPolicy>,
    ) -> Option<DurabilityPolicy> {
        let effective_durability = durability_policy.unwrap_or(self.durability_policy);
        let compatible = if self.is_cloud_async() {
            match effective_durability {
                DurabilityPolicy::Strict => self.writer().is_some(),
                DurabilityPolicy::CloudAsync => self.supports_sequenced_submission(),
                _ => false,
            }
        } else {
            matches!(
                effective_durability,
                DurabilityPolicy::Strict | DurabilityPolicy::Batched
            ) && self.writer().is_some()
        };
        compatible.then_some(effective_durability)
    }

    pub fn bytes_since_sync(&self) -> usize {
        self.bytes_since_sync
    }

    /// The records the open segment holds: what sealing it would cover.
    /// Memory mode holds none.
    pub(crate) fn open_tail(&self) -> cntryl_midge_durability::wal::format::SegmentTail {
        self.writer()
            .map(cntryl_midge_durability::wal::WalWriter::tail)
            .unwrap_or_default()
    }

    /// How close the retained segment history is to its limit.
    pub(crate) fn history_pressure(&self) -> cntryl_midge_durability::wal::traits::HistoryPressure {
        self.writer()
            .map(cntryl_midge_durability::wal::WalWriter::history_pressure)
            .unwrap_or_default()
    }

    /// The highest sequence the open segment holds, or zero when it holds
    /// none: what a seal ticket names.
    pub(crate) fn open_segment_max_sequence(&self) -> u64 {
        self.open_tail().last_seq.unwrap_or(0)
    }

    /// Retire every WAL segment below `to` through `state`'s ledger. Memory
    /// mode keeps no segment files, so only the ledger moves.
    ///
    /// # Errors
    ///
    /// Refuses while the actor is fenced: a fenced writer changes no
    /// history. Otherwise returns the ledger's error, having removed nothing.
    pub(crate) fn retire_wal_below(
        &self,
        state: &mut RuntimeState,
        to: cntryl_midge_durability::wal::ledger::SegmentId,
    ) -> MidgeResult<crate::runtime::wal_history::RetiredWal> {
        if self.is_fenced() {
            return Err(self
                .io_error()
                .unwrap_or_else(|| MidgeError::RecoveryFailed("the WAL is fenced".to_string())));
        }
        state.wal.history.retire_below(to)
    }

    #[cfg(test)]
    pub fn pending_sync_count(&self) -> usize {
        self.pending_sync_count
    }

    /// Number of times `sync_internal` has been called (for tests/diagnostics)
    #[cfg(test)]
    pub fn sync_calls(&self) -> u64 {
        self.sync_calls
    }

    /// Number of physical append calls made by this actor (for tests/diagnostics).
    #[cfg(test)]
    pub fn append_calls(&self) -> u64 {
        self.append_calls
    }
}

#[cfg(test)]
mod tests;

impl WalActor {
    /// Replace the open writer's authority check, as a lease would.
    #[cfg(all(test, feature = "failpoints"))]
    pub(crate) fn set_write_authority_for_test(
        &self,
        authority: cntryl_midge_durability::wal::traits::WriteAuthority,
    ) {
        if let Some(writer) = self.writer() {
            writer.set_write_authority(Some(authority));
        }
    }

    pub(crate) fn set_lease_validity(
        &mut self,
        validity: Option<Arc<cntryl_midge_durability::lease::LeaseValidity>>,
    ) {
        self.lease_validity = validity;
        if let Some(writer) = self.writer() {
            writer.set_write_authority(self.write_authority());
        }
    }

    pub(crate) fn write_authority(
        &self,
    ) -> Option<cntryl_midge_durability::wal::traits::WriteAuthority> {
        let validity = self.lease_validity.clone();
        let leader_store = self.leader_store.clone();
        if validity.is_none() && leader_store.is_none() {
            return None;
        }
        let holder_id = self.leader_holder_id.clone();
        let epoch = self.current_epoch;
        let timeout = self.storage_io_timeout;
        Some(Arc::new(authority::LeaseWriterAuthority {
            validity,
            leader_store,
            holder_id,
            epoch,
            timeout,
        }))
    }

    fn validate_writer_admission(&mut self, state: &mut RuntimeState) -> MidgeResult<bool> {
        let Some(store) = &self.leader_store else {
            return Ok(false);
        };
        match store.validate_write_admission(
            &self.leader_holder_id,
            self.current_epoch,
            self.storage_io_timeout,
        ) {
            Ok(()) => Ok(true),
            Err(error) => {
                let context = "WAL writer admission validation";
                let error = match error {
                    // Nothing is logged yet. `Timeout` says that the write may
                    // be in the WAL, which stops the writer for good.
                    error @ cntryl_midge_durability::lease::LeaseError::Timeout(_) => {
                        MidgeError::Busy(format!(
                            "{context}: writer lease authority is unavailable: {error}"
                        ))
                    }
                    error => error.into_validation_error(context),
                };
                if Self::is_authority_failure(&error) {
                    self.fence_with_cause(
                        state,
                        format!("WAL writer admission authority validation failed: {error}"),
                        true,
                    );
                }
                Err(error)
            }
        }
    }

    fn ensure_lease_validity(&self) -> MidgeResult<()> {
        if let Some(validity) = &self.lease_validity {
            validity.remaining(self.current_epoch).map_err(|error| {
                error.into_validation_error("monotonic writer lease validity lost")
            })?;
        }
        Ok(())
    }
}
