//! Transaction API for multi-key ACID operations
//!
//! Provides transaction support with:
//! - Multi-key atomic operations
//! - Snapshot isolation with repeatable reads
//! - Rollback and commit semantics
//! - Column-family scoped transactions

use super::iterator::ScanLatencyObserver;
use super::{Query, ScanIterator};
use crate::engine::api::write_options::effective_wal_durability_policy;
use crate::engine::api::{CommitRelease, CommitSpan, ExpectedCommit};
use crate::engine::ingest::IngestCoordinator;
use crate::engine::ColumnFamilyId;
use crate::runtime::read_snapshot::{SnapshotCell, SnapshotScan, BATCH_GET_CHUNK};
use crate::runtime::transaction_spill::{
    IntentEntry, IntentKeyScan, IntentLookup, TransactionMemoryPool, TransactionWriteSet,
};
use crate::runtime::{Confirmation, KeyAssertion, PendingCommit, RuntimeHandle, SentCommit};
use bytes::Bytes;
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::telemetry::metrics::CommitDurabilityKind;
use cntryl_midge_core::types::ConflictPolicy;
use cntryl_midge_table::memtable::SingleSourceRows;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The first group of a bounded batch: one key for each 128 KiB of its limit.
const FIRST_GROUP_KEYS: usize = 8;
const FIRST_GROUP_VALUE: usize = 128 * 1024;

/// One point read in this many, per thread, is timed for the point-read
/// latency histogram. A memtable hit costs about 250 ns and two clock reads
/// cost about 25 ns, so timing every read would be a 10% tax; sampling keeps
/// the histogram always on at well under 2%.
const POINT_READ_SAMPLE_INTERVAL: u32 = 16;

thread_local! {
    static POINT_READ_SAMPLE: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

const ASSERTION_ACCOUNTING_OVERHEAD: usize = 256;

/// Transaction mode controls read/write capabilities
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionMode {
    /// Read-only transaction; writes forbidden
    ReadOnly,
    /// Read-write transaction; point writes are allowed
    ReadWrite,
}

/// Transaction for multi-key ACID operations
///
/// Collects read and write intents, validates them, and commits atomically.
/// Thread-safe; multiple transactions can be in flight simultaneously.
pub struct Transaction {
    runtime_handle: RuntimeHandle,
    coordinator: Arc<IngestCoordinator>,
    /// Column family this transaction is bound to
    cf_id: ColumnFamilyId,
    /// Transaction mode (`ReadOnly` or `ReadWrite`)
    mode: TransactionMode,
    /// Isolation behavior used during commit conflict handling.
    conflict_policy: ConflictPolicy,
    /// Bounded resident write set with optional durable spill runs.
    write_set: TransactionWriteSet,
    /// Value assertions checked before a transaction is submitted. Assertions
    /// never enter the write set and therefore do not create write conflicts.
    assertions: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    assertion_charge: Option<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    memory_pool: Arc<TransactionMemoryPool>,
    /// Start sequence number (snapshot point)
    start_sequence: u64,
    /// Immutable snapshot for direct read execution (bypasses event loop).
    /// A flush can replace it with one that shows the same rows, so each read
    /// or scan loads it once.
    read_snapshot: Option<Arc<SnapshotCell>>,
    /// True when opened against cloud-backed storage.
    cloud_mode: bool,
    #[cfg(feature = "otel")]
    memory_mode: bool,
    /// Owns the active snapshot registration for this transaction.
    snapshot_pin: SnapshotPinGuard,
    /// Keeps the runtime alive until this transaction is fully dropped.
    /// Taken by a commit, which then keeps it until it is answered.
    runtime_transaction_guard: Option<crate::runtime::RuntimeTransactionGuard>,
}

/// Borrows the transaction's runtime handle instead of cloning it: the
/// guard lives only inside `Transaction`, whose `Drop` unregisters the pin.
struct SnapshotPinGuard {
    snapshot_id: u64,
    active: bool,
}

impl SnapshotPinGuard {
    #[must_use]
    fn new(snapshot_id: u64) -> Self {
        Self {
            snapshot_id,
            active: true,
        }
    }

    fn unregister(&mut self, runtime_handle: &RuntimeHandle) -> bool {
        if !self.active {
            return false;
        }

        let _ = runtime_handle.unregister_snapshot_pin(self.snapshot_id);
        runtime_handle.diagnostics.record_snapshot_unregister();
        self.active = false;
        true
    }
}

struct CommitTiming {
    started_at: Instant,
    sample: crate::diagnostics::TransactionCommitTimingSample,
}

impl CommitTiming {
    fn maybe_start() -> Option<Self> {
        crate::diagnostics::transaction_commit_timing_enabled().then(|| Self {
            started_at: Instant::now(),
            sample: crate::diagnostics::TransactionCommitTimingSample::default(),
        })
    }

    fn phase_start(timing: Option<&Self>) -> Option<Instant> {
        timing.map(|_| Instant::now())
    }

    /// Split the time since `started_at` into the wait for application and
    /// the wait for the durability step after it.
    fn record_answer(
        timing: &mut Option<Self>,
        started_at: Option<Instant>,
        applied_at: Option<Instant>,
    ) {
        if let (Some(timing), Some(started_at)) = (timing.as_mut(), started_at) {
            let applied_at = applied_at.unwrap_or_else(Instant::now);
            let applying = duration_as_nanos(applied_at.saturating_duration_since(started_at));
            timing.sample.submit_apply_transaction_ns = applying;
            timing.sample.runtime_apply_ns = applying;
            timing.sample.durability_finalize_ns = duration_as_nanos(applied_at.elapsed());
        }
    }

    fn record_unregister(timing: &mut Option<Self>, started_at: Option<Instant>) {
        if let (Some(timing), Some(started_at)) = (timing.as_mut(), started_at) {
            timing.sample.unregister_snapshot_ns = duration_as_nanos(started_at.elapsed());
        }
    }

    fn finish(timing: Option<Self>, succeeded: bool) {
        if let Some(mut timing) = timing {
            timing.sample.commit_total_ns = duration_as_nanos(timing.started_at.elapsed());
            timing.sample.succeeded = succeeded;
            crate::diagnostics::record_transaction_commit_timing(timing.sample);
        }
    }
}

/// A local strict write already has its fsync at application. A transaction
/// that only asserts values needs an explicit barrier after validation.
enum CommitAction {
    ReleaseSnapshot,
    SyncEmpty,
    Submit {
        policy: cntryl_midge_durability::wal::DurabilityPolicy,
        confirmation: Confirmation,
    },
}

/// Where a commit stands once this call is done with it.
enum Started {
    Done(MidgeResult<u64>),
    Sent(SentCommit, ExpectedCommit),
}

/// What a commit call knows about itself while it starts.
struct CommitRequest {
    opts: crate::engine::api::WriteOptions,
    /// The caller does not wait, so nothing here may make it wait either.
    submitted: bool,
    started: Instant,
    applied_at: Option<Arc<std::sync::OnceLock<Instant>>>,
    /// Set for a submitted commit, whose answer ends it.
    span: Option<tracing::Span>,
}

/// The durability a commit asked for, for latency attribution and spans.
fn durability_kind(
    opts: crate::engine::api::WriteOptions,
) -> cntryl_midge_core::telemetry::metrics::CommitDurabilityKind {
    use cntryl_midge_core::telemetry::metrics::CommitDurabilityKind;
    if opts.is_cloud_strict() {
        CommitDurabilityKind::CloudStrict
    } else if opts.is_cloud_async() {
        CommitDurabilityKind::CloudAsync
    } else if opts.is_best_effort() {
        CommitDurabilityKind::BestEffort
    } else if opts.is_sync() {
        CommitDurabilityKind::Sync
    } else {
        CommitDurabilityKind::Buffered
    }
}

fn duration_as_nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

pub(crate) struct TransactionInit {
    pub(crate) runtime_handle: RuntimeHandle,
    pub(crate) coordinator: Arc<IngestCoordinator>,
    pub(crate) id: u64,
    pub(crate) cf_id: ColumnFamilyId,
    pub(crate) mode: TransactionMode,
    pub(crate) start_sequence: u64,
    pub(crate) read_snapshot: Option<Arc<SnapshotCell>>,
    pub(crate) cloud_mode: bool,
    pub(crate) root: Arc<dyn cntryl_midge_core::io::Fs>,
    pub(crate) memory_mode: bool,
    pub(crate) transaction_memory_pool: Arc<TransactionMemoryPool>,
    pub(crate) runtime_transaction_guard: crate::runtime::RuntimeTransactionGuard,
}

enum ScanLifecycle {
    Uninitialized,
    Active,
    Exhausted,
    Failed(MidgeError),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SourceAdvance {
    None,
    Snapshot,
    Intent,
    Both,
}

impl SourceAdvance {
    const fn include_snapshot(self) -> Self {
        match self {
            Self::None => Self::Snapshot,
            Self::Intent => Self::Both,
            Self::Snapshot | Self::Both => self,
        }
    }

    const fn include_intent(self) -> Self {
        match self {
            Self::None => Self::Intent,
            Self::Snapshot => Self::Both,
            Self::Intent | Self::Both => self,
        }
    }
}

enum ScanSource<'a> {
    Memtable(SingleSourceRows),
    Iterator(ScanIterator<'a>),
}

struct TransactionScan<'a> {
    snapshot: SnapshotScan,
    intents: IntentKeyScan,
    write_set: &'a TransactionWriteSet,
    snapshot_head: Option<MidgeResult<(bytes::Bytes, bytes::Bytes)>>,
    intent_head: Option<MidgeResult<IntentEntry>>,
    direction: super::iterator::Direction,
    prefix: Option<bytes::Bytes>,
    lifecycle: ScanLifecycle,
    pending_advance: SourceAdvance,
}

impl<'a> TransactionScan<'a> {
    fn new(
        snapshot: SnapshotScan,
        intents: IntentKeyScan,
        write_set: &'a TransactionWriteSet,
        query: &super::query::Query,
    ) -> Self {
        Self {
            snapshot,
            intents,
            write_set,
            snapshot_head: None,
            intent_head: None,
            direction: query.direction,
            prefix: query.prefix.clone(),
            lifecycle: ScanLifecycle::Uninitialized,
            pending_advance: SourceAdvance::None,
        }
    }

    fn initialize(&mut self) {
        if matches!(self.lifecycle, ScanLifecycle::Uninitialized) {
            self.snapshot_head = self.snapshot.next();
            self.intent_head = self.intents.next_entry(self.write_set);
            self.lifecycle = ScanLifecycle::Active;
        }
    }

    fn take_source_error(&mut self) -> Option<MidgeError> {
        if self.snapshot_head.as_ref().is_some_and(Result::is_err) {
            return self.snapshot_head.take().and_then(Result::err);
        }
        if self.intent_head.as_ref().is_some_and(Result::is_err) {
            return self.intent_head.take().and_then(Result::err);
        }
        None
    }

    fn advance_consumed_sources(&mut self) {
        match self.pending_advance {
            SourceAdvance::Snapshot => self.snapshot_head = self.snapshot.next(),
            SourceAdvance::Intent => self.intent_head = self.intents.next_entry(self.write_set),
            SourceAdvance::Both => {
                self.snapshot_head = self.snapshot.next();
                self.intent_head = self.intents.next_entry(self.write_set);
            }
            SourceAdvance::None => {}
        }
        self.pending_advance = SourceAdvance::None;
    }

    fn selected_key(&self) -> Option<bytes::Bytes> {
        let snapshot_key = self
            .snapshot_head
            .as_ref()
            .and_then(|row| row.as_ref().ok())
            .map(|(key, _)| key);
        let intent_key = self
            .intent_head
            .as_ref()
            .and_then(|entry| entry.as_ref().ok())
            .map(|entry| &entry.key);
        match (snapshot_key, intent_key) {
            (Some(snapshot), Some(intent)) => {
                let intent_wins = if self.direction == super::iterator::Direction::Reverse {
                    intent > snapshot
                } else {
                    intent < snapshot
                };
                Some(if intent_wins {
                    intent.clone()
                } else {
                    snapshot.clone()
                })
            }
            (Some(snapshot), None) => Some(snapshot.clone()),
            (None, Some(intent)) => Some(intent.clone()),
            (None, None) => None,
        }
    }

    fn next_visible(&mut self) -> MidgeResult<Option<(bytes::Bytes, bytes::Bytes)>> {
        self.initialize();

        loop {
            self.advance_consumed_sources();
            if let Some(error) = self.take_source_error() {
                return Err(error);
            }
            let Some(key) = self.selected_key() else {
                return Ok(None);
            };

            let mut base_value = None;
            if self
                .snapshot_head
                .as_ref()
                .and_then(|row| row.as_ref().ok())
                .is_some_and(|(candidate, _)| candidate == &key)
            {
                base_value = self
                    .snapshot_head
                    .take()
                    .and_then(Result::ok)
                    .map(|(_, value)| value);
                self.pending_advance = self.pending_advance.include_snapshot();
            }
            let mut intent_point = None;
            if self
                .intent_head
                .as_ref()
                .and_then(|candidate| candidate.as_ref().ok())
                .is_some_and(|candidate| candidate.key == key)
            {
                intent_point = self
                    .intent_head
                    .take()
                    .and_then(Result::ok)
                    .and_then(|entry| entry.point);
                self.pending_advance = self.pending_advance.include_intent();
            }

            let value = match self.intents.resolve(self.write_set, &key, intent_point)? {
                Some(IntentLookup::Present(value)) => Some(value),
                Some(IntentLookup::Deleted) => None,
                None => base_value,
            };
            let Some(value) = value else {
                continue;
            };
            if self
                .prefix
                .as_ref()
                .is_some_and(|prefix| !key.starts_with(prefix))
            {
                continue;
            }

            return Ok(Some((key, value)));
        }
    }
}

impl std::iter::Iterator for TransactionScan<'_> {
    type Item = MidgeResult<(bytes::Bytes, bytes::Bytes)>;

    fn next(&mut self) -> Option<Self::Item> {
        match &self.lifecycle {
            ScanLifecycle::Failed(error) => return Some(Err(error.replay())),
            ScanLifecycle::Exhausted => return None,
            ScanLifecycle::Uninitialized | ScanLifecycle::Active => {}
        }
        match self.next_visible() {
            Ok(Some(row)) => Some(Ok(row)),
            Ok(None) => {
                self.lifecycle = ScanLifecycle::Exhausted;
                None
            }
            Err(error) => {
                self.lifecycle = ScanLifecycle::Failed(error);
                match &self.lifecycle {
                    ScanLifecycle::Failed(error) => Some(Err(error.replay())),
                    ScanLifecycle::Uninitialized
                    | ScanLifecycle::Active
                    | ScanLifecycle::Exhausted => unreachable!(),
                }
            }
        }
    }
}

/// Name the column family of a refusal that does not name one yet.
pub(super) fn name_family(error: MidgeError, family: u32) -> MidgeError {
    match error {
        MidgeError::ResourceLimit(limit) if limit.family().is_none() => {
            limit.with_family(family).into()
        }
        other => other,
    }
}

/// A memory pool that refuses a read or scan is the read's own shortage.
fn read_refusal(error: MidgeError, family: u32) -> MidgeError {
    let error = match error {
        MidgeError::ResourceLimit(limit) if limit.reason() == ResourceLimitReason::Memory => {
            limit.with_reason(ResourceLimitReason::ReadMemory).into()
        }
        other => other,
    };
    name_family(error, family)
}

impl Transaction {
    /// Create a new transaction with the given ID and mode.
    pub(crate) fn new(init: TransactionInit) -> Self {
        let runtime_handle = init.runtime_handle;
        Self {
            runtime_handle,
            coordinator: init.coordinator,
            cf_id: init.cf_id,
            mode: init.mode,
            conflict_policy: ConflictPolicy::LastWriteWins,
            write_set: TransactionWriteSet::new(
                Arc::clone(&init.transaction_memory_pool),
                &init.root,
                init.memory_mode,
                init.id,
            ),
            assertions: Vec::new(),
            assertion_charge: None,
            memory_pool: init.transaction_memory_pool,
            start_sequence: init.start_sequence,
            read_snapshot: init.read_snapshot,
            #[cfg(feature = "otel")]
            memory_mode: init.memory_mode,
            cloud_mode: init.cloud_mode,
            snapshot_pin: SnapshotPinGuard::new(init.id),
            runtime_transaction_guard: Some(init.runtime_transaction_guard),
        }
    }

    /// The size of the staged writes, as
    /// [`Engine::max_transaction_bytes`](crate::Engine::max_transaction_bytes)
    /// counts it. A transaction whose staged size is within that limit is
    /// never refused for its size.
    ///
    /// Every staged operation counts, including one that overwrites an earlier
    /// one. Assertions are not written to the WAL and do not count. The value
    /// is a bound, not a number of key and value bytes, and it can fall when
    /// the transaction spills to disk.
    #[must_use]
    pub fn staged_bytes(&self) -> usize {
        self.write_set.staged_bytes()
    }

    /// Add a put (upsert) to the transaction's write set
    ///
    /// # Errors
    ///
    /// Returns `MidgeError::InvalidArgument` when called on a read-only transaction.
    /// Returns `MidgeError::ResourceLimit` if the entry, including SST V12
    /// framing, cannot fit in a 64 MiB decoded data page.
    pub fn put(
        &mut self,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_seconds: Option<u64>,
    ) -> MidgeResult<()> {
        if self.is_read_only() {
            return Err(MidgeError::InvalidArgument(
                "Cannot write in ReadOnly transaction".to_string(),
            ));
        }
        self.stage(crate::runtime::TransactionOp::Put {
            cf_id: self.cf_id,
            key: bytes::Bytes::from(key),
            value: bytes::Bytes::from(value),
            ttl_seconds,
            insert_only: false,
        })
    }

    /// Add an insert (error if exists) to the transaction's write set
    ///
    /// # Errors
    ///
    /// Returns `MidgeError::InvalidArgument` when called on a read-only transaction.
    /// Returns `MidgeError::ResourceLimit` if the entry, including SST V12
    /// framing, cannot fit in a 64 MiB decoded data page.
    pub fn insert(
        &mut self,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_seconds: Option<u64>,
    ) -> MidgeResult<()> {
        if self.is_read_only() {
            return Err(MidgeError::InvalidArgument(
                "Cannot write in ReadOnly transaction".to_string(),
            ));
        }
        self.stage(crate::runtime::TransactionOp::Put {
            cf_id: self.cf_id,
            key: bytes::Bytes::from(key),
            value: bytes::Bytes::from(value),
            ttl_seconds,
            insert_only: true,
        })
    }

    /// Add a delete to the transaction's write set
    ///
    /// # Errors
    ///
    /// Returns `MidgeError::InvalidArgument` when called on a read-only transaction.
    /// Returns `MidgeError::ResourceLimit` if the entry, including SST V12
    /// framing, cannot fit in a 64 MiB decoded data page.
    pub fn delete(&mut self, key: Vec<u8>) -> MidgeResult<()> {
        if self.is_read_only() {
            return Err(MidgeError::InvalidArgument(
                "Cannot write in ReadOnly transaction".to_string(),
            ));
        }
        self.stage(crate::runtime::TransactionOp::Delete {
            cf_id: self.cf_id,
            key: bytes::Bytes::from(key),
        })
    }

    /// Add a delete range (atomic tombstone) to the transaction's write set
    ///
    /// Deletes all keys in the range [`start_key`, `end_key`) atomically as part of
    /// the transaction commit. This is atomic with any puts/deletes in the same transaction.
    ///
    /// # Errors
    ///
    /// Returns `MidgeError::InvalidArgument` when called on a read-only transaction
    /// or when `start_key >= end_key`.
    /// Returns `MidgeError::ResourceLimit` before staging when either endpoint
    /// exceeds point-key admission limits or the encoded range exceeds 64 MiB.
    pub fn delete_range(&mut self, start_key: Vec<u8>, end_key: Vec<u8>) -> MidgeResult<()> {
        if self.is_read_only() {
            return Err(MidgeError::InvalidArgument(
                "Cannot write in ReadOnly transaction".to_string(),
            ));
        }
        if start_key.as_slice() >= end_key.as_slice() {
            return Err(MidgeError::InvalidArgument(
                "delete_range requires start_key < end_key".to_string(),
            ));
        }
        self.stage(crate::runtime::TransactionOp::DeleteRange {
            cf_id: self.cf_id,
            start_key: bytes::Bytes::from(start_key),
            end_key: bytes::Bytes::from(end_key),
        })
    }

    fn stage(&mut self, op: crate::runtime::TransactionOp) -> MidgeResult<()> {
        let family = self.cf_id;
        self.write_set
            .push(op)
            .map_err(|error| name_family(error, family))
    }

    /// Assert that `key` has the expected value in this transaction's frozen
    /// start snapshot. Pass `None` to assert that the key is absent.
    ///
    /// Unlike [`Transaction::get`], this check deliberately does not observe
    /// pending writes from the same transaction. This permits the common
    /// compare-then-update pattern: assert the original value, then stage its
    /// replacement in the same transaction.
    ///
    /// The assertion is registered only when this method returns `Ok(())`.
    /// Ignoring an error leaves no guard for `commit` to enforce. Assertion
    /// reservations share the engine's transaction memory pool with write-set
    /// intents, so unrelated transactions can cause `ResourceLimit` under
    /// joint pressure. The assertion is not itself a write and is excluded
    /// from the transaction write set.
    ///
    /// # Errors
    ///
    /// Returns `MidgeError::InvalidArgument` when called on a read-only
    /// transaction or `MidgeError::ResourceLimit` when the transaction memory
    /// pool cannot admit the assertion.
    #[must_use = "the value assertion is registered only when this result is Ok"]
    pub fn assert_value(&mut self, key: Vec<u8>, expected: Option<Vec<u8>>) -> MidgeResult<()> {
        if self.is_read_only() {
            return Err(MidgeError::InvalidArgument(
                "Cannot assert in ReadOnly transaction".to_string(),
            ));
        }
        let expected_bytes = expected.as_ref().map_or(0, Vec::len);
        let bytes = key
            .len()
            .saturating_add(expected_bytes)
            .saturating_add(ASSERTION_ACCOUNTING_OVERHEAD);
        if let Err(error) = self.assertions.try_reserve(1) {
            return Err(MidgeError::resource_limit(
                ResourceLimitReason::Memory,
                format!("cannot allocate transaction assertion: {error}"),
            ));
        }
        let family = self.cf_id;
        self.memory_pool
            .grow(&mut self.assertion_charge, bytes, "transaction assertions")
            .map_err(|error| name_family(error, family))?;
        self.assertions.push((key, expected));
        Ok(())
    }

    // === Internal helpers for engine/mod.rs commit logic ===

    pub(crate) fn is_read_only(&self) -> bool {
        matches!(self.mode, TransactionMode::ReadOnly)
    }

    pub(crate) fn has_writes(&self) -> bool {
        !self.write_set.is_empty()
    }

    #[must_use]
    pub fn conflict_policy(&self) -> ConflictPolicy {
        self.conflict_policy
    }

    pub fn set_conflict_policy(&mut self, conflict_policy: ConflictPolicy) {
        self.conflict_policy = conflict_policy;
    }

    /// Commit this transaction with the provided durability options.
    ///
    /// A read-only commit validates the options against the storage mode and
    /// releases its snapshot without syncing the WAL or waiting for cloud
    /// durability. This also applies to `sync()` and `cloud_strict()` where valid.
    ///
    /// # Errors
    ///
    /// Returns `MidgeError::InvalidArgument` for options incompatible with the
    /// storage mode, including on a read-only commit.
    /// Returns an error when commit coordination, WAL durability, or cloud durability
    /// confirmation fails.
    ///
    /// For a commit with writes, [`MidgeError::OutcomeUnknown`](crate::MidgeError::OutcomeUnknown)
    /// means the write crossed a point where it may be visible or replayed
    /// after restart, but Midge could not confirm the requested durability.
    /// Check whether it applied, for example with an application-level
    /// idempotency key, before writing it again. A runtime response timeout
    /// for a commit with writes is reported as `OutcomeUnknown` too, because
    /// the timeout removes the caller's response route without cancelling the
    /// admitted transaction, which may still be applied and synced. A plain
    /// [`MidgeError::Timeout`](crate::MidgeError::Timeout) therefore only
    /// comes back from commits that cannot have changed state. Midge never
    /// retries a write after either response itself. `Fenced` is returned
    /// when the transaction was not applied and has no WAL record to replay.
    pub fn commit(self, opts: crate::engine::api::WriteOptions) -> MidgeResult<()> {
        self.commit_with_sequence(opts).map(|_sequence| ())
    }

    /// Commit and return the sequence the caller can wait on for cloud
    /// durability through [`Engine::wait_cloud_durable`](crate::Engine::wait_cloud_durable).
    ///
    /// A read-only commit validates the options, releases its snapshot and
    /// returns the captured sequence without waiting for storage. Use
    /// [`Engine::wait_cloud_durable`](crate::Engine::wait_cloud_durable) separately
    /// to confirm cloud coverage of that sequence.
    ///
    /// For a commit with writes this is the sequence the write was assigned.
    /// A commit without writes allocates no sequence and returns the
    /// transaction's start sequence: everything it read is at or below it, so
    /// waiting on it covers what the transaction depended on, except data that
    /// `best_effort()` commits wrote and no flush has published yet. Errors and
    /// their meaning are those of [`Self::commit`].
    ///
    /// # Errors
    ///
    /// See [`Self::commit`].
    #[cfg_attr(
        not(feature = "otel"),
        tracing::instrument(
            name = "commit",
            level = "debug",
            skip_all,
            fields(sync = opts.is_sync(), cloud_strict = opts.is_cloud_strict())
        )
    )]
    pub fn commit_with_sequence(self, opts: crate::engine::api::WriteOptions) -> MidgeResult<u64> {
        #[cfg(feature = "otel")]
        {
            let span = self.commit_span(opts);
            let record_sync = !span.is_disabled() && self.reports_sync(opts);
            let result = span.in_scope(|| {
                let result = self.commit_inner(opts);
                if record_sync && result.is_ok() {
                    tracing::event!(name: "midge.wal.fsync", tracing::Level::INFO, {});
                }
                result
            });
            cntryl_midge_core::telemetry::spans::record_result(&span, &result);
            result
        }
        #[cfg(not(feature = "otel"))]
        self.commit_inner(opts)
    }

    fn commit_span(&self, opts: crate::engine::api::WriteOptions) -> tracing::Span {
        #[cfg(feature = "otel")]
        {
            use cntryl_midge_core::telemetry::spans::number;
            tracing::info_span!(
                "midge.commit",
                midge.durability = durability_kind(opts).as_str(),
                midge.batch.operations = number(self.write_set.operation_count()),
                midge.batch.bytes = number(self.write_set.operation_bytes()),
                error.type = tracing::field::Empty,
                otel.status_code = tracing::field::Empty,
            )
        }
        #[cfg(not(feature = "otel"))]
        {
            let _ = (self, opts);
            tracing::Span::none()
        }
    }

    /// Whether the span of a successful commit reports a WAL sync.
    fn reports_sync(&self, opts: crate::engine::api::WriteOptions) -> bool {
        #[cfg(feature = "otel")]
        {
            !self.memory_mode && self.has_writes() && (opts.is_sync() || opts.is_cloud_strict())
        }
        #[cfg(not(feature = "otel"))]
        {
            let _ = (self, opts);
            false
        }
    }

    /// Hand the commit to the engine and return without waiting for it. The
    /// returned handle gives the outcome later.
    ///
    /// One thread can have many commits in flight this way, and they can share
    /// a sync or an upload. Commits of one column family submitted by one
    /// thread are applied in the order they were submitted; a later
    /// [`Self::commit`] may overtake them. The engine runs the durability step
    /// itself, whether or not the handle is asked.
    ///
    /// This call does not wait for the engine: it does not sleep for
    /// [`WriteBackpressureConfig`](crate::WriteBackpressureConfig) soft limits,
    /// and a full request queue refuses the commit at once. With
    /// [`WriteOptions::with_admission_timeout`](crate::WriteOptions::with_admission_timeout)
    /// the engine, not the caller, waits for room.
    ///
    /// # Errors
    ///
    /// Returns an error when the commit is refused before the engine takes it;
    /// such a commit never applies. `WriteStall` with reason `QueueFull` also
    /// means that 1024 submitted commits are unanswered. Every later failure is
    /// reported by the handle, as [`Self::commit`] would report it.
    pub fn submit(
        mut self,
        opts: crate::engine::api::WriteOptions,
    ) -> MidgeResult<crate::engine::api::CommitHandle> {
        use crate::engine::api::CommitHandle;
        let span = self.commit_span(opts);
        let request = CommitRequest {
            opts,
            submitted: true,
            started: Instant::now(),
            applied_at: None,
            span: (!span.is_disabled()).then(|| span.clone()),
        };
        // Everything the commit causes links to its span, not the caller's.
        let result = span
            .in_scope(|| self.start_commit(&request, &mut None))
            .and_then(|started| match started {
                Started::Done(result) => result.map(|sequence| CommitHandle::done(Ok(sequence))),
                Started::Sent(sent, expected) => Ok(CommitHandle::open(sent, expected)),
            });
        cntryl_midge_core::telemetry::spans::record_result(&span, &result);
        result
    }

    fn commit_inner(mut self, opts: crate::engine::api::WriteOptions) -> MidgeResult<u64> {
        let mut timing = CommitTiming::maybe_start();
        let applied_at = timing.is_some().then(Arc::default);
        let request = CommitRequest {
            opts,
            submitted: false,
            started: Instant::now(),
            applied_at: applied_at.clone(),
            span: None,
        };
        let phase = CommitTiming::phase_start(timing.as_ref());
        let result = match self.start_commit(&request, &mut timing) {
            Ok(Started::Done(result)) => result,
            Ok(Started::Sent(sent, expected)) => {
                let response = self.runtime_handle.wait_commit(&sent);
                let applied_at = applied_at.and_then(|at| at.get().copied());
                #[cfg(test)]
                crate::engine::tests::snapshot_publication::pause_caller();
                CommitTiming::record_answer(&mut timing, phase, applied_at);
                expected.outcome(response)
            }
            Err(error) => Err(error),
        };
        CommitTiming::finish(timing, result.is_ok());
        result
    }

    /// Check a commit and hand it to the runtime. Both [`Self::commit`] and
    /// [`Self::submit`] go through here.
    fn start_commit(
        &mut self,
        request: &CommitRequest,
        timing: &mut Option<CommitTiming>,
    ) -> MidgeResult<Started> {
        if let Some(guard) = self.runtime_transaction_guard.as_mut() {
            guard.release_application_hold();
        }
        let family = self.cf_id;
        self.validate_assertions()?;
        // Conflicts and assertions are checked against the live state from
        // here on, so stop holding the snapshot's sources: an open read view
        // keeps a flushed memtable charged while this commit is admitted. The
        // registration conflict detection relies on stays until the runtime
        // answers.
        self.read_snapshot = None;
        let action = self.commit_action(request.opts);
        let latency = (!self.is_read_only()
            && (action.is_ok() || (!self.has_writes() && self.assertions.is_empty())))
        .then(|| (durability_kind(request.opts), request.started));
        let sent = match action {
            Ok(CommitAction::ReleaseSnapshot) => {
                let result = Ok(self.start_sequence);
                return Ok(Started::Done(self.finish_here(result, latency, timing)));
            }
            Ok(CommitAction::SyncEmpty) => self.send_empty_sync(request, latency),
            Ok(CommitAction::Submit {
                policy,
                confirmation,
            }) => self.send_intents(request, latency, policy, confirmation),
            Err(error) => {
                let result = Err(error);
                return Ok(Started::Done(self.finish_here(result, latency, timing)));
            }
        };
        sent.map(|(sent, expected)| Started::Sent(sent, expected))
            .map_err(|error| name_family(error, family))
    }

    /// Finish a commit that needs nothing from the runtime.
    fn finish_here(
        &mut self,
        result: MidgeResult<u64>,
        latency: Option<(CommitDurabilityKind, Instant)>,
        timing: &mut Option<CommitTiming>,
    ) -> MidgeResult<u64> {
        let unregister_started_at = CommitTiming::phase_start(timing.as_ref());
        self.unregister_snapshot();
        CommitTiming::record_unregister(timing, unregister_started_at);
        if let Some((kind, started)) = latency {
            let elapsed = started.elapsed();
            self.runtime_handle
                .diagnostics
                .record(|m| m.record_commit_latency(kind, elapsed));
        }
        let family = self.cf_id;
        result.map_err(|error| name_family(error, family))
    }

    /// Move what the transaction holds into a commit that the runtime keeps
    /// until it answers.
    fn pending_commit(
        &mut self,
        request: &CommitRequest,
        latency: Option<(CommitDurabilityKind, Instant)>,
        confirmation: Confirmation,
    ) -> MidgeResult<PendingCommit> {
        let slot = if request.submitted {
            let slot = self.runtime_handle.submitted_slot().ok_or_else(|| {
                MidgeError::write_stall(
                    cntryl_midge_core::common::WriteStallReason::QueueFull,
                    "too many submitted commits are unanswered".to_string(),
                )
            })?;
            Some(slot)
        } else {
            None
        };
        self.snapshot_pin.active = false;
        let release = CommitRelease {
            pins: Arc::clone(&self.runtime_handle.snapshot_pins),
            snapshot_id: self.snapshot_pin.snapshot_id,
            guard: self.runtime_transaction_guard.take(),
            diagnostics: Arc::clone(&self.runtime_handle.diagnostics),
            coordinator: Arc::clone(&self.coordinator),
            latency,
            applied_at: request.applied_at.clone(),
            span: request
                .span
                .clone()
                .map(|span| CommitSpan::new(span, self.reports_sync(request.opts))),
        };
        Ok(PendingCommit::new(confirmation, slot, Box::new(release)))
    }

    fn send_empty_sync(
        &mut self,
        request: &CommitRequest,
        latency: Option<(CommitDurabilityKind, Instant)>,
    ) -> MidgeResult<(SentCommit, ExpectedCommit)> {
        let request_id = crate::runtime::next_request_id()?;
        let pending = self.pending_commit(request, latency, Confirmation::AtApplication)?;
        let expected = ExpectedCommit {
            op_count: None,
            start_sequence: self.start_sequence,
            family: self.cf_id,
        };
        let sent = self.runtime_handle.send_commit_sync(request_id, pending)?;
        Ok((sent, expected))
    }

    fn commit_action(&self, opts: crate::WriteOptions) -> MidgeResult<CommitAction> {
        let policy = effective_wal_durability_policy(self.cloud_mode, opts)?;
        if self.is_read_only() {
            return Ok(CommitAction::ReleaseSnapshot);
        }
        if !self.has_writes() && self.assertions.is_empty() {
            return Ok(if opts.is_sync() {
                CommitAction::SyncEmpty
            } else {
                CommitAction::ReleaseSnapshot
            });
        }
        let confirmation = match (self.has_writes(), opts.policy()) {
            (true, crate::DurabilityPolicy::CloudStrict) => Confirmation::CoverWrite,
            (false, crate::DurabilityPolicy::CloudStrict) => {
                Confirmation::CoverAssertions(self.cf_id)
            }
            (false, crate::DurabilityPolicy::Sync) => Confirmation::SyncAssertions,
            _ => Confirmation::AtApplication,
        };
        Ok(CommitAction::Submit {
            policy,
            confirmation,
        })
    }

    fn send_intents(
        &mut self,
        request: &CommitRequest,
        latency: Option<(CommitDurabilityKind, Instant)>,
        policy: cntryl_midge_durability::wal::DurabilityPolicy,
        confirmation: Confirmation,
    ) -> MidgeResult<(SentCommit, ExpectedCommit)> {
        let conflict_policy = match self.conflict_policy() {
            ConflictPolicy::LastWriteWins => crate::runtime::ConflictPolicy::LastWriteWins,
            ConflictPolicy::AbortOnWriteConflict => {
                crate::runtime::ConflictPolicy::AbortOnWriteConflict
            }
        };
        let assertions = self.take_key_assertions();
        if self.has_writes() && policy == cntryl_midge_durability::wal::DurabilityPolicy::BestEffort
        {
            self.track_unlogged_submission();
        }
        let sent = self
            .pending_commit(request, latency, confirmation)
            .and_then(|pending| {
                self.send_prepared_intents(
                    pending,
                    assertions,
                    Some(policy),
                    conflict_policy,
                    request.opts.admission_timeout(),
                )
            });
        // The runtime counts the refusals that arrive in a response.
        if matches!(sent, Err(MidgeError::WriteStall(_))) {
            self.runtime_handle
                .diagnostics
                .record_write_admission_rejection(
                    crate::diagnostics::WriteAdmissionRejection::Commit,
                );
        }
        sent
    }

    fn send_prepared_intents(
        &mut self,
        pending: PendingCommit,
        key_assertions: Vec<crate::runtime::KeyAssertion>,
        durability_policy: Option<cntryl_midge_durability::wal::DurabilityPolicy>,
        conflict_policy: crate::runtime::ConflictPolicy,
        admission_timeout: Option<std::time::Duration>,
    ) -> MidgeResult<(SentCommit, ExpectedCommit)> {
        let mut expected = ExpectedCommit {
            op_count: None,
            start_sequence: self.start_sequence,
            family: self.cf_id,
        };
        let sent = if self.write_set.has_spills() {
            let mut source = self.write_set.take_source();
            source.own_assertion_charge(self.assertion_charge.take());
            source.set_family(self.cf_id);
            expected.op_count = Some(source.len());
            self.coordinator.submit_spilled_ops(
                &self.runtime_handle,
                crate::runtime::SpilledTransactionSubmission {
                    source,
                    assertions: key_assertions,
                    durability_policy,
                    start_sequence: self.start_sequence(),
                    conflict_policy,
                    caller_span: cntryl_midge_core::telemetry::CallerSpan::capture_for_family(
                        self.cf_id,
                    ),
                    admission_timeout,
                },
                pending,
            )
        } else {
            let (runtime_ops, charge) = self
                .write_set
                .take_in_memory_ops(self.assertion_charge.take());
            expected.op_count = Some(runtime_ops.len());
            self.coordinator.submit_ops(
                &self.runtime_handle,
                crate::runtime::TransactionSubmission {
                    ops: runtime_ops,
                    charge: Some(Box::new(charge)),
                    assertions: key_assertions,
                    durability_policy,
                    start_sequence: Some(self.start_sequence()),
                    conflict_policy,
                    admission_timeout,
                },
                pending,
            )
        }?;
        Ok((sent, expected))
    }

    fn track_unlogged_submission(&self) {
        if let Some(tracking) = self.runtime_handle.lifecycle.handoff.get() {
            // Mark before submission, so an ambiguous response cannot hide an applied write.
            let mut dirty = tracking
                .unlogged_families
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !dirty.contains(&self.cf_id)
                && self
                    .runtime_handle
                    .snapshot_cache
                    .family_catalog()
                    .contains_key(&self.cf_id)
            {
                dirty.insert(self.cf_id);
            }
        }
    }

    fn validate_assertions(&self) -> MidgeResult<()> {
        let snapshot = self.snapshot()?;
        for (key, expected) in &self.assertions {
            let actual = snapshot.get_bytes(key, self.start_sequence)?;
            if actual.as_deref() != expected.as_deref() {
                return Err(MidgeError::WriteConflict(format!(
                    "value assertion failed for key {key:?}"
                )));
            }
        }
        Ok(())
    }

    /// Deduplicated keys for the commit-time precondition check.
    ///
    /// Only the key crosses into the runtime — expected values are already
    /// validated client-side, against the frozen start snapshot, in
    /// `validate_assertions`. What the runtime checks is narrower: has this
    /// key's sequence advanced past `start_sequence` since then. See
    /// `KeyAssertion` for why that's the right (ABA-safe) check.
    ///
    /// The keys move out, so the assertions' pool charge covers one copy.
    fn take_key_assertions(&mut self) -> Vec<KeyAssertion> {
        let mut seen = std::collections::HashSet::with_capacity(self.assertions.len());
        std::mem::take(&mut self.assertions)
            .into_iter()
            .map(|(key, _)| bytes::Bytes::from(key))
            .filter(|key| seen.insert(key.clone()))
            .map(|key| KeyAssertion {
                cf_id: self.cf_id,
                key,
            })
            .collect()
    }

    /// Roll back this transaction and unregister its snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error if snapshot cleanup fails.
    pub fn rollback(mut self) -> MidgeResult<()> {
        self.unregister_snapshot();
        Ok(())
    }

    pub(crate) fn unregister_snapshot(&mut self) {
        // Release the sources first, so the registry sees what is left alive.
        self.read_snapshot = None;
        let _ = self.snapshot_pin.unregister(&self.runtime_handle);
    }

    #[must_use]
    pub(crate) fn start_sequence(&self) -> u64 {
        self.start_sequence
    }

    /// Get a value within this transaction (read-your-own-writes semantics)
    ///
    /// This is the primary way to read data. Checks the transaction's write set first,
    /// then falls back to the engine state at the transaction's snapshot sequence.
    ///
    /// Executes directly against the immutable snapshot (no message passing).
    ///
    /// # Errors
    ///
    /// Returns an error when the transaction snapshot is unavailable, or
    /// [`MidgeError::Fenced`] when a cloud transaction's lease is no longer valid.
    pub fn get(&self, key: &[u8]) -> MidgeResult<Option<bytes::Bytes>> {
        let sampled = POINT_READ_SAMPLE.with(|counter| {
            let seen = counter.get();
            counter.set(seen.wrapping_add(1));
            seen % POINT_READ_SAMPLE_INTERVAL == 0
        });
        if !sampled {
            return self
                .runtime_handle
                .read_with_authority(|| self.get_value(key))
                .map_err(|error| read_refusal(error, self.cf_id));
        }
        let started = Instant::now();
        let result = self
            .runtime_handle
            .read_with_authority(|| self.get_value(key))
            .map_err(|error| read_refusal(error, self.cf_id));
        let elapsed = started.elapsed();
        self.runtime_handle
            .diagnostics
            .record(|m| m.record_point_read_latency(elapsed));
        result
    }

    fn get_value(&self, key: &[u8]) -> MidgeResult<Option<bytes::Bytes>> {
        // Check transaction's write set first (read-your-own-writes)
        if let Some(value) = self.write_set.latest_for_key(key)? {
            return Ok(match value {
                IntentLookup::Present(bytes) => Some(bytes),
                IntentLookup::Deleted => None,
            });
        }

        // Execute directly against snapshot (bypasses event loop)
        self.snapshot()?.get_bytes(key, self.start_sequence)
    }

    #[cfg(test)]
    pub(crate) fn current_snapshot(&self) -> Arc<crate::runtime::ReadSnapshot> {
        Arc::clone(&self.snapshot().expect("transaction snapshot"))
    }

    fn snapshot(&self) -> MidgeResult<arc_swap::Guard<Arc<crate::runtime::ReadSnapshot>>> {
        let cell = self.read_snapshot.as_ref().ok_or_else(|| {
            MidgeError::Internal("read snapshot not available - this is a bug".to_string())
        })?;
        Ok(cell.load())
    }

    /// Read multiple keys at this transaction's snapshot, including its own writes.
    /// Results follow input order and retain duplicates. Missing keys return `None`.
    ///
    /// # Errors
    /// Returns one error for the whole batch if a read fails, allocation fails,
    /// or this transaction loses cloud read authority.
    pub fn batch_get(&self, keys: &[&[u8]]) -> MidgeResult<Vec<Option<Bytes>>> {
        if let [key] = keys {
            return match crate::interfaces::batch_result_buffer(1) {
                Ok(mut values) => {
                    values.push(self.get(key)?);
                    Ok(values)
                }
                Err(error) => self
                    .runtime_handle
                    .read_with_authority(|| Err(read_refusal(error, self.cf_id))),
            };
        }
        let read = self.runtime_handle.read_with_authority(|| {
            let mut result = crate::interfaces::batch_result_buffer(keys.len())?;
            result.resize_with(keys.len(), || None);
            let snapshot = self.snapshot()?;
            for (chunk, output) in keys
                .chunks(BATCH_GET_CHUNK)
                .zip(result.chunks_mut(BATCH_GET_CHUNK))
            {
                self.batch_get_chunk(&snapshot, chunk, output)?;
            }
            Ok(result)
        });
        read.map_err(|error| read_refusal(error, self.cf_id))
    }

    /// Read a prefix of `keys` at this transaction's snapshot, including its own writes.
    /// Resume at `keys[result.len()..]` with the same transaction. Results preserve
    /// input order and duplicates, and missing keys return `None`.
    ///
    /// Each returned value counts its length toward `max_bytes`, including each
    /// occurrence of a duplicate. Missing keys count as zero bytes. The batch
    /// stops when the budget is reached or the next value would exceed it.
    /// Nonempty input always returns at least one slot on success, even if the
    /// first value exceeds the limit. A zero limit reads one slot for nonempty input.
    ///
    /// The limit measures logical value bytes. A read can allocate more memory
    /// for a decoded SST page, and the returned value can keep that page alive.
    /// Neighbouring keys share storage reads as in [`Self::batch_get`]. The
    /// sizes of earlier values decide how many keys are read together, so when
    /// sizes vary, a call can read some values past the limit and drop them.
    ///
    /// # Errors
    /// Returns an error if the read of a returned key, or of the key after
    /// them, fails, if allocation fails, or if this transaction loses cloud
    /// read authority.
    pub fn batch_get_bounded(
        &self,
        keys: &[&[u8]],
        max_bytes: usize,
    ) -> MidgeResult<Vec<Option<Bytes>>> {
        let read = self.runtime_handle.read_with_authority(|| {
            let mut batch = crate::interfaces::BoundedBatch::new(max_bytes);
            let mut values: [Option<Bytes>; BATCH_GET_CHUNK] = std::array::from_fn(|_| None);
            // Each group is a round trip. The first one shows how large the
            // values are, and must not overshoot a small limit by much.
            let mut count = (max_bytes / FIRST_GROUP_VALUE).clamp(1, FIRST_GROUP_KEYS);
            let snapshot = self.snapshot()?;
            while batch.len() < keys.len() {
                let unread = &keys[batch.len()..];
                count = count.min(unread.len());
                let chunk = &mut values[..count];
                match self.batch_get_chunk(&snapshot, &unread[..count], chunk) {
                    Ok(()) => (),
                    // The damaged row may lie past the limit. Only a row that
                    // the result needs can fail the call.
                    Err(MidgeError::Corruption(_)) if count > 1 => {
                        chunk.fill(None);
                        count = 1;
                        continue;
                    }
                    // The group had larger values than those before it.
                    Err(MidgeError::ResourceLimit(_)) if count > 1 => {
                        chunk.fill(None);
                        count = count.div_ceil(4);
                        continue;
                    }
                    Err(error) => return Err(error),
                }
                for value in chunk {
                    if !batch.push(value.take())? {
                        return Ok(batch.into_values());
                    }
                }
                // Grow in steps: a run of small values says little about the
                // size of the values after it.
                count = (16 * count)
                    .min(batch.expected_room())
                    .clamp(1, BATCH_GET_CHUNK);
            }
            Ok(batch.into_values())
        });
        read.map_err(|error| read_refusal(error, self.cf_id))
    }

    fn batch_get_chunk(
        &self,
        snapshot: &crate::runtime::ReadSnapshot,
        keys: &[&[u8]],
        output: &mut [Option<Bytes>],
    ) -> MidgeResult<()> {
        let has_intents = !self.write_set.is_empty();
        if !has_intents && keys.is_sorted_by(|left, right| left < right) {
            return snapshot.batch_get_bytes(keys, self.start_sequence, output);
        }
        let mut slots = [0; BATCH_GET_CHUNK];
        let slots = &mut slots[..keys.len()];
        for (index, slot) in slots.iter_mut().enumerate() {
            *slot = index;
        }
        slots.sort_unstable_by_key(|index| keys[*index]);
        let mut unresolved = [b"".as_slice(); BATCH_GET_CHUNK];
        let mut unresolved_slots = [0; BATCH_GET_CHUNK];
        let mut count = 0;
        let groups = || slots.chunk_by(|left, right| keys[*left] == keys[*right]);
        for group in groups() {
            let key = keys[group[0]];
            let intent = if has_intents {
                self.write_set.latest_for_key(key)?
            } else {
                None
            };
            match intent {
                Some(IntentLookup::Present(value)) => output[group[0]] = Some(value),
                Some(IntentLookup::Deleted) => (),
                None => {
                    unresolved[count] = key;
                    unresolved_slots[count] = group[0];
                    count += 1;
                }
            }
        }
        if count != 0 {
            let mut values: [Option<Bytes>; BATCH_GET_CHUNK] = std::array::from_fn(|_| None);
            snapshot.batch_get_bytes(
                &unresolved[..count],
                self.start_sequence,
                &mut values[..count],
            )?;
            for (slot, value) in unresolved_slots[..count].iter().zip(values) {
                output[*slot] = value;
            }
        }
        for group in groups() {
            if group.len() > 1 {
                let value = output[group[0]].take();
                for &slot in &group[1..] {
                    output[slot].clone_from(&value);
                }
                output[group[0]] = value;
            }
        }
        Ok(())
    }

    /// Range scan within this transaction
    ///
    /// Returns an iterator over all key-value pairs matching the query,
    /// visible at this transaction's snapshot sequence.
    ///
    /// Executes directly against the immutable snapshot.
    ///
    /// # Errors
    ///
    /// Returns [`MidgeError::InvalidArgument`] when both explicit bounds are
    /// present and `start > end`. Equal bounds and valid bounds whose prefix
    /// intersection is empty produce an empty iterator. Also returns an error
    /// when the transaction snapshot is unavailable. Cloud transactions return
    /// [`MidgeError::Fenced`] after lease loss; an existing iterator reports the
    /// same sticky error on its next advance.
    pub fn scan(&self, query: &Query) -> MidgeResult<ScanIterator<'_>> {
        let (source, latency) = self.open_scan(query)?;
        let iterator = match source {
            ScanSource::Memtable(rows) => self.visible_rows(rows.map(Ok), query),
            ScanSource::Iterator(rows) => rows,
        };
        Ok(iterator.observing_latency(latency))
    }

    /// Count visible rows in the same bounds, direction and limit as [`Self::scan`].
    /// A sole memtable can count without retaining keys or values.
    ///
    /// # Errors
    /// Propagates scan and authority errors and rejects counts exceeding [`u64::MAX`].
    pub fn count_scan(&self, query: &Query) -> MidgeResult<u64> {
        let (source, _latency) = self.open_scan(query)?;
        let count = match source {
            ScanSource::Memtable(rows) => rows.count_visible(query.limit) as u64,
            ScanSource::Iterator(rows) => rows.count_rows()?,
        };
        self.runtime_handle.ensure_read_authority()?;
        Ok(count)
    }

    /// Reduce visible rows in [`Self::scan`] order. Key and value slices are
    /// valid only during the call to `step`. Return [`ControlFlow::Continue`]
    /// with the next state or [`ControlFlow::Break`] with the final result.
    /// An empty scan returns `init`.
    ///
    /// # Errors
    /// Stops on a callback or scan error, converting storage errors to `E`.
    /// Read authority is rechecked before returning a successful result,
    /// including an early break. Callback side effects cannot be rolled back.
    pub fn try_fold_scan<A, E>(
        &self,
        query: &Query,
        init: A,
        step: impl FnMut(A, &[u8], &[u8]) -> Result<ControlFlow<A, A>, E>,
    ) -> Result<A, E>
    where
        E: From<MidgeError>,
    {
        let (source, _latency) = self.open_scan(query)?;
        let handle = &self.runtime_handle;
        let result = match source {
            ScanSource::Iterator(rows) => rows.try_fold_rows(init, step)?,
            // Cloud scans use the authorized iterator. For a local cursor the
            // runtime may still be fenced by shutdown.
            ScanSource::Memtable(rows) => rows.try_fold_visible(
                query.limit,
                init,
                || handle.lifecycle.ensure_readable().map_err(E::from),
                step,
            )?,
        };
        handle.ensure_read_authority()?;
        Ok(result)
    }

    fn open_scan(&self, query: &Query) -> MidgeResult<(ScanSource<'_>, ScanLatencyObserver)> {
        let started = Instant::now();
        let handle = &self.runtime_handle;
        let source = handle
            .read_with_authority(|| self.build_scan(query))
            .map_err(|error| read_refusal(error, self.cf_id))?;
        Ok((
            source,
            ScanLatencyObserver::new(&handle.diagnostics, started),
        ))
    }

    fn build_scan(&self, query: &Query) -> MidgeResult<ScanSource<'_>> {
        if let (Some(start), Some(end)) = (query.start.as_deref(), query.end.as_deref()) {
            if start > end {
                return Err(MidgeError::InvalidArgument(
                    "scan requires start_key <= end_key".to_string(),
                ));
            }
        }
        let snapshot = self.snapshot()?;
        let start = query.effective_start();
        let end = query.effective_end();
        let reverse = query.direction == super::iterator::Direction::Reverse;
        let snapshot_scan = |end| {
            snapshot.state_scan_with_cache_fill(
                start.map(<[u8]>::to_vec),
                end,
                reverse,
                self.start_sequence,
                query.effective_cache_fill(),
            )
        };
        if self.has_writes() {
            let intents = self.write_set.key_scan(start, end.as_deref(), reverse)?;
            let scan = TransactionScan::new(snapshot_scan(end), intents, &self.write_set, query);
            return Ok(ScanSource::Iterator(self.visible_rows(scan, query)));
        }

        // Effective bounds already intersect the prefix. Without writes the
        // snapshot can stream directly, including when it spans SSTs.
        if let Some(rows) =
            snapshot.single_memtable_rows(start, end.as_deref(), reverse, self.start_sequence)
        {
            // Cloud authority can expire during a scan. Keep its checks
            // around every advance, even when all data is resident.
            if self.cloud_mode {
                return Ok(ScanSource::Iterator(self.visible_rows(rows.map(Ok), query)));
            }
            return Ok(ScanSource::Memtable(rows));
        }
        Ok(ScanSource::Iterator(
            self.visible_rows(snapshot_scan(end), query),
        ))
    }

    fn visible_rows<'a>(
        &'a self,
        rows: impl Iterator<Item = MidgeResult<(bytes::Bytes, bytes::Bytes)>> + 'a,
        query: &super::query::Query,
    ) -> super::iterator::Iterator<'a> {
        // Count rows after visibility and intents are resolved. An unbounded
        // disk scan can stream more than usize::MAX entries on a narrow host.
        match query.limit {
            Some(limit) => self.authorized_scan(rows.take(limit), query.direction),
            None => self.authorized_scan(rows, query.direction),
        }
    }

    fn authorized_scan<'a>(
        &'a self,
        mut scan: impl Iterator<Item = MidgeResult<(bytes::Bytes, bytes::Bytes)>> + 'a,
        direction: super::iterator::Direction,
    ) -> super::iterator::Iterator<'a> {
        // Keep even the advance that reaches the limit inside the lease check.
        let handle = &self.runtime_handle;
        let family = self.cf_id;
        super::iterator::Iterator::from_iter(
            std::iter::from_fn(
                move || match handle.read_with_authority(|| Ok(scan.next())) {
                    Ok(row) => row.map(|row| row.map_err(|error| read_refusal(error, family))),
                    Err(error) => Some(Err(error)),
                },
            ),
            direction,
        )
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        self.unregister_snapshot();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::post_apply_durability_error;
    use cntryl_midge_core::common::WriteStallReason;
    #[test]
    fn should_report_unknown_outcome_when_durability_step_fails_after_apply_with_retryable_error() {
        // Arrange
        let retryable = [
            MidgeError::Busy("engine is shutting down".into()),
            MidgeError::write_stall(
                WriteStallReason::Deferred,
                "older CloudAsync WAL segments are awaiting upload".into(),
            ),
            MidgeError::NoSpace("upload queue full".into()),
            MidgeError::resource_limit(ResourceLimitReason::Memory, "upload memory".into()),
        ];
        for error in retryable {
            // Act
            let reported = post_apply_durability_error(error, 42);

            // Assert
            assert!(!reported.is_definite_refusal(), "{reported:?}");
            assert!(
                matches!(&reported, MidgeError::OutcomeUnknown(message) if message.contains("applied")),
                "an applied commit must not look retryable: {reported:?}"
            );
        }
    }

    #[test]
    fn should_report_unknown_outcome_when_writer_is_fenced_after_apply() {
        // Arrange
        let error = MidgeError::Fenced("lease lost".into());

        // Act
        let reported = post_apply_durability_error(error, 42);

        // Assert
        assert!(
            matches!(reported, MidgeError::OutcomeUnknown(message) if message.contains("lease lost"))
        );
    }
}

#[cfg(test)]
mod range_admission_tests {
    use super::*;

    #[test]
    fn should_reject_equal_range_before_staging_a_write() {
        // Arrange
        let engine = crate::Engine::open(crate::OpenOptions::in_memory().build().unwrap()).unwrap();
        let family = engine.get_column_family("default").unwrap();
        let mut transaction = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .unwrap();
        let before = engine
            .metrics()
            .get_runtime_metrics()
            .unwrap()
            .current_sequence;

        // Act
        let rejected = transaction.delete_range(b"same".to_vec(), b"same".to_vec());

        // Assert
        assert!(matches!(rejected, Err(MidgeError::InvalidArgument(_))));
        assert!(!transaction.has_writes());
        transaction
            .commit(crate::WriteOptions::best_effort())
            .unwrap();
        assert_eq!(
            engine
                .metrics()
                .get_runtime_metrics()
                .unwrap()
                .current_sequence,
            before
        );
    }
}
