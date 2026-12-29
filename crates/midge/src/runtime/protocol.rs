//! Runtime messages, responses, and wire-neutral protocol DTOs.

use bytes::Bytes;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::types::ConflictPolicy;
#[cfg(test)]
use cntryl_midge_durability::metadata::intent::FileMeta;
use cntryl_midge_durability::wal::DurabilityPolicy;
use crossbeam::channel::Sender;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

/// Allocate a new, globally unique request ID.
pub(crate) fn next_request_id() -> MidgeResult<u64> {
    allocate_request_id(&NEXT_REQUEST_ID)
}

pub(super) fn allocate_request_id(counter: &AtomicU64) -> MidgeResult<u64> {
    counter
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            if current == 0 {
                None
            } else {
                Some(current.checked_add(1).unwrap_or(0))
            }
        })
        .map_err(|_| MidgeError::Internal("request ID space exhausted (u64 wrap)".into()))
}

#[cfg(test)]
use serde::{Deserialize, Serialize};

/// Simplified compaction plan for message passing.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg(test)]
pub struct CompactionPlan {
    pub input_files: Vec<String>,
    pub source_level: u32,
    pub target_level: u32,
    pub cf_id: cntryl_midge_core::types::ColumnFamilyId,
}

/// A single operation within an atomic transaction apply.
///
/// This type lives in the runtime layer so higher layers can submit a
/// transaction without depending on engine API types.
///
/// Uses `Bytes` for zero-copy transfer through the write pipeline:
/// API → ingest coordinator → event loop → WAL actor → memtable.
#[derive(Debug, Clone)]
pub enum TransactionOp {
    Put {
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        key: Bytes,
        value: Bytes,
        ttl_seconds: Option<u64>,
        insert_only: bool,
    },
    Delete {
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        key: Bytes,
    },
    DeleteRange {
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        start_key: Bytes,
        end_key: Bytes,
    },
}

/// A key whose value the client observed (and validated) at the
/// transaction's start snapshot, which must not have changed by commit time.
///
/// This carries only the key, never the expected value: value equality is
/// already checked client-side, against the frozen snapshot, before the
/// transaction is submitted (see `Transaction::validate_assertions`). What
/// the runtime checks here is narrower and cheaper — and, critically,
/// ABA-safe — a *sequence* comparison: has any point mutation or covering
/// range deletion committed a sequence higher than the transaction's
/// `start_sequence`? A write that restores the original value still bumps
/// the sequence, so this correctly rejects the ABA case a value re-read
/// would silently accept.
///
/// Assertions ride alongside `ops` through the commit pipeline but are
/// never written to the WAL or applied to a memtable — they are a read-only
/// check performed at the same pre-sequence-allocation serialization point
/// as ordinary write-conflict detection, and enforced unconditionally
/// (regardless of `ConflictPolicy`): an explicit assertion is a stronger
/// guarantee than the ambient conflict policy.
#[derive(Debug, Clone)]
pub struct KeyAssertion {
    pub cf_id: cntryl_midge_core::types::ColumnFamilyId,
    pub key: Bytes,
}

/// Bundled inputs for one in-memory `ApplyTransaction` submission, grouped
/// so `RuntimeHandle`/`IngestCoordinator` call signatures stay readable now
/// that assertions ride alongside the write set.
pub(crate) struct TransactionSubmission {
    pub ops: Vec<TransactionOp>,
    pub charge: Option<Box<super::transaction_spill::TransactionMemoryCharge>>,
    pub assertions: Vec<KeyAssertion>,
    pub durability_policy: Option<DurabilityPolicy>,
    pub start_sequence: Option<u64>,
    pub conflict_policy: ConflictPolicy,
}

/// Bundled inputs for one spilled `ApplySpilledTransaction` submission.
/// Mirrors `TransactionSubmission` for the streamed-source variant, whose
/// `start_sequence` is mandatory rather than optional.
pub(crate) struct SpilledTransactionSubmission {
    pub source: crate::runtime::transaction_spill::TransactionOpSource,
    pub assertions: Vec<KeyAssertion>,
    pub durability_policy: Option<DurabilityPolicy>,
    pub start_sequence: u64,
    pub conflict_policy: ConflictPolicy,
    pub caller_span: cntryl_midge_core::telemetry::CallerSpan,
}

/// Where a runtime message stands relative to an active storage-verification
/// barrier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VerificationBarrierAction {
    /// Harmless under the barrier; dispatch normally.
    Allow,
    /// Must not run now, but must not be lost either; park it until release.
    Defer,
    /// Must not run now and is safe to fail fast with `Busy`.
    ///
    /// The `request_id` the rejection must be addressed to is carried here on
    /// purpose: classification and delivery live in different modules, and this
    /// makes it a compile error to classify a message that has no `request_id`
    /// (`Shutdown`, `RetryGc`, `CancelWaitForWriteStallClear`, …) as `Reject`.
    Reject { request_id: u64 },
}

/// A directed decision for one parked writer. Dropping the decision sender
/// without submitting continues service under the existing grant.
#[derive(Debug)]
pub struct CloudHandoff {
    pub target: cntryl_midge_durability::selection::Identity,
    pub through: u64,
    pub receipt: Sender<MidgeResult<cntryl_midge_durability::selection::Root>>,
}

/// Messages that can be sent to the runtime.
///
/// Maintainer: each variant that expects a response MUST carry a `request_id: u64`.
///
/// This enum lists production traffic only. Test-only actor entry points live
/// in [`TestRuntimeMsg`] behind the single `Test` wrapper, so dispatch routing
/// and the runtime gates below are the same tables in a test build as in a
/// release build.
#[derive(Debug)]
pub enum RuntimeMsg {
    // === Flush Actor ===
    /// Request memtable flush for a column family.
    FlushMemtable {
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        /// The caller's span, so the flush links back to it.
        caller_span: cntryl_midge_core::telemetry::CallerSpan,
    },

    // === Compaction Actor ===
    /// Internal worker completion. The ID correlates publication ownership;
    /// it does not identify a caller waiting for a response.
    CompactionComplete {
        request_id: u64,
        input_ssts: Vec<String>,
        output_ssts: Vec<String>,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        target_level: u32,
        succeeded: bool,
    },

    // === WAL Actor ===
    /// Apply a transaction as a single atomic unit.
    ///
    /// Sequence numbers are allocated in-order inside the runtime.
    /// The response returns the last allocated sequence for the transaction.
    /// The `durability_policy` parameter allows per-request durability control
    /// (e.g., `BestEffort` for bulk loads to skip WAL writes entirely).
    ApplyTransaction {
        request_id: u64,
        ops: Vec<TransactionOp>,
        charge: Option<Box<super::transaction_spill::TransactionMemoryCharge>>,
        assertions: Vec<KeyAssertion>,
        durability_policy: Option<DurabilityPolicy>,
        start_sequence: Option<u64>,
        conflict_policy: ConflictPolicy,
        response_tx: Option<Sender<RuntimeResponse>>,
        /// The committing caller's span, so background work this commit
        /// triggers links back to it.
        caller_span: cntryl_midge_core::telemetry::CallerSpan,
    },
    /// Apply a transaction from bounded engine-private spill runs.
    ///
    /// The source is reopenable so validation, WAL append, and memtable apply
    /// can each stream it without materializing the complete write set.
    ApplySpilledTransaction {
        request_id: u64,
        source: crate::runtime::transaction_spill::TransactionOpSource,
        assertions: Vec<KeyAssertion>,
        durability_policy: Option<DurabilityPolicy>,
        start_sequence: u64,
        conflict_policy: ConflictPolicy,
        response_tx: Option<Sender<RuntimeResponse>>,
        caller_span: cntryl_midge_core::telemetry::CallerSpan,
    },
    /// Sync WAL to disk.
    WalSync { request_id: u64 },
    /// Force-seal the current WAL segment for cloud upload and optionally wait for cloud durability.
    SealWalForCloud {
        request_id: u64,
        sequence: u64,
        wait_for_ack: bool,
    },
    /// Wait until the cloud holds everything at or below `sequence` that has a
    /// WAL record, and the commit at `sequence` itself if it has none.
    ///
    /// `asserted_family` is set for a commit that only asserted values of that
    /// family. It asks for every commit of the family at or below `sequence`,
    /// and it fails at once if one of them still needs a flush.
    WaitCloudDurable {
        request_id: u64,
        sequence: u64,
        asserted_family: Option<cntryl_midge_core::types::ColumnFamilyId>,
    },

    // === Manifest Actor ===

    // === Column Family Lifecycle ===
    /// Create a new column family.
    ManifestCreateColumnFamily { request_id: u64, name: String },
    /// Drop a column family (soft delete).
    ManifestDropColumnFamily {
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        /// Explicitly allow committed data still resident in the active
        /// memtable to be discarded. Publication workers are still quiesced
        /// before either safe or destructive drop executes.
        discard_unflushed: bool,
    },

    /// Set runtime configuration atomically. Any field set to `None` will be left unchanged.
    #[cfg(test)]
    SetRuntimeConfig {
        request_id: u64,
        memtable_size_limit: Option<usize>,
        memtable_flush_threshold: Option<usize>,
        enable_compaction: Option<bool>,
        l0_compaction_trigger: Option<usize>,
        wal_durability_policy: Option<DurabilityPolicy>,
        wal_batch_config: Option<cntryl_midge_durability::wal::policy::BatchConfig>,
    },

    // === Observability ===
    /// Get read amplification metrics snapshot.
    GetReadAmpMetrics { request_id: u64 },

    /// Get startup recovery metrics snapshot.
    GetRecoveryMetrics { request_id: u64 },

    /// Get a stable runtime metrics snapshot for operators.
    GetRuntimeMetrics { request_id: u64 },

    /// Get a stable storage layout snapshot for operators.
    GetStorageLayout { request_id: u64 },

    /// Acquire the runtime-wide publication barrier used by online verification.
    BeginStorageVerification { request_id: u64 },

    /// Acquire a durable point-in-time barrier used by engine backup capture.
    BeginBackupCapture { request_id: u64 },
    /// Park a settled writer. Dropping the sender reopens the loop unless
    /// the incumbent has submitted the directed ownership mutation.
    FreezeWriter {
        unlogged: std::sync::Arc<[u32]>,
        request_id: u64,
        deadline: cntryl_midge_core::common::OperationDeadline,
        resume: crossbeam::channel::Receiver<CloudHandoff>,
        submitted: std::sync::Arc<super::WriterFreezeGate>,
    },

    /// Release a previously acquired online-verification barrier.
    EndStorageVerification { request_id: u64, token: u64 },

    // === Sequencing ===
    /// Combined begin-transaction: atomically fetch current sequence AND capture
    /// a read snapshot in a single event-loop round-trip.
    BeginTransaction {
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    },

    // === Control ===
    /// Shutdown the runtime (no `request_id`; fire-and-forget).
    Shutdown,
    /// Shutdown the runtime and report final durability/upload failures.
    ShutdownWithResponse { request_id: u64 },
    /// Trigger a full compaction sweep and wait for completion.
    CompactAll { request_id: u64 },

    /// Check if writes should be stalled for a column family.
    /// Used by `Engine::commit()` to expose backpressure before accepting writes.
    CheckWriteStall {
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    },

    /// Block until writes are no longer stalled for `cf_id`.
    ///
    /// Responds immediately if not stalled; otherwise the response is held
    /// until a stall-clearing event occurs (e.g. flush completion).
    WaitForWriteStallClear {
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    },

    /// Best-effort cancel for a previous `WaitForWriteStallClear` request.
    ///
    /// Used by timeout/cancellation-aware callers (e.g. stress harness).
    /// Fire-and-forget.
    CancelWaitForWriteStallClear { wait_request_id: u64 },
    /// Retry obsolete SST deletion after a snapshot pin is released.
    RetryGc,

    /// Test-only actor entry point; see [`TestRuntimeMsg`].
    ///
    /// The variant itself is unconditional so that every production routing and
    /// classification table below is the same table in a test build and in a
    /// release build. Outside `cfg(test)` the payload type is uninhabited, so
    /// the variant simply cannot be constructed.
    // Unconstructible (and therefore "dead") in a release build by design.
    #[allow(dead_code)]
    Test(TestRuntimeMsg),
}

/// Test-only runtime messages.
///
/// Each variant drives one actor entry point directly so a unit test can
/// exercise a single step of a pipeline. They are deliberately *not* variants
/// of [`RuntimeMsg`]: production dispatch routing and the runtime gates match
/// the production table alone and reach these only through the single
/// `RuntimeMsg::Test` wrapper, which delegates back to the test-only
/// classifiers below. Adding a hook here therefore cannot change how a
/// production message is routed, deferred, or rejected.
#[cfg(test)]
#[derive(Debug)]
pub enum TestRuntimeMsg {
    // === Flush Actor ===
    /// Memtable flush completed.
    FlushComplete {
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        sst_name: String,
        sequence: u64,
    },

    // === Compaction Actor ===
    /// Trigger compaction check.
    CheckCompaction { request_id: u64 },
    /// Execute a specific compaction plan.
    RunCompaction {
        request_id: u64,
        plan: CompactionPlan,
    },

    // === WAL Actor ===
    /// Append record to WAL.
    WalAppend {
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        key: Vec<u8>,
        value: Option<Vec<u8>>,
        ttl_seconds: Option<u64>, // TTL in seconds, None means no expiration
        insert_only: bool,        // When true, fail if key already exists
    },
    /// Append delete range tombstone to WAL.
    WalAppendDeleteRange {
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        durability_policy: Option<DurabilityPolicy>,
    },
    /// Rotate WAL segment.
    WalRotate { request_id: u64 },

    // === GC Actor ===
    /// Check for garbage collection opportunities.
    CheckGc { request_id: u64 },
    /// Delete obsolete SST files.
    DeleteObsoleteSsts {
        request_id: u64,
        sst_names: Vec<String>,
    },

    // === Manifest Actor ===
    /// Persist manifest to disk.
    ManifestPersist {
        request_id: u64,
        origin: cntryl_midge_durability::metadata::accounting::Origin,
    },
    /// Update manifest with new SST.
    ManifestAddSst {
        request_id: u64,
        file_meta: FileMeta,
    },
    /// Update manifest after compaction.
    ManifestCompactionComplete {
        request_id: u64,
        removed: Vec<String>,
        added: Vec<FileMeta>,
    },

    /// Get runtime configuration snapshot.
    GetRuntimeConfig { request_id: u64 },

    // === Read Path ===
    /// Query a value from memtables and SST files.
    ///
    /// INVARIANT: Reads must respect the durability frontier.
    /// If `requested_durability` is Strict/Steady, the read must not return data
    /// with seqno > `local_durable_seq`. Reads at higher seqnos are queued in
    /// `durability_waiters` until the frontier advances.
    Read {
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        key: Vec<u8>,
        sequence: u64, // Read at this sequence number or earlier.
        requested_durability: cntryl_midge_core::types::ReadDurability, // Durability level requested
    },
    /// Scan a range of keys from memtables and SST files.
    ///
    /// INVARIANT: Range scans must respect the durability frontier.
    /// Same semantics as Read: if `requested_durability` is Strict/Steady,
    /// the scan must not return data with seqno > `local_durable_seq`.
    RangeScan {
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        start: Vec<u8>,
        end: Vec<u8>,
        sequence: u64, // Read at this sequence number or earlier.
        requested_durability: cntryl_midge_core::types::ReadDurability, // Durability level requested
    },

    // === Sequencing ===
    /// Get the runtime's authoritative current sequence number.
    ///
    /// This is the sequence maintained by the runtime state and advanced at
    /// WAL append time.
    GetCurrentSequence { request_id: u64 },

    /// Capture an immutable read snapshot for transaction execution.
    ///
    /// Returns a snapshot containing references to current memtables and SST metadata,
    /// allowing transactions to execute reads directly without message passing.
    CaptureReadSnapshot {
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        sequence: u64,
    },

    /// Register a transaction snapshot so compaction/GC can respect active readers.
    RegisterSnapshot {
        request_id: u64,
        snapshot_id: u64,
        sequence: u64,
        pinned_sst_names: Vec<String>,
    },

    /// Unregister a previously tracked transaction snapshot.
    ///
    /// Fire-and-forget cleanup used on transaction completion/drop.
    UnregisterSnapshot { snapshot_id: u64 },

    // === Control ===
    /// No-op for testing.
    Noop { request_id: u64 },
    /// Startup handshake to verify event loop is running.
    StartupPing { request_id: u64 },
}

/// Release-build stand-in for [`TestRuntimeMsg`]: an uninhabited type.
///
/// Keeping the type (and therefore `RuntimeMsg::Test`) present in every build is
/// what lets the production routing and classification tables be written without
/// a single `#[cfg(test)]` arm. A release build cannot construct this value, so
/// the delegation arms are statically unreachable there and the tables a test
/// exercises are byte-for-byte the tables a release build runs.
#[cfg(not(test))]
#[derive(Debug)]
pub enum TestRuntimeMsg {}

#[cfg(not(test))]
impl TestRuntimeMsg {
    fn defers_under_publication_gate(&self) -> bool {
        match *self {}
    }

    fn verification_barrier_action(&self) -> VerificationBarrierAction {
        match *self {}
    }

    fn request_id(&self) -> Option<u64> {
        match *self {}
    }

    fn kind_name(&self) -> &'static str {
        match *self {}
    }
}

impl RuntimeMsg {
    /// Whether dispatch applies a new mutation to runtime state.
    pub(crate) fn is_mutation(&self) -> bool {
        matches!(
            self,
            RuntimeMsg::ApplyTransaction { .. } | RuntimeMsg::ApplySpilledTransaction { .. }
        )
    }

    /// Whether an active manifest publication gate must defer this message
    /// rather than let it mutate the layout mid-publication.
    pub(crate) fn defers_under_publication_gate(&self) -> bool {
        match self {
            RuntimeMsg::ManifestCreateColumnFamily { .. }
            | RuntimeMsg::ManifestDropColumnFamily { .. }
            | RuntimeMsg::CompactionComplete { .. }
            | RuntimeMsg::CompactAll { .. }
            | RuntimeMsg::RetryGc => true,
            RuntimeMsg::Test(msg) => msg.defers_under_publication_gate(),
            _ => false,
        }
    }

    /// How an active storage-verification barrier must treat this message.
    pub(crate) fn verification_barrier_action(&self) -> VerificationBarrierAction {
        match self {
            RuntimeMsg::CompactionComplete { .. } | RuntimeMsg::RetryGc => {
                VerificationBarrierAction::Defer
            }
            RuntimeMsg::ApplyTransaction { request_id, .. }
            | RuntimeMsg::ApplySpilledTransaction { request_id, .. }
            | RuntimeMsg::FlushMemtable { request_id, .. }
            | RuntimeMsg::WalSync { request_id }
            | RuntimeMsg::SealWalForCloud { request_id, .. }
            | RuntimeMsg::WaitCloudDurable { request_id, .. }
            | RuntimeMsg::ManifestCreateColumnFamily { request_id, .. }
            | RuntimeMsg::ManifestDropColumnFamily { request_id, .. }
            | RuntimeMsg::CompactAll { request_id } => VerificationBarrierAction::Reject {
                request_id: *request_id,
            },
            #[cfg(test)]
            RuntimeMsg::SetRuntimeConfig { request_id, .. } => VerificationBarrierAction::Reject {
                request_id: *request_id,
            },
            RuntimeMsg::Test(msg) => msg.verification_barrier_action(),
            _ => VerificationBarrierAction::Allow,
        }
    }

    /// Extract the `request_id` for messages that expect a response.
    ///
    /// Returns `None` for messages that do not participate in request/response
    /// routing (e.g., `Shutdown`).
    pub fn request_id(&self) -> Option<u64> {
        match self {
            RuntimeMsg::FlushMemtable { request_id, .. }
            | RuntimeMsg::ApplyTransaction { request_id, .. }
            | RuntimeMsg::ApplySpilledTransaction { request_id, .. }
            | RuntimeMsg::WalSync { request_id }
            | RuntimeMsg::SealWalForCloud { request_id, .. }
            | RuntimeMsg::WaitCloudDurable { request_id, .. }
            | RuntimeMsg::ManifestCreateColumnFamily { request_id, .. }
            | RuntimeMsg::ManifestDropColumnFamily { request_id, .. }
            | RuntimeMsg::GetReadAmpMetrics { request_id }
            | RuntimeMsg::GetRecoveryMetrics { request_id }
            | RuntimeMsg::GetRuntimeMetrics { request_id }
            | RuntimeMsg::GetStorageLayout { request_id }
            | RuntimeMsg::BeginStorageVerification { request_id }
            | RuntimeMsg::BeginBackupCapture { request_id }
            | RuntimeMsg::FreezeWriter { request_id, .. }
            | RuntimeMsg::EndStorageVerification { request_id, .. }
            | RuntimeMsg::BeginTransaction { request_id, .. }
            | RuntimeMsg::CompactAll { request_id }
            | RuntimeMsg::CheckWriteStall { request_id, .. }
            | RuntimeMsg::ShutdownWithResponse { request_id }
            | RuntimeMsg::WaitForWriteStallClear { request_id, .. } => Some(*request_id),

            #[cfg(test)]
            RuntimeMsg::SetRuntimeConfig { request_id, .. } => Some(*request_id),

            RuntimeMsg::CompactionComplete { .. }
            | RuntimeMsg::CancelWaitForWriteStallClear { .. }
            | RuntimeMsg::Shutdown
            | RuntimeMsg::RetryGc => None,

            RuntimeMsg::Test(msg) => msg.request_id(),
        }
    }

    pub fn kind_name(&self) -> &'static str {
        match self {
            RuntimeMsg::FlushMemtable { .. } => "FlushMemtable",
            RuntimeMsg::CompactionComplete { .. } => "CompactionComplete",
            RuntimeMsg::ApplyTransaction { .. } => "ApplyTransaction",
            RuntimeMsg::ApplySpilledTransaction { .. } => "ApplySpilledTransaction",
            RuntimeMsg::WalSync { .. } => "WalSync",
            RuntimeMsg::SealWalForCloud { .. } => "SealWalForCloud",
            RuntimeMsg::WaitCloudDurable { .. } => "WaitCloudDurable",
            RuntimeMsg::ManifestCreateColumnFamily { .. } => "ManifestCreateColumnFamily",
            RuntimeMsg::ManifestDropColumnFamily { .. } => "ManifestDropColumnFamily",
            RuntimeMsg::GetReadAmpMetrics { .. } => "GetReadAmpMetrics",
            RuntimeMsg::GetRecoveryMetrics { .. } => "GetRecoveryMetrics",
            RuntimeMsg::GetRuntimeMetrics { .. } => "GetRuntimeMetrics",
            RuntimeMsg::GetStorageLayout { .. } => "GetStorageLayout",
            RuntimeMsg::BeginStorageVerification { .. } => "BeginStorageVerification",
            RuntimeMsg::BeginBackupCapture { .. } => "BeginBackupCapture",
            RuntimeMsg::FreezeWriter { .. } => "FreezeWriter",
            RuntimeMsg::EndStorageVerification { .. } => "EndStorageVerification",
            RuntimeMsg::BeginTransaction { .. } => "BeginTransaction",
            #[cfg(test)]
            RuntimeMsg::SetRuntimeConfig { .. } => "SetRuntimeConfig",
            RuntimeMsg::CompactAll { .. } => "CompactAll",
            RuntimeMsg::Shutdown => "Shutdown",
            RuntimeMsg::ShutdownWithResponse { .. } => "ShutdownWithResponse",
            RuntimeMsg::CheckWriteStall { .. } => "CheckWriteStall",
            RuntimeMsg::WaitForWriteStallClear { .. } => "WaitForWriteStallClear",
            RuntimeMsg::CancelWaitForWriteStallClear { .. } => "CancelWaitForWriteStallClear",
            RuntimeMsg::RetryGc => "RetryGc",
            RuntimeMsg::Test(msg) => msg.kind_name(),
        }
    }
}

#[cfg(test)]
impl TestRuntimeMsg {
    /// Whether an active manifest publication gate must defer this hook.
    ///
    /// These are the test-only hooks that mutate the manifest or run a
    /// compaction, mirroring the production messages the gate defers.
    fn defers_under_publication_gate(&self) -> bool {
        matches!(
            self,
            TestRuntimeMsg::ManifestPersist { .. }
                | TestRuntimeMsg::ManifestAddSst { .. }
                | TestRuntimeMsg::ManifestCompactionComplete { .. }
                | TestRuntimeMsg::RunCompaction { .. }
        )
    }

    /// How an active storage-verification barrier must treat this hook.
    fn verification_barrier_action(&self) -> VerificationBarrierAction {
        match self {
            TestRuntimeMsg::FlushComplete { .. }
            | TestRuntimeMsg::DeleteObsoleteSsts { .. }
            | TestRuntimeMsg::ManifestAddSst { .. }
            | TestRuntimeMsg::ManifestCompactionComplete { .. } => VerificationBarrierAction::Defer,
            TestRuntimeMsg::ManifestPersist { request_id, .. }
            | TestRuntimeMsg::WalAppend { request_id, .. }
            | TestRuntimeMsg::WalAppendDeleteRange { request_id, .. }
            | TestRuntimeMsg::WalRotate { request_id }
            | TestRuntimeMsg::CheckGc { request_id }
            | TestRuntimeMsg::RunCompaction { request_id, .. } => {
                VerificationBarrierAction::Reject {
                    request_id: *request_id,
                }
            }
            _ => VerificationBarrierAction::Allow,
        }
    }

    fn request_id(&self) -> Option<u64> {
        match self {
            TestRuntimeMsg::FlushComplete { request_id, .. }
            | TestRuntimeMsg::CheckCompaction { request_id }
            | TestRuntimeMsg::RunCompaction { request_id, .. }
            | TestRuntimeMsg::WalAppend { request_id, .. }
            | TestRuntimeMsg::WalAppendDeleteRange { request_id, .. }
            | TestRuntimeMsg::WalRotate { request_id }
            | TestRuntimeMsg::CheckGc { request_id }
            | TestRuntimeMsg::DeleteObsoleteSsts { request_id, .. }
            | TestRuntimeMsg::ManifestPersist { request_id, .. }
            | TestRuntimeMsg::ManifestAddSst { request_id, .. }
            | TestRuntimeMsg::ManifestCompactionComplete { request_id, .. }
            | TestRuntimeMsg::Read { request_id, .. }
            | TestRuntimeMsg::RangeScan { request_id, .. }
            | TestRuntimeMsg::GetCurrentSequence { request_id }
            | TestRuntimeMsg::CaptureReadSnapshot { request_id, .. }
            | TestRuntimeMsg::RegisterSnapshot { request_id, .. }
            | TestRuntimeMsg::GetRuntimeConfig { request_id }
            | TestRuntimeMsg::Noop { request_id }
            | TestRuntimeMsg::StartupPing { request_id } => Some(*request_id),

            TestRuntimeMsg::UnregisterSnapshot { .. } => None,
        }
    }

    fn kind_name(&self) -> &'static str {
        match self {
            TestRuntimeMsg::FlushComplete { .. } => "FlushComplete",
            TestRuntimeMsg::CheckCompaction { .. } => "CheckCompaction",
            TestRuntimeMsg::RunCompaction { .. } => "RunCompaction",
            TestRuntimeMsg::WalAppend { .. } => "WalAppend",
            TestRuntimeMsg::WalAppendDeleteRange { .. } => "WalAppendDeleteRange",
            TestRuntimeMsg::WalRotate { .. } => "WalRotate",
            TestRuntimeMsg::CheckGc { .. } => "CheckGc",
            TestRuntimeMsg::DeleteObsoleteSsts { .. } => "DeleteObsoleteSsts",
            TestRuntimeMsg::ManifestPersist { .. } => "ManifestPersist",
            TestRuntimeMsg::ManifestAddSst { .. } => "ManifestAddSst",
            TestRuntimeMsg::ManifestCompactionComplete { .. } => "ManifestCompactionComplete",
            TestRuntimeMsg::Read { .. } => "Read",
            TestRuntimeMsg::RangeScan { .. } => "RangeScan",
            TestRuntimeMsg::GetCurrentSequence { .. } => "GetCurrentSequence",
            TestRuntimeMsg::CaptureReadSnapshot { .. } => "CaptureReadSnapshot",
            TestRuntimeMsg::RegisterSnapshot { .. } => "RegisterSnapshot",
            TestRuntimeMsg::UnregisterSnapshot { .. } => "UnregisterSnapshot",
            TestRuntimeMsg::GetRuntimeConfig { .. } => "GetRuntimeConfig",
            TestRuntimeMsg::Noop { .. } => "Noop",
            TestRuntimeMsg::StartupPing { .. } => "StartupPing",
        }
    }
}

/// The worker and WAL prefix observed together at a storage barrier.
/// The caller reads the worker's verified selection while the barrier is held.
pub struct LocalCapture {
    pub(super) catalog: cntryl_midge_durability::selection::local::CatalogHandle,
    pub(super) prefix: cntryl_midge_durability::wal::traits::SelectedWalPrefix,
    pub(crate) memory: cntryl_midge_core::common::resource_budget::ResourceBudget,
}

impl LocalCapture {
    pub(crate) fn selected(
        &self,
        timeout: std::time::Duration,
    ) -> MidgeResult<cntryl_midge_durability::selection::local::LocalSelection> {
        let selected = self.catalog.selected(timeout)?;
        let root = selected.root();
        let prefix = self.prefix;
        if root.epoch != prefix.writer_epoch
            || root.sequence_limit != prefix.sequence_limit
            || !root.active.is_some_and(|active| {
                active.segment == prefix.segment_id && active.end == prefix.end_offset
            })
        {
            return Err(MidgeError::Fenced(
                "storage barrier WAL selection changed".into(),
            ));
        }
        Ok(selected)
    }
}

impl std::fmt::Debug for LocalCapture {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LocalCapture")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

/// Response from runtime operations.
///
/// Maintainer: every response variant MUST carry the originating `request_id`.
#[derive(Debug)]
pub enum RuntimeResponse {
    Ok {
        request_id: u64,
    },
    /// WAL write accepted and assigned a sequence number.
    ///
    /// Note: Sequence numbers are allocated inside the runtime at append time
    /// to preserve a total order under concurrency.
    #[cfg(test)]
    WalAppended {
        request_id: u64,
        sequence: u64,
    },

    /// Transaction accepted and assigned a contiguous sequence range.
    ///
    /// `last_sequence` is the last (highest) sequence allocated for the transaction.
    /// `write_stall_hint` indicates if writes should be stalled (memory pressure).
    TransactionApplied {
        request_id: u64,
        last_sequence: u64,
        op_count: usize,
        write_stall_hint: bool,
    },
    Error {
        request_id: u64,
        error: cntryl_midge_core::common::MidgeError,
    },
    #[cfg(test)]
    ReadValue {
        request_id: u64,
        value: Option<Vec<u8>>,
    },
    #[cfg(test)]
    RangeScanResults {
        request_id: u64,
        results: Vec<(Vec<u8>, Vec<u8>)>,
    },
    #[cfg(test)]
    FlushComplete {
        request_id: u64,
        sst_name: String,
    },
    #[cfg(test)]
    CompactionComplete {
        request_id: u64,
        output_ssts: Vec<String>,
    },
    ColumnFamilyCreated {
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    },
    ReadAmpMetricsSnapshot {
        request_id: u64,
        snapshot: cntryl_midge_core::types::ReadAmpMetricsSnapshot,
    },

    RecoveryMetricsSnapshot {
        request_id: u64,
        snapshot: cntryl_midge_core::types::RecoveryMetricsSnapshot,
    },

    /// Stable operator-facing runtime metrics snapshot.
    RuntimeMetricsSnapshot {
        request_id: u64,
        snapshot: Box<cntryl_midge_core::types::RuntimeMetricsSnapshot>,
    },

    /// Stable operator-facing storage layout snapshot.
    StorageLayoutSnapshot {
        request_id: u64,
        snapshot: cntryl_midge_core::types::StorageLayoutSnapshot,
    },

    /// Online verification barrier acquisition acknowledgement.
    HandoffFlushRequired {
        request_id: u64,
    },
    StorageVerificationBarrier {
        request_id: u64,
        token: u64,
        health: cntryl_midge_core::types::EngineHealth,
        sequence: u64,
    },
    LocalStorageBarrier {
        request_id: u64,
        health: cntryl_midge_core::types::EngineHealth,
        sequence: u64,
        capture: Box<LocalCapture>,
    },
    CloudInspectionBarrier {
        request_id: u64,
        health: cntryl_midge_core::types::EngineHealth,
        capture: crossbeam::channel::Receiver<
            MidgeResult<cntryl_midge_durability::selection::remote::CloudInspection>,
        >,
    },
    CloudBackupBarrier {
        request_id: u64,
        capture: crossbeam::channel::Receiver<
            MidgeResult<cntryl_midge_durability::selection::remote::CloudBackupCut>,
        >,
    },

    /// Current authoritative runtime sequence.
    #[cfg(test)]
    CurrentSequence {
        request_id: u64,
        sequence: u64,
    },

    /// Immutable read snapshot for direct transaction execution.
    #[cfg(test)]
    ReadSnapshot {
        request_id: u64,
        snapshot: Arc<super::read_snapshot::ReadSnapshot>,
    },

    /// Combined response for `BeginTransaction`: sequence + snapshot in one round-trip.
    BeginTransactionResult {
        request_id: u64,
        /// Start sequence for the transaction (current committed sequence).
        start_sequence: u64,
        /// Immutable read snapshot (None if the CF doesn't exist).
        snapshot: Option<Arc<super::read_snapshot::ReadSnapshot>>,
    },

    /// Snapshot of runtime configuration for diagnostics and tooling
    #[cfg(test)]
    RuntimeConfigSnapshot {
        request_id: u64,
        memtable_size_limit: usize,
        memtable_flush_threshold: usize,
        enable_compaction: bool,
        l0_compaction_trigger: usize,
        wal_durability_policy: DurabilityPolicy,
        wal_batch_config: cntryl_midge_durability::wal::policy::BatchConfig,
    },
    /// Write stall status response
    WriteStallStatus {
        request_id: u64,
        pressure_mask: u8,
    },
}

impl RuntimeResponse {
    pub fn request_id(&self) -> u64 {
        match self {
            RuntimeResponse::Ok { request_id }
            | RuntimeResponse::TransactionApplied { request_id, .. }
            | RuntimeResponse::Error { request_id, .. }
            | RuntimeResponse::ColumnFamilyCreated { request_id, .. }
            | RuntimeResponse::ReadAmpMetricsSnapshot { request_id, .. }
            | RuntimeResponse::RecoveryMetricsSnapshot { request_id, .. }
            | RuntimeResponse::RuntimeMetricsSnapshot { request_id, .. }
            | RuntimeResponse::StorageLayoutSnapshot { request_id, .. }
            | RuntimeResponse::HandoffFlushRequired { request_id }
            | RuntimeResponse::StorageVerificationBarrier { request_id, .. }
            | RuntimeResponse::LocalStorageBarrier { request_id, .. }
            | RuntimeResponse::CloudInspectionBarrier { request_id, .. }
            | RuntimeResponse::CloudBackupBarrier { request_id, .. }
            | RuntimeResponse::BeginTransactionResult { request_id, .. }
            | RuntimeResponse::WriteStallStatus { request_id, .. } => *request_id,
            #[cfg(test)]
            RuntimeResponse::WalAppended { request_id, .. }
            | RuntimeResponse::ReadValue { request_id, .. }
            | RuntimeResponse::RangeScanResults { request_id, .. }
            | RuntimeResponse::FlushComplete { request_id, .. }
            | RuntimeResponse::CompactionComplete { request_id, .. }
            | RuntimeResponse::CurrentSequence { request_id, .. }
            | RuntimeResponse::ReadSnapshot { request_id, .. }
            | RuntimeResponse::RuntimeConfigSnapshot { request_id, .. } => *request_id,
        }
    }

    pub(crate) fn kind_name(&self) -> &'static str {
        match self {
            RuntimeResponse::Ok { .. } => "Ok",
            RuntimeResponse::TransactionApplied { .. } => "TransactionApplied",
            RuntimeResponse::Error { .. } => "Error",
            RuntimeResponse::ColumnFamilyCreated { .. } => "ColumnFamilyCreated",
            RuntimeResponse::ReadAmpMetricsSnapshot { .. } => "ReadAmpMetricsSnapshot",
            RuntimeResponse::RecoveryMetricsSnapshot { .. } => "RecoveryMetricsSnapshot",
            RuntimeResponse::RuntimeMetricsSnapshot { .. } => "RuntimeMetricsSnapshot",
            RuntimeResponse::StorageLayoutSnapshot { .. } => "StorageLayoutSnapshot",
            RuntimeResponse::HandoffFlushRequired { .. } => "HandoffFlushRequired",
            RuntimeResponse::StorageVerificationBarrier { .. } => "StorageVerificationBarrier",
            RuntimeResponse::LocalStorageBarrier { .. } => "LocalStorageBarrier",
            RuntimeResponse::CloudInspectionBarrier { .. } => "CloudInspectionBarrier",
            RuntimeResponse::CloudBackupBarrier { .. } => "CloudBackupBarrier",
            RuntimeResponse::BeginTransactionResult { .. } => "BeginTransactionResult",
            RuntimeResponse::WriteStallStatus { .. } => "WriteStallStatus",
            #[cfg(test)]
            RuntimeResponse::WalAppended { .. } => "WalAppended",
            #[cfg(test)]
            RuntimeResponse::ReadValue { .. } => "ReadValue",
            #[cfg(test)]
            RuntimeResponse::RangeScanResults { .. } => "RangeScanResults",
            #[cfg(test)]
            RuntimeResponse::FlushComplete { .. } => "FlushComplete",
            #[cfg(test)]
            RuntimeResponse::CompactionComplete { .. } => "CompactionComplete",
            #[cfg(test)]
            RuntimeResponse::CurrentSequence { .. } => "CurrentSequence",
            #[cfg(test)]
            RuntimeResponse::ReadSnapshot { .. } => "ReadSnapshot",
            #[cfg(test)]
            RuntimeResponse::RuntimeConfigSnapshot { .. } => "RuntimeConfigSnapshot",
        }
    }
}
