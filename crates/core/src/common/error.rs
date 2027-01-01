//! Error types for Midge

use std::fmt;
use std::io;

/// Result type for Midge operations
pub type MidgeResult<T> = Result<T, MidgeError>;

/// Main error type for Midge
#[derive(Debug)]
pub enum MidgeError {
    /// IO error
    Io(std::io::Error),

    /// Key not found
    NotFound,

    /// Invalid argument
    InvalidArgument(String),

    /// Corruption detected
    Corruption(String),

    /// Operation not supported
    NotSupported(String),

    /// Internal error (should not happen)
    Internal(String),

    /// Invalid path
    InvalidPath,

    /// Operation could not complete because the underlying storage is full.
    NoSpace(String),

    /// Recovery failed and the engine refused to continue in strict mode.
    RecoveryFailed(String),

    /// On-disk data or configuration is incompatible with this build.
    CompatibilityError(String),

    /// Write stall - memtable full or compaction lagging behind
    /// Application must apply backpressure
    WriteStall(WriteStall),

    /// Memory mode violation - attempted disk I/O in memory-only mode
    MemoryModeViolation(String),

    /// This writer may not proceed. Another writer may have taken over, or an
    /// earlier result is unknown; the message says which.
    Fenced(String),

    /// A different writer currently owns the requested storage lease.
    LeaseHeld(String),

    /// The lease backend could not be reached or could not complete acquisition.
    LeaseUnavailable(String),

    /// Persisted lease state could not be interpreted (malformed or ambiguous).
    LeaseIndeterminate(String),

    /// The lease's fencing epoch counter cannot advance any further.
    LeaseEpochExhausted,

    /// Transaction write conflict detected under strict conflict policy
    WriteConflict(String),

    /// A cooperative operation was cancelled before it could publish a result.
    Aborted(String),

    /// The operation cannot proceed while an owned resource is still active.
    /// An engine also answers this while it shuts down.
    Busy(String),

    /// The engine has stopped, normally by a completed shutdown. Nothing was
    /// done, and no later call on this engine or its handles can succeed.
    /// Open the database again instead of retrying.
    Closed(String),

    /// The operation did not complete before its caller-provided deadline.
    Timeout(String),

    /// The write or column-family change may be committed even though
    /// acknowledgement failed. Do not retry blindly; reconcile its outcome.
    /// A commit still pending when the runtime event loop panics or exits
    /// reports this, because its WAL record may already be durable.
    OutcomeUnknown(String),

    /// A bounded resource pool cannot admit more work.
    ResourceLimit(ResourceLimit),

    /// A safe column-family drop was refused because committed data still
    /// sits in the active memtable.
    ///
    /// This is the only failure that licenses discarding that data. Every
    /// other definite rejection, [`MidgeError::Busy`] included, means the
    /// drop did not happen and must be retried, never escalated to the
    /// destructive variant. [`MidgeError::OutcomeUnknown`] requires
    /// reconciliation before retrying.
    UnflushedDataPresent { cf_id: u32, bytes: usize },
}

impl fmt::Display for MidgeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MidgeError::Io(e) => write!(f, "IO error: {e}"),
            MidgeError::NotFound => write!(f, "Not found"),
            MidgeError::InvalidArgument(msg) => write!(f, "Invalid argument: {msg}"),
            MidgeError::Corruption(msg) => write!(f, "Corruption: {msg}"),
            MidgeError::NotSupported(msg) => write!(f, "Not supported: {msg}"),
            MidgeError::Internal(msg) => write!(f, "Internal error: {msg}"),
            MidgeError::InvalidPath => write!(f, "Invalid path"),
            MidgeError::NoSpace(msg) => write!(f, "No space left on device: {msg}"),
            MidgeError::RecoveryFailed(msg) => write!(f, "Recovery failed: {msg}"),
            MidgeError::CompatibilityError(msg) => write!(f, "Compatibility error: {msg}"),
            MidgeError::WriteStall(msg) => write!(f, "Write stall: {msg}"),
            MidgeError::MemoryModeViolation(msg) => write!(f, "Memory mode violation: {msg}"),
            MidgeError::Fenced(msg) => write!(f, "Fenced: {msg}"),
            MidgeError::LeaseHeld(msg) => write!(f, "Writer lease held: {msg}"),
            MidgeError::LeaseUnavailable(msg) => write!(f, "Writer lease unavailable: {msg}"),
            MidgeError::LeaseIndeterminate(msg) => {
                write!(f, "Writer lease state is indeterminate: {msg}")
            }
            MidgeError::LeaseEpochExhausted => {
                write!(f, "Writer lease fencing epoch is exhausted")
            }
            MidgeError::WriteConflict(msg) => write!(f, "Write conflict: {msg}"),
            MidgeError::Aborted(msg) => write!(f, "Aborted: {msg}"),
            MidgeError::Busy(msg) => write!(f, "Busy: {msg}"),
            MidgeError::Closed(msg) => write!(f, "Closed: {msg}"),
            MidgeError::Timeout(msg) => write!(f, "Timeout: {msg}"),
            MidgeError::OutcomeUnknown(msg) => write!(f, "Write outcome unknown: {msg}"),
            MidgeError::ResourceLimit(msg) => write!(f, "Resource limit: {msg}"),
            MidgeError::UnflushedDataPresent { cf_id, bytes } => write!(
                f,
                "Unflushed committed data: column family {cf_id} holds {bytes} byte(s) in its active memtable"
            ),
        }
    }
}

impl std::error::Error for MidgeError {}

/// Why a write was stalled. Ask [`WriteStallReason::can_clear`] whether
/// waiting and trying again can help.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum WriteStallReason {
    /// The column family has no free L0 slot until compaction frees one.
    L0Slots,
    /// Memtable memory is full until a flush or a reader releases some.
    MemtableMemory,
    /// Pending compaction bytes reached the configured hard limit.
    CompactionDebt,
    /// Earlier cloud WAL segments still have to be uploaded.
    CloudWal,
    /// The local disk budget of a cloud database is full until uploads,
    /// flushes or compaction free space.
    LocalDisk,
    /// A bounded request, admission or validation queue is full.
    QueueFull,
    /// The runtime is shutting down and admits no more work.
    ShuttingDown,
    /// Work in progress has to finish before this request can run.
    Deferred,
}

impl WriteStallReason {
    /// Whether the same engine can admit the same request later. Every reason
    /// passes except [`Self::ShuttingDown`]: this engine will not, and the
    /// database has to be opened again.
    #[must_use]
    pub fn can_clear(self) -> bool {
        match self {
            Self::L0Slots
            | Self::MemtableMemory
            | Self::CompactionDebt
            | Self::CloudWal
            | Self::LocalDisk
            | Self::QueueFull
            | Self::Deferred => true,
            Self::ShuttingDown => false,
        }
    }
}

/// Why a bounded resource refused a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ResourceLimitReason {
    /// The transaction is larger than one commit may be. Split it.
    TransactionTooLarge {
        /// Bytes the transaction needs.
        bytes: usize,
        /// Bytes one transaction may use.
        limit: usize,
    },
    /// A read or scan found no read memory while other work held it.
    ReadMemory,
    /// A memory pool is held by other work.
    Memory,
    /// The request alone is larger than the configured capacity allows.
    OverCapacity,
    /// An identifier, sequence or address space is used up.
    Exhausted,
    /// Any other limit. No commit, read or scan returns it.
    Other,
}

impl ResourceLimitReason {
    /// Whether the same request can succeed later without any change. Only
    /// memory held by other work ([`Self::ReadMemory`] and [`Self::Memory`])
    /// passes.
    #[must_use]
    pub fn can_clear(self) -> bool {
        match self {
            Self::ReadMemory | Self::Memory => true,
            Self::TransactionTooLarge { .. }
            | Self::OverCapacity
            | Self::Exhausted
            | Self::Other => false,
        }
    }
}

/// A refused write, with the reason it was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteStall {
    reason: WriteStallReason,
    family: Option<u32>,
    message: String,
}

impl WriteStall {
    /// A stall that names no column family.
    #[must_use]
    pub fn new(reason: WriteStallReason, message: String) -> Self {
        Self {
            reason,
            family: None,
            message,
        }
    }

    /// Name the column family that is stalled.
    #[must_use]
    pub fn with_family(mut self, family: u32) -> Self {
        self.family = Some(family);
        self
    }

    #[must_use]
    pub fn reason(&self) -> WriteStallReason {
        self.reason
    }

    /// The stalled column family, when one family caused the stall.
    #[must_use]
    pub fn family(&self) -> Option<u32> {
        self.family
    }

    /// The text for people. Decide with [`Self::reason`], not with this.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for WriteStall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

/// The reservations that stood in the way of a refused one.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolContention {
    pub pool_id: u64,
    pub required_release: usize,
}

/// A refusal by a bounded resource, with the reason for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceLimit {
    reason: ResourceLimitReason,
    family: Option<u32>,
    message: String,
    contention: Option<PoolContention>,
    indivisible: bool,
}

impl ResourceLimit {
    /// A limit that names no column family.
    #[must_use]
    pub fn new(reason: ResourceLimitReason, message: String) -> Self {
        Self {
            reason,
            family: None,
            message,
            contention: None,
            indivisible: false,
        }
    }

    /// Name the column family the request was for.
    #[must_use]
    pub fn with_family(mut self, family: u32) -> Self {
        self.family = Some(family);
        self
    }

    /// Give the same refusal another reason.
    #[must_use]
    pub fn with_reason(mut self, reason: ResourceLimitReason) -> Self {
        self.reason = reason;
        self
    }

    /// Put `context` before the message and keep everything else.
    #[must_use]
    pub fn with_context(mut self, context: impl fmt::Display) -> Self {
        self.message = format!("{context}: {}", self.message);
        self
    }

    #[doc(hidden)]
    #[must_use]
    pub fn with_contention(mut self, contention: PoolContention) -> Self {
        self.contention = Some(contention);
        self
    }

    /// Mark a refusal of one request that can never be split, for the
    /// internal callers that then shrink or abandon that request.
    #[doc(hidden)]
    #[must_use]
    pub fn as_indivisible(mut self) -> Self {
        self.indivisible = true;
        self
    }

    #[doc(hidden)]
    #[must_use]
    pub fn is_indivisible(&self) -> bool {
        self.indivisible
    }

    #[must_use]
    pub fn reason(&self) -> ResourceLimitReason {
        self.reason
    }

    /// The column family of the refused request, when it is known.
    #[must_use]
    pub fn family(&self) -> Option<u32> {
        self.family
    }

    /// The text for people. Decide with [`Self::reason`], not with this.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    #[doc(hidden)]
    #[must_use]
    pub fn contention(&self) -> Option<PoolContention> {
        self.contention
    }
}

impl fmt::Display for ResourceLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl From<WriteStall> for MidgeError {
    fn from(stall: WriteStall) -> Self {
        Self::WriteStall(stall)
    }
}

impl From<ResourceLimit> for MidgeError {
    fn from(limit: ResourceLimit) -> Self {
        Self::ResourceLimit(limit)
    }
}

/// How a failure should be acted on, as opposed to what produced it.
///
/// This is the single classification authority. Callers must ask the error
/// rather than re-deriving policy with `matches!`, so that adding a
/// `MidgeError` variant is a compile error here instead of a silent
/// misclassification at ~37 call sites.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Severity {
    /// The caller asked for something invalid. Retrying is pointless.
    Caller,
    /// An environmental failure that may succeed on a later attempt.
    Transient,
    /// A bounded resource is temporarily full. Retry after release, and do
    /// not report as a defect.
    Backpressure,
    /// A write may have committed, so its caller must reconcile before retrying.
    OutcomeUnknown,
    /// This writer no longer holds, or never held, durable authority.
    Fenced,
    /// An engine invariant was violated. Durable data may still be intact, so
    /// this is a defect to report rather than a reason to stop accepting writes.
    Defect,
    /// Durable state cannot be trusted. The engine must stop, not retry.
    Fatal,
}

impl MidgeError {
    /// A [`MidgeError::WriteStall`] that names no column family.
    #[must_use]
    pub fn write_stall(reason: WriteStallReason, message: String) -> Self {
        Self::WriteStall(WriteStall::new(reason, message))
    }

    /// A [`MidgeError::ResourceLimit`] that names no column family.
    #[must_use]
    pub fn resource_limit(reason: ResourceLimitReason, message: String) -> Self {
        Self::ResourceLimit(ResourceLimit::new(reason, message))
    }

    /// Whether a commit that failed with this error left nothing that can
    /// apply later, now or after a reopen. Then it is safe to commit the same
    /// changes again; ask the reason whether that can succeed.
    ///
    /// `false` means only that this is not proven. It is `false` for
    /// [`Self::OutcomeUnknown`] and for every failure that can come from
    /// storage, such as [`Self::Io`], [`Self::Timeout`], [`Self::Internal`] or
    /// [`Self::Corruption`]. The answer speaks about commits: a column-family
    /// change that fails has its own contract.
    ///
    /// Exhaustive by construction: a new variant has to be decided here.
    #[must_use]
    pub fn is_definite_refusal(&self) -> bool {
        match self {
            // Every commit path raises these before the WAL append, or turns
            // them into `OutcomeUnknown` once the append has begun. See
            // `classify_commit_error` and `refuse_unqueued_commit`.
            Self::WriteStall(_)
            | Self::ResourceLimit(_)
            | Self::WriteConflict(_)
            | Self::Busy(_)
            | Self::Closed(_) => true,

            Self::Io(_)
            | Self::NotFound
            | Self::InvalidArgument(_)
            | Self::Corruption(_)
            | Self::NotSupported(_)
            | Self::Internal(_)
            | Self::InvalidPath
            | Self::NoSpace(_)
            | Self::RecoveryFailed(_)
            | Self::CompatibilityError(_)
            | Self::MemoryModeViolation(_)
            | Self::Fenced(_)
            | Self::LeaseHeld(_)
            | Self::LeaseUnavailable(_)
            | Self::LeaseIndeterminate(_)
            | Self::LeaseEpochExhausted
            | Self::Aborted(_)
            | Self::Timeout(_)
            | Self::OutcomeUnknown(_)
            | Self::UnflushedDataPresent { .. } => false,
        }
    }

    /// A low-cardinality name for this failure's variant, for the
    /// `error.type` span attribute. It never includes the message, which can
    /// name keys, paths or provider details.
    ///
    /// Exhaustive by construction: a new variant will not compile until it is
    /// named here.
    #[must_use]
    pub fn error_type(&self) -> &'static str {
        match self {
            Self::Io(_) => "io",
            Self::NotFound => "not_found",
            Self::InvalidArgument(_) => "invalid_argument",
            Self::Corruption(_) => "corruption",
            Self::NotSupported(_) => "not_supported",
            Self::Internal(_) => "internal",
            Self::InvalidPath => "invalid_path",
            Self::NoSpace(_) => "no_space",
            Self::RecoveryFailed(_) => "recovery_failed",
            Self::CompatibilityError(_) => "compatibility",
            Self::WriteStall(_) => "write_stall",
            Self::MemoryModeViolation(_) => "memory_mode_violation",
            Self::Fenced(_) => "fenced",
            Self::LeaseHeld(_) => "lease_held",
            Self::LeaseUnavailable(_) => "lease_unavailable",
            Self::LeaseIndeterminate(_) => "lease_indeterminate",
            Self::LeaseEpochExhausted => "lease_epoch_exhausted",
            Self::WriteConflict(_) => "write_conflict",
            Self::Aborted(_) => "aborted",
            Self::Busy(_) => "busy",
            Self::Closed(_) => "closed",
            Self::Timeout(_) => "timeout",
            Self::OutcomeUnknown(_) => "outcome_unknown",
            Self::ResourceLimit(_) => "resource_limit",
            Self::UnflushedDataPresent { .. } => "unflushed_data_present",
        }
    }

    /// Whether salvage may drop data because of this error. Only proven
    /// corruption qualifies: a transient I/O error, timeout or provider
    /// failure says nothing about the bytes, so dropping them would destroy
    /// acknowledged records.
    #[must_use]
    pub fn is_salvageable(&self) -> bool {
        matches!(self, Self::Corruption(_))
    }

    /// Classify this failure for retry, backpressure, fencing, or halt.
    ///
    /// Exhaustive by construction: a new variant will not compile until it
    /// is classified here.
    #[must_use]
    pub fn severity(&self) -> Severity {
        match self {
            Self::NotFound
            | Self::InvalidArgument(_)
            | Self::NotSupported(_)
            | Self::InvalidPath
            | Self::MemoryModeViolation(_)
            | Self::WriteConflict(_)
            | Self::Closed(_)
            | Self::UnflushedDataPresent { .. } => Severity::Caller,

            Self::Io(_) | Self::LeaseHeld(_) | Self::LeaseUnavailable(_) | Self::Aborted(_) => {
                Severity::Transient
            }

            Self::NoSpace(_) | Self::WriteStall(_) | Self::Busy(_) | Self::Timeout(_) => {
                Severity::Backpressure
            }

            Self::OutcomeUnknown(_) => Severity::OutcomeUnknown,

            Self::Fenced(_) | Self::LeaseEpochExhausted | Self::LeaseIndeterminate(_) => {
                Severity::Fenced
            }

            // ResourceLimit also represents exhausted identity spaces,
            // address-space overflow, and invalid configured capacities. It
            // therefore cannot be globally classified as retryable pressure.
            // Temporary contention is tracked internally by ResourceBudget.
            Self::Internal(_) | Self::ResourceLimit(_) => Severity::Defect,

            Self::Corruption(_) | Self::RecoveryFailed(_) | Self::CompatibilityError(_) => {
                Severity::Fatal
            }
        }
    }

    /// Whether this failure licenses discarding committed, unflushed data.
    ///
    /// Only [`MidgeError::UnflushedDataPresent`] does. A caller that has just
    /// been refused a safe column-family drop must ask this rather than
    /// reading [`MidgeError::Busy`] as permission: `Busy` is also produced by
    /// in-flight publication work, a remote DDL CAS conflict, an active
    /// storage-verification barrier, and a running shutdown, none of which
    /// mean there is data to discard. The correct response is to retry the
    /// safe drop, until [`MidgeError::Closed`] says that the engine stopped.
    #[must_use]
    pub fn licenses_unflushed_discard(&self) -> bool {
        matches!(self, Self::UnflushedDataPresent { .. })
    }
}

impl MidgeError {
    /// Reconstruct this error for terminal-state replay without erasing its
    /// public variant or message.
    #[must_use]
    pub fn replay(&self) -> Self {
        match self {
            Self::Io(error) => Self::Io(error.raw_os_error().map_or_else(
                || io::Error::new(error.kind(), error.to_string()),
                io::Error::from_raw_os_error,
            )),
            Self::NotFound => Self::NotFound,
            Self::InvalidArgument(message) => Self::InvalidArgument(message.clone()),
            Self::Corruption(message) => Self::Corruption(message.clone()),
            Self::NotSupported(message) => Self::NotSupported(message.clone()),
            Self::Internal(message) => Self::Internal(message.clone()),
            Self::InvalidPath => Self::InvalidPath,
            Self::NoSpace(message) => Self::NoSpace(message.clone()),
            Self::RecoveryFailed(message) => Self::RecoveryFailed(message.clone()),
            Self::CompatibilityError(message) => Self::CompatibilityError(message.clone()),
            Self::WriteStall(stall) => Self::WriteStall(stall.clone()),
            Self::MemoryModeViolation(message) => Self::MemoryModeViolation(message.clone()),
            Self::Fenced(message) => Self::Fenced(message.clone()),
            Self::LeaseHeld(message) => Self::LeaseHeld(message.clone()),
            Self::LeaseUnavailable(message) => Self::LeaseUnavailable(message.clone()),
            Self::LeaseIndeterminate(message) => Self::LeaseIndeterminate(message.clone()),
            Self::LeaseEpochExhausted => Self::LeaseEpochExhausted,
            Self::WriteConflict(message) => Self::WriteConflict(message.clone()),
            Self::Aborted(message) => Self::Aborted(message.clone()),
            Self::Busy(message) => Self::Busy(message.clone()),
            Self::Closed(message) => Self::Closed(message.clone()),
            Self::Timeout(message) => Self::Timeout(message.clone()),
            Self::OutcomeUnknown(message) => Self::OutcomeUnknown(message.clone()),
            Self::ResourceLimit(limit) => Self::ResourceLimit(limit.clone()),
            Self::UnflushedDataPresent { cf_id, bytes } => Self::UnflushedDataPresent {
                cf_id: *cf_id,
                bytes: *bytes,
            },
        }
    }
}

/// Preserve a definite rejection only with proof that this transaction left
/// no effects. All other commit failures may still become visible on replay.
#[must_use]
pub fn classify_commit_error(error: MidgeError, unchanged: bool) -> MidgeError {
    if unchanged || matches!(error, MidgeError::OutcomeUnknown(_)) {
        error
    } else {
        MidgeError::OutcomeUnknown(format!(
            "transaction may have been logged or applied and may become visible on \
             recovery; reconcile before retrying: {error}"
        ))
    }
}

/// The error of a commit that was refused before anything was queued for the
/// WAL. `Timeout` says that the write may be in the WAL, which stops the writer
/// for good. Here it only means that the commit had to wait too long, so the
/// caller can try again.
#[must_use]
pub fn refuse_unqueued_commit(error: MidgeError) -> MidgeError {
    match error {
        MidgeError::Timeout(message) => {
            MidgeError::Busy(format!("nothing was written; try again: {message}"))
        }
        other => other,
    }
}

/// Whether an OS error means the device or quota is full. std maps ENOSPC,
/// EDQUOT and the Windows disk-full codes to these kinds, so no raw code (whose
/// meaning differs by platform) or message text is needed.
#[must_use]
pub fn is_no_space(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
    )
}

impl From<io::Error> for MidgeError {
    fn from(err: io::Error) -> Self {
        // A filesystem error carried through `std::io` keeps its own class.
        type Payload = dyn std::error::Error + Send + Sync;
        if err.get_ref().is_some_and(Payload::is::<crate::io::FsError>) {
            if let Some(Ok(error)) = err
                .into_inner()
                .map(Payload::downcast::<crate::io::FsError>)
            {
                return error.into_midge();
            }
            return MidgeError::Internal("filesystem error payload changed type".into());
        }
        if is_no_space(err.kind()) {
            MidgeError::NoSpace(err.to_string())
        } else {
            MidgeError::Io(err)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{MidgeError, ResourceLimit, ResourceLimitReason, Severity, WriteStallReason};

    #[test]
    fn should_classify_quota_exceeded_as_no_space_when_converting_io_error() {
        // Arrange
        let error = std::io::Error::from(std::io::ErrorKind::QuotaExceeded);

        // Act
        let converted = MidgeError::from(error);

        // Assert
        assert!(matches!(converted, MidgeError::NoSpace(_)), "{converted:?}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn should_not_classify_host_down_as_no_space_when_linux_raw_os_error_is_112() {
        // Arrange: errno 112 is EHOSTDOWN on Linux, not a full disk.
        let error = std::io::Error::from_raw_os_error(112);

        // Act
        let converted = MidgeError::from(error);

        // Assert
        assert!(matches!(converted, MidgeError::Io(_)), "{converted:?}");
    }

    #[test]
    fn should_name_only_the_given_reason_when_a_fenced_error_is_printed() {
        // Arrange: this writer is current; an unfinished change refuses it.
        let error = MidgeError::Fenced("DDL authority is ambiguous".into());

        // Act
        let printed = error.to_string();

        // Assert
        assert_eq!(printed, "Fenced: DDL authority is ambiguous");
    }

    #[test]
    fn should_license_unflushed_discard_only_when_active_memtable_holds_committed_data() {
        // Arrange: every failure a safe column-family drop can return. Only
        // the active-memtable refusal may be read as permission to discard
        // committed data; the rest clear on their own and must be retried.
        let licence = MidgeError::UnflushedDataPresent {
            cf_id: 7,
            bytes: 128,
        };
        let non_licences = [
            MidgeError::Busy("column family 7 still has flush publication work in flight".into()),
            MidgeError::Busy("remote CAS conflict for 'ddl/registry'".into()),
            MidgeError::Busy("storage verification barrier is active".into()),
            MidgeError::Busy("runtime is shutting down".into()),
            MidgeError::Aborted("deferred drop".into()),
            MidgeError::Timeout("runtime response".into()),
            MidgeError::InvalidArgument("column family 7 not found".into()),
            MidgeError::NotFound,
        ];

        // Act
        let licence_allows_discard = licence.licenses_unflushed_discard();
        let non_licence_discard_permissions = non_licences
            .iter()
            .map(MidgeError::licenses_unflushed_discard)
            .collect::<Vec<_>>();

        // The licence must survive replay across the runtime boundary, or a
        // caller that only sees the replayed error loses the distinction.
        let replayed = licence.replay();
        let replayed_allows_discard = replayed.licenses_unflushed_discard();

        // Assert
        assert!(
            licence_allows_discard,
            "the active-memtable refusal is the discard licence"
        );
        for (error, allows_discard) in non_licences.iter().zip(non_licence_discard_permissions) {
            assert!(
                !allows_discard,
                "{error} must not be read as permission to discard committed data"
            );
        }
        assert!(replayed_allows_discard);
        assert!(matches!(
            replayed,
            MidgeError::UnflushedDataPresent {
                cf_id: 7,
                bytes: 128
            }
        ));
        assert_eq!(licence.severity(), Severity::Caller);
    }

    #[test]
    fn should_classify_as_backpressure_when_error_is_transient_admission_pressure() {
        // Arrange: the pool-pressure family the runtime must retry rather than
        // surface as a defect.
        let errors = [
            MidgeError::Busy("publication turn".into()),
            MidgeError::write_stall(WriteStallReason::MemtableMemory, "memtable full".into()),
        ];

        // Act
        for error in errors {
            let severity = error.severity();

            // Assert
            assert_eq!(
                severity,
                Severity::Backpressure,
                "{error} must classify as backpressure"
            );
        }
    }

    #[test]
    fn should_not_classify_as_retryable_when_the_engine_has_stopped() {
        // Arrange
        let error = MidgeError::Closed("the engine has shut down".into());

        // Act
        let severity = error.severity();
        let replayed = error.replay();

        // Assert
        assert_eq!(severity, Severity::Caller);
        assert!(!error.licenses_unflushed_discard());
        assert_eq!(error.error_type(), "closed");
        assert!(matches!(
            replayed,
            MidgeError::Closed(message) if message == "the engine has shut down"
        ));
    }

    #[test]
    fn should_classify_as_fatal_when_error_indicates_unrecoverable_data_loss() {
        // Arrange
        let errors = [
            MidgeError::Corruption("bad crc".into()),
            MidgeError::RecoveryFailed("torn manifest".into()),
        ];

        // Act
        let severities = errors.map(|error| error.severity());

        // Assert
        assert_eq!(severities, [Severity::Fatal, Severity::Fatal]);
    }

    #[test]
    fn should_preserve_unknown_write_outcome_when_replaying_error() {
        // Arrange
        let error = MidgeError::OutcomeUnknown("sync may have committed".into());

        // Act
        let severity = error.severity();
        let replayed = error.replay();

        // Assert
        assert_eq!(severity, Severity::OutcomeUnknown);
        assert!(matches!(
            replayed,
            MidgeError::OutcomeUnknown(message) if message == "sync may have committed"
        ));
    }

    #[test]
    fn should_classify_as_fenced_when_writer_lost_authority() {
        // Arrange
        let error = MidgeError::Fenced("stale epoch".into());

        // Act
        let severity = error.severity();

        // Assert
        assert_eq!(severity, Severity::Fenced);
    }

    #[test]
    fn should_classify_resource_limit_as_non_retryable_when_limit_may_be_permanent() {
        // Arrange
        let error = MidgeError::resource_limit(
            ResourceLimitReason::Exhausted,
            "identity space exhausted".into(),
        );

        // Act
        let severity = error.severity();

        // Assert
        assert_eq!(severity, Severity::Defect);
    }

    #[test]
    fn should_keep_a_write_stall_whole_when_it_is_replayed() {
        // Arrange
        let stall =
            super::WriteStall::new(WriteStallReason::L0Slots, "no slot".into()).with_family(3);
        let error = MidgeError::from(stall.clone());

        // Act
        let replayed = error.replay();

        // Assert
        assert_eq!(replayed.to_string(), "Write stall: no slot");
        assert!(matches!(replayed, MidgeError::WriteStall(kept) if kept == stall));
    }

    #[test]
    fn should_keep_a_resource_limit_whole_when_context_is_added() {
        // Arrange
        let limit =
            ResourceLimit::new(ResourceLimitReason::Memory, "pool is full".into()).with_family(2);

        // Act
        let error = MidgeError::from(limit.with_context("flush"));

        // Assert
        assert_eq!(error.to_string(), "Resource limit: flush: pool is full");
        assert!(matches!(error, MidgeError::ResourceLimit(kept)
            if kept.reason() == ResourceLimitReason::Memory && kept.family() == Some(2)));
    }

    #[test]
    fn should_report_a_definite_refusal_only_when_nothing_can_apply_later() {
        // Arrange
        let refused = [
            MidgeError::write_stall(WriteStallReason::QueueFull, "full".into()),
            MidgeError::resource_limit(ResourceLimitReason::Memory, "full".into()),
            MidgeError::WriteConflict("newer write".into()),
            MidgeError::Busy("nothing was written".into()),
            MidgeError::Closed("stopped".into()),
        ];
        let unproven = [
            MidgeError::Timeout("late".into()),
            MidgeError::OutcomeUnknown("lost".into()),
            MidgeError::Io(std::io::Error::other("io")),
            MidgeError::Internal("bug".into()),
            MidgeError::Corruption("crc".into()),
            MidgeError::Fenced("stale".into()),
            MidgeError::NoSpace("disk".into()),
            MidgeError::RecoveryFailed("torn".into()),
        ];

        // Act
        let refused_answers = refused.each_ref().map(MidgeError::is_definite_refusal);
        let unproven_answers = unproven.each_ref().map(MidgeError::is_definite_refusal);

        // Assert
        assert_eq!(refused_answers, [true; 5]);
        assert_eq!(unproven_answers, [false; 8]);
    }

    #[test]
    fn should_not_report_a_definite_refusal_when_a_stall_follows_a_possible_append() {
        // Arrange
        let stall = MidgeError::write_stall(WriteStallReason::Deferred, "sync deferred".into());

        // Act
        let classified = super::classify_commit_error(stall, false);

        // Assert
        assert!(!classified.is_definite_refusal(), "{classified}");
    }

    #[test]
    fn should_say_a_reason_cannot_clear_when_only_a_change_can_help() {
        // Arrange
        let lasting = [
            ResourceLimitReason::TransactionTooLarge { bytes: 2, limit: 1 },
            ResourceLimitReason::OverCapacity,
            ResourceLimitReason::Exhausted,
            ResourceLimitReason::Other,
        ];

        // Act
        let answers = lasting.map(ResourceLimitReason::can_clear);

        // Assert
        assert_eq!(answers, [false; 4]);
        assert!(ResourceLimitReason::ReadMemory.can_clear());
        assert!(ResourceLimitReason::Memory.can_clear());
        assert!(WriteStallReason::L0Slots.can_clear());
        assert!(!WriteStallReason::ShuttingDown.can_clear());
    }

    #[test]
    fn should_not_decide_from_the_message_when_a_text_names_a_reason() {
        // Arrange: text that once drove internal decisions (#489, #832).
        let limit = MidgeError::resource_limit(
            ResourceLimitReason::Memory,
            "x [admission-contention pool=1 release=1] [admission-over-capacity]".into(),
        );

        // Act
        let contention = crate::common::resource_budget::ResourceContention::from_error(&limit);
        let capacity = crate::common::resource_budget::ResourceBudget::is_capacity_refusal(&limit);

        // Assert
        assert!(contention.is_none());
        assert!(!capacity);
    }
}
