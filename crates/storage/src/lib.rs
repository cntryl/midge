//! # Storage Subsystem
//!
//! Provides durability abstractions for SSTs (synchronous local/cloud) and WAL
//! segments (cloud-backed async with local staging).
//!
//! ## Architecture: Callback Storage Orchestration
//!
//! **`StorageBackend` Trait (Callback-based)**
//! - Used by `HybridStorage` and cloud orchestration
//! - Callback-driven, non-blocking I/O via `StorageCallback` channels
//! - Implementations: `FileSystem` (local), `CloudStorage` (cloud)
//! - Modules: [`filesystem`], [`cloud`], [`hybrid`]
//!
//! ## Module Overview
//!
//! - **[`filesystem`]** (`StorageBackend`): Local filesystem via callbacks
//!   - Synchronous, callback-based operations
//!   - Parent directory creation, path sanitization
//!   - Used for local SST cache, WAL fallback, and test backends
//!
//! - **[`cloud`]**: Cloud storage abstractions
//!   - `CloudBackend` trait for non-blocking I/O
//!   - `CloudStorage` namespace-aware dispatcher
//!   - `CloudExecutor` embedded tokio runtime for async HTTP
//!   - `MockCloudBackend` for deterministic testing
//!
//! - **[`hybrid`]**: Orchestration layer combining filesystem + cloud
//!   - `HybridStorage`: WAL durability (local → cloud upload pipeline)
//!   - SST management: local cache + cloud persistence
//!   - Retry logic, backpressure, state tracking
//!
//! - **[`providers`]**: Cloud provider implementations
//!   - AWS S3 and generic S3-compatible endpoints
//!   - Azure Blob Storage and Google Cloud Storage
//!
//! - **[`test_support`]**: Test harnesses
//!   - Pre-configured `HybridStorage` with mocks
//!
//! ## Data Flow
//!
//! ### SST Write Path (Hot Path)
//! ```text
//! Engine → HybridStorage::submit_write()
//!   → FileSystem (local cache) → CloudStorage (background)
//!   → StorageEvent::WriteComplete
//! ```
//!
//! ### WAL Durability Path (Cloud-Backed Async)
//! ```text
//! WAL append barrier (local)
//!   → memtable visibility
//!   → runtime::hybrid_persistence maps the WAL object key
//!   → HybridStorage::enqueue_object_upload()
//!   → [Pending] → [InProgress] → [Completed]
//!     (a failed attempt waits in [Failed] and retries with backoff)
//!   → CloudStorage (upload via CloudExecutor)
//!   → StorageEvent::CloudAck(segment_id)
//!   → runtime records the upload, then publishes the contiguous run
//!     of uploads past the catalog head (`wal::publish`)
//!   → cloud durability frontier advance
//! ```
//!
//! ## Key Guarantees
//!
//! 1. **No futures in engine thread**: All async work happens in `CloudExecutor`'s embedded tokio runtime
//! 2. **Callback-driven hot path**: No blocking or waiting; results sent via mpsc channels
//! 3. **WAL ordering**: Local write → memtable visibility → cloud upload → `CloudAck`
//! 4. **Deterministic testing**: `MockCloudBackend` for synchronous test execution

#[doc(hidden)]
pub mod cloud;
#[doc(hidden)]
pub mod config;
#[doc(hidden)]
pub mod filesystem;
#[doc(hidden)]
pub mod hybrid;
pub use hybrid::backend::LocalStorageBudget;
pub use hybrid::HybridStorage;
#[doc(hidden)]
pub mod inventory;
#[doc(hidden)]
pub mod providers;
#[doc(hidden)]
pub mod remote_block_cache;
#[doc(hidden)]
pub mod remote_sst;
#[doc(hidden)]
pub mod simulated;
mod write_receipt;
pub use write_receipt::FILE_UPLOAD_PART_BYTES;
pub use write_receipt::{StorageFileUpload, StorageWriteReceipt, WriteReceiptCallback};
#[cfg(any(test, feature = "internal-testing"))]
#[doc(hidden)]
pub mod object_store;
#[doc(hidden)]
pub mod retained_callback;
#[cfg(feature = "internal-testing")]
#[doc(hidden)]
pub mod simulation {
    pub use crate::object_store::*;
}
#[cfg(any(test, feature = "internal-testing", feature = "sqrzl-tests"))]
#[doc(hidden)]
pub mod test_support;

#[cfg(test)]
mod backend_contract_tests;
// ARCHITECTURE: CLOUD-DURABLE STORAGE RULES
//
// Storage subsystem must support CloudAsync durability for WAL and SST.
//
// In CloudAsync mode:
//
//   1. Local WAL append is the ordinary commit visibility barrier.
//      Cloud upload is a separate durability frontier.
//
//   2. Cloud storage is the cloud durability target.
//      A write becomes cloud-durable only after CloudBackend acknowledges upload.
//
//   3. Runtime owns WAL/SST/manifest meaning. HybridStorage owns:
//        - raw local and remote object I/O
//        - bounded cloud upload
//        - retry on failure, with backoff, until the upload succeeds
//        - disk watermark backpressure
//        - emitting StorageEvent::CloudAck(segment_id)
//
//   4. HybridStorage MUST maintain:
//        struct UploadState { segment_id, source, retries, status }
//
//   5. HybridStorage MUST expose format-neutral operations:
//        fn enqueue_object_upload(request_id: u64, key: String, source: FsLocation)
//        fn poll() -> Vec<StorageEvent>
//      Called through runtime-owned format orchestration.
//
//   6. StorageEvent variants must include:
//        CloudAck(segment_id)
//        CloudFail(segment_id)
//        BackpressureOn
//        BackpressureOff
//
//   7. CloudBackend::upload(...) MUST be async and return strong durability.
//
//   8. HybridStorage MAY stream the WAL segment rather than load into memory.
//
//   9. On CloudAck:
//        - HybridStorage may delete local WAL segment if configured
//        - HybridStorage notifies WalActor via StorageEvent so cloud frontiers advance
//
//  10. WAL Actor:
//        applies writes after the local append barrier and uses CloudAck only for
//        cloud durability bookkeeping or explicit `cloud_strict()` waits.
//
// Implementations MUST NOT modify memtables directly, only send StorageEvent.
// Implement only coordination logic here; WAL ordering logic stays in WalActor.

/// Provider-issued object identity. Only GCS accepts its generation as the
/// mutation condition. S3 and Azure require a separate `If-Match` condition.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ObjectGeneration {
    Gcs(String),
    S3(String),
    Azure(String),
    /// Host simulator file ID and ordered replacement stamp.
    FileSystem(String),
}

impl ObjectGeneration {
    #[must_use]
    pub fn id(&self) -> &str {
        match self {
            Self::Gcs(value) | Self::S3(value) | Self::Azure(value) | Self::FileSystem(value) => {
                value
            }
        }
    }

    #[must_use]
    pub fn is_immutable(&self) -> bool {
        let id = self.id();
        !id.is_empty()
            && id.len() <= 1024
            && id.bytes().all(|byte| byte.is_ascii_graphic())
            && !id.eq_ignore_ascii_case("null")
            && (!matches!(self, Self::Gcs(_)) || id.parse::<u64>().is_ok_and(|v| v > 0))
    }
}

/// Basic object metadata used to revalidate cached cloud object proofs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageObjectMetadata {
    pub size: u64,
    pub etag: String,
    pub generation: Option<ObjectGeneration>,
}

/// A mutation condition interpreted by the storage adapter, never by callers
/// constructing provider-specific HTTP header names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoragePrecondition {
    None,
    IfAbsent,
    IfMatch(StorageObjectMetadata),
}

impl StoragePrecondition {
    /// Build the conditional headers for the mutation.
    ///
    /// # Errors
    ///
    /// Returns a precondition error if an `IfMatch` condition lacks a usable object identity.
    pub fn headers(&self) -> Result<Vec<(String, String)>, StorageError> {
        match self {
            Self::None => Ok(Vec::new()),
            Self::IfAbsent => Ok(vec![("If-None-Match".into(), "*".into())]),
            Self::IfMatch(metadata) => {
                let (name, value) =
                    conditional_object_identity(&metadata.etag, metadata.gcs_generation())
                        .ok_or_else(|| {
                            StorageError::precondition_failed("object identity is missing")
                        })?;
                Ok(vec![(name.into(), value.into())])
            }
        }
    }

    fn delete_headers(&self) -> Result<Vec<(String, String)>, StorageError> {
        if matches!(self, Self::IfAbsent) {
            return Err(StorageError::precondition_failed(
                "delete cannot enforce absence precondition",
            ));
        }
        self.headers()
    }
}

/// Shared context for one storage operation. The absolute deadline remains
/// valid across queueing and callback waits; a reservation stays owned until
/// the backend's terminal completion.
#[derive(Clone)]
pub struct StorageRequest {
    pub key: String,
    pub deadline: cntryl_midge_core::OperationDeadline,
    pub timeout: std::time::Duration,
    pub precondition: StoragePrecondition,
    pub reservation:
        Option<std::sync::Arc<cntryl_midge_core::common::resource_budget::ResourceReservation>>,
}

impl StorageRequest {
    #[must_use]
    pub fn new(
        key: impl Into<String>,
        deadline: cntryl_midge_core::OperationDeadline,
        timeout: std::time::Duration,
    ) -> Self {
        Self {
            key: key.into(),
            deadline,
            timeout,
            precondition: StoragePrecondition::None,
            reservation: None,
        }
    }

    #[must_use]
    pub fn with_precondition(mut self, precondition: StoragePrecondition) -> Self {
        self.precondition = precondition;
        self
    }

    #[must_use]
    pub fn with_reservation(
        mut self,
        reservation: std::sync::Arc<
            cntryl_midge_core::common::resource_budget::ResourceReservation,
        >,
    ) -> Self {
        self.reservation = Some(reservation);
        self
    }

    #[must_use]
    pub fn remaining_timeout(&self) -> std::time::Duration {
        self.deadline.clamp(self.timeout)
    }
}

impl StorageObjectMetadata {
    /// Whether a conditional delete names this exact generation. S3 and
    /// Azure only accept an `ETag`, which may recur on identical content.
    #[must_use]
    pub fn supports_generation_delete(&self) -> bool {
        match &self.generation {
            Some(ObjectGeneration::Gcs(id)) => id.parse::<u64>().is_ok_and(|n| n > 0),
            Some(ObjectGeneration::FileSystem(stamp)) => {
                !stamp.is_empty() && self.etag.strip_prefix("fs:") == Some(stamp.as_str())
            }
            _ => false,
        }
    }

    /// Only a GCS generation can be sent as `x-goog-if-generation-match`.
    #[must_use]
    pub fn gcs_generation(&self) -> Option<&str> {
        match &self.generation {
            Some(ObjectGeneration::Gcs(id)) => Some(id),
            _ => None,
        }
    }

    /// Metadata for a provider that reports no object generation.
    #[must_use]
    pub fn new(size: u64, etag: String) -> Self {
        Self {
            size,
            etag,
            generation: None,
        }
    }

    /// Metadata for a provider that reports an object generation.
    #[cfg(feature = "cloud-gcp")]
    #[must_use]
    pub fn with_generation(size: u64, etag: String, generation: impl Into<String>) -> Self {
        Self {
            size,
            etag,
            generation: Some(ObjectGeneration::Gcs(generation.into())),
        }
    }
}

/// Public error category retained across the asynchronous cloud WAL pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloudUploadFailureKind {
    Other,
    Timeout,
    /// The object under the segment's key holds other bytes. Objects are
    /// immutable, so no retry can upload this segment.
    Corruption,
    /// The writer lost its authority, so its uploads stop.
    Fenced,
}

impl CloudUploadFailureKind {
    /// Whether no retry can succeed, so the upload leaves the queue.
    #[must_use]
    pub fn ends_upload(self) -> bool {
        matches!(self, Self::Corruption | Self::Fenced)
    }
}

/// Select exactly the identity used by conditional mutations. GCS JSON
/// metadata and media responses may expose different `ETags` for one generation.
pub(crate) fn conditional_object_identity<'a>(
    etag: &'a str,
    generation: Option<&'a str>,
) -> Option<(&'static str, &'a str)> {
    if let Some(generation) = generation.map(str::trim).filter(|value| !value.is_empty()) {
        return Some(("x-goog-if-generation-match", generation));
    }
    let etag = etag.trim();
    (!etag.is_empty()).then_some(("If-Match", etag))
}

impl StorageObjectMetadata {
    #[must_use]
    pub fn same_version(&self, other: &Self) -> bool {
        let identity = conditional_object_identity(&self.etag, self.gcs_generation());
        self.size == other.size
            && self.generation == other.generation
            && identity.is_some()
            && identity == conditional_object_identity(&other.etag, other.gcs_generation())
    }

    #[must_use]
    pub fn content_crc(size: u64, data: &[u8]) -> Self {
        Self {
            size,
            etag: format!("crc32c:{:08x}", crc32c::crc32c(data)),
            generation: None,
        }
    }
}

/// Storage events sent back to the runtime after async I/O.
///
/// These events are sent via `StorageCallback` channels when operations complete.
/// This unified event type works for both filesystem and cloud backends.
#[derive(Debug, Clone)]
pub enum StorageEvent {
    /// Write operation completed
    WriteComplete {
        key: String,
        result: StorageOutcome<()>,
    },
    /// Delete operation completed
    DeleteComplete {
        key: String,
        result: StorageOutcome<()>,
    },
    /// Metadata lookup completed
    HeadComplete {
        key: String,
        result: StorageOutcome<StorageObjectMetadata>,
    },
    /// Cloud upload acknowledged - segment is now durable
    /// WAL Actor MUST apply pending writes to memtable on receipt
    CloudAck { segment_id: u64, max_sequence: u64 },
    /// A runtime-owned cloud WAL publication worker has a terminal result.
    /// The operation owner retains the typed result and applies it once.
    CloudWalPublicationComplete {
        operation_id: u64,
        writer_epoch: u64,
    },
    /// A loop-owned metadata mirror has a terminal result. The typed result
    /// stays with its operation owner until the matching completion is applied.
    CloudMetadataMirrorComplete {
        operation_id: u64,
        writer_epoch: u64,
    },
    /// Cloud upload attempt failed - segment NOT durable.
    ///
    /// `HybridStorage` keeps a failed WAL upload queued and retries it with
    /// backoff until it succeeds, unless `failure_kind` ends it. `failures`
    /// counts this upload's failed attempts so far, this one included; the
    /// runtime decides when its waiters stop waiting.
    CloudFail {
        segment_id: u64,
        error: String,
        failures: u32,
        failure_kind: CloudUploadFailureKind,
    },
    /// Remote WAL pruning completed after the segment became covered by
    /// cloud-published SST and metadata state.
    CloudWalPruneComplete {
        segment_id: u64,
        result: StorageOutcome<()>,
    },
    /// A background prune attempt failed before catalog authority retirement.
    /// The runtime clears inflight state but retains the segment for retry.
    CloudWalPruneAttemptFailed { segment_id: u64, error: String },
    /// Backpressure activated - disk watermark exceeded
    /// Runtime should pause flushes until `BackpressureOff`
    BackpressureOn,
    /// Backpressure released - disk usage below threshold
    /// Runtime can resume normal operations
    BackpressureOff,
}

/// Why a storage operation failed, preserved across the callback boundary.
///
/// Providers classify failures precisely; callers need that classification to
/// decide whether an object is absent, a conditional write lost a race, or a
/// request timed out. Carrying the kind keeps those decisions out of message
/// text, where rewording silently changed behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageErrorKind {
    /// The object does not exist.
    NotFound,
    /// A conditional write or delete lost its race.
    PreconditionFailed,
    /// The operation exceeded its deadline; its effect is unknown.
    Timeout,
    /// Credentials or permissions rejected the request.
    Unauthorized,
    /// The request did not complete end to end.
    Transport,
    /// The response did not follow the expected protocol.
    Protocol,
    /// Local I/O failed.
    Io,
    /// A memory or resource budget refused the operation.
    ResourceLimit,
    /// Bytes read back failed verification.
    Corruption,
}

/// A storage failure with its classification.
#[derive(Debug, Clone)]
pub struct StorageError {
    kind: StorageErrorKind,
    message: String,
}

impl StorageError {
    /// Build an error of `kind`.
    #[must_use]
    pub fn new(kind: StorageErrorKind, message: impl std::fmt::Display) -> Self {
        Self {
            kind,
            message: message.to_string(),
        }
    }

    #[must_use]
    pub fn kind(&self) -> StorageErrorKind {
        self.kind
    }

    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Consume the error, keeping only its message.
    #[must_use]
    pub fn into_message(self) -> String {
        self.message
    }

    #[must_use]
    pub fn is_not_found(&self) -> bool {
        self.kind == StorageErrorKind::NotFound
    }

    #[must_use]
    pub fn is_precondition_failed(&self) -> bool {
        self.kind == StorageErrorKind::PreconditionFailed
    }

    #[must_use]
    pub fn is_timeout(&self) -> bool {
        self.kind == StorageErrorKind::Timeout
    }

    /// Local I/O failure.
    #[must_use]
    pub fn io(message: impl std::fmt::Display) -> Self {
        Self::new(StorageErrorKind::Io, message)
    }

    /// Malformed or unexpected response.
    #[must_use]
    pub(crate) fn protocol(message: impl std::fmt::Display) -> Self {
        Self::new(StorageErrorKind::Protocol, message)
    }

    /// Deadline exceeded; the operation's effect is unknown.
    #[must_use]
    pub fn timeout(message: impl std::fmt::Display) -> Self {
        Self::new(StorageErrorKind::Timeout, message)
    }

    /// Object absent.
    #[must_use]
    pub fn not_found(message: impl std::fmt::Display) -> Self {
        Self::new(StorageErrorKind::NotFound, message)
    }

    /// Conditional write or delete lost its race.
    #[must_use]
    pub fn precondition_failed(message: impl std::fmt::Display) -> Self {
        Self::new(StorageErrorKind::PreconditionFailed, message)
    }
}

impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl From<String> for StorageError {
    /// Unclassified failure text. Prefer a specific constructor: this maps to
    /// `Io`, which callers treat as a generic failure.
    fn from(message: String) -> Self {
        Self::io(message)
    }
}

impl From<&str> for StorageError {
    fn from(message: &str) -> Self {
        Self::io(message)
    }
}

impl From<cntryl_midge_core::MidgeError> for StorageError {
    /// Keep the classes storage callers branch on; everything else is I/O.
    fn from(error: cntryl_midge_core::MidgeError) -> Self {
        Self::new(StorageErrorKind::of(&error), error)
    }
}

impl StorageErrorKind {
    /// The storage class of an engine error: the classes storage callers
    /// branch on are kept, everything else is I/O.
    pub(crate) fn of(error: &cntryl_midge_core::MidgeError) -> Self {
        use cntryl_midge_core::MidgeError;
        match error {
            MidgeError::Timeout(_) => Self::Timeout,
            MidgeError::ResourceLimit(_) => Self::ResourceLimit,
            MidgeError::Corruption(_) => Self::Corruption,
            _ => Self::Io,
        }
    }
}

impl From<std::io::Error> for StorageError {
    fn from(error: std::io::Error) -> Self {
        match error.kind() {
            std::io::ErrorKind::NotFound => Self::not_found(error),
            std::io::ErrorKind::AlreadyExists => Self::precondition_failed(error),
            std::io::ErrorKind::TimedOut => Self::timeout(error),
            std::io::ErrorKind::PermissionDenied => {
                Self::new(StorageErrorKind::Unauthorized, error)
            }
            _ => Self::io(error),
        }
    }
}

/// Serializable result type for storage operations.
///
/// Can be converted to/from `MidgeResult` for compatibility.
#[derive(Debug, Clone)]
pub enum StorageOutcome<T: Clone> {
    Ok(T),
    Err(StorageError),
}

impl<T: Clone> StorageOutcome<T> {
    /// Check if this is an Ok outcome
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn is_ok(&self) -> bool {
        matches!(self, StorageOutcome::Ok(_))
    }

    /// Check if this is an Err outcome
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn is_err(&self) -> bool {
        matches!(self, StorageOutcome::Err(_))
    }
}

/// Callback type: a sync channel to send `StorageEvent` back to runtime
pub type StorageCallback = std::sync::mpsc::Sender<StorageEvent>;

/// Build a timeout failure for the storage callback boundary.
#[must_use]
pub fn storage_timeout_error(message: impl std::fmt::Display) -> StorageError {
    StorageError::timeout(message)
}

/// One read response binds the body and provider identity to the same version.
pub type MetadataReadCallback =
    std::sync::mpsc::Sender<Result<(Vec<u8>, StorageObjectMetadata), StorageError>>;

/// Completion of an exact, conditionally versioned object range.
pub type RangeReadCallback = std::sync::mpsc::Sender<Result<Vec<u8>, StorageError>>;

/// Preserve the typed request's deadline and reservation around a versioned read.
pub fn dispatch_metadata_read_request(
    request: StorageRequest,
    callback: MetadataReadCallback,
    submit: impl FnOnce(&str, std::time::Duration, MetadataReadCallback),
) {
    let timeout = request.remaining_timeout();
    if timeout.is_zero() {
        let _ = callback.send(Err(storage_timeout_error(
            "metadata read has no remaining budget",
        )));
        return;
    }
    if !matches!(request.precondition, StoragePrecondition::None) {
        let _ = callback.send(Err(StorageError::protocol(
            "metadata read does not accept a mutation precondition",
        )));
        return;
    }
    let callback = if let Some(reservation) = request.reservation {
        match retained_callback::retain(callback.clone(), reservation) {
            Ok(retained) => retained,
            Err(error) => {
                let _ = callback.send(Err(StorageError::from(error)));
                return;
            }
        }
    } else {
        callback
    };
    submit(&request.key, timeout, callback);
}

/// Preserve deadline, precondition rejection and reservation for either HEAD verb.
pub fn dispatch_head_request(
    request: StorageRequest,
    callback: StorageCallback,
    submit: impl FnOnce(&str, std::time::Duration, StorageCallback),
) {
    let timeout = request.remaining_timeout();
    if timeout.is_zero() {
        let _ = callback.send(StorageEvent::HeadComplete {
            key: request.key,
            result: StorageOutcome::Err(storage_timeout_error("head timed out")),
        });
        return;
    }
    if !matches!(request.precondition, StoragePrecondition::None) {
        let _ = callback.send(StorageEvent::HeadComplete {
            key: request.key,
            result: StorageOutcome::Err(StorageError::protocol(
                "HEAD does not accept a mutation precondition",
            )),
        });
        return;
    }
    let callback = if let Some(reservation) = request.reservation {
        match retained_callback::retain(callback.clone(), reservation) {
            Ok(retained) => retained,
            Err(error) => {
                let _ = callback.send(StorageEvent::HeadComplete {
                    key: request.key,
                    result: StorageOutcome::Err(StorageError::from(error)),
                });
                return;
            }
        }
    } else {
        callback
    };
    submit(&request.key, timeout, callback);
}

/// Upload payload copies for a backend that does not bound its own.
pub(crate) const CONSERVATIVE_WRITE_PAYLOAD_COPIES: usize = 4;
/// Upload payload copies for a native provider whose request owns the
/// submitted body as shared `Bytes`, which its retries clone by handle: that
/// body plus one allowance for preparation and ownership transfer.
pub const SHARED_BODY_WRITE_PAYLOAD_COPIES: usize = 2;

/// Version-aware object I/O required by engine persistence paths.
///
/// CRITICAL DESIGN:
/// - Local implementations may complete inline.
/// - Cloud callback adapters bound every internal wait by the supplied timeout.
/// - Results are reported back via `StorageCallback`
/// - Same trait for both filesystem and cloud backends
///
/// This allows:
/// - Synchronous engine with async I/O workers
/// - Deterministic runtime (events consumed in event loop)
/// - No mutable references (works with Arc)
/// - Ready for batching and pipelining
///
/// Behavior contract, the same for every implementation (#514; pinned by
/// `backend_contract_tests`):
/// - Deleting an absent object succeeds, conditional or not: the targeted
///   version is already gone, so no other version can be deleted instead.
/// - Completion events carry the caller's key, never a provider or
///   namespaced key.
/// - Every identity a backend reports changes whenever the object is
///   replaced, because identities guard compare-and-swap on mutable control
///   objects. `submit_range_head` may use a cheaper identity than
///   `submit_head`: the local filesystem uses file metadata there and a
///   content hash for HEAD, and stamps each new version with a later modified
///   time so a reused inode cannot repeat an old identity (#557).
pub trait StorageBackend: Send + Sync + 'static {
    fn supports_file_upload(&self) -> bool {
        false
    }

    fn submit_file_write_receipt_request(
        &self,
        _request: StorageRequest,
        _source: StorageFileUpload,
        callback: WriteReceiptCallback,
    ) {
        let _ = callback.send(Err(StorageError::protocol(
            "backend has no conditional streaming upload capability",
        )));
    }

    /// Copies of an upload's payload the write path may hold at once: the
    /// submitted body and any provider or transport staging. The caller's
    /// source bytes and fixed, bounded request/response buffers are extra.
    fn write_payload_copies(&self) -> usize {
        CONSERVATIVE_WRITE_PAYLOAD_COPIES
    }
    /// Read an exact range from the version named by `IfMatch`.
    fn submit_range_read_request(
        &self,
        request: StorageRequest,
        range: std::ops::Range<u64>,
        callback: RangeReadCallback,
    );

    /// Look up a cheap identity for exact range reads under one typed request.
    fn submit_range_head_request(&self, request: StorageRequest, callback: StorageCallback);

    /// Read the body and identity from one version under one typed request.
    fn submit_metadata_read_request(&self, request: StorageRequest, callback: MetadataReadCallback);

    /// Submit one typed metadata lookup with the caller's remaining budget.
    fn submit_head_request(&self, request: StorageRequest, callback: StorageCallback);

    /// Submit one typed delete, retaining its deadline, condition and reservation.
    fn submit_delete_request(&self, request: StorageRequest, callback: StorageCallback);

    /// Submit one typed write, retaining its deadline, condition and reservation.
    fn submit_write_request(
        &self,
        request: StorageRequest,
        data: Vec<u8>,
        callback: StorageCallback,
    );

    /// Write with an optional provider identity and validated content checksum.
    /// Backends without receipts still write, returning `None` on success;
    /// callers must then verify the remote bytes before trusting the upload.
    fn submit_write_receipt_request(
        &self,
        request: StorageRequest,
        data: Vec<u8>,
        callback: WriteReceiptCallback,
    ) {
        write_receipt::write_without_receipt(self, request, data, &callback);
    }
}

#[cfg(test)]
mod identity_tests {
    use super::StorageObjectMetadata;

    #[test]
    fn should_keep_version_evidence_separate_from_conditional_mutation_headers() {
        for generation in [
            crate::ObjectGeneration::S3("version-1".into()),
            crate::ObjectGeneration::Azure("2026-06-01T17:01:05.0000000Z".into()),
        ] {
            // Arrange
            let mut metadata = StorageObjectMetadata::new(4, "tag".into());
            metadata.generation = Some(generation);
            let no_version = StorageObjectMetadata::new(4, "tag".into());

            // Act
            let same_version = metadata.same_version(&no_version);
            let can_delete_generation = metadata.supports_generation_delete();
            let condition = crate::StoragePrecondition::IfMatch(metadata)
                .headers()
                .unwrap();

            // Assert
            assert!(!same_version);
            assert!(!can_delete_generation);
            assert_eq!(condition, [("If-Match".into(), "tag".into())]);
        }
    }

    #[test]
    fn should_match_generation_when_media_and_metadata_etags_differ() {
        // Arrange
        let head = StorageObjectMetadata {
            size: 3,
            etag: "json-etag".to_string(),
            generation: Some(crate::ObjectGeneration::Gcs("42".to_string())),
        };
        let mut get = head.clone();
        get.etag = "media-etag".to_string();

        // Act
        let same = head.same_version(&get);
        get.generation = Some(crate::ObjectGeneration::Gcs("43".to_string()));
        let replaced = head.same_version(&get);
        get.generation = None;
        let missing_generation = head.same_version(&get);

        // Assert
        assert!(same);
        assert!(!replaced);
        assert!(!missing_generation);
    }

    #[test]
    fn should_require_matching_object_version_when_revalidating_proof() {
        // Arrange
        let expected = StorageObjectMetadata {
            size: 3,
            etag: "identity".to_string(),
            generation: None,
        };
        let mut resized = expected.clone();
        resized.size = 4;
        let mut replaced = expected.clone();
        replaced.etag = "replacement".to_string();
        let missing = StorageObjectMetadata {
            size: 3,
            etag: String::new(),
            generation: None,
        };

        // Act
        let results = [
            expected.same_version(&expected),
            expected.same_version(&resized),
            expected.same_version(&replaced),
            missing.same_version(&missing),
        ];

        // Assert
        assert_eq!(results, [true, false, false, false]);
    }
}
