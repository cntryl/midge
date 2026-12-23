//! Core lease traits and types.

use sha2::Digest;
use std::fmt;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use cntryl_midge_core::types::SharedGenerationId;

// Type alias to improve readability and satisfy Clippy's type_complexity lint
type ReleaseFn = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

/// Monotonic validity for one cloud-lease acquisition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseValidityState {
    Inactive,
    Active { epoch: u64, valid_until: Instant },
    Fenced { epoch: u64 },
}

#[cfg(test)]
std::thread_local! {
    static REMAINING_CHECK_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
    static WAIT_PREDICATE_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

/// Shared lease validity watched independently from provider renewal I/O.
pub struct LeaseValidity {
    state: Mutex<LeaseValidityState>,
    /// Immutable coherent publication for read authority. Mutations are still
    /// serialized by state; the `ArcSwap` release precedes condition notification.
    /// Readers acquire one complete epoch/deadline/terminal tuple.
    published: arc_swap::ArcSwap<LeaseValidityState>,
    changed: Condvar,
}

impl LeaseValidity {
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: Mutex::new(LeaseValidityState::Inactive),
            published: arc_swap::ArcSwap::from_pointee(LeaseValidityState::Inactive),
            changed: Condvar::new(),
        }
    }

    pub fn activate(&self, epoch: u64, valid_until: Instant) -> Result<(), LeaseError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if valid_until <= Instant::now() {
            return Err(LeaseError::Internal(
                "cloud lease expired before acquisition completed".to_string(),
            ));
        }
        if !matches!(*state, LeaseValidityState::Inactive) {
            return Err(LeaseError::Internal(
                "cloud lease validity was already active".to_string(),
            ));
        }
        *state = LeaseValidityState::Active { epoch, valid_until };
        self.publish_state(*state);
        Ok(())
    }

    pub fn advance(&self, epoch: u64, candidate_until: Instant) -> Result<(), LeaseError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        match *state {
            LeaseValidityState::Active {
                epoch: active_epoch,
                valid_until,
            } if active_epoch == epoch && valid_until > now && candidate_until > now => {
                *state = LeaseValidityState::Active {
                    epoch,
                    valid_until: candidate_until,
                };
                self.publish_state(*state);
                Ok(())
            }
            LeaseValidityState::Active {
                epoch: active_epoch,
                ..
            } => {
                *state = LeaseValidityState::Fenced {
                    epoch: active_epoch,
                };
                self.publish_state(*state);
                Err(LeaseError::RenewalFailed(
                    "cloud lease renewal completed after monotonic validity was lost".to_string(),
                ))
            }
            LeaseValidityState::Fenced { .. } => Err(LeaseError::RenewalFailed(
                "cloud lease acquisition is terminally fenced".to_string(),
            )),
            LeaseValidityState::Inactive => Err(LeaseError::Internal(
                "cloud lease validity is inactive".to_string(),
            )),
        }
    }

    pub fn fence(&self, epoch: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if matches!(
            *state,
            LeaseValidityState::Active {
                epoch: active_epoch,
                ..
            } if active_epoch == epoch
        ) {
            *state = LeaseValidityState::Fenced { epoch };
            self.publish_state(*state);
        }
    }

    /// A renewal that failed only because the store could not answer, while
    /// this epoch is still validly held, may be retried; anything else loses
    /// the lease.
    pub fn is_transient_renewal_failure(&self, error: &LeaseError, epoch: u64) -> bool {
        matches!(
            error,
            LeaseError::IoError(_) | LeaseError::Indeterminate(_) | LeaseError::Timeout(_)
        ) && self.remaining(epoch).is_ok()
    }

    pub fn deactivate(&self, epoch: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if matches!(
            *state,
            LeaseValidityState::Active { epoch: active_epoch, .. }
                | LeaseValidityState::Fenced { epoch: active_epoch }
                if active_epoch == epoch
        ) {
            *state = LeaseValidityState::Inactive;
            self.publish_state(*state);
        }
    }

    #[cfg(any(test, feature = "internal-testing"))]
    pub fn expire_for_test(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let LeaseValidityState::Active { valid_until, .. } = &mut *state {
            *valid_until = Instant::now();
        }
        self.publish_state(*state);
    }

    pub fn snapshot(&self) -> LeaseValidityState {
        **self.published.load()
    }

    fn publish_state(&self, state: LeaseValidityState) {
        self.published.store(Arc::new(state));
        self.changed.notify_all();
    }

    pub fn remaining(&self, epoch: u64) -> Result<Duration, LeaseError> {
        #[cfg(test)]
        REMAINING_CHECK_HOOK.with(|hook| {
            let hook = hook.borrow_mut().take();
            if let Some(hook) = hook {
                hook();
            }
        });
        loop {
            match self.snapshot() {
                LeaseValidityState::Active {
                    epoch: active_epoch,
                    valid_until,
                } if active_epoch == epoch => {
                    let remaining = valid_until.saturating_duration_since(Instant::now());
                    if !remaining.is_zero() {
                        return Ok(remaining);
                    }
                    // Renewal may have published a later deadline since this
                    // capture. Only the locked current state may fence expiry;
                    // otherwise acquire another coherent publication and retry.
                    if self.fence_if_expired(epoch) {
                        return Err(LeaseError::RenewalFailed(
                            "lease renewal crossed monotonic expiry".into(),
                        ));
                    }
                }
                _ => {
                    return Err(LeaseError::RenewalFailed(
                        "lease is no longer valid for renewal".into(),
                    ))
                }
            }
        }
    }

    /// Fence only if this epoch's current deadline has expired. Observers may
    /// hold an older deadline that a timely renewal has already superseded.
    pub fn fence_if_expired(&self, epoch: u64) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if matches!(
            *state,
            LeaseValidityState::Active { epoch: active_epoch, valid_until }
                if active_epoch == epoch && valid_until <= Instant::now()
        ) {
            *state = LeaseValidityState::Fenced { epoch };
            self.publish_state(*state);
            true
        } else {
            false
        }
    }

    pub fn wait_for_change(
        &self,
        observed: LeaseValidityState,
        timeout: Duration,
        running: &std::sync::atomic::AtomicBool,
    ) -> LeaseValidityState {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (state, _) = self
            .changed
            .wait_timeout_while(state, timeout, |state| {
                let keep_waiting =
                    *state == observed && running.load(std::sync::atomic::Ordering::Acquire);
                #[cfg(test)]
                if keep_waiting {
                    WAIT_PREDICATE_HOOK.with(|hook| {
                        if let Some(hook) = hook.borrow_mut().take() {
                            hook();
                        }
                    });
                }
                keep_waiting
            })
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *state
    }

    pub fn notify_all(&self) {
        // Stop changes an external atomic used by wait_for_change's predicate.
        // Serialize notification with the predicate's mutex so a waiter that
        // read running=true cannot register after the only shutdown wakeup.
        let _state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.changed.notify_all();
    }
}

impl Default for LeaseValidity {
    fn default() -> Self {
        Self::new()
    }
}

/// Error type for lease operations.
///
/// This taxonomy exists so `LeaseHeld` means one thing and one thing only:
/// confirmed, safe-to-retry contention — a live holder genuinely owns the
/// lease, or a conditional write/delete was definitely rejected by a
/// retryable precondition or provider conflict. Every other failure mode gets
/// its own variant so a
/// caller can no longer conflate "someone else holds it" with "we don't
/// know" (I/O, timeout, auth, transport, non-precondition HTTP failures),
/// "the persisted state can't be interpreted" (malformed/ambiguous), "the
/// fencing epoch is exhausted", or "this shouldn't be reachable" (an
/// internal invariant violation, not an environmental condition).
#[derive(Debug)]
pub enum LeaseError {
    /// Confirmed, safe-to-retry contention: another live holder genuinely
    /// owns the lease, or a conditional write/delete was definitely rejected
    /// by a retryable precondition or provider conflict.
    AcquisitionFailed(String),
    /// Lease renewal failed (instance should stop accepting writes).
    RenewalFailed(String),
    /// I/O, timeout, auth, transport, or non-precondition HTTP failure. The
    /// outcome is unknown — this is NOT proof another instance holds the
    /// lease.
    IoError(String),
    /// Persisted lease state could not be interpreted (malformed or
    /// ambiguous), so ownership cannot be determined either way.
    Indeterminate(String),
    /// The lease's fencing epoch counter cannot advance any further.
    EpochExhausted,
    /// This instance already holds (or is already mid-acquiring) the lease.
    /// Not contention with another instance — the caller should back off,
    /// not treat this as evidence someone else owns it.
    AlreadyAcquired(String),
    /// An internal invariant was violated — a logic bug in this instance's
    /// own state machine, not an environmental condition another retry
    /// could resolve.
    Internal(String),
    /// The store did not answer within the caller's deadline. Like
    /// `IoError`, the outcome is unknown.
    Timeout(String),
}

impl fmt::Display for LeaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AcquisitionFailed(msg) => write!(f, "lease acquisition failed: {msg}"),
            Self::RenewalFailed(msg) => write!(f, "lease renewal failed: {msg}"),
            Self::IoError(msg) => write!(f, "lease I/O error: {msg}"),
            Self::Indeterminate(msg) => write!(f, "lease state is indeterminate: {msg}"),
            Self::EpochExhausted => write!(f, "lease fencing epoch is exhausted"),
            Self::AlreadyAcquired(msg) => write!(f, "lease already acquired: {msg}"),
            Self::Internal(msg) => write!(f, "lease internal error: {msg}"),
            Self::Timeout(msg) => write!(f, "lease operation timed out: {msg}"),
        }
    }
}

impl std::error::Error for LeaseError {}

impl From<std::io::Error> for LeaseError {
    fn from(err: std::io::Error) -> Self {
        LeaseError::IoError(err.to_string())
    }
}

impl From<cntryl_midge_core::io::traits::FsError> for LeaseError {
    fn from(err: cntryl_midge_core::io::traits::FsError) -> Self {
        LeaseError::IoError(err.to_string())
    }
}

pub(super) fn scope_lease_error(error: cntryl_midge_core::common::MidgeError) -> LeaseError {
    match error {
        cntryl_midge_core::common::MidgeError::Timeout(message) => LeaseError::Timeout(message),
        other => LeaseError::Internal(other.to_string()),
    }
}

#[cfg(test)]
mod stop_notification_tests {
    use super::{LeaseValidity, WAIT_PREDICATE_HOOK};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{mpsc, Arc};
    use std::time::{Duration, Instant};

    #[test]
    fn should_wake_lease_waiter_when_stop_races_with_wait_registration() {
        // Arrange: pause after the wait predicate observes running=true,
        // while the validity mutex is still held, before entering the condvar.
        let validity = Arc::new(LeaseValidity::new());
        validity
            .activate(7, Instant::now() + Duration::from_secs(30))
            .unwrap();
        let observed = validity.snapshot();
        let running = Arc::new(AtomicBool::new(true));
        let (predicate_tx, predicate_rx) = mpsc::sync_channel(1);
        let (resume_tx, resume_rx) = mpsc::sync_channel(1);
        let (finished_tx, finished_rx) = mpsc::sync_channel(1);
        let waiter = {
            let validity = Arc::clone(&validity);
            let running = Arc::clone(&running);
            std::thread::spawn(move || {
                WAIT_PREDICATE_HOOK.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        predicate_tx.send(()).unwrap();
                        resume_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    }));
                });
                let state = validity.wait_for_change(observed, Duration::from_secs(2), &running);
                finished_tx.send(state).unwrap();
            })
        };
        predicate_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // Act: stop and notify while the waiter has already read the old
        // predicate. An unsynchronized notify returns before registration.
        running.store(false, Ordering::Release);
        let (notified_tx, notified_rx) = mpsc::sync_channel(1);
        let notifier = {
            let validity = Arc::clone(&validity);
            std::thread::spawn(move || {
                validity.notify_all();
                notified_tx.send(()).unwrap();
            })
        };
        let _ = notified_rx.recv_timeout(Duration::from_millis(100));
        resume_tx.send(()).unwrap();
        let finished = finished_rx.recv_timeout(Duration::from_millis(500));
        // Join even on RED so the fixture never leaves a waiting worker behind.
        notifier.join().unwrap();
        waiter.join().unwrap();

        // Assert: stopping wakes promptly without changing lease authority.
        assert!(finished.is_ok(), "stop notification was lost: {finished:?}");
        assert_eq!(finished.unwrap(), observed);
        assert_eq!(validity.snapshot(), observed);
    }
}

fn definite_acquisition_rejection(error: &LeaseError) -> bool {
    matches!(
        error,
        LeaseError::AcquisitionFailed(_)
            | LeaseError::EpochExhausted
            | LeaseError::AlreadyAcquired(_)
    )
}

/// RAII guard for the primary lease.
///
/// Executes the provided release function when dropped (if one was supplied).
/// Some `PrimaryLease` implementations return a token-style guard whose Drop does
/// not perform release — callers must consult `PrimaryLease::try_acquire` and may
/// need to call `PrimaryLease::release()` explicitly.
/// Non-cloneable to ensure single ownership.
pub struct LeaseGuard {
    release_fn: ReleaseFn,
}

impl LeaseGuard {
    /// Create a new lease guard with the given release function.
    pub fn new(release_fn: impl FnOnce() + Send + 'static) -> Self {
        Self {
            release_fn: std::sync::Arc::new(std::sync::Mutex::new(Some(Box::new(release_fn)))),
        }
    }

    /// Create a token-style guard that does not perform any release action on Drop.
    ///
    /// Useful for lease implementations that manage release separately (for example,
    /// release is tied to the engine lifetime). The token still conveys "lease held"
    /// to callers but dropping it is a no-op.
    #[must_use]
    pub fn token() -> Self {
        Self {
            release_fn: std::sync::Arc::new(std::sync::Mutex::new(None)),
        }
    }

    /// Create a guard that will call `PrimaryLease::release()` on the provided lease
    /// when the guard is dropped (RAII semantics). Useful for callers that hold an
    /// `Arc<dyn PrimaryLease>` and want the guard to own the release lifecycle.
    pub fn for_lease(lease: std::sync::Arc<dyn PrimaryLease>) -> Self {
        Self::new(move || {
            let _ = lease.release();
        })
    }

    /// Explicitly release the lease.
    ///
    /// After this call, the guard is empty and dropping it is a no-op.
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn release(self) {
        if let Ok(mut guard) = self.release_fn.lock() {
            if let Some(release_fn) = guard.take() {
                release_fn();
            }
        }
    }

    /// Disarm release when a test replaces only the heartbeat implementation
    /// but keeps the filesystem writer record active for WAL effect checks.
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn disarm_for_test(self) {
        if let Ok(mut guard) = self.release_fn.lock() {
            guard.take();
        }
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.release_fn.lock() {
            if let Some(release_fn) = guard.take() {
                release_fn();
            }
        }
    }
}

/// Primary instance lease trait.
///
/// Implementations MUST provide:
/// - **Exclusive acquisition**: Only one instance can hold the lease at a time
/// - **TTL semantics**: Lease expires automatically if not renewed
/// - **Idempotent renewal**: Safe to call renewal multiple times
/// - **Safe release**: Release should succeed even if lease expired
pub trait PrimaryLease: Send + Sync {
    /// Set the identity of a fresh instance before acquisition. A promoted
    /// instance may only activate the exact epoch assigned to it.
    fn configure_handoff(
        &mut self,
        _holder: String,
        _assigned_epoch: Option<u64>,
    ) -> Result<(), LeaseError> {
        Err(LeaseError::Internal("lease lacks handoff support".into()))
    }

    /// Attempt to acquire the primary lease.
    ///
    /// Returns:
    /// - `Ok(LeaseGuard)` if lease acquired successfully (the returned guard will
    ///   call `PrimaryLease::release()` on Drop)
    /// - `Err(LeaseError::AcquisitionFailed)` if another instance holds the lease
    /// - `Err(LeaseError::IoError)` for transient failures
    ///
    /// NOTE: this method takes ownership of the lease implementation via `Arc<Self>`
    /// so the returned `LeaseGuard` can hold a reference to the lease and perform
    /// an automatic release when dropped. Callers that hold an `Arc<dyn PrimaryLease>`
    /// should call this method on the `Arc` (e.g. `lease.clone().try_acquire()`).
    fn try_acquire(self: std::sync::Arc<Self>) -> Result<LeaseGuard, LeaseError>;

    /// Attempt to acquire the primary lease with an epoch strictly greater
    /// than `minimum_epoch` (`format/lease.md` §4 step 4).
    ///
    /// Startup passes the highest writer epoch it can find in durable state,
    /// so the granted epoch fences every record already written even when
    /// the lease record itself was lost or restored from an older copy.
    ///
    /// The default implementation delegates to [`Self::try_acquire`] only for
    /// a zero floor and fails closed otherwise.
    fn try_acquire_with_minimum_epoch(
        self: std::sync::Arc<Self>,
        minimum_epoch: u64,
    ) -> Result<LeaseGuard, LeaseError> {
        if minimum_epoch == 0 {
            return self.try_acquire();
        }
        Err(LeaseError::Internal(format!(
            "lease cannot honor minimum epoch {minimum_epoch}"
        )))
    }

    /// Acquisition entrypoint carrying the caller's startup ownership scope.
    fn try_acquire_with_minimum_epoch_within(
        self: std::sync::Arc<Self>,
        minimum_epoch: u64,
        scope: &cntryl_midge_core::common::DeadlineScope,
    ) -> Result<LeaseGuard, LeaseError> {
        scope
            .begin_ambiguous_mutation("primary lease acquisition")
            .map_err(scope_lease_error)?;
        let result = self.try_acquire_with_minimum_epoch(minimum_epoch);
        match result {
            Ok(guard) => {
                scope.resolve_ambiguous_mutation();
                scope
                    .check("confirmed primary lease acquisition")
                    .map_err(scope_lease_error)?;
                Ok(guard)
            }
            Err(error) => {
                if definite_acquisition_rejection(&error) {
                    scope.resolve_ambiguous_mutation();
                }
                Err(error)
            }
        }
    }

    /// Retire local ownership after submitting a directed transfer. Cleanup of
    /// this predecessor must never initiate another remote or filesystem release.
    fn retire_handoff(&self, _epoch: u64) {}

    /// Renew the lease (extend TTL).
    ///
    /// This must be called periodically (typically every `ttl / 2` or `ttl / 3`)
    /// to maintain the lease. Failure to renew means loss of primary status.
    ///
    /// Returns:
    /// - `Ok(())` if renewal succeeded
    /// - `Err(LeaseError::RenewalFailed)` if lease was lost or expired
    /// - `Err(LeaseError::IoError)` for transient failures
    fn renew(&self) -> Result<(), LeaseError>;

    /// Release the lease (clean shutdown).
    ///
    /// Should succeed even if the lease has already expired.
    /// Idempotent—safe to call multiple times.
    fn release(&self) -> Result<(), LeaseError>;

    /// Get the lease TTL (time-to-live).
    ///
    /// Used by the heartbeat loop to determine renewal frequency.
    fn ttl(&self) -> Duration;

    /// Get a unique identifier for this lease holder (for observability).
    fn holder_id(&self) -> String;

    /// Get the monotonic epoch acquired during leadership.
    ///
    /// Every successful `try_acquire()` must return a strictly higher epoch
    /// than any prior acquisition against the same storage.
    fn epoch(&self) -> u64;

    /// Return the underlying leader store, if available.
    ///
    /// Used to inject the leader store into the WAL actor for epoch
    /// validation at sync boundaries.  Backends that don't have a
    /// leader store (e.g. cloud placeholder) return `None`.
    fn get_leader_store(&self) -> Option<Arc<dyn LeaderStore>> {
        None
    }
}

// ───────────────────────────────────────────────────────────────────────────
// Leader record & leader store
// ───────────────────────────────────────────────────────────────────────────

/// Persistent leader record stored at a well-known path in storage.
///
/// The `epoch` field is a monotonically increasing fencing token.  Every
/// successful leadership change strictly increases the epoch.  No two
/// nodes can own the same epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaderRecord {
    /// Monotonically increasing fencing token.
    pub epoch: u64,
    /// Identity of the current holder, for example `pid.instance.random@hostname`.
    pub holder_id: String,
    /// RFC-3339 timestamp when leadership was acquired.
    pub acquired_at: String,
}

/// One immutable cloud control-metadata body named by a committed lease pointer.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudMetadataObject {
    /// One of the control-metadata filenames mirrored by the engine.
    pub file_name: String,
    /// Immutable object key under `metadata/generations/<uuid>/`.
    pub object_key: String,
    /// Exact encoded body length.
    pub len: u64,
    /// CRC32C of the encoded body.
    pub crc32c: u32,
}

/// Complete presence map for one committed cloud metadata generation.
///
/// An omitted control-metadata filename is absent from that generation.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudMetadataGeneration {
    /// Shared publication ordinal, preserved across writer takeover.
    pub id: SharedGenerationId,
    /// Applied durable manifest journal horizon, distinct from publication order.
    pub manifest_horizon: u64,
    /// Present control-metadata bodies. Unchanged bodies may retain keys from
    /// earlier immutable generations.
    pub objects: Vec<CloudMetadataObject>,
}

/// Compact identity for an immutable cloud metadata generation.
///
/// `descriptor_sha256` hashes the canonical JSON encoding of the complete
/// [`CloudMetadataGeneration`] descriptor, including its ordinal and object
/// inventory. It is independent of lease ownership and provider CAS tokens.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudMetadataGenerationIdentity {
    /// Shared publication ordinal.
    pub ordinal: u64,
    /// Lowercase SHA-256 digest of the canonical generation descriptor.
    pub descriptor_sha256: String,
}

impl CloudMetadataGenerationIdentity {
    /// Bind an immutable generation to its ordinal and exact descriptor bytes.
    #[must_use]
    pub fn from_generation(generation: &CloudMetadataGeneration) -> Self {
        let descriptor = serde_json::to_vec(generation)
            .expect("cloud metadata generation has infallible JSON serialization");
        Self {
            ordinal: generation.id.get(),
            descriptor_sha256: hex::encode(sha2::Sha256::digest(descriptor)),
        }
    }
}

/// Immutable identities required to resume a pending FORMAT 9 to FORMAT 10
/// cloud migration after owner takeover.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudFormatMigrationPending {
    /// Canonical lowercase UUID identifying this one migration attempt.
    pub migration_id: String,
    /// Migration target; currently exactly FORMAT 10.
    pub target_format: u16,
    /// Exact FORMAT 9 generation selected before staging the candidate.
    pub source: CloudMetadataGenerationIdentity,
    /// Exact FORMAT 10 candidate descriptor and immutable descriptor key.
    pub candidate: CloudFormatMigrationCandidate,
    /// SHA-256 digest over the exact validated v9 snapshot, journal and intent
    /// bytes used to construct the candidate.
    pub source_sha256: String,
}

/// Retrievable immutable descriptor identity for a staged FORMAT 10
/// candidate. The key is namespaced by the migration UUID.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudFormatMigrationCandidate {
    /// Exact shared generation ordinal and descriptor digest.
    pub generation: CloudMetadataGenerationIdentity,
    /// Immutable descriptor object key, exactly
    /// `metadata/migrations/<migration-id>/candidate.json`.
    pub descriptor_key: String,
}

/// Persisted cloud compatibility gate returned to startup after lease claim.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum CloudFormatMigrationGate {
    /// Migration is durable but the metadata pointer may still select v9.
    Pending(CloudFormatMigrationPending),
    /// Permanent compatibility gate after the v10 pointer switch.
    Active { target_format: u16 },
}

impl CloudFormatMigrationPending {
    /// Canonical immutable descriptor key for this migration ID.
    #[must_use]
    pub fn candidate_descriptor_key(migration_id: &str) -> String {
        format!("metadata/migrations/{migration_id}/candidate.json")
    }

    /// Canonical immutable v9 source descriptor key for this migration ID.
    #[must_use]
    pub fn source_descriptor_key(migration_id: &str) -> String {
        format!("metadata/migrations/{migration_id}/source.json")
    }
}

impl CloudMetadataGeneration {
    #[must_use]
    pub fn uses_format_10(&self) -> bool {
        self.objects
            .iter()
            .any(|object| object.file_name == crate::metadata::local_authority::HEAD_PATH)
    }

    pub fn validate_successor(&self, previous: Option<&Self>) -> Result<(), LeaseError> {
        if previous == Some(self) {
            return Ok(());
        }
        let expected = previous
            .map_or(Some(SharedGenerationId::FIRST), |old| old.id.checked_next())
            .ok_or_else(|| LeaseError::Internal("shared metadata generation exhausted".into()))?;
        if self.id != expected
            || previous.is_some_and(|old| self.manifest_horizon < old.manifest_horizon)
        {
            return Err(LeaseError::RenewalFailed("shared metadata publication must follow its exact predecessor without regressing the manifest horizon".into()));
        }
        Ok(())
    }
}

/// State of the authority pointer in a provider-backed cloud lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloudMetadataHead {
    /// No lease document exists yet, as on a new control store.
    MissingLease,
    /// A versioned lease exists but no metadata generation has been committed.
    Uncommitted,
    /// The lease points to one complete immutable metadata generation.
    Committed(CloudMetadataGeneration),
}

/// Canonical serialization of the checksummed fields, in the fixed order
/// `format_leader_record` writes them — the exact bytes the checksum covers.
fn leader_record_checksum_body(rec: &LeaderRecord) -> String {
    format!(
        "epoch: {}\nholder_id: {}\nacquired_at: {}\n",
        rec.epoch, rec.holder_id, rec.acquired_at
    )
}

/// Format a `LeaderRecord` as a simple line-based text document, with a
/// trailing CRC32C checksum over the other three fields — this is the one
/// on-disk structure whose entire purpose is preventing concurrent-writer
/// corruption via fencing, so (like WAL frames and SST blocks) it must
/// detect bit-flip corruption rather than silently accept it.
pub fn format_leader_record(rec: &LeaderRecord) -> String {
    let body = leader_record_checksum_body(rec);
    let checksum = crc32c::crc32c(body.as_bytes());
    format!("{body}checksum: {checksum}\n")
}

/// Parse a `LeaderRecord` from the line-based text format.
///
/// A record with no `checksum` field is treated as valid-but-unchecked, so
/// upgrading in place over an existing pre-checksum on-disk record doesn't
/// break it. A record that *does* carry a `checksum` field is rejected
/// (returns `None`, the same "unparseable/corrupt" outcome as a missing
/// required field) if the checksum doesn't verify or doesn't parse.
pub fn parse_leader_record(content: &str) -> Option<LeaderRecord> {
    let mut epoch = None;
    let mut holder_id = None;
    let mut acquired_at = None;
    let mut checksum = None;

    for line in content.lines() {
        if let Some(value) = line.strip_prefix("epoch: ") {
            epoch = value.parse::<u64>().ok();
        } else if let Some(value) = line.strip_prefix("holder_id: ") {
            holder_id = Some(value.to_string());
        } else if let Some(value) = line.strip_prefix("acquired_at: ") {
            acquired_at = Some(value.to_string());
        } else if let Some(value) = line.strip_prefix("checksum: ") {
            checksum = Some(value.parse::<u32>().ok()?);
        }
    }

    let record = LeaderRecord {
        epoch: epoch?,
        holder_id: holder_id?,
        acquired_at: acquired_at?,
    };

    if let Some(expected) = checksum {
        if crc32c::crc32c(leader_record_checksum_body(&record).as_bytes()) != expected {
            return None;
        }
    }

    Some(record)
}

/// Admission and cleanup ownership for one leader acquisition.
///
/// Implementations must call [`Self::begin_mutation`] immediately before a
/// potentially committed acquisition and retain the exact candidate epoch
/// when it is known. The context carries cancellation and the original
/// absolute deadline together, so a fresh provider budget cannot revive a
/// cancelled open.
pub struct LeaderAcquisition<'a> {
    scope: cntryl_midge_core::common::DeadlineScope,
    on_cleanup_epoch: &'a mut dyn FnMut(u64),
    mutation_admitted: bool,
    cleanup_epoch: Option<u64>,
}

impl<'a> LeaderAcquisition<'a> {
    pub fn within(
        scope: &cntryl_midge_core::common::DeadlineScope,
        on_cleanup_epoch: &'a mut dyn FnMut(u64),
    ) -> Self {
        Self {
            scope: scope.clone(),
            on_cleanup_epoch,
            mutation_admitted: false,
            cleanup_epoch: None,
        }
    }

    #[must_use]
    pub fn remaining(&self) -> Duration {
        self.scope.deadline().remaining()
    }

    pub fn check(&self) -> Result<(), LeaseError> {
        self.scope
            .check("leader acquisition")
            .map_err(scope_lease_error)?;
        Ok(())
    }

    pub fn begin_mutation(&mut self, cleanup_epoch: Option<u64>) -> Result<(), LeaseError> {
        self.check()?;
        self.scope
            .begin_ambiguous_mutation("leader acquisition mutation")
            .map_err(scope_lease_error)?;
        self.mutation_admitted = true;
        if let Some(epoch) = cleanup_epoch {
            self.track_owner(epoch);
        }
        Ok(())
    }

    /// Record a confirmed owner even when cancellation won before completion.
    pub fn track_owner(&mut self, epoch: u64) {
        if self.cleanup_epoch != Some(epoch) {
            self.cleanup_epoch = Some(epoch);
            (self.on_cleanup_epoch)(epoch);
        }
    }

    pub fn scope(&self) -> &cntryl_midge_core::common::DeadlineScope {
        &self.scope
    }

    pub fn restrict_timeout(&mut self, timeout: Duration) {
        self.scope =
            self.scope
                .with_deadline(cntryl_midge_core::common::OperationDeadline::from_budget(
                    timeout,
                ));
    }

    pub fn finish(
        &mut self,
        result: Result<LeaderRecord, LeaseError>,
    ) -> Result<LeaderRecord, LeaseError> {
        match result {
            Ok(record) => {
                self.track_owner(record.epoch);
                self.check().map_err(|error| {
                    LeaseError::Indeterminate(format!(
                        "leader acquisition committed but ownership acceptance failed: {error}"
                    ))
                })?;
                Ok(record)
            }
            Err(error) => {
                if self.mutation_admitted {
                    if definite_acquisition_rejection(&error) {
                        self.scope.resolve_ambiguous_mutation();
                    } else {
                        return Err(LeaseError::Indeterminate(format!(
                            "leader acquisition mutation is unresolved: {error}"
                        )));
                    }
                }
                Err(error)
            }
        }
    }
}

/// Abstraction over the persistent leader record storage.
///
/// Implementations publish records with provider CAS or atomic filesystem
/// replacement. Filesystem stores serialize replacement with the
/// crash-releasing locks shared by writer effects.
pub trait LeaderStore: Send + Sync {
    fn handoff(&self) -> Option<&dyn super::handoff::HandoffStore> {
        None
    }

    /// Optional grouping of physical writer jobs under one continuous fence.
    fn writer_effect_groups(&self) -> Option<&dyn super::WriterEffectGroups> {
        None
    }

    /// Atomically acquire leadership by incrementing the epoch via CAS.
    ///
    /// On success returns the newly written `LeaderRecord` with a strictly
    /// higher epoch than the previous one. On definite conditional rejection
    /// returns `LeaseError::AcquisitionFailed`.
    fn acquire_leadership(&self, holder_id: &str) -> Result<LeaderRecord, LeaseError>;

    /// Atomically acquire leadership, guaranteeing the granted epoch is at
    /// least `max(current_epoch, minimum_epoch) + 1`.
    ///
    /// `minimum_epoch` lets a caller with out-of-band knowledge of a higher
    /// epoch (disaster recovery, a multi-replica coordinator, a migration
    /// tool) guarantee the granted epoch exceeds it — the property WAL
    /// fencing (`format/wal.md` §6.4) depends on. The default of `0` does
    /// not itself close that gap; it only enables a caller who *has*
    /// out-of-band epoch knowledge to use it.
    ///
    /// Engine startup supplies the highest writer epoch recovered from its
    /// WAL and, in cloud mode, the WAL publication catalog.
    ///
    /// The default implementation delegates to [`Self::acquire_leadership`]
    /// only for a zero floor and fails closed otherwise, so a store that
    /// cannot honor a floor never silently grants an epoch below it.
    fn acquire_leadership_with_minimum_epoch(
        &self,
        holder_id: &str,
        minimum_epoch: u64,
    ) -> Result<LeaderRecord, LeaseError> {
        if minimum_epoch == 0 {
            return self.acquire_leadership(holder_id);
        }
        Err(LeaseError::Internal(format!(
            "leader store cannot honor minimum epoch {minimum_epoch}"
        )))
    }

    /// Acquire leadership under the caller's cancellation and I/O budget.
    ///
    /// Stores that can observe an ambiguous provider mutation report its
    /// cleanup candidate after admission and before submission. The candidate
    /// is not proof of acquisition: cleanup must still read and match the exact
    /// holder, owner token and epoch before expiring it. Compatibility stores
    /// report only a confirmed result.
    fn acquire_leadership_with_context(
        &self,
        holder_id: &str,
        minimum_epoch: u64,
        acquisition: &mut LeaderAcquisition<'_>,
    ) -> Result<LeaderRecord, LeaseError> {
        // An opaque compatibility operation may mutate before returning any
        // epoch. Mark that uncertainty before invoking it, not at completion.
        acquisition.begin_mutation(None)?;
        let result = self.acquire_leadership_with_minimum_epoch(holder_id, minimum_epoch);
        match result {
            Ok(record) => {
                acquisition.track_owner(record.epoch);
                Ok(record)
            }
            Err(error) => Err(error),
        }
    }

    /// Read the current leader record from storage (non-locking).
    fn read_current(&self) -> Result<Option<LeaderRecord>, LeaseError>;

    fn read_current_with_timeout(
        &self,
        _timeout: Duration,
    ) -> Result<Option<LeaderRecord>, LeaseError> {
        self.read_current()
    }

    /// Read this writer's persistent cloud FORMAT migration gate.
    fn read_format_migration_gate(
        &self,
        _holder_id: &str,
        _epoch: u64,
        _timeout: Duration,
    ) -> Result<Option<CloudFormatMigrationGate>, LeaseError> {
        Err(LeaseError::Internal(
            "leader store does not support cloud FORMAT migration gates".into(),
        ))
    }

    /// Conditionally install the pending v9-to-v10 compatibility gate while
    /// the selected cloud pointer still names the exact v9 predecessor.
    fn install_format_10_pending(
        &self,
        _holder_id: &str,
        _epoch: u64,
        _pending: CloudFormatMigrationPending,
        _timeout: Duration,
    ) -> Result<(), LeaseError> {
        Err(LeaseError::Internal(
            "leader store does not support cloud FORMAT migration gates".into(),
        ))
    }

    /// Finalize the pending migration after the current pointer selects the
    /// exact candidate recorded by its durable pending gate.
    fn activate_format_10_gate(
        &self,
        _holder_id: &str,
        _epoch: u64,
        _migration_id: &str,
        _candidate: &CloudMetadataGeneration,
        _timeout: Duration,
    ) -> Result<(), LeaseError> {
        Err(LeaseError::Internal(
            "leader store does not support cloud FORMAT migration gates".into(),
        ))
    }

    /// Read the committed cloud control-metadata generation from its authority.
    ///
    /// Stores without a provider-backed metadata authority fail closed.
    fn read_committed_metadata(&self, _timeout: Duration) -> Result<CloudMetadataHead, LeaseError> {
        Err(LeaseError::Internal(
            "leader store does not support cloud metadata authority".to_string(),
        ))
    }

    /// Writer-scoped metadata admission. Provider stores may use a pointer
    /// identity cached under an acquired monotonic lease; the final pointer
    /// CAS must still reject a successor epoch claim.
    fn read_committed_metadata_for_writer(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<CloudMetadataHead, LeaseError> {
        self.validate_metadata_epoch_with_timeout(holder_id, epoch, timeout)?;
        self.read_committed_metadata(timeout)
    }

    fn validate_metadata_epoch_with_timeout(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.validate_epoch_with_timeout(holder_id, epoch, timeout)
    }

    /// Commit a complete immutable generation through the metadata pointer CAS.
    ///
    /// The caller must upload and verify every referenced immutable body first.
    /// Acquisition must claim this same pointer before activating a writer;
    /// publication checks that claim's epoch and owner as well as its identity.
    fn publish_committed_metadata(
        &self,
        _holder_id: &str,
        _expected_epoch: u64,
        _expected_previous: Option<&CloudMetadataGeneration>,
        _generation: CloudMetadataGeneration,
        _timeout: Duration,
    ) -> Result<(), LeaseError> {
        Err(LeaseError::Internal(
            "leader store does not support cloud metadata publication".to_string(),
        ))
    }

    /// Renew backend-specific leadership validity for the current holder.
    ///
    /// Stores that do not manage renewable leases retain the default
    /// fail-closed implementation.
    fn renew_leadership(&self, _holder_id: &str, _expected_epoch: u64) -> Result<(), LeaseError> {
        Err(LeaseError::RenewalFailed(
            "leader store does not support lease renewal".to_string(),
        ))
    }

    /// Release leadership only if the supplied holder and epoch still own it.
    fn release_leadership(&self, _holder_id: &str, _expected_epoch: u64) -> Result<(), LeaseError> {
        Err(LeaseError::Internal(
            "leader store does not support lease release".to_string(),
        ))
    }

    /// As [`Self::release_leadership`], for a caller that cannot wait for the
    /// store's own time limit. Stores without provider requests ignore it.
    fn release_leadership_within(
        &self,
        holder_id: &str,
        expected_epoch: u64,
        _timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.release_leadership(holder_id, expected_epoch)
    }

    /// Apply the lease takeover clock-skew allowance used by this store.
    fn set_clock_skew_tolerance(&self, _tolerance: Duration) -> Result<(), LeaseError> {
        Err(LeaseError::Internal(
            "leader store does not support clock-skew configuration".to_string(),
        ))
    }

    #[cfg(test)]
    fn read_test_coordination_document(&self) -> Result<Option<String>, LeaseError> {
        Err(LeaseError::Internal(
            "leader store has no test coordination document".to_string(),
        ))
    }

    #[cfg(test)]
    fn write_test_coordination_document(&self, _content: &str) -> Result<(), LeaseError> {
        Err(LeaseError::Internal(
            "leader store has no test coordination document".to_string(),
        ))
    }

    /// Convenience: read current record and verify both the epoch and the
    /// expected holder still own it.
    ///
    /// Comparing `epoch` alone is not sufficient fencing: under the
    /// epoch-CAS acquisition protocol two legitimate holders never share one
    /// epoch through conforming writers alone, but `holder_id` is the
    /// defense against what that protocol doesn't cover — a tampered or
    /// externally rewritten leader record, a non-conforming writer sharing
    /// the directory, or a defect in another implementation's CAS logic.
    /// lsm-spec format/lease.md §5.1, §6 item 1.
    fn validate_epoch(
        &self,
        expected_holder_id: &str,
        expected_epoch: u64,
    ) -> Result<(), LeaseError> {
        match self.read_current()? {
            Some(rec) if rec.epoch == expected_epoch && rec.holder_id == expected_holder_id => {
                Ok(())
            }
            Some(rec) => Err(LeaseError::RenewalFailed(format!(
                "epoch/holder mismatch: expected holder={expected_holder_id} epoch={expected_epoch}, found holder={} epoch={}",
                rec.holder_id, rec.epoch
            ))),
            None => Err(LeaseError::RenewalFailed(
                "leader record missing".to_string(),
            )),
        }
    }

    /// Validate the current writer within a caller-supplied wait budget.
    ///
    /// Non-blocking and local stores may retain the default implementation.
    /// Provider-backed stores override this so their coordination read cannot
    /// outlive a runtime request's shared deadline.
    fn validate_epoch_with_timeout(
        &self,
        expected_holder_id: &str,
        expected_epoch: u64,
        _timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.validate_epoch(expected_holder_id, expected_epoch)
    }

    /// Validate once before admitting a logical WAL write group. Provider
    /// stores keep this remote proof at the group boundary instead of making
    /// one provider request for every physical append and ledger edit.
    fn validate_write_admission(
        &self,
        expected_holder_id: &str,
        expected_epoch: u64,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.validate_epoch_with_timeout(expected_holder_id, expected_epoch, timeout)
    }

    /// Refresh authority before a sync that was not preceded by a validated
    /// strict write group. The physical sync remains inside
    /// `with_writer_epoch`, which performs the final local or provider check.
    fn validate_epoch_before_sync(
        &self,
        expected_holder_id: &str,
        expected_epoch: u64,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.validate_epoch_with_timeout(expected_holder_id, expected_epoch, timeout)
    }

    /// Run one writer-owned storage effect only while this holder and epoch
    /// remain current. Stores with a local mutation lock override this to
    /// serialize the validation and effect with takeover; provider stores
    /// validate immediately before the local effect. Shared cloud publication
    /// still requires its own conditional commit at the provider boundary.
    fn with_writer_epoch(
        &self,
        expected_holder_id: &str,
        expected_epoch: u64,
        timeout: Duration,
        operation: &mut dyn FnMut(),
    ) -> Result<(), LeaseError> {
        self.validate_epoch_with_timeout(expected_holder_id, expected_epoch, timeout)?;
        operation();
        Ok(())
    }
}

/// Acquire leadership inside a shared deadline scope and resolve an
/// ambiguous mutation only when the store proves a definite rejection.
///
/// Stores may report a candidate epoch before submission. The candidate is
/// intentionally left to the caller for exact owner-token verification and
/// conditional cleanup.
pub fn acquire_leadership_with_minimum_epoch_within(
    store: &dyn LeaderStore,
    holder_id: &str,
    minimum_epoch: u64,
    scope: &cntryl_midge_core::common::DeadlineScope,
    on_cleanup_epoch: &mut dyn FnMut(u64),
) -> Result<LeaderRecord, LeaseError> {
    let mut acquisition = LeaderAcquisition::within(scope, on_cleanup_epoch);
    acquisition.check()?;
    let result = store.acquire_leadership_with_context(holder_id, minimum_epoch, &mut acquisition);
    acquisition.finish(result)
}

#[cfg(test)]
#[path = "acquisition_tests.rs"]
mod acquisition_tests;

#[cfg(test)]
mod checksum_tests {
    use super::{format_leader_record, parse_leader_record, LeaderRecord};

    fn sample_record() -> LeaderRecord {
        LeaderRecord {
            epoch: 42,
            holder_id: "node-a@host".to_string(),
            acquired_at: "2026-02-16T12:00:00Z".to_string(),
        }
    }

    #[test]
    fn should_roundtrip_record_with_checksum() {
        // Arrange
        let record = sample_record();

        // Act
        let serialized = format_leader_record(&record);
        let parsed = parse_leader_record(&serialized);

        // Assert
        assert!(serialized.contains("checksum: "), "{serialized}");
        assert_eq!(parsed, Some(record));
    }

    #[test]
    fn should_reject_record_when_checksum_mismatches_a_bit_flipped_epoch() {
        // Arrange: flip the epoch after the checksum was computed, as a
        // corrupted-on-disk bit-flip would — the value still parses as a
        // smaller-but-valid u64, so only the checksum can catch it.
        let record = sample_record();
        let serialized = format_leader_record(&record);
        let corrupted = serialized.replacen("epoch: 42\n", "epoch: 41\n", 1);

        // Act
        let parsed = parse_leader_record(&corrupted);

        // Assert
        assert_eq!(
            parsed, None,
            "a checksum mismatch must be treated as corrupt"
        );
    }

    #[test]
    fn should_reject_record_when_checksum_mismatches_a_corrupted_holder_id() {
        // Arrange
        let record = sample_record();
        let serialized = format_leader_record(&record);
        let corrupted =
            serialized.replacen("holder_id: node-a@host\n", "holder_id: node-x@host\n", 1);

        // Act
        let parsed = parse_leader_record(&corrupted);

        // Assert
        assert_eq!(parsed, None);
    }

    #[test]
    fn should_accept_record_with_no_checksum_field_for_backward_compatibility() {
        // Arrange: the pre-checksum on-disk format, so upgrade-in-place
        // doesn't reject an existing valid lease record.
        let legacy = "epoch: 7\nholder_id: legacy-holder\nacquired_at: 2026-01-01T00:00:00Z\n";

        // Act
        let parsed = parse_leader_record(legacy);

        // Assert
        assert_eq!(
            parsed,
            Some(LeaderRecord {
                epoch: 7,
                holder_id: "legacy-holder".to_string(),
                acquired_at: "2026-01-01T00:00:00Z".to_string(),
            })
        );
    }

    #[test]
    fn should_reject_record_with_unparseable_checksum_field() {
        // Arrange
        let record = sample_record();
        let serialized = format_leader_record(&record);
        let corrupted = serialized.replacen(
            &format!(
                "checksum: {}",
                crc32c::crc32c(
                    format!(
                        "epoch: {}\nholder_id: {}\nacquired_at: {}\n",
                        record.epoch, record.holder_id, record.acquired_at
                    )
                    .as_bytes(),
                )
            ),
            "checksum: not-a-number",
            1,
        );

        // Act
        let parsed = parse_leader_record(&corrupted);

        // Assert
        assert_eq!(parsed, None);
    }
}

#[cfg(test)]
mod lease_validity_tests {
    use super::{LeaseValidity, LeaseValidityState, REMAINING_CHECK_HOOK};
    use std::sync::{mpsc, Arc};
    use std::time::{Duration, Instant};

    #[test]
    fn should_capture_coherent_read_authority_while_renewal_mutex_is_held() {
        // Arrange
        let validity = Arc::new(LeaseValidity::new());
        let deadline = Instant::now() + Duration::from_secs(60);
        validity.activate(7, deadline).expect("activate");
        let writer_guard = validity.state.lock().unwrap();
        let reader = Arc::clone(&validity);
        let (completed, receiver) = mpsc::channel();

        // Act
        let worker = std::thread::spawn(move || {
            let snapshot = reader.snapshot();
            let valid = reader.remaining(7).is_ok();
            completed.send((snapshot, valid)).expect("report authority");
        });
        let captured = receiver.recv_timeout(Duration::from_secs(1));
        drop(writer_guard);
        worker.join().expect("authority reader");

        // Assert
        assert_eq!(
            captured.expect("read authority must not lock renewal"),
            (
                LeaseValidityState::Active {
                    epoch: 7,
                    valid_until: deadline
                },
                true
            )
        );
        validity.fence(7);
        assert_eq!(validity.snapshot(), LeaseValidityState::Fenced { epoch: 7 });
        validity.deactivate(7);
        assert_eq!(validity.snapshot(), LeaseValidityState::Inactive);
    }

    #[test]
    fn should_fence_only_current_expiry_when_acquisitions_change() {
        // Arrange
        let validity = LeaseValidity::new();
        validity
            .activate(7, Instant::now() + Duration::from_secs(10))
            .expect("activate lease");

        // Act: an old observer cannot invalidate another acquisition.
        validity.deactivate(7);
        assert!(!validity.fence_if_expired(7));
        let deadline = Instant::now() + Duration::from_secs(10);
        validity.activate(8, deadline).expect("acquire next epoch");
        assert!(!validity.fence_if_expired(7));
        assert!(!validity.fence_if_expired(8));

        // Assert: genuine expiry remains terminal and cannot be renewed.
        assert_eq!(
            validity.snapshot(),
            LeaseValidityState::Active {
                epoch: 8,
                valid_until: deadline,
            }
        );
        validity.expire_for_test();
        assert!(validity.fence_if_expired(8));
        assert_eq!(validity.snapshot(), LeaseValidityState::Fenced { epoch: 8 });
        assert!(validity.advance(8, deadline).is_err());
        assert!(validity.remaining(8).is_err());
    }

    #[test]
    fn should_preserve_renewed_validity_when_expiry_check_resumes_with_stale_snapshot() {
        // Arrange: pause a checker before its authoritative state check,
        // then renew this epoch before the original deadline.
        let validity = Arc::new(LeaseValidity::new());
        let old_deadline = Instant::now() + Duration::from_secs(1);
        validity.activate(7, old_deadline).expect("activate lease");
        let (snapshot_tx, snapshot_rx) = mpsc::sync_channel(1);
        let (resume_tx, resume_rx) = mpsc::sync_channel(1);
        let checker = {
            let validity = Arc::clone(&validity);
            std::thread::spawn(move || {
                REMAINING_CHECK_HOOK.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        snapshot_tx.send(()).expect("announce pending check");
                        resume_rx
                            .recv_timeout(Duration::from_secs(5))
                            .expect("resume stale checker");
                    }));
                });
                validity.remaining(7)
            })
        };
        snapshot_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("checker entered validity check");
        let renewed_deadline = Instant::now() + Duration::from_secs(10);
        validity
            .advance(7, renewed_deadline)
            .expect("renew while old deadline is still live");

        // Act: the checker resumes after its observed deadline has passed,
        // although the same acquisition is valid until the renewed deadline.
        std::thread::sleep(old_deadline.saturating_duration_since(Instant::now()));
        resume_tx.send(()).expect("resume checker after old expiry");
        let remaining = checker.join().expect("checker thread");

        // Assert
        assert!(
            remaining.is_ok(),
            "a timely renewal must survive an old expiry observation: {remaining:?}"
        );
        assert_eq!(
            validity.snapshot(),
            LeaseValidityState::Active {
                epoch: 7,
                valid_until: renewed_deadline,
            },
            "stale observation must not fence the renewed epoch"
        );
    }
}
