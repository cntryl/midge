//! Write options for explicit durability control
//!
//! Provides explicit control over write durability semantics.
//! Callers must always specify durability policy - there is intentionally no
//! `Default` implementation.

use std::time::Duration;

/// Write options - MUST be explicitly provided for all commits
///
/// Deliberately no `Default` impl to force explicit choices.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteOptions {
    mode: WriteMode,
    admission_timeout: Option<Duration>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteMode {
    Policy(DurabilityPolicy),
    CloudBuffered,
}

/// Durability policy - explicit choices only
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurabilityPolicy {
    /// fsync immediately - full durability
    Sync,
    /// Write to OS buffer - fast but not durable on crash
    Buffered,
    /// Best-effort persistence - fastest but no durability on crash before flush
    /// Only use for bulk loads or testing
    BestEffort,
    /// Local visibility and cache fsync with asynchronous cloud publication.
    CloudAsync,
    /// Force immediate WAL seal + rotate + upload, then block until cloud upload
    /// completes.
    CloudStrict,
}

impl WriteOptions {
    fn with_policy(policy: DurabilityPolicy) -> Self {
        Self {
            mode: WriteMode::Policy(policy),
            admission_timeout: None,
        }
    }

    /// Create `WriteOptions` with Sync policy
    #[must_use]
    pub fn sync() -> Self {
        Self::with_policy(DurabilityPolicy::Sync)
    }

    /// Create `WriteOptions` with Buffered policy
    #[must_use]
    pub fn buffered() -> Self {
        Self::with_policy(DurabilityPolicy::Buffered)
    }

    /// Create `WriteOptions` with `BestEffort` policy
    ///
    /// Best-effort persistence: data written to memtable with no WAL overhead.
    /// Data is visible for reads and can be flushed to SST, but provides NO durability guarantee
    /// on engine crash before `flush_cf()` is called.
    ///
    /// # WARNING - Data Loss Risk
    /// - On engine crash before flush: data in memtable is lost
    /// - Should ONLY be used for non-critical setup phases (before measured workload)
    /// - NEVER use for production data or measured performance runs requiring durability
    /// - Recovery strategy: reload data from source (e.g., re-run load phase)
    ///
    /// # Safe Usage Pattern
    /// 1. Load initial dataset with `best_effort()` (setup phase - not measured)
    /// 2. Call `engine.flush_cf()` to persist loaded data to SST
    /// 3. Switch to `buffered()` or `sync()` for measured workload
    /// 4. If engine restarts, reload initial dataset from scratch
    ///
    /// # Cloud-backed storage
    /// The cloud durability frontier counts WAL records, so it says nothing
    /// about these commits. `Engine::wait_cloud_durable` reports one as durable
    /// once a flush that covers it is published. A `cloud_strict()` commit that
    /// only asserts values fails with a retryable `MidgeError::Busy` while its
    /// column family holds such commits unflushed.
    ///
    #[must_use]
    pub fn best_effort() -> Self {
        Self::with_policy(DurabilityPolicy::BestEffort)
    }

    /// Acknowledge a cloud-backed write after its local WAL append and visibility.
    ///
    /// The background seal syncs and uploads the WAL segment. A crash before
    /// the local sync can lose the write, and losing the cache before cloud
    /// publication can also lose it. Use for data that can be replayed.
    /// [`Engine::wait_cloud_durable`](crate::Engine::wait_cloud_durable) can
    /// confirm cloud durability later using the commit's sequence.
    #[must_use]
    pub fn cloud_buffered() -> Self {
        Self {
            mode: WriteMode::CloudBuffered,
            admission_timeout: None,
        }
    }

    /// Create `WriteOptions` with `CloudAsync` policy.
    ///
    /// Commits with writes wait for local WAL fsync, its exact recovery
    /// boundary and visibility. Cloud publication continues in the background.
    /// Losing the cache before publication can still lose the write.
    #[must_use]
    pub fn cloud_async() -> Self {
        Self::with_policy(DurabilityPolicy::CloudAsync)
    }

    /// Create `WriteOptions` with `CloudStrict` policy.
    ///
    /// Forces immediate WAL seal + rotate + cloud upload, then blocks until
    /// upload completes. Use ONLY when cloud durability is explicitly required.
    /// `cloud_async()` waits for local durability and `cloud_buffered()` waits
    /// for the local append. Both upload in the background.
    #[must_use]
    pub fn cloud_strict() -> Self {
        Self::with_policy(DurabilityPolicy::CloudStrict)
    }

    /// Let a commit wait for room instead of failing at once.
    ///
    /// A commit that write pressure refuses is kept until there is room, and
    /// applied without a second attempt. When `timeout` passes first, it
    /// returns the usual [`MidgeError::WriteStall`](crate::MidgeError::WriteStall)
    /// and nothing of it applies later. A refusal that waiting cannot change is
    /// returned at once.
    ///
    /// Conflict checks and assertions are judged when the commit is applied, so
    /// a commit that waited can fail with `WriteConflict` because of a write
    /// made while it waited. Waiting commits of one column family are admitted
    /// in the order they were made and do not hold up other families. A commit
    /// without a timeout does not wait behind them.
    ///
    /// The timeout bounds the wait for admission only, not the commit's
    /// durability step.
    #[must_use]
    pub fn with_admission_timeout(mut self, timeout: Duration) -> Self {
        self.admission_timeout = Some(timeout);
        self
    }

    pub(crate) fn admission_timeout(&self) -> Option<Duration> {
        self.admission_timeout
    }

    /// Get the acknowledgment policy. Cloud-buffered writes report
    /// [`DurabilityPolicy::Buffered`] because they acknowledge after append.
    /// [`Self::is_cloud_buffered`] identifies the cloud-only option.
    #[must_use]
    pub fn policy(&self) -> DurabilityPolicy {
        match self.mode {
            WriteMode::Policy(policy) => policy,
            WriteMode::CloudBuffered => DurabilityPolicy::Buffered,
        }
    }

    /// Check if this is sync mode
    #[must_use]
    pub fn is_sync(&self) -> bool {
        matches!(self.policy(), DurabilityPolicy::Sync)
    }

    /// Check if using best-effort persistence (no durability guarantee)
    #[must_use]
    pub fn is_best_effort(&self) -> bool {
        matches!(self.policy(), DurabilityPolicy::BestEffort)
    }

    /// Whether this requests append acknowledgment on cloud-backed storage.
    #[must_use]
    pub fn is_cloud_buffered(&self) -> bool {
        matches!(self.mode, WriteMode::CloudBuffered)
    }

    /// Whether this requests the local durability boundary of [`Self::cloud_async`].
    #[must_use]
    pub fn is_cloud_async(&self) -> bool {
        matches!(self.policy(), DurabilityPolicy::CloudAsync)
    }

    /// Check if this requires strict cloud durability
    #[must_use]
    pub fn is_cloud_strict(&self) -> bool {
        matches!(self.policy(), DurabilityPolicy::CloudStrict)
    }

    /// Convert API-level durability policy to WAL-level durability policy.
    ///
    /// Maps the user-facing API durability choices to runtime WAL durability policies:
    /// - Sync and `CloudAsync` → Strict (one local fsync per group)
    /// - Buffered → Batched (periodic fsync)
    /// - `BestEffort` → `BestEffort` (skip WAL entirely)
    /// - `cloud_buffered()` and `cloud_strict()` use the same asynchronous
    ///   append path. Strict commit finalization waits for publication.
    pub(crate) fn to_wal_durability_policy(self) -> cntryl_midge_durability::wal::DurabilityPolicy {
        match self.mode {
            WriteMode::Policy(DurabilityPolicy::Sync | DurabilityPolicy::CloudAsync) => {
                cntryl_midge_durability::wal::DurabilityPolicy::Strict
            }
            WriteMode::Policy(DurabilityPolicy::Buffered) => {
                cntryl_midge_durability::wal::DurabilityPolicy::Batched
            }
            WriteMode::Policy(DurabilityPolicy::BestEffort) => {
                cntryl_midge_durability::wal::DurabilityPolicy::BestEffort
            }
            WriteMode::CloudBuffered | WriteMode::Policy(DurabilityPolicy::CloudStrict) => {
                cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync
            }
        }
    }
}

pub(crate) fn effective_wal_durability_policy(
    cloud_mode: bool,
    opts: WriteOptions,
) -> cntryl_midge_core::common::MidgeResult<cntryl_midge_durability::wal::DurabilityPolicy> {
    use cntryl_midge_core::common::MidgeError;
    match (cloud_mode, opts.mode) {
        (true, WriteMode::Policy(DurabilityPolicy::Sync | DurabilityPolicy::Buffered)) => {
            Err(MidgeError::InvalidArgument(
                "sync() and buffered() are local-only; use cloud_buffered(), cloud_async(), or cloud_strict() for cloud-backed storage".into(),
            ))
        }
        (false, WriteMode::CloudBuffered | WriteMode::Policy(DurabilityPolicy::CloudAsync | DurabilityPolicy::CloudStrict)) => {
            Err(MidgeError::InvalidArgument(
                "cloud_buffered(), cloud_async(), and cloud_strict() require cloud-backed storage".into(),
            ))
        }
        _ => Ok(opts.to_wal_durability_policy()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_map_every_local_write_option_to_expected_wal_policy_given_local_storage_when_committing(
    ) {
        // Arrange
        let options = [
            (
                WriteOptions::sync(),
                cntryl_midge_durability::wal::DurabilityPolicy::Strict,
            ),
            (
                WriteOptions::buffered(),
                cntryl_midge_durability::wal::DurabilityPolicy::Batched,
            ),
            (
                WriteOptions::best_effort(),
                cntryl_midge_durability::wal::DurabilityPolicy::BestEffort,
            ),
        ];

        // Act
        let mapped = options.map(|(opts, _)| effective_wal_durability_policy(false, opts));

        // Assert
        for ((_, expected), actual) in options.into_iter().zip(mapped) {
            assert_eq!(actual.expect("local option should be accepted"), expected);
        }
    }

    #[test]
    fn should_reject_sync_buffered_options_given_cloud_storage_when_committing() {
        // Arrange
        let options = [WriteOptions::sync(), WriteOptions::buffered()];

        // Act
        let errors = options.map(|opts| effective_wal_durability_policy(true, opts));

        // Assert
        assert!(errors.into_iter().all(|result| result.is_err()));
    }

    #[test]
    fn should_reject_cloud_options_given_local_storage_when_committing() {
        // Arrange
        let options = [
            WriteOptions::cloud_buffered(),
            WriteOptions::cloud_async(),
            WriteOptions::cloud_strict(),
        ];

        // Act
        let errors = options.map(|opts| effective_wal_durability_policy(false, opts));

        // Assert
        assert!(errors.into_iter().all(|result| result.is_err()));
    }
}
