use cntryl_midge_core::{MidgeError, MidgeResult};
use std::time::Duration;

const DEFAULT_CLOUD_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(60);

/// Backoff for a sealed WAL object that can be verified before retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalUploadRetryPolicy {
    pub base_delay: Duration,
    pub max_delay: Duration,
}

impl WalUploadRetryPolicy {
    /// Double the delay for each successive failure up to the configured cap.
    #[must_use]
    pub fn delay_after(self, failures: u32) -> Duration {
        let doublings = failures.saturating_sub(1).min(16);
        self.base_delay
            .saturating_mul(1 << doublings)
            .min(self.max_delay)
    }
}

impl Default for WalUploadRetryPolicy {
    fn default() -> Self {
        Self {
            base_delay: Duration::from_millis(50),
            max_delay: Duration::from_secs(1),
        }
    }
}

/// Bounded transient retries. Mutation replay requires an independent
/// provider or caller reconciliation proof even when retries are configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloudRetryPolicy {
    pub max_retries: u32,
    pub base_delay: Duration,
}

impl Default for CloudRetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 3,
            base_delay: Duration::from_millis(50),
        }
    }
}

impl CloudRetryPolicy {
    #[cfg(any(
        feature = "cloud-aws",
        feature = "cloud-azure",
        feature = "cloud-gcp",
        feature = "cloud-oci"
    ))]
    pub(crate) fn delay(self, attempt: u32) -> Duration {
        let ceiling = self.base_delay.saturating_mul(1 << attempt.min(4));
        let nanos = u64::try_from(ceiling.as_nanos()).unwrap_or(u64::MAX);
        Duration::from_nanos(rand::random_range(0..=nanos))
    }
}

/// Cloud-backed write tuning used by database open options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudWritePolicy {
    /// Transient read and reconciled immutable-publication retry budget.
    pub transient_retry: CloudRetryPolicy,
    /// Immutable WAL uploads may run concurrently; catalog commits stay serial.
    pub wal_upload_concurrency: usize,
    /// Memory that running WAL uploads share: retained bodies, provider
    /// copies and fallback verification workspace. An upload waits until
    /// earlier ones free what it needs. A segment too large for all of it is
    /// sent in parts; a store that takes only whole objects gets it with no
    /// other upload beside it, and that one upload exceeds this limit.
    pub wal_upload_memory_bytes: usize,
    /// Flush a column family whose active memtable started this many WAL
    /// segments ago, bounding the cloud WAL catalog. Local mode bounds WAL
    /// retention in bytes instead (four memtable flush triggers' worth).
    pub eventual_flush_segment_gap: u64,
    pub wal_seal_min_segment_bytes: usize,
    pub wal_seal_max_flush_delay: Duration,
    pub wal_seal_max_pending_writes: usize,
}

impl Default for CloudWritePolicy {
    fn default() -> Self {
        Self {
            transient_retry: CloudRetryPolicy::default(),
            wal_upload_concurrency: 4,
            wal_upload_memory_bytes: 256 * 1024 * 1024,
            eventual_flush_segment_gap: 128,
            wal_seal_min_segment_bytes: 16 * 1024 * 1024,
            wal_seal_max_flush_delay: Duration::from_millis(500),
            wal_seal_max_pending_writes: 10_000,
        }
    }
}

impl CloudWritePolicy {
    pub fn validate(&self) -> MidgeResult<()> {
        if !(1..=64).contains(&self.wal_upload_concurrency) || self.wal_upload_memory_bytes == 0 {
            return Err(MidgeError::InvalidArgument(
                "cloud WAL uploads need 1..=64 workers and a nonzero memory budget".into(),
            ));
        }
        if self.eventual_flush_segment_gap == 0 {
            return Err(MidgeError::InvalidArgument(
                "eventual-flush segment gap must be greater than zero".to_string(),
            ));
        }
        if self.wal_seal_min_segment_bytes == 0 {
            return Err(MidgeError::InvalidArgument(
                "cloud WAL seal minimum segment bytes must be greater than zero".to_string(),
            ));
        }
        if self.wal_seal_max_flush_delay.is_zero() {
            return Err(MidgeError::InvalidArgument(
                "cloud WAL seal maximum flush delay must be greater than zero".to_string(),
            ));
        }
        if self.wal_seal_max_pending_writes == 0 {
            return Err(MidgeError::InvalidArgument(
                "cloud WAL seal maximum pending writes must be greater than zero".to_string(),
            ));
        }
        Ok(())
    }
}

/// Cloud storage and shutdown controls owned by the cloud subsystem.
#[derive(Debug, Clone)]
pub struct CloudWritePolicyConfig {
    pub policy: CloudWritePolicy,
    pub shutdown_drain_timeout: Duration,
    pub local_storage_budget_bytes: Option<u64>,
}

impl Default for CloudWritePolicyConfig {
    fn default() -> Self {
        Self {
            policy: CloudWritePolicy::default(),
            shutdown_drain_timeout: DEFAULT_CLOUD_SHUTDOWN_DRAIN_TIMEOUT,
            local_storage_budget_bytes: None,
        }
    }
}

impl CloudWritePolicyConfig {
    pub fn set_policy(&mut self, policy: CloudWritePolicy) {
        self.policy = policy;
    }
}
