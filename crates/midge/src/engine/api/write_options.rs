//! How much of a write is guaranteed when its commit returns.

use cntryl_midge_durability::wal::DurabilityPolicy;
use std::time::Duration;

/// When a commit becomes safe, which every commit has to choose: there is
/// intentionally no `Default`.
///
/// The three levels mean the same on every storage, and each is as safe as
/// that storage can make it.
///
/// | Level | Safe when | Lost by |
/// |---|---|---|
/// | [`Self::strict`] | the commit returns | losing the disk of a local database |
/// | [`Self::buffered`] | the WAL is synced, and on cloud uploaded, soon after | a crash before that |
/// | [`Self::best_effort`] | its memtable is flushed | a crash before that |
///
/// An in-memory database keeps nothing after it closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteOptions {
    level: Level,
    admission_timeout: Option<Duration>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Level {
    Strict,
    Buffered,
    BestEffort,
    #[cfg(any(feature = "internal-testing", test))]
    CacheSynced,
}

impl WriteOptions {
    fn with_level(level: Level) -> Self {
        Self {
            level,
            admission_timeout: None,
        }
    }

    /// The write is safe when the commit returns.
    ///
    /// On local storage it is synced to the disk, so it survives a crash or a
    /// power loss but not losing the disk. On cloud storage it is uploaded, so
    /// it also survives losing the machine.
    #[must_use]
    pub fn strict() -> Self {
        Self::with_level(Level::Strict)
    }

    /// The write is logged, and becomes safe soon after the commit returns.
    ///
    /// The engine syncs the log, and on cloud storage uploads it, in the
    /// background. A crash before that can lose the latest writes, but
    /// never an earlier one and keep a later one. On cloud storage
    /// [`Engine::wait_cloud_durable`](crate::Engine::wait_cloud_durable) waits
    /// for the upload.
    #[must_use]
    pub fn buffered() -> Self {
        Self::with_level(Level::Buffered)
    }

    /// The write is not logged, and becomes safe only when its memtable is
    /// flushed. A crash before that loses it.
    #[must_use]
    pub fn best_effort() -> Self {
        Self::with_level(Level::BestEffort)
    }

    /// Sync the open segment of a cloud database's cache without uploading it,
    /// as `cloud_async()` did before 0.13.0. Recovery still meets such caches.
    #[cfg(any(feature = "internal-testing", test))]
    #[doc(hidden)]
    #[must_use]
    pub fn cache_synced_for_testing() -> Self {
        Self::with_level(Level::CacheSynced)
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

    pub(crate) fn is_strict(self) -> bool {
        self.level == Level::Strict
    }

    pub(crate) fn is_best_effort(self) -> bool {
        self.level == Level::BestEffort
    }

    /// On cloud storage a strict commit is logged like a buffered one, and
    /// then waits for the upload.
    pub(crate) fn wal_policy(self, cloud_mode: bool) -> DurabilityPolicy {
        match (self.level, cloud_mode) {
            (Level::BestEffort, _) => DurabilityPolicy::BestEffort,
            (Level::Strict | Level::Buffered, true) => DurabilityPolicy::CloudAsync,
            (Level::Strict, false) => DurabilityPolicy::Strict,
            (Level::Buffered, false) => DurabilityPolicy::Batched,
            #[cfg(any(feature = "internal-testing", test))]
            (Level::CacheSynced, _) => DurabilityPolicy::Strict,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_choose_the_log_policy_when_storage_is_local_or_cloud() {
        // Arrange
        let cases = [
            (
                WriteOptions::strict(),
                DurabilityPolicy::Strict,
                DurabilityPolicy::CloudAsync,
            ),
            (
                WriteOptions::buffered(),
                DurabilityPolicy::Batched,
                DurabilityPolicy::CloudAsync,
            ),
            (
                WriteOptions::best_effort(),
                DurabilityPolicy::BestEffort,
                DurabilityPolicy::BestEffort,
            ),
        ];

        for (options, local, cloud) in cases {
            // Act
            let chosen = (options.wal_policy(false), options.wal_policy(true));

            // Assert
            assert_eq!(chosen, (local, cloud), "{options:?}");
        }
    }
}
