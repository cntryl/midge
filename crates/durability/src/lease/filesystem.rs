//! Filesystem-based primary lease using CAS-via-rename leader records.
//!
//! This implementation uses a persistent leader record (`.midge_leader`) that
//! contains a monotonically increasing epoch, holder identity, and a
//! timestamp.  Leadership is acquired via atomic rename (CAS-via-rename)
//! on filesystems providing atomic rename and process-owned exclusive locks.
//!
//! ## Safety guarantees
//!
//! - **Fencing token**: Every leader gets a strictly increasing epoch
//! - **CAS semantics**: Two simultaneous acquirers — exactly one wins
//! - **Writer effect fencing**: exclusive filesystem locks serialize physical
//!   writes with lease transitions and release automatically on process exit
//!
//! ## Limitations
//!
//! - Requires a writable filesystem (not suitable for read-only media)
//! - Requires shared exclusive locks that are released when their owner exits
//! - Leader record is a small file; no built-in expiry without heartbeat
//! - Nothing proves that the process behind an unexpired record is gone, so a
//!   restart after a crash waits for the lease TTL plus the clock-skew
//!   tolerance. Only a clean release allows an immediate takeover.

use super::clock::LeaseClock;
use super::fs_leader_store::FsLeaderStore;
use super::handoff::HandoffStore;
use super::traits::{
    LeaderRecord, LeaderStore, LeaseError, LeaseGuard, LeaseValidity, PrimaryLease,
};
use cntryl_midge_core::common::time::calendar::parse_rfc3339;
use cntryl_midge_core::io::Fs;
#[cfg(any(test, feature = "internal-testing"))]
use cntryl_midge_core::io::{MockFs, RealFs};
#[cfg(any(test, feature = "internal-testing"))]
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[cfg(any(test, feature = "internal-testing"))]
const DEFAULT_TTL_SECS: u64 = 30;

/// Per-process counter that tells the engines of one process apart in a
/// `holder_id`. Uniqueness comes from its random part, see [`new_holder_id`].
static LEASE_INSTANCE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// A holder id that no other lease instance shares, in this process or in any
/// other. Containers often run the application as process 1 and can report the
/// same hostname, and every process counts its instances from zero, so those
/// three values only help an operator to find the holder. Equality of holder
/// ids lets an instance take its own record back without waiting, so it must
/// never match by accident.
fn new_holder_id(process: u32, instance: u64, hostname: &str) -> String {
    format!(
        "{process}.{instance}.{}@{hostname}",
        uuid::Uuid::new_v4().simple()
    )
}

/// Filesystem-based lease backed by a CAS-via-rename leader store.
pub struct FileSystemLease {
    assigned_epoch: Option<u64>,
    leader_store: Arc<FsLeaderStore>,
    holder_id: String,
    acquired: AtomicBool,
    /// Epoch obtained during the most recent successful acquisition.
    acquired_epoch: AtomicU64,
    validity: Arc<LeaseValidity>,
    ttl: Duration,
    clock_skew_tolerance: Duration,
    /// Judges whether another holder's record is stale.
    clock: LeaseClock,
}

impl FileSystemLease {
    /// Create a new filesystem lease for the given database path.
    ///
    /// # Arguments
    /// * `db_path` - Path to the database directory
    /// * `use_mock_fs` - If true, uses `MockFs` (for in-memory mode); otherwise uses `RealFs`
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn new(db_path: &Path, use_mock_fs: bool) -> Result<Self, LeaseError> {
        Self::new_with_ttl_and_clock_skew_tolerance(
            db_path,
            use_mock_fs,
            Duration::from_secs(DEFAULT_TTL_SECS),
            Duration::from_secs(DEFAULT_TTL_SECS / 2),
        )
    }

    #[cfg(any(test, feature = "internal-testing"))]
    pub fn new_with_ttl_and_clock_skew_tolerance(
        db_path: &Path,
        use_mock_fs: bool,
        ttl: Duration,
        clock_skew_tolerance: Duration,
    ) -> Result<Self, LeaseError> {
        let fs: Arc<dyn Fs> = if use_mock_fs {
            Arc::new(MockFs::new())
        } else {
            let realfs = RealFs::new(db_path).map_err(|e| LeaseError::IoError(e.to_string()))?;
            Arc::new(realfs)
        };
        Ok(Self::with_root(
            fs,
            ttl,
            clock_skew_tolerance,
            LeaseClock::default(),
        ))
    }

    /// A lease whose coordination files live in the database `root`, timed
    /// by `clock`.
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn with_root(
        root: Arc<dyn Fs>,
        ttl: Duration,
        clock_skew_tolerance: Duration,
        clock: LeaseClock,
    ) -> Self {
        Self::with_root_and_timeout(
            root,
            ttl,
            clock_skew_tolerance,
            clock,
            cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT,
        )
    }

    /// Construct a lease with the configured storage budget for transitions.
    pub fn with_root_and_timeout(
        root: Arc<dyn Fs>,
        ttl: Duration,
        clock_skew_tolerance: Duration,
        clock: LeaseClock,
        storage_io_timeout: Duration,
    ) -> Self {
        let fs = root;
        let instance = LEASE_INSTANCE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let holder_id = new_holder_id(
            std::process::id(),
            instance,
            &hostname::get()
                .unwrap_or_else(|_| std::ffi::OsString::from("unknown"))
                .to_string_lossy(),
        );

        let leader_store = Arc::new(FsLeaderStore::with_timeout(
            fs,
            clock.clone(),
            storage_io_timeout,
        ));

        Self {
            leader_store,
            holder_id,
            acquired: AtomicBool::new(false),
            assigned_epoch: None,
            acquired_epoch: AtomicU64::new(0),
            validity: Arc::new(LeaseValidity::new()),
            ttl,
            clock_skew_tolerance,
            clock,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_with_fs_for_test(fs: Arc<dyn Fs>, ttl: Duration) -> Self {
        Self::with_root(fs, ttl, ttl / 2, LeaseClock::default())
    }

    fn validate_takeover_record(
        &self,
        existing: Option<&LeaderRecord>,
        report_takeover: bool,
    ) -> Result<(), LeaseError> {
        let Some(existing) = existing else {
            return Ok(());
        };
        super::handoff::validate_generation(&existing.holder_id, &self.holder_id)?;
        // Every lease instance has its own id, so this record is ours.
        if existing.holder_id == self.holder_id {
            return Ok(());
        }

        let acquired_at = parse_rfc3339(&existing.acquired_at).ok_or_else(|| {
            LeaseError::Indeterminate(format!(
                "leader timestamp is invalid; ownership is ambiguous (holder: {}, epoch: {})",
                existing.holder_id, existing.epoch
            ))
        })?;
        let signed_age = self.clock.now() - acquired_at;
        if signed_age.is_negative() {
            return Err(LeaseError::Indeterminate(format!(
                "leader timestamp is in the future; ownership is ambiguous (holder: {}, epoch: {})",
                existing.holder_id, existing.epoch
            )));
        }
        let age = signed_age.unsigned_abs();
        let stale_after = self.ttl.saturating_add(self.clock_skew_tolerance);
        if age < stale_after {
            return Err(LeaseError::AcquisitionFailed(format!(
                "another Midge instance is already running against this storage \
                 (holder: {}, epoch: {}, acquired {}s ago)",
                existing.holder_id,
                existing.epoch,
                age.as_secs()
            )));
        }
        if report_takeover && existing.acquired_at != super::fs_leader_store::RELEASED_TIMESTAMP {
            tracing::warn!(
                old_holder = %existing.holder_id,
                old_epoch = existing.epoch,
                age_secs = age.as_secs(),
                "taking over stale leader record (previous holder likely crashed)"
            );
        }
        Ok(())
    }

    pub fn lease_validity(&self) -> Arc<LeaseValidity> {
        Arc::clone(&self.validity)
    }

    pub(crate) fn store(&self) -> Arc<FsLeaderStore> {
        self.leader_store.clone()
    }

    /// Bind the deployment label before the journal shares the fence.
    pub(crate) fn configure_journal(
        &mut self,
        owner: [u8; 16],
        deployment: Option<u64>,
        assigned: Option<u64>,
    ) -> Result<(), LeaseError> {
        let store = Arc::get_mut(&mut self.leader_store)
            .ok_or_else(|| LeaseError::Internal("journal lease already shared".into()))?;
        store.set_deployment(deployment);
        self.holder_id = store.journal_holder(owner);
        self.assigned_epoch = assigned;
        Ok(())
    }

    /// Validate the admitted storage generation under the same effect lock
    /// as the takeover check, before writing a new leader record.
    pub(crate) fn acquire_checked(
        self: Arc<Self>,
        minimum_epoch: u64,
        scope: Option<&cntryl_midge_core::common::DeadlineScope>,
        validate_storage: impl FnOnce() -> Result<(), LeaseError>,
    ) -> Result<LeaseGuard, LeaseError> {
        if let Some(scope) = scope {
            scope
                .check("filesystem primary lease acquisition")
                .map_err(super::traits::scope_lease_error)?;
        }
        if self.acquired.load(Ordering::Acquire) {
            return Err(LeaseError::AlreadyAcquired(
                "lease already acquired by this instance".to_string(),
            ));
        }

        // Reject an ordinary second open before it takes the writer-effect
        // lock. The locked check below closes the race with a concurrent
        // acquisition; the early read keeps a failed open from delaying the
        // live writer's next WAL effect.
        let observed = match scope {
            Some(scope) => self
                .leader_store
                .read_current_with_timeout(scope.deadline().remaining())?,
            None => self.leader_store.read_current()?,
        };
        self.validate_takeover_record(observed.as_ref(), false)?;

        // The validation closure's own error variant (Indeterminate for an
        // unparseable/ambiguous record, AcquisitionFailed for confirmed
        // contention) propagates verbatim — it must not be collapsed into a
        // single blanket variant here, or every distinction made below would
        // be silently discarded.
        // Other nodes time takeover from the wall-clock stamp the store takes
        // before its write, so local validity is anchored before it too;
        // counting a slow fsync or rename here would outlive the record.
        let valid_until = std::time::Instant::now()
            .checked_add(self.ttl())
            .ok_or_else(|| {
                LeaseError::Internal(
                    "filesystem lease TTL exceeds the monotonic clock range".into(),
                )
            })?;
        let record = if let Some(epoch) = self.assigned_epoch {
            if epoch <= minimum_epoch {
                return Err(LeaseError::Indeterminate(
                    "assigned epoch fails durable WAL epoch floor".into(),
                ));
            }
            let current = observed.as_ref().ok_or_else(|| {
                LeaseError::AcquisitionFailed("assigned filesystem lease is missing".into())
            })?;
            let acquired = parse_rfc3339(&current.acquired_at).ok_or_else(|| {
                LeaseError::Indeterminate("invalid assigned lease timestamp".into())
            })?;
            let age = Duration::try_from(self.clock.now() - acquired).map_err(|_| {
                LeaseError::Indeterminate("assigned lease timestamp lies in the future".into())
            })?;
            if current.holder_id != self.holder_id || current.epoch != epoch || age >= self.ttl {
                return Err(LeaseError::AcquisitionFailed(
                    "filesystem lease reservation changed or expired".into(),
                ));
            }
            // The assignment reserves a writer identity, not the files
            // recovered by the candidate before it observed this record.
            validate_storage()?;
            if let Some(scope) = scope {
                scope
                    .begin_ambiguous_mutation("claim assigned filesystem writer lease")
                    .map_err(super::traits::scope_lease_error)?;
            }
            self.leader_store.accept(
                &self.holder_id,
                epoch,
                scope
                    .map_or(self.ttl, |s| s.deadline().remaining())
                    .min(self.ttl.saturating_sub(age)),
            )?
        } else {
            self.acquire_record(minimum_epoch, scope, validate_storage)?
        };

        let epoch = record.epoch;
        if let Err(error) = self.validity.activate(epoch, valid_until) {
            return Err(self.cleanup_failed_acquisition(epoch, scope, error));
        }
        self.acquired_epoch.store(epoch, Ordering::Release);
        self.acquired.store(true, Ordering::Release);

        tracing::info!(
            holder_id = %self.holder_id,
            epoch = epoch,
            "primary lease acquired via leader store"
        );

        let guard = LeaseGuard::for_lease(self);
        if let Some(scope) = scope {
            scope.resolve_ambiguous_mutation();
            scope
                .check("confirmed filesystem primary lease acquisition")
                .map_err(super::traits::scope_lease_error)?;
        }
        Ok(guard)
    }

    fn acquire_record(
        &self,
        minimum_epoch: u64,
        scope: Option<&cntryl_midge_core::common::DeadlineScope>,
        validate_storage: impl FnOnce() -> Result<(), LeaseError>,
    ) -> Result<LeaderRecord, LeaseError> {
        let check = |existing: Option<&LeaderRecord>| {
            self.validate_takeover_record(existing, true)?;
            validate_storage()
        };
        let Some(scope) = scope else {
            return self
                .leader_store
                .acquire_leadership_after_validation_and_publish(
                    &self.holder_id,
                    check,
                    |_| Ok(()),
                    minimum_epoch,
                )
                .inspect_err(|_| self.release_failed_acquisition());
        };
        let mut cleanup_epoch = None;
        let result = {
            let mut observe = |epoch| cleanup_epoch = Some(epoch);
            let mut acquisition = super::traits::LeaderAcquisition::within(scope, &mut observe);
            let result = self
                .leader_store
                .acquire_leadership_after_validation_with_context(
                    &self.holder_id,
                    minimum_epoch,
                    &mut acquisition,
                    check,
                );
            acquisition.finish(result)
        };
        result.map_err(|error| match cleanup_epoch {
            Some(epoch) => self.cleanup_failed_acquisition(epoch, Some(scope), error),
            None => error,
        })
    }

    /// An untimed acquisition can fail after its record was published, for
    /// example while it reads the record back. Release that record, so that a
    /// retry does not have to wait for it. Holder ids are unique, so a record
    /// with this id is the one this instance wrote.
    fn release_failed_acquisition(&self) {
        let released = self.leader_store.read_current().and_then(|current| {
            current
                .filter(|record| record.holder_id == self.holder_id)
                .map_or(Ok(false), |record| {
                    self.leader_store
                        .release_if_owner(&self.holder_id, record.epoch)
                })
        });
        if let Err(error) = released {
            tracing::warn!(%error, "could not release the lease of a failed open; it expires at its TTL");
        }
    }

    fn cleanup_failed_acquisition(
        &self,
        epoch: u64,
        scope: Option<&cntryl_midge_core::common::DeadlineScope>,
        error: LeaseError,
    ) -> LeaseError {
        match self.leader_store.release_if_owner(&self.holder_id, epoch) {
            Ok(_) => {
                if let Some(scope) = scope {
                    scope.resolve_ambiguous_mutation();
                }
                error
            }
            Err(cleanup_error) => LeaseError::Indeterminate(format!(
                "filesystem acquisition failed ({error}) and exact-owner cleanup failed: {cleanup_error}"
            )),
        }
    }
}

impl PrimaryLease for FileSystemLease {
    fn configure_handoff(&mut self, holder: String, epoch: Option<u64>) -> Result<(), LeaseError> {
        self.holder_id = holder;
        self.assigned_epoch = epoch;
        Ok(())
    }
    fn retire_handoff(&self, epoch: u64) {
        if self.acquired_epoch.load(Ordering::Acquire) == epoch {
            self.acquired.store(false, Ordering::Release);
            self.acquired_epoch.store(0, Ordering::Release);
            self.validity.deactivate(epoch);
        }
    }
    fn try_acquire(self: Arc<Self>) -> Result<LeaseGuard, LeaseError> {
        self.try_acquire_with_minimum_epoch(0)
    }

    fn try_acquire_with_minimum_epoch(
        self: Arc<Self>,
        minimum_epoch: u64,
    ) -> Result<LeaseGuard, LeaseError> {
        self.acquire_checked(minimum_epoch, None, || Ok(()))
    }

    fn try_acquire_with_minimum_epoch_within(
        self: Arc<Self>,
        minimum_epoch: u64,
        scope: &cntryl_midge_core::common::DeadlineScope,
    ) -> Result<LeaseGuard, LeaseError> {
        self.acquire_checked(minimum_epoch, Some(scope), || Ok(()))
    }

    fn renew(&self) -> Result<(), LeaseError> {
        let our_epoch = self.acquired_epoch.load(Ordering::Acquire);
        let result = (|| {
            if !self.acquired.load(Ordering::Acquire) {
                return Err(LeaseError::RenewalFailed("lease not acquired".to_string()));
            }
            self.validity.remaining(our_epoch)?;
            let valid_until = std::time::Instant::now()
                .checked_add(self.ttl())
                .ok_or_else(|| {
                    LeaseError::RenewalFailed(
                        "filesystem lease TTL exceeds the monotonic clock range".into(),
                    )
                })?;
            self.leader_store
                .refresh_timestamp(&self.holder_id, our_epoch)
                .map_err(|error| match error {
                    // Another lease operation, for example the late release
                    // of a superseded writer, holds the mutation lock. That
                    // says nothing about who owns the lease, and the record
                    // was neither read nor written.
                    LeaseError::AcquisitionFailed(message) => LeaseError::Indeterminate(message),
                    other => other,
                })?;
            self.validity.advance(our_epoch, valid_until)
        })();
        if let Err(error) = result {
            if self
                .validity
                .is_transient_renewal_failure(&error, our_epoch)
            {
                return Err(error);
            }
            self.validity.fence(our_epoch);
            self.acquired.store(false, Ordering::Release);
            self.acquired_epoch.store(0, Ordering::Release);
            let _ = self
                .leader_store
                .release_if_owner(&self.holder_id, our_epoch);
            return Err(error);
        }
        Ok(())
    }

    fn release(&self) -> Result<(), LeaseError> {
        if !self.acquired.load(Ordering::Acquire) {
            return Ok(()); // Idempotent
        }

        let our_epoch = self.acquired_epoch.load(Ordering::Acquire);
        // The local writer stops accepting writes as soon as release is
        // requested, even if the record write below fails and the record is
        // left to expire at its TTL.
        self.validity.deactivate(our_epoch);
        if our_epoch > 0 {
            // Conditional release preserves a newer holder's record if this
            // lease was fenced between shutdown admission and release.
            //
            // On failure `acquired` and the epoch stay set: they are the
            // pending-release marker that lets a retry (see
            // `release_lease_bounded`) rewrite the record and that makes
            // `try_acquire` refuse until the release completes.
            self.leader_store
                .release_if_owner(&self.holder_id, our_epoch)?;
        }

        self.acquired.store(false, Ordering::Release);
        self.acquired_epoch.store(0, Ordering::Release);

        tracing::info!(
            holder_id = %self.holder_id,
            "primary lease released"
        );

        Ok(())
    }

    fn ttl(&self) -> Duration {
        self.ttl
    }

    fn holder_id(&self) -> String {
        self.holder_id.clone()
    }

    fn epoch(&self) -> u64 {
        self.acquired_epoch.load(Ordering::Acquire)
    }

    fn get_leader_store(&self) -> Option<Arc<dyn LeaderStore>> {
        Some(Arc::clone(&self.leader_store) as Arc<dyn LeaderStore>)
    }
}

#[cfg(test)]
mod tests {
    use super::super::traits::{format_leader_record, LeaderRecord};
    use super::*;
    use cntryl_midge_core::common::time::calendar::rfc3339;
    use time::{SignedDuration, UtcDateTime};

    #[test]
    fn should_refuse_an_assigned_lease_when_the_storage_cut_has_changed() {
        // Arrange
        let fs = Arc::new(cntryl_midge_core::io::MockFs::new());
        let mut lease = FileSystemLease::new_with_fs_for_test(fs, Duration::from_secs(30));
        let holder = format!("midge-handoff-v1/2/{}", uuid::Uuid::new_v4());
        let assigned = lease.store().acquire_leadership(&holder).unwrap();
        lease
            .configure_handoff(holder, Some(assigned.epoch))
            .unwrap();
        let lease = Arc::new(lease);

        // Act
        let result = lease.clone().acquire_checked(0, None, || {
            Err(LeaseError::AcquisitionFailed("selection changed".into()))
        });

        // Assert
        assert!(
            matches!(result, Err(LeaseError::AcquisitionFailed(reason)) if reason == "selection changed")
        );
        assert_eq!(lease.epoch(), 0);
        assert_eq!(lease.store().read_current().unwrap().unwrap(), assigned);
    }

    #[derive(Clone)]
    struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLogs {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    #[test]
    fn should_log_crash_takeover_only_when_previous_holder_did_not_release() {
        const CHILD: &str = "MIDGE_LEASE_TAKEOVER_LOG_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            // Tracing callsite interest is shared by the process. Isolate
            // the log capture from concurrent lease tests.
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg("lease::filesystem::tests::should_log_crash_takeover_only_when_previous_holder_did_not_release")
                .env(CHILD, "1")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success() && stdout.contains("1 passed;"),
                "{stdout}\n{stderr}"
            );
            return;
        }

        // Arrange
        let dir = tempfile::tempdir().unwrap();
        let first = Arc::new(FileSystemLease::new(dir.path(), false).unwrap());
        let first_guard = Arc::clone(&first).try_acquire().unwrap();
        let epoch = first.epoch();
        first.release().unwrap();
        drop(first_guard);
        let logs = CapturedLogs(Arc::new(std::sync::Mutex::new(Vec::new())));
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(logs.clone())
            .finish();

        // Act
        cntryl_midge_core::telemetry::capture::with_subscriber(subscriber, || {
            let second = Arc::new(FileSystemLease::new(dir.path(), false).unwrap());
            let guard = Arc::clone(&second).try_acquire().unwrap();
            let second_epoch = second.epoch();
            assert!(second_epoch > epoch);
            second.release().unwrap();
            drop(guard);
            assert!(!String::from_utf8(logs.0.lock().unwrap().clone())
                .unwrap()
                .contains("previous holder likely crashed"));

            let record = LeaderRecord {
                epoch: second_epoch,
                holder_id: "expired-holder".to_string(),
                acquired_at: rfc3339(UtcDateTime::now() - SignedDuration::minutes(2)),
            };
            std::fs::write(
                dir.path().join(".midge_leader"),
                format_leader_record(&record),
            )
            .unwrap();
            let third = Arc::new(FileSystemLease::new(dir.path(), false).unwrap());
            let _guard = Arc::clone(&third).try_acquire().unwrap();
            assert!(third.epoch() > record.epoch);
        });

        // Assert
        let output = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert_eq!(output.matches("previous holder likely crashed").count(), 1);
        assert!(output.contains("old_holder=expired-holder"));
        let age = output
            .split("age_secs=")
            .nth(1)
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        assert!((120..150).contains(&age), "unexpected stale age: {age}");
    }

    /// In-memory filesystem whose next atomic rename fails once armed.
    struct FlakyRenameFs {
        inner: cntryl_midge_core::io::MockFs,
        fail_next_rename: AtomicBool,
        effect_attempted: Option<std::sync::mpsc::SyncSender<()>>,
        cancel_after_leader_rename: Option<cntryl_midge_core::common::DeadlineScope>,
        /// The next leader record is published, but its publisher gets an error.
        lose_leader_rename_response: AtomicBool,
    }

    impl cntryl_midge_core::io::ReadFs for FlakyRenameFs {
        fn open_read(
            &self,
            path: &cntryl_midge_core::io::FsPath,
        ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::ReadFile + '_>>
        {
            cntryl_midge_core::io::Fs::open(
                self,
                path,
                cntryl_midge_core::io::OpenOptions::READ_ONLY,
            )
            .map(|file| file as Box<dyn cntryl_midge_core::io::ReadFile>)
        }

        fn exists(
            &self,
            path: &cntryl_midge_core::io::FsPath,
        ) -> cntryl_midge_core::io::FsResult<bool> {
            self.inner.exists(path)
        }

        fn metadata(
            &self,
            path: &cntryl_midge_core::io::FsPath,
        ) -> cntryl_midge_core::io::FsResult<cntryl_midge_core::io::traits::Metadata> {
            self.inner.metadata(path)
        }

        fn list_dir(
            &self,
            path: &cntryl_midge_core::io::FsPath,
        ) -> cntryl_midge_core::io::FsResult<Vec<cntryl_midge_core::io::traits::DirEntry>> {
            self.inner.list_dir(path)
        }
    }

    impl cntryl_midge_core::io::Fs for FlakyRenameFs {
        fn try_lock_exclusive(
            &self,
            path: &cntryl_midge_core::io::FsPath,
        ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::FsLock>> {
            if path.0 == ".midge_writer_effect.v2.lock" {
                if let Some(attempted) = &self.effect_attempted {
                    let _ = attempted.try_send(());
                }
            }
            self.inner.try_lock_exclusive(path)
        }

        fn open(
            &self,
            path: &cntryl_midge_core::io::FsPath,
            options: cntryl_midge_core::io::OpenOptions,
        ) -> cntryl_midge_core::io::FsResult<Box<dyn cntryl_midge_core::io::File + '_>> {
            self.inner.open(path, options)
        }

        fn remove_file(
            &self,
            path: &cntryl_midge_core::io::FsPath,
        ) -> cntryl_midge_core::io::FsResult<()> {
            self.inner.remove_file(path)
        }

        fn create_dir_all(
            &self,
            path: &cntryl_midge_core::io::FsPath,
        ) -> cntryl_midge_core::io::FsResult<()> {
            self.inner.create_dir_all(path)
        }

        fn remove_dir_all(
            &self,
            path: &cntryl_midge_core::io::FsPath,
        ) -> cntryl_midge_core::io::FsResult<()> {
            self.inner.remove_dir_all(path)
        }

        fn sync_dir(
            &self,
            path: &cntryl_midge_core::io::FsPath,
            durability: cntryl_midge_core::io::Durability,
        ) -> cntryl_midge_core::io::FsResult<()> {
            self.inner.sync_dir(path, durability)
        }

        fn rename_atomic(
            &self,
            from: &cntryl_midge_core::io::FsPath,
            to: &cntryl_midge_core::io::FsPath,
        ) -> cntryl_midge_core::io::FsResult<()> {
            if self.fail_next_rename.swap(false, Ordering::AcqRel) {
                return Err(cntryl_midge_core::io::FsError::Unavailable(
                    "injected transient rename failure".to_string(),
                ));
            }
            self.inner.rename_atomic(from, to)?;
            if to.0 == ".midge_leader" {
                if let Some(scope) = &self.cancel_after_leader_rename {
                    scope.cancel();
                }
                if self
                    .lose_leader_rename_response
                    .swap(false, Ordering::AcqRel)
                {
                    return Err(cntryl_midge_core::io::FsError::Unavailable(
                        "injected lost rename response".to_string(),
                    ));
                }
            }
            Ok(())
        }
    }

    #[test]
    fn should_leave_filesystem_authority_unchanged_when_open_is_cancelled_waiting_for_effect_lock()
    {
        // Arrange
        let (attempted_tx, attempted_rx) = std::sync::mpsc::sync_channel(1);
        let fs = Arc::new(FlakyRenameFs {
            inner: cntryl_midge_core::io::MockFs::new(),
            fail_next_rename: AtomicBool::new(false),
            effect_attempted: Some(attempted_tx),
            cancel_after_leader_rename: None,
            lose_leader_rename_response: AtomicBool::new(false),
        });
        let lease = Arc::new(FileSystemLease::new_with_fs_for_test(
            fs.clone() as Arc<dyn Fs>,
            Duration::from_secs(30),
        ));
        let held = fs
            .inner
            .try_lock_exclusive(&cntryl_midge_core::io::FsPath::new(
                ".midge_writer_effect.v2.lock",
            ))
            .expect("hold predecessor effect");
        let scope = cntryl_midge_core::common::DeadlineScope::new(
            cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(2)),
        );
        let worker_scope = scope.clone();
        let worker_lease = Arc::clone(&lease);
        let open = std::thread::spawn(move || {
            worker_lease.try_acquire_with_minimum_epoch_within(0, &worker_scope)
        });
        attempted_rx.recv().expect("open reached effect lock wait");

        // Act
        let ambiguous = scope.cancel();
        drop(held);
        let result = open.join().expect("open completes");

        // Assert
        assert!(result.is_err());
        assert!(
            lease.leader_store.read_current().unwrap().is_none(),
            "cancelled open must not publish or release a new epoch"
        );
        assert!(
            !ambiguous,
            "waiting for another effect has not admitted a lease mutation"
        );
        assert!(!cntryl_midge_core::io::ReadFs::exists(
            fs.as_ref(),
            &cntryl_midge_core::io::FsPath::new(".midge_leader.lock")
        )
        .unwrap());
    }

    #[test]
    fn should_preserve_filesystem_authority_when_open_deadline_expires_waiting_for_effect_lock() {
        // Arrange
        let fs: Arc<dyn Fs> = Arc::new(MockFs::new());
        let lease = Arc::new(FileSystemLease::new_with_fs_for_test(
            Arc::clone(&fs),
            Duration::from_secs(30),
        ));
        let held = fs
            .try_lock_exclusive(&cntryl_midge_core::io::FsPath::new(
                ".midge_writer_effect.v2.lock",
            ))
            .expect("hold predecessor effect");
        let scope = cntryl_midge_core::common::DeadlineScope::new(
            cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_millis(10)),
        );
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            drop(held);
        });

        // Act
        let result = Arc::clone(&lease).try_acquire_with_minimum_epoch_within(0, &scope);
        release.join().expect("release predecessor effect");

        // Assert
        assert!(matches!(result, Err(LeaseError::Timeout(_))));
        assert!(
            lease.leader_store.read_current().unwrap().is_none(),
            "expired open must not publish or release a new epoch"
        );
        assert!(
            !scope.cancel(),
            "lock wait must not introduce lease uncertainty"
        );
    }

    #[test]
    fn should_release_exact_filesystem_owner_when_scope_cancels_after_leader_rename() {
        // Arrange
        let scope = cntryl_midge_core::common::DeadlineScope::new(
            cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(1)),
        );
        let fs = Arc::new(FlakyRenameFs {
            inner: MockFs::new(),
            fail_next_rename: AtomicBool::new(false),
            effect_attempted: None,
            cancel_after_leader_rename: Some(scope.clone()),
            lose_leader_rename_response: AtomicBool::new(false),
        });
        let lease = Arc::new(FileSystemLease::new_with_fs_for_test(
            fs as Arc<dyn Fs>,
            Duration::from_secs(30),
        ));

        // Act: the filesystem applies the rename before the scoped wrapper
        // rejects its completion. No acquired guard is returned to the caller.
        let result = Arc::clone(&lease).try_acquire_with_minimum_epoch_within(0, &scope);
        let record = lease.leader_store.read_current().unwrap().unwrap();

        // Assert
        assert!(matches!(result, Err(LeaseError::Indeterminate(_))));
        assert_eq!(record.holder_id, lease.holder_id);
        assert_eq!(
            record.acquired_at,
            super::super::fs_leader_store::RELEASED_TIMESTAMP
        );
        assert!(!lease.acquired.load(Ordering::Acquire));
        assert!(!scope.cancel(), "exact-owner cleanup resolves uncertainty");
        let guard = Arc::clone(&lease)
            .try_acquire()
            .expect("successor open can acquire");
        assert!(lease.epoch() > record.epoch);
        drop(guard);
    }

    #[test]
    fn should_release_the_new_record_when_an_untimed_open_fails_after_publishing_it() {
        // Arrange
        let fs = Arc::new(FlakyRenameFs {
            inner: MockFs::new(),
            fail_next_rename: AtomicBool::new(false),
            effect_attempted: None,
            cancel_after_leader_rename: None,
            lose_leader_rename_response: AtomicBool::new(true),
        });
        let open = || {
            Arc::new(FileSystemLease::new_with_fs_for_test(
                Arc::clone(&fs) as Arc<dyn Fs>,
                Duration::from_secs(30),
            ))
            .try_acquire()
        };

        // Act
        let failed = open().map(|_| ());
        let retried = open().map(|_| ());

        // Assert
        assert!(
            matches!(&failed, Err(LeaseError::IoError(message)) if message.contains("lost rename response")),
            "{failed:?}"
        );
        assert!(retried.is_ok(), "{retried:?}");
    }

    #[test]
    fn should_keep_filesystem_lease_active_when_one_timestamp_write_fails() {
        // Arrange
        let fs = Arc::new(FlakyRenameFs {
            inner: cntryl_midge_core::io::MockFs::new(),
            fail_next_rename: AtomicBool::new(false),
            effect_attempted: None,
            cancel_after_leader_rename: None,
            lose_leader_rename_response: AtomicBool::new(false),
        });
        let lease = Arc::new(FileSystemLease::new_with_fs_for_test(
            Arc::clone(&fs) as Arc<dyn cntryl_midge_core::io::Fs>,
            Duration::from_secs(30),
        ));
        let _guard = Arc::clone(&lease).try_acquire().expect("acquire lease");
        let epoch = lease.epoch();
        fs.fail_next_rename.store(true, Ordering::Release);

        // Act
        let failed = lease.renew();
        let retried = lease.renew();

        // Assert
        assert!(matches!(failed, Err(LeaseError::IoError(_))), "{failed:?}");
        assert!(retried.is_ok(), "{retried:?}");
        assert!(lease.acquired.load(Ordering::Acquire));
        assert!(lease.validity.remaining(epoch).is_ok());
    }

    #[test]
    fn should_stop_local_validity_when_release_write_fails() {
        // Arrange
        let fs = Arc::new(FlakyRenameFs {
            inner: cntryl_midge_core::io::MockFs::new(),
            fail_next_rename: AtomicBool::new(false),
            effect_attempted: None,
            cancel_after_leader_rename: None,
            lose_leader_rename_response: AtomicBool::new(false),
        });
        let lease = Arc::new(FileSystemLease::new_with_fs_for_test(
            Arc::clone(&fs) as Arc<dyn cntryl_midge_core::io::Fs>,
            Duration::from_secs(30),
        ));
        let _guard = Arc::clone(&lease).try_acquire().expect("acquire lease");
        let epoch = lease.epoch();
        fs.fail_next_rename.store(true, Ordering::Release);

        // Act
        let failed = lease.release();
        let validity_after_failure = lease.validity.remaining(epoch);
        let reacquire = Arc::clone(&lease).try_acquire();
        let retried = lease.release();
        let record = lease.leader_store.read_current().unwrap().unwrap();

        // Assert
        assert!(matches!(failed, Err(LeaseError::IoError(_))), "{failed:?}");
        assert!(
            validity_after_failure.is_err(),
            "a released writer must stop accepting writes even if the record write failed"
        );
        assert!(
            matches!(reacquire, Err(LeaseError::AlreadyAcquired(_))),
            "a pending release must block reacquisition on the same lease"
        );
        assert!(retried.is_ok(), "{retried:?}");
        assert_eq!(record.holder_id, lease.holder_id);
        assert_eq!(
            record.acquired_at,
            super::super::fs_leader_store::RELEASED_TIMESTAMP,
            "the retry must still write the released leader record"
        );
        assert!(!lease.acquired.load(Ordering::Acquire));
        assert!(lease.validity.remaining(epoch).is_err());
    }

    #[test]
    fn should_acquire_release_lease_when_no_contention() {
        // Arrange
        let temp_dir = tempfile::tempdir().unwrap();
        let lease = Arc::new(FileSystemLease::new(temp_dir.path(), false).unwrap());

        // Act
        let _guard = Arc::clone(&lease).try_acquire().unwrap();
        let acquired_before_release = lease.acquired.load(Ordering::Acquire);
        let epoch = lease.epoch();
        lease.release().unwrap();
        let acquired_after_release = lease.acquired.load(Ordering::Acquire);

        // Assert
        assert!(acquired_before_release);
        assert!(!acquired_after_release);
        assert!(epoch > 0, "epoch should be positive after acquisition");
    }

    #[test]
    fn should_allow_reacquisition_given_expired_filesystem_lease_when_new_holder_acquires() {
        // Arrange
        let temp_dir = tempfile::tempdir().unwrap();
        let lease1 = Arc::new(FileSystemLease::new(temp_dir.path(), false).unwrap());

        // Act - acquire, release, acquire again
        let _guard1 = Arc::clone(&lease1).try_acquire().unwrap();
        let epoch1 = lease1.epoch();
        lease1.release().unwrap();

        let lease2 = Arc::new(FileSystemLease::new(temp_dir.path(), false).unwrap());
        let _guard2 = Arc::clone(&lease2).try_acquire().unwrap();
        let epoch2 = lease2.epoch();

        // Assert
        assert!(
            epoch2 > epoch1,
            "epoch should increase: {epoch2} > {epoch1}"
        );
    }

    #[test]
    fn should_fail_double_acquire() {
        // Arrange
        let temp_dir = tempfile::tempdir().unwrap();
        let lease = Arc::new(FileSystemLease::new(temp_dir.path(), false).unwrap());
        let _guard = Arc::clone(&lease).try_acquire().unwrap();

        // Act
        let result = Arc::clone(&lease).try_acquire();

        // Assert
        assert!(matches!(result, Err(LeaseError::AlreadyAcquired(_))));
    }

    #[test]
    fn should_reject_live_second_open_before_waiting_for_writer_effect() {
        // Arrange: the live writer is in a storage effect while another
        // engine tries to open the same filesystem database.
        let fs: Arc<dyn Fs> = Arc::new(MockFs::new());
        let first = Arc::new(FileSystemLease::new_with_fs_for_test(
            Arc::clone(&fs),
            Duration::from_secs(30),
        ));
        let _first_guard = Arc::clone(&first).try_acquire().expect("first lease");
        let effect_store = Arc::new(FsLeaderStore::new(Arc::clone(&fs), LeaseClock::default()));
        let effect_entered = Arc::new(std::sync::Barrier::new(2));
        let effect_continue = Arc::new(std::sync::Barrier::new(2));
        let effect_store_worker = Arc::clone(&effect_store);
        let entered_worker = Arc::clone(&effect_entered);
        let continue_worker = Arc::clone(&effect_continue);
        let holder_id = first.holder_id();
        let epoch = first.epoch();
        let effect = std::thread::spawn(move || {
            let mut operation = || {
                entered_worker.wait();
                continue_worker.wait();
            };
            effect_store_worker.with_writer_epoch(
                &holder_id,
                epoch,
                Duration::from_secs(1),
                &mut operation,
            )
        });
        effect_entered.wait();

        let second = Arc::new(FileSystemLease::new_with_fs_for_test(
            fs,
            Duration::from_secs(30),
        ));
        let (done, result) = std::sync::mpsc::sync_channel(1);
        let open_attempt = std::thread::spawn(move || {
            let result = Arc::clone(&second).try_acquire().map(|_| ());
            done.send(result).expect("report second open result");
        });

        // Act: look for the failed open while the first effect remains held.
        let result_during_effect = result.recv_timeout(Duration::from_millis(100));

        // Release and join before asserting, so a regression cannot strand a
        // worker holding the effect lock.
        effect_continue.wait();
        effect.join().expect("writer effect completed").unwrap();
        open_attempt.join().expect("second open completed");

        // Assert: the second open reports confirmed contention promptly and
        // never takes the lock away from the live writer.
        assert!(
            result_during_effect.is_ok(),
            "failed open waited for the live writer-effect lock"
        );
        assert!(matches!(
            result_during_effect.unwrap(),
            Err(LeaseError::AcquisitionFailed(_))
        ));
    }

    #[test]
    fn should_renew_when_epoch_current() {
        // Arrange
        let temp_dir = tempfile::tempdir().unwrap();
        let lease = Arc::new(FileSystemLease::new(temp_dir.path(), false).unwrap());
        let _guard = Arc::clone(&lease).try_acquire().unwrap();

        // Act
        let result = lease.renew();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn should_reject_renewal_given_epoch_mismatch_when_renewing() {
        // Arrange
        let temp_dir = tempfile::tempdir().unwrap();
        let lease = Arc::new(FileSystemLease::new(temp_dir.path(), false).unwrap());
        let _guard = Arc::clone(&lease)
            .try_acquire()
            .expect("acquire original lease");
        let original_epoch = lease.epoch();
        let newer_record = LeaderRecord {
            epoch: original_epoch + 1,
            holder_id: "newer-holder".to_string(),
            acquired_at: rfc3339(UtcDateTime::now()),
        };
        std::fs::write(
            temp_dir.path().join(".midge_leader"),
            format_leader_record(&newer_record),
        )
        .expect("replace record with newer owner");

        // Act
        let result = lease.renew();

        // Assert
        assert!(matches!(
            result,
            Err(LeaseError::RenewalFailed(message))
                if message.contains("leader record changed")
                    && message.contains("newer-holder")
        ));
        assert_eq!(
            lease
                .leader_store
                .read_current()
                .expect("read newer leader record"),
            Some(newer_record),
            "stale renewal cleanup must retain the newer owner"
        );
        assert_eq!(lease.epoch(), 0);
        assert!(!lease.acquired.load(Ordering::Acquire));
    }

    #[test]
    fn should_reject_takeover_given_future_leader_timestamp_when_acquiring() {
        // Arrange
        let temp_dir = tempfile::tempdir().unwrap();
        let future_record = LeaderRecord {
            epoch: 41,
            holder_id: "future-node".to_string(),
            acquired_at: rfc3339(UtcDateTime::now() + SignedDuration::minutes(5)),
        };
        std::fs::write(
            temp_dir.path().join(".midge_leader"),
            format_leader_record(&future_record),
        )
        .expect("write future leader record");
        let lease = Arc::new(FileSystemLease::new(temp_dir.path(), false).unwrap());

        // Act
        let result = Arc::clone(&lease).try_acquire();

        // Assert
        assert!(matches!(result, Err(LeaseError::Indeterminate(_))));
        assert_eq!(
            lease
                .leader_store
                .read_current()
                .expect("read current leader"),
            Some(future_record),
            "an ambiguous future timestamp must retain the existing leader indefinitely"
        );
    }

    #[test]
    fn should_take_over_only_after_configured_lease_boundary() {
        // Arrange
        let temp_dir = tempfile::tempdir().unwrap();
        let ttl = Duration::from_secs(2);
        let skew = Duration::from_secs(1);
        let live_record = LeaderRecord {
            epoch: 17,
            holder_id: "live-node".to_string(),
            acquired_at: rfc3339(UtcDateTime::now() - SignedDuration::seconds(2)),
        };
        std::fs::write(
            temp_dir.path().join(".midge_leader"),
            format_leader_record(&live_record),
        )
        .expect("write live leader record");
        let lease = Arc::new(
            FileSystemLease::new_with_ttl_and_clock_skew_tolerance(
                temp_dir.path(),
                false,
                ttl,
                skew,
            )
            .unwrap(),
        );

        // Act
        let live_result = Arc::clone(&lease).try_acquire();
        let stale_record = LeaderRecord {
            acquired_at: rfc3339(UtcDateTime::now() - SignedDuration::seconds(4)),
            ..live_record.clone()
        };
        std::fs::write(
            temp_dir.path().join(".midge_leader"),
            format_leader_record(&stale_record),
        )
        .expect("write stale leader record");
        let _guard = Arc::clone(&lease)
            .try_acquire()
            .expect("take over after configured boundary");

        // Assert
        assert!(matches!(live_result, Err(LeaseError::AcquisitionFailed(_))));
        assert!(lease.epoch() > stale_record.epoch);
    }

    #[test]
    fn should_reject_takeover_given_malformed_leader_timestamp_when_acquiring() {
        // Arrange
        let temp_dir = tempfile::tempdir().unwrap();
        let malformed_record = LeaderRecord {
            epoch: 23,
            holder_id: "ambiguous-node".to_string(),
            acquired_at: "not-a-timestamp".to_string(),
        };
        std::fs::write(
            temp_dir.path().join(".midge_leader"),
            format_leader_record(&malformed_record),
        )
        .expect("write malformed leader record");
        let lease = Arc::new(FileSystemLease::new(temp_dir.path(), false).unwrap());

        // Act
        let result = Arc::clone(&lease).try_acquire();

        // Assert
        assert!(matches!(result, Err(LeaseError::Indeterminate(_))));
        assert_eq!(
            lease
                .leader_store
                .read_current()
                .expect("read current leader"),
            Some(malformed_record)
        );
    }

    #[test]
    fn should_fence_stale_holder_after_higher_epoch_takes_over() {
        // Arrange
        let temp_dir = tempfile::tempdir().unwrap();
        let ttl = Duration::from_secs(2);
        let first = Arc::new(
            FileSystemLease::new_with_ttl_and_clock_skew_tolerance(
                temp_dir.path(),
                false,
                ttl,
                Duration::ZERO,
            )
            .unwrap(),
        );
        let _first_guard = Arc::clone(&first)
            .try_acquire()
            .expect("acquire first lease");
        let first_epoch = first.epoch();
        let stale_record = LeaderRecord {
            epoch: first_epoch,
            holder_id: first.holder_id(),
            acquired_at: rfc3339(UtcDateTime::now() - SignedDuration::seconds(3)),
        };
        std::fs::write(
            temp_dir.path().join(".midge_leader"),
            format_leader_record(&stale_record),
        )
        .expect("age first leader record");
        let second = Arc::new(
            FileSystemLease::new_with_ttl_and_clock_skew_tolerance(
                temp_dir.path(),
                false,
                ttl,
                Duration::ZERO,
            )
            .unwrap(),
        );
        let _second_guard = Arc::clone(&second)
            .try_acquire()
            .expect("higher epoch should take over");
        let second_record = second
            .leader_store
            .read_current()
            .expect("read second leader")
            .expect("second leader exists");

        // Act
        let renew_result = first.renew();
        let release_result = first.release();
        let write_fence_result = first
            .leader_store
            .validate_epoch(&first.holder_id(), first_epoch);

        // Assert
        assert!(matches!(renew_result, Err(LeaseError::RenewalFailed(_))));
        assert!(release_result.is_ok());
        assert!(matches!(
            write_fence_result,
            Err(LeaseError::RenewalFailed(_))
        ));
        assert!(second_record.epoch > first_epoch);
        assert_eq!(
            second
                .leader_store
                .read_current()
                .expect("read current leader"),
            Some(second_record),
            "stale renewal and release must preserve the higher-epoch holder"
        );
    }
}

#[cfg(test)]
mod validity_anchor_tests {
    use super::*;
    use cntryl_midge_core::io::traits::{DirEntry, Metadata};
    use cntryl_midge_core::io::{Durability, File, FsPath, FsResult, OpenOptions, ReadFs};

    /// Stalls every rename, as a slow NFS commit would.
    struct SlowRenameFs {
        inner: MockFs,
        stall: Duration,
    }

    impl ReadFs for SlowRenameFs {
        fn open_read(
            &self,
            path: &FsPath,
        ) -> FsResult<Box<dyn cntryl_midge_core::io::ReadFile + '_>> {
            self.open(path, OpenOptions::READ_ONLY)
                .map(|file| file as Box<dyn cntryl_midge_core::io::ReadFile>)
        }

        fn exists(&self, path: &FsPath) -> FsResult<bool> {
            self.inner.exists(path)
        }

        fn metadata(&self, path: &FsPath) -> FsResult<Metadata> {
            self.inner.metadata(path)
        }

        fn list_dir(&self, path: &FsPath) -> FsResult<Vec<DirEntry>> {
            self.inner.list_dir(path)
        }
    }

    impl Fs for SlowRenameFs {
        fn try_lock_exclusive(
            &self,
            path: &FsPath,
        ) -> FsResult<Box<dyn cntryl_midge_core::io::FsLock>> {
            self.inner.try_lock_exclusive(path)
        }

        fn open(&self, path: &FsPath, opts: OpenOptions) -> FsResult<Box<dyn File + '_>> {
            self.inner.open(path, opts)
        }
        fn remove_file(&self, path: &FsPath) -> FsResult<()> {
            self.inner.remove_file(path)
        }
        fn create_dir_all(&self, path: &FsPath) -> FsResult<()> {
            self.inner.create_dir_all(path)
        }
        fn remove_dir_all(&self, path: &FsPath) -> FsResult<()> {
            self.inner.remove_dir_all(path)
        }
        fn sync_dir(&self, path: &FsPath, dur: Durability) -> FsResult<()> {
            self.inner.sync_dir(path, dur)
        }
        fn rename_atomic(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
            std::thread::sleep(self.stall);
            self.inner.rename_atomic(from, to)
        }
    }

    fn valid_until(lease: &FileSystemLease) -> std::time::Instant {
        match lease.validity.snapshot() {
            crate::lease::traits::LeaseValidityState::Active { valid_until, .. } => valid_until,
            other => panic!("lease should be active, found {other:?}"),
        }
    }

    #[test]
    fn should_anchor_filesystem_lease_validity_before_the_leader_write_when_io_stalls() {
        // Arrange: other nodes time takeover from the wall-clock stamp taken
        // before the write, so local validity must not also count the stall.
        let ttl = Duration::from_secs(10);
        let stall = Duration::from_millis(300);
        let lease = Arc::new(FileSystemLease::new_with_fs_for_test(
            Arc::new(SlowRenameFs {
                inner: MockFs::new(),
                stall,
            }),
            ttl,
        ));

        // Act
        let before_acquire = std::time::Instant::now();
        let _guard = Arc::clone(&lease).try_acquire().expect("acquire");
        let acquired_until = valid_until(&lease);
        let before_renew = std::time::Instant::now();
        lease.renew().expect("renew");
        let renewed_until = valid_until(&lease);

        // Assert
        let slack = Duration::from_millis(100);
        assert!(
            acquired_until.duration_since(before_acquire) <= ttl + slack,
            "acquire validity counted the I/O stall"
        );
        assert!(
            renewed_until.duration_since(before_renew) <= ttl + slack,
            "renew validity counted the I/O stall"
        );
    }
}

#[cfg(test)]
mod shared_identity_tests {
    use super::*;
    use cntryl_midge_core::io::{Fs, MockFs};

    #[test]
    fn should_reject_takeover_of_a_live_lease_when_another_process_has_the_same_pid_and_hostname() {
        // Arrange: two containers often both run as pid 1, and can report the
        // same hostname. Each process starts its instance counter at zero, so
        // both build their holder id from the same three values.
        let fs: Arc<dyn Fs> = Arc::new(MockFs::new());
        let ttl = Duration::from_secs(30);
        let container = || {
            let mut lease = FileSystemLease::new_with_fs_for_test(Arc::clone(&fs), ttl);
            lease.holder_id = new_holder_id(1, 0, "host");
            Arc::new(lease)
        };
        let first = container();
        let _first_guard = Arc::clone(&first).try_acquire().expect("first writer");
        first.renew().expect("the first writer is alive");
        let second = container();

        // Act
        let takeover = Arc::clone(&second).try_acquire().map(|_| second.epoch());
        let first_renewal = first.renew();

        // Assert
        assert!(
            matches!(takeover, Err(LeaseError::AcquisitionFailed(_))),
            "holder {} took the live lease: {takeover:?}; first writer's renewal: {first_renewal:?}",
            second.holder_id
        );
        first_renewal.expect("the live writer keeps its lease");
    }

    #[test]
    fn should_wait_for_expiry_when_a_live_record_was_written_by_an_older_version() {
        // Arrange: older versions wrote the holder id without a random part.
        let fs: Arc<dyn Fs> = Arc::new(MockFs::new());
        let ttl = Duration::from_secs(30);
        let old = FsLeaderStore::new(Arc::clone(&fs), LeaseClock::default());
        let old_epoch = old.acquire_leadership("1.0@host").unwrap().epoch;
        let mut restarted = FileSystemLease::new_with_fs_for_test(Arc::clone(&fs), ttl);
        restarted.holder_id = new_holder_id(1, 0, "host");

        // Act
        let live = Arc::new(restarted).try_acquire().map(|_| ());
        old.release_if_owner("1.0@host", old_epoch).unwrap();
        let successor = Arc::new(FileSystemLease::new_with_fs_for_test(fs, ttl));
        let released = Arc::clone(&successor).try_acquire();

        // Assert
        assert!(
            matches!(&live, Err(LeaseError::AcquisitionFailed(message)) if message.contains("1.0@host")),
            "{live:?}"
        );
        assert!(released.is_ok(), "a released record is free at once");
        assert_eq!(successor.epoch(), old_epoch + 1);
    }

    #[test]
    fn should_take_its_own_record_back_when_the_same_instance_acquires_again() {
        // Arrange: the instance lost its local state, its record is still live.
        let fs: Arc<dyn Fs> = Arc::new(MockFs::new());
        let lease = Arc::new(FileSystemLease::new_with_fs_for_test(
            fs,
            Duration::from_secs(30),
        ));
        let guard = Arc::clone(&lease).try_acquire().unwrap();
        let epoch = lease.epoch();
        lease.validity.deactivate(epoch);
        lease.acquired.store(false, Ordering::Release);

        // Act
        let again = Arc::clone(&lease).try_acquire();

        // Assert
        assert!(again.is_ok());
        assert_eq!(lease.epoch(), epoch + 1);
        guard.disarm_for_test();
    }

    #[test]
    fn should_keep_the_writer_lease_when_another_lease_mutation_is_in_progress() {
        // Arrange: a superseded writer's cleanup, or a losing opener, holds the
        // mutation lock for a moment while the live writer renews.
        let fs: Arc<dyn Fs> = Arc::new(MockFs::new());
        let lease = Arc::new(FileSystemLease::new_with_fs_for_test(
            Arc::clone(&fs),
            Duration::from_secs(30),
        ));
        let _guard = Arc::clone(&lease).try_acquire().expect("acquire lease");
        let epoch = lease.epoch();
        let before = lease.validity.snapshot();
        let other = FsLeaderStore::new(fs, LeaseClock::default());

        // Act
        let contended = other
            .with_exclusive_lock("other", || Ok(lease.renew()))
            .expect("hold the mutation lock");
        let after = lease.validity.snapshot();
        let validity = lease.validity.remaining(epoch);
        let retried = lease.renew();

        // Assert
        assert!(contended.is_err(), "the lock must be contended");
        assert_eq!(after, before, "a failed renewal must not extend validity");
        assert!(
            validity.is_ok() && retried.is_ok(),
            "contended renewal: {contended:?}; validity: {validity:?}; retry: {retried:?}"
        );
    }

    #[test]
    fn should_fence_the_writer_when_the_lease_expires_during_a_contended_renewal() {
        // Arrange
        let fs: Arc<dyn Fs> = Arc::new(MockFs::new());
        let lease = Arc::new(FileSystemLease::new_with_fs_for_test(
            Arc::clone(&fs),
            Duration::from_secs(30),
        ));
        let _guard = Arc::clone(&lease).try_acquire().expect("acquire lease");
        let epoch = lease.epoch();
        let other = FsLeaderStore::new(fs, LeaseClock::default());

        // Act
        let contended = other
            .with_exclusive_lock("other", || {
                lease.validity.expire_for_test();
                Ok(lease.renew())
            })
            .expect("hold the mutation lock");
        let retried = lease.renew();

        // Assert
        assert!(contended.is_err() && retried.is_err());
        assert_eq!(
            lease.validity.snapshot(),
            super::super::traits::LeaseValidityState::Fenced { epoch }
        );
    }
}
