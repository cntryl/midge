use std::sync::Arc;

/// Write-authority state owned independently from message dispatch.
#[derive(Clone)]
pub struct RuntimeFence {
    pub(super) lease_validity: Option<Arc<cntryl_midge_durability::lease::LeaseValidity>>,
    pub(super) lease_healthy: Option<Arc<std::sync::atomic::AtomicBool>>,
    pub(super) ddl_authority_ambiguous: bool,
    pub(super) writer_epoch: u64,
    pub(super) leader_store: Option<Arc<dyn cntryl_midge_durability::lease::LeaderStore>>,
    pub(super) leader_holder_id: Option<String>,
}

impl RuntimeFence {
    pub(super) fn check_health(&self) -> cntryl_midge_core::common::MidgeResult<()> {
        if self.ddl_authority_ambiguous {
            return Err(cntryl_midge_core::common::MidgeError::Fenced(
                "DDL authority is ambiguous; refusing writes until it is reconciled or the engine is reopened"
                    .into(),
            ));
        }
        self.check_lease()
    }

    /// Whether this writer still holds its lease, whatever else is fenced.
    ///
    /// Work accepted before a column-family change became unsettled asks only
    /// this. The change says nothing about writes that came before it, and
    /// callers stop for good on `Fenced`, which the change does not deserve.
    pub(super) fn check_lease(&self) -> cntryl_midge_core::common::MidgeResult<()> {
        if let Some(healthy) = &self.lease_healthy {
            if !healthy.load(std::sync::atomic::Ordering::Acquire) {
                return Err(cntryl_midge_core::common::MidgeError::Fenced(
                    "lease heartbeat reports unhealthy — refusing writes".into(),
                ));
            }
        }
        if let Some(validity) = &self.lease_validity {
            validity.remaining(self.writer_epoch).map_err(|error| {
                if let Some(healthy) = &self.lease_healthy {
                    healthy.store(false, std::sync::atomic::Ordering::Release);
                }
                error.into_validation_error("monotonic writer lease validity lost")
            })?;
        }
        Ok(())
    }

    /// Cloud storage mutations have their own conditional commit. Use the
    /// lease's monotonic writer window here rather than rereading its object
    /// around every seal and acknowledgement. Local stores retain their lock.
    pub(super) fn validate_within(
        &self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.check_health()?;
        self.validate_lease_within(deadline)
    }

    /// [`Self::validate_within`] for work that [`Self::check_lease`] covers.
    pub(super) fn validate_lease_within(
        &self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        self.check_lease()?;
        if deadline.is_expired() {
            return Err(cntryl_midge_core::common::MidgeError::Timeout(
                "operation deadline exhausted before writer lease validation".into(),
            ));
        }
        let Some(store) = &self.leader_store else {
            return Ok(());
        };
        let holder = self.leader_holder_id.as_deref().unwrap_or_default();
        let result = if deadline.is_bounded() || self.lease_validity.is_some() {
            store.with_writer_epoch(holder, self.writer_epoch, deadline.remaining(), &mut || {})
        } else {
            // Without a monotonic lease or caller budget, retain the store's
            // own validation budget instead of passing an infinite timeout.
            store.validate_epoch(holder, self.writer_epoch)
        };
        result.map_err(|error| {
            let error = if deadline.is_bounded() && deadline.is_expired() {
                cntryl_midge_core::common::MidgeError::Timeout(format!(
                    "writer lease validation exceeded the operation deadline: {error}"
                ))
            } else {
                error.into_validation_error("writer lease validation failed")
            };
            if matches!(error, cntryl_midge_core::common::MidgeError::Fenced(_)) {
                if let Some(healthy) = &self.lease_healthy {
                    healthy.store(false, std::sync::atomic::Ordering::Release);
                }
                tracing::error!(%error, "writer lease validation failed; runtime fenced");
            }
            error
        })?;
        // Provider validation may block beyond our monotonic authority window.
        self.check_lease()
    }
}

#[cfg(test)]
mod tests {
    use super::RuntimeFence;
    use cntryl_midge_core::common::{MidgeError, OperationDeadline};
    use cntryl_midge_durability::lease::{LeaderRecord, LeaderStore, LeaseError};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    /// Leader store whose every read fails with the error `make` builds.
    struct FailingLeaderStore {
        make: fn() -> LeaseError,
    }

    impl LeaderStore for FailingLeaderStore {
        fn acquire_leadership(&self, _holder_id: &str) -> Result<LeaderRecord, LeaseError> {
            Err(LeaseError::Internal("not used by fence tests".to_string()))
        }

        fn read_current(&self) -> Result<Option<LeaderRecord>, LeaseError> {
            Err((self.make)())
        }
    }

    struct ExpiringLeaderStore(Arc<cntryl_midge_durability::lease::LeaseValidity>);

    impl LeaderStore for ExpiringLeaderStore {
        fn acquire_leadership(&self, _: &str) -> Result<LeaderRecord, LeaseError> {
            Err(LeaseError::Internal("unused test acquisition".into()))
        }
        fn read_current(&self) -> Result<Option<LeaderRecord>, LeaseError> {
            Ok(None)
        }
        fn validate_epoch(&self, _: &str, _: u64) -> Result<(), LeaseError> {
            self.0.expire_for_test();
            Ok(())
        }
    }

    #[test]
    fn should_reject_authority_when_provider_validation_outlives_validity() {
        // Arrange
        let validity = Arc::new(cntryl_midge_durability::lease::LeaseValidity::new());
        validity
            .activate(1, std::time::Instant::now() + Duration::from_mins(1))
            .unwrap();
        let (mut fence, _) = fence(|| LeaseError::IoError("unused".into()));
        fence.lease_validity = Some(Arc::clone(&validity));
        fence.leader_store = Some(Arc::new(ExpiringLeaderStore(validity)));
        // Act
        let result = fence.validate_within(&OperationDeadline::unbounded());
        // Assert
        assert!(matches!(result, Err(MidgeError::Fenced(_))));
    }

    fn fence(make: fn() -> LeaseError) -> (RuntimeFence, Arc<AtomicBool>) {
        let healthy = Arc::new(AtomicBool::new(true));
        let fence = RuntimeFence {
            lease_healthy: Some(Arc::clone(&healthy)),
            lease_validity: None,
            ddl_authority_ambiguous: false,
            writer_epoch: 1,
            leader_store: Some(Arc::new(FailingLeaderStore { make })),
            leader_holder_id: Some("holder".to_string()),
        };
        (fence, healthy)
    }

    #[test]
    fn should_not_poison_lease_health_when_leader_store_read_fails_transiently() {
        // Arrange
        let (fence, healthy) = fence(|| LeaseError::IoError("503".to_string()));

        // Act
        let result = fence.validate_within(&OperationDeadline::from_budget(Duration::from_secs(5)));

        // Assert
        assert!(matches!(result, Err(MidgeError::Busy(_))), "{result:?}");
        assert!(healthy.load(Ordering::Acquire));
        assert!(fence.check_health().is_ok());
    }

    #[test]
    fn should_report_timeout_without_poisoning_when_lease_validation_times_out() {
        // Arrange
        let (fence, healthy) = fence(|| LeaseError::Timeout("deadline".to_string()));

        // Act
        let result = fence.validate_within(&OperationDeadline::from_budget(Duration::from_secs(5)));

        // Assert
        assert!(matches!(result, Err(MidgeError::Timeout(_))), "{result:?}");
        assert!(healthy.load(Ordering::Acquire));
    }

    #[test]
    fn should_poison_lease_health_when_ownership_is_lost() {
        // Arrange
        let (fence, healthy) = fence(|| LeaseError::RenewalFailed("newer holder".to_string()));

        // Act
        let result = fence.validate_within(&OperationDeadline::unbounded());

        // Assert
        assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
        assert!(!healthy.load(Ordering::Acquire));
    }
}

#[cfg(test)]
mod validity_tests {
    use super::*;

    #[test]
    fn should_enforce_monotonic_cloud_authority_without_remote_reads() {
        use cntryl_midge_durability::lease::PrimaryLease;
        // Arrange
        let backend = Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new());
        let cloud = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
            backend.clone(),
            "db".into(),
        ));
        let directory = tempfile::tempdir().unwrap();
        let lease = Arc::new(
            cntryl_midge_durability::lease::CloudStorageLease::new_provider_backed(
                cntryl_midge_durability::lease::CloudLeaseConfig {
                    bucket: "bucket".into(),
                    prefix: "db".into(),
                },
                directory.path().into(),
                cloud,
            ),
        );
        let _guard = Arc::clone(&lease).try_acquire().unwrap();
        let validity = lease.lease_validity();
        let healthy = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let fence = RuntimeFence {
            lease_validity: Some(Arc::clone(&validity)),
            lease_healthy: Some(Arc::clone(&healthy)),
            ddl_authority_ambiguous: false,
            writer_epoch: lease.epoch(),
            leader_store: lease.get_leader_store(),
            leader_holder_id: Some(lease.holder_id()),
        };
        backend.clear_history();
        let deadline = cntryl_midge_core::common::OperationDeadline::from_budget(
            std::time::Duration::from_secs(5),
        );

        // Act
        for _ in 0..10 {
            fence.validate_within(&deadline).unwrap();
        }
        validity.expire_for_test();
        let expired = fence.validate_within(&deadline);

        // Assert
        assert_eq!(backend.get_downloads(), Vec::<String>::new());
        assert!(matches!(
            expired,
            Err(cntryl_midge_core::common::MidgeError::Fenced(_))
        ));
        assert!(!healthy.load(std::sync::atomic::Ordering::Acquire));
    }

    #[test]
    fn should_reject_expired_validity_when_cached_health_is_true() {
        // Arrange
        let validity = Arc::new(cntryl_midge_durability::lease::LeaseValidity::new());
        validity
            .activate(
                1,
                std::time::Instant::now() + std::time::Duration::from_mins(1),
            )
            .unwrap();
        validity.expire_for_test();
        let healthy = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let fence = RuntimeFence {
            lease_validity: Some(validity),
            lease_healthy: Some(Arc::clone(&healthy)),
            ddl_authority_ambiguous: false,
            writer_epoch: 1,
            leader_store: None,
            leader_holder_id: None,
        };
        // Act
        let result = fence.check_health();
        // Assert
        assert!(matches!(
            result,
            Err(cntryl_midge_core::common::MidgeError::Fenced(_))
        ));
    }
}

#[cfg(test)]
mod takeover_tests {
    use super::*;
    use cntryl_midge_durability::lease::PrimaryLease;

    #[test]
    fn should_reject_predecessor_when_successor_takes_expired_lease() {
        const TTL: std::time::Duration = std::time::Duration::from_mins(1);
        // Arrange: both holders judge a stored lease by one simulated clock.
        let directory = tempfile::tempdir().unwrap();
        let clock = cntryl_midge_core::simulation::clock::SimulatedClock::new();
        let lease = || {
            Arc::new(cntryl_midge_durability::lease::FileSystemLease::with_root(
                cntryl_midge_core::io::real::test_root(directory.path()),
                TTL,
                std::time::Duration::ZERO,
                cntryl_midge_durability::lease::LeaseClock::injected(Arc::new(clock.clone())),
            ))
        };
        let predecessor = lease();
        let _old_guard = Arc::clone(&predecessor).try_acquire().unwrap();
        let healthy = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let fence = RuntimeFence {
            lease_validity: Some(predecessor.lease_validity()),
            lease_healthy: Some(Arc::clone(&healthy)),
            ddl_authority_ambiguous: false,
            writer_epoch: predecessor.epoch(),
            leader_store: predecessor.get_leader_store(),
            leader_holder_id: Some(predecessor.holder_id()),
        };
        // The holder's own deadline is monotonic. It must not outlast the TTL
        // after which others may take over.
        let remaining = predecessor
            .lease_validity()
            .remaining(predecessor.epoch())
            .unwrap();
        assert!(remaining <= TTL, "{remaining:?}");
        fence.check_health().unwrap();
        let successor = lease();
        assert!(matches!(
            Arc::clone(&successor).try_acquire(),
            Err(cntryl_midge_durability::lease::LeaseError::AcquisitionFailed(_))
        ));
        clock.advance(TTL + std::time::Duration::from_secs(1));
        predecessor.lease_validity().expire_for_test();
        let _new_guard = Arc::clone(&successor).try_acquire().unwrap();
        assert!(healthy.load(std::sync::atomic::Ordering::Acquire));
        // Act
        let result = fence.check_health();
        // Assert
        assert!(successor.epoch() > predecessor.epoch());
        assert!(matches!(
            result,
            Err(cntryl_midge_core::common::MidgeError::Fenced(_))
        ));
        assert_eq!(
            successor
                .get_leader_store()
                .unwrap()
                .read_current()
                .unwrap()
                .unwrap()
                .holder_id,
            successor.holder_id()
        );
    }
}
