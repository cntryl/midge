//! Startup authority checks share one scope; fencing cleanup keeps the original store.

use super::traits::{
    acquire_leadership_with_minimum_epoch_within, scope_lease_error, LeaderAcquisition,
    LeaderRecord,
};
use super::{ActiveWriterEffect, WriterEffectGroup, WriterEffectGroupContext, WriterEffectGroups};
use super::{
    CloudFormatMigrationGate, CloudFormatMigrationPending, CloudMetadataGeneration,
    CloudMetadataHead, LeaderStore, LeaseError,
};
use cntryl_midge_core::common::DeadlineScope;
use std::sync::Arc;
use std::time::Duration;

struct StartupLeaderStore {
    inner: Arc<dyn LeaderStore>,
    scope: DeadlineScope,
    per_io_timeout: Duration,
}

pub fn scoped_leader_store(
    inner: Arc<dyn LeaderStore>,
    scope: DeadlineScope,
    per_io_timeout: Duration,
) -> Arc<dyn LeaderStore> {
    Arc::new(StartupLeaderStore {
        inner,
        scope,
        per_io_timeout,
    })
}

impl StartupLeaderStore {
    fn within<T>(
        &self,
        timeout: Duration,
        context: &str,
        operation: impl FnOnce(Duration) -> Result<T, LeaseError>,
    ) -> Result<T, LeaseError> {
        let timeout = if self.scope.deadline().is_bounded() {
            timeout.min(self.per_io_timeout)
        } else {
            // Admission disarms startup limits; preserve ordinary explicit budgets.
            timeout
        };
        self.within_operation(timeout, context, operation)
    }

    fn within_operation<T>(
        &self,
        timeout: Duration,
        context: &str,
        operation: impl FnOnce(Duration) -> Result<T, LeaseError>,
    ) -> Result<T, LeaseError> {
        self.scope.check(context).map_err(scope_lease_error)?;
        let timeout = self.scope.clamp(timeout);
        if timeout.is_zero() {
            return Err(LeaseError::Timeout(format!(
                "startup authority budget exhausted during {context}"
            )));
        }
        let result = operation(timeout);
        // Preserve definite terminal authority errors rather than replacing
        // their classification with an unrelated deadline observation.
        if result.is_ok() {
            self.scope.check(context).map_err(scope_lease_error)?;
        }
        result
    }
}

impl LeaderStore for StartupLeaderStore {
    fn writer_effect_groups(&self) -> Option<&dyn WriterEffectGroups> {
        self.inner
            .writer_effect_groups()
            .map(|_| self as &dyn WriterEffectGroups)
    }
    fn acquire_leadership(&self, holder_id: &str) -> Result<LeaderRecord, LeaseError> {
        self.acquire_leadership_with_minimum_epoch(holder_id, 0)
    }

    fn acquire_leadership_with_minimum_epoch(
        &self,
        holder_id: &str,
        minimum_epoch: u64,
    ) -> Result<LeaderRecord, LeaseError> {
        self.within(self.per_io_timeout, "leader acquisition", |timeout| {
            let scope = self.scope.with_deadline(
                cntryl_midge_core::common::OperationDeadline::from_budget(timeout),
            );
            let result = acquire_leadership_with_minimum_epoch_within(
                self.inner.as_ref(),
                holder_id,
                minimum_epoch,
                &scope,
                &mut |_| {},
            );
            if result.is_ok() {
                self.scope.resolve_ambiguous_mutation();
            }
            result
        })
    }

    fn acquire_leadership_with_context(
        &self,
        holder_id: &str,
        minimum_epoch: u64,
        acquisition: &mut LeaderAcquisition<'_>,
    ) -> Result<LeaderRecord, LeaseError> {
        self.within(
            acquisition.remaining(),
            "scoped leader acquisition",
            |timeout| {
                acquisition.restrict_timeout(timeout);
                self.inner
                    .acquire_leadership_with_context(holder_id, minimum_epoch, acquisition)
            },
        )
    }

    fn read_current(&self) -> Result<Option<LeaderRecord>, LeaseError> {
        self.read_current_with_timeout(self.per_io_timeout)
    }

    fn read_current_with_timeout(
        &self,
        timeout: Duration,
    ) -> Result<Option<LeaderRecord>, LeaseError> {
        self.within(timeout, "current leader read", |timeout| {
            self.inner.read_current_with_timeout(timeout)
        })
    }

    fn read_committed_metadata(&self, timeout: Duration) -> Result<CloudMetadataHead, LeaseError> {
        self.within(timeout, "committed metadata read", |timeout| {
            self.inner.read_committed_metadata(timeout)
        })
    }

    fn read_committed_metadata_for_writer(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<CloudMetadataHead, LeaseError> {
        self.within_operation(timeout, "writer's committed metadata read", |timeout| {
            self.inner
                .read_committed_metadata_for_writer(holder_id, epoch, timeout)
        })
    }

    fn read_format_migration_gate(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<Option<CloudFormatMigrationGate>, LeaseError> {
        self.within_operation(timeout, "FORMAT migration gate read", |timeout| {
            self.inner
                .read_format_migration_gate(holder_id, epoch, timeout)
        })
    }

    fn install_format_10_pending(
        &self,
        holder_id: &str,
        epoch: u64,
        pending: CloudFormatMigrationPending,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.within_operation(timeout, "FORMAT migration gate installation", |timeout| {
            self.inner
                .install_format_10_pending(holder_id, epoch, pending, timeout)
        })
    }

    fn activate_format_10_gate(
        &self,
        holder_id: &str,
        epoch: u64,
        migration_id: &str,
        candidate: &CloudMetadataGeneration,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.within_operation(timeout, "FORMAT migration gate activation", |timeout| {
            self.inner
                .activate_format_10_gate(holder_id, epoch, migration_id, candidate, timeout)
        })
    }

    fn publish_committed_metadata(
        &self,
        holder_id: &str,
        expected_epoch: u64,
        expected_previous: Option<&CloudMetadataGeneration>,
        generation: CloudMetadataGeneration,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.within_operation(timeout, "metadata publication", |timeout| {
            self.inner.publish_committed_metadata(
                holder_id,
                expected_epoch,
                expected_previous,
                generation,
                timeout,
            )
        })
    }

    fn validate_epoch(&self, holder_id: &str, epoch: u64) -> Result<(), LeaseError> {
        self.validate_epoch_with_timeout(holder_id, epoch, self.per_io_timeout)
    }

    fn validate_epoch_with_timeout(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.within(timeout, "epoch validation", |timeout| {
            self.inner
                .validate_epoch_with_timeout(holder_id, epoch, timeout)
        })
    }

    fn validate_write_admission(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.within(timeout, "writer admission validation", |timeout| {
            self.inner
                .validate_write_admission(holder_id, epoch, timeout)
        })
    }

    fn validate_epoch_before_sync(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.within(timeout, "WAL sync authority validation", |timeout| {
            self.inner
                .validate_epoch_before_sync(holder_id, epoch, timeout)
        })
    }

    fn with_writer_epoch(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
        operation: &mut dyn FnMut(),
    ) -> Result<(), LeaseError> {
        self.within_operation(timeout, "writer storage effect", |timeout| {
            self.inner
                .with_writer_epoch(holder_id, epoch, timeout, operation)
        })
    }

    // Renewal and release are fencing lifecycle operations. The startup
    // owner retains the original store; its cleanup/heartbeat budget survives
    // cancellation even if a caller keeps this private authority view.
    fn renew_leadership(&self, holder_id: &str, epoch: u64) -> Result<(), LeaseError> {
        self.inner.renew_leadership(holder_id, epoch)
    }

    fn release_leadership(&self, holder_id: &str, epoch: u64) -> Result<(), LeaseError> {
        self.inner.release_leadership(holder_id, epoch)
    }

    fn release_leadership_within(
        &self,
        holder_id: &str,
        epoch: u64,
        timeout: Duration,
    ) -> Result<(), LeaseError> {
        self.inner
            .release_leadership_within(holder_id, epoch, timeout)
    }

    fn set_clock_skew_tolerance(&self, tolerance: Duration) -> Result<(), LeaseError> {
        self.inner.set_clock_skew_tolerance(tolerance)
    }

    #[cfg(test)]
    fn read_test_coordination_document(&self) -> Result<Option<String>, LeaseError> {
        self.inner.read_test_coordination_document()
    }

    #[cfg(test)]
    fn write_test_coordination_document(&self, content: &str) -> Result<(), LeaseError> {
        self.inner.write_test_coordination_document(content)
    }
}

impl WriterEffectGroups for StartupLeaderStore {
    fn begin_group_with_context(
        &self,
        holder: &str,
        epoch: u64,
        timeout: Duration,
        context: &WriterEffectGroupContext,
    ) -> Result<WriterEffectGroup, LeaseError> {
        let capability = self.inner.writer_effect_groups().ok_or_else(|| {
            LeaseError::Internal("writer effect grouping capability disappeared".into())
        })?;
        let context = context.with_scope(self.scope.clone());
        capability.begin_group_with_context(holder, epoch, timeout, &context)
    }

    fn run_active(
        &self,
        holder: &str,
        epoch: u64,
        active: &ActiveWriterEffect,
        timeout: Duration,
        operation: &mut dyn FnMut(),
    ) -> Result<(), LeaseError> {
        let capability = self.inner.writer_effect_groups().ok_or_else(|| {
            LeaseError::Internal("writer effect grouping capability disappeared".into())
        })?;
        self.within_operation(timeout, "grouped writer storage effect", |timeout| {
            capability.run_active(holder, epoch, active, timeout, operation)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::scoped_leader_store;
    use crate::lease::{LeaderRecord, LeaderStore, LeaseError};
    use cntryl_midge_core::common::{DeadlineScope, OperationDeadline};
    use std::sync::Arc;
    use std::time::Duration;

    #[derive(Default)]
    struct ReleasingLeaderStore {
        released: std::sync::Mutex<Option<(String, u64)>>,
    }

    impl LeaderStore for ReleasingLeaderStore {
        fn acquire_leadership(&self, holder_id: &str) -> Result<LeaderRecord, LeaseError> {
            Ok(LeaderRecord {
                epoch: 7,
                holder_id: holder_id.to_owned(),
                acquired_at: "test-time".to_owned(),
            })
        }

        fn read_current(&self) -> Result<Option<LeaderRecord>, LeaseError> {
            Ok(None)
        }

        fn release_leadership(&self, holder_id: &str, epoch: u64) -> Result<(), LeaseError> {
            *self.released.lock().expect("release lock is not poisoned") =
                Some((holder_id.to_owned(), epoch));
            Ok(())
        }
    }

    #[test]
    fn should_forward_release_after_startup_scope_is_cancelled() {
        // Arrange
        let concrete = Arc::new(ReleasingLeaderStore::default());
        let inner: Arc<dyn LeaderStore> = concrete.clone();
        let scope = DeadlineScope::new(OperationDeadline::unbounded());
        let scoped = scoped_leader_store(Arc::clone(&inner), scope.clone(), Duration::from_secs(1));
        scope.cancel();

        // Act
        let release = scoped.release_leadership("writer", 7);

        // Assert
        assert!(release.is_ok(), "release result: {release:?}");
        assert_eq!(
            *concrete
                .released
                .lock()
                .expect("release lock is not poisoned"),
            Some(("writer".to_owned(), 7))
        );
    }
}
