//! Settle a column-family change whose registry write had an unknown result.
//!
//! The write may still land, so every new write, flush and compaction stays
//! refused until the result is known. Uploads of writes accepted earlier go on.
//!
//! Waiting to see it is not enough: a write the provider never applied never
//! appears. The same operation is submitted again on the condition the first
//! attempt had, so the provider applies at most one of them.
use super::manifest::ManifestCoordinator;
use super::{Duration, EventLoop};
use crate::runtime::retry_schedule::RetrySchedule;
use cntryl_midge_core::common::{MidgeResult, OperationDeadline};
use cntryl_midge_durability::metadata::ManifestEdit;

const FIRST_DELAY: Duration = Duration::from_secs(1);
const LONGEST_DELAY: Duration = Duration::from_secs(30);

pub(super) struct DdlRecovery {
    schedule: RetrySchedule,
}

impl Default for DdlRecovery {
    fn default() -> Self {
        Self {
            schedule: RetrySchedule::new(FIRST_DELAY),
        }
    }
}

impl DdlRecovery {
    /// Wait before the next attempt, longer after every failure in a row.
    pub(super) fn failed(&mut self) {
        self.schedule.back_off(LONGEST_DELAY);
    }
}

impl EventLoop {
    /// Whether an unsettled column-family change is all that refuses this
    /// writer's work, so waiting for [`Self::settle_ambiguous_ddl_if_due`] helps.
    pub(super) fn awaits_column_family_change(&self) -> bool {
        self.authority.fencing.ddl_authority_ambiguous
            && !self.local_ddl_requires_restart()
            && self.check_accepted_work_authority().is_ok()
    }

    /// Time until the next attempt, or `None` when no attempt can help: an
    /// unknown local journal result needs a reopen, and a writer without its
    /// lease has no authority left to settle anything.
    pub(super) fn ddl_recovery_timeout(&self) -> Option<Duration> {
        if self.shutdown.shutting_down || !self.awaits_column_family_change() {
            return None;
        }
        Some(
            self.authority
                .ddl_recovery
                .schedule
                .remaining()
                .unwrap_or_default(),
        )
    }

    pub(super) fn settle_ambiguous_ddl_if_due(&mut self) {
        if self.ddl_recovery_timeout() == Some(Duration::ZERO) {
            let deadline = self.event_loop_cloud_deadline();
            if let Err(error) = ManifestCoordinator::settle_ambiguous_ddl(self, &deadline) {
                tracing::warn!(
                    %error,
                    retry_after = ?self.authority.ddl_recovery.schedule.remaining(),
                    "column-family change is still unsettled; writes stay refused"
                );
            }
        }
    }

    /// One last attempt before the shutdown drains, which cannot publish a
    /// flush or metadata while the change is unsettled.
    pub(super) fn settle_ambiguous_ddl_for_shutdown(&mut self) {
        if !self.authority.fencing.ddl_authority_ambiguous || self.local_ddl_requires_restart() {
            return;
        }
        let deadline = OperationDeadline::from_budget(self.shutdown.shutdown_cloud_drain_timeout);
        if let Err(error) = ManifestCoordinator::settle_ambiguous_ddl(self, &deadline) {
            tracing::warn!(%error, "column-family change is still unsettled at shutdown");
        }
    }
}

impl ManifestCoordinator {
    /// Find out whether the interrupted change committed, submitting it again
    /// if the registry does not show it. Success lifts the fence.
    pub(super) fn settle_ambiguous_ddl(
        event_loop: &mut EventLoop,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        let settled = Self::ddl_authority(event_loop).and_then(|authority| {
            let storage = event_loop.actors.cloud_coordinator.hybrid_storage.clone();
            crate::runtime::ddl::reconcile_prepared_within(
                &mut event_loop.state,
                storage.as_ref(),
                authority.as_ref(),
                deadline,
            )
        });
        // The fence already holds what this flag reports. Left set, it would
        // fence the engine again after an unrelated later failure.
        event_loop.state.take_ddl_authority_ambiguous();
        if settled.is_ok() {
            event_loop.authority.fencing.ddl_authority_ambiguous = false;
            event_loop.authority.ddl_recovery = DdlRecovery::default();
        } else {
            event_loop.authority.ddl_recovery.failed();
        }
        event_loop.publish_snapshot();
        event_loop.publish_family_catalog();
        match settled? {
            Some(ManifestEdit::DropColumnFamilyAt { id, .. }) => {
                Self::finish_committed_drop(event_loop, id, deadline);
            }
            Some(ManifestEdit::CreateColumnFamily { id, .. }) => {
                Self::finish_committed_create(event_loop, id, deadline);
            }
            _ => {}
        }
        event_loop.wake_write_stall_waiters();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::event_loop::tests::{
        create_test_cloud_event_loop, create_test_local_event_loop,
    };
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    fn cloud_event_loop() -> MidgeResult<EventLoop> {
        create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )
    }

    #[test]
    fn should_wait_longer_when_a_change_keeps_failing_to_settle() -> MidgeResult<()> {
        // Arrange
        let mut el = cloud_event_loop()?;
        el.authority.fencing.ddl_authority_ambiguous = true;

        // Act
        let delays: Vec<_> = (0..7)
            .map(|_| {
                el.authority.ddl_recovery.failed();
                el.authority
                    .ddl_recovery
                    .schedule
                    .configured_delay()
                    .as_secs()
            })
            .collect();

        // Assert
        assert_eq!(delays, [1, 2, 4, 8, 16, 30, 30]);
        assert!(el.ddl_recovery_timeout() > Some(Duration::ZERO));
        Ok(())
    }

    #[test]
    fn should_wake_an_idle_loop_when_a_change_is_due_to_be_settled() -> MidgeResult<()> {
        // Arrange: no other maintenance is due.
        let mut el = cloud_event_loop()?;
        el.pipeline
            .background_compaction_schedule
            .defer_for(Duration::from_hours(1));
        let without_change = el.idle_progress_timeout();

        // Act
        el.authority.fencing.ddl_authority_ambiguous = true;

        // Assert
        assert_ne!(without_change, Some(Duration::ZERO));
        assert_eq!(el.idle_progress_timeout(), Some(Duration::ZERO));
        Ok(())
    }

    #[test]
    fn should_not_retry_a_change_when_the_writer_lost_its_lease() -> MidgeResult<()> {
        // Arrange
        let mut el = cloud_event_loop()?;
        el.authority.fencing.ddl_authority_ambiguous = true;
        let with_lease = el.ddl_recovery_timeout();

        // Act
        el.authority.fencing.lease_healthy = Some(Arc::new(AtomicBool::new(false)));

        // Assert
        assert_eq!(with_lease, Some(Duration::ZERO));
        assert_eq!(el.ddl_recovery_timeout(), None);
        Ok(())
    }

    #[test]
    fn should_not_retry_a_change_when_only_a_reopen_can_settle_it() -> MidgeResult<()> {
        // Arrange
        let mut el = create_test_local_event_loop()?;

        // Act
        el.authority.fencing.ddl_authority_ambiguous = true;
        el.settle_ambiguous_ddl_for_shutdown();

        // Assert
        assert_eq!(el.ddl_recovery_timeout(), None);
        assert!(el.authority.fencing.ddl_authority_ambiguous);
        Ok(())
    }
}
