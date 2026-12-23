//! Idle scheduling keeps bounded cleanup independent of future metadata writes.

use super::{EventLoop, MirrorContinuation};
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

/// First wait before looking again at work that could not finish this turn.
pub(super) const RECHECK_DELAY: Duration = Duration::from_secs(1);

impl EventLoop {
    pub(in crate::runtime::event_loop) fn metadata_retention_timeout(&self) -> Option<Duration> {
        if self
            .actors
            .cloud_coordinator
            .cloud_metadata_storage
            .is_none()
            || self.cloud_maintenance_control_blocked()
        {
            return None;
        }
        Some(
            self.actors
                .cloud_coordinator
                .metadata_mirror
                .retention_due
                .saturating_duration_since(Instant::now()),
        )
    }

    /// Elapse the periodic retention timer without waiting out its interval.
    #[cfg(test)]
    pub(in crate::runtime::event_loop) fn make_metadata_retention_due_for_test(&mut self) {
        self.actors.cloud_coordinator.metadata_mirror.retention_due = Instant::now();
    }

    pub(in crate::runtime::event_loop) fn schedule_metadata_retention_if_due(&mut self) {
        if self.metadata_retention_timeout() != Some(Duration::ZERO) {
            return;
        }
        // A pending cut stops all collection and deletion. If its publication
        // was abandoned, this turn publishes it again. If one still owns it,
        // leave it alone and look again soon.
        let lock = &self.publication.metadata_publication_lock;
        let unsettled = lock.pending_captures() != 0;
        let abandoned = unsettled && lock.abandoned_cut().is_some();
        let mut started = false;
        if abandoned || !unsettled {
            let deadline = self.event_loop_cloud_deadline();
            let continuation = if abandoned {
                MirrorContinuation::Retention
            } else {
                self.periodic_retention_continuation()
            };
            match self.start_metadata_mirror(continuation, deadline) {
                Ok(_) => started = true,
                Err(error) => {
                    tracing::debug!(%error, "cloud metadata retention remains scheduled");
                }
            }
        }
        let pipeline = &mut self.actors.cloud_coordinator.metadata_mirror;
        let interval = pipeline.retention_interval;
        let delay = if !started {
            RECHECK_DELAY.min(interval)
        } else if abandoned {
            let delay = pipeline.settle_delay.min(interval);
            pipeline.settle_delay = delay.saturating_mul(2);
            delay
        } else {
            pipeline.settle_delay = RECHECK_DELAY;
            interval
        };
        pipeline.retention_due = Instant::now() + delay;
    }
}
