//! Idle scheduling keeps bounded cleanup independent of future metadata writes.

use super::{EventLoop, MirrorContinuation};
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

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
        // A pending cut stops all collection and deletion, and holds a capture
        // slot. While one is unsettled, look again soon.
        let lock = &self.publication.metadata_publication_lock;
        let unsettled = lock.pending_captures() != 0;
        let owned = unsettled && lock.abandoned_cut().is_none();
        let mut retry_soon = unsettled;
        if !owned {
            let deadline = self.event_loop_cloud_deadline();
            let continuation = if unsettled {
                MirrorContinuation::Retention
            } else {
                self.periodic_retention_continuation()
            };
            if let Err(error) = self.start_metadata_mirror(continuation, deadline) {
                tracing::debug!(%error, "cloud metadata retention remains scheduled");
                retry_soon = true;
            }
        }
        let pipeline = &mut self.actors.cloud_coordinator.metadata_mirror;
        let delay = if retry_soon {
            pipeline.retention_interval.min(Duration::from_secs(1))
        } else {
            pipeline.retention_interval
        };
        pipeline.retention_due = Instant::now() + delay;
    }
}
