//! Keep an accepted publication that could not be handed to its worker.
//!
//! Nothing was submitted, so trying again is safe. Until it settles, the
//! publication keeps its slot: no other compaction can publish, and its inputs
//! stay owned.
use super::{CompactionCoordinator, EventLoop, MidgeError, PendingCompactionPublication};
use crate::runtime::retry_schedule::RetrySchedule;
use std::time::Duration;

const FIRST_DELAY: Duration = Duration::from_secs(1);
const LONGEST_DELAY: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub(super) struct PhaseRetry {
    schedule: RetrySchedule,
    waiting: bool,
}

impl Default for PhaseRetry {
    fn default() -> Self {
        Self::with_schedule(RetrySchedule::new(FIRST_DELAY))
    }
}

impl PhaseRetry {
    fn with_schedule(schedule: RetrySchedule) -> Self {
        Self {
            schedule,
            waiting: false,
        }
    }

    /// Wait before the next attempt, longer after every failure in a row.
    fn failed(&mut self) {
        self.schedule.back_off(LONGEST_DELAY);
        self.waiting = true;
    }

    /// Start the attempt. The delay is kept until the phase succeeds.
    pub(super) fn begin(&mut self) {
        self.waiting = false;
    }

    pub(super) fn remaining(&self) -> Option<Duration> {
        self.waiting.then(|| self.schedule.remaining()).flatten()
    }
}

impl PendingCompactionPublication {
    pub(super) fn accepts(&self, completion: &super::CompactionPublishCompletion) -> bool {
        self.token == completion.token && self.capture_retry.is_none() && !self.phase_retry.waiting
    }

    /// Whether it waits for its next attempt.
    pub(in crate::runtime::event_loop) fn waits_for_retry(&self) -> bool {
        self.phase_retry.waiting
    }

    /// Set when a failed phase runs again, so a test can look at the kept
    /// publication before the background retry finishes it.
    #[cfg(all(test, feature = "failpoints"))]
    pub(in crate::runtime::event_loop) fn retry_phase_in_for_test(&mut self, delay: Duration) {
        if self.phase_retry.waiting {
            self.phase_retry.schedule.defer_for(delay);
        }
    }
}

impl CompactionCoordinator {
    /// Keep the pending publication and submit it again later. Returns false
    /// when admission is impossible, authority is lost or shutdown has begun.
    pub(super) fn retry_failed_publication(event_loop: &mut EventLoop, error: &MidgeError) -> bool {
        let refused =
            matches!(error, MidgeError::Fenced(_)) || event_loop.check_lease_health().is_err();
        if event_loop.shutdown.shutting_down || refused {
            return false;
        }
        let writer_epoch = event_loop.authority.fencing.writer_epoch;
        let Some(pending) = event_loop
            .publication
            .compaction_publication
            .get_mut()
            .filter(|pending| pending.token.writer_epoch == writer_epoch)
        else {
            return false;
        };
        if pending.capture_exceeds_capacity(error) {
            return false;
        }
        pending.capture_retry = None;
        // The caller is answered below. Its deadline must not end this work.
        pending.manual_deadline = None;
        pending.phase_retry.failed();
        tracing::warn!(
            %error,
            retry_after = ?pending.phase_retry.remaining(),
            "compaction publication failed; keeping it to try again"
        );
        let owner = Self::publication_owner(&pending.token);
        event_loop.publication.publication_gate.release(&owner);
        Self::record_compaction_failure(event_loop);
        Self::fail_pending_compaction_waits(event_loop, error);
        event_loop.restore_publication_deferred_message();
        event_loop.schedule_next_flush_worker();
        event_loop.drain_auto_flush_memtables();
        event_loop.wake_write_stall_waiters();
        true
    }

    /// Give up a waiting publication because no later attempt can run.
    pub(in crate::runtime::event_loop) fn abandon_waiting_publication(event_loop: &mut EventLoop) {
        let Some(request_id) = event_loop
            .publication
            .compaction_publication
            .get()
            .filter(|pending| pending.waits_for_retry())
            .map(|pending| pending.token.request_id)
        else {
            return;
        };
        // A sibling can have started, and been selected, since the failure.
        if !Self::select_publication_compute_owner(event_loop, request_id) {
            return;
        }
        Self::finish_failed_publication(
            event_loop,
            &MidgeError::Aborted(
                "shutdown began before the compaction publication could be tried again".into(),
            ),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::retry_schedule::RetryClock;
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    struct ManualClock(Mutex<Instant>);

    impl RetryClock for ManualClock {
        fn now(&self) -> Instant {
            *self.0.lock().unwrap()
        }
    }

    #[test]
    fn should_wait_longer_when_a_phase_keeps_failing() {
        // Arrange
        let clock = Arc::new(ManualClock(Mutex::new(Instant::now())));
        let mut retry =
            PhaseRetry::with_schedule(RetrySchedule::with_clock(FIRST_DELAY, clock.clone()));

        // Act
        let mut waits = Vec::new();
        for _ in 0..6 {
            retry.failed();
            let wait = retry.remaining().expect("a failed phase waits");
            *clock.0.lock().unwrap() += wait;
            assert_eq!(retry.remaining(), Some(Duration::ZERO));
            retry.begin();
            assert_eq!(retry.remaining(), None);
            waits.push(wait.as_secs());
        }

        // Assert
        assert_eq!(waits, [1, 2, 4, 8, 10, 10]);
    }
}
