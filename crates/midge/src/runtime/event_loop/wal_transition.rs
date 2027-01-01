//! Event-loop side of the WAL durability transition protocol.
//!
//! The protocol itself lives in `crate::runtime::wal_transition`. This module
//! owns the only two ways the event loop may leave a transition:
//! [`EventLoop::fence_wal_transition`] fences the actor and the protocol
//! together, and [`EventLoop::settle_failed_seal_step`] either fences or rolls
//! back a seal depending on whether the actor crossed an irreversible step.
//! Every seal and sync path in the event loop routes its failures through
//! these two helpers so the actor and protocol views cannot diverge.

use crate::runtime::wal_transition::WalSealTicket;
use cntryl_midge_core::common::MidgeError;

impl super::EventLoop {
    /// Fence the WAL actor and the transition protocol as one unit.
    ///
    /// This is the only place the event loop fences either of them, so a
    /// fenced protocol always implies a fenced actor and vice versa. A sealed
    /// segment that lost its runtime owner is recorded from either argument or
    /// the actor's own transition bookkeeping.
    ///
    /// Every queued durability waiter receives its single terminal failure
    /// here. Once fenced, no later sync or acknowledgement can complete a
    /// waiter (both refuse through `ensure_ready`), so failing them promptly
    /// is the only outcome that avoids stranding them until shutdown.
    pub(super) fn fence_wal_transition(&mut self, error: &MidgeError, sealed_segment: Option<u64>) {
        let sealed_segment =
            sealed_segment.or_else(|| self.actors.wal_actor.fenced_sealed_segment());
        self.actors.wal_actor.fence_with_cause(
            &mut self.state,
            error.to_string(),
            error.severity() == cntryl_midge_core::common::Severity::Fenced,
        );
        // Read the cause back from the actor: it may already have fenced
        // itself as authority-lost (an epoch check that could not reach the
        // leader store), and both views must report the same cause.
        let authority_lost = self.actors.wal_actor.authority_lost();
        self.pipeline
            .wal_transition
            .fence(error.to_string(), sealed_segment, authority_lost);
        self.state.mark_persistence_anomaly();
        let generation = self.pipeline.durability.current_key();
        let waiters = self
            .pipeline
            .durability
            .drain_all_waiters_and_reset(generation);
        self.fail_durability_waiters(waiters, error);
    }

    /// Resolve a failed actor-side seal step.
    ///
    /// If the actor fenced itself, the step crossed an irreversible boundary
    /// and the protocol must fence with it. Otherwise nothing irreversible
    /// happened and the prepared obligation is rolled back so the seal can be
    /// retried. Consuming the ticket prevents the caller from continuing the
    /// actor side of a transition the protocol no longer tracks.
    pub(super) fn settle_failed_seal_step(&mut self, ticket: WalSealTicket, error: &MidgeError) {
        if self.actors.wal_actor.is_fenced() {
            // The actor records a sealed segment only once the rename happened,
            // so `None` here defers to its bookkeeping instead of guessing.
            self.fence_wal_transition(error, None);
        } else {
            self.pipeline.wal_transition.abandon_prepared_seal(ticket);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::create_test_local_event_loop;
    use cntryl_midge_core::common::MidgeError;

    #[test]
    fn should_fence_both_transition_views_from_a_single_helper() {
        // Arrange
        let mut event_loop = create_test_local_event_loop().expect("create local event loop");
        let error = MidgeError::Internal("injected".to_string());

        // Act
        event_loop.fence_wal_transition(&error, Some(3));

        // Assert
        assert!(event_loop.actors.wal_actor.is_fenced());
        assert!(event_loop.pipeline.wal_transition.is_fenced());
        assert_eq!(
            event_loop.pipeline.wal_transition.fenced_sealed_segment(),
            Some(3)
        );
        assert!(event_loop.state.persistence_anomaly_detected());
        assert!(matches!(
            event_loop.start_buffered_seal(0),
            Err(MidgeError::RecoveryFailed(_))
        ));
    }

    #[test]
    fn should_roll_back_prepared_seal_when_actor_stayed_operational() {
        // Arrange
        let mut event_loop = create_test_local_event_loop().expect("create local event loop");
        let segment = event_loop.state.wal.open_segment();
        let next = event_loop.state.wal.next_segment_id();
        let ticket = event_loop
            .pipeline
            .wal_transition
            .begin_seal(segment, next, 0)
            .expect("prepare seal");
        let error = MidgeError::Internal("reversible".to_string());

        // Act
        event_loop.settle_failed_seal_step(ticket, &error);

        // Assert
        assert!(!event_loop.actors.wal_actor.is_fenced());
        assert!(!event_loop.pipeline.wal_transition.is_fenced());
        assert!(!event_loop
            .pipeline
            .wal_transition
            .segment_is_tracked(segment));
        event_loop
            .pipeline
            .wal_transition
            .ensure_ready()
            .expect("rolled back seal must leave the protocol ready");
    }

    #[test]
    fn should_switch_segments_and_stay_ready_when_a_local_seal_settles() {
        // Arrange
        let mut event_loop = create_test_local_event_loop().expect("create local event loop");
        let next_segment_id = event_loop.state.wal.next_segment_id();

        // Act
        event_loop
            .start_buffered_seal(0)
            .and_then(|()| event_loop.settle_buffered_sync())
            .expect("local seal");

        // Assert
        assert_eq!(event_loop.state.wal.open_segment(), next_segment_id);
        assert_eq!(
            event_loop
                .state
                .wal
                .selected
                .map(|prefix| prefix.segment_id),
            Some(next_segment_id)
        );
        event_loop
            .pipeline
            .wal_transition
            .ensure_ready()
            .expect("a settled seal must leave the protocol ready");
        assert!(!event_loop.state.persistence_anomaly_detected());
    }
}
