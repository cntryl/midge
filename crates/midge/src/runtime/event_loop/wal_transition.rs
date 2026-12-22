//! Event-loop side of the WAL durability transition protocol.
//!
//! The protocol itself lives in `crate::runtime::wal_transition`. This module
//! owns the only two ways the event loop may leave a transition:
//! [`EventLoop::fence_wal_transition`] fences the actor and the protocol
//! together, and [`EventLoop::settle_failed_seal_step`] either fences or rolls
//! back a seal depending on whether the actor crossed an irreversible step.
//! Every seal and sync path in the event loop routes its failures through
//! these two helpers so the actor and protocol views cannot diverge.

use crate::runtime::actors::wal::WalRotationReceipt;
use crate::runtime::wal_transition::WalSealTicket;
use cntryl_midge_core::common::{MidgeError, MidgeResult};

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
        // Nothing more is published, so no upload needs these links again.
        self.actors
            .cloud_coordinator
            .cloud_wal
            .release_commit_links();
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

    /// Rotate a local WAL only through the paired lifecycle protocol.
    pub(super) fn rotate_local_wal_transition(&mut self) -> MidgeResult<WalRotationReceipt> {
        if self.wal_group_in_flight() && !self.pipeline.wal_transition.is_fenced() {
            return Err(MidgeError::WriteStall(
                "local WAL rotation is deferred while WAL work is in flight".into(),
            ));
        }
        self.pipeline.wal_transition.ensure_ready()?;
        let segment_id = self.state.wal.open_segment();
        let next_segment_id = self.state.wal.history.ledger().next_segment_id();
        let max_sequence = self.actors.wal_actor.open_segment_max_sequence();
        let ticket =
            self.pipeline
                .wal_transition
                .begin_seal(segment_id, next_segment_id, max_sequence)?;

        let receipt = match self.actors.wal_actor.rotate(&mut self.state, &ticket) {
            Ok(receipt) => receipt,
            Err(error) => {
                self.settle_failed_seal_step(ticket, &error);
                return Err(error);
            }
        };
        if let Err(error) = self.pipeline.wal_transition.note_sealed(&ticket, receipt) {
            self.fence_wal_transition(&error, Some(segment_id));
            return Err(error);
        }
        if let Err(error) = self.pipeline.wal_transition.finish_seal(ticket, receipt) {
            self.fence_wal_transition(&error, Some(segment_id));
            return Err(error);
        }
        if let Err(error) = self.pipeline.wal_transition.retire_local_seal(segment_id) {
            self.fence_wal_transition(&error, Some(segment_id));
            return Err(error);
        }
        Ok(receipt)
    }

    /// Paired `CloudAsync` seal used by acknowledgement fixtures that must
    /// control remote publication explicitly without bypassing lifecycle
    /// bookkeeping.
    #[cfg(test)]
    pub(super) fn seal_cloud_wal_without_enqueue_for_test(&mut self) -> MidgeResult<(u64, u64)> {
        self.pipeline.wal_transition.ensure_ready()?;
        let segment_id = self.state.wal.open_segment();
        let next_segment_id = self.state.wal.history.ledger().next_segment_id();
        let max_sequence = self.actors.wal_actor.open_segment_max_sequence();
        let ticket =
            self.pipeline
                .wal_transition
                .begin_seal(segment_id, next_segment_id, max_sequence)?;
        let flushed = match self
            .actors
            .wal_actor
            .flush_for_cloud_upload(&mut self.state, &ticket)
        {
            Ok(flushed) => flushed,
            Err(error) => {
                self.settle_failed_seal_step(ticket, &error);
                return Err(error);
            }
        };
        if flushed != max_sequence {
            let error = MidgeError::Internal(
                "cloud WAL fixture observed inconsistent seal accounting".to_string(),
            );
            self.fence_wal_transition(&error, None);
            return Err(error);
        }
        let receipt = match self.actors.wal_actor.rotate(&mut self.state, &ticket) {
            Ok(receipt) => receipt,
            Err(error) => {
                self.settle_failed_seal_step(ticket, &error);
                return Err(error);
            }
        };
        if let Err(error) = self.pipeline.wal_transition.note_sealed(&ticket, receipt) {
            self.finish_failed_cloud_seal_transition(receipt, &error);
            return Err(error);
        }
        if let Err(error) = self
            .pipeline
            .durability
            .rotate_from_to(segment_id, next_segment_id)
        {
            self.finish_failed_cloud_seal_transition(receipt, &error);
            return Err(error);
        }
        self.pipeline
            .durability
            .record_cloud_segment_inflight(segment_id, max_sequence);
        if let Err(error) = self.pipeline.wal_transition.note_queued(segment_id) {
            self.finish_failed_cloud_seal_transition(receipt, &error);
            return Err(error);
        }
        self.actors
            .wal_actor
            .complete_cloud_upload_seal(&mut self.state, receipt);
        self.pipeline.durability.record_cloud_flush();
        if let Err(error) = self.pipeline.wal_transition.finish_seal(ticket, receipt) {
            self.finish_failed_cloud_seal_transition(receipt, &error);
            return Err(error);
        }
        Ok((segment_id, max_sequence))
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::create_test_state;
    use super::super::EventLoop;
    #[cfg(feature = "failpoints")]
    use crate::runtime::wal_transition_boundary::WalTransitionBoundary;
    use crate::runtime::{ResponseRouter, RuntimeConfig};
    use cntryl_midge_core::common::MidgeError;
    use cntryl_midge_core::io::{Fs, MockFs};
    use std::sync::Arc;

    fn create_local_event_loop() -> EventLoop {
        let state = create_test_state();
        let router = Arc::new(ResponseRouter::new());
        let config = RuntimeConfig {
            wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::Batched,
            ..RuntimeConfig::default()
        };
        let mut event_loop = EventLoop::new(
            state,
            false,
            router,
            config.clone(),
            crate::runtime::event_loop::FlushWorkerMode::Inline,
        )
        .expect("create event loop");
        // A file-backed WAL over a mock directory, so rotations go through
        // its segment ledger without touching the host.
        let fs: Arc<dyn Fs> = Arc::new(MockFs::new());
        event_loop.state.wal.history = crate::runtime::wal_history::WalHistory::open(
            Arc::clone(&fs),
            event_loop.state.wal.open_segment(),
            0,
        )
        .expect("start the mock WAL ledger");
        let mut wal_actor = crate::runtime::actors::WalActor::open(
            &event_loop.state,
            config.wal_durability_policy,
            config.wal_batch_config,
            config.writer_epoch,
            config.storage_io_timeout,
        )
        .expect("open the mock WAL");
        EventLoop::configure_wal_actor(
            &event_loop.state,
            &mut wal_actor,
            &config,
            event_loop.authority.read_resources.as_ref(),
        );
        event_loop.actors.wal_actor = wal_actor;
        event_loop
    }

    #[test]
    fn should_fence_both_transition_views_from_a_single_helper() {
        // Arrange
        let mut event_loop = create_local_event_loop();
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
            event_loop.rotate_local_wal_transition(),
            Err(MidgeError::RecoveryFailed(_))
        ));
    }

    #[test]
    fn should_roll_back_prepared_seal_when_actor_stayed_operational() {
        // Arrange
        let mut event_loop = create_local_event_loop();
        let ticket = event_loop
            .pipeline
            .wal_transition
            .begin_seal(1, 2, 0)
            .expect("prepare seal");
        let error = MidgeError::Internal("reversible".to_string());

        // Act
        event_loop.settle_failed_seal_step(ticket, &error);

        // Assert
        assert!(!event_loop.actors.wal_actor.is_fenced());
        assert!(!event_loop.pipeline.wal_transition.is_fenced());
        assert!(!event_loop.pipeline.wal_transition.segment_is_tracked(1));
        event_loop
            .pipeline
            .wal_transition
            .ensure_ready()
            .expect("rolled back seal must leave the protocol ready");
    }

    #[test]
    fn should_commit_local_rotation_as_one_protocol_transition() {
        // Arrange
        let mut event_loop = create_local_event_loop();
        let segment_id = event_loop.state.wal.open_segment();

        // Act
        let receipt = event_loop
            .rotate_local_wal_transition()
            .expect("local rotation");

        // Assert
        assert_eq!(receipt.sealed_segment(), segment_id);
        assert_eq!(event_loop.state.wal.open_segment(), segment_id + 1);
        assert!(!event_loop
            .pipeline
            .wal_transition
            .segment_is_tracked(segment_id));
        event_loop
            .pipeline
            .wal_transition
            .ensure_ready()
            .expect("committed rotation must leave the protocol ready");
        assert!(!event_loop.state.persistence_anomaly_detected());
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_keep_both_transition_views_consistent_at_every_local_rotation_boundary() {
        // Arrange
        let _test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
        let scenario = fail::FailScenario::setup();

        for boundary in WalTransitionBoundary::LOCAL_ROTATION_BOUNDARIES {
            let mut event_loop = create_local_event_loop();
            let segment_id = event_loop.state.wal.open_segment();
            fail::cfg(boundary.failpoint_name(), "return")
                .expect("configure local rotation boundary");

            // Act
            let error = event_loop
                .rotate_local_wal_transition()
                .expect_err("configured boundary must interrupt rotation");
            fail::remove(boundary.failpoint_name());

            // Assert
            assert!(matches!(error, MidgeError::Internal(_)), "{boundary:?}");
            // The footer is the first irreversible step (#843); only the
            // ledger's rotation moves the open segment.
            let irreversible = matches!(
                boundary,
                WalTransitionBoundary::AfterFooter | WalTransitionBoundary::AfterLedgerRotate
            );
            let rotated = boundary == WalTransitionBoundary::AfterLedgerRotate;
            assert_eq!(
                event_loop.state.wal.open_segment(),
                segment_id + u64::from(rotated),
                "{boundary:?}: only a rotation the ledger recorded moves the open segment"
            );
            assert_eq!(
                event_loop.actors.wal_actor.is_fenced(),
                irreversible,
                "{boundary:?}"
            );
            assert_eq!(
                event_loop.pipeline.wal_transition.is_fenced(),
                irreversible,
                "{boundary:?}"
            );
            assert_eq!(
                event_loop.state.persistence_anomaly_detected(),
                irreversible,
                "{boundary:?}"
            );
            if irreversible {
                assert_eq!(
                    event_loop.pipeline.wal_transition.fenced_sealed_segment(),
                    Some(segment_id),
                    "{boundary:?}: the sealed file must be recorded for restart recovery"
                );
                assert!(event_loop
                    .pipeline
                    .wal_transition
                    .segment_is_tracked(segment_id));
                assert!(matches!(
                    event_loop.rotate_local_wal_transition(),
                    Err(MidgeError::RecoveryFailed(_))
                ));
            } else {
                assert!(!event_loop
                    .pipeline
                    .wal_transition
                    .segment_is_tracked(segment_id));
                event_loop
                    .rotate_local_wal_transition()
                    .expect("reversible failure must be retryable");
                assert_eq!(event_loop.state.wal.open_segment(), segment_id + 1);
            }
        }

        scenario.teardown();
    }
}
