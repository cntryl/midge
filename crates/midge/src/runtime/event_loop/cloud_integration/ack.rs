//! Cloud acknowledgement, failure, and backpressure handling.

use super::super::durability_sync::CompletionSource;
use super::super::EventLoop;
use crate::runtime::wal_transition_boundary::WalTransitionBoundary;
use cntryl_midge_durability::wal::publish::OwedSegment;

impl EventLoop {
    /// Advance the cloud durability frontier through `ready_segments`, the
    /// published contiguous run ending at `durable`, and complete its waiters.
    pub(super) fn commit_contiguous_cloud_ack(
        &mut self,
        ready_segments: &[OwedSegment],
        durable: OwedSegment,
    ) {
        if let Err(error) = self.pipeline.wal_transition.begin_ack(durable.segment_id) {
            self.fence_cloud_ack_transition(ready_segments, &error);
            return;
        }
        if let Err(error) = WalTransitionBoundary::BeforeAccountingTransfer.check() {
            self.fence_cloud_ack_transition(ready_segments, &error);
            return;
        }

        self.state
            .wal
            .frontiers
            .advance_cloud_to(durable.max_sequence);
        tracing::debug!(
            segment_id = durable.segment_id,
            cloud_durable_seq = self.state.wal.frontiers.cloud_durable(),
            "Cloud upload complete"
        );
        if let Err(error) = WalTransitionBoundary::AfterAccountingTransfer.check() {
            self.fence_cloud_ack_transition(ready_segments, &error);
            return;
        }

        if let Err(error) = WalTransitionBoundary::BeforeWaiterCompletion.check() {
            self.fence_cloud_ack_transition(ready_segments, &error);
            return;
        }
        for segment in ready_segments {
            let waiters = self
                .pipeline
                .durability
                .complete_waiters_at(segment.segment_id);
            self.complete_durability_waiters(waiters, CompletionSource::CloudAck);
            if let Err(error) = self
                .pipeline
                .wal_transition
                .note_cloud_durable(segment.segment_id)
            {
                self.fence_cloud_ack_transition(ready_segments, &error);
                return;
            }
        }

        if let Err(error) = self.pipeline.wal_transition.finish_ack(durable.segment_id) {
            self.fence_cloud_ack_transition(ready_segments, &error);
            return;
        }

        for segment in ready_segments {
            if let Some(enqueued_at) = self
                .pipeline
                .durability
                .retire_cloud_segment(segment.segment_id)
            {
                self.state.diagnostics.record(|m| {
                    m.record_cloud_async_wal_ack_latency_us(Self::elapsed_micros_to_u64(
                        enqueued_at.elapsed(),
                    ));
                });
            }
        }

        // The selected history retains its own immutable WAL.
        for segment in ready_segments {
            if let Err(error) = self
                .pipeline
                .wal_transition
                .retire_cloud_durable(segment.segment_id)
            {
                self.fence_cloud_ack_transition(ready_segments, &error);
                return;
            }
        }
    }

    fn fence_cloud_ack_transition(
        &mut self,
        ready_segments: &[OwedSegment],
        error: &cntryl_midge_core::common::MidgeError,
    ) {
        let first_segment = ready_segments.first().map(|segment| segment.segment_id);
        // Fencing fails every queued waiter exactly once; nothing keyed at or
        // after the uncommitted segments can complete without a restart.
        self.fence_wal_transition(error, first_segment);
        tracing::error!(%error, ?first_segment, "cloud WAL acknowledgement transition fenced");
    }
}
