//! Cloud acknowledgement, failure, and backpressure handling.

use super::super::durability_sync::CompletionSource;
use super::super::EventLoop;
use crate::runtime::wal_transition_boundary::WalTransitionBoundary;
use cntryl_midge_core::common::OperationDeadline;
use cntryl_midge_durability::wal::publish::OwedSegment;

/// Failed upload attempts a cloud-durability waiter waits through. From then
/// on every failure fails the waiters it blocks, while the storage queue
/// keeps retrying the upload.
const WAL_UPLOAD_ATTEMPTS_OWED_TO_WAITERS: u32 = 3;

impl EventLoop {
    pub(crate) fn tick_hybrid_storage(&mut self) {
        self.tick_hybrid_storage_with_deadline(None);
    }

    pub(in crate::runtime::event_loop) fn tick_hybrid_storage_within(
        &mut self,
        deadline: &OperationDeadline,
    ) {
        self.tick_hybrid_storage_with_deadline(Some(deadline));
    }

    fn tick_hybrid_storage_with_deadline(&mut self, deadline: Option<&OperationDeadline>) {
        self.reap_cloud_publication();
        self.reap_metadata_mirror();
        self.reap_cloud_wal_prune_worker();
        let Some(storage) = &self.actors.cloud_coordinator.hybrid_storage else {
            return;
        };

        // Drive async storage uploads.
        // In push-channel mode, completion events are delivered via `hybrid_storage_events`.
        // In polling mode, `process_uploads()` returns completion events.
        let storage_events = storage.process_uploads();
        for event in storage_events {
            self.handle_storage_event_with_deadline(event, deadline);
        }
        self.wake_write_stall_waiters();
    }

    pub(crate) fn drain_hybrid_storage_events(&mut self) {
        self.drain_hybrid_storage_events_with_deadline(None);
    }

    pub(in crate::runtime::event_loop) fn drain_hybrid_storage_events_within(
        &mut self,
        deadline: &OperationDeadline,
    ) {
        self.drain_hybrid_storage_events_with_deadline(Some(deadline));
    }

    fn drain_hybrid_storage_events_with_deadline(&mut self, deadline: Option<&OperationDeadline>) {
        let Some(rx) = &self.actors.cloud_coordinator.hybrid_storage_events else {
            return;
        };

        let rx = rx.clone();

        while let Ok(event) = rx.try_recv() {
            self.handle_storage_event_with_deadline(event, deadline);
        }
    }

    pub(crate) fn handle_storage_event(&mut self, event: cntryl_midge_storage::StorageEvent) {
        self.handle_storage_event_with_deadline(event, None);
    }

    /// Whether an event only affects WAL durability accounting, and so can be
    /// handled while storage verification holds its barrier. Anything that
    /// can move SST or WAL files waits for the barrier instead.
    fn is_verification_safe_storage_event(event: &cntryl_midge_storage::StorageEvent) -> bool {
        matches!(
            event,
            cntryl_midge_storage::StorageEvent::CloudAck { .. }
                | cntryl_midge_storage::StorageEvent::CloudWalPublicationComplete { .. }
                | cntryl_midge_storage::StorageEvent::CloudMetadataMirrorComplete { .. }
                | cntryl_midge_storage::StorageEvent::CloudFail { .. }
                | cntryl_midge_storage::StorageEvent::CloudWalPruneAttemptFailed { .. }
                | cntryl_midge_storage::StorageEvent::BackpressureOn
        )
    }

    fn handle_storage_event_with_deadline(
        &mut self,
        event: cntryl_midge_storage::StorageEvent,
        deadline: Option<&OperationDeadline>,
    ) {
        // Only the cache owner's exact receipt can discharge a selected cut.
        if self.state.wal.cloud_owner().is_some()
            && matches!(
                event,
                cntryl_midge_storage::StorageEvent::CloudAck { .. }
                    | cntryl_midge_storage::StorageEvent::CloudFail { .. }
                    | cntryl_midge_storage::StorageEvent::CloudWalPublicationComplete { .. }
                    | cntryl_midge_storage::StorageEvent::CloudWalPruneComplete { .. }
                    | cntryl_midge_storage::StorageEvent::CloudWalPruneAttemptFailed { .. }
            )
        {
            return;
        }
        if self.publication.verification_barrier.is_active()
            && !Self::is_verification_safe_storage_event(&event)
        {
            self.publication
                .verification_barrier
                .defer_storage_event(event);
            return;
        }
        match event {
            cntryl_midge_storage::StorageEvent::CloudMetadataMirrorComplete {
                operation_id,
                writer_epoch,
            } => {
                self.complete_metadata_mirror(operation_id, writer_epoch);
            }
            cntryl_midge_storage::StorageEvent::CloudWalPublicationComplete {
                operation_id,
                writer_epoch,
            } => {
                self.complete_cloud_publication(operation_id, writer_epoch);
            }
            cntryl_midge_storage::StorageEvent::CloudAck {
                segment_id,
                max_sequence,
            } => {
                self.handle_storage_event_cloud_ack(segment_id, max_sequence, deadline);
            }
            cntryl_midge_storage::StorageEvent::CloudFail {
                segment_id,
                error,
                failures,
                failure_kind,
            } => {
                self.handle_storage_event_cloud_fail(segment_id, &error, failures, failure_kind);
            }
            cntryl_midge_storage::StorageEvent::CloudWalPruneComplete { segment_id, result } => {
                self.handle_storage_event_cloud_wal_prune_complete(segment_id, result);
            }
            cntryl_midge_storage::StorageEvent::CloudWalPruneAttemptFailed {
                segment_id,
                error,
            } => {
                self.actors
                    .cloud_coordinator
                    .cloud_wal
                    .fail_prune(segment_id);
                tracing::debug!(
                    segment_id,
                    error = %error,
                    "Cloud WAL prune preflight failed; retaining authority for retry"
                );
            }
            cntryl_midge_storage::StorageEvent::BackpressureOn => {
                tracing::warn!("storage backpressure activated — pausing flushes");
                self.state.set_write_stalled(true);
            }
            cntryl_midge_storage::StorageEvent::BackpressureOff => {
                tracing::info!("storage backpressure released — resuming normal operation");
                if self.state.write_stalled() {
                    self.state.set_write_stalled(false);
                }
                self.wake_write_stall_waiters();
                self.drain_auto_flush_memtables();
            }
            _ => {}
        }
    }

    /// A storage-owned upload attempt failed. The storage queue retries it
    /// with backoff until it succeeds, so the runtime only fails the waiters
    /// whose attempts are spent; it never requeues. A failure no retry can
    /// fix ends the upload and fences the writer.
    fn handle_storage_event_cloud_fail(
        &mut self,
        segment_id: u64,
        error: &str,
        failures: u32,
        failure_kind: cntryl_midge_storage::CloudUploadFailureKind,
    ) {
        use cntryl_midge_storage::CloudUploadFailureKind;
        if !failure_kind.ends_upload() && failures < WAL_UPLOAD_ATTEMPTS_OWED_TO_WAITERS {
            tracing::warn!(
                segment_id,
                %error,
                "Cloud WAL upload attempt failed; storage queue retries it"
            );
            return;
        }
        let error = match failure_kind {
            // The commit is applied and its upload keeps retrying, so it may
            // still become durable: the outcome is unknown, never a failure.
            CloudUploadFailureKind::Timeout | CloudUploadFailureKind::Other => {
                cntryl_midge_core::common::MidgeError::Timeout(format!(
                    "Cloud durability unconfirmed after {failures} failed upload attempts; \
                     the upload keeps retrying, so treat the outcome as unknown: {error}"
                ))
            }
            CloudUploadFailureKind::Corruption => {
                cntryl_midge_core::common::MidgeError::Corruption(format!(
                    "cloud WAL segment {segment_id} cannot be uploaded: {error}"
                ))
            }
            CloudUploadFailureKind::Fenced => cntryl_midge_core::common::MidgeError::Fenced(
                format!("cloud WAL segment {segment_id} upload stopped: {error}"),
            ),
        };
        if !failure_kind.ends_upload() {
            self.fail_cloud_upload_waiters(segment_id, &error);
        } else if self.owns_cloud_upload(segment_id) {
            self.fence_cloud_upload(segment_id, &error);
        } else {
            tracing::warn!(
                segment_id,
                %error,
                "ignored ended cloud WAL upload for a segment the runtime no longer owns"
            );
        }
    }

    /// Whether `error`, a failed readback or publication of `segment_id`'s
    /// upload, is shared maintenance memory pressure the upload can wait
    /// out. The caller then requeues it without failing its waiters.
    pub(super) fn defer_cloud_ack_for_memory(
        &mut self,
        segment_id: u64,
        error: &cntryl_midge_core::common::MidgeError,
        deadline: &OperationDeadline,
    ) -> bool {
        let contention =
            cntryl_midge_core::common::resource_budget::ResourceContention::from_error(error);
        if !deadline.is_expired()
            && contention.is_some_and(|contention| {
                self.actors
                    .cloud_coordinator
                    .hybrid_storage
                    .as_ref()
                    .and_then(|storage| storage.maintenance_memory())
                    .is_some_and(|budget| contention.is_blocked_by(&budget))
            })
        {
            // Shared maintenance pressure is backpressure, not a failed
            // accepted write. Keep its waiter and sealed local WAL while
            // the upload backlog owns a bounded retry.
            tracing::debug!(segment_id, %error, "deferring WAL catalog publication for shared memory");
            return true;
        }
        false
    }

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

        self.state.wal.advance_cloud_through(durable.max_sequence);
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

        if self.state.wal.cloud_owner().is_some() {
            // The selected history retains its own immutable WAL. Never retire
            // these segments through the legacy file ledger.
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
            return;
        }
        let ready_ids: Vec<u64> = ready_segments
            .iter()
            .map(|segment| segment.segment_id)
            .collect();
        if self.publication.verification_barrier.is_active() {
            // Verification replays the local WAL and reads the SSTs, so hold
            // the retirement, prune and flush until the barrier releases. The
            // acknowledgement itself has already completed its waiters.
            tracing::debug!(
                segments = ready_ids.len(),
                "deferring acknowledged local WAL retirement under the verification barrier"
            );
            self.publication
                .verification_barrier
                .defer_wal_retirements(&ready_ids);
            return;
        }
        self.retire_acked_local_wal_segments(&ready_ids);
    }

    /// Retire local WAL segments whose cloud acknowledgement has committed,
    /// then run the maintenance that retirement enables.
    pub(in crate::runtime::event_loop) fn retire_acked_local_wal_segments(
        &mut self,
        ready_segment_ids: &[u64],
    ) {
        for ready_segment_id in ready_segment_ids {
            if let Err(error) = self.retire_cloud_local_wal(
                *ready_segment_id,
                crate::runtime::event_loop::coordination::LocalRetirement::CLOUD_DURABLE,
            ) {
                self.fence_wal_transition(&error, Some(*ready_segment_id));
                tracing::error!(%error, segment_id = *ready_segment_id, "cloud WAL obligation retirement fenced");
                return;
            }
        }
        if let Err(error) = WalTransitionBoundary::AfterCommitBeforeReturn.check() {
            self.state.mark_persistence_anomaly();
            tracing::warn!(%error, "cloud WAL acknowledgement committed before injected return boundary");
        }
        self.prune_cloud_wal_segments_covered_by_manifest();
        self.drain_auto_flush_memtables();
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

    fn handle_storage_event_cloud_wal_prune_complete(
        &mut self,
        segment_id: u64,
        result: cntryl_midge_storage::StorageOutcome<()>,
    ) {
        let admitted = self
            .actors
            .cloud_coordinator
            .cloud_wal
            .release_prune(segment_id);
        if !admitted {
            tracing::debug!(segment_id, "ignored stale cloud WAL prune completion");
            return;
        }
        // Retire any remaining local cache copy after catalog authority.
        if let Err(error) = self.retire_cloud_local_wal(
            segment_id,
            crate::runtime::event_loop::coordination::LocalRetirement::default(),
        ) {
            self.fence_wal_transition(&error, Some(segment_id));
            tracing::error!(%error, segment_id, "cloud WAL obligation retirement fenced");
        }
        self.actors
            .cloud_coordinator
            .cloud_wal
            .reset_catalog_retirement_retry();
        self.pipeline.background_compaction_schedule.mark_due();
        match result {
            cntryl_midge_storage::StorageOutcome::Ok(()) => {
                self.actors
                    .cloud_coordinator
                    .cloud_wal
                    .retire_pruned(segment_id);
                tracing::debug!(segment_id, "Pruned cloud-covered remote WAL segment");
            }
            cntryl_midge_storage::StorageOutcome::Err(error) => {
                // The authoritative catalog entry is retired before physical
                // deletion is attempted. A failed delete is therefore a safe
                // ignored orphan. Storage owns its bounded conditional retry
                // independently of the now-absent catalog entry.
                self.actors
                    .cloud_coordinator
                    .cloud_wal
                    .retire_pruned(segment_id);
                self.state.mark_persistence_anomaly();
                tracing::warn!(
                    segment_id,
                    error = %error,
                    "Cloud WAL authority was retired; conditional physical cleanup remains with storage"
                );
            }
        }
        // Tests observe delivery after authority and the local cache retire.
        cntryl_midge_core::failpoints::fail_point!("midge::cloud::after_wal_prune_complete");
    }

    /// Shared cloud budget for the work that answers `segment_id`.
    ///
    /// Derived from the latest live caller waiting on this segment or on a
    /// later segment that depends on this frontier gap. Time already spent
    /// queued is charged against that caller's budget, while an older expired
    /// caller cannot prematurely fail a newer dependent waiter. Once every
    /// caller has abandoned, the accepted WAL obligation continues through
    /// bounded maintenance attempts so provider latency cannot monopolize the
    /// event loop.
    pub(super) fn cloud_ack_deadline(&self, segment_id: u64) -> OperationDeadline {
        let request_ids = self
            .pipeline
            .durability
            .cloud_durability_request_ids_at_or_after(segment_id);
        if request_ids.is_empty() {
            return OperationDeadline::from_budget(self.routing.runtime_response_timeout);
        }
        let latest_start = request_ids
            .iter()
            .filter_map(|request_id| self.routing.router.registered_at(*request_id))
            .max();
        latest_start.map_or_else(
            || OperationDeadline::from_budget(self.routing.runtime_response_timeout),
            |latest_start| {
                OperationDeadline::from_start(latest_start, self.routing.runtime_response_timeout)
            },
        )
    }

    /// Add `context` to an error from the cloud acknowledgement path without
    /// changing how callers classify it: a retryable or fencing failure stays
    /// retryable or fencing, so a durability waiter told to retry later is not
    /// handed a defect. Only kinds with no retry meaning become `Internal`.
    pub(super) fn cloud_ack_error(
        context: &str,
        error: cntryl_midge_core::common::MidgeError,
    ) -> cntryl_midge_core::common::MidgeError {
        use cntryl_midge_core::common::MidgeError;
        match error {
            MidgeError::Timeout(message) => MidgeError::Timeout(format!("{context}: {message}")),
            MidgeError::Fenced(message) => MidgeError::Fenced(format!("{context}: {message}")),
            MidgeError::Busy(message) => MidgeError::Busy(format!("{context}: {message}")),
            MidgeError::WriteStall(message) => {
                MidgeError::WriteStall(format!("{context}: {message}"))
            }
            MidgeError::NoSpace(message) => MidgeError::NoSpace(format!("{context}: {message}")),
            MidgeError::Aborted(message) => MidgeError::Aborted(format!("{context}: {message}")),
            MidgeError::LeaseHeld(message) => {
                MidgeError::LeaseHeld(format!("{context}: {message}"))
            }
            MidgeError::LeaseUnavailable(message) => {
                MidgeError::LeaseUnavailable(format!("{context}: {message}"))
            }
            io @ MidgeError::Io(_) => io,
            other => MidgeError::Internal(format!("{context}: {other}")),
        }
    }

    /// Whether the runtime still owns `segment_id`'s cloud obligation, or a
    /// caller still waits on it. A segment retired after cloud durability
    /// was proven is neither, so a late storage event about it must not
    /// mutate ownership, frontier, or waiter state it does not cover.
    pub(super) fn owns_cloud_upload(&self, segment_id: u64) -> bool {
        self.pipeline.wal_transition.owns_segment(segment_id)
            || self
                .pipeline
                .durability
                .cloud_segment_max_sequence(segment_id)
                .is_some()
            || !self
                .pipeline
                .durability
                .cloud_durability_request_ids_at(segment_id)
                .is_empty()
    }

    /// A completed upload of `segment_id` failed its readback, publication
    /// or lease check: withdraw it, fail the waiters it blocks, and hand it
    /// to the runtime backlog for a fresh upload.
    pub(super) fn requeue_failed_cloud_upload(
        &mut self,
        segment_id: u64,
        error: &cntryl_midge_core::common::MidgeError,
    ) {
        if self.settle_failed_cloud_upload(segment_id, error) {
            self.requeue_cloud_upload(segment_id);
        }
    }

    /// Withdraw the failed upload of `segment_id` and fail the waiters it
    /// blocks. Returns whether the runtime still owns the segment, so it is
    /// to be uploaded again.
    pub(super) fn settle_failed_cloud_upload(
        &mut self,
        segment_id: u64,
        error: &cntryl_midge_core::common::MidgeError,
    ) -> bool {
        if !self.owns_cloud_upload(segment_id) {
            tracing::warn!(
                segment_id,
                %error,
                "ignored cloud WAL failure for a segment the runtime no longer owns"
            );
            return false;
        }
        self.state.cloud.forget_pending_upload(segment_id);
        self.actors
            .cloud_coordinator
            .cloud_wal
            .withdraw_upload(segment_id);
        self.fail_blocked_waiters(segment_id, error);
        if let Err(registration_error) = self.pipeline.wal_transition.note_requeued(segment_id) {
            self.fence_wal_transition(&registration_error, Some(segment_id));
            tracing::error!(%registration_error, segment_id, "cloud WAL failure could not preserve transition ownership");
        }
        true
    }

    /// Hand `segment_id`, whose upload was withdrawn, back to the runtime
    /// backlog for a fresh upload after the retry delay. Every upload that
    /// comes back to the runtime goes through here, so the backlog is its
    /// one retry owner.
    pub(super) fn requeue_cloud_upload(&mut self, segment_id: u64) {
        // Keep the segment in the inflight frontier and preserve its request
        // identities. The accepted local WAL remains owned for callerless
        // retry, so invalidating those identities would let a client retry
        // create a second mutation that could also become durable. A later
        // ACK may already be buffered, but it cannot advance the frontier
        // until this segment is uploaded and verified again.
        let Some(max_sequence) = self
            .pipeline
            .durability
            .cloud_segment_max_sequence(segment_id)
        else {
            tracing::error!(
                segment_id,
                "could not requeue failed cloud WAL publication because its inflight sequence maximum is unknown"
            );
            return;
        };
        let local_path = cntryl_midge_durability::wal::segment_key(segment_id);
        let history = &self.state.wal.history;
        if history.segment_files().is_none()
            || !matches!(self.state.fs.exists(&local_path), Ok(true))
        {
            tracing::error!(
                segment_id,
                path = local_path.0,
                "could not requeue failed cloud WAL publication because its local segment is missing"
            );
            return;
        }
        // Only a sealed ledger member is history worth uploading again; the
        // runtime owning any other segment is a bug.
        if let Err(not_member) = self.actors.cloud_coordinator.cloud_wal.requeue(
            segment_id,
            max_sequence,
            history.ledger(),
        ) {
            let error = cntryl_midge_core::common::MidgeError::Internal(format!(
                "could not requeue failed cloud WAL upload: {not_member}"
            ));
            self.fence_wal_transition(&error, Some(segment_id));
            tracing::error!(%error, segment_id, "cloud WAL upload requeue fenced");
        }
    }

    /// A storage-owned upload of `segment_id` spent the attempts its waiters
    /// are owed. Fail them; the storage queue keeps the upload and retries it.
    fn fail_cloud_upload_waiters(
        &mut self,
        segment_id: u64,
        error: &cntryl_midge_core::common::MidgeError,
    ) {
        if !self.owns_cloud_upload(segment_id) {
            tracing::warn!(
                segment_id,
                %error,
                "ignored cloud WAL failure for a segment the runtime no longer owns"
            );
            return;
        }
        self.fail_blocked_waiters(segment_id, error);
    }

    /// Fail the waiters a failure at `segment_id` blocks: its own, and those
    /// of every later cloud durability generation. An earlier sealed
    /// generation can still close independently when its acknowledgement
    /// arrives.
    fn fail_blocked_waiters(
        &mut self,
        segment_id: u64,
        error: &cntryl_midge_core::common::MidgeError,
    ) {
        self.state.mark_persistence_anomaly();
        tracing::error!(segment_id, error = %error, "Cloud upload failed");
        let waiters = self
            .pipeline
            .durability
            .drain_waiters_at_or_after(segment_id);
        self.fail_durability_waiters(waiters, error);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::event_loop::tests::create_test_cloud_event_loop;
    use cntryl_midge_core::common::MidgeError;

    #[test]
    fn should_keep_retry_classification_given_retryable_failure_when_cloud_ack_adds_context() {
        // Arrange
        let retryable = [
            MidgeError::Timeout("upload budget".into()),
            MidgeError::Busy("catalog lock".into()),
            MidgeError::WriteStall("upload backlog".into()),
            MidgeError::NoSpace("staging".into()),
            MidgeError::LeaseUnavailable("provider".into()),
        ];

        // Act
        let reported: Vec<MidgeError> = retryable
            .into_iter()
            .map(|error| EventLoop::cloud_ack_error("ack", error))
            .collect();

        // Assert: severity survives and the context is attached.
        for error in &reported {
            assert!(
                matches!(
                    error.severity(),
                    cntryl_midge_core::common::Severity::Backpressure
                        | cntryl_midge_core::common::Severity::Transient
                ),
                "retryable failure must stay retryable: {error:?}"
            );
            assert!(error.to_string().contains("ack: "), "{error}");
        }
        let fenced = EventLoop::cloud_ack_error("ack", MidgeError::Fenced("epoch".into()));
        assert!(matches!(fenced, MidgeError::Fenced(message) if message.starts_with("ack: ")));
        let defect = EventLoop::cloud_ack_error("ack", MidgeError::Corruption("bad".into()));
        assert!(matches!(defect, MidgeError::Internal(message) if message.starts_with("ack: ")));
    }

    #[test]
    fn should_reject_unrelated_resource_failure_when_shared_budget_is_in_use() {
        // Arrange
        let mut el = create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )
        .unwrap();
        let budget = el
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .unwrap()
            .maintenance_memory()
            .unwrap();
        let _held = budget.reserve(1, "unrelated retained memory").unwrap();
        let error = MidgeError::ResourceLimit("identity space exhausted".into());

        // Act
        let deferred = el.defer_cloud_ack_for_memory(1, &error, &OperationDeadline::unbounded());

        // Assert
        assert!(!deferred);
    }

    #[test]
    fn should_reject_oversized_reservation_when_shared_budget_is_in_use() {
        // Arrange
        let mut el = create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )
        .unwrap();
        let budget = el
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .unwrap()
            .maintenance_memory()
            .unwrap();
        let _held = budget.reserve(1, "retained memory").unwrap();
        let error = budget
            .reserve(budget.limit() + 1, "oversized catalog")
            .unwrap_err();

        // Act
        let deferred = el.defer_cloud_ack_for_memory(1, &error, &OperationDeadline::unbounded());

        // Assert
        assert!(!deferred);
    }

    #[test]
    fn should_reject_contention_when_it_belongs_to_another_budget() {
        // Arrange
        let mut el = create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )
        .unwrap();
        let shared = el
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .unwrap()
            .maintenance_memory()
            .unwrap();
        let _shared_held = shared
            .reserve(shared.limit(), "shared maintenance")
            .unwrap();
        let other = cntryl_midge_core::common::resource_budget::ResourceBudget::new(10)
            .with_contention_errors();
        let _other_held = other.reserve(10, "other pool").unwrap();
        let error = other.reserve(1, "other request").unwrap_err();

        // Act
        let deferred = el.defer_cloud_ack_for_memory(1, &error, &OperationDeadline::unbounded());

        // Assert
        assert!(!deferred);
    }

    #[test]
    fn should_reject_contention_when_ack_deadline_has_expired() {
        // Arrange
        let mut el = create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )
        .unwrap();
        let budget = el
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .unwrap()
            .maintenance_memory()
            .unwrap()
            .with_contention_errors();
        // Background maintenance started with the event loop can briefly hold
        // part of the shared budget, so wait for it to drain before taking the
        // whole limit.
        let reserve_deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let _held = loop {
            match budget.reserve(budget.limit(), "active maintenance") {
                Ok(held) => break held,
                Err(error) => {
                    assert!(
                        std::time::Instant::now() < reserve_deadline,
                        "shared maintenance budget never drained: {error}"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
            }
        };
        let error = budget.reserve(1, "catalog request").unwrap_err();
        let deadline = OperationDeadline::from_budget(std::time::Duration::ZERO);

        // Act
        let deferred = el.defer_cloud_ack_for_memory(1, &error, &deadline);

        // Assert
        assert!(!deferred);
    }

    #[test]
    fn should_defer_ack_when_sibling_reservation_succeeds_after_admission_failure() {
        // Arrange
        let mut el = create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )
        .unwrap();
        let budget = el
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .unwrap()
            .maintenance_memory()
            .unwrap()
            .with_contention_errors();
        let reserve_deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let _held = loop {
            match budget.reserve(budget.limit() - 64, "active maintenance") {
                Ok(held) => break held,
                Err(error) => {
                    assert!(
                        std::time::Instant::now() < reserve_deadline,
                        "shared maintenance budget never drained: {error}"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
            }
        };
        let failed_catalog_error = budget
            .reserve(128, "catalog readback")
            .expect_err("catalog admission must fail while the pool is full");
        let _sibling = budget
            .reserve(1, "sibling catalog publication")
            .expect("sibling catalog reservation fits");

        // Act
        let deferred = el.defer_cloud_ack_for_memory(
            7,
            &failed_catalog_error,
            &OperationDeadline::unbounded(),
        );

        // Assert
        assert!(
            deferred,
            "a sibling success must not erase the failure's cause"
        );
    }
}
