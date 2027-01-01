use super::{EventLoop, HandleOutcome};
use crate::runtime::{RuntimeMsg, RuntimeResponse};
use crossbeam::channel::Receiver;

pub(super) struct ManifestCoordinator;

impl ManifestCoordinator {
    fn reject_uncertain_ddl(event_loop: &EventLoop, request_id: u64) -> bool {
        if event_loop.ddl_requires_restart() {
            event_loop.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: cntryl_midge_core::common::MidgeError::Fenced(
                        "DDL authority is ambiguous; reopen before further changes".into(),
                    ),
                },
            );
            true
        } else {
            false
        }
    }

    pub(super) fn create_column_family(
        event_loop: &mut EventLoop,
        msg_rx: &Receiver<RuntimeMsg>,
        request_id: u64,
        name: &str,
    ) -> HandleOutcome {
        let deadline = event_loop.registered_request_deadline(request_id);
        if Self::reject_uncertain_ddl(event_loop, request_id) {
            return HandleOutcome::Continue;
        }
        if event_loop.state.wal.cloud_owner().is_some() {
            return event_loop.create_cloud_family(request_id, name);
        }
        if let Err(error) = crate::runtime::ddl::validate_column_family_name(name) {
            event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
            return HandleOutcome::Continue;
        }
        if let Err(error) = event_loop.validate_runtime_writer_lease_within(&deadline) {
            event_loop.respond(request_id, RuntimeResponse::Error { request_id, error });
            return HandleOutcome::Continue;
        }
        let result = event_loop.force_wal_sync(msg_rx).and_then(|()| {
            let cf_id =
                if let Some(existing) = event_loop.state.manifest.get_column_family_by_name(name) {
                    existing.id
                } else {
                    let edit = crate::runtime::ddl::create_edit(&event_loop.state, name)?;
                    let cf_id = match &edit {
                        cntryl_midge_durability::metadata::ManifestEdit::CreateColumnFamily {
                            id,
                            ..
                        } => *id,
                        _ => unreachable!("create_edit returned a non-create edit"),
                    };
                    crate::runtime::ddl::execute_within(&mut event_loop.state, &edit, &deadline)?;
                    cf_id
                };

            // Publish handles before replying, including when a post-commit
            // checkpoint fails or the caller times out.
            event_loop.publish_snapshot();
            event_loop.publish_family_catalog();
            Self::reach_create_reply_boundary();
            Ok(cf_id)
        });
        if result.is_err() {
            Self::record_ddl_authority_ambiguity(event_loop);
        }
        let resp = result.map_or_else(
            |error| RuntimeResponse::Error { request_id, error },
            |cf_id| RuntimeResponse::ColumnFamilyCreated { request_id, cf_id },
        );
        event_loop.publish_snapshot();
        event_loop.publish_family_catalog();
        event_loop.respond(request_id, resp);
        HandleOutcome::Continue
    }

    pub(super) fn drop_column_family(
        event_loop: &mut EventLoop,
        _msg_rx: &Receiver<RuntimeMsg>,
        request_id: u64,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        discard_unflushed: bool,
    ) -> HandleOutcome {
        let deadline = event_loop.registered_request_deadline(request_id);
        if Self::reject_uncertain_ddl(event_loop, request_id) {
            return HandleOutcome::Continue;
        }
        if event_loop.state.wal.cloud_owner().is_some() {
            let edit = crate::runtime::ddl::drop_edit(&event_loop.state, cf_id, discard_unflushed);
            return event_loop.start_cloud_family(request_id, edit);
        }
        // Validate before I/O so Busy/InvalidArgument remains the deterministic
        // result even when the WAL device is unhealthy. The event loop is
        // serialized, so the validated state cannot change before execution.
        let result = crate::runtime::ddl::drop_edit(&event_loop.state, cf_id, discard_unflushed)
            .and_then(|edit| {
                event_loop.validate_runtime_writer_lease_within(&deadline)?;
                event_loop.sync_current_wal()?;
                crate::runtime::ddl::execute_within(&mut event_loop.state, &edit, &deadline)
            });
        if let Err(error) = result {
            Self::record_ddl_authority_ambiguity(event_loop);
            event_loop.publish_snapshot();
            event_loop.publish_family_catalog();
            Self::respond_result(event_loop, request_id, Err(error));
        } else {
            Self::finish_committed_drop(event_loop, cf_id);
            Self::reach_drop_reply_boundary();
            Self::respond_result(event_loop, request_id, Ok(()));
        }
        HandleOutcome::Continue
    }

    pub(super) fn finish_committed_drop(
        event_loop: &mut EventLoop,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) {
        #[cfg(feature = "otel")]
        event_loop.state.flush_metrics.clear_caller(cf_id);
        Self::cancel_column_family_pending_work(event_loop, cf_id);
        event_loop.publish_snapshot();
        event_loop.publish_family_catalog();
        event_loop.wake_write_stall_waiters();
    }

    /// The selected root names the new family and readers can see it, but the
    /// caller has no reply yet.
    pub(super) fn reach_create_reply_boundary() {
        cntryl_midge_core::failpoints::fail_point!(
            "midge::ddl::after_create_selected_before_reply"
        );
    }

    /// The selected root no longer names the family, but the caller has no
    /// reply yet.
    pub(super) fn reach_drop_reply_boundary() {
        cntryl_midge_core::failpoints::fail_point!("midge::ddl::after_drop_selected_before_reply");
    }

    /// A post-commit visibility failure needs a fresh selected view on reopen.
    fn record_ddl_authority_ambiguity(event_loop: &mut EventLoop) {
        if event_loop.state.take_ddl_authority_ambiguous() {
            event_loop.authority.fencing.ddl_authority_ambiguous = true;
            event_loop.state.mark_persistence_anomaly();
            event_loop.publish_snapshot();
        }
    }

    pub(super) fn cancel_column_family_pending_work(
        event_loop: &mut EventLoop,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
    ) {
        event_loop.fail_parked_commits_of_dropped_family(cf_id);
        let error_message = format!("column family {cf_id} was dropped");
        event_loop.pipeline.compaction_retries.clear(cf_id);
        event_loop.fail_settle_waiters_for_dropped_family(cf_id);
        if let Some(waiters) = event_loop.publication.flush_barrier_waiters.remove(&cf_id) {
            for waiter in waiters {
                event_loop.respond(
                    waiter.request_id,
                    RuntimeResponse::Error {
                        request_id: waiter.request_id,
                        error: cntryl_midge_core::common::MidgeError::InvalidArgument(
                            error_message.clone(),
                        ),
                    },
                );
            }
        }

        for request_id in event_loop
            .pipeline
            .write_stall_waiters
            .take_column_family(cf_id)
        {
            event_loop.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: cntryl_midge_core::common::MidgeError::InvalidArgument(
                        error_message.clone(),
                    ),
                },
            );
        }
    }

    fn respond_result(
        event_loop: &mut EventLoop,
        request_id: u64,
        result: cntryl_midge_core::common::MidgeResult<()>,
    ) {
        let resp = result.map_or_else(
            |error| RuntimeResponse::Error { request_id, error },
            |()| RuntimeResponse::Ok { request_id },
        );
        event_loop.respond(request_id, resp);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::event_loop::tests::create_test_local_event_loop;

    #[test]
    fn should_fence_ddl_authority_from_recorded_state_not_error_text(
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        // Arrange: the DDL path records the ambiguity it could not resolve.
        // Rewording or wrapping its error must not change what happens here.
        let mut event_loop = create_test_local_event_loop()?;
        event_loop.state.mark_ddl_authority_ambiguous();

        // Act
        ManifestCoordinator::record_ddl_authority_ambiguity(&mut event_loop);

        // Assert
        assert!(event_loop.authority.fencing.ddl_authority_ambiguous);
        assert!(event_loop.state.persistence_anomaly_detected());
        Ok(())
    }

    #[test]
    fn should_not_fence_ddl_authority_when_nothing_recorded_the_ambiguity(
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        // Arrange
        let mut event_loop = create_test_local_event_loop()?;

        // Act
        ManifestCoordinator::record_ddl_authority_ambiguity(&mut event_loop);

        // Assert
        assert!(!event_loop.authority.fencing.ddl_authority_ambiguous);
        assert!(!event_loop.state.persistence_anomaly_detected());
        Ok(())
    }
}
