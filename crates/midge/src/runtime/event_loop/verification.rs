use super::{EventLoop, HandleOutcome};
use crate::runtime::{RuntimeMsg, RuntimeResponse, VerificationBarrierAction};
use cntryl_midge_core::common::{MidgeError, MidgeResult};

impl EventLoop {
    pub(super) fn gate_message_for_flush_publication(
        &mut self,
        msg: RuntimeMsg,
    ) -> Option<RuntimeMsg> {
        if !self.publication.publication_gate.is_active() {
            return Some(msg);
        }
        if msg.defers_under_publication_gate() {
            self.publication.publication_gate.defer(msg);
            None
        } else {
            Some(msg)
        }
    }

    pub(super) fn gate_message_for_storage_verification(
        &mut self,
        msg: RuntimeMsg,
    ) -> Option<RuntimeMsg> {
        if self.publication.verification_barrier.token.is_none() {
            return Some(msg);
        }

        match msg.verification_barrier_action() {
            VerificationBarrierAction::Allow => Some(msg),
            VerificationBarrierAction::Defer => {
                self.defer_verification_message(msg);
                None
            }
            VerificationBarrierAction::Reject { request_id } => {
                self.reject_under_verification_barrier(msg, request_id);
                None
            }
        }
    }

    /// Fail a barrier-blocked message fast with `Busy`.
    ///
    /// Transaction applies may carry their own response channel, so the reply
    /// has to follow the channel the caller supplied rather than the router.
    ///
    /// `request_id` comes from [`VerificationBarrierAction::Reject`], so a
    /// message without one cannot reach here: it could not have been classified
    /// as `Reject` in the first place.
    fn reject_under_verification_barrier(&mut self, msg: RuntimeMsg, request_id: u64) {
        let error = cntryl_midge_core::common::MidgeError::Busy(
            "storage verification barrier is active".to_string(),
        );
        let response = RuntimeResponse::Error { request_id, error };
        match msg {
            RuntimeMsg::ApplyTransaction {
                response_tx: Some(response_tx),
                ..
            }
            | RuntimeMsg::ApplySpilledTransaction {
                response_tx: Some(response_tx),
                ..
            } => {
                let _ = response_tx.send(response);
            }
            _ => self.respond(request_id, response),
        }
    }
}

impl EventLoop {
    pub(super) fn defer_verification_message(&mut self, message: RuntimeMsg) {
        let is_duplicate_maintenance = matches!(message, RuntimeMsg::RetryGc)
            && self
                .publication
                .verification_barrier
                .deferred_messages
                .iter()
                .any(|pending| matches!(pending, RuntimeMsg::RetryGc));
        let is_duplicate_drop_shutdown = matches!(message, RuntimeMsg::Shutdown)
            && self
                .publication
                .verification_barrier
                .deferred_messages
                .iter()
                .any(|pending| matches!(pending, RuntimeMsg::Shutdown));
        if !is_duplicate_maintenance && !is_duplicate_drop_shutdown {
            self.publication
                .verification_barrier
                .deferred_messages
                .push_back(message);
        }
    }

    pub(super) fn begin_storage_verification(&mut self, request_id: u64) -> HandleOutcome {
        self.begin_layout_barrier(request_id, false)
    }

    pub(super) fn begin_backup_capture(&mut self, request_id: u64) -> HandleOutcome {
        if let Some(cf_id) = self.state.column_families.keys().copied().find(|&cf_id| {
            self.state
                .family_awaits_flush_for_durability(cf_id, self.state.sequence)
        }) {
            self.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: cntryl_midge_core::common::MidgeError::WriteStall(format!(
                        "flush column family {cf_id} before backup: unflushed best_effort writes have no WAL record"
                    )),
                },
            );
            return HandleOutcome::Continue;
        }
        let cloud = &self.actors.cloud_coordinator;
        // A mirror releases the local manifest gate after capturing its cut,
        // then may still advance the provider pointer independently.
        if cloud.metadata_mirror.is_running()
            || self
                .publication
                .metadata_publication_lock
                .pending_captures()
                != 0
            || cloud.cloud_wal_prune_worker.is_some()
            || cloud
                .hybrid_storage
                .as_ref()
                .is_some_and(|storage| storage.pending_upload_count() > 0)
        {
            self.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: cntryl_midge_core::common::MidgeError::Busy(
                        "cloud storage work is active during backup capture".to_string(),
                    ),
                },
            );
            return HandleOutcome::Continue;
        }
        self.begin_layout_barrier(request_id, true)
    }

    /// Freeze the storage layout for the caller of `request_id`.
    ///
    /// The barrier has no time limit: only its caller ends it. This request can
    /// wait behind a WAL sync for longer than its caller does, and the caller's
    /// end request does not wait with it. So a caller that is gone gets no
    /// barrier, whether it left before this runs or before the answer arrived.
    pub(super) fn begin_layout_barrier(
        &mut self,
        request_id: u64,
        sync_wal: bool,
    ) -> HandleOutcome {
        if self.routing.router.registered_at(request_id).is_none() {
            tracing::debug!(
                request_id,
                "dropping a storage barrier request whose caller stopped waiting"
            );
            return HandleOutcome::Continue;
        }
        let active_compactions = self
            .state
            .active_compactions
            .load(std::sync::atomic::Ordering::Acquire);
        let layout_is_changing = active_compactions > 0
            || !self.state.compaction.compacting_ssts.is_empty()
            || self.actors.flush_actor.is_inflight()
            || self.publication.publication_gate.is_active()
            // Its capture could not run until the barrier ends.
            || self.actors.cloud_coordinator.metadata_mirror.is_waiting();
        if self.publication.verification_barrier.token.is_some() || layout_is_changing {
            self.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: cntryl_midge_core::common::MidgeError::Busy(
                        "storage layout is busy or already being verified".to_string(),
                    ),
                },
            );
            return HandleOutcome::Continue;
        }

        // Verification reads the exact proof already recorded at sync.
        // Backup must also make the buffered tail durable.
        let cloud_backup = sync_wal && self.state.wal.cloud_owner().is_some();
        if sync_wal && !cloud_backup {
            if let Err(error) = self.sync_current_wal() {
                self.respond(request_id, RuntimeResponse::Error { request_id, error });
                return HandleOutcome::Continue;
            }
        }

        let result = if cloud_backup {
            self.cloud_backup_response(request_id)
        } else {
            self.barrier_response(request_id, sync_wal)
        };
        let response = match result {
            Ok(response) => response,
            Err(error) => {
                self.respond(request_id, RuntimeResponse::Error { request_id, error });
                return HandleOutcome::Continue;
            }
        };
        cntryl_midge_core::failpoints::fail_point!("midge::verification::before_barrier_response");
        // This thread makes every layout change, so none can come between the
        // answer and the activation.
        let delivered = self.routing.router.deliver(response);
        if delivered {
            let activated = self.publication.verification_barrier.activate(request_id);
            debug_assert!(activated);
        }
        HandleOutcome::Continue
    }

    fn cloud_backup_response(&mut self, request_id: u64) -> MidgeResult<RuntimeResponse> {
        self.check_lease_health()?;
        let deadline = self.registered_request_deadline(request_id);
        // Let the existing seal and receipt machinery complete its work. A
        // Busy response leaves admission open and the caller retries within
        // the original budget, without waiting on the provider here.
        if self.pipeline.pending_cloud_seal.is_some()
            || self.pipeline.selected_publication.is_some()
        {
            return Err(MidgeError::Busy("cloud WAL publication in progress".into()));
        }
        self.pipeline.wal_transition.ensure_ready()?;
        if self.state.wal.pending_writes > 0 {
            if !self.start_cloud_seal_within(&deadline)? {
                return Err(MidgeError::Fenced(
                    "cannot drain cloud WAL for backup".into(),
                ));
            }
            return Err(MidgeError::Busy(
                "cloud backup awaits WAL publication".into(),
            ));
        }
        let state = &self.state;
        if !matches!(
            state.health(),
            cntryl_midge_core::types::EngineHealth::Healthy
        ) {
            return Err(MidgeError::Fenced("unhealthy cloud backup source".into()));
        }
        let owner = state
            .wal
            .cloud_owner()
            .ok_or_else(|| MidgeError::Fenced("missing cloud owner".into()))?;
        let capture =
            owner.capture_backup(cntryl_midge_durability::selection::remote::BackupCapture {
                checkpoint: state.cloud_checkpoint(deadline)?,
                memory: state.local_view_budget()?,
            })?;
        Ok(RuntimeResponse::CloudBackupBarrier {
            request_id,
            capture,
        })
    }

    fn barrier_response(&self, request_id: u64, backup: bool) -> MidgeResult<RuntimeResponse> {
        let state = &self.state;
        let health = state.health();
        if let Some(owner) = state.wal.cloud_owner() {
            // Backup has its own draining barrier. An inspection may wait
            // for a preceding publication but never asks for a seal or sync.
            if backup {
                return Err(MidgeError::Fenced(
                    "cloud backup requires its own cut".into(),
                ));
            }
            if self.pipeline.pending_cloud_seal.is_some()
                || self.pipeline.selected_publication.is_some()
                || self.wal_group_in_flight()
            {
                return Err(MidgeError::Busy("cloud WAL transition in progress".into()));
            }
            owner.check(&state.fs, state.writer_epoch)?;
            let checkpoint =
                state.cloud_inspection_checkpoint(self.registered_request_deadline(request_id))?;
            let capture = owner.capture_inspection(checkpoint, state.local_view_budget()?)?;
            return Ok(RuntimeResponse::CloudInspectionBarrier {
                request_id,
                health,
                capture,
            });
        }
        if state.manifest.is_selected() || state.wal.selected.is_some() {
            let prefix = state
                .wal
                .selected
                .filter(|prefix| {
                    state.manifest.is_selected()
                        && !(backup && state.partial_apply_prefix)
                        && prefix.writer_epoch == state.writer_epoch
                })
                .ok_or_else(|| MidgeError::Fenced("no matching local storage prefix".into()))?;
            let capture = crate::runtime::protocol::LocalCapture {
                catalog: state.wal.local_catalog()?.clone(),
                prefix,
                memory: state.local_view_budget()?,
            };
            // The allocator skips unused reservations on restart. Its high
            // water mark can exceed every commit in the selected history.
            return Ok(RuntimeResponse::LocalStorageBarrier {
                request_id,
                health,
                sequence: state.applied_sequence,
                capture: Box::new(capture),
            });
        }
        Ok(RuntimeResponse::StorageVerificationBarrier {
            request_id,
            token: request_id,
            health,
            sequence: state.sequence,
        })
    }

    pub(super) fn end_storage_verification(
        &mut self,
        request_id: u64,
        token: u64,
    ) -> HandleOutcome {
        if self.publication.verification_barrier.token != Some(token) {
            self.respond(
                request_id,
                RuntimeResponse::Error {
                    request_id,
                    error: cntryl_midge_core::common::MidgeError::InvalidArgument(
                        "storage verification barrier token does not match".to_string(),
                    ),
                },
            );
            return HandleOutcome::Continue;
        }

        let deferred = self.publication.verification_barrier.release(token);
        let retirements = self
            .publication
            .verification_barrier
            .take_deferred_wal_retirements();
        if !retirements.is_empty() {
            self.retire_acked_local_wal_segments(&retirements);
        }
        for event in self
            .publication
            .verification_barrier
            .take_deferred_storage_events()
        {
            self.handle_storage_event(event);
        }
        if self.routing.pending_msg.is_none() {
            self.routing.pending_msg = deferred;
        }
        self.respond(request_id, RuntimeResponse::Ok { request_id });
        HandleOutcome::Continue
    }

    pub(super) fn restore_verification_deferred_message(&mut self) {
        if !self.shutdown.shutting_down
            && self.publication.verification_barrier.token.is_none()
            && self.routing.pending_msg.is_none()
        {
            self.routing.pending_msg = self
                .publication
                .verification_barrier
                .deferred_messages
                .pop_front();
        }
    }
}
