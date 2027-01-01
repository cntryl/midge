//! Cloud reservations run on the control owner. Hold only the unadmitted
//! head request here, leaving the bounded WAL queue to order its successors.

use super::{DeferredMutation, EventLoop, MidgeError, MidgeResult, RuntimeMsg};
use crate::runtime::actors::wal::WalActor;
use cntryl_midge_durability::wal::traits::SelectedWalPrefix;
use crossbeam::channel::{Receiver, TryRecvError};

pub(super) struct PendingGrant {
    message: RuntimeMsg,
    expected: SelectedWalPrefix,
    /// `None` while the control owner's queue had no room for the request.
    pub(super) receipt: Option<Receiver<MidgeResult<SelectedWalPrefix>>>,
}

impl EventLoop {
    pub(in crate::runtime::event_loop) fn cache_grant_needed(
        &self,
        message: &RuntimeMsg,
    ) -> Option<SelectedWalPrefix> {
        let operations = match message {
            RuntimeMsg::ApplyTransaction { ops, .. } => ops.len(),
            RuntimeMsg::ApplySpilledTransaction { source, .. } => source.len(),
            _ => return None,
        };
        WalActor::private_grant_for(&self.state, operations)
    }

    pub(in crate::runtime::event_loop) fn gate_cache_grant(
        &mut self,
        message: RuntimeMsg,
    ) -> Option<RuntimeMsg> {
        let Some(expected) = self.cache_grant_needed(&message) else {
            return Some(message);
        };
        let result = self
            .pipeline
            .wal_transition
            .ensure_ready()
            .and_then(|()| self.check_accepted_work_authority())
            .and_then(|()| self.request_cache_grant(expected));
        // A busy control owner, for example during a slow upload, says nothing
        // about this write. It keeps its place and asks again.
        let receipt = match result {
            Ok(receipt) => Ok(Some(receipt)),
            Err(MidgeError::Busy(_)) => Ok(None),
            Err(error) => Err(error),
        };
        match receipt {
            Ok(receipt) => {
                self.pipeline.wal_commits.grant = Some(PendingGrant {
                    message,
                    expected,
                    receipt,
                });
            }
            Err(error) => self.reject_pipeline_message(message, error),
        }
        None
    }

    fn request_cache_grant(
        &self,
        expected: SelectedWalPrefix,
    ) -> MidgeResult<Receiver<MidgeResult<SelectedWalPrefix>>> {
        cntryl_midge_core::failpoints::fail_point!("midge::cloud::refuse_grant_request", |_| {
            Err(MidgeError::Busy("failpoint: control queue full".into()))
        });
        self.state
            .wal
            .cloud_owner()
            .ok_or_else(|| MidgeError::Fenced("missing cloud grant owner".into()))?
            .reserve(expected.sequence_limit, expected.segment_id)
    }

    pub(super) fn progress_cache_grant(&mut self) {
        let Some(grant) = self.pipeline.wal_commits.grant.take() else {
            return;
        };
        let Some(receipt) = &grant.receipt else {
            // The prefix may have moved on, so work out the grant again.
            if let Some(message) = self.gate_cache_grant(grant.message) {
                self.pipeline
                    .wal_commits
                    .deferred
                    .push_front(DeferredMutation {
                        message,
                        reservation: None,
                    });
            }
            return;
        };
        let result = match receipt.try_recv() {
            Ok(result) => result,
            Err(TryRecvError::Empty) => {
                self.pipeline.wal_commits.grant = Some(grant);
                return;
            }
            Err(TryRecvError::Disconnected) => Err(MidgeError::OutcomeUnknown(
                "private WAL grant receipt lost".into(),
            )),
        };
        let result = result.and_then(|confirmed| {
            self.pipeline.wal_transition.ensure_ready()?;
            self.check_accepted_work_authority()?;
            if confirmed != grant.expected {
                return Err(MidgeError::Fenced(
                    "private WAL grant prefix changed".into(),
                ));
            }
            self.state.wal.selected = Some(confirmed);
            Ok(())
        });
        match result {
            Ok(()) => self
                .pipeline
                .wal_commits
                .deferred
                .push_front(DeferredMutation {
                    message: grant.message,
                    reservation: None,
                }),
            Err(error) => {
                self.fence_wal_transition(&error, None);
                self.reject_pipeline_message(grant.message, error);
            }
        }
    }
}
