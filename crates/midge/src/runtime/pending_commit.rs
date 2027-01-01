//! A commit whose response is still owed, as the response router keeps it.
//!
//! The runtime, not the caller, runs the durability step that follows
//! application, so a caller that never asks still gets the step done.

use super::{RuntimeMsg, RuntimeResponse};
use cntryl_midge_core::common::MidgeError;
use cntryl_midge_core::types::ColumnFamilyId;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// Most submitted commits that may be unanswered at once.
pub(crate) const MAX_SUBMITTED_COMMITS: usize = 1024;

/// The durability a commit still owes its caller once it is applied.
#[derive(Clone, Copy)]
pub(crate) enum Confirmation {
    AtApplication,
    SyncAssertions,
    CoverAssertions(ColumnFamilyId),
    CoverWrite,
}

/// Holds what the transaction held, above all its snapshot's sequence, which
/// conflict checks need until the runtime has answered. Dropping it releases
/// that.
pub(crate) trait CommitObserver: Send + Sync {
    /// The commit is visible and its confirmation starts.
    fn applied(&self);
    /// Told about the response just before the caller is.
    fn answered(&mut self, response: &RuntimeResponse);
    /// The caller stopped waiting, so shutdown need not wait for it either.
    fn abandoned(&mut self);
}

/// Tells the holder of a commit handle, once, that the answer is there.
#[derive(Clone, Default)]
pub(crate) struct AnswerNotice(Arc<Mutex<NoticeState>>);

#[derive(Default)]
enum NoticeState {
    #[default]
    Open,
    Registered(Box<dyn FnOnce() + Send>),
    Answered,
}

impl AnswerNotice {
    /// Run `notify` when the answer is there, which may be now.
    pub(crate) fn register(&self, notify: Box<dyn FnOnce() + Send>) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(*state, NoticeState::Answered) {
            drop(state);
            notify();
        } else {
            let replaced = std::mem::replace(&mut *state, NoticeState::Registered(notify));
            drop(state);
            drop(replaced);
        }
    }

    fn fire(&self) {
        let state = std::mem::replace(
            &mut *self.0.lock().unwrap_or_else(PoisonError::into_inner),
            NoticeState::Answered,
        );
        let NoticeState::Registered(notify) = state else {
            return;
        };
        // This usually runs on the event loop, which must survive it.
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(notify)).is_err() {
            tracing::error!("a commit's answer callback panicked");
        }
    }
}

/// The engine's side of a notice. It fires when this is dropped, so a commit
/// whose answer is lost also wakes its caller.
pub(crate) struct AnswerGuard(AnswerNotice);

impl Drop for AnswerGuard {
    fn drop(&mut self) {
        self.0.fire();
    }
}

/// One of the places for submitted commits.
pub(crate) struct SubmittedSlot(Arc<AtomicUsize>);

impl SubmittedSlot {
    pub(crate) fn take(taken: &Arc<AtomicUsize>) -> Option<Self> {
        // Dropping the slot gives the count back, taken or not.
        let slot = Self(Arc::clone(taken));
        (taken.fetch_add(1, Ordering::SeqCst) < MAX_SUBMITTED_COMMITS).then_some(slot)
    }
}

impl Drop for SubmittedSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

pub(crate) struct PendingCommit {
    confirmation: Confirmation,
    /// The response of the application, once the confirmation has started.
    applied: Option<(RuntimeResponse, u64)>,
    /// Set for a submitted commit.
    slot: Option<SubmittedSlot>,
    observer: Box<dyn CommitObserver>,
    answer: Option<AnswerGuard>,
}

impl PendingCommit {
    pub(crate) fn new(
        confirmation: Confirmation,
        slot: Option<SubmittedSlot>,
        observer: Box<dyn CommitObserver>,
    ) -> Self {
        Self {
            confirmation,
            applied: None,
            answer: slot.is_some().then(|| AnswerGuard(AnswerNotice::default())),
            slot,
            observer,
        }
    }

    pub(crate) fn notice(&self) -> Option<AnswerNotice> {
        self.answer.as_ref().map(|answer| answer.0.clone())
    }

    /// Take over the notice, to drop it once the caller can see the answer.
    pub(crate) fn take_answer(&mut self) -> Option<AnswerGuard> {
        self.answer.take()
    }

    pub(crate) fn is_submitted(&self) -> bool {
        self.slot.is_some()
    }

    pub(crate) fn is_applied(&self) -> bool {
        self.applied.is_some()
    }

    pub(crate) fn abandon(&mut self) {
        self.observer.abandoned();
    }

    /// If `response` reports the application of a commit that still owes
    /// durability, keep it and return the request that confirms it.
    pub(crate) fn confirm_after(&mut self, response: &RuntimeResponse) -> Option<RuntimeMsg> {
        let RuntimeResponse::TransactionApplied {
            request_id,
            last_sequence,
            op_count,
            write_stall_hint,
        } = *response
        else {
            return None;
        };
        if self.applied.is_some() {
            return None;
        }
        let message = match self.confirmation {
            Confirmation::AtApplication => return None,
            Confirmation::SyncAssertions => RuntimeMsg::WalSync { request_id },
            Confirmation::CoverAssertions(family) => RuntimeMsg::WaitCloudDurable {
                request_id,
                sequence: last_sequence,
                asserted_family: Some(family),
            },
            Confirmation::CoverWrite => RuntimeMsg::SealWalForCloud {
                request_id,
                sequence: last_sequence,
                wait_for_ack: true,
            },
        };
        let applied = RuntimeResponse::TransactionApplied {
            request_id,
            last_sequence,
            op_count,
            write_stall_hint,
        };
        self.applied = Some((applied, last_sequence));
        self.observer.applied();
        Some(message)
    }

    /// The response the caller gets, when the runtime's last one is `response`.
    pub(crate) fn finish(mut self, response: RuntimeResponse) -> RuntimeResponse {
        let response = match self.applied.take() {
            None => response,
            Some((applied, sequence)) => match response {
                RuntimeResponse::Ok { .. } => applied,
                RuntimeResponse::Error { request_id, error } => RuntimeResponse::Error {
                    request_id,
                    error: match self.confirmation {
                        Confirmation::CoverWrite => post_apply_durability_error(error, sequence),
                        _ => error,
                    },
                },
                other => other,
            },
        };
        self.observer.answered(&response);
        response
    }
}

/// Classify a failure from the durability step that runs after a commit was
/// already applied and made visible. Retry-later kinds would invite callers
/// to apply a non-idempotent mutation twice. Every failure at this stage is
/// `OutcomeUnknown`: the cause cannot turn an applied write into `NotApplied`.
pub(crate) fn post_apply_durability_error(error: MidgeError, sequence: u64) -> MidgeError {
    match error {
        MidgeError::OutcomeUnknown(_) => error,
        other => MidgeError::OutcomeUnknown(format!(
            "transaction was applied at sequence {sequence}, but its durability \
                 could not be confirmed ({other}); treat the outcome as unknown"
        )),
    }
}

impl std::fmt::Debug for PendingCommit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PendingCommit")
            .field("submitted", &self.is_submitted())
            .field("applied", &self.is_applied())
            .finish_non_exhaustive()
    }
}
