//! Typed append admission and physical completion for the loop-owned pipeline.

use super::traits::WalAppendError;
use cntryl_midge_core::common::MidgeError;
use crossbeam::channel::{Receiver, Select, TryRecvError};
use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub struct WalAppendPrefix {
    pub barrier_id: u64,
    pub writer_epoch: u64,
    pub segment_id: u64,
    pub first_sequence: u64,
    pub last_sequence: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub struct WalAppendCompletion {
    pub prefix: WalAppendPrefix,
    pub start_offset: u64,
    pub(crate) last_record_offset: u64,
    pub end_offset: u64,
    pub(crate) elapsed: Duration,
}

pub type AppendResult = Result<WalAppendCompletion, WalAppendError>;
type AcknowledgeAppend = Box<dyn Fn(&WalAppendCompletion) -> Result<(), MidgeError> + Send + Sync>;

/// The owner must retain its lexical root until this callback is terminal.
/// A deadline observed by the caller does not cancel admitted physical work.
#[doc(hidden)]
pub struct WalPendingAppend {
    response: Receiver<AppendResult>,
    failure: Arc<dyn Fn() -> Option<MidgeError> + Send + Sync>,
    _root: Option<crate::lease::WriterEffectGroup>,
    settled: Cell<bool>,
    acknowledge: AcknowledgeAppend,
}

impl WalPendingAppend {
    pub(crate) fn new(
        response: Receiver<AppendResult>,
        failure: Arc<dyn Fn() -> Option<MidgeError> + Send + Sync>,
        root: Option<crate::lease::WriterEffectGroup>,
        acknowledge: AcknowledgeAppend,
    ) -> Self {
        Self {
            response,
            failure,
            _root: root,
            settled: Cell::new(false),
            acknowledge,
        }
    }

    /// Register for readiness. Consume the result through `try_complete`.
    pub fn register_receipt<'a>(&'a self, select: &mut Select<'a>) -> usize {
        select.recv(&self.response)
    }

    pub fn try_complete(&self) -> Option<AppendResult> {
        if self.settled.get() {
            return None;
        }
        let result = match self.response.try_recv() {
            Ok(result) => result,
            Err(TryRecvError::Empty) => return None,
            Err(TryRecvError::Disconnected) => {
                Err(WalAppendError::unknown((self.failure)().unwrap_or_else(
                    || MidgeError::Internal("WAL writer exited before append completion".into()),
                )))
            }
        };
        self.settled.set(true);
        Some(result.and_then(|completion| {
            (self.acknowledge)(&completion).map_err(WalAppendError::unknown)?;
            Ok(completion)
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::traits::WalAppendError;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn prefix() -> WalAppendPrefix {
        WalAppendPrefix {
            barrier_id: 3,
            writer_epoch: 5,
            segment_id: 7,
            first_sequence: 11,
            last_sequence: 13,
        }
    }

    fn completion(prefix: WalAppendPrefix) -> WalAppendCompletion {
        WalAppendCompletion {
            prefix,
            start_offset: 64,
            last_record_offset: 71,
            end_offset: 82,
            elapsed: Duration::from_millis(2),
        }
    }

    #[test]
    fn should_acknowledge_matching_append_once_after_receipt_arrives() {
        // Arrange
        let (sender, response) = crossbeam::channel::bounded(1);
        let acknowledgements = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&acknowledgements);
        let pending = WalPendingAppend::new(
            response,
            Arc::new(|| None),
            None,
            Box::new(move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        );

        // Act
        let empty = pending.try_complete();
        sender
            .send(Ok(completion(prefix())))
            .expect("pending receipt receiver remains alive");
        let completed = pending.try_complete();
        let repeated = pending.try_complete();

        // Assert
        assert!(empty.is_none());
        assert_eq!(
            completed.expect("receipt is ready").unwrap().prefix,
            prefix()
        );
        assert!(repeated.is_none());
        assert_eq!(acknowledgements.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn should_return_writer_failure_once_when_append_receipt_channel_disconnects() {
        // Arrange
        let (sender, response) = crossbeam::channel::bounded(1);
        let pending = WalPendingAppend::new(
            response,
            Arc::new(|| Some(MidgeError::Fenced("writer lost authority".into()))),
            None,
            Box::new(|_| Ok(())),
        );
        drop(sender);

        // Act
        let failure = pending.try_complete();
        let repeated = pending.try_complete();

        // Assert
        let failure = failure.expect("disconnected receipt is terminal");
        assert!(matches!(
            failure,
            Err(WalAppendError {
                error: MidgeError::Fenced(_),
                unchanged: false,
                ..
            })
        ));
        assert!(repeated.is_none());
    }

    #[test]
    fn should_classify_append_acknowledgement_failure_as_unknown() {
        // Arrange
        let (sender, response) = crossbeam::channel::bounded(1);
        let acknowledgements = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&acknowledgements);
        let pending = WalPendingAppend::new(
            response,
            Arc::new(|| None),
            None,
            Box::new(move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                Err(MidgeError::Internal("tail update failed".into()))
            }),
        );
        sender
            .send(Ok(completion(prefix())))
            .expect("pending receipt receiver remains alive");

        // Act
        let result = pending.try_complete();
        let repeated = pending.try_complete();

        // Assert
        assert!(matches!(
            result,
            Some(Err(WalAppendError {
                error: MidgeError::Internal(_),
                unchanged: false,
                ..
            }))
        ));
        assert!(repeated.is_none());
        assert_eq!(acknowledgements.load(Ordering::SeqCst), 1);
    }
}
