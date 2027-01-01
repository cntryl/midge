//! Commits that the caller does not wait for.

use cntryl_midge_core::common::{MidgeError, MidgeResult};
use std::time::Duration;

/// A commit made with [`Transaction::submit`](crate::Transaction::submit).
#[derive(Debug)]
#[must_use = "the commit's outcome is only available from its handle"]
pub struct CommitHandle {
    result: MidgeResult<u64>,
}

impl CommitHandle {
    pub(crate) fn ready(result: MidgeResult<u64>) -> Self {
        Self { result }
    }

    /// The commit's sequence or error, or `None` while it is still open.
    pub fn try_result(&mut self) -> Option<MidgeResult<u64>> {
        self.wait(Duration::ZERO)
    }

    /// Like [`Self::try_result`], but wait up to `timeout` first.
    pub fn wait(&mut self, _timeout: Duration) -> Option<MidgeResult<u64>> {
        Some(
            self.result
                .as_ref()
                .map(|sequence| *sequence)
                .map_err(MidgeError::replay),
        )
    }
}
