//! Hashing a retired file reads all of it, so a helper does that. Only the
//! journal thread unlinks, after rechecking everything that can have changed.

use super::segment_path;
use crate::selection::{local, Prefix};
use cntryl_midge_core::io::{stream::FileReader, Fs};
use crossbeam::channel::{bounded, never, Receiver, RecvError, TryRecvError};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

/// The selected identity of a retired file.
pub(in crate::selection::local::journal) trait Retired:
    Clone + Send + 'static
{
    /// Whether the file holds exactly the selected bytes.
    fn holds_exactly(&self, fs: &dyn Fs) -> bool;
}

impl Retired for Prefix {
    // A selected prefix may have a longer, unselected suffix, so the whole
    // physical file must match.
    fn holds_exactly(&self, fs: &dyn Fs) -> bool {
        let Ok(file) = local::required_file(fs, &segment_path(self.segment)) else {
            return false;
        };
        if !file.len().is_ok_and(|length| length == self.end) {
            return false;
        }
        let Ok(reader) = FileReader::new(file) else {
            return false;
        };
        cntryl_midge_core::failpoints::fail_point!("midge::wal::before_retired_segment_verify");
        // Prefix verification streams through a fixed 8 KiB scratch buffer.
        self.verify(reader).is_ok()
    }
}

/// One file whose content a helper is checking.
pub(in crate::selection::local::journal) struct Verification<T = Prefix> {
    pub(in crate::selection::local::journal) file: T,
    done: Receiver<bool>,
    exact: Option<bool>,
    helper: Option<JoinHandle<()>>,
}

impl<T: Retired> Verification<T> {
    /// Returns nothing if no helper can start. The caller keeps the file.
    pub(in crate::selection::local::journal) fn start(fs: Arc<dyn Fs>, file: T) -> Option<Self> {
        let target = file.clone();
        let (finished, done) = bounded(1);
        let gate = cntryl_midge_core::failpoints::worker_gate();
        let helper = std::thread::Builder::new()
            .name("midge-wal-retire".into())
            .spawn(move || {
                let exact = gate.run(|| target.holds_exactly(fs.as_ref()));
                let _ = finished.send(exact);
            })
            .ok()?;
        Some(Self {
            file,
            done,
            exact: None,
            helper: Some(helper),
        })
    }

    /// The file and whether it matched, once the helper has finished. A
    /// lost helper proves nothing.
    pub(in crate::selection::local::journal) fn outcome(&mut self) -> Option<(T, bool)> {
        if self.exact.is_none() {
            self.exact = match self.done.try_recv() {
                Ok(exact) => Some(exact),
                Err(TryRecvError::Disconnected) => Some(false),
                Err(TryRecvError::Empty) => None,
            };
        }
        self.exact.map(|exact| (self.file.clone(), exact))
    }

    /// Block until the helper finishes, for a writer that is closing.
    pub(in crate::selection::local::journal) fn finish(mut self) -> bool {
        self.exact
            .take()
            .unwrap_or_else(|| self.done.recv().unwrap_or(false))
    }
}

impl<T> Drop for Verification<T> {
    fn drop(&mut self) {
        // The helper reads through the writer's filesystem. Do not outlive it.
        if let Some(helper) = self.helper.take() {
            let _ = helper.join();
        }
    }
}

/// Wait for a request, but wake for a finished helper or to retry retirement.
/// Returns nothing when there is retirement work to look at again.
pub(in crate::selection::local::journal) fn next_request<T, F>(
    requests: &Receiver<T>,
    checking: Option<&mut Verification<F>>,
    retry: Duration,
) -> Result<Option<T>, RecvError> {
    let mut checking = checking;
    let done = checking
        .as_ref()
        .filter(|check| check.exact.is_none())
        .map_or_else(never, |check| check.done.clone());
    crossbeam::channel::select! {
        recv(requests) -> request => request.map(Some),
        recv(done) -> exact => {
            if let Some(check) = checking.as_mut() {
                check.exact = Some(exact.unwrap_or(false));
            }
            Ok(None)
        }
        default(retry) => Ok(None),
    }
}
