//! Charge the on-disk cache independently of remote upload ownership.

use super::super::retirement::{self, Verification};
use super::{CacheJournal, LeaderStore, Prefix, Selector, DEFAULT_STORAGE_IO_TIMEOUT};
use crate::selection::local::{check_namespace, read};
use crate::selection::table::VerifiedTable;
use cntryl_midge_core::{
    io::{open_persistent_handle, FsError, FsPath, OpenOptions},
    MidgeError, MidgeResult,
};
use cntryl_midge_storage::LocalStorageBudget;
use crossbeam::channel::{Receiver, RecvError};
use std::time::Duration;

pub(super) struct PrivateWal {
    pub budget: LocalStorageBudget,
    pending: Vec<Prefix>,
    /// Boxed: the journal is one variant of the worker's log.
    checking: Option<Box<Verification>>,
}

impl CacheJournal {
    /// Account for retained files, including interrupted writes that are no
    /// longer part of the selected history, before allowing client writes.
    ///
    /// # Errors
    /// Refuses an unreadable cache inventory or unrepresentable total.
    pub(in crate::selection) fn attach_storage_budget<'a>(
        &mut self,
        limit: u64,
        selected: impl Fn(&str) -> Option<&'a VerifiedTable>,
    ) -> MidgeResult<LocalStorageBudget> {
        self.check()?;
        let fs = &self.journal.selector.fs;
        let mut wal = 0_u64;
        let mut scratch = 0_u64;
        for entry in fs
            .list_dir(&FsPath::new("."))
            .map_err(FsError::into_midge)?
        {
            if entry.is_dir {
                continue;
            }
            // Selected cloud tables live remotely. A local output can survive
            // a crash or a failed unlink, but a name alone never authorizes
            // us to delete it. Account its full extent until proven removed.
            let bytes = if entry.name.starts_with("WAL-") || entry.name.starts_with("HISTORY-") {
                &mut wal
            } else if std::path::Path::new(&entry.name)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
            {
                if selected(&entry.name).is_some_and(|output| self.discard_scratch(output)) {
                    continue;
                }
                &mut scratch
            } else {
                continue;
            };
            let size = fs
                .metadata(&FsPath::new(entry.name))
                .map_err(FsError::into_midge)?
                .len;
            *bytes = bytes
                .checked_add(size)
                .ok_or_else(|| MidgeError::NoSpace("private cache inventory overflow".into()))?;
        }
        let budget = LocalStorageBudget::for_recovery(limit, wal);
        budget.reconcile_startup_scratch_residue(scratch)?;
        let authority = self
            .authority
            .upgrade()
            .ok_or_else(|| MidgeError::Fenced("private cache closed".into()))?;
        authority.check()?;
        authority
            .storage
            .set(budget.clone())
            .map_err(|_| MidgeError::Fenced("duplicate private cache budget".into()))?;
        self.journal.selector.private_history =
            Some(crate::selection::history::PrivateHistory::new(
                budget.clone(),
                self.journal.edit_memory.clone(),
            ));
        self.disk = Some(PrivateWal {
            budget: budget.clone(),
            pending: Vec::new(),
            checking: None,
        });
        Ok(budget)
    }

    fn discard_scratch(&self, table: &VerifiedTable) -> bool {
        let selector = &self.journal.selector;
        let root = &selector.selected;
        let fs = selector.fs.as_ref();
        if selector.fenced || self.check().is_err() {
            return false;
        }
        let mut removed = false;
        let _ = selector.lease.with_writer_epoch(
            &selector.lease.journal_holder(root.owner),
            root.epoch,
            DEFAULT_STORAGE_IO_TIMEOUT,
            &mut || {
                if check_namespace(fs, selector.namespace).is_ok()
                    && read(fs, root.database).is_ok_and(|current| current == *root)
                    && table.check_contents(fs).is_ok()
                    && self.check().is_ok()
                {
                    let path = FsPath::new(table.id().name());
                    removed =
                        fs.remove_file(&path).is_ok() || matches!(fs.exists(&path), Ok(false));
                }
            },
        );
        removed
    }
}

impl PrivateWal {
    pub(super) fn defer(&mut self, files: Vec<Prefix>) {
        for prefix in &files {
            self.budget.defer_wal_release(prefix.end);
        }
        self.pending.extend(files);
    }

    fn reclaim(
        &mut self,
        selector: &Selector,
        history: Option<&mut crate::selection::history::PrivateHistory>,
        finished: Option<(Prefix, bool)>,
    ) {
        let current = &selector.selected;
        let fs = selector.fs.as_ref();
        if check_namespace(fs, selector.namespace).is_err()
            || !read(fs, current.database).is_ok_and(|root| root == *current)
        {
            return;
        }
        if let Some(history) = history {
            history.reclaim(fs, current);
        }
        if let Some((prefix, exact)) = finished {
            // A flush still has to check these rows against its table.
            let path = crate::selection::local::segment_path(prefix.segment);
            let spare = open_persistent_handle(fs, &path, OpenOptions::READ_ONLY).ok();
            let removed = exact && retirement::unlink_verified(selector, prefix);
            self.budget.finish_wal_release(prefix.end, removed);
            if let Some(file) = spare.filter(|_| removed) {
                let segment = prefix.segment;
                self.budget.keep_spare(segment, prefix.end, file.into());
            }
            self.pending.retain(|entry| entry.segment != prefix.segment);
        }
    }
}

impl CacheJournal {
    /// Run only on the owning worker, outside a publication. A stale owner
    /// cannot remove work from a successor's cache or claim free space.
    pub(in crate::selection::local::journal) fn retry_retirement(&mut self) -> bool {
        let Some(disk) = self.disk.as_mut().filter(|disk| !disk.pending.is_empty()) else {
            return false;
        };
        cntryl_midge_core::failpoints::fail_point!(
            "midge::cloud::before_local_wal_retirement",
            |_| true
        );
        let finished = disk.checking.as_deref_mut().and_then(Verification::outcome);
        if finished.is_none() && disk.checking.is_some() {
            return true;
        }
        self.release_retired(finished);
        let Some(disk) = self.disk.as_mut() else {
            return false;
        };
        // A refused removal keeps its finished check for the next attempt.
        if finished.is_some_and(|(done, _)| {
            disk.pending
                .iter()
                .all(|prefix| prefix.segment != done.segment)
        }) {
            disk.checking = None;
        }
        if disk.checking.is_none() {
            let fs = &self.journal.selector.fs;
            disk.checking = disk
                .pending
                .first()
                .and_then(|&prefix| Verification::start(fs.clone(), prefix))
                .map(Box::new);
        }
        !disk.pending.is_empty()
    }

    fn release_retired(&mut self, finished: Option<(Prefix, bool)>) {
        let Some(disk) = self.disk.as_mut() else {
            return;
        };
        let mut history = self.journal.selector.private_history.take();
        let selector = &self.journal.selector;
        let current = &selector.selected;
        if !selector.fenced {
            let _ = selector.lease.with_writer_epoch(
                &selector.lease.journal_holder(current.owner),
                current.epoch,
                DEFAULT_STORAGE_IO_TIMEOUT,
                &mut || disk.reclaim(selector, history.as_mut(), finished),
            );
        }
        self.journal.selector.private_history = history;
    }

    pub(in crate::selection::local::journal) fn next_request<T>(
        &mut self,
        requests: &Receiver<T>,
    ) -> Result<Option<T>, RecvError> {
        let checking = self
            .disk
            .as_mut()
            .and_then(|disk| disk.checking.as_deref_mut());
        retirement::next_request(requests, checking, Duration::from_millis(50))
    }

    /// A closing writer waits for the removals it has already accepted.
    pub(in crate::selection::local::journal) fn finish_retirement(&mut self) {
        while self.retry_retirement() {
            let Some(check) = self.disk.as_mut().and_then(|disk| disk.checking.take()) else {
                return;
            };
            let (prefix, pending) = (check.file, self.pending_retirements());
            self.release_retired(Some((prefix, (*check).finish())));
            if self.pending_retirements() == pending {
                // Authority is gone. Leave the files to their next owner.
                return;
            }
        }
    }

    fn pending_retirements(&self) -> usize {
        self.disk.as_ref().map_or(0, |disk| disk.pending.len())
    }
}
