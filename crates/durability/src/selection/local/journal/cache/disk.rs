//! Charge the on-disk cache independently of remote upload ownership.

use super::{CacheJournal, LeaderStore, Prefix, Selector, DEFAULT_STORAGE_IO_TIMEOUT};
use crate::selection::local::{check_namespace, read};
use cntryl_midge_core::{
    io::{FsError, FsPath},
    MidgeError, MidgeResult,
};
use cntryl_midge_storage::LocalStorageBudget;

pub(super) struct PrivateWal {
    pub budget: LocalStorageBudget,
    pending: Vec<Prefix>,
}

impl CacheJournal {
    /// Account for retained files, including interrupted writes that are no
    /// longer part of the selected history, before allowing client writes.
    ///
    /// # Errors
    /// Refuses an unreadable cache inventory or unrepresentable total.
    pub fn attach_storage_budget(&mut self, limit: u64) -> MidgeResult<LocalStorageBudget> {
        let fs = &self.journal.selector.fs;
        let mut bytes = 0_u64;
        for entry in fs
            .list_dir(&FsPath::new("."))
            .map_err(FsError::into_midge)?
        {
            if entry.is_dir
                || !(entry.name.starts_with("WAL-") || entry.name.starts_with("HISTORY-"))
            {
                continue;
            }
            let size = fs
                .metadata(&FsPath::new(entry.name))
                .map_err(FsError::into_midge)?
                .len;
            bytes = bytes
                .checked_add(size)
                .ok_or_else(|| MidgeError::NoSpace("private WAL inventory overflow".into()))?;
        }
        let budget = LocalStorageBudget::new(limit, bytes);
        self.journal.selector.private_history =
            Some(crate::selection::history::PrivateHistory::new(
                budget.clone(),
                self.journal.edit_memory.clone(),
            ));
        self.disk = Some(PrivateWal {
            budget: budget.clone(),
            pending: Vec::new(),
        });
        Ok(budget)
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
        for prefix in self.pending.drain(..) {
            let removed = super::super::retirement::remove_exact(selector, prefix);
            self.budget.finish_wal_release(prefix.end, removed);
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
        let mut history = self.journal.selector.private_history.take();
        let selector = &self.journal.selector;
        let current = &selector.selected;
        if !selector.fenced {
            let _ = selector.lease.with_writer_epoch(
                &selector.lease.journal_holder(current.owner),
                current.epoch,
                DEFAULT_STORAGE_IO_TIMEOUT,
                &mut || disk.reclaim(selector, history.as_mut()),
            );
        }
        self.journal.selector.private_history = history;
        !disk.pending.is_empty()
    }
}
