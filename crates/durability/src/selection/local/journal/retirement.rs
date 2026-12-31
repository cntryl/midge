//! Reclaim only the exact objects retired by this writer. A directory
//! listing is never evidence of ownership. Keep files on uncertain outcomes.
use super::{segment_path, Journal, LeaderStore, Root, Selector, DEFAULT_STORAGE_IO_TIMEOUT};
use crate::selection::{history, local, Identity, Prefix};
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use crossbeam::channel::{Receiver, RecvError};
use std::sync::{Arc, Weak};
use std::time::Duration;

mod metadata;
mod tables;
mod verify;
pub(super) use tables::{Tables, Views};
pub(super) use verify::{next_request, Verification};

/// The caller holds the writer epoch lock, has re-read the exact ROOT and has
/// seen that the file held exactly the selected bytes.
pub(super) fn unlink_verified(selector: &Selector, prefix: Prefix) -> bool {
    let current = &selector.selected;
    if selector.fenced
        || prefix.segment > current.retired
        || current
            .active
            .is_none_or(|active| active.segment <= prefix.segment)
    {
        return false;
    }
    let fs = selector.fs.as_ref();
    let path = segment_path(prefix.segment);
    if !local::required_file(fs, &path)
        .is_ok_and(|file| file.len().is_ok_and(|length| length == prefix.end))
    {
        return false;
    }
    if current.remote_ancestor.is_some() {
        cntryl_midge_core::failpoints::fail_point!("midge::cloud::before_local_wal_unlink");
    }
    fs.remove_file(&path).is_ok()
}

/// How soon to look again at files that a reader still pins.
const RETRY: Duration = Duration::from_millis(100);

struct Pending {
    prefix: Prefix,
    _charge: ResourceReservation,
}

pub(super) struct Retirement {
    pub(super) views: Arc<Views>,
    first_owned: u64,
    readers: Vec<Weak<Root>>,
    pending: Vec<Pending>,
    checking: Option<Verification>,
    tables: Tables,
    metadata: metadata::Metadata,
    inherited: Option<tables::Inherited>,
}

impl Retirement {
    pub(super) fn new(first_owned: u64, journal: &Journal) -> Self {
        Self {
            views: Arc::new(Views::new(journal)),
            first_owned,
            readers: Vec::new(),
            pending: Vec::new(),
            checking: None,
            tables: Tables::default(),
            metadata: metadata::Metadata::new(journal),
            inherited: tables::Inherited::capture(journal),
        }
    }

    /// A captured verification or backup cut can outlive the mutation
    /// barrier. The worker serializes these pins with every publication.
    pub(super) fn pin(&mut self, root: &Arc<Root>) {
        self.readers.retain(|pin| pin.strong_count() != 0);
        self.readers.push(Arc::downgrade(root));
    }

    /// A rotation replaces the head of the WAL history and nothing else.
    pub(super) fn defer_metadata(&mut self, journal: &Journal, previous: &Root) {
        self.metadata.defer(journal, previous);
    }

    pub(super) fn defer(&mut self, journal: &Journal, previous: &Root, tables: Tables) {
        self.defer_metadata(journal, previous);
        self.tables.extend(tables, self.inherited.as_ref());
        let retired = journal.selector.selected.retired;
        if retired <= previous.retired {
            return;
        }
        // Use only verified identities from the replaced selection. If
        // tracking another file would exceed the budget, retain it on disk.
        let fs = journal.selector.fs.as_ref();
        let _ = history::visit_prefixes(fs, previous, |prefix, _| {
            if (self.first_owned..=retired).contains(&prefix.segment) {
                let charge = journal
                    .edit_memory
                    .reserve(2 * size_of::<Pending>(), "retired WAL proofs")?;
                self.pending.push(Pending {
                    prefix,
                    _charge: charge,
                });
            }
            Ok(())
        });
    }

    pub(super) fn prunable(&mut self, catalog: &crate::selection::Catalog) -> Vec<Identity> {
        self.tables.prunable(catalog)
    }

    pub(super) fn pending(&self) -> bool {
        !self.pending.is_empty() || !self.tables.is_empty() || !self.metadata.is_empty()
    }

    /// Sleep until a request arrives or there may be more to reclaim.
    pub(super) fn next_request<T>(
        &mut self,
        requests: &Receiver<T>,
    ) -> Result<Option<T>, RecvError> {
        next_request(requests, self.checking.as_mut(), RETRY)
    }

    fn pinned(&self, segment: u64) -> bool {
        self.readers.iter().filter_map(Weak::upgrade).any(|root| {
            root.retired < segment && root.active.is_some_and(|active| segment <= active.segment)
        })
    }

    fn removable(&self, segment: u64) -> bool {
        !self.pinned(segment)
            && self
                .pending
                .iter()
                .any(|entry| entry.prefix.segment == segment)
    }

    fn oldest_reader(&self) -> u64 {
        self.readers
            .iter()
            .filter_map(Weak::upgrade)
            .map(|root| root.generation)
            .min()
            .unwrap_or(u64::MAX)
    }

    /// Remove what is ready without waiting, and hand the next retired segment
    /// to the helper.
    pub(super) fn reclaim(&mut self, journal: &Journal) {
        let selector = &journal.selector;
        if !self.pending() || selector.fenced {
            return;
        }
        self.readers.retain(|pin| pin.strong_count() != 0);
        let oldest = self.oldest_reader();
        let finished = self.checking.as_mut().and_then(Verification::outcome);
        if finished.is_some() || self.tables.ready(oldest) || self.metadata.ready(oldest) {
            self.remove_ready(journal, oldest, finished);
        }
        // A refused removal keeps its finished check for the next attempt.
        if finished.is_some_and(|(prefix, _)| !self.removable(prefix.segment)) {
            self.checking = None;
        }
        if self.checking.is_none() {
            self.checking = self
                .pending
                .iter()
                .find(|entry| !self.pinned(entry.prefix.segment))
                .and_then(|entry| Verification::start(selector.fs.clone(), entry.prefix));
        }
    }

    fn remove_ready(&mut self, journal: &Journal, oldest: u64, finished: Option<(Prefix, bool)>) {
        let selector = &journal.selector;
        let current = &selector.selected;
        let fs = selector.fs.as_ref();
        let _ = selector.lease.with_writer_epoch(
            &selector.lease.journal_holder(current.owner),
            current.epoch,
            DEFAULT_STORAGE_IO_TIMEOUT,
            &mut || {
                if local::check_namespace(fs, selector.namespace).is_err()
                    || !local::read(fs, current.database).is_ok_and(|root| root == *current)
                {
                    return;
                }
                self.tables.reclaim(journal, oldest, &self.views);
                self.metadata.reclaim(selector, oldest);
                // A reader can have pinned the segment during the check.
                if let Some((prefix, exact)) = finished.filter(|(p, _)| !self.pinned(p.segment)) {
                    if exact {
                        let _ = unlink_verified(selector, prefix);
                    }
                    self.pending
                        .retain(|entry| entry.prefix.segment != prefix.segment);
                }
            },
        );
        self.pending.shrink_to_fit();
    }

    /// A closing writer waits for its own removals: no successor owns them.
    pub(super) fn finish(&mut self, journal: &Journal) {
        if journal.selector.fenced {
            return;
        }
        let checked = self.checking.take().map(|check| {
            let prefix = check.prefix;
            (prefix, check.finish())
        });
        self.readers.retain(|pin| pin.strong_count() != 0);
        let fs = journal.selector.fs.as_ref();
        if let Some((prefix, exact)) = checked {
            self.remove_ready(journal, self.oldest_reader(), Some((prefix, exact)));
        }
        let unpinned: Vec<Prefix> = self
            .pending
            .iter()
            .map(|entry| entry.prefix)
            .filter(|prefix| !self.pinned(prefix.segment))
            .collect();
        for prefix in unpinned {
            let exact = verify::holds_exactly(fs, prefix);
            self.remove_ready(journal, self.oldest_reader(), Some((prefix, exact)));
        }
    }
}
