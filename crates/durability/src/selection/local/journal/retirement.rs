//! Reclaim only the exact objects that a verified selection has retired,
//! including those of an earlier writer. That writer's own reader pins are not
//! visible here: a backup it is still copying fails its content check. A
//! directory listing is never evidence of ownership. Keep files on uncertain
//! outcomes.
use super::{segment_path, Journal, LeaderStore, Root, Selector, DEFAULT_STORAGE_IO_TIMEOUT};
use crate::selection::{history, local, table::VerifiedTable, Identity, Prefix};
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::io::Fs;
use crossbeam::channel::{Receiver, RecvError};
use std::sync::{Arc, Weak};
use std::time::Duration;

mod metadata;
mod tables;
mod verify;
pub(super) use tables::{Tables, Views};
pub(super) use verify::{next_request, Retired, Verification};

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

/// The next file to check and remove.
#[derive(Clone)]
enum File {
    Segment(Prefix),
    Table(Box<VerifiedTable>),
}

impl Retired for File {
    fn holds_exactly(&self, fs: &dyn Fs) -> bool {
        match self {
            Self::Segment(prefix) => prefix.holds_exactly(fs),
            Self::Table(table) => {
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::compaction::before_replaced_sst_check"
                );
                table.check_contents(fs).is_ok()
            }
        }
    }
}

pub(super) struct Retirement {
    pub(super) views: Arc<Views>,
    readers: Vec<Weak<Root>>,
    pending: Vec<Pending>,
    checking: Option<Verification<File>>,
    tables: Tables,
    metadata: metadata::Metadata,
}

impl Retirement {
    /// Start with what startup replaced and an earlier writer left behind. The
    /// owner of a cloud cache keeps its own record of both.
    pub(super) fn new(journal: &mut Journal) -> Self {
        let mut retirement = Self {
            views: Arc::new(Views::new(journal)),
            readers: Vec::new(),
            pending: Vec::new(),
            checking: None,
            tables: Tables::default(),
            metadata: metadata::Metadata::default(),
        };
        let replaced = journal.selector.replaced.take().unwrap_or_default();
        if journal.selector.selected.remote_ancestor.is_none() {
            retirement.tables = Tables::inherited(journal);
            for root in &replaced {
                retirement.defer_metadata(journal, root);
            }
        }
        retirement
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
        self.tables.extend(tables, &journal.catalog);
        let retired = journal.selector.selected.retired;
        if retired <= previous.retired {
            return;
        }
        // Use only verified identities from the replaced selection. If
        // tracking another file would exceed the budget, retain it on disk.
        let fs = journal.selector.fs.as_ref();
        let _ = history::visit_prefixes(fs, previous, |prefix, _| {
            if prefix.segment <= retired {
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

    fn removable(&self, file: &File, oldest: u64) -> bool {
        match file {
            File::Segment(prefix) => {
                !self.pinned(prefix.segment)
                    && self
                        .pending
                        .iter()
                        .any(|entry| entry.prefix.segment == prefix.segment)
            }
            File::Table(table) => self.tables.removable(table, oldest, &self.views),
        }
    }

    /// Every file that no reader of this writer can still need.
    fn ready<'a>(&'a self, journal: &'a Journal, oldest: u64) -> impl Iterator<Item = File> + 'a {
        let segments = self
            .pending
            .iter()
            .filter(|entry| !self.pinned(entry.prefix.segment))
            .map(|entry| File::Segment(entry.prefix));
        let tables = self
            .tables
            .ready(&journal.catalog, oldest, &self.views)
            .map(|table| File::Table(Box::new(table.clone())));
        segments.chain(tables)
    }

    fn oldest_reader(&self) -> u64 {
        self.readers
            .iter()
            .filter_map(Weak::upgrade)
            .map(|root| root.generation)
            .min()
            .unwrap_or(u64::MAX)
    }

    /// Remove what is ready without waiting, and hand the next retired file to
    /// the helper.
    pub(super) fn reclaim(&mut self, journal: &Journal) {
        if !self.pending() || journal.selector.fenced {
            return;
        }
        self.readers.retain(|pin| pin.strong_count() != 0);
        let oldest = self.oldest_reader();
        let finished = self.checking.as_mut().and_then(Verification::outcome);
        if finished.is_some() || self.metadata.ready(oldest) {
            self.remove_ready(journal, oldest, finished.as_ref());
        }
        // A refused removal keeps its finished check for the next attempt.
        if finished.is_some_and(|(file, _)| !self.removable(&file, oldest)) {
            self.checking = None;
        }
        if self.checking.is_none() {
            let next = self.ready(journal, oldest).next();
            self.checking =
                next.and_then(|file| Verification::start(journal.selector.fs.clone(), file));
        }
    }

    fn remove_ready(&mut self, journal: &Journal, oldest: u64, finished: Option<&(File, bool)>) {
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
                self.metadata.reclaim(selector, oldest);
                // A reader can have pinned the file during the check.
                match finished.filter(|(file, _)| self.removable(file, oldest)) {
                    Some((File::Segment(prefix), exact)) => {
                        if *exact {
                            let _ = unlink_verified(selector, *prefix);
                        }
                        self.pending
                            .retain(|entry| entry.prefix.segment != prefix.segment);
                    }
                    Some((File::Table(table), exact)) => self.tables.remove(fs, table, *exact),
                    None => {}
                }
            },
        );
        self.pending.shrink_to_fit();
    }

    /// A closing writer waits for every removal that no successor can find:
    /// WAL segments, metadata and its own tables. The catalog still lists the
    /// tables of earlier writers, so those can wait for the next open.
    pub(super) fn finish(&mut self, journal: &Journal) {
        if journal.selector.fenced {
            return;
        }
        let checked = self.checking.take().map(|check| {
            let file = check.file.clone();
            (file, check.finish())
        });
        self.readers.retain(|pin| pin.strong_count() != 0);
        let oldest = self.oldest_reader();
        if checked.is_some() {
            self.remove_ready(journal, oldest, checked.as_ref());
        }
        // Nothing records replaced metadata, so remove every batch now.
        while self.metadata.ready(oldest) {
            let waiting = self.metadata.len();
            self.remove_ready(journal, oldest, None);
            if self.metadata.len() == waiting {
                return; // Authority is gone. Keep every file.
            }
        }
        let own: Vec<File> = self
            .ready(journal, oldest)
            .filter(|file| match file {
                File::Segment(_) => true,
                File::Table(table) => self.tables.owns(table.id().table),
            })
            .collect();
        for file in own {
            let exact = file.holds_exactly(journal.selector.fs.as_ref());
            self.remove_ready(journal, oldest, Some(&(file, exact)));
        }
    }
}
