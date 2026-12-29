//! Reclaim only the exact objects retired by this writer. A directory
//! listing is never evidence of ownership. Keep files on uncertain outcomes.
use super::{segment_path, Journal, LeaderStore, Root, Selector, DEFAULT_STORAGE_IO_TIMEOUT};
use crate::selection::{history, local, Identity, Prefix};
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::io::stream::FileReader;
use std::sync::{Arc, Weak};

mod metadata;
mod tables;
pub(super) use tables::{Tables, Views};

/// The caller holds the writer epoch lock and has re-read the exact ROOT.
/// A selected prefix may have a longer, unselected suffix. Require the
/// entire physical file to match before removing it.
pub(super) fn remove_exact(selector: &Selector, prefix: Prefix) -> bool {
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
    let Ok(file) = local::required_file(fs, &path) else {
        return false;
    };
    if !file.len().is_ok_and(|length| length == prefix.end) {
        return false;
    }
    let Ok(reader) = FileReader::new(file) else {
        return false;
    };
    // Prefix verification streams through a fixed 8 KiB scratch buffer.
    if prefix.verify(reader).is_err() {
        return false;
    }
    if current.remote_ancestor.is_some() {
        cntryl_midge_core::failpoints::fail_point!("midge::cloud::before_local_wal_unlink");
    }
    fs.remove_file(&path).is_ok()
}

struct Pending {
    prefix: Prefix,
    _charge: ResourceReservation,
}

pub(super) struct Retirement {
    pub(super) views: Arc<Views>,
    first_owned: u64,
    readers: Vec<Weak<Root>>,
    pending: Vec<Pending>,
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

    pub(super) fn reclaim(&mut self, journal: &Journal) {
        let selector = &journal.selector;
        if !self.pending() || selector.fenced {
            return;
        }
        self.readers.retain(|pin| pin.strong_count() != 0);
        let pinned = |entry: &Pending| {
            self.readers.iter().filter_map(Weak::upgrade).any(|root| {
                root.retired < entry.prefix.segment
                    && root
                        .active
                        .is_some_and(|active| entry.prefix.segment <= active.segment)
            })
        };
        let oldest = self
            .readers
            .iter()
            .filter_map(Weak::upgrade)
            .map(|root| root.generation)
            .min()
            .unwrap_or(u64::MAX);
        if self.pending.iter().all(pinned)
            && !self.tables.ready(oldest)
            && !self.metadata.ready(oldest)
        {
            return;
        }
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
                self.pending.retain(|entry| {
                    if pinned(entry) {
                        return true;
                    }
                    let _ = remove_exact(selector, entry.prefix);
                    false
                });
            },
        );
        self.pending.shrink_to_fit();
    }
}
