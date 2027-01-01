//! A committed edit retires immutable table identities. Keep the retired
//! content available until every earlier catalog reader has released its cut.

use super::{Journal, ResourceReservation};
use crate::selection::{
    local::{self, CatalogEdit},
    table::VerifiedTable,
    Catalog, Identity,
};
use cntryl_midge_core::common::{resource_budget::ResourceBudget, MidgeResult};
use cntryl_midge_core::io::{Fs, FsPath};
use parking_lot::Mutex;
use std::{
    collections::{BTreeSet, HashSet},
    sync::{Arc, Weak},
};

struct View {
    names: Weak<HashSet<String>>,
    _charge: ResourceReservation,
}

/// A family read view may outlive its catalog, or be reused across many
/// unrelated edits. Keep only its file names pinned, never its WAL prefix.
pub(in crate::selection::local::journal) struct Views {
    active: Mutex<Vec<View>>,
    memory: ResourceBudget,
}

impl Views {
    pub(super) fn new(journal: &Journal) -> Self {
        Self {
            active: Mutex::default(),
            memory: journal.edit_memory.clone(),
        }
    }

    pub(in crate::selection::local::journal) fn track(
        &self,
        names: &Arc<HashSet<String>>,
    ) -> MidgeResult<()> {
        if names.is_empty() {
            return Ok(());
        }
        let mut active = self.active.lock();
        active.retain(|view| view.names.strong_count() != 0);
        let charge = self
            .memory
            .reserve(2 * size_of::<View>(), "selected table read pin")?;
        active.push(View {
            names: Arc::downgrade(names),
            _charge: charge,
        });
        Ok(())
    }

    fn contains(&self, name: &str) -> bool {
        self.active
            .lock()
            .iter()
            .filter_map(|view| view.names.upgrade())
            .any(|names| names.contains(name))
    }
}

/// No reader of this writer can precede the catalog that it opened.
const INHERITED: u64 = 0;

struct Candidate {
    id: Identity,
    previous: u64,
    _charge: ResourceReservation,
}

#[derive(Default)]
pub(in crate::selection::local::journal) struct Tables {
    waiting: Vec<Candidate>,
    /// Confirmed deletions whose catalog entries are still selected.
    deleted: BTreeSet<Identity>,
}

impl Tables {
    pub(in crate::selection::local::journal) fn capture(
        journal: &Journal,
        edit: &CatalogEdit,
    ) -> Self {
        let mut candidates = Self::default();
        let mut add = |id| {
            if let Ok(charge) = journal
                .edit_memory
                .reserve(2 * size_of::<Candidate>(), "retired table proof")
            {
                candidates.waiting.push(Candidate {
                    id,
                    previous: journal.selector.selected.generation,
                    _charge: charge,
                });
            }
        };
        match edit {
            CatalogEdit::CommitIntent(intent) => {
                for &id in journal.catalog.compaction_inputs(*intent) {
                    add(id);
                }
            }
            CatalogEdit::DropFamily(family) => {
                for (_, table) in journal.catalog.tables() {
                    if table.id().family == *family {
                        add(table.id().table);
                    }
                }
            }
            _ => {}
        }
        candidates
    }

    /// Every replaced table that the selected catalog still lists. An earlier
    /// writer stopped before it could delete these files.
    pub(super) fn inherited(journal: &Journal) -> Self {
        let mut tables = Self::default();
        for table in journal.catalog.retired_tables() {
            // A later open can find what this budget cannot track.
            let Ok(charge) = journal
                .edit_memory
                .reserve(2 * size_of::<Candidate>(), "inherited table proof")
            else {
                break;
            };
            tables.waiting.push(Candidate {
                id: table.id().table,
                previous: INHERITED,
                _charge: charge,
            });
        }
        tables
    }

    /// The edit has been selected. A promoted input is still a live table.
    pub(super) fn extend(&mut self, other: Self, catalog: &Catalog) {
        self.waiting
            .extend(other.waiting.into_iter().filter(|e| catalog.retired(e.id)));
    }

    pub(super) fn prunable(&mut self, catalog: &Catalog) -> Vec<Identity> {
        self.deleted.retain(|id| catalog.retired(*id));
        catalog.prunable(&self.deleted, |id| {
            self.waiting.iter().any(|entry| entry.id == id)
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    /// Whether no reader of this writer can still need the table.
    pub(super) fn removable(&self, table: &VerifiedTable, oldest: u64, views: &Views) -> bool {
        let id = table.id();
        self.waiting
            .iter()
            .any(|entry| entry.id == id.table && entry.previous < oldest)
            && !views.contains(&id.name())
    }

    /// The tables that no reader of this writer can still need, newest first:
    /// an old backlog must not hold up this writer's own tables.
    pub(super) fn ready<'a>(
        &'a self,
        catalog: &'a Catalog,
        oldest: u64,
        views: &'a Views,
    ) -> impl Iterator<Item = &'a VerifiedTable> {
        self.waiting
            .iter()
            .rev()
            .filter(move |entry| entry.previous < oldest)
            .filter_map(|entry| catalog.retired_table(entry.id))
            .filter(|table| !views.contains(&table.id().name()))
    }

    /// Whether this writer replaced the table itself.
    pub(super) fn owns(&self, id: Identity) -> bool {
        self.waiting
            .iter()
            .any(|entry| entry.id == id && entry.previous != INHERITED)
    }

    /// Called under the epoch lock after checking the exact current ROOT. The
    /// file held exactly the retired content if `exact`.
    pub(super) fn remove(&mut self, fs: &dyn Fs, table: &VerifiedTable, exact: bool) {
        let id = table.id();
        let path = FsPath::new(id.name());
        let removed = if exact {
            local::required_file(fs, &path)
                .is_ok_and(|file| file.len().is_ok_and(|length| length == table.length()))
                && fs.remove_file(&path).is_ok()
        } else {
            // An earlier writer can stop after deleting the file and before
            // dropping its entry.
            matches!(fs.exists(&path), Ok(false))
        };
        if removed {
            self.deleted.insert(id.table);
            cntryl_midge_core::failpoints::fail_point!("midge::compaction::after_input_sst_gc");
        }
        self.waiting.retain(|entry| entry.id != id.table);
        self.waiting.shrink_to_fit();
    }
}
