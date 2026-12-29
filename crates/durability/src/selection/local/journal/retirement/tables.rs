//! A committed edit retires immutable table identities. Keep the retired
//! content available until every earlier catalog reader has released its cut.

use super::{Journal, ResourceReservation};
use crate::selection::{local::CatalogEdit, Identity};
use cntryl_midge_core::common::{resource_budget::ResourceBudget, MidgeResult};
use cntryl_midge_core::io::FsPath;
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

/// An older worker can still be copying a cut by name. Its reader pins
/// are not in this worker's registry, so leave inherited objects untouched.
pub(super) struct Inherited {
    ids: Vec<Identity>,
    _charge: ResourceReservation,
}

impl Inherited {
    pub(super) fn capture(journal: &Journal) -> Option<Self> {
        let count = journal.catalog.selected_tables().count();
        let charge = journal
            .edit_memory
            .reserve(
                count.checked_mul(size_of::<Identity>())?,
                "inherited table references",
            )
            .ok()?;
        let mut ids = Vec::with_capacity(count);
        ids.extend(
            journal
                .catalog
                .selected_tables()
                .map(|table| table.id().table),
        );
        ids.sort_unstable();
        Some(Self {
            ids,
            _charge: charge,
        })
    }
}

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

    pub(super) fn extend(&mut self, other: Self, inherited: Option<&Inherited>) {
        if let Some(known) = inherited {
            self.waiting.extend(
                other
                    .waiting
                    .into_iter()
                    .filter(|entry| known.ids.binary_search(&entry.id).is_err()),
            );
        }
    }

    pub(super) fn prunable(&mut self, catalog: &crate::selection::Catalog) -> Vec<Identity> {
        self.deleted.retain(|id| catalog.retired(*id));
        catalog.prunable(&self.deleted, |id| {
            self.waiting.iter().any(|entry| entry.id == id)
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    pub(super) fn ready(&self, oldest: u64) -> bool {
        self.waiting
            .first()
            .is_some_and(|entry| entry.previous < oldest)
    }

    /// Called under the epoch lock after checking the exact current ROOT.
    pub(super) fn reclaim(&mut self, journal: &Journal, oldest: u64, views: &Views) {
        let fs = journal.selector.fs.as_ref();
        let deleted = &mut self.deleted;
        self.waiting.retain(|entry| {
            if entry.previous >= oldest {
                return true;
            }
            if let Some(proof) = journal.catalog.retired_table(entry.id) {
                if views.contains(&proof.id().name()) {
                    return true;
                }
                if proof.check_contents(fs).is_ok()
                    && fs.remove_file(&FsPath::new(proof.id().name())).is_ok()
                {
                    deleted.insert(entry.id);
                    cntryl_midge_core::failpoints::fail_point!(
                        "midge::compaction::after_input_sst_gc"
                    );
                }
            }
            false
        });
        self.waiting.shrink_to_fit();
    }
}
