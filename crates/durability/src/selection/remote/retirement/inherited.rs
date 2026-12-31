//! A writer that takes over retires what it inherits, once replaced. Every
//! other reader of those objects belongs to a fenced writer, and fails on a
//! missing one. Without a recorded identity an object stays.
use super::{
    super::{history, ObjectMetadata, Selected, Writer},
    Tier,
};
use crate::selection::{catalog::metadata_path, history::history_path, objects, Reference, Root};
use cntryl_midge_core::common::OperationDeadline;
use cntryl_midge_storage::cloud::BlockingCloud;

/// The object that `reference` recorded, not whatever now has its name.
fn recorded(io: &BlockingCloud<'_>, key: &str, reference: &Reference) -> Option<ObjectMetadata> {
    let head = io.range_identity(key).ok()??;
    (head.size == reference.length && objects::version(&head).ok() == reference.version)
        .then_some(head)
}

impl Writer {
    /// Record the selected metadata, so that replacing it can retire it.
    pub(in crate::selection::remote) fn adopt_selection(&mut self, deadline: &OperationDeadline) {
        let store = self.store.clone();
        let io = store.io(deadline);
        let catalog = |reference: &Reference| {
            let key = metadata_path(reference).ok()?;
            recorded(&io.control, &key.0, reference)
        };
        self.owned_catalog = catalog(&self.selected.manifest)
            .zip(catalog(&self.selected.intents))
            .map(|(manifest, intents)| [manifest, intents]);
        let chain = history::check_extent(&io.wal, &self.selected).unwrap_or_default();
        let pages = chain
            .into_iter()
            .filter_map(|page| {
                let head = recorded(&io.wal, &history_path(page.id).0, &page)?;
                Some((page, head))
            })
            .collect();
        self.retirement.adopt_pages(pages);
    }

    /// Queue what a confirmed takeover replaced in the same control change.
    pub(in crate::selection::remote) fn retire_replaced(
        &mut self,
        previous: &Root,
        replaced: Selected,
        deadline: &OperationDeadline,
    ) {
        let generation = previous.generation;
        self.retirement.defer_root(generation, replaced);
        let store = self.store.clone();
        let io = store.io(deadline);
        let selected = [self.selected.manifest.id, self.selected.intents.id];
        for reference in [&previous.manifest, &previous.intents] {
            if selected.contains(&reference.id) {
                continue;
            }
            let Ok(key) = metadata_path(reference) else {
                continue;
            };
            if let Some(head) = recorded(&io.control, &key.0, reference) {
                self.retirement
                    .defer(generation, Tier::Control, key.0, head, reference.digest);
            }
        }
        if previous.wal == self.selected.wal {
            return;
        }
        let (Ok(old), Ok(current)) = (
            history::check_extent(&io.wal, previous),
            history::check_extent(&io.wal, &self.selected),
        ) else {
            return;
        };
        for page in old.into_iter().filter(|page| !current.contains(page)) {
            let key = history_path(page.id).0;
            if let Some(head) = recorded(&io.wal, &key, &page) {
                self.retirement
                    .defer(generation, Tier::History, key, head, page.digest);
            }
        }
    }
}
