//! Each new selection replaces its manifest and intents, and usually the head
//! of its WAL history. Remove the files that no selection names any more.

use super::{Journal, ResourceReservation, Selector};
use crate::selection::{catalog, history, local, Kind, Prefix, Reference, Root};
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::io::{stream::FileReader, FsPath, ReadFs};

struct Candidate {
    reference: Reference,
    previous: u64,
    _charge: ResourceReservation,
}

/// An older worker can still be copying a cut by name, so files that this
/// worker did not write stay in place.
#[derive(Default)]
pub(super) struct Metadata {
    inherited: Option<Vec<Reference>>,
    waiting: Vec<Candidate>,
}

fn references(fs: &dyn ReadFs, root: &Root) -> MidgeResult<Vec<Reference>> {
    let mut all = history::page_references(fs, root)?;
    all.extend([root.manifest.clone(), root.intents.clone()]);
    Ok(all)
}

impl Metadata {
    pub(super) fn new(journal: &Journal) -> Self {
        let selector = &journal.selector;
        Self {
            inherited: references(selector.fs.as_ref(), &selector.selected).ok(),
            waiting: Vec::new(),
        }
    }

    /// The caller has confirmed the ROOT that replaced `previous`.
    pub(super) fn defer(&mut self, journal: &Journal, previous: &Root) {
        let selector = &journal.selector;
        let fs = selector.fs.as_ref();
        let (Some(inherited), Ok(old), Ok(current)) = (
            &self.inherited,
            references(fs, previous),
            references(fs, &selector.selected),
        ) else {
            return;
        };
        for reference in old {
            if inherited.contains(&reference) || current.contains(&reference) {
                continue;
            }
            // Leave a file on disk if tracking it would exceed the budget.
            let Ok(charge) = journal
                .edit_memory
                .reserve(2 * size_of::<Candidate>(), "replaced metadata file")
            else {
                return;
            };
            self.waiting.push(Candidate {
                reference,
                previous: previous.generation,
                _charge: charge,
            });
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    pub(super) fn ready(&self, oldest: u64) -> bool {
        self.waiting.iter().any(|entry| entry.previous < oldest)
    }

    /// Called under the epoch lock after checking the exact current ROOT.
    pub(super) fn reclaim(&mut self, selector: &Selector, oldest: u64) {
        let fs = selector.fs.as_ref();
        self.waiting.retain(|entry| {
            if entry.previous >= oldest {
                return true;
            }
            if let Ok(path) = path(&entry.reference) {
                if matches(fs, &path, &entry.reference) {
                    let _ = fs.remove_file(&path);
                }
            }
            false
        });
        self.waiting.shrink_to_fit();
    }
}

fn path(reference: &Reference) -> MidgeResult<FsPath> {
    if reference.kind == Kind::WalHistory {
        Ok(history::history_path(reference.id))
    } else {
        catalog::metadata_path(reference)
    }
}

fn matches(fs: &dyn ReadFs, path: &FsPath, reference: &Reference) -> bool {
    let Ok(file) = local::required_file(fs, path) else {
        return false;
    };
    let whole = Prefix {
        segment: 0,
        end: reference.length,
        digest: reference.digest,
    };
    file.len().is_ok_and(|length| length == reference.length)
        && FileReader::new(file).is_ok_and(|reader| whole.verify(reader).is_ok())
}
