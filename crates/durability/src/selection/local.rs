//! Local selector replacement is serialized with writer takeover. The active
//! lease protects the predecessor check through the directory sync. Callers
//! must finish writing and verifying referenced objects before proposing them.

use super::namespace::{LocalClaim, Namespace};
use super::{invalid, Identity, Root, LOCAL_FORMAT_MARKER, MAX_ROOT_BYTES, ROOT, STAGED_ROOT};
use crate::lease::{fs_leader_store::FsLeaderStore, Admission, LeaderStore};
use crate::wal::syncs::PublicationSyncs;
use cntryl_midge_core::common::{MidgeError, MidgeResult, DEFAULT_STORAGE_IO_TIMEOUT};
use cntryl_midge_core::io::{staging, Fs, FsError, FsPath, ReadFs};
use std::sync::Arc;

use super::{catalog, history};
pub(super) use journal::new_file;
mod cut;
mod inspect;
mod journal;
mod open;
mod tables;
pub use super::recovery::recover_memtables;
pub use catalog::{metadata_path, Catalog, Genesis};
pub use cut::{backup, read_backup, restore, BackupCut};
pub use history::{history_path, replay};
pub use inspect::{
    handoff_identity, inspect, salvage_tables, salvage_wal, Inspection, TableEvidence,
    TableResidue, WalEvidence,
};
use journal::Restart;
pub use journal::{
    segment_path, AppendedGroup, CacheJournal, CatalogEdit, CatalogHandle, CatalogOutcome, Journal,
    LocalReplay, LocalSelection, ViewProtector,
};
pub(super) use journal::{CacheClaim, CacheHandle, CacheReservation, PreparedCache};
#[cfg(any(test, feature = "internal-testing"))]
pub use open::open;
pub use open::{open_leased, open_writer, Deployment, LeaseOptions, LeasedJournal, OpenedWriter};
pub use tables::TableFactory;
#[cfg(test)]
pub(in crate::selection) use tables::WRITTEN;

const FORMAT: &str = "FORMAT";

// The selected cut promises this object exists. Its absence is damaged
// persisted state, while an inaccessible file keeps its storage error.
pub(super) fn required_file<'a>(
    fs: &'a dyn ReadFs,
    path: &FsPath,
) -> MidgeResult<Box<dyn cntryl_midge_core::io::ReadFile + 'a>> {
    fs.open_read(path).map_err(|error| match error {
        FsError::NotFound(_) => invalid(&format!("missing selected object {}", path.0)),
        other => other.into_midge(),
    })
}

fn write_marker(fs: &dyn Fs) -> MidgeResult<()> {
    let mut file = new_file(fs, &FsPath::new(FORMAT))?;
    file.write_at(0, LOCAL_FORMAT_MARKER.to_vec().into())
        .map_err(FsError::into_midge)?;
    file.sync(cntryl_midge_core::io::Durability::Durable)
        .map_err(FsError::into_midge)
}

fn check_marker(fs: &dyn ReadFs) -> MidgeResult<()> {
    let file = required_file(fs, &FsPath::new(FORMAT))?;
    let length = LOCAL_FORMAT_MARKER.len() as u64;
    if file.len().map_err(FsError::into_midge)? != length
        || file
            .read_at(0, length)
            .map_err(FsError::into_midge)?
            .as_ref()
            != LOCAL_FORMAT_MARKER
    {
        return Err(MidgeError::CompatibilityError("expected FORMAT 12".into()));
    }
    Ok(())
}

/// Read the selected record only, without acquiring a writer lease.
///
/// # Errors
/// Missing, damaged or oversized state is fatal. Never inspect staged roots.
pub fn read(fs: &dyn ReadFs, database: Identity) -> MidgeResult<Root> {
    check_marker(fs)?;
    let file = required_file(fs, &FsPath::new(ROOT))?;
    let len = file.len().map_err(FsError::into_midge)?;
    if len > MAX_ROOT_BYTES as u64 {
        return Err(invalid("oversized ROOT"));
    }
    let bytes = file.read_at(0, len).map_err(FsError::into_midge)?;
    if bytes.len() as u64 != len {
        return Err(invalid("short ROOT read"));
    }
    let root = Root::decode(&bytes, database)?;
    if root.active.is_none() {
        return Err(invalid("remote selection in a local store"));
    }
    Ok(root)
}

pub(super) struct Selector {
    private_history: Option<super::history::PrivateHistory>,
    fs: Arc<dyn Fs>,
    lease: Arc<FsLeaderStore>,
    syncs: PublicationSyncs,
    namespace: Namespace,
    selected: Root,
    history: super::history::Retained,
    /// Roots replaced before the journal worker starts. The worker takes them
    /// and removes the files that only they named.
    replaced: Option<Vec<Root>>,
    fenced: bool,
}

impl Selector {
    /// # Errors
    /// Refuses mismatched ownership, existing selection or uncertain publication.
    pub fn initialize(
        fs: Arc<dyn Fs>,
        lease: Arc<FsLeaderStore>,
        claim: LocalClaim,
        initial: Root,
    ) -> MidgeResult<Self> {
        let owner = Namespace::from(claim);
        if !owner.matches_local(initial.database, initial.remote_ancestor.is_some())
            || initial.generation != 1
            || initial.active.is_none()
            || Namespace::read_local(fs.as_ref())? != Some(owner)
        {
            return Err(invalid("initial owner or generation"));
        }
        let syncs = PublicationSyncs::default();
        replace(&fs, &lease, owner, None, &initial, &syncs, Admission::Join)?;
        let history = super::history::Retained::read(fs.as_ref(), &initial)?;
        Ok(Self {
            history,
            private_history: None,
            fs,
            lease,
            namespace: owner,
            syncs,
            selected: initial,
            replaced: Some(Vec::new()),
            fenced: false,
        })
    }

    /// # Errors
    /// Fails closed on a missing, mismatched or damaged authority.
    pub fn open(
        fs: Arc<dyn Fs>,
        lease: Arc<FsLeaderStore>,
        namespace: Namespace,
    ) -> MidgeResult<Self> {
        let database = namespace.local_database()?;
        let selected = read(fs.as_ref(), database)?;
        check_namespace(fs.as_ref(), namespace)?;
        if !namespace.matches_local(database, selected.remote_ancestor.is_some()) {
            return Err(invalid("wrong local ownership"));
        }
        let history = super::history::Retained::read(fs.as_ref(), &selected)?;
        Ok(Self {
            private_history: None,
            history,
            fs,
            lease,
            namespace,
            syncs: PublicationSyncs::default(),
            selected,
            replaced: Some(Vec::new()),
            fenced: false,
        })
    }

    /// # Errors
    /// Fences the writer on failed publication. A rejected proposal that
    /// never reached storage leaves the current selection usable.
    pub fn publish(&mut self, candidate: Root) -> MidgeResult<()> {
        let pending = self.prepare(candidate)?;
        self.fenced = true;
        let outcome = pending.replace(Admission::Join);
        self.complete(pending, outcome)?;
        self.fenced = false;
        Ok(())
    }

    /// Validate a successor whose replacement may run on another thread. The
    /// writer stays usable meanwhile, but nothing else may change ROOT until
    /// `complete` has the outcome.
    fn prepare(&self, candidate: Root) -> MidgeResult<PendingRoot> {
        if self.fenced {
            return Err(MidgeError::Fenced("unresolved ROOT publication".into()));
        }
        candidate.validate_after(&self.selected)?;
        Ok(self.pending(candidate))
    }

    /// `prepare` for a seal, whose history page is not written yet.
    /// `PendingRoot::extend_history` completes and validates the successor.
    fn prepare_seal(&self, candidate: Root) -> MidgeResult<PendingRoot> {
        if self.fenced {
            return Err(MidgeError::Fenced("unresolved ROOT publication".into()));
        }
        Ok(self.pending(candidate))
    }

    fn pending(&self, next: Root) -> PendingRoot {
        PendingRoot {
            fs: self.fs.clone(),
            lease: self.lease.clone(),
            namespace: self.namespace,
            syncs: self.syncs.clone(),
            expected: self.selected.clone(),
            next,
        }
    }

    /// Select the replaced ROOT. A failed or uncertain replacement fences.
    fn complete(&mut self, pending: PendingRoot, outcome: MidgeResult<()>) -> MidgeResult<()> {
        if let Err(error) = outcome {
            self.fenced = true;
            return Err(error);
        }
        let previous = std::mem::replace(&mut self.selected, pending.next);
        if let Some(replaced) = &mut self.replaced {
            replaced.push(previous);
        }
        Ok(())
    }
}

/// A validated ROOT replacement that has not run.
struct PendingRoot {
    fs: Arc<dyn Fs>,
    lease: Arc<FsLeaderStore>,
    namespace: Namespace,
    syncs: PublicationSyncs,
    expected: Root,
    next: Root,
}

impl PendingRoot {
    /// Write the history page of the segment sealed at `end`, then sync the
    /// directory that names it and the next segment. Returns the history's
    /// page count. Long beside the appends that run meanwhile, so it anchors.
    fn extend_history(&mut self, end: u64, link: super::wal::Link) -> MidgeResult<u8> {
        let (fs, expected) = (self.fs.as_ref(), &self.expected);
        let publication = self.next.publication;
        let mut result = Err(invalid("WAL history extension did not run"));
        self.lease
            .with_anchoring_writer_epoch(
                &self.lease.journal_holder(expected.owner),
                expected.epoch,
                DEFAULT_STORAGE_IO_TIMEOUT,
                &mut || {
                    result = (|| {
                        if read(fs, expected.database)? != *expected {
                            return Err(MidgeError::Fenced(
                                "WAL rotation predecessor changed".into(),
                            ));
                        }
                        let extended =
                            super::history::extend(fs, expected, publication, end, link, None)?;
                        fs.sync_dir(
                            &FsPath::new("."),
                            cntryl_midge_core::io::traits::Durability::Durable,
                        )
                        .map_err(FsError::into_midge)?;
                        Ok(extended)
                    })();
                },
            )
            .map_err(|e| e.into_writer_effect_error("WAL rotation"))?;
        let (wal, pages) = result?;
        self.next.wal = Some(wal);
        self.next.validate_after(&self.expected)?;
        Ok(pages)
    }

    fn replace(&self, admission: Admission) -> MidgeResult<()> {
        replace(
            &self.fs,
            &self.lease,
            self.namespace,
            Some(&self.expected),
            &self.next,
            &self.syncs,
            admission,
        )
    }
}

fn check_namespace(fs: &dyn Fs, expected: Namespace) -> MidgeResult<()> {
    if Namespace::read_local(fs)? != Some(expected) {
        return Err(MidgeError::Fenced("local namespace changed".into()));
    }
    Ok(())
}

fn replace(
    fs: &Arc<dyn Fs>,
    lease: &FsLeaderStore,
    namespace: Namespace,
    expected: Option<&Root>,
    next: &Root,
    syncs: &PublicationSyncs,
    admission: Admission,
) -> MidgeResult<()> {
    let bytes = next.encode()?;
    let target = FsPath::new(ROOT);
    let mut result = Err(MidgeError::Fenced("ROOT mutation did not run".into()));
    let mut started = false;
    let mut operation = || {
        result = (|| {
            let unchanged = match expected {
                Some(root) => read(fs.as_ref(), next.database)? == *root,
                None => !fs.exists(&target).map_err(FsError::into_midge)?,
            };
            if !unchanged {
                return Err(MidgeError::Fenced("ROOT predecessor changed".into()));
            }
            if expected.is_none() {
                check_namespace(fs.as_ref(), namespace)?;
                write_marker(fs.as_ref())?;
            }
            let stage = if next.remote_ancestor.is_none() {
                staging::stage_bytes_typed_ordered
            } else {
                staging::stage_bytes_typed_observed
            };
            stage(
                fs,
                &FsPath::new(STAGED_ROOT),
                &target,
                &bytes,
                || {
                    check_namespace(fs.as_ref(), namespace)?;
                    cntryl_midge_core::failpoints::fail_point!(
                        "midge::selection::before_root_replace",
                        |_| Err(MidgeError::NoSpace(
                            "injected ROOT publication failure".into()
                        ))
                    );
                    started = true;
                    Ok(())
                },
                Some(&|event| syncs.record(event)),
            )?;
            cntryl_midge_core::failpoints::fail_point!(
                "midge::selection::after_root_replace",
                |_| Err(MidgeError::Io(std::io::Error::other("lost ROOT receipt")))
            );
            Ok(())
        })();
    };
    let holder = lease.journal_holder(next.owner);
    let authority = match admission {
        Admission::Join => lease.with_writer_epoch(
            &holder,
            next.epoch,
            DEFAULT_STORAGE_IO_TIMEOUT,
            &mut operation,
        ),
        Admission::Anchor => lease.with_anchoring_writer_epoch(
            &holder,
            next.epoch,
            DEFAULT_STORAGE_IO_TIMEOUT,
            &mut operation,
        ),
    };
    authority
        .map_err(|e| e.into_writer_effect_error("local ROOT publication"))
        .and(result)
        .map_err(|e| {
            if started {
                MidgeError::OutcomeUnknown(format!("ROOT replacement unresolved: {e}"))
            } else {
                e
            }
        })
}
