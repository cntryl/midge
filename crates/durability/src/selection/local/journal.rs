//! A journal holds the one active file created by this epoch. It never
//! truncates or resumes another process's append handle after takeover.
use super::{
    invalid, read, Fs, FsError, FsLeaderStore, FsPath, Identity, LeaderStore, LocalClaim,
    MidgeError, MidgeResult, Namespace, Root, Selector, DEFAULT_STORAGE_IO_TIMEOUT, ROOT,
};
use super::{Catalog, Genesis};
use crate::lease::Admission;
use crate::metadata::{accounted_fs::account_fs, accounting::Operation};
use crate::selection::table::{DurableTable, FrozenFlush, VerifiedTable};
use crate::selection::wal::{initial_prefix, SegmentWriter, Transaction};
use crate::wal::encoding::TxnBatchRecord;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::io::{
    open_persistent_handle, stream::FileWriter, Durability, File, OpenMode, OpenOptions,
};
use cntryl_midge_core::telemetry::CounterSink;
use std::sync::Arc;
use std::time::Instant;

mod cache;
mod group;
mod replay;
mod retirement;
mod worker;
pub use cache::CacheJournal;
pub(in crate::selection) use cache::{CacheClaim, CacheReservation, PreparedCache};
pub use group::AppendedGroup;
pub use replay::LocalReplay;
pub(in crate::selection) use worker::CacheHandle;
pub use worker::{CatalogEdit, CatalogHandle, CatalogOutcome, LocalSelection, ViewProtector};

#[must_use]
pub fn segment_path(id: u64) -> FsPath {
    FsPath::new(format!("WAL-{id:020}"))
}

fn durable(file: &mut FileWriter) -> MidgeResult<()> {
    file.sync(Durability::Durable).map_err(MidgeError::Io)
}

// Count a successful WAL barrier even if the subsequent ROOT publication fails.
fn sync_wal(
    log: &mut SegmentWriter<FileWriter>,
    counters: &CounterSink,
) -> MidgeResult<crate::selection::Prefix> {
    sync_wal_with(log, counters, durable)
}

fn sync_wal_with(
    log: &mut SegmentWriter<FileWriter>,
    counters: &CounterSink,
    barrier: impl FnOnce(&mut FileWriter) -> MidgeResult<()>,
) -> MidgeResult<crate::selection::Prefix> {
    log.sync(|file| counted_barrier(file, counters, barrier))
}

fn counted_barrier(
    file: &mut FileWriter,
    counters: &CounterSink,
    barrier: impl FnOnce(&mut FileWriter) -> MidgeResult<()>,
) -> MidgeResult<()> {
    cntryl_midge_core::failpoints::fail_point!("midge::wal::before_physical_sync");
    cntryl_midge_core::failpoints::fail_point!("midge::wal::inject_no_space_on_sync", |_| Err(
        MidgeError::NoSpace("failpoint: no space on WAL sync".into())
    ));
    let started = Instant::now();
    barrier(file)?;
    let nanos = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
    counters.record(|metrics| {
        metrics.record_wal_fsync_ns(nanos);
        metrics.record_wal_fsync_count();
    });
    Ok(())
}

/// The barrier that must precede a ROOT naming the synced prefix. With a
/// `volume`, the directory sync that follows the ROOT replacement completes it.
fn selection_barrier(file: &mut FileWriter, volume: Option<u64>) -> MidgeResult<()> {
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    if let Some(volume) = volume {
        return file.sync_before_rename(volume).map_err(MidgeError::Io);
    }
    let _ = volume;
    durable(file)
}

/// A new segment's append handle and a second handle for its barriers. The
/// second one is open before the first append, so that the operating system
/// reports every later writeback error on it too.
fn new_segment(fs: &dyn Fs, id: u64) -> MidgeResult<(Box<dyn File>, FileWriter)> {
    let path = segment_path(id);
    let append = new_file(fs, &path)?;
    let sync = open_persistent_handle(
        fs,
        &path,
        OpenOptions {
            mode: OpenMode::ReadWrite,
            create: false,
            create_new: false,
            truncate: false,
        },
    )
    .map_err(FsError::into_midge)?;
    Ok((append, FileWriter::new(sync)))
}

/// One segment's writer and the handle that syncs it beside further appends.
type Segment = (SegmentWriter<FileWriter>, FileWriter);

/// A batched barrier and ROOT replacement that run beside later appends.
pub(super) struct OverlappedSync {
    file: FileWriter,
    volume: Option<u64>,
    counters: CounterSink,
    root: super::PendingRoot,
    through: u64,
}

impl OverlappedSync {
    /// Both the barrier and the replacement: on some devices the replacement's
    /// directory sync is the only full flush.
    pub(super) fn run(&mut self) -> MidgeResult<()> {
        let volume = self.volume;
        counted_barrier(&mut self.file, &self.counters, |file| {
            selection_barrier(file, volume)
        })?;
        cntryl_midge_core::failpoints::fail_point!(
            "midge::wal::inject_overlapped_sync_failure",
            |_| Err(MidgeError::Io(std::io::Error::other("lost WAL writeback")))
        );
        self.root.replace(Admission::Anchor)
    }
}

/// A seal's disk work, which runs beside appends to the next segment.
pub(super) struct OverlappedSeal {
    /// The sealed segment, when ROOT does not yet cover all of it.
    unsynced: Option<FileWriter>,
    next: FileWriter,
    counters: CounterSink,
    root: super::PendingRoot,
    link: crate::selection::wal::Link,
    end: u64,
    pages: u8,
    through: u64,
}

impl OverlappedSeal {
    /// Everything that the successor names is durable before ROOT names it.
    pub(super) fn run(&mut self) -> MidgeResult<()> {
        if let Some(sealed) = &mut self.unsynced {
            counted_barrier(sealed, &self.counters, durable)?;
        }
        counted_barrier(&mut self.next, &self.counters, durable)?;
        cntryl_midge_core::failpoints::fail_point!(
            "midge::wal::after_replacement_writer",
            |_| Err(MidgeError::RecoveryFailed(
                "replacement WAL not published".into()
            ))
        );
        self.pages = self.root.extend_history(self.end, self.link)?;
        self.root.replace(Admission::Anchor)
    }
}

/// Create segment `next` with its header flushed to the operating system. The
/// caller fences on failure, because the file may exist and use up its ID.
fn start_segment(
    selector: &Selector,
    next: u64,
    previous: crate::selection::wal::Link,
) -> MidgeResult<Segment> {
    let current = &selector.selected;
    let mut result = Err(invalid("WAL segment creation did not run"));
    selector
        .lease
        .with_writer_epoch(
            &selector.lease.journal_holder(current.owner),
            current.epoch,
            DEFAULT_STORAGE_IO_TIMEOUT,
            &mut || {
                result = (|| {
                    cntryl_midge_core::failpoints::fail_point!(
                        "midge::wal::before_replacement_writer",
                        |_| Err(MidgeError::RecoveryFailed(
                            "replacement WAL unavailable".into()
                        ))
                    );
                    let (file, sync) = new_segment(selector.fs.as_ref(), next)?;
                    let mut log =
                        SegmentWriter::start(FileWriter::new(file), current, next, Some(previous))?;
                    log.append_and_flush(|_| Ok(()))?;
                    Ok((log, sync))
                })();
            },
        )
        .map_err(|e| e.into_writer_effect_error("WAL rotation"))?;
    result
}

pub(in crate::selection) fn new_file(fs: &dyn Fs, path: &FsPath) -> MidgeResult<Box<dyn File>> {
    open_persistent_handle(
        fs,
        path,
        OpenOptions {
            mode: OpenMode::ReadWrite,
            create: true,
            create_new: true,
            truncate: false,
        },
    )
    .map_err(FsError::into_midge)
}

fn create(
    fs: &dyn Fs,
    lease: &FsLeaderStore,
    initial: &Root,
    records: &super::catalog::Encoded,
    predecessor: Option<&Root>,
) -> MidgeResult<Segment> {
    let mut result = Err(invalid("initial WAL creation did not run"));
    lease
        .with_writer_epoch(
            &lease.journal_holder(initial.owner),
            initial.epoch,
            DEFAULT_STORAGE_IO_TIMEOUT,
            &mut || {
                result = (|| {
                    let unchanged = match predecessor {
                        Some(old) => read(fs, initial.database)? == *old,
                        None => !fs.exists(&FsPath::new(ROOT)).map_err(FsError::into_midge)?,
                    };
                    if !unchanged {
                        return Err(invalid("unexpected local selection"));
                    }
                    records.store(fs, initial)?;
                    let prefix = initial
                        .active
                        .ok_or_else(|| invalid("missing active prefix"))?;
                    let previous = super::history::anchor(initial);
                    let (file, sync) = new_segment(fs, prefix.segment)?;
                    let mut log = SegmentWriter::start(
                        FileWriter::new(file),
                        initial,
                        prefix.segment,
                        previous,
                    )?;
                    if Some(log.sync(durable)?) != initial.active {
                        return Err(invalid("unexpected initial WAL bytes"));
                    }
                    fs.sync_dir(&FsPath::new("."), Durability::Durable)
                        .map_err(FsError::into_midge)?;
                    Ok((log, sync))
                })();
            },
        )
        .map_err(|e| e.into_writer_effect_error("initial WAL creation"))?;
    result
}

/// A single writer serializes appends and exact group barriers. Once a
/// publication is uncertain this handle cannot issue further effects.
pub struct Journal {
    pub(super) edit_memory: ResourceBudget,
    /// Retired entries that the next catalog edit drops.
    prunable: Vec<Identity>,
    pub(super) recovered_intents: usize,
    pub(super) catalog: Catalog,
    pub(super) selector: Selector,
    log: SegmentWriter<FileWriter>,
    /// The second handle of the active segment. Absent while a sync owns it.
    sync_file: Option<FileWriter>,
    counters: CounterSink,
    sequence_floor: u64,
    selected_through: u64,
    /// Encoding buffer kept between groups, so a commit does not allocate its
    /// frame again. Bounded by `RETAINED_FRAME_BYTES`.
    frame: Vec<u8>,
}

/// Segment IDs reserved at a time by a local writer.
pub(super) const SEGMENTS: u64 = 1024;

#[derive(Clone, Copy, Debug)]
pub(super) struct Restart {
    pub owner: Identity,
    pub epoch: u64,
    pub reservation: Identity,
    pub publication: Identity,
    pub sequence_limit: u64,
    pub segment_limit: u64,
}

fn successor(current: &Root, publication: Identity) -> MidgeResult<Root> {
    let mut candidate = current.clone();
    candidate.generation = current
        .generation
        .checked_add(1)
        .ok_or_else(|| invalid("generation overflow"))?;
    candidate.predecessor = current.identity()?;
    candidate.publication = publication;
    Ok(candidate)
}

fn install(
    selector: &mut Selector,
    counters: &CounterSink,
    mut candidate: Root,
    next: u64,
    end: u64,
    summary: crate::selection::wal::Summary,
) -> MidgeResult<Segment> {
    let current = &selector.selected;
    let publication = candidate.publication;
    let mut pending = Some(summary);
    selector.fenced = true;
    let mut result = Err(invalid("rotation did not run"));
    let fs = selector.fs.as_ref();
    selector
        .lease
        .with_writer_epoch(
            &selector.lease.journal_holder(current.owner),
            current.epoch,
            DEFAULT_STORAGE_IO_TIMEOUT,
            &mut || {
                result = (|| {
                    if read(fs, current.database)? != *current {
                        return Err(MidgeError::Fenced(
                            "WAL rotation predecessor changed".into(),
                        ));
                    }
                    let summary = pending
                        .take()
                        .ok_or_else(|| invalid("repeated WAL installation"))?;
                    let previous = summary.link;
                    let (wal, pages) = super::history::extend(
                        fs,
                        current,
                        publication,
                        end,
                        previous,
                        selector.private_history.as_mut(),
                    )?;
                    candidate.wal = Some(wal);
                    selector.history.resize(pages);
                    cntryl_midge_core::failpoints::fail_point!(
                        "midge::wal::before_replacement_writer",
                        |_| Err(MidgeError::RecoveryFailed(
                            "replacement WAL unavailable".into()
                        ))
                    );
                    let (file, sync) = new_segment(fs, next)?;
                    let mut log =
                        SegmentWriter::start(FileWriter::new(file), current, next, Some(previous))?;
                    candidate.active = Some(sync_wal(&mut log, counters)?);
                    cntryl_midge_core::failpoints::fail_point!(
                        "midge::wal::after_replacement_writer",
                        |_| Err(MidgeError::RecoveryFailed(
                            "replacement WAL not published".into()
                        ))
                    );
                    fs.sync_dir(&FsPath::new("."), Durability::Durable)
                        .map_err(FsError::into_midge)?;
                    Ok((log, sync))
                })();
            },
        )
        .map_err(|e| e.into_writer_effect_error("WAL rotation"))?;
    let segment = result?;
    candidate.validate_after(current)?;
    selector.fenced = false;
    selector.publish(candidate)?;
    Ok(segment)
}

impl Journal {
    /// Pending edits reconciled by this writer during takeover.
    #[must_use]
    pub fn recovered_intents(&self) -> usize {
        self.recovered_intents
    }

    /// Establish the empty manifest, intent set and first active WAL under
    /// the namespace claim. Select the complete initial state last.
    ///
    /// # Errors
    /// Refuses occupied stores, incompatible claims, lost leases and failed
    /// syncs. An interrupted creation leaves all residue in place.
    pub fn initialize(
        fs: Arc<dyn Fs>,
        lease: Arc<FsLeaderStore>,
        claim: LocalClaim,
        genesis: Genesis,
    ) -> MidgeResult<Self> {
        let namespace = claim.namespace();
        if !namespace.matches_local(genesis.database, false)
            || Namespace::read_local(fs.as_ref())? != Some(namespace)
        {
            return Err(invalid("invalid initial journal"));
        }
        let (mut initial, catalog, records) = genesis.prepare()?;
        initial.active = Some(initial_prefix(&initial, 1, None)?);
        initial.validate()?;
        let (log, sync_file) = create(fs.as_ref(), lease.as_ref(), &initial, &records, None)?;
        let selector = Selector::initialize(fs, lease, claim, initial)?;
        Ok(Self {
            edit_memory: ResourceBudget::new(crate::selection::CONTROL_LIMIT),
            recovered_intents: 0,
            prunable: Vec::new(),
            catalog,
            selector,
            log,
            sync_file: Some(sync_file),
            counters: CounterSink::default(),
            sequence_floor: 0,
            selected_through: 0,
            frame: Vec::new(),
        })
    }

    /// Verify the selected WAL, reserve above every ID that could have been
    /// handed out and switch to a fresh file. Preserve any unselected suffix
    /// in the old file. Cloud caches require a separate remote reservation.
    ///
    /// # Errors
    /// Rejects a damaged chain, stale lease, reused reservation or failed
    /// barrier. Any consumed reservation remains consumed after a crash.
    pub(super) fn resume_selected(
        mut selector: Selector,
        restart: Restart,
        expected: &Root,
    ) -> MidgeResult<Self> {
        let current = &selector.selected;
        if expected != current {
            return Err(MidgeError::Fenced(
                "selection changed after recovery".into(),
            ));
        }
        if current.remote_ancestor.is_some()
            || restart.epoch <= current.epoch
            || restart.sequence_limit <= current.sequence_limit
            || restart.segment_limit <= current.segment_limit
            || restart.publication == [0; 16]
            || restart.publication == restart.reservation
        {
            return Err(invalid("invalid local WAL takeover"));
        }
        let sequence_floor = current.sequence_limit;
        let next = current
            .segment_limit
            .checked_add(1)
            .ok_or_else(|| invalid("WAL id overflow"))?;
        let end = current
            .active
            .ok_or_else(|| invalid("missing active segment"))?
            .end;
        let catalog = Catalog::read(selector.fs.as_ref(), current)?;
        let summary = super::history::verify(selector.fs.as_ref(), current, &catalog)?;
        let mut reserved = successor(current, restart.reservation)?;
        reserved.owner = restart.owner;
        reserved.epoch = restart.epoch;
        reserved.sequence_limit = restart.sequence_limit;
        reserved.segment_limit = restart.segment_limit;
        selector.publish(reserved)?;
        let selected = successor(&selector.selected, restart.publication)?;
        let counters = CounterSink::default();
        let (log, sync_file) = install(&mut selector, &counters, selected, next, end, summary)?;
        Ok(Self {
            edit_memory: ResourceBudget::new(crate::selection::CONTROL_LIMIT),
            recovered_intents: 0,
            prunable: Vec::new(),
            catalog,
            selector,
            log,
            sync_file: Some(sync_file),
            counters,
            sequence_floor,
            selected_through: sequence_floor,
            frame: Vec::new(),
        })
    }

    /// The remote owner, not a flush, retires the history of a cloud cache.
    fn history_pressure(&self) -> MidgeResult<crate::wal::traits::HistoryPressure> {
        if self.selector.selected.remote_ancestor.is_some() {
            return Ok(crate::wal::traits::HistoryPressure::default());
        }
        self.selector.history.pressure(&self.catalog)
    }

    pub(super) fn ready(&self) -> MidgeResult<()> {
        if self.selector.fenced {
            return Err(MidgeError::Fenced("journal publication unresolved".into()));
        }
        Ok(())
    }

    /// Reserve additional IDs without promoting a buffered WAL suffix.
    ///
    /// # Errors
    /// A failed or uncertain publication returns no usable range.
    pub fn reserve(
        &mut self,
        publication: Identity,
        sequences: u64,
        segments: u64,
    ) -> MidgeResult<crate::selection::Reservation> {
        self.ready()?;
        let mut candidate = successor(&self.selector.selected, publication)?;
        let grant = candidate.extend(sequences, segments)?;
        self.selector.publish(candidate)?;
        self.log.extend_limit(&self.selector.selected);
        Ok(grant)
    }

    /// Append one complete transaction without selecting it.
    ///
    /// # Errors
    /// Fails on lost ownership, invalid rows, a broken spill or failed I/O.
    pub fn append<C: AsRef<[TxnBatchRecord]>>(
        &mut self,
        txn: Transaction,
        chunks: impl IntoIterator<Item = MidgeResult<C>>,
    ) -> MidgeResult<()> {
        self.admit(txn)?;
        self.append_under_lease(|log| log.append(txn, chunks))
    }

    fn admit(&self, txn: Transaction) -> MidgeResult<()> {
        self.ready()?;
        self.catalog.admit_append(txn)?;
        if txn.begin <= self.sequence_floor {
            return Err(invalid("sequence belongs to a previous reservation"));
        }
        if txn.commit > self.selector.selected.sequence_limit {
            return Err(MidgeError::Busy(
                "extend the sequence reservation before appending".into(),
            ));
        }
        Ok(())
    }

    fn append_under_lease(
        &mut self,
        append: impl FnOnce(&mut SegmentWriter<FileWriter>) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        let mut append = Some(append);
        let mut result = Err(invalid("WAL append did not run"));
        let root = &self.selector.selected;
        self.selector.fenced = true;
        self.selector
            .lease
            .with_writer_epoch(
                &self.selector.lease.journal_holder(root.owner),
                root.epoch,
                DEFAULT_STORAGE_IO_TIMEOUT,
                &mut || {
                    result = append
                        .take()
                        .ok_or_else(|| invalid("repeated WAL append"))
                        .and_then(|write| self.log.append_and_flush(write));
                },
            )
            .map_err(|e| e.into_writer_effect_error("journal append"))?;
        result?;
        self.selector.fenced = false;
        Ok(())
    }

    fn proposal(&self, publication: Identity) -> MidgeResult<Root> {
        self.ready()?;
        let current = &self.selector.selected;
        let mut candidate = successor(current, publication)?;
        candidate.active = Some(self.log.prefix()?);
        candidate.validate_after(current)?;
        Ok(candidate)
    }

    /// Seal all complete appends, make the successor and history durable, then
    /// publish their references together. No file is ever renamed over a WAL.
    ///
    /// # Errors
    /// Rejects exhausted reservations. On failed I/O the journal is fenced
    /// and all potentially referenced objects are retained.
    pub fn rotate(&mut self, publication: Identity) -> MidgeResult<&Root> {
        let mut candidate = self.proposal(publication)?;
        let (next, prefix) = self.admit_rotation(&mut candidate)?;
        let current = &self.selector.selected;
        // The local ROOT already proves the exact bytes of a selected prefix.
        // Rotation still syncs any new suffix before publishing its successor.
        let requires_sync = current.remote_ancestor.is_some() || current.active != Some(prefix);
        self.selector.fenced = true;
        if requires_sync {
            sync_wal(&mut self.log, &self.counters)?;
        }
        let (log, sync_file) = install(
            &mut self.selector,
            &self.counters,
            candidate,
            next,
            prefix.end,
            self.log.summary()?,
        )?;
        self.log = log;
        self.sync_file = Some(sync_file);
        self.selected_through = self.log.last_sequence().max(self.sequence_floor);
        Ok(&self.selector.selected)
    }

    /// The next segment's ID and the exact extent that a seal now would cover.
    /// A refusal leaves the open segment writable.
    fn admit_rotation(&self, candidate: &mut Root) -> MidgeResult<(u64, crate::selection::Prefix)> {
        self.selector.history.admit_seal()?;
        let current = &self.selector.selected;
        let next = self
            .log
            .prefix()?
            .segment
            .checked_add(1)
            .filter(|&id| id <= current.segment_limit)
            .ok_or_else(|| {
                MidgeError::Busy("extend the segment reservation before rotating".into())
            })?;
        // Extend the next reservation in the ROOT that this rotation replaces
        // anyway. The new segment itself still uses the current one. A cloud
        // cache can only extend its range through the shared ROOT.
        if current.remote_ancestor.is_none() && current.segment_limit - next < SEGMENTS / 2 {
            candidate.extend(0, SEGMENTS)?;
        }
        let prefix = candidate
            .active
            .ok_or_else(|| invalid("missing WAL prefix before rotation"))?;
        Ok((next, prefix))
    }

    /// Move appends to the next segment now and leave the rest of `rotate` to
    /// another thread. Every effect except an append must wait for
    /// `finish_seal`. Until ROOT names the next segment, recovery selects the
    /// old prefix and ignores the new file, so its rows are only buffered.
    ///
    /// # Errors
    /// `Busy` leaves the open segment writable. Any failure once the next
    /// file may exist fences the journal.
    pub(super) fn begin_seal(&mut self, publication: Identity) -> MidgeResult<OverlappedSeal> {
        if self.selector.selected.remote_ancestor.is_some()
            || self.selector.private_history.is_some()
        {
            return Err(invalid("a cloud cache cannot seal beside appends"));
        }
        let mut candidate = self.proposal(publication)?;
        let (next, prefix) = self.admit_rotation(&mut candidate)?;
        let link = self.log.summary()?.link;
        let through = self.log.last_sequence().max(self.sequence_floor);
        let unsynced = self.selector.selected.active != Some(prefix);
        let sealed = self
            .sync_file
            .take()
            .ok_or_else(|| invalid("a WAL sync is already in flight"))?;
        self.selector.fenced = true;
        let (log, sync) = start_segment(&self.selector, next, link)?;
        candidate.active = Some(log.prefix()?);
        self.log = log;
        self.selector.fenced = false;
        Ok(OverlappedSeal {
            unsynced: unsynced.then_some(sealed),
            next: sync,
            counters: self.counters.clone(),
            root: self.selector.prepare_seal(candidate)?,
            link,
            end: prefix.end,
            pages: 0,
            through,
        })
    }

    /// Select the next segment after a returned seal, or fence on its failure.
    pub(super) fn finish_seal(
        &mut self,
        seal: OverlappedSeal,
        outcome: MidgeResult<()>,
    ) -> MidgeResult<()> {
        self.selector.complete(seal.root, outcome)?;
        self.selector.history.resize(seal.pages);
        self.selected_through = seal.through;
        self.sync_file = Some(seal.next);
        Ok(())
    }

    pub(in crate::selection) fn edit_catalog<T>(
        &mut self,
        publication: Identity,
        edit: impl FnOnce(&mut Catalog) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        self.publish_catalog(self.proposal(publication)?, None, &[], None, edit)
    }

    fn publish_catalog<T>(
        &mut self,
        mut candidate: Root,
        retirement: Option<&super::history::FlushRetirement>,
        proven: &[DurableTable],
        operation: Option<&Operation>,
        edit: impl FnOnce(&mut Catalog) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        self.ready()?;
        let prunable = std::mem::take(&mut self.prunable);
        let (mut catalog, value, _staging) =
            self.catalog
                .edit(&self.selector.selected, &self.edit_memory, |catalog| {
                    catalog.prune_retired(&prunable);
                    edit(catalog)
                })?;
        let encoded = catalog.prepare(&self.catalog, &mut candidate)?;
        cntryl_midge_core::failpoints::fail_point!(
            "midge::selection::before_catalog_staging",
            |_| Err(MidgeError::NoSpace("catalog staging unavailable".into()))
        );
        let selector = &mut self.selector;
        let current = &selector.selected;
        candidate.validate_after(current)?;
        let advances_wal = candidate.active != current.active;
        selector.fenced = true;
        if advances_wal {
            sync_wal(&mut self.log, &self.counters)?;
        }
        let mut result = Err(invalid("metadata staging did not run"));
        let fs = selector.fs.as_ref();
        // Account only the manifest and intent set, including failed writes.
        // WAL barriers, table syncs and ROOT replacement have separate counters.
        let observed = operation.map(|op| account_fs(selector.fs.clone(), op.ledger()));
        let metadata_fs = observed.as_deref().unwrap_or(fs);
        selector
            .lease
            .with_writer_epoch(
                &selector.lease.journal_holder(current.owner),
                current.epoch,
                DEFAULT_STORAGE_IO_TIMEOUT,
                &mut || {
                    result = catalog
                        .sync_changes(&self.catalog, fs, proven)
                        .and_then(|()| {
                            encoded.store(metadata_fs, &candidate)?;
                            if let Some(op) = operation {
                                op.snapshot_durable(candidate.manifest.length);
                            }
                            Ok(())
                        })
                        .and_then(|()| super::history::check_extent(fs, &candidate));
                },
            )
            .map_err(|e| e.into_writer_effect_error("metadata staging"))?;
        result?;
        selector.fenced = false;
        // The staged catalog is immutable and validated. Apply its proven
        // coverage before the one ROOT replacement that commits this flush.
        if let Some(proof) = retirement.filter(|_| candidate.wal.is_some()) {
            if let Some(checkpoint) = proof.checkpoint(fs, &candidate, &mut selector.history)? {
                self.stage_checkpoint(checkpoint, &mut candidate)?;
            }
        }
        self.selector.publish(candidate)?;
        if advances_wal {
            self.selected_through = self.log.last_sequence().max(self.sequence_floor);
        }
        self.catalog = catalog;
        Ok(value)
    }

    /// # Errors
    /// Rejects duplicate names, exhausted identifiers and failed publications.
    pub fn create_family(&mut self, name: &str, publication: Identity) -> MidgeResult<u32> {
        let _name = self
            .edit_memory
            .reserve(name.len(), "FORMAT 12 family name")?;
        self.edit_catalog(publication, |catalog| catalog.create(name))
    }

    /// # Errors
    /// Rejects the default family, absent IDs and failed publications.
    pub fn drop_family(&mut self, id: u32, publication: Identity) -> MidgeResult<()> {
        self.edit_catalog(publication, |catalog| catalog.drop_family(id))
    }

    /// Prepare the exact verified output of a complete frozen family.
    ///
    /// # Errors
    /// Rejects incomplete WAL coverage, split transactions and inconsistent output.
    pub fn prepare_flush(&mut self, id: Identity, flush: FrozenFlush<'_>) -> MidgeResult<()> {
        super::history::check_flush(
            self.selector.fs.as_ref(),
            &self.proposal(id)?,
            &self.catalog,
            &flush,
            &mut super::history::VerifiedSegments::new(&self.edit_memory),
        )?;
        let through = flush.through();
        let table = flush.into_verified()?;
        self.edit_catalog(id, |catalog| {
            catalog.stage(id, vec![], 0, Some(through), vec![table])
        })
    }

    /// Select a checked flush and retire the WAL that it makes redundant.
    fn publish_flush(
        &mut self,
        candidate: Root,
        through: u64,
        table: VerifiedTable,
        retirement: &super::history::FlushRetirement,
        proven: &[DurableTable],
        operation: Option<&Operation>,
    ) -> MidgeResult<()> {
        let (id, replaced) = (candidate.publication, self.selector.selected.clone());
        self.publish_catalog(candidate, Some(retirement), proven, operation, |catalog| {
            catalog.stage(id, vec![], 0, Some(through), vec![table])?;
            catalog.settle_staged(id, &replaced)
        })
    }

    /// Replace the inputs of a compaction with its checked outputs.
    fn publish_compaction(
        &mut self,
        candidate: Root,
        inputs: Vec<Identity>,
        level: u32,
        outputs: Vec<VerifiedTable>,
        proven: &[DurableTable],
        operation: Option<&Operation>,
    ) -> MidgeResult<()> {
        let (id, replaced) = (candidate.publication, self.selector.selected.clone());
        self.publish_catalog(candidate, None, proven, operation, |catalog| {
            catalog.stage(id, inputs, level, None, outputs)?;
            catalog.settle_staged(id, &replaced)
        })
    }

    /// Select an intent without settling it. The engine publishes a compaction
    /// in one edit; this is what an earlier version left for recovery.
    ///
    /// # Errors
    /// Rejects missing, reserved or cross-family inputs and reused outputs.
    pub fn prepare_compaction(
        &mut self,
        id: Identity,
        inputs: Vec<Identity>,
        level: u32,
        outputs: Vec<VerifiedTable>,
    ) -> MidgeResult<()> {
        self.edit_catalog(id, |catalog| {
            catalog.stage(id, inputs, level, None, outputs)
        })
    }

    /// # Errors
    /// Refuses stale completions and failed metadata or file verification.
    pub fn commit_intent(&mut self, id: Identity, publication: Identity) -> MidgeResult<()> {
        self.edit_catalog(publication, |catalog| catalog.settle(id))
    }

    /// Advance the retirement anchor through the longest covered prefix.
    /// Does not unlink any file. Returns the last retired segment ID.
    ///
    /// # Errors
    /// Rejects damaged coverage, lost authority and failed publication.
    pub fn retire_covered(&mut self, publication: Identity) -> MidgeResult<u64> {
        self.ready()?;
        let selector = &mut self.selector;
        let current = &selector.selected;
        let fs = selector.fs.as_ref();
        let Some(checkpoint) =
            super::history::checkpoint(fs, current, &self.catalog, &mut selector.history)?
        else {
            return Ok(current.retired);
        };
        let mut candidate = successor(current, publication)?;
        self.stage_checkpoint(checkpoint, &mut candidate)?;
        self.selector.publish(candidate)?;
        Ok(self.selector.selected.retired)
    }

    fn stage_checkpoint(
        &mut self,
        checkpoint: super::history::Checkpoint,
        candidate: &mut Root,
    ) -> MidgeResult<()> {
        let selector = &mut self.selector;
        let current = &selector.selected;
        let fs = selector.fs.as_ref();
        candidate.validate_after(current)?;
        let mut pending = Some(checkpoint);
        let mut result = Err(invalid("retirement did not run"));
        selector.fenced = true;
        selector
            .lease
            .with_writer_epoch(
                &selector.lease.journal_holder(current.owner),
                current.epoch,
                DEFAULT_STORAGE_IO_TIMEOUT,
                &mut || {
                    result = pending
                        .take()
                        .ok_or_else(|| invalid("repeated retirement"))
                        .and_then(|checkpoint| {
                            checkpoint.stage(fs, candidate, selector.private_history.as_mut())
                        })
                        .map(|pages| selector.history.resize(pages));
                },
            )
            .map_err(|e| e.into_writer_effect_error("retirement"))?;
        result?;
        candidate.validate_after(current)?;
        selector.fenced = false;
        Ok(())
    }

    /// Publish exactly the appended transactions after the WAL sync and ROOT
    /// replacement barriers. A buffered suffix never advances this proof.
    ///
    /// # Errors
    /// Returns no selection on a failed barrier, lost authority or stale root.
    pub fn sync_group(&mut self, publication: Identity) -> MidgeResult<&Root> {
        let candidate = self.proposal(publication)?;
        self.sync_selection(candidate, self.log.last_sequence().max(self.sequence_floor))
    }

    fn sync_selection(&mut self, candidate: Root, through: u64) -> MidgeResult<&Root> {
        candidate.validate_after(&self.selector.selected)?;
        self.selector.fenced = true;
        self.sync_wal_for_selection()?;
        self.selector.fenced = false;
        self.selector.publish(candidate)?;
        self.selected_through = through;
        Ok(&self.selector.selected)
    }

    fn sync_wal_for_selection(&mut self) -> MidgeResult<()> {
        let volume = self.ordered_volume();
        sync_wal_with(&mut self.log, &self.counters, |file| {
            selection_barrier(file, volume)
        })
        .map(drop)
    }

    /// The volume on which a ROOT replacement may complete the WAL barrier.
    /// `replace` checks the predecessor and durably syncs this directory after
    /// replacing ROOT, so Darwin only has to order the WAL before that rename.
    fn ordered_volume(&self) -> Option<u64> {
        let selector = &self.selector;
        if selector.selected.remote_ancestor.is_some() {
            return None;
        }
        selector.fs.ordered_publication_volume(&FsPath::new("."))
    }

    /// Hand the barrier and ROOT replacement of `candidate` to another thread.
    /// Appends may continue. Every other effect must wait for `finish_overlap`.
    fn begin_overlap(&mut self, candidate: Root, through: u64) -> MidgeResult<OverlappedSync> {
        let volume = self.ordered_volume();
        let root = self.selector.prepare(candidate)?;
        let file = self
            .sync_file
            .take()
            .ok_or_else(|| invalid("a WAL sync is already in flight"))?;
        Ok(OverlappedSync {
            file,
            volume,
            counters: self.counters.clone(),
            root,
            through,
        })
    }

    /// Select the prefix a returned sync covered, or fence on its failure.
    pub(super) fn finish_overlap(
        &mut self,
        sync: OverlappedSync,
        outcome: MidgeResult<()>,
    ) -> MidgeResult<()> {
        self.selector.complete(sync.root, outcome)?;
        self.selected_through = sync.through;
        self.sync_file = Some(sync.file);
        Ok(())
    }

    /// Fence after a sync whose outcome can no longer arrive.
    pub(super) fn abandon_overlap(&mut self) {
        self.selector.fenced = true;
    }
}
