//! Recover a private suffix only when the selected remote chain proves the
//! same ancestor and the exact last overlapping segment, including its digest.
use super::{
    history, invalid, BlockingCloud, Catalog, ControlStore, Identity, MidgeError, MidgeResult,
    Namespace, OperationDeadline, Root, Selected, Snapshot, StoreIo, WalRetirement, Writer,
    MAX_ROOT_BYTES,
};
use crate::lease::{fs_leader_store::FsLeaderStore, LeaderRecord};
use crate::selection::{
    cache_authority::{CacheAuthority, CacheGrant, CacheLock, FamilyPin},
    digest,
    local::{self, CacheClaim, CacheJournal, PreparedCache},
    namespace::{LocalClaim, Roles, NAMESPACE},
    wal::{initial_prefix, Transaction},
    Fingerprint, Prefix,
};
use crate::wal::encoding::TxnBatchRecord;
use crate::wal::traits::SelectedWalPrefix;
use cntryl_midge_core::io::{
    open_persistent_handle, stream::FileReader, File, Fs, FsError, FsPath, OpenOptions, ReadFs,
};
use std::sync::Arc;

mod resume;

const MAX_ANCESTORS: u64 = 1024;

// The native lock can create a file. Claim the empty namespace first and
// carry that exact claim through to the initial private ROOT.
fn claim_fresh(
    fs: &dyn Fs,
    database: Identity,
    attempt: Identity,
) -> MidgeResult<(CacheLock, LocalClaim)> {
    let namespace = Namespace::new(database, attempt, Roles::CACHE)?;
    let claim = namespace.claim_local(fs)?;
    let lock = CacheLock::acquire(fs)?;
    lock.check()?;
    check_fresh(fs, &claim)?;
    Ok((lock, claim))
}

// Only this attempt's namespace and its newly acquired native lock may
// precede the lease. A change during the control CAS invalidates the claim.
fn check_fresh(fs: &dyn Fs, claim: &LocalClaim) -> MidgeResult<()> {
    let entries = fs
        .list_dir(&FsPath::new("."))
        .map_err(FsError::into_midge)?;
    if Namespace::read_local(fs)? != Some(claim.namespace())
        || entries.iter().any(|entry| {
            entry.is_dir || !matches!(entry.name.as_str(), NAMESPACE | super::PRIVATE_CACHE_LOCK)
        })
    {
        return Err(MidgeError::Fenced("fresh cache claim changed".into()));
    }
    Ok(())
}

impl super::Control {
    fn check_cache(&self, cache: &Root, snapshot: &Snapshot) -> MidgeResult<()> {
        let active = cache.active.ok_or_else(|| invalid("missing private WAL"))?;
        let owner = self.epoch == cache.epoch && self.owner == cache.owner;
        // Release clears the control owner. Only the same epoch's empty
        // successor to the exact shared tip can still prove a clean drain.
        // Another claim advances the control epoch even without a root edit.
        let released = self.expires == 0
            && self.epoch == cache.epoch
            && snapshot.root.epoch == cache.epoch
            && snapshot.root.owner == cache.owner
            && active == initial_prefix(cache, active.segment, snapshot.tip)?;
        // A takeover revision can only attest to the old cache if the
        // entire selected private prefix is now the exact shared tip.
        let interrupted = self.epoch > cache.epoch
            && self.recovering_cache == Some(cache.identity()?)
            && snapshot
                .tip
                .is_some_and(|link| active.segment == link.segment && active.digest == link.digest);
        if self.handoff.is_some() || !(owner || released || interrupted) {
            return Err(MidgeError::Fenced(
                "private cache belongs to a different writer".into(),
            ));
        }
        Ok(())
    }
}

impl Writer {
    // Prepare and charge the private admission view before publishing any
    // remote object. Only a confirmed control replacement can install it.
    pub(super) fn edit_families<T>(
        &mut self,
        publication: Identity,
        deadline: &OperationDeadline,
        retire_covered: bool,
        edit: impl FnOnce(&mut Catalog) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        let cache = self.cache.clone();
        let memory = self.store.edit_memory.clone();
        let retirement = if retire_covered {
            WalRetirement::Scan
        } else {
            WalRetirement::Keep
        };
        let (value, families) =
            self.publish_catalog(publication, deadline, retirement, |catalog| {
                let value = edit(catalog)?;
                let families = cache
                    .as_ref()
                    .map(|_| catalog.cache_families(publication, &memory))
                    .transpose()?;
                Ok((value, families))
            })?;
        if let (Some(cache), Some(families)) = (cache, families) {
            cache.install_families(families);
        }
        Ok(value)
    }

    // Freezing or retiring even one private transaction would prevent
    // publication of its whole segment. Pin the family through the remote
    // decision, leaving later writes free to proceed above a flush cut.
    pub(super) fn pin_private_family(
        &self,
        cache: &CacheAuthority,
        family: u32,
        through: u64,
        deadline: &OperationDeadline,
        check: impl Fn(Transaction, &TxnBatchRecord) -> MidgeResult<()>,
    ) -> MidgeResult<FamilyPin> {
        let pin = cache.pin_family(family, through, deadline)?;
        let io = self.store.io(deadline);
        PrivateFlushRead::capture(cache, &self.selected, self.tip)?.verify(
            &io,
            &self.selected,
            &self.catalog,
            family,
            through,
            check,
        )?;
        Ok(pin)
    }
}

/// This writer's own copies of segments that it has uploaded.
pub(super) struct LocalSegments {
    fs: Arc<dyn Fs>,
    storage: Option<cntryl_midge_storage::LocalStorageBudget>,
}

impl LocalSegments {
    pub(super) fn new(cache: &CacheAuthority) -> Self {
        Self {
            fs: cache.fs.clone(),
            storage: cache.storage.get().cloned(),
        }
    }

    /// A copy that holds exactly the selected bytes. The caller downloads the
    /// segment if there is none.
    pub(super) fn open(&self, prefix: Prefix) -> Option<FileReader<Arc<dyn File>>> {
        let spare = self.storage.as_ref()?.spare(prefix.segment);
        let file = spare.or_else(|| {
            let path = local::segment_path(prefix.segment);
            open_persistent_handle(self.fs.as_ref(), &path, OpenOptions::READ_ONLY)
                .ok()
                .map(Arc::from)
        })?;
        prefix.verify(FileReader::new(file.clone()).ok()?).ok()?;
        Some(FileReader::with_len(file, prefix.end))
    }
}

pub(super) struct PrivateFlushRead {
    fs: Arc<dyn Fs>,
    root: Root,
    tip: Option<super::Link>,
}

impl PrivateFlushRead {
    pub(super) fn capture(
        cache: &CacheAuthority,
        selected: &Root,
        tip: Option<super::Link>,
    ) -> MidgeResult<Self> {
        Ok(Self {
            fs: cache.fs.clone(),
            root: local::read(cache.fs.as_ref(), selected.database)?,
            tip,
        })
    }

    pub(super) fn check(
        &self,
        io: &StoreIo<'_>,
        selected: &Root,
        catalog: &Catalog,
        family: u32,
        through: u64,
        check: impl Fn(Transaction, &TxnBatchRecord) -> MidgeResult<()>,
    ) -> MidgeResult<bool> {
        cntryl_midge_core::failpoints::fail_point!(
            "midge::selection::cloud_flush_private_cut_moved",
            |_| Ok(false)
        );
        match self.verify(io, selected, catalog, family, through, check) {
            Ok(()) => Ok(true),
            // A concurrent seal may have removed files from this snapshot.
            // Capture the new cut before deciding whether the flush is safe.
            Err(_)
                if local::read(self.fs.as_ref(), selected.database)
                    .is_ok_and(|current| current != self.root) =>
            {
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    fn verify(
        &self,
        io: &StoreIo<'_>,
        selected: &Root,
        catalog: &Catalog,
        family: u32,
        through: u64,
        check: impl Fn(Transaction, &TxnBatchRecord) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        let root = &self.root;
        // Every segment body was proven when this writer selected it.
        let base = cache_base(io, root, selected, None)?;
        if history::tip(&io.wal, &base)? != crate::selection::history::anchor(root) {
            return Err(invalid("cache anchor disagrees with the selected ancestor"));
        }
        let mut pending = None;
        crate::selection::history::cache_suffix(
            self.fs.as_ref(),
            root,
            self.tip,
            catalog,
            |txn, row| {
                if txn.family == family && txn.begin <= through {
                    check(txn, &row)?;
                    pending.get_or_insert(txn.begin);
                }
                Ok(())
            },
        )?;
        // Validate the whole suffix and its ancestry before reporting a
        // retryable conflict. A missing row or split cut is still corruption.
        if let Some(begin) = pending {
            return Err(MidgeError::Busy(format!(
                "publish private WAL transaction {begin} before advancing family {family} through {through}, shared tip {:?}",
                self.tip.map(|link| link.last_sequence)
            )));
        }
        Ok(())
    }
}

impl Writer {
    /// Bind one private cache to this writer's confirmed reservation.
    ///
    /// # Errors
    /// Rejects stale owners, exhausted ranges and an already claimed cache.
    pub fn start_cache(&mut self, fs: Arc<dyn Fs>, attempt: Identity) -> MidgeResult<CacheJournal> {
        self.upload_plan()?;
        if self.cache.is_some() {
            return Err(MidgeError::Fenced(
                "a cache already owns this reservation".into(),
            ));
        }
        let prepared = local::CacheReservation {
            remote: &self.selected,
            catalog: &self.catalog,
            memory: &self.store.edit_memory,
            previous: self.tip,
            segment_floor: self.segment_floor,
            sequence_floor: self.sequence_floor,
        }
        .prepare(attempt, None)?;
        self.check()?;
        let (lock, claim) = claim_fresh(fs.as_ref(), self.selected.database, attempt)?;
        self.bind_cache(fs, prepared, lock, CacheClaim::Fresh(claim))
    }

    fn bind_cache(
        &mut self,
        fs: Arc<dyn Fs>,
        prepared: PreparedCache,
        lock: CacheLock,
        claim: CacheClaim<'_>,
    ) -> MidgeResult<CacheJournal> {
        self.check()?;
        lock.check()?;
        let authority = Arc::new(CacheAuthority::new(
            fs.clone(),
            lock,
            self.store.clock.clone(),
            self.current.epoch,
            self.current.expires,
            self.valid_until,
        )?);
        let journal = CacheJournal::create(fs, prepared, Arc::downgrade(&authority), claim)?;
        self.cache = Some(authority);
        self.cache_generation = self.selected.generation;
        Ok(journal)
    }

    /// Extend the live cache to at least these inclusive sequence and segment
    /// limits. Confirm the shared reservation before making it usable locally.
    /// Retrying the same limits consumes no further IDs. The returned prefix
    /// still excludes any buffered appends awaiting a sync.
    ///
    /// # Errors
    /// Refuses missing workers, lost ownership and divergent WAL histories.
    /// An uncertain local publication fences both sides of this session.
    pub fn reserve_cache(
        &mut self,
        through_sequence: u64,
        through_segment: u64,
        deadline: &OperationDeadline,
    ) -> MidgeResult<SelectedWalPrefix> {
        self.cache_worker(deadline)?;
        let sequences = through_sequence.saturating_sub(self.selected.sequence_limit);
        let segments = through_segment.saturating_sub(self.selected.segment_limit);
        if sequences != 0 || segments != 0 {
            self.reserve(
                *uuid::Uuid::new_v4().as_bytes(),
                sequences,
                segments,
                deadline,
            )?;
        }
        self.refresh_cache(deadline)
    }

    pub(super) fn checkpoint_cache(&mut self, deadline: &OperationDeadline) -> MidgeResult<()> {
        // Leave room for an interrupted takeover and its recovery. The
        // ancestor walk stays bounded even after many unrelated catalog edits.
        if self.cache.is_some()
            && self
                .selected
                .generation
                .saturating_sub(self.cache_generation)
                >= MAX_ANCESTORS / 2
        {
            self.refresh_cache(deadline)?;
        }
        Ok(())
    }

    pub(super) fn cache_worker(
        &self,
        deadline: &OperationDeadline,
    ) -> MidgeResult<&local::CacheHandle> {
        self.check()?;
        if deadline.is_expired() {
            return Err(MidgeError::Timeout("cache reservation expired".into()));
        }
        let cache = self
            .cache
            .as_ref()
            .ok_or_else(|| MidgeError::Busy("no private WAL cache".into()))?;
        let worker = cache
            .worker
            .get()
            .ok_or_else(|| MidgeError::Busy("no private WAL worker".into()))?;
        worker.ensure_running()?;
        Ok(worker)
    }

    pub(super) fn refresh_cache(
        &mut self,
        deadline: &OperationDeadline,
    ) -> MidgeResult<SelectedWalPrefix> {
        let worker = self.cache_worker(deadline)?;
        let grant = CacheGrant {
            database: self.selected.database,
            owner: self.selected.owner,
            epoch: self.selected.epoch,
            ancestor: self.current.selected.digest,
            tip: self.tip,
            sequence_limit: self.selected.sequence_limit,
            segment_limit: self.selected.segment_limit,
        };
        let prefix = worker.extend(grant, deadline).inspect_err(|error| {
            // A full queue declined admission. Any failure from an admitted
            // update may have occurred after the local selector changed.
            if !matches!(error, MidgeError::WriteStall(_)) {
                self.fenced = true;
                self.loss = Some(format!("private cache update failed: {error}"));
                if let Some(cache) = &self.cache {
                    cache.fence();
                }
            }
        })?;
        self.check()?;
        self.cache_generation = self.selected.generation;
        Ok(prefix)
    }
}

fn ancestor(
    io: &BlockingCloud<'_>,
    current: &Root,
    expected: Fingerprint,
    lease: Option<&LeaderRecord>,
) -> MidgeResult<Root> {
    let mut root = current.clone();
    let mut proven = lease.is_none();
    // Bound the number of historical references checked on a damaged cache.
    for _ in 0..=MAX_ANCESTORS {
        // A crash after local lease acquisition but before ROOT replacement
        // can leave the lease at an intermediate, already selected epoch.
        proven |= lease.is_some_and(|record| {
            record.epoch == root.epoch && record.holder_id == hex::encode(root.owner)
        });
        if root.identity()? == expected {
            if !proven {
                return Err(MidgeError::Fenced("unrelated private cache lease".into()));
            }
            return Ok(root);
        }
        if root.generation == 1 {
            break;
        }
        let key = Selected::key(root.predecessor);
        let bytes = io
            .get_bounded(&key, MAX_ROOT_BYTES as u64)?
            .ok_or_else(|| invalid("missing cache ancestor"))?;
        if digest(&bytes) != root.predecessor {
            return Err(invalid("cache predecessor digest mismatch"));
        }
        let previous = Root::decode(&bytes, current.database)?;
        root.validate_after(&previous)?;
        root = previous;
    }
    Err(invalid("unproven remote cache ancestor"))
}

pub(super) fn validate_cache(io: &StoreIo<'_>, cache: &Root, remote: &Root) -> MidgeResult<()> {
    validate_claim(
        io,
        cache,
        remote,
        None,
        crate::wal::frame::WAL_MAX_RECORD_LEN,
        None,
    )
}

fn validate_claim(
    io: &StoreIo<'_>,
    cache: &Root,
    remote: &Root,
    lease: Option<&LeaderRecord>,
    max_frame_bytes: usize,
    window: Option<&super::WalReadWindow>,
) -> MidgeResult<()> {
    let base = cache_base(io, cache, remote, lease)?;
    let catalog = Catalog::read_cloud(&io.control, &io.sst, &base)?;
    let tip = history::verify_bounded(
        &io.wal,
        &base,
        &catalog,
        max_frame_bytes,
        window,
        |_, _, _| Ok(()),
    )?;
    if tip != crate::selection::history::anchor(cache) {
        return Err(invalid("cache anchor disagrees with the selected ancestor"));
    }
    Ok(())
}

/// The remote selection that this cache last extended.
fn cache_base(
    io: &StoreIo<'_>,
    cache: &Root,
    remote: &Root,
    lease: Option<&LeaderRecord>,
) -> MidgeResult<Root> {
    let base = ancestor(
        &io.control,
        remote,
        cache
            .remote_ancestor
            .ok_or_else(|| invalid("missing cache ancestor"))?,
        lease,
    )?;
    if base.owner != cache.owner
        || base.epoch != cache.epoch
        || base.sequence_limit != cache.sequence_limit
        || base.segment_limit != cache.segment_limit
    {
        return Err(invalid("cache reservation disagrees with its ancestor"));
    }
    Ok(base)
}

impl ControlStore {
    /// Read the selected cloud history and the exact unpublished local suffix.
    /// A caller must hold the private cache stable and discard staged rows on
    /// any failure. This read does not acquire or transfer writer authority.
    ///
    /// # Errors
    /// Refuses foreign caches, ownership changes, divergent chains and damage.
    pub fn replay_with_cache(
        &self,
        fs: &dyn ReadFs,
        deadline: &OperationDeadline,
        mut visit: impl FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
    ) -> MidgeResult<Root> {
        if !Namespace::read_local(fs)?.is_some_and(|ns| ns.matches_local(self.database, true)) {
            return Err(invalid("foreign private cache"));
        }
        let cache = local::read(fs, self.database)?;
        let (control, version, snapshot) = self.recover(deadline)?;
        control.check_cache(&cache, &snapshot)?;
        let io = self.io(deadline);
        validate_cache(&io, &cache, &snapshot.root)?;
        Catalog::read(fs, &cache)?;
        let suffix = |visit: &mut dyn FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>| {
            crate::selection::history::cache_suffix(
                fs,
                &cache,
                snapshot.tip,
                &snapshot.catalog,
                visit,
            )
        };
        suffix(&mut |_, _| Ok(()))?;
        history::walk(&io.wal, &snapshot.root, &snapshot.catalog, &mut visit)?;
        suffix(&mut visit)?;
        if self.load(&io.control)? != (control, version) || local::read(fs, self.database)? != cache
        {
            return Err(MidgeError::Fenced(
                "selection changed during cache recovery".into(),
            ));
        }
        Ok(snapshot.root)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge_core::simulation::crash_fs::CrashDevice;
    use cntryl_midge_storage::LocalStorageBudget;

    #[test]
    fn should_offer_a_local_segment_only_when_it_holds_the_selected_bytes() {
        // Arrange
        let segment = |id, selected: &[u8]| Prefix {
            segment: id,
            end: selected.len() as u64,
            digest: digest(selected),
        };
        let name = |id| local::segment_path(id).0;
        let files = [
            (name(1), b"selected, and a later append".to_vec()),
            (name(2), b"damaged!".to_vec()),
            (name(3), b"sel".to_vec()),
        ];
        let local = LocalSegments {
            fs: Arc::new(CrashDevice::with_files(&files.into()).fs()),
            storage: Some(LocalStorageBudget::for_recovery(1024, 0)),
        };

        // Act
        let offered = [1, 2, 3, 4].map(|id| local.open(segment(id, b"selected")).is_some());

        // Assert: the caller downloads a damaged, short or missing segment.
        assert_eq!(offered, [true, false, false, false]);
    }
}
