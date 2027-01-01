//! One conditional object fences shared publication and ownership. A staged
//! root is inert until its exact version is selected. The coordinator owns a
//! single writer handle and runs these blocking calls outside the event loop.

use super::checkpoints::TransactionBounds;
use super::namespace::{Namespace, Roles};
use super::{
    digest, invalid, unversioned, wire, Catalog, Fingerprint, Genesis, Identity, Root,
    MAX_ROOT_BYTES,
};
use crate::wal::recovery::streaming::StreamingReplayLimits;
use cntryl_midge_core::cloud_layout::CloudObjectLayout;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::common::time::{Clock, ObservedClock};
use cntryl_midge_core::common::{
    DeadlineScope, MidgeError, MidgeResult, OperationDeadline, DEFAULT_STORAGE_IO_TIMEOUT,
};
use cntryl_midge_storage::cloud::{
    BlockingCloud, CloudStorage, ObjectMetadata, WalUploadRetryPolicy,
};
use cntryl_midge_storage::StoragePrecondition;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod backup;
mod cache;
mod checkpoints;
mod handoff;
mod inspect;
mod owner;
mod publication;
mod reads;
mod retirement;
mod stores;
mod uploads;
use super::cache_authority::CacheCut;
pub use super::cache_authority::PRIVATE_CACHE_LOCK;
use super::history::cloud as history;
use super::wal::Link;
pub use backup::{BackupCapture, CloudBackupCut};
pub use checkpoints::{CacheReplay, CheckpointReplay, ReplayBudget};
pub use handoff::Handoff;
pub use history::WalReadWindow;
pub use inspect::CloudInspection;
pub use owner::{
    CacheOwner, CloudCheckpoint, CloudCompaction, CloudCompactionHandle, CloudFlush,
    CloudFlushHandle, CloudReadLease, CompactionPartitions, FamilyChange, FamilyEdit, PrivateCut,
    PrivateCutReceipt, PrivateSeal, SegmentCommits,
};
pub use reads::CloudSelection;
pub use stores::RemoteStores;
use stores::{Purpose, StoreIo};
#[cfg(test)]
pub(super) use uploads::CachePublication;
pub use uploads::{uploadable_segment_bytes, CacheBarrier, StagedWal, UploadPlan};
pub(super) use uploads::{CacheUpload, StagedCacheWal};

const CONTROL: &str = CloudObjectLayout::LEASE_OBJECT_KEY;
const MAGIC: [u8; 8] = *b"MDGECL12";

#[derive(Clone, Copy)]
enum WalRetirement<'a> {
    Keep,
    Scan,
    Checked(&'a history::CheckedWal),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Selected {
    digest: Fingerprint,
    length: u64,
    etag: String,
    generation: Option<cntryl_midge_storage::ObjectGeneration>,
}

impl Selected {
    fn key(hash: Fingerprint) -> String {
        format!("{}{}", CloudObjectLayout::ROOT_PREFIX, hex::encode(hash))
    }

    fn read(&self, io: &BlockingCloud<'_>, database: Identity) -> MidgeResult<Root> {
        self.read_pinned(io, database, self.identity()?)
    }

    /// The exact object version that this reference names.
    fn identity(&self) -> MidgeResult<ObjectMetadata> {
        if self.length == 0
            || self.length > MAX_ROOT_BYTES as u64
            || self.etag.len() > 1024
            || self.generation.as_ref().is_some_and(|s| !s.is_immutable())
        {
            return Err(invalid("remote root reference"));
        }
        let identity = ObjectMetadata {
            size: self.length,
            etag: self.etag.clone(),
            generation: self.generation.clone(),
        };
        StoragePrecondition::IfMatch(identity.clone())
            .headers()
            .map_err(|_| invalid("missing root version"))?;
        Ok(identity)
    }

    fn read_restored(&self, io: &BlockingCloud<'_>, database: Identity) -> MidgeResult<Root> {
        let identity = io
            .range_identity(&Self::key(self.digest))?
            .filter(|head| {
                head.size == self.length && (1..=MAX_ROOT_BYTES as u64).contains(&head.size)
            })
            .ok_or_else(|| invalid("missing or changed restored root"))?;
        self.read_pinned(io, database, identity)
    }

    fn read_pinned(
        &self,
        io: &BlockingCloud<'_>,
        database: Identity,
        identity: ObjectMetadata,
    ) -> MidgeResult<Root> {
        let bytes = io
            .get_identity_range(&Self::key(self.digest), identity)
            .map_err(|error| match error {
                MidgeError::WriteConflict(_) => invalid("selected remote root changed"),
                other => other,
            })?
            .ok_or_else(|| invalid("selected remote root disappeared"))?;
        if self.length != bytes.len() as u64 || self.digest != digest(&bytes) {
            return Err(invalid("selected remote root changed"));
        }
        Self::decode(&bytes, database)
    }

    fn decode(bytes: &[u8], database: Identity) -> MidgeResult<Root> {
        let root = Root::decode(bytes, database)?;
        if root.active.is_some() {
            return Err(invalid("private WAL in shared root"));
        }
        Ok(root)
    }

    fn stage(io: &BlockingCloud<'_>, root: &Root) -> MidgeResult<Self> {
        let bytes = root.encode()?;
        if Self::decode(&bytes, root.database)? != *root {
            return Err(invalid("staged root differs from candidate"));
        }
        let hash = digest(&bytes);
        let key = Self::key(hash);
        // This proves the stored bytes, so only their version is still unknown.
        io.put_immutable_terminal(&key, &bytes)?;
        let proof = io
            .range_identity(&key)?
            .filter(|head| head.size == bytes.len() as u64)
            .ok_or_else(|| invalid("missing or changed staged root"))?;
        let selected = Self {
            digest: hash,
            length: proof.size,
            etag: proof.etag,
            generation: proof.generation,
        };
        selected.identity()?;
        Ok(selected)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Control {
    database: Identity,
    // Immutable creation identity across renewals, publications and takeovers.
    namespace: Identity,
    revision: u64,
    // Two processes can propose identical revisions, owners and expirations.
    // Readback after an uncertain CAS must identify this specific attempt.
    attempt: Identity,
    epoch: u64,
    owner: Identity,
    handoff: Option<Identity>,
    // The exact old private ROOT whose entire suffix this revision selected.
    // Only the takeover revision can bridge an interrupted local replacement.
    recovering_cache: Option<Fingerprint>,
    expires: u64,
    selected: Selected,
}

impl Control {
    /// A renewal by the same owner keeps the grant and the selected cut.
    fn same_selection(&self, other: &Self) -> bool {
        self.database == other.database
            && self.namespace == other.namespace
            && self.epoch == other.epoch
            && self.owner == other.owner
            && self.handoff == other.handoff
            && self.selected == other.selected
    }

    fn successor(&self) -> MidgeResult<Self> {
        let revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("control revision exhausted"))?;
        Ok(Self {
            revision,
            attempt: *uuid::Uuid::new_v4().as_bytes(),
            recovering_cache: None,
            ..self.clone()
        })
    }
}

#[derive(Clone)]
pub struct ControlStore {
    stores: RemoteStores,
    edit_memory: ResourceBudget,
    database: Identity,
    clock: Arc<ObservedClock>,
    ttl: u64,
    skew: u64,
    acquisition: Option<DeadlineScope>,
}

struct Snapshot {
    root: Root,
    catalog: Catalog,
    tip: Option<Link>,
}

impl Snapshot {
    fn materialize(
        &self,
        io: &BlockingCloud<'_>,
        memory: &ResourceBudget,
        window: Option<&WalReadWindow>,
    ) -> MidgeResult<super::RecoveredWal> {
        let mut ages = std::collections::HashMap::new();
        let mut recovered = super::recovery::materialize(memory, |visit| {
            let tip = history::verify_bounded(
                io,
                &self.root,
                &self.catalog,
                crate::wal::frame::WAL_MAX_RECORD_LEN,
                window,
                |txn, row, age| {
                    if let Some(age) = age {
                        // The oldest uncovered row sets the family's flush age.
                        ages.entry(txn.family).or_insert(age);
                        visit(txn, row)?;
                    }
                    Ok(())
                },
            )?;
            if tip != self.tip {
                return Err(invalid("recovered WAL tip changed"));
            }
            Ok(self.root.clone())
        })?;
        recovered.sealed_segments = ages;
        Ok(recovered)
    }
}

pub struct Writer {
    // Cloning the store shares the clock, provider and budget. The control
    // revision and the right to advance it remain unique to this writer.
    store: ControlStore,
    current: Control,
    version: ObjectMetadata,
    selected: Root,
    catalog: Arc<Catalog>,
    retirement: retirement::Retirement,
    owned_catalog: Option<[ObjectMetadata; 2]>,
    /// The selected history head, kept so that an append need not reread it.
    history_head: Option<history::Head>,
    recovered_intents: usize,
    tip: Option<Link>,
    sequence_floor: u64,
    segment_floor: u64,
    cache: Option<Arc<super::cache_authority::CacheAuthority>>,
    read_cache: Option<Arc<cntryl_midge_storage::remote_block_cache::RemoteBlockCache>>,
    read_observer: Option<Arc<dyn cntryl_midge_core::io::traits::ReadObserver>>,
    loss_hook: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Whether the caller of a catalog edit also reads its selection.
    reads_edits: bool,
    edit_receipt: Option<reads::EditReceipt>,
    // What fenced this writer, for the errors that follow.
    loss: Option<String>,
    cache_generation: u64,
    // Shared with live inspections, which need the private ROOT to stay put.
    inspections: Arc<()>,
    valid_until: Instant,
    fenced: bool,
}

/// Conditional cleanup for a startup grant before its writer is admitted.
#[must_use]
pub struct UnadmittedGrant {
    store: ControlStore,
    initial: Control,
}

impl UnadmittedGrant {
    /// Expire the original grant, including any renewal of that same cut.
    /// Call after stopping its writer and while still holding the cache lock.
    ///
    /// # Errors
    /// Propagates read and conditional replacement failures.
    pub fn expire(self, deadline: &OperationDeadline) -> MidgeResult<()> {
        let io = self.store.io(deadline).control;
        let (actual, version) = self.store.load(&io)?;
        if !actual.same_selection(&self.initial) {
            return Ok(());
        }
        expire_control(&io, &actual, version)
    }
}

fn expire_control(
    io: &BlockingCloud<'_>,
    control: &Control,
    version: ObjectMetadata,
) -> MidgeResult<()> {
    let expired = Control {
        expires: 1,
        recovering_cache: control.recovering_cache,
        ..control.successor()?
    };
    io.put_with_precondition(
        CONTROL,
        wire::encode(MAGIC, &expired)?,
        &StoragePrecondition::IfMatch(version),
    )
}

/// The provider did not answer. Damage, conflicts and lost authority are
/// answers, and a local disk error has an operating system code.
fn is_temporary(error: &MidgeError) -> bool {
    match error {
        MidgeError::Timeout(_) | MidgeError::OutcomeUnknown(_) | MidgeError::Internal(_) => true,
        MidgeError::Io(error) => error.raw_os_error().is_none(),
        _ => false,
    }
}

/// An untimed open may make many successful requests, but one persistent
/// provider error must not trap it in an unbounded retry loop.
fn pause(deadline: &OperationDeadline, failures: &mut u32) -> bool {
    if !deadline.is_bounded()
        && *failures >= cntryl_midge_storage::cloud::CloudRetryPolicy::default().max_retries
    {
        return false;
    }
    *failures = failures.saturating_add(1);
    let delay = WalUploadRetryPolicy::default().delay_after(*failures);
    if deadline.remaining() <= delay {
        return false;
    }
    std::thread::sleep(delay);
    true
}

/// Repeat a read until the provider answers or the retry budget is spent.
///
/// # Errors
/// Wrong or damaged contents are an answer, so they are returned at once. So
/// is lost authority. Without a deadline, the ordinary cloud retry limit applies.
pub fn until_answered<T>(
    deadline: &OperationDeadline,
    mut read: impl FnMut() -> MidgeResult<T>,
) -> MidgeResult<T> {
    let mut failures = 0;
    loop {
        match read() {
            Err(error) if is_temporary(&error) && pause(deadline, &mut failures) => {}
            answer => return answer,
        }
    }
}

impl ControlStore {
    /// # Errors
    /// Rejects empty identities and unusable lease intervals.
    pub fn new(
        cloud: Arc<CloudStorage>,
        database: Identity,
        clock: Arc<dyn Clock>,
        ttl: Duration,
        skew: Duration,
    ) -> MidgeResult<Self> {
        Self::with_stores(
            RemoteStores::new(cloud.clone(), cloud.clone(), cloud),
            database,
            clock,
            ttl,
            skew,
        )
    }

    /// # Errors
    /// Rejects empty identities and unusable lease intervals.
    pub fn with_stores(
        stores: RemoteStores,
        database: Identity,
        clock: Arc<dyn Clock>,
        ttl: Duration,
        skew: Duration,
    ) -> MidgeResult<Self> {
        let millis =
            |d: Duration| u64::try_from(d.as_millis()).map_err(|_| invalid("lease duration"));
        let ttl = millis(ttl)?;
        let skew = millis(skew)?;
        if database == [0; 16] || ttl <= skew {
            return Err(MidgeError::InvalidArgument(
                "invalid control identity or lease interval".into(),
            ));
        }
        Ok(Self {
            stores,
            edit_memory: ResourceBudget::new(super::CONTROL_LIMIT),
            database,
            clock: Arc::new(ObservedClock::new(clock)),
            ttl,
            skew,
            acquisition: None,
        })
    }

    /// Report an unresolved lease write to a caller that stops waiting.
    #[must_use]
    pub fn with_acquisition_scope(mut self, scope: Option<&DeadlineScope>) -> Self {
        self.acquisition = scope.cloned();
        self
    }

    /// Share the caller's pool across catalog edits, including staging and
    /// verification of the immutable metadata objects.
    #[must_use]
    pub fn with_catalog_budget(mut self, memory: &ResourceBudget) -> Self {
        self.edit_memory = memory.child(super::CONTROL_LIMIT.min(memory.limit()));
        self
    }

    fn expiration(&self) -> MidgeResult<u64> {
        self.clock
            .now_millis()
            .checked_add(self.ttl)
            .ok_or_else(|| invalid("lease timestamp overflow"))
    }

    fn load(&self, io: &BlockingCloud<'_>) -> MidgeResult<(Control, ObjectMetadata)> {
        self.load_optional(io)?
            .ok_or_else(|| invalid("missing control"))
    }

    fn load_optional(
        &self,
        io: &BlockingCloud<'_>,
    ) -> MidgeResult<Option<(Control, ObjectMetadata)>> {
        let Some(version) = io.range_identity(CONTROL)? else {
            return Ok(None);
        };
        if version.size == 0 || version.size > MAX_ROOT_BYTES as u64 {
            return Err(invalid("control extent"));
        }
        let bytes = io
            .get_identity_range(CONTROL, version.clone())?
            .ok_or_else(|| invalid("control disappeared"))?;
        let control: Control = wire::decode(MAGIC, &bytes)?;
        if control.database != self.database
            || control.namespace == [0; 16]
            || control.epoch == 0
            || control.revision == 0
            || control.attempt == [0; 16]
            || (control.expires == 0) != (control.owner == [0; 16])
            || control.recovering_cache.is_some_and(|root| {
                root == [0; 32]
                    || control.expires == 0
                    || control.handoff.is_some()
                    || control.epoch < 2
            })
            || control.handoff.is_some_and(|target| {
                control.expires == 0 || target == [0; 16] || target == control.owner
            })
        {
            return Err(invalid("control identity or epoch"));
        }
        Ok(Some((control, version)))
    }

    fn recover(
        &self,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(Control, ObjectMetadata, Snapshot)> {
        self.read_selection(Purpose::Shared, deadline)
    }

    fn read_selection(
        &self,
        purpose: Purpose,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(Control, ObjectMetadata, Snapshot)> {
        self.read_bounded(
            purpose,
            deadline,
            crate::wal::frame::WAL_MAX_RECORD_LEN,
            None,
        )
    }

    fn read_bounded(
        &self,
        purpose: Purpose,
        deadline: &OperationDeadline,
        max_frame_bytes: usize,
        window: Option<&WalReadWindow>,
    ) -> MidgeResult<(Control, ObjectMetadata, Snapshot)> {
        self.read_for_replay(
            purpose,
            deadline,
            StreamingReplayLimits {
                max_frame_bytes,
                ..StreamingReplayLimits::local()
            },
            window,
        )
    }

    fn read_for_replay(
        &self,
        purpose: Purpose,
        deadline: &OperationDeadline,
        limits: StreamingReplayLimits,
        window: Option<&WalReadWindow>,
    ) -> MidgeResult<(Control, ObjectMetadata, Snapshot)> {
        self.while_selected(deadline, || {
            self.read_once(purpose, deadline, limits, window)
        })
    }

    /// The live writer can delete an object right after it selects another
    /// root. Damage counts only if the same selection shows it twice.
    fn while_selected<T>(
        &self,
        deadline: &OperationDeadline,
        mut read: impl FnMut() -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        let mut failed = None;
        loop {
            match read() {
                Err(error @ (MidgeError::Corruption(_) | MidgeError::WriteConflict(_)))
                    if !deadline.is_expired() =>
                {
                    let Ok((control, _)) = self.load(&self.io(deadline).control) else {
                        return Err(error);
                    };
                    if failed.replace(control.selected.clone()) == Some(control.selected) {
                        return Err(error);
                    }
                }
                answer => return answer,
            }
        }
    }

    fn read_once(
        &self,
        purpose: Purpose,
        deadline: &OperationDeadline,
        limits: StreamingReplayLimits,
        window: Option<&WalReadWindow>,
    ) -> MidgeResult<(Control, ObjectMetadata, Snapshot)> {
        let (control, version, root, catalog) = self.read_catalog(purpose, deadline)?;
        let snapshot = self.verify_replay(root, catalog, deadline, limits, window)?;
        Ok((control, version, snapshot))
    }

    fn verify_replay(
        &self,
        root: Root,
        catalog: Catalog,
        deadline: &OperationDeadline,
        limits: StreamingReplayLimits,
        window: Option<&WalReadWindow>,
    ) -> MidgeResult<Snapshot> {
        let io = self.io(deadline);
        // A pending flush can cover rows that would otherwise need replay.
        // Check those rows only after reconciling the selected intents.
        let preflight =
            catalog.pending_count() == 0 && limits.max_memtable_encoded_bytes != usize::MAX;
        let mut bounds = TransactionBounds::default();
        let tip = history::verify_bounded(
            &io.wal,
            &root,
            &catalog,
            limits.max_frame_bytes,
            window,
            |txn, row, age| {
                if preflight && age.is_some() {
                    bounds.admit(txn, row, limits)?;
                }
                Ok(())
            },
        )?;
        Ok(Snapshot { root, catalog, tip })
    }

    // Probe selection metadata before touching a new private cache. WAL
    // replay must still use the caller's configured decoder allowance.
    fn read_catalog(
        &self,
        purpose: Purpose,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(Control, ObjectMetadata, Root, Catalog)> {
        let io = self.io(deadline);
        let (control, version) = self.load(&io.control)?;
        self.check_namespaces(purpose, control.namespace, deadline)?;
        let root = control.selected.read(&io.control, self.database)?;
        if root.epoch > control.epoch
            || (control.recovering_cache.is_some() && root.epoch != control.epoch)
            || (root.epoch == control.epoch && control.expires != 0 && root.owner != control.owner)
        {
            return Err(invalid("root writer exceeds selected ownership"));
        }
        let catalog = Catalog::read_cloud(&io.control, &io.sst, &root)?;
        Ok((control, version, root, catalog))
    }

    /// # Errors
    /// Refuses missing, mismatched or unverified control and root versions.
    pub fn read(&self, deadline: &OperationDeadline) -> MidgeResult<Root> {
        self.recover(deadline).map(|(_, _, snapshot)| snapshot.root)
    }

    pub(super) fn recover_shared_memtables(
        &self,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<super::RecoveredWal> {
        let (_, _, snapshot) = self.recover(deadline)?;
        snapshot.materialize(&self.io(deadline).wal, memory, None)
    }

    /// Submit one control change and read back its outcome.
    fn compare(
        &self,
        purpose: Purpose,
        proposed: &Control,
        condition: &StoragePrecondition,
        deadline: &OperationDeadline,
    ) -> MidgeResult<ObjectMetadata> {
        self.submit(purpose, proposed, condition, deadline, |_| false)
    }

    /// While `again` allows, repeat a change whose predecessor is still
    /// visible. The change names a unique attempt and the exact version it
    /// replaces, so it applies only once even when a delayed copy lands first.
    fn submit(
        &self,
        purpose: Purpose,
        proposed: &Control,
        condition: &StoragePrecondition,
        deadline: &OperationDeadline,
        mut again: impl FnMut(&mut u32) -> bool,
    ) -> MidgeResult<ObjectMetadata> {
        until_answered(deadline, || {
            self.check_namespaces(purpose, proposed.namespace, deadline)
        })?;
        let io = self.io(deadline).control;
        let bytes = wire::encode(MAGIC, proposed)?;
        let mut failures = 0;
        loop {
            let reply = io.put_with_precondition(CONTROL, bytes.clone(), condition);
            cntryl_midge_core::failpoints::fail_point!("midge::selection::after_control_put");
            // A failed reply may follow an applied mutation. The predecessor
            // still being visible does not exclude a delayed request.
            let unchanged = match until_answered(deadline, || self.load_optional(&io)) {
                Ok(Some((actual, version))) if actual == *proposed => return Ok(version),
                // Only a definitive conditional rejection and a proven newer
                // epoch establish loss of authority. A timeout remains unknown.
                Ok(Some((actual, _)))
                    if actual.epoch > proposed.epoch
                        && matches!(reply, Err(MidgeError::WriteConflict(_))) =>
                {
                    return Err(MidgeError::Fenced("cloud writer was replaced".into()))
                }
                Ok(Some((_, version))) => {
                    matches!(condition, StoragePrecondition::IfMatch(old) if *old == version)
                }
                Ok(None) => *condition == StoragePrecondition::IfAbsent,
                Err(_) => false,
            };
            if !unchanged || !again(&mut failures) {
                return Err(MidgeError::OutcomeUnknown(format!(
                    "cannot confirm control revision {} after conditional publication: {reply:?}",
                    proposed.revision
                )));
            }
        }
    }

    /// Create a fresh shared control in a dedicated namespace.
    ///
    /// # Errors
    /// Refuses existing history, invalid initial roots or ambiguous writes.
    pub fn initialize(
        &self,
        attempt: Identity,
        mut genesis: Genesis,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Writer> {
        if genesis.database != self.database
            || genesis.epoch == 0
            || genesis.owner == [0; 16]
            || genesis.publication == [0; 16]
        {
            return Err(invalid("initial shared root"));
        }
        // Reject a bad request before touching the provider.
        genesis.prepare()?;
        // Once creation can leave a namespace marker, only this attempt
        // can complete it. Give its reconciled writes an I/O budget even
        // when the caller has no aggregate deadline for open and recovery.
        let creation_deadline = if deadline.is_bounded() {
            *deadline
        } else {
            OperationDeadline::from_budget(self.stores.control.callback_timeout())
        };
        let deadline = &creation_deadline;
        self.claim_namespaces(Purpose::Shared, attempt, deadline)?;
        let io = self.io(deadline).control;
        let (root, catalog, selected) = until_answered(deadline, || {
            let (mut root, catalog, bodies) = genesis.prepare()?;
            // An unanswered upload may still land, so a retry needs new names.
            genesis.publication = *uuid::Uuid::new_v4().as_bytes();
            bodies.stage_cloud(&io, &mut root, &catalog)?;
            let selected = Selected::stage(&io, &root)?;
            Ok((root, catalog, selected))
        })?;
        let control = Control {
            database: self.database,
            namespace: attempt,
            revision: 1,
            attempt: *uuid::Uuid::new_v4().as_bytes(),
            epoch: root.epoch,
            owner: root.owner,
            handoff: None,
            recovering_cache: None,
            expires: self.expiration()?,
            selected,
        };
        self.install_new(
            control,
            Snapshot {
                root,
                catalog,
                tip: None,
            },
            &StoragePrecondition::IfAbsent,
            deadline,
        )
    }

    /// # Errors
    /// Refuses live ownership, history damage, revision races and epoch overflow.
    pub fn acquire(&self, owner: Identity, deadline: &OperationDeadline) -> MidgeResult<Writer> {
        let (old, version, snapshot) = self.recover(deadline)?;
        if owner == [0; 16] {
            return Err(invalid("empty writer identity"));
        }
        if old.expires != 0 && self.clock.now_millis() <= old.expires.saturating_add(self.skew) {
            return Err(MidgeError::LeaseHeld("control lease is still live".into()));
        }
        self.claim(owner, &old, version, snapshot, deadline)
    }

    fn claim(
        &self,
        owner: Identity,
        old: &Control,
        version: ObjectMetadata,
        snapshot: Snapshot,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Writer> {
        let control = Control {
            owner,
            handoff: None,
            expires: self.expiration()?,
            epoch: old
                .epoch
                .checked_add(1)
                .ok_or(MidgeError::LeaseEpochExhausted)?,
            ..old.successor()?
        };
        self.install(
            control,
            snapshot,
            &StoragePrecondition::IfMatch(version),
            deadline,
        )
    }

    /// Acquire a grant that no other process waits for.
    fn install_new(
        &self,
        proposal: Control,
        snapshot: Snapshot,
        condition: &StoragePrecondition,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Writer> {
        if let Some(scope) = &self.acquisition {
            scope.begin_ambiguous_mutation("cloud lease acquisition")?;
        }
        let proposed = proposal.clone();
        let result = self.install(proposal, snapshot, condition, deadline);
        if matches!(result, Err(MidgeError::OutcomeUnknown(_))) {
            self.abandon(&proposed);
        } else if let Some(scope) = &self.acquisition {
            scope.resolve_ambiguous_mutation();
        }
        result
    }

    /// Expire a grant whose reply was lost, so a retry need not wait for it.
    /// Only a readback of this exact attempt permits the change. The record
    /// otherwise looks like a crashed owner and keeps its recovery evidence.
    fn abandon(&self, proposed: &Control) {
        let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
        if let Err(error) = self.expire_attempt(proposed, &deadline) {
            tracing::warn!(%error, "uncertain cloud lease stays until it expires");
        }
    }

    fn expire_attempt(&self, proposed: &Control, deadline: &OperationDeadline) -> MidgeResult<()> {
        let io = self.io(deadline).control;
        let (actual, version) = self.load(&io)?;
        if actual != *proposed {
            return Ok(());
        }
        expire_control(&io, &actual, version)
    }

    fn install(
        &self,
        current: Control,
        snapshot: Snapshot,
        condition: &StoragePrecondition,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Writer> {
        let valid_until = self.valid_until(current.expires)?;
        // No later open may finish a creation, so its creator has to.
        let creating = *condition == StoragePrecondition::IfAbsent;
        let version = self.submit(Purpose::Shared, &current, condition, deadline, |failures| {
            creating && pause(deadline, failures)
        })?;
        let takeover = current.epoch != snapshot.root.epoch;
        let mut catalog = snapshot.catalog;
        catalog.adopt_tables(&self.stores.sst);
        let writer = Writer {
            store: self.clone(),
            retirement: retirement::Retirement::new(&self.edit_memory),
            owned_catalog: None,
            history_head: None,
            recovered_intents: 0,
            current,
            version,
            tip: snapshot.tip,
            cache: None,
            read_cache: None,
            read_observer: None,
            loss_hook: None,
            reads_edits: false,
            edit_receipt: None,
            loss: None,
            cache_generation: 0,
            inspections: Arc::new(()),
            sequence_floor: if takeover {
                snapshot.root.sequence_limit
            } else {
                0
            },
            segment_floor: if takeover {
                snapshot.root.segment_limit
            } else {
                0
            },
            selected: snapshot.root,
            catalog: Arc::new(catalog),
            valid_until,
            fenced: false,
        };
        writer.check()?;
        Ok(writer)
    }

    fn valid_until(&self, expires: u64) -> MidgeResult<Instant> {
        let left = expires.saturating_sub(self.clock.now_millis());
        Instant::now()
            .checked_add(Duration::from_millis(left))
            .ok_or_else(|| invalid("invalid control expiry"))
    }
}

impl Writer {
    /// Pending edits reconciled by this writer's successful takeover CAS.
    #[must_use]
    pub fn recovered_intents(&self) -> usize {
        self.recovered_intents
    }

    fn check_staging(&self, deadline: &OperationDeadline) -> MidgeResult<()> {
        self.check()?;
        self.store
            .check_namespaces(Purpose::Shared, self.current.namespace, deadline)
    }

    #[must_use]
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    fn edit_catalog<T>(
        &mut self,
        publication: Identity,
        deadline: &OperationDeadline,
        edit: impl FnOnce(&mut Catalog) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        self.publish_catalog(publication, deadline, WalRetirement::Keep, edit)
    }

    fn publish_catalog<T>(
        &mut self,
        publication: Identity,
        deadline: &OperationDeadline,
        retirement: WalRetirement<'_>,
        edit: impl FnOnce(&mut Catalog) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        let mut candidate = self.proposal(publication)?;
        let prunable = self.retirement.prunable(&self.catalog);
        let (mut catalog, value, _staging) =
            self.catalog
                .edit(&self.selected, &self.store.edit_memory, |catalog| {
                    catalog.prune_retired(&prunable);
                    edit(catalog)
                })?;
        let store = self.store.clone();
        let io = store.io(deadline);
        // This thread also renews the lease, so its provider work must not grow
        // with the inventory. A table the current catalog selects was checked
        // when it entered, and its recorded generation is immutable.
        let selected: std::collections::HashMap<_, _> = self
            .catalog
            .selected_tables()
            .map(|table| (table.id().table, table))
            .collect();
        super::table::VerifiedTable::check_inventory(
            &io.sst,
            catalog
                .selected_tables()
                .filter(|table| selected.get(&table.id().table) != Some(table)),
        )?;
        self.check_staging(deadline)?;
        let versions = catalog.stage_cloud_edit(&io.control, &self.catalog, &mut candidate)?;
        let retired = match retirement {
            _ if candidate.wal.is_none() => None,
            WalRetirement::Keep => None,
            WalRetirement::Scan => {
                self.stage_wal_retirement(&mut candidate, &catalog, deadline, None)?
            }
            WalRetirement::Checked(checked) => {
                self.stage_wal_retirement(&mut candidate, &catalog, deadline, Some(checked))?
            }
        };
        history::check_extent(&io.wal, &candidate)?;
        // The last point where a shortage of memory changes nothing.
        let receipt = self
            .reads_edits
            .then(|| self.reserve_receipt(&candidate, &catalog))
            .transpose()?;
        cntryl_midge_core::failpoints::fail_point!(
            "midge::cloud::after_metadata_chain_upload_before_pointer_cas"
        );
        let previous_generation = self.selected.generation;
        let previous = [
            self.selected.manifest.clone(),
            self.selected.intents.clone(),
        ];
        self.publish_verified(candidate, deadline)?;
        self.edit_receipt = receipt;
        self.defer_owned_catalog(previous_generation, previous, versions);
        if let Some(wal) = retired {
            self.retirement.defer_wal(previous_generation, wal);
        }
        self.retirement
            .defer_tables(previous_generation, &mut catalog, &self.store.stores.sst);
        self.catalog = Arc::new(catalog);
        Ok(value)
    }

    /// # Errors
    /// Withholds the new family ID until the catalog is selected remotely.
    pub fn create_family(
        &mut self,
        name: &str,
        publication: Identity,
        deadline: &OperationDeadline,
    ) -> MidgeResult<u32> {
        let _name = self
            .store
            .edit_memory
            .reserve(name.len(), "FORMAT 12 family name")?;
        self.edit_families(publication, deadline, false, |catalog| catalog.create(name))
    }

    /// # Errors
    /// Refuses an unknown family, unpublished private writes or an unconfirmed retirement.
    pub fn drop_family(
        &mut self,
        id: u32,
        publication: Identity,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        self.check()?;
        let cache = self.cache.clone();
        let _pin = cache
            .as_ref()
            .map(|cache| self.pin_private_family(cache, id, u64::MAX, deadline, |_, _| Ok(())))
            .transpose()?;
        self.edit_families(publication, deadline, true, |catalog| {
            catalog.drop_family(id)
        })
    }

    /// Extend the shared reservation before allocating any ID in the new range.
    /// No WAL or metadata membership changes in this publication.
    ///
    /// # Errors
    /// Refuses empty, overflowing, stale and unconfirmed reservations.
    pub fn reserve(
        &mut self,
        publication: Identity,
        sequences: u64,
        segments: u64,
        deadline: &OperationDeadline,
    ) -> MidgeResult<super::Reservation> {
        let mut candidate = self.proposal(publication)?;
        let grant = candidate.extend(sequences, segments)?;
        self.publish(candidate, deadline)?;
        Ok(grant)
    }

    /// Start from the exact selected history, including after a takeover.
    ///
    /// # Errors
    /// Refuses expired ownership, exhausted generations and reused publication IDs.
    pub fn proposal(&self, publication: Identity) -> MidgeResult<Root> {
        self.check()?;
        let root = Root {
            publication,
            epoch: self.current.epoch,
            owner: self.current.owner,
            generation: self
                .selected
                .generation
                .checked_add(1)
                .ok_or_else(|| invalid("selection generation exhausted"))?,
            predecessor: self.current.selected.digest,
            ..self.selected.clone()
        };
        root.validate_after(&self.selected)?;
        Ok(root)
    }

    fn check(&self) -> MidgeResult<()> {
        if self.fenced
            || self.store.clock.now_millis() >= self.current.expires
            || Instant::now() >= self.valid_until
        {
            return Err(MidgeError::Fenced(
                "cloud writer expired or unresolved".into(),
            ));
        }
        if let Some(cache) = &self.cache {
            cache.check()?;
        }
        Ok(())
    }

    fn apply(&mut self, candidate: Control, deadline: &OperationDeadline) -> MidgeResult<()> {
        self.check()?;
        if candidate.expires == 0 || candidate.handoff.is_some() {
            if let Some(cache) = &self.cache {
                cache.require_drained(self.tip)?;
            }
        }
        self.fenced = true;
        let condition = StoragePrecondition::IfMatch(self.version.clone());
        // Nothing can be confirmed for this owner after its grant ends.
        let left = self.valid_until.saturating_duration_since(Instant::now());
        let deadline = deadline.earlier(OperationDeadline::from_budget(left));
        let version = self
            .store
            .submit(
                Purpose::Shared,
                &candidate,
                &condition,
                &deadline,
                |failures| pause(&deadline, failures),
            )
            .inspect_err(|error| {
                self.loss = Some(format!("control replacement failed: {error}"));
                if let Some(cache) = &self.cache {
                    cache.fence();
                }
            })?;
        if candidate.expires == 0 || candidate.handoff.is_some() {
            if let Some(cache) = &self.cache {
                cache.fence();
            }
        }
        if candidate.expires == 0 {
            return Ok(());
        }
        if self.store.clock.now_millis() >= self.current.expires
            || Instant::now() >= self.valid_until
        {
            return Err(MidgeError::OutcomeUnknown(
                "writer expired during control replacement".into(),
            ));
        }
        if candidate.expires > self.current.expires {
            self.valid_until = self.store.valid_until(candidate.expires)?;
            if let Some(cache) = &self.cache {
                cache.renew(candidate.expires, self.valid_until)?;
            }
        }
        self.current = candidate;
        self.version = version;
        self.fenced = false;
        Ok(())
    }

    /// # Errors
    /// A stale or unresolved renewal fences this handle.
    pub fn renew(&mut self, deadline: &OperationDeadline) -> MidgeResult<()> {
        self.apply(
            Control {
                expires: self.store.expiration()?,
                ..self.current.successor()?
            },
            deadline,
        )
    }

    /// # Errors
    /// Release preserves the selected root even if ownership is uncertain.
    pub fn release(mut self, deadline: &OperationDeadline) -> MidgeResult<()> {
        self.apply(
            Control {
                expires: 0,
                owner: [0; 16],
                ..self.current.successor()?
            },
            deadline,
        )
    }

    /// Expire an unadmitted writer and retain the private recovery evidence.
    ///
    /// # Errors
    /// Propagates read and conditional replacement failures. Only this exact
    /// grant can be changed.
    pub fn abandon_before_admission(self, deadline: &OperationDeadline) -> MidgeResult<()> {
        if let Some(cache) = &self.cache {
            cache.fence();
        }
        self.store.expire_attempt(&self.current, deadline)
    }

    /// Retain conditional cleanup across transfer to the startup coordinator.
    pub fn unadmitted_grant(&self) -> UnadmittedGrant {
        UnadmittedGrant {
            store: self.store.clone(),
            initial: self.current.clone(),
        }
    }

    /// # Errors
    /// Rejects stale edits and fences unresolved selections. Changes to
    /// membership require the corresponding verified publication operation.
    pub fn publish(&mut self, root: Root, deadline: &OperationDeadline) -> MidgeResult<()> {
        if root.manifest != self.selected.manifest
            || root.intents != self.selected.intents
            || root.wal != self.selected.wal
            || root.retired != self.selected.retired
        {
            return Err(invalid("unverified shared history change"));
        }
        self.check_staging(deadline)?;
        self.publish_verified(root, deadline)
    }

    fn publish_verified(&mut self, root: Root, deadline: &OperationDeadline) -> MidgeResult<()> {
        self.check()?;
        root.validate_after(&self.selected)?;
        if root.owner != self.current.owner || root.epoch != self.current.epoch {
            return Err(MidgeError::Fenced("wrong cloud writer".into()));
        }
        // Only the predecessor and its WAL tip are already confirmed. Keep
        // the old private ROOT recoverable even if the next CAS is uncertain.
        self.checkpoint_cache(deadline)?;
        let selected = Selected::stage(&self.store.io(deadline).control, &root)
            .map_err(super::objects::unselected_error)?;
        let replaced = self.current.selected.clone();
        self.apply(
            Control {
                selected,
                ..self.current.successor()?
            },
            deadline,
        )?;
        let previous = std::mem::replace(&mut self.selected, root).generation;
        self.retirement.defer_root(previous, replaced);
        Ok(())
    }
}
