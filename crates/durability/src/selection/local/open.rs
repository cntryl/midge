//! Local startup claims exactly one verified history. An old or damaged
//! database must fail before the lease store creates any lock files.
use super::{
    invalid, journal::SEGMENTS, read, Fs, FsLeaderStore, Genesis, Identity, Journal, LocalClaim,
    LocalReplay, MidgeError, MidgeResult, Namespace, Restart, Selector,
};
use crate::lease::{FileSystemLease, LeaseClock, LeaseError, LeaseGuard, PrimaryLease};
use crate::selection::{namespace::Roles, RecoveredWal};
use crate::wal::recovery::streaming::StreamingReplayLimits;
use crate::wal::sequence::RESERVATION_BLOCK;
use cntryl_midge_core::common::{resource_budget::ResourceBudget, DeadlineScope};
use cntryl_midge_core::telemetry::recovery_phase::measure;
use std::{collections::HashMap, sync::Arc, time::Duration};

fn identity() -> Identity {
    *uuid::Uuid::new_v4().as_bytes()
}

/// The lease and journal share the same filesystem, holder and epoch.
/// The engine renews the lease and holds the guard until its workers drain.
pub struct LeasedJournal {
    pub owner: Identity,
    pub journal: Journal,
    pub recovered: RecoveredWal,
    pub lease: Arc<FileSystemLease>,
    pub guard: LeaseGuard,
}

/// A journal opened while `keeper` renewed and guarded its lease.
pub struct OpenedWriter<L> {
    pub owner: Identity,
    pub journal: Journal,
    pub recovered: LocalReplay,
    pub keeper: L,
}

pub struct LeaseOptions {
    pub ttl: Duration,
    pub clock_skew_tolerance: Duration,
    pub clock: LeaseClock,
    pub storage_io_timeout: Duration,
}

/// Acquire one checked writer lease for the exact history verified at open.
/// Failed acquisition cannot reserve a segment or replace the selection.
///
/// # Errors
/// Refuses live owners, stale recovery, invalid stores and expired leases.
pub fn open_leased(
    fs: Arc<dyn Fs>,
    memory: &ResourceBudget,
    options: LeaseOptions,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<LeasedJournal> {
    let opened = open_writer(fs, memory, options, scope, None, None, |lease, guard| {
        Ok((lease, guard))
    })?;
    let (lease, guard) = opened.keeper;
    Ok(LeasedJournal {
        owner: opened.owner,
        journal: opened.journal,
        recovered: opened.recovered.into_resident()?,
        lease,
        guard,
    })
}

/// A participant may start independently or accept a directed assignment.
pub struct Deployment<'a> {
    pub generation: u64,
    pub assigned: Option<(&'a str, u64)>,
}

impl Deployment<'_> {
    fn writer(&self) -> MidgeResult<(Identity, Option<u64>)> {
        let Some((holder, epoch)) = self.assigned else {
            return Ok((identity(), None));
        };
        let (_, owner) = crate::lease::handoff::writer_identity(holder)
            .filter(|(generation, id)| {
                *generation == self.generation && *id != [0; 16] && epoch > 0
            })
            .ok_or_else(|| MidgeError::Fenced("invalid assigned journal writer".into()))?;
        Ok((owner, Some(epoch)))
    }
}

/// Acquire the journal and check a planned transfer before advancing ROOT.
/// `keep` must renew the lease from its first moment: activation reads the
/// selected history again, which can outlast one grant.
///
/// # Errors
/// Refuses a mismatched assignment or changes to the admitted history.
pub fn open_writer<L>(
    fs: Arc<dyn Fs>,
    memory: &ResourceBudget,
    options: LeaseOptions,
    scope: Option<&DeadlineScope>,
    deployment: Option<Deployment<'_>>,
    limits: Option<StreamingReplayLimits>,
    keep: impl FnOnce(Arc<FileSystemLease>, LeaseGuard) -> MidgeResult<L>,
) -> MidgeResult<OpenedWriter<L>> {
    if let Some(scope) = scope {
        scope.check("local selection admission")?;
    }
    let (owner, assigned) = match &deployment {
        Some(plan) => plan.writer()?,
        None => (identity(), None),
    };
    if assigned.is_some() && Namespace::read_local(fs.as_ref())?.is_none() {
        return Err(MidgeError::Fenced(
            "assigned database lost its namespace".into(),
        ));
    }
    let admitted = measure("wal_replay", || {
        Admission::prepare(fs.as_ref(), memory, limits)
    })?;
    let mut lease = FileSystemLease::with_root_and_timeout(
        fs.clone(),
        options.ttl,
        options.clock_skew_tolerance,
        options.clock,
        options.storage_io_timeout,
    );
    lease.configure_journal(owner, deployment.map(|plan| plan.generation), assigned)?;
    let lease = Arc::new(lease);
    let guard = measure("lease_acquisition", || {
        lease
            .clone()
            .acquire_checked(admitted.floor(), scope, || admitted.recheck(fs.as_ref()))
    })?;
    let epoch = lease.epoch();
    let keeper = keep(lease.clone(), guard)?;
    admitted.recheck(fs.as_ref())?;
    if let Some(scope) = scope {
        scope.check("local journal activation")?;
    }
    let (journal, recovered) =
        admitted.activate(fs, lease.store(), owner, epoch, memory, limits)?;
    lease.lease_validity().remaining(epoch)?;
    Ok(OpenedWriter {
        owner,
        journal,
        recovered,
        keeper,
    })
}

/// Low-level takeover for deterministic journal fixtures without a heartbeat.
///
/// # Errors
/// Refuses an invalid history, empty owner or changes during recovery.
#[cfg(any(test, feature = "internal-testing"))]
pub fn open(
    fs: Arc<dyn Fs>,
    owner: Identity,
    memory: &ResourceBudget,
    timeout: Duration,
) -> MidgeResult<(Journal, RecoveredWal)> {
    if owner == [0; 16] {
        return Err(MidgeError::InvalidArgument("empty writer identity".into()));
    }
    let lease = Arc::new(FsLeaderStore::with_timeout(
        fs.clone(),
        LeaseClock::default(),
        timeout,
    ));
    let admitted = Admission::prepare(fs.as_ref(), memory, None)?;
    let holder = hex::encode(owner);
    let granted = lease
        .acquire_leadership_after_validation_and_publish(
            &holder,
            |_| admitted.recheck(fs.as_ref()),
            |_| Ok(()),
            admitted.floor(),
        )
        .map_err(MidgeError::from)?;
    admitted
        .activate(fs, lease.clone(), owner, granted.epoch, memory, None)
        .and_then(|(journal, replay)| Ok((journal, replay.into_resident()?)))
        .inspect_err(|_| {
            let _ = lease.release_if_owner(&holder, granted.epoch);
        })
}

enum Admission {
    Create(LocalClaim),
    Resume {
        namespace: Namespace,
        recovered: Box<LocalReplay>,
        sequence_limit: u64,
        segment_limit: u64,
    },
}

impl Admission {
    fn prepare(
        fs: &dyn Fs,
        memory: &ResourceBudget,
        limits: Option<StreamingReplayLimits>,
    ) -> MidgeResult<Self> {
        let Some(namespace) = Namespace::read_local(fs)? else {
            let claim = Namespace::new(identity(), identity(), Roles::ALL)?.claim_local(fs)?;
            return Ok(Self::Create(claim));
        };
        let recovered = LocalReplay::prepare(fs, namespace.local_database()?, memory, limits)?;
        let root = recovered.root();
        Ok(Self::Resume {
            namespace,
            sequence_limit: root
                .sequence_limit
                .checked_add(RESERVATION_BLOCK)
                .ok_or_else(|| invalid("sequence reservation exhausted"))?,
            segment_limit: root
                .segment_limit
                .checked_add(SEGMENTS)
                .ok_or_else(|| invalid("segment reservation exhausted"))?,
            recovered: Box::new(recovered),
        })
    }

    fn floor(&self) -> u64 {
        match self {
            Self::Create(_) => 0,
            Self::Resume { recovered, .. } => recovered.root().epoch,
        }
    }

    fn recheck(&self, fs: &dyn Fs) -> Result<(), LeaseError> {
        let uncertain = |e: MidgeError| LeaseError::Indeterminate(e.to_string());
        let namespace = Namespace::read_local(fs).map_err(uncertain)?;
        let same = match self {
            Self::Create(claim) => namespace == Some(claim.namespace()),
            Self::Resume {
                namespace: expected,
                recovered,
                ..
            } => {
                namespace == Some(*expected)
                    && read(fs, recovered.root().database).map_err(uncertain)? == *recovered.root()
            }
        };
        if !same {
            return Err(LeaseError::AcquisitionFailed(
                "selection changed during recovery".into(),
            ));
        }
        Ok(())
    }

    fn activate(
        self,
        fs: Arc<dyn Fs>,
        lease: Arc<FsLeaderStore>,
        owner: Identity,
        epoch: u64,
        memory: &ResourceBudget,
        limits: Option<StreamingReplayLimits>,
    ) -> MidgeResult<(Journal, LocalReplay)> {
        match self {
            Self::Create(claim) => initialize(fs, lease, claim, owner, epoch, memory)
                .map(|(journal, rows)| (journal, LocalReplay::resident(rows))),
            Self::Resume {
                recovered,
                sequence_limit,
                segment_limit,
                namespace,
            } => {
                let restart = Restart {
                    owner,
                    epoch,
                    reservation: identity(),
                    publication: identity(),
                    sequence_limit,
                    segment_limit,
                };
                let selector = Selector::open(fs, lease, namespace)?;
                let journal = Journal::resume_selected(selector, restart, recovered.root())?;
                reconcile(journal, *recovered, memory, limits)
            }
        }
    }
}

fn reconcile(
    mut journal: Journal,
    recovered: LocalReplay,
    memory: &ResourceBudget,
    limits: Option<StreamingReplayLimits>,
) -> MidgeResult<(Journal, LocalReplay)> {
    journal.edit_memory = memory.child(crate::selection::CONTROL_LIMIT);
    if journal.catalog.pending_count() == 0 {
        return Ok((journal, recovered));
    }

    // A selected prepare has already verified its immutable outputs. A
    // flush may be the only copy of unlogged rows. Finish each edit under
    // the new lease, retaining inputs and the remaining intents on failure.
    drop(recovered);
    while let Some(intent) = journal.catalog.next_pending() {
        journal.commit_intent(intent, identity())?;
        journal.recovered_intents += 1;
    }

    // The old memtables can include rows covered by the new frontiers.
    // Rebuild only the remaining suffix under the same recovery budget.
    let selected = &journal.selector.selected;
    let recovered = LocalReplay::prepare(
        journal.selector.fs.as_ref(),
        selected.database,
        memory,
        limits,
    )?;
    if recovered.root() != selected {
        return Err(MidgeError::Fenced(
            "selection changed during intent recovery".into(),
        ));
    }
    Ok((journal, recovered))
}

fn initialize(
    fs: Arc<dyn Fs>,
    lease: Arc<FsLeaderStore>,
    claim: LocalClaim,
    owner: Identity,
    epoch: u64,
    memory: &ResourceBudget,
) -> MidgeResult<(Journal, RecoveredWal)> {
    let genesis = Genesis {
        database: claim.namespace().local_database()?,
        owner,
        epoch,
        publication: identity(),
        sequence_limit: RESERVATION_BLOCK,
        segment_limit: SEGMENTS,
    };
    let mut journal = Journal::initialize(fs, lease, claim, genesis)?;
    journal.edit_memory = memory.child(crate::selection::CONTROL_LIMIT);
    let recovered = RecoveredWal {
        root: journal.selector.selected.clone(),
        stats: crate::wal::recovery::RecoveryStats::default(),
        memtables: HashMap::new(),
        sealed_segments: HashMap::new(),
        through: 0,
    };
    Ok((journal, recovered))
}
