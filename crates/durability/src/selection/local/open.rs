//! Local startup claims exactly one verified history. An old or damaged
//! database must fail before the lease store creates any lock files.
use super::{
    invalid, read, Fs, FsLeaderStore, Genesis, Identity, Journal, LocalClaim, MidgeError,
    MidgeResult, Namespace, Restart, Selector,
};
use crate::lease::{FileSystemLease, LeaseClock, LeaseError, LeaseGuard, PrimaryLease};
use crate::selection::{namespace::Roles, RecoveredWal};
use crate::wal::sequence::RESERVATION_BLOCK;
use cntryl_midge_core::common::{resource_budget::ResourceBudget, DeadlineScope};
use std::{collections::HashMap, sync::Arc, time::Duration};

const SEGMENTS: u64 = 1024;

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
    if let Some(scope) = scope {
        scope.check("local selection admission")?;
    }
    let admitted = Admission::prepare(fs.as_ref(), memory)?;
    let owner = identity();
    let mut lease = FileSystemLease::with_root_and_timeout(
        fs.clone(),
        options.ttl,
        options.clock_skew_tolerance,
        options.clock,
        options.storage_io_timeout,
    );
    lease.configure_handoff(hex::encode(owner), None)?;
    let lease = Arc::new(lease);
    let guard = lease
        .clone()
        .acquire_checked(admitted.floor(), scope, || admitted.recheck(fs.as_ref()))?;
    if let Some(scope) = scope {
        scope.check("local journal activation")?;
    }
    let epoch = lease.epoch();
    let (journal, recovered) = admitted.activate(fs, lease.store(), owner, epoch, memory)?;
    lease.lease_validity().remaining(epoch)?;
    Ok(LeasedJournal {
        owner,
        journal,
        recovered,
        lease,
        guard,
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
    let admitted = Admission::prepare(fs.as_ref(), memory)?;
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
        .activate(fs, lease.clone(), owner, granted.epoch, memory)
        .inspect_err(|_| {
            let _ = lease.release_if_owner(&holder, granted.epoch);
        })
}

enum Admission {
    Create(LocalClaim),
    Resume {
        namespace: Namespace,
        recovered: Box<RecoveredWal>,
        sequence_limit: u64,
        segment_limit: u64,
    },
}

impl Admission {
    fn prepare(fs: &dyn Fs, memory: &ResourceBudget) -> MidgeResult<Self> {
        let Some(namespace) = Namespace::read_local(fs)? else {
            let claim = Namespace::new(identity(), identity(), Roles::ALL)?.claim_local(fs)?;
            return Ok(Self::Create(claim));
        };
        let recovered = super::recover_memtables(fs, namespace.local_database()?, memory)?;
        let root = &recovered.root;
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
            Self::Resume { recovered, .. } => recovered.root.epoch,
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
                    && read(fs, recovered.root.database).map_err(uncertain)? == recovered.root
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
    ) -> MidgeResult<(Journal, RecoveredWal)> {
        match self {
            Self::Create(claim) => initialize(fs, lease, claim, owner, epoch, memory),
            Self::Resume {
                recovered,
                sequence_limit,
                segment_limit,
                ..
            } => {
                let restart = Restart {
                    owner,
                    epoch,
                    reservation: identity(),
                    publication: identity(),
                    sequence_limit,
                    segment_limit,
                };
                let selector = Selector::open(fs, lease, recovered.root.database)?;
                let journal = Journal::resume_selected(selector, restart, &recovered.root)?;
                reconcile(journal, *recovered, memory)
            }
        }
    }
}

fn reconcile(
    mut journal: Journal,
    recovered: RecoveredWal,
    memory: &ResourceBudget,
) -> MidgeResult<(Journal, RecoveredWal)> {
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
    }

    // The old memtables can include rows covered by the new frontiers.
    // Rebuild only the remaining suffix under the same recovery budget.
    let selected = &journal.selector.selected;
    let recovered =
        super::recover_memtables(journal.selector.fs.as_ref(), selected.database, memory)?;
    if recovered.root != *selected {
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
