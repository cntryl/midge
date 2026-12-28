//! Local startup claims exactly one verified history. An old or damaged
//! database must fail before the lease store creates any lock files.
use super::{
    invalid, read, Fs, FsLeaderStore, Genesis, Identity, Journal, MidgeError, MidgeResult,
    Namespace, Restart, Selector,
};
use crate::lease::{LeaderStore, LeaseClock, LeaseError};
use crate::selection::{namespace::Roles, RecoveredWal};
use crate::wal::sequence::RESERVATION_BLOCK;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use std::{collections::HashMap, sync::Arc, time::Duration};

const SEGMENTS: u64 = 1024;

fn identity() -> Identity {
    *uuid::Uuid::new_v4().as_bytes()
}

/// Claim a new empty directory or reopen a complete local FORMAT 11 store.
/// The returned rows belong to the verified cut preceding the fresh writer's
/// reservation. The caller owns this lease until its workers have drained.
///
/// # Errors
/// Refuses incompatible namespaces, incomplete initialization, damaged
/// history, budget failures and a selection change during admission.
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
    let Some(namespace) = Namespace::read_local(fs.as_ref())? else {
        return initialize(fs, &lease, owner, memory);
    };
    let database = namespace.local_database()?;
    let recovered = super::recover_memtables(fs.as_ref(), database, memory)?;
    let root = &recovered.root;
    let sequence_limit = root
        .sequence_limit
        .checked_add(RESERVATION_BLOCK)
        .ok_or_else(|| invalid("sequence reservation exhausted"))?;
    let segment_limit = root
        .segment_limit
        .checked_add(SEGMENTS)
        .ok_or_else(|| invalid("segment reservation exhausted"))?;
    let holder = hex::encode(owner);
    let granted = lease
        .acquire_leadership_after_validation_and_publish(
            &holder,
            |_| {
                if Namespace::read_local(fs.as_ref())
                    .map_err(|e| LeaseError::Indeterminate(e.to_string()))?
                    != Some(namespace)
                    || read(fs.as_ref(), database)
                        .map_err(|e| LeaseError::Indeterminate(e.to_string()))?
                        != *root
                {
                    return Err(LeaseError::AcquisitionFailed(
                        "selection changed during recovery".into(),
                    ));
                }
                Ok(())
            },
            |_| Ok(()),
            root.epoch,
        )
        .map_err(MidgeError::from)?;
    let restart = Restart {
        owner,
        epoch: granted.epoch,
        reservation: identity(),
        publication: identity(),
        sequence_limit,
        segment_limit,
    };
    let mut journal = Selector::open(fs, lease.clone(), database)
        .and_then(|selector| Journal::resume_selected(selector, restart, root))
        .inspect_err(|_| {
            let _ = lease.release_if_owner(&holder, granted.epoch);
        })?;
    journal.edit_memory = memory.child(crate::selection::CONTROL_LIMIT);
    Ok((journal, recovered))
}

fn initialize(
    fs: Arc<dyn Fs>,
    lease: &Arc<FsLeaderStore>,
    owner: Identity,
    memory: &ResourceBudget,
) -> MidgeResult<(Journal, RecoveredWal)> {
    let database = identity();
    let claim = Namespace::new(database, identity(), Roles::ALL)?.claim_local(fs.as_ref())?;
    let holder = hex::encode(owner);
    let epoch = lease
        .acquire_leadership(&holder)
        .map_err(MidgeError::from)?
        .epoch;
    let genesis = Genesis {
        database,
        owner,
        epoch,
        publication: identity(),
        sequence_limit: RESERVATION_BLOCK,
        segment_limit: SEGMENTS,
    };
    let mut journal = Journal::initialize(fs, lease.clone(), claim, genesis).inspect_err(|_| {
        let _ = lease.release_if_owner(&holder, epoch);
    })?;
    journal.edit_memory = memory.child(crate::selection::CONTROL_LIMIT);
    let recovered = RecoveredWal {
        root: journal.selector.selected.clone(),
        stats: crate::wal::recovery::RecoveryStats::default(),
        memtables: HashMap::new(),
        through: 0,
    };
    Ok((journal, recovered))
}
