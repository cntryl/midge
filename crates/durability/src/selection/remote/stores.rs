//! Physical cloud stores for one selected database.
use super::{
    invalid, until_answered, unversioned, Arc, BlockingCloud, CloudStorage, ControlStore, Identity,
    MidgeResult, Namespace, OperationDeadline, Roles,
};
use crate::selection::table::VerifiedTable;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::io::Fs;

#[derive(Clone, Copy)]
pub(super) enum Purpose {
    Shared,
    Backup,
}

/// Cloned handles identify roles that share one physical prefix.
#[derive(Clone)]
pub struct RemoteStores {
    pub(super) control: Arc<CloudStorage>,
    pub(super) wal: Arc<CloudStorage>,
    pub(super) sst: Arc<CloudStorage>,
    unchecked: Arc<Unchecked>,
}

impl RemoteStores {
    /// Supply clones of the same handle for roles on the same prefix.
    #[must_use]
    pub fn new(control: Arc<CloudStorage>, wal: Arc<CloudStorage>, sst: Arc<CloudStorage>) -> Self {
        Self {
            control,
            wal,
            sst,
            unchecked: Arc::default(),
        }
    }

    pub(super) fn same_handles(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.control, &other.control)
            && Arc::ptr_eq(&self.wal, &other.wal)
            && Arc::ptr_eq(&self.sst, &other.sst)
    }

    pub(super) fn check_prefix(
        &self,
        target: &CloudStorage,
        database: Identity,
        attempt: Identity,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        let (_, roles) = self
            .prefixes(Purpose::Shared)
            .find(|(cloud, _)| std::ptr::eq(*cloud, target))
            .ok_or_else(|| invalid("unknown storage role"))?;
        check_claim(target, Namespace::new(database, attempt, roles)?, deadline)
    }

    fn prefixes(&self, purpose: Purpose) -> impl Iterator<Item = (&CloudStorage, Roles)> {
        let handles = [
            (&self.control, Roles::CONTROL),
            (&self.wal, Roles::WAL),
            (&self.sst, Roles::SST),
        ];
        handles
            .into_iter()
            .enumerate()
            .filter_map(move |(i, (store, role))| {
                if handles[..i]
                    .iter()
                    .any(|(seen, _)| Arc::ptr_eq(store, seen))
                {
                    return None;
                }
                let roles = handles[i + 1..]
                    .iter()
                    .filter(|(other, _)| Arc::ptr_eq(store, other))
                    .fold(role, |roles, (_, extra)| roles | *extra);
                let claim = match purpose {
                    Purpose::Shared => roles,
                    Purpose::Backup if roles == Roles::ALL => Roles::BACKUP,
                    Purpose::Backup => Roles::BACKUP | roles,
                };
                Some((store.as_ref(), claim))
            })
    }
}

pub(super) struct StoreIo<'a> {
    pub(super) control: BlockingCloud<'a>,
    pub(super) wal: BlockingCloud<'a>,
    pub(super) sst: BlockingCloud<'a>,
}

impl StoreIo<'_> {
    pub(super) fn with_reservation(self, charge: Arc<ResourceReservation>) -> Self {
        Self {
            control: self.control.with_reservation(charge.clone()),
            wal: self.wal.with_reservation(charge.clone()),
            sst: self.sst.with_reservation(charge),
        }
    }
}

impl ControlStore {
    /// Resolve an existing database from its control prefix without creating a
    /// cache or taking a grant. Only an entirely vacant topology returns None.
    ///
    /// # Errors
    /// Refuses conflicting claims, unselected residue and unreadable controls.
    pub fn probe(
        stores: RemoteStores,
        clock: Arc<dyn super::Clock>,
        ttl: super::Duration,
        skew: super::Duration,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Option<Self>> {
        let Some(claim) = Namespace::read_cloud(&stores.control, "", deadline)? else {
            for (cloud, _) in stores.prefixes(Purpose::Shared) {
                Namespace::require_empty_cloud(cloud, deadline)?;
            }
            return Ok(None);
        };
        let store = Self::with_stores(stores, claim.database(), clock, ttl, skew)?;
        store.while_selected(deadline, || store.read_catalog(Purpose::Shared, deadline))?;
        Ok(Some(store))
    }

    pub(super) fn io<'a>(&'a self, deadline: &'a OperationDeadline) -> StoreIo<'a> {
        StoreIo {
            control: BlockingCloud::new(&self.stores.control, deadline),
            wal: BlockingCloud::new(&self.stores.wal, deadline),
            sst: BlockingCloud::new(&self.stores.sst, deadline),
        }
    }

    /// # Errors
    /// Refuses occupied prefixes and table storage without object versions.
    pub(super) fn claim_namespaces(
        &self,
        purpose: Purpose,
        attempt: Identity,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        self.create_namespaces(purpose, attempt, deadline)?;
        if until_answered(deadline, || {
            Namespace::is_versioned(&self.stores.sst, deadline)
        })? {
            return Ok(());
        }
        // Nothing else exists yet. Leave the prefixes vacant for a retry.
        for (cloud, roles) in self.stores.prefixes(purpose) {
            Namespace::new(self.database, attempt, roles)?.withdraw_cloud(cloud, deadline)?;
        }
        Err(unversioned())
    }

    fn create_namespaces(
        &self,
        purpose: Purpose,
        attempt: Identity,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        // A known conflict on any prefix must leave every prefix untouched.
        // Each conditional create still has to defend against a racing creator.
        for (cloud, roles) in self.stores.prefixes(purpose) {
            let claim = Namespace::new(self.database, attempt, roles)?;
            if roles == Roles::ALL || roles == Roles::BACKUP {
                // An answer lost to a timeout may have left our own marker.
                return until_answered(deadline, || claim.claim_cloud(cloud, "", deadline));
            }
            if until_answered(deadline, || claim.preflight_cloud(cloud, "", deadline))? {
                return Err(super::MidgeError::CompatibilityError(
                    "split storage prefix is already claimed".into(),
                ));
            }
        }
        for (cloud, roles) in self.stores.prefixes(purpose) {
            let claim = Namespace::new(self.database, attempt, roles)?;
            let mut submitted = false;
            until_answered(deadline, || {
                // Every prefix was vacant above. Only a repeated request may
                // find the marker that this attempt left.
                if std::mem::replace(&mut submitted, true) {
                    claim.claim_cloud(cloud, "", deadline)
                } else {
                    claim.create_cloud(cloud, "", deadline)
                }
            })?;
        }
        Ok(())
    }

    pub(super) fn check_namespaces(
        &self,
        purpose: Purpose,
        attempt: Identity,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        for (cloud, roles) in self.stores.prefixes(purpose) {
            let expected = Namespace::new(self.database, attempt, roles)?;
            check_claim(cloud, expected, deadline)?;
        }
        Ok(())
    }
}

fn check_claim(
    cloud: &CloudStorage,
    expected: Namespace,
    deadline: &OperationDeadline,
) -> MidgeResult<()> {
    if Namespace::read_cloud(cloud, "", deadline)? != Some(expected) {
        return Err(invalid("foreign cloud namespace"));
    }
    Ok(())
}

/// Tables that this process uploaded but could not check, with their sizes.
/// Nothing selects them and every attempt builds a table under a new name, so
/// each would stay in the bucket for good.
#[derive(Default)]
pub(super) struct Unchecked(parking_lot::Mutex<Vec<(String, u64)>>);

impl RemoteStores {
    /// Upload `table` and bind the exact generation the provider stored.
    ///
    /// # Errors
    /// Fails before the upload while an earlier table still cannot be checked:
    /// another copy would fail the same way and only leave more behind. Uploads
    /// that run at the same time can each leave one.
    pub(in crate::selection) fn upload_table(
        &self,
        table: VerifiedTable,
        local: &dyn Fs,
        deadline: &OperationDeadline,
        memory: &ResourceBudget,
    ) -> MidgeResult<VerifiedTable> {
        self.discard_unchecked(deadline)?;
        let uploaded = (table.id().remote_key(), table.length());
        table
            .upload_and_bind(local, &self.sst, deadline, memory)
            .map_err(|failure| {
                if failure.stored {
                    self.unchecked.0.lock().push(uploaded);
                }
                failure.error
            })
    }

    fn discard_unchecked(&self, deadline: &OperationDeadline) -> MidgeResult<()> {
        let io = BlockingCloud::new(&self.sst, deadline);
        let mut tables = std::mem::take(&mut *self.unchecked.0.lock());
        while let Some((key, size)) = tables.pop() {
            match io.range_identity(&key) {
                // As for any unselected table, a refused delete leaves an
                // unreachable object and must not hold up the next upload.
                Ok(Some(stored)) if stored.size == size => {
                    let _ = io.delete_matching(&key, stored);
                }
                Ok(_) => {}
                Err(error) => {
                    tables.push((key, size));
                    self.unchecked.0.lock().append(&mut tables);
                    return Err(error);
                }
            }
        }
        Ok(())
    }
}
