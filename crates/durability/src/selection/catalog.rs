//! Catalog snapshots are immutable. A single selector names both the
//! manifest and the pending publication set. Only a complete pair can replay.
use super::{invalid, local::new_file, Identity, Root};
use crate::metadata::{frontiers::FlushFrontiers, FamilyFrontier};
use crate::selection::{
    table::VerifiedTable, wal::Transaction, wire, Kind, Reference, MAX_CONTROL_BYTES,
};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::io::Durability;
use cntryl_midge_core::io::{Fs, FsError, FsPath, ReadFs};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

mod cloud;
mod edit;
mod publication;
#[cfg(test)]
mod tests;
const MANIFEST: [u8; 8] = *b"MDGEMF12";
const INTENTS: [u8; 8] = *b"MDGEIN12";
use super::CONTROL_LIMIT as LIMIT;

#[derive(Clone, Copy, Debug)]
pub struct Genesis {
    pub database: Identity,
    pub owner: Identity,
    pub epoch: u64,
    pub publication: Identity,
    pub sequence_limit: u64,
    pub segment_limit: u64,
}

/// # Errors
/// WAL history is addressed separately.
pub fn metadata_path(reference: &Reference) -> MidgeResult<FsPath> {
    let stream = match reference.kind {
        Kind::Manifest => "MANIFEST",
        Kind::Intents => "INTENTS",
        Kind::WalHistory => return Err(invalid("wrong metadata kind")),
    };
    Ok(FsPath::new(format!(
        "{}-{}",
        stream,
        hex::encode(reference.id)
    )))
}

#[derive(Clone, Serialize, Deserialize)]
struct Manifest {
    database: Identity,
    edit: Identity,
    next_family: u32,
    names: BTreeMap<u32, String>,
    frontiers: FlushFrontiers,
    tables: BTreeMap<Identity, Placement>,
    retired: BTreeMap<Identity, VerifiedTable>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Placement {
    level: u32,
    table: VerifiedTable,
}

#[derive(Clone, Serialize, Deserialize)]
struct Intents {
    database: Identity,
    edit: Identity,
    pending: BTreeMap<Identity, Proposal>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Proposal {
    family: u32,
    inputs: Vec<Identity>,
    level: u32,
    through: Option<u64>,
    outputs: Vec<VerifiedTable>,
}

#[derive(Clone)]
pub struct Catalog {
    live: Manifest,
    intents: Intents,
    // Set only by read() and reread(), once both references and every table have
    // been checked. Never carry a proof for an older cut into an edited
    // candidate.
    verified_local: Option<std::sync::Arc<Root>>,
}

pub(super) struct Encoded {
    manifest: Vec<u8>,
    intents: Vec<u8>,
}

impl Encoded {
    fn references(&self, id: Identity) -> (Reference, Reference) {
        (
            Reference::from_bytes(Kind::Manifest, id, &self.manifest, None),
            Reference::from_bytes(Kind::Intents, id, &self.intents, None),
        )
    }

    pub(super) fn store(&self, fs: &dyn Fs, root: &Root) -> MidgeResult<()> {
        for (reference, bytes) in [
            (&root.manifest, &self.manifest),
            (&root.intents, &self.intents),
        ] {
            let mut file = new_file(fs, &metadata_path(reference)?)?;
            if reference == &root.manifest {
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::catalog::before_manifest_write",
                    |_| Err(cntryl_midge_core::common::MidgeError::NoSpace(
                        "manifest write".into()
                    ))
                );
            } else {
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::catalog::before_intents_write",
                    |_| Err(cntryl_midge_core::common::MidgeError::NoSpace(
                        "intents write".into()
                    ))
                );
            }
            file.write_at(0, bytes::Bytes::copy_from_slice(bytes))
                .map_err(FsError::into_midge)?;
            if reference == &root.manifest {
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::catalog::before_manifest_sync",
                    |_| Err(cntryl_midge_core::common::MidgeError::NoSpace(
                        "manifest sync".into()
                    ))
                );
            } else {
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::catalog::before_intents_sync",
                    |_| Err(cntryl_midge_core::common::MidgeError::NoSpace(
                        "intents sync".into()
                    ))
                );
            }
            if reference.kind == Kind::Manifest {
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::selection::before_manifest_sync"
                );
            }
            file.sync(Durability::Durable)
                .map_err(FsError::into_midge)?;
        }
        fs.sync_dir(&FsPath::new("."), Durability::Durable)
            .map_err(FsError::into_midge)
    }
}

impl Genesis {
    pub(super) fn prepare(self) -> MidgeResult<(Root, Catalog, Encoded)> {
        let database = self.database;
        let edit = self.publication;
        let catalog = Catalog {
            verified_local: None,
            live: Manifest {
                database,
                edit,
                next_family: 1,
                names: BTreeMap::from([(0, "default".into())]),
                frontiers: FlushFrontiers::default(),
                tables: BTreeMap::new(),
                retired: BTreeMap::new(),
            },
            intents: Intents {
                database,
                edit,
                pending: BTreeMap::new(),
            },
        };
        let encoded = catalog.encode()?;
        let (manifest, intents) = encoded.references(edit);
        let root = Root {
            database,
            owner: self.owner,
            epoch: self.epoch,
            generation: 1,
            predecessor: [0; 32],
            publication: edit,
            sequence_limit: self.sequence_limit,
            segment_limit: self.segment_limit,
            manifest,
            intents,
            wal: None,
            retired: 0,
            anchor_sequence: 0,
            anchor: [0; 32],
            active: None,
            remote_ancestor: None,
        };
        Ok((root, catalog, encoded))
    }
}

fn load<T: serde::de::DeserializeOwned + Serialize>(
    fs: &dyn ReadFs,
    reference: &Reference,
    magic: [u8; 8],
) -> MidgeResult<T> {
    wire::decode_bounded(magic, &selected_bytes(fs, reference)?, LIMIT)
}

/// Read one metadata object and check its content against the selection.
fn selected_bytes(fs: &dyn ReadFs, reference: &Reference) -> MidgeResult<bytes::Bytes> {
    let path = metadata_path(reference)?;
    let file = super::local::required_file(fs, &path)?;
    if reference.length > MAX_CONTROL_BYTES
        || file.len().map_err(FsError::into_midge)? != reference.length
    {
        return Err(invalid("metadata extent"));
    }
    let bytes = file
        .read_at(0, reference.length)
        .map_err(FsError::into_midge)?;
    reference.verify(&bytes, None)?;
    Ok(bytes)
}

impl crate::selection::local::LocalSelection {
    /// Project the live family identities and all reserved IDs into the
    /// runtime's in-memory index. The reader supplies file bounds from its
    /// pinned handles. This projection is never a source for persistence.
    ///
    /// # Errors
    /// Rejects a catalog that does not belong to this selection.
    pub fn runtime_manifest(&self) -> MidgeResult<crate::metadata::Manifest> {
        let catalog = self.catalog();
        catalog.validate_root(self.root())?;
        Ok(catalog.project_families())
    }
}

impl crate::selection::remote::CloudSelection {
    /// Project the catalog captured with this exact writer selection.
    #[must_use]
    pub fn runtime_manifest(&self) -> crate::metadata::Manifest {
        self.catalog().project_families()
    }
}

impl Catalog {
    fn project_families(&self) -> crate::metadata::Manifest {
        let families = self
            .families()
            .filter(|&(id, _)| id != 0)
            .map(|(id, name)| crate::metadata::ColumnFamilyMeta {
                id,
                name: name.to_owned(),
                created_at: 0,
                deleted_at: None,
                drop_sequence: None,
                dropped_sst_names: Vec::new(),
                reclaimed: false,
            })
            .collect();
        crate::metadata::Manifest::selected_families(self.live.frontiers.clone(), families)
    }

    // Private WAL admission needs family incarnations and frontiers only.
    // The shared selection remains the sole authority for table membership.
    pub(super) fn cache_families(
        &self,
        edit: Identity,
        budget: &ResourceBudget,
    ) -> MidgeResult<(Self, ResourceReservation)> {
        let bytes = self
            .families()
            .fold(self.family_slots(), |total, (_, name)| {
                total.saturating_add(name.len())
            });
        let charge = budget.reserve(bytes, "private WAL family catalog")?;
        let catalog = Self {
            verified_local: None,
            live: Manifest {
                database: self.live.database,
                edit,
                next_family: self.live.next_family,
                names: self.live.names.clone(),
                frontiers: self.live.frontiers.clone(),
                tables: BTreeMap::new(),
                retired: BTreeMap::new(),
            },
            intents: Intents {
                database: self.live.database,
                edit,
                pending: BTreeMap::new(),
            },
        };
        Ok((catalog, charge))
    }

    fn encode(&self) -> MidgeResult<Encoded> {
        let manifest = wire::encode_bounded(MANIFEST, &self.live, LIMIT)?;
        let intents = wire::encode_bounded(INTENTS, &self.intents, LIMIT - manifest.len())?;
        Ok(Encoded { manifest, intents })
    }

    /// # Errors
    /// Rejects a missing, foreign, malformed or inconsistent selected pair.
    pub fn read(fs: &dyn ReadFs, root: &Root) -> MidgeResult<Self> {
        let mut catalog = Self::read_metadata(fs, root)?;
        catalog.check_files(fs)?;
        if root.remote_ancestor.is_none() {
            catalog.verified_local = Some(std::sync::Arc::new(root.clone()));
        }
        Ok(catalog)
    }

    /// Check the stored metadata of this writer's own catalog again. Each
    /// table was verified at open or when its edit was staged, and is
    /// immutable. Hashing them again would cost as much as the database, but
    /// a damaged predecessor must still be refused before an edit replaces it.
    ///
    /// An edit has a unique identity and one encoding. If ROOT selects the
    /// edit in memory and both objects match their digests, then decoding them
    /// could only return this catalog.
    pub(super) fn reread(&self, fs: &dyn ReadFs, root: &Root) -> MidgeResult<Self> {
        if root.remote_ancestor.is_some() || root.active.is_none() {
            return Err(invalid("remote selection supplied for a local catalog"));
        }
        root.validate()?;
        if self.live.database != root.database
            || self.live.edit != root.manifest.id
            || self.intents.edit != root.intents.id
        {
            return Err(invalid("ROOT selects another edit than the writer's"));
        }
        selected_bytes(fs, &root.manifest)?;
        selected_bytes(fs, &root.intents)?;
        let mut catalog = self.clone();
        catalog.verified_local = Some(std::sync::Arc::new(root.clone()));
        Ok(catalog)
    }

    // Inspection verifies each selected table on the exact handle used to
    // decode it. Avoid reading every table a second time just for its hash.
    pub(super) fn read_metadata(fs: &dyn ReadFs, root: &Root) -> MidgeResult<Self> {
        root.validate()?;
        if root.active.is_none() {
            return Err(invalid("remote catalog supplied for local read"));
        }
        let catalog = Self {
            verified_local: None,
            live: load(fs, &root.manifest, MANIFEST)?,
            intents: load(fs, &root.intents, INTENTS)?,
        };
        catalog.validate(root)?;
        Ok(catalog)
    }

    fn validate(&self, root: &Root) -> MidgeResult<()> {
        let live = &self.live;
        if live.database != root.database
            || self.intents.database != root.database
            || live.edit != self.intents.edit
            || live.edit != root.manifest.id
            || live.edit != root.intents.id
            || self.family_id("default") != Some(0)
        {
            return Err(invalid("unrelated manifest and intent selections"));
        }
        let mut names = BTreeSet::new();
        let mut next = 0;
        for (id, frontier) in live.frontiers.iter() {
            if id != next {
                return Err(invalid("missing family reservation"));
            }
            next = id
                .checked_add(1)
                .ok_or_else(|| invalid("family limit overflow"))?;
            match (frontier, live.names.get(&id)) {
                (FamilyFrontier::Live { through_sequence }, Some(name))
                    if through_sequence <= root.sequence_limit
                        && !name.is_empty()
                        && names.insert(name) => {}
                (FamilyFrontier::Dropped, None) => {}
                _ => return Err(invalid("family state or frontier")),
            }
        }
        if next != live.next_family || names.len() != live.names.len() {
            return Err(invalid("unreserved family"));
        }
        for (id, placement) in &live.tables {
            placement.table.validate_for(root)?;
            if placement.table.id().table != *id
                || live.retired.contains_key(id)
                || !live.names.contains_key(&placement.table.id().family)
            {
                return Err(invalid("live table identity"));
            }
        }
        for (id, table) in &live.retired {
            table.validate_for(root)?;
            if table.id().table != *id {
                return Err(invalid("retired table identity"));
            }
        }
        self.validate_intents(root)
    }

    #[must_use]
    pub fn family_id(&self, name: &str) -> Option<u32> {
        self.live
            .names
            .iter()
            .find_map(|(&id, current)| (name == current).then_some(id))
    }

    /// Live family incarnations in identifier order.
    pub fn families(&self) -> impl Iterator<Item = (u32, &str)> {
        self.live
            .names
            .iter()
            .map(|(&id, name)| (id, name.as_str()))
    }

    /// Verify that the local selector names these exact immutable bodies.
    ///
    /// # Errors
    /// Refuses remote or mismatched manifest and intent references.
    pub fn validate_root(&self, root: &Root) -> MidgeResult<()> {
        if self.verified_local.as_deref() != Some(root) {
            return Err(invalid("different local catalog selection"));
        }
        Ok(())
    }

    /// Return the inclusive sequence covered by this live family's tables.
    ///
    /// # Errors
    /// Refuses unallocated IDs and retired incarnations.
    pub fn family_frontier(&self, family: u32) -> MidgeResult<u64> {
        match self.live.frontiers.get(family)? {
            FamilyFrontier::Live { through_sequence } => Ok(through_sequence),
            FamilyFrontier::Dropped => Err(invalid("retired family")),
        }
    }

    pub(super) fn is_live(&self, family: u32) -> bool {
        self.live.names.contains_key(&family)
    }

    pub(super) fn admit_append(&self, txn: Transaction) -> MidgeResult<()> {
        if self.frozen(txn.family, txn.begin) || !self.needs_replay(txn)? {
            return Err(invalid("inactive or already flushed transaction"));
        }
        Ok(())
    }

    pub(super) fn needs_replay(&self, txn: Transaction) -> MidgeResult<bool> {
        match self.live.frontiers.get(txn.family)? {
            FamilyFrontier::Dropped => Ok(false),
            FamilyFrontier::Live { through_sequence } if through_sequence < txn.begin => Ok(true),
            FamilyFrontier::Live { through_sequence } if through_sequence >= txn.commit => {
                Ok(false)
            }
            FamilyFrontier::Live { .. } => Err(invalid("family frontier splits a transaction")),
        }
    }

    pub(super) fn covers(&self, maxima: &BTreeMap<u32, u64>) -> MidgeResult<bool> {
        self.first_uncovered(maxima).map(|family| family.is_none())
    }

    pub(super) fn first_uncovered(&self, maxima: &BTreeMap<u32, u64>) -> MidgeResult<Option<u32>> {
        self.first_uncovered_with_flush(maxima, None)
    }

    pub(super) fn first_uncovered_with_flush(
        &self,
        maxima: &BTreeMap<u32, u64>,
        flush: Option<(u32, u64)>,
    ) -> MidgeResult<Option<u32>> {
        for (&family, &last) in maxima {
            if matches!(self.live.frontiers.get(family)?, FamilyFrontier::Live{through_sequence} if through_sequence < last)
                && !flush.is_some_and(|(flushed, through)| family == flushed && through >= last)
            {
                return Ok(Some(family));
            }
        }
        Ok(None)
    }

    pub(super) fn create(&mut self, name: &str) -> MidgeResult<u32> {
        if name.is_empty() || self.family_id(name).is_some() {
            return Err(invalid("invalid or duplicate family name"));
        }
        let id = self.live.next_family;
        self.live.next_family = id
            .checked_add(1)
            .ok_or_else(|| invalid("family id exhausted"))?;
        self.live.names.insert(id, name.into());
        self.live.frontiers.set_validated(
            id,
            FamilyFrontier::Live {
                through_sequence: 0,
            },
        );
        Ok(id)
    }

    pub(super) fn drop_family(&mut self, id: u32) -> MidgeResult<()> {
        self.retire_family(id);
        if id == 0 || self.live.names.remove(&id).is_none() {
            return Err(invalid("cannot drop default or missing family"));
        }
        self.live
            .frontiers
            .set_validated(id, FamilyFrontier::Dropped);
        Ok(())
    }

    fn encode_edit(&mut self, previous: &Self, candidate: &Root) -> MidgeResult<Encoded> {
        self.live.frontiers.dominates(&previous.live.frontiers)?;
        self.live.edit = candidate.publication;
        self.intents.edit = candidate.publication;
        self.encode()
    }

    pub(super) fn prepare(
        &mut self,
        previous: &Self,
        candidate: &mut Root,
    ) -> MidgeResult<Encoded> {
        let encoded = self.encode_edit(previous, candidate)?;
        (candidate.manifest, candidate.intents) = encoded.references(candidate.publication);
        candidate.validate()?;
        self.validate(candidate)?;
        Ok(encoded)
    }
}
