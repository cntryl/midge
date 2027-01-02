//! Shared manifest and intent snapshots use the same payloads as local
//! recovery. Each reference also commits to the provider's read identity.
use super::{invalid, Catalog, Encoded, Kind, MidgeResult, Root, INTENTS, MANIFEST};
use crate::selection::objects::{store_with_identity, CopyObjects, CopySource};
use cntryl_midge_storage::cloud::{BlockingCloud, ObjectMetadata};

impl Encoded {
    pub(in crate::selection) fn stage_cloud(
        &self,
        io: &BlockingCloud<'_>,
        root: &mut Root,
        catalog: &Catalog,
    ) -> MidgeResult<()> {
        self.stage_versions(io, root, catalog).map(drop)
    }

    fn stage_versions(
        &self,
        io: &BlockingCloud<'_>,
        root: &mut Root,
        catalog: &Catalog,
    ) -> MidgeResult<[ObjectMetadata; 2]> {
        // The caller deletes what `root` names if this edit is never selected,
        // so name each file as soon as it exists.
        let (manifest, manifest_version) =
            store_with_identity(io, Kind::Manifest, root.publication, &self.manifest)?;
        root.manifest = manifest;
        let (intents, intent_version) =
            store_with_identity(io, Kind::Intents, root.publication, &self.intents)?;
        root.intents = intents;
        root.validate()?;
        catalog.validate(root)?;
        Ok([manifest_version, intent_version])
    }
}

impl Catalog {
    pub(in crate::selection) fn live_table_named(
        &self,
        name: &str,
    ) -> Option<&super::VerifiedTable> {
        let key = crate::selection::table::TableId::lookup_key(name).ok()?;
        let table = &self.live.tables.get(&key)?.table;
        (table.id().name() == name).then_some(table)
    }

    pub(in crate::selection) fn live_table(
        &self,
        id: crate::selection::table::TableId,
    ) -> MidgeResult<&super::VerifiedTable> {
        self.live
            .tables
            .get(&id.table)
            .map(|placement| &placement.table)
            .filter(|table| table.id() == id)
            .ok_or_else(|| invalid("table outside the selected cloud catalog"))
    }

    pub(in crate::selection) fn copy_to(
        &mut self,
        control: &BlockingCloud<'_>,
        sst: &CopyObjects<'_>,
        root: &mut Root,
    ) -> MidgeResult<()> {
        for placement in self.live.tables.values_mut() {
            placement.table.copy_to(sst)?;
        }
        for intent in self.intents.pending.values_mut() {
            for output in &mut intent.outputs {
                output.copy_to(sst)?;
            }
        }
        self.live.edit = root.publication;
        self.intents.edit = root.publication;
        self.encode()?.stage_cloud(control, root, self)
    }

    pub(in crate::selection) fn read_cloud(
        control: &BlockingCloud<'_>,
        sst: &BlockingCloud<'_>,
        root: &Root,
    ) -> MidgeResult<Self> {
        let catalog = Self::read_cloud_metadata(control, root)?;
        super::VerifiedTable::check_inventory(sst, catalog.selected_tables())?;
        Ok(catalog)
    }

    // A full inspection pins and verifies every generation itself. Do not
    // issue a separate HEAD before the one used for the conditional reads.
    pub(in crate::selection) fn read_cloud_metadata(
        io: &BlockingCloud<'_>,
        root: &Root,
    ) -> MidgeResult<Self> {
        Self::read_cloud_source(io, root, CopySource::Selected)
    }

    pub(in crate::selection) fn read_cloud_source(
        io: &BlockingCloud<'_>,
        root: &Root,
        binding: CopySource,
    ) -> MidgeResult<Self> {
        root.validate()?;
        if root.active.is_some() {
            return Err(invalid("private metadata in shared selection"));
        }
        let catalog = Self {
            verified_local: None,
            live: binding.load(io, &root.manifest, MANIFEST)?,
            intents: binding.load(io, &root.intents, INTENTS)?,
        };
        catalog.validate(root)?;
        Ok(catalog)
    }

    pub(in crate::selection) fn stage_cloud_edit(
        &mut self,
        io: &BlockingCloud<'_>,
        previous: &Self,
        root: &mut Root,
    ) -> MidgeResult<[ObjectMetadata; 2]> {
        self.encode_edit(previous, root)?
            .stage_versions(io, root, self)
    }
}
