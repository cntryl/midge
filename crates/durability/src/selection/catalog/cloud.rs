//! Shared manifest and intent snapshots use the same payloads as local
//! recovery. Each reference also commits to the provider's read identity.
use super::{invalid, Catalog, Encoded, Kind, MidgeResult, Root, INTENTS, MANIFEST};
use crate::selection::objects::{load, store};
use cntryl_midge_storage::cloud::BlockingCloud;

impl Encoded {
    pub(in crate::selection) fn stage_cloud(
        &self,
        io: &BlockingCloud<'_>,
        root: &mut Root,
        catalog: &Catalog,
    ) -> MidgeResult<()> {
        root.manifest = store(io, Kind::Manifest, root.publication, &self.manifest)?;
        root.intents = store(io, Kind::Intents, root.publication, &self.intents)?;
        root.validate()?;
        catalog.validate(root)
    }
}

impl Catalog {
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
        copy: &crate::selection::objects::CopyObjects<'_>,
        root: &mut Root,
    ) -> MidgeResult<()> {
        for placement in self.live.tables.values_mut() {
            placement.table.copy_to(copy)?;
        }
        for intent in self.intents.pending.values_mut() {
            for output in &mut intent.outputs {
                output.copy_to(copy)?;
            }
        }
        self.live.edit = root.publication;
        self.intents.edit = root.publication;
        self.encode()?.stage_cloud(&copy.target, root, self)
    }

    pub(in crate::selection) fn read_cloud(
        io: &BlockingCloud<'_>,
        root: &Root,
    ) -> MidgeResult<Self> {
        let catalog = Self::read_cloud_metadata(io, root)?;
        for table in catalog.selected_tables() {
            table.check_remote(io)?;
        }
        Ok(catalog)
    }

    // A full inspection pins and verifies every generation itself. Do not
    // issue a separate HEAD before the one used for the conditional reads.
    pub(in crate::selection) fn read_cloud_metadata(
        io: &BlockingCloud<'_>,
        root: &Root,
    ) -> MidgeResult<Self> {
        root.validate()?;
        if root.active.is_some() {
            return Err(invalid("private metadata in shared selection"));
        }
        let catalog = Self {
            verified_local: None,
            live: load(io, &root.manifest, MANIFEST)?,
            intents: load(io, &root.intents, INTENTS)?,
        };
        catalog.validate(root)?;
        Ok(catalog)
    }

    pub(in crate::selection) fn stage_cloud_edit(
        &mut self,
        io: &BlockingCloud<'_>,
        previous: &Self,
        root: &mut Root,
    ) -> MidgeResult<()> {
        self.encode_edit(previous, root)?
            .stage_cloud(io, root, self)
    }
}
