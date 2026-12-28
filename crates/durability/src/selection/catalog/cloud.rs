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
    pub(in crate::selection) fn read_cloud(
        io: &BlockingCloud<'_>,
        root: &Root,
    ) -> MidgeResult<Self> {
        root.validate()?;
        if root.active.is_some() {
            return Err(invalid("private metadata in shared selection"));
        }
        let catalog = Self {
            live: load(io, &root.manifest, MANIFEST)?,
            intents: load(io, &root.intents, INTENTS)?,
        };
        catalog.validate(root)?;
        for table in catalog.selected_tables() {
            table.check_remote(io)?;
        }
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
