//! Shared manifest and intent snapshots use the same payloads as local
//! recovery. Each reference also commits to the provider's read identity.
use super::{
    invalid, metadata_path, wire, Catalog, Encoded, Identity, Kind, MidgeResult, Reference, Root,
    INTENTS, LIMIT, MANIFEST,
};
use crate::selection::digest;
use cntryl_midge_storage::cloud::{BlockingCloud, ObjectMetadata};
use serde::{de::DeserializeOwned, Serialize};

fn version(head: &ObjectMetadata) -> MidgeResult<String> {
    let identity = (&head.etag, &head.generation);
    Ok(hex::encode(digest(&wire::encode(*b"MDGEMV11", &identity)?)))
}

fn verify(
    io: &BlockingCloud<'_>,
    reference: &Reference,
    key: &str,
    head: ObjectMetadata,
) -> MidgeResult<Vec<u8>> {
    let observed = version(&head)?;
    if head.size != reference.length || reference.version.as_ref() != Some(&observed) {
        return Err(invalid("selected metadata version or extent changed"));
    }
    let bytes = io
        .get_identity_range(key, head)?
        .ok_or_else(|| invalid("selected metadata disappeared"))?;
    reference.verify(&bytes, Some(&observed))?;
    Ok(bytes)
}

fn store(io: &BlockingCloud<'_>, kind: Kind, id: Identity, bytes: &[u8]) -> MidgeResult<Reference> {
    let mut reference = Reference::from_bytes(kind, id, bytes, None);
    let key = metadata_path(&reference)?.0;
    io.put_immutable_terminal(&key, bytes)?;
    let head = io
        .range_identity(&key)?
        .ok_or_else(|| invalid("missing staged metadata"))?;
    reference.version = Some(version(&head)?);
    verify(io, &reference, &key, head)?;
    Ok(reference)
}

fn load<T: DeserializeOwned + Serialize>(
    io: &BlockingCloud<'_>,
    reference: &Reference,
    magic: [u8; 8],
) -> MidgeResult<T> {
    let key = metadata_path(reference)?.0;
    let head = io
        .range_identity(&key)?
        .ok_or_else(|| invalid("missing selected metadata"))?;
    let bytes = verify(io, reference, &key, head)?;
    wire::decode_bounded(magic, &bytes, LIMIT)
}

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
