//! Bounded immutable objects shared by the manifest, intent and WAL streams.
use super::{
    catalog::metadata_path, digest, invalid, wire, Identity, Kind, Reference, CONTROL_LIMIT,
};
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_storage::cloud::{BlockingCloud, ObjectMetadata};
use serde::{de::DeserializeOwned, Serialize};

#[derive(Clone, Copy)]
pub(super) enum CopySource {
    Selected,
    ProviderRestore,
}

impl CopySource {
    pub fn requires_original_versions(self) -> bool {
        matches!(self, Self::Selected)
    }

    pub fn load<T: DeserializeOwned + Serialize>(
        self,
        io: &BlockingCloud<'_>,
        reference: &Reference,
        magic: [u8; 8],
    ) -> MidgeResult<T> {
        if self.requires_original_versions() {
            return load(io, reference, magic);
        }
        let key = key(reference)?;
        let identity = io
            .range_identity(&key)?
            .filter(|head| head.size == reference.length)
            .ok_or_else(|| invalid("missing or changed restored metadata"))?;
        let bytes = io
            .get_identity_range(&key, identity)?
            .ok_or_else(|| invalid("restored metadata disappeared"))?;
        reference.verify_contents(&bytes)?;
        wire::decode_bounded(magic, &bytes, CONTROL_LIMIT)
    }
}

/// An immutable upload can land late, but without a control submission its
/// contents are unreachable. Preserve the object and let the caller retry
/// with new IDs. Never apply this to the control CAS or a private ROOT write.
pub(super) fn unselected_error(error: MidgeError) -> MidgeError {
    match error {
        MidgeError::OutcomeUnknown(reason) => MidgeError::Io(std::io::Error::other(format!(
            "unselected object: {reason}"
        ))),
        other => other,
    }
}

/// Provider identities belong to a single namespace. Copy from a pinned
/// version and verify its content before binding the destination version.
pub(super) struct CopyObjects<'a> {
    pub source: BlockingCloud<'a>,
    pub target: BlockingCloud<'a>,
    pub memory: &'a ResourceBudget,
    pub binding: CopySource,
}

impl CopyObjects<'_> {
    pub fn body(
        &self,
        key: &str,
        head: ObjectMetadata,
        expected: super::Fingerprint,
    ) -> MidgeResult<()> {
        let length = usize::try_from(head.size).map_err(|_| invalid("cloud copy extent"))?;
        let _copy = self
            .memory
            .reserve(length.saturating_mul(3), "cloud backup object")?;
        let bytes = self
            .source
            .get_identity_range(key, head)?
            .ok_or_else(|| invalid("backup source disappeared"))?;
        if bytes.len() != length || digest(&bytes) != expected {
            return Err(invalid("changed backup object"));
        }
        self.target.put_immutable_terminal(key, &bytes)
    }
}

pub(super) fn version(head: &ObjectMetadata) -> MidgeResult<String> {
    let identity = (&head.etag, &head.generation);
    Ok(hex::encode(digest(&wire::encode(*b"MDGEMV12", &identity)?)))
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

fn key(reference: &Reference) -> MidgeResult<String> {
    if reference.kind == Kind::WalHistory {
        Ok(crate::selection::history::history_path(reference.id).0)
    } else {
        Ok(metadata_path(reference)?.0)
    }
}

pub(super) fn store(
    io: &BlockingCloud<'_>,
    kind: Kind,
    id: Identity,
    bytes: &[u8],
) -> MidgeResult<Reference> {
    store_with_identity(io, kind, id, bytes).map(|(reference, _)| reference)
}

pub(super) fn store_with_identity(
    io: &BlockingCloud<'_>,
    kind: Kind,
    id: Identity,
    bytes: &[u8],
) -> MidgeResult<(Reference, ObjectMetadata)> {
    let mut reference = Reference::from_bytes(kind, id, bytes, None);
    let key = key(&reference)?;
    // This proves the stored bytes, so only their version is still unknown.
    io.put_immutable_terminal(&key, bytes)
        .map_err(unselected_error)?;
    let head = io
        .range_identity(&key)?
        .filter(|head| head.size == reference.length)
        .ok_or_else(|| invalid("missing or changed staged metadata"))?;
    reference.version = Some(version(&head)?);
    Ok((reference, head))
}

pub(super) fn load<T: DeserializeOwned + Serialize>(
    io: &BlockingCloud<'_>,
    reference: &Reference,
    magic: [u8; 8],
) -> MidgeResult<T> {
    let key = key(reference)?;
    let head = io
        .range_identity(&key)?
        .ok_or_else(|| invalid("missing selected metadata"))?;
    let bytes = verify(io, reference, &key, head)?;
    wire::decode_bounded(magic, &bytes, CONTROL_LIMIT)
}
