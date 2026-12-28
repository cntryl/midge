//! Bounded immutable objects shared by the manifest, intent and WAL streams.
use super::{
    catalog::metadata_path, digest, invalid, wire, Identity, Kind, Reference, CONTROL_LIMIT,
};
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_storage::cloud::{BlockingCloud, ObjectMetadata};
use serde::{de::DeserializeOwned, Serialize};

pub(super) fn version(head: &ObjectMetadata) -> MidgeResult<String> {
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
    let mut reference = Reference::from_bytes(kind, id, bytes, None);
    let key = key(&reference)?;
    io.put_immutable_terminal(&key, bytes)?;
    let head = io
        .range_identity(&key)?
        .ok_or_else(|| invalid("missing staged metadata"))?;
    reference.version = Some(version(&head)?);
    verify(io, &reference, &key, head)?;
    Ok(reference)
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
