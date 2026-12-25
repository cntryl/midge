//! Versioned cloud metadata snapshots and bounded suffix-edit chains.

use super::metadata_snapshot::CloudMetadataMirrorContext;
use bytes::Bytes;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::lease::{
    CloudMetadataGeneration, CloudMetadataObject, SharedGenerationId,
};
use cntryl_midge_durability::metadata::cloud_manifest::{
    CHAIN_FILE_NAME, MAX_CHAIN_BYTES, MAX_CHAIN_OBJECTS,
};
use cntryl_midge_durability::metadata::{codec, files};
use cntryl_midge_storage::cloud::{BlockingCloud, CloudStorage};
use cntryl_midge_storage::{
    StorageBackend, StorageError, StorageErrorKind, StoragePrecondition, StorageRequest,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const CHAIN_KIND: u8 = 5;
const MAX_MANIFEST_PUT_ATTEMPTS: u8 = 3;
const CHECKPOINT_EDIT_BYTES: u64 = 16 * 1024;
const CHANGE_FRAME_OVERHEAD_BYTES: usize = 4096;
type DecodedChain = (
    BTreeMap<String, Vec<u8>>,
    Option<crate::runtime::metadata_publication::MetadataCutProof>,
);

#[derive(Serialize, Deserialize)]
enum FileEdit {
    Replace(Bytes),
    Suffix { keep: usize, bytes: Bytes },
    Remove,
}

struct BorrowedBytes<'a>(&'a [u8]);

impl serde::Serialize for BorrowedBytes<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_bytes(self.0)
    }
}

#[derive(Serialize)]
enum BorrowedFileEdit<'a> {
    Replace(BorrowedBytes<'a>),
}

#[derive(Serialize)]
struct BorrowedManifestVersion<'a> {
    id: SharedGenerationId,
    writer_epoch: u64,
    operation_id: &'a str,
    parent: Option<CloudMetadataObject>,
    changes: BTreeMap<&'a str, BorrowedFileEdit<'a>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cut: Option<&'a crate::runtime::MetadataCutProof>,
}

#[derive(Serialize, Deserialize)]
struct ManifestVersion {
    id: SharedGenerationId,
    writer_epoch: u64,
    operation_id: String,
    parent: Option<CloudMetadataObject>,
    #[serde(deserialize_with = "deserialize_control_changes")]
    changes: BTreeMap<String, FileEdit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cut: Option<crate::runtime::metadata_publication::MetadataCutProof>,
}

fn deserialize_control_changes<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<BTreeMap<String, FileEdit>, D::Error> {
    struct Changes;
    impl<'de> serde::de::Visitor<'de> for Changes {
        type Value = BTreeMap<String, FileEdit>;
        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("at most four known control-file changes")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            if map
                .size_hint()
                .is_some_and(|hint| hint > files::CLOUD_MIRRORED.len())
            {
                return Err(serde::de::Error::custom(
                    "cloud control change count exceeds limit",
                ));
            }
            let mut changes = BTreeMap::new();
            while let Some(name) = map.next_key::<String>()? {
                if changes.len() == files::CLOUD_MIRRORED.len()
                    || !files::CLOUD_MIRRORED.contains(&name.as_str())
                    || changes.contains_key(&name)
                {
                    return Err(serde::de::Error::custom(
                        "cloud manifest repeats or names an unknown control file",
                    ));
                }
                changes.insert(name, map.next_value()?);
            }
            Ok(changes)
        }
    }
    decoder.deserialize_map(Changes)
}

pub(super) fn reclaimable_version(
    encoded: &[u8],
    key: &str,
    ordinal: u64,
    writer_epoch: u64,
) -> MidgeResult<bool> {
    cntryl_midge_durability::metadata::cloud_manifest::validate_key(key, ordinal)?;
    let version: ManifestVersion = codec::decode(CHAIN_KIND, encoded)?;
    Ok(version.id.get() == ordinal
        && version.writer_epoch != 0
        && version.writer_epoch <= writer_epoch
        && key.rsplit('/').next() == Some(version.operation_id.as_str()))
}

pub(crate) fn is_chain(generation: &CloudMetadataGeneration) -> bool {
    generation
        .objects
        .first()
        .is_some_and(|object| object.file_name == CHAIN_FILE_NAME)
}

pub(crate) fn validate_reference(object: &CloudMetadataObject, ordinal: u64) -> MidgeResult<()> {
    cntryl_midge_durability::metadata::cloud_manifest::validate_key(&object.object_key, ordinal)?;
    if object.file_name != CHAIN_FILE_NAME || object.len == 0 {
        return Err(MidgeError::Corruption(
            "invalid cloud manifest object reference".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn read(
    cloud: &CloudStorage,
    generation: &CloudMetadataGeneration,
    deadline: &OperationDeadline,
) -> MidgeResult<BTreeMap<String, Vec<u8>>> {
    read_with_cut_reserved(cloud, generation, deadline, None).map(|(bodies, _)| bodies)
}

pub(super) fn read_with_cut_reserved(
    cloud: &CloudStorage,
    generation: &CloudMetadataGeneration,
    deadline: &OperationDeadline,
    reservation: Option<
        std::sync::Arc<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    >,
) -> MidgeResult<DecodedChain> {
    read_selected_chain(cloud, generation, deadline, reservation, None)
}

pub(super) fn read_selected_chain(
    cloud: &CloudStorage,
    generation: &CloudMetadataGeneration,
    deadline: &OperationDeadline,
    reservation: Option<
        std::sync::Arc<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    >,
    mut observed: Option<&mut crate::runtime::prepared_recovery::ObjectVersions>,
) -> MidgeResult<DecodedChain> {
    if generation.objects.is_empty() || generation.objects.len() > MAX_CHAIN_OBJECTS {
        return Err(MidgeError::Corruption(
            "cloud manifest chain length is invalid".into(),
        ));
    }
    let total = generation
        .objects
        .iter()
        .try_fold(0_u64, |total, object| total.checked_add(object.len))
        .filter(|total| *total <= MAX_CHAIN_BYTES)
        .ok_or_else(|| {
            MidgeError::ResourceLimit("cloud manifest chain exceeds read bound".into())
        })?;
    let _ = total;
    let mut io = BlockingCloud::new(cloud, deadline);
    if let Some(reservation) = reservation {
        io = io.with_reservation(reservation);
    }
    let mut versions = Vec::with_capacity(generation.objects.len());
    let mut successor_epoch = u64::MAX;
    for (index, object) in generation.objects.iter().enumerate() {
        let ordinal = generation
            .id
            .get()
            .checked_sub(index as u64)
            .ok_or_else(|| MidgeError::Corruption("cloud manifest ordinal underflow".into()))?;
        validate_reference(object, ordinal)?;
        let encoded =
            super::metadata_snapshot::read_selected_object(&io, object, observed.as_deref_mut())?
                .ok_or_else(|| {
                MidgeError::Corruption("committed cloud manifest object is missing".into())
            })?;
        if encoded.len() as u64 != object.len || crc32c::crc32c(&encoded) != object.crc32c {
            return Err(MidgeError::Corruption(
                "cloud manifest object identity differs".into(),
            ));
        }
        let version: ManifestVersion = codec::decode(CHAIN_KIND, &encoded)?;
        if version.id.get() != ordinal
            || version.writer_epoch == 0
            || version.writer_epoch > successor_epoch
            || version.parent.as_ref() != generation.objects.get(index + 1)
            || !object.object_key.ends_with(&version.operation_id)
        {
            return Err(MidgeError::Corruption(
                "cloud manifest predecessor lineage differs".into(),
            ));
        }
        successor_epoch = version.writer_epoch;
        versions.push(version);
    }
    let cut = versions.first().and_then(|version| version.cut.clone());
    let head_epoch = versions.first().map(|version| version.writer_epoch);
    let mut bodies = BTreeMap::new();
    for version in versions.into_iter().rev() {
        apply(version, &mut bodies)?;
    }
    if let Some(cut) = &cut {
        cut.validate(&bodies)?;
        if Some(cut.writer_epoch) != head_epoch {
            return Err(MidgeError::Corruption(
                "cloud metadata cut epoch differs from its manifest version".into(),
            ));
        }
    }
    Ok((bodies, cut))
}

fn apply(version: ManifestVersion, bodies: &mut BTreeMap<String, Vec<u8>>) -> MidgeResult<()> {
    for (name, edit) in version.changes {
        if !files::CLOUD_MIRRORED.contains(&name.as_str()) {
            return Err(MidgeError::Corruption(
                "cloud manifest edits an unknown control file".into(),
            ));
        }
        match edit {
            FileEdit::Replace(bytes) => {
                bodies.insert(name, bytes.to_vec());
            }
            FileEdit::Remove if version.parent.is_some() => {
                bodies.remove(&name);
            }
            FileEdit::Suffix { keep, bytes } if version.parent.is_some() => {
                let previous = bodies
                    .get_mut(&name)
                    .filter(|body| keep <= body.len())
                    .ok_or_else(|| {
                        MidgeError::Corruption("cloud manifest suffix has no valid prefix".into())
                    })?;
                previous.truncate(keep);
                previous.extend_from_slice(&bytes);
            }
            _ => {
                return Err(MidgeError::Corruption(
                    "cloud manifest snapshot contains a delta".into(),
                ))
            }
        }
    }
    Ok(())
}

fn changes(
    local: &BTreeMap<String, Vec<u8>>,
    previous: Option<&BTreeMap<String, Vec<u8>>>,
) -> BTreeMap<String, FileEdit> {
    let mut changes = BTreeMap::new();
    for (name, bytes) in local {
        if let Some(old) = previous.and_then(|previous| previous.get(name)) {
            if bytes == old {
                continue;
            }
            let keep = bytes
                .iter()
                .zip(old)
                .take_while(|(left, right)| left == right)
                .count();
            changes.insert(
                name.clone(),
                FileEdit::Suffix {
                    keep,
                    bytes: Bytes::copy_from_slice(&bytes[keep..]),
                },
            );
        } else {
            changes.insert(
                name.clone(),
                FileEdit::Replace(Bytes::copy_from_slice(bytes)),
            );
        }
    }
    if let Some(previous) = previous {
        for name in previous.keys().filter(|name| !local.contains_key(*name)) {
            changes.insert(name.clone(), FileEdit::Remove);
        }
    }
    changes
}

fn cached_changes(
    local: &BTreeMap<String, Vec<u8>>,
    fingerprints: &BTreeMap<String, super::metadata_snapshot::FileFingerprint>,
) -> BTreeMap<String, FileEdit> {
    let mut edits = BTreeMap::new();
    for (name, bytes) in local {
        match fingerprints
            .get(name)
            .and_then(|fingerprint| fingerprint.unchanged_prefix(bytes))
        {
            Some(keep) if keep == bytes.len() => {}
            Some(keep) => {
                edits.insert(
                    name.clone(),
                    FileEdit::Suffix {
                        keep,
                        bytes: Bytes::copy_from_slice(&bytes[keep..]),
                    },
                );
            }
            None => {
                edits.insert(
                    name.clone(),
                    FileEdit::Replace(Bytes::copy_from_slice(bytes)),
                );
            }
        }
    }
    for name in fingerprints
        .keys()
        .filter(|name| !local.contains_key(*name))
    {
        edits.insert(name.clone(), FileEdit::Remove);
    }
    edits
}

pub(super) fn publish(
    context: &CloudMetadataMirrorContext<'_>,
    local: &BTreeMap<String, Vec<u8>>,
    previous: Option<&CloudMetadataGeneration>,
    old_bodies: Option<&BTreeMap<String, Vec<u8>>>,
    fingerprints: Option<&BTreeMap<String, super::metadata_snapshot::FileFingerprint>>,
    id: SharedGenerationId,
) -> MidgeResult<Vec<CloudMetadataObject>> {
    publish_with_cut(context, local, previous, old_bodies, fingerprints, id, None)
}

struct PublicationPlan {
    history: Vec<CloudMetadataObject>,
    checkpoint: bool,
    payload_bytes: usize,
}

fn plan_publication(
    local: &BTreeMap<String, Vec<u8>>,
    previous: Option<&CloudMetadataGeneration>,
    old_bodies: Option<&BTreeMap<String, Vec<u8>>>,
    fingerprints: Option<&BTreeMap<String, super::metadata_snapshot::FileFingerprint>>,
    cut: Option<&crate::runtime::CapturedMetadataCut>,
) -> MidgeResult<PublicationPlan> {
    let mut history = previous
        .filter(|generation| is_chain(generation))
        .map_or_else(Vec::new, |generation| generation.objects.clone());
    let edit_bytes = history
        .iter()
        .take(history.len().saturating_sub(1))
        .fold(0_u64, |total, object| total.saturating_add(object.len));
    if history.len() >= MAX_CHAIN_OBJECTS || edit_bytes >= CHECKPOINT_EDIT_BYTES {
        history.clear();
    }
    let changed_bytes = changed_payload_bytes(local, old_bodies, fingerprints)?;
    let full_bytes = local.values().try_fold(0_usize, |total, bytes| {
        total
            .checked_add(bytes.len())
            .ok_or_else(|| MidgeError::ResourceLimit("metadata snapshot payload overflow".into()))
    })?;
    let proof_bytes = cut.map_or(0, |cut| cut.proof.cloud_body_bound());
    let change_bound = changed_bytes
        .checked_add(CHANGE_FRAME_OVERHEAD_BYTES)
        .and_then(|bytes| bytes.checked_add(proof_bytes))
        .ok_or_else(|| MidgeError::ResourceLimit("metadata chain delta bound overflow".into()))?;
    let chain_bound = history
        .iter()
        .try_fold(change_bound as u64, |total, object| {
            total.checked_add(object.len).ok_or_else(|| {
                MidgeError::ResourceLimit("metadata chain size bound overflow".into())
            })
        })?;
    if (history.is_empty() || change_bound as u64 > CHECKPOINT_EDIT_BYTES)
        || chain_bound > MAX_CHAIN_BYTES
    {
        history.clear();
    }
    let checkpoint = history.is_empty();
    let full_bound = full_bytes
        .checked_add(CHANGE_FRAME_OVERHEAD_BYTES)
        .and_then(|bytes| bytes.checked_add(proof_bytes));
    if checkpoint && full_bound.is_none_or(|bytes| bytes as u64 > MAX_CHAIN_BYTES) {
        return Err(MidgeError::ResourceLimit(
            "cloud manifest snapshot exceeds read bound".into(),
        ));
    }
    let body_bytes = if checkpoint { 0 } else { changed_bytes };
    let payload_bytes = body_bytes
        .checked_add(CHANGE_FRAME_OVERHEAD_BYTES)
        .and_then(|bytes| bytes.checked_add(proof_bytes))
        .ok_or_else(|| MidgeError::ResourceLimit("metadata publication payload overflow".into()))?;
    Ok(PublicationPlan {
        history,
        checkpoint,
        payload_bytes,
    })
}

pub(super) fn publish_with_cut(
    context: &CloudMetadataMirrorContext<'_>,
    local: &BTreeMap<String, Vec<u8>>,
    previous: Option<&CloudMetadataGeneration>,
    old_bodies: Option<&BTreeMap<String, Vec<u8>>>,
    fingerprints: Option<&BTreeMap<String, super::metadata_snapshot::FileFingerprint>>,
    id: SharedGenerationId,
    cut: Option<&crate::runtime::CapturedMetadataCut>,
) -> MidgeResult<Vec<CloudMetadataObject>> {
    let mut plan = plan_publication(local, previous, old_bodies, fingerprints, cut)?;
    let payload_memory = cut.map(|cut| {
        cut.memory_reservation()
            .reserve_related(plan.payload_bytes, "metadata chain publication payload")
    });
    let _payload_memory = payload_memory.transpose()?;
    let operation_id = uuid::Uuid::new_v4().to_string();
    let encoded = if plan.checkpoint {
        let changes = local
            .iter()
            .map(|(name, bytes)| {
                (
                    name.as_str(),
                    BorrowedFileEdit::Replace(BorrowedBytes(bytes.as_slice())),
                )
            })
            .collect();
        codec::encode(
            CHAIN_KIND,
            &BorrowedManifestVersion {
                id,
                writer_epoch: context.authority.writer_epoch,
                operation_id: &operation_id,
                parent: None,
                changes,
                cut: cut.map(|cut| &cut.proof),
            },
        )?
    } else {
        let version = ManifestVersion {
            id,
            writer_epoch: context.authority.writer_epoch,
            operation_id: operation_id.clone(),
            cut: cut.map(|cut| cut.proof.clone()),
            parent: plan.history.first().cloned(),
            changes: if let Some(fingerprints) = fingerprints {
                cached_changes(local, fingerprints)
            } else {
                changes(local, old_bodies)
            },
        };
        codec::encode(CHAIN_KIND, &version)?
    };
    if !plan.checkpoint
        && (encoded.len() as u64 > CHECKPOINT_EDIT_BYTES
            || plan
                .history
                .iter()
                .fold(encoded.len() as u64, |sum, object| {
                    sum.saturating_add(object.len)
                })
                > MAX_CHAIN_BYTES)
    {
        return Err(MidgeError::Internal(
            "metadata chain delta exceeded its preflight bound".into(),
        ));
    }
    if encoded.len() as u64 > MAX_CHAIN_BYTES {
        return Err(MidgeError::ResourceLimit(
            "cloud manifest snapshot exceeds read bound".into(),
        ));
    }
    let key = format!("manifest/{:020}/{}", id.get(), operation_id);
    let reservation = cut.map(crate::runtime::CapturedMetadataCut::memory_reservation);
    publish_bytes(
        context.cloud,
        &key,
        &encoded,
        context.deadline,
        reservation.as_ref(),
    )?;
    let object = CloudMetadataObject {
        file_name: CHAIN_FILE_NAME.into(),
        object_key: key,
        len: encoded.len() as u64,
        crc32c: crc32c::crc32c(&encoded),
    };
    plan.history.insert(0, object);
    Ok(plan.history)
}

fn changed_payload_bytes(
    local: &BTreeMap<String, Vec<u8>>,
    old_bodies: Option<&BTreeMap<String, Vec<u8>>>,
    fingerprints: Option<&BTreeMap<String, super::metadata_snapshot::FileFingerprint>>,
) -> MidgeResult<usize> {
    local.iter().try_fold(0_usize, |total, (name, bytes)| {
        let keep = if let Some(fingerprints) = fingerprints {
            fingerprints
                .get(name)
                .and_then(|fingerprint| fingerprint.unchanged_prefix(bytes))
                .unwrap_or(0)
        } else if let Some(previous) = old_bodies.and_then(|old| old.get(name)) {
            bytes
                .iter()
                .zip(previous)
                .take_while(|(left, right)| left == right)
                .count()
        } else {
            0
        };
        total
            .checked_add(bytes.len().saturating_sub(keep))
            .ok_or_else(|| {
                MidgeError::ResourceLimit("metadata chain change payload overflow".into())
            })
    })
}

fn publish_bytes(
    cloud: &CloudStorage,
    key: &str,
    bytes: &[u8],
    deadline: &OperationDeadline,
    reservation: Option<
        &std::sync::Arc<cntryl_midge_core::common::resource_budget::ResourceReservation>,
    >,
) -> MidgeResult<()> {
    let mut io = BlockingCloud::new(cloud, deadline);
    if let Some(reservation) = reservation {
        io = io.with_reservation(std::sync::Arc::clone(reservation));
    }
    for attempt in 0..MAX_MANIFEST_PUT_ATTEMPTS {
        let (tx, rx) = std::sync::mpsc::channel();
        let mut request = StorageRequest::new(key, *deadline, cloud.callback_timeout())
            .with_precondition(StoragePrecondition::IfAbsent);
        if let Some(reservation) = reservation {
            request = request.with_reservation(std::sync::Arc::clone(reservation));
        }
        let timeout = deadline
            .clamp_nonzero(cloud.callback_timeout())
            .ok_or_else(|| MidgeError::Timeout("cloud manifest PUT deadline exhausted".into()))?;
        cloud.record_direct_upload(bytes.len());
        cloud.submit_write_receipt_request(request, bytes.to_vec(), tx);
        let outcome = rx.recv_timeout(timeout);
        let failure = match outcome {
            Ok(Ok(Some(receipt))) if receipt.matches(bytes) => return Ok(()),
            Ok(Ok(Some(_))) => {
                return Err(MidgeError::Corruption(
                    "cloud manifest receipt differs".into(),
                ));
            }
            Ok(Ok(None)) => Some(MidgeError::Corruption(
                "the store accepted a cloud manifest PUT but does not hold its object".into(),
            )),
            Ok(Err(error)) => Some(put_failure(&error)),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Some(MidgeError::Internal(
                "cloud manifest PUT ended without a result".into(),
            )),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => None,
        };
        // A missing receipt or a lost conditional PUT response needs exact
        // bytes under the immutable key before pointer publication. Only a
        // proven absence permits retrying the same IfAbsent write.
        let actual = io.get_optional(key)?;
        match (actual.as_deref(), failure) {
            (Some(actual), _) if actual == bytes => return Ok(()),
            (Some(_), _) => {
                return Err(MidgeError::Corruption(
                    "cloud manifest object holds other bytes".into(),
                ));
            }
            (None, None) => {
                return Err(MidgeError::Timeout(
                    "cloud manifest PUT outcome remained unresolved after readback".into(),
                ));
            }
            (None, Some(_)) if attempt + 1 < MAX_MANIFEST_PUT_ATTEMPTS => {}
            (None, Some(failure)) => return Err(failure),
        }
    }
    Err(MidgeError::Corruption(
        "cloud manifest PUT attempts exhausted".into(),
    ))
}

/// Why the store refused a manifest PUT. A missing object is not corruption.
fn put_failure(error: &StorageError) -> MidgeError {
    let message = format!("cloud manifest PUT failed: {}", error.message());
    match error.kind() {
        StorageErrorKind::ResourceLimit => MidgeError::ResourceLimit(message),
        StorageErrorKind::Timeout => MidgeError::Timeout(message),
        _ => MidgeError::Internal(message),
    }
}

#[cfg(test)]
mod decoder_tests {
    use super::*;
    use crate::runtime::hybrid_persistence::metadata_snapshot::capture_local_metadata;
    use crate::runtime::hybrid_persistence::CloudMetadataMirrorAuthority;
    use crate::runtime::{MetadataPublicationLock, PublicationPhase};
    use cntryl_midge_core::common::resource_budget::ResourceBudget;
    use cntryl_midge_core::io::{Fs, FsPath};
    use cntryl_midge_durability::lease::fs_leader_store::FsLeaderStore;
    use cntryl_midge_durability::lease::LeaderStore;
    use cntryl_midge_durability::metadata::{Manifest, ManifestPersistence};
    use cntryl_midge_storage::cloud::MockCloudBackend;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn should_bound_control_change_storage_before_decoding_announced_members() {
        // Arrange: malformed member values must not be decoded before an
        // oversized map count is rejected.
        let raw = serde_json::json!({
            "id": 1,
            "writer_epoch": 1,
            "operation_id": uuid::Uuid::new_v4().to_string(),
            "parent": null,
            "changes": {"bad0": null, "bad1": null, "bad2": null, "bad3": null, "bad4": null},
        });
        let oversized = codec::encode(CHAIN_KIND, &raw).unwrap();
        let valid = ManifestVersion {
            id: SharedGenerationId::FIRST,
            writer_epoch: 1,
            operation_id: uuid::Uuid::new_v4().to_string(),
            parent: None,
            changes: files::CLOUD_MIRRORED
                .iter()
                .map(|name| {
                    (
                        (*name).into(),
                        FileEdit::Replace(Bytes::from_static(b"body")),
                    )
                })
                .collect(),
            cut: None,
        };
        let maximum = codec::encode(CHAIN_KIND, &valid).unwrap();

        // Act
        let rejected = codec::decode::<ManifestVersion>(CHAIN_KIND, &oversized);
        let accepted = codec::decode::<ManifestVersion>(CHAIN_KIND, &maximum).unwrap();

        // Assert
        assert!(matches!(rejected, Err(MidgeError::Corruption(message))
            if message.contains("control change count exceeds limit")));
        assert_eq!(accepted.changes.len(), files::CLOUD_MIRRORED.len());
    }

    fn checkpoint_source(directory: &tempfile::TempDir) -> MidgeResult<(Arc<dyn Fs>, usize)> {
        let fs = cntryl_midge_core::io::real::test_root(directory.path());
        cntryl_midge_durability::metadata::ensure_or_create_format_marker(&fs, directory.path())?;
        let mut manifest = Manifest::default();
        manifest
            .files
            .push(cntryl_midge_durability::metadata::FileMeta {
                name: cntryl_midge_core::cloud_layout::file_name(0, 0, 1),
                level: 0,
                size_bytes: 1,
                content_crc32c: Some(1),
                cf_id: 0,
                sst_seq: 1,
                smallest_key: Some(vec![b'a'; 64 * 1024]),
                largest_key: Some(vec![b'z'; 64 * 1024]),
                smallest_seq: Some(1),
                largest_seq: Some(1),
                key_bounds_complete: true,
                ..cntryl_midge_durability::metadata::FileMeta::default()
            });
        ManifestPersistence::save_with_fs(&fs, &manifest).map_err(MidgeError::Internal)?;
        cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::save_with_fs(
            &fs,
            &[
                cntryl_midge_durability::metadata::intent::IntentLogEntry::FlushPublish {
                    phase: PublicationPhase::ManifestPublished,
                    cf_id: 0,
                    sequence: 1,
                    file_meta: (&manifest.files[0]).into(),
                },
            ],
        )
        .map_err(MidgeError::Internal)?;
        let encoded = files::CLOUD_MIRRORED
            .iter()
            .filter_map(|name| fs.metadata(&FsPath::new(*name)).ok())
            .try_fold(0_usize, |sum, metadata| {
                sum.checked_add(usize::try_from(metadata.len).unwrap())
            })
            .unwrap();
        Ok((fs, encoded))
    }

    #[test]
    fn should_publish_checkpoint_without_owning_another_full_snapshot() -> MidgeResult<()> {
        // Arrange: the metadata delta is tiny, but enough prior chain objects
        // force this exact publication to checkpoint every control body.
        let directory = tempfile::tempdir()?;
        let (fs, encoded) = checkpoint_source(&directory)?;
        let probe = MetadataPublicationLock::default();
        probe.configure_capture_memory(ResourceBudget::new(16 * 1024 * 1024));
        let probe_cut = probe.capture_control_cut(
            &fs,
            1,
            &OperationDeadline::from_budget(Duration::from_secs(5)),
        )?;
        let capture_bytes = probe_cut.memory_reservation().bytes();
        probe_cut.mark_committed();
        drop(probe_cut);
        let limit = capture_bytes + encoded - 1;
        let lock = MetadataPublicationLock::default();
        lock.configure_capture_memory(ResourceBudget::new(limit));
        let cut = lock.capture_control_cut(
            &fs,
            1,
            &OperationDeadline::from_budget(Duration::from_secs(5)),
        )?;
        let store = Arc::new(FsLeaderStore::new(
            Arc::clone(&fs),
            cntryl_midge_durability::lease::LeaseClock::default(),
        ));
        store.acquire_leadership("writer").unwrap();
        let backend = Arc::new(MockCloudBackend::new());
        let cloud = Arc::new(CloudStorage::new(
            backend.clone(),
            "checkpoint-admission".into(),
        ));
        let context = CloudMetadataMirrorContext {
            cloud: &cloud,
            fs: fs.as_ref(),
            publication_lock: &lock,
            lock_wait_budget: Duration::from_secs(5),
            deadline: &OperationDeadline::from_budget(Duration::from_secs(5)),
            authority: CloudMetadataMirrorAuthority {
                store: store.as_ref(),
                holder_id: "writer",
                writer_epoch: 1,
            },
        };
        let local = capture_local_metadata(&context)?;
        let previous = CloudMetadataGeneration {
            id: SharedGenerationId::FIRST,
            manifest_horizon: 0,
            objects: (0..MAX_CHAIN_OBJECTS)
                .map(|index| CloudMetadataObject {
                    file_name: CHAIN_FILE_NAME.into(),
                    object_key: format!("manifest/prior/{index}"),
                    len: 1,
                    crc32c: 0,
                })
                .collect(),
        };

        // Act
        let objects = publish_with_cut(
            &context,
            &local,
            Some(&previous),
            None,
            None,
            SharedGenerationId::FIRST.checked_next().unwrap(),
            Some(&cut),
        )?;

        // Assert: the checkpoint borrows the immutable source bodies through
        // encoding instead of allocating another full FileEdit snapshot.
        let generation = CloudMetadataGeneration {
            id: SharedGenerationId::FIRST.checked_next().unwrap(),
            manifest_horizon: 0,
            objects,
        };
        let selected = read(&cloud, &generation, context.deadline)?;
        assert_eq!(selected, local);
        assert_eq!(backend.get_uploads().len(), 1);
        Ok(())
    }
}

#[cfg(test)]
mod publish_tests {
    use super::*;
    use cntryl_midge_storage::cloud::{
        CloudBackend, CloudCallback, CloudEvent, CloudHeadCapability, CloudListCapability,
        CloudReadCapability, CloudWriteCapability, MockCloudBackend,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Every PUT fails for the caller, whether or not the store applied it.
    struct FailedConditionalPut {
        inner: MockCloudBackend,
        applies: bool,
        puts: AtomicUsize,
        gets: AtomicUsize,
    }

    impl CloudReadCapability for FailedConditionalPut {
        fn submit_get(&self, key: &str, callback: CloudCallback) {
            self.gets.fetch_add(1, Ordering::Relaxed);
            self.inner.submit_get(key, callback);
        }

        cntryl_midge_storage::cloud::forward_cloud_backend!(inner;
            submit_get_with_metadata,
            submit_get_range,
            submit_get_range_with_identity,
        );
    }

    impl CloudWriteCapability for FailedConditionalPut {
        fn submit_put(
            &self,
            key: &str,
            bytes: Vec<u8>,
            headers: Vec<(String, String)>,
            callback: CloudCallback,
        ) {
            self.puts.fetch_add(1, Ordering::Relaxed);
            if self.applies {
                let (tx, rx) = std::sync::mpsc::channel();
                self.inner.submit_put(key, bytes, headers, tx);
                assert!(matches!(
                    rx.recv().expect("conditional catalog PUT completion"),
                    CloudEvent::Put { result: Ok(()), .. }
                ));
            }
            callback
                .send(CloudEvent::Put {
                    key: key.into(),
                    result: Err(cntryl_midge_storage::cloud::CloudError::Transport(
                        "injected lost conditional catalog PUT response".into(),
                    )),
                })
                .expect("deliver ambiguous PUT outcome");
        }
    }

    impl cntryl_midge_storage::cloud::CloudDeleteCapability for FailedConditionalPut {
        cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_delete);
    }

    impl CloudListCapability for FailedConditionalPut {
        cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
    }

    impl CloudHeadCapability for FailedConditionalPut {
        cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_head);
    }

    impl CloudBackend for FailedConditionalPut {}

    #[test]
    fn should_reconcile_lost_conditional_catalog_put_without_replaying_mutation() -> MidgeResult<()>
    {
        // Arrange: the mock commits the first conditional PUT, then only its
        // response is lost. Publication must read back the exact immutable key.
        let backend = std::sync::Arc::new(FailedConditionalPut {
            inner: MockCloudBackend::new(),
            applies: true,
            puts: AtomicUsize::new(0),
            gets: AtomicUsize::new(0),
        });
        let cloud = CloudStorage::new(backend.clone(), String::new());
        let key = "metadata/chains/generation-17";
        let bytes = b"exact immutable catalog body";
        let deadline = OperationDeadline::from_budget(std::time::Duration::from_secs(5));

        // Act
        publish_bytes(&cloud, key, bytes, &deadline, None)?;

        // Assert: caller reconciliation proves the exact body with one PUT;
        // the conditional mutation is never blindly replayed.
        assert_eq!(backend.puts.load(Ordering::Relaxed), 1);
        assert_eq!(backend.gets.load(Ordering::Relaxed), 1);
        assert_eq!(
            backend.inner.get_uploads(),
            [(key.to_string(), bytes.len() as u64)]
        );
        assert_eq!(backend.inner.get_downloads(), [key.to_string()]);
        Ok(())
    }

    /// Publish against a store that applies no PUT and holds `stored`.
    fn publish_refused(stored: Option<&[u8]>) -> MidgeError {
        let inner = MockCloudBackend::new();
        let key = "metadata/chains/generation-17";
        if let Some(stored) = stored {
            let (tx, rx) = std::sync::mpsc::channel();
            inner.submit_put(key, stored.to_vec(), Vec::new(), tx);
            rx.recv().expect("store the earlier object");
        }
        let backend = std::sync::Arc::new(FailedConditionalPut {
            inner,
            applies: false,
            puts: AtomicUsize::new(0),
            gets: AtomicUsize::new(0),
        });
        let cloud = CloudStorage::new(backend, String::new());
        let deadline = OperationDeadline::from_budget(std::time::Duration::from_secs(5));
        publish_bytes(
            &cloud,
            key,
            b"exact immutable catalog body",
            &deadline,
            None,
        )
        .expect_err("a refused PUT must not publish")
    }

    #[test]
    fn should_count_every_upload_attempt_when_the_store_refuses_a_manifest() {
        // Arrange
        let backend = std::sync::Arc::new(FailedConditionalPut {
            inner: MockCloudBackend::new(),
            applies: false,
            puts: AtomicUsize::new(0),
            gets: AtomicUsize::new(0),
        });
        let cloud = CloudStorage::new(backend.clone(), String::new());
        let metrics = std::sync::Arc::new(cntryl_midge_core::telemetry::Metrics::new(
            &cntryl_midge_core::telemetry::TelemetryConfig::default().with_enabled(true),
        ));
        cloud
            .direct_upload_counters()
            .attach(std::sync::Arc::clone(&metrics));
        let bytes = b"exact immutable catalog body";
        let deadline = OperationDeadline::from_budget(std::time::Duration::from_secs(5));

        // Act
        let refused = publish_bytes(&cloud, "metadata/refused", bytes, &deadline, None);

        // Assert: each attempt sent the whole body.
        assert!(refused.is_err());
        let attempts = backend.puts.load(Ordering::Relaxed);
        assert!(attempts > 1, "control: the PUT was repeated");
        assert_eq!(
            metrics.cloud_bytes_uploaded.load(Ordering::Relaxed),
            u64::try_from(attempts * bytes.len()).expect("small test body")
        );
    }

    #[test]
    fn should_report_the_store_failure_when_the_object_is_missing() {
        // Arrange
        let stored = None;

        // Act
        let error = publish_refused(stored);

        // Assert
        assert!(!matches!(error, MidgeError::Corruption(_)), "{error:?}");
        assert!(
            error.to_string().contains("injected lost conditional"),
            "{error}"
        );
    }

    #[test]
    fn should_report_corruption_when_the_object_holds_other_bytes() {
        // Arrange
        let stored = Some(b"someone else's bytes".as_slice());

        // Act
        let error = publish_refused(stored);

        // Assert
        assert!(matches!(error, MidgeError::Corruption(_)), "{error:?}");
    }
}
