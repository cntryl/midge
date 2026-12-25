//! Immutable shared metadata publications and the authority they give WAL retirement.

use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::{DeadlineScope, MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_core::io::{FsError, FsPath};
use cntryl_midge_durability::lease::{
    CloudMetadataGeneration, CloudMetadataHead, LeaderStore, SharedGenerationId,
};
use cntryl_midge_durability::metadata::{files, ColumnFamilyMeta, Manifest, ManifestPersistence};
use cntryl_midge_storage::cloud::{BlockingCloud, CloudStorage};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

#[cfg(test)]
mod cache_tests;

#[derive(Clone)]
pub(crate) struct FileFingerprint {
    length: usize,
    digest: Option<[u8; 32]>,
}

impl FileFingerprint {
    pub(super) fn unchanged_prefix(&self, bytes: &[u8]) -> Option<usize> {
        let prefix = bytes.get(..self.length)?;
        let expected = self.digest?;
        (metadata_digest(prefix) == Some(expected)).then_some(self.length)
    }

    fn unchanged(&self, bytes: &[u8]) -> bool {
        bytes.len() == self.length && self.unchanged_prefix(bytes).is_some()
    }
}

fn metadata_digest(bytes: &[u8]) -> Option<[u8; 32]> {
    use sha2::Digest;
    if bytes.len() as u64 > cntryl_midge_durability::metadata::cloud_manifest::MAX_CHAIN_BYTES {
        return None;
    }
    Some(sha2::Sha256::digest(bytes).into())
}

/// Only authority fields and fixed-size fingerprints are retained, not SST
/// inventories or copied control-file bodies.
#[derive(Clone)]
pub(crate) struct MetadataMirrorCache {
    pub(super) generation: CloudMetadataGeneration,
    pub(super) writer_epoch: u64,
    pub(super) manifest: Manifest,
    pub(super) fingerprints: BTreeMap<String, FileFingerprint>,
    pub(super) cut: Option<crate::runtime::MetadataCutProof>,
    pub(super) terminal_witnesses:
        Option<Arc<crate::runtime::metadata_publication::SelectedTerminalWitnesses>>,
}

impl MetadataMirrorCache {
    pub(super) fn new(
        generation: CloudMetadataGeneration,
        writer_epoch: u64,
        mut manifest: Manifest,
        local: &BTreeMap<String, Vec<u8>>,
    ) -> Self {
        reduce_to_authority(&mut manifest);
        Self {
            generation,
            writer_epoch,
            manifest,
            cut: None,
            terminal_witnesses: None,
            fingerprints: local
                .iter()
                .map(|(name, bytes)| {
                    (
                        name.clone(),
                        FileFingerprint {
                            length: bytes.len(),
                            digest: metadata_digest(bytes),
                        },
                    )
                })
                .collect(),
        }
    }

    pub(crate) fn matches(&self, generation: &CloudMetadataGeneration, epoch: u64) -> bool {
        self.writer_epoch == epoch
            && &self.generation == generation
            && self
                .fingerprints
                .values()
                .all(|fingerprint| fingerprint.digest.is_some())
    }

    fn unchanged(&self, local: &BTreeMap<String, Vec<u8>>) -> bool {
        self.fingerprints.len() == local.len()
            && local.iter().all(|(name, bytes)| {
                self.fingerprints
                    .get(name)
                    .is_some_and(|fingerprint| fingerprint.unchanged(bytes))
            })
    }
}

pub(crate) fn reduce_to_authority(manifest: &mut Manifest) {
    manifest.files = Vec::new();
    manifest.retired_ssts = std::collections::HashMap::default();
    manifest.next_sst_seqs = std::collections::HashMap::default();
    for family in &mut manifest.column_families {
        family.dropped_sst_names = Vec::new();
    }
}

/// A committed shared manifest, decoded from the exact immutable pointer bodies.
/// Only the shared loader can construct one; local progress never grants authority.
pub(crate) struct SharedRetirementAuthority {
    generation: CloudMetadataGeneration,
    manifest: Manifest,
    store: Arc<dyn LeaderStore>,
    holder_id: String,
    writer_epoch: u64,
    _memory: Arc<ResourceReservation>,
    _decode_memory: Option<ResourceReservation>,
}

impl SharedRetirementAuthority {
    pub(crate) fn generation_id(&self) -> SharedGenerationId {
        self.generation.id
    }
    pub(crate) fn writer_epoch(&self) -> u64 {
        self.writer_epoch
    }
    pub(crate) fn frontiers(
        &self,
    ) -> &cntryl_midge_durability::metadata::frontiers::FlushFrontiers {
        self.manifest.flush_frontiers()
    }

    pub(crate) fn verify_current(&self, deadline: &OperationDeadline) -> MidgeResult<()> {
        self.store
            .validate_epoch_with_timeout(&self.holder_id, self.writer_epoch, deadline.remaining())
            .map_err(|error| error.into_validation_error("shared retirement lease"))?;
        let current = self
            .store
            .read_committed_metadata(deadline.remaining())
            .map_err(|error| error.into_validation_error("shared retirement pointer"))?;
        if current != CloudMetadataHead::Committed(self.generation.clone()) {
            return Err(MidgeError::Fenced(
                "shared metadata pointer changed before WAL retirement".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct SharedMetadataSnapshot {
    cloud: Arc<CloudStorage>,
    budget: ResourceBudget,
    store: Arc<dyn LeaderStore>,
    holder_id: String,
    writer_epoch: u64,
    publication_lock: crate::runtime::MetadataPublicationLock,
}

impl SharedMetadataSnapshot {
    pub(crate) fn new(
        cloud: Arc<CloudStorage>,
        budget: ResourceBudget,
        store: Arc<dyn LeaderStore>,
        holder_id: String,
        writer_epoch: u64,
        publication_lock: crate::runtime::MetadataPublicationLock,
    ) -> Self {
        Self {
            cloud,
            budget,
            store,
            holder_id,
            writer_epoch,
            publication_lock,
        }
    }

    pub(crate) fn committed_retirement_authority_within(
        &self,
        deadline: &OperationDeadline,
    ) -> MidgeResult<SharedRetirementAuthority> {
        // Selection and its exact body closure are one protected fetch. A
        // retention worker cannot unlink this cut before decoding finishes.
        let _capture = self
            .publication_lock
            .lock_for(deadline.remaining().min(self.cloud.callback_timeout()))
            .ok_or_else(|| {
                MidgeError::Timeout("shared metadata capture waits for publication".into())
            })?;
        self.store
            .validate_epoch_with_timeout(&self.holder_id, self.writer_epoch, deadline.remaining())
            .map_err(|error| error.into_validation_error("shared metadata snapshot lease"))?;
        let CloudMetadataHead::Committed(generation) = self
            .store
            .read_committed_metadata(deadline.remaining())
            .map_err(|error| error.into_validation_error("shared metadata snapshot pointer"))?
        else {
            return Err(MidgeError::Corruption(
                "cloud WAL retirement requires a committed shared manifest".into(),
            ));
        };
        let encoded = generation
            .objects
            .iter()
            .try_fold(0usize, |total, object| {
                usize::try_from(object.len)
                    .ok()
                    .and_then(|len| total.checked_add(len))
                    .ok_or_else(|| {
                        MidgeError::ResourceLimit(
                            "shared metadata length exceeds address space".into(),
                        )
                    })
            })?;
        let admitted = encoded
            .checked_mul(crate::runtime::metadata_publication::RAW_CAPTURE_BYTES_PER_ENCODED_BYTE)
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(|| {
                MidgeError::ResourceLimit("shared metadata decoding admission overflow".into())
            })?;
        let memory = Arc::new(
            self.budget
                .reserve(admitted, "shared metadata manifest decoding")?,
        );
        let bodies = read_committed_metadata_bodies_reserved_within(
            &self.cloud,
            &generation,
            deadline,
            Some(Arc::clone(&memory)),
        )?;
        let decode_memory = self
            .publication_lock
            .reserve_selected_decode_workspace(&memory, &bodies, deadline)?;
        let manifest = decode_generation_manifest(&generation, &bodies, deadline)?;
        let authority = SharedRetirementAuthority {
            generation,
            manifest,
            store: Arc::clone(&self.store),
            holder_id: self.holder_id.clone(),
            writer_epoch: self.writer_epoch,
            _memory: memory,
            _decode_memory: decode_memory,
        };
        authority.verify_current(deadline)?;
        Ok(authority)
    }
}

pub(crate) fn read_committed_metadata_bodies_within(
    cloud: &CloudStorage,
    generation: &CloudMetadataGeneration,
    deadline: &OperationDeadline,
) -> MidgeResult<BTreeMap<String, Vec<u8>>> {
    read_committed_metadata_bodies_reserved_within(cloud, generation, deadline, None)
}

pub(super) fn read_committed_metadata_bodies_reserved_within(
    cloud: &CloudStorage,
    generation: &CloudMetadataGeneration,
    deadline: &OperationDeadline,
    reservation: Option<Arc<ResourceReservation>>,
) -> MidgeResult<BTreeMap<String, Vec<u8>>> {
    read_selected_bodies(cloud, generation, deadline, reservation, None)
}

pub(crate) fn read_selected_bodies(
    cloud: &CloudStorage,
    generation: &CloudMetadataGeneration,
    deadline: &OperationDeadline,
    reservation: Option<Arc<ResourceReservation>>,
    mut versions: Option<&mut crate::runtime::prepared_recovery::ObjectVersions>,
) -> MidgeResult<BTreeMap<String, Vec<u8>>> {
    if generation.id == SharedGenerationId::NONE {
        return Err(MidgeError::Corruption(
            "committed metadata has zero generation ordinal".into(),
        ));
    }
    if generation.uses_format_10() {
        return read_format_10_bodies(cloud, generation, deadline, reservation, versions);
    }
    if super::metadata_chain::is_chain(generation) {
        let bodies = super::metadata_chain::read_selected_chain(
            cloud,
            generation,
            deadline,
            reservation,
            versions,
        )?
        .0;
        for required in [files::FORMAT, files::MANIFEST_SNAPSHOT] {
            if !bodies.contains_key(required) {
                return Err(MidgeError::Corruption(format!(
                    "committed cloud manifest lacks '{required}'"
                )));
            }
        }
        if bodies[files::FORMAT]
            != cntryl_midge_durability::metadata::format::current_format_marker_bytes()
        {
            return Err(MidgeError::CompatibilityError(
                "cloud manifest FORMAT differs from the current format".into(),
            ));
        }
        return Ok(bodies);
    }
    let mut io = BlockingCloud::new(cloud, deadline);
    if let Some(reservation) = reservation {
        io = io.with_reservation(reservation);
    }
    let mut bodies = BTreeMap::new();
    for object in &generation.objects {
        if !files::CLOUD_MIRRORED.contains(&object.file_name.as_str())
            || bodies.contains_key(&object.file_name)
        {
            return Err(MidgeError::Corruption(
                "shared metadata has unknown or duplicate filenames".into(),
            ));
        }
        let canonical_key = object
            .object_key
            .strip_prefix("metadata/generations/")
            .and_then(|suffix| suffix.split_once('/'))
            .is_some_and(|(id, name)| {
                name == object.file_name
                    && uuid::Uuid::parse_str(id).is_ok_and(|parsed| parsed.to_string() == id)
            });
        if !canonical_key {
            return Err(MidgeError::Corruption(
                "shared metadata has an invalid immutable object key".into(),
            ));
        }
        let data =
            read_selected_object(&io, object, versions.as_deref_mut())?.ok_or_else(|| {
                MidgeError::Corruption(format!(
                    "committed cloud metadata '{}' is missing",
                    object.file_name
                ))
            })?;
        if u64::try_from(data.len()).unwrap_or(u64::MAX) != object.len
            || crc32c::crc32c(&data) != object.crc32c
        {
            return Err(MidgeError::Corruption(format!(
                "committed cloud metadata '{}' does not match its length and checksum",
                object.file_name
            )));
        }
        bodies.insert(object.file_name.clone(), data);
    }
    for required in [files::FORMAT, files::MANIFEST_SNAPSHOT] {
        if !bodies.contains_key(required) {
            return Err(MidgeError::Corruption(format!(
                "committed cloud metadata generation is missing '{required}'"
            )));
        }
    }
    if bodies[files::FORMAT]
        != cntryl_midge_durability::metadata::format::current_format_marker_bytes()
    {
        return Err(MidgeError::CompatibilityError(
            "committed cloud FORMAT differs from the current format".into(),
        ));
    }
    Ok(bodies)
}

pub(super) fn read_selected_object(
    io: &BlockingCloud<'_>,
    object: &cntryl_midge_durability::lease::CloudMetadataObject,
    versions: Option<&mut crate::runtime::prepared_recovery::ObjectVersions>,
) -> MidgeResult<Option<Vec<u8>>> {
    let Some(versions) = versions else {
        return io.get_optional(&object.object_key);
    };
    let Some(version) = io.range_identity(&object.object_key)? else {
        return Ok(None);
    };
    if version.size != object.len {
        return Err(MidgeError::Corruption(format!(
            "committed cloud object '{}' has an invalid length",
            object.file_name
        )));
    }
    versions.insert(object.object_key.clone(), version.clone());
    if version.size == 0 {
        return Ok(Some(Vec::new()));
    }
    io.get_identity_range(&object.object_key, version)
}

fn read_format_10_bodies(
    cloud: &CloudStorage,
    generation: &CloudMetadataGeneration,
    deadline: &OperationDeadline,
    reservation: Option<Arc<ResourceReservation>>,
    mut versions: Option<&mut crate::runtime::prepared_recovery::ObjectVersions>,
) -> MidgeResult<BTreeMap<String, Vec<u8>>> {
    cntryl_midge_durability::lease::cloud::validate_metadata_generation(generation)
        .map_err(|error| MidgeError::Corruption(error.to_string()))?;
    let mut io = BlockingCloud::new(cloud, deadline);
    if let Some(reservation) = reservation {
        io = io.with_reservation(reservation);
    }
    let mut bodies = BTreeMap::new();
    for object in &generation.objects {
        if object.file_name == cntryl_midge_durability::metadata::files::CLOUD_CUT_PROOF {
            continue;
        }
        let missing = || {
            MidgeError::Corruption(format!(
                "committed cloud FORMAT 10 object '{}' is missing",
                object.file_name
            ))
        };
        let data = if let Some(versions) = versions.as_deref_mut() {
            read_selected_object(&io, object, Some(versions))?
        } else {
            io.get_exact_len(&object.object_key, object.len)?
        }
        .ok_or_else(missing)?;
        if u64::try_from(data.len()).unwrap_or(u64::MAX) != object.len
            || crc32c::crc32c(&data) != object.crc32c
        {
            return Err(MidgeError::Corruption(format!(
                "committed cloud FORMAT 10 object '{}' mismatches its identity",
                object.file_name
            )));
        }
        bodies.insert(object.file_name.clone(), data);
    }
    let horizon =
        cntryl_midge_durability::metadata::local_authority::LocalMetadataAuthority::validate_cloud_bodies(&bodies)?;
    if horizon != generation.manifest_horizon {
        return Err(MidgeError::Corruption(
            "cloud FORMAT 10 HEAD differs from the selected manifest horizon".into(),
        ));
    }
    cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::validate_cloud_format_10_bodies(&bodies)?;
    Ok(bodies)
}

pub(crate) fn decode_generation_manifest(
    generation: &CloudMetadataGeneration,
    bodies: &BTreeMap<String, Vec<u8>>,
    deadline: &OperationDeadline,
) -> MidgeResult<Manifest> {
    let manifest = if generation.uses_format_10() {
        use cntryl_midge_durability::metadata::local_authority::{LocalMetadataAuthority, Stream};
        let stream = LocalMetadataAuthority::read_cloud_stream(bodies, Stream::Manifest)?;
        let scope = DeadlineScope::new(*deadline);
        ManifestPersistence::decode_format_10_stream(
            stream.base,
            stream.checkpoint,
            stream.segments,
            Some(&scope),
        )?
    } else {
        decode_manifest_bodies(bodies, deadline)?
    };
    if manifest.edit_checkpoint_id != generation.manifest_horizon {
        return Err(MidgeError::Corruption(format!(
            "committed manifest horizon {} differs from shared pointer horizon {}",
            manifest.edit_checkpoint_id, generation.manifest_horizon
        )));
    }
    Ok(manifest)
}

pub(super) fn decode_manifest_bodies(
    bodies: &BTreeMap<String, Vec<u8>>,
    deadline: &OperationDeadline,
) -> MidgeResult<Manifest> {
    let snapshot = bodies.get(files::MANIFEST_SNAPSHOT).ok_or_else(|| {
        MidgeError::Corruption("metadata publication lacks manifest snapshot".into())
    })?;
    ManifestPersistence::decode_bodies(
        snapshot,
        bodies.get(files::JOURNAL).map(Vec::as_slice),
        &DeadlineScope::new(*deadline),
    )
}

#[derive(Clone, Copy)]
pub(crate) struct CloudMetadataMirrorAuthority<'a> {
    pub(crate) store: &'a dyn LeaderStore,
    pub(crate) holder_id: &'a str,
    pub(crate) writer_epoch: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct CloudMetadataMirrorContext<'a> {
    pub(crate) cloud: &'a CloudStorage,
    pub(crate) fs: &'a dyn cntryl_midge_core::io::Fs,
    pub(crate) publication_lock: &'a crate::runtime::MetadataPublicationLock,
    pub(crate) lock_wait_budget: std::time::Duration,
    pub(crate) deadline: &'a OperationDeadline,
    pub(crate) authority: CloudMetadataMirrorAuthority<'a>,
}

pub(super) fn capture_local_metadata(
    context: &CloudMetadataMirrorContext<'_>,
) -> MidgeResult<BTreeMap<String, Vec<u8>>> {
    if cntryl_midge_durability::metadata::format::is_format_10(context.fs)? {
        return Ok(super::capture_selected_format10_closure(
            context.fs,
            context.publication_lock,
            context.deadline,
        )?
        .bodies);
    }
    let mut local = BTreeMap::new();
    for name in files::CLOUD_MIRRORED {
        if context.deadline.is_expired() {
            return Err(MidgeError::Timeout(
                "metadata capture deadline exhausted".into(),
            ));
        }
        match cntryl_midge_core::io::read_all(context.fs, &FsPath::new(*name)) {
            Ok(bytes) => {
                local.insert((*name).to_string(), bytes.to_vec());
            }
            Err(FsError::NotFound(_)) => {}
            Err(error) => return Err(error.into_midge()),
        }
    }
    if local.get(files::FORMAT)
        != Some(&cntryl_midge_durability::metadata::format::current_format_marker_bytes())
    {
        return Err(MidgeError::Corruption(
            "cannot commit cloud metadata without current FORMAT".into(),
        ));
    }
    Ok(local)
}

#[cfg(test)]
thread_local! {
    static FAMILY_ID_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) struct ManifestSuccessor<'a> {
    candidate: &'a Manifest,
    families: HashMap<u32, &'a ColumnFamilyMeta>,
    scope: DeadlineScope,
    _memory: ResourceReservation,
}

impl<'a> ManifestSuccessor<'a> {
    pub(crate) fn new(
        candidate: &'a Manifest,
        lock: &crate::runtime::MetadataPublicationLock,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Self> {
        let scope = DeadlineScope::new(*deadline);
        scope.check("shared manifest family indexing")?;
        let len = candidate.column_families.len();
        // Allow for the hash table load factor, bucket rounding, and control bytes.
        let bytes = if len == 0 {
            0
        } else {
            len.checked_next_power_of_two()
                .and_then(|buckets| {
                    buckets.checked_mul(2 * size_of::<(u32, &ColumnFamilyMeta)>() + 2)
                })
                .and_then(|bytes| bytes.checked_add(128))
                .ok_or_else(|| {
                    MidgeError::ResourceLimit("family identity index size overflow".into())
                })?
        };
        let memory = lock
            .capture_memory()
            .reserve(bytes, "shared manifest family identity index")?;
        let mut families = HashMap::with_capacity(len);
        for family in &candidate.column_families {
            scope.check("shared manifest family indexing")?;
            #[cfg(test)]
            FAMILY_ID_WORK.set(FAMILY_ID_WORK.get() + 1);
            families.entry(family.id).or_insert(family);
        }
        Ok(Self {
            candidate,
            families,
            scope,
            _memory: memory,
        })
    }

    pub(crate) fn validate(&self, committed: &Manifest) -> MidgeResult<()> {
        self.scope.check("shared manifest successor validation")?;
        if self.candidate.edit_checkpoint_id < committed.edit_checkpoint_id {
            return Err(MidgeError::Fenced(
                "candidate shared manifest regresses the committed journal horizon".into(),
            ));
        }
        self.candidate
            .flush_frontiers()
            .dominates(committed.flush_frontiers())
            .map_err(|error| {
                MidgeError::Fenced(format!(
                    "candidate shared manifest regresses committed family authority: {error}"
                ))
            })?;
        for old in &committed.column_families {
            self.scope
                .check("shared manifest family identity validation")?;
            #[cfg(test)]
            FAMILY_ID_WORK.set(FAMILY_ID_WORK.get() + 1);
            let current = self.families.get(&old.id).ok_or_else(|| {
                MidgeError::Fenced("candidate shared manifest removes a family identity".into())
            })?;
            if current.name != old.name || current.created_at != old.created_at {
                return Err(MidgeError::Fenced(
                    "candidate shared manifest replaces an existing family identity".into(),
                ));
            }
        }
        self.scope.check("shared manifest successor validation")
    }
}

fn verify_unchanged_publication(
    context: &CloudMetadataMirrorContext<'_>,
    previous: &CloudMetadataGeneration,
) -> MidgeResult<()> {
    context
        .authority
        .store
        .validate_epoch_with_timeout(
            context.authority.holder_id,
            context.authority.writer_epoch,
            context.deadline.remaining(),
        )
        .map_err(|error| error.into_validation_error("unchanged metadata publication lease"))?;
    if context
        .authority
        .store
        .read_committed_metadata(context.deadline.remaining())
        .map_err(|error| error.into_validation_error("unchanged metadata pointer readback"))?
        != CloudMetadataHead::Committed(previous.clone())
    {
        return Err(MidgeError::Fenced(
            "shared metadata pointer changed during unchanged publication".into(),
        ));
    }
    Ok(())
}

fn commit_metadata_generation(
    context: &CloudMetadataMirrorContext<'_>,
    previous: Option<&CloudMetadataGeneration>,
    generation: CloudMetadataGeneration,
) -> MidgeResult<()> {
    loop {
        DeadlineScope::new(*context.deadline).check("cloud metadata pointer publication")?;
        match context.authority.store.publish_committed_metadata(
            context.authority.holder_id,
            context.authority.writer_epoch,
            previous,
            generation.clone(),
            context.deadline.remaining(),
        ) {
            Ok(()) => break,
            Err(cntryl_midge_durability::lease::LeaseError::AcquisitionFailed(_)) => {
                // A definite rejection has no unknown write to reconcile.
                // Refresh both authority and identity before retrying the
                // same immutable candidate within its original deadline.
                context
                    .authority
                    .store
                    .validate_epoch_with_timeout(
                        context.authority.holder_id,
                        context.authority.writer_epoch,
                        context.deadline.remaining(),
                    )
                    .map_err(|error| error.into_validation_error("metadata collision lease"))?;
                let current = context
                    .authority
                    .store
                    .read_committed_metadata(context.deadline.remaining())
                    .map_err(|error| error.into_validation_error("metadata collision pointer"))?;
                let expected = previous.map_or(CloudMetadataHead::Uncommitted, |value| {
                    CloudMetadataHead::Committed(value.clone())
                });
                if current != expected {
                    return Err(MidgeError::Fenced(
                        "shared metadata predecessor changed during publication".into(),
                    ));
                }
            }
            Err(error) => {
                return Err(error.into_validation_error("cloud metadata generation publication"))
            }
        }
    }
    let readback = context
        .authority
        .store
        .read_committed_metadata_for_writer(
            context.authority.holder_id,
            context.authority.writer_epoch,
            context.deadline.remaining(),
        )
        .map_err(|error| error.into_validation_error("cloud metadata generation readback"))?;
    if readback != CloudMetadataHead::Committed(generation) {
        return Err(MidgeError::Fenced(
            "shared metadata pointer changed after publication".into(),
        ));
    }
    Ok(())
}

/// The exact predecessor CAS is the shared publication boundary. Staged objects
/// that lose it remain harmless orphans. Durable family frontiers never regress.
pub(crate) fn mirror_control_metadata_within(
    context: CloudMetadataMirrorContext<'_>,
    mut validate_lease: impl FnMut(&OperationDeadline) -> MidgeResult<()>,
) -> MidgeResult<()> {
    let format_10 = cntryl_midge_durability::metadata::format::is_format_10(context.fs)?;
    let mut writer = format_10
        .then(|| {
            context
                .publication_lock
                .lock_format_10_writer(context.deadline.remaining())
        })
        .transpose()?;
    let timeout = if context.lock_wait_budget.is_zero() {
        if context.deadline.is_expired() {
            return Err(MidgeError::Timeout(
                "metadata mirror deadline exhausted before publication lock".into(),
            ));
        }
        std::time::Duration::ZERO
    } else {
        context
            .deadline
            .clamp_nonzero(
                context
                    .lock_wait_budget
                    .min(context.cloud.callback_timeout()),
            )
            .ok_or_else(|| {
                MidgeError::Timeout(
                    "metadata mirror deadline exhausted before publication lock".into(),
                )
            })?
    };
    let mut guard = context.publication_lock.lock_for(timeout).ok_or_else(|| {
        MidgeError::Timeout("metadata mirror timed out acquiring publication lock".into())
    })?;
    mirror_under_lock(
        &context,
        writer.as_deref_mut(),
        &mut guard.cached,
        &mut validate_lease,
    )?;
    if let Some(cached) = &guard.cached {
        let generation = cached.generation.clone();
        super::metadata_retention::collect_after_commit(
            &context,
            &generation,
            &mut guard.retention,
            writer.as_deref(),
        );
    }
    Ok(())
}

/// `uncached` asks the store itself, after a switch that may have moved the
/// pointer without the writer learning of it.
fn selected_generation(
    context: &CloudMetadataMirrorContext<'_>,
    uncached: bool,
) -> MidgeResult<Option<CloudMetadataGeneration>> {
    let store = context.authority.store;
    let head = if uncached {
        store.read_committed_metadata(context.deadline.remaining())
    } else {
        store.read_committed_metadata_for_writer(
            context.authority.holder_id,
            context.authority.writer_epoch,
            context.deadline.remaining(),
        )
    };
    match head.map_err(|error| error.into_validation_error("cloud metadata pointer read"))? {
        CloudMetadataHead::Committed(generation) => Ok(Some(generation)),
        CloudMetadataHead::Uncommitted => Ok(None),
        CloudMetadataHead::MissingLease => Err(MidgeError::Fenced(
            "cloud metadata lease disappeared before publication".into(),
        )),
    }
}

fn mirror_under_lock(
    context: &CloudMetadataMirrorContext<'_>,
    writer: Option<&mut super::Format10Writer>,
    cache: &mut Option<MetadataMirrorCache>,
    validate_lease: &mut impl FnMut(&OperationDeadline) -> MidgeResult<()>,
) -> MidgeResult<()> {
    validate_lease(context.deadline)?;
    context
        .authority
        .store
        .validate_metadata_epoch_with_timeout(
            context.authority.holder_id,
            context.authority.writer_epoch,
            context.deadline.remaining(),
        )
        .map_err(|error| error.into_validation_error("metadata publication lease"))?;
    let mut previous = selected_generation(context, false)?;
    if let Some(writer) = writer {
        while writer.settle_unanswered(context, previous.as_ref())? {
            validate_lease(context.deadline)?;
            previous = selected_generation(context, true)?;
        }
        return mirror_format10_under_lock(
            context,
            writer,
            cache,
            previous.as_ref(),
            validate_lease,
        );
    }
    let local = capture_local_metadata(context)?;
    let candidate = decode_manifest_bodies(&local, context.deadline)?;
    let cached = cache.as_ref().filter(|cached| {
        previous
            .as_ref()
            .is_some_and(|generation| cached.matches(generation, context.authority.writer_epoch))
    });
    let old_bodies = previous
        .as_ref()
        .filter(|_| cached.is_none())
        .map(|generation| {
            read_committed_metadata_bodies_within(context.cloud, generation, context.deadline)
        })
        .transpose()?;
    if let Some(previous) = previous.as_ref() {
        if validate_cached_successor(
            context,
            previous,
            &candidate,
            &local,
            cached,
            old_bodies.as_ref(),
        )? {
            verify_unchanged_publication(context, previous)?;
            *cache = Some(MetadataMirrorCache::new(
                (*previous).clone(),
                context.authority.writer_epoch,
                candidate,
                &local,
            ));
            return Ok(());
        }
    }
    let id = previous
        .as_ref()
        .map_or(Some(SharedGenerationId::FIRST), |generation| {
            generation.id.checked_next()
        })
        .ok_or_else(|| {
            MidgeError::ResourceLimit("shared metadata generation ordinal exhausted".into())
        })?;
    let objects = super::metadata_chain::publish(
        context,
        &local,
        previous.as_ref(),
        old_bodies.as_ref(),
        cached.map(|cached| &cached.fingerprints),
        id,
    )?;
    let generation = CloudMetadataGeneration {
        id,
        manifest_horizon: candidate.edit_checkpoint_id,
        objects,
    };
    validate_lease(context.deadline)?;
    commit_metadata_generation(context, previous.as_ref(), generation.clone())?;
    *cache = Some(MetadataMirrorCache::new(
        generation,
        context.authority.writer_epoch,
        candidate,
        &local,
    ));
    Ok(())
}

fn mirror_format10_under_lock(
    context: &CloudMetadataMirrorContext<'_>,
    writer: &mut super::Format10Writer,
    cache: &mut Option<MetadataMirrorCache>,
    previous: Option<&CloudMetadataGeneration>,
    validate_lease: &mut impl FnMut(&OperationDeadline) -> MidgeResult<()>,
) -> MidgeResult<()> {
    let captured = super::capture_selected_format10_closure(
        context.fs,
        context.publication_lock,
        context.deadline,
    )?;
    let stream = cntryl_midge_durability::metadata::local_authority::LocalMetadataAuthority::read_cloud_stream(
        &captured.bodies,
        cntryl_midge_durability::metadata::local_authority::Stream::Manifest,
    )?;
    let scope = DeadlineScope::new(*context.deadline);
    let candidate = ManifestPersistence::decode_format_10_stream(
        stream.base,
        stream.checkpoint,
        stream
            .segments
            .iter()
            .map(|(first, last, payload)| (*first, *last, *payload)),
        Some(&scope),
    )?;
    if candidate.edit_checkpoint_id != captured.horizon {
        return Err(MidgeError::Corruption(
            "captured FORMAT 10 HEAD differs from its decoded manifest horizon".into(),
        ));
    }
    let cached = cache.as_ref().filter(|cached| {
        previous
            .is_some_and(|generation| cached.matches(generation, context.authority.writer_epoch))
    });
    let old_bodies = previous
        .filter(|_| cached.is_none())
        .map(|generation| {
            read_committed_metadata_bodies_within(context.cloud, generation, context.deadline)
        })
        .transpose()?;
    if let Some(previous) = previous {
        if validate_cached_successor(
            context,
            previous,
            &candidate,
            &captured.bodies,
            cached,
            old_bodies.as_ref(),
        )? {
            verify_unchanged_publication(context, previous)?;
            *cache = Some(MetadataMirrorCache::new(
                previous.clone(),
                context.authority.writer_epoch,
                candidate,
                &captured.bodies,
            ));
            return Ok(());
        }
    }

    let id = previous
        .map_or(Some(SharedGenerationId::FIRST), |generation| {
            generation.id.checked_next()
        })
        .ok_or_else(|| {
            MidgeError::ResourceLimit("shared metadata generation ordinal exhausted".into())
        })?;
    let publication_id = uuid::Uuid::new_v4();
    if let Some(previous) = previous {
        super::metadata_retention::reclaim_format10_stages(context, previous, Some(writer))?;
    }
    let (horizon, objects) = super::publish_format10_closure(
        context.cloud,
        context.deadline,
        publication_id,
        context.authority.writer_epoch,
        &captured.bodies,
        None,
        &captured.reservation,
    )?;
    if horizon != candidate.edit_checkpoint_id {
        return Err(MidgeError::Corruption(
            "captured FORMAT 10 HEAD differs from its decoded manifest horizon".into(),
        ));
    }
    validate_lease(context.deadline)?;
    let generation = CloudMetadataGeneration {
        id,
        manifest_horizon: horizon,
        objects,
    };
    writer.begin_switch(publication_id, previous, &generation);
    commit_metadata_generation(context, previous, generation.clone())?;
    writer.finish_switch(context);
    *cache = Some(MetadataMirrorCache::new(
        generation,
        context.authority.writer_epoch,
        candidate,
        &captured.bodies,
    ));
    Ok(())
}

fn validate_cached_successor(
    context: &CloudMetadataMirrorContext<'_>,
    previous: &CloudMetadataGeneration,
    candidate: &Manifest,
    local: &BTreeMap<String, Vec<u8>>,
    cached: Option<&MetadataMirrorCache>,
    old_bodies: Option<&BTreeMap<String, Vec<u8>>>,
) -> MidgeResult<bool> {
    let successor = ManifestSuccessor::new(candidate, context.publication_lock, context.deadline)?;
    if let Some(cached) = cached {
        successor.validate(&cached.manifest)?;
        Ok(cached.unchanged(local))
    } else {
        let committed = decode_generation_manifest(
            previous,
            old_bodies.expect("uncached predecessor loaded"),
            context.deadline,
        )?;
        successor.validate(&committed)?;
        Ok(old_bodies == Some(local))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_reject_unreferenced_cloud_object_when_descriptor_exceeds_selected_head(
    ) -> MidgeResult<()> {
        // Arrange: upload a real v10 closure and verify it through the same
        // bounded, identity-aware reader used during provider recovery.
        use cntryl_midge_durability::lease::CloudMetadataObject;
        use cntryl_midge_durability::metadata::{codec, local_authority::LocalMetadataAuthority};
        use cntryl_midge_storage::StoragePrecondition;

        let root: Arc<dyn cntryl_midge_core::io::Fs> =
            Arc::new(cntryl_midge_core::io::MockFs::new());
        let manifest = codec::encode(codec::MANIFEST, &Manifest::default())?;
        let local =
            LocalMetadataAuthority::initialize(Arc::clone(&root), "test-cut", &manifest, b"[]")?;
        let cloud = CloudStorage::new(
            Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new()),
            "format-ten".into(),
        );
        let deadline = OperationDeadline::from_budget(std::time::Duration::from_secs(5));
        let io = BlockingCloud::new(&cloud, &deadline);
        let operation_id = uuid::Uuid::new_v4();
        let put = |file_name: String, data: Vec<u8>| {
            let object = CloudMetadataObject {
                object_key: format!("metadata/generations/{operation_id}/{file_name}"),
                file_name,
                len: data.len() as u64,
                crc32c: crc32c::crc32c(&data),
            };
            io.put_with_precondition(&object.object_key, data, &StoragePrecondition::IfAbsent)?;
            Ok::<_, MidgeError>(object)
        };
        let mut objects = vec![put(
            files::FORMAT.into(),
            b"midge-format-version=10\n".to_vec(),
        )?];
        let selected = LocalMetadataAuthority::selected_relative_paths_from(root.as_ref())?;
        assert_eq!(selected, local.selected_relative_paths());
        for name in selected {
            let bytes = cntryl_midge_core::io::read_all(root.as_ref(), &FsPath::new(&name))
                .map_err(cntryl_midge_core::io::FsError::into_midge)?;
            objects.push(put(name, bytes.to_vec())?);
        }
        let mut descriptor = CloudMetadataGeneration {
            id: SharedGenerationId::FIRST,
            manifest_horizon: 0,
            objects,
        };
        assert_eq!(
            read_committed_metadata_bodies_within(&cloud, &descriptor, &deadline)?.len(),
            4
        );
        descriptor.objects.push(put(
            "metadata/generations/test-cut/manifest/00000000000000000002-00000000000000000001-00000000000000000001.seg".into(),
            b"unselected metadata".to_vec(),
        )?);

        // Act
        let result = read_committed_metadata_bodies_within(&cloud, &descriptor, &deadline);

        // Assert
        assert!(matches!(
            result,
            Err(MidgeError::Corruption(message)) if message.contains("objects selected by HEAD")
        ));
        Ok(())
    }
    use cntryl_midge_core::io::Fs;
    use cntryl_midge_durability::lease::fs_leader_store::FsLeaderStore;

    mod retirement_admission;

    #[test]
    fn should_release_discarded_inventory_storage_when_reducing_to_authority() {
        // Arrange
        let mut manifest = Manifest::default();
        manifest
            .apply_edit(
                &cntryl_midge_durability::metadata::ManifestEdit::CreateColumnFamily {
                    id: 1,
                    name: "retired-family".into(),
                    created_at: 7,
                },
            )
            .unwrap();
        for sequence in 1..=64 {
            manifest
                .files
                .push(cntryl_midge_durability::metadata::FileMeta {
                    name: cntryl_midge_core::cloud_layout::file_name(1, 0, sequence),
                    cf_id: 1,
                    ..cntryl_midge_durability::metadata::FileMeta::default()
                });
            let retired = cntryl_midge_durability::metadata::FileMeta {
                name: cntryl_midge_core::cloud_layout::file_name(0, 0, sequence),
                ..cntryl_midge_durability::metadata::FileMeta::default()
            };
            manifest.retired_ssts.insert(retired.name.clone(), retired);
        }
        manifest
            .apply_edit(
                &cntryl_midge_durability::metadata::ManifestEdit::DropColumnFamilyAt {
                    id: 1,
                    drop_sequence: 9,
                    dropped_sst_names: manifest
                        .files
                        .iter()
                        .map(|file| file.name.clone())
                        .collect(),
                },
            )
            .unwrap();
        manifest.next_sst_seqs.insert(1, 65);
        manifest.edit_checkpoint_id = 17;
        manifest.validate_persisted().unwrap();
        let frontiers = manifest.flush_frontiers().clone();

        // Act
        reduce_to_authority(&mut manifest);

        // Assert: authority survives while the discarded inventories release
        // their backing allocations rather than retaining zero-length capacity.
        assert_eq!(manifest.files.capacity(), 0);
        assert_eq!(manifest.retired_ssts.capacity(), 0);
        assert_eq!(manifest.next_sst_seqs.capacity(), 0);
        assert_eq!(manifest.column_families[0].dropped_sst_names.capacity(), 0);
        assert_eq!(manifest.edit_checkpoint_id, 17);
        assert_eq!(manifest.flush_frontiers(), &frontiers);
        assert_eq!(manifest.column_families[0].name, "retired-family");
        assert!(manifest.column_families[0].deleted_at.is_some());
    }

    struct Fixture {
        directory: tempfile::TempDir,
        fs: Arc<dyn Fs>,
        cloud: Arc<CloudStorage>,
        store: Arc<FsLeaderStore>,
        lock: crate::runtime::MetadataPublicationLock,
    }

    impl Fixture {
        fn new() -> Self {
            Self::with_cloud(Arc::new(CloudStorage::with_mock()))
        }

        fn with_cloud(cloud: Arc<CloudStorage>) -> Self {
            let directory = tempfile::tempdir().unwrap();
            let fs = cntryl_midge_core::io::real::test_root(directory.path());
            cntryl_midge_durability::metadata::ensure_or_create_format_marker(
                &fs,
                directory.path(),
            )
            .unwrap();
            ManifestPersistence::save_with_fs(&fs, &Manifest::default()).unwrap();
            let store = Arc::new(FsLeaderStore::new(
                Arc::clone(&fs),
                cntryl_midge_durability::lease::LeaseClock::default(),
            ));
            store.acquire_leadership("writer").unwrap();
            Self {
                directory,
                fs,
                cloud,
                store,
                lock: crate::runtime::MetadataPublicationLock::default(),
            }
        }
        fn mirror(&self) -> MidgeResult<()> {
            mirror_control_metadata_within(
                CloudMetadataMirrorContext {
                    cloud: &self.cloud,
                    fs: self.fs.as_ref(),
                    publication_lock: &self.lock,
                    lock_wait_budget: std::time::Duration::from_secs(5),
                    deadline: &OperationDeadline::from_budget(std::time::Duration::from_secs(5)),
                    authority: CloudMetadataMirrorAuthority {
                        store: self.store.as_ref(),
                        holder_id: "writer",
                        writer_epoch: 1,
                    },
                },
                |_| Ok(()),
            )
        }
        fn generation(&self) -> CloudMetadataGeneration {
            let CloudMetadataHead::Committed(generation) = self
                .store
                .read_committed_metadata(std::time::Duration::from_secs(5))
                .unwrap()
            else {
                panic!("committed pointer required")
            };
            generation
        }
    }

    #[test]
    fn should_reuse_generation_when_control_bodies_are_unchanged() {
        // Arrange
        let fixture = Fixture::new();
        fixture.mirror().unwrap();
        let previous = fixture.generation();
        // Act
        fixture.mirror().unwrap();
        // Assert
        assert_eq!(fixture.generation(), previous);
        assert_eq!(previous.id, SharedGenerationId::FIRST);
    }

    #[test]
    fn should_publish_only_the_selected_format10_closure_before_pointer_cas() -> MidgeResult<()> {
        // Arrange: replace the local metadata authority with a validated
        // FORMAT 10 HEAD and immutable manifest/intent bases.
        let fixture = Fixture::new();
        let manifest = cntryl_midge_durability::metadata::codec::encode(
            cntryl_midge_durability::metadata::codec::MANIFEST,
            &Manifest::default(),
        )?;
        cntryl_midge_durability::metadata::local_authority::LocalMetadataAuthority::initialize(
            Arc::clone(&fixture.fs),
            "runtime-selected-generation",
            &manifest,
            b"[]",
        )?;
        cntryl_midge_core::io::staging::stage_bytes_typed(
            &fixture.fs,
            &FsPath::new("FORMAT.tmp"),
            &FsPath::new(files::FORMAT),
            b"midge-format-version=10\n",
            || Ok(()),
        )?;

        // Act: exercise the production mirror, conditional pointer CAS and
        // committed-body reader.
        fixture.mirror()?;
        let selected = fixture.generation();
        let bodies = read_committed_metadata_bodies_within(
            &fixture.cloud,
            &selected,
            &OperationDeadline::from_budget(std::time::Duration::from_secs(5)),
        )?;

        // Assert: exactly FORMAT, HEAD and the two HEAD-selected bases were
        // uploaded and selected. A second mirror reuses the same pointer.
        assert!(selected.uses_format_10());
        assert_eq!(selected.manifest_horizon, 0);
        assert_eq!(selected.objects.len(), 4);
        assert_eq!(bodies.len(), 4);
        assert_eq!(bodies[files::FORMAT], b"midge-format-version=10\n".to_vec());
        assert!(bodies.contains_key("metadata/HEAD"));
        assert!(
            bodies.contains_key("metadata/generations/runtime-selected-generation/manifest/base")
        );
        assert!(bodies.contains_key("metadata/generations/runtime-selected-generation/intent/base"));
        for object in &selected.objects {
            let (publication, suffix) = object
                .object_key
                .strip_prefix("metadata/generations/")
                .and_then(|path| path.split_once('/'))
                .expect("canonical immutable key");
            assert!(uuid::Uuid::parse_str(publication)
                .is_ok_and(|parsed| parsed.to_string() == publication));
            assert_eq!(suffix, object.file_name);
        }
        fixture.mirror()?;
        assert_eq!(fixture.generation(), selected);
        Ok(())
    }

    #[test]
    fn should_recover_control_files_when_versioned_suffix_edits_cross_checkpoint_limit() {
        // Arrange
        let fixture = Fixture::new();
        fixture.mirror().unwrap();

        // Act
        for sequence in 1..=20 {
            cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::save_with_fs(
                &fixture.fs,
                &[
                    cntryl_midge_durability::metadata::intent::IntentLogEntry::SeqnoAllocated {
                        seqno: sequence,
                        cf_id: 0,
                    },
                ],
            )
            .unwrap();
            fixture.mirror().unwrap();
            assert!(
                fixture.generation().objects.len()
                    <= cntryl_midge_durability::metadata::cloud_manifest::MAX_CHAIN_OBJECTS
            );
        }
        let generation = fixture.generation();
        let bodies = read_committed_metadata_bodies_within(
            &fixture.cloud,
            &generation,
            &OperationDeadline::from_budget(std::time::Duration::from_secs(5)),
        )
        .unwrap();

        // Assert: the bounded pointer closure reconstructs exact local bytes,
        // including intent suffixes and a reset to a standalone snapshot.
        assert!(super::super::metadata_chain::is_chain(&generation));
        assert!(generation.objects.len() < 16);
        assert_eq!(
            bodies[files::MANIFEST_SNAPSHOT],
            cntryl_midge_core::io::read_all(
                fixture.fs.as_ref(),
                &FsPath::new(files::MANIFEST_SNAPSHOT)
            )
            .unwrap()
        );
        assert_eq!(
            bodies[files::INTENT_LOG],
            cntryl_midge_core::io::read_all(fixture.fs.as_ref(), &FsPath::new(files::INTENT_LOG))
                .unwrap()
        );
    }

    #[test]
    fn should_ignore_uncommitted_high_ordinal_when_loading_cloud_manifest() {
        // Arrange
        let fixture = Fixture::new();
        fixture.mirror().unwrap();
        let committed = fixture.generation();
        let deadline = OperationDeadline::from_budget(std::time::Duration::from_secs(5));
        let context = CloudMetadataMirrorContext {
            cloud: &fixture.cloud,
            fs: fixture.fs.as_ref(),
            publication_lock: &fixture.lock,
            lock_wait_budget: std::time::Duration::from_secs(5),
            deadline: &deadline,
            authority: CloudMetadataMirrorAuthority {
                store: fixture.store.as_ref(),
                holder_id: "writer",
                writer_epoch: 1,
            },
        };
        let local = capture_local_metadata(&context).unwrap();
        // Upload a valid independent snapshot without selecting it in authority.
        super::super::metadata_chain::publish(
            &context,
            &local,
            None,
            None,
            None,
            SharedGenerationId::new(99).unwrap(),
        )
        .unwrap();

        // Act
        let bodies =
            read_committed_metadata_bodies_within(&fixture.cloud, &fixture.generation(), &deadline)
                .unwrap();

        // Assert
        assert_eq!(fixture.generation(), committed);
        assert_eq!(bodies, local);
    }

    #[test]
    fn should_advance_shared_ordinal_when_metadata_changes_without_a_journal_edit() {
        // Arrange
        let fixture = Fixture::new();
        fixture.mirror().unwrap();
        let previous = fixture.generation();
        cntryl_midge_core::io::staging::stage_bytes(
            &fixture.fs,
            &FsPath::new("intent.tmp"),
            &FsPath::new(files::INTENT_LOG),
            b"{}",
            MidgeError::Internal,
        )
        .unwrap();
        // Act
        fixture.mirror().unwrap();
        // Assert
        let current = fixture.generation();
        assert_eq!(current.id, previous.id.checked_next().unwrap());
        assert_eq!(current.manifest_horizon, previous.manifest_horizon);
    }

    #[test]
    fn should_load_retirement_frontiers_only_from_the_committed_shared_bodies() {
        // Arrange
        let fixture = Fixture::new();
        fixture.mirror().unwrap();
        fixture
            .fs
            .remove_file(&FsPath::new(files::MANIFEST_SNAPSHOT))
            .unwrap();
        let snapshot = SharedMetadataSnapshot::new(
            Arc::clone(&fixture.cloud),
            ResourceBudget::new(1024 * 1024),
            fixture.store.clone(),
            "writer".into(),
            1,
            fixture.lock.clone(),
        );
        // Act
        let authority = snapshot
            .committed_retirement_authority_within(&OperationDeadline::from_budget(
                std::time::Duration::from_secs(5),
            ))
            .unwrap();
        // Assert
        assert_eq!(authority.generation_id(), SharedGenerationId::FIRST);
        assert_eq!(
            authority.frontiers().get(0).unwrap(),
            cntryl_midge_durability::metadata::frontiers::FamilyFrontier::Live {
                through_sequence: 0
            }
        );
    }

    #[test]
    fn should_not_grant_retirement_authority_without_a_shared_publication() {
        // Arrange
        let fixture = Fixture::new();
        let snapshot = SharedMetadataSnapshot::new(
            Arc::clone(&fixture.cloud),
            ResourceBudget::new(1024 * 1024),
            fixture.store.clone(),
            "writer".into(),
            1,
            fixture.lock.clone(),
        );
        // Act
        let result = snapshot.committed_retirement_authority_within(
            &OperationDeadline::from_budget(std::time::Duration::from_secs(5)),
        );
        // Assert
        assert!(matches!(result, Err(MidgeError::Corruption(_))));
    }

    fn manifest_at(through: u64, horizon: u64) -> Manifest {
        let mut value = serde_json::to_value(Manifest::default()).unwrap();
        value["flushed_through"][0]["through_sequence"] = through.into();
        value["edit_checkpoint_id"] = horizon.into();
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn should_refuse_regressed_frontiers_even_when_local_journal_horizon_is_greater() {
        // Arrange
        let fixture = Fixture::new();
        ManifestPersistence::save_with_fs(&fixture.fs, &manifest_at(40, 10)).unwrap();
        fixture.mirror().unwrap();
        let previous = fixture.generation();
        ManifestPersistence::save_with_fs(&fixture.fs, &manifest_at(20, 15)).unwrap();
        // Act
        let result = fixture.mirror();
        // Assert
        assert!(matches!(result, Err(MidgeError::Fenced(_))));
        assert_eq!(fixture.generation(), previous);
    }

    #[test]
    fn should_refuse_regressed_manifest_horizon_when_frontiers_are_unchanged() {
        // Arrange
        let fixture = Fixture::new();
        ManifestPersistence::save_with_fs(&fixture.fs, &manifest_at(40, 10)).unwrap();
        fixture.mirror().unwrap();
        let previous = fixture.generation();
        ManifestPersistence::save_with_fs(&fixture.fs, &manifest_at(40, 9)).unwrap();
        // Act
        let result = fixture.mirror();
        // Assert
        assert!(matches!(result, Err(MidgeError::Fenced(_))));
        assert_eq!(fixture.generation(), previous);
    }

    #[test]
    fn should_order_takeover_publications_independently_of_discarded_local_journal_ids() {
        // Arrange: successor hydrates shared horizon10; predecessor's unpublished
        // local edits11..15 do not become the shared publication clock.
        let fixture = Fixture::new();
        ManifestPersistence::save_with_fs(&fixture.fs, &manifest_at(40, 10)).unwrap();
        fixture.mirror().unwrap();
        let previous = fixture.generation();
        ManifestPersistence::save_with_fs(&fixture.fs, &manifest_at(50, 15)).unwrap();
        let successor = fixture.store.acquire_leadership("successor").unwrap();
        ManifestPersistence::save_with_fs(&fixture.fs, &manifest_at(45, 11)).unwrap();
        // Act
        mirror_control_metadata_within(
            CloudMetadataMirrorContext {
                cloud: &fixture.cloud,
                fs: fixture.fs.as_ref(),
                publication_lock: &fixture.lock,
                lock_wait_budget: std::time::Duration::from_secs(5),
                deadline: &OperationDeadline::from_budget(std::time::Duration::from_secs(5)),
                authority: CloudMetadataMirrorAuthority {
                    store: fixture.store.as_ref(),
                    holder_id: "successor",
                    writer_epoch: successor.epoch,
                },
            },
            |_| Ok(()),
        )
        .unwrap();
        // Assert
        let current = fixture.generation();
        assert_eq!(current.id, previous.id.checked_next().unwrap());
        assert_eq!(current.manifest_horizon, 11);
        assert!(fixture.mirror().is_err());
    }

    #[test]
    fn should_reject_hydration_before_writing_cache_when_catalog_retired_with_a_newer_generation() {
        // Arrange
        let fixture = Fixture::new();
        fixture.mirror().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let root = cntryl_midge_core::io::real::test_root(cache.path());
        // Act
        let result =
            crate::runtime::cloud_startup::CloudStartupRecovery::hydrate_cloud_metadata_within(
                &fixture.cloud,
                fixture.store.as_ref(),
                &root,
                cache.path(),
                cntryl_midge_durability::RecoveryPolicy::Salvage,
                SharedGenerationId::FIRST.checked_next().unwrap(),
                &DeadlineScope::new(OperationDeadline::from_budget(
                    std::time::Duration::from_secs(5),
                )),
            );
        // Assert
        assert!(matches!(result, Err(MidgeError::RecoveryFailed(_))));
        assert!(!root.exists(&FsPath::new(files::FORMAT)).unwrap());
        assert!(!root.exists(&FsPath::new(files::MANIFEST_SNAPSHOT)).unwrap());
    }
}
