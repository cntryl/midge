//! Remote binding requires a provider generation that can be pinned on every
//! range. An opaque `ETag` alone supplies no immutable content proof.
use super::{fingerprint, invalid, MidgeResult, ReadMemory, Reader, TableId, VerifiedTable};
use cntryl_midge_core::common::{
    resource_budget::ResourceReservation, OperationDeadline, DEFAULT_STORAGE_IO_TIMEOUT,
};
use cntryl_midge_core::io::{traits::ReadObserver, Fs};
use cntryl_midge_core::MidgeError;
use cntryl_midge_storage::cloud::{BlockingCloud, CloudStorage, ObjectMetadata};
use cntryl_midge_storage::remote_block_cache::RemoteBlockCache;
use cntryl_midge_storage::remote_sst::RemoteSstFs;
use cntryl_midge_storage::{
    StorageBackend, StorageFileUpload, StorageWriteReceipt, FILE_UPLOAD_PART_BYTES,
};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::sync::{Arc, Weak};

const DIGEST_WINDOW: usize = 64 * 1024;
const PREFERRED_READBACK_WINDOW: usize = 1024 * 1024;
/// The end of a table, which every reader opens first.
const READ_PROBE: u64 = 4 * 1024;
const REQUEST_WORKSPACE: usize = 1024 * 1024;

/// Memory for a multipart upload, whatever the size of the table.
fn part_workspace(cloud: &CloudStorage) -> usize {
    FILE_UPLOAD_PART_BYTES
        .saturating_mul(1 + cloud.write_payload_copies())
        .saturating_add(REQUEST_WORKSPACE)
}

/// The largest compaction output that `pool` can upload while merge readers
/// and the output writer hold the rest of it.
pub(in crate::selection) fn output_limit(cloud: &CloudStorage, pool: usize) -> usize {
    if cloud.supports_file_upload() && pool >= part_workspace(cloud).saturating_mul(2) {
        return usize::MAX;
    }
    (pool.saturating_sub(REQUEST_WORKSPACE) / (WHOLE_BODY_COPIES * 4)).max(1)
}

/// Leave room for the frozen inputs, writer workspace, and other activity
/// sharing the engine budget. A whole body needs up to three copies.
pub(in crate::selection) fn flush_output_limit(cloud: &CloudStorage, pool: usize) -> usize {
    if cloud.supports_file_upload() && pool >= part_workspace(cloud).saturating_mul(2) {
        return usize::MAX;
    }
    let whole = (pool / (WHOLE_BODY_COPIES * 4)).max(1);
    if cloud.supports_file_upload() {
        whole.min(FILE_UPLOAD_PART_BYTES)
    } else {
        whole
    }
}

/// The local read, the request body and a possible receipt readback.
const WHOLE_BODY_COPIES: usize = 3;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Version {
    generation: cntryl_midge_storage::ObjectGeneration,
    etag: String,
    // Generations are scoped to a provider and key. Only a full content
    // check on this handle can authorize the fast path for a new output.
    #[serde(skip)]
    issuer: Weak<CloudStorage>,
    // Counts this process's readers. A conditional create starts it, and so
    // does installing a writer: earlier readers belong to a fenced owner.
    // Other decoded generations may have readers that we cannot see.
    #[serde(skip)]
    readers: Option<Arc<()>>,
}

// The transient issuer is never part of the persisted provider identity.
impl PartialEq for Version {
    fn eq(&self, other: &Self) -> bool {
        self.generation == other.generation && self.etag == other.etag
    }
}

impl Eq for Version {}

impl Version {
    pub(super) fn valid(&self) -> bool {
        self.generation.is_immutable() && self.etag.len() <= 1024
    }

    fn from_head(head: &ObjectMetadata) -> MidgeResult<Self> {
        let generation = head
            .generation
            .clone()
            .ok_or_else(crate::selection::unversioned)?;
        let version = Self {
            generation,
            etag: head.etag.clone(),
            issuer: Weak::new(),
            readers: None,
        };
        if !version.valid() {
            return Err(crate::selection::unversioned());
        }
        Ok(version)
    }
}

/// Why a table was not uploaded and bound.
pub(in crate::selection) struct UploadFailure {
    pub(in crate::selection) error: MidgeError,
    /// The provider confirmed the object, and only its check failed.
    pub(in crate::selection) stored: bool,
}

impl UploadFailure {
    /// Keep an object with the wrong content for diagnosis.
    fn stored(error: MidgeError) -> Self {
        let stored = !matches!(error, MidgeError::Corruption(_));
        Self { error, stored }
    }
}

impl From<MidgeError> for UploadFailure {
    fn from(error: MidgeError) -> Self {
        let stored = false;
        Self { error, stored }
    }
}

impl TableId {
    #[must_use]
    pub fn remote_key(self) -> String {
        format!("sst/{}", self.name())
    }
}

pub struct RemoteView {
    id: TableId,
    fs: RemoteSstFs,
    readers: Option<Arc<()>>,
}

impl RemoteView {
    // The owned handle keeps the provider's immutable generation and uses a
    // conditional range for every miss, including after reader eviction.
    pub(in crate::selection) fn into_pin(
        self,
        observer: Option<Arc<dyn ReadObserver>>,
    ) -> MidgeResult<super::PinnedTable> {
        self.into_pin_with(None, observer)
    }

    pub(in crate::selection) fn into_compaction_pin(
        mut self,
        deadline: OperationDeadline,
        charge: ResourceReservation,
        observer: Option<Arc<dyn ReadObserver>>,
    ) -> MidgeResult<super::PinnedTable> {
        self.fs = self.fs.with_deadline(deadline);
        self.into_pin_with(Some(Arc::new(charge)), observer)
    }

    fn into_pin_with(
        self,
        charge: Option<Arc<ResourceReservation>>,
        observer: Option<Arc<dyn ReadObserver>>,
    ) -> MidgeResult<super::PinnedTable> {
        let instrumented_fs = observer.and_then(|observer| self.fs.with_read_observer(observer));
        let file: Box<dyn super::ReadFile> = super::open_persistent_handle(
            instrumented_fs.as_deref().unwrap_or(&self.fs),
            &super::FsPath::new(self.id.name()),
            super::OpenOptions::READ_ONLY,
        )
        .map_err(super::FsError::into_midge)?;
        Ok(super::PinnedTable {
            file: Arc::from(file),
            id: self.id,
            _compaction: charge,
            _remote_read: self.readers,
        })
    }

    #[must_use]
    pub fn with_block_cache(mut self, cache: Arc<RemoteBlockCache>) -> Self {
        self.fs = self.fs.with_block_cache(cache);
        self
    }

    /// # Errors
    /// Refuses a changed generation, failed read or invalid V12 tail.
    pub fn reader(&self, memory: ReadMemory) -> MidgeResult<Reader<'_>> {
        Reader::open(
            self.id.file(&self.fs)?,
            self.id.table,
            self.id.family,
            memory,
        )
    }
}

impl VerifiedTable {
    /// Compare the checked V12 identity and bytes across local and remote
    /// bindings. This does not establish a provider generation.
    #[must_use]
    pub fn same_content(&self, other: &Self) -> bool {
        self.id == other.id
            && self.length == other.length
            && self.digest == other.digest
            && self.max_sequence == other.max_sequence
    }

    pub(in crate::selection) fn upload_and_bind(
        self,
        local: &dyn Fs,
        cloud: &Arc<CloudStorage>,
        deadline: &OperationDeadline,
        memory: &super::ResourceBudget,
    ) -> Result<Self, UploadFailure> {
        let receipt = self.upload(local, cloud, deadline, memory)?;
        let mut table = self
            .bind_uploaded(receipt.as_ref(), cloud, deadline, &memory.clone().into())
            .map_err(UploadFailure::stored)?;
        if let Some(version) = &mut table.remote {
            version.readers = Some(Arc::new(()));
        }
        Ok(table)
    }

    /// Checks the local bytes against the digest, then uploads them. The
    /// caller reads the object back unless the provider returns a receipt.
    fn upload(
        &self,
        local: &dyn Fs,
        cloud: &CloudStorage,
        deadline: &OperationDeadline,
        memory: &super::ResourceBudget,
    ) -> Result<Option<StorageWriteReceipt>, UploadFailure> {
        if cloud.supports_file_upload() && self.length > FILE_UPLOAD_PART_BYTES as u64 {
            return Ok(self.upload_parts(local, cloud, deadline, memory)?);
        }
        let length = usize::try_from(self.length).map_err(|_| invalid("V12 upload extent"))?;
        // A late callback retains its charge.
        let charge =
            memory.reserve(length.saturating_mul(WHOLE_BODY_COPIES), "cloud V12 upload")?;
        let file = self.id.file(local)?;
        if file.len().map_err(super::FsError::into_midge)? != self.length {
            return Err(invalid("V12 length changed before upload").into());
        }
        let bytes = file
            .read_at(0, self.length)
            .map_err(super::FsError::into_midge)?;
        if bytes.len() != length || crate::selection::digest(&bytes) != self.digest {
            return Err(invalid("V12 bytes changed before upload").into());
        }
        cntryl_midge_core::failpoints::fail_point!("midge::cloud::inject_fail_sst_upload", |_| {
            Err(
                cntryl_midge_core::MidgeError::Io(std::io::Error::other("cloud SST upload failed"))
                    .into(),
            )
        });
        BlockingCloud::new(cloud, deadline)
            .with_reservation(Arc::new(charge))
            .put_immutable_owned(&self.id.remote_key(), bytes.into())
            .map_err(|error| match error {
                // The write itself has no answer, so a copy may still arrive.
                MidgeError::OutcomeUnknown(_) => {
                    crate::selection::objects::unselected_error(error).into()
                }
                error => UploadFailure::stored(error),
            })
    }

    /// [`Self::upload`] with memory bounded by the part size.
    fn upload_parts(
        &self,
        local: &dyn Fs,
        cloud: &CloudStorage,
        deadline: &OperationDeadline,
        memory: &super::ResourceBudget,
    ) -> MidgeResult<Option<StorageWriteReceipt>> {
        let charge = memory.reserve(part_workspace(cloud), "cloud V12 multipart upload")?;
        let file = super::open_persistent_handle(
            local,
            &super::FsPath::new(self.id.name()),
            super::OpenOptions::READ_ONLY,
        )
        .map_err(super::FsError::into_midge)?;
        if file.len().map_err(super::FsError::into_midge)? != self.length {
            return Err(invalid("V12 length changed before upload"));
        }
        let mut hash = sha2::Sha256::new();
        let mut content_crc32c = 0;
        let mut start = 0;
        while start < self.length {
            let size = (self.length - start).min(DIGEST_WINDOW as u64);
            let bytes = file
                .read_at(start, size)
                .map_err(super::FsError::into_midge)?;
            if bytes.len() as u64 != size {
                return Err(invalid("short V12 table before upload"));
            }
            hash.update(&bytes);
            content_crc32c = crc32c::crc32c_append(content_crc32c, &bytes);
            start += size;
        }
        if <[u8; 32]>::from(hash.finalize()) != self.digest {
            return Err(invalid("V12 bytes changed before upload"));
        }
        cntryl_midge_core::failpoints::fail_point!("midge::cloud::inject_fail_sst_upload", |_| {
            Err(cntryl_midge_core::MidgeError::Io(std::io::Error::other(
                "cloud SST upload failed",
            )))
        });
        BlockingCloud::new(cloud, deadline)
            .with_reservation(Arc::new(charge))
            .put_immutable_file(
                &self.id.remote_key(),
                StorageFileUpload {
                    file: Arc::from(file),
                    size: self.length,
                    content_crc32c,
                    part_size: FILE_UPLOAD_PART_BYTES,
                },
            )
            .map_err(crate::selection::objects::unselected_error)
    }

    /// Let a newly installed writer count its readers of a selected table.
    /// Call before any view clones the catalog that holds it.
    pub(in crate::selection) fn adopt(&mut self, cloud: &Arc<CloudStorage>) {
        if let Some(version) = &mut self.remote {
            version.issuer = Arc::downgrade(cloud);
            version.readers = Some(Arc::new(()));
        }
    }

    pub(in crate::selection) fn issued_metadata(
        &self,
        cloud: &Arc<CloudStorage>,
    ) -> Option<ObjectMetadata> {
        let version = self.remote.as_ref()?;
        if !version.issuer.ptr_eq(&Arc::downgrade(cloud)) || version.readers.is_none() {
            return None;
        }
        Some(ObjectMetadata {
            size: self.length,
            generation: Some(version.generation.clone()),
            etag: version.etag.clone(),
        })
    }

    /// An older timeline can still need this table. The persisted
    /// retirement proof itself must never keep its former readers alive.
    pub(in crate::selection) fn take_retirement(
        &mut self,
        cloud: &Arc<CloudStorage>,
    ) -> Option<(Weak<()>, ObjectMetadata)> {
        let metadata = self.issued_metadata(cloud)?;
        let readers = self.remote.as_mut()?.readers.take()?;
        Some((Arc::downgrade(&readers), metadata))
    }

    /// Only the staging owner can supply a verified, never-submitted
    /// replacement. Keep the original generation even if the key changed.
    pub(in crate::selection) fn discard_unsubmitted(
        &self,
        cloud: &Arc<CloudStorage>,
        deadline: &OperationDeadline,
    ) {
        let Some(expected) = self.issued_metadata(cloud) else {
            return;
        };
        cntryl_midge_core::failpoints::fail_point!("midge::cloud::before_compaction_orphan_delete");
        // Failure leaves an unreachable object. Never retry unconditionally.
        let _ =
            BlockingCloud::new(cloud, deadline).delete_matching(&self.id.remote_key(), expected);
    }

    /// Extra retained storage for the remote handle and its private copy of
    /// the key and provider identity. Local handles have no such copy.
    #[must_use]
    pub fn remote_pin_bytes(&self) -> usize {
        self.remote.as_ref().map_or(0, |version| {
            size_of::<RemoteSstFs>()
                + size_of::<ObjectMetadata>()
                + self.id.remote_key().len()
                + version.etag.len()
                + version.generation.id().len()
        })
    }

    pub(in crate::selection) fn copy_to(
        &mut self,
        copy: &crate::selection::objects::CopyObjects<'_>,
    ) -> MidgeResult<()> {
        let key = self.id.remote_key();
        let head = if copy.binding.requires_original_versions() {
            self.identity(&copy.source)?.0
        } else {
            let head = copy
                .source
                .range_identity(&key)?
                .filter(|head| head.size == self.length)
                .ok_or_else(|| invalid("missing or changed restored table"))?;
            Version::from_head(&head)?;
            head
        };
        copy.body(&key, head, self.digest)?;
        self.remote = None;
        let (head, version) = self.identity(&copy.target)?;
        let _window = copy
            .memory
            .reserve(DIGEST_WINDOW, "V12 copied table verification")?;
        self.check_digest(&copy.target, &head, DIGEST_WINDOW)?;
        self.remote = Some(version);
        Ok(())
    }

    // Only newly prepared outputs need issuer evidence. Reopened catalog
    // entries still use their immutable generation for HEAD-only checks.
    pub(in crate::selection) fn verify_destination(
        &mut self,
        cloud: &Arc<CloudStorage>,
        deadline: &OperationDeadline,
        memory: &super::ResourceBudget,
    ) -> MidgeResult<()> {
        let version = self
            .remote
            .as_ref()
            .ok_or_else(|| invalid("unverified remote table"))?;
        let issuer = Arc::downgrade(cloud);
        if version.issuer.ptr_eq(&issuer) {
            return Ok(());
        }
        let mut verified = self.verify_remote_bytes(cloud, deadline, &memory.clone().into())?;
        verified.issuer = issuer;
        self.remote = Some(verified);
        Ok(())
    }

    fn verify_remote_bytes(
        &self,
        cloud: &CloudStorage,
        deadline: &OperationDeadline,
        memory: &ReadMemory,
    ) -> MidgeResult<Version> {
        let io = BlockingCloud::new(cloud, deadline);
        let (head, version) = self.identity(&io)?;
        self.read_back(io, &head, memory)?;
        Ok(version)
    }

    fn read_back(
        &self,
        io: BlockingCloud<'_>,
        head: &ObjectMetadata,
        memory: &ReadMemory,
    ) -> MidgeResult<()> {
        let preferred = usize::try_from(self.length.min(PREFERRED_READBACK_WINDOW as u64))
            .map_err(|_| invalid("V12 readback extent"))?;
        let charge = memory
            .reserve_spare(preferred, "V12 remote digest readback")
            .or_else(|_| {
                memory.reserve(preferred.min(DIGEST_WINDOW), "V12 remote digest readback")
            })?;
        let window = charge.bytes();
        let io = io.with_reservation(Arc::new(charge));
        self.check_digest(&io, head, window)
    }

    fn check_digest(
        &self,
        io: &BlockingCloud<'_>,
        head: &ObjectMetadata,
        window: usize,
    ) -> MidgeResult<()> {
        let key = self.id.remote_key();
        let mut hash = sha2::Sha256::new();
        let mut start = 0;
        while start < self.length {
            let end = start.saturating_add(window as u64).min(self.length);
            let bytes = io
                .get_identity_slice(&key, start..end, head.clone())?
                .ok_or_else(|| invalid("missing remote table"))?;
            if bytes.len() as u64 != end - start {
                return Err(invalid("short remote table"));
            }
            hash.update(&bytes);
            start = end;
        }
        if hash.finalize()[..] != self.digest {
            return Err(invalid("remote table digest mismatch"));
        }
        Ok(())
    }

    fn identity(&self, io: &BlockingCloud<'_>) -> MidgeResult<(ObjectMetadata, Version)> {
        let head = io
            .range_identity(&self.id.remote_key())?
            .ok_or_else(|| invalid("selected remote table is absent"))?;
        let version = self.check_head(&head)?;
        Ok((head, version))
    }

    fn check_head(&self, head: &ObjectMetadata) -> MidgeResult<Version> {
        let version = match Version::from_head(head) {
            // Its recorded version is gone, whatever the bucket does now.
            Err(_) if self.remote.is_some() => {
                return Err(invalid("selected remote table version changed"))
            }
            version => version?,
        };
        if head.size != self.length || self.remote.as_ref().is_some_and(|v| v != &version) {
            return Err(invalid("selected remote table version changed"));
        }
        Ok(version)
    }

    /// Validate every immutable table generation before using the inventory.
    ///
    /// # Errors
    /// Rejects missing or changed objects and any incomplete provider check.
    pub fn check_inventory<'a>(
        io: &BlockingCloud<'_>,
        tables: impl IntoIterator<Item = &'a Self>,
    ) -> MidgeResult<()> {
        const MAX_IN_FLIGHT: usize = 32;
        let mut progress =
            cntryl_midge_core::telemetry::recovery_progress::WorkProgress::new("sst_inventory");
        let mut tables = tables.into_iter();
        loop {
            let batch: Vec<_> = tables
                .by_ref()
                .take(MAX_IN_FLIGHT)
                .map(|table| (table, table.id.remote_key()))
                .collect();
            if batch.is_empty() {
                break;
            }
            let mut pending = Vec::with_capacity(batch.len());
            for (table, key) in &batch {
                if table.remote.is_none() {
                    return Err(invalid("unverified remote table"));
                }
                pending.push((table, io.begin_range_identity(key)?));
            }
            for (table, response) in pending {
                let head = response()?.ok_or_else(|| invalid("selected remote table is absent"))?;
                table.check_head(&head)?;
                progress.completed_operation();
            }
        }
        progress.finish();
        Ok(())
    }

    pub(in crate::selection) fn check_remote(&self, io: &BlockingCloud<'_>) -> MidgeResult<()> {
        if self.remote.is_none() {
            return Err(invalid("unverified remote table"));
        }
        self.identity(io).map(|_| ())
    }

    pub(in crate::selection) fn inspect_remote(
        &self,
        local: Arc<dyn Fs>,
        cloud: Arc<CloudStorage>,
        deadline: &OperationDeadline,
        memory: &ReadMemory,
    ) -> MidgeResult<cntryl_midge_table::sst::v12::Properties> {
        if self.remote.is_none() {
            return Err(invalid("missing selected table generation"));
        }
        let _pin = memory.reserve(self.remote_pin_bytes(), "cloud inspection table")?;
        let (fs, _) = self.pin(local, cloud, deadline)?;
        let fs = fs.with_deadline(*deadline);
        let file = self.id.file(&fs)?;
        if fingerprint(file.as_ref(), self.length, memory)? != self.digest {
            return Err(invalid("selected cloud V12 content changed"));
        }
        let reader =
            Reader::open(file, self.id.table, self.id.family, memory.clone())?.without_cache();
        reader.verify()?;
        let properties = reader.properties()?;
        if properties.max_sequence != self.max_sequence {
            return Err(invalid("selected cloud V12 sequence changed"));
        }
        Ok(properties)
    }

    fn pin(
        &self,
        local: Arc<dyn Fs>,
        cloud: Arc<CloudStorage>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(RemoteSstFs, Version)> {
        let (head, version) = self.identity(&BlockingCloud::new(&cloud, deadline))?;
        let key = self.id.remote_key();
        Ok((
            RemoteSstFs::for_object(local, cloud, key, head, DEFAULT_STORAGE_IO_TIMEOUT),
            version,
        ))
    }

    /// Verify every byte of the uploaded generation against the fully verified
    /// candidate. Only the returned proof can open without another full read.
    ///
    /// # Errors
    /// Fails on missing version evidence, broken ranges or digest mismatch.
    pub fn bind_remote(
        self,
        cloud: &Arc<CloudStorage>,
        deadline: &OperationDeadline,
        memory: &ReadMemory,
    ) -> MidgeResult<Self> {
        self.bind_uploaded(None, cloud, deadline, memory)
    }

    /// [`Self::bind_remote`] without the read, if `receipt` proves that the
    /// provider stored the checked bytes as the current version.
    fn bind_uploaded(
        mut self,
        receipt: Option<&StorageWriteReceipt>,
        cloud: &Arc<CloudStorage>,
        deadline: &OperationDeadline,
        memory: &ReadMemory,
    ) -> MidgeResult<Self> {
        let io = BlockingCloud::new(cloud, deadline);
        let (head, mut version) = self.identity(&io)?;
        if receipt.is_some_and(|receipt| receipt.metadata.same_version(&head)) {
            // Publishing a table that this writer may not read would stop it.
            let tail = self.length.saturating_sub(READ_PROBE)..self.length;
            io.get_identity_slice(&self.id.remote_key(), tail, head)?
                .ok_or_else(|| invalid("missing remote table"))?;
        } else {
            self.read_back(io, &head, memory)?;
        }
        version.issuer = Arc::downgrade(cloud);
        self.remote = Some(version);
        Ok(self)
    }

    /// Check the immutable generation using one HEAD. Reader I/O remains
    /// conditional on that generation after the startup deadline expires.
    ///
    /// # Errors
    /// Refuses missing evidence or an identity change.
    pub fn remote_view(
        &self,
        local: Arc<dyn Fs>,
        cloud: Arc<CloudStorage>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<RemoteView> {
        if self.remote.is_none() {
            return Err(invalid("unverified remote table"));
        }
        let (fs, _) = self.pin(local, cloud, deadline)?;
        Ok(RemoteView {
            id: self.id,
            fs,
            readers: self
                .remote
                .as_ref()
                .and_then(|version| version.readers.clone()),
        })
    }
}
