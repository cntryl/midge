//! Remote binding requires a provider generation that can be pinned on every
//! range. An opaque `ETag` alone supplies no immutable content proof.
use super::{fingerprint, invalid, MidgeResult, ReadMemory, Reader, TableId, VerifiedTable};
use cntryl_midge_core::common::{
    resource_budget::ResourceReservation, OperationDeadline, DEFAULT_STORAGE_IO_TIMEOUT,
};
use cntryl_midge_core::io::Fs;
use cntryl_midge_storage::cloud::{BlockingCloud, CloudStorage, ObjectMetadata};
use cntryl_midge_storage::remote_block_cache::RemoteBlockCache;
use cntryl_midge_storage::remote_sst::RemoteSstFs;
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Version {
    generation: cntryl_midge_storage::ObjectGeneration,
    etag: String,
}

impl Version {
    pub(super) fn valid(&self) -> bool {
        self.generation.is_immutable() && self.etag.len() <= 1024
    }

    fn from_head(head: &ObjectMetadata) -> MidgeResult<Self> {
        let generation = head
            .generation
            .clone()
            .ok_or_else(|| invalid("missing immutable table generation"))?;
        let version = Self {
            generation,
            etag: head.etag.clone(),
        };
        if !version.valid() {
            return Err(invalid("invalid immutable generation"));
        }
        Ok(version)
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
}

impl RemoteView {
    // The owned handle keeps the provider's immutable generation and uses a
    // conditional range for every miss, including after reader eviction.
    pub(in crate::selection) fn into_pin(self) -> MidgeResult<super::PinnedTable> {
        self.into_pin_with(None)
    }

    pub(in crate::selection) fn into_compaction_pin(
        mut self,
        deadline: OperationDeadline,
        charge: ResourceReservation,
    ) -> MidgeResult<super::PinnedTable> {
        self.fs = self.fs.with_deadline(deadline);
        self.into_pin_with(Some(Arc::new(charge)))
    }

    fn into_pin_with(
        self,
        charge: Option<Arc<ResourceReservation>>,
    ) -> MidgeResult<super::PinnedTable> {
        let file: Box<dyn super::ReadFile> = super::open_persistent_handle(
            &self.fs,
            &super::FsPath::new(self.id.name()),
            super::OpenOptions::READ_ONLY,
        )
        .map_err(super::FsError::into_midge)?;
        Ok(super::PinnedTable {
            file: Arc::from(file),
            id: self.id,
            _compaction: charge,
        })
    }

    #[must_use]
    pub fn with_block_cache(mut self, cache: Arc<RemoteBlockCache>) -> Self {
        self.fs = self.fs.with_block_cache(cache);
        self
    }

    /// # Errors
    /// Refuses a changed generation, failed read or invalid V6 tail.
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
    /// Compare the checked V6 identity and bytes across local and remote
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
        local: Arc<dyn Fs>,
        cloud: Arc<CloudStorage>,
        deadline: &OperationDeadline,
        memory: &super::ResourceBudget,
    ) -> MidgeResult<Self> {
        self.upload(local.as_ref(), &cloud, deadline, memory)?;
        self.bind_remote(local, cloud, deadline, &memory.clone().into())
    }

    fn upload(
        &self,
        local: &dyn Fs,
        cloud: &CloudStorage,
        deadline: &OperationDeadline,
        memory: &super::ResourceBudget,
    ) -> MidgeResult<()> {
        let length = usize::try_from(self.length).map_err(|_| invalid("V6 upload extent"))?;
        // The local read, the conditional request body and a possible
        // receipt readback all count. A late callback retains its charge.
        let charge = memory.reserve(length.saturating_mul(3), "cloud V6 upload")?;
        let file = self.id.file(local)?;
        if file.len().map_err(super::FsError::into_midge)? != self.length {
            return Err(invalid("V6 length changed before upload"));
        }
        let bytes = file
            .read_at(0, self.length)
            .map_err(super::FsError::into_midge)?;
        if bytes.len() != length || crate::selection::digest(&bytes) != self.digest {
            return Err(invalid("V6 bytes changed before upload"));
        }
        BlockingCloud::new(cloud, deadline)
            .with_reservation(Arc::new(charge))
            .put_immutable_terminal(&self.id.remote_key(), &bytes)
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
        let (head, _) = self.identity(&copy.source)?;
        let key = self.id.remote_key();
        copy.body(&key, head, self.digest)?;
        self.remote = None;
        let (head, version) = self.identity(&copy.target)?;
        let mut hash = sha2::Sha256::new();
        let mut start = 0;
        let _window = copy
            .memory
            .reserve(64 * 1024, "V6 copied table verification")?;
        while start < self.length {
            let end = start.saturating_add(64 * 1024).min(self.length);
            let bytes = copy
                .target
                .get_identity_slice(&key, start..end, head.clone())?
                .ok_or_else(|| invalid("missing copied table"))?;
            if bytes.len() as u64 != end - start {
                return Err(invalid("short copied table"));
            }
            hash.update(&bytes);
            start = end;
        }
        if hash.finalize()[..] != self.digest {
            return Err(invalid("copied table digest mismatch"));
        }
        self.remote = Some(version);
        Ok(())
    }

    fn identity(&self, io: &BlockingCloud<'_>) -> MidgeResult<(ObjectMetadata, Version)> {
        let head = io
            .range_identity(&self.id.remote_key())?
            .ok_or_else(|| invalid("selected remote table is absent"))?;
        let version = Version::from_head(&head)?;
        if head.size != self.length || self.remote.as_ref().is_some_and(|v| v != &version) {
            return Err(invalid("selected remote table version changed"));
        }
        Ok((head, version))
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
    ) -> MidgeResult<cntryl_midge_table::sst::v6::Properties> {
        if self.remote.is_none() {
            return Err(invalid("missing selected table generation"));
        }
        let _pin = memory.reserve(self.remote_pin_bytes(), "cloud inspection table")?;
        let (fs, _) = self.pin(local, cloud, deadline)?;
        let fs = fs.with_deadline(*deadline);
        let file = self.id.file(&fs)?;
        if fingerprint(file.as_ref(), self.length, memory)? != self.digest {
            return Err(invalid("selected cloud V6 content changed"));
        }
        let reader =
            Reader::open(file, self.id.table, self.id.family, memory.clone())?.without_cache();
        reader.verify()?;
        let properties = reader.properties()?;
        if properties.max_sequence != self.max_sequence {
            return Err(invalid("selected cloud V6 sequence changed"));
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
        mut self,
        local: Arc<dyn Fs>,
        cloud: Arc<CloudStorage>,
        deadline: &OperationDeadline,
        memory: &ReadMemory,
    ) -> MidgeResult<Self> {
        let (fs, version) = self.pin(local, cloud, deadline)?;
        let fs = fs.with_deadline(*deadline);
        let file = self.id.file(&fs)?;
        if fingerprint(file.as_ref(), self.length, memory)? != self.digest {
            return Err(invalid("uploaded V6 bytes differ from verified content"));
        }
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
        Ok(RemoteView { id: self.id, fs })
    }
}
