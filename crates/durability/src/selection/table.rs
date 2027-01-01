//! A V12 publication proof shared by the intent and manifest. The object path
//! is derived from the selected identity. Local reopen hashes the same handle
//! used for queries, so a path replacement cannot race the check.

use super::{invalid, wire, Fingerprint, Identity};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::io::traits::ChargedRead;
use cntryl_midge_core::io::{
    open_persistent_handle, Durability, Fs, FsError, FsPath, FsResult, OpenMode, OpenOptions,
    ReadFile, ReadFs,
};
use cntryl_midge_table::sst::{
    read_memory::ReadMemory,
    v12::{Properties, Reader, FOOTER_SIZE, TAIL_BYTES},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const MAGIC: [u8; 8] = *b"MDGTBL12";

mod flush;
pub(super) mod remote;
#[cfg(test)]
pub(in crate::selection) use flush::{decodes, POINT_WORK};
pub use flush::{BuiltFlush, FrozenFlush};
pub(in crate::selection) use flush::{FlushRows, PartitionedFlush};
pub use remote::RemoteView;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableId {
    pub database: Identity,
    pub table: Identity,
    pub family: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedTable {
    id: TableId,
    length: u64,
    digest: Fingerprint,
    pub(super) max_sequence: u64,
    remote: Option<remote::Version>,
}

/// A catalog entry without a file, for tests that never read its content.
#[cfg(test)]
pub(super) fn unverified_for_test(table: super::Identity) -> VerifiedTable {
    VerifiedTable {
        id: TableId {
            database: [1; 16],
            table,
            family: 0,
        },
        length: FOOTER_SIZE as u64,
        digest: [1; 32],
        max_sequence: 1,
        remote: None,
    }
}

/// An immutable file pinned by a verified selection. Reader eviction may
/// release pages without losing the verified handle or remote generation.
#[derive(Clone)]
pub struct PinnedTable {
    file: Arc<dyn ReadFile>,
    id: TableId,
    // Snapshot indexes charge their own pins. A compaction instead keeps
    // the charge on its handle until both streaming cursors are gone.
    _compaction: Option<Arc<ResourceReservation>>,
    // An open table may outlive the read cut that pinned it.
    _remote_read: Option<Arc<()>>,
}

impl ReadFile for PinnedTable {
    fn read_at(&self, offset: u64, len: u64) -> FsResult<bytes::Bytes> {
        self.file.read_at(offset, len)
    }

    fn read_at_charged(
        &self,
        offset: u64,
        len: u64,
        reservation: Arc<ResourceReservation>,
    ) -> FsResult<bytes::Bytes> {
        self.file.read_at_charged(offset, len, reservation)
    }

    fn read_pair_at_charged(
        &self,
        first: ChargedRead,
        second: ChargedRead,
    ) -> Option<[FsResult<bytes::Bytes>; 2]> {
        self.file.read_pair_at_charged(first, second)
    }

    fn prefers_read_ahead(&self) -> bool {
        self.file.prefers_read_ahead()
    }

    fn len(&self) -> FsResult<u64> {
        self.file.len()
    }

    fn has_read_ahead(&self) -> bool {
        self.file.has_read_ahead()
    }
}

impl PinnedTable {
    /// Open a bounded reader over this exact handle, even after a rename.
    ///
    /// # Errors
    /// Rejects changed identities, malformed pages and insufficient memory.
    pub fn reader(&self, memory: ReadMemory) -> MidgeResult<Reader<'static>> {
        Reader::open(
            Box::new(self.clone()),
            self.id.table,
            self.id.family,
            memory,
        )
    }
}

/// Proof that one exact output was synced, then hashed through the handle
/// kept here. Only [`VerifiedTable::make_durable`] creates it.
#[derive(Clone)]
pub struct DurableTable {
    table: VerifiedTable,
    pin: PinnedTable,
}

impl DurableTable {
    #[must_use]
    pub fn table(&self) -> &VerifiedTable {
        &self.table
    }

    /// Queries that use this handle read the content that was checked.
    #[must_use]
    pub fn pin(&self) -> &PinnedTable {
        &self.pin
    }
}

fn fingerprint(file: &dyn ReadFile, length: u64, memory: &ReadMemory) -> MidgeResult<Fingerprint> {
    let capacity =
        usize::try_from(length.min(TAIL_BYTES as u64)).map_err(|_| invalid("table extent"))?;
    let _charge = memory.reserve(capacity, "V12 identity check")?;
    let mut hash = Sha256::new();
    let mut offset = 0;
    while offset < length {
        let size = (length - offset).min(TAIL_BYTES as u64);
        let bytes = file.read_at(offset, size).map_err(FsError::into_midge)?;
        if bytes.len() as u64 != size {
            return Err(invalid("short selected V12 table"));
        }
        hash.update(&bytes);
        offset += size;
    }
    Ok(hash.finalize().into())
}

impl TableId {
    // This extracts a lookup key only. Callers compare the complete canonical
    // name, including the database and family, against the verified entry.
    pub(in crate::selection) fn lookup_key(name: &str) -> MidgeResult<Identity> {
        let suffix = name
            .strip_suffix(".sst")
            .and_then(|stem| stem.rsplit_once('-'))
            .ok_or_else(|| invalid("invalid V12 filename"))?
            .1;
        let mut table = [0; 16];
        hex::decode_to_slice(suffix, &mut table).map_err(|_| invalid("invalid V12 table ID"))?;
        Ok(table)
    }

    fn validate(self) -> MidgeResult<()> {
        if self.table == [0; 16] || self.database == [0; 16] {
            return Err(invalid("empty table or database identity"));
        }
        Ok(())
    }

    #[must_use]
    pub fn name(self) -> String {
        format!(
            "{}-{:08x}-{}.sst",
            hex::encode(self.database),
            self.family,
            hex::encode(self.table)
        )
    }

    fn file(self, fs: &dyn ReadFs) -> MidgeResult<Box<dyn ReadFile + '_>> {
        super::local::required_file(fs, &FsPath::new(self.name()))
    }

    /// Verify every data page, filter, fence and property before turning the
    /// immutable file into a reference. The caller owns durability barriers.
    ///
    /// # Errors
    /// Rejects missing, misidentified, inconsistent or unreadable candidates.
    pub fn verify(self, fs: &dyn ReadFs, memory: ReadMemory) -> MidgeResult<VerifiedTable> {
        self.verify_with_properties(fs, memory)
            .map(|(table, _)| table)
    }

    pub(super) fn verify_with_properties(
        self,
        fs: &dyn ReadFs,
        memory: ReadMemory,
    ) -> MidgeResult<(VerifiedTable, Properties)> {
        self.verify_with(fs, memory, Reader::verify)
    }

    fn verify_with<'a>(
        self,
        fs: &'a dyn ReadFs,
        memory: ReadMemory,
        check: impl FnOnce(&Reader<'a>) -> MidgeResult<()>,
    ) -> MidgeResult<(VerifiedTable, Properties)> {
        self.validate()?;
        let file = self.file(fs)?;
        let length = file.len().map_err(FsError::into_midge)?;
        if length < FOOTER_SIZE as u64 {
            return Err(invalid("missing V12 footer"));
        }
        let digest = fingerprint(file.as_ref(), length, &memory)?;
        let reader = Reader::open(file, self.table, self.family, memory)?;
        check(&reader)?;
        let properties = reader.properties()?;
        Ok((
            VerifiedTable {
                id: self,
                length,
                digest,
                max_sequence: properties.max_sequence,
                remote: None,
            },
            properties,
        ))
    }

    /// # Errors
    /// Rejects legacy bytes, a foreign identity, malformed references and
    /// noncanonical fields before consulting storage.
    pub fn decode(self, bytes: &[u8]) -> MidgeResult<VerifiedTable> {
        self.validate()?;
        let selected: VerifiedTable = wire::decode(MAGIC, bytes)?;
        if selected.id != self {
            return Err(invalid("selected V12 reference"));
        }
        selected.validate()?;
        Ok(selected)
    }
}

impl VerifiedTable {
    /// Digest committed by the selection, even if the file is now damaged.
    #[must_use]
    pub fn digest(&self) -> Fingerprint {
        self.digest
    }

    #[must_use]
    pub fn length(&self) -> u64 {
        self.length
    }

    #[must_use]
    pub fn id(&self) -> TableId {
        self.id
    }

    pub(super) fn validate_for(&self, root: &super::Root) -> MidgeResult<()> {
        if self.id.database != root.database || self.remote.is_some() != root.active.is_none() {
            return Err(invalid("wrong table namespace"));
        }
        self.validate()
    }

    fn validate(&self) -> MidgeResult<()> {
        self.id.validate()?;
        if self.length < FOOTER_SIZE as u64
            || self.digest == [0; 32]
            || self.remote.as_ref().is_some_and(|version| !version.valid())
        {
            return Err(invalid("selected V12 reference"));
        }
        Ok(())
    }

    pub(super) fn check_contents(&self, fs: &dyn ReadFs) -> MidgeResult<()> {
        cntryl_midge_core::failpoints::fail_point!("midge::selection::before_table_content_check");
        let file = self.id.file(fs)?;
        let memory = ResourceBudget::new(TAIL_BYTES).into();
        if file.len().map_err(FsError::into_midge)? != self.length
            || fingerprint(file.as_ref(), self.length, &memory)? != self.digest
        {
            return Err(invalid("selected local V12 content changed"));
        }
        Ok(())
    }

    /// Sync this output and check its content on the calling thread, so that
    /// a catalog publication does not have to read it on the journal thread.
    ///
    /// # Errors
    /// Rejects missing or changed tables, failed syncs and filesystems without
    /// owned handles.
    pub fn make_durable(&self, fs: &dyn Fs) -> MidgeResult<DurableTable> {
        self.sync(fs)?;
        let memory = ResourceBudget::new(TAIL_BYTES).into();
        Ok(DurableTable {
            table: self.clone(),
            pin: self.pin_local(fs, &memory)?,
        })
    }

    pub(super) fn sync(&self, fs: &dyn Fs) -> MidgeResult<()> {
        let options = OpenOptions {
            mode: OpenMode::ReadWrite,
            ..OpenOptions::READ_ONLY
        };
        let mut file = fs
            .open(&FsPath::new(self.id.name()), options)
            .map_err(FsError::into_midge)?;
        file.sync(Durability::Durable).map_err(FsError::into_midge)
    }

    /// # Errors
    /// Returns a wire encoding error for an unrepresentable reference.
    pub fn encode(&self) -> MidgeResult<Vec<u8>> {
        wire::encode(MAGIC, self)
    }

    /// # Errors
    /// Returns an error before serving if any byte has changed since verification.
    pub fn open_local<'a>(
        &self,
        fs: &'a dyn ReadFs,
        memory: ReadMemory,
    ) -> MidgeResult<Reader<'a>> {
        let file = self.id.file(fs)?;
        self.check_handle(file.as_ref(), &memory)?;
        Reader::open(file, self.id.table, self.id.family, memory)
    }

    /// Pin the verified file for a snapshot or compaction that outlives the
    /// borrow of its filesystem. All reads use the same handle we hash here.
    ///
    /// # Errors
    /// Rejects missing or changed tables and filesystems without owned handles.
    pub fn pin_local(&self, fs: &dyn Fs, memory: &ReadMemory) -> MidgeResult<PinnedTable> {
        let name = self.id.name();
        let file = open_persistent_handle(fs, &FsPath::new(&name), OpenOptions::READ_ONLY)
            .map_err(|error| match error {
                FsError::NotFound(_) => invalid("missing selected V12 table"),
                other => other.into_midge(),
            })?;
        self.check_handle(file.as_ref(), memory)?;
        let file: Box<dyn ReadFile> = file;
        Ok(PinnedTable {
            file: Arc::from(file),
            id: self.id,
            _compaction: None,
            _remote_read: None,
        })
    }

    fn check_handle(&self, file: &dyn ReadFile, memory: &ReadMemory) -> MidgeResult<()> {
        if self.remote.is_some() {
            return Err(invalid("remote table supplied to local reader"));
        }
        if file.len().map_err(FsError::into_midge)? != self.length
            || fingerprint(file, self.length, memory)? != self.digest
        {
            return Err(invalid("local table differs from selected content"));
        }
        Ok(())
    }
}
