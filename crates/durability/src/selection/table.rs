//! A V6 publication proof shared by the intent and manifest. The object path
//! is derived from the selected identity. Local reopen hashes the same handle
//! used for queries, so a path replacement cannot race the check.

use super::{invalid, wire, Fingerprint, Identity};
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::io::{FsError, FsPath, ReadFile, ReadFs};
use cntryl_midge_table::sst::{
    read_memory::ReadMemory,
    v6::{Reader, FOOTER_SIZE, TAIL_BYTES},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAGIC: [u8; 8] = *b"MDGT6F11";

mod flush;
mod remote;
pub use flush::FrozenFlush;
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

fn fingerprint(file: &dyn ReadFile, length: u64, memory: &ReadMemory) -> MidgeResult<Fingerprint> {
    let capacity =
        usize::try_from(length.min(TAIL_BYTES as u64)).map_err(|_| invalid("table extent"))?;
    let _charge = memory.reserve(capacity, "V6 identity check")?;
    let mut hash = Sha256::new();
    let mut offset = 0;
    while offset < length {
        let size = (length - offset).min(TAIL_BYTES as u64);
        let bytes = file.read_at(offset, size).map_err(FsError::into_midge)?;
        if bytes.len() as u64 != size {
            return Err(invalid("short selected V6 table"));
        }
        hash.update(&bytes);
        offset += size;
    }
    Ok(hash.finalize().into())
}

impl TableId {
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
        let name = self.name();
        fs.open_read(&FsPath::new(&name))
            .map_err(|e| e.into_midge_for_existing_file(&name))
    }

    /// Verify every data page, filter, fence and property before turning the
    /// immutable file into a reference. The caller owns durability barriers.
    ///
    /// # Errors
    /// Rejects missing, misidentified, inconsistent or unreadable candidates.
    pub fn verify(self, fs: &dyn ReadFs, memory: ReadMemory) -> MidgeResult<VerifiedTable> {
        self.verify_with(fs, memory, Reader::verify)
    }

    fn verify_with<'a>(
        self,
        fs: &'a dyn ReadFs,
        memory: ReadMemory,
        check: impl FnOnce(&Reader<'a>) -> MidgeResult<()>,
    ) -> MidgeResult<VerifiedTable> {
        self.validate()?;
        let file = self.file(fs)?;
        let length = file.len().map_err(FsError::into_midge)?;
        if length < FOOTER_SIZE as u64 {
            return Err(invalid("missing V6 footer"));
        }
        let digest = fingerprint(file.as_ref(), length, &memory)?;
        let reader = Reader::open(file, self.table, self.family, memory)?;
        check(&reader)?;
        Ok(VerifiedTable {
            id: self,
            length,
            digest,
            max_sequence: reader.properties()?.max_sequence,
            remote: None,
        })
    }

    /// # Errors
    /// Rejects legacy bytes, a foreign identity, malformed references and
    /// noncanonical fields before consulting storage.
    pub fn decode(self, bytes: &[u8]) -> MidgeResult<VerifiedTable> {
        self.validate()?;
        let selected: VerifiedTable = wire::decode(MAGIC, bytes)?;
        if selected.id != self
            || selected.length < FOOTER_SIZE as u64
            || selected.digest == [0; 32]
            || selected
                .remote
                .as_ref()
                .is_some_and(|version| !version.valid())
        {
            return Err(invalid("selected V6 reference"));
        }
        Ok(selected)
    }
}

impl VerifiedTable {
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
        self.id.decode(&self.encode()?).map(|_| ())
    }

    pub(super) fn check_contents(&self, fs: &dyn ReadFs) -> MidgeResult<()> {
        let file = self.id.file(fs)?;
        let memory = ResourceBudget::new(TAIL_BYTES).into();
        if file.len().map_err(FsError::into_midge)? != self.length
            || fingerprint(file.as_ref(), self.length, &memory)? != self.digest
        {
            return Err(invalid("selected local V6 content changed"));
        }
        Ok(())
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
        self.open_verified(self.id.file(fs)?, memory)
    }

    pub(super) fn open_verified<'a>(
        &self,
        file: Box<dyn ReadFile + 'a>,
        memory: ReadMemory,
    ) -> MidgeResult<Reader<'a>> {
        if self.remote.is_some() {
            return Err(invalid("remote table supplied to local reader"));
        }
        if file.len().map_err(FsError::into_midge)? != self.length
            || fingerprint(file.as_ref(), self.length, &memory)? != self.digest
        {
            return Err(invalid("local table differs from selected content"));
        }
        Reader::open(file, self.id.table, self.id.family, memory)
    }
}
