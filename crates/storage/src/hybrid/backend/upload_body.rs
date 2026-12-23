//! The local bytes of one upload attempt: sending them, and comparing the
//! stored object with them.

use super::uploads::UploadAttemptAdmission;
use super::{mpsc, Arc, HybridStorage, StorageBackend, UploadState};
use crate::{
    StorageError, StorageErrorKind, StorageFileUpload, StoragePrecondition, StorageRequest,
};
use bytes::Bytes;
use cntryl_midge_core::io::{File, FsError, FsResult};

/// Bytes one range read compares. One request deadline covers the readback of
/// the whole object, so its number of round trips must stay small.
const READBACK_BYTES: u64 = crate::FILE_UPLOAD_PART_BYTES as u64;

/// Bytes read at a time to checksum a file.
const CHECKSUM_READ_BYTES: u64 = 256 * 1024;

/// How an upload attempt holds and sends its object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BodyKind {
    /// In memory, together with the bytes to compare the object with.
    Whole,
    /// Read from the file and sent in parts of fixed size.
    Parts,
    /// Sent as one body, but compared with the file: the attempt keeps no
    /// second copy of an object that is too large for the memory pool.
    Alone,
}

enum Source {
    Memory(Bytes),
    File(Arc<dyn File>),
}

/// The sealed local object one attempt uploads.
pub(super) struct UploadBody {
    source: Source,
    size: u64,
    checksum: u32,
    kind: BodyKind,
}

impl UploadBody {
    pub(super) fn read(upload: &UploadState, kind: BodyKind) -> Result<Self, String> {
        let read = || -> FsResult<_> {
            let size = upload.size_bytes;
            if kind == BodyKind::Whole {
                let bytes = upload.source.read_exact_size(size)?;
                let checksum = crc32c::crc32c(&bytes);
                return Ok((Source::Memory(bytes), checksum));
            }
            let file = upload.source.open_persistent()?;
            let checksum = checksum_file(file.as_ref(), size)?;
            Ok((Source::File(file), checksum))
        };
        let (source, checksum) =
            read().map_err(|error| format!("read {}: {error}", upload.source))?;
        Ok(Self {
            source,
            size: upload.size_bytes,
            checksum,
            kind,
        })
    }

    pub(super) fn size(&self) -> u64 {
        self.size
    }

    pub(super) fn checksum(&self) -> u32 {
        self.checksum
    }

    /// Exactly `start..start + len`, or an error when the file is shorter.
    fn range(&self, start: u64, len: u64) -> Result<Bytes, StorageError> {
        match &self.source {
            Source::Memory(bytes) => {
                let start = usize::try_from(start).map_err(StorageError::io)?;
                let len = usize::try_from(len).map_err(StorageError::io)?;
                Ok(bytes.slice(start..start + len))
            }
            Source::File(file) => read_exact(file.as_ref(), start, len)
                .map_err(|error| StorageError::io(error.into_io())),
        }
    }

    pub(super) fn submit(
        &self,
        cloud: &dyn StorageBackend,
        request: StorageRequest,
        callback: crate::WriteReceiptCallback,
    ) {
        match (&self.source, self.kind) {
            (Source::File(file), BodyKind::Parts) => cloud.submit_file_write_receipt_request(
                request,
                StorageFileUpload {
                    file: Arc::clone(file),
                    size: self.size,
                    content_crc32c: self.checksum,
                    part_size: crate::FILE_UPLOAD_PART_BYTES,
                },
                callback,
            ),
            _ => match self.range(0, self.size) {
                // Moves an `Alone` body, and copies a `Whole` one, which
                // stays here for the comparison.
                Ok(bytes) => {
                    cloud.submit_write_receipt_request(request, Vec::from(bytes), callback);
                }
                Err(error) => {
                    let _ = callback.send(Err(error));
                }
            },
        }
    }

    /// Prove that the object stored under `key` holds exactly this body: read
    /// all of it back from one pinned version.
    pub(super) fn verify_stored(
        &self,
        cloud: &Arc<dyn StorageBackend>,
        key: &str,
        admission: &UploadAttemptAdmission,
    ) -> Result<(), StorageError> {
        let deadline = cntryl_midge_core::OperationDeadline::from_budget(admission.timeout);
        let metadata =
            HybridStorage::head_range_object_from_backend(cloud, key, deadline.remaining())?;
        if metadata.size != self.size || !metadata.same_version(&metadata) {
            return Err(StorageError::new(
                StorageErrorKind::Corruption,
                "WAL upload identity is incomplete or has a conflicting size",
            ));
        }
        let mut start = 0;
        while start < self.size {
            let expected = self.range(start, READBACK_BYTES.min(self.size - start))?;
            let end = start + expected.len() as u64;
            let mut request = StorageRequest::new(key, deadline, admission.timeout)
                .with_precondition(StoragePrecondition::IfMatch(metadata.clone()));
            if let Some(memory) = &admission.memory {
                request = request.with_reservation(Arc::clone(memory));
            }
            let (tx, rx) = mpsc::channel();
            cloud.submit_range_read_request(request, start..end, tx);
            let bytes = rx.recv_timeout(deadline.remaining()).map_err(|error| {
                crate::storage_timeout_error(format!("WAL upload range verification: {error}"))
            })??;
            if deadline.is_expired() {
                return Err(crate::storage_timeout_error(
                    "WAL upload verification deadline exhausted",
                ));
            }
            if bytes != expected {
                return Err(StorageError::new(
                    StorageErrorKind::Corruption,
                    format!("remote object '{key}' differs from uploaded bytes"),
                ));
            }
            start = end;
        }
        let current =
            HybridStorage::head_range_object_from_backend(cloud, key, deadline.remaining())?;
        if deadline.is_expired() {
            return Err(crate::storage_timeout_error(
                "WAL upload verification deadline exhausted",
            ));
        }
        if !metadata.same_version(&current) {
            return Err(StorageError::new(
                StorageErrorKind::Corruption,
                "WAL object changed during verification",
            ));
        }
        Ok(())
    }
}

fn read_exact(file: &dyn File, start: u64, len: u64) -> FsResult<Bytes> {
    let bytes = file.read_at(start, len)?;
    if bytes.len() as u64 != len {
        return Err(FsError::Corruption(
            "upload source size changed during read".into(),
        ));
    }
    Ok(bytes)
}

fn checksum_file(file: &dyn File, size: u64) -> FsResult<u32> {
    let mut checksum = 0;
    let mut start = 0;
    while start < size {
        let bytes = read_exact(file, start, CHECKSUM_READ_BYTES.min(size - start))?;
        checksum = crc32c::crc32c_append(checksum, &bytes);
        start += bytes.len() as u64;
    }
    if file.len()? != size {
        return Err(FsError::Corruption("upload source size changed".into()));
    }
    Ok(checksum)
}
