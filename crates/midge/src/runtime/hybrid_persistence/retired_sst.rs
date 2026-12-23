//! Physical deletion consumes the original retired identity, never a new HEAD.
//!
//! It has two steps. The read-back proves that one version of the object holds
//! the retired bytes. It takes as long as the file is large, so each request
//! has its own time limit and a later attempt continues where this one stopped.
//! The deletion then names exactly that version, so a change in between makes
//! the provider refuse it.

use super::CloudPersistence;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::metadata::FileMeta;
use cntryl_midge_storage::{StorageObjectMetadata, StoragePrecondition, StorageRequest};
use std::time::{Duration, Instant};

const READ_CHUNK: u64 = 256 * 1024;
const PROGRESS_LOG_INTERVAL: Duration = Duration::from_secs(30);

#[cfg(test)]
mod tests;

/// How much of a retired object has been read back, kept between attempts.
///
/// It describes one version of the object. When the object has another identity
/// at the next attempt, the read-back starts again.
#[derive(Default)]
pub(crate) struct RetiredSstReadBack {
    identity: Option<StorageObjectMetadata>,
    offset: u64,
    checksum: u32,
}

/// The version of a retired object whose bytes match the retired checksum.
#[derive(Debug)]
pub(crate) struct VerifiedRetiredSst {
    key: String,
    identity: StorageObjectMetadata,
}

impl CloudPersistence {
    /// Read a retired object back and compare it with its retired checksum.
    ///
    /// Returns `None` when the object no longer exists. `stop` is asked before
    /// each request; `read_back` keeps what this attempt has read.
    pub(crate) fn verify_retired_sst_object(
        &self,
        file: &FileMeta,
        read_back: &mut RetiredSstReadBack,
        stop: impl Fn() -> bool,
    ) -> MidgeResult<Option<VerifiedRetiredSst>> {
        let expected = file.content_crc32c.ok_or_else(|| {
            MidgeError::Corruption(format!(
                "retired SST '{}' lacks its original checksum; retaining it",
                file.name
            ))
        })?;
        cntryl_midge_core::cloud_layout::PersistedSstName::parse(&file.name)?;
        if stop() {
            return Err(stopped(file, read_back));
        }
        let key = cntryl_midge_core::cloud_layout::object_key(&file.name);
        let Some(identity) =
            self.remote_range_metadata_optional_within(&key, &self.request_deadline())?
        else {
            return Ok(None);
        };
        if identity.size != file.size_bytes {
            return Err(MidgeError::Corruption(format!(
                "retired SST '{}' has a different remote length; retaining replacement",
                file.name
            )));
        }
        if read_back.identity.as_ref() != Some(&identity) {
            *read_back = RetiredSstReadBack {
                identity: Some(identity.clone()),
                ..RetiredSstReadBack::default()
            };
        }
        self.read_back_retired_sst(file, &key, &identity, read_back, stop)?;
        if read_back.checksum != expected {
            // The finished read-back stays, so a retry asks for the identity
            // only and does not download these other bytes again.
            return Err(MidgeError::Corruption(format!(
                "retired SST '{}' has different remote bytes; retaining replacement",
                file.name
            )));
        }
        Ok(Some(VerifiedRetiredSst { key, identity }))
    }

    /// Delete exactly the version that was verified.
    pub(crate) fn delete_verified_retired_sst(
        &self,
        verified: &VerifiedRetiredSst,
    ) -> MidgeResult<()> {
        cntryl_midge_core::failpoints::fail_point!(
            "midge::cloud::inject_fail_sst_delete",
            |_| Err(MidgeError::Internal(
                "failpoint: cloud SST delete failed".to_string()
            ))
        );
        self.delete_remote_object_by_identity_blocking_within(
            &verified.key,
            &verified.identity,
            &self.request_deadline(),
        )
    }

    /// `storage_io_timeout` limits one provider request, not the whole file.
    fn request_deadline(&self) -> OperationDeadline {
        OperationDeadline::from_budget(self.storage_io_timeout())
    }

    fn read_back_retired_sst(
        &self,
        file: &FileMeta,
        key: &str,
        identity: &StorageObjectMetadata,
        read_back: &mut RetiredSstReadBack,
        stop: impl Fn() -> bool,
    ) -> MidgeResult<()> {
        let backend = self.remote_sst_backend();
        let timeout = self.storage_io_timeout();
        let mut logged = Instant::now();
        while read_back.offset < identity.size {
            if stop() {
                return Err(stopped(file, read_back));
            }
            if logged.elapsed() >= PROGRESS_LOG_INTERVAL {
                logged = Instant::now();
                tracing::info!(
                    sst_name = file.name,
                    verified_bytes = read_back.offset,
                    size_bytes = identity.size,
                    "still reading back a retired SST before its deletion"
                );
            }
            let range = read_back.offset
                ..identity
                    .size
                    .min(read_back.offset.saturating_add(READ_CHUNK));
            let request = StorageRequest::new(key, self.request_deadline(), timeout)
                .with_precondition(StoragePrecondition::IfMatch(identity.clone()));
            let (tx, rx) = std::sync::mpsc::channel();
            backend.submit_range_read_request(request, range.clone(), tx);
            // The offset in each error shows whether the retries get further.
            let progress = format!(
                "retired SST range read at {} of {} bytes",
                range.start, identity.size
            );
            let bytes = rx
                .recv_timeout(timeout)
                .map_err(|error| MidgeError::Timeout(format!("{progress}: {error}")))?
                .map_err(|error| MidgeError::Internal(format!("{progress}: {error}")))?;
            if bytes.len() as u64 != range.end - range.start {
                return Err(MidgeError::Corruption(format!(
                    "{progress}: length differs from original identity"
                )));
            }
            read_back.checksum = crc32c::crc32c_append(read_back.checksum, &bytes);
            read_back.offset = range.end;
        }
        Ok(())
    }
}

fn stopped(file: &FileMeta, read_back: &RetiredSstReadBack) -> MidgeError {
    MidgeError::Busy(format!(
        "read-back of retired SST stopped for shutdown or handoff at {} of {} bytes",
        read_back.offset, file.size_bytes
    ))
}
