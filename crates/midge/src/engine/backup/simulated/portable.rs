//! Host file IDs change when a backup is moved. Pin the content generation
//! in the archive and the actual file generation for each conditional read.
//! The live provider never accepts these portable identities.
use cntryl_midge_core::{DeadlineScope, MidgeResult};
use cntryl_midge_storage::{
    cloud::{CloudListPage, CloudListPageRequest},
    inventory::{ObjectInventory, ObjectStore},
    MetadataReadCallback, ObjectGeneration, RangeReadCallback, StorageBackend, StorageCallback,
    StorageError, StorageEvent, StorageObjectMetadata as Metadata, StorageOutcome,
    StoragePrecondition, StorageRequest,
};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    ops::Range,
    sync::{mpsc, Arc},
};

pub(super) struct Archive {
    host: Arc<dyn ObjectStore>,
    members: Mutex<BTreeSet<String>>,
    // One binding suffices for a sequential range scan, regardless of file size.
    last: Mutex<Option<(Metadata, Metadata)>>,
}

impl Archive {
    pub(super) fn new(host: Arc<dyn ObjectStore>) -> Self {
        Self {
            host,
            members: Mutex::default(),
            last: Mutex::default(),
        }
    }

    pub(super) fn take_members(&self) -> BTreeSet<String> {
        std::mem::take(&mut *self.members.lock())
    }

    fn identity(&self, request: &StorageRequest) -> Result<(Metadata, Metadata), StorageError> {
        let (tx, rx) = mpsc::channel();
        self.host.submit_range_head_request(
            request.clone().with_precondition(StoragePrecondition::None),
            tx,
        );
        let native = match rx.recv_timeout(request.remaining_timeout()) {
            Ok(StorageEvent::HeadComplete { key, result }) if key == request.key => match result {
                StorageOutcome::Ok(head) => head,
                StorageOutcome::Err(error) => return Err(error),
            },
            _ => return Err(StorageError::timeout("archive file identity")),
        };
        self.members.lock().insert(request.key.clone());
        if let Some((last, portable)) = self.last.lock().as_ref() {
            if *last == native {
                return Ok((native, portable.clone()));
            }
        }
        let mut digest = Sha256::new();
        let pinned = request
            .clone()
            .with_precondition(StoragePrecondition::IfMatch(native.clone()));
        let mut offset = 0_u64;
        while offset < native.size {
            let end = offset.saturating_add(64 * 1024).min(native.size);
            let (tx, rx) = mpsc::channel();
            self.host
                .submit_range_read_request(pinned.clone(), offset..end, tx);
            let bytes = rx
                .recv_timeout(request.remaining_timeout())
                .map_err(|_| StorageError::timeout("archive identity read"))??;
            if bytes.len() as u64 != end - offset {
                return Err(StorageError::io("short archive identity read"));
            }
            digest.update(&bytes);
            offset = end;
        }
        let stamp = format!("sha256:{}", hex::encode(digest.finalize()));
        let portable = Metadata {
            size: native.size,
            etag: format!("fs:{stamp}"),
            generation: Some(ObjectGeneration::FileSystem(stamp)),
        };
        *self.last.lock() = Some((native.clone(), portable.clone()));
        Ok((native, portable))
    }
}

impl StorageBackend for Archive {
    fn submit_range_head_request(&self, request: StorageRequest, callback: StorageCallback) {
        let result = self
            .identity(&request)
            .map_or_else(StorageOutcome::Err, |(_, version)| {
                StorageOutcome::Ok(version)
            });
        let _ = callback.send(StorageEvent::HeadComplete {
            key: request.key,
            result,
        });
    }

    fn submit_range_read_request(
        &self,
        mut request: StorageRequest,
        range: Range<u64>,
        callback: RangeReadCallback,
    ) {
        let (native, portable) = match self.identity(&request) {
            Ok(identity) => identity,
            Err(error) => {
                let _ = callback.send(Err(error));
                return;
            }
        };
        if request.precondition != StoragePrecondition::IfMatch(portable) {
            let _ = callback.send(Err(StorageError::precondition_failed(
                "archive content changed",
            )));
            return;
        }
        request.precondition = StoragePrecondition::IfMatch(native);
        self.host
            .submit_range_read_request(request, range, callback);
    }

    fn submit_metadata_read_request(
        &self,
        _request: StorageRequest,
        callback: MetadataReadCallback,
    ) {
        let _ = callback.send(Err(StorageError::io(
            "portable archives require conditional range reads",
        )));
    }

    fn submit_head_request(&self, request: StorageRequest, callback: StorageCallback) {
        self.submit_range_head_request(request, callback);
    }

    fn submit_delete_request(&self, request: StorageRequest, callback: StorageCallback) {
        let _ = callback.send(StorageEvent::DeleteComplete {
            key: request.key,
            result: StorageOutcome::Err(StorageError::precondition_failed("immutable archive")),
        });
    }

    fn submit_write_request(
        &self,
        request: StorageRequest,
        data: Vec<u8>,
        callback: StorageCallback,
    ) {
        if request.precondition == StoragePrecondition::IfAbsent {
            self.host.submit_write_request(request, data, callback);
        } else {
            let _ = callback.send(StorageEvent::WriteComplete {
                key: request.key,
                result: StorageOutcome::Err(StorageError::precondition_failed("immutable archive")),
            });
        }
    }
}

impl ObjectInventory for Archive {
    fn keys_page(
        &self,
        prefix: &str,
        page: CloudListPageRequest,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Option<CloudListPage>> {
        self.host.keys_page(prefix, page, scope)
    }

    fn object_size(&self, key: &str, scope: Option<&DeadlineScope>) -> MidgeResult<Option<u64>> {
        self.host.object_size(key, scope)
    }

    fn keys_under(&self, prefix: &str, scope: Option<&DeadlineScope>) -> MidgeResult<Vec<String>> {
        self.host.keys_under(prefix, scope)
    }
}
