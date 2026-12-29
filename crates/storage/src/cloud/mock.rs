//! Deterministic, synchronous in-memory `CloudBackend` for tests.

use super::error::cloud_outcome_from_result;
#[allow(clippy::wildcard_imports)]
use super::*;
use cntryl_midge_core::MidgeError;
use parking_lot::Mutex;
use std::collections::HashMap;

#[cfg(any(test, feature = "internal-testing"))]
fn usize_to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

/// Deterministic mock backend for testing (synchronous).
pub struct MockCloudBackend {
    storage: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    gens: Arc<Mutex<HashMap<String, u64>>>,
    next_generation: std::sync::atomic::AtomicU64,
    /// Serializes conditional mutation checks with their corresponding write
    /// or delete. Separate storage and generation maps otherwise permit a
    /// stale request to pass a read-then-write race.
    mutation_lock: Arc<Mutex<()>>,
    uploads: Arc<Mutex<Vec<(String, u64)>>>,
    downloads: Arc<Mutex<Vec<String>>>,
    #[cfg(any(test, feature = "internal-testing"))]
    get_timeouts: Arc<Mutex<Vec<std::time::Duration>>>,
    range_downloads: Arc<Mutex<Vec<String>>>,
}
impl MockCloudBackend {
    #[must_use]
    pub fn new() -> Self {
        Self {
            storage: Arc::new(Mutex::new(HashMap::new())),
            gens: Arc::new(Mutex::new(HashMap::new())),
            next_generation: std::sync::atomic::AtomicU64::new(1),
            mutation_lock: Arc::new(Mutex::new(())),
            uploads: Arc::new(Mutex::new(Vec::new())),
            downloads: Arc::new(Mutex::new(Vec::new())),
            #[cfg(any(test, feature = "internal-testing"))]
            get_timeouts: Arc::new(Mutex::new(Vec::new())),
            range_downloads: Arc::new(Mutex::new(Vec::new())),
        }
    }

    #[must_use]
    pub fn get_uploads(&self) -> Vec<(String, u64)> {
        self.uploads.lock().clone()
    }

    #[must_use]
    pub fn get_downloads(&self) -> Vec<String> {
        self.downloads.lock().clone()
    }

    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn get_request_timeouts(&self) -> Vec<std::time::Duration> {
        self.get_timeouts.lock().clone()
    }

    #[must_use]
    pub fn get_range_downloads(&self) -> Vec<String> {
        self.range_downloads.lock().clone()
    }

    pub fn clear_history(&self) {
        self.uploads.lock().clear();
        self.downloads.lock().clear();
        #[cfg(any(test, feature = "internal-testing"))]
        self.get_timeouts.lock().clear();
        self.range_downloads.lock().clear();
    }
}

impl Default for MockCloudBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl crate::cloud::CloudReadCapability for MockCloudBackend {
    #[cfg(any(test, feature = "internal-testing"))]
    fn submit_get_with_timeout(
        &self,
        key: &str,
        timeout: std::time::Duration,
        callback: CloudCallback,
    ) {
        self.get_timeouts.lock().push(timeout);
        self.submit_get(key, callback);
    }

    fn submit_get_range_with_identity(
        &self,
        key: &str,
        start: u64,
        end: u64,
        expected: StorageObjectMetadata,
        _timeout: std::time::Duration,
        callback: CloudCallback,
    ) {
        self.range_downloads.lock().push(key.to_string());
        let _guard = self.mutation_lock.lock();
        let storage = self.storage.lock();
        let result = (|| {
            let data = storage
                .get(key)
                .ok_or_else(|| CloudError::NotFound(key.into()))?;
            let generation = self.gens.lock().get(key).copied().unwrap_or_default();
            let actual = StorageObjectMetadata {
                size: data.len() as u64,
                etag: format!("mock-gen-{generation}"),
                generation: Some(crate::ObjectGeneration::S3(generation.to_string())),
            };
            if !actual.same_version(&expected) {
                return Err(CloudError::PreconditionFailed(
                    "remote SST version changed".into(),
                ));
            }
            let start =
                usize::try_from(start).map_err(|error| CloudError::Protocol(error.to_string()))?;
            let end =
                usize::try_from(end).map_err(|error| CloudError::Protocol(error.to_string()))?;
            data.get(start..end)
                .map(<[u8]>::to_vec)
                .ok_or_else(|| CloudError::Protocol("range exceeds object".into()))
        })();
        let _ = callback.send(CloudEvent::GetRange {
            key: key.into(),
            start,
            end: Some(end),
            result,
        });
    }

    fn submit_get(&self, key: &str, callback: CloudCallback) {
        let key = key.to_string();
        let result = self
            .storage
            .lock()
            .get(&key)
            .cloned()
            .ok_or(MidgeError::NotFound);
        self.downloads.lock().push(key.clone());
        let event = CloudEvent::Get {
            key,
            result: cloud_outcome_from_result(result),
        };
        let _ = callback.send(event);
    }

    fn submit_get_with_metadata(&self, key: &str, callback: CloudCallback) {
        self.downloads.lock().push(key.to_string());
        let _guard = self.mutation_lock.lock();
        let data = self.storage.lock().get(key).cloned();
        let generation = self.gens.lock().get(key).copied();
        let result = match (data, generation) {
            (Some(data), Some(generation)) => CloudOutcome::Ok((
                data.clone(),
                ObjectMetadata {
                    size: data.len() as u64,
                    etag: format!("mock-gen-{generation}"),
                    generation: Some(crate::ObjectGeneration::S3(generation.to_string())),
                },
            )),
            _ => CloudOutcome::Err(CloudError::NotFound(key.to_string())),
        };
        let _ = callback.send(CloudEvent::GetWithMetadata {
            key: key.to_string(),
            result,
        });
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn submit_get_range(&self, key: &str, start: u64, end: Option<u64>, callback: CloudCallback) {
        let key = key.to_string();
        let result = self
            .storage
            .lock()
            .get(&key)
            .map(|data| {
                let end_idx =
                    usize::try_from(end.unwrap_or(usize_to_u64(data.len()))).unwrap_or(usize::MAX);
                let start_idx = usize::try_from(start).unwrap_or(usize::MAX);
                data[start_idx..end_idx].to_vec()
            })
            .ok_or(MidgeError::NotFound);
        let event = CloudEvent::GetRange {
            key,
            start,
            end,
            result: cloud_outcome_from_result(result),
        };
        let _ = callback.send(event);
    }
}

impl crate::cloud::CloudWriteCapability for MockCloudBackend {
    fn submit_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: CloudCallback,
    ) {
        let key = key.to_string();
        let _mutation = self.mutation_lock.lock();
        // Honor `If-None-Match: *` (conditional create).
        let if_none_match = headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("if-none-match") && v == "*");
        if if_none_match && self.storage.lock().contains_key(&key) {
            // Simulate conditional failure (precondition failed)
            let event = CloudEvent::Put {
                key,
                result: CloudOutcome::Err(CloudError::PreconditionFailed(
                    "precondition failed".to_string(),
                )),
            };
            let _ = callback.send(event);
            return;
        }

        // Honor `If-Match: <etag>` (conditional update).
        // If object missing → precondition failed. If etag mismatches → precondition failed.
        if let Some((_, expected)) = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("if-match"))
        {
            let exists = self.storage.lock().contains_key(&key);
            if !exists {
                let event = CloudEvent::Put {
                    key,
                    result: CloudOutcome::Err(CloudError::PreconditionFailed(
                        "precondition failed".to_string(),
                    )),
                };
                let _ = callback.send(event);
                return;
            }

            // compare expected value to stored generation-based etag
            let gens_lock = self.gens.lock();
            let current_gen = gens_lock.get(&key).copied().unwrap_or(0);
            let current_etag = format!("mock-gen-{current_gen}");
            if expected != &current_etag {
                let event = CloudEvent::Put {
                    key,
                    result: CloudOutcome::Err(CloudError::PreconditionFailed(
                        "precondition failed".to_string(),
                    )),
                };
                let _ = callback.send(event);
                return;
            }
        }

        if let Some((_, expected)) = headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("x-goog-if-generation-match"))
        {
            let current = self.gens.lock().get(&key).copied();
            if current.is_none_or(|generation| generation.to_string() != *expected) {
                let _ = callback.send(CloudEvent::Put {
                    key,
                    result: CloudOutcome::Err(CloudError::PreconditionFailed(
                        "precondition failed".to_string(),
                    )),
                });
                return;
            }
        }

        // Version IDs are distinct from If-Match ETags. Keep versions unique
        // across deletion so a stale pin can never read a recreated object.
        let new_gen = self
            .next_generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        {
            let mut store = self.storage.lock();
            store.insert(key.clone(), data.clone());
        }
        self.gens.lock().insert(key.clone(), new_gen);

        self.uploads.lock().push((key.clone(), data.len() as u64));
        let event = CloudEvent::Put {
            key,
            result: CloudOutcome::Ok(()),
        };
        let _ = callback.send(event);
    }
}

impl crate::cloud::CloudDeleteCapability for MockCloudBackend {
    fn submit_delete(&self, key: &str, headers: Vec<(String, String)>, callback: CloudCallback) {
        let key = key.to_string();
        let _mutation = self.mutation_lock.lock();
        if let Some((_, expected)) = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("if-match"))
        {
            // Deleting an absent object succeeds, conditional or not, as on
            // every real provider.
            let exists = self.storage.lock().contains_key(&key);
            if !exists {
                let event = CloudEvent::Delete {
                    key,
                    result: CloudOutcome::Ok(()),
                };
                let _ = callback.send(event);
                return;
            }

            let current_gen = self.gens.lock().get(&key).copied().unwrap_or(0);
            let current_etag = format!("mock-gen-{current_gen}");
            if expected.trim_matches('"') != current_etag {
                let event = CloudEvent::Delete {
                    key,
                    result: CloudOutcome::Err(CloudError::PreconditionFailed(
                        "precondition failed".to_string(),
                    )),
                };
                let _ = callback.send(event);
                return;
            }
        }

        if let Some((_, expected)) = headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("x-goog-if-generation-match"))
        {
            if let Some(current) = self.gens.lock().get(&key).copied() {
                if current.to_string() != *expected {
                    let _ = callback.send(CloudEvent::Delete {
                        key,
                        result: CloudOutcome::Err(CloudError::PreconditionFailed(
                            "precondition failed".to_string(),
                        )),
                    });
                    return;
                }
            }
        }

        self.storage.lock().remove(&key);
        self.gens.lock().remove(&key);
        let event = CloudEvent::Delete {
            key,
            result: CloudOutcome::Ok(()),
        };
        let _ = callback.send(event);
    }
}

impl crate::cloud::CloudListCapability for MockCloudBackend {
    fn list_page(
        &self,
        prefix: &str,
        page: CloudListPageRequest,
        options: CloudRequestOptions,
        callback: CloudListPageCallback,
    ) {
        let result = (|| {
            page.validate(prefix)?;
            if options.timeout().is_some_and(|timeout| timeout.is_zero()) {
                return Err(CloudError::Timeout(
                    "mock LIST page exhausted deadline".into(),
                ));
            }
            let storage = self.storage.lock();
            let mut selected = std::collections::BTreeSet::new();
            for key in storage.keys().filter(|key| {
                key.starts_with(prefix)
                    && page.continuation.as_ref().is_none_or(|after| *key > after)
            }) {
                selected.insert(key);
                if selected.len() > page.max_keys + 1 {
                    selected.pop_last();
                }
            }
            let more = selected.len() > page.max_keys;
            let keys = selected
                .into_iter()
                .take(page.max_keys)
                .cloned()
                .collect::<Vec<_>>();
            let next = more.then(|| keys.last().cloned()).flatten();
            page.accept(prefix, keys, next).map(Some)
        })();
        let _ = callback.send(result);
    }

    fn submit_list(&self, prefix: &str, callback: CloudCallback) {
        let prefix = prefix.to_string();
        let results: Vec<_> = self
            .storage
            .lock()
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        let event = CloudEvent::List {
            prefix,
            result: CloudOutcome::Ok(results),
        };
        let _ = callback.send(event);
    }
}

impl crate::cloud::CloudHeadCapability for MockCloudBackend {
    fn submit_head(&self, key: &str, callback: CloudCallback) {
        let key = key.to_string();
        // A put changes the data before the generation. Without this lock a
        // HEAD between the two names new data by its old version.
        let _guard = self.mutation_lock.lock();
        let result = self
            .storage
            .lock()
            .get(&key)
            .map(|data| {
                // ETag is generation based and independent from content length.
                let gen = self.gens.lock().get(&key).copied().unwrap_or(0);
                ObjectMetadata {
                    size: data.len() as u64,
                    etag: format!("mock-gen-{gen}"),
                    generation: Some(crate::ObjectGeneration::S3(gen.to_string())),
                }
            })
            .ok_or(MidgeError::NotFound);
        let event = CloudEvent::Head {
            key,
            result: cloud_outcome_from_result(result),
        };
        let _ = callback.send(event);
    }
}

impl CloudBackend for MockCloudBackend {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloud::{CloudHeadCapability, CloudWriteCapability};

    #[test]
    fn should_reject_a_pinned_read_when_a_mock_table_is_recreated_at_the_same_size() {
        use crate::cloud::{BlockingCloud, CloudDeleteCapability};
        use cntryl_midge_core::common::OperationDeadline;

        // Arrange
        let backend = Arc::new(MockCloudBackend::new());
        let cloud = CloudStorage::new(backend.clone(), String::new());
        let deadline = OperationDeadline::from_budget(std::time::Duration::from_secs(10));
        let io = BlockingCloud::new(&cloud, &deadline);
        io.put_with_headers("table", vec![1], vec![]).unwrap();
        let original = io.range_identity("table").unwrap().unwrap();

        // Act
        let (tx, rx) = std::sync::mpsc::channel();
        backend.submit_delete("table", vec![], tx);
        assert!(matches!(
            rx.recv().unwrap(),
            CloudEvent::Delete {
                result: CloudOutcome::Ok(()),
                ..
            }
        ));
        io.put_with_headers("table", vec![2], vec![]).unwrap();
        let replacement = io.range_identity("table").unwrap().unwrap();
        let stale = io.get_identity_range("table", original.clone());

        // Assert
        assert!(stale.is_err());
        assert!(original.generation.is_some());
        assert_ne!(original.generation, replacement.generation);
    }

    #[test]
    fn should_name_new_data_by_its_new_version_when_head_meets_a_running_put() {
        // Arrange: a second put has stored its data, but not its generation.
        let cloud = MockCloudBackend::new();
        let (put, _put_result) = std::sync::mpsc::channel();
        cloud.submit_put("object", vec![1], Vec::new(), put);
        let running_put = cloud.mutation_lock.lock();
        cloud.storage.lock().insert("object".into(), vec![2; 2]);
        let (callback, head) = std::sync::mpsc::channel();

        // Act
        let (early, settled) = std::thread::scope(|scope| {
            scope.spawn(|| cloud.submit_head("object", callback));
            let early = head.recv_timeout(std::time::Duration::from_millis(50));
            cloud.gens.lock().insert("object".into(), 2);
            drop(running_put);
            (early, head.recv_timeout(std::time::Duration::from_secs(30)))
        });

        // Assert
        assert!(early.is_err(), "HEAD answered during the put: {early:?}");
        assert!(
            matches!(
                &settled,
                Ok(CloudEvent::Head { result: CloudOutcome::Ok(object), .. })
                    if object.size == 2 && object.etag == "mock-gen-2"
            ),
            "{settled:?}"
        );
    }
}
