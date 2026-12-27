//! Meter at the provider boundary, where retries and whole-object reads
//! are visible. The eager simulator completes each submitted operation inline.
use cntryl_midge_storage::cloud::{
    CloudBackend, CloudCallback, CloudDeleteCapability, CloudEvent, CloudHeadCapability,
    CloudListCapability, CloudReadCapability, CloudWriteCapability, ObjectMetadata,
};
use cntryl_midge_storage::simulation::{Operation, SimulatedObjectStore};
use hsse::Metrics;
use std::sync::{mpsc, Mutex};
use std::time::Duration;

pub struct Provider {
    store: SimulatedObjectStore,
    metrics: Mutex<Metrics>,
}

impl Provider {
    pub fn new() -> Self {
        Self {
            store: SimulatedObjectStore::eager(),
            metrics: Mutex::default(),
        }
    }

    pub fn metrics(&self) -> Metrics {
        *self.metrics.lock().unwrap()
    }

    pub fn verify_counts(&self) {
        let counts = self.store.request_counts();
        let count = |op| counts.get(&op).copied().unwrap_or_default();
        let metrics = self.metrics();
        assert_eq!(metrics.heads, count(Operation::Head));
        assert_eq!(
            metrics.gets,
            count(Operation::Get) + count(Operation::RangeRead)
        );
    }

    fn read(&self, callback: &CloudCallback, submit: impl FnOnce(CloudCallback)) {
        let (tx, rx) = mpsc::channel();
        submit(tx);
        let event = rx.recv().unwrap();
        let bytes = match &event {
            CloudEvent::Get { result, .. } | CloudEvent::GetRange { result, .. } => {
                result.as_ref().map_or(0, Vec::len)
            }
            CloudEvent::GetWithMetadata { result, .. } => {
                result.as_ref().map_or(0, |(bytes, _)| bytes.len())
            }
            _ => unreachable!("GET response"),
        };
        let mut metrics = self.metrics.lock().unwrap();
        metrics.gets += 1;
        metrics.fetched += bytes as u64;
        drop(metrics);
        let _ = callback.send(event);
    }
}

impl CloudBackend for Provider {}

impl CloudReadCapability for Provider {
    fn submit_get(&self, key: &str, callback: CloudCallback) {
        self.read(&callback, |tx| self.store.submit_get(key, tx));
    }

    fn submit_get_with_metadata(&self, key: &str, callback: CloudCallback) {
        self.read(&callback, |tx| self.store.submit_get_with_metadata(key, tx));
    }

    fn submit_get_range(&self, key: &str, start: u64, end: Option<u64>, callback: CloudCallback) {
        self.read(&callback, |tx| {
            self.store.submit_get_range(key, start, end, tx);
        });
    }

    fn submit_get_range_with_identity(
        &self,
        key: &str,
        start: u64,
        end: u64,
        expected: ObjectMetadata,
        timeout: Duration,
        callback: CloudCallback,
    ) {
        self.read(&callback, |tx| {
            self.store
                .submit_get_range_with_identity(key, start, end, expected, timeout, tx);
        });
    }
}

impl CloudHeadCapability for Provider {
    fn submit_head(&self, key: &str, callback: CloudCallback) {
        self.metrics.lock().unwrap().heads += 1;
        self.store.submit_head(key, callback);
    }
}

impl CloudWriteCapability for Provider {
    fn submit_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: CloudCallback,
    ) {
        self.metrics.lock().unwrap().written += data.len() as u64;
        self.store.submit_put(key, data, headers, callback);
    }
}

impl CloudDeleteCapability for Provider {
    fn submit_delete(&self, key: &str, headers: Vec<(String, String)>, callback: CloudCallback) {
        self.store.submit_delete(key, headers, callback);
    }
}

impl CloudListCapability for Provider {
    fn submit_list(&self, prefix: &str, callback: CloudCallback) {
        self.store.submit_list(prefix, callback);
    }
}
