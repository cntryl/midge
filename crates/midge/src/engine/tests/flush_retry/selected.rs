use super::super::selected_cloud_recovery::selected;
use super::*;
use cntryl_midge_storage::{
    cloud::{self, forward_cloud_backend},
    simulation::{Schedule, SimulatedObjectStore},
};

struct HeldTable {
    inner: SimulatedObjectStore,
    gate: Arc<PublicationGate>,
}

impl cloud::CloudBackend for HeldTable {}
impl cloud::CloudHeadCapability for HeldTable {
    forward_cloud_backend!(inner; submit_head);
}
impl cloud::CloudDeleteCapability for HeldTable {
    forward_cloud_backend!(inner; submit_delete);
}
impl cloud::CloudReadCapability for HeldTable {
    forward_cloud_backend!(inner; submit_get, submit_get_with_metadata, submit_get_range, submit_get_range_with_identity);
}
impl cloud::CloudListCapability for HeldTable {
    forward_cloud_backend!(inner; submit_list);

    fn list_page(
        &self,
        prefix: &str,
        page: cloud::CloudListPageRequest,
        options: cloud::CloudRequestOptions,
        callback: cloud::CloudListPageCallback,
    ) {
        self.inner.list_page(prefix, page, options, callback);
    }
}

impl cloud::CloudWriteCapability for HeldTable {
    fn submit_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: cloud::CloudCallback,
    ) {
        if !key.starts_with("sst/") {
            return self.inner.submit_put(key, data, headers, callback);
        }
        let publication = Publication {
            key: key.into(),
            len: u64::try_from(data.len()).unwrap(),
            crc32c: crc32c::crc32c(&data),
            if_absent: headers
                .iter()
                .any(|(name, value)| name.eq_ignore_ascii_case("if-none-match") && value == "*"),
            started: Instant::now(),
            completed: false,
        };
        let Some(index) = self.gate.enter(publication, HANG_BOUND) else {
            let _ = callback.send(cloud::CloudEvent::Put {
                key: key.into(),
                result: Err(cloud::CloudError::Timeout("table gate expired".into())),
            });
            return;
        };
        self.inner.submit_put(key, data, headers, callback);
        self.gate.lock().requests[index].completed = self.inner.object(key).is_some();
    }
}

fn assert_one_publication(
    engine: &Engine,
    objects: &SimulatedObjectStore,
    gate: &PublicationGate,
) -> MidgeResult<()> {
    let publications = gate.publications();
    assert_eq!(publications.len(), 1, "retry duplicated SST publication");
    let publication = &publications[0];
    assert!(publication.completed);
    assert!(publication.if_absent);
    let bytes = objects.object(&publication.key).expect("published table");
    assert_eq!(u64::try_from(bytes.len()).unwrap(), publication.len);
    assert_eq!(crc32c::crc32c(&bytes), publication.crc32c);
    assert_eq!(objects.stored_bytes_under("sst/"), publication.len);
    let verified = engine.storage_verifier().verify_storage(WORKER_WAIT)?;
    assert_eq!(verified.manifest_files_verified, 1);
    assert_eq!(verified.sst_files_verified, 1);
    Ok(())
}

#[test]
fn should_complete_one_cloud_flush_when_abandoned_barrier_callers_retry() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let gate = Arc::new(PublicationGate::default());
    let options = OpenOptions::cloud_simulated(directory.path(), "flush-retry", "db")
        .object_store_for_testing(Arc::new(HeldTable {
            inner: objects.process(),
            gate: gate.clone(),
        }))
        .background_compaction(false)
        .build()?;
    let mut engine = Engine::open(options.clone())?;
    let cf = engine.get_column_family("default").unwrap();
    acknowledge_rows(&engine, &cf)?;
    let original = selected(&objects)?.manifest;

    // Act: abandoning three response routes must leave the accepted job intact.
    abandon_accepted_flush(&engine, &gate, &cf);
    let second = engine.flush_cf_with_timeout(&cf, CALLER_WAIT);
    assert!(matches!(second, Err(MidgeError::Timeout(_))), "{second:?}");
    assert!(engine.is_primary_lease_healthy());
    assert_eq!(gate.publications().len(), 1);
    assert_eq!(selected(&objects)?.manifest, original);
    assert_acknowledged_rows(&engine, &cf)?;
    gate.release();
    engine.flush_cf(&cf)?;
    engine.flush_cf(&cf)?;

    // Assert: retries converge on the same immutable table through reopen.
    assert_ne!(selected(&objects)?.manifest, original);
    assert_one_publication(&engine, &objects, &gate)?;
    assert_acknowledged_rows(&engine, &cf)?;
    assert!(engine.is_primary_lease_healthy());
    engine.shutdown(WORKER_WAIT)?;
    let mut reopened = Engine::open(options)?;
    let reopened_cf = reopened.get_column_family("default").unwrap();
    assert_acknowledged_rows(&reopened, &reopened_cf)?;
    reopened.flush_cf(&reopened_cf)?;
    assert_one_publication(&reopened, &objects, &gate)?;
    reopened.shutdown(WORKER_WAIT)
}
