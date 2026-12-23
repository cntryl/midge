//! Actual manual compaction across one caller budget and three durable phases.
//!
//! The real response route's original registration and configured wait budget
//! establish the manual obligation before preparation and filename mirroring.
//!
//! This drives the actual compute actor, conditional provider metadata lease,
//! coordinator authority transitions and non-inline three-phase publisher.
//! `MockCloudBackend` delegates real immutable bytes, `ETags` and conditional writes;
//! this is an owner/accounting fixture, not native socket-cancellation proof.
//! The SST inputs are genuine seeded rows, not public transaction acks.
//!
use super::*;
use crate::runtime::actors::compaction::publication::{
    CompactionPublishActor, CompactionPublishPhase,
};
use cntryl_midge_core::common::OperationDeadline;
use cntryl_midge_durability::lease::{LeaseGuard, PrimaryLease as _};
use cntryl_midge_storage::cloud::{
    CloudBackend, CloudCallback, CloudEvent, CloudStorage, MockCloudBackend,
};
use cntryl_midge_storage::cloud::{CloudReadCapability, CloudWriteCapability};

mod authority_timeout_tests;
mod deadline_owner_tests;
mod queued_phase_tests;

const CALLER_BUDGET: Duration = Duration::from_secs(5);
// Keep the ordinary provider cap above the aggregate caller allowance.
// Target-phase expiry must not require wasting time in an unrelated earlier
// phase just to make its remaining allowance smaller than the provider cap.
const PROVIDER_CAP: Duration = Duration::from_secs(8);
/// Only ends a test that hangs. A slow machine does not reach it.
const FIXTURE_WAIT: Duration = Duration::from_mins(2);
const MANUAL_REQUEST: u64 = 92_400;
const COMMITTED_POINTER_KEY: &str = "metadata/committed-pointer.v1";

#[derive(Clone, Copy, Debug)]
struct MetadataHold {
    phase: CompactionPublishPhase,
    until: Instant,
}

#[derive(Clone, Debug)]
struct MetadataIoEvidence {
    phase: CompactionPublishPhase,
    key: String,
    delegated_at: Instant,
    forwarded_at: Instant,
    provider_budget: Option<Duration>,
    genuine_success: bool,
}

#[derive(Clone, Debug)]
struct CasEvidence {
    key: String,
    condition: String,
    committed_at: Instant,
    forwarded_at: Instant,
    before: Vec<u8>,
    after: Vec<u8>,
    before_etag: String,
    after_etag: String,
    lease_before: Vec<u8>,
    lease_after: Vec<u8>,
}

struct HeldRetentionRead {
    callback: CloudCallback,
    event: CloudEvent,
}

impl HeldRetentionRead {
    fn release(self, event_loop: &EventLoop) {
        assert!(
            event_loop
                .actors
                .cloud_coordinator
                .metadata_mirror
                .is_running(),
            "the retention read must still be in flight at caller settlement"
        );
        self.callback
            .send(self.event)
            .expect("release retention read");
    }
}

#[derive(Default)]
struct PhasedMetadataBackend {
    inner: MockCloudBackend,
    hold: Mutex<Option<MetadataHold>>,
    release: AtomicBool,
    observations: Mutex<Vec<MetadataIoEvidence>>,
    cas_hold: Mutex<Option<Instant>>,
    cas_writes: Mutex<Vec<CasEvidence>>,
    retention_read: Mutex<Option<crossbeam::channel::Sender<HeldRetentionRead>>>,
}

impl PhasedMetadataBackend {
    fn arm_cas(&self, until: Instant) {
        assert!(self.cas_hold.lock().unwrap().replace(until).is_none());
    }

    fn descriptor(&self, key: &str) -> (Vec<u8>, cntryl_midge_storage::StorageObjectMetadata) {
        let (tx, rx) = std::sync::mpsc::channel();
        self.inner.submit_get_with_metadata(key, tx);
        match rx
            .recv_timeout(PROVIDER_CAP)
            .expect("actual descriptor read")
        {
            CloudEvent::GetWithMetadata {
                key: actual,
                result: Ok(value),
            } if actual == key => value,
            event => panic!("required actual descriptor: {event:?}"),
        }
    }

    fn conditional_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: CloudCallback,
    ) {
        // A background mirror writes the same keys. Only the real publication
        // worker may consume a phase-specific hold, including a pointer CAS.
        let publisher = std::thread::current().name() == Some("midge-compaction-publish");
        if publisher
            && (key.starts_with("manifest/")
                || (key.starts_with("metadata/") && key != COMMITTED_POINTER_KEY))
        {
            if let Some(hold) = self.hold.lock().unwrap().take() {
                self.held_metadata_put(key, data, headers, &callback, hold);
                return;
            }
        }
        let condition = headers.iter().find_map(|(header, value)| {
            header
                .eq_ignore_ascii_case("if-match")
                .then(|| value.clone())
        });
        let hold = if publisher && key == COMMITTED_POINTER_KEY && condition.is_some() {
            self.cas_hold.lock().unwrap().take()
        } else {
            None
        };
        let Some(until) = hold else {
            self.inner.submit_put(key, data, headers, callback);
            return;
        };
        let (before, before_metadata) = self.descriptor(key);
        let lease_before = self
            .descriptor(cntryl_midge_core::cloud_layout::CloudObjectLayout::LEASE_OBJECT_KEY)
            .0;
        let (tx, rx) = std::sync::mpsc::channel();
        self.inner.submit_put(key, data, headers, tx);
        let event = rx
            .recv_timeout(PROVIDER_CAP)
            .expect("actual conditional PUT");
        if matches!(&event, CloudEvent::Put { key: actual, result: Ok(()) } if actual == key) {
            let committed_at = Instant::now();
            let (after, after_metadata) = self.descriptor(key);
            while Instant::now() < until && !self.release.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(5));
            }
            self.cas_writes.lock().unwrap().push(CasEvidence {
                key: key.into(),
                condition: condition.expect("actual If-Match"),
                committed_at,
                forwarded_at: Instant::now(),
                before,
                after,
                before_etag: before_metadata.etag,
                after_etag: after_metadata.etag,
                lease_before,
                lease_after: self
                    .descriptor(
                        cntryl_midge_core::cloud_layout::CloudObjectLayout::LEASE_OBJECT_KEY,
                    )
                    .0,
            });
        }
        let _ = callback.send(event);
    }

    fn held_metadata_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: &CloudCallback,
        hold: MetadataHold,
    ) {
        let provider_budget = headers
            .iter()
            .find(|(name, _)| {
                name.eq_ignore_ascii_case(cntryl_midge_storage::cloud::REQUEST_TIMEOUT_HEADER)
            })
            .and_then(|(_, value)| cntryl_midge_storage::cloud::parse_request_timeout(value).ok());
        let length = data.len();
        let checksum = crc32c::crc32c(&data);
        let delegated_at = Instant::now();
        let (tx, rx) = std::sync::mpsc::channel();
        self.inner.submit_put(key, data, headers, tx);
        let event = rx
            .recv_timeout(PROVIDER_CAP)
            .expect("actual immutable metadata PUT");
        let genuine_success = matches!(&event, CloudEvent::Put { key: actual, result: Ok(()) } if actual == key)
            && {
                let (actual, metadata) = self.descriptor(key);
                actual.len() == length
                    && crc32c::crc32c(&actual) == checksum
                    && !metadata.etag.is_empty()
            };
        while Instant::now() < hold.until && !self.release.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(5));
        }
        self.observations.lock().unwrap().push(MetadataIoEvidence {
            phase: hold.phase,
            key: key.into(),
            delegated_at,
            forwarded_at: Instant::now(),
            provider_budget,
            genuine_success,
        });
        let _ = callback.send(event);
    }

    fn arm(&self, phase: CompactionPublishPhase, until: Instant) {
        let previous = self
            .hold
            .lock()
            .unwrap()
            .replace(MetadataHold { phase, until });
        assert!(
            previous.is_none(),
            "the preceding real metadata write must consume its hold"
        );
    }

    fn metadata_get(&self, key: &str, timeout: Option<Duration>, callback: &CloudCallback) {
        let (observed, result) = std::sync::mpsc::channel();
        self.inner.submit_get_with_metadata(key, observed);
        let event = result
            .recv_timeout(PROVIDER_CAP)
            .expect("actual delegated metadata read");
        let _ = timeout;
        if key == COMMITTED_POINTER_KEY
            && std::thread::current().name() == Some("midge-metadata-mirror")
        {
            if let Some(entered) = self.retention_read.lock().unwrap().take() {
                // Transfer the real provider result without completing the
                // worker's read. Dropping the callback also unblocks teardown.
                let _ = entered.send(HeldRetentionRead {
                    callback: callback.clone(),
                    event,
                });
                return;
            }
        }
        // Forward the unchanged real result. Production checks the absolute
        // deadline after synchronous submission before crediting a late reply.
        let _ = callback.send(event);
    }
}

impl cntryl_midge_storage::cloud::CloudReadCapability for PhasedMetadataBackend {
    fn submit_get(&self, key: &str, callback: CloudCallback) {
        self.inner.submit_get(key, callback);
    }

    fn submit_get_with_metadata(&self, key: &str, callback: CloudCallback) {
        self.metadata_get(key, None, &callback);
    }

    fn submit_get_with_metadata_with_timeout(
        &self,
        key: &str,
        timeout: Duration,
        callback: CloudCallback,
    ) {
        self.metadata_get(key, Some(timeout), &callback);
    }

    fn submit_get_range(&self, key: &str, start: u64, end: Option<u64>, callback: CloudCallback) {
        self.inner.submit_get_range(key, start, end, callback);
    }
}

impl cntryl_midge_storage::cloud::CloudWriteCapability for PhasedMetadataBackend {
    fn submit_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: CloudCallback,
    ) {
        self.conditional_put(key, data, headers, callback);
    }
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability for PhasedMetadataBackend {
    fn submit_delete(&self, key: &str, headers: Vec<(String, String)>, callback: CloudCallback) {
        self.inner.submit_delete(key, headers, callback);
    }
}

impl cntryl_midge_storage::cloud::CloudListCapability for PhasedMetadataBackend {
    fn submit_list(&self, prefix: &str, callback: CloudCallback) {
        self.inner.submit_list(prefix, callback);
    }
}

impl cntryl_midge_storage::cloud::CloudHeadCapability for PhasedMetadataBackend {
    fn submit_head(&self, key: &str, callback: CloudCallback) {
        self.inner.submit_head(key, callback);
    }
}

impl CloudBackend for PhasedMetadataBackend {}

#[derive(Debug)]
struct PhaseEvidence {
    phase: CompactionPublishPhase,
    completed_at: Instant,
    error: Option<MidgeError>,
}

struct BudgetFixture {
    el: EventLoop,
    compute: crossbeam::channel::Receiver<RuntimeMsg>,
    cloud: Arc<CloudStorage>,
    backend: Arc<PhasedMetadataBackend>,
    lease: Arc<cntryl_midge_durability::lease::CloudStorageLease>,
    _token: LeaseGuard,
    inputs: Vec<(String, Vec<u8>)>,
    outputs: Vec<String>,
    stopped: bool,
}

impl BudgetFixture {
    fn new() -> MidgeResult<Self> {
        Self::new_with_all_families(false)
    }

    fn new_with_all_families(all_families: bool) -> MidgeResult<Self> {
        let (mut el, compute, _) = cloud_debt(4)?;
        // Finish the seed's accepted mirror/name continuations under their
        // original authority before this fixture installs its own provider.
        el.drain_metadata_mirror_within(&OperationDeadline::from_budget(FIXTURE_WAIT))?;
        assert_eq!(
            el.publication.metadata_publication_lock.pending_captures(),
            0,
            "seed authority must have no unresolved metadata cut before rebinding"
        );
        // One actual generation; independent multi-CF coverage is separate.
        if !all_families {
            el.state
                .manifest
                .test_mut()
                .files
                .retain(|file| file.cf_id == 0);
        }
        el.state.set_compaction_enabled(false);
        el.routing.runtime_response_timeout = CALLER_BUDGET;
        cntryl_midge_durability::metadata::ManifestPersistence::save(
            &el.state.db_path,
            &el.state.manifest,
        )
        .map_err(MidgeError::Internal)?;
        let inputs = el
            .state
            .manifest
            .files
            .iter()
            .map(|file| {
                Ok((
                    file.name.clone(),
                    std::fs::read(el.state.host_sst_dir().join(&file.name))?,
                ))
            })
            .collect::<MidgeResult<Vec<_>>>()?;
        let backend = Arc::new(PhasedMetadataBackend::default());
        let cloud = Arc::new(CloudStorage::new_with_timeout(
            backend.clone(),
            String::new(),
            PROVIDER_CAP,
        ));
        let lease = Arc::new(
            cntryl_midge_durability::lease::CloudStorageLease::new_provider_backed(
                cntryl_midge_durability::lease::CloudLeaseConfig {
                    bucket: "test".into(),
                    prefix: "compaction-budget".into(),
                },
                el.state.db_path.clone(),
                Arc::clone(&cloud),
            ),
        );
        let token = Arc::clone(&lease)
            .try_acquire()
            .map_err(|error| error.into_validation_error("fixture lease acquisition"))?;
        el.authority.fencing.writer_epoch = lease.epoch();
        el.authority.fencing.leader_holder_id = Some(lease.holder_id());
        el.authority.fencing.leader_store = lease.get_leader_store();
        el.authority.fencing.lease_validity = Some(lease.lease_validity());
        el.authority.fencing.lease_healthy = Some(Arc::new(AtomicBool::new(true)));
        el.actors.cloud_coordinator.cloud_metadata_storage = Some(Arc::clone(&cloud));
        let (publication_tx, publication_rx) = crossbeam::channel::unbounded();
        el.actors.compaction_publish_actor = CompactionPublishActor::new(publication_tx, false)?;
        el.publication.compaction_publish_result_rx = publication_rx;
        let mut fixture = Self {
            el,
            compute,
            cloud,
            backend,
            lease,
            _token: token,
            inputs,
            outputs: Vec::new(),
            stopped: false,
        };
        fixture.seed_committed_metadata()?;
        assert_eq!(
            fixture
                .el
                .publication
                .metadata_publication_lock
                .pending_captures(),
            0,
            "manual origin must start without inherited metadata ownership"
        );
        Ok(fixture)
    }

    fn seed_committed_metadata(&mut self) -> MidgeResult<()> {
        let store = self
            .lease
            .get_leader_store()
            .expect("actual provider authority");
        let deadline = OperationDeadline::from_budget(FIXTURE_WAIT);
        crate::runtime::hybrid_persistence::mirror_control_metadata_within(
            crate::runtime::hybrid_persistence::CloudMetadataMirrorContext {
                cloud: &self.cloud,
                fs: self.el.state.fs.as_ref(),
                publication_lock: &self.el.publication.metadata_publication_lock,
                lock_wait_budget: PROVIDER_CAP,
                deadline: &deadline,
                authority: crate::runtime::hybrid_persistence::CloudMetadataMirrorAuthority {
                    store: store.as_ref(),
                    holder_id: &self.lease.holder_id(),
                    writer_epoch: self.lease.epoch(),
                },
            },
            |deadline| {
                store
                    .validate_epoch_with_timeout(
                        &self.lease.holder_id(),
                        self.lease.epoch(),
                        deadline.clamp(PROVIDER_CAP),
                    )
                    .map_err(|error| error.into_validation_error("fixture metadata publication"))
            },
        )
    }

    fn start_manual(&mut self) -> (Instant, crossbeam::channel::Receiver<RuntimeResponse>) {
        // Capture only after all fixture/lease/baseline work has finished.
        let started = Instant::now();
        let response =
            self.el
                .routing
                .router
                .register_at_for_test(MANUAL_REQUEST, "CompactAll", started);
        self.el.actors.cloud_coordinator.cloud_maintenance.next =
            crate::runtime::event_loop::cloud_maintenance::MaintenanceTask::Compaction;
        CompactionCoordinator::compact_all(&mut self.el, MANUAL_REQUEST);
        (started, response)
    }

    fn complete_actual_compute(&mut self) {
        let observation = OperationDeadline::from_budget(FIXTURE_WAIT);
        let completion = self
            .compute
            .recv_timeout(observation.remaining())
            .expect("actual compute result");
        match &completion {
            RuntimeMsg::CompactionComplete {
                succeeded: true,
                input_ssts,
                output_ssts,
                cf_id: 0,
                ..
            } => {
                assert_eq!(input_ssts.len(), self.inputs.len());
                self.outputs = output_ssts.clone();
                assert!(!self.outputs.is_empty(), "real finalized output identity");
            }
            actual => panic!("required successful real compute phase: {actual:?}"),
        }
        // The native wakeup precedes the pool's owned result ticket. The real
        // loop polls that ticket; this phase fixture must await the same owner
        // before dispatching once, without consuming any later publication.
        // This fixture has one compute slot and only its first generation is
        // accepted here, so any ready ticket belongs to this exact job.
        while !self.el.actors.compaction_actor.has_ready_compute() {
            assert!(
                !observation.is_expired(),
                "actual compute ticket must settle within its original observation bound"
            );
            std::thread::sleep(observation.remaining().min(Duration::from_millis(1)));
        }
        let (_, messages) = crossbeam::channel::unbounded();
        self.el.handle_runtime_msg(completion, &messages);
        crate::runtime::event_loop::tests::admit_deferred_publication(&mut self.el);
    }

    fn complete_actual_phase(&mut self, next_hold: Option<MetadataHold>) -> PhaseEvidence {
        let completion = self
            .el
            .publication
            .compaction_publish_result_rx
            .recv_timeout(FIXTURE_WAIT)
            .expect("actual publication worker completion");
        let observed = PhaseEvidence {
            phase: completion.phase,
            completed_at: Instant::now(),
            error: completion.result.as_ref().err().map(MidgeError::replay),
        };
        // Arm before the coordinator can submit its next genuine task. This
        // provides deterministic phase construction without thread-name tests
        // or a scheduling sleep between completion and publication submission.
        if let Some(hold) = next_hold {
            self.backend.arm(hold.phase, hold.until);
        }
        CompactionCoordinator::handle_publication_completion(&mut self.el, completion);
        crate::runtime::event_loop::tests::admit_deferred_publication(&mut self.el);
        // A failed publication is kept and finishes in the background, which
        // clears its intent. Hold it until `finish_publication`.
        self.retry_phase_in(Duration::from_hours(1));
        observed
    }

    fn retry_phase_in(&mut self, delay: Duration) {
        let publication = &mut self.el.publication.compaction_publication;
        if let Some(pending) = publication.get_mut() {
            pending.retry_phase_in_for_test(delay);
        }
    }

    fn committed_manifest(&mut self) -> MidgeResult<cntryl_midge_durability::metadata::Manifest> {
        // A strict cold read requires a stable committed pointer throughout hydration.
        self.el
            .drain_metadata_mirror_within(&OperationDeadline::from_budget(FIXTURE_WAIT))?;
        let directory = tempfile::tempdir()?;
        let store = self
            .lease
            .get_leader_store()
            .expect("actual provider authority");
        crate::runtime::cloud_startup::CloudStartupRecovery::hydrate_cloud_metadata(
            &self.cloud,
            store.as_ref(),
            &cntryl_midge_core::io::real::test_root(directory.path()),
            directory.path(),
            cntryl_midge_durability::RecoveryPolicy::Strict,
        )?;
        cntryl_midge_durability::metadata::ManifestPersistence::load(directory.path())
            .map_err(MidgeError::Internal)
    }

    fn exact_output_rows(&self) -> MidgeResult<Vec<(Bytes, KeyState)>> {
        let mut rows = Vec::new();
        for output in &self.outputs {
            let reader = self
                .el
                .actors
                .compaction_actor
                .open_sst_reader(&Path::new("sst").join(output))?;
            rows.extend(reader.scan_range_raw_state(None, None)?);
        }
        Ok(rows)
    }

    fn drive_manual_response(
        &mut self,
        response: &crossbeam::channel::Receiver<RuntimeResponse>,
    ) -> Result<RuntimeResponse, crossbeam::channel::RecvTimeoutError> {
        let until = Instant::now() + FIXTURE_WAIT;
        let (_, messages) = crossbeam::channel::unbounded();
        loop {
            match response.try_recv() {
                Ok(response) => return Ok(response),
                Err(crossbeam::channel::TryRecvError::Disconnected) => {
                    return Err(crossbeam::channel::RecvTimeoutError::Disconnected);
                }
                Err(crossbeam::channel::TryRecvError::Empty) => {}
            }
            self.drive_settlement_turn(&messages);
            if Instant::now() >= until {
                return Err(crossbeam::channel::RecvTimeoutError::Timeout);
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Drive the loop until the kept publication has settled.
    fn finish_publication(&mut self) {
        self.retry_phase_in(Duration::ZERO);
        let until = Instant::now() + FIXTURE_WAIT;
        let (_, messages) = crossbeam::channel::unbounded();
        while self.el.publication.compaction_publication.is_active() {
            self.drive_settlement_turn(&messages);
            assert!(
                Instant::now() < until,
                "a publication must settle after its caller stopped waiting: {}",
                describe_settle_state(&self.el)
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn drive_settlement_turn(&mut self, messages: &crossbeam::channel::Receiver<RuntimeMsg>) {
        // Dispatch restored control work before offering a background turn.
        while let Ok(message) = self.compute.try_recv() {
            self.el.process_one(message, messages);
        }
        if let Some(message) = self.el.routing.pending_msg.take() {
            self.el.process_restored_one(message, messages);
        }
        self.el.run_request_fairness_slot();
    }

    fn reach_retention_read(
        &mut self,
        mut release_prune: controlled_storage::ProviderRelease,
    ) -> HeldRetentionRead {
        let (entered, read) = crossbeam::channel::bounded(1);
        assert!(self
            .backend
            .retention_read
            .lock()
            .unwrap()
            .replace(entered)
            .is_none());
        self.el.make_metadata_retention_due_for_test();
        let (_, messages) = crossbeam::channel::unbounded();
        self.drive_settlement_turn(&messages);
        assert!(!self
            .el
            .actors
            .cloud_coordinator
            .metadata_mirror
            .is_running());
        release_prune.release();

        // The dispatcher reaps the owner and retries the still-due retention
        // timer. Observe that read before taking the manual reply, which the
        // same turn may already have queued.
        let deadline = OperationDeadline::from_budget(FIXTURE_WAIT);
        loop {
            self.drive_settlement_turn(&messages);
            match read.recv_timeout(deadline.remaining().min(Duration::from_millis(1))) {
                Ok(held) => {
                    assert!(matches!(
                        &held.event,
                        CloudEvent::GetWithMetadata { key, result: Ok(_) }
                            if key == COMMITTED_POINTER_KEY
                    ));
                    return held;
                }
                Err(crossbeam::channel::RecvTimeoutError::Timeout) if !deadline.is_expired() => {}
                Err(error) => panic!(
                    "due retention did not read the committed pointer: {error}; {}",
                    describe_settle_state(&self.el)
                ),
            }
        }
    }

    fn drain_retired_inputs_after_clear(&mut self) -> MidgeResult<()> {
        let inputs = self
            .inputs
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>();
        assert!(!self
            .el
            .state
            .has_compaction_publication_intent(&inputs, &self.outputs));
        // Settle independently owned retention before taking the upload baseline.
        self.el
            .drain_metadata_mirror_within(&OperationDeadline::from_budget(FIXTURE_WAIT))?;
        let uploads = self.backend.inner.get_uploads();
        assert!(
            !self
                .el
                .actors
                .cloud_coordinator
                .metadata_mirror
                .is_running(),
            "authority baseline must follow every independently owned mirror"
        );
        let storage = self.el.actors.cloud_coordinator.hybrid_storage.clone();
        eprintln!(
            "post-clear GC: captures={}, publication={}, compacting={:?}",
            self.el
                .publication
                .metadata_publication_lock
                .pending_captures(),
            self.el.actors.compaction_publish_actor.is_inflight(),
            self.el.state.compaction.compacting_ssts,
        );
        // This bounds observation of independently authorized GC only. The
        // original publication deadline and its already captured caller result
        // remain unchanged; do not run metadata publication/fairness here.
        let deadline = OperationDeadline::from_budget(FIXTURE_WAIT);
        loop {
            cntryl_midge_core::common::DeadlineScope::new(deadline)
                .check("post-clear fixture retirement")?;
            self.el
                .actors
                .gc_actor
                .retry_failed_cloud_deletes_if_due(&mut self.el.state, storage.clone());
            self.el
                .actors
                .gc_actor
                .retry_pending(&mut self.el.state, storage.clone());
            self.el.actors.gc_actor.shutdown_workers();
            if inputs
                .iter()
                .all(|name| !remote_sst_path_for_test(&self.el, name).exists())
            {
                self.el
                    .actors
                    .gc_actor
                    .retry_pending(&mut self.el.state, storage.clone());
                self.el.actors.gc_actor.shutdown_workers();
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            self.backend.inner.get_uploads(),
            uploads,
            "post-clear GC cannot retry or renew metadata authority publication"
        );
        Ok(())
    }

    fn stop(&mut self) -> MidgeResult<()> {
        if self.stopped {
            return Ok(());
        }
        // Finite emergency release precedes joins; authority stays owned until
        // all actual compute/publication/GC/preflight worker joins finish.
        self.backend.release.store(true, Ordering::Release);
        // A publisher may still be reading accepted output identity. Join it
        // before actor cancellation can settle bookkeeping or remove scratch.
        self.el
            .actors
            .compaction_publish_actor
            .shutdown_and_join()?;
        let storage = self
            .el
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .map(|storage| {
                Arc::clone(storage)
                    as Arc<dyn crate::runtime::actors::compaction::CompactionStorage>
            });
        self.el
            .actors
            .compaction_actor
            .cancel_and_join_worker(&mut self.el.state, storage.as_ref());
        self.el.actors.gc_actor.shutdown_workers();
        self.el.join_cloud_wal_prune_worker();
        self.stopped = true;
        self.lease
            .release()
            .map_err(|error| error.into_validation_error("fixture conditional release"))
    }
}

impl Drop for BudgetFixture {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

fn assert_one_exact_fixture_row(rows: MidgeResult<Vec<(Bytes, KeyState)>>) {
    let rows = rows.expect("read actual finalized output bytes");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0.as_ref(), b"prune-candidate");
    assert!(
        matches!(&rows[0].1, KeyState::Value(value, 81, None, EntryType::Put)
        if value.as_ref() == b"value")
    );
}

fn assert_actual_metadata_io_fit_cap(reads: &[MetadataIoEvidence], started: Instant) {
    assert_eq!(
        reads.len(),
        2,
        "both actual phased metadata write holds must execute: {reads:?}"
    );
    assert!(reads.iter().all(|read| read.genuine_success
        && !read.key.is_empty()
        && read.forwarded_at.duration_since(read.delegated_at) < PROVIDER_CAP
        && read
            .provider_budget
            .is_some_and(|budget| budget <= PROVIDER_CAP)));
    assert_eq!(reads[0].phase, CompactionPublishPhase::OutputDurable);
    assert_eq!(reads[1].phase, CompactionPublishPhase::ManifestPublished);
    assert!(reads[0].forwarded_at < started + CALLER_BUDGET);
    assert!(reads[1].forwarded_at >= started + CALLER_BUDGET);
}

#[test]
fn should_complete_manual_compaction_when_all_real_phases_fit_one_budget() -> MidgeResult<()> {
    // Arrange: acquire the shared failpoint scope before fixture setup and clocks.
    // Act: drive the real publication pipeline while retaining that scope.
    // Assert: the case checks exact rows, all three phases and caller settlement.
    cntryl_midge_core::failpoints::with_read_gate(complete_manual_case)
}

#[test]
fn should_complete_manual_compaction_when_periodic_retention_mirror_is_due_during_settlement(
) -> MidgeResult<()> {
    // Arrange: a loaded host can elapse the independent 30 s retention timer.
    // Act: force that timer due while the production loop settles the caller.
    // Assert: the retention mirror it starts is never mistaken for GC renewal.
    cntryl_midge_core::failpoints::with_read_gate(|| complete_manual_case_with(true))
}

fn complete_manual_case() -> MidgeResult<()> {
    complete_manual_case_with(false)
}

fn complete_manual_case_with(retention_due: bool) -> MidgeResult<()> {
    // Arrange: actual remote metadata and compute fixture precede caller time.
    let mut fixture = BudgetFixture::new()?;
    let retirement = if retention_due {
        let (_, release, reached) = controlled_storage::install(&mut fixture.el, true, false)?;
        Some((release, reached))
    } else {
        None
    };
    let (started, response) = fixture.start_manual();

    // Act: drive only actual worker messages, including all three durable phases.
    fixture.complete_actual_compute();
    let mut phases = Vec::new();
    for _ in 0..3 {
        phases.push(fixture.complete_actual_phase(None));
    }
    let rows = fixture.exact_output_rows();
    let committed = fixture.committed_manifest();
    let held = retirement.map(|(release, reached)| {
        reached
            .recv_timeout(FIXTURE_WAIT)
            .expect("WAL retirement must hold its provider read after intent clear");
        assert!(
            response.is_empty(),
            "the held retirement must precede the manual reply"
        );
        fixture.reach_retention_read(release)
    });
    let outcome = fixture.drive_manual_response(&response);
    let route_state = describe_settle_state(&fixture.el);
    if let Some(held) = held {
        held.release(&fixture.el);
    }
    fixture.drain_retired_inputs_after_clear()?;
    fixture.el.actors.gc_actor.shutdown_workers();
    let input_retired: Vec<_> = fixture
        .inputs
        .iter()
        .map(|(name, _)| !remote_sst_path_for_test(&fixture.el, name).exists())
        .collect();
    let has_intent = fixture.el.state.has_compaction_publication_intent(
        &fixture
            .inputs
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>(),
        &fixture.outputs,
    );
    let quotas = fixture
        .el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .unwrap()
        .budget_snapshot();
    fixture.stop()?;

    // Assert: real success, identity, exact value and retirement; zero failures.
    assert_eq!(
        phases.iter().map(|phase| phase.phase).collect::<Vec<_>>(),
        vec![
            CompactionPublishPhase::OutputDurable,
            CompactionPublishPhase::ManifestPublished,
            CompactionPublishPhase::IntentCleared,
        ]
    );
    assert!(phases
        .iter()
        .all(|phase| phase.error.is_none() && phase.completed_at < started + CALLER_BUDGET));
    assert!(
        matches!(
            outcome,
            Ok(RuntimeResponse::Ok {
                request_id: MANUAL_REQUEST
            })
        ),
        "actual manual route: {outcome:?}; {route_state}"
    );
    assert_one_exact_fixture_row(rows);
    let committed = committed?;
    assert_eq!(
        committed
            .files
            .iter()
            .map(|file| &file.name)
            .collect::<std::collections::BTreeSet<_>>(),
        fixture
            .outputs
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
    );
    assert!(!has_intent);
    assert!(input_retired.iter().all(|retired| *retired));
    assert_eq!(quotas.usage.compaction_staging_reserved_bytes, 0);
    assert_eq!(quotas.usage.reservations, 0);
    Ok(())
}

#[test]
fn should_retain_both_authorities_when_second_real_phase_exceeds_caller_budget() -> MidgeResult<()>
{
    // Arrange: acquire the shared failpoint scope before fixture setup and clocks.
    // Act: let the actual second publication phase cross the original deadline.
    // Assert: the case checks retained authorities and the genuine caller error.
    cntryl_midge_core::failpoints::with_read_gate(second_phase_timeout_case)
}

fn second_phase_timeout_case() -> MidgeResult<()> {
    // Arrange: each delayed metadata PUT fits the ordinary provider I/O cap.
    let mut fixture = BudgetFixture::new()?;
    let (started, response) = fixture.start_manual();
    fixture.backend.arm(
        CompactionPublishPhase::OutputDurable,
        started + Duration::from_secs(3),
    );

    // Act: compute plus first durable phase are real successful accepted work.
    fixture.complete_actual_compute();
    let first = fixture.complete_actual_phase(Some(MetadataHold {
        phase: CompactionPublishPhase::ManifestPublished,
        until: started + CALLER_BUDGET + Duration::from_millis(500),
    }));
    let first_live = first.phase == CompactionPublishPhase::OutputDurable
        && first.error.is_none()
        && first.completed_at < started + CALLER_BUDGET;
    if !first_live {
        fixture.stop()?;
        panic!("invalid RED: first genuine phase did not finish within caller budget: {first:?}");
    }
    // The second hold was installed before the actual next task submission.
    let second = fixture.complete_actual_phase(None);
    let mut phases = vec![first, second];
    if phases[1].error.is_none() {
        // Let old per-phase-reset behavior complete genuinely, so an unrelated
        // cleanup error or still-pending route cannot count as the intended RED.
        phases.push(fixture.complete_actual_phase(None));
    }
    let rows = fixture.exact_output_rows();
    let committed = fixture.committed_manifest();
    let outcome = fixture.drive_manual_response(&response);
    fixture.el.actors.gc_actor.shutdown_workers();
    let names: Vec<_> = fixture
        .inputs
        .iter()
        .map(|(name, _)| name.clone())
        .collect();
    let has_intent = fixture
        .el
        .state
        .has_compaction_publication_intent(&names, &fixture.outputs);
    let retained_inputs: Vec<_> = fixture
        .inputs
        .iter()
        .map(|(name, expected)| {
            std::fs::read(remote_sst_path_for_test(&fixture.el, name))
                .is_ok_and(|actual| actual == *expected)
        })
        .collect();
    let local_outputs = fixture
        .outputs
        .iter()
        .all(|name| fixture.el.state.manifest_has_file(name));
    let reads = fixture.backend.observations.lock().unwrap().clone();
    fixture.stop()?;

    // Assert after actual worker joins and conditional lease release.
    assert_one_exact_fixture_row(rows);
    assert_actual_metadata_io_fit_cap(&reads, started);
    let committed = committed?;
    assert!(
        matches!(&phases[1].error, Some(MidgeError::Timeout(_))),
        "actual phase result: {phases:?}"
    );
    assert_eq!(phases[1].phase, CompactionPublishPhase::ManifestPublished);
    assert_eq!(
        phases.len(),
        2,
        "no new IntentCleared provider phase after expiry"
    );
    assert!(
        matches!(
            outcome,
            Ok(RuntimeResponse::Error {
                request_id: MANUAL_REQUEST,
                error: MidgeError::Timeout(_),
            })
        ),
        "actual manual route: {outcome:?}"
    );
    assert!(local_outputs && has_intent);
    assert!(retained_inputs.iter().all(|retained| *retained));
    assert_eq!(
        committed
            .files
            .iter()
            .map(|file| &file.name)
            .collect::<std::collections::BTreeSet<_>>(),
        names.iter().collect::<std::collections::BTreeSet<_>>()
    );
    Ok(())
}
