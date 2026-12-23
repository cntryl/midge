//! Genuine compute receipts retain correlation without owning caller routes.

use super::*;
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_core::types::KeyState;
use cntryl_midge_durability::lease::PrimaryLease as _;

/// Only ends a test that hangs. A slow machine does not reach it.
const WAIT: Duration = Duration::from_mins(2);
const MANUAL_ID: u64 = 96_001;

struct NotificationFixture {
    el: EventLoop,
    worker: crossbeam::channel::Receiver<RuntimeMsg>,
    input: String,
    input_bytes: Vec<u8>,
    cloud: bool,
    lease: Option<Arc<cntryl_midge_durability::lease::CloudStorageLease>>,
}

struct Receipt {
    message: RuntimeMsg,
    notification_id: u64,
    inputs: Vec<String>,
    outputs: Vec<String>,
    succeeded: bool,
}

impl NotificationFixture {
    fn new(cloud: bool) -> MidgeResult<Self> {
        let (mut el, worker) = if cloud {
            let (mut el, worker, _) = cloud_debt(1)?;
            el.drain_metadata_mirror_within(&OperationDeadline::unbounded())?;
            (el, worker)
        } else {
            local_debt()?
        };
        el.state
            .manifest
            .test_mut()
            .files
            .retain(|file| file.cf_id == 0);
        el.state.set_compaction_enabled(false);
        let input = el.state.manifest.files[0].name.clone();
        let input_bytes = std::fs::read(if cloud {
            remote_sst_path_for_test(&el, &input)
        } else {
            el.state.host_sst_dir().join(&input)
        })?;
        {
            // Identical overlapping sources require a physical merge; a
            // singleton could legally move without reading its data blocks.
            let mut overlap = el.state.manifest.files[0].clone();
            overlap.sst_seq = 2;
            overlap.name =
                cntryl_midge_core::cloud_layout::file_name(0, overlap.level, overlap.sst_seq);
            std::fs::write(el.state.host_sst_dir().join(&overlap.name), &input_bytes)?;
            if cloud {
                std::fs::write(remote_sst_path_for_test(&el, &overlap.name), &input_bytes)?;
            }
            el.state.manifest.test_mut().files.push(overlap);
            el.state.manifest.test_mut().next_sst_seqs.insert(0, 3);
            el.state.restore_sequence_floor_from_manifest();
            cntryl_midge_durability::metadata::ManifestPersistence::save_with_fs(
                &el.state.fs,
                &el.state.manifest,
            )
            .map_err(MidgeError::Internal)?;
        }
        Ok(Self {
            el,
            worker,
            input,
            input_bytes,
            cloud,
            lease: None,
        })
    }

    fn launch(&mut self) -> MidgeResult<()> {
        let plan = self
            .el
            .actors
            .compaction_actor
            .check_manual_compaction(&self.el.state)?
            .expect("actual seeded SST needs compaction");
        self.el.launch_compaction(plan)
    }

    fn receive(&mut self) -> Receipt {
        let deadline = Instant::now() + WAIT;
        let message = loop {
            if let Ok(message) = self.worker.try_recv() {
                break message;
            }
            // Accepted SST-name reservation must complete before its compute
            // worker can start. Its native notification stays unrouted.
            self.el.reap_metadata_mirror();
            assert!(Instant::now() < deadline, "actual compute receipt");
            std::thread::sleep(Duration::from_millis(1));
        };
        crate::runtime::event_loop::tests::wait_for_owned_compaction_ticket(&self.el, deadline);
        assert_eq!(message.request_id(), None);
        let RuntimeMsg::CompactionComplete {
            request_id,
            input_ssts,
            output_ssts,
            succeeded,
            ..
        } = &message
        else {
            panic!("unexpected worker message: {message:?}")
        };
        assert!(
            self.el.routing.router.registered_at(*request_id).is_none(),
            "the actor-generated notification never registered a caller"
        );
        Receipt {
            notification_id: *request_id,
            inputs: input_ssts.clone(),
            outputs: output_ssts.clone(),
            succeeded: *succeeded,
            message,
        }
    }

    fn dispatch(&mut self, receipt: Receipt) {
        let (_, messages) = crossbeam::channel::unbounded();
        self.el.handle_runtime_msg(receipt.message, &messages);
    }

    fn dispatch_across_capture(&mut self, receipt: Receipt, settles: bool) -> MidgeResult<()> {
        let inputs = receipt.inputs.clone();
        let outputs = receipt.outputs.clone();
        let (release, hold) = crossbeam::channel::bounded(1);
        self.el.actors.gc_actor.hold_before_sst_delete = Some(hold);
        self.dispatch(receipt);
        assert_eq!(
            self.el.publication.compaction_publication.get().is_none(),
            settles
        );
        if settles {
            self.assert_settled();
        }
        let deadline = OperationDeadline::unbounded();
        self.el.drain_metadata_mirror_within(&deadline)?;
        let lock = &self.el.publication.metadata_publication_lock;
        // A metadata worker can still have the lock, so try again like the
        // event loop does.
        let give_up = Instant::now() + WAIT;
        let _cut = loop {
            match lock.capture_control_cut(
                &self.el.state.fs,
                self.el.authority.fencing.writer_epoch,
                &deadline,
            ) {
                Err(error)
                    if crate::runtime::MetadataPublicationLock::is_capture_turn_taken(&error) =>
                {
                    assert!(Instant::now() < give_up, "the lock never became free");
                    std::thread::sleep(Duration::from_millis(1));
                }
                captured => break captured?,
            }
        };
        assert!(lock.pending_captures() > 0);
        assert!(self.el.actors.gc_actor.hold_before_sst_delete.is_none());
        release.send(()).expect("release scheduled SST delete");
        self.el.actors.gc_actor.shutdown_workers();
        self.assert_output_row(&outputs)?;
        assert_eq!(inputs.len(), 2);
        for input in inputs {
            assert!(!self.el.state.manifest_has_file(&input));
            assert!(self.el.state.manifest.retired_ssts.contains_key(&input));
            assert_eq!(
                std::fs::read(remote_sst_path_for_test(&self.el, &input))?,
                self.input_bytes
            );
        }
        Ok(())
    }

    /// Run the kept publication until its retry has settled it.
    fn finish_interrupted_publication(&mut self) {
        let deadline = Instant::now() + WAIT;
        while self.el.publication.compaction_publication.is_active() {
            self.el.run_request_fairness_slot();
            assert!(Instant::now() < deadline, "the retry never settled");
            std::thread::sleep(Duration::from_millis(1));
        }
        self.el.actors.gc_actor.shutdown_workers();
    }

    fn settle_retirement(&mut self, inputs: &[String]) -> MidgeResult<()> {
        // Only a committed covering mirror releases the admitted cuts.
        let deadline = OperationDeadline::unbounded();
        self.el
            .mirror_metadata_after_local_commit_within("cover retained input cuts", &deadline)?;
        self.el.drain_metadata_mirror_within(&deadline)?;
        assert_eq!(
            self.el
                .publication
                .metadata_publication_lock
                .pending_captures(),
            0
        );

        let storage = self.el.actors.cloud_coordinator.hybrid_storage.clone();
        loop {
            let gc = &mut self.el.actors.gc_actor;
            gc.retry_failed_cloud_deletes_if_due(&mut self.el.state, storage.clone());
            gc.shutdown_workers();
            gc.retry_pending(&mut self.el.state, storage.clone());
            if inputs
                .iter()
                .all(|name| !self.el.state.manifest.retired_ssts.contains_key(name))
            {
                break;
            }
            assert!(!deadline.is_expired(), "input retirement did not settle");
            if let Some(delay) = gc.retry_deadline_timeout() {
                std::thread::sleep(delay.min(deadline.remaining()));
            } else {
                std::thread::yield_now();
            }
        }
        for input in inputs {
            assert!(!remote_sst_path_for_test(&self.el, input).try_exists()?);
        }
        Ok(())
    }

    fn register_manual(&mut self) -> crossbeam::channel::Receiver<RuntimeResponse> {
        let response = self.el.routing.router.register(MANUAL_ID, "CompactAll");
        self.el.actors.cloud_coordinator.cloud_maintenance.next =
            crate::runtime::event_loop::cloud_maintenance::MaintenanceTask::Compaction;
        CompactionCoordinator::compact_all(&mut self.el, MANUAL_ID);
        response
    }

    fn assert_input_retained(&self) -> MidgeResult<()> {
        assert!(self.el.state.manifest_has_file(&self.input));
        assert_eq!(
            std::fs::read(if self.cloud {
                remote_sst_path_for_test(&self.el, &self.input)
            } else {
                self.el.state.host_sst_dir().join(&self.input)
            })?,
            self.input_bytes
        );
        Ok(())
    }

    fn assert_output_row(&self, outputs: &[String]) -> MidgeResult<()> {
        assert_eq!(outputs.len(), 1, "one genuine row produces one output");
        let name = &outputs[0];
        assert!(self.el.state.manifest_has_file(name));
        // Both factories are rooted at `sst/`, so the SST name is its path.
        let reader = self
            .el
            .actors
            .compaction_actor
            .open_sst_reader(Path::new(name))?;
        let rows = reader.scan_range_raw_state(None, None)?;
        assert_eq!(rows.len(), 1);
        let expected_key: &[u8] = if self.cloud {
            b"prune-candidate"
        } else {
            b"local-debt"
        };
        assert_eq!(rows[0].0.as_ref(), expected_key);
        assert!(
            matches!(&rows[0].1, KeyState::Value(value, 81, None, EntryType::Put)
            if value.as_ref() == b"value")
        );
        Ok(())
    }

    fn assert_settled(&mut self) {
        assert_eq!(self.el.state.active_compactions.load(Ordering::Acquire), 0);
        assert!(self.el.state.pending_compaction_waits.is_empty());
        assert!(self.el.publication.compaction_publication.get().is_none());
        if self.el.publication.publication_gate.is_active() {
            assert!(self.el.publication.publication_gate.is_owned_by(
                &crate::runtime::event_loop::coordination::ManifestPublicationOwner::WalPrune
            ));
            assert!(
                self.el
                    .actors
                    .cloud_coordinator
                    .cloud_wal_prune_worker
                    .is_some()
                    || self.el.actors.cloud_coordinator.cloud_wal.prunes().len() > 0,
                "the remaining gate must belong to actual accepted WAL prune work"
            );
            drain_prune_completion_for_test(&mut self.el);
        }
        assert!(!self.el.publication.publication_gate.is_active());
        if let Some(storage) = &self.el.actors.cloud_coordinator.hybrid_storage {
            assert_eq!(storage.budget_snapshot().usage.reservations, 0);
        }
    }
}

impl Drop for NotificationFixture {
    fn drop(&mut self) {
        let _ = self.el.actors.compaction_publish_actor.shutdown_and_join();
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
        if let Some(lease) = self.lease.take() {
            let _ = lease.release();
        }
    }
}

fn assert_one_manual_response(
    response: &crossbeam::channel::Receiver<RuntimeResponse>,
) -> RuntimeResponse {
    let result = response
        .recv_timeout(WAIT)
        .expect("registered manual caller response");
    assert_eq!(result.request_id(), MANUAL_ID);
    assert!(
        response.try_recv().is_err(),
        "a caller receives exactly one response"
    );
    result
}

#[test]
fn should_publish_background_compaction_without_routing_its_notification() -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let mut fixture = NotificationFixture::new(true)?;
        fixture.launch()?;
        let receipt = fixture.receive();
        assert!(receipt.succeeded);
        let outputs = receipt.outputs.clone();
        let inputs = receipt.inputs.clone();
        let notification_id = receipt.notification_id;

        // Act
        fixture.dispatch_across_capture(receipt, true)?;
        fixture.settle_retirement(&inputs)?;

        // Assert: real immutable publication and GC precede the routing check.
        fixture.assert_output_row(&outputs)?;
        assert!(!fixture.el.state.manifest_has_file(&fixture.input));
        fixture.assert_settled();
        assert!(!fixture.el.authority.compaction_fence.is_degraded());
        assert!(fixture
            .el
            .routing
            .router
            .registered_at(notification_id)
            .is_none());
        assert_eq!(fixture.el.routing.router.pending_len(), 0);
        assert_eq!(fixture.el.routing.router.late_responses_total(), 0);
        Ok(())
    })
}

#[test]
fn should_complete_registered_manual_caller_once_after_real_compaction() -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let mut fixture = NotificationFixture::new(false)?;
        let response = fixture.register_manual();
        let receipt = fixture.receive();
        assert!(receipt.succeeded);
        let outputs = receipt.outputs.clone();

        // Act
        fixture.dispatch(receipt);

        // Assert
        fixture.assert_output_row(&outputs)?;
        assert!(matches!(
            assert_one_manual_response(&response),
            RuntimeResponse::Ok { .. }
        ));
        fixture.assert_settled();
        assert_eq!(fixture.el.routing.router.pending_len(), 0);
        assert_eq!(fixture.el.routing.router.late_responses_total(), 0);
        Ok(())
    })
}

#[test]
fn should_fail_manual_caller_once_when_real_compute_detects_corrupt_input() -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: damage the real block CRC, retaining every input byte.
        let mut fixture = NotificationFixture::new(false)?;
        let payload = u32::from_le_bytes(fixture.input_bytes[..4].try_into().unwrap());
        let trailer = 4 + usize::try_from(payload).unwrap() - 1;
        assert!(payload >= 4 && trailer < fixture.input_bytes.len());
        fixture.input_bytes[trailer] ^= 0xff;
        std::fs::write(
            fixture.el.state.host_sst_dir().join(&fixture.input),
            &fixture.input_bytes,
        )?;
        fixture.el.state.manifest.test_mut().files[0].content_crc32c =
            Some(crc32c::crc32c(&fixture.input_bytes));
        let response = fixture.register_manual();
        let receipt = fixture.receive();
        assert!(!receipt.succeeded);
        assert_eq!(receipt.outputs, [] as [String; 0]);

        // Act
        fixture.dispatch(receipt);

        // Assert
        fixture.assert_input_retained()?;
        assert!(matches!(
            assert_one_manual_response(&response),
            RuntimeResponse::Error {
                error: MidgeError::Corruption(_),
                ..
            }
        ));
        assert!(fixture.el.state.intent_log.is_empty());
        fixture.assert_settled();
        assert_eq!(fixture.el.routing.router.late_responses_total(), 0);
        Ok(())
    })
}

#[test]
fn should_retain_inputs_without_routing_notification_when_publication_validation_fails(
) -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange: actual compute finishes before its captured identity changes.
        let mut fixture = NotificationFixture::new(true)?;
        fixture.launch()?;
        let receipt = fixture.receive();
        assert!(receipt.succeeded && !receipt.outputs.is_empty());
        let outputs = receipt.outputs.clone();
        fixture.el.state.manifest.test_mut().files[0].size_bytes += 1;
        let response = fixture.register_manual();
        assert!(
            response.try_recv().is_err(),
            "manual caller must remain pending while accepted compute awaits publication"
        );

        // Act
        fixture.dispatch(receipt);
        fixture.el.actors.gc_actor.shutdown_workers();

        // Assert
        fixture.assert_input_retained()?;
        assert!(outputs
            .iter()
            .all(|name| !fixture.el.state.manifest_has_file(name)));
        let outcome = assert_one_manual_response(&response);
        assert!(
            matches!(&outcome, RuntimeResponse::Error {
            error: MidgeError::Aborted(message), .. }
            if message == "compaction input identity or ordering changed; replan"),
            "actual rejected publication: {outcome:?}"
        );
        assert!(fixture.el.state.intent_log.is_empty());
        fixture.assert_settled();
        assert_eq!(fixture.el.routing.router.late_responses_total(), 0);
        Ok(())
    })
}

fn committed_intents(
    cloud: &cntryl_midge_storage::cloud::CloudStorage,
    lease: &cntryl_midge_durability::lease::CloudStorageLease,
) -> MidgeResult<Vec<cntryl_midge_durability::metadata::intent::IntentLogEntry>> {
    let directory = tempfile::tempdir()?;
    let bytes = get_committed_cloud_metadata_for_test(
        cloud,
        lease,
        cntryl_midge_durability::metadata::files::INTENT_LOG,
    );
    std::fs::write(
        directory
            .path()
            .join(cntryl_midge_durability::metadata::files::INTENT_LOG),
        bytes,
    )?;
    cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::load_with_fs_and_policy_typed(
        &cntryl_midge_core::io::real::test_root(directory.path()),
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )
}

fn mirror_failure_case(fail_first: bool) -> MidgeResult<()> {
    let mut fixture = NotificationFixture::new(true)?;
    let backend = Arc::new(FailThirdIntentPutBackend::new(Arc::new(
        cntryl_midge_storage::cloud::MockCloudBackend::new(),
    )));
    let cloud = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        backend.clone(),
        "notification-mirror".into(),
    ));
    let lease =
        attach_provider_metadata_lease(&mut fixture.el, cloud.clone(), "notification-mirror");
    fixture.lease = Some(lease.clone());
    if fail_first {
        backend.intent_puts.store(2, Ordering::Release);
    }
    let response = fixture.register_manual();
    let receipt = fixture.receive();
    assert!(receipt.succeeded);
    let inputs = receipt.inputs.clone();
    let outputs = receipt.outputs.clone();

    if fail_first {
        fixture.dispatch(receipt);
        fixture.el.actors.gc_actor.shutdown_workers();
    } else {
        fixture.dispatch_across_capture(receipt, false)?;
    }
    let result = assert_one_manual_response(&response);
    assert!(
        matches!(
            &result,
            RuntimeResponse::Error {
                error: MidgeError::Internal(_) | MidgeError::Corruption(_),
                ..
            }
        ),
        "actual metadata worker failure: {result:?}"
    );
    // Two prior uploads (or the seeded count) and three failed attempts
    // for the selected immutable operation.
    assert_eq!(backend.intent_puts.load(Ordering::Acquire), 5);
    if fail_first {
        fixture.assert_input_retained()?;
        assert!(outputs
            .iter()
            .all(|name| !fixture.el.state.manifest_has_file(name)));
        assert!(fixture
            .el
            .state
            .has_compaction_publication_intent(&inputs, &outputs));
        assert!(outputs
            .iter()
            .all(|name| remote_sst_path_for_test(&fixture.el, name).exists()));
        assert_eq!(
            fixture.el.state.active_compactions.load(Ordering::Acquire),
            1,
            "the interrupted compaction still owns its inputs"
        );
        backend.recovered.store(true, Ordering::Release);
        fixture.finish_interrupted_publication();
        fixture.assert_output_row(&outputs)?;
        assert!(!fixture.el.state.manifest_has_file(&fixture.input));
    } else {
        fixture.assert_output_row(&outputs)?;
        assert!(!fixture.el.state.manifest_has_file(&fixture.input));
        assert!(fixture.el.state.intent_log.is_empty());
        let committed = committed_intents(&cloud, &lease)?;
        assert!(
            committed.iter().any(|intent| matches!(intent,
                cntryl_midge_durability::metadata::intent::IntentLogEntry::CompactionPublish { added, .. }
                    if added.iter().any(|file| file.name == outputs[0])
            )),
            "the failed clear retains the previously committed remote intent"
        );
        assert!(matches!(&result, RuntimeResponse::Error { error, .. }
            if error.to_string().contains("failed to mirror cleared compaction publication intent")));
        backend.recovered.store(true, Ordering::Release);
        fixture.finish_interrupted_publication();
        assert!(committed_intents(&cloud, &lease)?.is_empty());
        fixture.settle_retirement(&inputs)?;
        fixture.assert_output_row(&outputs)?;
    }
    fixture.assert_settled();
    assert!(fixture.el.state.intent_log.is_empty());
    assert!(!fixture.el.authority.compaction_fence.is_degraded());
    lease.release()?;
    fixture.lease = None;
    assert_eq!(fixture.el.routing.router.pending_len(), 0);
    assert_eq!(fixture.el.routing.router.late_responses_total(), 0);
    Ok(())
}

#[test]
fn should_retain_real_publication_failure_without_routing_worker_notification() -> MidgeResult<()> {
    // Arrange: use the real metadata backend with its first intent upload rejected.
    // Act: dispatch the genuine compute notification and run publication.
    // Assert: retain the input/intent/reservation state and fail the manual route once.
    cntryl_midge_core::failpoints::with_read_gate(|| mirror_failure_case(true))
}

#[test]
fn should_settle_real_intent_clear_failure_without_routing_worker_notification() -> MidgeResult<()>
{
    // Arrange: reject the third actual metadata intent upload.
    // Act: publish the real output, install the manifest, then fail its clear mirror.
    // Assert: retain settled authority and fail the manual route once.
    cntryl_midge_core::failpoints::with_read_gate(|| mirror_failure_case(false))
}

#[test]
fn should_fail_real_shutdown_caller_without_routing_deferred_compute_notification(
) -> MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let mut fixture = NotificationFixture::new(false)?;
        let response = fixture.register_manual();
        let receipt = fixture.receive();
        assert!(receipt.succeeded && !receipt.outputs.is_empty());
        let id = receipt.notification_id;
        fixture
            .el
            .publication
            .publication_gate
            .defer(receipt.message);
        assert_eq!(
            fixture
                .el
                .publication
                .publication_gate
                .deferred_messages_len(),
            1
        );

        // Act
        fixture.el.fail_shutdown_held_work();
        fixture
            .el
            .actors
            .compaction_actor
            .cancel_and_join_worker(&mut fixture.el.state, None);

        // Assert
        fixture.assert_input_retained()?;
        assert!(
            matches!(assert_one_manual_response(&response), RuntimeResponse::Error {
            error: MidgeError::Busy(message), .. } if message == "runtime is shutting down")
        );
        assert!(fixture
            .el
            .publication
            .publication_gate
            .deferred_messages_is_empty());
        fixture.assert_settled();
        assert!(fixture.el.routing.router.registered_at(id).is_none());
        assert_eq!(fixture.el.routing.router.pending_len(), 0);
        assert_eq!(fixture.el.routing.router.late_responses_total(), 0);
        Ok(())
    })
}

#[test]
fn should_count_real_late_response_when_metrics_caller_has_abandoned_its_route() -> MidgeResult<()>
{
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let mut fixture = NotificationFixture::new(false)?;
        let id = 96_002;
        let response = fixture.el.routing.router.register(id, "GetRuntimeMetrics");
        let message = RuntimeMsg::GetRuntimeMetrics { request_id: id };
        assert_eq!(message.request_id(), Some(id));
        assert!(fixture.el.routing.router.abandon(id, Duration::ZERO));
        assert!(response.try_recv().is_err());
        let (_, messages) = crossbeam::channel::unbounded();

        // Act
        fixture.el.handle_runtime_msg(message, &messages);

        // Assert
        fixture.assert_input_retained()?;
        assert_eq!(fixture.el.routing.router.pending_len(), 0);
        assert_eq!(fixture.el.routing.router.late_responses_total(), 1);
        Ok(())
    })
}
