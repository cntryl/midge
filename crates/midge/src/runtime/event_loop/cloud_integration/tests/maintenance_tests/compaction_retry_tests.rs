//! Automatic compaction admission through the cloud maintenance scheduler.
use super::*;
use crate::runtime::event_loop::cloud_maintenance::MaintenanceTask;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::{MidgeError, OperationDeadline};

/// Only ends a test that hangs. A slow machine does not reach it.
const WAIT: Duration = Duration::from_mins(2);

mod accounting;
mod admission;

struct PressureFixture {
    el: EventLoop,
    worker: crossbeam::channel::Receiver<RuntimeMsg>,
    pool: ResourceBudget,
    clock: Arc<RetryTime>,
}

impl PressureFixture {
    fn new(files: u64) -> MidgeResult<Self> {
        let mut fixture = Self::with_retirement(files)?;
        let el = &mut fixture.el;
        // Remove unrelated retirement work so the next fair turn can pick
        // these exact inputs again during failed completion.
        el.state.set_compaction_enabled(false);
        el.prune_cloud_wal_segments_covered_by_manifest();
        drain_prune_completion_for_test(el);
        assert!(!el.actors.cloud_coordinator.cloud_wal.acks().contains(81));
        el.pipeline.background_compaction_schedule.defer();
        el.state.set_compaction_enabled(true);
        Ok(fixture)
    }

    fn with_retirement(files: u64) -> MidgeResult<Self> {
        let (mut el, worker, _) = cloud_debt(files)?;
        el.drain_metadata_mirror_within(&OperationDeadline::unbounded())?;
        el.state
            .manifest
            .test_mut()
            .files
            .retain(|file| file.cf_id == 0);
        el.actors
            .compaction_actor
            .set_l0_file_count_threshold(usize::try_from(files).unwrap());
        el.state.limits.l0_compaction_trigger = usize::try_from(files).unwrap();
        el.state.set_compaction_enabled(true);
        el.actors.cloud_coordinator.cloud_maintenance.next = MaintenanceTask::Compaction;
        let pool = el
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .unwrap()
            .maintenance_memory()
            .unwrap();
        let clock = Arc::new(RetryTime(Mutex::new(Instant::now())));
        el.pipeline.background_compaction_schedule =
            crate::runtime::retry_schedule::RetrySchedule::with_clock(
                Duration::from_secs(30),
                clock.clone(),
            );
        el.pipeline.background_compaction_schedule.defer();
        el.pipeline.compaction_retries =
            crate::runtime::event_loop::compaction_retry::CompactionRetryState::new(
                clock.clone(),
                |ceiling| ceiling / 2,
            );
        Ok(Self {
            el,
            worker,
            pool,
            clock,
        })
    }

    fn hold_pressure(&self) -> MidgeResult<ResourceReservation> {
        self.pool.reserve(
            self.pool.limit() - self.pool.used() - 240 * 1024,
            "other maintenance",
        )
    }

    fn launch(&mut self) {
        assert_eq!(
            self.el.schedule_cloud_maintenance(),
            Some(MaintenanceTask::Compaction)
        );
    }

    fn finish_refusal(&mut self) {
        let message =
            receive_owned_compaction_completion(&self.el, &self.worker, Instant::now() + WAIT);
        let error = self.el.actors.compaction_actor.worker_error_for_test();
        assert!(
            matches!(&error, Some(MidgeError::ResourceLimit(reason)) if reason.starts_with("immutable file upload and readback")),
            "{error:?}"
        );
        let RuntimeMsg::CompactionComplete {
            cf_id: 0,
            target_level: 1,
            input_ssts,
            output_ssts,
            succeeded: false,
            ..
        } = &message
        else {
            panic!("expected failed L0 merge")
        };
        assert_eq!(output_ssts, &Vec::<String>::new());
        assert_eq!(input_ssts.len(), self.el.state.manifest.files.len());
        assert!(input_ssts
            .iter()
            .all(|name| self.el.state.manifest_has_file(name)));
        self.el
            .handle_runtime_msg(message, &crossbeam::channel::never());
    }

    fn assert_idle(&mut self, next: u64) {
        assert_eq!(
            self.el.next_sst_name(0).unwrap(),
            next,
            "consumed another SST generation"
        );
        assert_eq!(self.el.actors.compaction_actor.active_count(), 0);
        assert!(!self.el.compaction_compute_owned());
        assert!(self.worker.is_empty());
    }
}

#[test]
fn should_defer_automatic_compaction_when_upload_admission_fails() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    let storage = fixture
        .el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .clone()
        .unwrap();
    let baseline = fixture.pool.used();
    let disk = storage.budget_snapshot();
    let pressure = fixture.hold_pressure()?;
    let inputs = serde_json::to_value(&fixture.el.state.manifest.files).unwrap();
    fixture.launch();
    let next = fixture.el.next_sst_name(0)?;

    // Act
    fixture.finish_refusal();

    // Assert
    fixture.assert_idle(next);
    assert_eq!(
        serde_json::to_value(&fixture.el.state.manifest.files).unwrap(),
        inputs
    );
    assert_eq!(fixture.pool.used(), baseline + pressure.bytes());
    assert_eq!(
        storage.budget_snapshot().usage.reservations,
        disk.usage.reservations
    );
    assert_eq!(
        storage.budget_snapshot().total_committed_bytes,
        disk.total_committed_bytes
    );
    Ok(())
}

struct RetryTime(Mutex<Instant>);

impl crate::runtime::retry_schedule::RetryClock for RetryTime {
    fn now(&self) -> Instant {
        *self.0.lock().unwrap()
    }
}

impl RetryTime {
    fn advance(&self, delay: Duration) {
        *self.0.lock().unwrap() += delay;
    }
}

impl PressureFixture {
    fn refuse_before_next_turn(&mut self) -> MidgeResult<u64> {
        let _pressure = self.hold_pressure()?;
        self.launch();
        let next = self.el.next_sst_name(0)?;
        // A restored control request keeps completion from taking the next
        // turn. Exercise the subsequent trigger independently of re-entry.
        self.el.routing.pending_msg = Some(RuntimeMsg::CompactAll { request_id: 91_601 });
        self.finish_refusal();
        self.el.routing.pending_msg = None;
        self.assert_idle(next);
        Ok(next)
    }

    fn flush(&mut self, seq: u64) -> MidgeResult<()> {
        queue_generation_for_maintenance_test(&mut self.el, seq)?;
        self.el.actors.cloud_coordinator.cloud_maintenance.next = MaintenanceTask::Flush;
        assert_eq!(
            self.el.schedule_cloud_maintenance(),
            Some(MaintenanceTask::Flush)
        );
        complete_flush(&mut self.el);
        Ok(())
    }

    fn add_overlapping_inputs(&mut self, cf_id: u32, count: u64) -> MidgeResult<()> {
        for _ in 0..count {
            let number = self.el.next_sst_name(cf_id)?;
            self.el.consume_sst_name(cf_id, number)?;
            let name = cntryl_midge_core::cloud_layout::file_name(cf_id, 0, number);
            let bytes = add_valid_manifest_sst_for_test(&mut self.el, &name, 81);
            self.el
                .state
                .manifest
                .test_mut()
                .files
                .last_mut()
                .unwrap()
                .cf_id = cf_id;
            write_test_file(self.el.state.host_sst_dir().join(&name), &bytes);
        }
        Ok(())
    }

    fn publish(&mut self) {
        complete_compaction(&mut self.el, &self.worker);
        complete_compaction_publication(&mut self.el);
        assert!(self
            .el
            .state
            .manifest
            .files
            .iter()
            .any(|file| file.level == 1));
    }
}

#[test]
fn should_respect_compaction_backoff_when_flush_publishes() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    let next = fixture.refuse_before_next_turn()?;

    // Act
    fixture.flush(82)?;
    fixture.flush(83)?;

    // Assert
    assert_eq!(fixture.el.state.flush_metrics.publish_count, 2);
    fixture.assert_idle(next + 2);
    Ok(())
}

#[test]
fn should_respect_compaction_backoff_when_cloud_maintenance_runs() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    let next = fixture.refuse_before_next_turn()?;

    // Act
    for _ in 0..32 {
        fixture.el.schedule_cloud_maintenance();
        fixture
            .el
            .pipeline
            .background_compaction_schedule
            .mark_due();
        fixture.el.run_background_compaction_maintenance_if_due();
    }

    // Assert
    fixture.assert_idle(next);
    Ok(())
}

#[test]
fn should_resume_compaction_when_retry_deadline_expires() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    let next = fixture.refuse_before_next_turn()?;
    fixture.clock.advance(Duration::from_millis(499));
    fixture.el.run_background_compaction_maintenance_if_due();
    fixture.assert_idle(next);

    // Act
    fixture.clock.advance(Duration::from_millis(1));
    fixture.el.run_background_compaction_maintenance_if_due();
    fixture.el.run_background_compaction_maintenance_if_due();

    // Assert
    assert_eq!(fixture.el.next_sst_name(0)?, next + 1);
    assert_eq!(fixture.el.actors.compaction_actor.active_count(), 1);
    fixture.publish();
    assert!(fixture
        .el
        .state
        .manifest
        .files
        .iter()
        .all(|file| file.level == 1));
    Ok(())
}

#[test]
fn should_increase_compaction_backoff_when_pressure_persists() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    let _pressure = fixture.hold_pressure()?;
    let start = fixture.el.next_sst_name(0)?;
    fixture.launch();

    // Act: midpoint jitter, including both ends of the 31-second window.
    for delay in [500, 1000, 2000, 4000, 8000, 15000] {
        fixture.finish_refusal();
        let mut wait = Duration::from_millis(delay);
        let wake = fixture.el.background_maintenance_timeout();
        if wake < wait {
            // The regular 30s check falls just before the last retry.
            fixture.clock.advance(wake);
            fixture.el.run_background_compaction_maintenance_if_due();
            assert!(!fixture.el.compaction_compute_owned());
            wait -= wake;
        }
        assert_eq!(fixture.el.background_maintenance_timeout(), wait);
        fixture
            .clock
            .advance(wait.checked_sub(Duration::from_millis(1)).unwrap());
        assert_eq!(fixture.el.schedule_cloud_maintenance(), None);
        fixture.clock.advance(Duration::from_millis(1));
        fixture.el.run_background_compaction_maintenance_if_due();
    }

    // Assert
    fixture.finish_refusal();
    fixture.clock.advance(Duration::from_millis(500));
    fixture.el.run_background_compaction_maintenance_if_due();
    fixture.assert_idle(start + 7);
    assert_eq!(
        fixture.el.background_maintenance_timeout(),
        Duration::from_millis(14500)
    );
    Ok(())
}

#[test]
fn should_reset_compaction_backoff_when_publication_succeeds() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    fixture.refuse_before_next_turn()?;
    fixture.clock.advance(Duration::from_millis(500));
    fixture.launch();
    fixture.publish();
    fixture.el.state.set_compaction_enabled(false);
    fixture.el.run_background_compaction_maintenance_if_due();
    fixture.add_overlapping_inputs(0, 4)?;

    // Act
    fixture.el.state.set_compaction_enabled(true);
    let next = fixture.refuse_before_next_turn()?;
    fixture.clock.advance(Duration::from_millis(500));
    fixture.el.run_background_compaction_maintenance_if_due();

    // Assert
    assert_eq!(fixture.el.next_sst_name(0)?, next + 1);
    fixture.publish();
    Ok(())
}

#[test]
fn should_schedule_other_families_when_one_compaction_is_deferred() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    let next = fixture.refuse_before_next_turn()?;
    let other = *fixture
        .el
        .state
        .column_families
        .keys()
        .find(|&&cf| cf != 0)
        .unwrap();
    fixture.add_overlapping_inputs(other, 3)?;
    fixture
        .el
        .actors
        .compaction_actor
        .set_l0_file_count_threshold(3);
    // A critical family would otherwise preempt ordinary eligible work.
    fixture.el.state.limits.l0_compaction_trigger = 3;
    fixture.el.state.limits.max_immutable_memtables = 0;

    // Act
    fixture.launch();
    fixture.publish();

    // Assert
    assert!(fixture
        .el
        .state
        .manifest
        .files
        .iter()
        .any(|file| file.cf_id == other && file.level == 1));
    fixture.assert_idle(next);
    Ok(())
}

#[test]
fn should_preserve_cloud_maintenance_progress_when_compaction_is_deferred() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::with_retirement(4)?;
    let next = fixture.refuse_before_next_turn()?;

    // Act
    assert_eq!(
        fixture.el.schedule_cloud_maintenance(),
        Some(MaintenanceTask::WalRetirement)
    );
    drain_prune_completion_for_test(&mut fixture.el);
    fixture.flush(82)?;

    // Assert
    assert!(!fixture
        .el
        .actors
        .cloud_coordinator
        .cloud_wal
        .acks()
        .contains(81));
    assert_eq!(fixture.el.state.flush_metrics.publish_count, 1);
    fixture.assert_idle(next + 1);
    Ok(())
}

#[test]
fn should_return_manual_admission_error_when_automatic_compaction_is_deferred() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    let next = fixture.refuse_before_next_turn()?;
    let _pressure = fixture.hold_pressure()?;
    let response = fixture.el.routing.router.register(91_602, "CompactAll");

    // Act
    CompactionCoordinator::compact_all(&mut fixture.el, 91_602);
    fixture.finish_refusal();

    // Assert
    assert!(matches!(
        response.try_recv(),
        Ok(RuntimeResponse::Error {
            error: MidgeError::ResourceLimit(_),
            ..
        })
    ));
    fixture.assert_idle(next + 1);
    Ok(())
}

#[test]
fn should_consume_retry_wake_once_when_compaction_becomes_ineligible() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    let next = fixture.refuse_before_next_turn()?;
    fixture.el.state.set_compaction_enabled(false);
    fixture.clock.advance(Duration::from_millis(500));
    assert_eq!(fixture.el.background_maintenance_timeout(), Duration::ZERO);

    // Act
    fixture.el.run_background_compaction_maintenance_if_due();

    // Assert
    assert!(fixture.el.background_maintenance_timeout() > Duration::ZERO);
    fixture.assert_idle(next);
    Ok(())
}

#[test]
fn should_defer_critical_l0_recovery_when_background_compaction_is_disabled() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    fixture.el.state.limits.l0_compaction_trigger = 3;
    fixture.el.state.limits.max_immutable_memtables = 0;
    fixture.el.state.set_compaction_enabled(false);
    let next = fixture.refuse_before_next_turn()?;

    // Act
    fixture.el.schedule_cloud_maintenance();

    // Assert
    fixture.assert_idle(next);
    Ok(())
}

#[test]
fn should_defer_automatic_compaction_when_compute_fails_for_any_reason() -> MidgeResult<()> {
    for error in [
        MidgeError::Internal("worker error".into()),
        MidgeError::Corruption("damaged input".into()),
        MidgeError::WriteStall("staging pressure".into()),
    ] {
        // Arrange
        let mut fixture = PressureFixture::new(4)?;
        let el = &mut fixture.el;
        let inputs: Vec<_> = el
            .state
            .manifest
            .files
            .iter()
            .map(|file| file.name.clone())
            .collect();
        el.actors
            .compaction_actor
            .prepare_for_completion_test(&mut el.state, &inputs)?;
        el.actors.compaction_actor.set_worker_error_for_test(error);

        // Act
        el.handle_runtime_msg(
            RuntimeMsg::CompactionComplete {
                request_id: 91_603,
                cf_id: 0,
                target_level: 1,
                succeeded: false,
                input_ssts: inputs,
                output_ssts: Vec::new(),
            },
            &crossbeam::channel::never(),
        );

        // Assert
        assert!(!el.compaction_compute_owned());
        fixture.clock.advance(Duration::from_millis(500));
        fixture.el.run_background_compaction_maintenance_if_due();
        fixture.publish();
    }
    Ok(())
}

#[test]
fn should_defer_automatic_compaction_when_its_publication_cannot_start() -> MidgeResult<()> {
    // Arrange: the merge finished, but its inputs changed in the meantime.
    let mut fixture = PressureFixture::new(4)?;
    fixture.launch();
    let message =
        receive_owned_compaction_completion(&fixture.el, &fixture.worker, Instant::now() + WAIT);
    assert!(matches!(
        &message,
        RuntimeMsg::CompactionComplete {
            succeeded: true,
            ..
        }
    ));
    fixture.el.state.manifest.test_mut().files[0].sst_seq += 100;
    let next = fixture.el.next_sst_name(0)?;

    // Act
    fixture
        .el
        .handle_runtime_msg(message, &crossbeam::channel::never());

    // Assert
    fixture.assert_idle(next);
    assert!(!fixture.el.authority.compaction_fence.is_degraded());
    fixture.clock.advance(Duration::from_millis(500));
    fixture.el.run_background_compaction_maintenance_if_due();
    fixture.publish();
    Ok(())
}

#[test]
fn should_recheck_automatic_admission_when_reserved_name_becomes_ready() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    let el = &mut fixture.el;
    let plan = el
        .actors
        .compaction_actor
        .check_compaction(&el.state)?
        .unwrap();
    let reserved = el.assign_compaction_output_sequence(plan)?;
    let reusable = reserved.output_seq;
    fixture.refuse_before_next_turn()?;

    // Act
    fixture
        .el
        .resume_compaction_after_metadata_mirror(reserved, None, Ok(()));

    // Assert
    fixture.assert_idle(reusable);
    Ok(())
}

#[test]
fn should_keep_growing_retry_ceiling_when_jitter_samples_zero() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    fixture.el.pipeline.compaction_retries =
        crate::runtime::event_loop::compaction_retry::CompactionRetryState::new(
            fixture.clock.clone(),
            |ceiling| {
                if ceiling == Duration::from_secs(1) {
                    Duration::ZERO
                } else {
                    ceiling
                }
            },
        );
    fixture.refuse_before_next_turn()?;

    // Act
    fixture.clock.advance(Duration::from_millis(9));
    assert_eq!(fixture.el.schedule_cloud_maintenance(), None);
    fixture.clock.advance(Duration::from_millis(1));
    fixture.refuse_before_next_turn()?;

    // Assert
    assert_eq!(
        fixture.el.background_maintenance_timeout(),
        Duration::from_secs(2)
    );
    Ok(())
}

fn capture_compaction_log(work: impl FnOnce() -> MidgeResult<()>) -> MidgeResult<String> {
    let capture = tempfile::NamedTempFile::new()?;
    let log = capture.reopen()?;
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_writer(move || log.try_clone().unwrap())
        .finish();
    cntryl_midge_core::telemetry::capture::with_subscriber(subscriber, work)?;
    Ok(std::fs::read_to_string(capture.path())?)
}

#[test]
fn should_report_compaction_capacity_once_when_upload_cannot_fit_an_idle_pool() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;
    let target = crate::compaction::DEFAULT_TARGET_SST_SIZE;
    let capacity = fixture.pool.limit();

    // Act
    let logs = capture_compaction_log(|| {
        // Begin with temporary contention. The first configuration problem
        // must be visible even inside the normal warning interval.
        let sibling = fixture.hold_pressure()?;
        fixture.launch();
        fixture.finish_refusal();
        drop(sibling);
        fixture
            .el
            .actors
            .compaction_actor
            .set_execution_limits(target, 240 * 1024);
        for seconds in [1, 30, 30] {
            fixture.clock.advance(Duration::from_secs(seconds));
            fixture.launch();
            fixture.finish_refusal();
        }
        fixture
            .el
            .actors
            .compaction_actor
            .set_execution_limits(target, capacity);
        fixture.clock.advance(Duration::from_secs(30));
        fixture.launch();
        fixture.publish();
        Ok(())
    })?;

    // Assert
    let reports: Vec<_> = logs
        .lines()
        .filter(|line| line.contains("exceeds idle capacity"))
        .collect();
    assert_eq!(reports.len(), 1, "{logs}");
    assert_eq!(
        logs.lines().filter(|line| line.contains("WARN")).count(),
        2,
        "{logs}"
    );
    assert!(reports[0].contains("failure_count=2"));
    assert!(reports[0].contains("effective capacity 245760"));
    assert!(logs
        .lines()
        .any(|line| line.contains("compaction recovered") && line.contains("failure_count=4")));
    Ok(())
}

#[test]
fn should_summarize_compaction_pressure_until_publication_recovers() -> MidgeResult<()> {
    // Arrange
    let mut fixture = PressureFixture::new(4)?;

    // Act
    let logs = capture_compaction_log(|| {
        let held = fixture.hold_pressure()?;
        for seconds in [0, 1, 2, 4, 8, 15] {
            fixture.clock.advance(Duration::from_secs(seconds));
            fixture.launch();
            fixture.finish_refusal();
        }
        drop(held);
        fixture.clock.advance(Duration::from_secs(15));
        fixture.launch();
        fixture.publish();
        Ok(())
    })?;

    // Assert
    let warnings: Vec<_> = logs.lines().filter(|line| line.contains("WARN")).collect();
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    for (warning, count, delay) in [(warnings[0], 1, 500), (warnings[1], 6, 15_000)] {
        assert!(warning.contains("cf_id=0") && warning.contains("target_level=1"));
        assert!(warning.contains(&format!("failure_count={count}")));
        assert!(warning.contains(&format!("retry_delay_ms={delay}")));
        assert!(warning.contains("maintenance_used_bytes="));
        assert!(
            warning.contains("maintenance_owners=") && warning.contains("other maintenance"),
            "{warning}"
        );
        assert!(!warning.contains("exceeds idle capacity"));
        assert!(warning.contains(&format!("maintenance_limit_bytes={}", fixture.pool.limit())));
    }
    let recovery = logs
        .lines()
        .filter(|line| line.contains("compaction recovered"))
        .collect::<Vec<_>>();
    assert_eq!(recovery.len(), 1);
    assert!(recovery[0].contains("failure_count=6"));
    Ok(())
}

#[test]
fn should_wake_for_remaining_family_when_earliest_compaction_retry_is_dropped() -> MidgeResult<()> {
    // Arrange
    let mut el = crate::runtime::event_loop::tests::create_test_local_event_loop()?;
    let other = el
        .actors
        .manifest_actor
        .create_column_family(&mut el.state, "drop-retry")?;
    let clock = Arc::new(RetryTime(Mutex::new(Instant::now())));
    el.pipeline.compaction_retries =
        crate::runtime::event_loop::compaction_retry::CompactionRetryState::new(
            clock.clone(),
            |ceiling| ceiling / 2,
        );
    let pressure = MidgeError::WriteStall("staging pressure".into());
    el.defer_automatic_compaction(other, 1, 4, &pressure);
    clock.advance(Duration::from_millis(200));
    el.defer_automatic_compaction(0, 1, 4, &pressure);
    assert_eq!(
        el.background_maintenance_timeout(),
        Duration::from_millis(300)
    );
    let response = el.routing.router.register(91_604, "DropColumnFamily");

    // Act
    crate::runtime::event_loop::manifest::ManifestCoordinator::drop_column_family(
        &mut el,
        &crossbeam::channel::never(),
        91_604,
        other,
        false,
    );

    // Assert
    let result = response.recv_timeout(WAIT).unwrap();
    assert!(matches!(result, RuntimeResponse::Ok { .. }), "{result:?}");
    assert!(el.state.get_cf(other).is_none());
    assert_eq!(
        el.background_maintenance_timeout(),
        Duration::from_millis(500)
    );
    clock.advance(Duration::from_millis(500));
    assert!(el.has_actionable_work());
    assert_eq!(el.idle_progress_timeout(), Some(Duration::ZERO));
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_defer_automatic_compaction_when_the_store_refuses_its_upload() -> MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    // Arrange: an ordinary L0 merge is due, and the store refuses every file.
    let mut fixture = PressureFixture::new(4)?;
    fail::cfg("midge::cloud::inject_fail_sst_upload", "return").unwrap();
    let first = fixture.el.next_sst_name(0)?;

    // Act: the retry clock stands still.
    fixture.launch();
    let mut merges = 0;
    while fixture.el.compaction_compute_owned() && merges < 12 {
        let message = receive_owned_compaction_completion(
            &fixture.el,
            &fixture.worker,
            Instant::now() + WAIT,
        );
        assert!(matches!(
            &message,
            RuntimeMsg::CompactionComplete {
                succeeded: false,
                ..
            }
        ));
        fixture
            .el
            .handle_runtime_msg(message, &crossbeam::channel::never());
        merges += 1;
    }
    let names = fixture.el.next_sst_name(0)? - first;
    scenario.teardown();

    // Assert
    assert_eq!(
        (merges, names),
        (1, 1),
        "the same merge ran again without a delay"
    );
    Ok(())
}
