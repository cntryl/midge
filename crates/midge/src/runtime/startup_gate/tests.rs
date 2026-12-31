use super::*;
use crate::runtime::{Runtime, RuntimeHandle, RuntimeState};
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::time::Instant;

#[derive(Debug, Default)]
struct Events {
    prepared: AtomicUsize,
    admitted: AtomicUsize,
    aborted: AtomicUsize,
}

impl StartupObserver for Events {
    fn observe(&self, event: StartupEvent) {
        match event {
            StartupEvent::RuntimePrepared => &self.prepared,
            StartupEvent::RuntimeAdmitted => &self.admitted,
            StartupEvent::RuntimeAborted => &self.aborted,
            StartupEvent::LeaseAcquired { .. } | StartupEvent::CleanupFinished { .. } => return,
        }
        .fetch_add(1, Ordering::AcqRel);
    }
}

struct Fixture {
    runtime: Runtime,
    handle: RuntimeHandle,
    gate: StartupAdmission,
    events: Arc<Events>,
}

impl Fixture {
    fn prepare(scope: DeadlineScope, mut config: RuntimeConfig) -> Self {
        let events = Arc::new(Events::default());
        config.startup_observer = Some(events.clone());
        let state =
            RuntimeState::try_new(std::path::PathBuf::from("startup-gate-memory"), true).unwrap();
        let (runtime, _) = Runtime::new();
        let (runtime, handle, gate) = runtime.prepare_with_config(state, config, scope).unwrap();
        Self {
            runtime,
            handle,
            gate,
            events,
        }
    }
}

fn unbounded_scope() -> DeadlineScope {
    DeadlineScope::new(cntryl_midge_core::common::OperationDeadline::unbounded())
}

#[test]
fn should_abort_actual_prepared_runtime_when_owner_drops_without_acceptance() {
    // Arrange
    let fixture = Fixture::prepare(unbounded_scope(), RuntimeConfig::default());
    assert_eq!(fixture.events.prepared.load(Ordering::Acquire), 1);
    assert!(!fixture.handle.lifecycle.running.load(Ordering::Acquire));

    // Act: Runtime owns a gate clone, so its Drop wakes a dormant worker.
    drop(fixture.runtime);

    // Assert
    assert_eq!(fixture.events.admitted.load(Ordering::Acquire), 0);
    assert_eq!(fixture.events.aborted.load(Ordering::Acquire), 1);
    assert_eq!(
        fixture.handle.lifecycle.state(),
        super::super::RuntimeLifecycleState::Closed
    );
}

#[test]
fn should_admit_actual_prepared_runtime_when_scope_and_authority_are_healthy() {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let scope = DeadlineScope::new(cntryl_midge_core::common::OperationDeadline::from_budget(
            Duration::from_secs(5),
        ));
        let fixture = Fixture::prepare(scope.clone(), RuntimeConfig::default());

        // Act
        let accepted = fixture.gate.accept();
        let running = fixture.handle.lifecycle.running.load(Ordering::Acquire);
        fixture.gate.cancel();
        let completed_scope = !scope.deadline().is_bounded();
        drop(fixture.runtime);

        // Assert: a losing cancellation cannot expire the accepted lifetime view.
        accepted.unwrap();
        assert!(running);
        assert!(completed_scope);
        assert_eq!(fixture.events.admitted.load(Ordering::Acquire), 1);
        assert_eq!(fixture.events.aborted.load(Ordering::Acquire), 0);
    });
}

#[test]
fn should_reject_actual_prepared_runtime_when_outer_owner_cancels_shared_scope() {
    // Arrange
    let scope = unbounded_scope();
    let fixture = Fixture::prepare(scope.clone(), RuntimeConfig::default());

    // Act
    scope.cancel();
    let accepted = fixture.gate.accept();
    drop(fixture.runtime);

    // Assert
    assert!(matches!(accepted, Err(MidgeError::Timeout(_))));
    assert_eq!(fixture.events.admitted.load(Ordering::Acquire), 0);
    assert_eq!(fixture.events.aborted.load(Ordering::Acquire), 1);
}

#[test]
fn should_reject_actual_prepared_runtime_when_original_open_deadline_expires() {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let deadline = Instant::now() + Duration::from_millis(120);
        let scope = DeadlineScope::new(cntryl_midge_core::common::OperationDeadline::from_budget(
            Duration::from_millis(120),
        ));
        let fixture = Fixture::prepare(scope, RuntimeConfig::default());

        // Act
        std::thread::sleep(
            deadline.saturating_duration_since(Instant::now()) + Duration::from_millis(1),
        );
        let accepted = fixture.gate.accept();
        drop(fixture.runtime);

        // Assert
        assert!(matches!(accepted, Err(MidgeError::Timeout(_))));
        assert_eq!(fixture.events.admitted.load(Ordering::Acquire), 0);
        assert_eq!(fixture.events.aborted.load(Ordering::Acquire), 1);
    });
}

#[test]
fn should_fence_actual_prepared_runtime_when_heartbeat_health_is_lost_before_acceptance() {
    // Arrange
    let health = Arc::new(AtomicBool::new(true));
    let fixture = Fixture::prepare(
        unbounded_scope(),
        RuntimeConfig {
            lease_healthy: Some(Arc::clone(&health)),
            ..RuntimeConfig::default()
        },
    );

    // Act
    health.store(false, Ordering::Release);
    let accepted = fixture.gate.accept();
    drop(fixture.runtime);

    // Assert
    assert!(matches!(accepted, Err(MidgeError::Fenced(_))));
    assert_eq!(fixture.events.admitted.load(Ordering::Acquire), 0);
    assert_eq!(fixture.events.aborted.load(Ordering::Acquire), 1);
}

#[test]
fn should_fence_actual_prepared_runtime_when_monotonic_validity_expires_without_watchdog() {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let validity = Arc::new(cntryl_midge_durability::lease::LeaseValidity::new());
        let until = Instant::now() + Duration::from_millis(120);
        validity.activate(7, until).unwrap();
        let fixture = Fixture::prepare(
            unbounded_scope(),
            RuntimeConfig {
                writer_epoch: 7,
                lease_validity: Some(validity),
                lease_healthy: Some(Arc::new(AtomicBool::new(true))),
                ..RuntimeConfig::default()
            },
        );

        // Act: no watchdog or heartbeat is installed; acceptance must check validity.
        std::thread::sleep(until.saturating_duration_since(Instant::now()));
        let accepted = fixture.gate.accept();
        drop(fixture.runtime);

        // Assert
        assert!(matches!(accepted, Err(MidgeError::Fenced(_))));
        assert_eq!(fixture.events.admitted.load(Ordering::Acquire), 0);
        assert_eq!(fixture.events.aborted.load(Ordering::Acquire), 1);
    });
}

#[test]
fn should_choose_one_actual_runtime_admission_when_acceptance_races_cancellation() {
    // Arrange
    let fixture = Fixture::prepare(unbounded_scope(), RuntimeConfig::default());
    let reached = Arc::new(std::sync::Barrier::new(2));

    // Act
    let accepted = std::thread::scope(|threads| {
        let gate = fixture.gate.clone();
        let ready = Arc::clone(&reached);
        let accepting = threads.spawn(move || {
            ready.wait();
            gate.accept()
        });
        reached.wait();
        fixture.gate.cancel();
        accepting.join().unwrap()
    });
    drop(fixture.runtime);

    // Assert: actual OS-worker completion follows exactly the winning decision.
    match accepted {
        Ok(()) => {
            assert_eq!(fixture.events.admitted.load(Ordering::Acquire), 1);
            assert_eq!(fixture.events.aborted.load(Ordering::Acquire), 0);
        }
        Err(MidgeError::Timeout(_)) => {
            assert_eq!(fixture.events.admitted.load(Ordering::Acquire), 0);
            assert_eq!(fixture.events.aborted.load(Ordering::Acquire), 1);
        }
        Err(error) => panic!("unexpected admission race outcome: {error}"),
    }
}
