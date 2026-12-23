//! Compile-time boundary for deterministic fault injection.
//!
//! Production and default builds do not link the `fail` crate. Call sites use
//! this adapter so the injection branches disappear unless the explicitly
//! non-production `failpoints` feature is enabled.

#[macro_export]
macro_rules! fail_point {
    ($name:expr) => {{
        #[cfg(feature = "failpoints")]
        {
            if let Some(_midge_failpoint_turn) = $crate::failpoints::enter_point() {
                $crate::failpoints::fail::fail_point!($name);
            }
        }
    }};
    ($name:expr, $($rest:tt)*) => {{
        #[cfg(feature = "failpoints")]
        {
            if let Some(_midge_failpoint_turn) = $crate::failpoints::enter_point() {
                $crate::failpoints::fail::fail_point!($name, $($rest)*);
            }
        }
    }};
}

pub use crate::fail_point;

#[cfg(feature = "failpoints")]
pub use fail;

/// Return whether a boolean failpoint is active for this thread.
///
/// While a failpoint test holds the gate, its settings are only meant for that
/// test and its workers. Any other thread sees the failpoint as inactive. It
/// does not wait for the gate, because callers may hold a subsystem lock.
#[inline]
#[must_use]
pub fn is_active(name: &str) -> bool {
    #[cfg(feature = "failpoints")]
    {
        enter_point().is_some_and(|_turn| fail::eval(name, |_| true).unwrap_or(false))
    }

    #[cfg(not(feature = "failpoints"))]
    {
        let _ = name;
        false
    }
}

#[cfg(feature = "failpoints")]
use parking_lot::RecursiveRwLockWriteGuard;
#[cfg(feature = "failpoints")]
use parking_lot::{Condvar, Mutex, RecursiveRwLock, RecursiveRwLockReadGuard};
#[cfg(feature = "failpoints")]
use std::cell::Cell;
#[cfg(feature = "failpoints")]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(feature = "failpoints")]
use std::sync::OnceLock;

#[cfg(feature = "failpoints")]
static FAILPOINT_GATE: OnceLock<RecursiveRwLock<()>> = OnceLock::new();

/// Identifies the current holder of the gate's write side. Every test guard
/// changes it on acquire and again before release.
#[cfg(feature = "failpoints")]
static GATE_OWNER_GENERATION: AtomicU64 = AtomicU64::new(0);

/// Scopes that the gate's owner or its workers are inside of. They hold no
/// read lock, so the next owner waits for them here instead.
#[cfg(feature = "failpoints")]
static OWNED_SCOPES: Mutex<usize> = Mutex::new(0);
#[cfg(feature = "failpoints")]
static OWNED_SCOPE_ENDED: Condvar = Condvar::new();

#[cfg(feature = "failpoints")]
thread_local! {
    static OWNS_FAILPOINT_GATE: Cell<bool> = const { Cell::new(false) };
    static FAILPOINT_READ_SCOPE_DEPTH: Cell<u32> = const { Cell::new(0) };
    static INHERITED_GATE_OWNER: Cell<Option<u64>> = const { Cell::new(None) };
    // The outermost scope began while another test held the gate.
    static PASSES_FAILPOINTS: Cell<bool> = const { Cell::new(false) };
}

#[cfg(feature = "failpoints")]
fn skips_gate() -> bool {
    owns_test_scope() || FAILPOINT_READ_SCOPE_DEPTH.with(Cell::get) > 0
}

#[cfg(feature = "failpoints")]
fn owns_test_scope() -> bool {
    OWNS_FAILPOINT_GATE.with(Cell::get)
        || INHERITED_GATE_OWNER.with(Cell::get)
            == Some(GATE_OWNER_GENERATION.load(Ordering::Acquire))
}

/// Evaluate a callback only within the owning fault-injection test or its workers.
/// This does not wait for the test gate while a caller holds a subsystem lock.
#[cfg(feature = "failpoints")]
pub fn evaluate_owned_callback(name: &str) {
    if owns_test_scope() {
        let _ = fail::eval(name, |_| ());
    }
}

/// Failpoint-gate ownership a worker inherits from the thread that spawns it.
///
/// A failpoint test holds the gate's write side for its whole body. A worker
/// its runtime joins before that guard drops (for example in
/// `EventLoop::drop`) would wait on the read side forever. The inherited
/// ownership lapses as soon as that test's guard is released.
#[derive(Clone, Copy)]
pub struct WorkerGate {
    #[cfg(feature = "failpoints")]
    owner: Option<u64>,
}

/// Capture the calling thread's gate ownership for a worker it will spawn.
#[must_use]
pub fn worker_gate() -> WorkerGate {
    WorkerGate {
        #[cfg(feature = "failpoints")]
        owner: if OWNS_FAILPOINT_GATE.with(Cell::get) {
            Some(GATE_OWNER_GENERATION.load(Ordering::Acquire))
        } else {
            INHERITED_GATE_OWNER.with(Cell::get)
        },
    }
}

impl WorkerGate {
    /// Run a worker body under the spawner's gate ownership, if any.
    #[cfg_attr(not(feature = "failpoints"), allow(clippy::unused_self))]
    pub fn run<T>(self, operation: impl FnOnce() -> T) -> T {
        #[cfg(feature = "failpoints")]
        INHERITED_GATE_OWNER.with(|owner| owner.set(self.owner));
        operation()
    }
}

#[cfg(feature = "failpoints")]
fn gate() -> &'static RecursiveRwLock<()> {
    FAILPOINT_GATE.get_or_init(|| RecursiveRwLock::new(()))
}

/// A thread's turn to evaluate one failpoint.
#[cfg(feature = "failpoints")]
#[must_use]
pub struct PointTurn {
    _read: Option<RecursiveRwLockReadGuard<'static, ()>>,
}

/// Enter one failpoint, or pass it by while another test holds the gate.
///
/// Its settings are only meant for that test and its workers. Waiting for the
/// test to end would stall whatever this thread does: several long failpoint
/// tests in a row could hold up a lease renewal until the lease expired.
#[cfg(feature = "failpoints")]
#[must_use]
pub fn enter_point() -> Option<PointTurn> {
    if PASSES_FAILPOINTS.with(Cell::get) {
        return None;
    }
    if skips_gate() {
        return Some(PointTurn { _read: None });
    }
    gate()
        .try_read()
        .map(|read| PointTurn { _read: Some(read) })
}

/// Read-side gate that waits until no other test holds the write side.
///
/// Failpoint configuration is process-global. The test guard below takes the
/// write side so unrelated tests cannot observe a configured failure while a
/// fault-injection scenario is running. The owner thread skips the read lock
/// because it already holds the write side.
#[cfg(feature = "failpoints")]
#[must_use]
pub fn read_gate() -> Option<RecursiveRwLockReadGuard<'static, ()>> {
    if skips_gate() {
        None
    } else {
        // `RecursiveRwLock::read` never waits behind a queued writer. A reader that
        // blocked there could deadlock across threads: an outer read scope
        // waiting on a worker whose own failpoint read queued behind a
        // failpoint test's pending write (#434).
        Some(gate().read())
    }
}

/// A stay on the read side of the gate; failpoints inside it do not wait again.
///
/// Enter one before taking a lock that other tests share. A worker of a
/// failpoint test can outlive that test, because dropping an engine does not
/// wait for its shutdown. Without its own stay it would stop at its next
/// failpoint, behind the next test, and keep the lock that test needs.
///
/// A test that is not about failpoints can hold one for its whole body, so
/// that no failpoint test stops its engine for longer than a lease or a wait.
#[must_use]
pub struct GateScope {
    #[cfg(feature = "failpoints")]
    read: Option<RecursiveRwLockReadGuard<'static, ()>>,
    #[cfg(feature = "failpoints")]
    owned: bool,
    #[cfg(feature = "failpoints")]
    passes: bool,
}

#[cfg(not(feature = "failpoints"))]
impl GateScope {
    pub fn enter() -> Self {
        Self {}
    }

    pub fn enter_or_pass() -> Self {
        Self {}
    }
}

#[cfg(feature = "failpoints")]
impl GateScope {
    /// Wait until no other test holds the gate. This is for tests that must not
    /// run beside a failpoint test.
    pub fn enter() -> Self {
        Self::enter_with(read_gate)
    }

    /// Enter without waiting. While another test holds the gate, failpoints in
    /// this scope are passed by. Engine code uses this one: a wait here would
    /// stall a whole operation, for example the read of a lease renewal.
    pub fn enter_or_pass() -> Self {
        Self::enter_with(|| gate().try_read())
    }

    fn enter_with(acquire: impl FnOnce() -> Option<RecursiveRwLockReadGuard<'static, ()>>) -> Self {
        let mut scope = Self {
            read: None,
            owned: false,
            passes: false,
        };
        if FAILPOINT_READ_SCOPE_DEPTH.with(Cell::get) == 0 {
            scope.owned = Self::enter_as_owner();
            if !scope.owned {
                scope.read = acquire();
                scope.passes = scope.read.is_none();
            }
        }
        if scope.passes {
            PASSES_FAILPOINTS.with(|passes| passes.set(true));
        }
        FAILPOINT_READ_SCOPE_DEPTH.with(|depth| depth.set(depth.get().saturating_add(1)));
        scope
    }

    fn enter_as_owner() -> bool {
        // Ownership ends under this lock, so no scope is counted too late.
        let mut scopes = OWNED_SCOPES.lock();
        let owned = owns_test_scope();
        *scopes += usize::from(owned);
        owned
    }
}

#[cfg(feature = "failpoints")]
impl Drop for GateScope {
    fn drop(&mut self) {
        FAILPOINT_READ_SCOPE_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
        if self.passes {
            PASSES_FAILPOINTS.with(|passes| passes.set(false));
        }
        if self.owned {
            *OWNED_SCOPES.lock() -= 1;
            OWNED_SCOPE_ENDED.notify_all();
        }
    }
}

/// Keep a multi-step operation inside one failpoint read-side scope, after no
/// other test holds the gate. Tests use it like [`GateScope::enter`].
///
/// This establishes a consistent lock order for operations that also acquire
/// subsystem mutexes. Individual failpoint evaluations inside the scope reuse
/// the outer read lock instead of recursively acquiring the global gate.
pub fn with_read_gate<T>(operation: impl FnOnce() -> T) -> T {
    #[cfg(feature = "failpoints")]
    {
        let _scope = GateScope::enter();
        operation()
    }

    #[cfg(not(feature = "failpoints"))]
    {
        operation()
    }
}

/// Guard used by failpoint tests to isolate process-global configurations.
#[cfg(feature = "failpoints")]
pub struct TestFailpointGuard {
    guard: Option<RecursiveRwLockWriteGuard<'static, ()>>,
}

#[cfg(feature = "failpoints")]
impl Drop for TestFailpointGuard {
    fn drop(&mut self) {
        // Revoke inherited worker ownership before another test can acquire.
        {
            let _scopes = OWNED_SCOPES.lock();
            GATE_OWNER_GENERATION.fetch_add(1, Ordering::AcqRel);
        }
        self.guard.take();
        OWNS_FAILPOINT_GATE.with(|owner| owner.set(false));
    }
}

/// Enter an isolated failpoint test scope.
///
/// Take this guard before `fail::FailScenario::setup()`. The scenario holds
/// the `fail` crate's global mutex, so a test that sets up the scenario first
/// and then waits here deadlocks against a test holding this gate while it
/// waits for that mutex.
///
/// This also waits for scopes that workers of the previous test are inside of.
/// It lets go of the gate meanwhile: such a scope can depend on another worker
/// of that test, which has to pass the gate like any other thread.
#[cfg(feature = "failpoints")]
pub fn test_failpoint_guard() -> TestFailpointGuard {
    let guard = loop {
        let guard = gate().write();
        let mut scopes = OWNED_SCOPES.lock();
        if *scopes == 0 {
            break guard;
        }
        drop(guard);
        OWNED_SCOPE_ENDED.wait_while(&mut scopes, |scopes| *scopes > 0);
    };
    GATE_OWNER_GENERATION.fetch_add(1, Ordering::AcqRel);
    OWNS_FAILPOINT_GATE.with(|owner| owner.set(true));
    TestFailpointGuard { guard: Some(guard) }
}

#[cfg(all(test, feature = "failpoints"))]
mod tests {
    fn injected_result() -> Result<(), &'static str> {
        super::fail_point!("midge::adapter::return_error", |_| Err("injected"));
        Ok(())
    }

    #[test]
    fn should_keep_an_unowned_worker_outside_a_scoped_callback() {
        // Arrange
        let guard = super::test_failpoint_guard();
        let scenario = fail::FailScenario::setup();
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = std::sync::Arc::clone(&calls);
        let point = "midge::adapter::owned_callback";
        fail::cfg_callback(point, move || {
            observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        })
        .unwrap();
        let (done, completed) = std::sync::mpsc::channel();

        // Act: an unrelated worker must be able to finish while the gate is held.
        let worker = std::thread::spawn(move || {
            super::evaluate_owned_callback(point);
            done.send(()).unwrap();
        });
        let bypassed = completed.recv_timeout(std::time::Duration::from_secs(2));
        super::evaluate_owned_callback(point);
        drop(scenario);
        drop(guard);
        worker.join().unwrap();

        // Assert
        assert!(bypassed.is_ok());
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[test]
    fn should_not_deadlock_when_failpoint_test_joins_worker_that_evaluates_failpoint() {
        // Arrange: the test thread holds the write side, as a failpoint test
        // does while its runtime joins a worker on drop.
        let guard = super::test_failpoint_guard();
        let inherited = super::worker_gate();
        let (done_tx, done_rx) = std::sync::mpsc::channel();

        // Act
        let worker = std::thread::spawn(move || {
            inherited.run(|| {
                let _gate = super::read_gate();
                done_tx.send(()).expect("report worker completion");
            });
        });
        let completed = done_rx.recv_timeout(std::time::Duration::from_secs(5));

        // Assert
        assert!(
            completed.is_ok(),
            "a worker of the gate owner must not wait on the owner's write side"
        );
        worker.join().expect("join worker");
        drop(guard);
        let gated = std::thread::spawn(move || inherited.run(|| super::read_gate().is_some()))
            .join()
            .expect("join late worker");
        assert!(
            gated,
            "inherited ownership must lapse once the owning test releases the gate"
        );
    }

    #[test]
    fn should_not_deadlock_when_read_scope_waits_on_worker_while_writer_is_queued() {
        // Arrange: an outer read scope waits on a worker that evaluates a
        // failpoint while a failpoint test has queued for the write side.
        let (worker_done_tx, worker_done_rx) = std::sync::mpsc::channel();
        let (scope_entered_tx, scope_entered_rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            super::with_read_gate(|| {
                scope_entered_tx.send(()).expect("report read scope");
                // Give the writer time to queue behind this read scope.
                std::thread::sleep(std::time::Duration::from_millis(100));
                let worker = std::thread::spawn(|| {
                    // Every `fail_point!` evaluation takes this read gate.
                    let _gate = super::read_gate();
                });
                let _ = worker.join();
                worker_done_tx.send(()).expect("report worker completion");
            });
        });
        scope_entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("reader entered its scope");
        let writer = std::thread::spawn(|| drop(super::test_failpoint_guard()));

        // Act
        let completed = worker_done_rx.recv_timeout(std::time::Duration::from_secs(5));

        // Assert
        assert!(
            completed.is_ok(),
            "a worker's failpoint read must not wait behind a queued writer"
        );
        reader.join().expect("join reader");
        writer.join().expect("join writer");
    }

    #[test]
    fn should_let_a_scope_finish_when_its_test_ends_and_another_waits() {
        // Arrange: dropping an engine does not wait for its workers, so one can
        // still be inside a scope, holding a shared lock, after its test ends.
        // Here it also waits for a second worker that evaluates a failpoint.
        let wait = std::time::Duration::from_secs(5);
        let ended = super::test_failpoint_guard();
        let inherited = super::worker_gate();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            inherited.run(|| {
                super::with_read_gate(|| {
                    entered_tx.send(()).expect("report scope");
                    resume_rx.recv().expect("resume");
                    drop(super::read_gate());
                    std::thread::spawn(move || inherited.run(|| drop(super::read_gate())))
                        .join()
                        .expect("second worker");
                    let _ = finished_tx.send(());
                });
            });
        });
        entered_rx.recv_timeout(wait).expect("worker in scope");
        drop(ended);
        let (next_tx, next_rx) = std::sync::mpsc::channel();
        let next = std::thread::spawn(move || {
            let _guard = super::test_failpoint_guard();
            let scope_had_ended = finished_rx.try_recv().is_ok();
            next_tx.send(()).expect("report the next test");
            scope_had_ended || {
                // Keep the gate, as a running test would, and then let go.
                let _ = finished_rx.recv_timeout(wait);
                false
            }
        });
        // Longer than any other test here keeps the gate from the next one.
        let started_early = next_rx
            .recv_timeout(std::time::Duration::from_millis(500))
            .is_ok();

        // Act
        resume_tx.send(()).expect("resume the worker");
        let scope_had_ended = next.join().expect("next test");

        // Assert
        worker.join().expect("worker");
        assert!(!started_early, "the next test must wait for the scope");
        assert!(scope_had_ended);
    }

    #[test]
    fn should_hide_a_boolean_failpoint_when_another_test_configured_it() {
        // Arrange
        let guard = super::test_failpoint_guard();
        let scenario = fail::FailScenario::setup();
        let point = "midge::adapter::isolated_boolean";
        fail::cfg(point, "return").expect("configure boolean failpoint");
        let inherited = super::worker_gate();

        // Act
        let unrelated = std::thread::spawn(move || super::is_active(point));
        let own_worker = std::thread::spawn(move || inherited.run(|| super::is_active(point)));
        let unrelated = unrelated.join().expect("unrelated thread");
        let own_worker = own_worker.join().expect("own worker");
        scenario.teardown();
        drop(guard);

        // Assert
        assert!(!unrelated, "another test must not see this failpoint");
        assert!(own_worker, "a worker of this test must see it");
    }

    #[test]
    fn should_pass_a_failpoint_at_once_when_another_test_holds_the_gate() {
        // Arrange
        fn point() -> Result<(), &'static str> {
            crate::fail_point!("midge::adapter::isolated_return", |_| Err("injected"));
            Ok(())
        }
        let guard = super::test_failpoint_guard();
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::adapter::isolated_return", "return").expect("configure the failpoint");
        let (result_tx, result_rx) = std::sync::mpsc::channel();

        // Act
        let unrelated = std::thread::spawn(move || result_tx.send(point()));
        let passed = result_rx.recv_timeout(std::time::Duration::from_secs(10));
        let owned = point();
        scenario.teardown();
        drop(guard);
        let _ = unrelated.join();

        // Assert
        assert_eq!(passed, Ok(Ok(())), "another test's thread had to wait");
        assert_eq!(owned, Err("injected"));
    }

    #[test]
    fn should_pass_failpoints_in_an_engine_scope_when_another_test_holds_the_gate() {
        // Arrange
        let point = "midge::adapter::isolated_scope";
        let guard = super::test_failpoint_guard();
        let scenario = fail::FailScenario::setup();
        fail::cfg(point, "return").expect("configure the failpoint");
        let (result_tx, result_rx) = std::sync::mpsc::channel();

        // Act
        let unrelated = std::thread::spawn(move || {
            let outer = super::GateScope::enter_or_pass();
            let nested = super::GateScope::enter_or_pass();
            drop(nested);
            let seen = super::is_active(point);
            drop(outer);
            let _ = result_tx.send((seen, super::PASSES_FAILPOINTS.with(super::Cell::get)));
        });
        let result = result_rx.recv_timeout(std::time::Duration::from_secs(10));
        let owned = {
            let _scope = super::GateScope::enter_or_pass();
            super::is_active(point)
        };
        scenario.teardown();
        drop(guard);
        let _ = unrelated.join();

        // Assert
        assert_eq!(result, Ok((false, false)), "another test's thread waited");
        assert!(owned, "the test's own scope must see its failpoint");
    }

    #[test]
    fn should_activate_adapter_paths_given_configured_failpoints() {
        // Arrange
        let _test_guard = super::test_failpoint_guard();
        let scenario = fail::FailScenario::setup();
        fail::cfg("midge::adapter::boolean", "return").expect("configure boolean failpoint");
        fail::cfg("midge::adapter::return_error", "return").expect("configure result failpoint");

        // Act
        let active = super::is_active("midge::adapter::boolean");
        let result = injected_result();

        // Assert
        assert!(active);
        assert_eq!(result, Err("injected"));
        fail::remove("midge::adapter::boolean");
        fail::remove("midge::adapter::return_error");
        scenario.teardown();
    }
}
