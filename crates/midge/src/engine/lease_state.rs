use super::ordered_scratch::OrderedScratchOwners;
use crate::runtime::{Runtime, RuntimeHandle};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

type ReaperTask = Box<dyn FnOnce() + Send>;

fn trace_fencing_cleanup_phase<T>(phase: &'static str, operation: impl FnOnce() -> T) -> T {
    let started = std::time::Instant::now();
    tracing::info!(phase, "Engine fencing cleanup phase started");
    let result = operation();
    tracing::info!(
        phase,
        elapsed_ms = started.elapsed().as_millis(),
        "Engine fencing cleanup phase completed"
    );
    result
}

fn spawn_retained<T, F, S>(
    name: &str,
    payload: T,
    operation: F,
    spawner: S,
) -> Result<(), (std::io::Error, T)>
where
    T: Send + 'static,
    F: FnOnce(T) + Send + 'static,
    S: FnOnce(&str, ReaperTask) -> std::io::Result<JoinHandle<()>>,
{
    let retained = Arc::new(Mutex::new(Some(payload)));
    let worker_retained = Arc::clone(&retained);
    let task: ReaperTask = Box::new(move || {
        if let Some(payload) = worker_retained
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            operation(payload);
        }
    });
    match spawner(name, task) {
        Ok(worker) => {
            drop(worker);
            Ok(())
        }
        Err(error) => {
            let payload = retained
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
                .expect("reaper spawn failed before task began");
            Err((error, payload))
        }
    }
}

fn spawn_thread(name: &str, task: ReaperTask) -> std::io::Result<JoinHandle<()>> {
    let gate = cntryl_midge_core::failpoints::worker_gate();
    std::thread::Builder::new()
        .name(name.to_string())
        .spawn(move || gate.run(task))
}

pub(super) struct FencingResources {
    heartbeat: Option<Arc<Mutex<cntryl_midge_durability::lease::LeaseHeartbeat>>>,
    lease: Option<Arc<dyn cntryl_midge_durability::lease::PrimaryLease>>,
    guard: Option<cntryl_midge_durability::lease::LeaseGuard>,
    storage: Option<Arc<cntryl_midge_storage::HybridStorage>>,
    ordered_scratch: Option<Arc<OrderedScratchOwners>>,
}

impl FencingResources {
    fn release(self) -> MidgeResult<()> {
        if let Some(scratch) = self.ordered_scratch {
            scratch.drain(None)?;
        }
        LeaseState::release_fencing_parts(self.heartbeat, self.lease, self.guard, self.storage)
    }
}

pub(super) enum PendingFencingCleanup {
    Known {
        completion: crossbeam::channel::Receiver<MidgeResult<()>>,
        terminal_result: MidgeResult<()>,
    },
    Runtime {
        completion: crossbeam::channel::Receiver<MidgeResult<()>>,
    },
}

enum LeaseOwner {
    Facade,
    CloudRuntime,
}

/// Owns the writer-fencing resources retained for the engine lifetime.
pub(super) struct LeaseState {
    owner: LeaseOwner,
    pub(super) lease: Option<Arc<dyn cntryl_midge_durability::lease::PrimaryLease>>,
    pub(super) guard: Option<cntryl_midge_durability::lease::LeaseGuard>,
    pub(super) heartbeat: Option<Arc<Mutex<cntryl_midge_durability::lease::LeaseHeartbeat>>>,
    pub(super) storage: Option<Arc<cntryl_midge_storage::HybridStorage>>,
    pub(super) ordered_scratch: Option<Arc<OrderedScratchOwners>>,
    pub(super) pending_cleanup: Option<PendingFencingCleanup>,
}

impl LeaseState {
    pub(super) fn new(
        lease: Arc<dyn cntryl_midge_durability::lease::PrimaryLease>,
        guard: cntryl_midge_durability::lease::LeaseGuard,
        heartbeat: cntryl_midge_durability::lease::LeaseHeartbeat,
        storage: Option<Arc<cntryl_midge_storage::HybridStorage>>,
    ) -> Self {
        Self {
            owner: LeaseOwner::Facade,
            lease: Some(lease),
            guard: Some(guard),
            heartbeat: Some(Arc::new(Mutex::new(heartbeat))),
            storage,
            ordered_scratch: Some(Arc::new(OrderedScratchOwners::default())),
            pending_cleanup: None,
        }
    }

    pub(super) fn cloud_runtime(guard: Option<cntryl_midge_durability::lease::LeaseGuard>) -> Self {
        Self {
            owner: LeaseOwner::CloudRuntime,
            lease: None,
            guard,
            heartbeat: None,
            storage: None,
            ordered_scratch: Some(Arc::new(OrderedScratchOwners::default())),
            pending_cleanup: None,
        }
    }

    pub(super) fn is_healthy(&self, runtime: &RuntimeHandle) -> bool {
        match self.owner {
            LeaseOwner::CloudRuntime => runtime.ensure_read_authority().is_ok(),
            LeaseOwner::Facade => self.heartbeat.as_ref().is_some_and(|heartbeat| {
                heartbeat
                    .lock()
                    .is_ok_and(|heartbeat| heartbeat.is_healthy())
            }),
        }
    }

    pub(super) fn has_resources(&self) -> bool {
        self.heartbeat.is_some()
            || self.lease.is_some()
            || self.guard.is_some()
            || self.storage.is_some()
            || self.ordered_scratch.is_some()
    }

    pub(super) fn take_resources(&mut self) -> FencingResources {
        FencingResources {
            heartbeat: self.heartbeat.take(),
            lease: self.lease.take(),
            guard: self.guard.take(),
            storage: self.storage.take(),
            ordered_scratch: self.ordered_scratch.take(),
        }
    }

    /// Startup owns this wait off the timed caller, before any runtime admission.
    pub(super) fn release_owned_synchronously(&mut self) -> MidgeResult<()> {
        self.take_resources().release()
    }

    pub(super) fn restore_resources(&mut self, resources: FencingResources) {
        self.heartbeat = resources.heartbeat;
        self.lease = resources.lease;
        self.guard = resources.guard;
        self.storage = resources.storage;
        self.ordered_scratch = resources.ordered_scratch;
    }

    pub(super) fn release_fencing_parts(
        lease_heartbeat: Option<Arc<Mutex<cntryl_midge_durability::lease::LeaseHeartbeat>>>,
        lease: Option<Arc<dyn cntryl_midge_durability::lease::PrimaryLease>>,
        lease_guard: Option<cntryl_midge_durability::lease::LeaseGuard>,
        storage: Option<Arc<cntryl_midge_storage::HybridStorage>>,
    ) -> MidgeResult<()> {
        let cleanup_started = std::time::Instant::now();
        tracing::info!(
            storage_owned = storage.is_some(),
            heartbeat_owned = lease_heartbeat.is_some(),
            lease_owned = lease.is_some(),
            "Engine fencing cleanup started"
        );
        if let Some(storage) = storage {
            trace_fencing_cleanup_phase("storage-prune-worker-join", || {
                storage.shutdown_background_workers();
            });
            trace_fencing_cleanup_phase("wal-upload-worker-join", || {
                storage.shutdown_wal_upload_worker();
            });
        }
        if let Some(heartbeat_mutex) = lease_heartbeat {
            trace_fencing_cleanup_phase("lease-heartbeat-stop", || {
                let mut heartbeat = heartbeat_mutex
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                heartbeat.stop();
            });
        }
        let result = lease.map_or(Ok(()), |lease| {
            trace_fencing_cleanup_phase("lease-release", || {
                Self::release_lease_bounded(lease.as_ref())
            })
        });
        drop(lease_guard);
        tracing::info!(
            elapsed_ms = cleanup_started.elapsed().as_millis(),
            successful = result.is_ok(),
            "Engine fencing cleanup completed"
        );
        result
    }

    /// Retry release for no longer than the lease TTL. An unreleased lease
    /// expires after its heartbeat stops.
    fn release_lease_bounded(
        lease: &dyn cntryl_midge_durability::lease::PrimaryLease,
    ) -> MidgeResult<()> {
        const MAX_BACKOFF: Duration = Duration::from_secs(1);
        let deadline = std::time::Instant::now() + lease.ttl();
        let mut backoff = Duration::from_millis(1);
        loop {
            match lease.release() {
                Ok(()) => return Ok(()),
                Err(error) => {
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                    if remaining.is_zero()
                        || matches!(
                            error,
                            cntryl_midge_durability::lease::LeaseError::Internal(_)
                        )
                    {
                        tracing::warn!(%error, "primary lease release failed; it will expire at its TTL");
                        return Err(MidgeError::LeaseUnavailable(format!(
                            "primary lease release failed; the lease expires at its TTL: {error}"
                        )));
                    }
                    std::thread::sleep(backoff.min(remaining));
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    pub(super) fn schedule_cleanup(&mut self, terminal_result: MidgeResult<()>) -> MidgeResult<()> {
        self.schedule_cleanup_with_spawner(terminal_result, spawn_thread)
    }

    fn schedule_cleanup_with_spawner<S>(
        &mut self,
        terminal_result: MidgeResult<()>,
        spawner: S,
    ) -> MidgeResult<()>
    where
        S: FnOnce(&str, ReaperTask) -> std::io::Result<JoinHandle<()>>,
    {
        debug_assert!(self.pending_cleanup.is_none());
        let resources = self.take_resources();
        let (completion_tx, completion_rx) = crossbeam::channel::bounded(1);
        match spawn_retained(
            "midge-fencing-reaper",
            resources,
            move |resources| {
                let _ = completion_tx.send(resources.release());
                tracing::debug!("Engine fencing reaper cleanup complete");
            },
            spawner,
        ) {
            Ok(()) => {
                self.pending_cleanup = Some(PendingFencingCleanup::Known {
                    completion: completion_rx,
                    terminal_result,
                });
                Ok(())
            }
            Err((error, resources)) => {
                self.restore_resources(resources);
                tracing::error!(%error, "failed to spawn fencing cleanup reaper");
                match terminal_result {
                    Ok(()) => Err(MidgeError::ResourceLimit(format!(
                        "failed to spawn fencing cleanup reaper: {error}"
                    ))),
                    Err(terminal_error) => Err(terminal_error),
                }
            }
        }
    }

    pub(super) fn schedule_runtime_cleanup(
        &mut self,
        runtime: Runtime,
        runtime_handle: RuntimeHandle,
    ) -> Result<(), (MidgeError, Box<Runtime>)> {
        debug_assert!(self.pending_cleanup.is_none());
        let resources = self.take_resources();
        let (completion_tx, completion_rx) = crossbeam::channel::bounded(1);
        match spawn_retained(
            "midge-runtime-fencing-reaper",
            (runtime, resources),
            move |(runtime, resources)| {
                let terminal_result = runtime_handle.shutdown(Duration::MAX);
                drop(runtime);
                let released = resources.release();
                let _ = completion_tx.send(terminal_result.and(released));
                tracing::debug!("Engine runtime and fencing reaper cleanup complete");
            },
            spawn_thread,
        ) {
            Ok(()) => {
                self.pending_cleanup = Some(PendingFencingCleanup::Runtime {
                    completion: completion_rx,
                });
                Ok(())
            }
            Err((error, (runtime, resources))) => {
                self.restore_resources(resources);
                Err((
                    MidgeError::ResourceLimit(format!(
                        "failed to spawn runtime fencing cleanup reaper: {error}"
                    )),
                    Box::new(runtime),
                ))
            }
        }
    }

    pub(super) fn detach_reaper(&mut self, runtime: Option<Runtime>, transaction_wait: Duration) {
        let resources = self.take_resources();
        if runtime.is_none()
            && resources.heartbeat.is_none()
            && resources.lease.is_none()
            && resources.guard.is_none()
            && resources.storage.is_none()
            && resources.ordered_scratch.is_none()
        {
            return;
        }
        if let Err((error, (runtime, resources))) = spawn_retained(
            "midge-engine-reaper",
            (runtime, resources),
            move |(runtime, resources)| {
                Self::finish_reaped_runtime(runtime, transaction_wait);
                if let Err(error) = resources.release() {
                    tracing::debug!(%error, "Engine reaper finished without releasing the lease");
                }
                tracing::debug!("Engine reaper cleanup complete");
            },
            spawn_thread,
        ) {
            tracing::error!(%error, "failed to spawn engine cleanup reaper");
            Self::finish_reaped_runtime(runtime, transaction_wait);
            let _ = resources.release();
        }
    }

    fn finish_reaped_runtime(mut runtime: Option<Runtime>, transaction_wait: Duration) {
        if let Some(runtime) = &mut runtime {
            runtime.shutdown_for_reaper(transaction_wait);
        }
        drop(runtime);
    }
    pub(super) fn wait_for_cleanup(&mut self, timeout: Duration) -> MidgeResult<()> {
        enum CleanupWait {
            KnownComplete(MidgeResult<()>),
            RuntimeComplete(MidgeResult<()>),
            Timeout,
            Disconnected,
        }

        let cleanup = self
            .pending_cleanup
            .as_ref()
            .ok_or_else(|| MidgeError::Internal("fencing cleanup was not scheduled".to_string()))?;
        let wait_result = match cleanup {
            PendingFencingCleanup::Known { completion, .. } => {
                match completion.recv_timeout(timeout) {
                    Ok(released) => CleanupWait::KnownComplete(released),
                    Err(crossbeam::channel::RecvTimeoutError::Timeout) => CleanupWait::Timeout,
                    Err(crossbeam::channel::RecvTimeoutError::Disconnected) => {
                        CleanupWait::Disconnected
                    }
                }
            }
            PendingFencingCleanup::Runtime { completion } => {
                match completion.recv_timeout(timeout) {
                    Ok(result) => CleanupWait::RuntimeComplete(result),
                    Err(crossbeam::channel::RecvTimeoutError::Timeout) => CleanupWait::Timeout,
                    Err(crossbeam::channel::RecvTimeoutError::Disconnected) => {
                        CleanupWait::Disconnected
                    }
                }
            }
        };

        match wait_result {
            CleanupWait::KnownComplete(released) => {
                let cleanup = self.pending_cleanup.take().ok_or_else(|| {
                    MidgeError::Internal("fencing cleanup result was lost".to_string())
                })?;
                let PendingFencingCleanup::Known {
                    terminal_result, ..
                } = cleanup
                else {
                    return Err(MidgeError::Internal(
                        "fencing cleanup result kind changed while waiting".to_string(),
                    ));
                };
                terminal_result.and(released)
            }
            CleanupWait::RuntimeComplete(result) => {
                self.pending_cleanup.take();
                result
            }
            CleanupWait::Timeout => Err(MidgeError::Timeout(
                "fencing cleanup did not complete before shutdown deadline".to_string(),
            )),
            CleanupWait::Disconnected => {
                self.pending_cleanup.take();
                Err(MidgeError::Internal(
                    "fencing cleanup reaper terminated without reporting completion".to_string(),
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::LeaseState;
    use cntryl_midge_durability::lease::PrimaryLease;
    use std::sync::Arc;

    struct TestLease;

    impl PrimaryLease for TestLease {
        fn try_acquire(
            self: Arc<Self>,
        ) -> Result<
            cntryl_midge_durability::lease::LeaseGuard,
            cntryl_midge_durability::lease::LeaseError,
        > {
            Ok(cntryl_midge_durability::lease::LeaseGuard::token())
        }

        fn renew(&self) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
            Ok(())
        }

        fn release(&self) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
            Ok(())
        }

        fn ttl(&self) -> std::time::Duration {
            std::time::Duration::from_secs(30)
        }

        fn holder_id(&self) -> String {
            "test-holder".to_string()
        }

        fn epoch(&self) -> u64 {
            1
        }
    }

    #[test]
    fn should_move_fencing_resources_when_cleanup_begins() {
        // Arrange
        let lease: Arc<dyn PrimaryLease> = Arc::new(TestLease);
        let heartbeat = cntryl_midge_durability::lease::LeaseHeartbeat::new(Arc::clone(&lease));
        let mut state = LeaseState::new(
            lease,
            cntryl_midge_durability::lease::LeaseGuard::token(),
            heartbeat,
            None,
        );

        // Act
        let resources = state.take_resources();

        // Assert
        assert!(!state.has_resources());
        assert!(resources.heartbeat.is_some());
        assert!(resources.lease.is_some());
        assert!(resources.guard.is_some());
        assert!(resources.storage.is_none());
    }

    #[test]
    fn should_retain_the_cloud_cache_guard_when_the_cleanup_reaper_cannot_start() {
        // Arrange
        let (release, released) = crossbeam::channel::bounded(1);
        let guard = cntryl_midge_durability::lease::LeaseGuard::new(move || {
            release.send(()).unwrap();
        });
        let mut state = LeaseState::cloud_runtime(Some(guard));

        // Act
        let result = state.schedule_cleanup_with_spawner(Ok(()), |_, _| {
            Err(std::io::Error::other("injected spawn failure"))
        });

        // Assert
        assert!(result.is_err());
        assert!(released.is_empty());
        assert!(state.lease.is_none());
        assert!(state.heartbeat.is_none());
        assert!(state.ordered_scratch.is_some());
        state.release_owned_synchronously().unwrap();
        assert_eq!(released.try_recv(), Ok(()));
        assert!(!state.has_resources());
    }

    #[test]
    fn should_restore_fencing_resources_when_reaper_spawn_fails() {
        // Arrange
        let lease: Arc<dyn PrimaryLease> = Arc::new(TestLease);
        let heartbeat = cntryl_midge_durability::lease::LeaseHeartbeat::new(Arc::clone(&lease));
        let mut state = LeaseState::new(
            lease,
            cntryl_midge_durability::lease::LeaseGuard::token(),
            heartbeat,
            None,
        );

        // Act
        let result = state.schedule_cleanup_with_spawner(Ok(()), |_, _| {
            Err(std::io::Error::other("injected spawn failure"))
        });

        // Assert
        assert!(result.is_err());
        assert!(state.has_resources());
        assert!(state.pending_cleanup.is_none());
        state
            .take_resources()
            .release()
            .expect("restored lease can be released");
    }
}
