//! Startup keeps the cache claim until the runtime has taken ownership.
//! A selected cloud writer renews on its own ordered control worker.
use super::{
    Arc, LeaseGuard, LeaseState, MidgeError, MidgeResult, RuntimeRecoveryMaterialization,
    StartupLease, StartupStoragePath,
};
use crate::{engine::handoff::PrivateCache, runtime::RuntimeHandle};

pub(super) enum StartupAuthority {
    Facade {
        lease: Box<StartupLease>,
        cache: Option<PrivateCache>,
    },
    CloudRuntime {
        cache_guard: Option<LeaseGuard>,
    },
}

impl StartupAuthority {
    pub(super) fn before_start(
        &self,
        recovered: &RuntimeRecoveryMaterialization,
        storage: &StartupStoragePath,
    ) -> MidgeResult<()> {
        if let Self::Facade { lease, .. } = self {
            return lease.ensure_healthy("before runtime creation");
        }
        let state = &recovered.state;
        let config = &recovered.runtime_config;
        if config.hybrid_storage.is_some()
            || config.lease_healthy.is_some()
            || config.lease_validity.is_some()
            || config.leader_store.is_some()
            || config.leader_holder_id.is_some()
        {
            return Err(MidgeError::Fenced(
                "selected cloud startup has a second writer authority".into(),
            ));
        }
        if config.writer_epoch != state.writer_epoch
            || state.cloud_selection()?.writer_epoch() != state.writer_epoch
            || recovered.recovered_sequence != state.applied_sequence
        {
            return Err(MidgeError::Fenced(
                "selected cloud writer or recovery cut changed".into(),
            ));
        }
        state
            .wal
            .cloud_owner()
            .ok_or_else(|| MidgeError::Fenced("missing cloud owner at startup".into()))?
            .check(&storage.root, state.writer_epoch)
    }

    pub(super) fn ensure_healthy(&self, handle: &RuntimeHandle, phase: &str) -> MidgeResult<()> {
        match self {
            Self::Facade { lease, .. } => lease.ensure_healthy(phase),
            Self::CloudRuntime { .. } => handle.ensure_read_authority(),
        }
    }

    pub(super) fn transfer(&mut self, handle: &RuntimeHandle) -> MidgeResult<LeaseState> {
        self.ensure_healthy(handle, "before transferring engine ownership")?;
        match self {
            Self::CloudRuntime { cache_guard } => cache_guard
                .take()
                .map(LeaseState::cloud_runtime)
                .ok_or_else(|| {
                    MidgeError::Internal("cloud cache guard already transferred".into())
                }),
            Self::Facade { lease, cache } => {
                if lease.lease_guard.is_none() {
                    return Err(MidgeError::Internal(
                        "startup lease guard was already transferred".into(),
                    ));
                }
                let heartbeat = lease.take_heartbeat()?;
                let guard = lease.lease_guard.take().ok_or_else(|| {
                    MidgeError::Internal("startup lease guard was already transferred".into())
                })?;
                let guard = if let Some(cache) = cache.take() {
                    LeaseGuard::new(move || {
                        drop(guard);
                        drop(cache);
                    })
                } else {
                    guard
                };
                Ok(LeaseState::new(
                    Arc::clone(&lease.lease),
                    guard,
                    heartbeat,
                    handle.storage_budget.clone(),
                ))
            }
        }
    }
}
