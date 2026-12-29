//! Recover an existing shared selection and retain its exclusive cache lock.
//! A cache with prior state must pass exact same-cache recovery. It cannot be
//! discarded and reopened as a fresh cache on failure.

use super::{
    check_scope, Arc, DeadlineScope, Engine, EngineMemory, Instant, MidgeError, MidgeResult,
    OpenOptions, RecoveredEngine, RuntimeRecoveryMaterialization, RuntimeState,
    RuntimeStorageMaterialization, StartupAdmission, StartupAuthority, StartupStoragePath, Storage,
};
use crate::runtime::{state::CloudStartup, StartupEvent};
use cntryl_midge_core::{common::OperationDeadline, io::Fs};
use cntryl_midge_durability::selection::{namespace::Namespace, remote::ControlStore};

#[cfg(test)]
mod tests;

pub(in crate::engine::startup) struct SelectedCloudStartup<'a> {
    pub opts: &'a OpenOptions,
    pub scope: Option<&'a DeadlineScope>,
    pub start: Instant,
    pub fs: Arc<dyn Fs>,
    pub store: &'a ControlStore,
}

impl TryFrom<SelectedCloudStartup<'_>> for (Engine, Option<StartupAdmission>) {
    type Error = MidgeError;

    fn try_from(startup: SelectedCloudStartup<'_>) -> MidgeResult<Self> {
        let SelectedCloudStartup {
            opts,
            scope,
            start,
            fs,
            store,
        } = startup;
        check_scope(scope, "cloud startup entry")?;
        let (Storage::Cloud {
            local_cache_path, ..
        }
        | Storage::CloudSimulated {
            local_cache_path, ..
        }) = opts.storage()
        else {
            return Err(MidgeError::InvalidArgument("expected cloud storage".into()));
        };
        if opts.prepared.is_some() || opts.handoff.is_some() || opts.handoff_point.is_some() {
            return Err(MidgeError::InvalidArgument(
                "ordinary cloud recovery cannot accept a prepared replacement".into(),
            ));
        }

        let memory = EngineMemory::new(opts);
        let timeout = opts.storage_io_timeout();
        let deadline = scope.map_or_else(
            || OperationDeadline::from_budget(timeout),
            DeadlineScope::deadline,
        );
        let held_database = Namespace::read_local(fs.as_ref())?.is_some();
        let store = store.clone().with_catalog_budget(&memory.compaction);
        let owner = *uuid::Uuid::new_v4().as_bytes();
        let replay_pool = memory.recovery_memtables();
        check_scope(scope, "cloud cache acquisition")?;
        let (writer, cache, replay) = if held_database {
            store.resume_cache(fs.clone(), owner, replay_pool, &deadline)?
        } else {
            store.start_fresh_cache(fs.clone(), owner, replay_pool, &deadline)?
        };
        let cache_guard = writer.cache_guard(&cache, &fs)?;
        let epoch = replay.root.epoch;
        if let Some(observer) = opts.startup_observer() {
            observer.observe(StartupEvent::LeaseAcquired { epoch });
        }
        check_scope(scope, "cloud cache recovery")?;
        let state = RuntimeState::try_from(CloudStartup {
            db_path: local_cache_path,
            fs: fs.clone(),
            writer,
            cache,
            replay,
            memory: &memory,
            timeout,
            deadline,
        })?;
        let runtime_config = RuntimeStorageMaterialization::cloud_writer_config(
            opts,
            epoch,
            opts.cloud_runtime_policy(),
            memory.compaction.clone(),
            scope,
        );
        let recovered = RuntimeRecoveryMaterialization {
            recovered_sequence: state.applied_sequence,
            recovered_cf_metas: state.manifest.column_families.clone(),
            state,
            runtime_config,
            cloud_wal_recovery_memory: None,
        };
        let storage_path = StartupStoragePath {
            prepared: None,
            db_path: local_cache_path.clone(),
            memory_mode: false,
            root: fs,
            held_database,
        };
        RecoveredEngine {
            recovered,
            memory,
            storage_path,
            authority: StartupAuthority::CloudRuntime {
                cache_guard: Some(cache_guard),
            },
        }
        .start(opts, scope, start)
    }
}
