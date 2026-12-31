//! Probe the complete provider topology before creating a private cache.
//! A host simulator keeps its shared objects in a sibling of the cache.

use super::{
    Arc, ControlStore, Fs, Genesis, MidgeError, MidgeResult, OpenOptions, OperationDeadline,
    Storage,
};
use crate::engine::{handoff::recovery::CloudStores, startup::existing_host_root};
use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT;
use cntryl_midge_core::io::{durable_dir, subdirectory, Durability, FsError, FsPath};
use cntryl_midge_durability::{
    selection::{
        local::CacheJournal,
        remote::{CacheReplay, CheckpointReplay, RemoteStores, ReplayBudget, Writer},
        RecoveredWal,
    },
    wal::sequence::RESERVATION_BLOCK,
};
use cntryl_midge_storage::{cloud::CloudStorage, simulated::SimulatedCloud};
use std::path::Path;

const PRIVATE: &str = "cache";

pub(in crate::engine) struct Admission {
    pub fs: Arc<dyn Fs>,
    pub store: ControlStore,
    pub genesis: Option<Genesis>,
}

fn root(opts: &OpenOptions, path: &Path) -> MidgeResult<Arc<dyn Fs>> {
    if let Some(fs) = OpenOptions::injected_filesystem(opts) {
        return Ok(fs);
    }
    if !path.try_exists()? {
        durable_dir::create_path_durably(path)?;
    }
    existing_host_root(path)
}

fn require_empty(fs: &dyn Fs) -> MidgeResult<()> {
    if !fs
        .list_dir(&FsPath::new("."))
        .map_err(FsError::into_midge)?
        .is_empty()
    {
        return Err(MidgeError::CompatibilityError(
            "refusing to bootstrap over an occupied private cache".into(),
        ));
    }
    Ok(())
}

pub(super) struct Acquired {
    pub writer: Writer,
    pub cache: CacheJournal,
    pub replay: RecoveredWal,
    pub checkpoints: Option<CheckpointReplay>,
}

impl From<(Writer, CacheJournal, CacheReplay)> for Acquired {
    fn from((writer, cache, plan): (Writer, CacheJournal, CacheReplay)) -> Self {
        let (replay, checkpoints) = match plan {
            CacheReplay::Resident(recovered) => (recovered, None),
            // Only the private startup thread sees this frontier until the
            // selected writer has committed all required checkpoints.
            CacheReplay::Checkpoint(plan) => (
                RecoveredWal {
                    root: plan.root().clone(),
                    stats: plan.stats().clone(),
                    through: plan.through(),
                    memtables: std::collections::HashMap::new(),
                    sealed_segments: std::collections::HashMap::new(),
                },
                Some(plan),
            ),
        };
        Self {
            writer,
            cache,
            replay,
            checkpoints,
        }
    }
}

pub(super) fn acquire(
    store: &ControlStore,
    fs: Arc<dyn Fs>,
    genesis: Option<Genesis>,
    budget: ReplayBudget<'_>,
    deadline: &OperationDeadline,
) -> MidgeResult<Acquired> {
    let id = || *uuid::Uuid::new_v4().as_bytes();
    if let Some(genesis) = genesis {
        require_empty(fs.as_ref())?;
        let mut writer = store.initialize(id(), genesis, deadline)?;
        let recovered = writer.start_cache(fs, id()).and_then(|cache| {
            let replay = store.recover_memtables(None, deadline, budget.memory)?;
            Ok((cache, replay))
        });
        let (cache, replay) = match recovered {
            Ok(recovered) => recovered,
            Err(error) => {
                // No runtime exists yet, so a retry need not wait for this grant.
                let limit = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
                let _ = writer.abandon_before_admission(&limit);
                return Err(error);
            }
        };
        return Ok((writer, cache, CacheReplay::Resident(replay)).into());
    }
    store
        .open_checkpoint_cache(fs, id(), budget, deadline)
        .map(Into::into)
}

fn colocated(cloud: Arc<CloudStorage>) -> RemoteStores {
    RemoteStores::new(cloud.clone(), cloud.clone(), cloud)
}

pub(in crate::engine) fn resolve(
    opts: &OpenOptions,
    deadline: &OperationDeadline,
) -> MidgeResult<Admission> {
    let (path, stores) = match opts.storage() {
        Storage::Cloud {
            local_cache_path,
            topology,
        } => {
            let handles = CloudStores::provider(opts, topology)?;
            let stores = RemoteStores::new(
                handles.control.clone(),
                handles.wal.clone(),
                handles.sst.clone(),
            );
            (local_cache_path, stores)
        }
        Storage::CloudSimulated {
            local_cache_path, ..
        } => {
            let Some(backend) = OpenOptions::injected_object_store(opts) else {
                return simulated(opts, &root(opts, local_cache_path)?, deadline);
            };
            let cloud =
                CloudStorage::new_with_timeout(backend, String::new(), opts.storage_io_timeout());
            (local_cache_path, colocated(Arc::new(cloud)))
        }
        _ => return Err(MidgeError::InvalidArgument("expected cloud storage".into())),
    };
    let (store, genesis) = probe(opts, stores, deadline)?;
    Ok(Admission {
        store,
        genesis,
        fs: root(opts, path)?,
    })
}

fn probe(
    opts: &OpenOptions,
    stores: RemoteStores,
    deadline: &OperationDeadline,
) -> MidgeResult<(ControlStore, Option<Genesis>)> {
    let clock = opts.lease_clock().into_clock();
    let ttl = opts.lease_ttl();
    let skew = opts.lease_clock_skew_tolerance();
    let existing = ControlStore::probe(stores.clone(), clock.clone(), ttl, skew, deadline)?;
    if deadline.is_expired() {
        return Err(MidgeError::Timeout("cloud admission expired".into()));
    }
    if let Some(store) = existing {
        return Ok((store, None));
    }
    let id = || *uuid::Uuid::new_v4().as_bytes();
    let genesis = Genesis {
        database: id(),
        owner: id(),
        epoch: 1,
        publication: id(),
        sequence_limit: RESERVATION_BLOCK,
        segment_limit: 1024,
    };
    let store = ControlStore::with_stores(stores, genesis.database, clock, ttl, skew)?;
    Ok((store, Some(genesis)))
}

fn simulated(
    opts: &OpenOptions,
    parent: &Arc<dyn Fs>,
    deadline: &OperationDeadline,
) -> MidgeResult<Admission> {
    let timeout = opts.storage_io_timeout();
    let location = SimulatedCloud::locate(parent.as_ref(), None, timeout)?;
    let dir = FsPath::new(".");
    let entries = parent.list_dir(&dir).map_err(FsError::into_midge)?;
    let mut present = false;
    for entry in entries {
        if !entry.is_dir
            || (entry.name != PRIVATE
                && Some(entry.name.as_str()) != location.cache_root_exclusion())
        {
            return Err(MidgeError::CompatibilityError(
                "unexpected entry in FORMAT 12 simulated cloud directory".into(),
            ));
        }
        present |= entry.name == PRIVATE;
    }
    let fs = subdirectory(parent.clone(), PRIVATE);
    let objects = if let Some(store) = location.open_existing()? {
        store
    } else {
        if present {
            require_empty(fs.as_ref())?;
        }
        location.open()?
    };
    let cloud = Arc::new(CloudStorage::from_object_store(objects, timeout));
    let (store, genesis) = probe(opts, colocated(cloud), deadline)?;
    if !present {
        parent
            .create_dir_all(&FsPath::new(PRIVATE))
            .map_err(FsError::into_midge)?;
        parent
            .sync_dir(&dir, Durability::Durable)
            .map_err(FsError::into_midge)?;
    }
    Ok(Admission { fs, store, genesis })
}
