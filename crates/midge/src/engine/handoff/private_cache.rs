use crate::engine::OpenOptions;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::{Durability, Fs, FsError, FsPath};
use cntryl_midge_durability::wal::WAL_DIR;
use std::sync::Arc;

pub(crate) use cntryl_midge_durability::selection::remote::PRIVATE_CACHE_LOCK;

#[derive(Clone)]
pub(crate) struct PrivateCache {
    lock: Arc<dyn cntryl_midge_core::io::traits::FsLock>,
    root: Arc<dyn Fs>,
}

impl std::fmt::Debug for PrivateCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrivateCache")
    }
}

impl PrivateCache {
    pub(in crate::engine) fn reserve(
        opts: &OpenOptions,
        root: &Arc<dyn Fs>,
    ) -> MidgeResult<Option<Self>> {
        if opts.handoff.is_none()
            || !matches!(
                opts.storage(),
                crate::Storage::Cloud { .. } | crate::Storage::CloudSimulated { .. }
            )
        {
            return Ok(None);
        }
        if let Some(guard) = &opts.handoff_cache {
            guard.lock.validate_held().map_err(FsError::into_midge)?;
            return Ok(Some(guard.clone()));
        }
        cntryl_midge_core::failpoints::fail_point!("midge::handoff::before_private_cache_lock");
        let lock = root
            .try_lock_exclusive(&FsPath::new(PRIVATE_CACHE_LOCK))
            .map_err(|error| match error {
                FsError::AlreadyExists(_) => MidgeError::LeaseHeld(
                    "cloud writer handoff needs a private cache directory for each process".into(),
                ),
                other => other.into_midge(),
            })?;
        Ok(Some(Self {
            lock: Arc::from(lock),
            root: Arc::clone(root),
        }))
    }

    /// Before requesting a transfer, durably exclude this non-serving cache's
    /// WAL epoch. A restart may cold-open after assignment without reaching
    /// directed recovery. A rebased ledger starts a higher epoch, so its own
    /// unpublished writes remain recoverable on subsequent same-cache opens.
    pub(super) fn retire_prior_wal(&self) -> MidgeResult<()> {
        self.lock.validate_held().map_err(FsError::into_midge)?;
        let wal = cntryl_midge_core::io::subdirectory(Arc::clone(&self.root), WAL_DIR);
        if let Some((ledger, _)) =
            cntryl_midge_durability::wal::ledger_store::LedgerStore::load(wal.as_ref())?
        {
            self.root
                .create_dir_all(&Self::retired_epoch(ledger.newest_epoch()))
                .map_err(FsError::into_midge)?;
            wal.sync_dir(&FsPath::new(""), Durability::Durable)
                .map_err(FsError::into_midge)?;
        }
        Ok(())
    }

    pub(in crate::engine) fn excludes_epoch(root: &dyn Fs, epoch: u64) -> MidgeResult<bool> {
        root.exists(&Self::retired_epoch(epoch))
            .map_err(FsError::into_midge)
    }

    fn retired_epoch(epoch: u64) -> FsPath {
        FsPath::new(format!("{WAL_DIR}/.handoff-retired-epoch-{epoch}"))
    }
}
