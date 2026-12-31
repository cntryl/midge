//! The database root every engine component reaches storage through.
//!
//! This is the single production constructor of a host-backed root. Tests may
//! inject their own root, so a fault or crash simulator observes every file
//! effect the engine makes.

use super::super::OpenOptions;
use super::super::IN_MEMORY_OPEN_COUNTER;
use super::StartupStoragePath;
use crate::config::Storage;
use cntryl_midge_core::common::{DeadlineScope, MidgeError, MidgeResult};
use cntryl_midge_core::io::{Fs, FsError, FsPath};
use cntryl_midge_durability::selection::namespace::Namespace;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;

impl StartupStoragePath {
    /// Resolve the database path and its root filesystem. A new host root,
    /// and each missing parent directory, is made durable before startup
    /// writes anything below it.
    pub(super) fn resolve(opts: &OpenOptions) -> MidgeResult<Self> {
        Self::resolve_scoped(opts, None)
    }

    pub(super) fn resolve_scoped(
        opts: &OpenOptions,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        if matches!(opts.storage(), Storage::Local { .. }) {
            return Self::resolve_selected_local(opts, scope);
        }
        Self::resolve_with_probe(opts, scope, |_, _| Ok(()))
    }

    /// A new local selection can claim only an empty directory. Probe an
    /// existing root before syncing any host directory. `open_leased` checks
    /// the complete selected history again before acquiring authority.
    pub(super) fn resolve_selected_local(
        opts: &OpenOptions,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<Self> {
        if !matches!(opts.storage(), Storage::Local { .. }) {
            return Err(MidgeError::InvalidArgument(
                "local selection requires an independent local database".into(),
            ));
        }
        Self::resolve_with_probe(opts, scope, |fs, path| {
            if Namespace::read_local(fs)?.is_none()
                && !fs
                    .list_dir(&FsPath::new("."))
                    .map_err(FsError::into_midge)?
                    .is_empty()
            {
                return Err(MidgeError::CompatibilityError(format!(
                    "occupied local directory without a FORMAT 12 namespace at '{}'",
                    path.display()
                )));
            }
            Ok(())
        })
    }

    fn resolve_with_probe(
        opts: &OpenOptions,
        scope: Option<&DeadlineScope>,
        probe: impl Fn(&dyn Fs, &Path) -> MidgeResult<()>,
    ) -> MidgeResult<Self> {
        if let Some(scope) = scope {
            scope.check("local storage admission")?;
        }
        let (db_path, memory_mode) = match opts.storage() {
            Storage::InMemory => {
                let counter = IN_MEMORY_OPEN_COUNTER.fetch_add(1, Ordering::SeqCst);
                let timestamp = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |duration| duration.as_nanos());
                let path = PathBuf::from(format!(
                    "target/tmp/midge_test_memory_{}_{}_{}",
                    std::process::id(),
                    counter,
                    timestamp
                ));
                (path, true)
            }
            Storage::Local { path } => (path.clone(), false),
            Storage::Cloud { .. } | Storage::CloudSimulated { .. } => {
                return Err(MidgeError::InvalidArgument(
                    "cloud cache requires a verified remote selection".into(),
                ));
            }
        };
        let root: Arc<dyn Fs> = if let Some(injected) = OpenOptions::injected_filesystem(opts) {
            if !memory_mode {
                probe(injected.as_ref(), &db_path)?;
            }
            injected
        } else if memory_mode {
            Arc::new(cntryl_midge_core::io::MockFs::new())
        } else {
            // Probe an existing host root before even syncing its parent.
            // Never use host addressing for an injected filesystem.
            if db_path.is_dir() {
                let existing = existing_host_root(&db_path)?;
                probe(existing.as_ref(), &db_path)?;
            }
            cntryl_midge_core::io::durable_dir::create_path_durably(&db_path)?;
            Arc::new(
                cntryl_midge_core::io::RealFs::open_existing(&db_path)
                    .map_err(FsError::into_midge)?,
            )
        };
        Ok(Self {
            db_path,
            memory_mode,
            root,
        })
    }
}

/// Open an existing host database directory for offline inspection, without
/// creating anything.
///
/// # Errors
///
/// A missing directory has no FORMAT marker to validate, so it is a
/// compatibility error; any other failure keeps its filesystem class.
pub(in crate::engine) fn existing_host_root(db_path: &Path) -> MidgeResult<Arc<dyn Fs>> {
    match cntryl_midge_core::io::RealFs::open_existing(db_path) {
        Ok(fs) => Ok(Arc::new(fs)),
        Err(error) if !db_path.exists() => {
            Err(cntryl_midge_core::common::MidgeError::CompatibilityError(
                format!("failed to read FORMAT marker: database path is missing: {error}"),
            ))
        }
        Err(error) => Err(error.into_midge()),
    }
}
