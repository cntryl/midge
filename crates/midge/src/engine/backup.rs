//! Versioned, provider-neutral backup artifacts.

use super::handoff::recovery::CloudStores;
use super::{CapturedSelection, Engine, OpenOptions, Storage, VerificationBarrierGuard};
use cntryl_midge_core::common::{MidgeError, MidgeResult, OperationDeadline};
use cntryl_midge_durability::selection::remote::{ControlStore, RemoteStores};
use cntryl_midge_durability::selection::FORMAT_VERSION;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Component, Path};
use std::time::Duration;

mod paths;
mod selected;
mod simulated;

/// Storage layout recorded in a backup inventory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackupStorageKind {
    Local,
    CloudSimulated,
}

/// One durable file captured by [`BackupManifest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupObject {
    /// Relative path in the database tree, using `/` separators.
    pub path: String,
    /// Number of bytes captured.
    pub size_bytes: u64,
    /// CRC32C of the captured bytes.
    pub crc32c: u32,
}

/// Versioned inventory and recovery frontier for a database backup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupManifest {
    /// Backup inventory format version.
    pub backup_version: u32,
    /// Unique identifier for this capture.
    pub backup_id: String,
    /// UTC timestamp in RFC 3339 format.
    pub captured_at: String,
    /// Last committed sequence observed at the durable capture barrier.
    pub durability_frontier: u64,
    /// Database format marker version.
    pub database_format_version: u32,
    /// Midge package version that produced the artifact.
    pub engine_version: String,
    /// Storage layout whose files are listed in the inventory.
    pub storage_kind: BackupStorageKind,
    /// Complete inventory of the captured durable files.
    pub objects: Vec<BackupObject>,
}

impl BackupManifest {
    fn from_cut(
        cut: cntryl_midge_durability::selection::local::BackupCut,
        objects: Vec<BackupObject>,
        storage_kind: BackupStorageKind,
    ) -> Self {
        Self {
            backup_version: 2,
            backup_id: uuid::Uuid::from_bytes(cut.attempt).to_string(),
            captured_at: cut.captured_at,
            durability_frontier: cut.through,
            database_format_version: FORMAT_VERSION,
            engine_version: cut.engine_version,
            storage_kind,
            objects,
        }
    }
}

impl Engine {
    fn checked_backup_source(&self, timeout: Duration) -> MidgeResult<&Path> {
        if self.memory_mode {
            return Err(MidgeError::NotSupported(
                "backup is not supported in memory mode".to_string(),
            ));
        }
        if self.cloud_mode && !self.simulated_cloud_mode {
            return Err(MidgeError::NotSupported(
                "backup is not supported for provider-backed cloud storage".to_string(),
            ));
        }
        self.runtime_handle.lifecycle.ensure_not_closed()?;
        if !self.is_primary_lease_healthy() {
            return Err(MidgeError::Fenced(
                "backup requires a healthy primary lease".to_string(),
            ));
        }
        if timeout.is_zero() {
            return Err(MidgeError::Timeout(
                "backup capture deadline is zero".to_string(),
            ));
        }

        self.backup_source.as_deref().ok_or_else(|| {
            MidgeError::NotSupported(
                "backup captures a database served from a host directory".to_string(),
            )
        })
    }

    /// Capture a consistent, durable database image into a new backup directory.
    ///
    /// The event loop fences mutations while it syncs the WAL and captures
    /// one local or cloud selection. Bulk file content
    /// is copied after the mutation barrier is released.
    ///
    /// # Errors
    ///
    /// Returns an error when capture is unsupported, the barrier cannot be
    /// acquired, durable files cannot be pinned or copied, or the artifact
    /// cannot be atomically published. The destination must be disjoint from
    /// the source database. Publication never replaces an existing target.
    pub fn backup_to(
        &self,
        destination: impl AsRef<Path>,
        timeout: Duration,
    ) -> MidgeResult<BackupManifest> {
        let deadline = OperationDeadline::from_budget(timeout);
        let source = self.checked_backup_source(timeout)?;
        let destination = paths::prepare_target(source, destination.as_ref())?;

        let mut barrier = VerificationBarrierGuard::acquire_for_backup(
            &self.runtime_handle,
            deadline.remaining(),
        )?;
        if !matches!(
            barrier.health(),
            cntryl_midge_core::types::EngineHealth::Healthy
        ) {
            return Err(MidgeError::Fenced(
                "backup capture barrier reports an unhealthy engine".to_string(),
            ));
        }
        let Some(cut) = barrier.take_backup() else {
            return Err(MidgeError::Fenced(
                "backup requires a selected FORMAT 12 cut".into(),
            ));
        };
        if !self.is_primary_lease_healthy() {
            return Err(MidgeError::Fenced("backup authority changed".into()));
        }
        let through = barrier.sequence();
        barrier.release()?;
        match cut {
            CapturedSelection::Local(selection, _)
                if !self.cloud_mode && selection.belongs_to(&self.root) =>
            {
                selected::capture(&selection, through, &destination)
            }
            CapturedSelection::Cloud(cloud)
                if self.simulated_cloud_mode && cloud.through() == through =>
            {
                // A successor deletes what a replaced writer was copying.
                // Report the lost lease, not the object that is now missing.
                simulated::capture(*cloud, &destination, deadline).map_err(|error| {
                    if self.is_primary_lease_healthy() {
                        error
                    } else {
                        MidgeError::Fenced(format!("backup lost the writer lease: {error}"))
                    }
                })
            }
            _ => Err(MidgeError::Fenced("unexpected backup selection".into())),
        }
    }

    /// Restore a verified backup into a clean local or simulated-cloud target.
    ///
    /// The destination must not exist. The selected objects are checked
    /// before the staged database is published.
    ///
    /// # Errors
    ///
    /// Returns an error when the inventory or any object is invalid, the
    /// target is not clean, the storage kind is unsupported, or strict storage
    /// verification fails. The target must be disjoint from the artifact.
    /// Each attempt owns a unique stage, so interrupted attempts may be retried
    /// without deleting residue left by another attempt.
    pub fn restore_backup(
        artifact: impl AsRef<Path>,
        options: OpenOptions,
    ) -> MidgeResult<BackupManifest> {
        if OpenOptions::injected_filesystem(&options).is_some()
            || OpenOptions::injected_object_store(&options).is_some()
        {
            return Err(MidgeError::NotSupported(
                "restore writes a host directory, which injected storage would not serve"
                    .to_string(),
            ));
        }
        let artifact = fs::canonicalize(artifact.as_ref())?;
        // The destination chooses the authority. A damaged local CUT must
        // never fall through to a different inventory decoder.
        let result = match options.storage() {
            Storage::Local { path } => selected::restore(&artifact, path, &options),
            Storage::CloudSimulated {
                local_cache_path, ..
            } => simulated::restore(&artifact, local_cache_path, &options),
            Storage::InMemory => Err(MidgeError::NotSupported(
                "backup restore is not supported in memory mode".into(),
            )),
            Storage::Cloud { .. } => Err(MidgeError::NotSupported(
                "backup restore is not supported for provider-backed cloud storage".into(),
            )),
        };
        drop(options);
        result
    }

    /// Recover a provider-restored cloud database into a separate, empty cloud
    /// namespace. Object versions in an external backup may be reassigned by
    /// the provider. This verifies the selected bytes before publishing new
    /// version bindings. Both options must describe provider-backed storage.
    ///
    /// The source topology is read-only and neither local cache is opened.
    /// Use an isolated source restored by the provider and a fresh destination
    /// for each attempt. After success, open the destination normally.
    ///
    /// # Errors
    /// Refuses a live source writer, an occupied destination, an incomplete or
    /// damaged selection, and insufficient time or memory to verify the cut.
    pub fn restore_provider_backup(
        source: &OpenOptions,
        target: &OpenOptions,
        timeout: Duration,
    ) -> MidgeResult<()> {
        let deadline = OperationDeadline::from_budget(timeout);
        let source_stores = provider_backup_stores(source)?;
        let target_stores = provider_backup_stores(target)?;
        ControlStore::restore_provider_copy(
            source_stores,
            target_stores,
            source.lease_clock().into_clock(),
            (source.lease_ttl(), source.lease_clock_skew_tolerance()),
            &target.engine_memory_pool(),
            &deadline,
        )
        .map(drop)
    }
}

fn provider_backup_stores(options: &OpenOptions) -> MidgeResult<RemoteStores> {
    let Storage::Cloud { topology, .. } = options.storage() else {
        return Err(MidgeError::NotSupported(
            "provider backup recovery requires cloud storage".into(),
        ));
    };
    let stores = CloudStores::provider(options, topology)?;
    Ok(RemoteStores::new(
        stores.control.clone(),
        stores.wal.clone(),
        stores.sst.clone(),
    ))
}

fn sync_tree_directories(path: &Path) -> MidgeResult<()> {
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            sync_tree_directories(&entry.path())?;
        }
    }
    sync_directory(path)
}

fn collect_inventory_objects(
    root: &Path,
    path: &Path,
    objects: &mut BTreeSet<String>,
) -> MidgeResult<()> {
    if path
        .strip_prefix(root)
        .is_ok_and(|p| p.components().count() > 2)
    {
        return Err(MidgeError::Corruption(
            "unexpected backup directory depth".into(),
        ));
    }
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let entry_path = entry.path();
        let metadata = fs::symlink_metadata(&entry_path)?;
        if metadata.file_type().is_symlink() {
            return Err(MidgeError::Corruption(
                "backup artifact contains a symlink".to_string(),
            ));
        }
        if metadata.is_dir() {
            if fs::read_dir(&entry_path)?.next().is_none() {
                return Err(MidgeError::Corruption("empty backup directory".into()));
            }
            collect_inventory_objects(root, &entry_path, objects)?;
        } else if metadata.is_file() {
            let relative = entry_path.strip_prefix(root).map_err(|_| {
                MidgeError::Corruption("backup artifact path escaped objects directory".to_string())
            })?;
            objects.insert(path_to_inventory(relative)?);
        } else {
            return Err(MidgeError::Corruption(
                "backup artifact contains an unsupported filesystem object".to_string(),
            ));
        }
    }
    Ok(())
}

fn validate_relative_path(path: &Path) -> MidgeResult<()> {
    let path_text = path.to_string_lossy();
    if path.as_os_str().is_empty()
        || path_text.contains(':')
        || (std::path::MAIN_SEPARATOR != '\\' && path_text.contains('\\'))
        || path
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(MidgeError::Corruption(format!(
            "unsafe backup object path '{}'",
            path.display()
        )));
    }
    Ok(())
}

fn validate_inventory_path(path: &str) -> MidgeResult<&Path> {
    if path.contains('\\') {
        return Err(MidgeError::Corruption(format!(
            "unsafe backup object path '{path}'"
        )));
    }
    let relative = Path::new(path);
    validate_relative_path(relative)?;
    Ok(relative)
}

fn path_to_inventory(path: &Path) -> MidgeResult<String> {
    validate_relative_path(path)?;
    path.to_str()
        .map(|path| path.replace(std::path::MAIN_SEPARATOR, "/"))
        .ok_or_else(|| MidgeError::Corruption("backup object path is not valid UTF-8".to_string()))
}

fn hash_file(path: &Path) -> MidgeResult<(u64, u32)> {
    let mut file = File::open(path)?;
    let mut buffer = vec![0_u8; 64 * 1024].into_boxed_slice();
    let mut size = 0_u64;
    let mut checksum = 0_u32;
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        size += read as u64;
        checksum = crc32c::crc32c_append(checksum, &buffer[..read]);
    }
    Ok((size, checksum))
}

// Keep the fallible Unix directory-sync contract uniform at call sites even
// though the standard library does not expose directory handles on Windows.
#[allow(clippy::unnecessary_wraps)]
fn sync_directory(path: &Path) -> MidgeResult<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_encode_native_nested_backup_path_with_portable_separators() {
        // Arrange
        let native_path = Path::new("wal").join("segment.wal");

        // Act
        let inventory_path = path_to_inventory(&native_path).expect("native backup path");

        // Assert
        assert_eq!(inventory_path, "wal/segment.wal");
    }

    #[test]
    fn should_reject_backslash_in_serialized_backup_inventory_path() {
        // Arrange
        let path = "wal\\segment.wal";

        // Act
        let result = validate_inventory_path(path);

        // Assert
        assert!(matches!(result, Err(MidgeError::Corruption(_))));
    }
}
