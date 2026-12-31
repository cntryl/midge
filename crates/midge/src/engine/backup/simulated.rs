//! `CloudSim` backups contain one released provider selection and a CUT.
//! The private cache is recreated from shared authority on the next open.
use super::{
    hash_file, paths, sync_directory, BackupManifest, BackupObject, BackupStorageKind, MidgeError,
    MidgeResult, OpenOptions, Path,
};
use crate::engine::startup::existing_host_root;
use cntryl_midge_core::OperationDeadline;
use cntryl_midge_durability::selection::{
    local::BackupCut,
    remote::{CloudBackupCut, ControlStore},
};
use cntryl_midge_storage::{cloud::CloudStorage, simulated::SimulatedCloud};
use std::{collections::BTreeSet, fs, sync::Arc, time::Duration};

mod portable;
use portable::Archive;

fn inventory(path: &Path) -> MidgeResult<Vec<BackupObject>> {
    let mut members = BTreeSet::new();
    super::collect_inventory_objects(path, path, &mut members)?;
    members
        .into_iter()
        .map(|name| {
            let (size_bytes, crc32c) = hash_file(&path.join(&name))?;
            Ok(BackupObject {
                path: name,
                size_bytes,
                crc32c,
            })
        })
        .collect()
}

fn validate_members(objects: &[BackupObject], archive: &Archive) -> MidgeResult<()> {
    let mut keys = archive.take_members();
    if objects.len() != keys.len() + 1
        || !objects.iter().all(|object| {
            object.path == "CUT"
                || object
                    .path
                    .strip_prefix("cloud_store/")
                    .is_some_and(|key| keys.remove(key))
        })
        || !keys.is_empty()
    {
        return Err(MidgeError::Corruption(
            "cloud backup contains unselected objects".into(),
        ));
    }
    Ok(())
}

fn archive(
    path: &Path,
    timeout: Duration,
    create: bool,
) -> MidgeResult<(Arc<Archive>, Arc<CloudStorage>)> {
    let fs = existing_host_root(path)?;
    let location = SimulatedCloud::locate(fs.as_ref(), None, timeout)?;
    let store = if create {
        location.open()?
    } else {
        location
            .open_existing()?
            .ok_or_else(|| MidgeError::Corruption("missing cloud backup store".into()))?
    };
    let archive = Arc::new(Archive::new(store));
    let cloud = Arc::new(CloudStorage::from_object_store(archive.clone(), timeout));
    Ok((archive, cloud))
}

pub(super) fn capture(
    cut: CloudBackupCut,
    destination: &Path,
    deadline: OperationDeadline,
) -> MidgeResult<BackupManifest> {
    let parent = destination
        .parent()
        .ok_or_else(|| MidgeError::InvalidArgument("backup requires a parent".into()))?;
    let stage = tempfile::Builder::new()
        .prefix(".midge-backup-")
        .suffix(".tmp")
        .tempdir_in(parent)?;
    let scratch = tempfile::tempdir_in(parent)?;
    let (provider, cloud) = archive(scratch.path(), deadline.remaining(), true)?;
    let attempt = *uuid::Uuid::new_v4().as_bytes();
    cntryl_midge_core::failpoints::fail_point!("midge::backup::before_cloud_copy");
    let selected = cut.copy_to_store(
        cloud,
        &existing_host_root(scratch.path())?,
        attempt,
        &deadline,
    )?;

    // Keep the host simulator's lock stripes in the disposable provider.
    // Stage only keys verified by the selection walk, never a prefix listing.
    let source = scratch.path().join("cloud_store");
    let target = stage.path().join("cloud_store");
    for key in provider.take_members() {
        let key = super::validate_inventory_path(&key)?;
        let path = target.join(key);
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        fs::rename(source.join(key), path)?;
        cntryl_midge_core::failpoints::fail_point!("midge::backup::after_object_copy", |_| Err(
            MidgeError::Internal("failpoint: backup interrupted during object copy".into())
        ));
    }
    super::sync_tree_directories(&target)?;
    selected.write_marker(existing_host_root(stage.path())?.as_ref())?;
    let objects = inventory(stage.path())?;
    if deadline.is_expired() {
        return Err(MidgeError::Timeout("cloud backup deadline expired".into()));
    }
    cntryl_midge_core::failpoints::fail_point!("midge::backup::before_backup_publish");
    paths::publish(stage.path(), destination)?;
    sync_directory(parent)?;
    Ok(BackupManifest::from_cut(
        selected,
        objects,
        BackupStorageKind::CloudSimulated,
    ))
}

pub(super) fn restore(
    artifact: &Path,
    path: &Path,
    options: &OpenOptions,
) -> MidgeResult<BackupManifest> {
    if !artifact.join("CUT").try_exists()? || artifact.join("NAMESPACE").try_exists()? {
        return Err(MidgeError::CompatibilityError(
            "expected a FORMAT 12 cloud backup".into(),
        ));
    }
    let objects = inventory(artifact)?;
    let root = existing_host_root(artifact)?;
    let selected = BackupCut::read_marker(root.as_ref())?;
    let timeout = options.storage_io_timeout();
    let memory = options.engine_memory_pool();
    let _window = memory.reserve(64 * 1024, "portable backup identity")?;
    let deadline = OperationDeadline::unbounded();
    let (provider, cloud) = archive(artifact, timeout, false)?;
    let store = |cloud| {
        ControlStore::new(
            cloud,
            selected.root.database,
            options.lease_clock().into_clock(),
            options.lease_ttl(),
            options.lease_clock_skew_tolerance(),
        )
    };
    let source = store(cloud)?;
    source.verify_backup(&selected, &root, &memory, &deadline)?;
    validate_members(&objects, &provider)?;
    let target = paths::prepare_target(artifact, path)?;
    let parent = target
        .parent()
        .ok_or_else(|| MidgeError::InvalidArgument("restore requires a parent".into()))?;
    let stage = tempfile::Builder::new()
        .prefix(".midge-restore-")
        .suffix(".tmp")
        .tempdir_in(parent)?;
    let host_root = existing_host_root(stage.path())?;
    let host = SimulatedCloud::locate(host_root.as_ref(), None, timeout)?.open()?;
    let destination = store(Arc::new(CloudStorage::from_object_store(host, timeout)))?;
    let restored = source.restore(
        &destination,
        *uuid::Uuid::new_v4().as_bytes(),
        &memory,
        &deadline,
    )?;
    cntryl_midge_core::failpoints::fail_point!(
        "midge::backup::after_restore_object_copy",
        |_| Err(MidgeError::Internal(
            "failpoint: restore interrupted during object copy".into()
        ))
    );
    if restored.predecessor != selected.root.identity()?
        || destination.read(&deadline)? != restored
        || BackupCut::read_marker(root.as_ref())? != selected
        || inventory(artifact)? != objects
    {
        return Err(MidgeError::Corruption(
            "cloud backup changed during restore".into(),
        ));
    }
    super::sync_tree_directories(stage.path())?;
    cntryl_midge_core::failpoints::fail_point!("midge::backup::before_restore_publish");
    paths::publish(stage.path(), &target)?;
    sync_directory(parent)?;
    Ok(BackupManifest::from_cut(
        selected,
        objects,
        BackupStorageKind::CloudSimulated,
    ))
}
