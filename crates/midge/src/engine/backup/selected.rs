//! Host publication of an isolated FORMAT 12 backup cut. No lease is taken
//! on the source or the unpublished restore directory.
use super::{
    hash_file, paths, sync_directory, BackupManifest, BackupObject, BackupStorageKind, MidgeError,
    MidgeResult, OpenOptions, Path,
};
use crate::runtime::ReadSnapshot;
use cntryl_midge_core::common::{resource_budget::ResourceBudget, time::unix_time_millis};
use cntryl_midge_durability::selection::local::{self, BackupCut, LocalSelection};
use cntryl_midge_table::sst::cache::CacheFill;
use std::sync::Arc;

#[cfg(test)]
mod tests;

fn inventory(artifact: &Path) -> MidgeResult<Vec<BackupObject>> {
    let mut objects = Vec::new();
    for entry in std::fs::read_dir(artifact)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            return Err(MidgeError::Corruption(
                "selected backup contains a non-file object".into(),
            ));
        }
        let path = entry
            .file_name()
            .into_string()
            .map_err(|_| MidgeError::Corruption("invalid selected backup object name".into()))?;
        let (size_bytes, crc32c) = hash_file(&entry.path())?;
        objects.push(BackupObject {
            path,
            size_bytes,
            crc32c,
        });
    }
    objects.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    Ok(objects)
}

/// The caller has released the runtime barrier. Copy the captured selector
/// and its exact extents even if the active WAL has grown in the meantime.
pub(super) fn capture(
    selected: &LocalSelection,
    through: u64,
    destination: &Path,
) -> MidgeResult<BackupManifest> {
    let parent = destination.parent().ok_or_else(|| {
        MidgeError::InvalidArgument("backup destination requires a parent".into())
    })?;
    let stage = tempfile::Builder::new()
        .prefix(".midge-backup-")
        .suffix(".tmp")
        .tempdir_in(parent)?;
    let target = crate::engine::startup::existing_host_root(stage.path())?;
    let cut = selected.backup(target.as_ref(), *uuid::Uuid::new_v4().as_bytes())?;
    if cut.through != through {
        return Err(MidgeError::Corruption(
            "selected backup does not prove the applied transaction frontier".into(),
        ));
    }
    let objects = inventory(stage.path())?;
    if local::read_backup(target.as_ref())? != cut {
        return Err(MidgeError::Corruption("staged backup cut changed".into()));
    }
    drop(target);
    sync_directory(stage.path())?;
    cntryl_midge_core::failpoints::fail_point!("midge::backup::before_backup_publish");
    paths::publish(stage.path(), destination)?;
    sync_directory(parent)?;
    Ok(BackupManifest::from_cut(
        cut,
        objects,
        BackupStorageKind::Local,
    ))
}

fn verify_restored(path: &Path, cut: &BackupCut, memory: &ResourceBudget) -> MidgeResult<()> {
    let fs = crate::engine::startup::existing_host_root(path)?;
    // The live merged view excludes prepared outputs. Verify their V12 pages
    // too, since takeover will finish those edits before serving reads.
    let inspected = local::inspect(fs.as_ref(), memory)?
        .ok_or_else(|| MidgeError::Corruption("missing restored selection".into()))?;
    if inspected.generation != cut.root.generation || inspected.orphan_tables != 0 {
        return Err(MidgeError::Corruption(
            "unexpected restored inventory".into(),
        ));
    }
    let recovered = local::recover_memtables(fs.as_ref(), cut.root.database, memory)?;
    if recovered.root != cut.root {
        return Err(MidgeError::Corruption("restored selection changed".into()));
    }
    let catalog = local::Catalog::read(fs.as_ref(), &cut.root)?;
    let now = unix_time_millis();
    for (family, _) in catalog.families() {
        let snapshot = Arc::new(ReadSnapshot::from_selected_local(
            fs.clone(),
            &recovered,
            &catalog,
            family,
            now,
            memory,
        )?);
        let through = snapshot.selected_through();
        if through > cut.through {
            return Err(MidgeError::Corruption(
                "restored family exceeds backup frontier".into(),
            ));
        }
        // Exercise the merged view, including range deletions and duplicate
        // versions, before any reader can open the restored directory.
        let mut rows =
            snapshot.state_scan_with_cache_fill(None, None, false, through, CacheFill::Bypass);
        rows.try_for_each(|row| row.map(drop))?;
    }
    Ok(())
}

pub(super) fn restore(
    artifact: &Path,
    path: &Path,
    options: &OpenOptions,
) -> MidgeResult<BackupManifest> {
    if !artifact.join("NAMESPACE").try_exists()? && !artifact.join("CUT").try_exists()? {
        return Err(MidgeError::CompatibilityError(
            "local restore requires a FORMAT 12 backup".into(),
        ));
    }
    let source = crate::engine::startup::existing_host_root(artifact)?;
    let objects = inventory(artifact)?;
    let cut = local::read_backup(source.as_ref())?;
    let target = paths::prepare_target(artifact, path)?;
    let parent = target
        .parent()
        .ok_or_else(|| MidgeError::InvalidArgument("restore target requires a parent".into()))?;
    let stage = tempfile::Builder::new()
        .prefix(".midge-restore-")
        .suffix(".tmp")
        .tempdir_in(parent)?;
    let destination = crate::engine::startup::existing_host_root(stage.path())?;
    let root = local::restore(
        source.as_ref(),
        destination.as_ref(),
        cut.root.database,
        *uuid::Uuid::new_v4().as_bytes(),
    )?;
    drop(destination);
    if root != cut.root
        || local::read_backup(source.as_ref())? != cut
        || inventory(artifact)? != objects
    {
        return Err(MidgeError::Corruption(
            "backup changed during restore".into(),
        ));
    }
    verify_restored(stage.path(), &cut, &options.engine_memory_pool())?;
    cntryl_midge_core::failpoints::fail_point!("midge::backup::before_restore_publish");
    paths::publish(stage.path(), &target)?;
    sync_directory(parent)?;
    Ok(BackupManifest::from_cut(
        cut,
        objects,
        BackupStorageKind::Local,
    ))
}
