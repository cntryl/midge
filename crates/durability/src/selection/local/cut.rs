//! A local backup copies exactly the verified cut. The backup is a distinct
//! namespace with a final checksummed CUT marker and no writer lease or ROOT.
//! All destinations are new and exclusive. Leave uncertain copies in place.
use super::{
    history, invalid, journal::new_file, metadata_path, read, Catalog, Fs, FsError, FsPath,
    Identity, MidgeResult, Namespace, ReadFs, Root, MAX_ROOT_BYTES, ROOT,
};
use crate::selection::{namespace::Roles, wire};
use cntryl_midge_core::common::time::calendar::{parse_rfc3339, rfc3339};
use cntryl_midge_core::common::MidgeError;
use cntryl_midge_core::io::Durability;
use serde::{Deserialize, Serialize};
use time::UtcDateTime;

const MAGIC: [u8; 8] = *b"MDGEBK12";
const CUT: &str = "CUT";
const CHUNK: u64 = 64 * 1024;

/// One selected capture. The immutable namespace binds the attempt as well
/// as the database, so swapping CUT between two backups cannot select one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupCut {
    pub root: Root,
    pub attempt: Identity,
    pub through: u64,
    pub captured_at: String,
    pub engine_version: String,
}

fn copy(source: &dyn ReadFs, target: &dyn Fs, path: &FsPath, length: u64) -> MidgeResult<()> {
    let input = source
        .open_read(path)
        .map_err(|e| e.into_midge_for_existing_file(&path.0))?;
    let mut output = new_file(target, path)?;
    let mut offset = 0;
    while offset < length {
        let size = (length - offset).min(CHUNK);
        let bytes = input.read_at(offset, size).map_err(FsError::into_midge)?;
        if bytes.len() as u64 != size {
            return Err(invalid("truncated backup object"));
        }
        output
            .write_at(offset, bytes)
            .map_err(FsError::into_midge)?;
        offset += size;
    }
    output
        .sync(Durability::Durable)
        .map_err(FsError::into_midge)
}

fn inspect(fs: &dyn ReadFs, root: &Root) -> MidgeResult<(Catalog, u64)> {
    let catalog = Catalog::read(fs, root)?;
    let mut through = history::verify(fs, root, &catalog)?
        .link
        .last_sequence
        .max(catalog.pending_flush_frontier());
    for (family, _) in catalog.families() {
        through = through.max(catalog.family_frontier(family)?);
    }
    Ok((catalog, through))
}

fn stage(source: &dyn ReadFs, target: &dyn Fs, root: &Root, claim: Namespace) -> MidgeResult<u64> {
    let (catalog, through) = inspect(source, root)?;
    let dir = FsPath::new(".");
    if !target
        .list_dir(&dir)
        .map_err(FsError::into_midge)?
        .is_empty()
    {
        return Err(invalid("backup or restore destination is occupied"));
    }
    claim.claim_local(target)?;
    let copy_object = |path: &FsPath, length| {
        copy(source, target, path, length)?;
        #[cfg(feature = "failpoints")]
        if claim.matches_local(root.database, false) {
            cntryl_midge_core::failpoints::fail_point!(
                "midge::backup::after_restore_object_copy",
                |_| Err(super::MidgeError::Internal(
                    "failpoint: restore interrupted during object copy".into()
                ))
            );
        } else {
            cntryl_midge_core::failpoints::fail_point!(
                "midge::backup::after_object_copy",
                |_| Err(super::MidgeError::Internal(
                    "failpoint: backup interrupted during object copy".into()
                ))
            );
        }
        Ok::<_, super::MidgeError>(())
    };
    for reference in [&root.manifest, &root.intents] {
        copy_object(&metadata_path(reference)?, reference.length)?;
    }
    for table in catalog.selected_tables() {
        copy_object(&FsPath::new(table.id().name()), table.length())?;
    }
    history::inventory(source, root, |path, length| copy_object(&path, length))?;
    target
        .sync_dir(&dir, Durability::Durable)
        .map_err(FsError::into_midge)?;
    if inspect(target, root)?.1 != through {
        return Err(invalid("changed backup frontier"));
    }
    Ok(through)
}

fn finish(target: &dyn Fs, name: &str, bytes: Vec<u8>) -> MidgeResult<()> {
    let mut file = new_file(target, &FsPath::new(name))?;
    file.write_at(0, bytes.into())
        .map_err(FsError::into_midge)?;
    file.sync(Durability::Durable)
        .map_err(FsError::into_midge)?;
    target
        .sync_dir(&FsPath::new("."), Durability::Durable)
        .map_err(FsError::into_midge)
}

/// Copy one selected local generation without changing the source. The caller
/// keeps its objects pinned until this call returns.
///
/// # Errors
/// Refuses a damaged source, private cloud suffix or occupied target. Failed
/// copies are never resumed or deleted automatically.
pub fn backup(
    source: &dyn ReadFs,
    target: &dyn Fs,
    database: Identity,
    attempt: Identity,
) -> MidgeResult<Root> {
    let root = read(source, database)?;
    copy_cut(source, target, &root, attempt)?;
    Ok(root)
}

impl super::LocalSelection {
    /// Copy this worker's durable selection after releasing the write barrier.
    /// Appends may extend the same file while copying. Only its selected bytes
    /// are included and every referenced object is verified at the destination.
    ///
    /// # Errors
    /// Refuses missing or damaged objects, a changed namespace, an occupied
    /// destination and failed copy or durability operations.
    pub fn backup(&self, target: &dyn Fs, attempt: Identity) -> MidgeResult<BackupCut> {
        self.catalog().validate_root(self.root())?;
        copy_cut(self.fs.as_ref(), target, self.root(), attempt)
    }
}

fn copy_cut(
    source: &dyn ReadFs,
    target: &dyn Fs,
    root: &Root,
    attempt: Identity,
) -> MidgeResult<BackupCut> {
    let database = root.database;
    if root.remote_ancestor.is_some()
        || !Namespace::read_local(source)?.is_some_and(|n| n.matches_local(database, false))
    {
        return Err(invalid("invalid local backup source"));
    }
    let captured_at = rfc3339(UtcDateTime::now());
    let through = stage(
        source,
        target,
        root,
        Namespace::new(database, attempt, Roles::BACKUP)?,
    )?;
    let cut = BackupCut {
        root: root.clone(),
        attempt,
        through,
        captured_at,
        engine_version: env!("CARGO_PKG_VERSION").to_owned(),
    };
    cut.write_marker(target)?;
    Ok(cut)
}

/// Validate an isolated backup before claiming a fresh local directory.
/// Install ROOT only after rechecking every copied object. A future writer
/// must still acquire an epoch above the restored root and reserve fresh IDs.
///
/// # Errors
/// Refuses an incompatible or incomplete backup, occupied destination and
/// all read, write and barrier failures.
pub fn restore(
    source: &dyn ReadFs,
    target: &dyn Fs,
    database: Identity,
    attempt: Identity,
) -> MidgeResult<Root> {
    let cut = read_backup(source)?;
    if cut.root.database != database {
        return Err(invalid("foreign backup database"));
    }
    let root = cut.root;
    let encoded = root.encode()?;
    stage(
        source,
        target,
        &root,
        Namespace::new(database, attempt, Roles::ALL)?,
    )?;
    super::write_marker(target)?;
    finish(target, ROOT, encoded)?;
    Ok(root)
}

impl BackupCut {
    /// Publish the host marker once the selected objects have been staged.
    ///
    /// # Errors
    /// Refuses an existing marker or incomplete file or directory sync.
    pub fn write_marker(&self, target: &dyn Fs) -> MidgeResult<()> {
        finish(target, CUT, wire::encode(MAGIC, self)?)
    }

    /// Decode the bounded marker. A caller must also verify the selected
    /// namespace and every referenced object before accepting the cut.
    ///
    /// # Errors
    /// Refuses active roots and malformed, partial or incompatible markers.
    pub fn read_marker(source: &dyn ReadFs) -> MidgeResult<Self> {
        if source
            .exists(&FsPath::new(ROOT))
            .map_err(FsError::into_midge)?
        {
            return Err(invalid("foreign backup namespace"));
        }
        let file = source
            .open_read(&FsPath::new(CUT))
            .map_err(|e| e.into_midge_for_existing_file(CUT))?;
        let size = file.len().map_err(FsError::into_midge)?;
        if size > MAX_ROOT_BYTES as u64 {
            return Err(invalid("oversized backup cut"));
        }
        let bytes = file.read_at(0, size).map_err(FsError::into_midge)?;
        if bytes.len() as u64 != size {
            return Err(invalid("short backup cut"));
        }
        if wire::checked_frame_end(*b"MDGEBK11", &bytes, MAX_ROOT_BYTES).is_ok() {
            return Err(MidgeError::CompatibilityError(
                "backup cut uses FORMAT 11, expected FORMAT 12".into(),
            ));
        }
        let cut: Self = wire::decode(MAGIC, &bytes)?;
        if parse_rfc3339(&cut.captured_at).is_none() || cut.engine_version.is_empty() {
            return Err(invalid("invalid backup metadata"));
        }
        Ok(cut)
    }
}

/// Read and verify the complete cut before creating any restore paths.
///
/// # Errors
/// Refuses foreign claims, active stores, corrupt contents and extra files.
pub fn read_backup(source: &dyn ReadFs) -> MidgeResult<BackupCut> {
    let cut = BackupCut::read_marker(source)?;
    let root = &cut.root;
    let expected = Namespace::new(root.database, cut.attempt, Roles::BACKUP)?;
    if Namespace::read_local(source)? != Some(expected)
        || root.remote_ancestor.is_some()
        || root.active.is_none()
    {
        return Err(invalid("foreign or remote selection"));
    }
    let (catalog, through) = inspect(source, root)?;
    if through != cut.through {
        return Err(invalid("backup frontier differs from selected history"));
    }
    // Namespace, CUT, manifest and intents, plus selected SSTs and WAL.
    // Every required name is checked independently of directory enumeration.
    let mut count = 4 + catalog.selected_tables().count();
    history::inventory(source, root, |path, length| {
        if source.metadata(&path).map_err(FsError::into_midge)?.len != length {
            return Err(invalid("wrong backup extent"));
        }
        count += 1;
        Ok(())
    })?;
    if source
        .list_dir(&FsPath::new("."))
        .map_err(FsError::into_midge)?
        .len()
        != count
    {
        return Err(invalid("unexpected backup contents"));
    }
    Ok(cut)
}
