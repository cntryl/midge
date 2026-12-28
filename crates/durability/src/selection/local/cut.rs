//! A local backup copies exactly the verified cut. The backup is a distinct
//! namespace with a final checksummed CUT marker and no writer lease or ROOT.
//! All destinations are new and exclusive. Leave uncertain copies in place.
use super::{
    history, invalid, journal::new_file, metadata_path, read, Catalog, Fs, FsError, FsPath,
    Identity, MidgeResult, Namespace, ReadFs, Root, MAX_ROOT_BYTES, ROOT,
};
use crate::selection::{namespace::Roles, wire};
use cntryl_midge_core::io::Durability;

const MAGIC: [u8; 8] = *b"MDGEBK11";
const CUT: &str = "CUT";
const CHUNK: u64 = 64 * 1024;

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

fn inspect(fs: &dyn ReadFs, root: &Root) -> MidgeResult<Catalog> {
    let catalog = Catalog::read(fs, root)?;
    history::verify(fs, root, &catalog)?;
    Ok(catalog)
}

fn stage(source: &dyn ReadFs, target: &dyn Fs, root: &Root, claim: Namespace) -> MidgeResult<()> {
    let catalog = inspect(source, root)?;
    let dir = FsPath::new(".");
    if !target
        .list_dir(&dir)
        .map_err(FsError::into_midge)?
        .is_empty()
    {
        return Err(invalid("backup or restore destination is occupied"));
    }
    claim.claim_local(target)?;
    for reference in [&root.manifest, &root.intents] {
        copy(source, target, &metadata_path(reference)?, reference.length)?;
    }
    for table in catalog.selected_tables() {
        copy(
            source,
            target,
            &FsPath::new(table.id().name()),
            table.length(),
        )?;
    }
    history::inventory(source, root, |path, length| {
        copy(source, target, &path, length)
    })?;
    target
        .sync_dir(&dir, Durability::Durable)
        .map_err(FsError::into_midge)?;
    inspect(target, root)?;
    Ok(())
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
    if root.remote_ancestor.is_some()
        || !Namespace::read_local(source)?.is_some_and(|n| n.matches_local(database, false))
    {
        return Err(invalid("invalid local backup source"));
    }
    let marker = wire::encode(MAGIC, &root)?;
    stage(
        source,
        target,
        &root,
        Namespace::new(database, attempt, Roles::BACKUP)?,
    )?;
    finish(target, CUT, marker)?;
    Ok(root)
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
    if !Namespace::read_local(source)?.is_some_and(|n| n.matches_backup(database))
        || source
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
    let root: Root = wire::decode(MAGIC, &bytes)?;
    if root.database != database || root.remote_ancestor.is_some() || root.active.is_none() {
        return Err(invalid("foreign or remote selection"));
    }
    let encoded = root.encode()?;
    history::inventory(source, &root, |path, length| {
        if source.metadata(&path).map_err(FsError::into_midge)?.len != length {
            return Err(invalid("wrong backup extent"));
        }
        Ok(())
    })?;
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
