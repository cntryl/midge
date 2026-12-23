//! Whether a local database lost its WAL (#1340).
//!
//! A database without a WAL looks like a new one, whose history starts empty.
//! Its metadata tells the two apart: a first open creates `wal/` durably before
//! the FORMAT marker, and the WAL ledger before it changes any metadata, and
//! no commit is acknowledged before both exist. So a marker without `wal/`, or
//! recorded metadata without a ledger, means that something outside the
//! engine removed the WAL. Nothing left in the database can tell whether
//! acknowledged writes went with it.
//!
//! An empty `wal/` beside a marker and no recorded metadata is also what an
//! interrupted first open leaves, so that still opens. A database that never
//! flushed looks the same once its `wal/` was emptied rather than removed.
//!
//! Only a local database is checked. A cloud cache may be empty: its catalog
//! names the WAL.

use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::{Fs, FsError, FsPath, ReadFs};
use cntryl_midge_durability::metadata::intent_persistence::IntentPersistence;
use cntryl_midge_durability::metadata::{files, Manifest, ManifestPersistence};
use cntryl_midge_durability::wal::{ledger_store::LEDGER_FILE, WAL_DIR};
use cntryl_midge_durability::RecoveryPolicy;
use std::path::Path;
use std::sync::Arc;

/// Refuse a strict open of the local database at `root` when its WAL is lost,
/// before anything is created that would make the next open take it for a new
/// one. Returns whether salvage goes on without the lost WAL.
///
/// # Errors
///
/// `RecoveryFailed` under strict recovery when the WAL is lost, and the error
/// of reading the metadata that decides it.
pub(super) fn admit(
    root: &Arc<dyn Fs>,
    db_path: &Path,
    policy: RecoveryPolicy,
) -> MidgeResult<bool> {
    let Some(reason) = lost_wal(root, db_path, policy)? else {
        return Ok(false);
    };
    if policy == RecoveryPolicy::Strict {
        return Err(refusal(db_path, reason));
    }
    tracing::warn!(
        path = %db_path.display(),
        reason,
        "salvage starts a new WAL for a database that lost its own; acknowledged writes that were never flushed are gone"
    );
    Ok(true)
}

/// Report the lost WAL of the local database at `root`, changing nothing.
///
/// # Errors
///
/// As [`admit`] under strict recovery.
pub(in crate::engine) fn verify(root: &Arc<dyn Fs>, db_path: &Path) -> MidgeResult<()> {
    match lost_wal(root, db_path, RecoveryPolicy::Strict)? {
        Some(reason) => Err(refusal(db_path, reason)),
        None => Ok(()),
    }
}

fn refusal(db_path: &Path, reason: &str) -> MidgeError {
    MidgeError::RecoveryFailed(format!(
        "the WAL of the database at '{}' is lost: {reason}. Acknowledged writes that were never flushed may be lost with it. Put the original '{WAL_DIR}' directory back or restore a backup; to go on without it, open the database once with RecoveryPolicy::Salvage",
        db_path.display()
    ))
}

/// Why the WAL of the local database at `root` is lost, if it is.
fn lost_wal(
    root: &Arc<dyn Fs>,
    db_path: &Path,
    policy: RecoveryPolicy,
) -> MidgeResult<Option<&'static str>> {
    let exists = |path: String| root.exists(&FsPath::new(path)).map_err(FsError::into_midge);
    if exists(format!("{WAL_DIR}/{LEDGER_FILE}"))? || !exists(files::FORMAT.into())? {
        return Ok(None);
    }
    // Another format can be laid out in another way; it is refused as such.
    cntryl_midge_durability::metadata::validate_format_marker(root.as_ref(), db_path)?;
    if !exists(WAL_DIR.into())? {
        return Ok(Some("the directory is missing"));
    }
    // Segment files that no ledger names are refused under either policy.
    let wal: Arc<dyn ReadFs> = cntryl_midge_core::io::subdirectory(Arc::clone(root), WAL_DIR);
    if crate::runtime::wal_history::WalHistory::read(&wal)?.is_some() {
        return Ok(None);
    }
    let recorded = match records_state(root) {
        Ok(recorded) => recorded,
        // Damaged metadata is not what a first open leaves either.
        Err((_, error)) if policy == RecoveryPolicy::Salvage && error.is_salvageable() => true,
        Err((_, error @ MidgeError::Timeout(_))) => return Err(error),
        // As recovery reports it for the same file.
        Err((what, error)) => {
            return Err(MidgeError::RecoveryFailed(format!(
                "failed to load {what}: {error}"
            )))
        }
    };
    Ok(recorded.then_some("the directory holds no ledger"))
}

/// Whether the database's metadata records anything a first open does not
/// leave, or which file failed to load, and why.
fn records_state(root: &Arc<dyn Fs>) -> Result<bool, (&'static str, MidgeError)> {
    let strict = RecoveryPolicy::Strict;
    let manifest = ManifestPersistence::load_with_fs_and_policy_typed(root, strict)
        .map_err(|error| ("manifest", error))?;
    if manifest.edit_checkpoint_id > 0
        || !manifest.files.is_empty()
        || !manifest.retired_ssts.is_empty()
        || !manifest.column_families.is_empty()
        || !manifest.next_sst_seqs.is_empty()
        || manifest.flush_frontiers() != Manifest::default().flush_frontiers()
    {
        return Ok(true);
    }
    IntentPersistence::load_with_fs_and_policy_typed(root, strict)
        .map(|intents| !intents.is_empty())
        .map_err(|error| ("intent log", error))
}

/// Give a database that a test builds by hand the empty WAL a first open
/// leaves.
#[cfg(test)]
pub(in crate::engine) fn create_empty_wal_for_test(root: &Arc<dyn Fs>) {
    root.create_dir_all(&FsPath::new(WAL_DIR))
        .expect("create WAL directory");
    let wal = cntryl_midge_core::io::subdirectory(Arc::clone(root), WAL_DIR);
    crate::runtime::wal_history::WalHistory::open(wal, 1, 1).expect("create an empty WAL");
}
