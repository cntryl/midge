//! Where SSTs live below the database root, and how a target maps onto the
//! injected filesystem.

use cntryl_midge_core::io::FsError;

use std::path::Path;
use std::sync::Arc;

use crate::sst::traits::DynSstWriter;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::{Fs, FsPath};

/// The SST directory below the database root. Every runtime SST location is
/// a root-relative path under it, so one injected root addresses them all.
pub const SST_DIR: &str = "sst";

/// Non-authoritative flush outputs and build scratch awaiting publication,
/// named within [`SST_DIR`] and as a root-relative path.
pub const STAGING_DIR_NAME: &str = ".flush-staging";
pub const FLUSH_STAGING_DIR: &str = "sst/.flush-staging";

/// Overlap-repair runs, which never enter the manifest, named within
/// [`SST_DIR`] and as a root-relative path.
pub const REPAIR_DIR_NAME: &str = ".compaction-repair";
pub const REPAIR_SCRATCH_DIR: &str = "sst/.compaction-repair";

/// Root filesystem key of the SST named `name`.
#[must_use]
pub fn sst_key(name: &str) -> FsPath {
    FsPath::new(format!("{SST_DIR}/{name}"))
}

/// Classify a failure to reach an SST the engine itself wrote. A missing
/// file is an engine fault, never a caller asking for something absent.
#[must_use]
pub fn engine_sst_error(error: FsError) -> MidgeError {
    error.into_midge_for_existing_file("engine SST")
}

/// Finalize an SST writer and atomically persist the resulting bytes to a path.
///
/// # Errors
///
/// Returns an error if finalizing the writer, writing the temp file, syncing, or renaming fails.
pub fn finish_writer_to_path(writer: Box<dyn DynSstWriter>, path: &Path) -> MidgeResult<()> {
    writer.finish_to_path(path)
}

/// Map an SST target onto the key space of `fs`.
///
/// A relative target is already a key below the filesystem root: the engine
/// names every SST location that way (`sst/<name>`), so mapping it touches
/// neither the host nor the process working directory. An absolute target is
/// accepted only by a host-rooted filesystem, and only below its root. A
/// target outside it is rejected rather than silently rewritten into the
/// root: publishing an SST somewhere other than where the caller named it
/// would leave the manifest pointing at a file that does not exist.
///
/// Components stay exactly as written. [`cntryl_midge_core::io::RealFs`] rejects a
/// symlink in any component, so an in-root symlink fails closed instead of
/// redirecting the publish to a path no reader could open.
///
/// Every failure here is an engine or deployment fault reached from flush and
/// compaction rather than something an API caller asked for, so they are
/// reported as [`MidgeError::Internal`] ([`cntryl_midge_core::common::Severity::Defect`])
/// instead of a caller error that would be documented as pointless to retry.
pub fn fs_relative_sst_path(fs: &Arc<dyn Fs>, path: &Path) -> MidgeResult<FsPath> {
    let relative = if path.is_absolute() {
        let addressing = fs.host_addressing().ok_or_else(|| {
            MidgeError::Internal(format!(
                "SST target {} is a host path, but the filesystem has no host root",
                path.display()
            ))
        })?;
        addressing.relative(path).ok_or_else(|| {
            MidgeError::Internal(format!(
                "SST target {} lies outside the filesystem root {}",
                path.display(),
                addressing.root.display()
            ))
        })?
    } else {
        path
    };

    // Reject rather than drop traversal components: a rooted filesystem
    // silently discards them, which would publish the SST somewhere other
    // than where the caller named it.
    let mut parts = Vec::new();
    for component in relative.components() {
        match component {
            std::path::Component::Normal(part) => {
                parts.push(part.to_str().ok_or_else(|| {
                    MidgeError::Internal(format!(
                        "SST target {} is not valid UTF-8",
                        path.display()
                    ))
                })?);
            }
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir
            | std::path::Component::RootDir
            | std::path::Component::Prefix(_) => {
                return Err(MidgeError::Internal(format!(
                    "SST target {} escapes the filesystem root",
                    path.display()
                )))
            }
        }
    }
    if parts.is_empty() {
        return Err(MidgeError::Internal(format!(
            "SST target {} names the filesystem root rather than a file",
            path.display()
        )));
    }
    Ok(FsPath::new(parts.join("/")))
}

#[cfg(test)]
mod tests;
