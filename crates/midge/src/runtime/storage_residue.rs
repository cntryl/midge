//! Runtime assessment of files that are present but not authoritative.

use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::io::{Fs, FsError, FsPath};
use cntryl_midge_core::types::EngineHealth;
use cntryl_midge_durability::metadata::Manifest;
use std::collections::HashSet;
use std::path::Path;

/// The parent of [`RETIRED_WAL_STAGING_DIR`]. Anything else in it was never
/// written by midge.
pub(crate) const RETIRED_STAGING_PARENT: &str = "cloud_recovery";
/// Where cloud recovery staged WAL files before it streamed them. Nothing
/// writes it any more.
pub(crate) const RETIRED_WAL_STAGING_DIR: &str = "cloud_recovery/wal";

/// Older cache roots can contain six-digit or full-width WAL segment names.
/// Never remove a whole staging directory based only on the name of its parent.
pub(super) fn cleanup_staged_wal(
    fs: &dyn Fs,
    path: &FsPath,
) -> cntryl_midge_core::io::FsResult<()> {
    for entry in fs.list_dir(path)? {
        let legacy = entry
            .name
            .strip_suffix(".wal")
            .is_some_and(|id| id.len() == 6 && id.bytes().all(|b| b.is_ascii_digit()));
        if !entry.is_dir
            && (legacy
                || cntryl_midge_durability::wal::parse_segment_file_name(&entry.name).is_some())
        {
            fs.remove_file(&FsPath::new(format!("{path}/{}", entry.name)))?;
        }
    }
    Ok(())
}

/// Whether `name` is a temporary file that midge itself stages in the
/// database root: a metadata file, its set-aside damaged copy, or a lease
/// record. Any other name belongs to somebody else and is never deleted
/// (#1357). A new staging name must be added here to be cleaned up.
pub(crate) fn is_root_staging_file(name: &str) -> bool {
    use cntryl_midge_durability::metadata::files;

    let Some(target) = name.strip_suffix(".tmp") else {
        return false;
    };
    let decimal = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    if let Some(owner) = target.strip_prefix(".midge_leader.") {
        // Older versions count their records, newer ones use a random id.
        let random = |part: &str| {
            part.len() == 32
                && part
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        };
        return owner.split_once('.').is_some_and(|(process, unique)| {
            decimal(process) && (decimal(unique) || random(unique))
        });
    }
    if let Some((damaged, millis)) = target.rsplit_once(".corrupt.") {
        return matches!(damaged, files::JOURNAL | files::INTENT_LOG) && decimal(millis);
    }
    matches!(
        target,
        files::FORMAT
            | files::MANIFEST
            | files::MANIFEST_SNAPSHOT
            | files::JOURNAL
            | files::INTENT_LOG
            | "manifest.journal.repair"
            | "ddl.prepare.json"
    )
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct StorageResidueAssessment {
    pub(crate) orphan_ssts: Vec<String>,
    /// Temporary residue inside `sst/` that is never authoritative.
    pub(crate) sst_temp_files: Vec<String>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct HealthInputs {
    pub(crate) opened_in_salvage_mode: bool,
    pub(crate) write_stalled: bool,
    pub(crate) persistence_anomaly_detected: bool,
    pub(crate) pending_intents: usize,
    pub(crate) orphan_ssts: usize,
}

impl StorageResidueAssessment {
    /// Count files with neither an active reference nor a durable retirement
    /// record. Retired files remain in the residue inventory for cleanup and
    /// operator diagnostics while GC waits for a snapshot or deletion proof.
    pub(crate) fn unaccounted_sst_count(&self, manifest: &Manifest) -> usize {
        self.orphan_ssts
            .iter()
            .filter(|name| !manifest.retired_ssts.contains_key(name.as_str()))
            .count()
    }

    /// Inventory the SST directory of `fs` against the manifest. `check` runs
    /// before each entry, so a startup deadline can stop a long listing. A
    /// directory that cannot be listed holds no known residue, except when
    /// the listing itself ran out of time.
    pub(crate) fn scan(
        fs: &dyn Fs,
        manifest: &Manifest,
        mut check: impl FnMut(&'static str) -> MidgeResult<()>,
    ) -> MidgeResult<Self> {
        let entries = match fs.list_dir(&FsPath::new(cntryl_midge_table::sst::fs::SST_DIR)) {
            Ok(entries) => entries,
            Err(error @ FsError::Timeout(_)) => return Err(error.into_midge()),
            Err(_) => return Ok(Self::default()),
        };
        let published: HashSet<_> = manifest
            .files
            .iter()
            .map(|file| file.name.as_str())
            .collect();
        let mut residue = Self::default();
        for entry in entries {
            check("storage residue inventory entry")?;
            let name = entry.name;
            let path = Path::new(&name);
            if name.ends_with(".sst.tmp")
                || path
                    .extension()
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("tmp"))
            {
                residue.sst_temp_files.push(name);
            } else if path.extension().is_some_and(|extension| extension == "sst")
                && !published.contains(name.as_str())
            {
                residue.orphan_ssts.push(name);
            }
        }
        residue.orphan_ssts.sort();
        residue.sst_temp_files.sort();
        Ok(residue)
    }
}

pub(crate) fn classify_engine_health(inputs: HealthInputs) -> EngineHealth {
    if inputs.opened_in_salvage_mode {
        EngineHealth::SalvageMode
    } else if inputs.write_stalled {
        EngineHealth::WriteStalled
    } else if inputs.persistence_anomaly_detected
        || inputs.pending_intents > 0
        || inputs.orphan_ssts > 0
    {
        EngineHealth::Degraded
    } else {
        EngineHealth::Healthy
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_claim_only_names_that_midge_stages_in_the_database_root() {
        // Arrange
        let staged = [
            "FORMAT.tmp",
            "manifest.json.tmp",
            "manifest.snapshot.json.tmp",
            "manifest.journal.tmp",
            "manifest.journal.repair.tmp",
            "manifest.journal.corrupt.1766500000000.tmp",
            "intent_log.json.tmp",
            "intent_log.json.corrupt.1766500000000.tmp",
            "ddl.prepare.json.tmp",
            ".midge_leader.4711.0.tmp",
            ".midge_leader.4711.0f8fad5bd9cb469fa16570867728950e.tmp",
        ];
        let foreign = [
            "thesis.tmp",
            ".tmp",
            "manifest.tmp",
            "FORMAT",
            "FORMAT.TMP",
            "manifest.json",
            "manifest.journal.corrupt.1766500000000",
            "manifest.journal.corrupt.tmp",
            "manifest.journal.corrupt.old.tmp",
            "thesis.corrupt.1766500000000.tmp",
            ".midge_leader.tmp",
            ".midge_leader.4711.tmp",
            ".midge_leader.4711.notes.tmp",
            ".midge_leader.4711.0f8fad5bd9cb469f.tmp",
        ];

        // Act
        let missed: Vec<_> = staged
            .into_iter()
            .filter(|name| !is_root_staging_file(name))
            .collect();
        let claimed: Vec<_> = foreign
            .into_iter()
            .filter(|name| is_root_staging_file(name))
            .collect();

        // Assert
        assert_eq!((missed, claimed), (Vec::new(), Vec::new()));
    }
}
