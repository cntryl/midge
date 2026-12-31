//! Manifest edits.

use crate::metadata::manifest::FileMeta;
use cntryl_midge_core::common::MidgeResult;
use serde::{Deserialize, Serialize};

/// One change to the manifest, carried by a selected catalog or intent edit.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ManifestEdit {
    AddSst(FileMeta),
    RemoveSst {
        name: String,
    },
    /// Reclassify existing immutable objects without retiring their names.
    MoveSsts {
        captured: Vec<FileMeta>,
        target_level: u32,
    },
    /// The pinned retired identity has been physically deleted (or proven
    /// absent). A failed callback must never emit this acknowledgement.
    CompleteSstDelete {
        file: FileMeta,
    },
    CreateColumnFamily {
        id: u32,
        name: String,
        created_at: u64,
    },
    /// Durable drop intent carrying the snapshot frontier and exact SST set.
    DropColumnFamilyAt {
        id: u32,
        drop_sequence: u64,
        #[serde(default)]
        dropped_sst_names: Vec<String>,
    },
    /// Remove the captured SST set after the minimum snapshot passed the drop
    /// frontier. The CF tombstone itself remains to prevent ID reuse.
    ReclaimColumnFamily {
        id: u32,
        #[serde(default)]
        names: Vec<String>,
    },
    AdvanceFlushFrontier {
        cf_id: u32,
        freeze_sequence: u64,
    },
    BumpNextSstSeq {
        cf_id: u32,
        next_seq: u64,
    },
    /// Edits applied atomically.
    Batch(Vec<ManifestEdit>),
}

impl ManifestEdit {
    pub(crate) fn validate_for_append(&self) -> MidgeResult<()> {
        self.validate_persisted_sst_names()
    }

    fn validate_persisted_sst_names(&self) -> MidgeResult<()> {
        fn validate(name: &str) -> MidgeResult<()> {
            cntryl_midge_core::cloud_layout::PersistedSstName::parse(name).map(|_| ())
        }

        match self {
            ManifestEdit::AddSst(meta) | ManifestEdit::CompleteSstDelete { file: meta } => {
                validate(&meta.name)
            }
            ManifestEdit::RemoveSst { name } => validate(name),
            ManifestEdit::MoveSsts { captured, .. } => {
                for file in captured {
                    validate(&file.name)?;
                }
                Ok(())
            }
            ManifestEdit::DropColumnFamilyAt {
                dropped_sst_names, ..
            }
            | ManifestEdit::ReclaimColumnFamily {
                names: dropped_sst_names,
                ..
            } => {
                for name in dropped_sst_names {
                    validate(name)?;
                }
                Ok(())
            }
            ManifestEdit::Batch(edits) => {
                for edit in edits {
                    edit.validate_persisted_sst_names()?;
                }
                Ok(())
            }
            ManifestEdit::CreateColumnFamily { .. }
            | ManifestEdit::AdvanceFlushFrontier { .. }
            | ManifestEdit::BumpNextSstSeq { .. } => Ok(()),
        }
    }
}
