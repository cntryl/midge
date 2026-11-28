//! Recovery work owned by a single replacement attempt.

use cntryl_midge_core::io::Fs;
use cntryl_midge_durability::lease::CloudMetadataGeneration;
use cntryl_midge_durability::metadata::{intent::IntentLogEntry, Manifest};
use cntryl_midge_durability::wal::cloud_catalog::CatalogEntry;
use std::{collections::BTreeMap, sync::Arc};

pub(crate) struct PreparedWal {
    pub files: Arc<dyn Fs>,
    pub entries: BTreeMap<String, (CatalogEntry, cntryl_midge_storage::StorageObjectMetadata)>,
    #[cfg(feature = "internal-testing")]
    pub reused: std::sync::atomic::AtomicBool,
}

pub(crate) type ObjectVersions = BTreeMap<String, cntryl_midge_storage::StorageObjectMetadata>;

pub(crate) enum PreparedRecovery {
    Local {
        identity: String,
        manifest: Manifest,
        intents: Vec<IntentLogEntry>,
    },
    Cloud {
        generation: CloudMetadataGeneration,
        bodies: BTreeMap<String, Vec<u8>>,
        versions: ObjectVersions,
        #[cfg(feature = "internal-testing")]
        metadata_reused: std::sync::atomic::AtomicBool,
        wal: PreparedWal,
    },
}

#[cfg(feature = "internal-testing")]
impl PreparedRecovery {
    pub(crate) fn was_reused(&self) -> bool {
        use std::sync::atomic::Ordering;
        match self {
            Self::Local { .. } => true,
            Self::Cloud {
                metadata_reused,
                wal,
                ..
            } => metadata_reused.load(Ordering::Relaxed) || wal.reused.load(Ordering::Relaxed),
        }
    }
}

impl std::fmt::Debug for PreparedRecovery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PreparedRecovery")
    }
}
