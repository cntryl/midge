use std::path::PathBuf;
use std::sync::Arc;

#[cfg(test)]
use super::OpenOptions;
use crate::runtime::{Runtime, RuntimeState};
#[cfg(test)]
use cntryl_midge_core::common::MidgeResult;

mod assembly;
pub(super) use assembly::resolve_cloud;
pub(super) use streaming_recovery::StartupWalReplay;
mod deadline;
pub(super) mod lease_selection;
#[cfg(test)]
pub(super) mod lost_wal;
mod storage;
mod storage_root;
pub(super) use storage_root::existing_host_root;
mod streaming_recovery;
#[cfg(any(test, feature = "failpoints"))]
mod test_control;
#[cfg(feature = "failpoints")]
pub use test_control::{install_manual_caller_expiry, OwnerExit};
mod timing;

struct StartupStoragePath {
    db_path: PathBuf,
    memory_mode: bool,
    /// Every database file is reached through this root (#808).
    root: Arc<dyn cntryl_midge_core::io::Fs>,
}

struct StartupLease {
    lease: Arc<dyn cntryl_midge_durability::lease::PrimaryLease>,
    lease_guard: Option<cntryl_midge_durability::lease::LeaseGuard>,
    writer_epoch: u64,
    leader_store: Option<Arc<dyn cntryl_midge_durability::lease::LeaderStore>>,
    lease_healthy: Arc<std::sync::atomic::AtomicBool>,
    lease_validity: Option<Arc<cntryl_midge_durability::lease::LeaseValidity>>,
    lease_heartbeat: Option<cntryl_midge_durability::lease::LeaseHeartbeat>,
    cleanup_observer: Option<Arc<dyn crate::runtime::StartupObserver>>,
}

struct RuntimeStorageMaterialization;

struct RuntimeRecoveryMaterialization {
    state: RuntimeState,
    runtime_config: crate::runtime::RuntimeConfig,
    recovered_sequence: u64,
    recovered_cf_metas: Vec<cntryl_midge_durability::metadata::ColumnFamilyMeta>,
    cloud_wal_recovery_memory: Option<cntryl_midge_core::types::CloudWalRecoveryMemorySnapshot>,
}

struct StartedRuntime {
    local_storage: Option<cntryl_midge_storage::LocalStorageBudget>,
    max_replayable_txn_bytes: Option<usize>,
    memory: crate::runtime::memory::EngineMemory,
    #[cfg(feature = "internal-testing")]
    metadata_accounting: cntryl_midge_durability::metadata::accounting::MetricsHandle,
    runtime: Runtime,
    runtime_handle: crate::runtime::RuntimeHandle,
    recovered_sequence: u64,
    recovered_cf_metas: Vec<cntryl_midge_durability::metadata::ColumnFamilyMeta>,
    admission: Option<crate::runtime::StartupAdmission>,
    cloud_wal_recovery_memory: Option<cntryl_midge_core::types::CloudWalRecoveryMemorySnapshot>,
}

struct FacadeAssembly;

pub(super) struct EngineStartup;

fn provider_kind(provider: &cntryl_midge_storage::config::CloudProviderConfig) -> &'static str {
    match provider {
        cntryl_midge_storage::config::CloudProviderConfig::AwsS3(_) => "aws-s3",
        cntryl_midge_storage::config::CloudProviderConfig::S3Compatible(_) => "s3-compatible",
        cntryl_midge_storage::config::CloudProviderConfig::AzureBlob(_) => "azure-blob",
        cntryl_midge_storage::config::CloudProviderConfig::Gcs(_) => "gcs",
        cntryl_midge_storage::config::CloudProviderConfig::OciObjectStorage(_) => {
            "oci-object-storage"
        }
    }
}

fn redact_endpoint_metadata(endpoint: &str) -> String {
    let endpoint = endpoint.split(['?', '#']).next().unwrap_or(endpoint);
    let Some((scheme, authority_and_path)) = endpoint.split_once("://") else {
        return endpoint.to_string();
    };
    let authority = authority_and_path
        .split('/')
        .next()
        .unwrap_or(authority_and_path);
    let host = authority.rsplit('@').next().unwrap_or_default();
    format!("{scheme}://{host}")
}

#[cfg(test)]
mod tests;

pub(super) fn replacement_lease(
    opts: &super::OpenOptions,
    timeout: std::time::Duration,
) -> cntryl_midge_core::common::MidgeResult<Arc<dyn cntryl_midge_durability::lease::PrimaryLease>> {
    let path = StartupStoragePath::resolve(opts)?;
    Ok(
        lease_selection::configured_lease(
            opts,
            &path.root,
            timeout.min(opts.storage_io_timeout()),
        )?
        .lease,
    )
}

pub(super) fn handoff_root(
    opts: &super::OpenOptions,
) -> cntryl_midge_core::common::MidgeResult<Arc<dyn cntryl_midge_core::io::Fs>> {
    Ok(StartupStoragePath::resolve(opts)?.root)
}
