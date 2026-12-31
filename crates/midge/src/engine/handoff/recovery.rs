use super::{
    remaining, Arc, Deserialize, Mailbox, MidgeError, MidgeResult, OpenOptions, OperationDeadline,
    Serialize,
};
use crate::runtime::RuntimeHandle;
use cntryl_midge_core::common::DeadlineScope;
use cntryl_midge_core::io::Fs;
use cntryl_midge_storage::cloud::CloudStorage;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(in crate::engine) struct RecoveryPoint {
    pub sequence: u64,
    pub families: String,
    pub(in crate::engine) authority: Authority,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(in crate::engine) struct Authority {
    pub metadata: String,
    pub tail: String,
}

pub(super) fn topology(opts: &OpenOptions) -> String {
    match opts.storage() {
        crate::Storage::Cloud { topology, .. } => {
            let mut digest = Sha256::new();
            for location in [topology.wal(), topology.sst(), topology.control()] {
                let provider = location.provider();
                let identity = match provider {
                    crate::CloudProviderConfig::AwsS3(config) => ("aws", config.region()),
                    crate::CloudProviderConfig::S3Compatible(config) => ("s3", config.region()),
                    crate::CloudProviderConfig::Gcs(_) => ("gcs", ""),
                    crate::CloudProviderConfig::AzureBlob(config) => ("azure", config.account()),
                    crate::CloudProviderConfig::OciObjectStorage(config) => {
                        ("oci", config.namespace())
                    }
                };
                digest.update(
                    serde_json::to_vec(&(
                        identity,
                        provider.endpoint(),
                        provider.bucket_or_container(),
                        location.prefix(),
                    ))
                    .expect("storage identity serializes"),
                );
            }
            hex::encode(digest.finalize())
        }
        crate::Storage::CloudSimulated { .. } => "simulated".into(),
        _ => "local".into(),
    }
}

pub(in crate::engine) fn families(runtime: &RuntimeHandle) -> String {
    let catalog: BTreeMap<_, _> = runtime
        .snapshot_cache
        .family_catalog()
        .iter()
        .map(|(&id, name)| (id, name.clone()))
        .collect();
    hex::encode(Sha256::digest(
        serde_json::to_vec(&catalog).expect("family catalog serializes"),
    ))
}

pub(super) fn capture(
    opts: &OpenOptions,
    mailbox: &Mailbox,
    runtime: &RuntimeHandle,
    sequence: u64,
    deadline: &OperationDeadline,
) -> MidgeResult<RecoveryPoint> {
    Ok(RecoveryPoint {
        sequence,
        families: families(runtime),
        authority: authority(opts, mailbox, deadline)?,
    })
}

pub(in crate::engine) struct CloudStores {
    pub(in crate::engine) wal: Arc<CloudStorage>,
    pub(in crate::engine) control: Arc<CloudStorage>,
    pub(in crate::engine) sst: Arc<CloudStorage>,
}

impl std::fmt::Debug for CloudStores {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CloudStores")
    }
}

impl CloudStores {
    pub(in crate::engine) fn provider(
        opts: &OpenOptions,
        topology: &cntryl_midge_storage::config::CloudStorageTopology,
    ) -> MidgeResult<Arc<Self>> {
        if let Some(stores) = &opts.handoff_cloud {
            return Ok(Arc::clone(stores));
        }
        let open = |location: &cntryl_midge_storage::config::CloudStorageLocation| {
            cntryl_midge_storage::providers::build_class_store_with_workers(
                location.provider(),
                location.prefix(),
                opts.storage_io_timeout(),
                OpenOptions::injected_object_store(opts),
                opts.provider_workers(),
            )
        };
        let wal = open(topology.wal())?;
        let control = if topology.control() == topology.wal() {
            Arc::clone(&wal)
        } else {
            open(topology.control())?
        };
        let sst = if topology.sst() == topology.wal() {
            Arc::clone(&wal)
        } else if topology.sst() == topology.control() {
            Arc::clone(&control)
        } else {
            open(topology.sst())?
        };
        Ok(Arc::new(Self { wal, control, sst }))
    }
}

pub(in crate::engine) fn verify_activation(
    opts: &OpenOptions,
    root: &Arc<dyn Fs>,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<()> {
    if let Some(point) = &opts.handoff_point {
        let deadline = scope.map_or_else(OperationDeadline::unbounded, DeadlineScope::deadline);
        let current = local_identity(root, &deadline).map_err(|error| match error {
            MidgeError::Timeout(_) => error,
            _ => MidgeError::RecoveryFailed(format!("unreadable assigned selection: {error}")),
        })?;
        if current != point.authority {
            return Err(MidgeError::RecoveryFailed(
                "metadata or WAL authority changed after handoff confirmation".into(),
            ));
        }
    }
    Ok(())
}

fn authority(
    opts: &OpenOptions,
    mailbox: &Mailbox,
    deadline: &OperationDeadline,
) -> MidgeResult<Authority> {
    remaining(deadline)?;
    match mailbox {
        Mailbox::Cloud(cloud) => cloud.current(deadline),
        Mailbox::Local(_) => local_identity(&crate::engine::startup::handoff_root(opts)?, deadline),
    }
}

pub(super) fn verify(
    opts: &OpenOptions,
    mailbox: &Mailbox,
    point: &RecoveryPoint,
    deadline: &OperationDeadline,
) -> MidgeResult<()> {
    if authority(opts, mailbox, deadline)? != point.authority {
        return Err(MidgeError::RecoveryFailed(
            "assigned lease does not cover recorded metadata and WAL identity".into(),
        ));
    }
    Ok(())
}

pub(super) fn stage(
    opts: &OpenOptions,
    mailbox: &Mailbox,
    deadline: &OperationDeadline,
) -> MidgeResult<()> {
    // Check the selected generation during preparation. The incumbent can
    // advance until the final freeze, so activation reopens the confirmed cut.
    authority(opts, mailbox, deadline).map(drop)
}

fn local_identity(root: &Arc<dyn Fs>, deadline: &OperationDeadline) -> MidgeResult<Authority> {
    let scope = DeadlineScope::new(*deadline);
    scope.check("local handoff selection")?;
    let fs = cntryl_midge_core::io::scope_fs(root.clone(), scope.clone());
    let selected = cntryl_midge_durability::selection::local::handoff_identity(fs.as_ref())?;
    scope.check("local handoff confirmation")?;
    Ok(Authority {
        metadata: hex::encode(selected),
        tail: String::new(),
    })
}
