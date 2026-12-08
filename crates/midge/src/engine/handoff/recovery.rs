use super::{
    remaining, Arc, Deserialize, Mailbox, MidgeError, MidgeResult, OpenOptions, OperationDeadline,
    Serialize,
};
use crate::runtime::{
    prepared_recovery::{PreparedRecovery, PreparedWal},
    RuntimeHandle,
};
use cntryl_midge_core::common::DeadlineScope;
use cntryl_midge_core::io::{Fs, FsError, FsPath};
use cntryl_midge_durability::lease::{CloudMetadataGenerationIdentity, CloudMetadataHead};
use cntryl_midge_durability::metadata::{files, format, local_authority::LocalMetadataAuthority};
use cntryl_midge_durability::wal::cloud_catalog;
use cntryl_midge_storage::cloud::CloudStorage;
use cntryl_midge_storage::inventory::ObjectInventory;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(in crate::engine) struct RecoveryPoint {
    pub sequence: u64,
    pub families: String,
    pub(super) authority: Authority,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Authority {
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
    pub(super) fn warm(opts: &mut OpenOptions, deadline: &OperationDeadline) -> MidgeResult<()> {
        if opts.handoff_cloud.is_none()
            && matches!(
                opts.storage(),
                crate::Storage::Cloud { .. } | crate::Storage::CloudSimulated { .. }
            )
        {
            let root = crate::engine::startup::handoff_root(opts)?;
            opts.handoff_cloud = Self::open(opts, &root, deadline)?;
        }
        Ok(())
    }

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
                opts.injected_object_store(),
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

    fn open(
        opts: &OpenOptions,
        root: &Arc<dyn Fs>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Option<Arc<Self>>> {
        remaining(deadline)?;
        if let Some(stores) = &opts.handoff_cloud {
            return Ok(Some(Arc::clone(stores)));
        }
        let timeout = opts.storage_io_timeout();
        match opts.storage() {
            crate::Storage::Cloud { topology, .. } => Ok(Some(Self::provider(opts, topology)?)),
            crate::Storage::CloudSimulated { .. } => {
                let store = cntryl_midge_storage::simulated::SimulatedCloud::locate(
                    root.as_ref(),
                    opts.injected_object_store(),
                    timeout,
                )?
                .open_existing()?
                .ok_or_else(|| {
                    MidgeError::RecoveryFailed("missing simulated cloud authority".into())
                })?;
                let cloud = Arc::new(CloudStorage::from_object_store(store, timeout));
                Ok(Some(Arc::new(Self {
                    wal: Arc::clone(&cloud),
                    sst: Arc::clone(&cloud),
                    control: cloud,
                })))
            }
            _ => Ok(None),
        }
    }
}

pub(in crate::engine) fn verify_activation(
    opts: &OpenOptions,
    root: &Arc<dyn Fs>,
    lease: Option<&dyn cntryl_midge_durability::lease::LeaderStore>,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<()> {
    if let Some(point) = &opts.handoff_point {
        let deadline = scope.map_or_else(OperationDeadline::unbounded, DeadlineScope::deadline);
        let lease = lease
            .ok_or_else(|| MidgeError::Fenced("assigned writer lacks a lease authority".into()))?;
        if authority_at(opts, root, lease, &deadline)? != point.authority {
            return Err(MidgeError::RecoveryFailed(
                "metadata or WAL authority changed after handoff confirmation".into(),
            ));
        }
    }
    Ok(())
}

pub(super) fn authority(
    opts: &OpenOptions,
    mailbox: &Mailbox,
    deadline: &OperationDeadline,
) -> MidgeResult<Authority> {
    let root = crate::engine::startup::handoff_root(opts)?;
    authority_at(opts, &root, mailbox.0.as_ref(), deadline)
}

fn authority_at(
    opts: &OpenOptions,
    root: &Arc<dyn Fs>,
    lease: &dyn cntryl_midge_durability::lease::LeaderStore,
    deadline: &OperationDeadline,
) -> MidgeResult<Authority> {
    let mut digest = Sha256::new();
    let Some(stores) = CloudStores::open(opts, root, deadline)? else {
        return local_identity(root, deadline);
    };
    let wal = cntryl_midge_storage::cloud::BlockingCloud::new(&stores.wal, deadline);
    let control = cntryl_midge_storage::cloud::BlockingCloud::new(&stores.control, deadline);
    let keys = [
        (&wal, cloud_catalog::OBJECT_KEY),
        (&wal, cloud_catalog::MIRROR_OBJECT_KEY),
        (&control, crate::runtime::ddl::REMOTE_DDL_REGISTRY_KEY),
    ];
    let probes = keys.map(|(io, key)| io.begin_head(key));
    let metadata = match lease.read_committed_metadata(remaining(deadline)?)? {
        CloudMetadataHead::Committed(generation) => {
            CloudMetadataGenerationIdentity::from_generation(&generation).descriptor_sha256
        }
        _ => {
            return Err(MidgeError::RecoveryFailed(
                "handoff lacks committed cloud metadata".into(),
            ))
        }
    };
    for ((_, key), probe) in keys.into_iter().zip(probes) {
        digest.update(key.as_bytes());
        if let Some(identity) = probe?()? {
            digest.update(
                serde_json::to_vec(&(identity.size, identity.etag, identity.generation))
                    .expect("object identity serializes"),
            );
        }
    }
    Ok(Authority {
        metadata,
        tail: hex::encode(digest.finalize()),
    })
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
    base: &RecoveryPoint,
    deadline: &OperationDeadline,
) -> MidgeResult<Option<PreparedRecovery>> {
    let root = crate::engine::startup::handoff_root(opts)?;
    let scope = DeadlineScope::new(*deadline);
    let Some(stores) = CloudStores::open(opts, &root, deadline)? else {
        format::validate_format_marker(root.as_ref(), std::path::Path::new("."))?;
        return stage_local(opts, &root, base, &scope);
    };
    let selected = || -> MidgeResult<_> {
        match mailbox.0.read_committed_metadata(remaining(deadline)?)? {
            CloudMetadataHead::Committed(generation) => Ok(generation),
            _ => Err(MidgeError::RecoveryFailed(
                "missing preparation metadata".into(),
            )),
        }
    };
    let mut generation = selected()?;
    for _ in 0..2 {
        match stage_cloud_generation(opts, &stores, &generation, &scope) {
            Ok(result) => return Ok(result),
            Err(error) => {
                let current = selected()?;
                if current == generation {
                    return Err(error);
                }
                generation = current;
            }
        }
    }
    // Repeated metadata turnover is safe. Activation uses strict recovery.
    Ok(None)
}

fn stage_cloud_generation(
    opts: &OpenOptions,
    stores: &CloudStores,
    generation: &cntryl_midge_durability::lease::CloudMetadataGeneration,
    scope: &DeadlineScope,
) -> MidgeResult<Option<PreparedRecovery>> {
    let deadline = &scope.deadline();
    let size = generation
        .objects
        .iter()
        .try_fold(0_u64, |total, object| total.checked_add(object.len));
    if size.is_none_or(|total| total > (opts.memory_budget_bytes() / 8) as u64) {
        return Ok(None);
    }
    let mut versions = BTreeMap::new();
    let bodies = crate::runtime::hybrid_persistence::metadata_snapshot::read_selected_bodies(
        &stores.control,
        generation,
        deadline,
        None,
        Some(&mut versions),
    )?;
    let manifest = crate::runtime::hybrid_persistence::decode_generation_manifest(
        generation, &bodies, deadline,
    )?;
    stage_sst_inventory(stores, &manifest, scope)?;
    let wal = stage_cloud_wal(opts, stores, deadline)?;
    Ok(Some(PreparedRecovery::Cloud {
        generation: generation.clone(),
        bodies,
        versions,
        #[cfg(feature = "internal-testing")]
        metadata_reused: false.into(),
        wal,
    }))
}

// Inventory pages let a replacement detect missing files before drain without
// issuing a request per SST. Strict activation rechecks authoritative sizes.
fn stage_sst_inventory(
    stores: &CloudStores,
    manifest: &cntryl_midge_durability::metadata::Manifest,
    scope: &DeadlineScope,
) -> MidgeResult<()> {
    use cntryl_midge_storage::cloud::{CloudListPageRequest, MAX_LIST_PAGE_KEYS};
    let mut missing: std::collections::BTreeSet<_> = manifest
        .files
        .iter()
        .map(|f| cntryl_midge_core::cloud_layout::object_key(&f.name))
        .collect();
    let mut continuation = None;
    for _ in 0..=missing.len().div_ceil(MAX_LIST_PAGE_KEYS) {
        if missing.is_empty() {
            break;
        }
        let request = CloudListPageRequest {
            continuation,
            max_keys: MAX_LIST_PAGE_KEYS,
        };
        let Some(page) = stores.sst.keys_page(
            cntryl_midge_core::cloud_layout::CloudObjectLayout::SST_PREFIX,
            request,
            Some(scope),
        )?
        else {
            break;
        };
        for key in page.keys {
            missing.remove(&key);
        }
        continuation = page.continuation;
        if continuation.is_none() && !missing.is_empty() {
            return Err(MidgeError::Busy(
                "SST inventory changed during preparation".into(),
            ));
        }
    }
    Ok(())
}

fn metadata_paths(root: &dyn Fs) -> MidgeResult<Vec<String>> {
    Ok(if format::is_format_10(root)? {
        LocalMetadataAuthority::selected_relative_paths_from(root)?
    } else {
        [
            files::MANIFEST,
            files::MANIFEST_SNAPSHOT,
            files::JOURNAL,
            files::INTENT_LOG,
        ]
        .into_iter()
        .map(str::to_owned)
        .collect()
    })
}

fn stage_local(
    opts: &OpenOptions,
    root: &Arc<dyn Fs>,
    base: &RecoveryPoint,
    scope: &DeadlineScope,
) -> MidgeResult<Option<PreparedRecovery>> {
    use cntryl_midge_durability::metadata::{
        intent_persistence::IntentPersistence, ManifestPersistence,
    };
    let private: Arc<dyn Fs> = Arc::new(cntryl_midge_core::io::MockFs::new());
    let mut budget = opts.memory_budget_bytes() / 8;
    let mut paths = metadata_paths(root.as_ref())?;
    paths.extend([files::FORMAT.into(), "wal/LEDGER".into()]);
    for path in paths {
        scope.check("local handoff capture")?;
        let name = FsPath::new(&path);
        let file = match root.open_read(&name) {
            Ok(file) => file,
            Err(FsError::NotFound(_)) => continue,
            Err(error) => return Err(error.into_midge()),
        };
        let len = file.len().map_err(FsError::into_midge)?;
        let Some(left) = budget.checked_sub(usize::try_from(len).unwrap_or(usize::MAX)) else {
            return Ok(None);
        };
        budget = left;
        let body = file.read_at(0, len).map_err(FsError::into_midge)?;
        store_private(&private, &path, &body)?;
    }
    // The mutable journal can advance between two reads. Only the exact
    // image hashed under the incumbent's capture barrier is reusable.
    if local_identity(&private, &scope.deadline())?.metadata != base.authority.metadata {
        return Ok(None);
    }
    let manifest = ManifestPersistence::load_with_fs_and_policy_within(
        &private,
        crate::RecoveryPolicy::Strict,
        scope,
    )?;
    if !local_inventory_matches(root, &private, &manifest, scope)? {
        return Ok(None);
    }
    let intents =
        IntentPersistence::load_with_fs_and_policy_typed(&private, crate::RecoveryPolicy::Strict)?;
    Ok(Some(PreparedRecovery::Local {
        identity: base.authority.metadata.clone(),
        manifest,
        intents,
    }))
}

fn local_inventory_matches(
    root: &Arc<dyn Fs>,
    capture: &Arc<dyn Fs>,
    manifest: &cntryl_midge_durability::metadata::Manifest,
    scope: &DeadlineScope,
) -> MidgeResult<bool> {
    for file in &manifest.files {
        scope.check("shared handoff SST inventory")?;
        let key = FsPath::new(cntryl_midge_core::cloud_layout::object_key(&file.name));
        match root.metadata(&key) {
            Ok(metadata) if metadata.len == file.size_bytes => {}
            Ok(_) | Err(FsError::NotFound(_)) => return Ok(false),
            Err(error) => return Err(error.into_midge()),
        }
    }
    if let Some((ledger, _)) =
        cntryl_midge_durability::wal::ledger_store::LedgerStore::load(capture.as_ref())?
    {
        for segment in ledger.sealed() {
            scope.check("shared handoff sealed WAL inventory")?;
            let name = cntryl_midge_durability::wal::segment_key(segment);
            if !root.exists(&name).map_err(FsError::into_midge)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn store_private(fs: &Arc<dyn Fs>, path: &str, body: &[u8]) -> MidgeResult<()> {
    if let Some((parent, _)) = path.rsplit_once('/') {
        fs.create_dir_all(&FsPath::new(parent))
            .map_err(FsError::into_midge)?;
    }
    cntryl_midge_core::io::staging::stage_bytes(
        fs,
        &FsPath::new(format!("{path}.tmp")),
        &FsPath::new(path),
        body,
        MidgeError::RecoveryFailed,
    )
}

fn stage_cloud_wal(
    opts: &OpenOptions,
    stores: &CloudStores,
    deadline: &OperationDeadline,
) -> MidgeResult<PreparedWal> {
    let files: Arc<dyn Fs> = Arc::new(cntryl_midge_core::io::MockFs::new());
    let mut entries = BTreeMap::new();
    let io = cntryl_midge_storage::cloud::BlockingCloud::new(&stores.wal, deadline);
    let capacity = opts.memory_budget_bytes() / 16;
    // Explicit recovery sizes and charges WAL reads under the final fence.
    // Only the legacy handoff path keeps a private WAL prefetch.
    let before = if opts.has_explicit_cloud_wal_recovery_memory() {
        None
    } else {
        io.range_identity(cloud_catalog::OBJECT_KEY)?
    };
    if let Some(version) = before.filter(|version| version.size <= capacity as u64) {
        // The catalog may advance during this read. Private WAL staging is optional;
        // the successor always plans from the final fenced catalog.
        let catalog = match io.get_identity_range(cloud_catalog::OBJECT_KEY, version.clone()) {
            Ok(body) => body,
            Err(error) => {
                if io.range_identity(cloud_catalog::OBJECT_KEY)? == Some(version) {
                    return Err(error);
                }
                None
            }
        };
        if let Some(body) = catalog {
            let catalog = cloud_catalog::WalPublicationCatalog::decode(&body)
                .map_err(|e| MidgeError::RecoveryFailed(e.to_string()))?;
            let mut remaining_bytes = capacity;
            for entry in catalog.entries() {
                let Some(left) = remaining_bytes
                    .checked_sub(usize::try_from(entry.size_bytes()).unwrap_or(usize::MAX))
                else {
                    break;
                };
                let key = entry.object_key();
                let Some(version) = io.range_identity(&key)? else {
                    continue;
                };
                if version.size != entry.size_bytes() {
                    return Err(MidgeError::Corruption(
                        "published WAL length changed".into(),
                    ));
                }
                let Some(bytes) = io.get_identity_range(&key, version.clone())? else {
                    continue;
                };
                entry
                    .validate_bytes(&bytes)
                    .map_err(MidgeError::Corruption)?;
                store_private(&files, &key, &bytes)?;
                entries.insert(key, (entry.clone(), version));
                remaining_bytes = left;
            }
        }
    }
    Ok(PreparedWal {
        files,
        entries,
        #[cfg(feature = "internal-testing")]
        reused: false.into(),
    })
}

fn local_identity(root: &Arc<dyn Fs>, deadline: &OperationDeadline) -> MidgeResult<Authority> {
    let mut paths = metadata_paths(root.as_ref())?;
    paths.push(files::FORMAT.into());
    Ok(Authority {
        metadata: digest_files(root, deadline, paths)?,
        tail: digest_files(root, deadline, vec!["wal/LEDGER".into()])?,
    })
}

fn digest_files(
    root: &Arc<dyn Fs>,
    deadline: &OperationDeadline,
    paths: Vec<String>,
) -> MidgeResult<String> {
    let mut digest = Sha256::new();
    for path in paths {
        digest.update((path.len() as u64).to_le_bytes());
        digest.update(path.as_bytes());
        let file = match root.open_read(&FsPath::new(path)) {
            Ok(file) => file,
            Err(FsError::NotFound(_)) => {
                digest.update([0]);
                continue;
            }
            Err(error) => return Err(error.into_midge()),
        };
        let len = file.len().map_err(FsError::into_midge)?;
        digest.update([1]);
        digest.update(len.to_le_bytes());
        let mut offset = 0;
        while offset < len {
            remaining(deadline)?;
            let chunk = file
                .read_at(offset, (len - offset).min(65536))
                .map_err(FsError::into_midge)?;
            if chunk.is_empty() {
                return Err(MidgeError::RecoveryFailed(
                    "handoff metadata shortened".into(),
                ));
            }
            offset += chunk.len() as u64;
            digest.update(chunk);
        }
    }
    Ok(hex::encode(digest.finalize()))
}
