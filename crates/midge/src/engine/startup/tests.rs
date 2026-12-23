use super::*;
use cntryl_midge_core::common::MidgeError;
use cntryl_midge_core::io::FsError;
use std::time::Duration;

#[test]
fn should_log_only_the_endpoint_origin_when_it_carries_credentials() {
    // Arrange
    let endpoint = "https://user:MADEUP@acct.example:8443/box?sig=MADEUP#MADEUP";

    // Act
    let logged = super::redact_endpoint_metadata(endpoint);

    // Assert
    assert_eq!(logged, "https://acct.example:8443");
}

#[test]
fn should_use_the_configured_maintenance_pool_on_format_10_reopen() -> MidgeResult<()> {
    use crate::MemoryBudget;
    use cntryl_midge_storage::cloud::MockCloudBackend;

    // Arrange: select a valid immutable closure above the old 4 MiB limit.
    const MIB: usize = 1024 * 1024;
    let root = tempfile::tempdir()?;
    let backend = Arc::new(MockCloudBackend::new());
    let options = |cache, mib| {
        OpenOptions::cloud_simulated(root.path().join(cache), "shared", "")
            .object_store_for_testing(backend.clone())
            .memory_budget(MemoryBudget::Bytes(mib * MIB))
            .build()
    };
    let timeout = Duration::from_secs(30);
    let seed = options("seed", 2_048)?;
    crate::Engine::open(seed.clone())?.shutdown(timeout)?;
    crate::Engine::upgrade_format_9(&seed, timeout)?;
    publish_large_format_10_fixture(&seed, backend.clone(), 4 * MIB + 1, timeout)?;
    let count_closure_uploads = || {
        backend
            .get_uploads()
            .iter()
            .filter(|(_, size)| *size > (4 * MIB) as u64)
            .count()
    };
    let selected_uploads = count_closure_uploads();
    assert!(selected_uploads > 0);

    // Act: reopen with the configured maintenance budget.
    let mut writer = crate::Engine::open(options("large", 2_048)?)?;

    // Assert: an unchanged mirror still requires the pool.
    assert_eq!(count_closure_uploads(), selected_uploads);
    let family = writer.create_column_family("after_large_closure")?;
    writer.shutdown(timeout)?;
    let error = crate::Engine::open(options("small", 256)?)
        .err()
        .expect("the small maintenance pool cannot capture this closure");
    assert!(
        error.to_string().contains("owned metadata capture"),
        "{error}"
    );

    let mut recovered = crate::Engine::open(options("fresh", 2_048)?)?;
    assert_eq!(
        recovered
            .get_column_family("after_large_closure")
            .expect("family published by the large-profile writer")
            .id(),
        family.id()
    );
    recovered.shutdown(timeout)
}

fn publish_large_format_10_fixture(
    options: &OpenOptions,
    backend: Arc<dyn cntryl_midge_storage::cloud::CloudBackend>,
    intent_bytes: usize,
    timeout: Duration,
) -> MidgeResult<()> {
    use crate::runtime::hybrid_persistence::{
        mirror_control_metadata_within, CloudMetadataMirrorAuthority, CloudMetadataMirrorContext,
    };
    use cntryl_midge_core::common::{resource_budget::ResourceBudget, OperationDeadline};
    use cntryl_midge_durability::metadata::local_authority::LocalMetadataAuthority;
    use cntryl_midge_durability::metadata::{codec, files, Manifest};
    use cntryl_midge_storage::cloud::CloudStorage;

    let path = StartupStoragePath::resolve(options)?;
    let lease = StartupLease::acquire(options, &path, 0)?;
    let fixture = tempfile::tempdir()?;
    let fs = cntryl_midge_core::io::real::test_root(fixture.path());
    let manifest = codec::encode(codec::MANIFEST, &Manifest::default())?;
    // Whitespace grows the valid JSON body while leaving intent authority empty.
    let mut intents = vec![b' '; intent_bytes];
    intents[..2].copy_from_slice(b"[]");
    LocalMetadataAuthority::initialize(Arc::clone(&fs), "large-closure", &manifest, &intents)?;
    std::fs::write(
        fixture.path().join(files::FORMAT),
        b"midge-format-version=10\n",
    )?;
    let lock = crate::runtime::MetadataPublicationLock::default();
    lock.configure_capture_memory(ResourceBudget::new(options.compaction_memory_pool_size()));
    let cloud = CloudStorage::new(backend, String::new());
    let deadline = OperationDeadline::from_budget(timeout);
    mirror_control_metadata_within(
        CloudMetadataMirrorContext {
            cloud: &cloud,
            fs: fs.as_ref(),
            publication_lock: &lock,
            lock_wait_budget: timeout,
            deadline: &deadline,
            authority: CloudMetadataMirrorAuthority {
                store: lease.leader_store.as_deref().expect("cloud leader store"),
                holder_id: &lease.lease.holder_id(),
                writer_epoch: lease.writer_epoch,
            },
        },
        |_| lease.ensure_healthy("publishing the large FORMAT 10 fixture"),
    )
}

#[test]
fn should_make_new_database_root_chain_durable_before_startup_writes() -> MidgeResult<()> {
    // Arrange
    let temp = tempfile::tempdir()?;
    let parent = std::fs::canonicalize(temp.path())?;
    let db_path = parent.join("nested/database");
    let opts = OpenOptions::local(&db_path).build()?;
    drop(cntryl_midge_core::io::durable_dir::take_synced_dirs());

    // Act
    StartupStoragePath::resolve(&opts)?;

    // Assert: the parent entry for each newly created directory is synced
    // before startup proceeds to lease, WAL, metadata, or SST writes.
    assert!(db_path.is_dir());
    assert_eq!(
        cntryl_midge_core::io::durable_dir::take_synced_dirs(),
        [parent.clone(), parent.join("nested"), parent.join("nested")]
    );
    Ok(())
}

struct StartupWatchdogLease {
    validity: std::sync::Arc<cntryl_midge_durability::lease::LeaseValidity>,
    renewals: std::sync::atomic::AtomicUsize,
}

struct AcquisitionFailureLease {
    error: fn() -> cntryl_midge_durability::lease::LeaseError,
}

impl cntryl_midge_durability::lease::PrimaryLease for AcquisitionFailureLease {
    fn try_acquire(
        self: std::sync::Arc<Self>,
    ) -> Result<
        cntryl_midge_durability::lease::LeaseGuard,
        cntryl_midge_durability::lease::LeaseError,
    > {
        Err((self.error)())
    }

    fn renew(&self) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
        unreachable!("an unacquired lease must never renew")
    }

    fn release(&self) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
        Ok(())
    }

    fn ttl(&self) -> std::time::Duration {
        std::time::Duration::from_secs(1)
    }

    fn holder_id(&self) -> String {
        "acquisition-failure".to_string()
    }

    fn epoch(&self) -> u64 {
        0
    }
}

impl cntryl_midge_durability::lease::PrimaryLease for StartupWatchdogLease {
    fn try_acquire(
        self: std::sync::Arc<Self>,
    ) -> Result<
        cntryl_midge_durability::lease::LeaseGuard,
        cntryl_midge_durability::lease::LeaseError,
    > {
        self.validity.activate(
            1,
            std::time::Instant::now() + std::time::Duration::from_secs(2),
        )?;
        Ok(cntryl_midge_durability::lease::LeaseGuard::token())
    }

    fn renew(&self) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
        self.validity.advance(
            1,
            std::time::Instant::now() + std::time::Duration::from_secs(2),
        )?;
        self.renewals
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    fn release(&self) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
        self.validity.deactivate(1);
        Ok(())
    }

    fn ttl(&self) -> std::time::Duration {
        std::time::Duration::from_secs(2)
    }

    fn holder_id(&self) -> String {
        "startup-watchdog".to_string()
    }

    fn epoch(&self) -> u64 {
        1
    }
}

#[derive(Clone)]
struct CapturedLogs(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

struct CapturedLogWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
    type Writer = CapturedLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        CapturedLogWriter(std::sync::Arc::clone(&self.0))
    }
}

impl std::io::Write for CapturedLogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn should_not_log_cloud_credentials_when_tracing_engine_startup() {
    // Arrange
    let secrets = [
        "s3-access-do-not-log",
        "s3-secret-do-not-log",
        "azure-secret-do-not-log",
        "gcs-access-do-not-log",
        "gcs-secret-do-not-log",
        "gcs-bearer-do-not-log",
    ];
    let providers = [
        cntryl_midge_storage::config::CloudProviderConfig::s3_compatible(
            "bucket",
            "region",
            "https://s3.example",
            secrets[0],
            secrets[1],
        ),
        cntryl_midge_storage::config::CloudProviderConfig::azure_blob_connection_string(
            "container",
            "DefaultEndpointsProtocol=https;AccountName=account;AccountKey=azure-secret-do-not-log",
        ),
        cntryl_midge_storage::config::CloudProviderConfig::gcs_hmac(
            "bucket", secrets[3], secrets[4],
        ),
        cntryl_midge_storage::config::CloudProviderConfig::gcs_bearer_token("bucket", secrets[5]),
    ];
    let captured = CapturedLogs(std::sync::Arc::new(std::sync::Mutex::new(Vec::new())));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(captured.clone())
        .finish();

    // Act
    cntryl_midge_core::telemetry::capture::with_subscriber(subscriber, || {
        for provider in providers {
            let topology = cntryl_midge_storage::config::CloudStorageTopology::new(
                cntryl_midge_storage::config::CloudStorageLocation::new(provider, "prefix"),
            )
            .with_sst(cntryl_midge_storage::config::CloudStorageLocation::new(
                cntryl_midge_storage::config::CloudProviderConfig::aws_s3(
                    "redaction-sst-bucket",
                    "us-east-1",
                ),
                "prefix",
            ))
            .with_control(cntryl_midge_storage::config::CloudStorageLocation::new(
                cntryl_midge_storage::config::CloudProviderConfig::aws_s3(
                    "redaction-control-bucket",
                    "us-east-1",
                ),
                "prefix",
            ));
            let opts = OpenOptions::cloud_multi("/tmp/midge-redaction", topology)
                .build()
                .expect("build redaction options");
            EngineStartup::trace_open(&opts);
        }
    });
    let logs = String::from_utf8(
        captured
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone(),
    )
    .expect("startup tracing should be UTF-8");

    // Assert
    for secret in secrets {
        assert!(
            !logs.contains(secret),
            "startup tracing leaked a configured credential"
        );
    }
    assert!(logs.contains("https://s3.example"));
    assert!(logs.contains("[REDACTED]"));
}

#[test]
fn should_apply_open_options_block_cache_policy_to_runtime_config() -> MidgeResult<()> {
    // Arrange
    let opts = OpenOptions::in_memory()
        .block_cache_policy(crate::engine::BlockCachePolicy::ClockPro)
        .build()?;
    let storage_path = StartupStoragePath::resolve(&opts)?;
    let startup_lease = StartupLease::acquire(&opts, &storage_path, 0)?;

    // Act
    let materialized =
        RuntimeStorageMaterialization::materialize(&opts, &storage_path, &startup_lease)?;

    // Assert
    assert_eq!(
        materialized.runtime_config.block_cache_policy,
        cntryl_midge_table::sst::cache::CachePolicyType::ClockPro
    );
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_apply_open_options_retry_policy_to_local_runtime_config() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let opts = OpenOptions::local(directory.path())
        .fast_cloud_retries_for_testing()
        .build()?;
    let storage_path = StartupStoragePath::resolve(&opts)?;
    let startup_lease = StartupLease::acquire(&opts, &storage_path, 0)?;

    // Act
    let materialized =
        RuntimeStorageMaterialization::materialize(&opts, &storage_path, &startup_lease)?;

    // Assert
    assert_eq!(
        materialized.runtime_config.retry_policy,
        opts.retry_policy()
    );
    Ok(())
}

#[test]
fn should_run_heartbeat_before_cloud_recovery_can_block_startup() -> MidgeResult<()> {
    // Arrange
    let lease = std::sync::Arc::new(StartupWatchdogLease {
        validity: std::sync::Arc::new(cntryl_midge_durability::lease::LeaseValidity::new()),
        renewals: std::sync::atomic::AtomicUsize::new(0),
    });
    let lease_object: std::sync::Arc<dyn cntryl_midge_durability::lease::PrimaryLease> =
        lease.clone();

    // Act
    let startup_lease =
        StartupLease::acquire_for_test(lease_object, Some(std::sync::Arc::clone(&lease.validity)))?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while lease.renewals.load(std::sync::atomic::Ordering::Acquire) == 0
        && std::time::Instant::now() < deadline
    {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }

    // Assert
    assert!(startup_lease.lease_heartbeat.is_some());
    assert!(lease.renewals.load(std::sync::atomic::Ordering::Acquire) > 0);
    startup_lease.ensure_healthy("while recovery is blocked")?;
    Ok(())
}

#[test]
fn should_return_lease_held_given_active_writer_when_acquiring_startup_lease() {
    // Arrange
    let lease: std::sync::Arc<dyn cntryl_midge_durability::lease::PrimaryLease> =
        std::sync::Arc::new(AcquisitionFailureLease {
            error: || {
                cntryl_midge_durability::lease::LeaseError::AcquisitionFailed(
                    "active writer".to_string(),
                )
            },
        });

    // Act
    let result = StartupLease::acquire_for_test(lease, None);

    // Assert
    assert!(
        matches!(result, Err(MidgeError::LeaseHeld(message)) if message.contains("active writer"))
    );
}

#[test]
fn should_return_lease_unavailable_given_backend_failure_when_acquiring_startup_lease() {
    // Arrange
    let lease: std::sync::Arc<dyn cntryl_midge_durability::lease::PrimaryLease> =
        std::sync::Arc::new(AcquisitionFailureLease {
            error: || {
                cntryl_midge_durability::lease::LeaseError::IoError(
                    "backend unavailable".to_string(),
                )
            },
        });

    // Act
    let result = StartupLease::acquire_for_test(lease, None);

    // Assert
    assert!(
        matches!(result, Err(MidgeError::LeaseUnavailable(message)) if message.contains("backend unavailable"))
    );
}

#[test]
fn should_return_fenced_given_lease_loss_after_startup_acquisition() -> MidgeResult<()> {
    // Arrange
    let lease = std::sync::Arc::new(StartupWatchdogLease {
        validity: std::sync::Arc::new(cntryl_midge_durability::lease::LeaseValidity::new()),
        renewals: std::sync::atomic::AtomicUsize::new(0),
    });
    let lease_object: std::sync::Arc<dyn cntryl_midge_durability::lease::PrimaryLease> =
        lease.clone();
    let startup_lease =
        StartupLease::acquire_for_test(lease_object, Some(std::sync::Arc::clone(&lease.validity)))?;

    // Act
    startup_lease
        .lease_healthy
        .store(false, std::sync::atomic::Ordering::Release);
    let result = startup_lease.ensure_healthy("after acquisition");

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))));
    Ok(())
}

fn leader_record_epoch(db_path: &std::path::Path) -> u64 {
    let record =
        std::fs::read_to_string(db_path.join(".midge_leader")).expect("read leader record");
    record
        .lines()
        .find_map(|line| line.strip_prefix("epoch: "))
        .expect("leader record epoch")
        .parse()
        .expect("parse leader record epoch")
}

fn remove_if_present(path: &std::path::Path) {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("remove {}: {error}", path.display()),
    }
}

#[test]
fn should_grant_epoch_above_wal_writer_epoch_when_leader_record_is_deleted() -> MidgeResult<()> {
    // Arrange
    let dir = tempfile::tempdir().expect("database directory");
    let options = crate::OpenOptions::local(dir.path()).build()?;
    let mut engine = crate::Engine::open(options.clone())?;
    engine.shutdown(std::time::Duration::from_secs(10))?;
    drop(engine);
    let wal_epoch = 7;
    {
        let fs: std::sync::Arc<dyn cntryl_midge_core::io::Fs> = std::sync::Arc::new(
            cntryl_midge_core::io::RealFs::new(dir.path().join("wal"))
                .map_err(FsError::into_midge)?,
        );
        // A writer under lease epoch 7 opened the newest segment the ledger
        // names; segment headers carry the epoch (#843).
        let mut history = crate::runtime::wal_history::WalHistory::open(fs, 1, wal_epoch)?;
        history.start_epoch(wal_epoch, 1)?;
    }
    remove_if_present(&dir.path().join(".midge_leader"));

    // Act
    let mut reopened = crate::Engine::open(options)?;

    // Assert
    let granted_epoch = leader_record_epoch(dir.path());
    assert!(
        granted_epoch > wal_epoch,
        "granted epoch {granted_epoch} must exceed WAL writer epoch {wal_epoch}"
    );
    reopened.shutdown(std::time::Duration::from_secs(10))?;
    Ok(())
}

#[test]
fn should_fail_closed_when_shared_lease_authority_is_deleted() -> MidgeResult<()> {
    for policy in [
        crate::RecoveryPolicy::Strict,
        crate::RecoveryPolicy::Salvage,
    ] {
        // Arrange: catalog and local durable metadata survive, but the sole
        // committed metadata pointer in the shared lease is gone.
        let dir = tempfile::tempdir().expect("database directory");
        let options = crate::OpenOptions::cloud_simulated(dir.path(), "bucket", "epoch-floor")
            .background_compaction(false)
            .recovery_policy(policy)
            .build()?;
        let mut engine = crate::Engine::open(options.clone())?;
        engine.shutdown(std::time::Duration::from_secs(10))?;
        drop(engine);
        let retained_paths = [
            "cloud_store/wal/publication-catalog.v1.json",
            "cloud_store/wal/publication-catalog.v1.mirror.json",
            cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT,
            cntryl_midge_durability::metadata::files::FORMAT,
        ];
        let retained: Vec<_> = retained_paths
            .iter()
            .map(|path| {
                (
                    dir.path().join(path),
                    std::fs::read(dir.path().join(path)).unwrap(),
                )
            })
            .collect();
        let lease_path = dir.path().join("cloud_store/midge_primary_lease.json");
        assert!(lease_path.is_file());
        std::fs::remove_file(&lease_path)?;

        // Act
        let result = crate::Engine::open(options);

        // Assert: neither recovery policy reconstructs the missing pointer.
        assert!(
            result.is_err(),
            "missing shared authority admitted under {policy:?}"
        );
        assert!(!lease_path.exists());
        for (path, bytes) in retained {
            assert_eq!(std::fs::read(&path)?, bytes, "changed {}", path.display());
        }
    }
    Ok(())
}

struct ProviderMetadataBootstrapFixture {
    local_cache: tempfile::TempDir,
    cloud: std::sync::Arc<cntryl_midge_storage::cloud::CloudStorage>,
    sst_cloud: std::sync::Arc<cntryl_midge_storage::cloud::CloudStorage>,
    hybrid: std::sync::Arc<cntryl_midge_storage::HybridStorage>,
    _events: crossbeam::channel::Receiver<cntryl_midge_storage::StorageEvent>,
    lease: std::sync::Arc<cntryl_midge_durability::lease::CloudStorageLease>,
    lease_guard: cntryl_midge_durability::lease::LeaseGuard,
    leader_store: std::sync::Arc<dyn cntryl_midge_durability::lease::LeaderStore>,
    wal_catalog: cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog,
}

impl ProviderMetadataBootstrapFixture {
    fn new(
        backend: std::sync::Arc<dyn cntryl_midge_storage::cloud::CloudBackend>,
    ) -> MidgeResult<Self> {
        Self::new_with_sst_backend(std::sync::Arc::clone(&backend), backend)
    }

    fn new_with_sst_backend(
        backend: std::sync::Arc<dyn cntryl_midge_storage::cloud::CloudBackend>,
        sst_backend: std::sync::Arc<dyn cntryl_midge_storage::cloud::CloudBackend>,
    ) -> MidgeResult<Self> {
        use cntryl_midge_durability::lease::PrimaryLease as _;

        let local_cache = tempfile::tempdir()?;
        let cloud = std::sync::Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
            backend,
            String::new(),
        ));
        let sst_cloud = std::sync::Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
            sst_backend,
            String::new(),
        ));
        let lease = std::sync::Arc::new(
            cntryl_midge_durability::lease::CloudStorageLease::new_provider_backed(
                cntryl_midge_durability::lease::CloudLeaseConfig {
                    bucket: "test".into(),
                    prefix: String::new(),
                },
                local_cache.path().to_path_buf(),
                std::sync::Arc::clone(&cloud),
            ),
        );
        let lease_guard = std::sync::Arc::clone(&lease).try_acquire()?;
        let leader_store = lease
            .get_leader_store()
            .expect("provider-backed lease has a leader store");
        let wal_backend: std::sync::Arc<dyn cntryl_midge_storage::StorageBackend> = cloud.clone();
        let sst_backend: std::sync::Arc<dyn cntryl_midge_storage::StorageBackend> =
            sst_cloud.clone();
        let control_backend: std::sync::Arc<dyn cntryl_midge_storage::StorageBackend> =
            cloud.clone();
        let (event_tx, events) = crossbeam::channel::unbounded();
        let hybrid = std::sync::Arc::new(
            cntryl_midge_storage::HybridStorage::new_with_class_stores_and_event_sender(
                wal_backend,
                sst_backend,
                control_backend,
                event_tx,
                std::time::Duration::from_secs(5),
            ),
        );
        let authority = crate::runtime::ddl::DdlLeaseAuthority {
            store: std::sync::Arc::clone(&leader_store),
            holder_id: lease.holder_id(),
            writer_epoch: lease.epoch(),
        };
        crate::runtime::ddl::fence_remote_registry_on_startup(
            &hybrid,
            &authority,
            &cntryl_midge_core::common::OperationDeadline::from_budget(
                std::time::Duration::from_secs(5),
            ),
        )?;
        let fenced_catalog = crate::runtime::hybrid_persistence::CloudPersistence::new(
            std::sync::Arc::clone(&hybrid),
        )
        .fence_cloud_wal_catalog(lease.epoch())?;
        let wal_catalog = (*fenced_catalog).clone();

        Ok(Self {
            local_cache,
            cloud,
            sst_cloud,
            hybrid,
            _events: events,
            lease,
            lease_guard,
            leader_store,
            wal_catalog,
        })
    }

    fn bootstrap(&self) -> MidgeResult<()> {
        self.bootstrap_with_catalog(&self.wal_catalog)
    }

    fn bootstrap_with_catalog(
        &self,
        wal_catalog: &cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog,
    ) -> MidgeResult<()> {
        use cntryl_midge_durability::lease::PrimaryLease as _;

        let authority = crate::runtime::ddl::DdlLeaseAuthority {
            store: std::sync::Arc::clone(&self.leader_store),
            holder_id: self.lease.holder_id(),
            writer_epoch: self.lease.epoch(),
        };
        RuntimeStorageMaterialization::bootstrap_provider_metadata_if_uncommitted(
            &self.cloud,
            &self.sst_cloud,
            &self.hybrid,
            &authority,
            wal_catalog,
            self.local_cache.path(),
            std::time::Duration::from_secs(5),
        )
    }

    fn acquire_successor(&mut self) -> MidgeResult<()> {
        use cntryl_midge_durability::lease::PrimaryLease as _;

        self.lease.release()?;
        let successor = std::sync::Arc::new(
            cntryl_midge_durability::lease::CloudStorageLease::new_provider_backed(
                cntryl_midge_durability::lease::CloudLeaseConfig {
                    bucket: "test".into(),
                    prefix: String::new(),
                },
                self.local_cache.path().to_path_buf(),
                std::sync::Arc::clone(&self.cloud),
            ),
        );
        let successor_guard = std::sync::Arc::clone(&successor).try_acquire()?;
        let successor_store = successor
            .get_leader_store()
            .expect("successor provider lease has a leader store");
        let authority = crate::runtime::ddl::DdlLeaseAuthority {
            store: std::sync::Arc::clone(&successor_store),
            holder_id: successor.holder_id(),
            writer_epoch: successor.epoch(),
        };
        crate::runtime::ddl::fence_remote_registry_on_startup(
            &self.hybrid,
            &authority,
            &cntryl_midge_core::common::OperationDeadline::from_budget(
                std::time::Duration::from_secs(5),
            ),
        )?;
        let fenced_catalog = crate::runtime::hybrid_persistence::CloudPersistence::new(
            std::sync::Arc::clone(&self.hybrid),
        )
        .fence_cloud_wal_catalog(successor.epoch())?;
        self.wal_catalog = (*fenced_catalog).clone();
        self.leader_store = successor_store;
        drop(std::mem::replace(&mut self.lease_guard, successor_guard));
        self.lease = successor;
        Ok(())
    }

    fn committed_generation(&self) -> cntryl_midge_durability::lease::CloudMetadataGeneration {
        match self
            .leader_store
            .read_committed_metadata(std::time::Duration::from_secs(5))
            .expect("read cloud metadata authority")
        {
            cntryl_midge_durability::lease::CloudMetadataHead::Committed(generation) => generation,
            other => panic!("expected committed cloud metadata, got {other:?}"),
        }
    }

    fn assert_uncommitted(&self) {
        assert!(matches!(
            self.leader_store
                .read_committed_metadata(std::time::Duration::from_secs(5))
                .expect("read cloud metadata authority"),
            cntryl_midge_durability::lease::CloudMetadataHead::Uncommitted
        ));
    }
}

struct FailGenerationPutBackend {
    inner: std::sync::Arc<cntryl_midge_storage::cloud::MockCloudBackend>,
    fail_generation_puts: std::sync::atomic::AtomicBool,
    rejected_generation_puts: std::sync::atomic::AtomicUsize,
}

struct LoseMetadataCommitCallbackBackend {
    inner: std::sync::Arc<cntryl_midge_storage::cloud::MockCloudBackend>,
    armed: std::sync::atomic::AtomicBool,
    fired: std::sync::atomic::AtomicBool,
}

impl cntryl_midge_storage::cloud::CloudReadCapability for LoseMetadataCommitCallbackBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get, submit_get_with_metadata, submit_get_range, submit_get_range_with_identity);
}

impl cntryl_midge_storage::cloud::CloudWriteCapability for LoseMetadataCommitCallbackBackend {
    fn submit_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        if key == "metadata/committed-pointer.v1"
            && self.armed.swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            let (inner_callback, completion) = std::sync::mpsc::channel();
            self.inner.submit_put(key, data, headers, inner_callback);
            match completion
                .recv()
                .expect("mock provider completes metadata pointer CAS")
            {
                cntryl_midge_storage::cloud::CloudEvent::Put {
                    result: cntryl_midge_storage::cloud::CloudOutcome::Ok(()),
                    ..
                } => {
                    self.fired.store(true, std::sync::atomic::Ordering::Release);
                    let _ = callback.send(cntryl_midge_storage::cloud::CloudEvent::Put {
                        key: key.to_string(),
                        result: cntryl_midge_storage::cloud::CloudOutcome::Err(
                            cntryl_midge_storage::cloud::CloudError::Transport(
                                "injected lost metadata commit callback".into(),
                            ),
                        ),
                    });
                }
                other => {
                    let _ = callback.send(other);
                }
            }
            return;
        }
        self.inner.submit_put(key, data, headers, callback);
    }
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability for LoseMetadataCommitCallbackBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_delete);
}

impl cntryl_midge_storage::cloud::CloudListCapability for LoseMetadataCommitCallbackBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
}

impl cntryl_midge_storage::cloud::CloudHeadCapability for LoseMetadataCommitCallbackBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_head);
}

impl cntryl_midge_storage::cloud::CloudBackend for LoseMetadataCommitCallbackBackend {}

impl cntryl_midge_storage::cloud::CloudReadCapability for FailGenerationPutBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get, submit_get_with_metadata, submit_get_range, submit_get_range_with_identity);
}

impl cntryl_midge_storage::cloud::CloudWriteCapability for FailGenerationPutBackend {
    fn submit_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        if key.starts_with("manifest/")
            && self
                .fail_generation_puts
                .load(std::sync::atomic::Ordering::Acquire)
        {
            self.rejected_generation_puts
                .fetch_add(1, std::sync::atomic::Ordering::Release);
            let _ = callback.send(cntryl_midge_storage::cloud::CloudEvent::Put {
                key: key.to_string(),
                result: cntryl_midge_storage::cloud::CloudOutcome::Err(
                    cntryl_midge_storage::cloud::CloudError::Transport(
                        "injected persistent generation upload failure".into(),
                    ),
                ),
            });
            return;
        }
        self.inner.submit_put(key, data, headers, callback);
    }
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability for FailGenerationPutBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_delete);
}

impl cntryl_midge_storage::cloud::CloudListCapability for FailGenerationPutBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
}

impl cntryl_midge_storage::cloud::CloudHeadCapability for FailGenerationPutBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_head);
}

impl cntryl_midge_storage::cloud::CloudBackend for FailGenerationPutBackend {}

#[test]
fn should_bootstrap_fresh_provider_metadata_before_recovery_uses_local_cache() -> MidgeResult<()> {
    // Arrange: a provider lease, WAL catalog, and DDL fence exist, but there
    // are no committed metadata or local cache files.
    let fixture = ProviderMetadataBootstrapFixture::new(std::sync::Arc::new(
        cntryl_midge_storage::cloud::MockCloudBackend::new(),
    ))?;
    fixture.assert_uncommitted();

    // Act
    fixture.bootstrap()?;

    // Assert: the lease points at a complete generation and a new cache can
    // recover it without trusting the original local directory.
    let generation = fixture.committed_generation();
    let bodies = crate::runtime::hybrid_persistence::read_committed_metadata_bodies_within(
        &fixture.cloud,
        &generation,
        &cntryl_midge_core::common::OperationDeadline::from_budget(std::time::Duration::from_secs(
            5,
        )),
    )?;
    for name in [
        cntryl_midge_durability::metadata::files::FORMAT,
        cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT,
    ] {
        assert!(bodies.contains_key(name));
        assert!(fixture.local_cache.path().join(name).is_file());
    }
    let fresh_cache = tempfile::tempdir()?;
    crate::runtime::cloud_startup::CloudStartupRecovery::hydrate_cloud_metadata(
        &fixture.cloud,
        fixture.leader_store.as_ref(),
        &cntryl_midge_core::io::real::test_root(fresh_cache.path()),
        fresh_cache.path(),
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )?;
    let restored: cntryl_midge_durability::metadata::Manifest =
        cntryl_midge_durability::metadata::codec::decode(
            cntryl_midge_durability::metadata::codec::MANIFEST,
            &std::fs::read(
                fresh_cache
                    .path()
                    .join(cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT),
            )?,
        )
        .expect("decode committed manifest snapshot");
    assert_eq!(
        restored.flush_frontiers().get(0).unwrap(),
        cntryl_midge_durability::metadata::FamilyFrontier::Live {
            through_sequence: 0
        }
    );
    assert!(restored.files.is_empty());
    assert!(restored.column_families.is_empty());
    Ok(())
}

#[test]
fn should_retry_provider_metadata_bootstrap_with_same_cache_after_failed_generation_upload(
) -> MidgeResult<()> {
    use cntryl_midge_durability::lease::PrimaryLease as _;

    // Arrange: the provider rejects every immutable upload in the first
    // bootstrap attempt, including retries of its conditional PUT.
    let backend = std::sync::Arc::new(FailGenerationPutBackend {
        inner: std::sync::Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new()),
        fail_generation_puts: std::sync::atomic::AtomicBool::new(true),
        rejected_generation_puts: std::sync::atomic::AtomicUsize::new(0),
    });
    let mut fixture = ProviderMetadataBootstrapFixture::new(backend.clone())?;

    // Act
    let first = fixture.bootstrap();

    // Assert: no local metadata or lease pointer was published, and retrying
    // the same cache now succeeds without manual cleanup.
    assert!(
        first.is_err(),
        "injected upload failure must abort bootstrap"
    );
    assert_eq!(
        backend
            .rejected_generation_puts
            .load(std::sync::atomic::Ordering::Acquire),
        3,
        "bootstrap must exhaust its bounded upload attempts"
    );
    fixture.assert_uncommitted();
    assert!(!fixture
        .local_cache
        .path()
        .join(cntryl_midge_durability::metadata::files::FORMAT)
        .exists());
    assert!(!fixture
        .local_cache
        .path()
        .join(cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT)
        .exists());
    let first_epoch = fixture.lease.epoch();
    backend
        .fail_generation_puts
        .store(false, std::sync::atomic::Ordering::Release);
    fixture.acquire_successor()?;
    assert!(fixture.lease.epoch() > first_epoch);
    fixture.bootstrap()?;
    fixture.committed_generation();
    Ok(())
}

#[test]
fn should_hydrate_committed_provider_metadata_when_metadata_pointer_cas_callback_is_lost(
) -> MidgeResult<()> {
    // Arrange: the provider applies the metadata-pointer CAS but reports a
    // transport error. Readback must resolve the ambiguous publication.
    let backend = std::sync::Arc::new(LoseMetadataCommitCallbackBackend {
        inner: std::sync::Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new()),
        armed: std::sync::atomic::AtomicBool::new(false),
        fired: std::sync::atomic::AtomicBool::new(false),
    });
    let fixture = ProviderMetadataBootstrapFixture::new(backend.clone())?;
    backend
        .armed
        .store(true, std::sync::atomic::Ordering::Release);

    // Act
    fixture.bootstrap()?;

    // Assert
    assert!(backend.fired.load(std::sync::atomic::Ordering::Acquire));
    fixture.committed_generation();
    assert!(fixture
        .local_cache
        .path()
        .join(cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT)
        .is_file());
    Ok(())
}

#[test]
fn should_reject_stale_local_cache_when_provider_metadata_is_uncommitted() -> MidgeResult<()> {
    // Arrange: local metadata may belong to another database, so the lease's
    // uncommitted pointer cannot authorize replacing it with a default state.
    let fixture = ProviderMetadataBootstrapFixture::new(std::sync::Arc::new(
        cntryl_midge_storage::cloud::MockCloudBackend::new(),
    ))?;
    let format_path = fixture
        .local_cache
        .path()
        .join(cntryl_midge_durability::metadata::files::FORMAT);
    std::fs::write(&format_path, b"stale-local-format")?;

    // Act
    let result = fixture.bootstrap();

    // Assert
    assert!(matches!(result, Err(MidgeError::RecoveryFailed(_))));
    fixture.assert_uncommitted();
    assert_eq!(std::fs::read(format_path)?, b"stale-local-format");
    Ok(())
}

#[test]
fn should_reject_local_wal_residue_when_provider_metadata_is_uncommitted() -> MidgeResult<()> {
    // Arrange: the provider catalog is empty, but a reused cache still has
    // WAL bytes that an empty manifest must not silently replace.
    let fixture = ProviderMetadataBootstrapFixture::new(std::sync::Arc::new(
        cntryl_midge_storage::cloud::MockCloudBackend::new(),
    ))?;
    let wal_dir = fixture.local_cache.path().join("wal");
    std::fs::create_dir(&wal_dir)?;
    let wal_path = wal_dir.join("active.wal");
    std::fs::write(&wal_path, b"retained WAL bytes")?;

    // Act
    let result = fixture.bootstrap();

    // Assert
    assert!(matches!(result, Err(MidgeError::RecoveryFailed(_))));
    fixture.assert_uncommitted();
    assert_eq!(std::fs::read(wal_path)?, b"retained WAL bytes");
    Ok(())
}

#[test]
fn should_reject_provider_bootstrap_when_cloud_wal_catalog_has_a_sequence_floor() -> MidgeResult<()>
{
    use cntryl_midge_durability::lease::PrimaryLease as _;

    // Arrange: a catalog floor proves prior remote WAL history even without
    // any currently published segment.
    let fixture = ProviderMetadataBootstrapFixture::new(std::sync::Arc::new(
        cntryl_midge_storage::cloud::MockCloudBackend::new(),
    ))?;
    let persistence = crate::runtime::hybrid_persistence::CloudPersistence::new(
        std::sync::Arc::clone(&fixture.hybrid),
    );
    persistence.set_aside_catalog_suffix_with_authority_within(
        fixture.lease.epoch(),
        None,
        &[],
        7,
        &|| Ok(()),
        &cntryl_midge_core::common::OperationDeadline::unbounded(),
    )?;
    let catalog = persistence.fence_cloud_wal_catalog(fixture.lease.epoch())?;
    assert_eq!(catalog.seq_floor(), 7);

    // Act
    let result = fixture.bootstrap_with_catalog(&catalog);

    // Assert
    assert!(matches!(result, Err(MidgeError::RecoveryFailed(_))));
    fixture.assert_uncommitted();
    assert!(!fixture
        .local_cache
        .path()
        .join(cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT)
        .exists());
    Ok(())
}

#[test]
fn should_refuse_metadata_bootstrap_over_a_fully_retired_wal_catalog() -> MidgeResult<()> {
    use cntryl_midge_durability::lease::PrimaryLease as _;

    // Arrange: a writer published segment 1, then retired it once SSTs
    // covered it, so the catalog lists nothing but still holds history.
    let fixture = ProviderMetadataBootstrapFixture::new(std::sync::Arc::new(
        cntryl_midge_storage::cloud::MockCloudBackend::new(),
    ))?;
    let epoch = fixture.lease.epoch();
    let (bytes, _) = cntryl_midge_durability::wal::format::segment::SegmentBuilder::new(
        1,
        epoch,
        cntryl_midge_durability::wal::format::ChainLink::GENESIS,
    )
    .record(&cntryl_midge_durability::wal::WalRecord::new(
        cntryl_midge_durability::wal::WalOpKind::Put,
        bytes::Bytes::from_static(b"key"),
        Some(bytes::Bytes::from_static(b"value")),
        1,
    ))
    .seal();
    let entry =
        cntryl_midge_durability::wal::cloud_catalog::CatalogEntry::from_sealed_bytes(&bytes)
            .map_err(MidgeError::Corruption)?;
    let mut catalog =
        cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::empty(epoch)
            .map_err(MidgeError::Internal)?;
    catalog
        .append_run(epoch, std::slice::from_ref(&entry))
        .map_err(MidgeError::from)?;
    catalog
        .retire_prefix(
            epoch,
            std::slice::from_ref(&entry),
            cntryl_midge_durability::lease::SharedGenerationId::FIRST,
        )
        .map_err(crate::runtime::hybrid_persistence::refusal_error)?;

    // Act
    let result = fixture.bootstrap_with_catalog(&catalog);

    // Assert
    assert!(
        matches!(result, Err(MidgeError::RecoveryFailed(_))),
        "{result:?}"
    );
    fixture.assert_uncommitted();
    Ok(())
}

#[test]
fn should_reject_provider_bootstrap_when_split_sst_store_has_remote_objects() -> MidgeResult<()> {
    // Arrange: the control store has no metadata, but a separate SST class
    // store still contains bytes that could belong to an older database.
    let fixture = ProviderMetadataBootstrapFixture::new_with_sst_backend(
        std::sync::Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new()),
        std::sync::Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new()),
    )?;
    let sst_key = cntryl_midge_core::cloud_layout::object_key(
        &cntryl_midge_core::cloud_layout::file_name(0, 0, 1),
    );
    crate::runtime::cloud_startup::cloud_io::BlockingCloudIo::new(&fixture.sst_cloud)
        .put(&sst_key, b"retained remote SST bytes".to_vec())?;

    // Act
    let result = fixture.bootstrap();

    // Assert
    assert!(matches!(result, Err(MidgeError::RecoveryFailed(_))));
    fixture.assert_uncommitted();
    assert!(!fixture
        .local_cache
        .path()
        .join(cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT)
        .exists());
    assert!(
        crate::runtime::cloud_startup::cloud_io::BlockingCloudIo::new(&fixture.sst_cloud)
            .head_optional(&sst_key)?
            .is_some()
    );
    Ok(())
}

#[test]
fn should_reject_provider_bootstrap_when_current_epoch_ddl_registry_has_history() -> MidgeResult<()>
{
    use cntryl_midge_durability::lease::PrimaryLease as _;

    // Arrange: the remote DDL registry has an operation but the test cache is
    // still empty. Its current writer epoch alone does not make it fresh.
    let fixture = ProviderMetadataBootstrapFixture::new(std::sync::Arc::new(
        cntryl_midge_storage::cloud::MockCloudBackend::new(),
    ))?;
    let state_dir = tempfile::tempdir()?;
    let mut state = crate::runtime::RuntimeState::try_new(
        state_dir.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )?;
    let edit = crate::runtime::ddl::create_edit(&state, "existing-cf")?;
    let authority = crate::runtime::ddl::DdlLeaseAuthority {
        store: std::sync::Arc::clone(&fixture.leader_store),
        holder_id: fixture.lease.holder_id(),
        writer_epoch: fixture.lease.epoch(),
    };
    crate::runtime::ddl::execute_within(
        &mut state,
        Some(&fixture.hybrid),
        &edit,
        Some(&authority),
        &cntryl_midge_core::common::OperationDeadline::from_budget(std::time::Duration::from_secs(
            5,
        )),
    )?;

    // Act
    let result = fixture.bootstrap();

    // Assert
    assert!(matches!(result, Err(MidgeError::RecoveryFailed(_))));
    fixture.assert_uncommitted();
    assert!(!fixture
        .local_cache
        .path()
        .join(cntryl_midge_durability::metadata::files::MANIFEST_SNAPSHOT)
        .exists());
    Ok(())
}
