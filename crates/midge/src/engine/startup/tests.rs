use super::*;
use cntryl_midge_core::common::MidgeError;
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
fn should_reject_unowned_cache_contents_before_bootstrapping_a_provider() -> MidgeResult<()> {
    use cntryl_midge_storage::simulation::{Schedule, SimulatedObjectStore};
    for name in [
        "manifest.snapshot.json",
        "wal/LEDGER",
        "nested/unclaimed.bin",
        "ROOT",
    ] {
        // Arrange
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap())?;
        std::fs::write(&path, b"unclaimed")?;
        let objects = SimulatedObjectStore::versioned(Schedule::Eager);
        let options = OpenOptions::cloud_simulated(dir.path(), "shared", "")
            .object_store_for_testing(Arc::new(objects.process()))
            .build()?;

        // Act
        let result = crate::Engine::open(options);

        // Assert
        assert!(
            matches!(result, Err(MidgeError::CompatibilityError(_))),
            "{name}"
        );
        assert_eq!(std::fs::read(path)?, b"unclaimed");
        assert_eq!(objects.keys(), [] as [String; 0]);
        assert!(!dir.path().join("NAMESPACE").exists());
    }
    Ok(())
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
    StartupStoragePath::resolve_selected_local(&opts, None)?;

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
    let config = RuntimeStorageMaterialization::local_runtime_config(
        &opts,
        &startup_lease,
        opts.cloud_runtime_policy(),
        &crate::runtime::memory::EngineMemory::new(&opts),
        None,
    );

    // Assert
    assert_eq!(
        config.block_cache_policy,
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
    let config = RuntimeStorageMaterialization::local_runtime_config(
        &opts,
        &startup_lease,
        opts.cloud_runtime_policy(),
        &crate::runtime::memory::EngineMemory::new(&opts),
        None,
    );

    // Assert
    assert_eq!(config.retry_policy, opts.retry_policy());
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
    // Reopen enough times that resetting the lease to the first epoch
    // would silently reuse an epoch already in the selected WAL.
    for _ in 0..3 {
        let mut writer = crate::Engine::open(options.clone())?;
        writer.shutdown(Duration::from_secs(10))?;
    }
    let wal_epoch = leader_record_epoch(dir.path());
    assert!(wal_epoch > 1);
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
    // Arrange
    let dir = tempfile::tempdir()?;
    let options = crate::OpenOptions::cloud_simulated(dir.path(), "bucket", "epoch-floor")
        .background_compaction(false)
        .build()?;
    crate::Engine::open(options.clone())?.shutdown(Duration::from_secs(10))?;
    let retained = [
        "cloud_store/NAMESPACE",
        "cache/NAMESPACE",
        "cache/FORMAT",
        "cache/ROOT",
    ]
    .map(|name| {
        let path = dir.path().join(name);
        let body = std::fs::read(&path).expect("published claim or selection");
        (path, body)
    });
    let lease_path = dir.path().join("cloud_store/midge_primary_lease.json");
    std::fs::remove_file(&lease_path)?;

    // Act
    let result = crate::Engine::open(options);

    // Assert
    assert!(result.is_err(), "missing shared authority admitted");
    assert!(!lease_path.exists());
    for (path, bytes) in retained {
        assert_eq!(std::fs::read(&path)?, bytes, "changed {}", path.display());
    }
    Ok(())
}

#[test]
fn should_retry_creation_when_the_first_namespace_write_never_lands() -> MidgeResult<()> {
    use cntryl_midge_storage::simulation::{
        Failure, Fate, Operation, Schedule, SimulatedObjectStore,
    };

    // Arrange
    let root = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Seeded {
        seed: 1,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec!["NAMESPACE".into()],
        operations: vec![Operation::Put],
    });
    let options = OpenOptions::cloud_simulated(root.path(), "shared", "")
        .object_store_for_testing(Arc::new(objects.process()))
        .build()?;

    // Act
    let failed = crate::Engine::open(options.clone());
    let empty = objects.keys().is_empty();
    objects.set_schedule(Schedule::Eager);
    let mut engine = crate::Engine::open(options)?;

    // Assert
    assert!(failed.is_err());
    assert!(empty);
    assert!(objects.object("NAMESPACE").is_some());
    assert!(objects.object("midge_primary_lease.json").is_some());
    engine.shutdown(Duration::from_secs(10))
}
