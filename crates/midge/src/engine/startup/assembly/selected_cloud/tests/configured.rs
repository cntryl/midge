use super::*;
use crate::CloudProviderConfig;
use cntryl_midge_durability::selection::remote::RemoteStores;
use cntryl_midge_storage::config::{CloudStorageLocation, CloudStorageTopology};

mod recovery;

fn split_options(
    path: &Path,
    objects: &SimulatedObjectStore,
    clock: &SimulatedClock,
) -> MidgeResult<OpenOptions> {
    let location = |prefix: &str| {
        CloudStorageLocation::new(
            CloudProviderConfig::aws_s3("selected-store", "us-east-1"),
            prefix,
        )
    };
    let topology = CloudStorageTopology::new(location("db"))
        .with_wal(location("journal"))
        .with_sst(location("tables"));
    OpenOptions::cloud_multi(path, topology)
        .object_store_for_testing(Arc::new(objects.process()))
        .lease_clock_for_testing(Arc::new(clock.clone()))
        .background_compaction_for_testing(false)
        .build()
}

#[test]
fn should_preserve_missing_cache_parents_when_the_selected_cloud_root_is_damaged() -> MidgeResult<()>
{
    use cntryl_midge_storage::cloud::BlockingCloud;

    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let seed = split_options(&directory.path().join("seed"), &objects, &clock)?;
    Engine::open(seed)?.shutdown(TIMEOUT)?;
    let control = CloudStorage::new(Arc::new(objects.process()), "db".into());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let io = BlockingCloud::new(&control, &deadline);
    let mut damaged = 0;
    for key in objects.keys() {
        if let Some(name) = key
            .strip_prefix("db/")
            .filter(|name| name.starts_with("roots/"))
        {
            io.put_with_headers(name, b"broken root".to_vec(), vec![])?;
            damaged += 1;
        }
    }
    assert!(damaged > 0);
    let before = objects.image();
    let parent = directory.path().join("missing");
    let fresh = split_options(&parent.join("cache"), &objects, &clock)?;

    // Act
    let refused = Engine::open(fresh);

    // Assert
    let error = refused.err().expect("a damaged ROOT must prevent startup");
    assert!(matches!(error, MidgeError::Corruption(_)), "{error:?}");
    assert_eq!(objects.image().objects, before.objects);
    assert!(!parent.try_exists()?);
    Ok(())
}

#[test]
fn should_recover_a_split_cloud_selection_when_opening_with_only_options() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let clock = SimulatedClock::new();
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let opts = split_options(directory.path(), &objects, &clock)?;
    let prefix = |name: &str| Arc::new(CloudStorage::new(Arc::new(objects.process()), name.into()));
    let genesis = Genesis {
        database: [37; 16],
        owner: [2; 16],
        epoch: 1,
        publication: [3; 16],
        sequence_limit: 16,
        segment_limit: 8,
    };
    let source = ControlStore::with_stores(
        RemoteStores::new(prefix("db"), prefix("journal"), prefix("tables")),
        genesis.database,
        Arc::new(clock.clone()),
        opts.lease_ttl(),
        opts.lease_clock_skew_tolerance(),
    )?;
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    source
        .initialize([4; 16], genesis, &deadline)?
        .release(&deadline)?;

    // Act
    let mut engine = Engine::open(opts)?;
    let family = engine.create_column_family("orders")?;
    let through = commit(&engine, family.id())?;
    // Capture the strict WAL proof before shutdown checkpoints the family.
    let mut records = vec![];
    source.replay(&deadline, |txn, row| {
        records.push((txn.family, txn.commit, row.key));
        Ok(())
    })?;
    engine.shutdown(TIMEOUT)?;
    let empty = tempfile::tempdir()?;
    let fresh = split_options(empty.path(), &objects, &clock)?;
    let mut reopened = Engine::open(fresh)?;

    // Assert
    let read = reopened.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"order")?.as_deref(), Some(b"ready".as_slice()));
    drop(read);
    assert_eq!(records.len(), 1);
    assert_eq!((records[0].0, records[0].1), (family.id(), through));
    assert_eq!(records[0].2.as_ref(), b"order");
    let verified = reopened.storage_verifier().verify_storage(TIMEOUT)?;
    assert_eq!(verified.sst_files_verified, 1);
    assert_eq!(verified.wal_recovery_records_replayed, 0);
    reopened.shutdown(TIMEOUT)
}

#[test]
fn should_open_after_versioning_is_enabled_when_it_was_refused_without() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let clock = SimulatedClock::new();
    let unversioned = SimulatedObjectStore::eager();

    // Act
    let refused = Engine::open(split_options(directory.path(), &unversioned, &clock)?);
    let residue = unversioned.image().objects;
    let versioned = SimulatedObjectStore::versioned(Schedule::Eager);
    let mut engine = Engine::open(split_options(directory.path(), &versioned, &clock)?)?;
    commit(&engine, 0)?;
    engine.flush_cf(&engine.get_column_family("default").expect("default family"))?;

    // Assert
    let error = refused.err().expect("an unversioned bucket cannot open");
    assert!(matches!(error, MidgeError::NotSupported(_)), "{error:?}");
    assert!(residue.is_empty(), "{:?}", residue.keys());
    engine.shutdown(TIMEOUT)
}

/// The lease is renewed on the thread that edits the catalog, so an edit must
/// not ask the provider about tables it does not change.
#[test]
fn should_not_probe_live_tables_when_a_cloud_catalog_edit_leaves_them_alone() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let opts = split_options(directory.path(), &objects, &SimulatedClock::new())?;
    let mut engine = Engine::open(opts)?;
    let default = engine.get_column_family("default").expect("default family");
    for _ in 0..4 {
        commit(&engine, 0)?;
        engine.flush_cf(&default)?;
    }
    let table_requests = || {
        objects
            .trace()
            .iter()
            .filter(|(request, _)| request.key.contains("sst/"))
            .count()
    };
    let before = table_requests();

    // Act
    engine.create_column_family("orders")?;

    // Assert
    assert!(before >= 4, "control: table requests are visible");
    assert_eq!(table_requests(), before);
    engine.shutdown(TIMEOUT)
}

#[test]
fn should_reopen_a_private_cache_created_on_empty_split_stores() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let opts = split_options(directory.path(), &objects, &SimulatedClock::new())?;

    // Act
    let mut engine = Engine::open(opts.clone())?;
    let first = commit(&engine, 0)?;
    engine.shutdown(TIMEOUT)?;
    let mut reopened = Engine::open(opts)?;

    // Assert
    let read = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"order")?.as_deref(), Some(b"ready".as_slice()));
    drop(read);
    assert!(commit(&reopened, 0)? > first);
    for prefix in ["journal", "tables", "db"] {
        assert!(objects.object(&format!("{prefix}/NAMESPACE")).is_some());
    }
    reopened.shutdown(TIMEOUT)
}

#[test]
fn should_keep_the_host_simulated_store_separate_when_reopening_a_new_cache() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let opts = options(directory.path())?;

    // Act
    let mut engine = Engine::open(opts.clone())?;
    commit(&engine, 0)?;
    engine.shutdown(TIMEOUT)?;
    let mut reopened = Engine::open(opts)?;

    // Assert
    let read = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"order")?.as_deref(), Some(b"ready".as_slice()));
    drop(read);
    assert!(directory.path().join("cloud_store/NAMESPACE").is_file());
    reopened.shutdown(TIMEOUT)
}

#[test]
fn should_leave_storage_untouched_when_the_configured_roles_change() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let clock = SimulatedClock::new();
    let (_, _, objects) = released_store(directory.path(), &clock)?;
    let opts = split_options(directory.path(), &objects, &clock)?;
    let before = objects.image();

    // Act
    let refused = Engine::open(opts);

    // Assert
    assert!(matches!(
        refused,
        Err(MidgeError::CompatibilityError(_) | MidgeError::Corruption(_))
    ));
    assert!(fs::read_dir(directory.path())?.next().is_none());
    assert_eq!(objects.image().objects, before.objects);
    Ok(())
}

#[test]
fn should_preserve_a_missing_cache_path_when_a_data_prefix_contains_residue() -> MidgeResult<()> {
    use cntryl_midge_storage::{cloud::BlockingCloud, simulation::Operation};

    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("missing");
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let opts = split_options(&path, &objects, &SimulatedClock::new())?;
    let tables = CloudStorage::new(Arc::new(objects.process()), "tables".into());
    BlockingCloud::new(&tables, &OperationDeadline::from_budget(TIMEOUT)).put_with_headers(
        "old.sst",
        vec![1],
        vec![],
    )?;
    let before = objects.image();

    // Act
    let refused = Engine::open(opts);

    // Assert
    assert!(matches!(refused, Err(MidgeError::CompatibilityError(_))));
    assert!(objects.trace().iter().any(|(request, _)| {
        request.operation == Operation::List && request.key.starts_with("tables")
    }));
    assert!(!path.exists());
    assert_eq!(objects.image().objects, before.objects);
    Ok(())
}

#[test]
fn should_preserve_an_empty_topology_when_the_private_cache_is_incompatible() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let old = path.join("FORMAT");
    fs::write(&old, b"midge-format-version=10\n")?;

    for opts in [
        split_options(path, &objects, &SimulatedClock::new())?,
        options(path)?,
    ] {
        // Act
        let refused = Engine::open(opts);

        // Assert
        assert!(matches!(refused, Err(MidgeError::CompatibilityError(_))));
        assert_eq!(objects.image().objects.len(), 0);
        assert_eq!(fs::read_dir(path)?.count(), 1);
        assert_eq!(fs::read(&old)?, b"midge-format-version=10\n");
    }
    Ok(())
}

#[test]
fn should_honor_both_injected_devices_when_creating_a_simulated_database() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("missing");
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let private = CrashDevice::new();
    let opts = OpenOptions::cloud_simulated(&path, "shared", "db")
        .filesystem_for_testing(Arc::new(private.fs()))
        .object_store_for_testing(Arc::new(objects.process()))
        .build()?;

    // Act
    let mut engine = Engine::open(opts)?;
    commit(&engine, 0)?;
    engine.shutdown(TIMEOUT)?;

    // Assert
    assert!(!path.exists());
    assert!(objects.object("NAMESPACE").is_some());
    assert!(private.files().contains_key("NAMESPACE"));
    Ok(())
}
